use crate::{
    config::*,
    policy::{UaPolicy, UaTier},
    server::{AppResult, Room, error},
    wire::{self, pb},
};
use bytes::Bytes;
use parking_lot::Mutex;
use prost::Message;
use std::{
    collections::VecDeque,
    fmt,
    net::IpAddr,
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicI64, Ordering},
    },
    time::Instant,
};
use tokio::sync::Notify;

#[derive(Default)]
enum Affiliation {
    #[default]
    None,
    Pending(Weak<Room>),
    Member(Weak<Room>),
}
struct Identity {
    id: String,
    username: String,
    affiliation: Affiliation,
}

pub(crate) struct Capabilities {
    pub compression: bool,
    pub features: Vec<&'static str>,
}

#[derive(Default)]
struct Outbound {
    messages: VecDeque<Bytes>,
    queued_bytes: usize,
    pong: Option<(pb::PongPayload, u64)>,
    last_sync: Option<Instant>,
    closed: bool,
    close_frame: Option<(u16, &'static str)>,
}

pub(crate) enum Outgoing {
    Message(Bytes),
    /// The queue is drained and the connection must end, with a close frame if there is one.
    Close(Option<(u16, &'static str)>),
}

/// One WebSocket connection. Handlers queue messages here and never wait for the network.
pub struct Client {
    pub connection_id: u64,
    pub source: IpAddr,
    pub tier: UaTier,
    /// The policy in force when the client connected.
    pub policy: Arc<UaPolicy>,
    pub(crate) capabilities: OnceLock<Capabilities>,
    identity: Mutex<Identity>,
    outbound: Mutex<Outbound>,
    wake: Notify,
    /// Ends the connection without draining it. Only the connection task waits here.
    pub(crate) abort: Notify,
    /// Round trip of the latest WebSocket ping, or 0 before the first one.
    pub rtt_ms: AtomicI64,
}
impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Client").field(&self.connection_id).finish()
    }
}
impl Client {
    pub fn new(
        connection_id: u64,
        id: String,
        source: IpAddr,
        policy: Arc<UaPolicy>,
        tier: UaTier,
    ) -> Arc<Self> {
        Arc::new(Self {
            connection_id,
            source,
            tier,
            policy,
            capabilities: OnceLock::new(),
            identity: Mutex::new(Identity {
                id,
                username: String::new(),
                affiliation: Affiliation::None,
            }),
            outbound: Mutex::default(),
            wake: Notify::new(),
            abort: Notify::new(),
            rtt_ms: AtomicI64::new(0),
        })
    }

    pub fn id(&self) -> String {
        self.identity.lock().id.clone()
    }
    pub(crate) fn set_id(&self, id: String) {
        self.identity.lock().id = id;
    }
    pub fn username(&self) -> String {
        self.identity.lock().username.clone()
    }
    pub fn room(&self) -> Option<Arc<Room>> {
        match &self.identity.lock().affiliation {
            Affiliation::Member(room) => room.upgrade(),
            _ => None,
        }
    }
    pub fn pending_room(&self) -> Option<Arc<Room>> {
        match &self.identity.lock().affiliation {
            Affiliation::Pending(room) => room.upgrade(),
            _ => None,
        }
    }
    pub(crate) fn require_unaffiliated(&self, in_room: &str, pending: &str) -> AppResult {
        if self.room().is_some() {
            Err(error("already_in_room", in_room))
        } else if self.pending_room().is_some() {
            Err(error("already_pending", pending))
        } else {
            Ok(())
        }
    }
    pub(crate) fn set_pending(&self, room: &Arc<Room>, username: String) {
        let mut identity = self.identity.lock();
        identity.username = username;
        identity.affiliation = Affiliation::Pending(Arc::downgrade(room));
    }
    pub(crate) fn set_member(&self, room: &Arc<Room>, id: &str, username: &str) {
        *self.identity.lock() = Identity {
            id: id.into(),
            username: username.into(),
            affiliation: Affiliation::Member(Arc::downgrade(room)),
        };
    }
    pub(crate) fn clear_affiliation(&self) {
        self.identity.lock().affiliation = Affiliation::None;
    }

    pub fn has_feature(&self, feature: &str) -> bool {
        self.capabilities
            .get()
            .is_some_and(|capabilities| capabilities.features.contains(&feature))
    }
    /// Clients that never negotiated predate capabilities and accept compression.
    fn compression(&self) -> bool {
        self.capabilities.get().is_none_or(|c| c.compression)
    }
    pub fn can_host(&self) -> bool {
        self.tier == UaTier::Allow && !self.is_closed()
    }
    pub fn is_closed(&self) -> bool {
        self.outbound.lock().closed
    }

    /// Returns false when the connection is closed. A client that stops reading is disconnected
    /// rather than skipped, because it would miss state changes.
    pub fn enqueue(&self, message: Bytes) -> bool {
        let mut outbound = self.outbound.lock();
        if outbound.closed {
            return false;
        }
        if outbound.messages.len() >= SEND_QUEUE_CAPACITY
            || outbound.queued_bytes + message.len() > MAX_SEND_QUEUE_BYTES
        {
            outbound.closed = true;
            self.abort.notify_one();
            return false;
        }
        outbound.queued_bytes += message.len();
        outbound.messages.push_back(message);
        self.wake.notify_one();
        true
    }
    pub fn send_payload(&self, kind: &str, payload: impl Into<Bytes>, request_id: u64) -> bool {
        self.enqueue(wire::encode_envelope(
            kind,
            payload,
            request_id,
            self.compression(),
        ))
    }
    pub fn send<M: Message>(&self, kind: &str, payload: &M, request_id: u64) -> bool {
        self.send_payload(kind, payload.encode_to_vec(), request_id)
    }
    /// Pongs overtake queued messages, and their send time is stamped when they leave.
    pub(crate) fn queue_pong(&self, pong: pb::PongPayload, request_id: u64) {
        self.outbound.lock().pong = Some((pong, request_id));
        self.wake.notify_one();
    }
    pub(crate) fn allow_sync_response(&self, now: Instant) -> bool {
        let mut outbound = self.outbound.lock();
        if outbound.closed
            || outbound
                .last_sync
                .is_some_and(|last| now.duration_since(last) < SYNC_RESPONSE_INTERVAL)
        {
            return false;
        }
        outbound.last_sync = Some(now);
        true
    }

    /// Delivers everything queued so far, then closes with this code.
    pub fn close(&self, code: u16, reason: &'static str) {
        let mut outbound = self.outbound.lock();
        if !outbound.closed {
            outbound.closed = true;
            outbound.close_frame = Some((code, reason));
        }
        self.wake.notify_one();
    }
    pub fn hard_close(&self) {
        self.outbound.lock().closed = true;
        self.abort.notify_one();
    }

    pub fn take_pong(&self, now_ms: i64) -> Option<Bytes> {
        let (mut pong, request_id) = self.outbound.lock().pong.take()?;
        pong.server_send_time = now_ms;
        Some(wire::encode_envelope(
            MSG_TYPE_PONG,
            pong.encode_to_vec(),
            request_id,
            false,
        ))
    }
    pub fn take_message(&self) -> Option<Bytes> {
        let mut outbound = self.outbound.lock();
        let message = outbound.messages.pop_front()?;
        outbound.queued_bytes -= message.len();
        Some(message)
    }
    pub(crate) async fn next_outgoing(&self, now_ms: impl Fn() -> i64) -> Outgoing {
        loop {
            if let Some(message) = self.take_pong(now_ms()).or_else(|| self.take_message()) {
                return Outgoing::Message(message);
            }
            {
                let outbound = self.outbound.lock();
                if outbound.closed && outbound.messages.is_empty() {
                    return Outgoing::Close(outbound.close_frame);
                }
            }
            self.wake.notified().await;
        }
    }
    pub(crate) fn record_rtt(&self, rtt_ms: i64) {
        self.rtt_ms.store(rtt_ms.max(1), Ordering::Relaxed);
    }
}

/// Encodes once for every group of clients that receives identical bytes.
pub(crate) fn broadcast_with<'a, B: Into<Bytes>>(
    clients: impl IntoIterator<Item = &'a Arc<Client>>,
    kind: &str,
    encode: impl Fn(&Client) -> B,
) {
    let mut variants = Vec::new();
    for client in clients {
        let title = client
            .tier
            .rewrites_titles()
            .then_some(&client.policy.advert_title);
        let variant = (client.compression(), client.tier, title);
        let message = match variants.iter().find(|(key, _)| *key == variant) {
            Some((_, message)) => Bytes::clone(message),
            None => {
                let message = wire::encode_envelope(kind, encode(client), 0, variant.0);
                variants.push((variant, message.clone()));
                message
            }
        };
        client.enqueue(message);
    }
}
pub fn broadcast<'a, M: Message>(
    clients: impl IntoIterator<Item = &'a Arc<Client>>,
    kind: &str,
    payload: &M,
) {
    broadcast_with(clients, kind, |_| payload.encode_to_vec());
}
