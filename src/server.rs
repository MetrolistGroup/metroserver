use crate::{
    client::{Capabilities, Client, broadcast},
    config::*,
    policy::{UaPolicy, UaTier},
    state::{Queue, RoomInner},
    store::Store,
    wire::{self, CodecError, DecodedRequest, pb},
};
use bytes::Bytes;
use parking_lot::{Mutex, RwLock};
use prost::Message;
use std::{
    collections::{HashMap, HashSet},
    net::IpAddr,
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Mutex as AsyncMutex, watch};

// Locks nest in this order: delivery gate, registry, room state, client.
#[derive(Debug)]
pub struct Room {
    pub code: String,
    /// Held from a state change until its messages are queued, so members see changes in order.
    pub sync_gate: AsyncMutex<()>,
    pub inner: RwLock<RoomInner>,
    /// The queue in the database. Queues are large and change less often than the other state.
    pub(crate) saved_queue: Mutex<Option<Queue>>,
}
impl Room {
    pub fn new(code: String, inner: RoomInner) -> Arc<Self> {
        Arc::new(Self {
            code,
            sync_gate: AsyncMutex::default(),
            inner: RwLock::new(inner),
            saved_queue: Mutex::default(),
        })
    }
}

#[derive(Default)]
pub struct Registry {
    pub rooms: HashMap<String, Arc<Room>>,
    pub clients: HashMap<u64, Arc<Client>>,
    /// The room where each session token has a seat.
    pub tokens: HashMap<String, Arc<Room>>,
    /// Open connections per address, including those still upgrading.
    pub(crate) sources: HashMap<IpAddr, usize>,
    pub connections: usize,
    room_creates: HashMap<IpAddr, (Instant, usize)>,
}
impl Registry {
    pub(crate) fn registered(&self, room: &Arc<Room>) -> bool {
        self.rooms
            .get(&room.code)
            .is_some_and(|current| Arc::ptr_eq(current, room))
    }
    pub(crate) fn count_room_creation(&mut self, source: IpAddr) -> AppResult {
        let now = Instant::now();
        self.room_creates
            .retain(|_, (start, _)| now.duration_since(*start) < ROOM_CREATE_WINDOW);
        let (_, count) = self.room_creates.entry(source).or_insert((now, 0));
        if *count >= MAX_ROOM_CREATES_PER_SOURCE {
            return Err(error(
                "rate_limited",
                "Too many rooms created; try again in a minute",
            ));
        }
        *count += 1;
        Ok(())
    }
}

#[derive(Debug)]
pub struct AppError {
    pub code: &'static str,
    pub message: String,
}
pub type AppResult<T = ()> = Result<T, AppError>;
pub(crate) fn error(code: &'static str, message: impl Into<String>) -> AppError {
    AppError {
        code,
        message: message.into(),
    }
}
pub(crate) fn required(value: &str, code: &'static str, message: &str) -> AppResult {
    if value.is_empty() {
        Err(error(code, message))
    } else {
        Ok(())
    }
}
pub(crate) fn require_hosting_tier(client: &Client) -> AppResult {
    if client.tier == UaTier::Allow {
        Ok(())
    } else {
        Err(error(
            "host_not_allowed",
            "This client is not allowed to host rooms",
        ))
    }
}
pub(crate) fn require_host(inner: &RoomInner, client: &Arc<Client>, message: &str) -> AppResult {
    if inner.is_host(client) {
        Ok(())
    } else {
        Err(error("not_host", message))
    }
}
pub(crate) fn current_room(client: &Client) -> AppResult<Arc<Room>> {
    client
        .room()
        .ok_or_else(|| error("not_in_room", "You are not in a room"))
}
pub(crate) fn decode<M: Message + Default>(
    request: &DecodedRequest,
    message: &'static str,
) -> AppResult<M> {
    request
        .decode_payload()
        .ok_or_else(|| error("invalid_payload", message))
}

/// Tracks whether a request already got its reply. Silent commands get an `ack` instead.
pub(crate) struct RequestContext {
    pub request_id: u64,
    pub replied: bool,
}
impl RequestContext {
    pub fn reply_payload(&mut self, client: &Client, kind: &str, payload: impl Into<Bytes>) {
        self.replied = true;
        client.send_payload(kind, payload, self.request_id);
    }
    pub fn reply<M: Message>(&mut self, client: &Client, kind: &str, payload: &M) {
        self.reply_payload(client, kind, payload.encode_to_vec());
    }
}

pub struct Server {
    pub config: Config,
    pub store: Arc<Store>,
    pub registry: RwLock<Registry>,
    pub policy: RwLock<Arc<UaPolicy>>,
    /// Wall-clock time at `started`. Later readings advance with the monotonic clock.
    epoch_ms: i64,
    started: Instant,
    next_id: AtomicU64,
    shutdown: watch::Sender<bool>,
    /// Codes of rooms that changed or disappeared since the last flush.
    pub(crate) dirty_rooms: Mutex<HashSet<String>>,
    pub(crate) flush_gate: AsyncMutex<()>,
    pub(crate) last_flush: AtomicI64,
}
impl Server {
    pub fn new(config: Config, store: Arc<Store>, policy: UaPolicy) -> Arc<Self> {
        let epoch_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_millis() as i64);
        Arc::new(Self {
            config,
            store,
            registry: RwLock::default(),
            policy: RwLock::new(Arc::new(policy)),
            epoch_ms,
            started: Instant::now(),
            next_id: AtomicU64::new(1),
            shutdown: watch::Sender::new(false),
            dirty_rooms: Mutex::default(),
            flush_gate: AsyncMutex::default(),
            last_flush: AtomicI64::new(epoch_ms),
        })
    }
    /// Server time in Unix milliseconds. It never jumps back while the process runs.
    pub fn now_ms(&self) -> i64 {
        self.epoch_ms + self.started.elapsed().as_millis() as i64
    }
    pub fn new_client(&self, source: IpAddr, ua: &str) -> Arc<Client> {
        let policy = self.policy.read().clone();
        let tier = policy.resolve(ua);
        Client::new(
            self.next_id.fetch_add(1, Ordering::Relaxed),
            generate_id("user"),
            source,
            policy,
            tier,
        )
    }
    /// Returns false once the server is shutting down.
    pub fn register(&self, client: &Arc<Client>) -> bool {
        let mut registry = self.registry.write();
        if self.is_shutting_down() {
            return false;
        }
        registry
            .clients
            .insert(client.connection_id, client.clone());
        true
    }
    pub(crate) fn mark_dirty(&self, room: &Room) {
        self.dirty_rooms.lock().insert(room.code.clone());
    }

    pub async fn handle_message(&self, client: &Arc<Client>, data: Bytes, received_at: i64) {
        let request = match wire::decode_request(data) {
            Ok(request) => request,
            Err((failure, request_id)) => {
                let (code, message) = match failure {
                    CodecError::TooLarge => (
                        "message_too_large",
                        format!(
                            "Message exceeds {MAX_DECODED_PAYLOAD_SIZE} bytes after decompression"
                        ),
                    ),
                    CodecError::Invalid => ("invalid_message", "Invalid message format".into()),
                };
                send_error(client, code, message, request_id);
                return;
            }
        };
        let mut context = RequestContext {
            request_id: request.request_id,
            replied: false,
        };
        let result = match request.msg_type.as_str() {
            "" => Err(error("invalid_message", "Message type is required")),
            MSG_TYPE_CREATE_ROOM => self.create_room(client, &request, &mut context),
            MSG_TYPE_JOIN_ROOM => self.join_room(client, &request).await,
            MSG_TYPE_LEAVE_ROOM => {
                self.leave_room(client).await;
                Ok(())
            }
            MSG_TYPE_APPROVE_JOIN => self.approve_join(client, &request).await,
            MSG_TYPE_REJECT_JOIN => self.reject_join(client, &request).await,
            MSG_TYPE_PLAYBACK_ACTION => self.playback_action(client, &request).await,
            MSG_TYPE_BUFFER_READY => self.buffer_ready(client, &request, &mut context).await,
            MSG_TYPE_KICK_USER => self.kick_user(client, &request).await,
            MSG_TYPE_TRANSFER_HOST => self.transfer_host(client, &request).await,
            MSG_TYPE_PING => self.ping(client, &request, received_at, &mut context).await,
            MSG_TYPE_REQUEST_SYNC => self.request_sync(client, &mut context).await,
            MSG_TYPE_RECONNECT => self.reconnect(client, &request, &mut context).await,
            MSG_TYPE_SUGGEST_TRACK => self.suggest_track(client, &request, &mut context).await,
            MSG_TYPE_APPROVE_SUGGESTION => self.approve_suggestion(client, &request).await,
            MSG_TYPE_REJECT_SUGGESTION => self.reject_suggestion(client, &request).await,
            MSG_TYPE_CLIENT_CAPABILITIES => negotiate(client, &request, &mut context),
            other => Err(error(
                "unknown_message_type",
                format!("Unknown message type: {other}"),
            )),
        };
        if let Err(failure) = result {
            send_error(client, failure.code, failure.message, context.request_id);
        } else if context.request_id != 0
            && !context.replied
            && client.has_feature(FEATURE_REQUEST_ID)
        {
            client.send_payload(MSG_TYPE_ACK, Bytes::new(), context.request_id);
        }
    }

    pub(crate) fn is_shutting_down(&self) -> bool {
        *self.shutdown.borrow()
    }
    pub(crate) async fn shutdown_started(&self) {
        // The sender lives as long as `self`, so waiting cannot fail.
        let _ = self
            .shutdown
            .subscribe()
            .wait_for(|stopping| *stopping)
            .await;
    }
    /// Stops accepting clients, ends the background workers and announces the restart.
    pub fn begin_shutdown(&self) {
        let registry = self.registry.write();
        self.shutdown.send_replace(true);
        broadcast(
            registry
                .clients
                .values()
                .filter(|client| client.has_feature(FEATURE_SERVER_RESTARTING)),
            MSG_TYPE_SERVER_RESTARTING,
            &pb::ServerRestartingPayload {
                eta_ms: RESTART_ETA.as_millis() as i64,
                reason: SERVER_RESTARTING_MESSAGE.into(),
            },
        );
    }
    pub async fn drain_clients(&self) {
        for client in self.registry.read().clients.values() {
            client.close(1012, RESTART_CLOSE_REASON);
        }
        let disconnected = async || {
            while !self.registry.read().clients.is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        if tokio::time::timeout(CLIENT_DRAIN_TIMEOUT, disconnected())
            .await
            .is_ok()
        {
            return;
        }
        for client in self.registry.read().clients.values() {
            client.hard_close();
        }
        if tokio::time::timeout(FORCED_DISCONNECT_TIMEOUT, disconnected())
            .await
            .is_err()
        {
            tracing::warn!("Some clients were still connected at shutdown");
        }
    }
}

pub(crate) fn send_error(client: &Client, code: &str, message: impl Into<String>, request_id: u64) {
    client.send(
        MSG_TYPE_ERROR,
        &pb::ErrorPayload {
            code: code.into(),
            message: message.into(),
        },
        request_id,
    );
}

fn negotiate(client: &Client, request: &DecodedRequest, context: &mut RequestContext) -> AppResult {
    let p: pb::ClientCapabilities = request
        .decode_bounded(4, MAX_CLIENT_FEATURES)
        .ok_or_else(|| error("invalid_payload", "Invalid client capabilities payload"))?;
    if !p.supports_protobuf {
        return Err(error("unsupported_client", "Protobuf support is required"));
    }
    if client.room().is_some() || client.pending_room().is_some() {
        return Err(error(
            "capabilities_too_late",
            "Client capabilities must be sent before joining a room",
        ));
    }
    let features = SERVER_FEATURES
        .into_iter()
        .filter(|feature| p.features.iter().any(|name| name == feature))
        .collect::<Vec<_>>();
    client
        .capabilities
        .set(Capabilities {
            compression: p.supports_compression,
            features: features.clone(),
        })
        .map_err(|_| {
            error(
                "capabilities_already_set",
                "Client capabilities have already been configured",
            )
        })?;
    context.reply(
        client,
        MSG_TYPE_SERVER_CAPABILITIES,
        &pb::ServerCapabilities {
            supports_protobuf: true,
            supports_compression: true,
            server_version: SERVER_VERSION.into(),
            features: features.into_iter().map(Into::into).collect(),
            can_host: client.tier == UaTier::Allow,
        },
    );
    Ok(())
}

fn random<const N: usize>() -> [u8; N] {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).expect("OS randomness unavailable");
    bytes
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
pub(crate) fn generate_id(prefix: &str) -> String {
    format!("{prefix}_{}", hex(&random::<8>()))
}
pub(crate) fn generate_token() -> String {
    hex(&random::<SESSION_TOKEN_BYTES>())
}
pub(crate) fn generate_room_code() -> String {
    // Bytes past the last full alphabet are dropped so every character stays equally likely.
    let limit = 256 - 256 % ROOM_CODE_ALPHABET.len();
    std::iter::repeat_with(random::<16>)
        .flatten()
        .map(usize::from)
        .filter(|byte| *byte < limit)
        .map(|byte| char::from(ROOM_CODE_ALPHABET[byte % ROOM_CODE_ALPHABET.len()]))
        .take(ROOM_CODE_LENGTH)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_values_are_well_formed_and_unique() {
        let mut seen = HashSet::new();
        for _ in 0..100 {
            let code = generate_room_code();
            assert_eq!(code.len(), ROOM_CODE_LENGTH);
            assert!(code.bytes().all(|b| ROOM_CODE_ALPHABET.contains(&b)));
            let token = generate_token();
            assert_eq!(token.len(), SESSION_TOKEN_BYTES * 2);
            assert!(seen.insert(code) && seen.insert(token) && seen.insert(generate_id("user")));
        }
    }
}
