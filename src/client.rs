use crate::{
    config::*,
    model::FeatureFlags,
    policy::{UaPolicy, UaTier},
    server::{Room, Server},
    wire::{self, pb},
};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use parking_lot::{Mutex, RwLock};
use std::{
    collections::VecDeque,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicI64, AtomicU16, Ordering},
    },
    time::Instant,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::Notify,
    time::{Instant as TokioInstant, timeout, timeout_at},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message,
        protocol::{
            CloseFrame,
            frame::{
                Frame,
                coding::{CloseCode, Data, OpCode},
            },
        },
    },
};

#[derive(Default)]
pub(crate) struct Identity {
    pub id: String,
    pub username: String,
    pub token: String,
    pub room: Weak<Room>,
    pub pending: Weak<Room>,
    pub affiliation_started: bool,
    pub capabilities_set: bool,
}

pub struct QueuedPong {
    pub payload: pb::PongPayload,
    pub request_id: u64,
}
#[derive(Default)]
pub struct OutboundQueue {
    pub messages: VecDeque<Bytes>,
    pub pongs: VecDeque<QueuedPong>,
    pub queued_bytes: usize,
    last_sync: Option<Instant>,
    pub(crate) close: Option<(u16, &'static str)>,
}

pub struct Client {
    pub connection_id: u64,
    pub source: String,
    pub tier: UaTier,
    pub policy: Arc<UaPolicy>,
    pub(crate) identity: RwLock<Identity>,
    pub outbound: Mutex<OutboundQueue>,
    pub notify: Notify,
    pub abort: Notify,
    closed: AtomicBool,
    pub(crate) aborted: AtomicBool,
    pub(crate) framed: AtomicBool,
    peer_closed: AtomicBool,
    compression: AtomicBool,
    features: AtomicU16,
    pub rtt_ms: AtomicI64,
    pub last_ping_sent: AtomicI64,
}
impl Client {
    pub fn new(
        connection_id: u64,
        id: String,
        source: String,
        policy: Arc<UaPolicy>,
        tier: UaTier,
    ) -> Arc<Self> {
        Arc::new(Self {
            connection_id,
            source,
            tier,
            policy,
            identity: RwLock::new(Identity {
                id,
                ..Identity::default()
            }),
            outbound: Mutex::default(),
            notify: Notify::new(),
            abort: Notify::new(),
            closed: AtomicBool::new(false),
            aborted: AtomicBool::new(false),
            framed: AtomicBool::new(false),
            peer_closed: AtomicBool::new(false),
            compression: AtomicBool::new(true),
            features: AtomicU16::new(0),
            rtt_ms: AtomicI64::new(0),
            last_ping_sent: AtomicI64::new(0),
        })
    }
    pub fn id(&self) -> String {
        self.identity.read().id.clone()
    }
    pub fn username(&self) -> String {
        self.identity.read().username.clone()
    }
    pub fn room(&self) -> Option<Arc<Room>> {
        self.identity.read().room.upgrade()
    }
    pub fn pending_room(&self) -> Option<Arc<Room>> {
        self.identity.read().pending.upgrade()
    }
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
    pub fn compression(&self) -> bool {
        self.compression.load(Ordering::Relaxed)
    }
    pub fn can_host(&self) -> bool {
        self.tier == UaTier::Allow && !self.is_closed()
    }
    pub fn has_feature(&self, flag: FeatureFlags) -> bool {
        self.features.load(Ordering::Relaxed) & flag.bits() != 0
    }
    pub(crate) fn configure(&self, compression: bool, features: FeatureFlags) {
        self.compression.store(compression, Ordering::Relaxed);
        self.features.store(features.bits(), Ordering::Relaxed);
    }
    pub fn enqueue(&self, data: Bytes) -> bool {
        let payload_len = data.len();
        let data = if self.framed.load(Ordering::Relaxed) {
            crate::websocket::frame(&data)
        } else {
            data
        };
        self.enqueue_data(data, payload_len)
    }
    fn enqueue_frame(&self, frame: Bytes) -> bool {
        let header = crate::websocket::header_len(&frame);
        let payload_len = frame.len() - header;
        let data = if self.framed.load(Ordering::Relaxed) {
            frame
        } else {
            frame.slice(header..)
        };
        self.enqueue_data(data, payload_len)
    }
    fn enqueue_data(&self, data: Bytes, payload_len: usize) -> bool {
        let mut queue = self.outbound.lock();
        if self.is_closed() {
            return false;
        }
        if queue.messages.len() >= SEND_QUEUE_CAPACITY
            || queue.queued_bytes.saturating_add(payload_len) > MAX_SEND_QUEUE_BYTES
        {
            self.closed.store(true, Ordering::Release);
            self.aborted.store(true, Ordering::Release);
            drop(queue);
            self.abort.notify_one();
            self.notify.notify_one();
            return false;
        }
        queue.queued_bytes += payload_len;
        queue.messages.push_back(data);
        drop(queue);
        self.notify.notify_one();
        true
    }
    pub fn send_payload(&self, kind: &str, payload: impl AsRef<[u8]>, request_id: u64) -> bool {
        self.enqueue(wire::encode_envelope(
            kind,
            payload,
            request_id,
            self.compression(),
        ))
    }
    pub fn send<M: prost::Message>(&self, kind: &str, payload: &M, request_id: u64) -> bool {
        self.send_payload(kind, payload.encode_to_vec(), request_id)
    }
    pub fn queue_pong(&self, payload: pb::PongPayload, request_id: u64) {
        let mut queue = self.outbound.lock();
        if !self.is_closed() && queue.pongs.len() < PONG_QUEUE_CAPACITY {
            queue.pongs.push_back(QueuedPong {
                payload,
                request_id,
            });
        }
        drop(queue);
        self.notify.notify_one();
    }
    pub fn allow_sync_response(&self, now: Instant) -> bool {
        let mut queue = self.outbound.lock();
        if self.is_closed()
            || queue.messages.len() >= SEND_QUEUE_CAPACITY
            || queue
                .last_sync
                .is_some_and(|last| now.duration_since(last) < SYNC_RESPONSE_INTERVAL)
        {
            return false;
        }
        queue.last_sync = Some(now);
        true
    }
    pub fn close(&self, code: u16, reason: &'static str) {
        let mut queue = self.outbound.lock();
        if !self.closed.swap(true, Ordering::AcqRel) {
            queue.close = Some((code, reason));
        }
        drop(queue);
        self.notify.notify_one();
    }
    pub fn hard_close(&self) {
        self.close(0, "");
        self.aborted.store(true, Ordering::Release);
        self.abort.notify_one();
        self.notify.notify_one();
    }
    pub fn take_message(&self) -> Option<Bytes> {
        let mut queue = self.outbound.lock();
        let data = queue.messages.pop_front()?;
        let data = if self.framed.load(Ordering::Relaxed) {
            let header = crate::websocket::header_len(&data);
            data.slice(header..)
        } else {
            data
        };
        queue.queued_bytes -= data.len();
        Some(data)
    }
    pub fn take_pong(&self, server: &Server) -> Option<Bytes> {
        let mut pong = self.outbound.lock().pongs.pop_front()?;
        pong.payload.server_send_time = server.now_ms();
        Some(wire::encode_envelope(
            MSG_TYPE_PONG,
            wire::encode_pong(&pong.payload),
            pong.request_id,
            self.compression(),
        ))
    }
}

#[derive(Default)]
pub(crate) struct RateWindow {
    start: Option<Instant>,
    count: usize,
    pub(crate) notified: bool,
}
impl RateWindow {
    pub(crate) fn accept(&mut self, now: Instant) -> bool {
        if self
            .start
            .is_none_or(|start| now.duration_since(start) >= MESSAGE_RATE_WINDOW)
        {
            self.start = Some(now);
            self.count = 0;
            self.notified = false;
        }
        if self.count >= MAX_MESSAGES_PER_WINDOW {
            return false;
        }
        self.count += 1;
        true
    }
}

pub async fn run_connection<S>(server: Arc<Server>, client: Arc<Client>, socket: WebSocketStream<S>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sink, mut stream) = socket.split();
    let writer_server = server.clone();
    let writer_client = client.clone();
    let mut writer = tokio::spawn(async move {
        let client = writer_client;
        let mut next_ping = TokioInstant::now() + PING_INTERVAL;
        let mut pending = 0usize;
        loop {
            if client.aborted.load(Ordering::Acquire) {
                break;
            }
            if client.peer_closed.load(Ordering::Acquire) {
                let _ = timeout(WRITE_TIMEOUT, sink.flush()).await;
                break;
            }
            // Every regular frame yields to all queued clock samples and due control pings.
            let message = if let Some(data) = client.take_pong(&writer_server) {
                Some(Message::Binary(data))
            } else if TokioInstant::now() >= next_ping {
                next_ping = TokioInstant::now() + PING_INTERVAL;
                client
                    .last_ping_sent
                    .store(writer_server.now_ms(), Ordering::Relaxed);
                Some(Message::Ping(Bytes::new()))
            } else {
                client.take_message().map(Message::Binary)
            };
            if let Some(message) = message {
                let written = timeout(WRITE_TIMEOUT, async {
                    if let Message::Binary(data) = &message
                        && data.len() > 32 * 1024
                    {
                        // Fragment large snapshots to respect the bounded transport write buffer.
                        for offset in (0..data.len()).step_by(32 * 1024) {
                            let end = (offset + 32 * 1024).min(data.len());
                            let opcode = if offset == 0 {
                                Data::Binary
                            } else {
                                Data::Continue
                            };
                            sink.feed(Message::Frame(Frame::message(
                                data.slice(offset..end),
                                OpCode::Data(opcode),
                                end == data.len(),
                            )))
                            .await?;
                        }
                    } else {
                        sink.feed(message).await?;
                    }
                    Ok::<_, tokio_tungstenite::tungstenite::Error>(())
                })
                .await;
                if !matches!(written, Ok(Ok(()))) {
                    break;
                }
                pending += 1;
                let empty = {
                    let queue = client.outbound.lock();
                    queue.messages.is_empty() && queue.pongs.is_empty()
                };
                if empty || pending >= 32 {
                    if !matches!(timeout(WRITE_TIMEOUT, sink.flush()).await, Ok(Ok(()))) {
                        break;
                    }
                    pending = 0;
                }
                continue;
            }
            if client.is_closed() {
                let close = client.outbound.lock().close;
                let frame = close.and_then(|(code, reason)| {
                    (code != 0).then(|| CloseFrame {
                        code: CloseCode::from(code),
                        reason: reason.into(),
                    })
                });
                let _ = timeout(WRITE_TIMEOUT, sink.send(Message::Close(frame))).await;
                break;
            }
            tokio::select! { biased;
                _ = client.abort.notified() => break,
                _ = client.notify.notified() => {},
                _ = tokio::time::sleep_until(next_ping) => {},
            }
            // Reading a peer control ping schedules Tungstenite's automatic pong.
            if !matches!(timeout(WRITE_TIMEOUT, sink.flush()).await, Ok(Ok(()))) {
                break;
            }
        }
        client.hard_close();
    });
    let mut deadline = TokioInstant::now() + READ_TIMEOUT;
    let mut rate = RateWindow::default();
    loop {
        let next = tokio::select! { biased;
            _ = client.abort.notified() => break,
            next = timeout_at(deadline, stream.next()) => next,
        };
        let received_at = server.now_ms();
        let message = match next {
            Ok(Some(Ok(message))) => message,
            _ => break,
        };
        match message {
            Message::Binary(data) => {
                if !rate.accept(Instant::now()) {
                    if !rate.notified {
                        rate.notified = true;
                        client.send(
                            MSG_TYPE_ERROR,
                            &pb::ErrorPayload {
                                code: "rate_limited".into(),
                                message: "Too many messages".into(),
                            },
                            0,
                        );
                    }
                    continue;
                }
                deadline = TokioInstant::now() + READ_TIMEOUT;
                server.handle_message(&client, data, received_at).await;
            }
            Message::Text(data) => {
                if !rate.accept(Instant::now()) {
                    if !rate.notified {
                        rate.notified = true;
                        client.send(
                            MSG_TYPE_ERROR,
                            &pb::ErrorPayload {
                                code: "rate_limited".into(),
                                message: "Too many messages".into(),
                            },
                            0,
                        );
                    }
                    continue;
                }
                deadline = TokioInstant::now() + READ_TIMEOUT;
                server
                    .handle_message(
                        &client,
                        Bytes::copy_from_slice(data.as_bytes()),
                        received_at,
                    )
                    .await;
            }
            Message::Pong(_) => {
                let sent = client.last_ping_sent.load(Ordering::Relaxed);
                if sent > 0 {
                    client
                        .rtt_ms
                        .store(received_at.saturating_sub(sent).max(1), Ordering::Relaxed);
                }
                deadline = TokioInstant::now() + READ_TIMEOUT;
            }
            Message::Ping(_) => {
                client.notify.notify_one();
            }
            Message::Close(_) => {
                client.peer_closed.store(true, Ordering::Release);
                client.notify.notify_one();
                let _ = timeout(WRITE_TIMEOUT, &mut writer).await;
                break;
            }
            Message::Frame(_) => {}
        }
    }
    client.hard_close();
    server.remove_client(&client).await;
    writer.abort();
    if !writer.is_finished() {
        let _ = writer.await;
    }
}

pub fn broadcast_with(clients: &[Arc<Client>], kind: &str, encode: impl Fn(&Client) -> Bytes) {
    let mut variants: Vec<(bool, UaTier, &str, Bytes)> = Vec::new();
    for client in clients {
        let title = if matches!(client.tier, UaTier::Advert | UaTier::Rickroll) {
            client.policy.advert_title.as_str()
        } else {
            ""
        };
        let compression = client.compression();
        let data = if let Some((_, _, _, data)) = variants
            .iter()
            .find(|(c, t, a, _)| *c == compression && *t == client.tier && *a == title)
        {
            data.clone()
        } else {
            let data = crate::websocket::frame(&wire::encode_envelope(
                kind,
                encode(client),
                0,
                compression,
            ));
            variants.push((compression, client.tier, title, data.clone()));
            data
        };
        client.enqueue_frame(data);
    }
}
pub fn broadcast<M: prost::Message>(clients: &[Arc<Client>], kind: &str, payload: &M) {
    let payload: Bytes = payload.encode_to_vec().into();
    broadcast_with(clients, kind, |_| payload.clone());
}
