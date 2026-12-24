//! Drives handlers directly, or a listening server through real sockets.
#![allow(dead_code)]

use bytes::Bytes;
use futures_util::StreamExt;
use metroserver::{
    client::Client,
    config::*,
    policy::{UaPolicy, UaTier},
    server::{Room, Server},
    state::{Queue, TrackRecord},
    store::Store,
    wire::{self, DecodedRequest, pb},
};
use prost::Message;
use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{Message as Frame, client::IntoClientRequest},
};

/// The request ID that `raw` and `send` attach and `error` expects back.
pub const REQUEST_ID: u64 = 91;
pub const LOCAL: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

pub fn server_with(policy: UaPolicy) -> Arc<Server> {
    Server::new(
        Config::from_lookup(|_| None).unwrap(),
        Arc::new(Store::open_in_memory().unwrap()),
        policy,
    )
}
pub fn server() -> Arc<Server> {
    server_with(UaPolicy::default())
}
pub fn client_from(s: &Server, id: &str, tier: UaTier, source: IpAddr) -> Arc<Client> {
    static NEXT: AtomicU64 = AtomicU64::new(1_000_000);
    let connection_id = NEXT.fetch_add(1, Ordering::Relaxed);
    let policy = s.policy.read().clone();
    let client = Client::new(connection_id, id.into(), source, policy, tier);
    assert!(s.register(&client));
    client
}
pub fn client(s: &Server, id: &str, tier: UaTier) -> Arc<Client> {
    client_from(s, id, tier, LOCAL)
}
pub async fn raw(s: &Server, c: &Arc<Client>, kind: &str, payload: impl AsRef<[u8]>) {
    let payload = payload.as_ref().to_vec();
    let message = wire::encode_envelope(kind, payload, REQUEST_ID, false);
    s.handle_message(c, message, s.now_ms()).await;
}
pub async fn send<M: Message>(s: &Server, c: &Arc<Client>, kind: &str, payload: M) {
    raw(s, c, kind, payload.encode_to_vec()).await;
}
pub fn next(c: &Client) -> DecodedRequest {
    wire::decode_request(c.take_message().expect("expected a message")).unwrap()
}
pub fn typed<M: Message + Default>(c: &Client, kind: &str) -> M {
    let message = next(c);
    assert_eq!(message.msg_type, kind);
    message.decode_payload().unwrap()
}
pub fn pong(c: &Client) -> pb::PongPayload {
    wire::decode_request(c.take_pong(1).expect("expected a pong"))
        .unwrap()
        .decode_payload()
        .unwrap()
}
pub fn error(c: &Client, code: &str, text: &str) {
    let message = next(c);
    assert_eq!(message.msg_type, MSG_TYPE_ERROR);
    assert_eq!(message.request_id, REQUEST_ID);
    let p: pb::ErrorPayload = message.decode_payload().unwrap();
    assert_eq!((p.code.as_str(), p.message.as_str()), (code, text));
    assert!(c.take_message().is_none());
}
pub fn drain(c: &Client) -> Vec<String> {
    std::iter::from_fn(|| c.take_message())
        .map(|bytes| wire::decode_request(bytes).unwrap().msg_type)
        .collect()
}
pub fn track(id: &str) -> pb::TrackInfo {
    pb::TrackInfo {
        id: id.into(),
        ..Default::default()
    }
}
pub fn record(id: &str) -> Arc<TrackRecord> {
    TrackRecord::sanitized(track(id)).unwrap()
}
pub fn records(ids: &[&str]) -> Queue {
    ids.iter().map(|id| record(id)).collect()
}
pub fn ids(queue: &[pb::TrackInfo]) -> Vec<&str> {
    queue.iter().map(|track| track.id.as_str()).collect()
}
pub async fn negotiate(s: &Server, c: &Arc<Client>, features: &[&str]) -> pb::ServerCapabilities {
    let capabilities = pb::ClientCapabilities {
        supports_protobuf: true,
        features: features.iter().map(|name| (*name).into()).collect(),
        ..Default::default()
    };
    send(s, c, MSG_TYPE_CLIENT_CAPABILITIES, capabilities).await;
    typed(c, MSG_TYPE_SERVER_CAPABILITIES)
}
pub async fn create(s: &Server, host: &Arc<Client>) -> pb::RoomCreatedPayload {
    let username = " Host ".into();
    send(
        s,
        host,
        MSG_TYPE_CREATE_ROOM,
        pb::CreateRoomPayload { username },
    )
    .await;
    typed(host, MSG_TYPE_ROOM_CREATED)
}
pub async fn ask_to_join(s: &Server, guest: &Arc<Client>, room: &Room) {
    let p = pb::JoinRoomPayload {
        room_code: room.code.to_lowercase(),
        username: " Guest ".into(),
    };
    send(s, guest, MSG_TYPE_JOIN_ROOM, p).await;
}
pub async fn approve(s: &Server, host: &Arc<Client>, user_id: String) {
    send(
        s,
        host,
        MSG_TYPE_APPROVE_JOIN,
        pb::ApproveJoinPayload { user_id },
    )
    .await;
}
pub async fn join(
    s: &Server,
    host: &Arc<Client>,
    guest: &Arc<Client>,
    room: &Room,
) -> pb::JoinApprovedPayload {
    ask_to_join(s, guest, room).await;
    let request: pb::JoinRequestPayload = typed(host, MSG_TYPE_JOIN_REQUEST);
    assert_eq!(request.username, "Guest");
    if guest.has_feature(FEATURE_REQUEST_ID) {
        assert_eq!(next(guest).msg_type, MSG_TYPE_ACK);
    }
    approve(s, host, guest.id()).await;
    let approved = typed(guest, MSG_TYPE_JOIN_APPROVED);
    let _: pb::UserJoinedPayload = typed(host, MSG_TYPE_USER_JOINED);
    drain(guest);
    approved
}
pub async fn reconnect(s: &Server, c: &Arc<Client>, session_token: &str) {
    let session_token = session_token.into();
    send(
        s,
        c,
        MSG_TYPE_RECONNECT,
        pb::ReconnectPayload { session_token },
    )
    .await;
}
pub async fn suggest(s: &Server, c: &Arc<Client>, id: &str) {
    let track_info = Some(track(id));
    send(
        s,
        c,
        MSG_TYPE_SUGGEST_TRACK,
        pb::SuggestTrackPayload { track_info },
    )
    .await;
}
pub async fn action(s: &Server, host: &Arc<Client>, payload: pb::PlaybackActionPayload) {
    send(s, host, MSG_TYPE_PLAYBACK_ACTION, payload).await;
}

/// A room with a host and a guest, both allowed to host.
pub struct Fixture {
    pub s: Arc<Server>,
    pub room: Arc<Room>,
    pub host: Arc<Client>,
    pub guest: Arc<Client>,
    pub host_token: String,
    pub guest_token: String,
}
pub async fn room_fixture() -> Fixture {
    let s = server();
    let host = client(&s, "host", UaTier::Allow);
    let host_token = create(&s, &host).await.session_token;
    let room = host.room().unwrap();
    let guest = client(&s, "guest", UaTier::Allow);
    let guest_token = join(&s, &host, &guest, &room).await.session_token;
    Fixture {
        s,
        room,
        host,
        guest,
        host_token,
        guest_token,
    }
}

pub struct Running {
    pub server: Arc<Server>,
    address: SocketAddr,
    task: JoinHandle<()>,
}
impl Running {
    pub async fn start(policy: UaPolicy, token: &str) -> Self {
        let mut config = Config::from_lookup(|_| None).unwrap();
        config.ua_admin_token = token.into();
        let store = Arc::new(Store::open_in_memory().unwrap());
        let server = Server::new(config, store, policy);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(server.clone().serve(listener));
        Self {
            server,
            address,
            task,
        }
    }
    pub async fn connect(&self, ua: &str) -> WebSocketStream<TcpStream> {
        let mut request = format!("ws://{}/ws", self.address)
            .into_client_request()
            .unwrap();
        let headers = request.headers_mut();
        headers.insert("user-agent", ua.parse().unwrap());
        let stream = TcpStream::connect(self.address).await.unwrap();
        client_async(request, stream).await.unwrap().0
    }
    pub async fn request(&self, method: &str, path: &str, headers: &str) -> String {
        let mut stream = TcpStream::connect(self.address).await.unwrap();
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n{headers}\r\n",
            self.address
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        within(stream.read_to_string(&mut response)).await.unwrap();
        response
    }
    pub async fn stop(self) {
        self.server.begin_shutdown();
        self.server.drain_clients().await;
        within(self.task).await.unwrap();
        self.server.save_state().await.unwrap();
    }
}
pub async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(3), future)
        .await
        .expect("timed out")
}
pub async fn next_frame(socket: &mut WebSocketStream<TcpStream>) -> Frame {
    within(socket.next()).await.unwrap().unwrap()
}
pub async fn next_message(socket: &mut WebSocketStream<TcpStream>) -> DecodedRequest {
    loop {
        if let Frame::Binary(bytes) = next_frame(socket).await {
            return wire::decode_request(bytes).unwrap();
        }
    }
}
pub fn binary<M: Message>(kind: &str, payload: &M, request_id: u64) -> Frame {
    let payload = Bytes::from(payload.encode_to_vec());
    Frame::Binary(wire::encode_envelope(kind, payload, request_id, false))
}
