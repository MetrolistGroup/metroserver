use crate::{
    client::run_connection,
    config::*,
    policy::UaTier,
    server::Server,
    wire::{self, pb},
};
use bytes::Bytes;
use futures_util::SinkExt;
use http::{HeaderMap, Method, Request, Response, StatusCode, header};
use http_body_util::Full;
use hyper::{body::Incoming, service::service_fn};
use hyper_util::rt::TokioIo;
use sha2::{Digest, Sha256};
use std::{
    convert::Infallible,
    future::Future,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};
use subtle::ConstantTimeEq;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    time::{Instant, Sleep},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message,
        handshake::derive_accept_key,
        protocol::{CloseFrame, Role, WebSocketConfig, frame::coding::CloseCode},
    },
};

type Body = Full<Bytes>;
fn response(
    status: StatusCode,
    content_type: &'static str,
    body: impl Into<Bytes>,
) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, content_type)
        .body(Full::new(body.into()))
        .unwrap()
}
fn plain(status: StatusCode, body: impl Into<Bytes>) -> Response<Body> {
    let mut response = response(status, "text/plain; charset=utf-8", body);
    response.headers_mut().insert(
        "x-content-type-options",
        header::HeaderValue::from_static("nosniff"),
    );
    response
}
fn upgrade_error(status: StatusCode) -> Response<Body> {
    let mut response = plain(
        status,
        format!("{}\n", status.canonical_reason().unwrap_or("Error")),
    );
    response.headers_mut().insert(
        header::SEC_WEBSOCKET_VERSION,
        header::HeaderValue::from_static("13"),
    );
    if status == StatusCode::UPGRADE_REQUIRED {
        response.headers_mut().insert(
            header::UPGRADE,
            header::HeaderValue::from_static("websocket"),
        );
    }
    response
}
fn tokens(headers: &HeaderMap, name: header::HeaderName, expected: &str) -> bool {
    headers
        .get_all(name)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|token| {
            token
                .trim_matches([' ', '\t'])
                .eq_ignore_ascii_case(expected)
        })
}
fn valid_key(key: &str) -> bool {
    let bytes = key
        .bytes()
        .filter(|b| !matches!(b, b'\r' | b'\n'))
        .collect::<Vec<_>>();
    bytes.len() == 24
        && bytes.ends_with(b"==")
        && bytes[..22]
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/'))
}
fn origin_host(origin: &str) -> Option<&str> {
    if origin.bytes().any(|b| b < 32 || b == 127) {
        return None;
    }
    let rest = if let Some(rest) = origin.strip_prefix("//") {
        rest
    } else {
        let (scheme, rest) = origin.split_once("://")?;
        if !scheme.as_bytes().first()?.is_ascii_alphabetic()
            || !scheme
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
        {
            return None;
        }
        rest
    };
    let authority = rest.split(['/', '?', '#']).next()?;
    let authority = authority.rsplit('@').next()?;
    // Go rejects malformed percent escapes even outside the authority.
    let mut bytes = origin.bytes();
    while let Some(b) = bytes.next() {
        if b == b'%'
            && !(bytes.next().is_some_and(|b| b.is_ascii_hexdigit())
                && bytes.next().is_some_and(|b| b.is_ascii_hexdigit()))
        {
            return None;
        }
    }
    if authority.contains([' ', '\\']) || authority.is_empty() {
        return None;
    }
    if let Some((_, port)) = authority.rsplit_once(':')
        && !authority.ends_with(']')
        && !port.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    Some(authority)
}
pub fn validate_upgrade<B>(request: &Request<B>) -> Result<(), StatusCode> {
    let headers = request.headers();
    if !tokens(headers, header::CONNECTION, "upgrade") {
        return Err(StatusCode::BAD_REQUEST);
    }
    if !tokens(headers, header::UPGRADE, "websocket") {
        return Err(StatusCode::UPGRADE_REQUIRED);
    }
    if request.method() != Method::GET {
        return Err(StatusCode::METHOD_NOT_ALLOWED);
    }
    if !tokens(headers, header::SEC_WEBSOCKET_VERSION, "13") {
        return Err(StatusCode::BAD_REQUEST);
    }
    if let Some(origin) = headers.get(header::ORIGIN) {
        let origin = origin.to_str().ok().and_then(origin_host);
        let host = request
            .uri()
            .authority()
            .map(|a| a.as_str())
            .or_else(|| headers.get(header::HOST).and_then(|v| v.to_str().ok()))
            .unwrap_or("");
        if !origin.is_some_and(|origin| origin.eq_ignore_ascii_case(host)) {
            return Err(StatusCode::FORBIDDEN);
        }
    }
    let key = headers
        .get(header::SEC_WEBSOCKET_KEY)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !valid_key(key) {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(())
}

struct Reservation {
    server: Arc<Server>,
    source: String,
}
impl Reservation {
    fn acquire(server: Arc<Server>, source: String) -> Result<Self, Response<Body>> {
        {
            let mut registry = server.registry.write();
            if server.shutting_down.load(Ordering::Acquire) {
                return Err(plain(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server restarting\n",
                ));
            }
            if registry.clients.len() >= MAX_CLIENTS {
                return Err(plain(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server at connection capacity\n",
                ));
            }
            let count = registry.sources.entry(source.clone()).or_default();
            if *count >= MAX_CONNECTIONS_PER_SOURCE {
                return Err(plain(
                    StatusCode::TOO_MANY_REQUESTS,
                    "too many connections\n",
                ));
            }
            *count += 1;
            if registry.slots >= MAX_CLIENTS {
                release_source(&mut registry.sources, &source);
                return Err(plain(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server at connection capacity\n",
                ));
            }
            registry.slots += 1;
        }
        Ok(Self { server, source })
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        let mut registry = self.server.registry.write();
        registry.slots -= 1;
        release_source(&mut registry.sources, &self.source);
    }
}
fn release_source(sources: &mut std::collections::HashMap<String, usize>, source: &str) {
    if let Some(count) = sources.get_mut(source) {
        *count -= 1;
        if *count == 0 {
            sources.remove(source);
        }
    }
}
fn websocket_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .read_buffer_size(4096)
        .write_buffer_size(4096)
        .max_write_buffer_size(64 * 1024)
        .max_message_size(Some(MAX_READ_MESSAGE_SIZE))
        .max_frame_size(Some(MAX_READ_MESSAGE_SIZE))
}
impl Server {
    async fn route(
        self: Arc<Self>,
        mut request: Request<Incoming>,
        peer: SocketAddr,
        upgraded: Arc<AtomicBool>,
        admin_digest: Option<[u8; 32]>,
    ) -> Result<Response<Body>, Infallible> {
        let response = match request.uri().path() {
            "/health" => response(StatusCode::OK, "application/json", "{\"status\":\"ok\"}\n"),
            "/uas" if admin_digest.is_some() => {
                if request.method() != Method::GET {
                    let mut response =
                        plain(StatusCode::METHOD_NOT_ALLOWED, "method not allowed\n");
                    response
                        .headers_mut()
                        .insert(header::ALLOW, header::HeaderValue::from_static("GET"));
                    response
                } else {
                    let token = request
                        .headers()
                        .get(header::AUTHORIZATION)
                        .map(|h| h.as_bytes())
                        .unwrap_or_default();
                    let token = token.strip_prefix(b"Bearer ").unwrap_or(token);
                    let supplied: [u8; 32] = Sha256::digest(token).into();
                    if !bool::from(supplied.ct_eq(&admin_digest.unwrap())) {
                        plain(StatusCode::UNAUTHORIZED, "unauthorized\n")
                    } else {
                        let store = self.store.clone();
                        match tokio::task::spawn_blocking(move || store.user_agent_counts()).await {
                            Ok(Ok(counts)) => match serde_json::to_vec(&counts) {
                                Ok(mut bytes) => {
                                    bytes.push(b'\n');
                                    response(StatusCode::OK, "application/json", bytes)
                                }
                                Err(_) => plain(
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    "failed to read User-Agent database\n",
                                ),
                            },
                            _ => plain(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                "failed to read User-Agent database\n",
                            ),
                        }
                    }
                }
            }
            "/ws" => {
                let source = extract_request_source(
                    &peer.to_string(),
                    request
                        .headers()
                        .get("cf-connecting-ip")
                        .and_then(|h| h.to_str().ok()),
                    &self.config.trusted_proxies,
                );
                let reservation = match Reservation::acquire(self.clone(), source.clone()) {
                    Ok(reservation) => reservation,
                    Err(response) => return Ok(response),
                };
                if let Err(status) = validate_upgrade(&request) {
                    return Ok(upgrade_error(status));
                }
                let key = request.headers().get(header::SEC_WEBSOCKET_KEY).unwrap();
                let accept = derive_accept_key(key.as_bytes());
                let ua = request
                    .headers()
                    .get(header::USER_AGENT)
                    .map(|h| String::from_utf8_lossy(h.as_bytes()).into_owned())
                    .unwrap_or_default();
                let upgrade = hyper::upgrade::on(&mut request);
                let server = self.clone();
                tokio::spawn(async move {
                    let _reservation = reservation;
                    let Ok(upgraded) = upgrade.await else {
                        return;
                    };
                    let mut socket = WebSocketStream::from_raw_socket(
                        TextAsBinary::new(TokioIo::new(upgraded)),
                        Role::Server,
                        Some(websocket_config()),
                    )
                    .await;
                    let client = server.new_client(source, &ua);
                    if let Err(failure) = server.store.record_user_agent_async(&ua).await {
                        tracing::warn!(%failure, "Failed to record User-Agent");
                    }
                    if client.tier == UaTier::Block {
                        let payload = wire::encode_error(&pb::ErrorPayload {
                            code: "blocked_client".into(),
                            message: BLOCKED_CLIENT_MESSAGE.into(),
                        });
                        let message = wire::encode_envelope(MSG_TYPE_ERROR, payload, 0, false);
                        let _ = tokio::time::timeout(WRITE_TIMEOUT, async {
                            socket.send(Message::Binary(message)).await?;
                            socket
                                .send(Message::Close(Some(CloseFrame {
                                    code: CloseCode::Policy,
                                    reason: BLOCK_CLOSE_REASON.into(),
                                })))
                                .await
                        })
                        .await;
                        return;
                    }
                    {
                        let mut registry = server.registry.write();
                        if server.shutting_down.load(Ordering::Acquire)
                            || registry.clients.len() >= MAX_CLIENTS
                        {
                            return;
                        }
                        registry
                            .clients
                            .insert(client.connection_id, client.clone());
                    }
                    run_connection(server, client, socket).await;
                });
                upgraded.store(true, Ordering::Release);
                Response::builder()
                    .status(StatusCode::SWITCHING_PROTOCOLS)
                    .header(header::CONNECTION, "Upgrade")
                    .header(header::UPGRADE, "websocket")
                    .header(header::SEC_WEBSOCKET_ACCEPT, accept)
                    .body(Full::new(Bytes::new()))
                    .unwrap()
            }
            _ => plain(StatusCode::NOT_FOUND, "404 page not found\n"),
        };
        Ok(response)
    }
    pub async fn serve(self: Arc<Self>, listener: TcpListener) -> io::Result<()> {
        let admin_digest = (!self.config.ua_admin_token.is_empty())
            .then(|| Sha256::digest(self.config.ua_admin_token.as_bytes()).into());
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let stop = self.stopped.notified();
            tokio::pin!(stop);
            stop.as_mut().enable();
            if self.shutting_down.load(Ordering::Acquire) {
                break;
            }
            tokio::select! { biased;
                _ = &mut stop => { if self.shutting_down.load(Ordering::Acquire) { break; } },
                Some(_) = connections.join_next(), if !connections.is_empty() => {},
                accepted = listener.accept() => {
                    let (stream, peer) = accepted?; stream.set_nodelay(true)?;
                    let server = self.clone();
                    connections.spawn(async move {
                        let upgraded = Arc::new(AtomicBool::new(false));
                        let timing = Arc::new(parking_lot::Mutex::new(HeaderTiming { first: true, waiting: false, deadline: Instant::now() + READ_TIMEOUT }));
                        let io = HttpIo::new(stream, upgraded.clone(), timing.clone());
                        let service_server = server.clone();
                        let service = service_fn(move |request| service_server.clone().route(request, peer, upgraded.clone(), admin_digest));
                        let mut builder = hyper::server::conn::http1::Builder::new();
                        builder.timer(HeaderTimer(timing)).header_read_timeout(READ_TIMEOUT).max_buf_size(MAX_HEADER_BYTES);
                        let connection = builder.serve_connection(TokioIo::new(io), service).with_upgrades();
                        tokio::pin!(connection);
                        let stop = server.stopped.notified(); tokio::pin!(stop); stop.as_mut().enable();
                        if server.shutting_down.load(Ordering::Acquire) { connection.as_mut().graceful_shutdown(); }
                        tokio::select! {
                            _ = &mut connection => {},
                            _ = &mut stop => { connection.as_mut().graceful_shutdown(); let _ = tokio::time::timeout(HTTP_SHUTDOWN_TIMEOUT, &mut connection).await; },
                        }
                    });
                }
            }
        }
        let _ = tokio::time::timeout(HTTP_SHUTDOWN_TIMEOUT, async {
            while connections.join_next().await.is_some() {}
        })
        .await;
        Ok(())
    }
}

// Hyper owns HTTP deadlines; an upgrade disables them before WebSocket IO begins.
struct HttpIo {
    stream: TcpStream,
    upgraded: Arc<AtomicBool>,
    read: Pin<Box<Sleep>>,
    timing: Arc<parking_lot::Mutex<HeaderTiming>>,
    write: Option<Pin<Box<Sleep>>>,
}
impl HttpIo {
    fn new(
        stream: TcpStream,
        upgraded: Arc<AtomicBool>,
        timing: Arc<parking_lot::Mutex<HeaderTiming>>,
    ) -> Self {
        Self {
            stream,
            upgraded,
            read: Box::pin(tokio::time::sleep(READ_TIMEOUT)),
            timing,
            write: None,
        }
    }
}
impl AsyncRead for HttpIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.upgraded.load(Ordering::Acquire) {
            let deadline = self.timing.lock().deadline;
            self.read.as_mut().reset(deadline);
            if self.read.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "HTTP read timeout",
                )));
            }
        }
        let before = buf.filled().len();
        let result = Pin::new(&mut self.stream).poll_read(cx, buf);
        if result.is_ready() && buf.filled().len() > before {
            let mut timing = self.timing.lock();
            if timing.waiting {
                timing.waiting = false;
                timing.deadline = Instant::now() + READ_TIMEOUT;
            }
        }
        result
    }
}
impl AsyncWrite for HttpIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if !self.upgraded.load(Ordering::Acquire) {
            let timer = self
                .write
                .get_or_insert_with(|| Box::pin(tokio::time::sleep(WRITE_TIMEOUT)));
            if timer.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "HTTP write timeout",
                )));
            }
        }
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.stream).poll_flush(cx);
        if result.is_ready() {
            self.write = None;
        }
        result
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

// Go dispatches arbitrary text-frame bytes as protobuf without UTF-8 validation.
// Rewrite only the opcode; Tungstenite still validates framing, masking and limits.
struct TextAsBinary<S> {
    inner: S,
    header: [u8; 14],
    used: usize,
    required: usize,
    remaining: u64,
}
impl<S> TextAsBinary<S> {
    fn new(inner: S) -> Self {
        Self {
            inner,
            header: [0; 14],
            used: 0,
            required: 2,
            remaining: 0,
        }
    }
    fn rewrite(&mut self, data: &mut [u8]) {
        let mut offset = 0;
        while offset < data.len() {
            if self.remaining > 0 {
                let size = self.remaining.min((data.len() - offset) as u64) as usize;
                self.remaining -= size as u64;
                offset += size;
                continue;
            }
            if self.used == 0 && data[offset] & 15 == 1 {
                data[offset] = data[offset] & 0xf0 | 2;
            }
            self.header[self.used] = data[offset];
            self.used += 1;
            offset += 1;
            if self.used == 2 {
                let extended = match self.header[1] & 127 {
                    126 => 2,
                    127 => 8,
                    _ => 0,
                };
                self.required = 2 + extended + if self.header[1] & 128 != 0 { 4 } else { 0 };
            }
            if self.used == self.required {
                self.remaining = match self.header[1] & 127 {
                    126 => u16::from_be_bytes(self.header[2..4].try_into().unwrap()) as u64,
                    127 => u64::from_be_bytes(self.header[2..10].try_into().unwrap()),
                    length => u64::from(length),
                };
                self.used = 0;
                self.required = 2;
            }
        }
    }
}
impl<S: AsyncRead + Unpin> AsyncRead for TextAsBinary<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let result = Pin::new(&mut self.inner).poll_read(cx, buf);
        if matches!(result, Poll::Ready(Ok(()))) {
            self.rewrite(&mut buf.filled_mut()[before..]);
        }
        result
    }
}
impl<S: AsyncWrite + Unpin> AsyncWrite for TextAsBinary<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, bytes)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

struct HeaderTiming {
    first: bool,
    waiting: bool,
    deadline: Instant,
}
#[derive(Clone)]
struct HeaderTimer(Arc<parking_lot::Mutex<HeaderTiming>>);
struct HeaderSleep {
    timing: Arc<parking_lot::Mutex<HeaderTiming>>,
    sleep: Pin<Box<Sleep>>,
}
impl Future for HeaderSleep {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let deadline = self.timing.lock().deadline;
        self.sleep.as_mut().reset(deadline);
        self.sleep.as_mut().poll(cx)
    }
}
impl hyper::rt::Sleep for HeaderSleep {}
impl hyper::rt::Timer for HeaderTimer {
    fn sleep(&self, _duration: std::time::Duration) -> Pin<Box<dyn hyper::rt::Sleep>> {
        self.sleep_until(std::time::Instant::now())
    }
    fn sleep_until(&self, _deadline: std::time::Instant) -> Pin<Box<dyn hyper::rt::Sleep>> {
        let deadline = {
            let mut timing = self.0.lock();
            // Go allows 120 seconds between requests, then 60 for the whole read.
            timing.waiting = !timing.first;
            if !timing.first {
                timing.deadline = Instant::now() + IDLE_TIMEOUT;
            }
            timing.first = false;
            timing.deadline
        };
        Box::pin(HeaderSleep {
            timing: self.0.clone(),
            sleep: Box::pin(tokio::time::sleep_until(deadline)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_opcode_adapter_preserves_payload_and_mask_at_every_chunk_boundary() {
        let mut frame = vec![0x81, 0xfe, 1, 44, 1, 2, 3, 4];
        frame.extend(std::iter::repeat_n(0x81, 300));
        frame.extend([0x89, 0x80, 5, 6, 7, 8]);
        frame.extend([0x81, 0x81, 9, 10, 11, 12, 0xff]);
        let mut expected = frame.clone();
        expected[0] = 0x82;
        expected[314] = 0x82;
        for chunk in [1, 2, 3, 5, 7, 64, 4096] {
            let mut adapter = TextAsBinary::new(());
            let mut actual = frame.clone();
            for bytes in actual.chunks_mut(chunk) {
                adapter.rewrite(bytes);
            }
            assert_eq!(actual, expected);
        }
    }
}
