use crate::{config::*, server::Server, websocket};
use bytes::Bytes;
use http::{
    HeaderMap, Method, Request, Response, StatusCode, Uri,
    header::{self, HeaderName, HeaderValue},
};
use http_body_util::Full;
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use std::{
    convert::Infallible,
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;

type Body = Full<Bytes>;

fn response(
    status: StatusCode,
    content_type: &'static str,
    body: impl Into<Bytes>,
) -> Response<Body> {
    let mut response = Response::new(Full::new(body.into()));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
}
fn plain(status: StatusCode, body: impl Into<Bytes>) -> Response<Body> {
    with_header(
        response(status, "text/plain; charset=utf-8", body),
        header::X_CONTENT_TYPE_OPTIONS,
        "nosniff",
    )
}
fn with_header(
    mut response: Response<Body>,
    name: HeaderName,
    value: &'static str,
) -> Response<Body> {
    response
        .headers_mut()
        .insert(name, HeaderValue::from_static(value));
    response
}

fn has_token(headers: &HeaderMap, name: HeaderName, expected: &str) -> bool {
    headers
        .get_all(name)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|token| token.trim().eq_ignore_ascii_case(expected))
}
/// Native clients send no `Origin`. A browser may only connect from a page on this host.
fn origin_allowed<B>(request: &Request<B>) -> bool {
    let Some(origin) = request.headers().get(header::ORIGIN) else {
        return true;
    };
    let origin = origin.to_str().ok().and_then(|o| o.parse::<Uri>().ok());
    let origin = origin
        .as_ref()
        .filter(|origin| origin.scheme().is_some())
        .and_then(Uri::authority);
    let host = request
        .uri()
        .authority()
        .map(|authority| authority.as_str())
        .or_else(|| request.headers().get(header::HOST)?.to_str().ok());
    origin
        .zip(host)
        .is_some_and(|(origin, host)| origin.as_str().eq_ignore_ascii_case(host))
}
/// Returns the value for `Sec-WebSocket-Accept`.
pub fn validate_upgrade<B>(request: &Request<B>) -> Result<String, StatusCode> {
    let headers = request.headers();
    if !has_token(headers, header::CONNECTION, "upgrade") {
        return Err(StatusCode::BAD_REQUEST);
    }
    if !has_token(headers, header::UPGRADE, "websocket") {
        return Err(StatusCode::UPGRADE_REQUIRED);
    }
    if request.method() != Method::GET {
        return Err(StatusCode::METHOD_NOT_ALLOWED);
    }
    if !has_token(headers, header::SEC_WEBSOCKET_VERSION, "13") {
        return Err(StatusCode::BAD_REQUEST);
    }
    if !origin_allowed(request) {
        return Err(StatusCode::FORBIDDEN);
    }
    headers
        .get(header::SEC_WEBSOCKET_KEY)
        .map(|key| derive_accept_key(key.as_bytes()))
        .ok_or(StatusCode::BAD_REQUEST)
}
fn upgrade_error(status: StatusCode) -> Response<Body> {
    let reason = status.canonical_reason().unwrap_or("Error");
    let response = with_header(
        plain(status, format!("{reason}\n")),
        header::SEC_WEBSOCKET_VERSION,
        "13",
    );
    if status == StatusCode::UPGRADE_REQUIRED {
        with_header(response, header::UPGRADE, "websocket")
    } else {
        response
    }
}

/// Counts a connection against the limits until it is dropped.
struct ConnectionSlot {
    server: Arc<Server>,
    source: IpAddr,
}
impl ConnectionSlot {
    fn acquire(server: Arc<Server>, source: IpAddr) -> Result<Self, Response<Body>> {
        let unavailable = |reason: &'static str| plain(StatusCode::SERVICE_UNAVAILABLE, reason);
        let mut registry = server.registry.write();
        if server.is_shutting_down() {
            return Err(unavailable("server restarting\n"));
        }
        if registry.connections >= MAX_CLIENTS {
            return Err(unavailable("server at connection capacity\n"));
        }
        let count = registry.sources.entry(source).or_default();
        if *count >= MAX_CONNECTIONS_PER_SOURCE {
            return Err(plain(
                StatusCode::TOO_MANY_REQUESTS,
                "too many connections\n",
            ));
        }
        *count += 1;
        registry.connections += 1;
        drop(registry);
        Ok(Self { server, source })
    }
}
impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        let mut registry = self.server.registry.write();
        registry.connections -= 1;
        if let Some(count) = registry.sources.get_mut(&self.source) {
            *count -= 1;
            if *count == 0 {
                registry.sources.remove(&self.source);
            }
        }
    }
}

impl Server {
    /// Accepts connections until the server shuts down.
    pub async fn serve(self: Arc<Self>, listener: TcpListener) {
        loop {
            let accepted = tokio::select! { biased;
                () = self.shutdown_started() => return,
                accepted = listener.accept() => accepted,
            };
            match accepted {
                Ok((stream, peer)) => {
                    tokio::spawn(self.clone().serve_connection(stream, peer));
                }
                // A reset peer or a full descriptor table must not stop the server.
                Err(failure) => {
                    tracing::warn!(%failure, "Failed to accept a connection");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }
    async fn serve_connection(self: Arc<Self>, stream: TcpStream, peer: SocketAddr) {
        // Only delays small messages when it fails.
        let _ = stream.set_nodelay(true);
        let server = self.clone();
        let service = service_fn(move |request| {
            let response = server.clone().route(request, peer);
            async move { Ok::<_, Infallible>(response) }
        });
        let connection = http1::Builder::new()
            .timer(TokioTimer::new())
            // Also ends idle keep-alive connections.
            .header_read_timeout(READ_TIMEOUT)
            .max_buf_size(MAX_HEADER_BYTES)
            .serve_connection(TokioIo::new(stream), service)
            .with_upgrades();
        tokio::pin!(connection);
        tokio::select! {
            _ = &mut connection => {}
            () = self.shutdown_started() => {
                connection.as_mut().graceful_shutdown();
                let _ = tokio::time::timeout(HTTP_SHUTDOWN_TIMEOUT, connection).await;
            }
        }
    }
    fn route(self: Arc<Self>, request: Request<Incoming>, peer: SocketAddr) -> Response<Body> {
        match request.uri().path() {
            "/health" => response(StatusCode::OK, "application/json", "{\"status\":\"ok\"}\n"),
            "/uas" if !self.config.ua_admin_token.is_empty() => self.user_agent_report(&request),
            "/ws" => self.upgrade(request, peer),
            _ => plain(StatusCode::NOT_FOUND, "404 page not found\n"),
        }
    }
    fn user_agent_report(&self, request: &Request<Incoming>) -> Response<Body> {
        if request.method() != Method::GET {
            return with_header(
                plain(StatusCode::METHOD_NOT_ALLOWED, "method not allowed\n"),
                header::ALLOW,
                "GET",
            );
        }
        let token = request
            .headers()
            .get(header::AUTHORIZATION)
            .map_or(&b""[..], HeaderValue::as_bytes);
        let token = token.strip_prefix(b"Bearer ").unwrap_or(token);
        if !bool::from(token.ct_eq(self.config.ua_admin_token.as_bytes())) {
            return plain(StatusCode::UNAUTHORIZED, "unauthorized\n");
        }
        let mut body = serde_json::to_vec(&self.store.user_agent_counts())
            .expect("string keys and integers always serialize");
        body.push(b'\n');
        response(StatusCode::OK, "application/json", body)
    }
    fn upgrade(
        self: Arc<Self>,
        mut request: Request<Incoming>,
        peer: SocketAddr,
    ) -> Response<Body> {
        let headers = request.headers();
        let source = request_source(
            peer,
            headers
                .get("cf-connecting-ip")
                .and_then(|value| value.to_str().ok()),
            &self.config.trusted_proxies,
        );
        let ua = headers
            .get(header::USER_AGENT)
            .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
            .unwrap_or_default();
        let slot = match ConnectionSlot::acquire(self.clone(), source) {
            Ok(slot) => slot,
            Err(response) => return response,
        };
        let accept = match validate_upgrade(&request) {
            Ok(accept) => accept,
            Err(status) => return upgrade_error(status),
        };
        let upgraded = hyper::upgrade::on(&mut request);
        tokio::spawn(async move {
            let _slot = slot;
            if let Ok(upgraded) = upgraded.await {
                websocket::serve(&self, TokioIo::new(upgraded), source, &ua).await;
            }
        });
        Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(header::CONNECTION, "Upgrade")
            .header(header::UPGRADE, "websocket")
            .header(header::SEC_WEBSOCKET_ACCEPT, accept)
            .body(Body::default())
            .expect("the accept key is valid header text")
    }
}
