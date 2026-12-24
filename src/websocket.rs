use crate::{
    client::{Client, Outgoing},
    config::*,
    policy::UaTier,
    server::{Server, send_error},
};
use futures_util::{Sink, SinkExt, StreamExt};
use std::{net::IpAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    time::{Instant, interval_at, timeout, timeout_at},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Error, Message,
        protocol::{CloseFrame, Role, WebSocketConfig},
    },
};

/// How long the peer gets to answer a close frame before the connection drops.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

pub(crate) async fn serve<S: AsyncRead + AsyncWrite + Unpin>(
    server: &Arc<Server>,
    stream: S,
    source: IpAddr,
    user_agent: &str,
) {
    // The default buffers would cost 128 KiB per connection.
    let config = WebSocketConfig::default()
        .read_buffer_size(4 * 1024)
        .write_buffer_size(4 * 1024)
        .max_message_size(Some(MAX_READ_MESSAGE_SIZE))
        .max_frame_size(Some(MAX_READ_MESSAGE_SIZE));
    let mut socket = WebSocketStream::from_raw_socket(stream, Role::Server, Some(config)).await;
    server.store.record_user_agent(user_agent);
    let client = server.new_client(source, user_agent);
    if client.tier == UaTier::Block {
        send_error(&client, "blocked_client", BLOCKED_CLIENT_MESSAGE, 0);
        client.close(1008, BLOCK_CLOSE_REASON);
    } else if !server.register(&client) {
        return;
    }
    tokio::select! {
        () = client.abort.notified() => {}
        // Errors only mean that the peer is gone or broke the protocol.
        _ = run(server, &client, &mut socket) => {}
    }
    server.remove_client(&client).await;
}

async fn run<S: AsyncRead + AsyncWrite + Unpin>(
    server: &Arc<Server>,
    client: &Arc<Client>,
    socket: &mut WebSocketStream<S>,
) -> Result<(), Error> {
    let mut rate = RateWindow::default();
    let mut deadline = Instant::now() + READ_TIMEOUT;
    let mut pings = interval_at(Instant::now() + PING_INTERVAL, PING_INTERVAL);
    let mut ping_sent_at = 0;
    loop {
        // The random branch order keeps a steady stream of broadcasts from starving commands.
        tokio::select! {
            outgoing = client.next_outgoing(|| server.now_ms()) => match outgoing {
                Outgoing::Message(data) => write(socket, Message::Binary(data)).await?,
                Outgoing::Close(None) => return Ok(()),
                Outgoing::Close(Some((code, reason))) => {
                    let frame = CloseFrame { code: code.into(), reason: reason.into() };
                    write(socket, Message::Close(Some(frame))).await?;
                    // Unread input would turn the disconnect into a reset that can drop the frame.
                    let _ = timeout(CLOSE_TIMEOUT, async {
                        while let Some(Ok(_)) = socket.next().await {}
                    }).await;
                    return Ok(());
                }
            },
            _ = pings.tick() => {
                ping_sent_at = server.now_ms();
                write(socket, Message::Ping(Default::default())).await?;
            }
            incoming = timeout_at(deadline, socket.next()) => {
                let received_at = server.now_ms();
                let Ok(Some(message)) = incoming else {
                    return Ok(());
                };
                deadline = Instant::now() + READ_TIMEOUT;
                match message? {
                    // Blocked, displaced or restarting clients no longer get to change anything.
                    Message::Binary(_) if client.is_closed() => {}
                    Message::Binary(data) => match rate.count() {
                        Admission::Accept => server.handle_message(client, data, received_at).await,
                        Admission::Warn => send_error(client, "rate_limited", "Too many messages", 0),
                        Admission::Drop => {}
                    },
                    Message::Pong(_) if ping_sent_at > 0 => {
                        client.record_rtt(received_at - ping_sent_at);
                    }
                    Message::Close(_) => {
                        // Tungstenite has queued the reply.
                        let _ = timeout(CLOSE_TIMEOUT, socket.flush()).await;
                        return Ok(());
                    }
                    // Metrolist only sends binary messages. Tungstenite answers pings itself.
                    _ => {}
                }
            }
        }
    }
}

async fn write(
    socket: &mut (impl Sink<Message, Error = Error> + Unpin),
    message: Message,
) -> Result<(), Error> {
    timeout(WRITE_TIMEOUT, socket.send(message))
        .await
        .unwrap_or(Err(Error::ConnectionClosed))
}

enum Admission {
    Accept,
    /// The first message over the limit in this window.
    Warn,
    Drop,
}
struct RateWindow {
    start: Instant,
    count: usize,
}
impl Default for RateWindow {
    fn default() -> Self {
        Self {
            start: Instant::now(),
            count: 0,
        }
    }
}
impl RateWindow {
    fn count(&mut self) -> Admission {
        if self.start.elapsed() >= MESSAGE_RATE_WINDOW {
            *self = Self::default();
        }
        self.count += 1;
        match self.count {
            ..=MAX_MESSAGES_PER_WINDOW => Admission::Accept,
            count if count == MAX_MESSAGES_PER_WINDOW + 1 => Admission::Warn,
            _ => Admission::Drop,
        }
    }
}
