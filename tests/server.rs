mod common;

use bytes::Bytes;
use common::*;
use futures_util::SinkExt;
use metroserver::{
    config::*,
    http::validate_upgrade,
    policy::{UaPolicy, UaTier},
    server::Server,
    wire::{self, pb},
};
use std::{sync::Arc, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_tungstenite::tungstenite::{
    Message,
    protocol::frame::{
        Frame,
        coding::{Data, OpCode},
    },
};

fn capabilities(features: &[&str]) -> pb::ClientCapabilities {
    pb::ClientCapabilities {
        supports_protobuf: true,
        features: features.iter().map(|name| (*name).into()).collect(),
        ..Default::default()
    }
}

#[tokio::test]
async fn health_and_unknown_paths() {
    let running = Running::start(UaPolicy::default(), "").await;
    let health = running.request("GET", "/health", "").await;
    assert!(health.starts_with("HTTP/1.1 200"));
    assert!(health.ends_with("{\"status\":\"ok\"}\n"));
    for path in ["/", "/uas"] {
        let response = running.request("GET", path, "").await;
        assert!(response.starts_with("HTTP/1.1 404"), "{path}");
    }
    running.stop().await;
}

#[tokio::test]
async fn the_user_agent_report_needs_the_admin_token() {
    let running = Running::start(UaPolicy::default(), "secret").await;
    let mut socket = running.connect("Metrolist").await;
    socket.close(None).await.unwrap();
    for token in ["secret", "Bearer secret"] {
        let headers = format!("Authorization: {token}\r\n");
        let response = running.request("GET", "/uas", &headers).await;
        assert!(response.starts_with("HTTP/1.1 200"));
        assert!(response.ends_with("{\"Metrolist\":1}\n"), "{response}");
    }
    for headers in [
        "",
        "Authorization: Bearer wrong\r\n",
        "Authorization: bearer secret\r\n",
    ] {
        let response = running.request("GET", "/uas", headers).await;
        assert!(response.starts_with("HTTP/1.1 401"), "{headers}");
    }
    for method in ["POST", "HEAD"] {
        let response = running.request(method, "/uas", "").await;
        assert!(response.starts_with("HTTP/1.1 405"));
        assert!(response.to_lowercase().contains("allow: get\r\n"));
    }
    running.stop().await;
}

#[tokio::test]
async fn blocked_clients_get_a_reason_and_are_counted() {
    let policy = UaPolicy {
        block: vec!["blocked".into()],
        ..Default::default()
    };
    let running = Running::start(policy, "").await;
    let mut socket = running.connect("blocked-client").await;
    let error: pb::ErrorPayload = next_message(&mut socket).await.decode_payload().unwrap();
    assert_eq!(error.code, "blocked_client");
    assert_eq!(error.message, BLOCKED_CLIENT_MESSAGE);
    let close = next_frame(&mut socket).await;
    assert!(
        matches!(close, Message::Close(Some(frame)) if u16::from(frame.code) == 1008 && frame.reason == BLOCK_CLOSE_REASON)
    );
    assert!(running.server.registry.read().clients.is_empty());
    assert_eq!(
        running.server.store.user_agent_counts()["blocked-client"],
        1
    );
    running.stop().await;
}

#[tokio::test]
async fn a_restart_is_announced_and_every_socket_closes_with_1012() {
    let running = Running::start(UaPolicy::default(), "").await;
    let mut capable = running.connect("a").await;
    let mut legacy = running.connect("b").await;
    let p = capabilities(&[FEATURE_SERVER_RESTARTING]);
    capable
        .send(binary("client_capabilities", &p, 1))
        .await
        .unwrap();
    assert_eq!(
        next_message(&mut capable).await.msg_type,
        "server_capabilities"
    );
    let username = "Host".into();
    capable
        .send(binary(
            "create_room",
            &pb::CreateRoomPayload { username },
            8,
        ))
        .await
        .unwrap();
    let created = next_message(&mut capable).await;
    assert_eq!(created.request_id, 8);
    let created: pb::RoomCreatedPayload = created.decode_payload().unwrap();
    legacy
        .send(binary("ping", &pb::PingPayload::default(), 0))
        .await
        .unwrap();
    assert_eq!(next_message(&mut legacy).await.msg_type, "pong");
    let server = running.server.clone();
    let stopping = tokio::spawn(running.stop());
    let notice = next_message(&mut capable).await;
    assert_eq!(notice.msg_type, "server_restarting");
    let p: pb::ServerRestartingPayload = notice.decode_payload().unwrap();
    assert_eq!((p.eta_ms, p.reason.as_str()), (5000, "Server restarting"));
    for socket in [&mut capable, &mut legacy] {
        let Message::Close(Some(frame)) = next_frame(socket).await else {
            panic!("expected a close frame");
        };
        assert_eq!(u16::from(frame.code), 1012);
        let _ = socket.flush().await;
    }
    stopping.await.unwrap();
    assert!(server.registry.read().clients.is_empty());
    let saved = server.store.load().unwrap();
    assert_eq!(saved.rooms[0].0, created.room_code);
}

#[tokio::test]
async fn malformed_messages_count_toward_the_rate_limit() {
    let running = Running::start(UaPolicy::default(), "").await;
    let mut socket = running.connect("a").await;
    for _ in 0..MAX_MESSAGES_PER_WINDOW + 3 {
        let malformed = Message::Binary(Bytes::from_static(&[0xff]));
        socket.send(malformed).await.unwrap();
    }
    for i in 0..=MAX_MESSAGES_PER_WINDOW {
        let message = next_message(&mut socket).await;
        let p: pb::ErrorPayload = message.decode_payload().unwrap();
        let expected = if i < MAX_MESSAGES_PER_WINDOW {
            ("invalid_message", "Invalid message format")
        } else {
            ("rate_limited", "Too many messages")
        };
        assert_eq!((p.code.as_str(), p.message.as_str()), expected);
    }
    running.stop().await;
}

#[tokio::test]
async fn control_frames_interleave_with_a_fragmented_queue() {
    let running = Running::start(UaPolicy::default(), "").await;
    let mut socket = running.connect("a").await;
    socket
        .send(binary("client_capabilities", &capabilities(&[]), 0))
        .await
        .unwrap();
    next_message(&mut socket).await;
    let username = "Host".into();
    socket
        .send(binary(
            "create_room",
            &pb::CreateRoomPayload { username },
            0,
        ))
        .await
        .unwrap();
    next_message(&mut socket).await;
    let queue = (0..800)
        .map(|i| pb::TrackInfo {
            id: format!("track_{i}"),
            title: "title".repeat(35),
            ..Default::default()
        })
        .collect();
    let p = pb::PlaybackActionPayload {
        action: "sync_queue".into(),
        queue,
        ..Default::default()
    };
    let Message::Binary(bytes) = binary("playback_action", &p, 0) else {
        unreachable!()
    };
    let split = bytes.len() / 2;
    let fragment =
        |bytes, kind, last| Message::Frame(Frame::message(bytes, OpCode::Data(kind), last));
    socket
        .send(fragment(bytes.slice(..split), Data::Binary, false))
        .await
        .unwrap();
    socket
        .send(Message::Ping(Bytes::from_static(b"control")))
        .await
        .unwrap();
    assert_eq!(
        next_frame(&mut socket).await,
        Message::Pong(Bytes::from_static(b"control"))
    );
    socket
        .send(fragment(bytes.slice(split..), Data::Continue, true))
        .await
        .unwrap();
    let p: pb::PlaybackActionPayload = next_message(&mut socket).await.decode_payload().unwrap();
    assert_eq!(p.queue.len(), 800);
    socket.close(None).await.unwrap();
    assert!(matches!(next_frame(&mut socket).await, Message::Close(_)));
    running.stop().await;
}

#[tokio::test]
async fn an_oversized_message_ends_the_connection() {
    let running = Running::start(UaPolicy::default(), "").await;
    let mut socket = running.connect("a").await;
    let huge = Message::Binary(vec![0; MAX_READ_MESSAGE_SIZE + 1].into());
    let _ = socket.send(huge).await;
    within(async {
        while !running.server.registry.read().clients.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    running.stop().await;
}

#[tokio::test]
async fn a_broadcast_flood_does_not_starve_commands() {
    let running = Running::start(UaPolicy::default(), "").await;
    let mut socket = running.connect("a").await;
    let target = within(async {
        loop {
            if let Some(c) = running.server.registry.read().clients.values().next() {
                return c.clone();
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    let flood = tokio::spawn(async move {
        let message = wire::encode_envelope("ack", Bytes::new(), 0, false);
        while !target.is_closed() {
            for _ in 0..16 {
                target.enqueue(message.clone());
            }
            tokio::time::sleep(Duration::from_micros(200)).await;
        }
    });
    let p = pb::PingPayload {
        client_time: 1234,
        ..Default::default()
    };
    socket.send(binary("ping", &p, 77)).await.unwrap();
    while next_message(&mut socket).await.request_id != 77 {}
    flood.abort();
    running.stop().await;
}

#[tokio::test]
async fn a_hard_close_interrupts_a_blocked_write() {
    let running = Running::start(UaPolicy::default(), "").await;
    let _stalled = running.connect("a").await;
    let target = within(async {
        loop {
            if let Some(c) = running.server.registry.read().clients.values().next() {
                return c.clone();
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    for _ in 0..7 {
        assert!(target.enqueue(vec![0x5a; 1024 * 1024].into()));
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    target.hard_close();
    within(async {
        while !running.server.registry.read().clients.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    running.stop().await;
}

#[test]
fn upgrade_validation() {
    fn request() -> http::Request<()> {
        http::Request::builder()
            .uri("/ws")
            .header("host", "EXAMPLE.test:80")
            .header("connection", "keep-alive, UpGrAdE")
            .header("upgrade", "WebSocket")
            .header("sec-websocket-version", "13")
            .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
            .body(())
            .unwrap()
    }
    // The example handshake of RFC 6455, section 1.3.
    assert_eq!(
        validate_upgrade(&request()).unwrap(),
        "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
    );
    for (origin, valid) in [
        ("https://example.test:80", true),
        ("", false),
        ("null", false),
        ("example.test:80", false),
        ("https://example.test", false),
        ("https://example.test:81", false),
        ("https://bad.test", false),
        ("https://example.test:80@bad.test", false),
    ] {
        let mut r = request();
        r.headers_mut().insert("origin", origin.parse().unwrap());
        let expected = (!valid).then_some(http::StatusCode::FORBIDDEN);
        assert_eq!(validate_upgrade(&r).err(), expected, "{origin}");
    }
    for (header, status) in [
        ("connection", http::StatusCode::BAD_REQUEST),
        ("upgrade", http::StatusCode::UPGRADE_REQUIRED),
        ("sec-websocket-version", http::StatusCode::BAD_REQUEST),
        ("sec-websocket-key", http::StatusCode::BAD_REQUEST),
    ] {
        let mut r = request();
        r.headers_mut().remove(header);
        assert_eq!(validate_upgrade(&r), Err(status), "{header}");
    }
    let mut r = request();
    *r.method_mut() = http::Method::POST;
    assert_eq!(
        validate_upgrade(&r),
        Err(http::StatusCode::METHOD_NOT_ALLOWED)
    );
}

#[tokio::test]
async fn failed_upgrades_and_closed_sockets_free_their_connection_slot() {
    let running = Running::start(UaPolicy::default(), "").await;
    let failure = running.request("GET", "/ws", "").await;
    assert!(failure.starts_with("HTTP/1.1 400"));
    assert!(failure.to_lowercase().contains("sec-websocket-version: 13"));
    assert_eq!(running.server.registry.read().connections, 0);
    let mut sockets = Vec::new();
    for _ in 0..MAX_CONNECTIONS_PER_SOURCE {
        sockets.push(running.connect("a").await);
    }
    let failure = running.request("GET", "/ws", "").await;
    assert!(failure.starts_with("HTTP/1.1 429"));
    drop(sockets);
    within(async {
        while running.server.registry.read().connections > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    running.stop().await;
}

#[tokio::test]
async fn an_idle_keep_alive_connection_serves_several_requests() {
    let running = Running::start(UaPolicy::default(), "").await;
    let mut stream = {
        let mut socket = running.connect("a").await;
        let address = socket.get_mut().peer_addr().unwrap();
        tokio::net::TcpStream::connect(address).await.unwrap()
    };
    for _ in 0..3 {
        stream
            .write_all(b"GET /health HTTP/1.1\r\nHost: a\r\n\r\n")
            .await
            .unwrap();
        let mut response = Vec::new();
        while !response.ends_with(b"{\"status\":\"ok\"}\n") {
            let mut chunk = [0; 512];
            let count = within(stream.read(&mut chunk)).await.unwrap();
            assert!(count > 0);
            response.extend_from_slice(&chunk[..count]);
        }
    }
    running.stop().await;
}

fn restarted(s: &Arc<Server>) -> Arc<Server> {
    Server::new(s.config.clone(), s.store.clone(), UaPolicy::default())
}

#[tokio::test]
async fn rooms_survive_a_restart_and_disappear_when_they_end() {
    let Fixture {
        s,
        room,
        host,
        guest,
        host_token,
        guest_token,
    } = room_fixture().await;
    let p = pb::PlaybackActionPayload {
        action: "change_track".into(),
        track_info: Some(track("current")),
        queue: vec![track("a"), track("b")],
        ..Default::default()
    };
    action(&s, &host, p).await;
    suggest(&s, &guest, "waiting").await;
    s.flush_changes().await.unwrap();
    let saved = s.store.load().unwrap();
    s.flush_changes().await.unwrap();
    assert_eq!(s.store.load().unwrap(), saved);

    let s = restarted(&s);
    s.load_state().await.unwrap();
    let restored = s.registry.read().rooms[&room.code].clone();
    {
        let inner = restored.inner.read();
        assert_eq!(inner.online().count(), 0);
        assert_eq!(inner.host_id, "host");
        assert_eq!(inner.track_revision, 1);
        assert_eq!(inner.suggestions[0].track.id, "waiting");
        // Seats of members who were connected reserve from the restart on.
        for member in &inner.members {
            assert!(s.now_ms() - member.away_since().unwrap() < 5000);
        }
    }
    let host = client(&s, "temporary-1", UaTier::Allow);
    reconnect(&s, &host, &host_token).await;
    let p: pb::ReconnectedPayload = typed(&host, "reconnected");
    assert!(p.is_host);
    let state = p.state.unwrap();
    assert_eq!(ids(&state.queue), ["a", "b"]);
    assert_eq!(state.current_track.unwrap().id, "current");
    let guest = client(&s, "temporary-2", UaTier::Allow);
    reconnect(&s, &guest, &guest_token).await;
    let _: pb::ReconnectedPayload = typed(&guest, "reconnected");
    for c in [&host, &guest] {
        raw(&s, c, "leave_room", []).await;
    }
    s.save_state().await.unwrap();
    assert!(s.store.load().unwrap().rooms.is_empty());
}

#[tokio::test]
async fn downtime_does_not_count_against_the_grace_period() {
    let Fixture { s, room, guest, .. } = room_fixture().await;
    s.remove_client(&guest).await;
    let hour = 3_600_000;
    let since = s.now_ms() - hour - 60_000;
    room.inner.write().member_mut("guest").unwrap().seat = metroserver::state::Seat::Away(since);
    s.save_state().await.unwrap();
    // Pretend that the last flush happened an hour ago.
    let mut saved = s.store.load().unwrap();
    let flushed_at_ms = saved.flushed_at_ms.unwrap() - hour;
    let (code, metadata, _) = saved.rooms.remove(0);
    let rooms = vec![(
        code.clone(),
        metroserver::store::SavedRoom {
            metadata,
            queue: None,
        },
    )];
    s.store
        .save(&metroserver::store::Changes {
            rooms,
            removed: Vec::new(),
            flushed_at_ms,
        })
        .unwrap();
    let s = restarted(&s);
    s.load_state().await.unwrap();
    let restored = s.registry.read().rooms[&code].clone();
    let away = s.now_ms()
        - restored
            .inner
            .read()
            .member("guest")
            .unwrap()
            .away_since()
            .unwrap();
    assert!((60_000..65_000).contains(&away), "{away}");
}

#[tokio::test]
async fn an_unreadable_room_stops_the_restore_and_keeps_the_data() {
    let s = server();
    let changes = metroserver::store::Changes {
        rooms: vec![(
            "BROKEN".into(),
            metroserver::store::SavedRoom {
                metadata: b"{".to_vec(),
                queue: None,
            },
        )],
        removed: Vec::new(),
        flushed_at_ms: 1,
    };
    s.store.save(&changes).unwrap();
    let failure = s.load_state().await.unwrap_err();
    assert!(failure.0.contains("BROKEN"), "{failure}");
    assert_eq!(s.store.load().unwrap().rooms.len(), 1);
}
