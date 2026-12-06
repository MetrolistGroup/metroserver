use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use metroserver::{
    client::{self, Client},
    config::*,
    http::validate_upgrade,
    model::*,
    policy::{UaPolicy, UaTier},
    server::{Room, RoomInner, Server, wall_ms},
    store::Store,
    wire::{self, DecodedRequest, pb},
};
use prost::Message as _;
use std::{
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{Message, client::IntoClientRequest},
};

fn server(old: bool) -> Arc<Server> {
    let mut s = Server::new(
        Config::from_lookup(|_| None).unwrap(),
        Arc::new(Store::open_in_memory()),
        UaPolicy::default(),
    );
    if old {
        Arc::get_mut(&mut s).unwrap().started =
            Instant::now() - MIN_ROOM_RETENTION_AFTER_RESTART - Duration::from_secs(1);
    }
    s
}
fn client(s: &Server, id: &str, tier: UaTier) -> Arc<Client> {
    source_client(s, id, tier, "")
}
fn source_client(s: &Server, id: &str, tier: UaTier, source: &str) -> Arc<Client> {
    let c = Client::new(
        s.next_id(),
        id.into(),
        source.into(),
        s.policy.read().clone(),
        tier,
    );
    s.registry
        .write()
        .clients
        .insert(c.connection_id, c.clone());
    c
}
async fn raw(s: &Server, c: &Arc<Client>, kind: &str, payload: impl AsRef<[u8]>) {
    s.handle_message(
        c,
        wire::encode_envelope(kind, payload, 67, false),
        s.now_ms(),
    )
    .await;
}
async fn send<M: prost::Message>(s: &Server, c: &Arc<Client>, kind: &str, payload: M) {
    raw(s, c, kind, payload.encode_to_vec()).await;
}
fn next(c: &Client) -> DecodedRequest {
    wire::decode_request(c.take_message().expect("expected message")).unwrap()
}
fn typed<M: prost::Message + Default>(c: &Client, kind: &str) -> M {
    let m = next(c);
    assert_eq!(m.msg_type, kind);
    m.decode_payload().unwrap()
}
fn drain(c: &Client) {
    while c.take_message().is_some() {}
}
fn error(c: &Client, code: &str, message: &str) {
    let m = next(c);
    assert_eq!(m.msg_type, "error");
    assert_eq!(m.request_id, 67);
    let p: pb::ErrorPayload = m.decode_payload().unwrap();
    assert_eq!((p.code.as_str(), p.message.as_str()), (code, message));
}
async fn create(s: &Server, host: &Arc<Client>) -> pb::RoomCreatedPayload {
    send(
        s,
        host,
        "create_room",
        pb::CreateRoomPayload {
            username: "Host".into(),
        },
    )
    .await;
    typed(host, "room_created")
}
async fn join(
    s: &Server,
    host: &Arc<Client>,
    guest: &Arc<Client>,
    room: &Room,
) -> pb::JoinApprovedPayload {
    send(
        s,
        guest,
        "join_room",
        pb::JoinRoomPayload {
            room_code: room.code.clone(),
            username: guest.id(),
        },
    )
    .await;
    let _: pb::JoinRequestPayload = typed(host, "join_request");
    send(
        s,
        host,
        "approve_join",
        pb::ApproveJoinPayload {
            user_id: guest.id(),
        },
    )
    .await;
    let p = typed(guest, "join_approved");
    drain(host);
    drain(guest);
    p
}
async fn fixture() -> (
    Arc<Server>,
    Arc<Room>,
    Arc<Client>,
    Arc<Client>,
    String,
    String,
) {
    let s = server(false);
    let host = client(&s, "host", UaTier::Allow);
    let created = create(&s, &host).await;
    let room = host.room().unwrap();
    let guest = client(&s, "guest", UaTier::Allow);
    let approved = join(&s, &host, &guest, &room).await;
    (
        s,
        room,
        host,
        guest,
        created.session_token,
        approved.session_token,
    )
}
async fn reconnect(s: &Server, c: &Arc<Client>, token: &str) {
    send(
        s,
        c,
        "reconnect",
        pb::ReconnectPayload {
            session_token: token.into(),
        },
    )
    .await;
}

#[tokio::test]
async fn guest_disconnect_reserves_identity_token_presence_and_notification() {
    let (s, room, host, guest, _, token) = fixture().await;
    s.remove_client(&guest).await;
    assert!(guest.room().is_none());
    assert!(guest.is_closed());
    let session = s.registry.read().sessions[&token].clone();
    assert_eq!(
        (
            session.user_id.as_str(),
            session.username.as_str(),
            session.room_code.as_str(),
            session.is_host
        ),
        ("guest", "guest", room.code.as_str(), false)
    );
    assert_eq!(
        room.inner.read().disconnected["guest"].disconnect_at,
        session.disconnect_at
    );
    assert!(
        !room
            .inner
            .read()
            .state
            .users
            .iter()
            .find(|u| u.user_id == "guest")
            .unwrap()
            .is_connected
    );
    assert!(room.inner.read().host_disconnected_at.is_none());
    let p: pb::UserDisconnectedPayload = typed(&host, "user_disconnected");
    assert_eq!(p.user_id, "guest");
    assert_eq!(room.inner.read().state.revision, 0);
    let returning = client(&s, "temporary", UaTier::Allow);
    reconnect(&s, &returning, &token).await;
    let p: pb::ReconnectedPayload = typed(&returning, "reconnected");
    assert_eq!(p.user_id, "guest");
    assert!(!p.is_host);
    assert_eq!(returning.id(), "guest");
    assert!(!s.registry.read().sessions.contains_key(&token));
    let p: pb::UserReconnectedPayload = typed(&host, "user_reconnected");
    assert_eq!(p.user_id, "guest");
}

#[tokio::test]
async fn disconnect_without_room_and_pending_disconnect_create_no_sessions() {
    let s = server(false);
    let outsider = client(&s, "outside", UaTier::Allow);
    s.remove_client(&outsider).await;
    assert!(s.registry.read().sessions.is_empty());
    let host = client(&s, "host", UaTier::Allow);
    create(&s, &host).await;
    let room = host.room().unwrap();
    let pending = client(&s, "pending", UaTier::Allow);
    send(
        &s,
        &pending,
        "join_room",
        pb::JoinRoomPayload {
            username: "Pending".into(),
            room_code: room.code.clone(),
        },
    )
    .await;
    drain(&host);
    s.remove_client(&pending).await;
    assert!(pending.pending_room().is_none());
    assert!(room.inner.read().pending_joins.is_empty());
    assert!(s.registry.read().sessions.is_empty());
}

#[tokio::test]
async fn stale_disconnect_does_not_remove_replacement_or_publish_session() {
    let (s, room, host, guest, _, token) = fixture().await;
    let replacement = client(&s, "guest", UaTier::Allow);
    room.inner
        .write()
        .clients
        .insert("guest".into(), replacement.clone());
    s.remove_client(&guest).await;
    assert!(Arc::ptr_eq(
        &room.inner.read().clients["guest"],
        &replacement
    ));
    assert!(!room.inner.read().disconnected.contains_key("guest"));
    assert!(!s.registry.read().sessions.contains_key(&token));
    assert!(host.take_message().is_none());
}

#[tokio::test]
async fn old_expired_token_does_not_remove_newer_disconnect_suggestions_or_presence() {
    let (s, room, host, guest, _, token) = fixture().await;
    s.remove_client(&guest).await;
    drain(&host);
    let current = s.registry.read().sessions[&token].clone();
    let mut expired = current.clone();
    expired.disconnect_at = GoTime(current.disconnect_at.0 - time::Duration::minutes(16));
    s.registry
        .write()
        .sessions
        .insert("old-token".into(), expired);
    room.inner.write().suggestions.insert(
        "s1".into(),
        Suggestion {
            id: "s1".into(),
            from_user_id: "guest".into(),
            from_username: "Guest".into(),
            track: None,
        },
    );
    s.cleanup_expired_sessions_once(GoTime::now()).await;
    assert_eq!(
        room.inner.read().disconnected["guest"].disconnect_at,
        current.disconnect_at
    );
    assert!(s.registry.read().sessions.contains_key(&token));
    assert!(!s.registry.read().sessions.contains_key("old-token"));
    assert_eq!(room.inner.read().state.users.len(), 2);
    assert_eq!(room.inner.read().suggestions.len(), 1);
    assert!(host.take_message().is_none());
}

#[tokio::test]
async fn reconnect_accepts_copied_sessions_but_rejects_mismatched_disconnect_timestamps() {
    for stale in [false, true] {
        let (s, room, host, guest, _, token) = fixture().await;
        s.remove_client(&guest).await;
        drain(&host);
        let mut copy = s.registry.read().sessions[&token].clone();
        if stale {
            copy.disconnect_at = GoTime(copy.disconnect_at.0 - time::Duration::seconds(1));
        }
        s.registry.write().sessions.insert(token.clone(), copy);
        let returning = client(&s, "temporary", UaTier::Allow);
        reconnect(&s, &returning, &token).await;
        if stale {
            error(
                &returning,
                "session_not_found",
                "Session is no longer reconnectable",
            );
            assert!(returning.room().is_none());
            assert!(room.inner.read().disconnected.contains_key("guest"));
            assert!(!s.registry.read().sessions[&token].claimed);
        } else {
            assert_eq!(
                typed::<pb::ReconnectedPayload>(&returning, "reconnected").user_id,
                "guest"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn eight_concurrent_reconnects_claim_once_and_losers_finish_before_room_gate() {
    let (s, room, host, guest, _, token) = fixture().await;
    s.remove_client(&guest).await;
    drain(&host);
    let gate = room.sync_gate.lock().await;
    let barrier = Arc::new(tokio::sync::Barrier::new(9));
    let (completed, mut receiver) = tokio::sync::mpsc::channel(8);
    let mut tasks = Vec::new();
    let mut contenders = Vec::new();
    for i in 0..8 {
        let c = client(&s, &format!("temporary-{i}"), UaTier::Allow);
        contenders.push(c.clone());
        let (s, token, barrier, completed) =
            (s.clone(), token.clone(), barrier.clone(), completed.clone());
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            reconnect(&s, &c, &token).await;
            completed.send(()).await.unwrap();
        }));
    }
    barrier.wait().await;
    for _ in 0..7 {
        tokio::time::timeout(Duration::from_secs(3), receiver.recv())
            .await
            .unwrap()
            .unwrap();
    }
    assert!(s.registry.read().sessions[&token].claimed);
    drop(gate);
    for task in tasks {
        task.await.unwrap();
    }
    let mut successes = 0;
    for c in contenders {
        let response = next(&c);
        if response.msg_type == "reconnected" {
            successes += 1;
        } else {
            assert_eq!(response.msg_type, "error");
            let p: pb::ErrorPayload = response.decode_payload().unwrap();
            assert_eq!(p.code, "session_not_found");
        }
    }
    assert_eq!(successes, 1);
    assert_eq!(room.inner.read().clients.len(), 2);
    assert!(!s.registry.read().sessions.contains_key(&token));
}

#[tokio::test]
async fn live_host_replacement_before_timeout_resets_sequence_and_stale_removal_is_harmless() {
    let (s, room, host, guest, token, _) = fixture().await;
    room.inner.write().last_host_sequence = 50;
    let replacement = client(&s, "temporary", UaTier::Allow);
    reconnect(&s, &replacement, &token).await;
    let p: pb::ReconnectedPayload = typed(&replacement, "reconnected");
    assert!(p.is_host);
    assert!(host.is_closed());
    assert_eq!(room.inner.read().last_host_sequence, 0);
    assert!(room.inner.read().host_disconnected_at.is_none());
    assert!(Arc::ptr_eq(
        &room.inner.read().clients["host"],
        &replacement
    ));
    s.remove_client(&host).await;
    assert!(Arc::ptr_eq(
        room.inner.read().host.as_ref().unwrap(),
        &replacement
    ));
    assert!(!s.registry.read().sessions.contains_key(&token));
    let types = std::iter::from_fn(|| guest.take_message())
        .map(|b| wire::decode_request(b).unwrap().msg_type)
        .collect::<Vec<_>>();
    assert_eq!(types, ["user_disconnected", "user_reconnected"]);
}

#[tokio::test]
async fn reconnect_host_policy_uses_current_role_and_never_disconnects_denied_live_host() {
    for live in [false, true] {
        let (s, room, host, guest, token, _) = fixture().await;
        if !live {
            s.remove_client(&host).await;
            drain(&guest);
            s.registry.write().sessions.get_mut(&token).unwrap().is_host = false;
        }
        let denied = client(&s, "temporary", UaTier::Advert);
        reconnect(&s, &denied, &token).await;
        error(
            &denied,
            "host_not_allowed",
            "This client is not allowed to host rooms",
        );
        assert!(denied.room().is_none());
        assert_eq!(room.inner.read().state.host_id, "host");
        if live {
            assert!(!host.is_closed());
            assert!(room.inner.read().disconnected.is_empty());
            assert!(s.registry.read().sessions.is_empty());
        } else {
            assert!(!s.registry.read().sessions[&token].claimed);
        }
    }
    let (s, room, host, guest, _, token) = fixture().await;
    s.remove_client(&guest).await;
    drain(&host);
    s.registry.write().sessions.get_mut(&token).unwrap().is_host = true;
    room.inner
        .write()
        .disconnected
        .get_mut("guest")
        .unwrap()
        .is_host = true;
    let returning = client(&s, "temporary", UaTier::Advert);
    reconnect(&s, &returning, &token).await;
    let p: pb::ReconnectedPayload = typed(&returning, "reconnected");
    assert!(!p.is_host);
    assert_eq!(p.state.unwrap().queue_title, DEFAULT_ADVERT_TITLE);
    let p: pb::PlaybackActionPayload = typed(&returning, "sync_playback");
    assert_eq!(p.action, "sync_queue");
    assert_eq!(p.queue_title, DEFAULT_ADVERT_TITLE);
}

#[tokio::test]
async fn failover_uses_lexical_ties_unknown_rtt_sentinel_and_preserves_owner() {
    for (a_rtt, z_rtt, expected) in [
        (25, 25, "a"),
        (0, 0, "a"),
        (0, UNKNOWN_RTT_MS + 1, "a"),
        (-1, 25, "z"),
    ] {
        let s = server(false);
        let host = client(&s, "host", UaTier::Allow);
        create(&s, &host).await;
        let room = host.room().unwrap();
        let a = client(&s, "a", UaTier::Allow);
        join(&s, &host, &a, &room).await;
        let z = client(&s, "z", UaTier::Allow);
        join(&s, &host, &z, &room).await;
        drain(&a);
        a.rtt_ms.store(a_rtt, Ordering::Relaxed);
        z.rtt_ms.store(z_rtt, Ordering::Relaxed);
        s.remove_client(&host).await;
        drain(&a);
        drain(&z);
        let at = room.inner.read().host_disconnected_at.unwrap();
        s.failover_hosts_once(GoTime(
            at.0 + time::Duration::seconds(30) - time::Duration::nanoseconds(1),
        ))
        .await;
        assert_eq!(room.inner.read().state.host_id, "host");
        s.failover_hosts_once(GoTime(at.0 + time::Duration::seconds(30)))
            .await;
        assert_eq!(room.inner.read().state.host_id, expected);
        assert_eq!(room.inner.read().owner_id, "host");
        for c in [&a, &z] {
            assert_eq!(
                typed::<pb::HostChangedPayload>(c, "host_changed").new_host_id,
                expected
            );
        }
    }
}

#[tokio::test]
async fn explicit_transfer_clears_owner_so_former_owner_returns_as_guest() {
    let (s, room, host, guest, token, _) = fixture().await;
    let other = client(&s, "other", UaTier::Allow);
    join(&s, &host, &other, &room).await;
    drain(&guest);
    s.remove_client(&host).await;
    drain(&guest);
    drain(&other);
    let at = room.inner.read().host_disconnected_at.unwrap();
    guest.rtt_ms.store(1, Ordering::Relaxed);
    other.rtt_ms.store(100, Ordering::Relaxed);
    s.failover_hosts_once(GoTime(at.0 + time::Duration::seconds(30)))
        .await;
    drain(&guest);
    drain(&other);
    assert_eq!(room.inner.read().owner_id, "host");
    send(
        &s,
        &guest,
        "transfer_host",
        pb::TransferHostPayload {
            new_host_id: other.id(),
        },
    )
    .await;
    assert!(room.inner.read().owner_id.is_empty());
    drain(&guest);
    drain(&other);
    let returning = client(&s, "temporary", UaTier::Allow);
    reconnect(&s, &returning, &token).await;
    assert!(!typed::<pb::ReconnectedPayload>(&returning, "reconnected").is_host);
    assert_eq!(room.inner.read().state.host_id, "other");
}

#[tokio::test]
async fn disconnected_guest_can_reclaim_hostless_room_but_ineligible_guest_closes_it() {
    for tier in [UaTier::Allow, UaTier::Advert] {
        let (s, room, host, guest, _, token) = fixture().await;
        s.remove_client(&guest).await;
        drain(&host);
        raw(&s, &host, "leave_room", []).await;
        assert!(room.inner.read().host.is_none());
        assert!(room.inner.read().state.host_id.is_empty());
        let returning = client(&s, "temporary", tier);
        reconnect(&s, &returning, &token).await;
        let p: pb::ReconnectedPayload = typed(&returning, "reconnected");
        assert_eq!(p.is_host, tier == UaTier::Allow);
        if tier == UaTier::Allow {
            assert_eq!(room.inner.read().state.host_id, "guest");
        } else {
            let frames = std::iter::from_fn(|| returning.take_message())
                .map(|b| wire::decode_request(b).unwrap())
                .collect::<Vec<_>>();
            let kicked = frames
                .iter()
                .find(|m| m.msg_type == "kicked")
                .unwrap()
                .decode_payload::<pb::KickedPayload>()
                .unwrap();
            assert_eq!(kicked.reason, ROOM_CLOSED_REASON);
            assert!(returning.room().is_none());
            assert!(!s.registry.read().rooms.contains_key(&room.code));
        }
    }
}

#[tokio::test]
async fn reconnect_error_catalogue_keeps_expired_tokens_and_removes_orphans() {
    let s = server(false);
    let c = client(&s, "outside", UaTier::Allow);
    reconnect(&s, &c, "unknown").await;
    error(&c, "session_not_found", "Session not found or expired");
    let expired = Session {
        user_id: "away".into(),
        username: "Away".into(),
        room_code: "MISSING".into(),
        is_host: false,
        disconnect_at: GoTime(GoTime::now().0 - time::Duration::minutes(16)),
        claimed: false,
    };
    s.registry
        .write()
        .sessions
        .insert("expired".into(), expired.clone());
    reconnect(&s, &c, "expired").await;
    error(&c, "session_expired", "Session has expired");
    assert!(s.registry.read().sessions.contains_key("expired"));
    s.registry.write().sessions.insert(
        "orphan".into(),
        Session {
            disconnect_at: GoTime::now(),
            ..expired
        },
    );
    reconnect(&s, &c, "orphan").await;
    error(&c, "room_not_found", "Room no longer exists");
    assert!(!s.registry.read().sessions.contains_key("orphan"));
}

#[tokio::test]
async fn expired_host_session_elects_active_guest_and_notifies_departure_before_host_change() {
    let (s, room, host, guest, token, _) = fixture().await;
    s.remove_client(&host).await;
    drain(&guest);
    let at = s.registry.read().sessions[&token].disconnect_at;
    s.cleanup_expired_sessions_once(GoTime(
        at.0 + time::Duration::minutes(15) + time::Duration::nanoseconds(1),
    ))
    .await;
    assert!(!s.registry.read().sessions.contains_key(&token));
    assert_eq!(room.inner.read().state.host_id, "guest");
    assert_eq!(
        typed::<pb::UserLeftPayload>(&guest, "user_left").user_id,
        "host"
    );
    assert_eq!(
        typed::<pb::HostChangedPayload>(&guest, "host_changed").new_host_id,
        "guest"
    );
}

#[tokio::test]
async fn empty_room_cleanup_requires_both_five_minute_age_and_two_minute_process_retention() {
    for old in [false, true] {
        let s = server(old);
        let room = s.new_room("EMPTY".into(), RoomInner::default());
        s.registry
            .write()
            .rooms
            .insert(room.code.clone(), room.clone());
        let at = GoTime::now();
        s.cleanup_empty_rooms_once(at).await;
        s.cleanup_empty_rooms_once(GoTime(at.0 + time::Duration::minutes(5)))
            .await;
        assert!(s.registry.read().rooms.contains_key("EMPTY"));
        s.cleanup_empty_rooms_once(GoTime(
            at.0 + time::Duration::minutes(5) + time::Duration::nanoseconds(1),
        ))
        .await;
        assert_eq!(s.registry.read().rooms.contains_key("EMPTY"), !old);
    }
}

#[tokio::test]
async fn cleanup_preserves_reserved_seats_and_orphan_expiry_does_not_touch_rooms() {
    let (s, room, host, guest, _, token) = fixture().await;
    s.remove_client(&guest).await;
    drain(&host);
    let at = s.registry.read().sessions[&token].disconnect_at;
    s.cleanup_expired_sessions_once(GoTime(at.0 + time::Duration::minutes(15)))
        .await;
    assert!(room.inner.read().disconnected.contains_key("guest"));
    assert!(host.take_message().is_none());
    s.cleanup_empty_rooms_once(GoTime(at.0 + time::Duration::hours(1)))
        .await;
    assert!(s.registry.read().rooms.contains_key(&room.code));
    s.cleanup_expired_sessions_once(GoTime(
        at.0 + time::Duration::minutes(15) + time::Duration::nanoseconds(1),
    ))
    .await;
    assert_eq!(
        typed::<pb::UserLeftPayload>(&host, "user_left").user_id,
        "guest"
    );
    assert_eq!(room.inner.read().state.users.len(), 1);
    assert!(room.inner.read().disconnected.is_empty());
}

#[tokio::test]
async fn offline_kick_revokes_every_token_and_pending_work_and_cannot_reconnect() {
    let (s, room, host, guest, _, token) = fixture().await;
    s.remove_client(&guest).await;
    drain(&host);
    let session = s.registry.read().sessions[&token].clone();
    s.registry
        .write()
        .sessions
        .insert("older-token".into(), session);
    // Legacy duplicate tokens remain indexed by user during restore.
    s.registry
        .write()
        .user_tokens
        .entry((room.code.clone(), "guest".into()))
        .or_default()
        .insert("older-token".into());
    room.inner.write().notices.insert(
        "guest".into(),
        vec![PendingNotice::Rejected {
            suggestion_id: "s1".into(),
            reason: "No".into(),
        }],
    );
    send(
        &s,
        &host,
        "kick_user",
        pb::KickUserPayload {
            user_id: "guest".into(),
            reason: String::new(),
        },
    )
    .await;
    assert!(s.registry.read().sessions.is_empty());
    assert!(room.inner.read().notices.is_empty());
    let c = client(&s, "temporary", UaTier::Allow);
    for token in [&token, &"older-token".into()] {
        reconnect(&s, &c, token).await;
        error(&c, "session_not_found", "Session not found or expired");
    }
}

#[tokio::test]
async fn room_creation_budget_is_shared_by_source_across_connections() {
    let s = server(false);
    for i in 0..=MAX_ROOM_CREATES_PER_SOURCE {
        let c = source_client(&s, &format!("creator-{i}"), UaTier::Allow, "198.51.100.1");
        send(
            &s,
            &c,
            "create_room",
            pb::CreateRoomPayload {
                username: "Creator".into(),
            },
        )
        .await;
        if i < MAX_ROOM_CREATES_PER_SOURCE {
            let _: pb::RoomCreatedPayload = typed(&c, "room_created");
            raw(&s, &c, "leave_room", []).await;
        } else {
            error(
                &c,
                "rate_limited",
                "Too many rooms created; try again in a minute",
            );
        }
    }
    let other = source_client(&s, "other", UaTier::Allow, "198.51.100.2");
    create(&s, &other).await;
}

#[test]
fn trusted_proxy_cidrs_forwarded_addresses_and_peer_fallback_match_go() {
    let defaults = Config::from_lookup(|_| None).unwrap().trusted_proxies;
    for (peer, forwarded, expected) in [
        ("198.51.100.1:1234", "203.0.113.1", "198.51.100.1"),
        ("127.0.0.1:1234", " 203.0.113.1 ", "203.0.113.1"),
        ("[::1]:1234", "2001:0db8:0:0::1", "2001:db8::1"),
        ("127.0.0.1:1234", "::ffff:203.0.113.1", "203.0.113.1"),
        ("127.0.0.1:1234", "not-an-address", "127.0.0.1"),
        ("127.0.0.1:1234", "fe80::1%eth0", "127.0.0.1"),
        ("127.0.0.1:1234", "203.0.113.1, 203.0.113.2", "127.0.0.1"),
        ("no-port", "203.0.113.1", "no-port"),
        ("localhost:1234", "203.0.113.1", "localhost"),
        ("[fe80::1%eth0]:1234", "203.0.113.1", "fe80::1%eth0"),
    ] {
        assert_eq!(
            extract_request_source(peer, Some(forwarded), &defaults),
            expected
        );
    }
    for value in [
        "192.0.2.129/24, 2001:db8::/32",
        "::ffff:192.0.2.0/120",
        "::ffff:192.0.2.1/128",
    ] {
        let proxies = parse_trusted_proxies(value).unwrap();
        assert_eq!(
            extract_request_source("192.0.2.1:1234", Some("203.0.113.1"), &proxies),
            "203.0.113.1"
        );
    }
    assert!(parse_trusted_proxies("not-a-CIDR").is_err());
    assert!(parse_trusted_proxies("::ffff:192.0.2.0/95").is_err());
    let empty =
        Config::from_lookup(|name| (name == "TRUSTED_PROXY_CIDRS").then(String::new)).unwrap();
    assert!(empty.trusted_proxies.is_empty());
    assert_eq!(
        extract_request_source(
            "127.0.0.1:1234",
            Some("203.0.113.1"),
            &empty.trusted_proxies
        ),
        "127.0.0.1"
    );
}

#[test]
fn origin_uses_first_header_host_case_and_exact_explicit_port() {
    for (origin, valid) in [
        (None, true),
        (Some("https://example.test:443"), true),
        (Some("http://EXAMPLE.TEST:443"), true),
        (Some("https://example.test"), false),
        (Some("https://example.test:444"), false),
        (Some("null"), false),
        (Some(""), false),
        (Some("https://elsewhere.test:443"), false),
    ] {
        let mut request = http::Request::builder()
            .uri("/ws")
            .header("host", "example.test:443")
            .header("connection", "keep-alive, Upgrade")
            .header("upgrade", "websocket")
            .header("sec-websocket-version", "13")
            .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
            .body(())
            .unwrap();
        if let Some(origin) = origin {
            request
                .headers_mut()
                .append("origin", origin.parse().unwrap());
        }
        assert_eq!(validate_upgrade(&request).is_ok(), valid, "{origin:?}");
        request
            .headers_mut()
            .append("origin", "https://example.test:443".parse().unwrap());
        assert_eq!(
            validate_upgrade(&request).is_ok(),
            valid,
            "first origin {origin:?}"
        );
    }
}

#[tokio::test]
async fn client_sync_cooldown_is_inclusive_and_full_queue_does_not_consume_next_slot() {
    let s = server(false);
    let c = client(&s, "c", UaTier::Allow);
    let now = Instant::now();
    assert!(c.allow_sync_response(now));
    assert!(!c.allow_sync_response(now + SYNC_RESPONSE_INTERVAL - Duration::from_nanos(1)));
    assert!(c.allow_sync_response(now + SYNC_RESPONSE_INTERVAL));
    for _ in 0..SEND_QUEUE_CAPACITY {
        assert!(c.enqueue(Bytes::new()));
    }
    assert!(!c.allow_sync_response(now + 2 * SYNC_RESPONSE_INTERVAL));
    drain(&c);
    assert!(c.allow_sync_response(now + 2 * SYNC_RESPONSE_INTERVAL));
    c.close(1000, "");
    c.close(1000, "");
    assert!(c.is_closed());
}

#[tokio::test]
async fn broadcast_respects_each_clients_compression_setting() {
    let s = server(false);
    let compressed = client(&s, "compressed", UaTier::Allow);
    let plain = client(&s, "plain", UaTier::Allow);
    send(
        &s,
        &plain,
        "client_capabilities",
        pb::ClientCapabilities {
            supports_protobuf: true,
            supports_compression: false,
            ..Default::default()
        },
    )
    .await;
    drain(&plain);
    let payload = pb::JoinRejectedPayload {
        reason: "compressible".repeat(100),
    };
    client::broadcast(
        &[compressed.clone(), plain.clone()],
        "join_rejected",
        &payload,
    );
    for (c, expected) in [(&compressed, true), (&plain, false)] {
        let bytes = c.take_message().unwrap();
        assert_eq!(
            pb::Envelope::decode(bytes.clone()).unwrap().compressed,
            expected
        );
        assert_eq!(
            wire::decode_request(bytes)
                .unwrap()
                .decode_payload::<pb::JoinRejectedPayload>()
                .unwrap(),
            payload
        );
    }
}

struct Running {
    server: Arc<Server>,
    address: std::net::SocketAddr,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Running {
    async fn start(token: &str) -> Self {
        let mut config = Config::from_lookup(|_| None).unwrap();
        config.ua_admin_token = token.into();
        let server = Server::new(
            config,
            Arc::new(Store::open_in_memory()),
            UaPolicy::default(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(server.clone().serve(listener));
        Self {
            server,
            address,
            task,
        }
    }
    async fn request(&self, method: &str, path: &str, headers: &str) -> String {
        let mut socket = TcpStream::connect(self.address).await.unwrap();
        socket
            .write_all(
                format!(
                    "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n{headers}\r\n",
                    self.address
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut bytes = Vec::new();
        tokio::time::timeout(Duration::from_secs(3), socket.read_to_end(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        String::from_utf8(bytes).unwrap()
    }
    async fn connect(&self) -> WebSocketStream<TcpStream> {
        let mut request = format!("ws://{}/ws", self.address)
            .into_client_request()
            .unwrap();
        request
            .headers_mut()
            .insert("user-agent", "parity-websocket".parse().unwrap());
        let socket = TcpStream::connect(self.address).await.unwrap();
        socket.set_nodelay(true).unwrap();
        client_async(request, socket).await.unwrap().0
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        self.server.stop_workers();
        self.task.abort();
    }
}
async fn ws_next(socket: &mut WebSocketStream<TcpStream>) -> Message {
    tokio::time::timeout(Duration::from_secs(3), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn uas_accepts_bare_token_and_exact_bearer_and_checks_method_before_auth() {
    let running = Running::start("secret").await;
    for token in ["secret", "Bearer secret"] {
        let response = running
            .request("GET", "/uas", &format!("Authorization: {token}\r\n"))
            .await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.ends_with("{}\n"));
    }
    for token in ["", "bearer secret", "Bearer wrong", "secret "] {
        let response = running
            .request("GET", "/uas", &format!("Authorization: {token}\r\n"))
            .await;
        // HTTP parsers trim optional whitespace around the header value.
        if token == "secret " {
            assert!(response.starts_with("HTTP/1.1 200"));
        } else {
            assert!(response.starts_with("HTTP/1.1 401"));
            assert!(response.ends_with("unauthorized\n"));
        }
    }
    for method in ["POST", "PUT", "DELETE", "OPTIONS", "HEAD"] {
        let response = running
            .request(method, "/uas", "Authorization: wrong\r\n")
            .await;
        assert!(response.starts_with("HTTP/1.1 405"), "{method}: {response}");
        assert!(response.to_lowercase().contains("allow: get\r\n"));
    }
    let disabled = Running::start("").await;
    assert!(
        disabled
            .request("POST", "/uas", "")
            .await
            .starts_with("HTTP/1.1 404")
    );
}

#[tokio::test]
async fn real_websocket_restart_notifies_only_capable_clients_and_closes_1012() {
    let running = Running::start("secret").await;
    let mut capable = running.connect().await;
    let mut legacy = running.connect().await;
    let caps = pb::ClientCapabilities {
        supports_protobuf: true,
        supports_compression: false,
        features: vec!["server_restarting".into()],
        ..Default::default()
    };
    capable
        .send(Message::Binary(wire::encode_envelope(
            "client_capabilities",
            caps.encode_to_vec(),
            8,
            false,
        )))
        .await
        .unwrap();
    assert_eq!(
        wire::decode_request(ws_next(&mut capable).await.into_data())
            .unwrap()
            .msg_type,
        "server_capabilities"
    );
    legacy
        .send(Message::Binary(wire::encode_envelope("ping", [], 0, false)))
        .await
        .unwrap();
    assert_eq!(
        wire::decode_request(ws_next(&mut legacy).await.into_data())
            .unwrap()
            .msg_type,
        "pong"
    );
    running.server.announce_restart();
    let notice = wire::decode_request(ws_next(&mut capable).await.into_data()).unwrap();
    assert_eq!(notice.msg_type, "server_restarting");
    assert_eq!(notice.request_id, 0);
    let p: pb::ServerRestartingPayload = notice.decode_payload().unwrap();
    assert_eq!(p.reason, "Server restarting");
    assert_eq!(p.eta_ms, 5000);
    let server = running.server.clone();
    let drain = tokio::spawn(async move { server.drain_clients().await });
    for socket in [&mut capable, &mut legacy] {
        let Message::Close(Some(frame)) = ws_next(socket).await else {
            panic!("expected restart close");
        };
        assert_eq!(u16::from(frame.code), 1012);
        assert_eq!(frame.reason, "server restarting");
        let _ = socket.flush().await;
    }
    drain.await.unwrap();
    running.server.stop_workers();
    running.server.save_state().await.unwrap();
}

#[tokio::test]
async fn malformed_application_frames_count_toward_rate_limit_and_excess_error_is_uncorrelated() {
    let running = Running::start("").await;
    let mut socket = running.connect().await;
    let start = Instant::now();
    for _ in 0..MAX_MESSAGES_PER_WINDOW + 3 {
        socket
            .send(Message::Binary(Bytes::from_static(&[0xff])))
            .await
            .unwrap();
    }
    let mut invalid = 0;
    let mut limited = 0;
    for _ in 0..=MAX_MESSAGES_PER_WINDOW {
        let message = wire::decode_request(ws_next(&mut socket).await.into_data()).unwrap();
        assert_eq!(message.request_id, 0);
        let p: pb::ErrorPayload = message.decode_payload().unwrap();
        match p.code.as_str() {
            "invalid_message" => {
                assert_eq!(p.message, "Invalid message format");
                invalid += 1;
            }
            "rate_limited" => {
                assert_eq!(p.message, "Too many messages");
                limited += 1;
            }
            other => panic!("unexpected error {other}"),
        }
    }
    assert_eq!((invalid, limited), (MAX_MESSAGES_PER_WINDOW, 1));
    assert!(start.elapsed() < MESSAGE_RATE_WINDOW);
    let _ = socket.close(None).await;
}

#[test]
fn protocol_heartbeat_leaves_time_for_control_pong() {
    assert!(PING_INTERVAL < READ_TIMEOUT);
    assert!(wall_ms() > 0);
}

#[tokio::test]
async fn reconnecting_host_receives_pending_joins_before_suggestions_without_extra_host_change() {
    let (s, room, host, guest, token, _) = fixture().await;
    s.remove_client(&host).await;
    drain(&guest);
    let applicant = client(&s, "applicant", UaTier::Allow);
    send(
        &s,
        &applicant,
        "join_room",
        pb::JoinRoomPayload {
            username: "Applicant".into(),
            room_code: room.code.clone(),
        },
    )
    .await;
    send(
        &s,
        &guest,
        "suggest_track",
        pb::SuggestTrackPayload {
            track_info: Some(pb::TrackInfo {
                id: "track".into(),
                ..Default::default()
            }),
        },
    )
    .await;
    let returning = client(&s, "temporary", UaTier::Allow);
    reconnect(&s, &returning, &token).await;
    assert!(typed::<pb::ReconnectedPayload>(&returning, "reconnected").is_host);
    assert_eq!(
        typed::<pb::JoinRequestPayload>(&returning, "join_request").user_id,
        "applicant"
    );
    assert_eq!(
        typed::<pb::SuggestionReceivedPayload>(&returning, "suggestion_received").from_user_id,
        "guest"
    );
    assert!(returning.take_message().is_none());
    assert_eq!(
        typed::<pb::UserReconnectedPayload>(&guest, "user_reconnected").user_id,
        "host"
    );
    assert!(guest.take_message().is_none());
}

#[tokio::test]
async fn empty_cleanup_rejects_pending_applicants_and_preserves_a_replacement_room() {
    let s = server(true);
    let host = client(&s, "host", UaTier::Allow);
    create(&s, &host).await;
    let room = host.room().unwrap();
    let pending = client(&s, "pending", UaTier::Allow);
    send(
        &s,
        &pending,
        "join_room",
        pb::JoinRoomPayload {
            username: "Pending".into(),
            room_code: room.code.clone(),
        },
    )
    .await;
    drain(&host);
    let now = GoTime::now();
    {
        let mut inner = room.inner.write();
        inner.clients.clear();
        inner.state.users.clear();
        inner.empty_since = Some(GoTime(now.0 - time::Duration::minutes(6)));
    }
    s.cleanup_empty_rooms_once(now).await;
    assert_eq!(
        typed::<pb::JoinRejectedPayload>(&pending, "join_rejected").reason,
        ROOM_UNAVAILABLE_REASON
    );
    assert!(pending.pending_room().is_none());
    assert!(!s.registry.read().rooms.contains_key(&room.code));
    let replacement = s.new_room(room.code.clone(), RoomInner::default());
    s.registry
        .write()
        .rooms
        .insert(room.code.clone(), replacement.clone());
    raw(&s, &host, "leave_room", []).await;
    assert!(Arc::ptr_eq(
        &s.registry.read().rooms[&room.code],
        &replacement
    ));
}

#[tokio::test]
async fn client_queue_byte_limit_is_inclusive_and_priority_pongs_drop_only_excess_samples() {
    let s = server(false);
    let c = client(&s, "bounded", UaTier::Allow);
    assert!(c.enqueue(vec![0; MAX_SEND_QUEUE_BYTES].into()));
    assert_eq!(c.outbound.lock().queued_bytes, MAX_SEND_QUEUE_BYTES);
    assert!(!c.enqueue(Bytes::from_static(&[1])));
    assert!(c.is_closed());
    assert_eq!(c.take_message().unwrap().len(), MAX_SEND_QUEUE_BYTES);
    assert_eq!(c.outbound.lock().queued_bytes, 0);
    let pongs = client(&s, "pongs", UaTier::Allow);
    for sequence in 0..PONG_QUEUE_CAPACITY + 2 {
        pongs.queue_pong(
            pb::PongPayload {
                sequence: sequence as u64,
                client_time: -1,
                ..Default::default()
            },
            sequence as u64 + 1,
        );
    }
    assert_eq!(pongs.outbound.lock().pongs.len(), PONG_QUEUE_CAPACITY);
    for sequence in 0..PONG_QUEUE_CAPACITY {
        let frame = wire::decode_request(pongs.take_pong(&s).unwrap()).unwrap();
        assert_eq!(frame.request_id, sequence as u64 + 1);
        let p: pb::PongPayload = frame.decode_payload().unwrap();
        assert_eq!(p.sequence, sequence as u64);
        assert!(p.server_send_time > 0);
    }
    assert!(pongs.take_pong(&s).is_none());
    assert!(!pongs.is_closed());
}

#[test]
fn generated_room_codes_ids_and_tokens_match_go_formats_and_do_not_repeat() {
    let mut ids = std::collections::HashSet::new();
    let mut tokens = std::collections::HashSet::new();
    for _ in 0..100 {
        let code = metroserver::server::generate_room_code();
        assert_eq!(code.len(), 8);
        assert!(
            code.bytes()
                .all(|b| ROOM_CODE_ALPHABET.as_bytes().contains(&b))
        );
        for prefix in ["user", "sug"] {
            let id = metroserver::server::generate_id(prefix);
            let fields = id.split('_').collect::<Vec<_>>();
            assert_eq!(fields.len(), 3);
            assert_eq!(fields[0], prefix);
            assert!(fields[1].parse::<u128>().unwrap() > 0);
            assert!(fields[2].parse::<u32>().unwrap() < 10000);
            assert!(ids.insert(id));
        }
        let token = metroserver::server::generate_token();
        assert_eq!(token.len(), 64);
        assert!(
            token
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
        assert!(tokens.insert(token));
    }
}
