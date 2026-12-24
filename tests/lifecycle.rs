mod common;

use common::*;
use metroserver::{
    client,
    config::*,
    policy::UaTier,
    state::RoomInner,
    wire::{self, pb},
};
use prost::Message;
use std::sync::{Arc, atomic::Ordering};

const GRACE_MS: i64 = RECONNECT_GRACE_PERIOD.as_millis() as i64;
const FAILOVER_MS: i64 = HOST_FAILOVER_TIMEOUT.as_millis() as i64;

fn away_since(inner: &RoomInner, id: &str) -> i64 {
    inner.member(id).unwrap().away_since().unwrap()
}

#[tokio::test]
async fn a_disconnected_guest_keeps_its_seat_and_returns_to_it() {
    let Fixture {
        s,
        room,
        host,
        guest,
        guest_token,
        ..
    } = room_fixture().await;
    s.remove_client(&guest).await;
    assert!(guest.room().is_none() && guest.is_closed());
    let p: pb::UserDisconnectedPayload = typed(&host, "user_disconnected");
    assert_eq!(
        (p.user_id.as_str(), p.username.as_str()),
        ("guest", "Guest")
    );
    assert!(!room.inner.read().users()[1].is_connected);
    assert_eq!(room.inner.read().state.revision, 0);
    let returning = client(&s, "temporary", UaTier::Allow);
    reconnect(&s, &returning, &guest_token).await;
    let p: pb::ReconnectedPayload = typed(&returning, "reconnected");
    assert_eq!(p.user_id, "guest");
    assert!(!p.is_host);
    assert!(p.state.unwrap().users.iter().all(|user| user.is_connected));
    assert_eq!(returning.id(), "guest");
    let p: pb::UserReconnectedPayload = typed(&host, "user_reconnected");
    assert_eq!(p.user_id, "guest");
}

#[tokio::test]
async fn only_members_get_a_reserved_seat() {
    let s = server();
    let outsider = client(&s, "outside", UaTier::Allow);
    s.remove_client(&outsider).await;
    let host = client(&s, "host", UaTier::Allow);
    create(&s, &host).await;
    let room = host.room().unwrap();
    let pending = client(&s, "pending", UaTier::Allow);
    ask_to_join(&s, &pending, &room).await;
    s.remove_client(&pending).await;
    assert!(pending.pending_room().is_none());
    assert!(room.inner.read().pending_joins.is_empty());
    assert_eq!(room.inner.read().members.len(), 1);
    assert_eq!(s.registry.read().clients.len(), 1);
}

#[tokio::test]
async fn a_new_connection_replaces_one_the_server_still_considers_alive() {
    let Fixture {
        s,
        room,
        host,
        guest,
        host_token,
        ..
    } = room_fixture().await;
    room.inner.write().last_host_sequence = 50;
    let replacement = client(&s, "temporary", UaTier::Allow);
    reconnect(&s, &replacement, &host_token).await;
    assert!(typed::<pb::ReconnectedPayload>(&replacement, "reconnected").is_host);
    assert!(host.is_closed());
    assert_eq!(room.inner.read().last_host_sequence, 0);
    // The old connection task cleans up later and must not touch the seat.
    s.remove_client(&host).await;
    assert!(room.inner.read().is_host(&replacement));
    assert_eq!(drain(&guest), ["user_disconnected", "user_reconnected"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_reconnects_leave_one_connection_in_the_seat() {
    let Fixture {
        s,
        room,
        guest,
        guest_token,
        ..
    } = room_fixture().await;
    s.remove_client(&guest).await;
    let mut tasks = Vec::new();
    for i in 0..8 {
        let c = client(&s, &format!("temporary-{i}"), UaTier::Allow);
        let (s, token) = (s.clone(), guest_token.clone());
        tasks.push(tokio::spawn(async move {
            reconnect(&s, &c, &token).await;
            c
        }));
    }
    let mut contenders = Vec::new();
    for task in tasks {
        contenders.push(task.await.unwrap());
    }
    let mut seated = 0;
    for c in contenders {
        if c.is_closed() {
            assert!(c.room().is_none());
        } else {
            assert_eq!(c.room().unwrap().code, room.code);
            seated += 1;
        }
    }
    assert_eq!(seated, 1);
    assert_eq!(room.inner.read().members.len(), 2);
    assert_eq!(room.inner.read().online().count(), 2);
}

#[tokio::test]
async fn clients_that_may_not_host_cannot_take_over_a_host_seat() {
    for live in [false, true] {
        let Fixture {
            s,
            room,
            host,
            host_token,
            ..
        } = room_fixture().await;
        if !live {
            s.remove_client(&host).await;
        }
        let denied = client(&s, "temporary", UaTier::Advert);
        reconnect(&s, &denied, &host_token).await;
        error(
            &denied,
            "host_not_allowed",
            "This client is not allowed to host rooms",
        );
        assert!(denied.room().is_none());
        assert_eq!(room.inner.read().host_id, "host");
        assert_eq!(host.is_closed(), !live);
    }
    let Fixture {
        s,
        guest,
        guest_token,
        ..
    } = room_fixture().await;
    s.remove_client(&guest).await;
    let returning = client(&s, "temporary", UaTier::Advert);
    reconnect(&s, &returning, &guest_token).await;
    let p: pb::ReconnectedPayload = typed(&returning, "reconnected");
    assert!(!p.is_host);
    assert_eq!(p.state.unwrap().queue_title, DEFAULT_ADVERT_TITLE);
    let p: pb::PlaybackActionPayload = typed(&returning, "sync_playback");
    assert_eq!(p.action, "sync_queue");
    assert_eq!(p.queue_title, DEFAULT_ADVERT_TITLE);
}

#[tokio::test]
async fn failover_picks_the_closest_deputy_and_the_owner_reclaims_the_room() {
    for (a_rtt, z_rtt, expected) in [
        (25, 25, "a"),
        (0, 0, "a"),
        (0, UNKNOWN_RTT_MS + 1, "a"),
        (80, 20, "z"),
        (0, 25, "z"),
    ] {
        let s = server();
        let host = client(&s, "host", UaTier::Allow);
        let token = create(&s, &host).await.session_token;
        let room = host.room().unwrap();
        let a = client(&s, "a", UaTier::Allow);
        join(&s, &host, &a, &room).await;
        let z = client(&s, "z", UaTier::Allow);
        join(&s, &host, &z, &room).await;
        a.rtt_ms.store(a_rtt, Ordering::Relaxed);
        z.rtt_ms.store(z_rtt, Ordering::Relaxed);
        s.remove_client(&host).await;
        drain(&a);
        drain(&z);
        let at = away_since(&room.inner.read(), "host");
        s.sweep_rooms(at + FAILOVER_MS - 1).await;
        assert_eq!(room.inner.read().host_id, "host");
        s.sweep_rooms(at + FAILOVER_MS).await;
        assert_eq!(room.inner.read().host_id, expected);
        assert_eq!(room.inner.read().owner_id, "host");
        for c in [&a, &z] {
            let p: pb::HostChangedPayload = typed(c, "host_changed");
            assert_eq!(p.new_host_id, expected);
        }
        let returning = client(&s, "temporary", UaTier::Allow);
        reconnect(&s, &returning, &token).await;
        assert!(typed::<pb::ReconnectedPayload>(&returning, "reconnected").is_host);
        assert!(room.inner.read().owner_id.is_empty());
        for c in [&a, &z] {
            assert_eq!(drain(c), ["user_reconnected", "host_changed"]);
        }
    }
}

#[tokio::test]
async fn an_explicit_transfer_ends_the_owners_claim() {
    let Fixture {
        s,
        room,
        host,
        guest,
        host_token,
        ..
    } = room_fixture().await;
    let other = client(&s, "other", UaTier::Allow);
    join(&s, &host, &other, &room).await;
    guest.rtt_ms.store(1, Ordering::Relaxed);
    s.remove_client(&host).await;
    let at = away_since(&room.inner.read(), "host");
    s.sweep_rooms(at + FAILOVER_MS).await;
    assert_eq!(room.inner.read().host_id, "guest");
    drain(&guest);
    let new_host_id = other.id();
    send(
        &s,
        &guest,
        "transfer_host",
        pb::TransferHostPayload { new_host_id },
    )
    .await;
    assert!(room.inner.read().owner_id.is_empty());
    let returning = client(&s, "temporary", UaTier::Allow);
    reconnect(&s, &returning, &host_token).await;
    assert!(!typed::<pb::ReconnectedPayload>(&returning, "reconnected").is_host);
    assert_eq!(room.inner.read().host_id, "other");
}

#[tokio::test]
async fn a_returning_guest_takes_a_hostless_room_or_ends_it() {
    for tier in [UaTier::Allow, UaTier::Advert] {
        let Fixture {
            s,
            room,
            host,
            guest,
            guest_token,
            ..
        } = room_fixture().await;
        s.remove_client(&guest).await;
        raw(&s, &host, "leave_room", []).await;
        assert!(room.inner.read().host_id.is_empty());
        let returning = client(&s, "temporary", tier);
        reconnect(&s, &returning, &guest_token).await;
        let p: pb::ReconnectedPayload = typed(&returning, "reconnected");
        assert_eq!(p.is_host, tier == UaTier::Allow);
        if tier == UaTier::Allow {
            assert_eq!(room.inner.read().host_id, "guest");
            continue;
        }
        let _: pb::PlaybackActionPayload = typed(&returning, "sync_playback");
        let kicked: pb::KickedPayload = typed(&returning, "kicked");
        assert_eq!(kicked.reason, ROOM_CLOSED_REASON);
        assert!(returning.room().is_none());
        let registry = s.registry.read();
        assert!(registry.rooms.is_empty() && registry.tokens.is_empty());
    }
}

#[tokio::test]
async fn seats_expire_strictly_after_the_grace_period() {
    let Fixture {
        s,
        room,
        host,
        guest,
        guest_token,
        ..
    } = room_fixture().await;
    suggest(&s, &guest, "suggested").await;
    s.remove_client(&guest).await;
    drain(&host);
    let at = away_since(&room.inner.read(), "guest");
    s.sweep_rooms(at + GRACE_MS).await;
    assert!(host.take_message().is_none());
    s.sweep_rooms(at + GRACE_MS + 1).await;
    let p: pb::UserLeftPayload = typed(&host, "user_left");
    assert_eq!(
        (p.user_id.as_str(), p.username.as_str()),
        ("guest", "Guest")
    );
    assert_eq!(room.inner.read().members.len(), 1);
    assert!(room.inner.read().suggestions.is_empty());
    let late = client(&s, "temporary", UaTier::Allow);
    for token in [guest_token.as_str(), "unknown"] {
        reconnect(&s, &late, token).await;
        error(&late, "session_not_found", "Session not found or expired");
    }
}

#[tokio::test]
async fn a_reconnect_between_expiry_and_cleanup_is_refused() {
    let Fixture {
        s,
        room,
        guest,
        guest_token,
        ..
    } = room_fixture().await;
    s.remove_client(&guest).await;
    room.inner.write().member_mut("guest").unwrap().seat =
        metroserver::state::Seat::Away(s.now_ms() - GRACE_MS - 1000);
    let late = client(&s, "temporary", UaTier::Allow);
    reconnect(&s, &late, &guest_token).await;
    error(&late, "session_expired", "Session has expired");
    assert!(late.room().is_none());
}

#[tokio::test]
async fn an_expired_host_leaves_before_its_successor_is_announced() {
    let Fixture {
        s,
        room,
        host,
        guest,
        ..
    } = room_fixture().await;
    s.remove_client(&host).await;
    drain(&guest);
    let at = away_since(&room.inner.read(), "host");
    s.sweep_rooms(at + GRACE_MS + 1).await;
    assert_eq!(room.inner.read().host_id, "guest");
    assert_eq!(drain(&guest), ["user_left", "host_changed"]);
}

#[tokio::test]
async fn a_room_ends_with_its_last_seat_and_turns_applicants_away() {
    let s = server();
    let host = client(&s, "host", UaTier::Allow);
    create(&s, &host).await;
    let room = host.room().unwrap();
    s.remove_client(&host).await;
    let applicant = client(&s, "applicant", UaTier::Allow);
    ask_to_join(&s, &applicant, &room).await;
    let at = away_since(&room.inner.read(), "host");
    s.sweep_rooms(at + GRACE_MS + 1).await;
    let p: pb::JoinRejectedPayload = typed(&applicant, "join_rejected");
    assert_eq!(p.reason, ROOM_UNAVAILABLE_REASON);
    assert!(applicant.pending_room().is_none());
    let registry = s.registry.read();
    assert!(registry.rooms.is_empty() && registry.tokens.is_empty());
}

#[tokio::test]
async fn kicking_an_absent_member_revokes_its_seat_and_work() {
    let Fixture {
        s,
        room,
        host,
        guest,
        guest_token,
        ..
    } = room_fixture().await;
    suggest(&s, &guest, "suggested").await;
    s.remove_client(&guest).await;
    drain(&host);
    let kick = pb::KickUserPayload {
        user_id: "guest".into(),
        reason: String::new(),
    };
    send(&s, &host, "kick_user", kick).await;
    assert_eq!(drain(&host), ["user_left"]);
    assert!(room.inner.read().suggestions.is_empty());
    assert_eq!(s.registry.read().tokens.len(), 1);
    let returning = client(&s, "temporary", UaTier::Allow);
    reconnect(&s, &returning, &guest_token).await;
    error(
        &returning,
        "session_not_found",
        "Session not found or expired",
    );
}

#[tokio::test]
async fn room_creation_budget_is_shared_by_source_across_connections() {
    let s = server();
    let source = "198.51.100.1".parse().unwrap();
    for i in 0..MAX_ROOM_CREATES_PER_SOURCE {
        let c = client_from(&s, &format!("creator-{i}"), UaTier::Allow, source);
        create(&s, &c).await;
    }
    let c = client_from(&s, "creator", UaTier::Allow, source);
    let username = "Creator".into();
    send(&s, &c, "create_room", pb::CreateRoomPayload { username }).await;
    error(
        &c,
        "rate_limited",
        "Too many rooms created; try again in a minute",
    );
    let other = client_from(&s, "other", UaTier::Allow, "198.51.100.2".parse().unwrap());
    create(&s, &other).await;
}

#[tokio::test]
async fn broadcast_respects_each_clients_compression_setting() {
    let s = server();
    let compressed = client(&s, "compressed", UaTier::Allow);
    let plain = client(&s, "plain", UaTier::Allow);
    negotiate(&s, &plain, &[]).await;
    let payload = pb::JoinRejectedPayload {
        reason: "compressible".repeat(100),
    };
    client::broadcast([&compressed, &plain], "join_rejected", &payload);
    for (c, expected) in [(&compressed, true), (&plain, false)] {
        let bytes = c.take_message().unwrap();
        let envelope = pb::Envelope::decode(bytes.clone()).unwrap();
        assert_eq!(envelope.compressed, expected);
        let decoded = wire::decode_request(bytes).unwrap();
        assert_eq!(
            decoded.decode_payload::<pb::JoinRejectedPayload>().unwrap(),
            payload
        );
    }
}

#[tokio::test]
async fn a_client_that_stops_reading_is_disconnected_at_the_queue_limits() {
    let s = server();
    let c = client(&s, "bytes", UaTier::Allow);
    assert!(c.enqueue(vec![0; MAX_SEND_QUEUE_BYTES].into()));
    assert!(!c.is_closed());
    assert!(!c.enqueue(vec![1].into()));
    assert!(c.is_closed());
    let c = client(&s, "count", UaTier::Allow);
    for _ in 0..SEND_QUEUE_CAPACITY {
        assert!(c.enqueue(vec![0].into()));
    }
    assert!(!c.enqueue(vec![0].into()));
    assert!(c.is_closed());
}

#[tokio::test]
async fn a_returning_host_receives_the_work_that_waited_for_it() {
    let Fixture {
        s,
        room,
        host,
        guest,
        host_token,
        ..
    } = room_fixture().await;
    s.remove_client(&host).await;
    drain(&guest);
    let applicant = client(&s, "applicant", UaTier::Allow);
    ask_to_join(&s, &applicant, &room).await;
    suggest(&s, &guest, "track").await;
    let returning = client(&s, "temporary", UaTier::Allow);
    reconnect(&s, &returning, &host_token).await;
    assert!(typed::<pb::ReconnectedPayload>(&returning, "reconnected").is_host);
    let p: pb::JoinRequestPayload = typed(&returning, "join_request");
    assert_eq!(
        (p.user_id.as_str(), p.username.as_str()),
        ("applicant", "Guest")
    );
    let p: pb::SuggestionReceivedPayload = typed(&returning, "suggestion_received");
    assert_eq!(p.from_user_id, "guest");
    assert!(returning.take_message().is_none());
    assert_eq!(drain(&guest), ["user_reconnected"]);
}

#[tokio::test]
async fn a_new_host_receives_pending_work_and_can_decide_it() {
    let Fixture {
        s,
        room,
        host,
        guest,
        ..
    } = room_fixture().await;
    let applicant = client(&s, "applicant", UaTier::Allow);
    ask_to_join(&s, &applicant, &room).await;
    suggest(&s, &guest, "track").await;
    drain(&host);
    let new_host_id = guest.id();
    send(
        &s,
        &host,
        "transfer_host",
        pb::TransferHostPayload { new_host_id },
    )
    .await;
    assert_eq!(drain(&host), ["host_changed"]);
    assert_eq!(
        drain(&guest),
        ["host_changed", "join_request", "suggestion_received"]
    );
    approve(&s, &guest, applicant.id()).await;
    let _: pb::JoinApprovedPayload = typed(&applicant, "join_approved");
}

#[tokio::test]
async fn withdrawing_a_join_request_changes_the_id_the_host_saw() {
    let Fixture { s, room, host, .. } = room_fixture().await;
    let applicant = client(&s, "applicant", UaTier::Allow);
    ask_to_join(&s, &applicant, &room).await;
    drain(&host);
    raw(&s, &applicant, "leave_room", []).await;
    assert!(applicant.pending_room().is_none());
    assert_ne!(applicant.id(), "applicant");
    approve(&s, &host, "applicant".into()).await;
    error(&host, "join_request_not_found", "Join request not found");
}

#[tokio::test]
async fn suggestion_outcomes_wait_for_an_absent_author() {
    let Fixture {
        s,
        room,
        host,
        guest,
        guest_token,
        ..
    } = room_fixture().await;
    suggest(&s, &guest, "first").await;
    suggest(&s, &guest, "second").await;
    let first: pb::SuggestionReceivedPayload = typed(&host, "suggestion_received");
    let second: pb::SuggestionReceivedPayload = typed(&host, "suggestion_received");
    // The approval broadcast overflows this connection before the outcome is sent.
    while guest.enqueue(vec![0].into()) {}
    let suggestion_id = first.suggestion_id.clone();
    send(
        &s,
        &host,
        "approve_suggestion",
        pb::ApproveSuggestionPayload { suggestion_id },
    )
    .await;
    s.remove_client(&guest).await;
    let reject = pb::RejectSuggestionPayload {
        suggestion_id: second.suggestion_id,
        reason: " no\0 ".into(),
    };
    send(&s, &host, "reject_suggestion", reject).await;
    assert_eq!(room.inner.read().member("guest").unwrap().notices.len(), 2);
    let returning = client(&s, "temporary", UaTier::Allow);
    reconnect(&s, &returning, &guest_token).await;
    let _: pb::ReconnectedPayload = typed(&returning, "reconnected");
    let p: pb::SuggestionApprovedPayload = typed(&returning, "suggestion_approved");
    assert_eq!(p.suggestion_id, first.suggestion_id);
    assert_eq!(p.track_info.unwrap().suggested_by, "Guest");
    let p: pb::SuggestionRejectedPayload = typed(&returning, "suggestion_rejected");
    assert_eq!(p.reason, "no");
    assert!(
        room.inner
            .read()
            .member("guest")
            .unwrap()
            .notices
            .is_empty()
    );
}

#[tokio::test]
async fn a_matching_ping_does_not_wait_for_the_delivery_gate() {
    let Fixture { s, room, guest, .. } = room_fixture().await;
    room.inner.write().state.current_track = Some(record("track"));
    let _gate = room.sync_gate.lock().await;
    let p = pb::PingPayload {
        has_position: true,
        track_id: "track".into(),
        has_state_hash: true,
        state_hash: room.inner.read().state.hash(),
        ..Default::default()
    };
    within(send(&s, &guest, "ping", p)).await;
    let p = pong(&guest);
    assert!(p.drift_valid && !p.state_mismatch);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshots_and_broadcasts_arrive_in_revision_order() {
    let Fixture { s, host, guest, .. } = room_fixture().await;
    let writer = tokio::spawn({
        let (s, host) = (s.clone(), host.clone());
        async move {
            for _ in 0..100 {
                let p = pb::PlaybackActionPayload {
                    action: "set_volume".into(),
                    ..Default::default()
                };
                action(&s, &host, p).await;
                tokio::task::yield_now().await;
            }
        }
    });
    for _ in 0..100 {
        raw(&s, &guest, "request_sync", []).await;
        tokio::task::yield_now().await;
    }
    writer.await.unwrap();
    let mut previous = 0;
    while let Some(bytes) = guest.take_message() {
        let message = wire::decode_request(bytes).unwrap();
        let revision = if message.msg_type == "sync_state" {
            let p: pb::SyncStatePayload = message.decode_payload().unwrap();
            p.revision
        } else {
            let p: pb::PlaybackActionPayload = message.decode_payload().unwrap();
            p.revision
        };
        assert!(revision >= previous);
        previous = revision;
    }
    assert_eq!(previous, 100);
    assert!(!Arc::ptr_eq(&host, &guest));
}
