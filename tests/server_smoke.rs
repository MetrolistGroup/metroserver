use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use metroserver::{
    client::Client,
    config::*,
    http::validate_upgrade,
    model::*,
    policy::UaPolicy,
    server::{RoomInner, Server, generate_id, wall_ms},
    store::Store,
    wire::{self, DecodedRequest, pb},
};
use prost::Message as _;
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{Message, client::IntoClientRequest},
};

fn server() -> Arc<Server> {
    Server::new(
        Config::from_lookup(|_| None).unwrap(),
        Arc::new(Store::open_in_memory()),
        UaPolicy::default(),
    )
}
fn client(server: &Server, ua: &str) -> Arc<Client> {
    let client = server.new_client(String::new(), ua);
    server
        .registry
        .write()
        .clients
        .insert(client.connection_id, client.clone());
    client
}
async fn dispatch<M: prost::Message>(
    server: &Server,
    client: &Arc<Client>,
    kind: &str,
    payload: &M,
    id: u64,
) {
    server
        .handle_message(
            client,
            wire::encode_envelope(kind, payload.encode_to_vec(), id, false),
            server.now_ms(),
        )
        .await;
}
fn next(client: &Client) -> DecodedRequest {
    wire::decode_request(client.take_message().expect("expected queued message")).unwrap()
}
fn typed<M: prost::Message + Default>(client: &Client, kind: &str) -> M {
    let message = next(client);
    assert_eq!(message.msg_type, kind);
    message.decode_payload().unwrap()
}
fn drain(client: &Client) {
    while client.take_message().is_some() {}
}
async fn negotiate(server: &Server, client: &Arc<Client>, features: &[&str]) {
    dispatch(
        server,
        client,
        MSG_TYPE_CLIENT_CAPABILITIES,
        &pb::ClientCapabilities {
            supports_protobuf: true,
            supports_compression: false,
            features: features.iter().map(|s| (*s).into()).collect(),
            ..Default::default()
        },
        0,
    )
    .await;
    let _: pb::ServerCapabilities = typed(client, MSG_TYPE_SERVER_CAPABILITIES);
}
async fn room(server: &Server, host: &Arc<Client>) -> pb::RoomCreatedPayload {
    dispatch(
        server,
        host,
        MSG_TYPE_CREATE_ROOM,
        &pb::CreateRoomPayload {
            username: "Host".into(),
        },
        5,
    )
    .await;
    let response = next(host);
    assert_eq!(response.request_id, 5);
    assert_eq!(response.msg_type, MSG_TYPE_ROOM_CREATED);
    response.decode_payload().unwrap()
}
async fn join(
    server: &Server,
    host: &Arc<Client>,
    guest: &Arc<Client>,
    code: &str,
) -> pb::JoinApprovedPayload {
    dispatch(
        server,
        guest,
        MSG_TYPE_JOIN_ROOM,
        &pb::JoinRoomPayload {
            room_code: code.to_lowercase(),
            username: "Guest".into(),
        },
        0,
    )
    .await;
    let join: pb::JoinRequestPayload = typed(host, MSG_TYPE_JOIN_REQUEST);
    dispatch(
        server,
        host,
        MSG_TYPE_APPROVE_JOIN,
        &pb::ApproveJoinPayload {
            user_id: join.user_id,
        },
        0,
    )
    .await;
    let approval = typed(guest, MSG_TYPE_JOIN_APPROVED);
    let _: pb::UserJoinedPayload = typed(host, MSG_TYPE_USER_JOINED);
    approval
}
async fn action(server: &Server, host: &Arc<Client>, action: &str, track_id: &str, sequence: u64) {
    dispatch(
        server,
        host,
        MSG_TYPE_PLAYBACK_ACTION,
        &pb::PlaybackActionPayload {
            action: action.into(),
            track_info: (!track_id.is_empty()).then(|| pb::TrackInfo {
                id: track_id.into(),
                ..Default::default()
            }),
            host_sequence: sequence,
            ..Default::default()
        },
        0,
    )
    .await;
}

#[tokio::test]
async fn correlation_capabilities_validation_and_ack_order() {
    let server = server();
    let host = client(&server, "");
    dispatch(&server, &host, "unknown", &pb::PingPayload::default(), 91).await;
    let reply = next(&host);
    assert_eq!(reply.request_id, 91);
    assert_eq!(
        reply.decode_payload::<pb::ErrorPayload>().unwrap().code,
        "unknown_message_type"
    );
    negotiate(
        &server,
        &host,
        &[
            FEATURE_REQUEST_ID,
            FEATURE_REQUEST_ID,
            FEATURE_TRACK_REVISION,
        ],
    )
    .await;
    dispatch(
        &server,
        &host,
        MSG_TYPE_CLIENT_CAPABILITIES,
        &pb::ClientCapabilities {
            supports_protobuf: true,
            ..Default::default()
        },
        12,
    )
    .await;
    assert_eq!(
        typed::<pb::ErrorPayload>(&host, MSG_TYPE_ERROR).code,
        "capabilities_already_set"
    );
    room(&server, &host).await;
    dispatch(
        &server,
        &host,
        MSG_TYPE_PLAYBACK_ACTION,
        &pb::PlaybackActionPayload {
            action: ACTION_SET_VOLUME.into(),
            volume: 0.5,
            ..Default::default()
        },
        77,
    )
    .await;
    let broadcast = next(&host);
    assert_eq!(broadcast.msg_type, MSG_TYPE_SYNC_PLAYBACK);
    assert_eq!(broadcast.request_id, 0);
    let ack = next(&host);
    assert_eq!(ack.msg_type, MSG_TYPE_ACK);
    assert_eq!(ack.request_id, 77);
    assert!(ack.payload.is_empty());
    dispatch(
        &server,
        &host,
        MSG_TYPE_LEAVE_ROOM,
        &pb::LeaveRoomPayload {},
        0,
    )
    .await;
    dispatch(
        &server,
        &host,
        MSG_TYPE_CLIENT_CAPABILITIES,
        &pb::ClientCapabilities {
            supports_protobuf: true,
            ..Default::default()
        },
        0,
    )
    .await;
    assert_eq!(
        typed::<pb::ErrorPayload>(&host, MSG_TYPE_ERROR).code,
        "capabilities_too_late"
    );
}

#[tokio::test]
async fn queue_order_duplicates_replace_and_host_sequences() {
    let server = server();
    let host = client(&server, "");
    room(&server, &host).await;
    let queue = ["a", "a", "b"]
        .map(|id| pb::TrackInfo {
            id: id.into(),
            ..Default::default()
        })
        .to_vec();
    dispatch(
        &server,
        &host,
        MSG_TYPE_PLAYBACK_ACTION,
        &pb::PlaybackActionPayload {
            action: ACTION_SYNC_QUEUE.into(),
            queue,
            queue_title: " Title\0 ".into(),
            host_sequence: 4,
            ..Default::default()
        },
        0,
    )
    .await;
    let synced: pb::PlaybackActionPayload = typed(&host, MSG_TYPE_SYNC_PLAYBACK);
    assert_eq!(
        synced
            .queue
            .iter()
            .map(|t| t.id.as_str())
            .collect::<Vec<_>>(),
        ["a", "a", "b"]
    );
    assert_eq!(synced.queue_title, "Title");
    assert_eq!(synced.revision, 1);
    action(&server, &host, ACTION_SKIP_NEXT, "", 9).await;
    assert!(host.take_message().is_none());
    action(&server, &host, ACTION_CHANGE_TRACK, "a", 5).await;
    let changed: pb::PlaybackActionPayload = typed(&host, MSG_TYPE_SYNC_PLAYBACK);
    assert_eq!(
        changed
            .queue
            .iter()
            .map(|t| t.id.as_str())
            .collect::<Vec<_>>(),
        ["a", "b"]
    );
    assert_eq!(changed.origin_user_id, host.id());
    assert_eq!(changed.host_sequence, 0);
    action(&server, &host, ACTION_QUEUE_CLEAR, "", 5).await;
    assert_eq!(
        typed::<pb::ErrorPayload>(&host, MSG_TYPE_ERROR).code,
        "stale_action"
    );
    dispatch(
        &server,
        &host,
        MSG_TYPE_PLAYBACK_ACTION,
        &pb::PlaybackActionPayload {
            action: ACTION_CHANGE_TRACK.into(),
            track_info: Some(pb::TrackInfo {
                id: "c".into(),
                ..Default::default()
            }),
            replace_queue: true,
            host_sequence: 6,
            ..Default::default()
        },
        0,
    )
    .await;
    let changed: pb::PlaybackActionPayload = typed(&host, MSG_TYPE_SYNC_PLAYBACK);
    assert!(changed.queue.is_empty());
    let room = host.room().unwrap();
    assert_eq!(room.inner.read().state.revision, 3);
    assert_eq!(room.inner.read().track_revision, 3);
}

#[tokio::test]
async fn buffer_ready_drift_canary_and_shared_sync_cooldown() {
    let server = server();
    let host = client(&server, "");
    let guest = client(&server, "");
    negotiate(&server, &guest, &[FEATURE_REQUEST_ID]).await;
    let created = room(&server, &host).await;
    join(&server, &host, &guest, &created.room_code).await;
    action(&server, &host, ACTION_CHANGE_TRACK, "track", 1).await;
    drain(&host);
    drain(&guest);
    action(&server, &host, ACTION_SET_VOLUME, "", 2).await;
    drain(&host);
    drain(&guest);
    let readiness = pb::BufferReadyPayload {
        track_id: "track".into(),
        track_revision: 1,
    };
    dispatch(&server, &guest, MSG_TYPE_BUFFER_READY, &readiness, 88).await;
    let seek: pb::PlaybackActionPayload = typed(&guest, MSG_TYPE_SYNC_PLAYBACK);
    let pause: pb::PlaybackActionPayload = typed(&guest, MSG_TYPE_SYNC_PLAYBACK);
    assert_eq!(
        (seek.action.as_str(), pause.action.as_str()),
        (ACTION_SEEK, ACTION_PAUSE)
    );
    assert_eq!(seek.server_time, pause.server_time);
    assert_eq!(seek.revision, 2);
    assert_eq!(seek.volume, 0.0);
    assert!(seek.origin_user_id.is_empty());
    let completion = next(&guest);
    assert_eq!(completion.msg_type, MSG_TYPE_BUFFER_COMPLETE);
    assert_eq!(completion.request_id, 88);
    dispatch(&server, &host, MSG_TYPE_BUFFER_READY, &readiness, 0).await;
    let _: pb::BufferCompletePayload = typed(&host, MSG_TYPE_BUFFER_COMPLETE);
    assert!(host.take_message().is_none());
    let now = server.now_ms();
    dispatch(
        &server,
        &guest,
        MSG_TYPE_PING,
        &pb::PingPayload {
            client_time: 12,
            sequence: 45,
            has_position: true,
            track_id: "track".into(),
            position: 100,
            position_captured_at_server_time: now,
            has_state_hash: true,
            state_hash: 0,
        },
        99,
    )
    .await;
    let pong = wire::decode_request(guest.take_pong(&server).unwrap()).unwrap();
    assert_eq!(pong.request_id, 99);
    let pong: pb::PongPayload = pong.decode_payload().unwrap();
    assert!(pong.drift_valid);
    assert_eq!(pong.drift_ms, 100);
    assert!(pong.state_mismatch);
    assert!(pong.server_send_time >= pong.server_receive_time);
    let snapshot: pb::SyncStatePayload = typed(&guest, MSG_TYPE_SYNC_STATE);
    assert_eq!(snapshot.revision, 2);
    dispatch(
        &server,
        &guest,
        MSG_TYPE_REQUEST_SYNC,
        &pb::LeaveRoomPayload {},
        0,
    )
    .await;
    assert_eq!(
        typed::<pb::ErrorPayload>(&guest, MSG_TYPE_ERROR).code,
        "sync_rate_limited"
    );
    dispatch(
        &server,
        &guest,
        MSG_TYPE_BUFFER_READY,
        &pb::BufferReadyPayload {
            track_revision: 2,
            ..readiness
        },
        0,
    )
    .await;
    assert_eq!(
        typed::<pb::ErrorPayload>(&guest, MSG_TYPE_ERROR).code,
        "stale_track"
    );
}

#[tokio::test]
async fn metadata_update_feature_filter_and_timeline_preservation() {
    let server = server();
    let host = client(&server, "");
    let guest = client(&server, "");
    negotiate(&server, &host, &[FEATURE_UPDATE_TRACK]).await;
    let created = room(&server, &host).await;
    join(&server, &host, &guest, &created.room_code).await;
    action(&server, &host, ACTION_CHANGE_TRACK, "track", 1).await;
    drain(&host);
    drain(&guest);
    dispatch(
        &server,
        &host,
        MSG_TYPE_PLAYBACK_ACTION,
        &pb::PlaybackActionPayload {
            action: ACTION_PLAY.into(),
            position: 100,
            ..Default::default()
        },
        0,
    )
    .await;
    drain(&host);
    drain(&guest);
    let state = host.room().unwrap().inner.read().state.clone();
    action(&server, &host, ACTION_UPDATE_TRACK, "track", 2).await;
    let update: pb::PlaybackActionPayload = typed(&host, MSG_TYPE_SYNC_PLAYBACK);
    assert_eq!(update.action, ACTION_UPDATE_TRACK);
    assert!(guest.take_message().is_none());
    let updated = host.room().unwrap().inner.read().state.clone();
    assert_eq!(state.last_update, updated.last_update);
    assert_eq!(state.position, updated.position);
    assert!(updated.is_playing);
    assert_eq!(state.state_hash(), updated.state_hash());
}

#[tokio::test]
async fn live_reconnect_replaces_socket_without_stale_cleanup_removing_new_member() {
    let server = server();
    let host = client(&server, "");
    let created = room(&server, &host).await;
    let replacement = client(&server, "");
    dispatch(
        &server,
        &replacement,
        MSG_TYPE_RECONNECT,
        &pb::ReconnectPayload {
            session_token: created.session_token.clone(),
        },
        123,
    )
    .await;
    let response = next(&replacement);
    assert_eq!(response.request_id, 123);
    let response: pb::ReconnectedPayload = response.decode_payload().unwrap();
    assert!(response.is_host);
    assert_eq!(response.user_id, created.user_id);
    assert!(host.is_closed());
    server.remove_client(&host).await;
    assert!(Arc::ptr_eq(
        replacement
            .room()
            .unwrap()
            .inner
            .read()
            .clients
            .get(&created.user_id)
            .unwrap(),
        &replacement
    ));
    assert!(
        !server
            .registry
            .read()
            .sessions
            .contains_key(&created.session_token)
    );
    assert_eq!(
        server.registry.read().active_tokens[&created.session_token].connection_id,
        replacement.connection_id
    );
}

#[tokio::test]
async fn failover_uses_lowest_rtt_and_owner_reclaims() {
    let server = server();
    let host = client(&server, "");
    let a = client(&server, "");
    let b = client(&server, "");
    let created = room(&server, &host).await;
    join(&server, &host, &a, &created.room_code).await;
    join(&server, &host, &b, &created.room_code).await;
    drain(&a);
    a.rtt_ms.store(80, Ordering::Relaxed);
    b.rtt_ms.store(20, Ordering::Relaxed);
    server.remove_client(&host).await;
    drain(&a);
    drain(&b);
    let disconnected = server.registry.read().sessions[&created.session_token].disconnect_at;
    server
        .failover_hosts_once(GoTime(
            disconnected.0 + time::Duration::seconds(30) - time::Duration::nanoseconds(1),
        ))
        .await;
    assert_eq!(
        a.room().unwrap().inner.read().state.host_id,
        created.user_id
    );
    server
        .failover_hosts_once(GoTime(disconnected.0 + time::Duration::seconds(30)))
        .await;
    assert_eq!(a.room().unwrap().inner.read().state.host_id, b.id());
    assert_eq!(a.room().unwrap().inner.read().owner_id, created.user_id);
    let announcement: pb::HostChangedPayload = typed(&a, MSG_TYPE_HOST_CHANGED);
    assert_eq!(announcement.new_host_id, b.id());
    drain(&b);
    let returning = client(&server, "");
    dispatch(
        &server,
        &returning,
        MSG_TYPE_RECONNECT,
        &pb::ReconnectPayload {
            session_token: created.session_token,
        },
        0,
    )
    .await;
    assert!(typed::<pb::ReconnectedPayload>(&returning, MSG_TYPE_RECONNECTED).is_host);
    assert!(returning.room().unwrap().inner.read().owner_id.is_empty());
}

#[tokio::test]
async fn reconnect_claim_is_exclusive_and_cancellation_releases_it() {
    let server = server();
    let host = client(&server, "");
    let created = room(&server, &host).await;
    let room = host.room().unwrap();
    server.remove_client(&host).await;
    let gate = room.sync_gate.lock().await;
    let returning = client(&server, "");
    let task_server = server.clone();
    let task_client = returning.clone();
    let token = created.session_token.clone();
    let task = tokio::spawn(async move {
        dispatch(
            &task_server,
            &task_client,
            MSG_TYPE_RECONNECT,
            &pb::ReconnectPayload {
                session_token: token,
            },
            0,
        )
        .await;
    });
    tokio::task::yield_now().await;
    assert!(server.registry.read().sessions[&created.session_token].claimed);
    let loser = client(&server, "");
    dispatch(
        &server,
        &loser,
        MSG_TYPE_RECONNECT,
        &pb::ReconnectPayload {
            session_token: created.session_token.clone(),
        },
        0,
    )
    .await;
    assert_eq!(
        typed::<pb::ErrorPayload>(&loser, MSG_TYPE_ERROR).code,
        "session_not_found"
    );
    task.abort();
    let _ = task.await;
    assert!(!server.registry.read().sessions[&created.session_token].claimed);
    drop(gate);
    dispatch(
        &server,
        &returning,
        MSG_TYPE_RECONNECT,
        &pb::ReconnectPayload {
            session_token: created.session_token,
        },
        0,
    )
    .await;
    assert!(typed::<pb::ReconnectedPayload>(&returning, MSG_TYPE_RECONNECTED).is_host);
}

#[tokio::test]
async fn suggestions_recover_duplicate_id_and_replay_offline_outcome() {
    let server = server();
    let host = client(&server, "");
    let guest = client(&server, "");
    negotiate(&server, &guest, &[FEATURE_SUGGESTION_ACK]).await;
    let created = room(&server, &host).await;
    let approved = join(&server, &host, &guest, &created.room_code).await;
    let payload = pb::SuggestTrackPayload {
        track_info: Some(pb::TrackInfo {
            id: "suggested".into(),
            ..Default::default()
        }),
    };
    dispatch(&server, &guest, MSG_TYPE_SUGGEST_TRACK, &payload, 9).await;
    let submitted: pb::SuggestionSubmittedPayload = typed(&guest, MSG_TYPE_SUGGESTION_SUBMITTED);
    let _: pb::SuggestionReceivedPayload = typed(&host, MSG_TYPE_SUGGESTION_RECEIVED);
    dispatch(&server, &guest, MSG_TYPE_SUGGEST_TRACK, &payload, 10).await;
    assert_eq!(
        typed::<pb::SuggestionSubmittedPayload>(&guest, MSG_TYPE_SUGGESTION_SUBMITTED)
            .suggestion_id,
        submitted.suggestion_id
    );
    assert!(host.take_message().is_none());
    server.remove_client(&guest).await;
    drain(&host);
    dispatch(
        &server,
        &host,
        MSG_TYPE_APPROVE_SUGGESTION,
        &pb::ApproveSuggestionPayload {
            suggestion_id: submitted.suggestion_id.clone(),
        },
        0,
    )
    .await;
    let broadcast: pb::PlaybackActionPayload = typed(&host, MSG_TYPE_SYNC_PLAYBACK);
    assert_eq!(broadcast.action, ACTION_QUEUE_ADD);
    assert_eq!(broadcast.volume, 0.0);
    assert_eq!(broadcast.position, 0);
    assert!(broadcast.queue_title.is_empty());
    assert_eq!(broadcast.track_info.unwrap().suggested_by, "Guest");
    let returning = client(&server, "");
    dispatch(
        &server,
        &returning,
        MSG_TYPE_RECONNECT,
        &pb::ReconnectPayload {
            session_token: approved.session_token,
        },
        0,
    )
    .await;
    let _: pb::ReconnectedPayload = typed(&returning, MSG_TYPE_RECONNECTED);
    assert_eq!(
        typed::<pb::SuggestionApprovedPayload>(&returning, MSG_TYPE_SUGGESTION_APPROVED)
            .suggestion_id,
        submitted.suggestion_id
    );
}

#[tokio::test]
async fn offline_kick_revokes_tokens_and_final_leave_rejects_pending_join() {
    let server = server();
    let host = client(&server, "");
    let guest = client(&server, "");
    let pending = client(&server, "");
    let created = room(&server, &host).await;
    let approved = join(&server, &host, &guest, &created.room_code).await;
    server.remove_client(&guest).await;
    drain(&host);
    dispatch(
        &server,
        &host,
        MSG_TYPE_KICK_USER,
        &pb::KickUserPayload {
            user_id: approved.user_id.clone(),
            reason: "\0".into(),
        },
        0,
    )
    .await;
    let _: pb::UserLeftPayload = typed(&host, MSG_TYPE_USER_LEFT);
    assert!(
        !server
            .registry
            .read()
            .sessions
            .contains_key(&approved.session_token)
    );
    assert!(
        !server
            .registry
            .read()
            .user_tokens
            .contains_key(&(created.room_code.clone(), approved.user_id))
    );
    dispatch(
        &server,
        &pending,
        MSG_TYPE_JOIN_ROOM,
        &pb::JoinRoomPayload {
            room_code: created.room_code.clone(),
            username: "Pending".into(),
        },
        0,
    )
    .await;
    drain(&host);
    dispatch(
        &server,
        &host,
        MSG_TYPE_LEAVE_ROOM,
        &pb::LeaveRoomPayload {},
        0,
    )
    .await;
    assert!(
        !server
            .registry
            .read()
            .rooms
            .contains_key(&created.room_code)
    );
    assert_eq!(
        typed::<pb::JoinRejectedPayload>(&pending, MSG_TYPE_JOIN_REJECTED).reason,
        ROOM_UNAVAILABLE_REASON
    );
    assert!(pending.pending_room().is_none());
}

#[tokio::test]
async fn queue_overflow_is_bounded_and_can_publish_session_later() {
    let server = server();
    let host = client(&server, "");
    let created = room(&server, &host).await;
    for _ in 0..SEND_QUEUE_CAPACITY {
        assert!(host.enqueue(Bytes::from_static(b"x")));
    }
    assert!(!host.enqueue(Bytes::from_static(b"overflow")));
    assert!(host.is_closed());
    assert_eq!(host.outbound.lock().queued_bytes, SEND_QUEUE_CAPACITY);
    server.remove_client(&host).await;
    assert!(
        server
            .registry
            .read()
            .sessions
            .contains_key(&created.session_token)
    );
    let client = client(&server, "");
    assert!(client.enqueue(Bytes::from(vec![0; MAX_SEND_QUEUE_BYTES])));
    assert!(!client.enqueue(Bytes::from_static(b"x")));
}

#[tokio::test]
async fn mixed_policy_generations_keep_their_own_advert_title() {
    let server = server();
    let host = client(&server, "");
    let created = room(&server, &host).await;
    *server.policy.write() = Arc::new(UaPolicy {
        advert: vec!["advert".into()],
        advert_title: "Old title".into(),
        ..UaPolicy::default()
    });
    let first = client(&server, "advert");
    join(&server, &host, &first, &created.room_code).await;
    drain(&first);
    *server.policy.write() = Arc::new(UaPolicy {
        advert: vec!["advert".into()],
        advert_title: "New title".into(),
        ..UaPolicy::default()
    });
    let second = client(&server, "advert");
    join(&server, &host, &second, &created.room_code).await;
    drain(&first);
    drain(&second);
    action(&server, &host, ACTION_QUEUE_ADD, "a", 0).await;
    assert_eq!(
        typed::<pb::PlaybackActionPayload>(&first, MSG_TYPE_SYNC_PLAYBACK).queue_title,
        "Old title"
    );
    assert_eq!(
        typed::<pb::PlaybackActionPayload>(&second, MSG_TYPE_SYNC_PLAYBACK).queue_title,
        "New title"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_snapshot_and_playback_delivery_preserve_revision_order() {
    let server = server();
    let host = client(&server, "");
    let guest = client(&server, "");
    let created = room(&server, &host).await;
    join(&server, &host, &guest, &created.room_code).await;
    let writer_server = server.clone();
    let writer_host = host.clone();
    let writer = tokio::spawn(async move {
        for _ in 0..100 {
            action(&writer_server, &writer_host, ACTION_SET_VOLUME, "", 0).await;
            tokio::task::yield_now().await;
        }
    });
    for _ in 0..100 {
        dispatch(
            &server,
            &guest,
            MSG_TYPE_REQUEST_SYNC,
            &pb::LeaveRoomPayload {},
            0,
        )
        .await;
        tokio::task::yield_now().await;
    }
    writer.await.unwrap();
    let mut previous = 0;
    while let Some(bytes) = guest.take_message() {
        let message = wire::decode_request(bytes).unwrap();
        let revision = if message.msg_type == MSG_TYPE_SYNC_STATE {
            message
                .decode_payload::<pb::SyncStatePayload>()
                .unwrap()
                .revision
        } else {
            message
                .decode_payload::<pb::PlaybackActionPayload>()
                .unwrap()
                .revision
        };
        assert!(revision >= previous);
        previous = revision;
    }
    assert_eq!(previous, 100);
}

#[tokio::test]
async fn dirty_flush_restore_and_deletion_preserve_current_records() {
    let server = server();
    let host = client(&server, "");
    let created = room(&server, &host).await;
    action(&server, &host, ACTION_CHANGE_TRACK, "current", 0).await;
    drain(&host);
    server.flush_state(false).await.unwrap();
    let room = host.room().unwrap();
    let generation = room.persist_gen.load(Ordering::Acquire);
    assert_eq!(generation, room.flushed_gen.load(Ordering::Acquire));
    let before = server.store.load_state().unwrap();
    server.flush_state(false).await.unwrap();
    assert_eq!(
        before.flushed_at_ms,
        server.store.load_state().unwrap().flushed_at_ms
    );
    let restored = Server::new(
        server.config.clone(),
        server.store.clone(),
        UaPolicy::default(),
    );
    restored.load_state().await.unwrap();
    let restored_room = restored.registry.read().rooms[&created.room_code].clone();
    assert!(restored_room.inner.read().host.is_none());
    assert!(restored_room.inner.read().clients.is_empty());
    assert!(
        restored_room
            .inner
            .read()
            .state
            .users
            .iter()
            .all(|u| !u.is_connected)
    );
    assert!(
        restored_room.inner.read().disconnected[&created.user_id]
            .disconnect_at
            .unix_ms()
            >= before.flushed_at_ms
    );
    assert_eq!(server.store.load_state().unwrap().rooms, before.rooms);
    let returning = client(&restored, "");
    dispatch(
        &restored,
        &returning,
        MSG_TYPE_RECONNECT,
        &pb::ReconnectPayload {
            session_token: created.session_token,
        },
        0,
    )
    .await;
    let _: pb::ReconnectedPayload = typed(&returning, MSG_TYPE_RECONNECTED);
    dispatch(
        &restored,
        &returning,
        MSG_TYPE_LEAVE_ROOM,
        &pb::LeaveRoomPayload {},
        0,
    )
    .await;
    restored.save_state().await.unwrap();
    assert!(restored.store.load_state().unwrap().rooms.is_empty());
}

#[tokio::test]
async fn restore_prunes_tokenless_members_trims_queue_and_keeps_malformed_data() {
    let server = server();
    let mut state = PersistentRoomState {
        room_code: "A".into(),
        host_id: "host".into(),
        users: vec![
            UserInfo {
                user_id: "host".into(),
                is_host: true,
                ..Default::default()
            },
            UserInfo {
                user_id: "guest".into(),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    state.queue = (0..1000)
        .map(|_| TrackInfo {
            id: "duplicate".into(),
            title: "t".repeat(200),
            ..Default::default()
        })
        .collect();
    let session = Session {
        user_id: "guest".into(),
        username: "Guest".into(),
        room_code: "A".into(),
        ..Default::default()
    };
    let record = PersistentRoomRecord {
        room: PersistentRoom {
            code: "A".into(),
            host_id: "host".into(),
            owner_id: "host".into(),
            state: Some(state),
            disconnected_users: [
                (
                    "host".into(),
                    Some(Session {
                        user_id: "host".into(),
                        ..Default::default()
                    }),
                ),
                ("guest".into(), Some(session.clone())),
            ]
            .into(),
            ..Default::default()
        },
        sessions: vec![PersistentSession {
            token: "token".into(),
            user_id: session.user_id,
            username: session.username,
            room_code: session.room_code,
            ..Default::default()
        }],
    };
    server
        .store
        .flush_rooms(
            vec![("A".into(), serde_json::to_vec(&record).unwrap())],
            vec![],
            wall_ms() - 10_000,
        )
        .unwrap();
    server.load_state().await.unwrap();
    let room = server.registry.read().rooms["A"].clone();
    {
        let inner = room.inner.read();
        assert!(inner.state.host_id.is_empty());
        assert!(inner.owner_id.is_empty());
        assert_eq!(inner.state.users.len(), 1);
        assert!(inner.state.queue().wire_size() <= MAX_QUEUE_BYTES);
        assert!(inner.state.queue().len() < 1000);
        assert!(inner.state.queue().iter().all(|t| t.id == "duplicate"));
    }
    server
        .store
        .flush_rooms(vec![("broken".into(), b"{".to_vec())], vec![], wall_ms())
        .unwrap();
    assert!(server.load_state().await.is_err());
    let second_err = server.load_state().await.unwrap_err();
    assert!(second_err.0.contains("broken"));
}

#[tokio::test]
async fn old_room_tombstone_cannot_delete_replacement_with_same_code() {
    let server = server();
    let host = client(&server, "");
    let created = room(&server, &host).await;
    server.save_state().await.unwrap();
    dispatch(
        &server,
        &host,
        MSG_TYPE_LEAVE_ROOM,
        &pb::LeaveRoomPayload {},
        0,
    )
    .await;
    let replacement = server.new_room(created.room_code.clone(), RoomInner::default());
    server
        .registry
        .write()
        .rooms
        .insert(created.room_code.clone(), replacement.clone());
    server.mark_dirty(&replacement);
    server.save_state().await.unwrap();
    assert!(
        server
            .store
            .load_state()
            .unwrap()
            .rooms
            .contains_key(&created.room_code)
    );
}

struct Running {
    server: Arc<Server>,
    address: std::net::SocketAddr,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Running {
    async fn start(policy: UaPolicy, token: &str) -> Self {
        let mut config = Config::from_lookup(|_| None).unwrap();
        config.ua_admin_token = token.into();
        let server = Server::new(config, Arc::new(Store::open_in_memory()), policy);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(server.clone().serve(listener));
        Self {
            server,
            address,
            task,
        }
    }
    async fn connect(&self, ua: &str) -> WebSocketStream<TcpStream> {
        let mut request = format!("ws://{}/ws", self.address)
            .into_client_request()
            .unwrap();
        request
            .headers_mut()
            .insert("user-agent", ua.parse().unwrap());
        let stream = TcpStream::connect(self.address).await.unwrap();
        stream.set_nodelay(true).unwrap();
        client_async(request, stream).await.unwrap().0
    }
    async fn request(&self, method: &str, path: &str, headers: &str) -> String {
        let mut stream = TcpStream::connect(self.address).await.unwrap();
        stream
            .write_all(
                format!(
                    "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n{headers}\r\n",
                    self.address
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut response))
            .await
            .unwrap()
            .unwrap();
        String::from_utf8(response).unwrap()
    }
    async fn stop(self) {
        self.server.announce_restart();
        self.server.stop_workers();
        self.server.drain_clients().await;
        self.task.await.unwrap().unwrap();
        self.server.save_state().await.unwrap();
    }
}
async fn ws_next(socket: &mut WebSocketStream<TcpStream>) -> DecodedRequest {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(3), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Message::Binary(bytes) = message {
            return wire::decode_request(bytes).unwrap();
        }
    }
}

#[tokio::test]
async fn http_health_uas_auth_method_precedence_and_no_admin_route() {
    let running = Running::start(UaPolicy::default(), "secret").await;
    let health = running.request("POST", "/health", "").await;
    assert!(health.starts_with("HTTP/1.1 200"));
    assert!(health.ends_with("{\"status\":\"ok\"}\n"));
    assert!(
        running
            .request("HEAD", "/health", "")
            .await
            .ends_with("\r\n\r\n")
    );
    let method = running.request("HEAD", "/uas", "").await;
    assert!(method.starts_with("HTTP/1.1 405"));
    assert!(method.to_lowercase().contains("allow: get"));
    assert!(
        running
            .request("GET", "/uas", "")
            .await
            .starts_with("HTTP/1.1 401")
    );
    for token in ["secret", "Bearer secret"] {
        let result = running
            .request("GET", "/uas", &format!("Authorization: {token}\r\n"))
            .await;
        assert!(result.starts_with("HTTP/1.1 200"));
        assert!(result.ends_with("{}\n"));
    }
    assert!(
        running
            .request("GET", "/uas", "Authorization: bearer secret\r\n")
            .await
            .starts_with("HTTP/1.1 401")
    );
    running.stop().await;
    let running = Running::start(UaPolicy::default(), "").await;
    assert!(
        running
            .request("GET", "/uas", "")
            .await
            .starts_with("HTTP/1.1 404")
    );
    running.stop().await;
}

#[tokio::test]
async fn websocket_block_is_synchronous_and_counted() {
    let running = Running::start(
        UaPolicy {
            block: vec!["blocked".into()],
            ..UaPolicy::default()
        },
        "secret",
    )
    .await;
    let mut socket = running.connect("blocked-client").await;
    let message = ws_next(&mut socket).await;
    assert_eq!(message.msg_type, MSG_TYPE_ERROR);
    let error: pb::ErrorPayload = message.decode_payload().unwrap();
    assert_eq!(error.code, "blocked_client");
    assert_eq!(error.message, BLOCKED_CLIENT_MESSAGE);
    let close = socket.next().await.unwrap().unwrap();
    assert!(
        matches!(close, Message::Close(Some(frame)) if u16::from(frame.code) == 1008 && frame.reason == BLOCK_CLOSE_REASON)
    );
    assert!(running.server.registry.read().clients.is_empty());
    assert_eq!(
        running.server.store.user_agent_counts().unwrap()["blocked-client"],
        1
    );
    running.stop().await;
}

#[tokio::test]
async fn websocket_text_binary_control_ping_and_graceful_restart() {
    let running = Running::start(UaPolicy::default(), "").await;
    let mut socket = running.connect("allowed").await;
    let capabilities = pb::ClientCapabilities {
        supports_protobuf: true,
        supports_compression: false,
        features: vec![FEATURE_SERVER_RESTARTING.into()],
        ..Default::default()
    };
    let text = wire::encode_envelope(
        MSG_TYPE_CLIENT_CAPABILITIES,
        capabilities.encode_to_vec(),
        1,
        false,
    );
    socket
        .send(Message::Text(
            String::from_utf8(text.to_vec()).unwrap().into(),
        ))
        .await
        .unwrap();
    assert_eq!(
        ws_next(&mut socket).await.msg_type,
        MSG_TYPE_SERVER_CAPABILITIES
    );
    socket
        .send(Message::Ping(Bytes::from_static(b"control")))
        .await
        .unwrap();
    let pong = tokio::time::timeout(Duration::from_secs(2), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(pong, Message::Pong(Bytes::from_static(b"control")));
    socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_CREATE_ROOM,
            pb::CreateRoomPayload {
                username: "Host".into(),
            }
            .encode_to_vec(),
            8,
            false,
        )))
        .await
        .unwrap();
    let created: pb::RoomCreatedPayload = ws_next(&mut socket).await.decode_payload().unwrap();
    running.server.announce_restart();
    running.server.stop_workers();
    let drain_server = running.server.clone();
    let drain = tokio::spawn(async move {
        drain_server.drain_clients().await;
    });
    assert_eq!(
        ws_next(&mut socket).await.msg_type,
        MSG_TYPE_SERVER_RESTARTING
    );
    let close = socket.next().await.unwrap().unwrap();
    assert!(matches!(close, Message::Close(Some(frame)) if u16::from(frame.code) == 1012));
    drain.await.unwrap();
    running.server.save_state().await.unwrap();
    assert!(running.server.registry.read().clients.is_empty());
    assert!(
        running
            .server
            .store
            .load_state()
            .unwrap()
            .rooms
            .contains_key(&created.room_code)
    );
    running.task.await.unwrap().unwrap();
}

#[test]
fn upgrade_validation_order_and_first_origin_value() {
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
    let mut r = request();
    assert!(validate_upgrade(&r).is_ok());
    r.headers_mut()
        .append("origin", "ftp://example.test:80/path?x=1".parse().unwrap());
    r.headers_mut()
        .append("origin", "https://bad.test".parse().unwrap());
    assert!(validate_upgrade(&r).is_ok());
    for origin in [
        "",
        "https://example.test",
        "https://example.test:81",
        "https://bad.test",
        "https://example.test:80/%zz",
    ] {
        let mut r = request();
        r.headers_mut().insert("origin", origin.parse().unwrap());
        assert_eq!(
            validate_upgrade(&r),
            Err(http::StatusCode::FORBIDDEN),
            "{origin}"
        );
    }
    let mut r = request();
    r.headers_mut().remove("connection");
    *r.method_mut() = http::Method::POST;
    assert_eq!(validate_upgrade(&r), Err(http::StatusCode::BAD_REQUEST));
    let mut r = request();
    r.headers_mut().remove("upgrade");
    assert_eq!(
        validate_upgrade(&r),
        Err(http::StatusCode::UPGRADE_REQUIRED)
    );
    let mut r = request();
    *r.method_mut() = http::Method::POST;
    r.headers_mut().remove("sec-websocket-version");
    assert_eq!(
        validate_upgrade(&r),
        Err(http::StatusCode::METHOD_NOT_ALLOWED)
    );
}

#[tokio::test]
async fn websocket_http_rejections_and_source_capacity_release() {
    let running = Running::start(UaPolicy::default(), "").await;
    let failure = running.request("GET", "/ws", "").await;
    assert!(failure.starts_with("HTTP/1.1 400"));
    assert!(failure.to_lowercase().contains("sec-websocket-version: 13"));
    assert!(failure.ends_with("Bad Request\n"));
    assert_eq!(running.server.registry.read().slots, 0);
    let mut sockets = Vec::new();
    for _ in 0..MAX_CONNECTIONS_PER_SOURCE {
        sockets.push(running.connect("allowed").await);
    }
    let failure = running.request("GET", "/ws", "").await;
    assert!(failure.starts_with("HTTP/1.1 429"));
    for client in running.server.snapshot_clients() {
        client.hard_close();
    }
    drop(sockets);
    running.stop().await;
}

#[test]
fn legacy_file_restore_child() {
    if std::env::var_os("METROSERVER_LEGACY_CHILD").is_none() {
        return;
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let store = Arc::new(Store::open(std::path::Path::new("metroserver.db")).unwrap());
            let server = Server::new(
                Config::from_lookup(|_| None).unwrap(),
                store,
                UaPolicy::default(),
            );
            server.load_state().await.unwrap();
            assert!(!std::path::Path::new(STATE_FILE).exists());
            assert!(
                server
                    .store
                    .load_state()
                    .unwrap()
                    .rooms
                    .contains_key("LEGACY")
            );
            assert_eq!(
                server.registry.read().rooms["LEGACY"]
                    .inner
                    .read()
                    .state
                    .host_id,
                "host"
            );
            server.store.close().unwrap();
        });
}
#[test]
fn legacy_json_file_migrates_before_cleanup() {
    let directory = std::env::temp_dir().join(generate_id("metroserver_legacy"));
    std::fs::create_dir(&directory).unwrap();
    let state = PersistentState {
        rooms: vec![PersistentRoom {
            code: "LEGACY".into(),
            host_id: "host".into(),
            state: Some(PersistentRoomState {
                room_code: "LEGACY".into(),
                host_id: "host".into(),
                users: vec![UserInfo {
                    user_id: "host".into(),
                    is_host: true,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            disconnected_users: [(
                "host".into(),
                Some(Session {
                    user_id: "host".into(),
                    room_code: "LEGACY".into(),
                    ..Default::default()
                }),
            )]
            .into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut json_value = serde_json::to_value(&state).unwrap();
    json_value["rooms"][0]["state"]["position"] = serde_json::Value::Null;
    std::fs::write(
        directory.join(STATE_FILE),
        serde_json::to_vec(&json_value).unwrap(),
    )
    .unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "legacy_file_restore_child", "--nocapture"])
        .env("METROSERVER_LEGACY_CHILD", "1")
        .current_dir(&directory)
        .output()
        .unwrap();
    std::fs::remove_dir_all(directory).unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn non_utf8_text_opcode_and_large_fragmented_queue_round_trip() {
    use tokio_tungstenite::tungstenite::protocol::frame::{
        Frame,
        coding::{Data, OpCode},
    };
    let running = Running::start(UaPolicy::default(), "").await;
    let mut socket = running.connect("allowed").await;
    let ping = wire::encode_envelope(
        MSG_TYPE_PING,
        pb::PingPayload {
            client_time: 255,
            ..Default::default()
        }
        .encode_to_vec(),
        65,
        false,
    );
    assert!(std::str::from_utf8(&ping).is_err());
    let split = ping.len() / 2;
    socket
        .send(Message::Frame(Frame::message(
            ping.slice(..split),
            OpCode::Data(Data::Text),
            false,
        )))
        .await
        .unwrap();
    socket
        .send(Message::Frame(Frame::message(
            ping.slice(split..),
            OpCode::Data(Data::Continue),
            true,
        )))
        .await
        .unwrap();
    let response = ws_next(&mut socket).await;
    assert_eq!(response.request_id, 65);
    assert_eq!(
        response
            .decode_payload::<pb::PongPayload>()
            .unwrap()
            .client_time,
        255
    );
    let capabilities = pb::ClientCapabilities {
        supports_protobuf: true,
        supports_compression: false,
        ..Default::default()
    };
    socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_CLIENT_CAPABILITIES,
            capabilities.encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    assert_eq!(
        ws_next(&mut socket).await.msg_type,
        MSG_TYPE_SERVER_CAPABILITIES
    );
    socket
        .send(Message::Binary(wire::encode_envelope(
            MSG_TYPE_CREATE_ROOM,
            pb::CreateRoomPayload {
                username: "Host".into(),
            }
            .encode_to_vec(),
            0,
            false,
        )))
        .await
        .unwrap();
    assert_eq!(ws_next(&mut socket).await.msg_type, MSG_TYPE_ROOM_CREATED);
    let queue = (0..800)
        .map(|i| pb::TrackInfo {
            id: format!("track_{i}"),
            title: "title".repeat(35),
            ..Default::default()
        })
        .collect();
    let action = pb::PlaybackActionPayload {
        action: ACTION_SYNC_QUEUE.into(),
        queue,
        ..Default::default()
    };
    let bytes = wire::encode_envelope(MSG_TYPE_PLAYBACK_ACTION, action.encode_to_vec(), 0, false);
    assert!(bytes.len() > 64 * 1024);
    socket.send(Message::Binary(bytes)).await.unwrap();
    let broadcast: pb::PlaybackActionPayload = ws_next(&mut socket).await.decode_payload().unwrap();
    assert_eq!(broadcast.queue.len(), 800);
    socket.close(None).await.unwrap();
    let close = tokio::time::timeout(Duration::from_secs(2), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(close, Message::Close(_)));
    running.stop().await;
}

#[tokio::test]
async fn strict_session_expiry_and_empty_room_cleanup() {
    let mut server = server();
    Arc::get_mut(&mut server).unwrap().started =
        std::time::Instant::now() - MIN_ROOM_RETENTION_AFTER_RESTART - Duration::from_secs(1);
    let host = client(&server, "");
    let created = room(&server, &host).await;
    server.remove_client(&host).await;
    let disconnected = server.registry.read().sessions[&created.session_token].disconnect_at;
    server
        .cleanup_expired_sessions_once(GoTime(disconnected.0 + time::Duration::minutes(15)))
        .await;
    assert!(
        server
            .registry
            .read()
            .sessions
            .contains_key(&created.session_token)
    );
    server
        .cleanup_expired_sessions_once(GoTime(
            disconnected.0 + time::Duration::minutes(15) + time::Duration::nanoseconds(1),
        ))
        .await;
    assert!(
        !server
            .registry
            .read()
            .rooms
            .contains_key(&created.room_code)
    );
    let empty = server.new_room("EMPTY".into(), RoomInner::default());
    server.registry.write().rooms.insert("EMPTY".into(), empty);
    let now = wall_ms();
    server
        .cleanup_empty_rooms_once(GoTime::from_unix_ms(now).unwrap())
        .await;
    server
        .cleanup_empty_rooms_once(GoTime::from_unix_ms(now + 300_000).unwrap())
        .await;
    assert!(server.registry.read().rooms.contains_key("EMPTY"));
    server
        .cleanup_empty_rooms_once(GoTime::from_unix_ms(now + 300_001).unwrap())
        .await;
    assert!(!server.registry.read().rooms.contains_key("EMPTY"));
}

#[tokio::test]
async fn matching_ping_bypasses_the_delivery_gate() {
    let server = server();
    let host = client(&server, "");
    let guest = client(&server, "");
    let created = room(&server, &host).await;
    join(&server, &host, &guest, &created.room_code).await;
    action(&server, &host, ACTION_CHANGE_TRACK, "track", 1).await;
    drain(&host);
    drain(&guest);
    let room = host.room().unwrap();
    let hash = room.inner.read().state.state_hash();
    let _gate = room.sync_gate.lock().await;
    let payload = pb::PingPayload {
        has_position: true,
        track_id: "track".into(),
        has_state_hash: true,
        state_hash: hash,
        ..Default::default()
    };
    tokio::time::timeout(
        Duration::from_millis(100),
        dispatch(&server, &guest, MSG_TYPE_PING, &payload, 0),
    )
    .await
    .unwrap();
    let pong = wire::decode_request(guest.take_pong(&server).unwrap())
        .unwrap()
        .decode_payload::<pb::PongPayload>()
        .unwrap();
    assert!(pong.drift_valid);
    assert!(!pong.state_mismatch);
}

#[tokio::test]
async fn host_transfer_replays_pending_work_before_rejection_handlers() {
    let server = server();
    let host = client(&server, "");
    let guest = client(&server, "");
    let pending = client(&server, "");
    let created = room(&server, &host).await;
    join(&server, &host, &guest, &created.room_code).await;
    dispatch(
        &server,
        &pending,
        MSG_TYPE_JOIN_ROOM,
        &pb::JoinRoomPayload {
            room_code: created.room_code.clone(),
            username: "Pending".into(),
        },
        0,
    )
    .await;
    let pending_request: pb::JoinRequestPayload = typed(&host, MSG_TYPE_JOIN_REQUEST);
    dispatch(
        &server,
        &guest,
        MSG_TYPE_SUGGEST_TRACK,
        &pb::SuggestTrackPayload {
            track_info: Some(pb::TrackInfo {
                id: "track".into(),
                ..Default::default()
            }),
        },
        0,
    )
    .await;
    let suggestion: pb::SuggestionReceivedPayload = typed(&host, MSG_TYPE_SUGGESTION_RECEIVED);
    dispatch(
        &server,
        &host,
        MSG_TYPE_TRANSFER_HOST,
        &pb::TransferHostPayload {
            new_host_id: guest.id(),
        },
        0,
    )
    .await;
    let _: pb::HostChangedPayload = typed(&host, MSG_TYPE_HOST_CHANGED);
    let _: pb::HostChangedPayload = typed(&guest, MSG_TYPE_HOST_CHANGED);
    let _: pb::JoinRequestPayload = typed(&guest, MSG_TYPE_JOIN_REQUEST);
    let _: pb::SuggestionReceivedPayload = typed(&guest, MSG_TYPE_SUGGESTION_RECEIVED);
    dispatch(
        &server,
        &guest,
        MSG_TYPE_REJECT_JOIN,
        &pb::RejectJoinPayload {
            user_id: pending_request.user_id,
            reason: "\0".into(),
        },
        0,
    )
    .await;
    assert_eq!(
        typed::<pb::JoinRejectedPayload>(&pending, MSG_TYPE_JOIN_REJECTED).reason,
        DEFAULT_JOIN_REJECTION
    );
    assert!(pending.pending_room().is_none());
    dispatch(
        &server,
        &guest,
        MSG_TYPE_REJECT_SUGGESTION,
        &pb::RejectSuggestionPayload {
            suggestion_id: suggestion.suggestion_id,
            reason: " no\0 ".into(),
        },
        0,
    )
    .await;
    assert_eq!(
        typed::<pb::SuggestionRejectedPayload>(&guest, MSG_TYPE_SUGGESTION_REJECTED).reason,
        "no"
    );
    let old_id = pending.id();
    dispatch(
        &server,
        &pending,
        MSG_TYPE_LEAVE_ROOM,
        &pb::LeaveRoomPayload {},
        0,
    )
    .await;
    assert_ne!(old_id, pending.id());
}

#[tokio::test]
async fn broadcast_overflow_retains_suggestion_outcome_for_reconnect() {
    let server = server();
    let host = client(&server, "");
    let guest = client(&server, "");
    let created = room(&server, &host).await;
    join(&server, &host, &guest, &created.room_code).await;
    dispatch(
        &server,
        &guest,
        MSG_TYPE_SUGGEST_TRACK,
        &pb::SuggestTrackPayload {
            track_info: Some(pb::TrackInfo {
                id: "track".into(),
                ..Default::default()
            }),
        },
        0,
    )
    .await;
    let suggestion: pb::SuggestionReceivedPayload = typed(&host, MSG_TYPE_SUGGESTION_RECEIVED);
    for _ in 0..SEND_QUEUE_CAPACITY {
        guest.enqueue(Bytes::from_static(b"x"));
    }
    dispatch(
        &server,
        &host,
        MSG_TYPE_APPROVE_SUGGESTION,
        &pb::ApproveSuggestionPayload {
            suggestion_id: suggestion.suggestion_id,
        },
        0,
    )
    .await;
    assert!(guest.is_closed());
    assert_eq!(
        host.room().unwrap().inner.read().notices[&guest.id()].len(),
        1
    );
}

#[tokio::test]
async fn json_case_insensitive_fields_keep_dictionary_keys_exact() {
    let server = server();
    let record = br#"{"ROOM":{"CODE":"CASE","STATE":{"ROOM_CODE":"CASE","HOST_ID":"host","USERS":[{"USER_ID":"host","IS_HOST":true}]},"DISCONNECTED_USERS":{"host":{"USERID":"host","ROOMCODE":"CASE"}}},"SESSIONS":[{"TOKEN":"token","USER_ID":"host","ROOM_CODE":"CASE"}]}"#;
    server
        .store
        .flush_rooms(vec![("CASE".into(), record.to_vec())], vec![], wall_ms())
        .unwrap();
    server.load_state().await.unwrap();
    let room = server.registry.read().rooms["CASE"].clone();
    assert_eq!(room.inner.read().state.host_id, "host");
    assert_eq!(room.inner.read().disconnected["host"].user_id, "host");
}
