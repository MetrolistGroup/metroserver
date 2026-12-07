use bytes::Bytes;
use metroserver::{
    client::Client,
    config::*,
    model::*,
    policy::{UaPolicy, UaTier},
    server::{Room, Server},
    store::Store,
    wire::{self, DecodedRequest, pb},
};
use prost::Message;
use std::sync::{Arc, atomic::Ordering};

fn server() -> Arc<Server> {
    Server::new(
        Config::from_lookup(|_| None).unwrap(),
        Arc::new(Store::open_in_memory()),
        UaPolicy::from_json(br#"{"advert":["advert"],"rickroll":["rick"],"block":["blocked"]}"#)
            .unwrap(),
    )
}
fn client(server: &Server, id: &str, tier: UaTier) -> Arc<Client> {
    let c = Client::new(
        server.next_id(),
        id.into(),
        String::new(),
        server.policy.read().clone(),
        tier,
    );
    server
        .registry
        .write()
        .clients
        .insert(c.connection_id, c.clone());
    c
}
async fn raw(server: &Server, client: &Arc<Client>, kind: &str, payload: impl AsRef<[u8]>) {
    server
        .handle_message(
            client,
            wire::encode_envelope(kind, payload, 91, false),
            server.now_ms(),
        )
        .await;
}
async fn send<M: Message>(server: &Server, client: &Arc<Client>, kind: &str, payload: M) {
    raw(server, client, kind, payload.encode_to_vec()).await;
}
fn next(client: &Client) -> DecodedRequest {
    wire::decode_request(client.take_message().expect("expected response")).unwrap()
}
fn typed<M: Message + Default>(client: &Client, kind: &str) -> M {
    let message = next(client);
    assert_eq!(message.msg_type, kind);
    message.decode_payload().unwrap()
}
fn error(client: &Client, code: &str, text: &str) {
    let message = next(client);
    assert_eq!(message.msg_type, MSG_TYPE_ERROR);
    assert_eq!(message.request_id, 91);
    let payload: pb::ErrorPayload = message.decode_payload().unwrap();
    assert_eq!(
        (payload.code.as_str(), payload.message.as_str()),
        (code, text)
    );
    assert!(client.take_message().is_none());
}
fn drain(client: &Client) {
    while client.take_message().is_some() {}
}
fn track(id: &str) -> pb::TrackInfo {
    pb::TrackInfo {
        id: id.into(),
        ..Default::default()
    }
}
fn records(ids: &[&str]) -> Arc<QueueRecord> {
    QueueRecord::new(
        ids.iter()
            .map(|id| TrackRecord::new(track(id).into()).unwrap())
            .collect(),
    )
}
async fn create(server: &Server, host: &Arc<Client>) -> pb::RoomCreatedPayload {
    send(
        server,
        host,
        MSG_TYPE_CREATE_ROOM,
        pb::CreateRoomPayload {
            username: " Host ".into(),
        },
    )
    .await;
    typed(host, MSG_TYPE_ROOM_CREATED)
}
async fn join(
    server: &Server,
    host: &Arc<Client>,
    guest: &Arc<Client>,
    room: &Room,
) -> pb::JoinApprovedPayload {
    send(
        server,
        guest,
        MSG_TYPE_JOIN_ROOM,
        pb::JoinRoomPayload {
            room_code: room.code.to_lowercase(),
            username: " Guest ".into(),
        },
    )
    .await;
    let request: pb::JoinRequestPayload = typed(host, MSG_TYPE_JOIN_REQUEST);
    assert_eq!(request.username, "Guest");
    if guest.has_feature(FeatureFlags::REQUEST_ID) {
        assert_eq!(next(guest).msg_type, "ack");
    }
    send(
        server,
        host,
        MSG_TYPE_APPROVE_JOIN,
        pb::ApproveJoinPayload {
            user_id: guest.id(),
        },
    )
    .await;
    let approved = typed(guest, MSG_TYPE_JOIN_APPROVED);
    let _: pb::UserJoinedPayload = typed(host, MSG_TYPE_USER_JOINED);
    drain(guest);
    approved
}
async fn fixture() -> (Arc<Server>, Arc<Room>, Arc<Client>, Arc<Client>) {
    let s = server();
    let host = client(&s, "host", UaTier::Allow);
    create(&s, &host).await;
    let room = host.room().unwrap();
    let guest = client(&s, "guest", UaTier::Allow);
    join(&s, &host, &guest, &room).await;
    (s, room, host, guest)
}
async fn action(server: &Server, host: &Arc<Client>, payload: pb::PlaybackActionPayload) {
    send(server, host, MSG_TYPE_PLAYBACK_ACTION, payload).await;
}

#[tokio::test]
async fn malformed_payload_catalogue_and_authorization_before_queue_decode() {
    let (s, _, host, guest) = fixture().await;
    for (kind, text) in [
        ("create_room", "Invalid create room payload"),
        ("join_room", "Invalid join room payload"),
        ("approve_join", "Invalid approve join payload"),
        ("reject_join", "Invalid reject join payload"),
        ("playback_action", "Invalid playback action payload"),
        ("buffer_ready", "Invalid buffer ready payload"),
        ("kick_user", "Invalid kick user payload"),
        ("transfer_host", "Invalid transfer host payload"),
        ("ping", "Invalid ping payload"),
        ("reconnect", "Invalid reconnect payload"),
        ("suggest_track", "Invalid suggest track payload"),
        ("approve_suggestion", "Invalid approve suggestion payload"),
        ("reject_suggestion", "Invalid reject suggestion payload"),
        ("client_capabilities", "Invalid client capabilities payload"),
    ] {
        raw(&s, &host, kind, [0xff]).await;
        error(&host, "invalid_payload", text);
    }
    raw(
        &s,
        &guest,
        MSG_TYPE_PLAYBACK_ACTION,
        [0x32, 0].repeat(MAX_QUEUE_INPUT_SIZE + 1),
    )
    .await;
    error(&guest, "not_host", "Only the host can control playback");
    let outsider = client(&s, "outside", UaTier::Allow);
    raw(&s, &outsider, MSG_TYPE_PLAYBACK_ACTION, [0xff]).await;
    error(&outsider, "not_in_room", "You are not in a room");
}

#[tokio::test]
async fn missing_field_error_catalogue_uses_exact_go_messages() {
    let (s, _, host, _) = fixture().await;
    for (kind, code, text) in [
        ("create_room", "missing_username", "Username is required"),
        ("join_room", "missing_username", "Username is required"),
        ("approve_join", "missing_user_id", "User ID is required"),
        ("reject_join", "missing_user_id", "User ID is required"),
        ("kick_user", "missing_user_id", "User ID is required"),
        (
            "transfer_host",
            "missing_user_id",
            "New host user ID is required",
        ),
        (
            "approve_suggestion",
            "missing_suggestion_id",
            "Suggestion ID is required",
        ),
        (
            "reject_suggestion",
            "missing_suggestion_id",
            "Suggestion ID is required",
        ),
        (
            "reconnect",
            "missing_session_token",
            "Session token is required",
        ),
        ("buffer_ready", "missing_track_id", "Track ID is required"),
        (
            "suggest_track",
            "missing_track_info",
            "Track info is required",
        ),
        ("playback_action", "missing_action", "Action is required"),
        (
            "client_capabilities",
            "unsupported_client",
            "Protobuf support is required",
        ),
        ("", "invalid_message", "Message type is required"),
        (
            "alien",
            "unknown_message_type",
            "Unknown message type: alien",
        ),
    ] {
        raw(&s, &host, kind, []).await;
        error(&host, code, text);
    }
}

#[tokio::test]
async fn room_validation_affiliation_and_pending_error_precedence() {
    let s = server();
    let host = client(&s, "host", UaTier::Allow);
    send(
        &s,
        &host,
        "create_room",
        pb::CreateRoomPayload {
            username: "\0\u{1} ".into(),
        },
    )
    .await;
    error(&host, "invalid_username", "Username is invalid");
    let created = create(&s, &host).await;
    assert_eq!(created.room_code.len(), ROOM_CODE_LENGTH);
    assert_eq!(created.session_token.len(), SESSION_TOKEN_BYTES * 2);
    let room = host.room().unwrap();
    assert_eq!(room.inner.read().state.volume, 1.0);
    assert_eq!(room.inner.read().state.users[0].username, "Host");
    send(
        &s,
        &host,
        "create_room",
        pb::CreateRoomPayload {
            username: "Other".into(),
        },
    )
    .await;
    error(
        &host,
        "already_in_room",
        "Leave the current room before creating another",
    );
    send(
        &s,
        &host,
        "join_room",
        pb::JoinRoomPayload {
            username: "Other".into(),
            room_code: created.room_code.clone(),
        },
    )
    .await;
    error(
        &host,
        "already_in_room",
        "Leave the current room before joining another",
    );
    send(
        &s,
        &host,
        "reconnect",
        pb::ReconnectPayload {
            session_token: "token".into(),
        },
    )
    .await;
    error(
        &host,
        "already_in_room",
        "Leave the current room before reconnecting",
    );
    for (code, name, want, text) in [
        ("", "Guest", "missing_room_code", "Room code is required"),
        (
            "\u{1}",
            "Guest",
            "invalid_room_code",
            "Room code is invalid",
        ),
        ("UNKNOWN", "Guest", "room_not_found", "Room not found"),
        (
            created.room_code.as_str(),
            "\u{1}",
            "invalid_username",
            "Username is invalid",
        ),
    ] {
        let c = client(&s, "candidate", UaTier::Allow);
        send(
            &s,
            &c,
            "join_room",
            pb::JoinRoomPayload {
                username: name.into(),
                room_code: code.into(),
            },
        )
        .await;
        error(&c, want, text);
    }
    let c = client(&s, "pending", UaTier::Allow);
    send(
        &s,
        &c,
        "join_room",
        pb::JoinRoomPayload {
            username: "Guest".into(),
            room_code: created.room_code.clone(),
        },
    )
    .await;
    drain(&host);
    send(
        &s,
        &c,
        "join_room",
        pb::JoinRoomPayload {
            username: "Guest".into(),
            room_code: created.room_code,
        },
    )
    .await;
    error(
        &c,
        "already_pending",
        "You already have a pending join request",
    );
    send(
        &s,
        &c,
        "create_room",
        pb::CreateRoomPayload {
            username: "Guest".into(),
        },
    )
    .await;
    error(
        &c,
        "already_pending",
        "Cancel the pending join request before creating a room",
    );
    send(
        &s,
        &c,
        "reconnect",
        pb::ReconnectPayload {
            session_token: "token".into(),
        },
    )
    .await;
    error(
        &c,
        "already_pending",
        "Cancel the pending join request before reconnecting",
    );
}

#[tokio::test]
async fn host_permission_self_and_unknown_target_error_catalogue() {
    let (s, _, host, guest) = fixture().await;
    for (kind, payload, text) in [
        (
            "approve_join",
            pb::ApproveJoinPayload {
                user_id: "target".into(),
            }
            .encode_to_vec(),
            "Only the host can approve join requests",
        ),
        (
            "reject_join",
            pb::RejectJoinPayload {
                user_id: "target".into(),
                reason: String::new(),
            }
            .encode_to_vec(),
            "Only the host can reject join requests",
        ),
        (
            "kick_user",
            pb::KickUserPayload {
                user_id: "target".into(),
                reason: String::new(),
            }
            .encode_to_vec(),
            "Only the host can kick users",
        ),
        (
            "transfer_host",
            pb::TransferHostPayload {
                new_host_id: "target".into(),
            }
            .encode_to_vec(),
            "Only the host can transfer ownership",
        ),
        (
            "approve_suggestion",
            pb::ApproveSuggestionPayload {
                suggestion_id: "target".into(),
            }
            .encode_to_vec(),
            "Only the host can approve suggestions",
        ),
        (
            "reject_suggestion",
            pb::RejectSuggestionPayload {
                suggestion_id: "target".into(),
                reason: String::new(),
            }
            .encode_to_vec(),
            "Only the host can reject suggestions",
        ),
    ] {
        raw(&s, &guest, kind, payload).await;
        error(&guest, "not_host", text);
    }
    for (kind, payload, code, text) in [
        (
            "approve_join",
            pb::ApproveJoinPayload {
                user_id: "missing".into(),
            }
            .encode_to_vec(),
            "join_request_not_found",
            "Join request not found",
        ),
        (
            "reject_join",
            pb::RejectJoinPayload {
                user_id: "missing".into(),
                reason: String::new(),
            }
            .encode_to_vec(),
            "join_request_not_found",
            "Join request not found",
        ),
        (
            "kick_user",
            pb::KickUserPayload {
                user_id: "missing".into(),
                reason: String::new(),
            }
            .encode_to_vec(),
            "user_not_found",
            "User not found in room",
        ),
        (
            "transfer_host",
            pb::TransferHostPayload {
                new_host_id: "missing".into(),
            }
            .encode_to_vec(),
            "user_not_found",
            "Target user not found in room",
        ),
        (
            "approve_suggestion",
            pb::ApproveSuggestionPayload {
                suggestion_id: "missing".into(),
            }
            .encode_to_vec(),
            "suggestion_not_found",
            "Suggestion not found",
        ),
        (
            "reject_suggestion",
            pb::RejectSuggestionPayload {
                suggestion_id: "missing".into(),
                reason: String::new(),
            }
            .encode_to_vec(),
            "suggestion_not_found",
            "Suggestion not found",
        ),
        (
            "kick_user",
            pb::KickUserPayload {
                user_id: host.id(),
                reason: String::new(),
            }
            .encode_to_vec(),
            "cannot_kick_self",
            "You cannot kick yourself",
        ),
        (
            "transfer_host",
            pb::TransferHostPayload {
                new_host_id: host.id(),
            }
            .encode_to_vec(),
            "cannot_transfer_to_self",
            "You are already the host",
        ),
    ] {
        raw(&s, &host, kind, payload).await;
        error(&host, code, text);
    }
}

#[tokio::test]
async fn moderation_truncates_utf8_and_applies_sanitized_defaults() {
    for reason in [format!("{}é", "x".repeat(199)), "\0\u{1} ".into()] {
        let (s, room, host, guest) = fixture().await;
        send(
            &s,
            &guest,
            "suggest_track",
            pb::SuggestTrackPayload {
                track_info: Some(track("suggested")),
            },
        )
        .await;
        let suggestion: pb::SuggestionReceivedPayload = typed(&host, "suggestion_received");
        send(
            &s,
            &host,
            "reject_suggestion",
            pb::RejectSuggestionPayload {
                suggestion_id: suggestion.suggestion_id,
                reason: reason.clone(),
            },
        )
        .await;
        let rejected: pb::SuggestionRejectedPayload = typed(&guest, "suggestion_rejected");
        assert_eq!(
            rejected.reason,
            if reason.starts_with('x') {
                "x".repeat(199)
            } else {
                String::new()
            }
        );
        let pending = client(&s, "pending", UaTier::Allow);
        send(
            &s,
            &pending,
            "join_room",
            pb::JoinRoomPayload {
                room_code: room.code.clone(),
                username: "Pending".into(),
            },
        )
        .await;
        drain(&host);
        send(
            &s,
            &host,
            "reject_join",
            pb::RejectJoinPayload {
                user_id: pending.id(),
                reason: reason.clone(),
            },
        )
        .await;
        let rejected: pb::JoinRejectedPayload = typed(&pending, "join_rejected");
        assert_eq!(
            rejected.reason,
            if reason.starts_with('x') {
                "x".repeat(199)
            } else {
                DEFAULT_JOIN_REJECTION.into()
            }
        );
        assert!(pending.pending_room().is_none());
        send(
            &s,
            &host,
            "kick_user",
            pb::KickUserPayload {
                user_id: guest.id(),
                reason: reason.clone(),
            },
        )
        .await;
        let kicked: pb::KickedPayload = typed(&guest, "kicked");
        assert_eq!(
            kicked.reason,
            if reason.starts_with('x') {
                "x".repeat(199)
            } else {
                DEFAULT_KICK_REASON.into()
            }
        );
        assert!(guest.room().is_none());
        assert!(!guest.is_closed());
        let left: pb::UserLeftPayload = typed(&host, "user_left");
        assert_eq!(
            (left.user_id.as_str(), left.username.as_str()),
            ("guest", "Guest")
        );
    }
}

#[tokio::test]
async fn stale_join_cannot_move_an_active_client_and_closed_applicant_is_removed() {
    let (s, room, host, guest) = fixture().await;
    room.inner
        .write()
        .pending_joins
        .insert(guest.id(), guest.clone());
    send(
        &s,
        &host,
        "approve_join",
        pb::ApproveJoinPayload {
            user_id: guest.id(),
        },
    )
    .await;
    error(
        &host,
        "user_unavailable",
        "User already joined another room",
    );
    assert!(!room.inner.read().pending_joins.contains_key(&guest.id()));
    assert!(Arc::ptr_eq(&guest.room().unwrap(), &room));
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
    pending.close(1000, "");
    send(
        &s,
        &host,
        "approve_join",
        pb::ApproveJoinPayload {
            user_id: pending.id(),
        },
    )
    .await;
    error(&host, "user_disconnected", "User has disconnected");
    assert!(pending.pending_room().is_none());
}

#[tokio::test]
async fn playback_validation_catalogue_preserves_state_and_sequence_on_failure() {
    let (s, room, host, guest) = fixture().await;
    room.inner
        .write()
        .state
        .set_current_track(Some(TrackRecord::new(track("current").into()).unwrap()));
    let mut cases = vec![
        (
            pb::PlaybackActionPayload {
                action: "play".into(),
                track_id: "old".into(),
                ..Default::default()
            },
            "stale_track",
            "Playback action targets a stale track",
        ),
        (
            pb::PlaybackActionPayload {
                action: "play".into(),
                track_id: "bad\0".into(),
                ..Default::default()
            },
            "invalid_track_id",
            "Track ID is invalid",
        ),
        (
            pb::PlaybackActionPayload {
                action: "change_track".into(),
                ..Default::default()
            },
            "missing_track_info",
            "Track info is required for track change",
        ),
        (
            pb::PlaybackActionPayload {
                action: "change_track".into(),
                track_info: Some(track("")),
                ..Default::default()
            },
            "invalid_track_info",
            "Track must have ID and title",
        ),
        (
            pb::PlaybackActionPayload {
                action: "queue_add".into(),
                ..Default::default()
            },
            "missing_track_info",
            "Track info is required for queue add",
        ),
        (
            pb::PlaybackActionPayload {
                action: "queue_add".into(),
                track_info: Some(track("\0")),
                ..Default::default()
            },
            "invalid_track_info",
            "Track must have ID and title",
        ),
        (
            pb::PlaybackActionPayload {
                action: "queue_add".into(),
                track_info: Some(track("current")),
                ..Default::default()
            },
            "duplicate_track",
            "Track is already playing or queued",
        ),
        (
            pb::PlaybackActionPayload {
                action: "queue_remove".into(),
                ..Default::default()
            },
            "missing_track_id",
            "Track ID is required for queue remove",
        ),
        (
            pb::PlaybackActionPayload {
                action: "update_track".into(),
                ..Default::default()
            },
            "invalid_track_info",
            "Track info is required",
        ),
        (
            pb::PlaybackActionPayload {
                action: "update_track".into(),
                track_info: Some(track("old")),
                ..Default::default()
            },
            "stale_track",
            "Track update targets a stale track",
        ),
        (
            pb::PlaybackActionPayload {
                action: "rewind".into(),
                ..Default::default()
            },
            "unknown_action",
            "Unknown action: rewind",
        ),
    ];
    for kind in ["play", "pause", "seek"] {
        cases.push((
            pb::PlaybackActionPayload {
                action: kind.into(),
                position: -1,
                ..Default::default()
            },
            "invalid_position",
            "Position cannot be negative",
        ));
    }
    for volume in [-0.1, 1.1, f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        cases.push((
            pb::PlaybackActionPayload {
                action: "set_volume".into(),
                volume,
                ..Default::default()
            },
            "invalid_volume",
            "Volume must be between 0 and 1",
        ));
    }
    let before = wire::encode_room_state(&room.inner.read().state);
    for (mut payload, code, text) in cases {
        payload.host_sequence = 50;
        action(&s, &host, payload).await;
        error(&host, code, text);
        assert_eq!(wire::encode_room_state(&room.inner.read().state), before);
        assert_eq!(room.inner.read().last_host_sequence, 0);
        assert!(guest.take_message().is_none());
    }
    room.inner.write().state.set_current_track(None);
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "play".into(),
            ..Default::default()
        },
    )
    .await;
    error(&host, "no_track", "Cannot play without a track");
    room.inner.write().host_disconnected_at = Some(GoTime::now());
    raw(&s, &host, "playback_action", [0xff]).await;
    error(&host, "not_host", "Only the host can control playback");
}

#[tokio::test]
async fn every_mutating_action_consumes_sequence_and_skips_do_not() {
    for kind in [
        "play",
        "pause",
        "seek",
        "change_track",
        "queue_add",
        "queue_remove",
        "queue_clear",
        "sync_queue",
        "set_volume",
        "update_track",
    ] {
        let (s, room, host, guest) = fixture().await;
        room.inner
            .write()
            .state
            .set_current_track(Some(TrackRecord::new(track("current").into()).unwrap()));
        let info = match kind {
            "change_track" | "queue_add" => Some(track("next")),
            "update_track" => Some(track("current")),
            _ => None,
        };
        action(
            &s,
            &host,
            pb::PlaybackActionPayload {
                action: kind.into(),
                track_id: if kind == "queue_remove" {
                    "absent".into()
                } else {
                    String::new()
                },
                track_info: info,
                host_sequence: 4,
                ..Default::default()
            },
        )
        .await;
        assert_eq!(room.inner.read().last_host_sequence, 4, "{kind}");
        assert_eq!(room.inner.read().state.revision, 1, "{kind}");
        drain(&host);
        drain(&guest);
        for skip in ["skip_next", "skip_prev"] {
            action(
                &s,
                &host,
                pb::PlaybackActionPayload {
                    action: skip.into(),
                    host_sequence: 9,
                    ..Default::default()
                },
            )
            .await;
            assert!(host.take_message().is_none());
            assert_eq!(room.inner.read().last_host_sequence, 4);
            action(
                &s,
                &host,
                pb::PlaybackActionPayload {
                    action: skip.into(),
                    host_sequence: 4,
                    ..Default::default()
                },
            )
            .await;
            error(
                &host,
                "stale_action",
                "Playback action is older than one already applied",
            );
        }
        action(
            &s,
            &host,
            pb::PlaybackActionPayload {
                action: "queue_clear".into(),
                host_sequence: 0,
                ..Default::default()
            },
        )
        .await;
        assert_eq!(room.inner.read().last_host_sequence, 4);
        drain(&host);
        drain(&guest);
        action(
            &s,
            &host,
            pb::PlaybackActionPayload {
                action: "queue_clear".into(),
                host_sequence: 4,
                ..Default::default()
            },
        )
        .await;
        error(
            &host,
            "stale_action",
            "Playback action is older than one already applied",
        );
    }
}

#[tokio::test]
async fn advancing_queue_removes_only_prefix_through_first_repeated_current_id() {
    let (s, room, host, guest) = fixture().await;
    room.inner
        .write()
        .state
        .set_queue(records(&["prefix", "a", "a", "b", "a"]));
    for expected in [vec!["a", "b", "a"], vec!["b", "a"]] {
        action(
            &s,
            &host,
            pb::PlaybackActionPayload {
                action: "change_track".into(),
                track_info: Some(track("a")),
                ..Default::default()
            },
        )
        .await;
        let p: pb::PlaybackActionPayload = typed(&host, "sync_playback");
        assert_eq!(
            p.queue.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
            expected
        );
        assert_eq!(p.track_id, "a");
        assert_eq!(p.position, 0);
        assert!(!room.inner.read().state.is_playing);
        drain(&guest);
    }
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "change_track".into(),
            track_info: Some(track("unlisted")),
            ..Default::default()
        },
    )
    .await;
    let p: pb::PlaybackActionPayload = typed(&host, "sync_playback");
    assert_eq!(p.queue.len(), 2);
    drain(&guest);
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "change_track".into(),
            track_info: Some(track("a")),
            replace_queue: true,
            queue_title: " Empty\0 ".into(),
            ..Default::default()
        },
    )
    .await;
    let p: pb::PlaybackActionPayload = typed(&host, "sync_playback");
    assert!(p.queue.is_empty());
    assert_eq!(p.queue_title, "Empty");
}

#[tokio::test]
async fn queue_mutations_keep_duplicates_drop_invalid_entries_and_remove_all_matches() {
    let (s, room, host, guest) = fixture().await;
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "sync_queue".into(),
            queue: vec![track("a"), track(""), track("a"), track("\0"), track("b")],
            ..Default::default()
        },
    )
    .await;
    let p: pb::PlaybackActionPayload = typed(&host, "sync_playback");
    assert_eq!(
        p.queue.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
        ["a", "a", "b"]
    );
    drain(&guest);
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "queue_add".into(),
            track_info: Some(track("a")),
            ..Default::default()
        },
    )
    .await;
    error(
        &host,
        "duplicate_track",
        "Track is already playing or queued",
    );
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "queue_add".into(),
            track_info: Some(track("front")),
            insert_next: true,
            ..Default::default()
        },
    )
    .await;
    let p: pb::PlaybackActionPayload = typed(&host, "sync_playback");
    assert_eq!(p.queue[0].id, "front");
    drain(&guest);
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "queue_remove".into(),
            track_id: "a".into(),
            ..Default::default()
        },
    )
    .await;
    let p: pb::PlaybackActionPayload = typed(&host, "sync_playback");
    assert_eq!(
        p.queue.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
        ["front", "b"]
    );
    assert_eq!(room.inner.read().state.revision, 3);
}

#[tokio::test]
async fn buffer_readiness_accepts_track_revision_after_other_actions_and_has_sparse_ordered_replies()
 {
    let (s, room, host, guest) = fixture().await;
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "change_track".into(),
            track_info: Some(track("current")),
            ..Default::default()
        },
    )
    .await;
    drain(&host);
    drain(&guest);
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "set_volume".into(),
            volume: 0.3,
            ..Default::default()
        },
    )
    .await;
    drain(&host);
    drain(&guest);
    assert_eq!(room.inner.read().state.revision, 2);
    assert_eq!(room.inner.read().track_revision, 1);
    for playing in [false, true] {
        room.inner.write().state.is_playing = playing;
        for member in [&guest, &host] {
            send(
                &s,
                member,
                "buffer_ready",
                pb::BufferReadyPayload {
                    track_id: "current".into(),
                    track_revision: 1,
                },
            )
            .await;
            if Arc::ptr_eq(member, &guest) {
                for kind in ["seek", if playing { "play" } else { "pause" }] {
                    let message = next(member);
                    assert_eq!(message.request_id, 0);
                    let p: pb::PlaybackActionPayload = message.decode_payload().unwrap();
                    assert_eq!(p.action, kind);
                    assert!(p.queue.is_empty());
                    assert!(p.track_info.is_none());
                    assert_eq!(p.volume, 0.0);
                    assert_eq!(p.revision, 2);
                }
            }
            let complete = next(member);
            assert_eq!(complete.msg_type, "buffer_complete");
            assert_eq!(complete.request_id, 91);
            assert_eq!(
                complete
                    .decode_payload::<pb::BufferCompletePayload>()
                    .unwrap()
                    .track_id,
                "current"
            );
            assert!(member.take_message().is_none());
        }
    }
    send(
        &s,
        &guest,
        "buffer_ready",
        pb::BufferReadyPayload {
            track_id: "current".into(),
            track_revision: 2,
        },
    )
    .await;
    error(
        &guest,
        "stale_track",
        "Buffer readiness targets a stale track",
    );
    room.inner.write().clients.remove(&guest.id());
    send(
        &s,
        &guest,
        "buffer_ready",
        pb::BufferReadyPayload {
            track_id: "current".into(),
            track_revision: 0,
        },
    )
    .await;
    error(&guest, "not_in_room", "You are not an active room member");
    raw(&s, &guest, "request_sync", []).await;
    error(&guest, "not_in_room", "You are not an active room member");
}

#[tokio::test]
async fn paused_actions_clamp_and_omitted_volume_mutes_without_changing_track_revision() {
    let (s, room, host, guest) = fixture().await;
    room.inner
        .write()
        .state
        .set_current_track(Some(TrackRecord::new(track("current").into()).unwrap()));
    host.rtt_ms.store(80, Ordering::Relaxed);
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "play".into(),
            position: i64::MAX,
            ..Default::default()
        },
    )
    .await;
    let p: pb::PlaybackActionPayload = typed(&host, "sync_playback");
    assert_eq!(p.position, MAX_TRACK_DURATION);
    drain(&guest);
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "pause".into(),
            position: 100,
            ..Default::default()
        },
    )
    .await;
    let p: pb::PlaybackActionPayload = typed(&host, "sync_playback");
    assert_eq!(p.position, 100);
    drain(&guest);
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "seek".into(),
            position: 200,
            ..Default::default()
        },
    )
    .await;
    let p: pb::PlaybackActionPayload = typed(&host, "sync_playback");
    assert_eq!(p.position, 200);
    drain(&guest);
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "set_volume".into(),
            ..Default::default()
        },
    )
    .await;
    let p: pb::PlaybackActionPayload = typed(&host, "sync_playback");
    assert_eq!(p.volume, 0.0);
    assert_eq!(room.inner.read().track_revision, 0);
    assert_eq!(room.inner.read().state.volume, 0.0);
}

#[tokio::test]
async fn policy_tiers_receive_distinct_direct_snapshots_and_broadcasts_without_mutating_room() {
    let s = server();
    let host = client(&s, "host", UaTier::Allow);
    create(&s, &host).await;
    let room = host.room().unwrap();
    room.inner
        .write()
        .state
        .set_current_track(Some(TrackRecord::new(track("real").into()).unwrap()));
    room.inner
        .write()
        .state
        .set_queue(records(&["a", "b", "a"]));
    let mut guests: Vec<Arc<Client>> = Vec::new();
    for (id, tier) in [
        ("allow", UaTier::Allow),
        ("advert", UaTier::Advert),
        ("rick", UaTier::Rickroll),
    ] {
        let c = client(&s, id, tier);
        let approved = join(&s, &host, &c, &room).await;
        let state = approved.state.unwrap();
        assert_eq!(state.current_track.unwrap().id, "real");
        assert_eq!(
            state.queue.len(),
            if tier == UaTier::Rickroll { 4 } else { 3 }
        );
        assert_eq!(
            state.queue_title,
            if tier == UaTier::Allow {
                ""
            } else {
                DEFAULT_ADVERT_TITLE
            }
        );
        for previous in &guests {
            drain(previous);
        }
        guests.push(c);
    }
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "sync_queue".into(),
            queue: vec![track("a"), track("b"), track("a")],
            queue_title: "Real title".into(),
            ..Default::default()
        },
    )
    .await;
    drain(&host);
    for c in &guests {
        let p: pb::PlaybackActionPayload = typed(c, "sync_playback");
        assert_eq!(
            p.queue.len(),
            if c.tier == UaTier::Rickroll { 4 } else { 3 }
        );
        assert_eq!(
            p.queue_title,
            if c.tier == UaTier::Allow {
                "Real title"
            } else {
                DEFAULT_ADVERT_TITLE
            }
        );
        raw(&s, c, "request_sync", []).await;
        let state: pb::SyncStatePayload = typed(c, "sync_state");
        assert_eq!(state.queue.len(), p.queue.len());
    }
    assert_eq!(room.inner.read().state.queue().len(), 3);
    assert_eq!(room.inner.read().state.queue_title, "Real title");
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "queue_clear".into(),
            ..Default::default()
        },
    )
    .await;
    drain(&host);
    for c in &guests {
        assert!(
            typed::<pb::PlaybackActionPayload>(c, "sync_playback")
                .queue
                .is_empty()
        );
    }
    let snapshot = metroserver::policy::policy_state(
        &room.inner.read().state,
        UaTier::Rickroll,
        DEFAULT_ADVERT_TITLE,
    );
    assert_eq!(snapshot.queue().len(), 1);
    assert_eq!(snapshot.queue()[0].id, "dQw4w9WgXcQ");
}

#[tokio::test]
async fn nonallow_tiers_cannot_create_or_receive_host_transfer() {
    for tier in [UaTier::Advert, UaTier::Rickroll] {
        let s = server();
        let guest = client(&s, "guest", tier);
        raw(&s, &guest, "create_room", [0xff]).await;
        error(
            &guest,
            "host_not_allowed",
            "This client is not allowed to host rooms",
        );
        let host = client(&s, "host", UaTier::Allow);
        create(&s, &host).await;
        let room = host.room().unwrap();
        join(&s, &host, &guest, &room).await;
        send(
            &s,
            &host,
            "transfer_host",
            pb::TransferHostPayload {
                new_host_id: guest.id(),
            },
        )
        .await;
        error(
            &host,
            "host_not_allowed",
            "That user's client is not allowed to host rooms",
        );
        assert!(Arc::ptr_eq(room.inner.read().host.as_ref().unwrap(), &host));
    }
}

#[tokio::test]
async fn suggestion_approval_is_at_front_attributes_guest_and_keeps_failed_suggestion() {
    let (s, room, host, guest) = fixture().await;
    room.inner.write().state.set_queue(records(&["tail"]));
    send(
        &s,
        &guest,
        "suggest_track",
        pb::SuggestTrackPayload {
            track_info: Some(track("suggested")),
        },
    )
    .await;
    let received: pb::SuggestionReceivedPayload = typed(&host, "suggestion_received");
    send(
        &s,
        &guest,
        "suggest_track",
        pb::SuggestTrackPayload {
            track_info: Some(track("suggested")),
        },
    )
    .await;
    error(
        &guest,
        "duplicate_suggestion",
        "You already suggested this track",
    );
    room.inner.write().state.set_queue(QueueRecord::new(
        (0..MAX_QUEUE_SIZE)
            .map(|i| TrackRecord::new(track(&i.to_string()).into()).unwrap())
            .collect(),
    ));
    send(
        &s,
        &host,
        "approve_suggestion",
        pb::ApproveSuggestionPayload {
            suggestion_id: received.suggestion_id.clone(),
        },
    )
    .await;
    error(&host, "queue_full", "Queue is full");
    assert_eq!(room.inner.read().suggestions.len(), 1);
    room.inner.write().state.set_queue(records(&["tail"]));
    send(
        &s,
        &host,
        "approve_suggestion",
        pb::ApproveSuggestionPayload {
            suggestion_id: received.suggestion_id.clone(),
        },
    )
    .await;
    for c in [&host, &guest] {
        let p: pb::PlaybackActionPayload = typed(c, "sync_playback");
        assert_eq!(p.action, "queue_add");
        assert!(p.insert_next);
        assert_eq!(p.track_info.unwrap().suggested_by, "Guest");
        assert_eq!(
            p.queue.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
            ["suggested", "tail"]
        );
    }
    let approved: pb::SuggestionApprovedPayload = typed(&guest, "suggestion_approved");
    assert_eq!(approved.suggestion_id, received.suggestion_id);
    assert!(room.inner.read().suggestions.is_empty());
}

#[test]
fn fnv_insertion_uses_id_bytes_and_nul_delimiters_and_keeps_original_rick_entries() {
    for (ids, expected_hash) in [
        (vec![], 0x811c9dc5),
        (vec!["a"], 0x2b24d044),
        (vec!["a", "b", "c"], 0xae1e997d),
    ] {
        let q = records(&ids);
        let hash = metroserver::policy::queue_fnv1a(q.tracks());
        assert_eq!(hash, expected_hash);
        let result = metroserver::policy::with_rick(q.tracks());
        let at = hash as usize % (q.len() + 1);
        assert_eq!(result[at].id, "dQw4w9WgXcQ");
        assert_eq!(
            result
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != at)
                .map(|(_, t)| t.id.as_str())
                .collect::<Vec<_>>(),
            ids
        );
    }
    let q = records(&["dQw4w9WgXcQ"]);
    assert_eq!(metroserver::policy::with_rick(q.tracks()).len(), 2);
}

#[tokio::test]
async fn envelope_errors_echo_decoded_request_ids_and_invalid_envelopes_lose_them() {
    let s = server();
    let c = client(&s, "outside", UaTier::Allow);
    s.handle_message(&c, Bytes::from_static(&[0xff]), s.now_ms())
        .await;
    let m = next(&c);
    assert_eq!(m.request_id, 0);
    assert_eq!(
        m.decode_payload::<pb::ErrorPayload>().unwrap().message,
        "Invalid message format"
    );
    raw(&s, &c, &"x".repeat(65), []).await;
    error(&c, "invalid_message", "Invalid message format");
    raw(&s, &c, "ping", vec![0; MAX_READ_MESSAGE_SIZE + 1]).await;
    error(
        &c,
        "message_too_large",
        "Message exceeds 2097152 bytes after decompression",
    );
}

#[tokio::test]
async fn join_capacity_pending_duplicate_and_invalid_room_errors() {
    for (mode, code, message) in [
        ("seats", "room_full", "Room is full"),
        (
            "pending",
            "too_many_pending",
            "Too many pending join requests",
        ),
        ("hostless", "room_invalid", "Room is no longer valid"),
        (
            "same_user",
            "already_in_room",
            "You are already in this room",
        ),
        (
            "same_pending",
            "already_pending",
            "Your join request is already pending",
        ),
    ] {
        let (s, room, host, _) = fixture().await;
        let c = client(&s, "candidate", UaTier::Allow);
        match mode {
            "seats" => {
                let mut inner = room.inner.write();
                for i in 0..MAX_CLIENTS_PER_ROOM {
                    inner.disconnected.insert(
                        i.to_string(),
                        Session {
                            user_id: i.to_string(),
                            username: "Reserved".into(),
                            room_code: room.code.clone(),
                            is_host: false,
                            disconnect_at: GoTime::now(),
                            claimed: false,
                        },
                    );
                }
            }
            "pending" => {
                for i in 0..MAX_PENDING_JOINS {
                    room.inner
                        .write()
                        .pending_joins
                        .insert(i.to_string(), c.clone());
                }
            }
            "hostless" => room.inner.write().state.host_id.clear(),
            "same_user" => {
                room.inner.write().clients.insert(c.id(), c.clone());
            }
            "same_pending" => {
                room.inner.write().pending_joins.insert(c.id(), c.clone());
            }
            _ => unreachable!(),
        }
        send(
            &s,
            &c,
            "join_room",
            pb::JoinRoomPayload {
                username: "Candidate".into(),
                room_code: room.code.clone(),
            },
        )
        .await;
        error(&c, code, message);
        assert!(host.take_message().is_none());
    }
}

#[tokio::test]
async fn approve_join_counts_reserved_seats_and_preserves_pending_request_at_capacity() {
    let (s, room, host, _) = fixture().await;
    let c = client(&s, "candidate", UaTier::Allow);
    send(
        &s,
        &c,
        "join_room",
        pb::JoinRoomPayload {
            username: "Candidate".into(),
            room_code: room.code.clone(),
        },
    )
    .await;
    drain(&host);
    let session = Session {
        user_id: "reserved".into(),
        username: "Reserved".into(),
        room_code: room.code.clone(),
        is_host: false,
        disconnect_at: GoTime::now(),
        claimed: false,
    };
    for i in 0..MAX_CLIENTS_PER_ROOM {
        room.inner
            .write()
            .disconnected
            .insert(i.to_string(), session.clone());
    }
    send(
        &s,
        &host,
        "approve_join",
        pb::ApproveJoinPayload { user_id: c.id() },
    )
    .await;
    error(&host, "room_full", "Room is full");
    assert!(c.pending_room().is_some());
    assert!(c.room().is_none());
    assert!(room.inner.read().pending_joins.contains_key(&c.id()));
}

#[tokio::test]
async fn room_capacity_error_does_not_create_membership_or_token() {
    let s = server();
    let c = client(&s, "candidate", UaTier::Allow);
    let empty = s.new_room("existing".into(), metroserver::server::RoomInner::default());
    for i in 0..MAX_ROOMS {
        s.registry
            .write()
            .rooms
            .insert(format!("{i}"), empty.clone());
    }
    send(
        &s,
        &c,
        "create_room",
        pb::CreateRoomPayload {
            username: "Candidate".into(),
        },
    )
    .await;
    error(&c, "room_limit_reached", "Server is at room capacity");
    assert!(c.room().is_none());
    assert!(s.registry.read().active_tokens.is_empty());
}

fn budget_queue(target: usize) -> Vec<pb::TrackInfo> {
    let mut remaining = target;
    let mut tracks = Vec::new();
    while remaining > 2082 {
        tracks.push(pb::TrackInfo {
            id: "a".into(),
            title: "a".into(),
            thumbnail: "x".repeat(2048),
            ..Default::default()
        });
        remaining -= 2082;
    }
    assert!((34..=2082).contains(&remaining));
    tracks.push(pb::TrackInfo {
        id: "a".into(),
        title: "a".into(),
        thumbnail: "x".repeat(remaining - 34),
        ..Default::default()
    });
    tracks
}

#[tokio::test]
async fn conservative_queue_byte_budget_is_inclusive_for_replacement_and_additions() {
    for kind in ["sync_queue", "change_track"] {
        let (s, room, host, guest) = fixture().await;
        for size in [MAX_QUEUE_BYTES, MAX_QUEUE_BYTES + 1] {
            let before = wire::encode_room_state(&room.inner.read().state);
            action(
                &s,
                &host,
                pb::PlaybackActionPayload {
                    action: kind.into(),
                    queue: budget_queue(size),
                    track_info: Some(track("current")),
                    ..Default::default()
                },
            )
            .await;
            if size == MAX_QUEUE_BYTES {
                assert_eq!(room.inner.read().state.queue().wire_size(), size);
                let _: pb::PlaybackActionPayload = typed(&host, "sync_playback");
                drain(&guest);
            } else {
                error(&host, "queue_too_large", "Queue is too large");
                assert_eq!(wire::encode_room_state(&room.inner.read().state), before);
            }
        }
    }
    let (s, room, host, _) = fixture().await;
    room.inner.write().state.set_queue(QueueRecord::new(
        budget_queue(MAX_QUEUE_BYTES - 34)
            .into_iter()
            .map(|t| TrackRecord::new(t.into()).unwrap())
            .collect(),
    ));
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "queue_add".into(),
            track_info: Some(track("b")),
            ..Default::default()
        },
    )
    .await;
    let _: pb::PlaybackActionPayload = typed(&host, "sync_playback");
    assert_eq!(room.inner.read().state.queue().wire_size(), MAX_QUEUE_BYTES);
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "queue_add".into(),
            track_info: Some(track("c")),
            ..Default::default()
        },
    )
    .await;
    error(&host, "queue_too_large", "Queue is too large");
    room.inner.write().state.set_queue(QueueRecord::new(vec![
        TrackRecord::new(track("b").into())
            .unwrap();
        MAX_QUEUE_SIZE
    ]));
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "queue_add".into(),
            track_info: Some(track("b")),
            ..Default::default()
        },
    )
    .await;
    error(&host, "queue_full", "Queue is full");
}

#[tokio::test]
async fn queue_ingestion_cap_applies_to_accepted_tracks_and_retains_replayed_current_id() {
    let (s, room, host, _) = fixture().await;
    room.inner
        .write()
        .state
        .set_current_track(Some(TrackRecord::new(track("a").into()).unwrap()));
    let queue = (0..MAX_QUEUE_INPUT_SIZE)
        .map(|i| track(if i < 500 { "" } else { "a" }))
        .collect();
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "sync_queue".into(),
            queue,
            ..Default::default()
        },
    )
    .await;
    let p: pb::PlaybackActionPayload = typed(&host, "sync_playback");
    assert_eq!(p.queue.len(), MAX_QUEUE_SIZE);
    assert!(p.queue.iter().all(|t| t.id == "a"));
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "sync_queue".into(),
            queue: vec![track("a"); MAX_QUEUE_INPUT_SIZE + 1],
            ..Default::default()
        },
    )
    .await;
    error(&host, "invalid_payload", "Invalid playback action payload");
    assert_eq!(room.inner.read().state.queue().len(), MAX_QUEUE_SIZE);
}

#[tokio::test]
async fn suggestion_limits_validation_and_host_self_suggestions_match_go() {
    let (s, room, host, guest) = fixture().await;
    send(
        &s,
        &guest,
        "suggest_track",
        pb::SuggestTrackPayload {
            track_info: Some(track("")),
        },
    )
    .await;
    error(&guest, "invalid_track_info", "Track must have ID and title");
    send(
        &s,
        &host,
        "suggest_track",
        pb::SuggestTrackPayload {
            track_info: Some(track("self")),
        },
    )
    .await;
    assert!(room.inner.read().suggestions.is_empty());
    assert!(host.take_message().is_none());
    for i in 0..MAX_SUGGESTIONS_PER_USER {
        send(
            &s,
            &guest,
            "suggest_track",
            pb::SuggestTrackPayload {
                track_info: Some(track(&format!("track-{i}"))),
            },
        )
        .await;
        let _: pb::SuggestionReceivedPayload = typed(&host, "suggestion_received");
    }
    send(
        &s,
        &guest,
        "suggest_track",
        pb::SuggestTrackPayload {
            track_info: Some(track("over-limit")),
        },
    )
    .await;
    error(
        &guest,
        "too_many_suggestions",
        "You have too many pending suggestions",
    );
    send(
        &s,
        &guest,
        "suggest_track",
        pb::SuggestTrackPayload {
            track_info: Some(track("track-0")),
        },
    )
    .await;
    error(
        &guest,
        "duplicate_suggestion",
        "You already suggested this track",
    );
    for i in 0..MAX_PENDING_SUGGESTIONS {
        room.inner.write().suggestions.insert(
            format!("other-{i}"),
            Suggestion {
                id: format!("other-{i}"),
                from_user_id: "other".into(),
                from_username: "Other".into(),
                track: None,
            },
        );
    }
    send(
        &s,
        &guest,
        "suggest_track",
        pb::SuggestTrackPayload {
            track_info: Some(track("room-over-limit")),
        },
    )
    .await;
    error(&guest, "suggestions_full", "Too many pending suggestions");
    room.inner.write().clients.remove(&guest.id());
    send(
        &s,
        &guest,
        "suggest_track",
        pb::SuggestTrackPayload {
            track_info: Some(track("stale")),
        },
    )
    .await;
    error(&guest, "not_in_room", "You are not in a room");
}

#[tokio::test]
async fn sparse_nil_suggestion_approval_and_normal_approval_errors_preserve_pending_work() {
    let (s, room, host, guest) = fixture().await;
    room.inner.write().suggestions.insert(
        "nil".into(),
        Suggestion {
            id: "nil".into(),
            from_user_id: "guest".into(),
            from_username: "Guest".into(),
            track: None,
        },
    );
    send(
        &s,
        &host,
        "approve_suggestion",
        pb::ApproveSuggestionPayload {
            suggestion_id: "nil".into(),
        },
    )
    .await;
    for c in [&host, &guest] {
        let p: pb::PlaybackActionPayload = typed(c, "sync_playback");
        assert_eq!(p.action, "queue_add");
        assert!(p.track_info.is_none());
        assert!(p.insert_next);
        assert_eq!(p.position, 0);
        assert_eq!(p.volume, 0.0);
        assert!(p.queue_title.is_empty());
        assert!(p.origin_user_id.is_empty());
        assert_eq!(p.revision, 1);
    }
    assert!(
        typed::<pb::SuggestionApprovedPayload>(&guest, "suggestion_approved")
            .track_info
            .is_none()
    );
    room.inner.write().suggestions.insert(
        "duplicate".into(),
        Suggestion {
            id: "duplicate".into(),
            from_user_id: "guest".into(),
            from_username: "Guest".into(),
            track: Some(TrackRecord::new(track("a").into()).unwrap()),
        },
    );
    room.inner.write().state.set_queue(records(&["a"]));
    send(
        &s,
        &host,
        "approve_suggestion",
        pb::ApproveSuggestionPayload {
            suggestion_id: "duplicate".into(),
        },
    )
    .await;
    error(
        &host,
        "duplicate_track",
        "Track is already playing or queued",
    );
    assert!(room.inner.read().suggestions.contains_key("duplicate"));
    room.inner.write().state.set_queue(QueueRecord::new(
        budget_queue(MAX_QUEUE_BYTES)
            .into_iter()
            .map(|t| TrackRecord::new(t.into()).unwrap())
            .collect(),
    ));
    room.inner
        .write()
        .suggestions
        .get_mut("duplicate")
        .unwrap()
        .track = Some(TrackRecord::new(track("new").into()).unwrap());
    send(
        &s,
        &host,
        "approve_suggestion",
        pb::ApproveSuggestionPayload {
            suggestion_id: "duplicate".into(),
        },
    )
    .await;
    error(&host, "queue_too_large", "Queue is too large");
    assert!(room.inner.read().suggestions.contains_key("duplicate"));
}

#[tokio::test]
async fn canonical_broadcast_discards_unrelated_client_input_and_keeps_stored_timeline() {
    let (s, room, host, guest) = fixture().await;
    room.inner
        .write()
        .state
        .set_current_track(Some(TrackRecord::new(track("current").into()).unwrap()));
    room.inner.write().state.volume = 0.75;
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "pause".into(),
            track_info: Some(track("unused")),
            queue: vec![track("unused")],
            volume: f32::NAN,
            position: 1200,
            revision: u64::MAX,
            server_time: i64::MAX,
            origin_user_id: "forged".into(),
            captured_at_server_time: 1,
            ..Default::default()
        },
    )
    .await;
    let p: pb::PlaybackActionPayload = typed(&host, "sync_playback");
    assert!(p.track_info.is_none());
    assert!(p.queue.is_empty());
    assert_eq!(p.volume, 0.75);
    assert_eq!(p.position, 1200);
    assert_eq!(p.track_id, "current");
    assert_eq!(p.origin_user_id, "host");
    assert_eq!(p.revision, 1);
    assert_eq!(p.captured_at_server_time, 0);
    assert_ne!(p.server_time, i64::MAX);
    drain(&guest);
    let anchor = room.inner.read().state.last_update;
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "set_volume".into(),
            volume: 1.0,
            ..Default::default()
        },
    )
    .await;
    drain(&host);
    drain(&guest);
    action(
        &s,
        &host,
        pb::PlaybackActionPayload {
            action: "queue_clear".into(),
            ..Default::default()
        },
    )
    .await;
    drain(&host);
    assert_eq!(room.inner.read().state.last_update, anchor);
    raw(&s, &host, "request_sync", []).await;
    let p: pb::SyncStatePayload = typed(&host, "sync_state");
    assert_eq!(p.position, 1200);
    assert!(p.last_update >= anchor);
    assert_eq!(room.inner.read().state.last_update, anchor);
}

#[tokio::test]
async fn failed_capabilities_can_retry_and_affiliation_history_wins_over_repeat() {
    let s = server();
    let c = client(&s, "candidate", UaTier::Allow);
    let payload = pb::ClientCapabilities {
        supports_protobuf: true,
        supports_compression: false,
        features: vec![
            "update_track".into(),
            "unknown".into(),
            "request_id".into(),
            "update_track".into(),
        ],
        ..Default::default()
    };
    raw(&s, &c, "client_capabilities", []).await;
    error(&c, "unsupported_client", "Protobuf support is required");
    send(&s, &c, "client_capabilities", payload.clone()).await;
    let response: pb::ServerCapabilities = typed(&c, "server_capabilities");
    assert_eq!(response.features, ["update_track", "request_id"]);
    assert!(response.supports_compression);
    assert!(response.can_host);
    send(&s, &c, "client_capabilities", payload.clone()).await;
    error(
        &c,
        "capabilities_already_set",
        "Client capabilities have already been configured",
    );
    create(&s, &c).await;
    raw(&s, &c, "leave_room", []).await;
    assert_eq!(next(&c).msg_type, "ack");
    send(&s, &c, "client_capabilities", payload).await;
    error(
        &c,
        "capabilities_too_late",
        "Client capabilities must be sent before joining a room",
    );
}

#[tokio::test]
async fn drift_capture_age_boundaries_and_host_exclusion_do_not_require_features() {
    let (s, room, host, guest) = fixture().await;
    let now = s.now_ms();
    {
        let mut inner = room.inner.write();
        inner
            .state
            .set_current_track(Some(TrackRecord::new(track("current").into()).unwrap()));
        inner.state.position = 1000;
        inner.state.last_update = now - 20_000;
    }
    for (age, valid) in [
        (-10_001, false),
        (-10_000, true),
        (10_000, true),
        (10_001, false),
    ] {
        let payload = pb::PingPayload {
            track_id: "current".into(),
            has_position: true,
            position: 1250,
            position_captured_at_server_time: now - age,
            ..Default::default()
        };
        s.handle_message(
            &guest,
            wire::encode_envelope("ping", payload.encode_to_vec(), 91, false),
            now,
        )
        .await;
        let p = wire::decode_request(guest.take_pong(&s).unwrap())
            .unwrap()
            .decode_payload::<pb::PongPayload>()
            .unwrap();
        assert_eq!(p.drift_valid, valid, "age {age}");
        if valid {
            assert_eq!(p.drift_ms, 250);
        }
    }
    send(
        &s,
        &host,
        "ping",
        pb::PingPayload {
            track_id: "current".into(),
            has_position: true,
            position: 1250,
            position_captured_at_server_time: now,
            ..Default::default()
        },
    )
    .await;
    assert!(
        !wire::decode_request(host.take_pong(&s).unwrap())
            .unwrap()
            .decode_payload::<pb::PongPayload>()
            .unwrap()
            .drift_valid
    );
    room.inner.write().state.last_update = now + 1;
    s.handle_message(
        &guest,
        wire::encode_envelope(
            "ping",
            pb::PingPayload {
                track_id: "current".into(),
                has_position: true,
                position_captured_at_server_time: now,
                ..Default::default()
            }
            .encode_to_vec(),
            0,
            false,
        ),
        now,
    )
    .await;
    assert!(
        !wire::decode_request(guest.take_pong(&s).unwrap())
            .unwrap()
            .decode_payload::<pb::PongPayload>()
            .unwrap()
            .drift_valid
    );
}

#[tokio::test]
async fn canary_uses_canonical_crc_except_rickroll_and_throttle_message_is_exact() {
    let (s, room, host, _) = fixture().await;
    assert_eq!(room.inner.read().state.state_hash(), 0x32d70693);
    for tier in [UaTier::Allow, UaTier::Advert, UaTier::Rickroll] {
        let c = client(&s, tier.as_str(), tier);
        join(&s, &host, &c, &room).await;
        send(
            &s,
            &c,
            "ping",
            pb::PingPayload {
                has_state_hash: true,
                state_hash: 0,
                ..Default::default()
            },
        )
        .await;
        let p = wire::decode_request(c.take_pong(&s).unwrap())
            .unwrap()
            .decode_payload::<pb::PongPayload>()
            .unwrap();
        assert_eq!(p.state_mismatch, tier != UaTier::Rickroll);
        if tier != UaTier::Rickroll {
            let _: pb::SyncStatePayload = typed(&c, "sync_state");
        }
        assert!(c.take_message().is_none());
        drain(&host);
    }
    let capable = client(&s, "capable", UaTier::Allow);
    send(
        &s,
        &capable,
        "client_capabilities",
        pb::ClientCapabilities {
            supports_protobuf: true,
            features: vec!["request_id".into()],
            ..Default::default()
        },
    )
    .await;
    drain(&capable);
    join(&s, &host, &capable, &room).await;
    raw(&s, &capable, "request_sync", [0xff]).await;
    let _: pb::SyncStatePayload = typed(&capable, "sync_state");
    raw(&s, &capable, "request_sync", []).await;
    error(&capable, "sync_rate_limited", "Retry after 1000 ms");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_room_creation_claims_one_affiliation_and_leaves_one_room() {
    let s = server();
    let c = client(&s, "candidate", UaTier::Allow);
    let barrier = Arc::new(tokio::sync::Barrier::new(9));
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let (s, c, barrier) = (s.clone(), c.clone(), barrier.clone());
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            send(
                &s,
                &c,
                "create_room",
                pb::CreateRoomPayload {
                    username: "Candidate".into(),
                },
            )
            .await;
        }));
    }
    barrier.wait().await;
    for task in tasks {
        task.await.unwrap();
    }
    let mut created = 0;
    let mut rejected = 0;
    while let Some(bytes) = c.take_message() {
        let frame = wire::decode_request(bytes).unwrap();
        assert_eq!(frame.request_id, 91);
        match frame.msg_type.as_str() {
            "room_created" => {
                created += 1;
            }
            "error" => {
                let p: pb::ErrorPayload = frame.decode_payload().unwrap();
                assert_eq!(p.code, "already_in_room");
                assert!(matches!(
                    p.message.as_str(),
                    "Leave the current room before creating another" | "You are already in a room"
                ));
                rejected += 1;
            }
            other => panic!("unexpected response {other}"),
        }
    }
    assert_eq!((created, rejected), (1, 7));
    assert_eq!(s.registry.read().rooms.len(), 1);
    assert_eq!(s.registry.read().active_tokens.len(), 1);
}
