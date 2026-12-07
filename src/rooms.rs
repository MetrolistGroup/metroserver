use crate::{
    client::{Client, broadcast},
    config::*,
    lifecycle::{assign_host, deliver_host_change, pick_deputy, remove_user_data},
    model::*,
    playback::{broadcast_playback, policy_queue_snapshot},
    policy::policy_state,
    server::{
        AppResult, RequestContext, RoomInner, Server, decode, error, generate_id,
        generate_room_code, generate_token,
    },
    validation::{sanitize_string, to_upper_simple},
    wire::{self, DecodedRequest, PlaybackAction, pb},
};
use std::{
    sync::{Arc, Weak},
    time::Instant,
};

impl Server {
    pub(crate) async fn create_room(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
        context: &mut RequestContext,
    ) -> AppResult {
        if client.tier != crate::policy::UaTier::Allow {
            return Err(error(
                "host_not_allowed",
                "This client is not allowed to host rooms",
            ));
        }
        let p: pb::CreateRoomPayload = decode(request, "Invalid create room payload")?;
        if p.username.is_empty() {
            return Err(error("missing_username", "Username is required"));
        }
        if client.room().is_some() {
            return Err(error(
                "already_in_room",
                "Leave the current room before creating another",
            ));
        }
        if client.pending_room().is_some() {
            return Err(error(
                "already_pending",
                "Cancel the pending join request before creating a room",
            ));
        }
        let username = sanitize_string(p.username, MAX_USERNAME_LENGTH);
        if username.is_empty() {
            return Err(error("invalid_username", "Username is invalid"));
        }
        let mut code = None;
        for _ in 0..MAX_ROOM_CODE_ATTEMPTS {
            let candidate = generate_room_code();
            if !self.registry.read().rooms.contains_key(&candidate) {
                code = Some(candidate);
                break;
            }
        }
        let code = code.ok_or_else(|| error("server_error", "Failed to create room"))?;
        if self.registry.read().rooms.len() >= MAX_ROOMS {
            return Err(error("room_limit_reached", "Server is at room capacity"));
        }
        if !client.source.is_empty() {
            let now = Instant::now();
            let mut registry = self.registry.write();
            if registry
                .room_creates
                .get(&client.source)
                .is_none_or(|(start, _)| now.duration_since(*start) >= ROOM_CREATE_WINDOW)
            {
                registry
                    .room_creates
                    .retain(|_, (start, _)| now.duration_since(*start) < ROOM_CREATE_WINDOW);
                registry
                    .room_creates
                    .insert(client.source.clone(), (now, 0));
            }
            let (_, count) = registry.room_creates.get_mut(&client.source).unwrap();
            if *count >= MAX_ROOM_CREATES_PER_SOURCE {
                return Err(error(
                    "rate_limited",
                    "Too many rooms created; try again in a minute",
                ));
            }
            *count += 1;
        }
        let user_id = client.id();
        let token = generate_token();
        let mut state = RoomState::default();
        state.room_code = code.clone();
        state.host_id = user_id.clone();
        state.users = vec![UserInfo {
            user_id: user_id.clone(),
            username: username.clone(),
            is_host: true,
            is_connected: true,
        }];
        state.last_update = self.now_ms();
        state.volume = 1.0;
        let room = self.new_room(
            code.clone(),
            RoomInner {
                host: Some(client.clone()),
                clients: [(user_id.clone(), client.clone())].into(),
                state,
                ..RoomInner::default()
            },
        );
        {
            let mut registry = self.registry.write();
            if registry.rooms.len() >= MAX_ROOMS {
                return Err(error("room_limit_reached", "Server is at room capacity"));
            }
            if registry.rooms.contains_key(&code) {
                return Err(error("server_error", "Failed to create room"));
            }
            {
                let mut identity = client.identity.write();
                identity.affiliation_started = true;
                if identity.room.upgrade().is_some() {
                    return Err(error("already_in_room", "You are already in a room"));
                }
                if identity.pending.upgrade().is_some() {
                    return Err(error(
                        "already_pending",
                        "Cancel the pending join request before creating a room",
                    ));
                }
                identity.room = Arc::downgrade(&room);
                identity.username = username;
                identity.token = token.clone();
            }
            registry.active_tokens.insert(token.clone(), client.clone());
            registry.index_token(&code, &user_id, &token);
            registry.rooms.insert(code.clone(), room.clone());
            self.mark_dirty(&room);
        }
        context.reply_pb(
            client,
            MSG_TYPE_ROOM_CREATED,
            &pb::RoomCreatedPayload {
                room_code: code,
                user_id,
                session_token: token,
            },
        );
        Ok(())
    }
    pub(crate) async fn join_room(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
    ) -> AppResult {
        let p: pb::JoinRoomPayload = decode(request, "Invalid join room payload")?;
        if p.username.is_empty() {
            return Err(error("missing_username", "Username is required"));
        }
        if client.room().is_some() {
            return Err(error(
                "already_in_room",
                "Leave the current room before joining another",
            ));
        }
        if client.pending_room().is_some() {
            return Err(error(
                "already_pending",
                "You already have a pending join request",
            ));
        }
        let username = sanitize_string(p.username, MAX_USERNAME_LENGTH);
        if username.is_empty() {
            return Err(error("invalid_username", "Username is invalid"));
        }
        if p.room_code.is_empty() {
            return Err(error("missing_room_code", "Room code is required"));
        }
        let code = sanitize_string(to_upper_simple(&p.room_code), MAX_ROOM_CODE_LENGTH);
        if code.is_empty() {
            return Err(error("invalid_room_code", "Room code is invalid"));
        }
        let room = self
            .registry
            .read()
            .rooms
            .get(&code)
            .cloned()
            .ok_or_else(|| error("room_not_found", "Room not found"))?;
        let _gate = room.sync_gate.lock().await;
        let id = client.id();
        let host = {
            let registry = self.registry.write();
            if !registry.registered(&room) {
                return Err(error("room_not_found", "Room not found"));
            }
            client.identity.write().username = username.clone();
            let mut inner = room.inner.write();
            if inner.clients.contains_key(&id) {
                return Err(error("already_in_room", "You are already in this room"));
            }
            if inner.pending_joins.contains_key(&id) {
                return Err(error(
                    "already_pending",
                    "Your join request is already pending",
                ));
            }
            if inner.members() >= MAX_CLIENTS_PER_ROOM {
                return Err(error("room_full", "Room is full"));
            }
            if inner.pending_joins.len() >= MAX_PENDING_JOINS {
                return Err(error("too_many_pending", "Too many pending join requests"));
            }
            if inner.state.host_id.is_empty() {
                return Err(error("room_invalid", "Room is no longer valid"));
            }
            {
                let mut identity = client.identity.write();
                identity.affiliation_started = true;
                if identity.room.upgrade().is_some() || identity.pending.upgrade().is_some() {
                    return Err(error(
                        "already_pending",
                        "You already have a pending join request",
                    ));
                }
                identity.pending = Arc::downgrade(&room);
            }
            inner.pending_joins.insert(id.clone(), client.clone());
            if inner.host_disconnected_at.is_none() {
                inner.host.clone()
            } else {
                None
            }
        };
        if let Some(host) = host {
            host.send(
                MSG_TYPE_JOIN_REQUEST,
                &pb::JoinRequestPayload {
                    user_id: id,
                    username,
                },
                0,
            );
        }
        Ok(())
    }
    pub(crate) async fn approve_join(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
    ) -> AppResult {
        let p: pb::ApproveJoinPayload = decode(request, "Invalid approve join payload")?;
        if p.user_id.is_empty() {
            return Err(error("missing_user_id", "User ID is required"));
        }
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let _gate = room.sync_gate.lock().await;
        let token = generate_token();
        let (joining, state, clients, username) = {
            let mut registry = self.registry.write();
            let mut inner = room.inner.write();
            if !inner.is_host(client) {
                return Err(error("not_host", "Only the host can approve join requests"));
            }
            let joining = inner
                .pending_joins
                .get(&p.user_id)
                .cloned()
                .ok_or_else(|| error("join_request_not_found", "Join request not found"))?;
            if joining.is_closed() {
                inner.pending_joins.remove(&p.user_id);
                joining.identity.write().pending = Weak::new();
                return Err(error("user_disconnected", "User has disconnected"));
            }
            if inner.members() >= MAX_CLIENTS_PER_ROOM {
                return Err(error("room_full", "Room is full"));
            }
            let username = {
                let mut identity = joining.identity.write();
                identity.affiliation_started = true;
                if identity.room.upgrade().is_some() {
                    inner.pending_joins.remove(&p.user_id);
                    identity.pending = Weak::new();
                    return Err(error(
                        "user_unavailable",
                        "User already joined another room",
                    ));
                }
                identity.room = Arc::downgrade(&room);
                identity.pending = Weak::new();
                identity.token = token.clone();
                identity.username.clone()
            };
            inner.pending_joins.remove(&p.user_id);
            inner.clients.insert(p.user_id.clone(), joining.clone());
            inner.empty_since = None;
            inner.state.users.push(UserInfo {
                user_id: p.user_id.clone(),
                username: username.clone(),
                is_host: false,
                is_connected: true,
            });
            registry
                .active_tokens
                .insert(token.clone(), joining.clone());
            registry.index_token(&room.code, &p.user_id, &token);
            self.mark_dirty(&room);
            let clients = inner
                .clients()
                .into_iter()
                .filter(|c| !Arc::ptr_eq(c, &joining))
                .collect::<Vec<_>>();
            (
                joining,
                inner.state.live_snapshot(self.now_ms()),
                clients,
                username,
            )
        };
        let rewritten = policy_state(&state, joining.tier, &joining.policy.advert_title);
        joining.send_payload(
            MSG_TYPE_JOIN_APPROVED,
            wire::encode_join_approved(&room.code, &p.user_id, &token, Some(&rewritten)),
            0,
        );
        policy_queue_snapshot(&joining, &state);
        broadcast(
            &clients,
            MSG_TYPE_USER_JOINED,
            &pb::UserJoinedPayload {
                user_id: p.user_id,
                username,
            },
        );
        Ok(())
    }
    pub(crate) async fn reject_join(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
    ) -> AppResult {
        let p: pb::RejectJoinPayload = decode(request, "Invalid reject join payload")?;
        if p.user_id.is_empty() {
            return Err(error("missing_user_id", "User ID is required"));
        }
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let _gate = room.sync_gate.lock().await;
        let joining = {
            let inner = room.inner.read();
            if !inner.is_host(client) {
                return Err(error("not_host", "Only the host can reject join requests"));
            }
            inner
                .pending_joins
                .get(&p.user_id)
                .cloned()
                .ok_or_else(|| error("join_request_not_found", "Join request not found"))?
        };
        let mut reason = sanitize_string(p.reason, MAX_TRACK_TITLE_LENGTH);
        if reason.is_empty() {
            reason = DEFAULT_JOIN_REJECTION.into();
        }
        joining.send(
            MSG_TYPE_JOIN_REJECTED,
            &pb::JoinRejectedPayload { reason },
            0,
        );
        room.inner.write().pending_joins.remove(&p.user_id);
        joining.identity.write().pending = Weak::new();
        Ok(())
    }
    pub(crate) async fn transfer_host(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
    ) -> AppResult {
        let p: pb::TransferHostPayload = decode(request, "Invalid transfer host payload")?;
        if p.new_host_id.is_empty() {
            return Err(error("missing_user_id", "New host user ID is required"));
        }
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let _gate = room.sync_gate.lock().await;
        let (change, clients) = {
            let mut inner = room.inner.write();
            if !inner.is_host(client) {
                return Err(error("not_host", "Only the host can transfer ownership"));
            }
            if p.new_host_id == client.id() {
                return Err(error("cannot_transfer_to_self", "You are already the host"));
            }
            let target = inner
                .clients
                .get(&p.new_host_id)
                .filter(|c| !c.is_closed())
                .cloned()
                .ok_or_else(|| error("user_not_found", "Target user not found in room"))?;
            if !target.can_host() {
                return Err(error(
                    "host_not_allowed",
                    "That user's client is not allowed to host rooms",
                ));
            }
            inner.owner_id.clear();
            let change = assign_host(&mut inner, Some(target));
            self.mark_dirty(&room);
            (change, inner.clients())
        };
        deliver_host_change(&clients, change);
        Ok(())
    }
    pub(crate) async fn kick_user(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
    ) -> AppResult {
        let p: pb::KickUserPayload = decode(request, "Invalid kick user payload")?;
        if p.user_id.is_empty() {
            return Err(error("missing_user_id", "User ID is required"));
        }
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let _gate = room.sync_gate.lock().await;
        let (target, username) = {
            let inner = room.inner.read();
            if !inner.is_host(client) {
                return Err(error("not_host", "Only the host can kick users"));
            }
            if p.user_id == client.id() {
                return Err(error("cannot_kick_self", "You cannot kick yourself"));
            }
            let target = inner.clients.get(&p.user_id).cloned();
            let username = if let Some(target) = &target {
                target.username()
            } else {
                inner
                    .disconnected
                    .get(&p.user_id)
                    .ok_or_else(|| error("user_not_found", "User not found in room"))?
                    .username
                    .clone()
            };
            (target, username)
        };
        let mut reason = sanitize_string(p.reason, MAX_TRACK_TITLE_LENGTH);
        if reason.is_empty() {
            reason = DEFAULT_KICK_REASON.into();
        }
        if let Some(target) = &target {
            target.send(MSG_TYPE_KICKED, &pb::KickedPayload { reason }, 0);
        }
        let clients = {
            let mut registry = self.registry.write();
            let mut inner = room.inner.write();
            inner.clients.remove(&p.user_id);
            inner.disconnected.remove(&p.user_id);
            registry.revoke_user(&room.code, &p.user_id);
            remove_user_data(&mut inner, &p.user_id);
            if let Some(target) = target {
                target.identity.write().room = Weak::new();
            }
            self.mark_dirty(&room);
            inner.clients()
        };
        broadcast(
            &clients,
            MSG_TYPE_USER_LEFT,
            &pb::UserLeftPayload {
                user_id: p.user_id,
                username,
            },
        );
        Ok(())
    }
    pub(crate) async fn leave_room(&self, client: &Arc<Client>) {
        if client.room().is_none() {
            self.remove_pending_join(client).await;
            if client.room().is_none() {
                client.identity.write().id = generate_id("user");
                return;
            }
        }
        let Some(room) = client.room() else {
            return;
        };
        let _gate = room.sync_gate.lock().await;
        let id = client.id();
        let username = client.username();
        let (clients, change, empty, dead) = {
            let mut registry = self.registry.write();
            let mut inner = room.inner.write();
            if !inner.active(client) {
                client.identity.write().room = Weak::new();
                return;
            }
            let was_host = inner.is_host(client);
            inner.clients.remove(&id);
            inner.pending_joins.remove(&id);
            inner.disconnected.remove(&id);
            remove_user_data(&mut inner, &id);
            registry.revoke_user(&room.code, &id);
            client.identity.write().room = Weak::new();
            let change = if was_host {
                let deputy = pick_deputy(&inner.clients);
                Some(assign_host(&mut inner, deputy))
            } else {
                None
            };
            let empty = inner.clients.is_empty() && inner.disconnected.is_empty();
            if empty {
                inner.empty_since = Some(GoTime::now());
            }
            self.mark_dirty(&room);
            (inner.clients(), change, empty, inner.dead())
        };
        if empty {
            self.delete_room_if_empty(&room);
            return;
        }
        broadcast(
            &clients,
            MSG_TYPE_USER_LEFT,
            &pb::UserLeftPayload {
                user_id: id,
                username,
            },
        );
        if let Some(change) = change {
            deliver_host_change(&clients, change);
        }
        if dead {
            self.close_room(&room, ROOM_CLOSED_REASON);
        }
    }
    pub(crate) async fn suggest_track(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
        context: &mut RequestContext,
    ) -> AppResult {
        let p: pb::SuggestTrackPayload = decode(request, "Invalid suggest track payload")?;
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let track = p
            .track_info
            .ok_or_else(|| error("missing_track_info", "Track info is required"))?;
        let track = TrackRecord::new(track.into())
            .ok_or_else(|| error("invalid_track_info", "Track must have ID and title"))?;
        let _gate = room.sync_gate.lock().await;
        let id = client.id();
        let (suggestion, host, duplicate) = {
            let mut inner = room.inner.write();
            if !inner.active(client) {
                return Err(error("not_in_room", "You are not in a room"));
            }
            if inner.state.host_id == id {
                return Ok(());
            }
            let mine: Vec<_> = inner
                .suggestions
                .values()
                .filter(|s| s.from_user_id == id)
                .collect();
            if let Some(existing) = mine
                .iter()
                .find(|s| s.track.as_ref().is_some_and(|t| t.id() == track.id()))
            {
                if !client.has_feature(FeatureFlags::SUGGESTION_ACK) {
                    return Err(error(
                        "duplicate_suggestion",
                        "You already suggested this track",
                    ));
                }
                ((**existing).clone(), None, true)
            } else {
                if inner.suggestions.len() >= MAX_PENDING_SUGGESTIONS {
                    return Err(error("suggestions_full", "Too many pending suggestions"));
                }
                if mine.len() >= MAX_SUGGESTIONS_PER_USER {
                    return Err(error(
                        "too_many_suggestions",
                        "You have too many pending suggestions",
                    ));
                }
                let suggestion = Suggestion {
                    id: generate_id("sug"),
                    from_user_id: id,
                    from_username: client.username(),
                    track: Some(track),
                };
                inner
                    .suggestions
                    .insert(suggestion.id.clone(), suggestion.clone());
                self.mark_dirty(&room);
                let host = if inner.host_disconnected_at.is_none() {
                    inner.host.clone()
                } else {
                    None
                };
                (suggestion, host, false)
            }
        };
        if client.has_feature(FeatureFlags::SUGGESTION_ACK) {
            context.reply(
                client,
                MSG_TYPE_SUGGESTION_SUBMITTED,
                wire::encode_suggestion_submitted(&suggestion.id, suggestion.track.as_deref()),
            );
        }
        if !duplicate && let Some(host) = host {
            host.send_payload(
                MSG_TYPE_SUGGESTION_RECEIVED,
                wire::encode_suggestion_received(&suggestion),
                0,
            );
        }
        Ok(())
    }
    pub(crate) async fn approve_suggestion(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
    ) -> AppResult {
        let p: pb::ApproveSuggestionPayload =
            decode(request, "Invalid approve suggestion payload")?;
        if p.suggestion_id.is_empty() {
            return Err(error("missing_suggestion_id", "Suggestion ID is required"));
        }
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let _gate = room.sync_gate.lock().await;
        let (suggestion, payload, clients) = {
            let mut inner = room.inner.write();
            if !inner.is_host(client) {
                return Err(error("not_host", "Only the host can approve suggestions"));
            }
            let mut suggestion = inner
                .suggestions
                .get(&p.suggestion_id)
                .cloned()
                .ok_or_else(|| error("suggestion_not_found", "Suggestion not found"))?;
            if let Some(track) = &suggestion.track {
                if inner.state.queue().len() >= MAX_QUEUE_SIZE {
                    return Err(error("queue_full", "Queue is full"));
                }
                if inner
                    .state
                    .current_track()
                    .is_some_and(|t| t.id() == track.id())
                    || inner.state.queue().iter().any(|t| t.id() == track.id())
                {
                    return Err(error(
                        "duplicate_track",
                        "Track is already playing or queued",
                    ));
                }
                let mut info = track.to_info();
                info.suggested_by = suggestion.from_username.clone();
                let track = TrackRecord::from_persisted(info);
                if inner
                    .state
                    .queue()
                    .wire_size()
                    .saturating_add(track.wire_cost())
                    > MAX_QUEUE_BYTES
                {
                    return Err(error("queue_too_large", "Queue is too large"));
                }
                let mut queue = inner.state.queue().tracks().to_vec();
                queue.insert(0, track.clone());
                inner.state.set_queue(QueueRecord::new(queue));
                suggestion.track = Some(track);
            }
            inner.suggestions.remove(&p.suggestion_id);
            inner.state.revision = inner.state.revision.wrapping_add(1);
            let payload = PlaybackAction {
                action: ACTION_QUEUE_ADD.into(),
                track_info: suggestion.track.clone(),
                insert_next: true,
                queue: (!inner.state.queue().is_empty()).then(|| inner.state.queue().clone()),
                server_time: self.now_ms(),
                revision: inner.state.revision,
                ..PlaybackAction::default()
            };
            self.mark_dirty(&room);
            (suggestion, payload, inner.clients())
        };
        broadcast_playback(&clients, &payload);
        self.deliver_notice(
            &room,
            &suggestion.from_user_id,
            PendingNotice::Approved {
                suggestion_id: suggestion.id,
                track: suggestion.track,
            },
        );
        Ok(())
    }
    pub(crate) async fn reject_suggestion(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
    ) -> AppResult {
        let p: pb::RejectSuggestionPayload = decode(request, "Invalid reject suggestion payload")?;
        if p.suggestion_id.is_empty() {
            return Err(error("missing_suggestion_id", "Suggestion ID is required"));
        }
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let _gate = room.sync_gate.lock().await;
        let suggestion = {
            let mut inner = room.inner.write();
            if !inner.is_host(client) {
                return Err(error("not_host", "Only the host can reject suggestions"));
            }
            let suggestion = inner
                .suggestions
                .remove(&p.suggestion_id)
                .ok_or_else(|| error("suggestion_not_found", "Suggestion not found"))?;
            self.mark_dirty(&room);
            suggestion
        };
        self.deliver_notice(
            &room,
            &suggestion.from_user_id,
            PendingNotice::Rejected {
                suggestion_id: p.suggestion_id,
                reason: sanitize_string(p.reason, MAX_TRACK_TITLE_LENGTH),
            },
        );
        Ok(())
    }
}
