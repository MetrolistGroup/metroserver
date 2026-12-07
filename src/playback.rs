use crate::{
    client::{Client, broadcast_with},
    config::*,
    model::{FeatureFlags, QueueRecord, RoomState, TrackRecord},
    policy::{UaTier, policy_playback_action, policy_state},
    server::{AppResult, RequestContext, RoomInner, Server, decode, error},
    validation::*,
    wire::{self, DecodedRequest, PlaybackAction, pb},
};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Instant,
};

pub(crate) fn broadcast_playback(clients: &[Arc<Client>], payload: &PlaybackAction) {
    broadcast_with(clients, MSG_TYPE_SYNC_PLAYBACK, |client| {
        wire::encode_playback_action(&policy_playback_action(
            payload,
            client.tier,
            &client.policy.advert_title,
        ))
    });
}
pub(crate) fn send_playback(client: &Client, payload: &PlaybackAction) -> bool {
    client.send_payload(
        MSG_TYPE_SYNC_PLAYBACK,
        wire::encode_playback_action(&policy_playback_action(
            payload,
            client.tier,
            &client.policy.advert_title,
        )),
        0,
    )
}
pub(crate) fn send_sync(client: &Client, state: &RoomState, request_id: u64) -> bool {
    client.send_payload(
        MSG_TYPE_SYNC_STATE,
        wire::encode_sync_state(&policy_state(
            state,
            client.tier,
            &client.policy.advert_title,
        )),
        request_id,
    )
}
pub(crate) fn policy_queue_snapshot(client: &Client, state: &RoomState) {
    if matches!(client.tier, UaTier::Advert | UaTier::Rickroll) {
        send_playback(
            client,
            &PlaybackAction {
                action: ACTION_SYNC_QUEUE.into(),
                track_id: state
                    .current_track()
                    .map_or_else(String::new, |t| t.id().to_owned()),
                queue: (!state.queue().is_empty()).then(|| state.queue().clone()),
                position: state.position,
                server_time: state.last_update,
                revision: state.revision,
                ..PlaybackAction::default()
            },
        );
    }
}
fn require_track(inner: &RoomInner, track_id: &mut String) -> AppResult {
    if let Some(track) = inner.state.current_track() {
        if track_id.is_empty() {
            *track_id = track.id().to_owned();
        } else if *track_id != track.id() {
            return Err(error(
                "stale_track",
                "Playback action targets a stale track",
            ));
        }
    }
    Ok(())
}
fn mutate(
    inner: &mut RoomInner,
    mut p: pb::PlaybackActionPayload,
    now: i64,
    client: &Client,
) -> AppResult<Option<PlaybackAction>> {
    if p.host_sequence > 0 && p.host_sequence <= inner.last_host_sequence {
        return Err(error(
            "stale_action",
            "Playback action is older than one already applied",
        ));
    }
    let mut track_info = None;
    let queue_action = matches!(
        p.action.as_str(),
        ACTION_CHANGE_TRACK
            | ACTION_QUEUE_ADD
            | ACTION_QUEUE_REMOVE
            | ACTION_QUEUE_CLEAR
            | ACTION_SYNC_QUEUE
    );
    match p.action.as_str() {
        ACTION_PLAY | ACTION_PAUSE | ACTION_SEEK => {
            if p.action == ACTION_PLAY && inner.state.current_track().is_none() {
                return Err(error("no_track", "Cannot play without a track"));
            }
            if p.position < 0 {
                return Err(error("invalid_position", "Position cannot be negative"));
            }
            require_track(inner, &mut p.track_id)?;
            if p.action == ACTION_PLAY || (p.action == ACTION_SEEK && inner.state.is_playing) {
                p.position = compensate_action_transit(
                    p.position,
                    p.captured_at_server_time,
                    now,
                    client.rtt_ms.load(Ordering::Relaxed),
                );
            }
            if p.action == ACTION_PLAY {
                inner.state.is_playing = true;
            } else if p.action == ACTION_PAUSE {
                inner.state.is_playing = false;
            }
            inner.state.position = clamp_playback_position(p.position);
            inner.state.last_update = now;
        }
        ACTION_CHANGE_TRACK => {
            let track = p.track_info.take().ok_or_else(|| {
                error(
                    "missing_track_info",
                    "Track info is required for track change",
                )
            })?;
            let track = TrackRecord::new(track.into())
                .ok_or_else(|| error("invalid_track_info", "Track must have ID and title"))?;
            let replacement = !p.queue.is_empty() || p.replace_queue;
            let queue = if replacement {
                QueueRecord::new(sanitize_queue(p.queue.into_iter().map(Into::into)))
            } else if let Some(index) = inner
                .state
                .queue()
                .iter()
                .position(|t| t.id() == track.id())
            {
                QueueRecord::new(inner.state.queue()[index + 1..].to_vec())
            } else {
                inner.state.queue().clone()
            };
            if queue.wire_size() > MAX_QUEUE_BYTES {
                return Err(error("queue_too_large", "Queue is too large"));
            }
            inner.state.set_queue(queue);
            if replacement {
                inner.state.queue_title = p.queue_title;
            }
            inner.state.set_current_track(Some(track.clone()));
            inner.state.position = 0;
            inner.state.is_playing = false;
            inner.state.last_update = now;
            p.track_id = track.id().to_owned();
            track_info = Some(track);
        }
        ACTION_SKIP_NEXT | ACTION_SKIP_PREV => return Ok(None),
        ACTION_QUEUE_ADD => {
            let track = p.track_info.take().ok_or_else(|| {
                error("missing_track_info", "Track info is required for queue add")
            })?;
            let track = TrackRecord::new(track.into())
                .ok_or_else(|| error("invalid_track_info", "Track must have ID and title"))?;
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
            if p.insert_next {
                queue.insert(0, track.clone());
            } else {
                queue.push(track.clone());
            }
            inner.state.set_queue(QueueRecord::new(queue));
            track_info = Some(track);
        }
        ACTION_QUEUE_REMOVE => {
            if p.track_id.is_empty() {
                return Err(error(
                    "missing_track_id",
                    "Track ID is required for queue remove",
                ));
            }
            let queue = inner
                .state
                .queue()
                .iter()
                .filter(|t| t.id() != p.track_id)
                .cloned()
                .collect();
            inner.state.set_queue(QueueRecord::new(queue));
        }
        ACTION_QUEUE_CLEAR => inner.state.set_queue(QueueRecord::new(Vec::new())),
        ACTION_SYNC_QUEUE => {
            let queue = QueueRecord::new(sanitize_queue(p.queue.into_iter().map(Into::into)));
            if queue.wire_size() > MAX_QUEUE_BYTES {
                return Err(error("queue_too_large", "Queue is too large"));
            }
            inner.state.set_queue(queue);
            inner.state.queue_title = p.queue_title;
        }
        ACTION_UPDATE_TRACK => {
            let track = p
                .track_info
                .take()
                .and_then(|t| TrackRecord::new(t.into()))
                .ok_or_else(|| error("invalid_track_info", "Track info is required"))?;
            if inner
                .state
                .current_track()
                .is_none_or(|t| t.id() != track.id())
            {
                return Err(error("stale_track", "Track update targets a stale track"));
            }
            p.track_id = track.id().to_owned();
            inner.state.set_current_track(Some(track.clone()));
            track_info = Some(track);
        }
        ACTION_SET_VOLUME => {
            if !p.volume.is_finite() || !(0.0..=1.0).contains(&p.volume) {
                return Err(error("invalid_volume", "Volume must be between 0 and 1"));
            }
            inner.state.volume = f64::from(p.volume);
        }
        action => return Err(error("unknown_action", format!("Unknown action: {action}"))),
    }
    if p.host_sequence > 0 {
        inner.last_host_sequence = p.host_sequence;
    }
    inner.state.revision = inner.state.revision.wrapping_add(1);
    if p.action == ACTION_CHANGE_TRACK {
        inner.track_revision = inner.state.revision;
    }
    Ok(Some(PlaybackAction {
        action: p.action,
        track_id: p.track_id,
        position: live_playback_position(&inner.state, now),
        track_info,
        insert_next: p.insert_next,
        queue: (queue_action && !inner.state.queue().is_empty())
            .then(|| inner.state.queue().clone()),
        queue_title: inner.state.queue_title.clone(),
        volume: inner.state.volume,
        server_time: now,
        revision: inner.state.revision,
        captured_at_server_time: 0,
        replace_queue: p.replace_queue,
        origin_user_id: client.id(),
        host_sequence: 0,
    }))
}
impl Server {
    pub(crate) async fn playback_action(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
    ) -> AppResult {
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        if !room.inner.read().is_host(client) {
            return Err(error("not_host", "Only the host can control playback"));
        }
        let mut p = request
            .decode_playback_action()
            .map_err(|_| error("invalid_payload", "Invalid playback action payload"))?;
        if p.action.is_empty() {
            return Err(error("missing_action", "Action is required"));
        }
        if !p.track_id.is_empty() && !valid_track_id(&p.track_id) {
            return Err(error("invalid_track_id", "Track ID is invalid"));
        }
        p.queue_title = sanitize_string(&p.queue_title, MAX_TRACK_TITLE_LENGTH);
        let _gate = room.sync_gate.lock().await;
        let (payload, clients) = {
            let mut inner = room.inner.write();
            if !inner.is_host(client) {
                return Err(error("not_host", "Only the host can control playback"));
            }
            let Some(payload) = mutate(&mut inner, p, self.now_ms(), client)? else {
                return Ok(());
            };
            self.mark_dirty(&room);
            let clients = inner
                .clients()
                .into_iter()
                .filter(|c| {
                    payload.action != ACTION_UPDATE_TRACK
                        || c.has_feature(FeatureFlags::UPDATE_TRACK)
                })
                .collect::<Vec<_>>();
            (payload, clients)
        };
        broadcast_playback(&clients, &payload);
        Ok(())
    }
    pub(crate) async fn buffer_ready(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
        context: &mut RequestContext,
    ) -> AppResult {
        let p: pb::BufferReadyPayload = decode(request, "Invalid buffer ready payload")?;
        if p.track_id.is_empty() {
            return Err(error("missing_track_id", "Track ID is required"));
        }
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let _gate = room.sync_gate.lock().await;
        let (state, host) = {
            let inner = room.inner.read();
            if !inner.active(client) {
                return Err(error("not_in_room", "You are not an active room member"));
            }
            if inner
                .state
                .current_track()
                .is_none_or(|t| t.id() != p.track_id)
                || (p.track_revision != 0 && p.track_revision != inner.track_revision)
            {
                return Err(error(
                    "stale_track",
                    "Buffer readiness targets a stale track",
                ));
            }
            (
                inner.state.live_snapshot(self.now_ms()),
                inner.is_host(client),
            )
        };
        if !host {
            let mut payload = PlaybackAction {
                action: ACTION_SEEK.into(),
                track_id: p.track_id.clone(),
                position: state.position,
                server_time: state.last_update,
                revision: state.revision,
                ..PlaybackAction::default()
            };
            send_playback(client, &payload);
            payload.action = if state.is_playing {
                ACTION_PLAY
            } else {
                ACTION_PAUSE
            }
            .into();
            send_playback(client, &payload);
        }
        context.reply_pb(
            client,
            MSG_TYPE_BUFFER_COMPLETE,
            &pb::BufferCompletePayload {
                track_id: p.track_id,
            },
        );
        Ok(())
    }
    pub(crate) async fn request_sync(
        &self,
        client: &Arc<Client>,
        context: &mut RequestContext,
    ) -> AppResult {
        let room = client
            .room()
            .ok_or_else(|| error("not_in_room", "You are not in a room"))?;
        let _gate = room.sync_gate.lock().await;
        let state = {
            let inner = room.inner.read();
            if !inner.active(client) {
                return Err(error("not_in_room", "You are not an active room member"));
            }
            if !client.allow_sync_response(Instant::now()) {
                if client.has_feature(FeatureFlags::REQUEST_ID) {
                    return Err(error("sync_rate_limited", "Retry after 1000 ms"));
                }
                return Ok(());
            }
            inner.state.live_snapshot(self.now_ms())
        };
        context.replied = true;
        send_sync(client, &state, context.request_id);
        Ok(())
    }
    pub(crate) fn ping_report(
        &self,
        client: &Arc<Client>,
        p: &wire::PingReport<'_>,
        received_at: i64,
    ) -> (pb::PongPayload, Option<Arc<crate::server::Room>>) {
        let mut pong = pb::PongPayload {
            client_time: p.client_time,
            server_receive_time: received_at,
            sequence: p.sequence,
            ..pb::PongPayload::default()
        };
        let room = if p.has_position || p.has_state_hash {
            client.room()
        } else {
            None
        };
        if let Some(room) = &room {
            let inner = room.inner.read();
            if inner.active(client) {
                if p.has_position
                    && !inner.is_host(client)
                    && inner
                        .state
                        .current_track()
                        .is_some_and(|t| t.id() == p.track_id)
                {
                    let captured = if p.captured_at > 0 {
                        p.captured_at
                    } else {
                        received_at
                    };
                    let age = received_at.saturating_sub(captured);
                    if captured >= inner.state.last_update
                        && (-MAX_DRIFT_SAMPLE_AGE_MS..=MAX_DRIFT_SAMPLE_AGE_MS).contains(&age)
                    {
                        pong.drift_valid = true;
                        pong.drift_ms = p
                            .position
                            .wrapping_sub(live_playback_position(&inner.state, captured));
                    }
                }
                if p.has_state_hash
                    && client.tier != UaTier::Rickroll
                    && p.state_hash != inner.state.state_hash()
                {
                    pong.state_mismatch = true;
                }
            }
        }
        (pong, room)
    }
    pub(crate) async fn ping(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
        received_at: i64,
        context: &mut RequestContext,
    ) -> AppResult {
        let p: pb::PingPayload = decode(request, "Invalid ping payload")?;
        let report = wire::PingReport {
            client_time: p.client_time,
            sequence: p.sequence,
            has_position: p.has_position,
            track_id: &p.track_id,
            position: p.position,
            captured_at: p.position_captured_at_server_time,
            has_state_hash: p.has_state_hash,
            state_hash: p.state_hash,
        };
        let (pong, room) = self.ping_report(client, &report, received_at);
        let repair = pong.state_mismatch && client.allow_sync_response(Instant::now());
        context.replied = true;
        client.queue_pong(pong, context.request_id);
        if repair && let Some(room) = room {
            let _gate = room.sync_gate.lock().await;
            let state = {
                let inner = room.inner.read();
                inner
                    .active(client)
                    .then(|| inner.state.live_snapshot(self.now_ms()))
            };
            if let Some(state) = state {
                send_sync(client, &state, 0);
            }
        }
        Ok(())
    }
}
