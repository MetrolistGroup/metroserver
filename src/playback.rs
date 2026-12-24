use crate::{
    client::{Client, broadcast_with},
    config::*,
    policy::{UaTier, queue_for, state_for},
    server::{
        AppResult, RequestContext, Server, current_room, decode, error, require_host, required,
    },
    state::{Queue, RoomInner, RoomState, TrackRecord},
    validation::{compensate_action_transit, sanitize_string, valid_track_id},
    wire::{self, DecodedRequest, pb},
};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Instant,
};

/// A `sync_playback` message before it is adapted to each recipient's policy.
#[derive(Default)]
pub(crate) struct PlaybackEvent {
    /// Everything except the track and the queue.
    pub message: pb::PlaybackActionPayload,
    pub track: Option<Arc<TrackRecord>>,
    pub queue: Queue,
}
impl PlaybackEvent {
    fn encode_for(&self, client: &Client) -> Vec<u8> {
        if !client.tier.rewrites_titles() {
            return wire::encode_playback(&self.message, self.track.as_ref(), &self.queue);
        }
        let message = pb::PlaybackActionPayload {
            queue_title: client.policy.advert_title.clone(),
            ..self.message.clone()
        };
        let queue = if self.queue.is_empty() {
            Queue::default()
        } else {
            queue_for(client.tier, &self.queue)
        };
        wire::encode_playback(&message, self.track.as_ref(), &queue)
    }
    pub fn send(&self, client: &Client) {
        client.send_payload(MSG_TYPE_SYNC_PLAYBACK, self.encode_for(client), 0);
    }
    pub fn broadcast(&self, clients: &[Arc<Client>]) {
        broadcast_with(clients, MSG_TYPE_SYNC_PLAYBACK, |client| {
            self.encode_for(client)
        });
    }
}

/// What a client receives when it enters a room.
pub(crate) struct RoomSnapshot {
    host_id: String,
    users: Vec<pb::UserInfo>,
    pub state: RoomState,
}
impl RoomInner {
    pub(crate) fn snapshot(&self, now_ms: i64) -> RoomSnapshot {
        RoomSnapshot {
            host_id: self.host_id.clone(),
            users: self.users(),
            state: self.state.live_snapshot(now_ms),
        }
    }
}
impl RoomSnapshot {
    pub fn encode_for(&self, client: &Client, room_code: &str) -> Vec<u8> {
        let state = state_for(client.tier, &client.policy.advert_title, &self.state);
        wire::encode_room_state(room_code, &self.host_id, self.users.clone(), &state)
    }
}

fn send_sync(client: &Client, state: &RoomState, request_id: u64) {
    let state = state_for(client.tier, &client.policy.advert_title, state);
    client.send_payload(
        MSG_TYPE_SYNC_STATE,
        wire::encode_sync_state(&state),
        request_id,
    );
}
/// Older unofficial clients only read the queue title from a queue update.
pub(crate) fn send_queue_title(client: &Client, state: &RoomState) {
    if !client.tier.rewrites_titles() {
        return;
    }
    PlaybackEvent {
        message: pb::PlaybackActionPayload {
            action: ACTION_SYNC_QUEUE.into(),
            track_id: state
                .current_track
                .as_ref()
                .map_or_else(String::new, |track| track.id().into()),
            position: state.position,
            server_time: state.last_update,
            revision: state.revision,
            ..Default::default()
        },
        track: None,
        queue: state.queue.clone(),
    }
    .send(client);
}

fn required_track(
    track: Option<pb::TrackInfo>,
    missing: &'static str,
) -> AppResult<Arc<TrackRecord>> {
    let track = track.ok_or_else(|| error("missing_track_info", missing))?;
    TrackRecord::sanitized(track)
        .ok_or_else(|| error("invalid_track_info", "Track must have ID and title"))
}
fn sanitized_queue(queue: Vec<pb::TrackInfo>) -> Queue {
    queue
        .into_iter()
        .filter_map(TrackRecord::sanitized)
        .take(MAX_QUEUE_SIZE)
        .collect()
}

/// Applies a host action. Returns `None` for actions that only the host's player performs.
/// A rejected action leaves the room unchanged.
fn apply(
    inner: &mut RoomInner,
    mut p: pb::PlaybackActionPayload,
    now: i64,
    client: &Client,
) -> AppResult<Option<PlaybackEvent>> {
    if p.host_sequence > 0 && p.host_sequence <= inner.last_host_sequence {
        return Err(error(
            "stale_action",
            "Playback action is older than one already applied",
        ));
    }
    let state = &mut inner.state;
    let mut track = None;
    let mut sends_queue = false;
    match p.action.as_str() {
        ACTION_PLAY | ACTION_PAUSE | ACTION_SEEK => {
            if p.action == ACTION_PLAY && state.current_track.is_none() {
                return Err(error("no_track", "Cannot play without a track"));
            }
            if p.position < 0 {
                return Err(error("invalid_position", "Position cannot be negative"));
            }
            if let Some(current) = &state.current_track {
                if p.track_id.is_empty() {
                    p.track_id = current.id().into();
                } else if p.track_id != current.id() {
                    return Err(error(
                        "stale_track",
                        "Playback action targets a stale track",
                    ));
                }
            }
            if p.action != ACTION_SEEK {
                state.is_playing = p.action == ACTION_PLAY;
            }
            let position = if state.is_playing {
                compensate_action_transit(
                    p.position,
                    p.captured_at_server_time,
                    now,
                    client.rtt_ms.load(Ordering::Relaxed),
                )
            } else {
                p.position
            };
            state.position = position.min(MAX_TRACK_DURATION);
            state.last_update = now;
        }
        ACTION_CHANGE_TRACK => {
            let next = required_track(
                p.track_info.take(),
                "Track info is required for track change",
            )?;
            if p.replace_queue || !p.queue.is_empty() {
                state.replace_queue(sanitized_queue(p.queue))?;
                state.queue_title = p.queue_title;
            } else if let Some(index) = state.queue.iter().position(|t| t.id() == next.id()) {
                state.queue = state.queue[index + 1..].into();
            }
            p.track_id = next.id().into();
            state.current_track = Some(next.clone());
            state.position = 0;
            state.is_playing = false;
            state.last_update = now;
            track = Some(next);
            sends_queue = true;
        }
        ACTION_SKIP_NEXT | ACTION_SKIP_PREV => return Ok(None),
        ACTION_QUEUE_ADD => {
            let added =
                required_track(p.track_info.take(), "Track info is required for queue add")?;
            state.enqueue(added.clone(), p.insert_next)?;
            track = Some(added);
            sends_queue = true;
        }
        ACTION_QUEUE_REMOVE => {
            required(
                &p.track_id,
                "missing_track_id",
                "Track ID is required for queue remove",
            )?;
            state.queue = state
                .queue
                .iter()
                .filter(|t| t.id() != p.track_id)
                .cloned()
                .collect();
            sends_queue = true;
        }
        ACTION_QUEUE_CLEAR => {
            state.queue = Queue::default();
            sends_queue = true;
        }
        ACTION_SYNC_QUEUE => {
            state.replace_queue(sanitized_queue(p.queue))?;
            state.queue_title = p.queue_title;
            sends_queue = true;
        }
        ACTION_UPDATE_TRACK => {
            let updated = p
                .track_info
                .take()
                .and_then(TrackRecord::sanitized)
                .ok_or_else(|| error("invalid_track_info", "Track info is required"))?;
            if !state.is_current(updated.id()) {
                return Err(error("stale_track", "Track update targets a stale track"));
            }
            p.track_id = updated.id().into();
            state.current_track = Some(updated.clone());
            track = Some(updated);
        }
        ACTION_SET_VOLUME => {
            if !(0.0..=1.0).contains(&p.volume) {
                return Err(error("invalid_volume", "Volume must be between 0 and 1"));
            }
            state.volume = p.volume;
        }
        action => return Err(error("unknown_action", format!("Unknown action: {action}"))),
    }
    state.revision += 1;
    if p.action == ACTION_CHANGE_TRACK {
        inner.track_revision = state.revision;
    }
    if p.host_sequence > 0 {
        inner.last_host_sequence = p.host_sequence;
    }
    Ok(Some(PlaybackEvent {
        message: pb::PlaybackActionPayload {
            action: p.action,
            track_id: p.track_id,
            position: state.live_position(now),
            insert_next: p.insert_next,
            queue_title: state.queue_title.clone(),
            volume: state.volume,
            server_time: now,
            revision: state.revision,
            replace_queue: p.replace_queue,
            origin_user_id: client.id(),
            ..Default::default()
        },
        track,
        queue: if sends_queue {
            state.queue.clone()
        } else {
            Queue::default()
        },
    }))
}

impl Server {
    pub(crate) async fn playback_action(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
    ) -> AppResult {
        const NOT_HOST: &str = "Only the host can control playback";
        let room = current_room(client)?;
        // Checked before decoding, because only a host may make the server parse a full queue.
        require_host(&room.inner.read(), client, NOT_HOST)?;
        let mut p: pb::PlaybackActionPayload = request
            .decode_bounded(6, MAX_QUEUE_INPUT_SIZE)
            .ok_or_else(|| error("invalid_payload", "Invalid playback action payload"))?;
        required(&p.action, "missing_action", "Action is required")?;
        if !p.track_id.is_empty() && !valid_track_id(&p.track_id) {
            return Err(error("invalid_track_id", "Track ID is invalid"));
        }
        p.queue_title = sanitize_string(&p.queue_title, MAX_TRACK_TITLE_LENGTH);
        let _gate = room.sync_gate.lock().await;
        let (event, clients) = {
            let mut inner = room.inner.write();
            require_host(&inner, client, NOT_HOST)?;
            let Some(event) = apply(&mut inner, p, self.now_ms(), client)? else {
                return Ok(());
            };
            self.mark_dirty(&room);
            let clients = inner
                .online()
                .filter(|c| {
                    event.message.action != ACTION_UPDATE_TRACK
                        || c.has_feature(FEATURE_UPDATE_TRACK)
                })
                .cloned()
                .collect::<Vec<_>>();
            (event, clients)
        };
        event.broadcast(&clients);
        Ok(())
    }

    pub(crate) async fn buffer_ready(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
        context: &mut RequestContext,
    ) -> AppResult {
        let p: pb::BufferReadyPayload = decode(request, "Invalid buffer ready payload")?;
        required(&p.track_id, "missing_track_id", "Track ID is required")?;
        let room = current_room(client)?;
        let _gate = room.sync_gate.lock().await;
        let inner = room.inner.read();
        if inner.seat_of(client).is_none() {
            return Err(error("not_in_room", "You are not an active room member"));
        }
        if !inner.state.is_current(&p.track_id)
            || (p.track_revision != 0 && p.track_revision != inner.track_revision)
        {
            return Err(error(
                "stale_track",
                "Buffer readiness targets a stale track",
            ));
        }
        if !inner.is_host(client) {
            let now = self.now_ms();
            let resume = if inner.state.is_playing {
                ACTION_PLAY
            } else {
                ACTION_PAUSE
            };
            for action in [ACTION_SEEK, resume] {
                PlaybackEvent {
                    message: pb::PlaybackActionPayload {
                        action: action.into(),
                        track_id: p.track_id.clone(),
                        position: inner.state.live_position(now),
                        server_time: now,
                        revision: inner.state.revision,
                        ..Default::default()
                    },
                    ..Default::default()
                }
                .send(client);
            }
        }
        context.reply(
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
        let room = current_room(client)?;
        let _gate = room.sync_gate.lock().await;
        let state = {
            let inner = room.inner.read();
            if inner.seat_of(client).is_none() {
                return Err(error("not_in_room", "You are not an active room member"));
            }
            inner.state.live_snapshot(self.now_ms())
        };
        if client.allow_sync_response(Instant::now()) {
            context.replied = true;
            send_sync(client, &state, context.request_id);
        } else if client.has_feature(FEATURE_REQUEST_ID) {
            return Err(error("sync_rate_limited", "Retry after 1000 ms"));
        }
        Ok(())
    }

    /// Answers without waiting for the delivery gate, so a busy room cannot skew clock samples.
    pub(crate) async fn ping(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
        received_at: i64,
        context: &mut RequestContext,
    ) -> AppResult {
        let p: pb::PingPayload = decode(request, "Invalid ping payload")?;
        let mut pong = pb::PongPayload {
            client_time: p.client_time,
            server_receive_time: received_at,
            sequence: p.sequence,
            ..Default::default()
        };
        let room = client.room();
        if let Some(room) = &room {
            let inner = room.inner.read();
            if inner.seat_of(client).is_some() {
                if p.has_position && !inner.is_host(client) && inner.state.is_current(&p.track_id) {
                    let captured = if p.position_captured_at_server_time > 0 {
                        p.position_captured_at_server_time
                    } else {
                        received_at
                    };
                    let age = received_at.saturating_sub(captured);
                    // A sample from before the latest host action describes an older timeline.
                    if captured >= inner.state.last_update
                        && (-MAX_DRIFT_SAMPLE_AGE_MS..=MAX_DRIFT_SAMPLE_AGE_MS).contains(&age)
                    {
                        pong.drift_valid = true;
                        pong.drift_ms = p
                            .position
                            .saturating_sub(inner.state.live_position(captured));
                    }
                }
                // Rickrolled clients hold a different queue on purpose.
                pong.state_mismatch = p.has_state_hash
                    && client.tier != UaTier::Rickroll
                    && p.state_hash != inner.state.hash();
            }
        }
        let repair = pong.state_mismatch && client.allow_sync_response(Instant::now());
        context.replied = true;
        client.queue_pong(pong, context.request_id);
        if repair && let Some(room) = room {
            let _gate = room.sync_gate.lock().await;
            let state = {
                let inner = room.inner.read();
                inner
                    .seat_of(client)
                    .map(|_| inner.state.live_snapshot(self.now_ms()))
            };
            if let Some(state) = state {
                send_sync(client, &state, 0);
            }
        }
        Ok(())
    }
}
