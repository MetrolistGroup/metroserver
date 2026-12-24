//! Saves rooms as protobuf records. The tags match the first Rust release, so its databases load.

use crate::{
    config::*,
    server::{Registry, Room, Server},
    state::{Member, Notice, Queue, RoomInner, RoomState, Seat, Suggestion, TrackRecord},
    store::{Changes, SavedRoom, StoreError},
    wire::{self, pb},
};
use prost::Message;
use serde::{Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering},
};

/// Marks a protobuf record, format 1.
const RECORD_PREFIX: &[u8] = &[0xff, 1];

#[derive(Clone, PartialEq, Message)]
struct Stamp {
    #[prost(sint64, tag = "1")]
    seconds: i64,
    #[prost(uint32, tag = "2")]
    nanos: u32,
}
impl Stamp {
    fn from_ms(ms: i64) -> Self {
        Self {
            seconds: ms.div_euclid(1000),
            nanos: ms.rem_euclid(1000) as u32 * 1_000_000,
        }
    }
    fn ms(&self) -> i64 {
        self.seconds
            .saturating_mul(1000)
            .saturating_add(i64::from(self.nanos / 1_000_000))
    }
}

#[derive(Clone, PartialEq, Message)]
struct SessionRecord {
    #[prost(string, tag = "1")]
    token: String,
    #[prost(string, tag = "2")]
    user_id: String,
    #[prost(string, tag = "3")]
    username: String,
    /// Missing while the member is connected.
    #[prost(message, optional, tag = "6")]
    disconnected_at: Option<Stamp>,
}
#[derive(Clone, PartialEq, Message)]
struct StateRecord {
    #[prost(message, optional, tag = "4")]
    current_track: Option<pb::TrackInfo>,
    #[prost(bool, tag = "5")]
    is_playing: bool,
    #[prost(int64, tag = "6")]
    position: i64,
    #[prost(int64, tag = "7")]
    last_update: i64,
    #[prost(double, tag = "8")]
    volume: f64,
    #[prost(uint64, tag = "9")]
    revision: u64,
    #[prost(string, tag = "10")]
    queue_title: String,
}
#[derive(Clone, PartialEq, Message)]
struct RoomRecord {
    #[prost(string, tag = "2")]
    host_id: String,
    #[prost(string, tag = "3")]
    owner_id: String,
    #[prost(uint64, tag = "4")]
    track_revision: u64,
    #[prost(message, optional, tag = "5")]
    state: Option<StateRecord>,
    /// JSON list of `Suggestion`.
    #[prost(bytes = "vec", tag = "7")]
    suggestions: Vec<u8>,
    /// JSON map from user ID to its `Notice` list.
    #[prost(bytes = "vec", tag = "9")]
    notices: Vec<u8>,
    #[prost(message, repeated, tag = "10")]
    sessions: Vec<SessionRecord>,
}

fn to_json(value: &impl Serialize) -> Vec<u8> {
    serde_json::to_vec(value).expect("saved values have string keys and no custom serializers")
}
fn from_json<T: DeserializeOwned + Default>(json: &[u8]) -> Result<T, StoreError> {
    if json.is_empty() {
        return Ok(T::default());
    }
    serde_json::from_slice(json).map_err(|e| StoreError(e.to_string()))
}

impl RoomRecord {
    fn new(inner: &RoomInner) -> Self {
        let state = &inner.state;
        let notices = inner
            .members
            .iter()
            .filter(|member| !member.notices.is_empty())
            .map(|member| (&member.id, &member.notices))
            .collect::<BTreeMap<_, _>>();
        Self {
            host_id: inner.host_id.clone(),
            owner_id: inner.owner_id.clone(),
            track_revision: inner.track_revision,
            state: Some(StateRecord {
                current_track: state.current_track.as_ref().map(|track| track.info()),
                is_playing: state.is_playing,
                position: state.position,
                last_update: state.last_update,
                volume: state.volume.into(),
                revision: state.revision,
                queue_title: state.queue_title.clone(),
            }),
            suggestions: to_json(&inner.suggestions),
            notices: to_json(&notices),
            sessions: inner
                .members
                .iter()
                .map(|member| SessionRecord {
                    token: member.token.clone(),
                    user_id: member.id.clone(),
                    username: member.username.clone(),
                    disconnected_at: member.away_since().map(Stamp::from_ms),
                })
                .collect(),
        }
    }
    fn encode_record(&self) -> Vec<u8> {
        let mut out = RECORD_PREFIX.to_vec();
        self.encode(&mut out)
            .expect("a Vec has room for any message");
        out
    }
    fn decode_record(bytes: &[u8]) -> Result<Self, StoreError> {
        let message = bytes
            .strip_prefix(RECORD_PREFIX)
            .ok_or_else(|| StoreError("unsupported record format".into()))?;
        Self::decode(message).map_err(|e| StoreError(e.to_string()))
    }
    /// `away_since` turns the saved disconnect time into one on the current server clock.
    fn restore(
        self,
        queue: Queue,
        away_since: impl Fn(Option<i64>) -> i64,
    ) -> Result<RoomInner, StoreError> {
        let mut notices: BTreeMap<String, Vec<Notice>> = from_json(&self.notices)?;
        let suggestions: Vec<Suggestion> = from_json(&self.suggestions)?;
        let members = self
            .sessions
            .into_iter()
            .map(|session| Member {
                notices: notices.remove(&session.user_id).unwrap_or_default(),
                seat: Seat::Away(away_since(session.disconnected_at.map(|stamp| stamp.ms()))),
                id: session.user_id,
                username: session.username,
                token: session.token,
            })
            .collect();
        let state = self.state.unwrap_or_default();
        Ok(RoomInner {
            members,
            host_id: self.host_id,
            owner_id: self.owner_id,
            suggestions,
            state: RoomState {
                current_track: state.current_track.map(TrackRecord::new),
                is_playing: state.is_playing,
                position: state.position,
                last_update: state.last_update,
                volume: state.volume as f32,
                queue,
                revision: state.revision,
                queue_title: state.queue_title,
            },
            track_revision: self.track_revision,
            ..RoomInner::default()
        })
    }
}

fn encode_queue(queue: &Queue) -> Vec<u8> {
    let queue_only = RoomState {
        queue: queue.clone(),
        ..Default::default()
    };
    wire::encode_envelope("", wire::encode_sync_state(&queue_only), 0, true).to_vec()
}
fn decode_queue(bytes: Vec<u8>) -> Result<Queue, StoreError> {
    let message: pb::SyncStatePayload = wire::decode_request(bytes.into())
        .ok()
        .and_then(|envelope| envelope.decode_payload())
        .ok_or_else(|| StoreError("unreadable queue".into()))?;
    Ok(message.queue.into_iter().map(TrackRecord::new).collect())
}

impl Server {
    /// Writes every pending change and the current time.
    pub async fn save_state(&self) -> Result<(), StoreError> {
        self.flush(true).await
    }
    /// Like `save_state`, but skips the write when nothing changed recently.
    pub async fn flush_changes(&self) -> Result<(), StoreError> {
        self.flush(false).await
    }
    async fn flush(&self, force: bool) -> Result<(), StoreError> {
        let _flush = self.flush_gate.lock().await;
        let now = self.now_ms();
        let idle_ms = now - self.last_flush.load(Ordering::Relaxed);
        let codes = std::mem::take(&mut *self.dirty_rooms.lock());
        if !force
            && codes.is_empty()
            && !self.store.has_new_user_agents()
            && idle_ms < FLUSH_HEARTBEAT.as_millis() as i64
        {
            return Ok(());
        }
        let mut removed = Vec::new();
        let mut changed = Vec::new();
        {
            let registry = self.registry.read();
            for code in &codes {
                if let Some(room) = registry.rooms.get(code) {
                    let inner = room.inner.read();
                    let record = RoomRecord::new(&inner);
                    changed.push((room.clone(), record, inner.state.queue.clone()));
                } else {
                    removed.push(code.clone());
                }
            }
        }
        let store = self.store.clone();
        let result = tokio::task::spawn_blocking(move || {
            let rooms = changed
                .iter()
                .map(|(room, record, queue)| {
                    let saved = room
                        .saved_queue
                        .lock()
                        .as_ref()
                        .is_some_and(|saved| Arc::ptr_eq(saved, queue));
                    let room_record = SavedRoom {
                        metadata: record.encode_record(),
                        queue: (!saved).then(|| encode_queue(queue)),
                    };
                    (room.code.clone(), room_record)
                })
                .collect();
            store.save(&Changes {
                rooms,
                removed,
                flushed_at_ms: now,
            })?;
            for (room, _, queue) in changed {
                *room.saved_queue.lock() = Some(queue);
            }
            Ok(())
        })
        .await
        .unwrap_or_else(|e| Err(StoreError(format!("state flush worker failed: {e}"))));
        if result.is_ok() {
            self.last_flush.store(now, Ordering::Relaxed);
        } else {
            self.dirty_rooms.lock().extend(codes);
        }
        result
    }

    /// Restores saved rooms before the first client connects. Every seat waits for a reconnect.
    pub async fn load_state(&self) -> Result<(), StoreError> {
        let store = self.store.clone();
        let saved = tokio::task::spawn_blocking(move || store.load())
            .await
            .map_err(|e| StoreError(e.to_string()))??;
        let now = self.now_ms();
        // Downtime does not count against the reconnect grace period.
        let offline = saved.flushed_at_ms.map_or(0, |at| (now - at).max(0));
        let mut restored = Registry::default();
        let mut codes = Vec::new();
        for (code, metadata, queue) in saved.rooms {
            let fail = |e: StoreError| StoreError(format!("load room {code}: {e}"));
            let queue = decode_queue(queue).map_err(fail)?;
            let mut inner = RoomRecord::decode_record(&metadata)
                .and_then(|record| {
                    record.restore(queue.clone(), |at| at.map_or(now, |at| at + offline))
                })
                .map_err(fail)?;
            codes.push(code.clone());
            // Nobody can return to a room without members, so the next flush deletes it.
            if inner.members.is_empty() {
                continue;
            }
            for id in [&inner.host_id, &inner.owner_id].map(Clone::clone) {
                if inner.member(&id).is_none() {
                    for stale in [&mut inner.host_id, &mut inner.owner_id] {
                        if *stale == id {
                            stale.clear();
                        }
                    }
                }
            }
            let tokens = inner
                .members
                .iter()
                .map(|member| member.token.clone())
                .collect::<Vec<_>>();
            let room = Room::new(code.clone(), inner);
            *room.saved_queue.lock() = Some(queue);
            restored
                .tokens
                .extend(tokens.into_iter().map(|token| (token, room.clone())));
            restored.rooms.insert(code, room);
        }
        *self.registry.write() = restored;
        self.dirty_rooms.lock().extend(codes);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Written by the first Rust release: a playing room with a host, a guest who left, an
    // approved suggestion waiting for that guest, and a pending suggestion.
    const V1_METADATA: &str = include_str!("../tests/fixtures/room_v1.hex");
    const V1_QUEUE: &str = include_str!("../tests/fixtures/room_v1_queue.hex");

    fn unhex(value: &str) -> Vec<u8> {
        value
            .trim()
            .as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }

    #[test]
    fn records_from_the_first_release_load_and_round_trip() {
        let queue = decode_queue(unhex(V1_QUEUE)).unwrap();
        let record = RoomRecord::decode_record(&unhex(V1_METADATA)).unwrap();
        let inner = record.restore(queue, |at| at.unwrap_or(i64::MAX)).unwrap();
        let host = inner.member(&inner.host_id).unwrap();
        assert_eq!((host.username.as_str(), host.token.len()), ("Host", 64));
        assert_eq!(host.away_since(), Some(i64::MAX));
        let guest = inner
            .members
            .iter()
            .find(|m| m.username == "Guest")
            .unwrap();
        assert!(guest.away_since().unwrap() < i64::MAX);
        assert!(
            matches!(&guest.notices[..], [Notice::Approved { track, .. }] if track.suggested_by == "Guest")
        );
        assert_eq!(inner.suggestions[0].track.id, "waiting");
        assert!(inner.state.is_playing && inner.state.is_current("current"));
        assert_eq!(inner.state.volume, 0.25);
        assert_eq!(inner.state.queue_title, "Evening");
        let ids = |queue: &Queue| queue.iter().map(|t| t.id().to_owned()).collect::<Vec<_>>();
        assert_eq!(ids(&inner.state.queue), ["approved", "a", "b"]);

        let encoded = RoomRecord::new(&inner).encode_record();
        let again = RoomRecord::decode_record(&encoded).unwrap();
        assert_eq!(again, RoomRecord::new(&inner));
        let queue = decode_queue(encode_queue(&inner.state.queue)).unwrap();
        assert_eq!(ids(&queue), ids(&inner.state.queue));
        assert!(RoomRecord::decode_record(b"{}").is_err());
    }

    #[test]
    fn stamps_keep_milliseconds() {
        for ms in [0, 1, 999, 1_796_000_000_123, -1] {
            assert_eq!(Stamp::from_ms(ms).ms(), ms);
        }
    }
}
