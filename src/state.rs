use crate::{
    client::Client,
    config::*,
    server::{AppResult, error},
    validation::sanitize_track,
    wire::pb,
};
use prost::Message;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

/// A track kept in its wire encoding, because queues are resent far more often than they are read.
#[derive(Debug)]
pub struct TrackRecord {
    id: Box<str>,
    wire_cost: usize,
    encoded: Box<[u8]>,
}
impl TrackRecord {
    /// Expects a track that `sanitize_track` has already cleaned.
    pub fn new(track: pb::TrackInfo) -> Arc<Self> {
        Arc::new(Self {
            // Metrolist's publishableQueue computes the same estimate.
            wire_cost: 32
                + track.id.len()
                + track.title.len()
                + track.artist.len()
                + track.album.len()
                + track.thumbnail.len()
                + track.suggested_by.len(),
            encoded: track.encode_to_vec().into(),
            id: track.id.into(),
        })
    }
    pub fn sanitized(track: pb::TrackInfo) -> Option<Arc<Self>> {
        sanitize_track(track).map(Self::new)
    }
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn encoded(&self) -> &[u8] {
        &self.encoded
    }
    pub fn info(&self) -> pb::TrackInfo {
        pb::TrackInfo::decode(self.encoded()).expect("tracks are stored as valid protobuf")
    }
}

pub type Queue = Arc<[Arc<TrackRecord>]>;

pub fn queue_bytes(queue: &[Arc<TrackRecord>]) -> usize {
    queue.iter().map(|track| track.wire_cost).sum()
}

/// CRC-32 of the current and queued track IDs. Metrolist computes it in `roomStateHash`.
pub fn state_hash(current_track: Option<&TrackRecord>, queue: &[Arc<TrackRecord>]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(current_track.map_or("", TrackRecord::id).as_bytes());
    hasher.update(b"\n");
    for track in queue {
        hasher.update(track.id().as_bytes());
        hasher.update(b"\n");
    }
    hasher.finalize()
}

#[derive(Clone, Debug, Default)]
pub struct RoomState {
    pub current_track: Option<Arc<TrackRecord>>,
    pub is_playing: bool,
    /// Milliseconds into the track at `last_update`.
    pub position: i64,
    pub last_update: i64,
    pub volume: f32,
    pub queue: Queue,
    pub revision: u64,
    pub queue_title: String,
}
impl RoomState {
    pub fn is_current(&self, track_id: &str) -> bool {
        self.current_track
            .as_ref()
            .is_some_and(|track| track.id() == track_id)
    }
    pub fn hash(&self) -> u32 {
        state_hash(self.current_track.as_deref(), &self.queue)
    }
    pub fn live_position(&self, now_ms: i64) -> i64 {
        let elapsed = if self.is_playing && self.last_update > 0 {
            now_ms.saturating_sub(self.last_update).max(0)
        } else {
            0
        };
        self.position
            .max(0)
            .saturating_add(elapsed)
            .min(MAX_TRACK_DURATION)
    }
    /// The same timeline, anchored at `now_ms`.
    pub fn live_snapshot(&self, now_ms: i64) -> Self {
        Self {
            position: self.live_position(now_ms),
            last_update: now_ms,
            ..self.clone()
        }
    }
    pub fn enqueue(&mut self, track: Arc<TrackRecord>, next: bool) -> AppResult {
        if self.queue.len() >= MAX_QUEUE_SIZE {
            return Err(error("queue_full", "Queue is full"));
        }
        if self.is_current(track.id()) || self.queue.iter().any(|t| t.id() == track.id()) {
            return Err(error(
                "duplicate_track",
                "Track is already playing or queued",
            ));
        }
        let mut queue = self.queue.to_vec();
        queue.insert(if next { 0 } else { queue.len() }, track);
        self.replace_queue(queue)
    }
    pub fn replace_queue(&mut self, queue: impl Into<Queue>) -> AppResult {
        let queue = queue.into();
        if queue_bytes(&queue) > MAX_QUEUE_BYTES {
            return Err(error("queue_too_large", "Queue is too large"));
        }
        self.queue = queue;
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Suggestion {
    pub id: String,
    pub from_user_id: String,
    pub from_username: String,
    pub track: pb::TrackInfo,
}

/// A suggestion outcome that waits for its author to reconnect.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Notice {
    #[serde(rename = "suggestion_approved")]
    Approved {
        suggestion_id: String,
        track: pb::TrackInfo,
    },
    #[serde(rename = "suggestion_rejected")]
    Rejected {
        suggestion_id: String,
        #[serde(default)]
        reason: String,
    },
}

#[derive(Debug)]
pub enum Seat {
    Online(Arc<Client>),
    /// Reserved for a reconnect since this server time.
    Away(i64),
}

#[derive(Debug)]
pub struct Member {
    pub id: String,
    pub username: String,
    pub token: String,
    pub seat: Seat,
    pub notices: Vec<Notice>,
}
impl Member {
    pub fn client(&self) -> Option<&Arc<Client>> {
        match &self.seat {
            Seat::Online(client) => Some(client),
            Seat::Away(_) => None,
        }
    }
    pub fn away_since(&self) -> Option<i64> {
        match self.seat {
            Seat::Online(_) => None,
            Seat::Away(since) => Some(since),
        }
    }
}

#[derive(Debug, Default)]
pub struct RoomInner {
    /// In join order, including members whose seat is reserved.
    pub members: Vec<Member>,
    /// Empty when no member may host.
    pub host_id: String,
    /// The host that a failover replaced. It takes the room back when it reconnects.
    pub owner_id: String,
    pub pending_joins: BTreeMap<String, Arc<Client>>,
    pub suggestions: Vec<Suggestion>,
    pub state: RoomState,
    pub last_host_sequence: u64,
    /// Revision of the latest `change_track`.
    pub track_revision: u64,
}
impl RoomInner {
    pub fn member(&self, id: &str) -> Option<&Member> {
        self.members.iter().find(|member| member.id == id)
    }
    pub fn member_mut(&mut self, id: &str) -> Option<&mut Member> {
        self.members.iter_mut().find(|member| member.id == id)
    }
    /// The seat this connection holds. A replaced connection holds none.
    pub fn seat_of(&self, client: &Arc<Client>) -> Option<&Member> {
        self.members
            .iter()
            .find(|member| member.client().is_some_and(|c| Arc::ptr_eq(c, client)))
    }
    pub fn is_host(&self, client: &Arc<Client>) -> bool {
        self.seat_of(client)
            .is_some_and(|member| member.id == self.host_id)
    }
    pub fn host(&self) -> Option<&Arc<Client>> {
        self.member(&self.host_id).and_then(Member::client)
    }
    pub fn host_away_since(&self) -> Option<i64> {
        self.member(&self.host_id).and_then(Member::away_since)
    }
    pub fn online(&self) -> impl Iterator<Item = &Arc<Client>> {
        self.members.iter().filter_map(Member::client)
    }
    pub fn others<'a>(&'a self, client: &'a Arc<Client>) -> impl Iterator<Item = &'a Arc<Client>> {
        self.online().filter(move |c| !Arc::ptr_eq(c, client))
    }
    pub fn users(&self) -> Vec<pb::UserInfo> {
        self.members
            .iter()
            .map(|member| pb::UserInfo {
                user_id: member.id.clone(),
                username: member.username.clone(),
                is_host: member.id == self.host_id,
                is_connected: member.client().is_some(),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn track(id: &str) -> Arc<TrackRecord> {
        TrackRecord::sanitized(pb::TrackInfo {
            id: id.into(),
            ..Default::default()
        })
        .unwrap()
    }

    #[test]
    fn hash_matches_metrolist_fixtures() {
        assert_eq!(state_hash(None, &[]), 0x32d70693);
        assert_eq!(
            state_hash(Some(&track("current")), &[track("q")]),
            0xb7ec4201
        );
        assert_eq!(
            state_hash(Some(&track("a")), &[track("a"), track("b")]),
            0x01c99076
        );
    }

    #[test]
    fn live_position_only_advances_while_playing_and_stays_bounded() {
        let mut state = RoomState {
            position: -1,
            last_update: 100,
            is_playing: true,
            ..Default::default()
        };
        assert_eq!(state.live_position(200), 100);
        assert_eq!(state.live_position(50), 0);
        state.position = i64::MAX;
        assert_eq!(state.live_position(i64::MAX), MAX_TRACK_DURATION);
        state.position = 300_000;
        let snapshot = state.live_snapshot(200);
        assert_eq!((snapshot.position, snapshot.last_update), (300_100, 200));
        assert_eq!(state.position, 300_000);
        state.is_playing = false;
        assert_eq!(state.live_position(200), 300_000);
    }

    #[test]
    fn notices_keep_the_saved_json_shape() {
        let saved = r#"{"u":[{"type":"suggestion_approved","suggestion_id":"a","track":{"id":"t","title":"T","artist":"","duration":0}},{"type":"suggestion_rejected","suggestion_id":"b"}]}"#;
        let notices: BTreeMap<String, Vec<Notice>> = serde_json::from_str(saved).unwrap();
        assert!(
            matches!(&notices["u"][0], Notice::Approved { suggestion_id, track } if suggestion_id == "a" && track.title == "T")
        );
        assert!(matches!(&notices["u"][1], Notice::Rejected { reason, .. } if reason.is_empty()));
    }
}
