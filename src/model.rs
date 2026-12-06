use crate::{config::SERVER_FEATURES, validation, wire::pb};
use bytes::{BufMut, Bytes, BytesMut};
use prost::Message;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, hash_map::RandomState},
    hash::{BuildHasher, Hash, Hasher},
    ops::Deref,
    sync::{Arc, OnceLock},
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TrackInfo {
    pub id: String,
    pub title: String,
    pub artist: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub album: String,
    pub duration: i64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub thumbnail: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub suggested_by: String,
}

impl From<pb::TrackInfo> for TrackInfo {
    fn from(t: pb::TrackInfo) -> Self {
        Self {
            id: t.id,
            title: t.title,
            artist: t.artist,
            album: t.album,
            duration: t.duration,
            thumbnail: t.thumbnail,
            suggested_by: t.suggested_by,
        }
    }
}
impl From<&TrackInfo> for pb::TrackInfo {
    fn from(t: &TrackInfo) -> Self {
        Self {
            id: t.id.clone(),
            title: t.title.clone(),
            artist: t.artist.clone(),
            album: t.album.clone(),
            duration: t.duration,
            thumbnail: t.thumbnail.clone(),
            suggested_by: t.suggested_by.clone(),
        }
    }
}

#[derive(Debug)]
pub struct TrackRecord {
    encoded: Bytes,
    wire_cost: usize,
    id_len: usize,
    info: OnceLock<Box<TrackInfo>>,
}
impl Deref for TrackRecord {
    type Target = TrackInfo;
    fn deref(&self) -> &TrackInfo {
        self.info()
    }
}
impl TrackRecord {
    pub fn new(mut info: TrackInfo) -> Option<Arc<Self>> {
        validation::sanitize_track_info(&mut info).then(|| Self::from_persisted(info))
    }

    // Restore keeps current-track metadata exactly as Go saved it.
    pub fn from_persisted(info: TrackInfo) -> Arc<Self> {
        let id_len = info.id.len();
        Arc::new(Self {
            wire_cost: validation::track_wire_size(&info),
            encoded: pb::TrackInfo::from(&info).encode_to_vec().into(),
            id_len,
            info: OnceLock::new(),
        })
    }
    pub fn id(&self) -> &str {
        let start = if self.id_len == 0 {
            0
        } else {
            1 + prost::encoding::encoded_len_varint(self.id_len as u64)
        };
        std::str::from_utf8(&self.encoded[start..start + self.id_len])
            .expect("track IDs originate from valid strings")
    }
    pub fn to_info(&self) -> TrackInfo {
        pb::TrackInfo::decode(self.encoded.clone())
            .expect("stored track was encoded by prost")
            .into()
    }
    pub fn wire_cost(&self) -> usize {
        self.wire_cost
    }
    pub fn encoded(&self) -> &Bytes {
        &self.encoded
    }
    pub fn info(&self) -> &TrackInfo {
        self.info.get_or_init(|| Box::new(self.to_info()))
    }
}

#[derive(Default)]
struct QueueCache {
    hasher: RandomState,
    entries: parking_lot::Mutex<HashMap<u64, std::sync::Weak<QueueRecord>>>,
}

#[derive(Debug, Default)]
pub struct QueueRecord {
    tracks: Vec<Arc<TrackRecord>>,
    wire_size: usize,
    crc_input: Bytes,
    repeated: [OnceLock<Bytes>; 3],
    rickroll: OnceLock<Arc<QueueRecord>>,
}
impl Deref for QueueRecord {
    type Target = [Arc<TrackRecord>];
    fn deref(&self) -> &Self::Target {
        &self.tracks
    }
}
impl QueueRecord {
    pub fn new(tracks: Vec<Arc<TrackRecord>>) -> Arc<Self> {
        static CACHE: OnceLock<QueueCache> = OnceLock::new();
        let cache = CACHE.get_or_init(QueueCache::default);
        let mut hasher = cache.hasher.build_hasher();
        for track in &tracks {
            track.encoded().hash(&mut hasher);
        }
        let hash = hasher.finish();
        let mut entries = cache.entries.lock();
        if let Some(queue) = entries.get(&hash).and_then(std::sync::Weak::upgrade)
            && queue.len() == tracks.len()
            && queue
                .iter()
                .zip(&tracks)
                .all(|(a, b)| a.encoded() == b.encoded())
        {
            return queue;
        }
        if entries.len() >= crate::config::MAX_ROOMS {
            entries.retain(|_, queue| queue.strong_count() > 0);
        }
        let wire_size = tracks.iter().map(|t| t.wire_cost()).sum();
        let mut crc_input = BytesMut::with_capacity(tracks.iter().map(|t| t.id().len() + 1).sum());
        for track in &tracks {
            crc_input.extend_from_slice(track.id().as_bytes());
            crc_input.put_u8(b'\n');
        }
        let queue = Arc::new(Self {
            tracks,
            wire_size,
            crc_input: crc_input.freeze(),
            ..Self::default()
        });
        if entries.len() < crate::config::MAX_ROOMS {
            entries.insert(hash, Arc::downgrade(&queue));
        }
        queue
    }
    pub fn tracks(&self) -> &[Arc<TrackRecord>] {
        &self.tracks
    }
    pub fn wire_size(&self) -> usize {
        self.wire_size
    }
    pub fn queue_only_crc_input(&self) -> &[u8] {
        &self.crc_input
    }
    pub fn repeated_wire_bytes(&self, field: u32) -> &Bytes {
        let index = match field {
            6 => 0,
            5 => 1,
            9 => 2,
            _ => panic!("unsupported queue field {field}"),
        };
        self.repeated[index].get_or_init(|| self.encode_repeated(field))
    }
    pub(crate) fn encode_repeated(&self, field: u32) -> Bytes {
        let capacity = self
            .tracks
            .iter()
            .map(|t| {
                1 + prost::encoding::encoded_len_varint(t.encoded().len() as u64)
                    + t.encoded().len()
            })
            .sum();
        let mut out = BytesMut::with_capacity(capacity);
        for track in &self.tracks {
            crate::wire::put_message(&mut out, field, track.encoded());
        }
        out.freeze()
    }
    pub fn with_rick(&self) -> Arc<Self> {
        self.rickroll
            .get_or_init(|| Self::new(crate::policy::with_rick(&self.tracks)))
            .clone()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FeatureFlags(u16);
impl FeatureFlags {
    pub const REQUEST_ID: Self = Self(1 << 0);
    pub const ORIGIN_TAG: Self = Self(1 << 1);
    pub const DRIFT_REPORT: Self = Self(1 << 2);
    pub const DESYNC_CANARY: Self = Self(1 << 3);
    pub const SERVER_RESTARTING: Self = Self(1 << 4);
    pub const SUGGESTION_ACK: Self = Self(1 << 5);
    pub const REPLACE_QUEUE: Self = Self(1 << 6);
    pub const HOST_SEQUENCE: Self = Self(1 << 7);
    pub const TRACK_REVISION: Self = Self(1 << 8);
    pub const UPDATE_TRACK: Self = Self(1 << 9);
    pub const fn bits(self) -> u16 {
        self.0
    }
    pub const fn contains(self, flag: Self) -> bool {
        self.0 & flag.0 == flag.0
    }
    pub fn supports(self, name: &str) -> bool {
        SERVER_FEATURES
            .iter()
            .position(|f| *f == name)
            .is_some_and(|i| self.0 & (1 << i) != 0)
    }
}
pub fn negotiate_features(features: &[String]) -> (FeatureFlags, Vec<String>) {
    let mut flags = FeatureFlags::default();
    let mut accepted = Vec::new();
    for name in features {
        if let Some(i) = SERVER_FEATURES.iter().position(|f| *f == name)
            && flags.0 & (1 << i) == 0
        {
            flags.0 |= 1 << i;
            accepted.push(name.clone());
        }
    }
    (flags, accepted)
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct UserInfo {
    pub user_id: String,
    pub username: String,
    pub is_host: bool,
    pub is_connected: bool,
}
impl From<&UserInfo> for pb::UserInfo {
    fn from(u: &UserInfo) -> Self {
        Self {
            user_id: u.user_id.clone(),
            username: u.username.clone(),
            is_host: u.is_host,
            is_connected: u.is_connected,
        }
    }
}

#[derive(Clone, Debug)]
pub struct RoomState {
    pub room_code: String,
    pub host_id: String,
    pub users: Vec<UserInfo>,
    current_track: Option<Arc<TrackRecord>>,
    pub is_playing: bool,
    pub position: i64,
    pub last_update: i64,
    pub volume: f64,
    queue: Arc<QueueRecord>,
    pub revision: u64,
    pub queue_title: String,
    state_hash: u32,
}
impl Default for RoomState {
    fn default() -> Self {
        Self {
            room_code: String::new(),
            host_id: String::new(),
            users: Vec::new(),
            current_track: None,
            is_playing: false,
            position: 0,
            last_update: 0,
            volume: 0.0,
            queue: Arc::default(),
            revision: 0,
            queue_title: String::new(),
            state_hash: validation::compute_state_hash(None, &[]),
        }
    }
}
impl RoomState {
    pub fn current_track(&self) -> Option<&Arc<TrackRecord>> {
        self.current_track.as_ref()
    }
    pub fn queue(&self) -> &Arc<QueueRecord> {
        &self.queue
    }
    pub fn state_hash(&self) -> u32 {
        self.state_hash
    }
    pub fn set_current_track(&mut self, track: Option<Arc<TrackRecord>>) {
        let id_changed =
            self.current_track.as_ref().map(|t| t.id()) != track.as_ref().map(|t| t.id());
        self.current_track = track;
        if id_changed {
            self.refresh_hash();
        }
    }
    pub fn set_queue(&mut self, queue: Arc<QueueRecord>) {
        self.queue = queue;
        self.refresh_hash();
    }
    fn refresh_hash(&mut self) {
        let mut crc = crc32fast::Hasher::new();
        if let Some(t) = &self.current_track {
            crc.update(t.id().as_bytes());
        }
        crc.update(b"\n");
        crc.update(self.queue.queue_only_crc_input());
        self.state_hash = crc.finalize();
    }
    pub fn live_snapshot(&self, now_ms: i64) -> Self {
        let mut snapshot = self.clone();
        snapshot.position = validation::live_playback_position(self, now_ms);
        snapshot.last_update = now_ms;
        snapshot
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Session {
    #[serde(rename = "UserID", alias = "user_id")]
    pub user_id: String,
    #[serde(rename = "Username", alias = "username")]
    pub username: String,
    #[serde(rename = "RoomCode", alias = "room_code")]
    pub room_code: String,
    #[serde(rename = "IsHost", alias = "is_host")]
    pub is_host: bool,
    #[serde(rename = "DisconnectAt", alias = "disconnect_at")]
    pub disconnect_at: GoTime,
    #[serde(skip)]
    pub claimed: bool,
}
#[derive(Clone, Debug)]
pub struct Suggestion {
    pub id: String,
    pub from_user_id: String,
    pub from_username: String,
    pub track: Option<Arc<TrackRecord>>,
}
#[derive(Clone, Debug)]
pub enum PendingNotice {
    Approved {
        suggestion_id: String,
        track: Option<Arc<TrackRecord>>,
    },
    Rejected {
        suggestion_id: String,
        reason: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct GoTime(pub OffsetDateTime);
impl Default for GoTime {
    fn default() -> Self {
        Self(
            time::Date::from_calendar_date(1, time::Month::January, 1)
                .unwrap()
                .midnight()
                .assume_utc(),
        )
    }
}
impl GoTime {
    pub fn is_zero(&self) -> bool {
        *self == Self::default()
    }
    pub fn now() -> Self {
        Self(OffsetDateTime::now_utc())
    }
    pub fn from_unix_ms(ms: i64) -> Result<Self, time::error::ComponentRange> {
        OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000).map(Self)
    }
    pub fn unix_ms(self) -> i64 {
        (self.0.unix_timestamp_nanos() / 1_000_000) as i64
    }
}
impl Serialize for GoTime {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0.format(&Rfc3339).map_err(serde::ser::Error::custom)?)
    }
}
impl<'de> Deserialize<'de> for GoTime {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Option::<String>::deserialize(deserializer)?;
        value.map_or_else(
            || Ok(Self::default()),
            |s| {
                OffsetDateTime::parse(&s, &Rfc3339)
                    .map(Self)
                    .map_err(serde::de::Error::custom)
            },
        )
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PersistentRoomState {
    pub room_code: String,
    pub host_id: String,
    #[serde(deserialize_with = "null_default")]
    pub users: Vec<UserInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_track: Option<TrackInfo>,
    pub is_playing: bool,
    pub position: i64,
    pub last_update: i64,
    pub volume: f64,
    #[serde(
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "null_default"
    )]
    pub queue: Vec<TrackInfo>,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub revision: u64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub queue_title: String,
}
impl From<&RoomState> for PersistentRoomState {
    fn from(s: &RoomState) -> Self {
        let mut state = Self::metadata(s);
        state.queue = s.queue.iter().map(|t| t.to_info()).collect();
        state
    }
}
impl PersistentRoomState {
    pub(crate) fn into_metadata(s: RoomState) -> Self {
        Self {
            room_code: s.room_code,
            host_id: s.host_id,
            users: s.users,
            current_track: s.current_track.as_ref().map(|t| t.to_info()),
            is_playing: s.is_playing,
            position: s.position,
            last_update: s.last_update,
            volume: s.volume,
            queue: Vec::new(),
            revision: s.revision,
            queue_title: s.queue_title,
        }
    }
    pub(crate) fn metadata(s: &RoomState) -> Self {
        Self {
            room_code: s.room_code.clone(),
            host_id: s.host_id.clone(),
            users: s.users.clone(),
            current_track: s.current_track.as_ref().map(|t| t.to_info()),
            is_playing: s.is_playing,
            position: s.position,
            last_update: s.last_update,
            volume: s.volume,
            queue: Vec::new(),
            revision: s.revision,
            queue_title: s.queue_title.clone(),
        }
    }
}
impl From<PersistentRoomState> for RoomState {
    fn from(s: PersistentRoomState) -> Self {
        let mut state = Self {
            room_code: s.room_code,
            host_id: s.host_id,
            users: s.users,
            is_playing: s.is_playing,
            position: s.position,
            last_update: s.last_update,
            volume: s.volume,
            revision: s.revision,
            queue_title: s.queue_title,
            ..Self::default()
        };
        state.set_current_track(s.current_track.map(TrackRecord::from_persisted));
        state.set_queue(QueueRecord::new(
            s.queue
                .into_iter()
                .map(TrackRecord::from_persisted)
                .collect(),
        ));
        state
    }
}
fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}
fn null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PersistentRoomRecord {
    pub room: PersistentRoom,
    #[serde(deserialize_with = "null_default")]
    pub sessions: Vec<PersistentSession>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PersistentRoom {
    pub code: String,
    pub host_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub owner_id: String,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub track_revision: u64,
    pub state: Option<PersistentRoomState>,
    #[serde(deserialize_with = "null_default")]
    pub disconnected_users: BTreeMap<String, Option<Session>>,
    #[serde(deserialize_with = "null_default")]
    pub pending_suggestions: Vec<PersistentSuggestion>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_disconnected_at: Option<GoTime>,
    #[serde(
        skip_serializing_if = "BTreeMap::is_empty",
        deserialize_with = "null_default"
    )]
    pub pending_notices: BTreeMap<String, Vec<PersistentNotice>>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PersistentSession {
    pub token: String,
    pub user_id: String,
    pub username: String,
    pub room_code: String,
    pub is_host: bool,
    pub disconnect_at: GoTime,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PersistentSuggestion {
    pub id: String,
    pub from_user_id: String,
    pub from_username: String,
    pub track: Option<TrackInfo>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PersistentNotice {
    #[serde(rename = "type")]
    pub msg_type: String,
    pub suggestion_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub track: Option<TrackInfo>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub reason: String,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct PersistentState {
    pub server_shutdown_time: GoTime,
    #[serde(deserialize_with = "null_default")]
    pub rooms: Vec<PersistentRoom>,
    #[serde(deserialize_with = "null_default")]
    pub sessions: Vec<PersistentSession>,
}

#[derive(Clone, Debug)]
pub struct DirtyRoomSnapshot {
    pub code: String,
    pub incarnation: u64,
    pub generation: u64,
    pub record: PersistentRoomRecord,
}
#[derive(Clone, Debug, Default)]
pub struct RoomPersistenceDelta {
    pub changed: Vec<DirtyRoomSnapshot>,
    pub removed: Vec<RoomTombstone>,
    pub flushed_at_ms: i64,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoomTombstone {
    pub code: String,
    pub incarnation: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn immutable_equal_queues_share_storage_and_keep_order() {
        let track = |id: &str| {
            TrackRecord::new(TrackInfo {
                id: id.into(),
                title: "same title".into(),
                ..Default::default()
            })
            .unwrap()
        };
        let first = QueueRecord::new(vec![track("a"), track("b")]);
        let second = QueueRecord::new(vec![track("a"), track("b")]);
        let reversed = QueueRecord::new(vec![track("b"), track("a")]);
        assert!(Arc::ptr_eq(&first, &second));
        assert!(!Arc::ptr_eq(&first, &reversed));
        assert!(first[0].info.get().is_none());
        assert_eq!(first[0].id(), "a");
        assert!(first[0].info.get().is_none());
        assert!(first.repeated[1].get().is_none());
        assert!(first.repeated[2].get().is_none());
        assert_eq!(first[0].info().title, "same title");
    }

    #[test]
    fn cached_track_and_all_queue_field_tags_match_prost() {
        let t = TrackRecord::new(TrackInfo {
            id: "a".into(),
            title: " A ".into(),
            duration: -1,
            ..TrackInfo::default()
        })
        .unwrap();
        assert_eq!(t.title, "A");
        assert_eq!(t.duration, 0);
        assert_eq!(t.wire_cost(), 34);
        assert_eq!(
            pb::TrackInfo::decode(t.encoded().clone()).unwrap(),
            pb::TrackInfo::from(t.info())
        );
        let queue = QueueRecord::new(vec![t.clone(), t.clone()]);
        assert_eq!(queue.wire_size(), 68);
        assert_eq!(
            pb::PlaybackActionPayload::decode(queue.repeated_wire_bytes(6).clone())
                .unwrap()
                .queue
                .len(),
            2
        );
        assert_eq!(
            pb::SyncStatePayload::decode(queue.repeated_wire_bytes(5).clone())
                .unwrap()
                .queue
                .len(),
            2
        );
        assert_eq!(
            pb::RoomState::decode(queue.repeated_wire_bytes(9).clone())
                .unwrap()
                .queue
                .len(),
            2
        );
        assert!(Arc::ptr_eq(&queue.with_rick(), &queue.with_rick()));
        assert!(Arc::ptr_eq(&queue[0], &t));
    }

    #[test]
    fn features_preserve_first_client_order() {
        let input = ["update_track", "bogus", "request_id", "update_track"].map(str::to_owned);
        let (flags, names) = negotiate_features(&input);
        assert_eq!(names, ["update_track", "request_id"]);
        assert!(flags.contains(FeatureFlags::REQUEST_ID));
        assert!(flags.supports("update_track"));
        assert!(!flags.supports("bogus"));
        assert_eq!(flags.bits(), 513);
    }

    #[test]
    fn hash_updates_and_snapshots_share_immutable_tracks() {
        let mut s = RoomState::default();
        assert_eq!(s.state_hash(), 0x32d70693);
        let t = TrackRecord::new(TrackInfo {
            id: "current".into(),
            ..TrackInfo::default()
        })
        .unwrap();
        s.set_current_track(Some(t.clone()));
        s.set_queue(QueueRecord::new(vec![
            TrackRecord::new(TrackInfo {
                id: "q".into(),
                ..TrackInfo::default()
            })
            .unwrap(),
        ]));
        assert_eq!(s.state_hash(), 0xb7ec4201);
        s.is_playing = true;
        s.position = 10;
        s.last_update = 100;
        let snapshot = s.live_snapshot(200);
        assert_eq!(snapshot.position, 110);
        assert_eq!(s.position, 10);
        assert!(Arc::ptr_eq(snapshot.current_track().unwrap(), &t));
        assert!(Arc::ptr_eq(snapshot.queue(), s.queue()));
    }

    #[test]
    fn legacy_session_keys_and_nanosecond_times_round_trip() {
        let json = r#"{"UserID":"u","Username":"x","RoomCode":"r","IsHost":true,"DisconnectAt":"2026-12-06T01:02:03.123456789Z"}"#;
        let session: Session = serde_json::from_str(json).unwrap();
        let result = serde_json::to_value(session).unwrap();
        assert_eq!(result["UserID"], "u");
        assert_eq!(result["DisconnectAt"], "2026-12-06T01:02:03.123456789Z");
        assert!(result.get("claimed").is_none());
        assert_eq!(
            serde_json::to_string(&GoTime::default()).unwrap(),
            "\"0001-01-01T00:00:00Z\""
        );
        let record: PersistentRoomRecord = serde_json::from_str(r#"{"room":{"disconnected_users":{"u":null},"pending_suggestions":null,"state":{"queue":null,"users":null}},"sessions":null}"#).unwrap();
        assert!(record.room.disconnected_users["u"].is_none());
        assert!(record.sessions.is_empty());
    }
}
