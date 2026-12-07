use crate::{model::*, store::StoreError, wire::pb};
use prost::Message;
use time::{OffsetDateTime, UtcOffset};

#[derive(Clone, PartialEq, Message)]
struct Stamp {
    #[prost(sint64, tag = "1")]
    seconds: i64,
    #[prost(uint32, tag = "2")]
    nanos: u32,
    #[prost(sint32, tag = "3")]
    offset: i32,
}
impl From<GoTime> for Stamp {
    fn from(t: GoTime) -> Self {
        Self {
            seconds: t.0.unix_timestamp(),
            nanos: t.0.nanosecond(),
            offset: t.0.offset().whole_seconds(),
        }
    }
}
impl Stamp {
    fn restore(self) -> Result<GoTime, StoreError> {
        let t = OffsetDateTime::from_unix_timestamp(self.seconds)
            .and_then(|t| t.replace_nanosecond(self.nanos))
            .map_err(|e| StoreError(e.to_string()))?;
        let offset =
            UtcOffset::from_whole_seconds(self.offset).map_err(|e| StoreError(e.to_string()))?;
        let t = t
            .checked_to_offset(offset)
            .ok_or_else(|| StoreError("persisted time is out of range".into()))?;
        Ok(GoTime(t))
    }
}
fn stamp(t: GoTime) -> Option<Stamp> {
    (!t.is_zero()).then(|| t.into())
}
fn restore(t: Option<Stamp>) -> Result<GoTime, StoreError> {
    t.map(Stamp::restore)
        .transpose()
        .map(Option::unwrap_or_default)
}

#[derive(Clone, PartialEq, Message)]
struct SavedSession {
    #[prost(string, tag = "1")]
    token: String,
    #[prost(string, tag = "2")]
    user_id: String,
    #[prost(string, tag = "3")]
    username: String,
    #[prost(string, tag = "4")]
    room_code: String,
    #[prost(bool, tag = "5")]
    is_host: bool,
    #[prost(message, optional, tag = "6")]
    disconnect_at: Option<Stamp>,
}
impl From<PersistentSession> for SavedSession {
    fn from(s: PersistentSession) -> Self {
        Self {
            token: s.token,
            user_id: s.user_id,
            username: s.username,
            room_code: s.room_code,
            is_host: s.is_host,
            disconnect_at: stamp(s.disconnect_at),
        }
    }
}
impl SavedSession {
    fn restore(self) -> Result<PersistentSession, StoreError> {
        Ok(PersistentSession {
            token: self.token,
            user_id: self.user_id,
            username: self.username,
            room_code: self.room_code,
            is_host: self.is_host,
            disconnect_at: restore(self.disconnect_at)?,
        })
    }
}
#[derive(Clone, PartialEq, Message)]
struct Disconnected {
    #[prost(string, tag = "1")]
    id: String,
    #[prost(message, optional, tag = "2")]
    session: Option<SavedSession>,
}
#[derive(Clone, PartialEq, Message)]
struct State {
    #[prost(string, tag = "1")]
    room_code: String,
    #[prost(string, tag = "2")]
    host_id: String,
    #[prost(message, repeated, tag = "3")]
    users: Vec<pb::UserInfo>,
    #[prost(message, optional, tag = "4")]
    current_track: Option<pb::TrackInfo>,
    #[prost(bool, tag = "5")]
    is_playing: bool,
    #[prost(int64, tag = "6")]
    position: i64,
    #[prost(int64, tag = "7")]
    last_update: i64,
    #[prost(double, optional, tag = "8")]
    volume: Option<f64>,
    #[prost(uint64, tag = "9")]
    revision: u64,
    #[prost(string, tag = "10")]
    queue_title: String,
}
impl From<PersistentRoomState> for State {
    fn from(s: PersistentRoomState) -> Self {
        Self {
            room_code: s.room_code,
            host_id: s.host_id,
            users: s.users.iter().map(Into::into).collect(),
            current_track: s.current_track.as_ref().map(Into::into),
            is_playing: s.is_playing,
            position: s.position,
            last_update: s.last_update,
            volume: Some(s.volume),
            revision: s.revision,
            queue_title: s.queue_title,
        }
    }
}
impl From<State> for PersistentRoomState {
    fn from(s: State) -> Self {
        Self {
            room_code: s.room_code,
            host_id: s.host_id,
            users: s
                .users
                .into_iter()
                .map(|u| UserInfo {
                    user_id: u.user_id,
                    username: u.username,
                    is_host: u.is_host,
                    is_connected: u.is_connected,
                })
                .collect(),
            current_track: s.current_track.map(Into::into),
            is_playing: s.is_playing,
            position: s.position,
            last_update: s.last_update,
            volume: s.volume.unwrap_or_default(),
            revision: s.revision,
            queue_title: s.queue_title,
            queue: Vec::new(),
        }
    }
}
#[derive(Clone, PartialEq, Message)]
struct Metadata {
    #[prost(string, tag = "1")]
    code: String,
    #[prost(string, tag = "2")]
    host_id: String,
    #[prost(string, tag = "3")]
    owner_id: String,
    #[prost(uint64, tag = "4")]
    track_revision: u64,
    #[prost(message, optional, tag = "5")]
    state: Option<State>,
    #[prost(message, repeated, tag = "6")]
    disconnected: Vec<Disconnected>,
    #[prost(bytes = "vec", tag = "7")]
    suggestions: Vec<u8>,
    #[prost(message, optional, tag = "8")]
    host_disconnected_at: Option<Stamp>,
    #[prost(bytes = "vec", tag = "9")]
    notices: Vec<u8>,
    #[prost(message, repeated, tag = "10")]
    sessions: Vec<SavedSession>,
}

pub(crate) fn encode(record: PersistentRoomRecord) -> Result<Vec<u8>, StoreError> {
    let room = record.room;
    let disconnected = room
        .disconnected_users
        .into_iter()
        .map(|(id, session)| Disconnected {
            id,
            session: session.map(|s| SavedSession {
                token: String::new(),
                user_id: s.user_id,
                username: s.username,
                room_code: s.room_code,
                is_host: s.is_host,
                disconnect_at: stamp(s.disconnect_at),
            }),
        })
        .collect();
    let suggestions = if room.pending_suggestions.is_empty() {
        Vec::new()
    } else {
        serde_json::to_vec(&room.pending_suggestions).map_err(|e| StoreError(e.to_string()))?
    };
    let notices = if room.pending_notices.is_empty() {
        Vec::new()
    } else {
        serde_json::to_vec(&room.pending_notices).map_err(|e| StoreError(e.to_string()))?
    };
    let metadata = Metadata {
        code: room.code,
        host_id: room.host_id,
        owner_id: room.owner_id,
        track_revision: room.track_revision,
        state: room.state.map(Into::into),
        disconnected,
        suggestions,
        host_disconnected_at: room.host_disconnected_at.map(Into::into),
        notices,
        sessions: record.sessions.into_iter().map(Into::into).collect(),
    };
    let mut out = Vec::with_capacity(metadata.encoded_len() + 2);
    out.extend_from_slice(&[0xff, 1]);
    metadata
        .encode(&mut out)
        .expect("Vec has growable capacity");
    Ok(out)
}

pub(crate) fn decode(bytes: &[u8]) -> Result<PersistentRoomRecord, StoreError> {
    let m = Metadata::decode(bytes).map_err(|e| StoreError(e.to_string()))?;
    let disconnected_users = m
        .disconnected
        .into_iter()
        .map(|d| {
            let session = d
                .session
                .map(|s| {
                    s.restore().map(|s| Session {
                        user_id: s.user_id,
                        username: s.username,
                        room_code: s.room_code,
                        is_host: s.is_host,
                        disconnect_at: s.disconnect_at,
                        claimed: false,
                    })
                })
                .transpose()?;
            Ok((d.id, session))
        })
        .collect::<Result<_, StoreError>>()?;
    Ok(PersistentRoomRecord {
        room: PersistentRoom {
            code: m.code,
            host_id: m.host_id,
            owner_id: m.owner_id,
            track_revision: m.track_revision,
            state: m.state.map(Into::into),
            disconnected_users,
            pending_suggestions: if m.suggestions.is_empty() {
                Vec::new()
            } else {
                serde_json::from_slice(&m.suggestions).map_err(|e| StoreError(e.to_string()))?
            },
            host_disconnected_at: m.host_disconnected_at.map(Stamp::restore).transpose()?,
            pending_notices: if m.notices.is_empty() {
                Default::default()
            } else {
                serde_json::from_slice(&m.notices).map_err(|e| StoreError(e.to_string()))?
            },
        },
        sessions: m
            .sessions
            .into_iter()
            .map(SavedSession::restore)
            .collect::<Result<_, _>>()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_preserves_optional_fields_times_and_double_precision() {
        let mut record = PersistentRoomRecord::default();
        record.room.state = Some(PersistentRoomState {
            volume: 0.123456789012345,
            current_track: Some(TrackInfo {
                id: "raw\u{7f}".into(),
                duration: -1,
                ..Default::default()
            }),
            ..Default::default()
        });
        record.room.disconnected_users.insert("none".into(), None);
        let at = GoTime(
            OffsetDateTime::from_unix_timestamp(-2)
                .unwrap()
                .replace_nanosecond(123456789)
                .unwrap()
                .to_offset(UtcOffset::from_hms(2, 30, 0).unwrap()),
        );
        record.room.disconnected_users.insert(
            "some".into(),
            Some(Session {
                disconnect_at: at,
                ..Default::default()
            }),
        );
        record.room.host_disconnected_at = Some(GoTime::default());
        record.sessions.push(PersistentSession {
            disconnect_at: at,
            ..Default::default()
        });
        record.sessions.push(PersistentSession::default());
        record.room.pending_suggestions.push(PersistentSuggestion {
            id: "s".into(),
            ..Default::default()
        });
        record.room.pending_notices.insert(
            "u".into(),
            vec![PersistentNotice {
                msg_type: "rejected".into(),
                ..Default::default()
            }],
        );
        let mut negative_zero = PersistentRoomRecord::default();
        negative_zero.room.state = Some(PersistentRoomState {
            volume: -0.0,
            ..Default::default()
        });
        let encoded = encode(negative_zero).unwrap();
        assert_eq!(
            decode(&encoded[2..])
                .unwrap()
                .room
                .state
                .unwrap()
                .volume
                .to_bits(),
            (-0.0f64).to_bits()
        );
        let before = serde_json::to_value(&record).unwrap();
        let encoded = encode(record).unwrap();
        let after = serde_json::to_value(decode(&encoded[2..]).unwrap()).unwrap();
        assert_eq!(before, after);
    }
}
