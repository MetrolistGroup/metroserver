use crate::{
    config::{MAX_STATE_FILE_SIZE, MAX_TRACKED_USER_AGENTS, MAX_USER_AGENT_LENGTH},
    model::{PersistentRoomRecord, PersistentState},
    store::{LoadedState, Store, StoreError},
    validation::sanitize_string,
};
use serde::{
    Deserialize, Serialize,
    de::{DeserializeSeed, MapAccess, SeqAccess, Visitor},
};
use serde_json::Value;
use std::{collections::BTreeMap, fmt, fs::File, io::Read, path::Path};

pub fn parse_legacy_state(bytes: &[u8]) -> Result<PersistentState, StoreError> {
    let parse = || {
        let mut decoder = serde_json::Deserializer::from_slice(bytes);
        let value = LegacyJson {
            preserve_keys: false,
        }
        .deserialize(&mut decoder)?;
        decoder.end()?;
        if !value.is_null() && !value.is_object() {
            return Err(serde::de::Error::custom(
                "legacy state must be a JSON object or null",
            ));
        }
        serde_json::from_value::<Option<PersistentState>>(value).map(Option::unwrap_or_default)
    };
    parse().map_err(|e| StoreError(format!("unmarshal legacy state: {e}")))
}

fn legacy_key(key: &str) -> Option<&'static str> {
    const FIELDS: &[&str] = &[
        "server_shutdown_time",
        "rooms",
        "sessions",
        "room",
        "code",
        "host_id",
        "owner_id",
        "track_revision",
        "state",
        "disconnected_users",
        "pending_suggestions",
        "host_disconnected_at",
        "pending_notices",
        "token",
        "user_id",
        "username",
        "room_code",
        "is_host",
        "disconnect_at",
        "UserID",
        "RoomCode",
        "IsHost",
        "DisconnectAt",
        "users",
        "current_track",
        "is_playing",
        "position",
        "last_update",
        "volume",
        "queue",
        "revision",
        "queue_title",
        "is_connected",
        "id",
        "title",
        "artist",
        "album",
        "duration",
        "thumbnail",
        "suggested_by",
        "from_user_id",
        "from_username",
        "track",
        "type",
        "suggestion_id",
        "reason",
    ];
    let folded: String = key
        .chars()
        .map(|c| match c {
            'K' => 'k',
            'ſ' => 's',
            c => c.to_ascii_lowercase(),
        })
        .collect();
    FIELDS
        .iter()
        .copied()
        .find(|field| field.eq_ignore_ascii_case(&folded))
}

// Normalize struct fields while retaining exact user IDs in map keys and input order for duplicates.
struct LegacyJson {
    preserve_keys: bool,
}
impl<'de> DeserializeSeed<'de> for LegacyJson {
    type Value = Value;
    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}
impl<'de> Visitor<'de> for LegacyJson {
    type Value = Value;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("legacy JSON state")
    }
    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Value, M::Error> {
        let mut object = serde_json::Map::new();
        while let Some(key) = map.next_key::<String>()? {
            let key = if self.preserve_keys {
                key
            } else {
                legacy_key(&key).map_or(key.clone(), str::to_owned)
            };
            let value = map.next_value_seed(LegacyJson {
                preserve_keys: !self.preserve_keys
                    && matches!(key.as_str(), "disconnected_users" | "pending_notices"),
            })?;
            // Go ignores null for scalar struct fields, including a later duplicate value.
            if !self.preserve_keys
                && value.is_null()
                && legacy_key(&key).is_some()
                && !matches!(
                    key.as_str(),
                    "rooms"
                        | "sessions"
                        | "room"
                        | "state"
                        | "disconnected_users"
                        | "pending_suggestions"
                        | "host_disconnected_at"
                        | "pending_notices"
                        | "users"
                        | "current_track"
                        | "queue"
                        | "track"
                )
            {
                continue;
            }
            object.insert(key, value);
        }
        Ok(Value::Object(object))
    }
    fn visit_seq<S: SeqAccess<'de>>(self, mut sequence: S) -> Result<Value, S::Error> {
        let mut values = Vec::new();
        while let Some(value) = sequence.next_element_seed(LegacyJson {
            preserve_keys: false,
        })? {
            values.push(value);
        }
        Ok(Value::Array(values))
    }
    fn visit_unit<E: serde::de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<Value, E> {
        Ok(Value::Bool(value))
    }
    fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Value, E> {
        Ok(Value::from(value))
    }
    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Value, E> {
        Ok(Value::from(value))
    }
    fn visit_f64<E: serde::de::Error>(self, value: f64) -> Result<Value, E> {
        serde_json::Number::from_f64(value)
            .map(Value::Number)
            .ok_or_else(|| E::custom("invalid JSON number"))
    }
    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Value, E> {
        Ok(Value::String(value.to_owned()))
    }
    fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Value, E> {
        Ok(Value::String(value))
    }
}

pub(crate) fn read_legacy_bytes(path: &Path) -> Result<Option<Vec<u8>>, StoreError> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(StoreError(format!("read legacy state file: {e}"))),
    };
    let too_large = || {
        StoreError(format!(
            "legacy state file exceeds {MAX_STATE_FILE_SIZE} bytes"
        ))
    };
    if file
        .metadata()
        .map_err(|e| StoreError(e.to_string()))?
        .len()
        > MAX_STATE_FILE_SIZE as u64
    {
        return Err(too_large());
    }
    let mut bytes = Vec::new();
    file.take(MAX_STATE_FILE_SIZE as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| StoreError(format!("read legacy state file: {e}")))?;
    if bytes.len() > MAX_STATE_FILE_SIZE {
        return Err(too_large());
    }
    Ok(Some(bytes))
}

pub fn read_legacy_state_file(path: &Path) -> Result<Option<PersistentState>, StoreError> {
    read_legacy_bytes(path)?
        .map(|bytes| parse_legacy_state(&bytes))
        .transpose()
}

pub fn legacy_state_to_records(state: PersistentState) -> Result<LoadedState, StoreError> {
    let mut sessions = BTreeMap::<_, Vec<_>>::new();
    for session in state.sessions {
        sessions
            .entry(session.room_code.clone())
            .or_default()
            .push(session);
    }
    let mut loaded = LoadedState {
        flushed_at_ms: if state.server_shutdown_time.is_zero() {
            0
        } else {
            state.server_shutdown_time.unix_ms()
        },
        ..LoadedState::default()
    };
    for room in state.rooms {
        let code = room.code.clone();
        let record = PersistentRoomRecord {
            room,
            sessions: sessions.get(&code).cloned().unwrap_or_default(),
        };
        loaded.rooms.insert(
            code,
            serde_json::to_vec(&record).map_err(|e| StoreError(e.to_string()))?,
        );
    }
    Ok(loaded)
}

/// Version 1 stores room JSON as strings to preserve the exported bytes exactly.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BboltMigrationBundle {
    pub version: u64,
    pub flushed_at_ms: i64,
    pub rooms: BTreeMap<String, String>,
    pub user_agents: BTreeMap<String, u64>,
    pub ua_distinct_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub legacy_state: Option<String>,
}

pub fn import_bbolt_bundle(store: &Store, bundle_bytes: &[u8]) -> Result<(), StoreError> {
    let bundle: BboltMigrationBundle = serde_json::from_slice(bundle_bytes)
        .map_err(|e| StoreError(format!("unmarshal bbolt migration bundle: {e}")))?;
    if bundle.version != 1 {
        return Err(StoreError(format!(
            "unsupported bbolt migration bundle version {}",
            bundle.version
        )));
    }
    if bundle.ua_distinct_count < bundle.user_agents.len() as u64
        || bundle.ua_distinct_count > MAX_TRACKED_USER_AGENTS as u64
    {
        return Err(StoreError(
            "invalid migration User-Agent distinct count".into(),
        ));
    }
    for ua in bundle.user_agents.keys() {
        if ua.is_empty() || sanitize_string(ua, MAX_USER_AGENT_LENGTH) != *ua {
            return Err(StoreError("invalid migration User-Agent key".into()));
        }
    }
    for (code, bytes) in &bundle.rooms {
        let record: PersistentRoomRecord = serde_json::from_str(bytes)
            .map_err(|e| StoreError(format!("unmarshal migration room {code}: {e}")))?;
        if record.room.code != *code {
            return Err(StoreError(format!(
                "migration room {code} has a different room code"
            )));
        }
    }
    if let Some(json) = &bundle.legacy_state {
        parse_legacy_state(json.as_bytes())?;
    }
    store.import_bundle(bundle)
}
