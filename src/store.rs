use crate::{
    config::{MAX_TRACKED_USER_AGENTS, MAX_USER_AGENT_LENGTH},
    validation::sanitize_string,
};
use parking_lot::Mutex;
use std::{collections::BTreeMap, fmt, path::Path};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreError(pub String);
impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for StoreError {}

#[derive(Clone, Debug, Default)]
pub struct LoadedState {
    pub rooms: BTreeMap<String, Vec<u8>>,
    pub flushed_at_ms: i64,
    pub legacy_state: Option<Vec<u8>>,
}
#[derive(Default)]
struct MemoryState {
    loaded: LoadedState,
    user_agents: BTreeMap<String, u64>,
    closed: bool,
}

// shortcut: memory backend only, Stage 2B-1 replaces this with the redb worker.
#[derive(Default)]
pub struct Store {
    state: Mutex<MemoryState>,
}
impl Store {
    pub fn open(_path: &Path) -> Result<Self, StoreError> {
        Err(StoreError(
            "disk persistence is not implemented yet; use open_in_memory for foundation tests"
                .into(),
        ))
    }
    pub fn open_in_memory() -> Self {
        Self::default()
    }
    fn with_state<T>(&self, f: impl FnOnce(&mut MemoryState) -> T) -> Result<T, StoreError> {
        let mut state = self.state.lock();
        if state.closed {
            return Err(StoreError("database is closed".into()));
        }
        Ok(f(&mut state))
    }
    pub fn load_state(&self) -> Result<LoadedState, StoreError> {
        self.with_state(|s| s.loaded.clone())
    }
    pub fn flush_rooms(
        &self,
        changed: Vec<(String, Vec<u8>)>,
        removed: Vec<String>,
        flushed_at_ms: i64,
    ) -> Result<(), StoreError> {
        self.with_state(|s| {
            s.loaded.rooms.extend(changed);
            for code in removed {
                s.loaded.rooms.remove(&code);
            }
            s.loaded.flushed_at_ms = flushed_at_ms;
        })
    }
    pub fn consume_legacy_state(&self) -> Result<(), StoreError> {
        self.with_state(|s| s.loaded.legacy_state = None)
    }
    pub fn record_user_agent(&self, raw_ua: &str) -> Result<(), StoreError> {
        let ua = sanitize_string(raw_ua, MAX_USER_AGENT_LENGTH);
        self.with_state(|s| {
            if ua.is_empty() {
                return;
            }
            if let Some(count) = s.user_agents.get_mut(&ua) {
                *count = count.saturating_add(1);
            } else if s.user_agents.len() < MAX_TRACKED_USER_AGENTS {
                s.user_agents.insert(ua, 1);
            }
        })
    }
    pub async fn record_user_agent_async(&self, raw_ua: &str) -> Result<(), StoreError> {
        self.record_user_agent(raw_ua)
    }
    pub fn user_agent_counts(&self) -> Result<BTreeMap<String, u64>, StoreError> {
        self.with_state(|s| s.user_agents.clone())
    }
    pub fn flush_user_agents(&self) -> Result<(), StoreError> {
        self.with_state(|_| ())
    }
    pub fn close(&self) -> Result<(), StoreError> {
        self.state.lock().closed = true;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_contract_keeps_current_records_and_applies_deltas() {
        let store = Store::open_in_memory();
        store
            .flush_rooms(
                vec![
                    ("A".into(), b"first".to_vec()),
                    ("B".into(), b"other".to_vec()),
                ],
                vec![],
                123,
            )
            .unwrap();
        let first = store.load_state().unwrap();
        assert_eq!(first.rooms.len(), 2);
        assert_eq!(store.load_state().unwrap().rooms, first.rooms);
        store
            .flush_rooms(
                vec![("A".into(), b"second".to_vec())],
                vec!["B".into()],
                456,
            )
            .unwrap();
        let loaded = store.load_state().unwrap();
        assert_eq!(loaded.flushed_at_ms, 456);
        assert_eq!(loaded.rooms.len(), 1);
        assert_eq!(loaded.rooms["A"], b"second");
        assert!(Store::open(Path::new("unused.db")).is_err());
        store.close().unwrap();
        store.close().unwrap();
        assert!(store.load_state().is_err());
    }

    #[tokio::test]
    async fn ua_contract_sanitizes_counts_and_saturates() {
        let store = Store::open_in_memory();
        store.record_user_agent_async(" Browser\0 ").await.unwrap();
        store.record_user_agent("Browser").unwrap();
        store.record_user_agent("browser").unwrap();
        store.record_user_agent("\0 ").unwrap();
        let counts = store.user_agent_counts().unwrap();
        assert_eq!(counts["Browser"], 2);
        assert_eq!(counts["browser"], 1);
        assert_eq!(counts.len(), 2);
        store
            .state
            .lock()
            .user_agents
            .insert("Browser".into(), u64::MAX);
        store.record_user_agent("Browser").unwrap();
        assert_eq!(store.user_agent_counts().unwrap()["Browser"], u64::MAX);
    }
}
