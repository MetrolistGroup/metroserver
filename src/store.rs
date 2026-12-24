use crate::{
    config::{MAX_TRACKED_USER_AGENTS, MAX_USER_AGENT_LENGTH},
    validation::sanitize_string,
};
use parking_lot::Mutex;
use redb::{
    Database, Durability, ReadableDatabase, ReadableTable, TableDefinition,
    backends::{FileBackend, InMemoryBackend},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    fs::{OpenOptions, Permissions},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::Path,
};

const META: TableDefinition<&str, u64> = TableDefinition::new("meta");
const ROOMS: TableDefinition<&str, &[u8]> = TableDefinition::new("rooms");
const ROOM_QUEUES: TableDefinition<&str, &[u8]> = TableDefinition::new("room_queues");
const USER_AGENTS: TableDefinition<&str, u64> = TableDefinition::new("user_agents");
const SCHEMA_VERSION: u64 = 1;
const CACHE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreError(pub String);
impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for StoreError {}
impl From<redb::Error> for StoreError {
    fn from(error: redb::Error) -> Self {
        Self(error.to_string())
    }
}

#[derive(Default)]
struct UserAgents {
    counts: BTreeMap<String, u64>,
    /// Keys whose counts are newer than the database.
    changed: BTreeSet<String>,
}

pub struct SavedRoom {
    pub metadata: Vec<u8>,
    /// `None` keeps the stored queue.
    pub queue: Option<Vec<u8>>,
}
pub struct Changes {
    pub rooms: Vec<(String, SavedRoom)>,
    pub removed: Vec<String>,
    pub flushed_at_ms: i64,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Saved {
    /// Code, metadata and queue of every room.
    pub rooms: Vec<(String, Vec<u8>, Vec<u8>)>,
    pub flushed_at_ms: Option<i64>,
}

/// The redb database. Loading and saving block on disk; everything else stays in memory.
pub struct Store {
    db: Database,
    user_agents: Mutex<UserAgents>,
}
impl Store {
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        let fail = |e: &dyn fmt::Display| StoreError(format!("open {}: {e}", path.display()));
        // Session tokens let their holder take over a seat, so only the server may read the file.
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(path)
            .map_err(|e| fail(&e))?;
        file.set_permissions(Permissions::from_mode(0o600))
            .map_err(|e| fail(&e))?;
        let db = redb::Builder::new()
            .set_cache_size(CACHE_BYTES)
            .create_with_backend(FileBackend::new(file))
            .map_err(|e| fail(&e))?;
        Self::new(db)
    }
    pub fn open_in_memory() -> Result<Self, StoreError> {
        Self::new(
            redb::Builder::new()
                .set_cache_size(CACHE_BYTES)
                .create_with_backend(InMemoryBackend::new())
                .map_err(redb::Error::from)?,
        )
    }
    fn new(db: Database) -> Result<Self, StoreError> {
        let version = schema_version(&db)?;
        if version != SCHEMA_VERSION {
            return Err(StoreError(format!(
                "unsupported database schema version {version}"
            )));
        }
        let counts = read_user_agents(&db)?;
        Ok(Self {
            db,
            user_agents: Mutex::new(UserAgents {
                counts,
                changed: BTreeSet::new(),
            }),
        })
    }

    pub fn load(&self) -> Result<Saved, StoreError> {
        Ok(self.read_rooms()?)
    }
    fn read_rooms(&self) -> Result<Saved, redb::Error> {
        let tx = self.db.begin_read()?;
        let queues = tx.open_table(ROOM_QUEUES)?;
        let mut rooms = Vec::new();
        for entry in tx.open_table(ROOMS)?.iter()? {
            let (code, metadata) = entry?;
            let queue = queues
                .get(code.value())?
                .map_or_else(Vec::new, |queue| queue.value().to_vec());
            rooms.push((code.value().to_owned(), metadata.value().to_vec(), queue));
        }
        let flushed_at_ms = tx
            .open_table(META)?
            .get("flushed_at_ms")?
            .map(|at| at.value() as i64);
        Ok(Saved {
            rooms,
            flushed_at_ms,
        })
    }

    /// Saves rooms and new connection counts in one transaction.
    pub fn save(&self, changes: &Changes) -> Result<(), StoreError> {
        let (agents, counts) = {
            let mut agents = self.user_agents.lock();
            let changed = std::mem::take(&mut agents.changed);
            let counts = changed
                .iter()
                .map(|ua| agents.counts[ua])
                .collect::<Vec<_>>();
            (changed, counts)
        };
        let result = self.write(changes, agents.iter().zip(counts));
        if result.is_err() {
            self.user_agents.lock().changed.extend(agents);
        }
        Ok(result?)
    }
    fn write<'a>(
        &self,
        changes: &Changes,
        agents: impl Iterator<Item = (&'a String, u64)>,
    ) -> Result<(), redb::Error> {
        let mut tx = self.db.begin_write()?;
        tx.set_durability(Durability::Immediate)?;
        {
            let mut table = tx.open_table(USER_AGENTS)?;
            for (ua, count) in agents {
                table.insert(ua.as_str(), count)?;
            }
            let mut rooms = tx.open_table(ROOMS)?;
            let mut queues = tx.open_table(ROOM_QUEUES)?;
            for (code, room) in &changes.rooms {
                rooms.insert(code.as_str(), room.metadata.as_slice())?;
                if let Some(queue) = &room.queue {
                    queues.insert(code.as_str(), queue.as_slice())?;
                }
            }
            for code in &changes.removed {
                rooms.remove(code.as_str())?;
                queues.remove(code.as_str())?;
            }
            tx.open_table(META)?
                .insert("flushed_at_ms", changes.flushed_at_ms as u64)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Counts a connection in memory. The next save writes it.
    pub fn record_user_agent(&self, raw: &str) {
        let ua = sanitize_string(raw, MAX_USER_AGENT_LENGTH);
        if ua.is_empty() {
            return;
        }
        let mut agents = self.user_agents.lock();
        if agents.counts.len() >= MAX_TRACKED_USER_AGENTS && !agents.counts.contains_key(&ua) {
            return;
        }
        *agents.counts.entry(ua.clone()).or_default() += 1;
        agents.changed.insert(ua);
    }
    pub fn user_agent_counts(&self) -> BTreeMap<String, u64> {
        self.user_agents.lock().counts.clone()
    }
    pub(crate) fn has_new_user_agents(&self) -> bool {
        !self.user_agents.lock().changed.is_empty()
    }
}

/// Creates missing tables and returns the version of the database.
fn schema_version(db: &Database) -> Result<u64, redb::Error> {
    let tx = db.begin_write()?;
    let version = {
        let mut meta = tx.open_table(META)?;
        let version = meta.get("schema_version")?.map(|v| v.value());
        if version.is_none() {
            meta.insert("schema_version", SCHEMA_VERSION)?;
        }
        // The first release refuses a database whose stored count is lower than its key count.
        meta.remove("ua_distinct_count")?;
        tx.open_table(ROOMS)?;
        tx.open_table(ROOM_QUEUES)?;
        tx.open_table(USER_AGENTS)?;
        version.unwrap_or(SCHEMA_VERSION)
    };
    if version == SCHEMA_VERSION {
        tx.commit()?;
    }
    Ok(version)
}
fn read_user_agents(db: &Database) -> Result<BTreeMap<String, u64>, redb::Error> {
    let mut counts = BTreeMap::new();
    for entry in db.begin_read()?.open_table(USER_AGENTS)?.iter()? {
        let (ua, count) = entry?;
        counts.insert(ua.value().to_owned(), count.value());
    }
    Ok(counts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_save_keeps_counts_for_the_next_one_and_writes_no_rooms() {
        let store = Store::open_in_memory().unwrap();
        let wrong_type = TableDefinition::<&str, &str>::new("user_agents");
        let tx = store.db.begin_write().unwrap();
        tx.delete_table(USER_AGENTS).unwrap();
        tx.open_table(wrong_type).unwrap();
        tx.commit().unwrap();
        store.record_user_agent("Browser");
        store.record_user_agent("Browser");
        let changes = Changes {
            rooms: vec![(
                "A".into(),
                SavedRoom {
                    metadata: vec![1],
                    queue: Some(vec![2]),
                },
            )],
            removed: Vec::new(),
            flushed_at_ms: 456,
        };
        assert!(store.save(&changes).is_err());
        assert!(store.has_new_user_agents());
        assert!(store.load().unwrap().rooms.is_empty());
        let tx = store.db.begin_write().unwrap();
        tx.delete_table(wrong_type).unwrap();
        tx.open_table(USER_AGENTS).unwrap();
        tx.commit().unwrap();
        store.save(&changes).unwrap();
        assert!(!store.has_new_user_agents());
        assert_eq!(read_user_agents(&store.db).unwrap()["Browser"], 2);
        assert_eq!(
            store.load().unwrap(),
            Saved {
                rooms: vec![("A".into(), vec![1], vec![2])],
                flushed_at_ms: Some(456),
            }
        );
    }
}
