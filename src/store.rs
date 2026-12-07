use crate::{
    config::{MAX_TRACKED_USER_AGENTS, MAX_USER_AGENT_LENGTH, STATE_FILE},
    migrate::{BboltMigrationBundle, parse_legacy_state, read_legacy_bytes},
    model::PersistentRoomRecord,
    validation::{sanitize_string, valid_user_agent_key},
    wire::pb,
};
use parking_lot::Mutex;
use prost::Message;
use redb::{
    Database, Durability, ReadableDatabase, ReadableTable, TableDefinition, backends::FileBackend,
};
use std::{
    collections::BTreeMap,
    fmt,
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::{Arc, mpsc},
    thread::{self, JoinHandle},
};
use tokio::sync::oneshot;

const META: TableDefinition<&str, u64> = TableDefinition::new("meta");
const ROOMS: TableDefinition<&str, &[u8]> = TableDefinition::new("rooms");
const ROOM_QUEUES: TableDefinition<&str, &[u8]> = TableDefinition::new("room_queues");
const USER_AGENTS: TableDefinition<&str, u64> = TableDefinition::new("user_agents");
const LEGACY: TableDefinition<&str, &[u8]> = TableDefinition::new("legacy");
const SCHEMA_VERSION: u64 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreError(pub String);
impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for StoreError {}

fn error(err: impl fmt::Display) -> StoreError {
    StoreError(err.to_string())
}

#[derive(Clone, Debug, Default)]
pub struct LoadedState {
    pub rooms: BTreeMap<String, Vec<u8>>,
    pub flushed_at_ms: i64,
    pub legacy_state: Option<Vec<u8>>,
}

enum Receipt {
    Sync(mpsc::SyncSender<Result<(), StoreError>>),
    Async(oneshot::Sender<Result<(), StoreError>>),
}
impl Receipt {
    fn send(self, result: Result<(), StoreError>) {
        match self {
            Self::Sync(tx) => {
                let _ = tx.send(result);
            }
            Self::Async(tx) => {
                let _ = tx.send(result);
            }
        }
    }
}

#[derive(Default)]
struct UserAgents {
    counts: BTreeMap<String, u64>,
    distinct: u64,
    pending: BTreeMap<String, u64>,
    receipts: Vec<Receipt>,
    wake_queued: bool,
    closed: bool,
    importing: bool,
}
impl UserAgents {
    fn check_open(&self) -> Result<(), StoreError> {
        if self.closed {
            Err(error("database is closed"))
        } else if self.importing {
            Err(error("database migration is in progress"))
        } else {
            Ok(())
        }
    }
}

type Reply<T> = mpsc::SyncSender<Result<T, StoreError>>;
type RoomChanges = (
    Vec<(String, Vec<u8>)>,
    Vec<String>,
    i64,
    Vec<(String, Vec<u8>)>,
);
enum Command {
    Load(Reply<LoadedState>),
    FlushRooms(RoomChanges, Reply<()>),
    ConsumeLegacy(Reply<()>),
    FlushUserAgents,
    Flush(Reply<()>),
    Import(BboltMigrationBundle, Reply<()>),
    Close(Reply<()>),
}

pub struct Store {
    user_agents: Arc<Mutex<UserAgents>>,
    commands: mpsc::Sender<Command>,
    worker: Mutex<Option<JoinHandle<()>>>,
}
impl Default for Store {
    fn default() -> Self {
        Self::open_in_memory()
    }
}
impl Store {
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        Self::open_with_legacy_file(path, Path::new(STATE_FILE))
    }

    /// Selects the legacy snapshot location; `open` uses the working directory.
    pub fn open_with_legacy_file(path: &Path, legacy_file: &Path) -> Result<Self, StoreError> {
        let path = path.to_path_buf();
        let legacy_file = legacy_file.to_path_buf();
        Self::start(move || Ok((open_database(&path)?, Some(legacy_file))))
    }

    pub fn open_in_memory() -> Self {
        Self::start(|| {
            let db = redb::Builder::new()
                .set_cache_size(4 * 1024 * 1024)
                .create_with_backend(redb::backends::InMemoryBackend::new())
                .map_err(error)?;
            Ok((db, None))
        })
        .expect("start in-memory database worker")
    }

    fn start(
        open: impl FnOnce() -> Result<(Database, Option<PathBuf>), StoreError> + Send + 'static,
    ) -> Result<Self, StoreError> {
        let user_agents = Arc::new(Mutex::new(UserAgents::default()));
        let shared = Arc::clone(&user_agents);
        let (commands, rx) = mpsc::channel();
        let (ready, result) = mpsc::sync_channel(1);
        let worker = thread::Builder::new()
            .name("metroserver-db".into())
            .spawn(move || {
                let initialized = open().and_then(|(db, legacy)| {
                    initialize(&db, &shared)?;
                    Ok((db, legacy))
                });
                match initialized {
                    Ok((db, legacy)) => {
                        let _ = ready.send(Ok(()));
                        run_worker(db, legacy, rx, &shared);
                    }
                    Err(err) => {
                        let _ = ready.send(Err(err));
                    }
                }
            })
            .map_err(error)?;
        match result.recv().map_err(error)? {
            Ok(()) => Ok(Self {
                user_agents,
                commands,
                worker: Mutex::new(Some(worker)),
            }),
            Err(err) => {
                let _ = worker.join();
                Err(err)
            }
        }
    }

    fn request<T>(&self, command: impl FnOnce(Reply<T>) -> Command) -> Result<T, StoreError> {
        let (tx, rx) = mpsc::sync_channel(1);
        {
            let state = self.user_agents.lock();
            state.check_open()?;
            self.commands.send(command(tx)).map_err(error)?;
        }
        rx.recv().map_err(error)?
    }

    pub fn load_state(&self) -> Result<LoadedState, StoreError> {
        self.request(Command::Load)
    }
    pub fn flush_rooms(
        &self,
        changed: Vec<(String, Vec<u8>)>,
        removed: Vec<String>,
        flushed_at_ms: i64,
    ) -> Result<(), StoreError> {
        self.request(|tx| Command::FlushRooms((changed, removed, flushed_at_ms, Vec::new()), tx))
    }
    pub(crate) fn flush_room_parts(
        &self,
        changed: Vec<(String, Vec<u8>)>,
        removed: Vec<String>,
        flushed_at_ms: i64,
        queues: Vec<(String, Vec<u8>)>,
    ) -> Result<(), StoreError> {
        self.request(|tx| Command::FlushRooms((changed, removed, flushed_at_ms, queues), tx))
    }
    pub fn consume_legacy_state(&self) -> Result<(), StoreError> {
        self.request(Command::ConsumeLegacy)
    }

    fn queue_user_agent(&self, raw_ua: &str, receipt: Receipt) -> Result<bool, StoreError> {
        let ua = sanitize_string(raw_ua, MAX_USER_AGENT_LENGTH);
        if ua.is_empty() {
            return Ok(false);
        }
        let mut state = self.user_agents.lock();
        state.check_open()?;
        if let Some(count) = state.counts.get_mut(&ua) {
            *count = count.saturating_add(1);
        } else if state.distinct < MAX_TRACKED_USER_AGENTS as u64 {
            state.counts.insert(ua.clone(), 1);
            state.distinct += 1;
        } else {
            return Ok(false);
        }
        let delta = state.pending.entry(ua).or_default();
        *delta = delta.saturating_add(1);
        state.receipts.push(receipt);
        if !state.wake_queued {
            self.commands
                .send(Command::FlushUserAgents)
                .map_err(error)?;
            state.wake_queued = true;
        }
        Ok(true)
    }

    pub fn record_user_agent(&self, raw_ua: &str) -> Result<(), StoreError> {
        let (tx, rx) = mpsc::sync_channel(1);
        if self.queue_user_agent(raw_ua, Receipt::Sync(tx))? {
            rx.recv().map_err(error)??;
        }
        Ok(())
    }
    pub async fn record_user_agent_async(&self, raw_ua: &str) -> Result<(), StoreError> {
        let (tx, rx) = oneshot::channel();
        if self.queue_user_agent(raw_ua, Receipt::Async(tx))? {
            rx.await.map_err(error)??;
        }
        Ok(())
    }
    pub fn user_agent_counts(&self) -> Result<BTreeMap<String, u64>, StoreError> {
        let state = self.user_agents.lock();
        state.check_open()?;
        Ok(state.counts.clone())
    }
    pub fn flush_user_agents(&self) -> Result<(), StoreError> {
        self.request(Command::Flush)
    }

    pub(crate) fn import_bundle(&self, bundle: BboltMigrationBundle) -> Result<(), StoreError> {
        self.request(|tx| Command::Import(bundle, tx))
    }

    pub fn close(&self) -> Result<(), StoreError> {
        // Serialize shutdown callers until the database file lock is released.
        let mut worker = self.worker.lock();
        let Some(handle) = worker.take() else {
            return Ok(());
        };
        let (tx, rx) = mpsc::sync_channel(1);
        let sent = {
            let mut state = self.user_agents.lock();
            state.closed = true;
            self.commands.send(Command::Close(tx)).map_err(error)
        };
        let result = sent
            .and_then(|()| rx.recv().map_err(error))
            .and_then(|result| result);
        handle
            .join()
            .map_err(|_| error("database worker panicked"))?;
        result
    }
}
impl Drop for Store {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

fn open_database(path: &Path) -> Result<Database, StoreError> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path).map_err(error)?;
    reject_bbolt(&mut file)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .map_err(error)?;
    }
    redb::Builder::new()
        .set_cache_size(4 * 1024 * 1024)
        .create_with_backend(FileBackend::new(file))
        .map_err(error)
}

fn reject_bbolt(file: &mut File) -> Result<(), StoreError> {
    let length = file.metadata().map_err(error)?.len();
    for page in [0, 4096, 8192, 16384, 32768, 65536] {
        for offset in [16, 20] {
            let position = page + offset;
            if position + 4 > length {
                continue;
            }
            file.seek(SeekFrom::Start(position)).map_err(error)?;
            let mut magic = [0; 4];
            file.read_exact(&mut magic).map_err(error)?;
            if u32::from_le_bytes(magic) == 0xED0CDAED {
                return Err(error(
                    "existing Go bbolt database found; export and migrate it to redb instead of opening or overwriting it",
                ));
            }
        }
    }
    Ok(())
}

fn initialize(db: &Database, shared: &Mutex<UserAgents>) -> Result<(), StoreError> {
    let tx = db.begin_write().map_err(error)?;
    let mut state = UserAgents::default();
    {
        let mut meta = tx.open_table(META).map_err(error)?;
        if let Some(version) = meta.get("schema_version").map_err(error)?
            && version.value() != SCHEMA_VERSION
        {
            return Err(error(format!(
                "unsupported database schema version {}",
                version.value()
            )));
        }
        let agents = tx.open_table(USER_AGENTS).map_err(error)?;
        for entry in agents.iter().map_err(error)? {
            let (ua, count) = entry.map_err(error)?;
            let ua = ua.value();
            if state.counts.len() >= MAX_TRACKED_USER_AGENTS
                || ua.is_empty()
                || !valid_user_agent_key(ua)
            {
                return Err(error("invalid User-Agent keys in database"));
            }
            state.counts.insert(ua.to_owned(), count.value());
        }
        state.distinct = meta
            .get("ua_distinct_count")
            .map_err(error)?
            .map_or(state.counts.len() as u64, |v| v.value());
        if state.distinct < state.counts.len() as u64
            || state.distinct > MAX_TRACKED_USER_AGENTS as u64
        {
            return Err(error("invalid User-Agent distinct count in database"));
        }
        meta.insert("schema_version", SCHEMA_VERSION)
            .map_err(error)?;
        meta.insert("ua_distinct_count", state.distinct)
            .map_err(error)?;
        tx.open_table(ROOMS).map_err(error)?;
        tx.open_table(ROOM_QUEUES).map_err(error)?;
        tx.open_table(LEGACY).map_err(error)?;
    }
    tx.commit().map_err(error)?;
    *shared.lock() = state;
    Ok(())
}

fn decode_part(bytes: &[u8]) -> Result<Vec<u8>, StoreError> {
    let envelope = pb::Envelope::decode(bytes).map_err(error)?;
    if !envelope.compressed {
        return Ok(envelope.payload.to_vec());
    }
    let mut decoded = Vec::new();
    flate2::read::MultiGzDecoder::new(envelope.payload.as_ref())
        .take(crate::config::MAX_STATE_FILE_SIZE as u64 + 1)
        .read_to_end(&mut decoded)
        .map_err(error)?;
    if decoded.len() > crate::config::MAX_STATE_FILE_SIZE {
        return Err(error("persisted room part is too large"));
    }
    Ok(decoded)
}

fn load(db: &Database, legacy_file: Option<&Path>) -> Result<LoadedState, StoreError> {
    let tx = db.begin_read().map_err(error)?;
    let mut loaded = LoadedState::default();
    let rooms = tx.open_table(ROOMS).map_err(error)?;
    for entry in rooms.iter().map_err(error)? {
        let (code, data) = entry.map_err(error)?;
        let bytes = if let Some(metadata) = data.value().strip_prefix(&[0xff, 1]) {
            let mut record = crate::persistence::decode(metadata)?;
            let queues = tx.open_table(ROOM_QUEUES).map_err(error)?;
            let queue = queues
                .get(code.value())
                .map_err(error)?
                .ok_or_else(|| error(format!("missing queue for room {}", code.value())))?;
            let queue_bytes = bytes::Bytes::from(decode_part(queue.value())?);
            let decoded = pb::SyncStatePayload::decode(queue_bytes).map_err(error)?;
            if let Some(state) = &mut record.room.state {
                state.queue = decoded.queue.into_iter().map(Into::into).collect();
            }
            serde_json::to_vec(&record).map_err(error)?
        } else {
            serde_json::from_slice::<PersistentRoomRecord>(data.value())
                .map_err(|e| error(format!("unmarshal room {}: {e}", code.value())))?;
            data.value().to_vec()
        };
        loaded.rooms.insert(code.value().to_owned(), bytes);
    }
    loaded.flushed_at_ms = tx
        .open_table(META)
        .map_err(error)?
        .get("flushed_at_ms")
        .map_err(error)?
        .map_or(0, |v| v.value() as i64);
    loaded.legacy_state = tx
        .open_table(LEGACY)
        .map_err(error)?
        .get("server_state")
        .map_err(error)?
        .filter(|v| !v.value().is_empty())
        .map(|v| v.value().to_vec());
    if loaded.legacy_state.is_none()
        && let Some(path) = legacy_file
    {
        loaded.legacy_state = read_legacy_bytes(path)?;
    }
    if let Some(bytes) = &loaded.legacy_state {
        parse_legacy_state(bytes)?;
    }
    Ok(loaded)
}

fn commit(
    db: &Database,
    shared: &Mutex<UserAgents>,
    rooms: Option<RoomChanges>,
) -> Result<(), StoreError> {
    let (deltas, receipts, distinct) = {
        let mut state = shared.lock();
        state.wake_queued = false;
        (
            std::mem::take(&mut state.pending),
            std::mem::take(&mut state.receipts),
            state.distinct,
        )
    };
    let result = (|| {
        if deltas.is_empty() && rooms.is_none() {
            return Ok(());
        }
        let mut tx = db.begin_write().map_err(error)?;
        tx.set_durability(Durability::Immediate).map_err(error)?;
        {
            let mut agents = tx.open_table(USER_AGENTS).map_err(error)?;
            for (ua, delta) in &deltas {
                let old = agents
                    .get(ua.as_str())
                    .map_err(error)?
                    .map_or(0, |v| v.value());
                agents
                    .insert(ua.as_str(), old.saturating_add(*delta))
                    .map_err(error)?;
            }
            let mut meta = tx.open_table(META).map_err(error)?;
            meta.insert("ua_distinct_count", distinct).map_err(error)?;
            if let Some((changed, removed, stamp, queues)) = rooms {
                let mut table = tx.open_table(ROOMS).map_err(error)?;
                let mut queue_table = tx.open_table(ROOM_QUEUES).map_err(error)?;
                for (code, bytes) in queues {
                    queue_table
                        .insert(code.as_str(), bytes.as_slice())
                        .map_err(error)?;
                }
                for (code, bytes) in changed {
                    if bytes.first() != Some(&0xff) {
                        queue_table.remove(code.as_str()).map_err(error)?;
                    }
                    table
                        .insert(code.as_str(), bytes.as_slice())
                        .map_err(error)?;
                }
                for code in removed {
                    table.remove(code.as_str()).map_err(error)?;
                    queue_table.remove(code.as_str()).map_err(error)?;
                }
                meta.insert("flushed_at_ms", stamp as u64).map_err(error)?;
            }
        }
        tx.commit().map_err(error)
    })();
    if result.is_err() {
        let mut state = shared.lock();
        for (ua, delta) in deltas {
            let pending = state.pending.entry(ua).or_default();
            *pending = pending.saturating_add(delta);
        }
    }
    for receipt in receipts {
        receipt.send(result.clone());
    }
    result
}

fn consume_legacy(db: &Database, legacy_file: Option<&Path>) -> Result<(), StoreError> {
    let tx = db.begin_write().map_err(error)?;
    tx.open_table(LEGACY)
        .map_err(error)?
        .remove("server_state")
        .map_err(error)?;
    tx.commit().map_err(error)?;
    if let Some(path) = legacy_file {
        match std::fs::remove_file(path) {
            Ok(()) => (),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(error(format!("remove legacy state file: {e}"))),
        }
    }
    Ok(())
}

fn import(
    db: &Database,
    shared: &Mutex<UserAgents>,
    bundle: BboltMigrationBundle,
) -> Result<(), StoreError> {
    {
        let mut state = shared.lock();
        if state.distinct != 0 || !state.counts.is_empty() || !state.pending.is_empty() {
            return Err(error("migration requires an empty destination database"));
        }
        state.importing = true;
    }
    let result = (|| {
        let mut tx = db.begin_write().map_err(error)?;
        tx.set_durability(Durability::Immediate).map_err(error)?;
        {
            let mut meta = tx.open_table(META).map_err(error)?;
            let mut rooms = tx.open_table(ROOMS).map_err(error)?;
            let mut legacy = tx.open_table(LEGACY).map_err(error)?;
            if rooms.iter().map_err(error)?.next().is_some()
                || legacy.iter().map_err(error)?.next().is_some()
                || meta.get("bbolt_import_version").map_err(error)?.is_some()
                || meta.get("flushed_at_ms").map_err(error)?.is_some()
            {
                return Err(error("migration requires an empty destination database"));
            }
            for (code, json) in &bundle.rooms {
                rooms
                    .insert(code.as_str(), json.as_bytes())
                    .map_err(error)?;
            }
            let mut agents = tx.open_table(USER_AGENTS).map_err(error)?;
            for (ua, count) in &bundle.user_agents {
                agents.insert(ua.as_str(), *count).map_err(error)?;
            }
            if let Some(json) = &bundle.legacy_state {
                legacy
                    .insert("server_state", json.as_bytes())
                    .map_err(error)?;
            }
            meta.insert("flushed_at_ms", bundle.flushed_at_ms as u64)
                .map_err(error)?;
            meta.insert("ua_distinct_count", bundle.ua_distinct_count)
                .map_err(error)?;
            meta.insert("bbolt_import_version", bundle.version)
                .map_err(error)?;
        }
        tx.commit().map_err(error)
    })();
    let mut state = shared.lock();
    if result.is_ok() {
        state.counts = bundle.user_agents;
        state.distinct = bundle.ua_distinct_count;
    }
    state.importing = false;
    result
}

fn run_worker(
    db: Database,
    legacy: Option<PathBuf>,
    rx: mpsc::Receiver<Command>,
    shared: &Mutex<UserAgents>,
) {
    while let Ok(command) = rx.recv() {
        match command {
            Command::Load(reply) => {
                let _ = reply.send(load(&db, legacy.as_deref()));
            }
            Command::FlushRooms(rooms, reply) => {
                let _ = reply.send(commit(&db, shared, Some(rooms)));
            }
            Command::ConsumeLegacy(reply) => {
                let _ = reply.send(consume_legacy(&db, legacy.as_deref()));
            }
            Command::FlushUserAgents => {
                // Share one durable commit among concurrent upgrades.
                std::thread::sleep(std::time::Duration::from_millis(1));
                let _ = commit(&db, shared, None);
            }
            Command::Flush(reply) => {
                let _ = reply.send(commit(&db, shared, None));
            }
            Command::Import(bundle, reply) => {
                let _ = reply.send(import(&db, shared, bundle));
            }
            Command::Close(reply) => {
                let result = commit(&db, shared, None);
                drop(db);
                let _ = reply.send(result);
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_queue_survives_metadata_changes_and_raw_replacement() {
        let store = Store::open_in_memory();
        let queue = pb::SyncStatePayload {
            queue: vec![pb::TrackInfo {
                id: "track".into(),
                title: "title".into(),
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec();
        let queue = crate::wire::encode_envelope("", queue, 0, true).to_vec();
        let metadata = |volume| {
            crate::persistence::encode(PersistentRoomRecord {
                room: crate::model::PersistentRoom {
                    code: "A".into(),
                    state: Some(crate::model::PersistentRoomState {
                        volume,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                ..Default::default()
            })
            .unwrap()
        };
        store
            .flush_room_parts(
                vec![("A".into(), metadata(0.5))],
                vec![],
                1,
                vec![("A".into(), queue)],
            )
            .unwrap();
        store
            .flush_room_parts(vec![("A".into(), metadata(0.7))], vec![], 2, vec![])
            .unwrap();
        let loaded = store.load_state().unwrap();
        let record: PersistentRoomRecord = serde_json::from_slice(&loaded.rooms["A"]).unwrap();
        let state = record.room.state.unwrap();
        assert_eq!(state.volume, 0.7);
        assert_eq!(state.queue[0].id, "track");
        let raw = br#"{"room":{"code":"A","state":{"volume":0.9}}}"#.to_vec();
        store
            .flush_rooms(vec![("A".into(), raw.clone())], vec![], 3)
            .unwrap();
        assert_eq!(store.load_state().unwrap().rooms["A"], raw);
        store
            .flush_room_parts(vec![("A".into(), metadata(1.0))], vec![], 4, vec![])
            .unwrap();
        assert!(store.load_state().is_err());
    }

    #[test]
    fn failed_transaction_retains_ua_deltas_and_does_not_partially_flush_rooms() {
        let db = redb::Builder::new()
            .set_cache_size(4 * 1024 * 1024)
            .create_with_backend(redb::backends::InMemoryBackend::new())
            .unwrap();
        let shared = Mutex::new(UserAgents::default());
        initialize(&db, &shared).unwrap();
        let wrong_type = TableDefinition::<&str, &str>::new("user_agents");
        let tx = db.begin_write().unwrap();
        tx.delete_table(USER_AGENTS).unwrap();
        tx.open_table(wrong_type).unwrap();
        tx.commit().unwrap();
        let (reply, receipt) = mpsc::sync_channel(1);
        {
            let mut state = shared.lock();
            state.counts.insert("Browser".into(), 2);
            state.pending.insert("Browser".into(), 2);
            state.distinct = 1;
            state.receipts.push(Receipt::Sync(reply));
        }
        let rooms = || {
            (
                vec![("A".into(), br#"{"room":{"code":"A"}}"#.to_vec())],
                vec![],
                456,
                vec![],
            )
        };
        assert!(commit(&db, &shared, Some(rooms())).is_err());
        assert!(receipt.recv().unwrap().is_err());
        assert_eq!(shared.lock().pending["Browser"], 2);
        assert!(load(&db, None).unwrap().rooms.is_empty());
        let tx = db.begin_write().unwrap();
        tx.delete_table(wrong_type).unwrap();
        tx.open_table(USER_AGENTS).unwrap();
        tx.commit().unwrap();
        commit(&db, &shared, Some(rooms())).unwrap();
        assert!(shared.lock().pending.is_empty());
        let read = db.begin_read().unwrap();
        assert_eq!(
            read.open_table(USER_AGENTS)
                .unwrap()
                .get("Browser")
                .unwrap()
                .unwrap()
                .value(),
            2
        );
        assert_eq!(
            read.open_table(META)
                .unwrap()
                .get("ua_distinct_count")
                .unwrap()
                .unwrap()
                .value(),
            1
        );
        assert_eq!(load(&db, None).unwrap().flushed_at_ms, 456);
    }
}
