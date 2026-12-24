use metroserver::{
    config::{MAX_TRACKED_USER_AGENTS, MAX_USER_AGENT_LENGTH},
    store::{Changes, SavedRoom, Store},
};
use redb::TableDefinition;
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

struct TestDir(PathBuf);
impl TestDir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "metroserver-store-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn database(&self) -> PathBuf {
        self.0.join("state.db")
    }
    fn open(&self) -> Store {
        Store::open(&self.database()).unwrap()
    }
}
impl Drop for TestDir {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}
fn changes(rooms: &[(&str, &str, Option<&str>)], removed: &[&str], at: i64) -> Changes {
    Changes {
        rooms: rooms
            .iter()
            .map(|(code, metadata, queue)| {
                let room = SavedRoom {
                    metadata: metadata.as_bytes().to_vec(),
                    queue: queue.map(|queue| queue.as_bytes().to_vec()),
                };
                ((*code).into(), room)
            })
            .collect(),
        removed: removed.iter().map(|code| (*code).into()).collect(),
        flushed_at_ms: at,
    }
}

#[test]
fn files_are_private_even_when_they_were_not() {
    let dir = TestDir::new();
    let mode = || fs::metadata(dir.database()).unwrap().permissions().mode() & 0o777;
    drop(dir.open());
    assert_eq!(mode(), 0o600);
    fs::set_permissions(dir.database(), fs::Permissions::from_mode(0o666)).unwrap();
    drop(dir.open());
    assert_eq!(mode(), 0o600);
}

#[test]
fn foreign_files_are_refused_and_left_alone() {
    let dir = TestDir::new();
    // The page header of a bbolt database, which the Go server used.
    let mut bbolt = vec![0; 32 * 1024];
    bbolt[16..20].copy_from_slice(&0xED0CDAEDu32.to_le_bytes());
    for original in [bbolt, b"this is not a database".to_vec()] {
        fs::write(dir.database(), &original).unwrap();
        let error = Store::open(&dir.database()).err().unwrap().to_string();
        assert!(error.contains("state.db"), "{error}");
        assert_eq!(fs::read(dir.database()).unwrap(), original);
    }
    assert!(Store::open(&dir.0.join("missing/state.db")).is_err());
}

#[test]
fn a_database_opens_once_at_a_time() {
    let dir = TestDir::new();
    let first = dir.open();
    assert!(Store::open(&dir.database()).is_err());
    drop(first);
    dir.open();
}

#[test]
fn changes_deletions_and_flush_times_survive_a_reopen() {
    let dir = TestDir::new();
    let store = dir.open();
    assert_eq!(store.load().unwrap().flushed_at_ms, None);
    let first = changes(
        &[("A", "a1", Some("qa")), ("B", "b1", Some("qb"))],
        &[],
        123,
    );
    store.save(&first).unwrap();
    // A missing queue keeps the saved one.
    store
        .save(&changes(&[("A", "a2", None)], &["B"], -456))
        .unwrap();
    drop(store);
    let saved = dir.open().load().unwrap();
    assert_eq!(saved.rooms, [("A".into(), b"a2".to_vec(), b"qa".to_vec())]);
    assert_eq!(saved.flushed_at_ms, Some(-456));
}

#[test]
fn user_agents_are_cleaned_capped_and_saved_with_the_next_flush() {
    let dir = TestDir::new();
    let store = dir.open();
    for ua in [" Browser\0\u{1} ", "Browser", "browser", "\0 \u{1}"] {
        store.record_user_agent(ua);
    }
    store.record_user_agent(&"é".repeat(MAX_USER_AGENT_LENGTH));
    // Cutting at the limit leaves a trailing space, which must not be stored.
    store.record_user_agent(&format!("{} tail", "a".repeat(MAX_USER_AGENT_LENGTH - 1)));
    let counts = store.user_agent_counts();
    assert_eq!((counts["Browser"], counts["browser"]), (2, 1));
    assert_eq!(counts[&"é".repeat(MAX_USER_AGENT_LENGTH / 2)], 1);
    assert_eq!(counts[&"a".repeat(MAX_USER_AGENT_LENGTH - 1)], 1);
    assert_eq!(counts.len(), 4);
    store.save(&changes(&[], &[], 1)).unwrap();
    drop(store);

    let store = dir.open();
    assert_eq!(store.user_agent_counts(), counts);
    for i in 0..MAX_TRACKED_USER_AGENTS {
        store.record_user_agent(&format!("UA-{i}"));
    }
    store.record_user_agent("Browser");
    let counts = store.user_agent_counts();
    assert_eq!(counts.len(), MAX_TRACKED_USER_AGENTS);
    assert_eq!(counts["Browser"], 3);
}

#[test]
fn unsupported_schema_version_is_rejected() {
    let dir = TestDir::new();
    drop(dir.open());
    let db = redb::Database::open(dir.database()).unwrap();
    let tx = db.begin_write().unwrap();
    tx.open_table(TableDefinition::<&str, u64>::new("meta"))
        .unwrap()
        .insert("schema_version", 2)
        .unwrap();
    tx.commit().unwrap();
    drop(db);
    let error = Store::open(&dir.database()).err().unwrap().to_string();
    assert!(error.contains("unsupported database schema version 2"));
}
