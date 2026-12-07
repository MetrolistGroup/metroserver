use metroserver::{
    config::{MAX_STATE_FILE_SIZE, MAX_TRACKED_USER_AGENTS, MAX_USER_AGENT_LENGTH},
    migrate::{
        BboltMigrationBundle, import_bbolt_bundle, legacy_state_to_records, parse_legacy_state,
        read_legacy_state_file,
    },
    model::PersistentRoomRecord,
    store::Store,
};
use redb::{ReadableDatabase, ReadableTable, TableDefinition};
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);
struct TestDir(PathBuf);
impl TestDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "metroserver-store-{}-{}",
            std::process::id(),
            NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
    fn open(&self) -> Store {
        Store::open_with_legacy_file(&self.path("state.db"), &self.path("server_state.json"))
            .unwrap()
    }
}
impl Drop for TestDir {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn room(code: &str, title: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({"room": {"code": code, "state": {"queue_title": title}}})).unwrap()
}
fn bundle() -> BboltMigrationBundle {
    BboltMigrationBundle {
        version: 1,
        flushed_at_ms: 1234,
        rooms: BTreeMap::new(),
        user_agents: BTreeMap::new(),
        ua_distinct_count: 0,
        legacy_state: None,
    }
}
fn import(store: &Store, bundle: &BboltMigrationBundle) {
    import_bbolt_bundle(store, &serde_json::to_vec(bundle).unwrap()).unwrap();
}
fn durable_count(path: &Path, ua: &str) -> u64 {
    let db = redb::Database::open(path).unwrap();
    let tx = db.begin_read().unwrap();
    tx.open_table(TableDefinition::<&str, u64>::new("user_agents"))
        .unwrap()
        .get(ua)
        .unwrap()
        .unwrap()
        .value()
}

#[cfg(unix)]
#[test]
fn creates_and_reopens_files_with_private_permissions() {
    use std::os::unix::fs::PermissionsExt;
    let dir = TestDir::new();
    let db = dir.path("state.db");
    dir.open().close().unwrap();
    assert_eq!(
        fs::metadata(&db).unwrap().permissions().mode() & 0o777,
        0o600
    );
    fs::set_permissions(&db, fs::Permissions::from_mode(0o666)).unwrap();
    dir.open().close().unwrap();
    assert_eq!(
        fs::metadata(&db).unwrap().permissions().mode() & 0o777,
        0o600
    );
}

#[test]
fn missing_parent_is_not_created() {
    let dir = TestDir::new();
    let path = dir.path("missing/state.db");
    assert!(Store::open(&path).is_err());
    assert!(!dir.path("missing").exists());
}

#[test]
fn refuses_bbolt_magic_without_changing_original_bytes() {
    let dir = TestDir::new();
    for page in [0, 4096, 8192, 16384, 32768, 65536] {
        for offset in [16, 20] {
            let mut original = vec![0x5a; page + offset + 64];
            original[page + offset..page + offset + 4]
                .copy_from_slice(&0xED0CDAEDu32.to_le_bytes());
            let path = dir.path("bolt.db");
            fs::write(&path, &original).unwrap();
            let err = Store::open(&path).err().unwrap().to_string();
            assert!(err.contains("bbolt") && err.contains("migrate"), "{err}");
            assert_eq!(fs::read(path).unwrap(), original);
        }
    }
}

#[test]
fn malformed_database_is_not_replaced() {
    let dir = TestDir::new();
    let path = dir.path("state.db");
    let bytes = b"this is not a database";
    fs::write(&path, bytes).unwrap();
    assert!(Store::open(&path).is_err());
    assert_eq!(fs::read(path).unwrap(), bytes);
}

#[test]
fn dirty_room_changes_deletions_and_signed_timestamp_survive_reopen() {
    let dir = TestDir::new();
    let store = dir.open();
    store
        .flush_rooms(
            vec![
                ("A".into(), room("A", "first")),
                ("B".into(), room("B", "other")),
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
            vec![("A".into(), room("A", "second"))],
            vec!["B".into()],
            -456,
        )
        .unwrap();
    store.close().unwrap();
    let reopened = dir.open();
    let loaded = reopened.load_state().unwrap();
    assert_eq!(loaded.flushed_at_ms, -456);
    assert_eq!(
        loaded.rooms,
        BTreeMap::from([("A".into(), room("A", "second"))])
    );
    assert_eq!(reopened.load_state().unwrap().rooms, loaded.rooms);
    reopened.flush_rooms(vec![], vec![], 789).unwrap();
    reopened.close().unwrap();
    assert_eq!(dir.open().load_state().unwrap().flushed_at_ms, 789);
}

#[test]
fn memory_store_has_the_same_room_and_close_contract() {
    let store = Store::default();
    store
        .flush_rooms(vec![("A".into(), room("A", "memory"))], vec![], 9)
        .unwrap();
    assert_eq!(store.load_state().unwrap().flushed_at_ms, 9);
    store.close().unwrap();
    store.close().unwrap();
    assert!(store.load_state().is_err());
    assert!(store.flush_rooms(vec![], vec![], 0).is_err());
    assert!(store.record_user_agent("Browser").is_err());
    assert!(store.user_agent_counts().is_err());
    assert!(store.flush_user_agents().is_err());
    assert!(store.consume_legacy_state().is_err());
    store.record_user_agent("\0 ").unwrap();
}

#[tokio::test]
async fn user_agents_are_sanitized_case_sensitive_and_durable() {
    let dir = TestDir::new();
    let store = dir.open();
    store
        .record_user_agent_async(" Browser\0\u{1} ")
        .await
        .unwrap();
    store.record_user_agent("Browser").unwrap();
    store.record_user_agent("browser").unwrap();
    store.record_user_agent("\0 \u{1}").unwrap();
    store
        .record_user_agent(&"é".repeat(MAX_USER_AGENT_LENGTH))
        .unwrap();
    let counts = store.user_agent_counts().unwrap();
    assert_eq!(counts["Browser"], 2);
    assert_eq!(counts["browser"], 1);
    assert_eq!(counts[&"é".repeat(MAX_USER_AGENT_LENGTH / 2)], 1);
    assert_eq!(counts.len(), 3);
    store.close().unwrap();
    assert_eq!(durable_count(&dir.path("state.db"), "Browser"), 2);
    assert_eq!(dir.open().user_agent_counts().unwrap(), counts);
}

#[test]
fn user_agent_cap_and_saturating_counts_survive_reopen() {
    let dir = TestDir::new();
    let store = dir.open();
    let mut exported = bundle();
    exported.user_agents = (0..MAX_TRACKED_USER_AGENTS - 1)
        .map(|i| (format!("UA-{i}"), 1))
        .collect();
    exported.user_agents.insert("UA-0".into(), u64::MAX - 1);
    exported.ua_distinct_count = exported.user_agents.len() as u64;
    import(&store, &exported);
    store.record_user_agent("last admitted key").unwrap();
    store.record_user_agent("over cap").unwrap();
    store.record_user_agent("UA-0").unwrap();
    store.record_user_agent("UA-0").unwrap();
    store.flush_user_agents().unwrap();
    store.close().unwrap();
    let reopened = dir.open();
    reopened.record_user_agent("still over cap").unwrap();
    reopened.record_user_agent("UA-1").unwrap();
    let counts = reopened.user_agent_counts().unwrap();
    assert_eq!(counts.len(), MAX_TRACKED_USER_AGENTS);
    assert_eq!(counts["last admitted key"], 1);
    assert_eq!(counts["UA-0"], u64::MAX);
    assert_eq!(counts["UA-1"], 2);
    assert!(!counts.contains_key("over cap"));
    assert!(!counts.contains_key("still over cap"));
}

#[test]
fn lifetime_admission_count_is_preserved_even_if_some_keys_are_absent() {
    let store = Store::open_in_memory();
    let mut exported = bundle();
    exported.ua_distinct_count = MAX_TRACKED_USER_AGENTS as u64;
    exported.user_agents.insert("existing".into(), 5);
    import(&store, &exported);
    store.record_user_agent("new").unwrap();
    store.record_user_agent("existing").unwrap();
    assert_eq!(
        store.user_agent_counts().unwrap(),
        BTreeMap::from([("existing".into(), 6)])
    );
}

async fn connection_burst(store: Arc<Store>) {
    let mut tasks = tokio::task::JoinSet::new();
    let barrier = Arc::new(tokio::sync::Barrier::new(501));
    for i in 0..500 {
        let store = Arc::clone(&store);
        let barrier = Arc::clone(&barrier);
        tasks.spawn(async move {
            barrier.wait().await;
            store
                .record_user_agent_async(&format!("client-{}", i % 7))
                .await
                .unwrap();
        });
    }
    barrier.wait().await;
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(task) = tasks.join_next().await {
            task.unwrap();
        }
    })
    .await
    .unwrap();
    let counts = store.user_agent_counts().unwrap();
    assert_eq!(counts.values().sum::<u64>(), 500);
    for i in 0..7 {
        assert_eq!(counts[&format!("client-{i}")], if i < 3 { 72 } else { 71 });
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn five_hundred_async_callers_share_the_worker_and_preserve_counts() {
    let dir = TestDir::new();
    let store = Arc::new(dir.open());
    connection_burst(Arc::clone(&store)).await;
    store
        .flush_rooms(vec![("A".into(), room("A", "burst"))], vec![], 100)
        .unwrap();
    store.close().unwrap();
    assert_eq!(
        dir.open()
            .user_agent_counts()
            .unwrap()
            .values()
            .sum::<u64>(),
        500
    );
}

#[test]
fn async_receipts_are_durable_without_close_or_destructors() {
    let dir = TestDir::new();
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "unclean_exit_writer", "--ignored"])
        .env("METROSERVER_TEST_DB", dir.path("state.db"))
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(
        dir.open()
            .user_agent_counts()
            .unwrap()
            .values()
            .sum::<u64>(),
        500
    );
}

#[test]
#[ignore = "subprocess fixture for durable commit receipts"]
fn unclean_exit_writer() {
    let path = std::env::var_os("METROSERVER_TEST_DB").expect("parent supplies fixture path");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let store = Arc::new(Store::open(Path::new(&path)).unwrap());
    runtime.block_on(connection_burst(Arc::clone(&store)));
    std::process::exit(0);
}

#[tokio::test]
async fn cancelled_async_receipt_does_not_discard_its_increment() {
    let dir = TestDir::new();
    let store = dir.open();
    let future = store.record_user_agent_async("cancelled");
    tokio::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let _ = std::future::Future::poll(future.as_mut(), &mut context);
    store.close().unwrap();
    assert_eq!(dir.open().user_agent_counts().unwrap()["cancelled"], 1);
}

#[test]
fn legacy_null_and_missing_file_are_distinct() {
    let dir = TestDir::new();
    let path = dir.path("server_state.json");
    assert!(read_legacy_state_file(&path).unwrap().is_none());
    fs::write(&path, b"null").unwrap();
    let state = read_legacy_state_file(&path).unwrap().unwrap();
    assert!(state.rooms.is_empty() && state.sessions.is_empty());
    let converted = legacy_state_to_records(state).unwrap();
    assert_eq!(converted.flushed_at_ms, 0);
    let store = dir.open();
    assert_eq!(store.load_state().unwrap().legacy_state.unwrap(), b"null");
    assert!(path.exists());
}

#[test]
fn legacy_field_names_follow_go_case_folding_and_scalar_null_rules() {
    let bytes = br#"{
        "ROOMS":[{"CODE":"ignored"}],
        "rooms":[{"CoDe":"ROOM", "STATE":{"QUEUE_TITLE":"first", "queue_title":null, "POSITION":null},
            "DISCONNECTED_USERS":{"UserID":{"USERID":"user", "USERNAME":"Name", "ROOMCODE":"ROOM", "ISHOST":true, "DisconnectAt":null}}}],
        "SESSIONS":[{"TOKEN":"token", "USER_ID":"user", "ROOM_CODE":"ROOM", "IS_HOST":null}],
        "unknown_field":{"arbitrary":"ignored"}, "SERVER_SHUTDOWN_TIME":null
    }"#;
    let state = parse_legacy_state(bytes).unwrap();
    assert_eq!(state.rooms.len(), 1);
    assert_eq!(state.rooms[0].code, "ROOM");
    let session = state.rooms[0].disconnected_users["UserID"]
        .as_ref()
        .unwrap();
    assert_eq!(session.user_id, "user");
    assert_eq!(session.username, "Name");
    assert_eq!(session.room_code, "ROOM");
    assert!(session.is_host);
    assert!(session.disconnect_at.is_zero());
    assert_eq!(state.rooms[0].state.as_ref().unwrap().queue_title, "first");
    assert_eq!(state.rooms[0].state.as_ref().unwrap().position, 0);
    assert_eq!(state.sessions[0].token, "token");
    assert!(parse_legacy_state(b"{} {}").is_err());
    assert!(parse_legacy_state(b"[]").is_err());
}

#[test]
fn malformed_current_room_and_database_legacy_bytes_survive_failed_loads() {
    let dir = TestDir::new();
    let store = dir.open();
    store
        .flush_rooms(vec![("BAD".into(), b"invalid room".to_vec())], vec![], 123)
        .unwrap();
    assert!(store.load_state().is_err());
    assert!(store.load_state().is_err());
    store.close().unwrap();
    let db = redb::Database::open(dir.path("state.db")).unwrap();
    let tx = db.begin_write().unwrap();
    let rooms = TableDefinition::<&str, &[u8]>::new("rooms");
    let legacy = TableDefinition::<&str, &[u8]>::new("legacy");
    {
        let mut table = tx.open_table(rooms).unwrap();
        assert_eq!(table.get("BAD").unwrap().unwrap().value(), b"invalid room");
        table.remove("BAD").unwrap();
        tx.open_table(legacy)
            .unwrap()
            .insert("server_state", b"invalid legacy".as_slice())
            .unwrap();
    }
    tx.commit().unwrap();
    drop(db);
    let store = dir.open();
    assert!(store.load_state().is_err());
    assert!(store.load_state().is_err());
    store.close().unwrap();
    let db = redb::Database::open(dir.path("state.db")).unwrap();
    assert_eq!(
        db.begin_read()
            .unwrap()
            .open_table(legacy)
            .unwrap()
            .get("server_state")
            .unwrap()
            .unwrap()
            .value(),
        b"invalid legacy"
    );
}

#[test]
fn bundle_import_refuses_to_replace_existing_rooms() {
    let store = Store::open_in_memory();
    let original = room("A", "existing");
    store
        .flush_rooms(vec![("A".into(), original.clone())], vec![], 123)
        .unwrap();
    assert!(import_bbolt_bundle(&store, &serde_json::to_vec(&bundle()).unwrap()).is_err());
    let loaded = store.load_state().unwrap();
    assert_eq!(loaded.rooms["A"], original);
    assert_eq!(loaded.flushed_at_ms, 123);
    store
        .record_user_agent("still usable after failed import")
        .unwrap();
}

#[test]
fn legacy_file_preserves_go_sessions_times_and_queue_order_until_consumed() {
    let dir = TestDir::new();
    let path = dir.path("server_state.json");
    let bytes = serde_json::to_vec(&json!({
        "server_shutdown_time": "2026-12-06T12:34:56.123456789Z",
        "rooms": [{"code": "ROOM", "owner_id":"owner", "track_revision":7,
            "state": {"current_track":{"id":"a"},"queue":[{"id":"a"},{"id":"a"}], "revision": 9},
            "disconnected_users": {"user": {"UserID":"user", "Username":"Name", "RoomCode":"ROOM", "IsHost":true, "DisconnectAt":"2026-12-05T00:00:00.123456789Z"}},
            "pending_suggestions":[{"id":"s", "from_user_id":"user", "track":{"id":"b"}}],
            "pending_notices":{"user":[{"type":"suggestion_rejected", "suggestion_id":"s", "reason":"later"}]}}],
        "sessions": [{"token":"token", "user_id":"user", "room_code":"ROOM"}, {"token":"orphan", "room_code":"OTHER"}]
    })).unwrap();
    fs::write(&path, &bytes).unwrap();
    let state = read_legacy_state_file(&path).unwrap().unwrap();
    let stamp = state.server_shutdown_time.unix_ms();
    let converted = legacy_state_to_records(state).unwrap();
    assert_eq!(converted.flushed_at_ms, stamp);
    let record: PersistentRoomRecord = serde_json::from_slice(&converted.rooms["ROOM"]).unwrap();
    let session = record.room.disconnected_users["user"].as_ref().unwrap();
    assert_eq!(session.user_id, "user");
    assert_eq!(session.username, "Name");
    assert!(session.is_host);
    assert_eq!(session.disconnect_at.0.nanosecond(), 123456789);
    assert_eq!(record.sessions.len(), 1);
    assert_eq!(record.sessions[0].token, "token");
    let queue = &record.room.state.as_ref().unwrap().queue;
    assert_eq!(
        queue.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
        ["a", "a"]
    );
    assert_eq!(record.room.pending_suggestions.len(), 1);
    assert_eq!(record.room.pending_notices["user"].len(), 1);
    let store = dir.open();
    assert_eq!(store.load_state().unwrap().legacy_state.unwrap(), bytes);
    assert!(path.exists());
    store
        .flush_rooms(converted.rooms.into_iter().collect(), vec![], stamp)
        .unwrap();
    store.consume_legacy_state().unwrap();
    assert!(!path.exists());
    store.close().unwrap();
    assert_eq!(dir.open().load_state().unwrap().rooms.len(), 1);
}

#[test]
fn oversized_and_malformed_legacy_files_are_never_consumed() {
    let dir = TestDir::new();
    let path = dir.path("server_state.json");
    let file = fs::File::create(&path).unwrap();
    file.set_len(MAX_STATE_FILE_SIZE as u64 + 1).unwrap();
    assert!(
        read_legacy_state_file(&path)
            .unwrap_err()
            .to_string()
            .contains("exceeds")
    );
    assert_eq!(
        fs::metadata(&path).unwrap().len(),
        MAX_STATE_FILE_SIZE as u64 + 1
    );
    fs::write(&path, b"{bad json").unwrap();
    let store = dir.open();
    store
        .flush_rooms(vec![("A".into(), room("A", "current"))], vec![], 1)
        .unwrap();
    assert!(store.load_state().is_err());
    assert!(read_legacy_state_file(&path).is_err());
    assert_eq!(fs::read(path).unwrap(), b"{bad json");
}

#[test]
fn database_legacy_snapshot_precedes_file_and_current_rooms_stay_current() {
    let dir = TestDir::new();
    fs::write(dir.path("server_state.json"), b"malformed fallback").unwrap();
    let store = dir.open();
    let mut exported = bundle();
    exported.rooms.insert(
        "CURRENT".into(),
        String::from_utf8(room("CURRENT", "current")).unwrap(),
    );
    exported.legacy_state = Some("{\"rooms\":[{\"code\":\"OLD\"}]}".into());
    import(&store, &exported);
    let loaded = store.load_state().unwrap();
    assert_eq!(loaded.rooms.len(), 1);
    assert!(loaded.rooms.contains_key("CURRENT"));
    let legacy = parse_legacy_state(loaded.legacy_state.as_ref().unwrap()).unwrap();
    assert_eq!(legacy.rooms[0].code, "OLD");
    store.consume_legacy_state().unwrap();
    let loaded = store.load_state().unwrap();
    assert!(loaded.legacy_state.is_none());
    assert!(loaded.rooms.contains_key("CURRENT"));
    assert!(!dir.path("server_state.json").exists());
}

#[test]
fn migration_bundle_round_trip_preserves_exact_room_json_and_counts() {
    let dir = TestDir::new();
    let store = dir.open();
    let mut exported = bundle();
    let raw = "{ \"room\":{\"code\":\"ROOM\",\"state\":{\"queue\":[{\"id\":\"a\"},{\"id\":\"a\"}]}},\"sessions\":[{\"token\":\"bearer\",\"room_code\":\"ROOM\"}],\"future_field\":42 }";
    exported.rooms.insert("ROOM".into(), raw.into());
    exported.user_agents = BTreeMap::from([("Browser".into(), u64::MAX), ("browser".into(), 42)]);
    exported.ua_distinct_count = 3;
    exported.flushed_at_ms = -123;
    import(&store, &exported);
    store.close().unwrap();
    let reopened = dir.open();
    let loaded = reopened.load_state().unwrap();
    assert_eq!(loaded.rooms["ROOM"], raw.as_bytes());
    assert_eq!(loaded.flushed_at_ms, -123);
    assert_eq!(reopened.user_agent_counts().unwrap(), exported.user_agents);
    assert!(import_bbolt_bundle(&reopened, &serde_json::to_vec(&exported).unwrap()).is_err());
}

#[test]
fn invalid_or_repeated_bundle_import_never_changes_existing_data() {
    let store = Store::open_in_memory();
    let mut exported = bundle();
    for invalid in [
        json!({"version":2,"flushed_at_ms":0,"rooms":{},"user_agents":{},"ua_distinct_count":0}),
        json!({"version":1,"flushed_at_ms":0,"rooms":{"A":"malformed"},"user_agents":{},"ua_distinct_count":0}),
        json!({"version":1,"flushed_at_ms":0,"rooms":{"A":"{\"room\":{\"code\":\"B\"}}"},"user_agents":{},"ua_distinct_count":0}),
        json!({"version":1,"flushed_at_ms":0,"rooms":{},"user_agents":{"UA":1},"ua_distinct_count":0}),
        json!({"version":1,"flushed_at_ms":0,"rooms":{},"user_agents":{" UA ":1},"ua_distinct_count":1}),
        json!({"version":1,"flushed_at_ms":0,"rooms":{},"user_agents":{},"ua_distinct_count":10001}),
        json!({"version":1,"flushed_at_ms":0,"rooms":{},"user_agents":{},"ua_distinct_count":0,"legacy_state":"bad"}),
    ] {
        assert!(import_bbolt_bundle(&store, &serde_json::to_vec(&invalid).unwrap()).is_err());
        assert!(store.load_state().unwrap().rooms.is_empty());
        assert!(store.user_agent_counts().unwrap().is_empty());
    }
    exported.user_agents.insert("preserved".into(), 9);
    exported.ua_distinct_count = 1;
    import(&store, &exported);
    assert!(import_bbolt_bundle(&store, &serde_json::to_vec(&bundle()).unwrap()).is_err());
    assert_eq!(store.user_agent_counts().unwrap()["preserved"], 9);
    let empty_import = Store::open_in_memory();
    import(&empty_import, &bundle());
    assert!(import_bbolt_bundle(&empty_import, &serde_json::to_vec(&bundle()).unwrap()).is_err());
}

#[test]
fn unsupported_schema_version_is_rejected() {
    let dir = TestDir::new();
    dir.open().close().unwrap();
    let db = redb::Database::open(dir.path("state.db")).unwrap();
    let tx = db.begin_write().unwrap();
    tx.open_table(TableDefinition::<&str, u64>::new("meta"))
        .unwrap()
        .insert("schema_version", 2)
        .unwrap();
    tx.commit().unwrap();
    drop(db);
    let err = dir.open_error();
    assert!(err.contains("unsupported database schema version"));
}

impl TestDir {
    fn open_error(&self) -> String {
        Store::open_with_legacy_file(&self.path("state.db"), &self.path("server_state.json"))
            .err()
            .unwrap()
            .to_string()
    }
}
