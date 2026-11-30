use flow_backend::{journal::JournalBackend, journal_import};
use serde_json::{json, Value};

#[tokio::test]
async fn legacy_import_is_reentrant_preserves_raw_tail_and_reports_missing_inputs() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("legacy");
    std::fs::create_dir(&source).unwrap();
    let db = source.join("flow.db");
    // v1 Store 已删除：用原始 SQL 构造 v1 布局源库（import-legacy 的输入面）
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&db)
                .create_if_missing(true),
        )
        .await
        .unwrap();
    let definition = json!({"nodes":[{"id":"s","type":"start"},{"id":"e","type":"end"}],"edges":[{"from":"s","to":"e"}]}).to_string();
    let workflow = format!("wf-{}", uuid::Uuid::now_v7());
    sqlx::query("CREATE TABLE workflows (id TEXT PRIMARY KEY, name TEXT NOT NULL, created_at TEXT NOT NULL)")
        .execute(&pool).await.unwrap();
    sqlx::query("CREATE TABLE workflow_versions (workflow_id TEXT NOT NULL, version INTEGER NOT NULL, definition TEXT NOT NULL, checksum TEXT NOT NULL, status TEXT NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY (workflow_id, version))")
        .execute(&pool).await.unwrap();
    sqlx::query("CREATE TABLE runs (id TEXT PRIMARY KEY, workflow_id TEXT NOT NULL, workflow_version INTEGER NOT NULL, status TEXT NOT NULL, input TEXT NOT NULL, output TEXT, error TEXT, source TEXT NOT NULL DEFAULT 'manual', source_detail TEXT, started_at TEXT NOT NULL, ended_at TEXT)")
        .execute(&pool).await.unwrap();
    sqlx::query(
        "INSERT INTO workflows(id,name,created_at) VALUES(?,'legacy','2026-09-30T00:00:00Z')",
    )
    .bind(&workflow)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO workflow_versions(workflow_id,version,definition,checksum,status,created_at) VALUES(?,1,?,'deadbeef','published','2026-09-30T00:00:00Z')")
        .bind(&workflow).bind(&definition).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO runs(id,workflow_id,workflow_version,status,input,source,started_at) VALUES('run-1',?,1,'running','{}','manual','2026-09-30T00:00:00Z')").bind(&workflow).execute(&pool).await.unwrap();
    pool.close().await;
    let dir = source.join("runs/run-1");
    std::fs::create_dir_all(&dir).unwrap();
    let raw=b"{\"seq\":1,\"run_id\":\"run-1\",\"ts\":\"2026-09-30T00:00:00Z\",\"type\":\"run_completed\",\"output\":{}}\npartial";
    std::fs::write(dir.join("event.jsonl"), raw).unwrap();
    let destination = temp.path().join("v2");
    let first = journal_import::import(&source, &db, &destination)
        .await
        .unwrap();
    // Permanent import progress must survive eviction of the general RPC window.
    let backend = JournalBackend::open(&destination, Default::default())
        .await
        .unwrap();
    for batch in 0..33 {
        let events = (0..256)
            .map(|i| {
                flow_journal::Event::new(
                    flow_journal::EventKind::Command,
                    json!({"scope":"evict-import-receipts","request_id":format!("{batch}-{i}"),
                "fingerprint":"unrelated","result":null,"lsn":"0"}),
                )
            })
            .collect();
        backend.append(events).await.unwrap();
    }
    assert!(backend
        .state()
        .await
        .unwrap()
        .commands
        .values()
        .all(|c| !c.scope.starts_with("legacy.")));
    backend.close().await.unwrap();
    drop(backend);
    // Model interruption before publishing one copied evidence file. The journal
    // baseline already exists, and unrelated partial temp data must not become truth.
    let copied = destination.join("legacy-source/runs/run-1/event.jsonl");
    std::fs::remove_file(&copied).unwrap();
    std::fs::write(copied.with_file_name(".flow-copy-interrupted"), b"partial").unwrap();
    let second = journal_import::import(&source, &db, &destination)
        .await
        .unwrap();
    assert_eq!(first, second);
    assert_eq!(std::fs::read(&copied).unwrap(), raw);
    assert_eq!(std::fs::read(dir.join("event.jsonl")).unwrap(), raw);
    let backend = JournalBackend::open(&destination, Default::default())
        .await
        .unwrap();
    let state = backend.state().await.unwrap();
    let entry = &state.legacy["reports/run-1"];
    let value: flow_journal::StoredValue = serde_json::from_value(entry["data"].clone()).unwrap();
    let report = flow_journal::value::materialize(
        &destination,
        backend.journal().durable_lsn(),
        &value,
        1024 * 1024,
    )
    .unwrap();
    assert_eq!(report["actual_node_inputs"], "missing_unrecoverable");
    assert_eq!(report["log"]["metadata_conflict"], true);
    assert_eq!(report["log"]["partial_or_oversize"], true);
    let entry = &state.legacy["raw/runs/run-1/event.jsonl/0"];
    let flow_journal::StoredValue::Ref(reference) =
        serde_json::from_value::<flow_journal::StoredValue>(entry["data"].clone()).unwrap()
    else {
        panic!("raw reference")
    };
    let mut restored = Vec::new();
    flow_journal::value::read_value(
        &destination,
        backend.journal().durable_lsn(),
        &reference,
        true,
        &mut restored,
    )
    .unwrap();
    assert_eq!(restored, raw);
    assert!(
        state.runs.is_empty(),
        "legacy importing must never schedule an old side effect"
    );
    // A post-import write must also survive journal-only backup and binary restart.
    backend
        .workflow_create("post-import", Some("new-write"))
        .await
        .unwrap();
    let mut expected = serde_json::to_value(backend.state().await.unwrap()).unwrap();
    expected.as_object_mut().unwrap().remove("commands");
    let upper = backend.journal().durable_lsn();
    backend.close().await.unwrap();
    drop(backend);
    let restored = temp.path().join("journal-only-restore");
    flow_journal::maintenance::backup(&destination, &restored, upper).unwrap();
    assert!(!restored.join("projection.sqlite").exists());
    assert!(!restored.join("legacy-source").exists());
    let output = tokio::process::Command::new(flow_test_support::io::journal_dev_bin())
        .arg("--data-dir")
        .arg(&restored)
        .arg("status")
        .output()
        .await
        .unwrap();
    assert!(output.status.success(), "{:?}", output);
    let mut actual: Value = serde_json::from_slice(&output.stdout).unwrap();
    actual.as_object_mut().unwrap().remove("commands");
    assert_eq!(
        actual, expected,
        "packaged binary must recover imports and newer writes from the consistent SQLite backup"
    );
    std::fs::write(dir.join("event.jsonl"), b"changed").unwrap();
    assert!(journal_import::import(&source, &db, &destination)
        .await
        .is_err());
    assert_eq!(first["counts"]["runs"], Value::from(1));
}

#[tokio::test]
async fn wal_import_preserves_evidence_and_is_reentrant() {
    let temp = tempfile::tempdir().unwrap();
    let live = temp.path().join("live.db");
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&live)
                .create_if_missing(true)
                .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal),
        )
        .await
        .unwrap();
    sqlx::query("CREATE TABLE workflows (id TEXT PRIMARY KEY, name TEXT, created_at TEXT)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO workflows VALUES ('w', 'wal', '2026-10-14T00:00:00Z')")
        .execute(&pool)
        .await
        .unwrap();
    let source = temp.path().join("snapshot");
    std::fs::create_dir(&source).unwrap();
    for suffix in ["", "-wal"] {
        std::fs::copy(
            temp.path().join(format!("live.db{suffix}")),
            source.join(format!("flow.db{suffix}")),
        )
        .unwrap();
    }
    pool.close().await;
    let destination = temp.path().join("import");
    let first = journal_import::import(&source, &source.join("flow.db"), &destination)
        .await
        .unwrap();
    let second = journal_import::import(&source, &source.join("flow.db"), &destination)
        .await
        .unwrap();
    assert_eq!(first, second);
    for suffix in ["", "-wal"] {
        assert_eq!(
            std::fs::read(source.join(format!("flow.db{suffix}"))).unwrap(),
            std::fs::read(destination.join(format!("legacy-source/flow.db{suffix}"))).unwrap()
        );
    }
}
