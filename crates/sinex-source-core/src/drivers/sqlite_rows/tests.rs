use super::*;
use crate::test_support::NOW;

fn db() -> PathBuf {
    let dir = std::env::temp_dir().join(format!("sinex-sqlite-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("h.db");
    let c = Connection::open(&path).unwrap();
    c.execute_batch("CREATE TABLE t (id TEXT, n INTEGER, b BLOB); INSERT INTO t VALUES ('a', 1, x'00ff'), ('b', -1, NULL);").unwrap();
    path
}

const TABLE: Table = Table {
    name: "t",
    from: None,
    required: &["id", "n"],
    changes: Changes::InPlace {
        mutable: "n = -1",
        full_pass_secs: 3600,
    },
};

fn driver(path: PathBuf) -> SqliteRows {
    TABLE.at(path, "h".into())
}

fn lines(a: &Acquired) -> Vec<Value> {
    let m = a.material.as_ref().unwrap();
    let bytes = material_bytes(m);
    m.records
        .iter()
        .map(|(s, e)| serde_json::from_slice(&bytes[*s..*e]).unwrap())
        .collect()
}

fn material_bytes(m: &NewMaterial) -> Vec<u8> {
    use std::os::unix::fs::FileExt;
    if let Some(StoredBytes::FramedFile(file)) = &m.stored {
        let mut bytes = vec![0; file.metadata().unwrap().len() as usize];
        file.read_exact_at(&mut bytes, 0).unwrap();
        bytes
    } else {
        m.bytes.clone()
    }
}

struct SavedBytes<'a>(&'a [u8]);

impl RecordRead for SavedBytes<'_> {
    fn length(&self) -> u64 {
        self.0.len() as u64
    }

    fn read_exact_at(&self, at: u64, bytes: &mut [u8]) -> std::io::Result<()> {
        std::io::Read::read_exact(&mut &self.0[at as usize..], bytes)
    }
}

#[devkit::test]
fn reads_rows_then_only_new_and_changed_ones() {
    let path = db();
    let d = driver(path.clone());
    let mut state = RowState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    let rows = lines(&first);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["b"], json!({"blob_hex": "00ff"}));
    let m = first.material.as_ref().unwrap();
    let cursor = (m.cursor_at)(material_bytes(m).len()).unwrap();
    assert_eq!(cursor["max_rowid"], json!(2));

    let c = Connection::open(&path).unwrap();
    c.execute_batch("UPDATE t SET n = 0 WHERE id = 'b'; INSERT INTO t VALUES ('c', 5, NULL);")
        .unwrap();
    let next = d.poll(NOW, &cursor, &mut state).unwrap();
    let rows = lines(&next);
    assert_eq!(
        rows.iter().map(|r| r["id"].clone()).collect::<Vec<_>>(),
        vec![json!("b"), json!("c")],
        "the changed row and the new row; the unchanged row is left out"
    );
}

#[devkit::test]
fn a_restart_with_rebuilt_memory_stores_nothing_new() {
    let path = db();
    let d = driver(path.clone());
    let mut state = RowState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    let m = first.material.as_ref().unwrap();
    let cursor = (m.cursor_at)(material_bytes(m).len()).unwrap();
    assert_eq!(
        cursor["open"],
        json!([2]),
        "the running row travels in the cursor"
    );
    assert!(m.manifest.read_at_ns.is_some());

    // A new process: the state comes back from the stored part.
    let mut rebuilt = RowState::default();
    rebuilt.remember_rows(m.id, &material_bytes(m));
    assert!(state.hashes.is_empty(), "unconfirmed hashes stay held");
    let again = d.poll(NOW, &cursor, &mut rebuilt).unwrap();
    assert!(
        again.material.is_none(),
        "the start-up full pass finds every row already stored: no new part"
    );

    // The open row closes: read by rowid, though it no longer matches.
    Connection::open(&path)
        .unwrap()
        .execute_batch("UPDATE t SET n = 7 WHERE id = 'b'")
        .unwrap();
    let closed = d
        .poll(NOW, &again.cursor_without_material, &mut rebuilt)
        .unwrap();
    assert_eq!(lines(&closed)[0]["n"], json!(7));
    let s = closed.material.as_ref().unwrap();
    assert_eq!(
        (s.cursor_at)(material_bytes(s).len()).unwrap()["open"],
        Value::Null
    );
}

/// A finished row changed while Sinex was down (Atuin's soft
/// delete) is read on the first poll after the restart, though the
/// rebuilt state is not empty and the row is outside the open window.
#[devkit::test]
fn a_row_changed_while_down_is_read_after_the_restart() {
    let path = db();
    let d = driver(path.clone());
    let mut state = RowState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    let m = first.material.as_ref().unwrap();
    let cursor = (m.cursor_at)(material_bytes(m).len()).unwrap();
    Connection::open(&path)
        .unwrap()
        .execute_batch("UPDATE t SET n = 9 WHERE id = 'a'")
        .unwrap();
    let mut rebuilt = RowState::default();
    rebuilt.remember_rows(m.id, &material_bytes(m));
    let after = d.poll(NOW, &cursor, &mut rebuilt).unwrap();
    let rows = lines(&after);
    assert_eq!(rows.len(), 1, "only the changed row");
    assert_eq!(
        (rows[0]["id"].clone(), rows[0]["n"].clone()),
        (json!("a"), json!(9))
    );
    let quiet = d
        .poll(
            NOW,
            &after
                .material
                .as_ref()
                .map_or(after.cursor_without_material.clone(), |m| {
                    (m.cursor_at)(material_bytes(m).len()).unwrap()
                }),
            &mut rebuilt,
        )
        .unwrap();
    assert!(quiet.material.is_none(), "later polls are not full passes");
}

#[devkit::test]
fn reading_orders_only_grow() {
    let path = db();
    let d = driver(path.clone());
    let mut state = RowState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    let m = first.material.as_ref().unwrap();
    let (a, b) = (
        (m.reading_order)(m.records[0].0),
        (m.reading_order)(m.records[1].0),
    );
    assert!(b > a, "later in one snapshot is newer");
    let cursor = (m.cursor_at)(material_bytes(m).len()).unwrap();
    let c = Connection::open(&path).unwrap();
    c.execute_batch("UPDATE t SET n = 7 WHERE id = 'a';")
        .unwrap();
    // A full pass reads every row again; force one by forgetting.
    let next = d.poll(NOW, &cursor, &mut RowState::default()).unwrap();
    let n = next.material.as_ref().unwrap();
    assert!(
        (n.reading_order)(0) > b,
        "a later poll is newer than anything before"
    );
}

#[devkit::test]
fn locked_rollback_spill_is_unavailable_until_rollback() {
    let path = db();
    let holder = Connection::open(&path).unwrap();
    holder
        .execute_batch(
            "PRAGMA journal_mode=DELETE; PRAGMA cache_size=5; PRAGMA cache_spill=ON; DELETE FROM t;
        WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<200)
        INSERT INTO t SELECT 'committed', x, zeroblob(4000) FROM n;
        BEGIN EXCLUSIVE; UPDATE t SET id='UNCOMMITTED';",
        )
        .unwrap();
    let d = driver(path);
    let mut state = RowState::default();
    let a = d.poll(NOW, &Value::Null, &mut state).unwrap();
    assert!(
        a.observation.unavailable.is_some(),
        "locked source must not expose spilled uncommitted pages"
    );
    assert!(a.material.is_none());
    assert_eq!(a.cursor_without_material, Value::Null);
    assert!(state.is_empty());
    holder.execute_batch("ROLLBACK").unwrap();
    let after = d.poll(NOW, &Value::Null, &mut state).unwrap();
    let rows = lines(&after);
    assert_eq!(rows.len(), 200);
    assert!(rows.iter().all(|r| r["id"] == "committed"));
}

#[devkit::test]
fn failed_poll_retries_same_material_before_reading_source_changes() {
    let path = db();
    let mut d = driver(path.clone());
    d.table.changes = Changes::InPlace {
        mutable: "n = -1",
        full_pass_secs: 0,
    };
    let mut state = RowState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    let first_material = first.material.as_ref().unwrap();
    let original = lines(&first);
    let unchanged_retry = d.poll(NOW, &Value::Null, &mut state).unwrap();
    assert_eq!(
        unchanged_retry.material.as_ref().unwrap().id,
        first_material.id
    );
    assert_eq!(lines(&unchanged_retry), original);
    Connection::open(&path)
        .unwrap()
        .execute_batch("UPDATE t SET n=99;")
        .unwrap();
    let retry = d.poll(NOW, &Value::Null, &mut state).unwrap();
    assert_eq!(retry.material.as_ref().unwrap().id, first_material.id);
    assert_eq!(lines(&retry), original);
    let end = first_material.records.last().unwrap().1;
    let committed = (first_material.cursor_at)(end).unwrap();
    let changed = d.poll(NOW, &committed, &mut state).unwrap();
    assert!(lines(&changed).iter().all(|r| r["n"] == 99));
}

#[devkit::test]
fn missing_column_is_named() {
    let mut d = driver(db());
    d.table.required = &["id", "nope"];
    let a = d.poll(NOW, &Value::Null, &mut RowState::default()).unwrap();
    assert_eq!(
        a.observation.unavailable.as_deref(),
        Some("table t has no column nope")
    );
}

#[devkit::test]
fn wal_reads_committed_rows_while_writer_has_uncommitted_changes() {
    let path = db();
    let writer = Connection::open(&path).unwrap();
    writer.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; INSERT INTO t VALUES ('wal-committed',3,NULL); BEGIN IMMEDIATE; UPDATE t SET id='uncommitted';").unwrap();
    let d = driver(path);
    let a = d.poll(NOW, &Value::Null, &mut RowState::default()).unwrap();
    assert!(a.observation.unavailable.is_none());
    let rows = lines(&a);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[2]["id"], "wal-committed");
    assert!(rows.iter().all(|r| r["id"] != "uncommitted"));
    let manifest = &a.material.as_ref().unwrap().manifest;
    assert_eq!(manifest.detail("wal_index"), &Value::Null);
    writer.execute_batch("ROLLBACK").unwrap();
}

#[devkit::test]
fn missing_database_stays_unavailable_without_creating_a_file() {
    let path = db().with_file_name("absent.db");
    let a = driver(path.clone())
        .poll(NOW, &Value::Null, &mut RowState::default())
        .unwrap();
    assert!(a.observation.unavailable.is_some());
    assert!(a.material.is_none());
    assert_eq!(a.cursor_without_material, Value::Null);
    assert!(!path.exists());
}

#[devkit::test]
fn a_read_stays_on_its_committed_view_and_the_next_read_sees_wal_commits() {
    let path = db();
    let writer = Connection::open(&path).unwrap();
    writer
        .execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;")
        .unwrap();
    let (read, private) = open_for_read(&path).unwrap();
    assert!(private.is_none(), "a running writer's shared index is used");
    let n = |connection: &Connection| {
        connection
            .query_row("SELECT n FROM t WHERE id='a'", [], |r| r.get::<_, i64>(0))
            .unwrap()
    };
    assert_eq!(n(&read), 1);
    writer
        .execute_batch("UPDATE t SET n=99 WHERE id='a'")
        .unwrap();
    assert_eq!(n(&read), 1, "rows stay on the view the read began with");
    drop(read);
    assert_eq!(n(&open_for_read(&path).unwrap().0), 99);
}

fn appended(path: PathBuf) -> SqliteRows {
    Table {
        changes: Changes::Appended,
        ..TABLE
    }
    .at(path, "h".into())
}

fn end_cursor(a: &Acquired) -> Value {
    match &a.material {
        Some(m) => (m.cursor_at)(material_bytes(m).len()).unwrap(),
        None => a.cursor_without_material.clone(),
    }
}

fn insert(path: &std::path::Path, rows: usize) {
    Connection::open(path)
        .unwrap()
        .execute(
            "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<?1)
             INSERT INTO t SELECT 'new', x, NULL FROM n",
            [rows as i64],
        )
        .unwrap();
}

#[devkit::test]
fn an_appended_table_is_read_a_page_at_a_time() {
    let path = db();
    insert(&path, ROWS_PER_PART + 1);
    let d = appended(path.clone());
    let mut state = RowState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    assert_eq!(
        first.material.as_ref().unwrap().records.len(),
        ROWS_PER_PART
    );
    let cursor = end_cursor(&first);
    assert_eq!(cursor["max_rowid"], json!(ROWS_PER_PART));
    let second = d.poll(NOW, &cursor, &mut state).unwrap();
    let rows = lines(&second);
    assert_eq!(rows.len(), 3, "the next page continues after the first");
    assert_eq!(rows[0]["_rowid"], json!(ROWS_PER_PART + 1));
    let cursor = end_cursor(&second);
    assert_eq!(cursor["max_rowid"], json!(ROWS_PER_PART + 3));
    let quiet = d.poll(NOW, &cursor, &mut state).unwrap();
    assert!(quiet.material.is_none());
    assert_eq!(
        quiet.cursor_without_material["max_rowid"],
        json!(ROWS_PER_PART + 3)
    );
}

#[devkit::test]
fn an_appended_table_remembers_nothing_but_its_cursor() {
    let path = db();
    let d = appended(path.clone());
    let mut state = RowState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    assert!(first.memory.is_none(), "no row memory is saved");
    assert_eq!(lines(&first).len(), 2);
    let cursor = end_cursor(&first);
    assert_eq!(cursor["open"], Value::Null, "no row is open");
    let quiet = d.poll(NOW, &cursor, &mut state).unwrap();
    assert!(quiet.material.is_none());
    assert!(state.is_empty(), "no row hashes are kept");

    // A new process with no memory reads on from the cursor: no full pass,
    // so a row changed behind the cursor is not read again.
    Connection::open(&path)
        .unwrap()
        .execute_batch("UPDATE t SET n = 9 WHERE id = 'a'")
        .unwrap();
    insert(&path, 1);
    let mut rebuilt = RowState::default();
    let after = d.poll(NOW, &cursor, &mut rebuilt).unwrap();
    let rows = lines(&after);
    assert_eq!(rows.len(), 1, "only the appended row");
    assert_eq!(rows[0]["_rowid"], json!(3));
    assert!(rebuilt.is_empty());
}

#[devkit::test]
fn an_appended_table_reads_no_history_on_a_restart() {
    let path = db();
    let mut reader = appended(path.clone())
        .reading(Default::default())
        .into_polled()
        .unwrap();
    let first = reader.poll(NOW, &Value::Null).unwrap();
    assert!(reader.history_from(&end_cursor(&first)).is_none());
    let mut changing = driver(path)
        .reading(Default::default())
        .into_polled()
        .unwrap();
    let first = changing.poll(NOW, &Value::Null).unwrap();
    assert!(changing.history_from(&end_cursor(&first)).is_some());
}

#[devkit::test]
fn a_partly_admitted_page_resumes_after_its_last_admitted_row() {
    let path = db();
    let d = appended(path);
    let mut state = RowState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    let m = first.material.as_ref().unwrap();
    let after_first = (m.cursor_at)(m.records[0].1).unwrap();
    assert_eq!(after_first["max_rowid"], json!(1));
    // The held material is offered again until its end is admitted.
    let retry = d.poll(NOW, &after_first, &mut state).unwrap();
    assert_eq!(retry.material.as_ref().unwrap().id, m.id);
}

/// A database a writer commits to continuously, read by polls in between:
/// every poll reads one committed state (rows changed in one transaction are
/// read together, at their committed values), and the polls together read
/// the writer's commits in order, missing no inserted row and taking none
/// twice.
#[devkit::test]
fn polls_read_a_continuously_committing_writer_one_commit_at_a_time() {
    const COMMITS: i64 = 300;
    let dir = std::env::temp_dir().join(format!("sinex-sqlite-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("h.db");
    let setup = Connection::open(&path).unwrap();
    setup
        .execute_batch(
            "PRAGMA journal_mode=WAL; CREATE TABLE t (id TEXT, n INTEGER, b BLOB);
             INSERT INTO t VALUES ('x', 0, NULL), ('y', 0, NULL);",
        )
        .unwrap();
    drop(setup);
    let writer = std::thread::spawn({
        let path = path.clone();
        move || {
            let c = Connection::open(&path).unwrap();
            for k in 1..=COMMITS {
                c.execute_batch(&format!(
                    "BEGIN IMMEDIATE; UPDATE t SET n = {k} WHERE id IN ('x', 'y');
                     INSERT INTO t VALUES ('r{k}', {k}, NULL); COMMIT;"
                ))
                .unwrap();
                if k % 7 == 0 {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
            }
        }
    });
    let d = Table {
        changes: Changes::InPlace {
            mutable: "0",
            full_pass_secs: 0,
        },
        ..TABLE
    }
    .at(path, "h".into());
    let mut state = RowState::default();
    let mut cursor = Value::Null;
    let mut polls: Vec<Vec<Value>> = Vec::new();
    let mut poll = |cursor: &mut Value, state: &mut RowState| {
        let a = d.poll(NOW, cursor, state).unwrap();
        match &a.material {
            Some(m) => {
                polls.push(lines(&a));
                *cursor = (m.cursor_at)(material_bytes(m).len()).unwrap();
            }
            None => *cursor = a.cursor_without_material.clone(),
        }
    };
    while !writer.is_finished() {
        poll(&mut cursor, &mut state);
    }
    writer.join().unwrap();
    poll(&mut cursor, &mut state);

    let mut last_x = -1;
    let mut inserted = std::collections::BTreeMap::new();
    for rows in &polls {
        let n_of = |id: &str| {
            rows.iter()
                .find(|r| r["id"] == id)
                .map(|r| r["n"].as_i64().unwrap())
        };
        let (x, y) = (n_of("x"), n_of("y"));
        assert_eq!(
            x, y,
            "rows changed in one commit are read together: {rows:?}"
        );
        if let Some(x) = x {
            assert!(x > last_x, "commits are read in order: {x} after {last_x}");
            last_x = x;
            let newest = rows
                .iter()
                .filter_map(|r| r["id"].as_str()?.strip_prefix('r')?.parse::<i64>().ok())
                .max();
            if let Some(newest) = newest {
                assert_eq!(newest, x, "the poll saw one commit's state");
            }
        }
        for r in rows {
            if let Some(k) = r["id"].as_str().and_then(|id| id.strip_prefix('r')) {
                let k: i64 = k.parse().unwrap();
                assert_eq!(r["n"], json!(k));
                assert!(inserted.insert(k, ()).is_none(), "r{k} read twice");
            }
        }
    }
    assert_eq!(last_x, COMMITS, "the final values are read");
    assert_eq!(
        inserted.keys().copied().collect::<Vec<_>>(),
        (1..=COMMITS).collect::<Vec<_>>(),
        "every inserted row is read once"
    );
}

#[devkit::test]
fn a_replaced_database_restarts_the_row_namespace_and_material_chain() {
    let path = db();
    let d = driver(path.clone());
    let mut state = RowState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    let m = first.material.as_ref().unwrap();
    let cursor = (m.cursor_at)(material_bytes(m).len()).unwrap();
    let old_generation = m.manifest.detail("database_generation").clone();
    let replacement = db();
    std::fs::rename(&replacement, &path).unwrap();
    let next = d.poll(NOW, &cursor, &mut state).unwrap();
    let material = next
        .material
        .as_ref()
        .expect("equal rows in a new database are captured");
    assert_eq!(lines(&next).len(), 2);
    assert_ne!(
        material.manifest.detail("database_generation"),
        &old_generation
    );
    assert_eq!(material.previous_part, None);
    assert_eq!(material.part_index, 0);
    let next_cursor = (material.cursor_at)(material_bytes(material).len()).unwrap();
    let mut restored = RowState::default();
    restored.remember_rows(material.id, &material_bytes(material));
    assert!(
        d.poll(NOW, &next_cursor, &mut restored)
            .unwrap()
            .material
            .is_none()
    );
}

#[devkit::test]
fn vacuum_keeps_the_observed_database_generation() {
    let path = db();
    let d = driver(path.clone());
    let mut state = RowState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    let m = first.material.as_ref().unwrap();
    let cursor = (m.cursor_at)(material_bytes(m).len()).unwrap();
    Connection::open(&path)
        .unwrap()
        .execute_batch("VACUUM")
        .unwrap();
    let next = d.poll(NOW, &cursor, &mut state).unwrap();
    assert!(next.material.is_none());
    assert_eq!(
        next.cursor_without_material["database_generation"],
        cursor["database_generation"]
    );
}

#[devkit::test]
fn infinite_reals_keep_their_value() {
    let path = db();
    Connection::open(&path)
        .unwrap()
        .execute_batch("CREATE TABLE r (id TEXT, n INTEGER, x REAL); INSERT INTO r VALUES ('up', 0, 1e999), ('down', 0, -1e999), ('plain', 0, 1.5);")
        .unwrap();
    let mut d = driver(path);
    d.table.name = "r";
    let rows = lines(&d.poll(NOW, &Value::Null, &mut RowState::default()).unwrap());
    assert_eq!(rows[0]["x"], json!({"real": "inf"}));
    assert_eq!(rows[1]["x"], json!({"real": "-inf"}));
    assert_eq!(rows[2]["x"], json!(1.5));
}

/// The driver of `db()` with a full pass at every poll.
fn full_passes(path: PathBuf) -> SqliteRows {
    Table {
        changes: Changes::InPlace {
            mutable: "n = -1",
            full_pass_secs: 0,
        },
        ..TABLE
    }
    .at(path, "h".into())
}

fn admitted(read: &Acquired) -> Value {
    let m = read.material.as_ref().unwrap();
    (m.cursor_at)(material_bytes(m).len()).unwrap()
}

/// A row deleted from the provider's database is reported by the next
/// completed full pass, located where its line was stored, and by nothing
/// else: a read that is not a full pass infers nothing, and after the
/// removal is admitted, or after a restart, no pass reports it again.
#[devkit::test]
fn a_deleted_row_is_removed_by_a_full_pass_and_only_once() {
    let path = db();
    let incremental = driver(path.clone());
    let full = full_passes(path.clone());
    let mut state = RowState::default();
    let first = incremental.poll(NOW, &Value::Null, &mut state).unwrap();
    let stored = first.material.as_ref().unwrap();
    let first_bytes = material_bytes(stored);
    let cursor = admitted(&first);
    assert_eq!(cursor["open"], json!([2]));
    state.release_admitted(&cursor);

    // The open row, rowid 2, is deleted outright.
    Connection::open(&path)
        .unwrap()
        .execute_batch("DELETE FROM t WHERE id = 'b'")
        .unwrap();
    let sparse = incremental.poll(NOW, &cursor, &mut state).unwrap();
    assert!(
        sparse.material.is_none(),
        "a read of new and open rows says nothing about a missing row"
    );
    let cursor = sparse.cursor_without_material;

    let pass = full.poll(NOW, &cursor, &mut state).unwrap();
    let m = pass.material.as_ref().unwrap();
    assert!(m.records.is_empty(), "no row changed");
    assert_eq!(m.manifest.records, Some(vec![]));
    assert_eq!(
        m.removed,
        vec![RecordLocation {
            material: stored.id,
            record_offset: stored.records[1].0 as u64
        }]
    );
    let pass_bytes = material_bytes(m);
    assert_eq!(
        pass_bytes, b"{\"_full_pass\":{\"rows\":1,\"missing_rowids\":[2]}}\n",
        "the pass's own line names what it found missing"
    );
    let saved = SavedBytes(&pass_bytes);
    assert!(
        recorded_removals(&m.manifest, &saved, Some(saved.length() - 1))
            .unwrap()
            .is_empty(),
        "an incomplete committed prefix cannot establish withdrawal"
    );
    assert_eq!(
        recorded_removals(&m.manifest, &saved, Some(saved.length())).unwrap(),
        vec![2]
    );
    let unreadable = SavedBytes(b"{\"_full_pass\":{\"missing_rowids\":[2,null]}}\n");
    assert!(recorded_removals(&m.manifest, &unreadable, None).is_err());
    let after = admitted(&pass);
    assert_eq!(
        after["open"],
        Value::Null,
        "the deleted row is no longer open"
    );
    let pass_id = m.id;

    // Not admitted yet: the same material is offered again, not a second one.
    let retried = full.poll(NOW, &cursor, &mut state).unwrap();
    assert_eq!(retried.material.as_ref().unwrap().id, pass_id);
    state.release_admitted(&after);
    assert!(
        full.poll(NOW, &after, &mut state)
            .unwrap()
            .material
            .is_none(),
        "the next full pass has nothing to report"
    );

    // A restart restores the parts newest first; the row stays forgotten.
    let mut restarted = RowState::default();
    restarted.remember_rows(pass_id, &pass_bytes);
    restarted.remember_rows(stored.id, &first_bytes);
    restarted.restored();
    assert!(
        full.poll(NOW, &after, &mut restarted)
            .unwrap()
            .material
            .is_none(),
        "the start-up full pass reports no second removal"
    );
}

/// A full pass that cannot read the database infers no deletion.
#[devkit::test]
fn an_unavailable_database_removes_nothing() {
    let path = db();
    let full = full_passes(path.clone());
    let mut state = RowState::default();
    let first = full.poll(NOW, &Value::Null, &mut state).unwrap();
    let cursor = admitted(&first);
    state.release_admitted(&cursor);
    std::fs::rename(&path, path.with_extension("moved")).unwrap();
    let missing = full.poll(NOW, &cursor, &mut state).unwrap();
    assert!(missing.material.is_none());
    assert!(missing.observation.unavailable.is_some());
    std::fs::rename(path.with_extension("moved"), &path).unwrap();
    assert!(
        full.poll(NOW, &cursor, &mut state)
            .unwrap()
            .material
            .is_none()
    );
}

/// The saved memory keeps each row's location, and a memory saved before
/// locations were kept still restores its rows.
#[devkit::test]
fn saved_memory_restores_rows_with_and_without_locations() {
    let path = db();
    let full = full_passes(path.clone());
    let mut state = RowState::default();
    let first = full.poll(NOW, &Value::Null, &mut state).unwrap();
    let memory = first.memory.as_ref().expect("the first part saves memory");
    let cursor = admitted(&first);
    let stored = first.material.as_ref().unwrap();

    let mut restored = RowState::default();
    restored.remember_saved(&memory.bytes).unwrap();
    restored.restored();
    Connection::open(&path)
        .unwrap()
        .execute_batch("DELETE FROM t WHERE id = 'a'")
        .unwrap();
    let pass = full.poll(NOW, &cursor, &mut restored).unwrap();
    assert_eq!(
        pass.material.as_ref().unwrap().removed,
        vec![RecordLocation {
            material: stored.id,
            record_offset: 0
        }],
        "the location came back from the saved memory"
    );

    // The earlier layout: row ID and line hash only.
    let mut legacy = Vec::new();
    for (rowid, line) in [(1i64, &b"one"[..]), (2, b"two")] {
        legacy.extend_from_slice(&rowid.to_le_bytes());
        legacy.extend_from_slice(blake3::hash(line).as_bytes());
    }
    let mut old = RowState::default();
    old.remember_saved(&legacy).unwrap();
    assert!(!old.is_empty());
    assert!(old.remember_saved(&legacy[..legacy.len() - 1]).is_err());
}

/// A provider that expires its own rows: a row gone from a full pass is
/// forgotten and nothing is recorded for it.
#[devkit::test]
fn a_row_the_provider_expired_is_not_reported_removed() {
    let path = db();
    let expiring = Table {
        changes: Changes::InPlaceWithExpiry {
            mutable: "n = -1",
            full_pass_secs: 0,
        },
        ..TABLE
    }
    .at(path.clone(), "h".into());
    let mut state = RowState::default();
    let first = expiring.poll(NOW, &Value::Null, &mut state).unwrap();
    let cursor = admitted(&first);
    state.release_admitted(&cursor);
    Connection::open(&path)
        .unwrap()
        .execute_batch("DELETE FROM t WHERE id = 'a'")
        .unwrap();
    let pass = expiring.poll(NOW, &cursor, &mut state).unwrap();
    assert!(pass.material.is_none(), "expiry stores nothing");
    assert_eq!(state.hashes.len(), 1, "the expired row is forgotten");
}

#[devkit::test]
fn a_new_device_number_for_the_same_file_keeps_the_generation() {
    // btrfs gives a file system a new device number on each mount; a cursor
    // written under an earlier boot named its generation by that number.
    let path = db();
    let d = driver(path.clone());
    let mut state = RowState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    let m = first.material.as_ref().unwrap();
    let mut cursor = (m.cursor_at)(material_bytes(m).len()).unwrap();
    state.release_admitted(&cursor);
    use std::os::unix::fs::MetadataExt;
    let inode = std::fs::metadata(&path).unwrap().ino();
    let earlier_boot = format!("fixture-host:35:{inode}");
    cursor["database_generation"] = json!(earlier_boot);
    cursor.as_object_mut().unwrap().remove("database_file");
    let next = d.poll(NOW, &cursor, &mut state).unwrap();
    assert!(next.material.is_none(), "the same file is not read again");
    assert_eq!(
        next.cursor_without_material["database_generation"],
        json!(earlier_boot)
    );
    assert!(next.cursor_without_material["database_file"].is_string());

    // Once the file is recorded, the generation follows it, whatever its
    // device number was.
    let again = d
        .poll(NOW, &next.cursor_without_material, &mut state)
        .unwrap();
    assert!(again.material.is_none());
    assert_eq!(
        again.cursor_without_material["database_generation"],
        json!(earlier_boot)
    );
}

#[devkit::test]
fn a_generation_is_minted_not_derived_from_the_file() {
    let path = db();
    let d = driver(path.clone());
    let first = d.poll(NOW, &Value::Null, &mut RowState::default()).unwrap();
    let generation = first
        .material
        .as_ref()
        .unwrap()
        .manifest
        .detail("database_generation")
        .clone();
    use std::os::unix::fs::MetadataExt;
    let metadata = std::fs::metadata(&path).unwrap();
    let generation = generation.as_str().unwrap();
    assert!(!generation.contains(&metadata.ino().to_string()));
    // A fresh reader of the same file, with no cursor, starts its own.
    let other = d.poll(NOW, &Value::Null, &mut RowState::default()).unwrap();
    assert_ne!(
        other
            .material
            .as_ref()
            .unwrap()
            .manifest
            .detail("database_generation")
            .as_str(),
        Some(generation)
    );
}

/// The files of a WAL database whose provider stopped without a checkpoint:
/// the main file, and a `-wal` holding committed frames followed by
/// uncommitted ones a large transaction spilled, with no `-shm`.
fn stopped_wal_database() -> PathBuf {
    let path = db();
    let writer = Connection::open(&path).unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; PRAGMA cache_size=2;
             INSERT INTO t VALUES ('wal-committed', 3, NULL);
             BEGIN;
             WITH RECURSIVE k(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM k WHERE x<200)
             INSERT INTO t SELECT 'uncommitted', x, randomblob(4000) FROM k;",
        )
        .unwrap();
    let stopped = std::env::temp_dir()
        .join(format!("sinex-sqlite-stopped-{}", uuid::Uuid::now_v7()))
        .join("h.db");
    std::fs::create_dir_all(stopped.parent().unwrap()).unwrap();
    for suffix in ["", "-wal"] {
        std::fs::copy(
            LogFacts::sibling(&path, suffix),
            LogFacts::sibling(&stopped, suffix),
        )
        .unwrap();
    }
    writer.execute_batch("ROLLBACK").unwrap();
    let wal = std::fs::metadata(LogFacts::sibling(&stopped, "-wal")).unwrap();
    assert!(
        wal.len() > 200 * 4000,
        "the uncommitted transaction spilled into the WAL"
    );
    stopped
}

/// Makes the database's directory and files read-only, as the daemon sees a
/// provider's data directory, and restores them on drop.
struct ReadOnly(PathBuf);

impl ReadOnly {
    fn set(path: &std::path::Path, file: u32, dir: u32) {
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &std::path::Path, m| {
            if p.exists() {
                std::fs::set_permissions(p, std::fs::Permissions::from_mode(m)).unwrap();
            }
        };
        let parent = path.parent().unwrap();
        if dir != 0o555 {
            mode(parent, dir);
        }
        for suffix in ["", "-wal"] {
            mode(&LogFacts::sibling(path, suffix), file);
        }
        if dir == 0o555 {
            mode(parent, dir);
        }
    }

    fn new(path: &std::path::Path) -> Self {
        Self::set(path, 0o444, 0o555);
        Self(path.to_path_buf())
    }
}

impl Drop for ReadOnly {
    fn drop(&mut self) {
        Self::set(&self.0, 0o644, 0o755);
    }
}

fn file_bytes_and_facts(path: &std::path::Path) -> (Vec<Vec<u8>>, LogFacts) {
    let bytes = ["", "-wal"]
        .iter()
        .map(|s| std::fs::read(LogFacts::sibling(path, s)).unwrap())
        .collect();
    (bytes, LogFacts::of(path).unwrap())
}

#[devkit::test]
fn a_stopped_providers_wal_is_read_with_a_private_index_without_writing() {
    let path = stopped_wal_database();
    let guard = ReadOnly::new(&path);
    // The deployed ACL leaves the log writable to the reader, so SQLite
    // could write it if it tried; the directory and main file stay read-only.
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            LogFacts::sibling(&path, "-wal"),
            std::fs::Permissions::from_mode(0o644),
        )
        .unwrap();
    }
    let before = file_bytes_and_facts(&path);
    assert!(LogFacts::needs_private_index(&path));
    // The shared index cannot be created beside the database.
    assert!(open_shared(&path).is_err());

    let a = driver(path.clone())
        .poll(NOW, &Value::Null, &mut RowState::default())
        .unwrap();
    assert!(a.observation.unavailable.is_none(), "{:?}", a.observation);
    let ids: Vec<Value> = lines(&a).iter().map(|r| r["id"].clone()).collect();
    assert_eq!(ids, [json!("a"), json!("b"), json!("wal-committed")]);
    let manifest = &a.material.as_ref().unwrap().manifest;
    assert_eq!(manifest.detail("wal_index"), &json!("private"));

    assert!(!LogFacts::sibling(&path, "-shm").exists());
    assert_eq!(file_bytes_and_facts(&path), before, "nothing was written");
    drop(guard);
}

#[devkit::test]
fn a_stopped_providers_wal_resumes_once_from_the_saved_position() {
    let path = stopped_wal_database();
    let d = appended(path.clone());
    let guard = ReadOnly::new(&path);
    let first = d.poll(NOW, &Value::Null, &mut RowState::default()).unwrap();
    assert_eq!(lines(&first).len(), 3);
    let saved = end_cursor(&first);

    // A restart: no reader state, only the saved cursor.
    let again = d.poll(NOW, &saved, &mut RowState::default()).unwrap();
    assert!(again.observation.unavailable.is_none());
    assert!(again.material.is_none(), "nothing is read twice");
    drop(guard);

    // The provider runs once more, commits a row and stops without a
    // checkpoint, its index removed.
    let writer = Connection::open(&path).unwrap();
    writer
        .set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
            true,
        )
        .unwrap();
    writer
        .execute_batch("PRAGMA wal_autocheckpoint=0; INSERT INTO t VALUES ('later', 4, NULL);")
        .unwrap();
    drop(writer);
    std::fs::remove_file(LogFacts::sibling(&path, "-shm")).unwrap();
    let guard = ReadOnly::new(&path);
    let next = d.poll(NOW, &saved, &mut RowState::default()).unwrap();
    let rows = lines(&next);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], "later");
    assert_eq!(
        next.material.as_ref().unwrap().manifest.detail("wal_index"),
        &json!("private")
    );
    drop(guard);
}

#[devkit::test]
fn a_commit_changes_the_log_facts_a_private_read_compares() {
    let path = stopped_wal_database();
    let before = LogFacts::of(&path).unwrap();
    assert_eq!(LogFacts::of(&path).unwrap(), before);
    let writer = Connection::open(&path).unwrap();
    writer
        .execute_batch("PRAGMA wal_autocheckpoint=0; INSERT INTO t VALUES ('later', 4, NULL);")
        .unwrap();
    assert_ne!(LogFacts::of(&path).unwrap(), before);
}

#[devkit::test]
fn staged_wal_preserves_committed_rows_and_leaves_the_writer_untouched() {
    let path = db().canonicalize().unwrap();
    let writer = Connection::open(&path).unwrap();
    writer.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; INSERT INTO t VALUES ('committed',3,NULL); BEGIN IMMEDIATE; UPDATE t SET id='pending';").unwrap();
    let access = crate::input::InputAccess::within(vec![path.parent().unwrap().to_owned()]);
    let mut state = RowState {
        access,
        ..Default::default()
    };
    let acquired = driver(path.clone())
        .poll(NOW, &Value::Null, &mut state)
        .unwrap();
    let rows = lines(&acquired);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[2]["id"], "committed");
    assert!(rows.iter().all(|row| row["id"] != "pending"));
    writer.execute_batch("ROLLBACK").unwrap();
    drop(writer);
    std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

#[devkit::test]
fn confined_database_never_follows_a_link_to_a_log() {
    let path = db().canonicalize().unwrap();
    let access = crate::input::InputAccess::within(vec![path.parent().unwrap().to_owned()]);
    std::os::unix::fs::symlink(&path, LogFacts::sibling(&path, "-wal")).unwrap();
    assert!(DatabaseInput::open(&path, &access).is_err());
    std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

#[devkit::test]
fn confined_exclusive_reader_skips_unchanged_files_and_refuses_spills() {
    let path = db().canonicalize().unwrap();
    let writer = Connection::open(&path).unwrap();
    writer
        .execute_batch(
            "PRAGMA locking_mode=EXCLUSIVE; PRAGMA journal_mode=PERSIST;
         PRAGMA cache_size=5; PRAGMA cache_spill=ON;
         WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<200)
         INSERT INTO t SELECT 'committed', x, zeroblob(4000) FROM n;",
        )
        .unwrap();
    let d = driver(path.clone());
    let mut state = RowState {
        access: crate::input::InputAccess::within(vec![path.parent().unwrap().to_owned()]),
        ..Default::default()
    };
    let cursor = admitted(&d.poll(NOW, &Value::Null, &mut state).unwrap());
    let unchanged = d.poll(NOW, &cursor, &mut state).unwrap();
    assert!(unchanged.material.is_none());
    let cursor = unchanged.cursor_without_material;
    let (_, files) = state.unchanged.as_ref().unwrap();
    assert!(
        DatabaseInput::open_changed(&path, &state.access, Some(files))
            .unwrap()
            .is_none()
    );
    writer
        .execute_batch("BEGIN EXCLUSIVE; UPDATE t SET id='pending';")
        .unwrap();
    let blocked = d.poll(NOW, &cursor, &mut state).unwrap();
    assert!(
        blocked
            .observation
            .unavailable
            .unwrap()
            .contains("active rollback journal")
    );
    assert!(blocked.material.is_none());
    assert_eq!(blocked.cursor_without_material, cursor);
    writer
        .execute_batch("ROLLBACK; INSERT INTO t VALUES ('later',3,NULL)")
        .unwrap();
    let later = d.poll(NOW, &cursor, &mut state).unwrap();
    assert_eq!(lines(&later).len(), 1);
    assert_eq!(lines(&later)[0]["id"], "later");
    assert_eq!(
        admitted(&later)["database_generation"],
        cursor["database_generation"]
    );
    drop(writer);
    let journal = LogFacts::sibling(&path, "-journal");
    std::fs::write(&journal, [0, 1, 2, 3, 4, 5, 6, 7]).unwrap();
    assert!(DatabaseInput::open(&path, &state.access).is_err());
    std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

/// A log that is copied into the database between two looks changes both
/// files and no row. What it held and was not read yet is still read once.
#[devkit::test]
fn a_checkpoint_between_two_reads_neither_loses_nor_repeats_rows() {
    let path = db();
    let writer = Connection::open(&path).unwrap();
    writer
        .execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
             INSERT INTO t VALUES ('log', 3, NULL);",
        )
        .unwrap();
    let checkpoint = || {
        let busy: i64 = writer
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))
            .unwrap();
        assert_eq!(busy, 0, "the whole log was copied");
    };
    let d = driver(path.clone());
    let mut state = RowState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    assert_eq!(
        lines(&first)
            .iter()
            .map(|r| r["id"].clone())
            .collect::<Vec<_>>(),
        ["a", "b", "log"]
    );
    let cursor = admitted(&first);
    state.release_admitted(&cursor);

    checkpoint();
    let quiet = d.poll(NOW, &cursor, &mut state).unwrap();
    assert!(quiet.material.is_none(), "the rows were read from the log");

    writer
        .execute_batch("INSERT INTO t VALUES ('later', 4, NULL)")
        .unwrap();
    checkpoint();
    let next = d
        .poll(NOW, &quiet.cursor_without_material, &mut state)
        .unwrap();
    let rows = lines(&next);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], json!("later"));
}

/// SQLite gives a deleted last row's ID to the next row. A read of later
/// rows cannot see that; the next full pass reads the new row in its place.
#[devkit::test]
fn a_row_that_takes_a_deleted_rows_id_is_read_by_the_next_full_pass() {
    let path = db();
    let writer = Connection::open(&path).unwrap();
    writer
        .execute_batch("UPDATE t SET n = 2 WHERE id = 'b'")
        .unwrap();
    let incremental = driver(path.clone());
    let mut state = RowState::default();
    let first = incremental.poll(NOW, &Value::Null, &mut state).unwrap();
    let cursor = admitted(&first);
    state.release_admitted(&cursor);
    writer
        .execute_batch("DELETE FROM t WHERE id = 'b'; INSERT INTO t VALUES ('new', 5, NULL);")
        .unwrap();
    let id: i64 = writer
        .query_row("SELECT rowid FROM t WHERE id = 'new'", [], |r| r.get(0))
        .unwrap();
    assert_eq!(id, 2, "the case under test");

    let between = incremental.poll(NOW, &cursor, &mut state).unwrap();
    assert!(between.material.is_none());
    let pass = full_passes(path)
        .poll(NOW, &between.cursor_without_material, &mut state)
        .unwrap();
    let rows = lines(&pass);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (&rows[0]["id"], &rows[0]["_rowid"]),
        (&json!("new"), &json!(2))
    );
}

/// An added column travels with every row read after it. A required column
/// that is gone makes the table unreadable and keeps the position.
#[devkit::test]
fn a_changed_table_is_read_with_its_new_columns_or_reported() {
    let path = db();
    let writer = Connection::open(&path).unwrap();
    let d = driver(path);
    let mut state = RowState::default();
    let cursor = admitted(&d.poll(NOW, &Value::Null, &mut state).unwrap());
    state.release_admitted(&cursor);

    writer
        .execute_batch(
            "ALTER TABLE t ADD COLUMN added TEXT DEFAULT 'x';
             INSERT INTO t VALUES ('c', 5, NULL, 'y');",
        )
        .unwrap();
    let wider = d.poll(NOW, &cursor, &mut state).unwrap();
    let rows = lines(&wider);
    let c = rows.iter().find(|r| r["id"] == "c").expect("the new row");
    assert_eq!(c["added"], json!("y"));
    let cursor = admitted(&wider);
    state.release_admitted(&cursor);

    writer
        .execute_batch(
            "ALTER TABLE t RENAME COLUMN n TO m; INSERT INTO t VALUES ('d', 6, NULL, 'z');",
        )
        .unwrap();
    let refused = d.poll(NOW, &cursor, &mut state).unwrap();
    assert_eq!(
        refused.observation.unavailable.as_deref(),
        Some("table t has no column n")
    );
    assert!(refused.material.is_none());
    assert_eq!(refused.cursor_without_material, cursor);

    writer
        .execute_batch("ALTER TABLE t RENAME COLUMN m TO n")
        .unwrap();
    let back = d.poll(NOW, &cursor, &mut state).unwrap();
    assert!(lines(&back).iter().any(|r| r["id"] == "d"));
}

#[devkit::test]
fn an_appended_table_follows_only_rows_committed_after_first_sight() {
    let path = db();
    let mut d = driver(path.clone());
    let mut state = RowState::default();
    assert!(d.follow_from(&state.access).unwrap().is_none());
    d.table.changes = Changes::Appended;
    let c = Connection::open(&path).unwrap();
    c.execute_batch("PRAGMA journal_mode=WAL; INSERT INTO t VALUES ('c',3,NULL); BEGIN; INSERT INTO t VALUES ('d',4,NULL)").unwrap();
    let start = d.follow_from(&state.access).unwrap().unwrap();
    assert_eq!(start["max_rowid"], 3);
    c.execute_batch("COMMIT").unwrap();
    drop(c);
    let next = d.poll(NOW, &start, &mut state).unwrap();
    let rows = lines(&next);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], "d");
    let material = next.material.unwrap();
    let admitted = (material.cursor_at)(material_bytes(&material).len()).unwrap();
    assert_eq!(
        admitted["database_generation"],
        start["database_generation"]
    );
    assert!(
        d.poll(NOW, &admitted, &mut RowState::default())
            .unwrap()
            .material
            .is_none()
    );
    d.path = db();
    let replaced = d.poll(NOW, &admitted, &mut RowState::default()).unwrap();
    assert!(replaced.material.is_none());
    assert_eq!(replaced.cursor_without_material, admitted);
}
