use super::*;
use crate::sources::fields::WEBKIT_EPOCH_OFFSET_US;
use rusqlite::Connection;
use serde_json::json;
use sinex_source_core::drivers::sqlite_rows::{RowState, SqliteRows};
use sinex_source_core::test_support::NOW;

const NOW_WEBKIT: i64 = 13_370_000_000_000_000;

fn history() -> PathBuf {
    let dir = std::env::temp_dir().join(format!("sinex-chromium-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(dir.join("Default")).unwrap();
    std::fs::create_dir_all(dir.join("Profile 7")).unwrap();
    std::fs::create_dir_all(dir.join("Crashpad")).unwrap();
    let path = dir.join("Default/History");
    let c = Connection::open(&path).unwrap();
    c.execute_batch(&format!(
        "CREATE TABLE urls (id INTEGER PRIMARY KEY, url TEXT, title TEXT, visit_count INTEGER, typed_count INTEGER, last_visit_time INTEGER, hidden INTEGER);
         CREATE TABLE visits (id INTEGER PRIMARY KEY, url INTEGER, visit_time INTEGER, from_visit INTEGER, transition INTEGER, segment_id INTEGER, visit_duration INTEGER, opener_visit INTEGER);
         INSERT INTO urls VALUES (1, 'https://a.example/', 'A', 2, 1, {NOW_WEBKIT}, 0), (2, 'https://b.example/', '', 0, 0, 0, 1);
         INSERT INTO visits VALUES (10, 1, {NOW_WEBKIT}, 0, 805306369, 0, 0, 0), (11, 1, {}, 10, 0, 0, 1500000, 3);",
        NOW_WEBKIT + 1
    ))
    .unwrap();
    std::fs::copy(&path, dir.join("Profile 7/History")).unwrap();
    path
}

fn rows(d: &SqliteRows) -> (Vec<Map<String, Value>>, sinex_model::Manifest) {
    let a = d.poll(NOW, &Value::Null, &mut RowState::default()).unwrap();
    let m = a.material.unwrap();
    let sinex_source_core::drivers::StoredBytes::FramedFile(file) = m.stored.as_ref().unwrap()
    else {
        panic!("rows use staged bytes")
    };
    use std::os::unix::fs::FileExt;
    let rows = m
        .records
        .iter()
        .map(|(s, e)| {
            let mut bytes = vec![0; e - s];
            file.read_exact_at(&mut bytes, *s as u64).unwrap();
            serde_json::from_slice(&bytes).unwrap()
        })
        .collect();
    (rows, m.manifest)
}

fn context(manifest: &sinex_model::Manifest) -> RecordContext<'_> {
    RecordContext {
        location: None,
        manifest,
        member: None,
    }
}

#[devkit::test]
fn visits_carry_their_url_and_unknown_times_stay_unknown() {
    let path = history();
    let (rows, manifest) = rows(&VISIT_TABLE.at(path, "h".into()));
    let cx = context(&manifest);
    let open = VisitParser.parse(&rows[0], &cx).unwrap();
    assert!(open[0].profile.ends_with("/Default"));
    assert_eq!(open[0].url.as_deref(), Some("https://a.example/"));
    assert_eq!(open[0].title.as_deref(), Some("A"));
    assert_eq!((open[0].from_visit, open[0].duration_us), (None, None));
    assert_eq!(
        open[0].visited_at.unix_ns(),
        i128::from(NOW_WEBKIT - WEBKIT_EPOCH_OFFSET_US) * 1000
    );
    let closed = VisitParser.parse(&rows[1], &cx).unwrap();
    assert_eq!(
        (closed[0].from_visit, closed[0].duration_us),
        (Some(10), Some(1_500_000))
    );
    assert_eq!(closed[0].extra.get("opener_visit"), Some(&json!(3)));
    assert!(!closed[0].extra.contains_key("rowid"));
}

#[devkit::test]
fn urls_read_counts_and_never_visited_is_unknown() {
    let path = history();
    let (rows, manifest) = rows(&URL_TABLE.at(path, "h".into()));
    let b = UrlParser.parse(&rows[1], &context(&manifest)).unwrap();
    assert_eq!(b[0].last_visited_at, None);
    assert_eq!(b[0].title, None);
    assert!(b[0].hidden);
}

#[devkit::test]
fn profiles_are_named_from_their_path() {
    assert_eq!(
        profile_of("/home/u/.config/google-chrome/Profile 7/History"),
        "google-chrome/Profile 7"
    );
    let path = history();
    let root = path.parent().unwrap().parent().unwrap();
    let names: Vec<String> = profiles(root, &InputAccess::Local)
        .unwrap()
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    let browser = root.file_name().unwrap().to_string_lossy();
    assert_eq!(
        names,
        vec![format!("{browser}/Default"), format!("{browser}/Profile 7")]
    );
}

#[devkit::test]
fn a_declared_history_file_keeps_the_same_profile_as_directory_discovery() {
    let path = history();
    let root = path.parent().unwrap().parent().unwrap();
    let direct = profiles(&path, &InputAccess::Local).unwrap();
    assert_eq!(direct.len(), 1);
    assert!(
        profiles(root, &InputAccess::Local)
            .unwrap()
            .contains(&direct[0])
    );
    let settings = sinex_source_core::Settings::new("fixture-host");
    let bindings = FORMAT.plan(&path, &settings).unwrap();
    assert_eq!(bindings.len(), 2);
    assert!(bindings.iter().all(|binding| binding.input == path));
}

#[devkit::test]
fn an_unreadable_profile_roster_is_an_error_instead_of_empty_coverage() {
    let missing = std::env::temp_dir().join(format!("absent-browser-{}", uuid::Uuid::now_v7()));
    assert!(
        profiles(&missing, &InputAccess::Local)
            .unwrap_err()
            .contains("absent-browser")
    );
}

#[devkit::test]
fn an_explicit_history_copy_needs_no_special_filename() {
    use sinex_model::EventPayload;
    let path = history();
    let copied = path.with_file_name("copied-history.sqlite");
    std::fs::copy(&path, &copied).unwrap();
    assert_eq!(profiles(&copied, &InputAccess::Local).unwrap()[0].1, copied);
    let (live, original) = rows(&VISIT_TABLE.at(path, "fixture-host".into()));
    let (captured, copy) = rows(&VISIT_TABLE.at(copied, "fixture-host".into()));
    assert_eq!(captured.len(), 2);
    assert_ne!(
        original.detail("database_generation"),
        copy.detail("database_generation")
    );
    // Equal native visits can overlap across captures. Reconciliation must
    // compare the native fields without merging independent generations.
    let key = |visit: &BrowserVisit| {
        visit
            .evaluate(Class::Guarded)
            .unwrap()
            .equivalence_key
            .unwrap()
    };
    assert_eq!(live.len(), captured.len());
    for (row, copied_row) in live.iter().zip(&captured) {
        let visit = VisitParser
            .parse(row, &context(&original))
            .unwrap()
            .remove(0);
        let mut restored = VisitParser
            .parse(copied_row, &context(&copy))
            .unwrap()
            .remove(0);
        assert_ne!(key(&visit), key(&restored));
        restored
            .database_generation
            .clone_from(&visit.database_generation);
        assert_eq!(visit, restored);
    }
}

#[devkit::test]
fn old_material_without_an_observed_database_generation_is_explicitly_unknown() {
    let manifest = sinex_model::Manifest::from_json(json!({"path":"browser/Default/History"}));
    let row = json!({"id":1,"visit_time":NOW_WEBKIT,"from_visit":0,"transition":0});
    assert!(
        VisitParser
            .parse(row.as_object().unwrap(), &context(&manifest))
            .is_err()
    );
}

#[devkit::test]
fn committed_wal_visits_survive_restart_and_in_place_duration_updates() {
    use sinex_model::EventPayload;
    use std::os::unix::fs::FileExt;
    let path = history();
    let writer = Connection::open(&path).unwrap();
    writer
        .execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;")
        .unwrap();
    writer
        .execute_batch(&format!(
            "INSERT INTO visits VALUES(12,1,{},11,0,0,0,0)",
            NOW_WEBKIT + 2
        ))
        .unwrap();
    let d = VISIT_TABLE.at(path, "fixture-host".into());
    let mut state = RowState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    let m = first.material.as_ref().unwrap();
    let sinex_source_core::drivers::StoredBytes::FramedFile(file) = m.stored.as_ref().unwrap()
    else {
        panic!("stored row bytes")
    };
    let mut bytes = vec![0; file.metadata().unwrap().len() as usize];
    file.read_exact_at(&mut bytes, 0).unwrap();
    let row: Map<String, Value> =
        serde_json::from_slice(&bytes[m.records[2].0..m.records[2].1]).unwrap();
    let visit = VisitParser.parse(&row, &context(&m.manifest)).unwrap();
    assert_eq!(visit[0].visit_id, 12);
    assert_eq!(visit[0].url.as_deref(), Some("https://a.example/"));
    let cursor = (m.cursor_at)(bytes.len()).unwrap();
    let mut restored = RowState::default();
    restored.remember_rows(m.id, &bytes);
    writer
        .execute_batch("BEGIN; UPDATE visits SET visit_duration=2500000 WHERE id=12")
        .unwrap();
    let unchanged = d.poll(NOW, &cursor, &mut restored).unwrap();
    assert!(
        unchanged.material.is_none(),
        "uncommitted duration is not captured"
    );
    writer.execute_batch("COMMIT").unwrap();
    let updated = d
        .poll(NOW, &unchanged.cursor_without_material, &mut restored)
        .unwrap();
    let next = updated.material.as_ref().unwrap();
    assert_eq!(next.records.len(), 1);
    let sinex_source_core::drivers::StoredBytes::FramedFile(file) = next.stored.as_ref().unwrap()
    else {
        panic!("stored row bytes")
    };
    let mut bytes = vec![0; file.metadata().unwrap().len() as usize];
    file.read_exact_at(&mut bytes, 0).unwrap();
    let row: Map<String, Value> = serde_json::from_slice(&bytes[..bytes.len() - 1]).unwrap();
    let updated = VisitParser.parse(&row, &context(&next.manifest)).unwrap();
    assert_eq!(updated[0].duration_us, Some(2_500_000));
    assert_eq!(updated[0].database_generation, visit[0].database_generation);
    let key = visit[0]
        .evaluate(Class::Guarded)
        .unwrap()
        .equivalence_key
        .unwrap();
    assert_eq!(
        updated[0].evaluate(Class::Guarded).unwrap().equivalence_key,
        Some(key)
    );
    let after = (next.cursor_at)(bytes.len()).unwrap();
    assert!(
        d.poll(NOW, &after, &mut restored)
            .unwrap()
            .material
            .is_none()
    );
}

/// A database another connection holds exclusively is unavailable for that
/// poll with SQLite's reason, and the cursor stays where it was. Once the
/// lock is released the committed snapshot is read with its native values.
#[devkit::test]
fn an_exclusively_locked_database_is_unavailable_until_the_lock_is_released() {
    use std::os::unix::fs::FileExt;
    let path = history();
    let d = VISIT_TABLE.at(path.clone(), "fixture-host".into());
    let mut state = RowState::default();
    let first = d.poll(NOW, &Value::Null, &mut state).unwrap();
    let m = first.material.as_ref().unwrap();
    let sinex_source_core::drivers::StoredBytes::FramedFile(file) = m.stored.as_ref().unwrap()
    else {
        panic!("stored row bytes")
    };
    let cursor = (m.cursor_at)(file.metadata().unwrap().len() as usize).unwrap();

    let holder = Connection::open(&path).unwrap();
    holder
        .execute_batch(&format!(
            "BEGIN EXCLUSIVE; INSERT INTO visits VALUES(12,1,{},11,805306376,0,3000000,0)",
            NOW_WEBKIT + 2
        ))
        .unwrap();
    let locked = d.poll(NOW, &cursor, &mut state).unwrap();
    assert!(locked.material.is_none());
    let reason = locked.observation.unavailable.as_deref().unwrap();
    assert!(reason.contains("database is locked"), "{reason}");
    assert_eq!(
        locked.cursor_without_material, cursor,
        "the cursor does not move"
    );

    holder.execute_batch("COMMIT").unwrap();
    let read = d.poll(NOW, &cursor, &mut state).unwrap();
    let next = read.material.as_ref().unwrap();
    let sinex_source_core::drivers::StoredBytes::FramedFile(file) = next.stored.as_ref().unwrap()
    else {
        panic!("stored row bytes")
    };
    let visits: Vec<_> = next
        .records
        .iter()
        .map(|&(start, end)| {
            let mut bytes = vec![0; end - start];
            file.read_exact_at(&mut bytes, start as u64).unwrap();
            let row: Map<String, Value> = serde_json::from_slice(&bytes).unwrap();
            VisitParser
                .parse(&row, &context(&next.manifest))
                .unwrap()
                .remove(0)
        })
        .collect();
    let committed = visits.iter().find(|visit| visit.visit_id == 12).unwrap();
    assert_eq!(
        (
            committed.from_visit,
            committed.transition,
            committed.duration_us
        ),
        (Some(11), 805_306_376, Some(3_000_000))
    );
}

#[devkit::test]
fn confined_profiles_keep_logical_names_and_refuse_linked_history() {
    let root = tempfile::tempdir().unwrap();
    // The test runner can supply TMPDIR through a /proc fd link.
    let directory = root.path().canonicalize().unwrap();
    let profile = directory.join("Default");
    std::fs::create_dir(&profile).unwrap();
    let path = profile.join("History");
    std::fs::write(&path, b"").unwrap();
    std::os::unix::fs::symlink("socket", directory.join("SingletonSocket")).unwrap();
    let mut settings = sinex_source_core::Settings::new("fixture-host");
    settings.inputs = InputAccess::within(vec![directory.clone()]);
    let bindings = FORMAT.plan(&directory, &settings).unwrap();
    assert_eq!(bindings.len(), 2);
    assert!(bindings.iter().all(|binding| binding.input == path));
    std::fs::rename(&path, profile.join("other")).unwrap();
    std::os::unix::fs::symlink("other", &path).unwrap();
    assert!(
        FORMAT
            .plan(&directory, &settings)
            .unwrap_err()
            .contains("History")
    );
}
