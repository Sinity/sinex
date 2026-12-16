use super::*;
use sinex_source_core::Reader;

fn temp() -> PathBuf {
    let d = std::env::temp_dir().join(format!("sinex-fw-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn rec(v: Value) -> Map<String, Value> {
    serde_json::from_slice(&live_stream::frame(
        Timestamp::now(),
        v.to_string().as_bytes(),
    ))
    .unwrap()
}

#[devkit::test]
fn directories_skip_declared_names_and_symlinks() {
    let root = temp();
    std::fs::create_dir_all(root.join("a/b")).unwrap();
    std::fs::create_dir_all(root.join(".git/objects")).unwrap();
    std::os::unix::fs::symlink("/", root.join("escape")).unwrap();
    let roots = Roots {
        roots: vec![root.clone()],
        skip: vec![".git".to_owned()],
        excluded_roots: vec![root.join("cache")],
    };
    std::fs::create_dir_all(root.join("cache/nested")).unwrap();
    let (dirs, _) = directories(&root, &roots);
    let mut rel: Vec<_> = dirs
        .iter()
        .map(|d| d.strip_prefix(&root).unwrap().to_owned())
        .collect();
    rel.sort();
    assert_eq!(
        rel,
        vec![PathBuf::from(""), PathBuf::from("a"), PathBuf::from("a/b")]
    );
}

#[devkit::test]
fn renames_keep_both_ends_and_odd_paths_survive() {
    let out = FileWatchParser
        .parse(
            &rec(json!({"kind": "renamed", "paths": ["/a/x", "/a/y"], "is_dir": null})),
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    let FileWatchEvent::Changed(change) = &out[0] else {
        panic!("file change")
    };
    assert_eq!(change.path.as_deref(), Some("/a/x"));
    assert_eq!(change.to.as_deref(), Some("/a/y"));
    let out = FileWatchParser
        .parse(
            &rec(json!({"kind": "created", "paths": [{"hex": "2fff"}], "is_dir": false})),
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    let FileWatchEvent::Changed(change) = &out[0] else {
        panic!("file change")
    };
    assert_eq!(
        (change.path.clone(), change.path_hex.as_deref()),
        (None, Some("2fff"))
    );
    let out = FileWatchParser
        .parse(&rec(json!({"kind": "unwatched", "paths": ["/big"], "note": "inotify watch limit reached"})), &sinex_source_core::RecordContext::none())
        .unwrap();
    let FileWatchEvent::Changed(change) = &out[0] else {
        panic!("file change")
    };
    assert_eq!(change.note.as_deref(), Some("inotify watch limit reached"));
}

#[devkit::test]
fn capture_sees_changes_including_in_new_directories() {
    let root = temp();
    let spool = temp().join("spool");
    let roots = Roots {
        roots: vec![root.clone()],
        skip: vec!["target".into()],
        excluded_roots: vec![],
    };
    let stop = std::sync::Arc::new(sinex_source_core::capture::CaptureStop::new(Some(
        Duration::from_secs(30),
    )));
    let capture_stop = stop.clone();
    let capture_spool = spool.clone();
    let capture = std::thread::spawn(move || capture_until(&roots, &capture_spool, &capture_stop));
    let mut reader = driver(spool.clone(), "fixture".into());
    let mut seen = Vec::new();
    let names = |seen: &[Value]| -> Vec<String> {
        seen.iter()
            .filter_map(|line| line["paths"].as_array())
            .flatten()
            .filter_map(|p| p.as_str().map(str::to_owned))
            .collect()
    };
    // Each step repeats its write until capture reports it, so the next
    // step runs only once the watches it depends on are in place.
    let mut until_seen = |path: PathBuf, write: &dyn Fn(&Path)| {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            write(&path);
            if spool.exists() {
                seen = captured_changes(&mut reader);
            }
            if names(&seen).iter().any(|p| Path::new(p) == path) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "capture did not observe {path:?}: {seen:?}"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    until_seen(root.join("f"), &|p| std::fs::write(p, b"x").unwrap());
    until_seen(root.join("new"), &|p| {
        std::fs::create_dir_all(p).unwrap();
        std::fs::write(p.join("touch"), b"t").unwrap();
    });
    until_seen(root.join("new/g"), &|p| std::fs::write(p, b"y").unwrap());
    std::fs::create_dir(root.join("target")).unwrap();
    std::fs::write(root.join("target/ignored"), b"z").unwrap();
    // A change after the ignored one: once it is captured, the ignored
    // write has been through the watcher too.
    until_seen(root.join("after-ignored"), &|p| {
        std::fs::write(p, b"s").unwrap()
    });
    stop.stop();
    capture.join().unwrap().unwrap();
    let all = names(&captured_changes(&mut reader));
    assert!(
        !all.iter().any(|p| p.ends_with("target/ignored")),
        "{all:?}"
    );
}

#[devkit::test]
fn capture_ignores_only_confirmed_sqlite_shared_memory_updates() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    let roots = Roots {
        roots: vec![dir.path().into()],
        skip: vec![],
        excluded_roots: vec![],
    };
    let sidecar = dir.path().join("fixture.db-shm");
    let ordinary = dir.path().join("ordinary-shm");
    let wal = dir.path().join("fixture.db-wal");
    let renamed = dir.path().join("moved");
    let mut wal_index = [0; 32_768];
    let version = 3_007_000_u32.to_ne_bytes();
    wal_index[..4].copy_from_slice(&version);
    std::fs::write(&ordinary, wal_index).unwrap();
    wal_index[48..52].copy_from_slice(&version);
    std::fs::write(&sidecar, wal_index).unwrap();
    std::fs::write(&wal, wal_index).unwrap();

    let modified = EventKind::Modify(ModifyKind::Data(notify::event::DataChange::Content));
    let mut writer = SpoolWriter::open(&spool, Rotation::default()).unwrap();
    let mut count = 0;
    for event in [
        notify::Event::new(modified).add_path(sidecar.clone()),
        notify::Event::new(modified).add_path(ordinary.clone()),
        notify::Event::new(modified).add_path(wal.clone()),
        notify::Event::new(EventKind::Remove(RemoveKind::File)).add_path(sidecar.clone()),
        notify::Event::new(EventKind::Modify(ModifyKind::Name(RenameMode::Both)))
            .add_path(sidecar.clone())
            .add_path(renamed.clone()),
    ] {
        capture_event(
            &event,
            &roots,
            &mut writer,
            &mut count,
            &mut |_, _, _, _| Ok(()),
        )
        .unwrap();
    }
    writer.sync().unwrap();

    let material = driver(spool, "host".into())
        .poll(&Value::Null)
        .unwrap()
        .material
        .unwrap();
    let changes: Vec<_> = material
        .records
        .iter()
        .map(|&(start, end)| {
            let record: Map<String, Value> =
                serde_json::from_slice(&crate::test_support::body(&material)[start..end]).unwrap();
            let line: Value = serde_json::from_str(record["line"].as_str().unwrap()).unwrap();
            (line["kind"].clone(), line["paths"].clone())
        })
        .collect();
    assert_eq!(
        changes,
        [
            (json!("modified"), json!([ordinary])),
            (json!("modified"), json!([wal])),
            (json!("removed"), json!([sidecar])),
            (json!("renamed"), json!([sidecar, renamed])),
        ]
    );
}

#[devkit::test]
fn inotify_overflow_records_unknown_gap_and_rescans_each_root() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    let roots = Roots {
        roots: vec![PathBuf::from("/watched/a"), PathBuf::from("/watched/b")],
        skip: vec![],
        excluded_roots: vec![],
    };
    let mut writer = SpoolWriter::open(&spool, Rotation::default()).unwrap();
    let event = notify::Event::new(EventKind::Other).set_flag(notify::event::Flag::Rescan);
    let mut rescanned = Vec::new();
    let mut count = 0;
    capture_event(
        &event,
        &roots,
        &mut writer,
        &mut count,
        &mut |change, root, _, _| {
            if matches!(change, WatchChange::Add) {
                rescanned.push(root.to_owned());
            }
            Ok(())
        },
    )
    .unwrap();
    writer.sync().unwrap();
    assert_eq!(count, 1);
    assert_eq!(rescanned, roots.roots);
    let material = driver(spool, "host".into())
        .poll(&Value::Null)
        .unwrap()
        .material
        .unwrap();
    assert_eq!(material.records.len(), 1);
    let record = serde_json::from_slice(
        &crate::test_support::body(&material)[material.records[0].0..material.records[0].1],
    )
    .unwrap();
    let events = FileWatchParser
        .parse(&record, &sinex_source_core::RecordContext::none())
        .unwrap();
    let FileWatchEvent::Gap(gap) = &events[0] else {
        panic!("capture gap")
    };
    assert_eq!(gap.stream, "file-watch:[\"/watched/a\",\"/watched/b\"]");
    assert_eq!(
        (gap.start, gap.end, gap.sequence.as_ref()),
        (None, None, None)
    );
    assert_eq!(gap.reason, "inotify_overflow");
}

fn captured_changes(reader: &mut LiveStream) -> Vec<Value> {
    let Some(material) = reader.poll(&Value::Null).unwrap().material else {
        return vec![];
    };
    let bytes = crate::test_support::body(&material);
    material
        .records
        .iter()
        .map(|&(start, end)| {
            let record: Map<String, Value> = serde_json::from_slice(&bytes[start..end]).unwrap();
            let (_, line) = live_stream::received(&record).unwrap();
            serde_json::from_slice(&line).unwrap()
        })
        .collect()
}

#[devkit::test]
fn capture_options_are_typed_and_empty_skip_is_explicit() {
    let settings = |options| sinex_source_core::Settings {
        options,
        ..sinex_source_core::Settings::new("fixture")
    };
    let defaults = Roots::from_settings(&settings(json!({"roots": ["/watched"]}))).unwrap();
    assert!(!defaults.includes(Path::new("/watched/target/output"), false));

    let explicit = Roots::from_settings(&settings(json!({
        "roots": ["/watched", "/watched/cache/selected"],
        "skip": [],
        "excluded_roots": ["/watched/cache"]
    })))
    .unwrap();
    assert!(explicit.includes(Path::new("/watched/target/output"), false));
    assert!(!explicit.includes(Path::new("/watched/cache/selected/file"), false));
    assert!(explicit.includes(Path::new("/watched/cache-copy/file"), false));

    for options in [
        json!({"roots": ["relative"]}),
        json!({"roots": ["/watched/../elsewhere"]}),
        json!({"roots": ["/watched", 4]}),
        json!({"roots": ["/watched"], "skip": "target"}),
        json!({"roots": ["/watched"], "skip": [""]}),
        json!({"roots": ["/watched"], "skip": ["nested/cache"]}),
        json!({"roots": ["/watched"], "skip": [".."]}),
        json!({"roots": ["/watched"], "excluded_roots": ["relative"]}),
        json!({"roots": ["/watched"], "exclude_roots": ["/watched/cache"]}),
    ] {
        assert!(
            Roots::from_settings(&settings(options.clone())).is_err(),
            "{options}"
        );
    }

    let empty = Roots::from_settings(&settings(json!({"roots": []}))).unwrap();
    let dir = tempfile::tempdir().unwrap();
    assert!(capture(&empty, &dir.path().join("spool"), Some(Duration::ZERO)).is_err());

    // Replaying an existing spool needs its records, not a live watch scope.
    let binding = sinex_source_core::binding::Binding::of(
        &SPEC,
        Path::new("/saved/spool"),
        sinex_source_core::Settings::new("fixture"),
    );
    (FORMAT.source)(&binding).unwrap();
}

#[devkit::test]
fn emitted_changes_obey_scope_and_keep_visible_rename_sides() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    let root = dir.path().join("watched");
    std::fs::create_dir_all(root.join("target")).unwrap();
    std::fs::create_dir_all(root.join("temporary")).unwrap();
    let roots = Roots {
        roots: vec![root.clone()],
        skip: vec!["target".into()],
        excluded_roots: vec![root.join("temporary")],
    };
    let kept = root.join("document");
    let next = root.join("renamed");
    let generated = root.join("target/object");
    let excluded = root.join("temporary/draft");
    let outside = dir.path().join("outside");
    let mut writer = SpoolWriter::open(&spool, Rotation::default()).unwrap();
    let mut count = 0;
    let modified = EventKind::Modify(ModifyKind::Data(notify::event::DataChange::Content));
    let renamed = EventKind::Modify(ModifyKind::Name(RenameMode::Both));
    for event in [
        notify::Event::new(modified).add_path(generated),
        notify::Event::new(modified).add_path(excluded.clone()),
        notify::Event::new(modified).add_path(outside.clone()),
        notify::Event::new(modified).add_path(kept.clone()),
        notify::Event::new(renamed)
            .add_path(kept.clone())
            .add_path(excluded.clone()),
        notify::Event::new(renamed)
            .add_path(excluded.clone())
            .add_path(kept.clone()),
        notify::Event::new(renamed)
            .add_path(excluded)
            .add_path(outside),
        notify::Event::new(renamed)
            .add_path(kept.clone())
            .add_path(next.clone()),
        notify::Event::new(EventKind::Create(CreateKind::Folder)).add_path(root.join("target")),
    ] {
        capture_event(
            &event,
            &roots,
            &mut writer,
            &mut count,
            &mut |_, _, _, _| Ok(()),
        )
        .unwrap();
    }
    writer.sync().unwrap();
    let changes = captured_changes(&mut driver(spool, "fixture".into()));
    let actual: Vec<_> = changes
        .iter()
        .map(|line| (&line["kind"], &line["paths"]))
        .collect();
    let expected = [
        (json!("modified"), json!([kept])),
        (json!("moved_from"), json!([kept])),
        (json!("moved_to"), json!([kept])),
        (json!("renamed"), json!([kept, next])),
    ];
    assert_eq!(
        actual,
        expected
            .iter()
            .map(|(kind, paths)| (kind, paths))
            .collect::<Vec<_>>()
    );
    assert_eq!(count, 4);
}

#[devkit::test]
fn directory_name_exclusions_do_not_hide_same_named_files_or_explicit_roots() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::write(root.join("target"), b"authored file").unwrap();
    let roots = Roots {
        roots: vec![root.into()],
        skip: vec!["target".into()],
        excluded_roots: vec![],
    };
    let spool = dir.path().join("spool");
    let mut writer = SpoolWriter::open(&spool, Rotation::default()).unwrap();
    let mut count = 0;
    let event = notify::Event::new(EventKind::Modify(ModifyKind::Data(
        notify::event::DataChange::Content,
    )))
    .add_path(root.join("target"));
    capture_event(
        &event,
        &roots,
        &mut writer,
        &mut count,
        &mut |_, _, _, _| Ok(()),
    )
    .unwrap();
    writer.sync().unwrap();
    let changes = captured_changes(&mut driver(spool, "fixture".into()));
    assert_eq!(changes[0]["paths"], json!([root.join("target")]));

    let explicit = Roots {
        roots: vec![root.join("target")],
        skip: vec!["target".into()],
        excluded_roots: vec![],
    };
    assert!(explicit.includes(&root.join("target/child"), false));
}

#[devkit::test]
fn capture_excludes_its_own_writer_inside_a_watched_root() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("capture");
    let root = dir.path().join("work");
    std::fs::create_dir(&root).unwrap();
    let roots = Roots {
        roots: vec![dir.path().into()],
        skip: vec![],
        excluded_roots: vec![],
    };
    let stop = std::sync::Arc::new(sinex_source_core::capture::CaptureStop::new(Some(
        Duration::from_secs(15),
    )));
    let capture_stop = stop.clone();
    let capture_spool = spool.clone();
    let capture = std::thread::spawn(move || capture_until(&roots, &capture_spool, &capture_stop));
    let mut reader = driver(spool.clone(), "fixture".into());
    let mut seen = Vec::new();
    for name in ["ready", "after-capture-writes"] {
        let path = root.join(name);
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            std::fs::write(&path, b"source change").unwrap();
            if spool.exists() {
                seen = captured_changes(&mut reader);
            }
            if seen.iter().any(|line| {
                line["paths"]
                    .as_array()
                    .is_some_and(|paths| paths.contains(&json!(path)))
            }) {
                break;
            }
            if Instant::now() >= deadline {
                stop.stop();
                capture.join().unwrap().unwrap();
                panic!("capture did not observe {path:?}: {seen:?}");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    stop.stop();
    capture.join().unwrap().unwrap();
    let changes = captured_changes(&mut reader);
    assert!(
        changes
            .iter()
            .any(|line| line["paths"] == json!([root.join("ready")]))
    );
    assert!(
        changes
            .iter()
            .any(|line| line["paths"] == json!([root.join("after-capture-writes")]))
    );
    assert!(
        changes.iter().all(|line| {
            line["paths"].as_array().unwrap().iter().all(|path| {
                path.as_str()
                    .is_none_or(|path| !Path::new(path).starts_with(&spool))
            })
        }),
        "{changes:?}"
    );
}

#[devkit::test]
fn moving_a_watched_root_stops_watching_its_old_subtree() {
    let dir = tempfile::tempdir().unwrap();
    let watched = dir.path().join("watched");
    let steady = dir.path().join("steady");
    let moved = dir.path().join("moved");
    let spool = dir.path().join("spool");
    std::fs::create_dir_all(watched.join("nested")).unwrap();
    std::fs::create_dir(&steady).unwrap();
    let roots = Roots {
        roots: vec![watched.clone(), steady.clone()],
        skip: vec![],
        excluded_roots: vec![],
    };
    let stop = std::sync::Arc::new(sinex_source_core::capture::CaptureStop::new(Some(
        Duration::from_secs(15),
    )));
    let capture_stop = stop.clone();
    let capture_spool = spool.clone();
    let capture = std::thread::spawn(move || capture_until(&roots, &capture_spool, &capture_stop));
    let mut reader = driver(spool, "fixture".into());
    let mut observe = |path: &Path, kind: Option<&str>, write: bool| {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if write {
                std::fs::write(path, b"source change").unwrap();
            }
            let seen = captured_changes(&mut reader);
            if seen.iter().any(|line| {
                line["paths"] == json!([path]) && kind.is_none_or(|kind| line["kind"] == kind)
            }) {
                break;
            }
            if Instant::now() >= deadline {
                stop.stop();
                panic!("capture did not observe {path:?}: {seen:?}");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    observe(&watched.join("ready"), None, true);
    std::fs::rename(&watched, &moved).unwrap();
    observe(&watched, Some("moved_from"), false);
    std::fs::write(
        moved.join("nested/outside"),
        b"outside the configured roots",
    )
    .unwrap();
    observe(&steady.join("after-move"), None, true);
    stop.stop();
    capture.join().unwrap().unwrap();
    let changes = captured_changes(&mut reader);
    assert!(
        changes
            .iter()
            .any(|line| line["paths"] == json!([steady.join("after-move")]))
    );
    assert!(
        changes
            .iter()
            .all(|line| line["paths"].as_array().unwrap().iter().all(|path| {
                path.as_str().is_none_or(|path| {
                    Path::new(path).file_name() != Some(std::ffi::OsStr::new("outside"))
                })
            })),
        "{changes:?}"
    );
}
