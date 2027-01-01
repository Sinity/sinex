use super::*;
use crate::test_support::NOW;

#[devkit::test]
fn segments_are_stored_one_per_poll_in_order_and_removed_after() {
    let dir = std::env::temp_dir().join(format!("sinex-media-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    for (time, body) in [(200, b"a".as_slice()), (100, b"bb")] {
        let recording = Recording::begin(&dir).unwrap();
        std::fs::write(recording.partial("jpg"), body).unwrap();
        recording
            .publish("jpg", json!({"kind":"screen","started_ns":time}))
            .unwrap();
    }
    // A segment still being written is not complete.
    let recording = Recording::begin(&dir).unwrap();
    std::fs::write(recording.partial("jpg"), b"c").unwrap();
    let mut media = Media {
        staged: None,
        spool: dir.clone(),
        input: InputRef {
            kind: "media".into(),
            locator: "screen".into(),
            host: "h".into(),
        },
    };
    let first = media.poll(NOW, &Value::Null).unwrap().material.unwrap();
    assert_eq!(first.bytes, b"a");
    assert_eq!(first.manifest.detail("started_ns"), 200);
    assert_eq!(first.records, vec![(0, 1)]);
    let cursor = (first.cursor_at)(1).unwrap();
    let second = media.poll(NOW, &cursor).unwrap().material.unwrap();
    assert_eq!(second.bytes, b"bb");
    assert_eq!(second.manifest.detail("started_ns"), 100);
    assert_eq!(second.part_index, 1);
    assert!(
        media
            .poll(NOW, &(second.cursor_at)(2).unwrap())
            .unwrap()
            .material
            .is_none()
    );
    assert_eq!(media.committed(&cursor).unwrap(), 1);
    assert_eq!(complete(&dir).unwrap().len(), 1);
    std::fs::remove_dir_all(dir).unwrap();
}

#[devkit::test]
fn a_timestamp_cursor_does_not_authorize_deleting_an_earlier_unread_file() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path();
    let mut media = Media {
        staged: None,
        spool: spool.to_owned(),
        input: InputRef {
            kind: "media".into(),
            locator: "audio".into(),
            host: "h".into(),
        },
    };
    let old = "000002-000003.audio";
    let cursor = json!({"last":old,"material":MaterialId::new(),"part_index":1});
    for stem in ["000001-000002.audio", old] {
        std::fs::write(spool.join(format!("{stem}.wav")), stem).unwrap();
        std::fs::write(spool.join(format!("{stem}.json")), "{}").unwrap();
    }
    assert_eq!(media.committed(&cursor).unwrap(), 1);
    let recording = Recording::begin(spool).unwrap();
    std::fs::write(recording.partial("wav"), b"new").unwrap();
    let data = recording.publish("wav", json!({"kind":"audio"})).unwrap();
    let next = media.poll(NOW, &cursor).unwrap().material.unwrap();
    assert_eq!(next.bytes, b"new");
    let committed = (next.cursor_at)(3).unwrap();
    let sidecar = data.with_extension("json");
    assert_eq!(
        media
            .release_spool(&committed, &[data.as_os_str()].into())
            .unwrap(),
        0
    );
    assert!(data.exists());
    assert!(sidecar.exists());
    assert_eq!(media.committed(&committed).unwrap(), 1);
    assert!(!data.exists());
    assert!(!sidecar.exists());
    assert!(spool.join("000001-000002.audio.wav").exists());
}

#[devkit::test]
fn place_moves_whole_bytes_and_syncs_the_directory_after_renaming() {
    let dir = tempfile::tempdir().unwrap();
    let from = dir.path().join("segment.jpg.partial");
    let to = dir.path().join("segment.jpg");
    std::fs::write(&from, b"whole").unwrap();
    sinex_transport::durable::place(&from, &to).unwrap();
    assert_eq!(std::fs::read(&to).unwrap(), b"whole");
    assert!(!from.exists());

    // Renaming needs write and search access; syncing the directory also needs read access.
    std::fs::write(&from, b"again").unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o300)).unwrap();
    let result = sinex_transport::durable::place(&from, &to);
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    assert!(result.is_err());
    assert_eq!(std::fs::read(&to).unwrap(), b"again");
    assert!(!from.exists());
}

#[devkit::test]
fn publish_segment_syncs_before_rename() {
    let dir = tempfile::tempdir().unwrap();
    let recording = Recording::begin(dir.path()).unwrap();
    let partial = recording.partial("ogg");
    // This readable file cannot be synced. Its final name must never appear
    // when syncing fails, even though a rename of the link would succeed.
    std::os::unix::fs::symlink("/dev/null", &partial).unwrap();
    let error = recording
        .publish("ogg", json!({"kind":"audio"}))
        .unwrap_err();
    assert_eq!(error.raw_os_error(), Some(22));
    assert_eq!(
        std::fs::read_link(&partial).unwrap(),
        PathBuf::from("/dev/null")
    );
    assert_eq!(complete(dir.path()).unwrap(), Vec::new());
    assert_eq!(
        serde_json::from_slice::<Value>(
            &std::fs::read(dir.path().join("m00000000000000000001.json")).unwrap()
        )
        .unwrap(),
        json!({"kind": "audio", "media_segment":"m00000000000000000001"})
    );
}

#[devkit::test]
fn staged_segments_stay_in_the_spool_and_require_regular_paths() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    std::fs::create_dir(&spool).unwrap();
    let data = spool.join("01.screen.jpg");
    let sidecar = spool.join("01.screen.json");
    std::fs::write(&data, b"picture").unwrap();
    std::fs::write(&sidecar, b"{}").unwrap();
    let mut media = Media {
        staged: Some(InputAccess::within(vec![spool.clone()])),
        spool,
        input: InputRef {
            kind: "media".into(),
            locator: "screen".into(),
            host: "h".into(),
        },
    };
    let material = media.poll(NOW, &Value::Null).unwrap().material.unwrap();
    assert_eq!(material.bytes, b"picture");
    assert_eq!(
        media.committed(&(material.cursor_at)(7).unwrap()).unwrap(),
        0
    );
    assert!(data.exists() && sidecar.exists());
    media.stage_from(InputAccess::Local).unwrap();
    assert_eq!(
        media.committed(&(material.cursor_at)(7).unwrap()).unwrap(),
        0
    );
    assert!(data.exists() && sidecar.exists());
    media
        .stage_from(InputAccess::within(vec![media.spool.clone()]))
        .unwrap();
    for path in [data, sidecar] {
        let target = dir.path().join(path.file_name().unwrap());
        std::fs::rename(&path, &target).unwrap();
        std::os::unix::fs::symlink(&target, &path).unwrap();
        assert!(media.poll(NOW, &Value::Null).is_err());
        std::fs::rename(target, path).unwrap();
    }
}

#[devkit::test]
fn drain_preserves_the_numbered_cursor_and_material_lineage() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path();
    let mut media = Media {
        staged: None,
        spool: spool.to_owned(),
        input: InputRef {
            kind: "media".into(),
            locator: "audio".into(),
            host: "h".into(),
        },
    };
    let recording = Recording::begin(spool).unwrap();
    std::fs::write(recording.partial("wav"), b"new").unwrap();
    let mut cursor = Value::Null;
    assert!(verify_drained(spool).is_err(), "still recording");
    recording.publish("wav", json!({"kind":"audio"})).unwrap();
    let first = media.poll(NOW, &cursor).unwrap().material.unwrap();
    cursor = (first.cursor_at)(3).unwrap();
    assert!(verify_drained(spool).is_err(), "pair not drained");
    assert_eq!(media.committed(&cursor).unwrap(), 1);
    verify_drained(spool).unwrap();
    verify_drained(spool).unwrap();
    let prior: Cursor = serde_json::from_value(cursor.clone()).unwrap();
    assert_eq!(prior.material, Some(first.id));
    assert_eq!(prior.part_index, 0);

    assert!(prior.last.is_some());
    let resumed = Recording::begin(spool).unwrap();
    assert!(
        resumed
            .partial("wav")
            .ends_with("m00000000000000000002.wav.partial")
    );
    std::fs::write(resumed.partial("wav"), b"next").unwrap();
    resumed.publish("wav", json!({"kind":"audio"})).unwrap();
    let next = media.poll(NOW, &cursor).unwrap().material.unwrap();
    assert_eq!(next.previous_part, Some(first.id));
    assert_eq!(next.part_index, 1);
    assert_eq!(next.bytes, b"next");
    assert_eq!(media.committed(&(next.cursor_at)(4).unwrap()).unwrap(), 1);
}
