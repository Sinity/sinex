use sinex_protocol::{Ingress, Subjects};
use sinex_source_core::Reader;
use sinex_source_core::drivers::producer::{Position, Producer, Store};
use std::time::Duration;
#[path = "../../../sinex-source-core/tests/support/producer.rs"]
mod support;
use support::standin;
#[path = "../../../sinex-source-core/tests/support/hello.rs"]
mod hello;

#[devkit::test(multi_thread)]
async fn a_spool_is_produced_once_material_first() {
    use sinex_source_core::drivers::live_stream::{Rotation, SpoolWriter, capture_lines};
    use sinex_sources::sources::hyprland;

    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let received = standin(&nats, &subjects, "session-test").await;

    let dir = std::env::temp_dir().join(format!("sinex-prod-{}", uuid::Uuid::now_v7()));
    let spool = dir.join("spool");
    let mut writer =
        SpoolWriter::open(sinex_model::Timestamp::now, &spool, Rotation::default()).unwrap();
    capture_lines(
        &b"activewindow>>kitty,t\nactivewindowv2>>55aa\nclosewindow>>55aa\n"[..],
        &mut writer,
        Duration::ZERO,
    )
    .unwrap();
    let store = Store::open(&dir.join("store")).unwrap();
    let positions = dir.join("positions");
    let mut driver = hyprland::STREAM.open(spool, "h".into());
    let source = hyprland::source();
    let mut producer = Producer::connect(
        nats.url(),
        None,
        subjects,
        "session-test",
        &sinex_protocol::ProducerHello::default(),
    )
    .await
    .unwrap();

    let (_, mut binding) =
        sinex_sources::live::binding("hyprland", &driver.spool, "h", serde_json::Value::Null)
            .unwrap();
    binding.name = "hyprland@h".into();
    let (first, recovered) = producer
        .position(&binding.name, &positions, &store)
        .await
        .unwrap();
    assert!(!recovered);
    let acquired = driver
        .poll(sinex_model::Timestamp::now, &first.cursor)
        .unwrap();
    let mut committed = producer
        .produce(&source, &binding, first, acquired, &store, &positions)
        .await
        .unwrap();
    assert_eq!(
        committed.cursor,
        Position::load(&positions, &binding.name).unwrap().cursor
    );
    assert!(committed.capture_failures.is_empty());
    let position_file = || {
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::metadata(positions.join("hyprland_h.json")).unwrap();
        (meta.ino(), meta.mtime_nsec(), meta.mtime())
    };
    // Include an immediate retry and polls past the racy-clean margin.
    let mut saved = position_file();
    for turn in 0..3 {
        if turn == 1 {
            std::thread::sleep(Duration::from_nanos(
                2 * sinex_source_core::drivers::append_file::RACY_NS as u64,
            ));
        }
        let acquired = driver
            .poll(sinex_model::Timestamp::now, &committed.cursor)
            .unwrap();
        assert!(acquired.material.is_none());
        committed = producer
            .produce(&source, &binding, committed, acquired, &store, &positions)
            .await
            .unwrap();
        if turn == 1 {
            saved = position_file();
        }
    }
    assert_eq!(
        position_file(),
        saved,
        "a poll that read nothing new leaves the position file untouched"
    );

    let frames: Vec<_> = received
        .lock()
        .unwrap()
        .iter()
        .filter(|frame| !matches!(frame, Ingress::Chunk { .. }))
        .cloned()
        .collect();
    assert!(
        matches!(frames.first(), Some(Ingress::Material { .. })),
        "material first"
    );
    assert_eq!(
        frames.len(),
        2,
        "one material and one event frame across all polls"
    );
    let Some(Ingress::Events {
        events, failures, ..
    }) = frames.get(1)
    else {
        panic!("events after the material: {frames:?}")
    };
    assert!(failures.is_empty());
    let types: Vec<&str> = events.iter().map(|e| e.kind.name.as_str()).collect();
    assert_eq!(types, vec!["window.focused", "window.closed"]);
    assert!(
        events.iter().all(|e| e.location.is_some()),
        "events cite their material"
    );
}

#[devkit::test(multi_thread)]
async fn draining_after_moving_session_storage_keeps_names_and_positions() {
    use sinex_model::Timestamp;
    use sinex_source_core::drivers::live_stream::{Rotation, SpoolWriter};
    use sinex_source_core::drivers::{append_file, live_stream};
    use sinex_sources::{discovery, live};
    use std::io::Read;
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::fs::symlink;
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let received = standin(&nats, &subjects, "session-test").await;
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    let spool = state.join("spool/hyprland");
    let mut writer =
        SpoolWriter::open(sinex_model::Timestamp::now, &spool, Rotation::default()).unwrap();
    let first = b"activewindow>>kitty,synthetic\n";
    let second = b"activewindowv2>>55aa\n";
    let times = [1_700_000_000_000_000_001_i64, 1_700_000_000_000_000_002];
    for (time, line) in times.into_iter().zip([first.as_slice(), second.as_slice()]) {
        writer
            .append(Timestamp::from_unix_ns(i128::from(time)).unwrap(), line)
            .unwrap();
    }
    writer.sync().unwrap();
    drop(writer);
    let segment = spool.join("000000000000.stream");
    let physical = std::fs::read(&segment).unwrap();
    let captured = [first.as_slice(), second.as_slice()].concat();
    let metadata = std::fs::metadata(&segment).unwrap();
    let context = discovery::DiscoveryContext {
        host: "h".into(),
        spool: state.join("spool"),
        ..Default::default()
    };
    let bindings = discovery::spools(&context, discovery::CapturedBy::Session).unwrap();
    let name = bindings
        .iter()
        .find(|(_, binding)| binding.source == "desktop.hyprland")
        .unwrap()
        .1
        .name
        .clone();
    let store = Store::open(&root.path().join("store")).unwrap();
    let positions = state.join("positions");
    let connection = live::Connection {
        clock: sinex_model::Timestamp::now,
        url: nats.url().to_owned(),
        password_file: None,
        subjects,
        producer: "session-test".into(),
        upload: true,
        ack_wait: sinex_source_core::drivers::producer::ACK_WAIT,
        retry: live::Backoff::PUBLISHING,
    };
    // Commit the native part before the drain seals the last segment.
    let mut producer = Producer::connect(
        nats.url(),
        None,
        connection.subjects.clone(),
        &connection.producer,
        &sinex_protocol::ProducerHello::default(),
    )
    .await
    .unwrap()
    .upload_bytes(store.clone());
    let binding = &bindings.iter().find(|(_, b)| b.name == name).unwrap().1;
    let (position, recovered) = producer.position(&name, &positions, &store).await.unwrap();
    assert!(!recovered);
    let mut driver = sinex_sources::sources::hyprland::STREAM.open(spool.clone(), "h".into());
    let first_started = Timestamp::now().unix_ns();
    let acquired = driver
        .poll(sinex_model::Timestamp::now, &position.cursor)
        .unwrap();
    let source = sinex_sources::sources::hyprland::source();
    producer
        .produce(&source, binding, position, acquired, &store, &positions)
        .await
        .unwrap();
    let first_ended = Timestamp::now().unix_ns();
    drop(producer);
    let first_cursor: live_stream::Cursor =
        serde_json::from_value(Position::load(&positions, &name).unwrap().cursor).unwrap();
    let first_inner: append_file::Cursor =
        serde_json::from_value(first_cursor.inner.clone()).unwrap();
    assert!((first_started..=first_ended).contains(&first_inner.looked_ns));
    assert_eq!(first_cursor.segment, 0);
    assert_eq!(first_cursor.part_base, 0);
    assert_eq!(first_inner.part_index, 0);
    assert_eq!(first_inner.offset, physical.len() as u64);
    assert_eq!(first_inner.size, physical.len() as u64);
    assert_eq!(first_inner.through, captured.len());
    assert_eq!(first_inner.inode, metadata.ino());
    assert_eq!(
        first_inner.mtime_ns,
        i128::from(metadata.mtime()) * 1_000_000_000 + i128::from(metadata.mtime_nsec())
    );
    assert_eq!(
        first_inner.ctime_ns,
        i128::from(metadata.ctime()) * 1_000_000_000 + i128::from(metadata.ctime_nsec())
    );
    assert_eq!(
        first_inner.window,
        Some(blake3::hash(&physical).to_hex().to_string())
    );
    assert_eq!(first_cursor.last_material, first_inner.material);

    let offered = received.lock().unwrap().clone();
    let frames = offered.len();
    let materials: Vec<_> = offered
        .iter()
        .filter_map(|frame| match frame {
            Ingress::Material { frame, material } => Some((frame, material)),
            _ => None,
        })
        .collect();
    assert_eq!(materials.len(), 1);
    let (material_frame, material) = materials[0];
    assert_eq!(Some(material.id), first_inner.material);
    assert_eq!(material.source.name, "desktop.hyprland");
    assert_eq!(
        material.source.version,
        sinex_sources::sources::hyprland::SPEC.parser_version
    );
    assert_eq!(material.parser, "hyprland-socket2");
    assert_eq!(material.parser_version, material.source.version);
    assert_eq!(material.input.kind, "socket");
    assert_eq!(material.input.locator, "hyprland:socket2");
    assert_eq!(material.input.host, "h");
    assert_eq!(material.part_index, 0);
    assert_eq!(material.previous_part, None);
    assert_eq!(
        material.manifest.path.as_deref(),
        Some(segment.to_str().unwrap())
    );
    assert_eq!(material.manifest.media_type.as_deref(), Some("text/plain"));
    assert_eq!(material.manifest.file_offset, Some(0));
    assert_eq!(material.manifest.order_base, Some(0));
    assert_eq!(material.manifest.detail("host").as_str(), Some("h"));
    assert_eq!(material.manifest.detail("spool_segment").as_u64(), Some(0));
    assert_eq!(
        material.manifest.detail("received_ns"),
        &serde_json::json!(times)
    );
    assert_eq!(
        material.manifest.records,
        Some(vec![(0, first.len()), (first.len(), captured.len())])
    );
    assert_eq!(
        material.blob,
        format!("blake3:{}", blake3::hash(&captured).to_hex())
    );
    assert_eq!(material.length, captured.len() as u64);
    let receiver = root.path().join("receiver");
    let mut transferred = false;
    for frame in &offered {
        if let Ingress::Chunk {
            for_frame,
            blob,
            descriptor,
            offset,
            total,
            data,
            ..
        } = frame
        {
            assert_eq!(for_frame, material_frame);
            assert_eq!(blob, &material.blob);
            let descriptor = hashed_blobs::EncodedBlob::decode(descriptor).unwrap();
            assert_eq!(descriptor.hash.to_string(), material.blob);
            assert_eq!(descriptor.decoded_len, material.length);
            assert_eq!(*total, descriptor.stored_len);
            let bytes = data;
            transferred = sinex_transport::frame_bytes::receive(
                &receiver,
                "session-test",
                for_frame,
                &descriptor,
                *offset,
                bytes,
            )
            .unwrap();
        }
    }
    assert!(
        transferred,
        "complete encoded frame bytes reached the receiver"
    );
    let mut decoded = Vec::new();
    sinex_transport::frame_bytes::reader(
        &receiver,
        "session-test",
        material_frame,
        &material.blob,
        material.length,
    )
    .unwrap()
    .read_to_end(&mut decoded)
    .unwrap();
    assert_eq!(decoded, captured, "receiver kept the original source bytes");
    let second_record = first.len();
    let events: Vec<_> = offered
        .iter()
        .flat_map(|frame| match frame {
            Ingress::Events { source, events, .. } => {
                assert_eq!(source.as_ref(), Some(&material.source));
                events.as_slice()
            }
            _ => &[],
        })
        .collect();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kind.name, "window.focused");
    assert_eq!(
        events[0].location,
        Some(sinex_model::RecordLocation {
            material: material.id,
            record_offset: second_record as u64,
        })
    );
    assert_eq!(
        received
            .lock()
            .unwrap()
            .iter()
            .flat_map(|frame| match frame {
                Ingress::Events { events, .. } => events.as_slice(),
                _ => &[],
            })
            .filter(|event| event.kind.name == "window.focused")
            .count(),
        1
    );
    let drain_started = Timestamp::now().unix_ns();
    live::drain(&connection, &store, &positions, &context, bindings)
        .await
        .unwrap();
    let drain_ended = Timestamp::now().unix_ns();
    let admitted = Position::load(&positions, &name).unwrap();
    let drained: live_stream::Cursor = serde_json::from_value(admitted.cursor.clone()).unwrap();
    let drained_inner: append_file::Cursor = serde_json::from_value(drained.inner).unwrap();
    assert_eq!((drained.segment, drained.part_base), (1, 1));
    assert_eq!(drained.last_material, Some(material.id));
    assert_eq!((drained_inner.offset, drained_inner.size), (0, 0));
    assert!(drained_inner.material.is_none());
    assert!((drain_started..=drain_ended).contains(&drained_inner.looked_ns));
    assert!(!segment.exists());
    let sentinel = spool.join("000000000001.stream");
    let sentinel_meta = sentinel.metadata().unwrap();
    assert_eq!(sentinel_meta.len(), 0);
    assert_eq!(drained_inner.inode, sentinel_meta.ino());
    let changed = (i128::from(sentinel_meta.mtime()) * 1_000_000_000
        + i128::from(sentinel_meta.mtime_nsec()))
    .max(
        i128::from(sentinel_meta.ctime()) * 1_000_000_000 + i128::from(sentinel_meta.ctime_nsec()),
    );
    let destination = root.path().join("relocated-state");
    std::fs::rename(&state, &destination).unwrap();
    symlink(&destination, &state).unwrap();
    let bindings = discovery::spools(&context, discovery::CapturedBy::Session).unwrap();
    assert!(bindings.iter().any(|(_, binding)| binding.name == name));
    let second_started = Timestamp::now().unix_ns();
    live::drain(&connection, &store, &positions, &context, bindings)
        .await
        .unwrap();
    let second_ended = Timestamp::now().unix_ns();
    assert_eq!(
        received.lock().unwrap().len(),
        frames,
        "admitted records are not sent again"
    );
    let after = Position::load(&positions, &name).unwrap();
    let second_cursor: live_stream::Cursor = serde_json::from_value(after.cursor.clone()).unwrap();
    let second_inner: append_file::Cursor = serde_json::from_value(second_cursor.inner).unwrap();
    if second_inner.looked_ns != drained_inner.looked_ns {
        assert!(
            second_inner.looked_ns > drained_inner.looked_ns,
            "refreshed acquisition look is monotone"
        );
        assert!((second_started..=second_ended).contains(&second_inner.looked_ns));
        assert!(
            (0..append_file::RACY_NS).contains(&(drained_inner.looked_ns - changed)),
            "only a prior look within the existing racy-file window permits refresh"
        );
    }
    // An unchanged look can keep the first interval's valid acquisition
    // basis; a refreshed look was independently proved above. Compare every
    // other cursor and Position field exactly, including generated IDs.
    let mut actual = serde_json::to_value(after).unwrap();
    let expected = serde_json::to_value(admitted).unwrap();
    actual["cursor"]["inner"]["looked_ns"] = expected["cursor"]["inner"]["looked_ns"].clone();
    assert_eq!(actual, expected);
    assert!(!segment.exists());
    assert_eq!(sentinel.metadata().unwrap().ino(), sentinel_meta.ino());
    assert_eq!(sentinel.metadata().unwrap().len(), 0);

    assert!(destination.join("positions").is_dir());
}

#[devkit::test(multi_thread)]
async fn drain_retries_pending_frames_then_requires_the_missing_spool() {
    use sinex_source_core::drivers::live_stream::{Rotation, SpoolWriter};
    use sinex_sources::{discovery, live};
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let hello = hello::hello(&nats, &subjects, "session-test").await;
    let root = tempfile::tempdir().unwrap();
    let spool_root = root.path().join("spool");
    let spool = spool_root.join("hyprland");
    let mut writer =
        SpoolWriter::open(sinex_model::Timestamp::now, &spool, Rotation::default()).unwrap();
    for line in [
        &b"activewindow>>kitty,synthetic retry\n"[..],
        &b"activewindowv2>>55aa\n"[..],
    ] {
        writer.append(sinex_model::Timestamp::now(), line).unwrap();
    }
    writer.sync().unwrap();
    drop(writer);
    let context = discovery::DiscoveryContext {
        host: "h".into(),
        spool: spool_root,
        ..Default::default()
    };
    let store = Store::open(&root.path().join("store")).unwrap();
    let positions = root.path().join("positions");
    let connection = live::Connection {
        clock: sinex_model::Timestamp::now,
        url: nats.url().to_owned(),
        password_file: None,
        subjects: subjects.clone(),
        producer: "session-test".into(),
        upload: false,
        ack_wait: sinex_source_core::drivers::producer::ACK_WAIT,
        retry: live::Backoff::PUBLISHING,
    };
    let error = live::drain(
        &connection,
        &store,
        &positions,
        &context,
        discovery::spools(&context, discovery::CapturedBy::Session).unwrap(),
    )
    .await
    .unwrap_err();
    assert!(
        error.contains("no stream found for given subject"),
        "{error}"
    );
    std::fs::rename(&spool, root.path().join("kept-spool")).unwrap();
    hello.abort();
    if let Err(e) = hello.await {
        assert!(e.is_cancelled(), "hello task failed: {e}");
    }
    let received = standin(&nats, &subjects, "session-test").await;
    let missing = live::drain(
        &connection,
        &store,
        &positions,
        &context,
        discovery::spools(&context, discovery::CapturedBy::Session).unwrap(),
    )
    .await
    .unwrap_err();
    assert!(
        missing.contains("is absent after saved progress"),
        "{missing}"
    );
    assert!(
        received
            .lock()
            .unwrap()
            .iter()
            .any(|frame| matches!(frame, Ingress::Events { .. }))
    );
    assert!(std::fs::read_dir(&positions).unwrap().all(|entry| {
        !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .contains("unacknowledged")
    }));
    let frames = received.lock().unwrap().len();
    assert_eq!(
        received
            .lock()
            .unwrap()
            .iter()
            .flat_map(|frame| match frame {
                Ingress::Events { events, .. } => events.as_slice(),
                _ => &[],
            })
            .filter(|event| event.kind.name == "window.focused")
            .count(),
        1
    );
    std::fs::rename(root.path().join("kept-spool"), &spool).unwrap();
    live::drain(
        &connection,
        &store,
        &positions,
        &context,
        discovery::spools(&context, discovery::CapturedBy::Session).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        received.lock().unwrap().len(),
        frames,
        "acknowledged records are not sent again"
    );
    assert!(spool.exists());
}

#[devkit::test(multi_thread)]
async fn session_drain_declares_the_profile_and_retains_a_refused_mixed_spool() {
    use futures::StreamExt;
    use sinex_source_core::drivers::live_stream::{Rotation, SpoolWriter};
    use sinex_sources::{discovery, live};

    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let client = async_nats::connect(nats.url()).await.unwrap();
    let mut declarations = client
        .subscribe(subjects.connect("session-test"))
        .await
        .unwrap();
    client.flush().await.unwrap();
    let received = support::standin_with_refusal(
        &nats,
        &subjects,
        "session-test",
        None,
        1,
        sinex_model::FrameRefusal::Configuration,
    )
    .await;
    let connection = live::Connection {
        clock: sinex_model::Timestamp::now,
        url: nats.url().to_owned(),
        password_file: None,
        subjects,
        producer: "session-test".into(),
        upload: false,
        ack_wait: sinex_source_core::drivers::producer::ACK_WAIT,
        retry: live::Backoff::PUBLISHING,
    };
    let root = tempfile::tempdir().unwrap();
    let spool = root.path().join("integrations");
    let segment = spool.join("000000000000.stream");
    let mut writer =
        SpoolWriter::open(sinex_model::Timestamp::now, &spool, Rotation::default()).unwrap();
    for line in [
        &br#"{"source":"neovim","event":"BufWritePost","path":"/fixture.rs"}"#[..],
        &br#"{"source":"kitty","event":"cmd_end","cmdline":"true","exit_status":0}"#[..],
    ] {
        writer.append(sinex_model::Timestamp::now(), line).unwrap();
    }
    writer.sync().unwrap();
    drop(writer);
    let original = std::fs::read(&segment).unwrap();
    let binding =
        live::binding("integration-socket", &spool, "fixture", Default::default()).unwrap();
    let store = Store::open(&root.path().join("store")).unwrap();
    let positions = root.path().join("positions");
    let execution_context = discovery::DiscoveryContext {
        environment: [("SINEX_EXECUTION_CAPTURE".into(), "1".into())].into(),
        ..Default::default()
    };
    let error = live::drain(
        &connection,
        &store,
        &positions,
        &execution_context,
        vec![binding.clone()],
    )
    .await
    .unwrap_err();
    assert!(error.contains("synthetic invalid event"), "{error}");
    assert!(error.contains(&binding.1.name), "{error}");
    let scoped: sinex_protocol::ProducerHello =
        serde_json::from_slice(&declarations.next().await.unwrap().payload).unwrap();
    assert_eq!(scoped.class, sinex_model::Class::Guarded);
    assert_eq!(
        scoped
            .event_types
            .iter()
            .map(|k| k.kind.name.as_str())
            .collect::<Vec<_>>(),
        ["capture.gap", "command.reported", "terminal.reported"]
    );
    assert!(
        Position::load(&positions, &binding.1.name)
            .unwrap()
            .cursor
            .is_null()
    );
    let pending = Producer::unacknowledged_position(&binding.1.name, &positions)
        .unwrap()
        .unwrap();
    assert_eq!(pending.cursor["segment"], 0);
    assert_eq!(pending.cursor["inner"]["offset"], original.len() as u64);
    assert!(pending.cursor["last_material"].is_string());
    assert_eq!(std::fs::read(&segment).unwrap(), original);
    let offered = |frame: &Ingress| match frame {
        Ingress::Events { events, .. } => {
            events.iter().map(|event| event.kind.name.clone()).collect()
        }
        _ => Vec::new(),
    };
    assert!(
        received
            .lock()
            .unwrap()
            .iter()
            .any(|frame| { offered(frame) == ["editor.reported", "terminal.reported"] })
    );

    // The stand-in now accepts the exact saved batch under the full profile.
    let before = received.lock().unwrap().len();
    let name = binding.1.name.clone();
    live::drain(
        &connection,
        &store,
        &positions,
        &Default::default(),
        vec![binding],
    )
    .await
    .unwrap();
    let full: sinex_protocol::ProducerHello =
        serde_json::from_slice(&declarations.next().await.unwrap().payload).unwrap();
    assert_eq!(
        full.event_types
            .iter()
            .map(|k| k.kind.name.as_str())
            .collect::<Vec<_>>(),
        [
            "capture.gap",
            "command.reported",
            "editor.reported",
            "scrollback.captured",
            "terminal.reported"
        ]
    );
    assert!(
        received.lock().unwrap()[before..]
            .iter()
            .any(|frame| { offered(frame) == ["editor.reported", "terminal.reported"] })
    );
    assert!(
        Producer::unacknowledged_position(&name, &positions)
            .unwrap()
            .is_none()
    );
    let admitted = Position::load(&positions, &name).unwrap();
    assert_eq!(admitted.cursor["segment"], 1);
    assert_eq!(admitted.cursor["part_base"], 1);
    assert_eq!(admitted.cursor["inner"]["offset"], 0);
    assert_eq!(
        admitted.cursor["last_material"],
        pending.cursor["last_material"]
    );
    assert!(!segment.exists());
    assert_eq!(
        spool.join("000000000001.stream").metadata().unwrap().len(),
        0
    );
}
