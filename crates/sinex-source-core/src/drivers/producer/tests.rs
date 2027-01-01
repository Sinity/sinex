use super::*;
use crate::Reader;
use serde_json::json;
const CHUNK_BYTES: usize = 64 * 1024;
fn synthetic_bytes(length: usize) -> Vec<u8> {
    let mut bytes = vec![0; length];
    blake3::Hasher::new()
        .update(b"synthetic encoded upload fixture")
        .finalize_xof()
        .fill(&mut bytes);
    bytes
}

fn event(n: usize) -> ProducerEvent {
    ProducerEvent {
        kind: sinex_model::KindRef {
            name: "window.focused".into(),
            version: 2,
        },
        payload: json!({"title": "x".repeat(n)}),
        location: None,
        output_index: 0,
        parents: vec![],
        reading_order: Some(0),
        class: Default::default(),
    }
}

#[devkit::test]
fn frames_fit_one_message_and_a_large_event_travels_alone() {
    let frames = split(vec![
        event(300_000),
        event(300_000),
        event(10),
        event(2_000_000),
    ]);
    assert_eq!(
        frames.iter().map(Vec::len).collect::<Vec<_>>(),
        vec![1, 2, 1]
    );
}

#[path = "../../../tests/support/producer.rs"]
mod support;
use support::{refusing, standin, standin_with_refusal};

/// Keep the deployed envelope and JSON independent of the producer's
/// current save path. A field rename must not silently update the input.
fn deployed_sample(path: &Path, sample: &Value) {
    let dir = path.parent().unwrap();
    std::fs::create_dir_all(dir).unwrap();
    let file = std::fs::File::options()
        .create_new(true)
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    hashed_blobs::Preparation::new(dir)
        .unwrap()
        .plain_into_checked(
            file,
            serde_json::to_vec(sample).unwrap().as_slice(),
            3,
            || Ok::<_, hashed_blobs::Error>(()),
        )
        .unwrap();
}

/// Restart with a material and its reading still awaiting acknowledgment.
/// The receiver refuses the second chunk once, forcing a fresh upload.
#[devkit::test(multi_thread)]
async fn deployed_state_samples_resend_an_unacknowledged_batch_with_uploaded_bytes() {
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let received = standin_with_refusal(
        &nats,
        &subjects,
        "node-test",
        Some(CHUNK_BYTES as u64),
        0,
        FrameRefusal::Content,
    )
    .await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("positions");
    let store = Store::open(&dir.path().join("store")).unwrap();
    let bytes = synthetic_bytes(3 * CHUNK_BYTES / 2);
    let blob = format!("blake3:{}", blake3::hash(&bytes));
    let file = dir.path().join("material");
    // Neither the already admitted prefix nor the later append belongs
    // to the pending frame. No staged copy can mask a lost range.
    std::fs::write(&file, [b"old".as_slice(), &bytes, b"later"].concat()).unwrap();
    let id = "018f0000-0000-7000-8000-000000000002";
    let source = json!({"name":"synthetic.source","version":1});
    let pending = json!({
        "frames": [
            {"kind":"material", "frame":"b/material", "material":{
                "source":source, "id":id, "input":{"kind":"file","locator":"/synthetic","host":"node"},
                "blob":blob, "length":bytes.len(), "parser":"p", "parser_version":1,
                "part_index":1, "previous_part":"018f0000-0000-7000-8000-000000000001",
                "manifest":{"file_offset":3, "previous_through":3}
            }},
            {"kind":"events", "frame":"b/events", "source":source, "events":[{
                "kind":{"name":"window.focused","version":2},
                "payload":{"title":"example"}, "location":{"material":id,"record_offset":0},
                "output_index":0, "parents":[], "reading_order":3, "class":"guarded"
            }]}
        ],
        "position":{
            "cursor":{"segment":7, "part_base":0, "last_material":id,
                "inner":{"offset":3+bytes.len(), "size":3+bytes.len(),
                    "mtime_ns":10, "ctime_ns":11, "inode":23, "looked_ns":30,
                    "window":null, "material":id, "part_index":1, "through":bytes.len()}},
            "carry":{"partial":"next"}, "capture_failures":[]
        },
        "sources":[{"path":file.as_os_str().as_encoded_bytes(),"offset":3,"length":bytes.len(),"blob":blob}],
        "mismatch":null, "skip_position":null, "records":1, "refusal":null, "reporting_failure":false
    });
    deployed_sample(&state.join("b.unacknowledged.json"), &pending);

    let mut producer = Producer::connect(
        nats.url(),
        None,
        subjects,
        "node-test",
        &sinex_protocol::ProducerHello::default(),
    )
    .await
    .unwrap()
    .upload_bytes(Store::open(&store.0).unwrap());
    let (position, recovered) = producer.position("b", &state, &store).await.unwrap();
    assert!(recovered);
    assert_eq!(serde_json::to_value(position).unwrap(), pending["position"]);
    let saved = Position::load(&state, "b").unwrap();
    assert_eq!(serde_json::to_value(saved).unwrap(), pending["position"]);
    assert!(UnacknowledgedFrames::load(&state, "b").unwrap().is_none());
    let received_frames = received.lock().unwrap().clone();
    assert_chunks(&received_frames[..2], &bytes);
    assert_chunks(&received_frames[2..4], &bytes);
    assert_ne!(received_frames[0].frame(), received_frames[2].frame());
    let [Ingress::Material { frame, material }, events] = &received_frames[4..] else {
        panic!("expected retried material followed by its events");
    };
    assert!(frame.starts_with("b/material/retry/"));
    assert_eq!(
        serde_json::to_value(material).unwrap(),
        pending["frames"][0]["material"]
    );
    // Unknown manifest fields survive serialization in the flattened map.
    // The reader must still recognize the original range and lineage.
    assert_eq!(material.manifest.file_offset, Some(3));
    assert_eq!(material.manifest.previous_through, Some(3));
    assert_eq!(serde_json::to_value(events).unwrap(), pending["frames"][1]);

    // A stop after the last acknowledgment, before the position rename: the
    // journal survives as last saved, naming the material by its second
    // attempt, but neither copy of the material need survive. The recorded
    // material receipt must suffice even on a retry on the same connection.
    let mut last = pending.clone();
    last["frames"][0]["frame"] = json!(frame);
    std::fs::remove_file(file).unwrap();
    std::fs::remove_file(Position::path(&state, "b")).unwrap();
    deployed_sample(&state.join("b.unacknowledged.json"), &last);
    let (recovered, resent) = producer.position("b", &state, &store).await.unwrap();
    assert!(resent);
    assert_eq!(
        serde_json::to_value(recovered).unwrap(),
        pending["position"]
    );
    assert!(UnacknowledgedFrames::load(&state, "b").unwrap().is_none());

    // A frame too big for one message is stored, uploaded and named.
    received.lock().unwrap().clear();
    let big = Ingress::Events {
        source: None,
        frame: "b/big".into(),
        events: vec![event(2 * producer.max_message)],
        failures: vec![],
    };
    let prepared = producer
        .prepare(&big, &Snapshots::default(), &store)
        .unwrap();
    assert!(matches!(prepared.as_ref(), Ingress::LargeFrame { frame, .. } if frame == "b/big"));
    producer.deliver(prepared, &store).await.unwrap();
    let got = received.lock().unwrap();
    assert!(matches!(got.last(), Some(Ingress::LargeFrame { frame, .. }) if frame == "b/big"));
    assert!(matches!(got.first(), Some(Ingress::Chunk { .. })));
}

/// Writing a Position or UnacknowledgedFrames would also rename the sample
/// when a field changes, hiding data lost through serde defaults.
#[devkit::test]
fn deployed_state_samples_read_as_current() {
    use crate::drivers::{append_file, live_stream};
    use sinex_model::{Class, Timestamp};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let binding = "hyprland@h";
    assert!(Position::load(root, binding).unwrap().cursor.is_null());
    let id = "018f0000-0000-7000-8000-000000000001";
    let range = json!({"path": [97, 255], "offset": 3, "length": 9, "blob": "synthetic"});
    let position = json!({
        "cursor": {
            "segment": 3, "part_base": 4, "last_material": id,
            "inner": {"offset": 12, "size": 20, "mtime_ns": 10, "ctime_ns": 11,
                "inode": 23, "looked_ns": 30, "window": "prefix", "material": id,
                "part_index": 1, "through": 9}
        },
        "carry": {"pending":{"class":"editor", "title":"example", "received_ns":"17"},
                  "titles":{"aa":"example"}},
        "capture_failures": [{"ranges": [range], "reason": "unreadable"}]
    });
    deployed_sample(&root.join("hyprland_h.json"), &position);
    let saved = Position::load(root, binding).unwrap();
    assert_eq!(serde_json::to_value(&saved).unwrap(), position);
    saved.save(root, binding).unwrap();
    let reopened = Position::load(root, binding).unwrap();
    assert_eq!(serde_json::to_value(reopened).unwrap(), position);
    let cursor: live_stream::Cursor = serde_json::from_value(saved.cursor).unwrap();
    assert_eq!(serde_json::to_value(&cursor).unwrap(), position["cursor"]);
    let inner: append_file::Cursor = serde_json::from_value(cursor.inner).unwrap();
    assert_eq!(
        serde_json::to_value(inner).unwrap(),
        position["cursor"]["inner"]
    );

    let mut next = position.clone();
    next["cursor"]["inner"]["offset"] = json!(20);
    next["carry"] = json!({"titles":{"aa":"updated"}});
    let pending = json!({
        "frames": [{"kind":"events", "frame":"synthetic/events",
            "source":{"name":"desktop.hyprland","version":5},
            "events":[{"kind":{"name":"window.focused","version":2},
                "payload":{"title":"example"}, "location":{"material":id,"record_offset":12},
                "output_index":1, "parents":[], "reading_order":7, "class":"guarded"}]}],
        "position":next, "sources":[range], "records":1,
        "mismatch":{"fingerprint":"seen", "reason":"different bytes", "attempts":2},
        "skip_position":position, "refusal":"bytes", "reporting_failure":true
    });
    deployed_sample(&root.join("hyprland_h.unacknowledged.json"), &pending);
    let batch = UnacknowledgedFrames::load(root, binding).unwrap().unwrap();
    assert_eq!(serde_json::to_value(&batch).unwrap(), pending);
    let [Ingress::Events { events, .. }] = batch.frames.as_slice() else {
        panic!("one saved event frame");
    };
    assert_eq!(events[0].class, Class::Guarded);
    assert_eq!(events[0].location.unwrap().record_offset, 12);
    assert_eq!(batch.refusal, Some(FrameRefusal::Bytes));
    assert!(batch.reporting_failure);
    assert_eq!(batch.mismatch.unwrap().attempts, 2);
    assert_eq!(batch.position.cursor["inner"]["offset"], 20);
    assert_eq!(batch.skip_position.unwrap().cursor["inner"]["offset"], 12);

    std::fs::write(
        root.join("unable.json"),
        br#"{"since":"1970-01-01T00:00:02Z","outage":"disconnected","reason":"socket closed"}"#,
    )
    .unwrap();
    assert_eq!(
        live_stream::stored_unable(root).unwrap().unwrap(),
        live_stream::Unable {
            since: Timestamp::from_unix_secs(2).unwrap(),
            outage: live_stream::Outage::Disconnected,
            reason: "socket closed".into(),
        }
    );
}

impl Producer {
    async fn transfer_for_test(
        &mut self,
        frame: &str,
        root: &Path,
    ) -> Result<(), sinex_transport::producer::SubmitError> {
        let envelope = Ingress::Events {
            source: None,
            frame: frame.into(),
            events: vec![],
            failures: vec![],
        };
        sinex_transport::producer::transfer_frame(
            &self.client,
            &self.subjects,
            &self.name,
            &mut self.acks,
            root,
            &envelope,
            ACK_WAIT,
        )
        .await
    }
}

fn assert_chunks(frames: &[Ingress], expected: &[u8]) {
    let mut bytes = Vec::new();
    let mut encoding = None;
    for frame in frames {
        let Ingress::Chunk {
            offset,
            total,
            data,
            descriptor,
            ..
        } = frame
        else {
            panic!("not a chunk")
        };
        let found = hashed_blobs::EncodedBlob::decode(descriptor).unwrap();
        if let Some(previous) = &encoding {
            assert_eq!(previous, &found);
        } else {
            encoding = Some(found.clone());
        }
        assert_eq!(*offset, bytes.len() as u64);
        assert_eq!(*total, found.stored_len);
        assert_eq!(
            found.hash.to_string(),
            format!("blake3:{}", blake3::hash(expected).to_hex())
        );
        assert_eq!(found.decoded_len, expected.len() as u64);
        let chunk = data;
        assert!(chunk.len() <= CHUNK_BYTES);
        bytes.extend_from_slice(chunk);
    }
    let descriptor = encoding.expect("even an empty blob has encoded framing");
    assert_eq!(bytes.len() as u64, descriptor.stored_len);
    let mut file = tempfile::tempfile().unwrap();
    std::io::Write::write_all(&mut file, &bytes).unwrap();
    let prepared = hashed_blobs::Prepared::from_encoded(
        file,
        descriptor,
        None,
        hashed_blobs::ReadLimits::default(),
    )
    .unwrap();
    let mut decoded = Vec::new();
    prepared
        .reader(None, hashed_blobs::ReadLimits::default())
        .unwrap()
        .read_to_end(&mut decoded)
        .unwrap();
    assert_eq!(decoded, expected);
}

fn assert_large_frame_transfers(wire: &[Ingress]) {
    for frame in wire {
        if let Ingress::LargeFrame {
            frame,
            blob,
            length,
        } = frame
        {
            let chunks: Vec<_> = wire.iter().filter(|item| matches!(item, Ingress::Chunk { for_frame, blob: name, .. } if for_frame == frame && name == blob)).collect();
            assert!(
                !chunks.is_empty(),
                "large frame must transfer encoded frame bytes"
            );
            let mut encoded = Vec::new();
            let mut descriptor = None;
            for chunk in chunks {
                let Ingress::Chunk {
                    offset,
                    total,
                    data,
                    descriptor: raw,
                    ..
                } = chunk
                else {
                    unreachable!()
                };
                let found = hashed_blobs::EncodedBlob::decode(raw).unwrap();
                assert_eq!(*offset, encoded.len() as u64);
                assert_eq!(*total, found.stored_len);
                assert_eq!(found.hash.to_string(), *blob);
                assert_eq!(found.decoded_len, *length);
                if let Some(previous) = &descriptor {
                    assert_eq!(previous, &found);
                }
                descriptor = Some(found);
                encoded.extend_from_slice(data);
            }
            let mut file = tempfile::tempfile().unwrap();
            std::io::Write::write_all(&mut file, &encoded).unwrap();
            let prepared = hashed_blobs::Prepared::from_encoded(
                file,
                descriptor.unwrap(),
                None,
                hashed_blobs::ReadLimits::default(),
            )
            .unwrap();
            let decoded: Ingress = serde_json::from_reader(
                prepared
                    .reader(None, hashed_blobs::ReadLimits::default())
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(decoded.frame(), frame);
        }
    }
}

#[devkit::test(multi_thread)]
async fn streamed_upload_preserves_empty_and_chunk_boundary_materials() {
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let received = standin(&nats, &subjects, "boundaries").await;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let mut producer = Producer::connect(
        nats.url(),
        None,
        subjects,
        "boundaries",
        &sinex_protocol::ProducerHello::default(),
    )
    .await
    .unwrap()
    .upload_bytes(Store::open(dir.path()).unwrap());
    for length in [
        0,
        1,
        CHUNK_BYTES,
        2 * CHUNK_BYTES,
        2 * CHUNK_BYTES + 19,
        9 * CHUNK_BYTES + 19,
    ] {
        let bytes = synthetic_bytes(length);
        let path = dir.path().join("input");
        std::fs::write(&path, &bytes).unwrap();
        let frame = format!("upload-{length}");
        spooled(&store, "boundaries", &bytes, &frame);
        received.lock().unwrap().clear();
        producer
            .transfer_for_test(&frame, dir.path())
            .await
            .unwrap();
        let frames = received.lock().unwrap();
        let Ingress::Chunk { total, .. } = &frames[0] else {
            panic!("chunk")
        };
        assert_eq!(frames.len(), (*total as usize).div_ceil(CHUNK_BYTES));
        assert_chunks(&frames, &bytes);
    }
}

#[devkit::test(multi_thread)]
async fn damaged_producer_material_sends_no_chunks() {
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let received = standin(&nats, &subjects, "damaged").await;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let bytes = b"synthetic stored material";
    let blob = spooled(&store, "damaged", bytes, "damaged-frame");
    let path = frame_bytes::directory(dir.path(), "damaged", "damaged-frame").join(&blob[7..]);
    std::fs::write(&path, b"damaged").unwrap();
    let mut producer = Producer::connect(
        nats.url(),
        None,
        subjects,
        "damaged",
        &sinex_protocol::ProducerHello::default(),
    )
    .await
    .unwrap()
    .upload_bytes(store);
    assert!(
        producer
            .transfer_for_test("damaged-frame", dir.path())
            .await
            .is_err()
    );
    assert!(received.lock().unwrap().is_empty());
}

#[devkit::test]
fn malformed_producer_blob_names_are_errors() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    for name in [
        format!("blake3:xé{}", "a".repeat(61)),
        format!("blake3:{}", "g".repeat(64)),
        "blake3:ab".into(),
        format!("sha256:{}", "a".repeat(64)),
    ] {
        assert!(
            frame_bytes::reader(&store.0, "invalid", "frame", &name, 1).is_err(),
            "{name}"
        );
    }
}

/// Write `bytes` to the spool of `frame` and return their name.
fn spooled(store: &Store, producer: &str, bytes: &[u8], frame: &str) -> String {
    let blob = format!("blake3:{}", blake3::hash(bytes).to_hex());
    frame_bytes::write(&store.0, producer, frame, &blob, bytes.len() as u64, bytes).unwrap();
    blob
}

#[devkit::test(multi_thread)]
async fn a_recorded_invalid_frame_is_skipped_and_the_next_frame_is_sent() {
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let received =
        standin_with_refusal(&nats, &subjects, "invalid", None, 1, FrameRefusal::Content).await;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&dir.path().join("store")).unwrap();
    let state = dir.path().join("positions");
    let mut producer = Producer::connect(
        nats.url(),
        None,
        subjects,
        "invalid",
        &sinex_protocol::ProducerHello::default(),
    )
    .await
    .unwrap();
    let invalid = Ingress::Events {
        source: None,
        frame: "invalid".into(),
        events: vec![event(2 * producer.max_message)],
        failures: vec![],
    };
    UnacknowledgedFrames {
        frames: vec![
            Ingress::Events {
                source: None,
                frame: "first".into(),
                events: vec![event(1)],
                failures: vec![],
            },
            invalid,
            Ingress::Events {
                source: None,
                frame: "valid".into(),
                events: vec![event(1)],
                failures: vec![],
            },
        ],
        position: Position {
            cursor: json!({"segment":3}),
            carry: Value::Null,
            capture_failures: Vec::new(),
        },
        sources: Vec::new(),
        mismatch: None,
        skip_position: None,
        records: 0,
        refusal: None,
        reporting_failure: false,
    }
    .save(&state, "binding")
    .unwrap();
    assert_eq!(
        Producer::unacknowledged_frames("binding", &state).unwrap(),
        3
    );
    assert_eq!(
        producer
            .position("binding", &state, &store)
            .await
            .unwrap()
            .0
            .cursor,
        json!({"segment":3})
    );
    assert_eq!(
        Producer::unacknowledged_frames("binding", &state).unwrap(),
        0
    );
    assert!(
        UnacknowledgedFrames::load(&state, "binding")
            .unwrap()
            .is_none()
    );
    assert_eq!(
        received
            .lock()
            .unwrap()
            .iter()
            .filter(|frame| !matches!(frame, Ingress::Chunk { .. }))
            .map(Ingress::frame)
            .collect::<Vec<_>>(),
        vec!["first", "invalid", "valid"]
    );
}

#[devkit::test(multi_thread)]
async fn three_identical_byte_refusals_keep_the_spool_and_advance_without_a_part_link() {
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let received =
        standin_with_refusal(&nats, &subjects, "bytes", None, 3, FrameRefusal::Bytes).await;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&dir.path().join("store")).unwrap();
    let state = dir.path().join("positions");
    let mut producer = Producer::connect(
        nats.url(),
        None,
        subjects,
        "bytes",
        &ProducerHello::default(),
    )
    .await
    .unwrap()
    .upload_bytes(Store::open(&store.0).unwrap());
    let path = dir.path().join("000000000000.ndjson");
    let bytes = b"synthetic spool range\n";
    std::fs::write(&path, bytes).unwrap();
    let material = sinex_model::MaterialId::new();
    let blob = format!("blake3:{}", blake3::hash(bytes).to_hex());
    let material_frame = Ingress::Material {
        frame: "material".into(),
        material: Box::new(MaterialFrame {
            source: sinex_model::SourceRef {
                name: "synthetic.source".into(),
                version: 1,
            },
            id: material,
            input: sinex_model::InputRef {
                kind: "socket".into(),
                locator: "synthetic".into(),
                host: "test".into(),
            },
            blob: blob.clone(),
            length: bytes.len() as u64,
            chunks: Vec::new(),
            parser: "synthetic".into(),
            parser_version: 1,
            part_index: 0,
            previous_part: None,
            manifest: Default::default(),
        }),
    };
    // This material is sent as a large frame, so the same refusal test also
    // covers byte failures in its JSON transfer.
    producer.max_message = 1;
    UnacknowledgedFrames {
        frames: vec![material_frame, Ingress::Events { source:None,
frame: "dependent".into(), events: vec![event(1)], failures: vec![] }],
        position: Position { cursor: json!({"segment":0,"last_material":material,"part_base":0,"inner":{"offset":4,"material":material,"part_index":0,"through":4}}), ..Position::default() },
        skip_position: Some(Position { cursor: json!({"segment":0,"last_material":material,"part_base":0,"inner":{"offset":bytes.len(),"material":material,"part_index":0,"through":bytes.len()}}), carry: json!({"after":"whole material"}), ..Position::default() }),
        records: 2,
        refusal: None,
        reporting_failure: false,
        sources: vec![CapturedRange { path: path.clone(), offset: 0, length: bytes.len() as u64, blob }], mismatch: None,
    }.save(&state, "binding").unwrap();
    let health = crate::drivers::spool_health::Counter::default();
    health.lock().unwrap().captured_line(0, bytes.len() as u64);
    producer.monitor("binding", health.clone());
    let (position, recovered) = producer.position("binding", &state, &store).await.unwrap();
    assert!(recovered);
    {
        let report = health.lock().unwrap();
        assert_eq!(report.bytes, 0);
        assert_eq!(report.capture_failures, 1);
        assert_eq!(
            report.last_capture_failure.as_ref(),
            Some(&position.capture_failures[0].reason)
        );
    }
    assert_eq!(position.capture_failures.len(), 1);
    assert_eq!(position.capture_failures[0].ranges[0].path, path);
    assert_eq!(position.cursor["inner"]["offset"], bytes.len());
    assert_eq!(position.carry, json!({"after":"whole material"}));
    assert!(position.cursor["inner"]["material"].is_null());
    assert!(position.cursor["last_material"].is_null());
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    let received = received.lock().unwrap();
    let frames: Vec<_> = received
        .iter()
        .filter(|frame| !matches!(frame, Ingress::Chunk { .. }))
        .collect();
    assert_eq!(frames.len(), 3);
    assert!(
        frames
            .iter()
            .all(|frame| matches!(frame, Ingress::LargeFrame { .. }))
    );
    assert_large_frame_transfers(&received);
    drop(received);
    assert!(
        UnacknowledgedFrames::load(&state, "binding")
            .unwrap()
            .is_none()
    );
    // A new producer reads the same position and its failure.
    assert_eq!(
        Position::load(&state, "binding")
            .unwrap()
            .capture_failures
            .len(),
        1
    );
    assert!(!state.join("refused").exists());
}

#[devkit::test(multi_thread)]
async fn a_byte_refusal_rebuilds_a_large_frame_and_succeeds_on_the_next_attempt() {
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let received =
        standin_with_refusal(&nats, &subjects, "repair", None, 1, FrameRefusal::Bytes).await;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let state = dir.path().join("positions");
    let mut producer = Producer::connect(
        nats.url(),
        None,
        subjects,
        "repair",
        &ProducerHello::default(),
    )
    .await
    .unwrap()
    .upload_bytes(Store::open(&store.0).unwrap());
    producer.max_message = 1;
    UnacknowledgedFrames {
        frames: vec![Ingress::Events {
            source: None,
            frame: "events".into(),
            events: vec![event(1)],
            failures: vec![],
        }],
        position: Position {
            cursor: json!({"segment":1}),
            ..Position::default()
        },
        sources: vec![],
        mismatch: None,
        skip_position: None,
        records: 0,
        refusal: None,
        reporting_failure: false,
    }
    .save(&state, "binding")
    .unwrap();
    let (position, recovered) = producer.position("binding", &state, &store).await.unwrap();
    assert!(recovered);
    assert!(position.capture_failures.is_empty());
    let wire = received.lock().unwrap();
    assert_large_frame_transfers(&wire);
    let received: Vec<_> = wire
        .iter()
        .filter(|frame| !matches!(frame, Ingress::Chunk { .. }))
        .collect();
    assert_eq!(received.len(), 2);
    assert_ne!(received[0].frame(), received[1].frame());
    let json_bytes = |frame: &Ingress| {
        let Ingress::LargeFrame { blob, length, .. } = frame else {
            panic!("large frame")
        };
        (blob.clone(), *length)
    };
    // Both attempts were rebuilt from the same frame. Only its name changes.
    assert_ne!(json_bytes(received[0]).0, json_bytes(received[1]).0);
    assert_eq!(position.cursor, json!({"segment":1}));
}

#[devkit::test(multi_thread)]
async fn a_restart_after_a_fix_retries_malformed_and_material_content_refusals() {
    for (kind, material_frame, large) in [
        (FrameRefusal::Malformed, false, false),
        (FrameRefusal::Malformed, false, true),
        (FrameRefusal::Content, true, false),
        (FrameRefusal::Configuration, false, false),
    ] {
        let nats = devkit::nats::test_nats().unwrap();
        let subjects = Subjects::new(nats.prefix());
        let received = refusing(&nats, &subjects, "restart", None, 1, kind, material_frame).await;
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let state = dir.path().join("positions");
        let bytes = b"synthetic source bytes";
        let source = dir.path().join("source");
        std::fs::write(&source, bytes).unwrap();
        let blob = format!("blake3:{}", blake3::hash(bytes).to_hex());
        let frame = if material_frame {
            Ingress::Material {
                frame: "broken".into(),
                material: Box::new(MaterialFrame {
                    source: sinex_model::SourceRef {
                        name: "synthetic.source".into(),
                        version: 1,
                    },
                    id: sinex_model::MaterialId::new(),
                    input: sinex_model::InputRef {
                        kind: "file".into(),
                        locator: "synthetic".into(),
                        host: "test".into(),
                    },
                    blob: blob.clone(),
                    length: bytes.len() as u64,
                    chunks: Vec::new(),
                    parser: "synthetic".into(),
                    parser_version: 1,
                    part_index: 0,
                    previous_part: None,
                    manifest: Default::default(),
                }),
            }
        } else {
            Ingress::Events {
                source: None,
                frame: "broken".into(),
                events: vec![event(1)],
                failures: vec![],
            }
        };
        UnacknowledgedFrames {
            frames: vec![frame],
            position: Position {
                cursor: json!({"segment":1}),
                ..Default::default()
            },
            sources: vec![CapturedRange {
                path: source,
                offset: 0,
                length: bytes.len() as u64,
                blob,
            }],
            mismatch: None,
            skip_position: None,
            records: 1,
            refusal: None,
            reporting_failure: false,
        }
        .save(&state, "binding")
        .unwrap();
        let mut producer = Producer::connect(
            nats.url(),
            None,
            subjects.clone(),
            "restart",
            &ProducerHello::default(),
        )
        .await
        .unwrap()
        .upload_bytes(Store::open(&store.0).unwrap());
        if large {
            producer.max_message = 1;
        }
        assert!(matches!(
            producer.position("binding", &state, &store).await,
            Err(Error::Refused { recorded: true, .. })
        ));
        assert!(Position::load(&state, "binding").unwrap().cursor.is_null());
        if kind == FrameRefusal::Malformed && !large {
            // A crash can happen after the daemon records the refusal and before the local save.
            let mut interrupted = UnacknowledgedFrames::load(&state, "binding")
                .unwrap()
                .unwrap();
            interrupted.refusal = None;
            interrupted.save(&state, "binding").unwrap();
        }
        drop(producer);
        let mut producer = Producer::connect(
            nats.url(),
            None,
            subjects,
            "restart",
            &ProducerHello::default(),
        )
        .await
        .unwrap()
        .upload_bytes(Store::open(&store.0).unwrap());
        if large {
            producer.max_message = 1;
        }
        let (position, recovered) = producer.position("binding", &state, &store).await.unwrap();
        assert!(recovered);
        assert_eq!(position.cursor, json!({"segment":1}));
        assert!(
            UnacknowledgedFrames::load(&state, "binding")
                .unwrap()
                .is_none()
        );
        let wire = received.lock().unwrap();
        assert_large_frame_transfers(&wire);
        let received: Vec<_> = wire
            .iter()
            .filter(|frame| !matches!(frame, Ingress::Chunk { .. }))
            .collect();
        assert_eq!(received.len(), 2);
        assert!(received[1].frame().contains("/retry/"));
        assert_ne!(received[0].frame(), received[1].frame());
    }
}

#[devkit::test]
fn plaintext_positions_and_unacknowledged_frames_require_draining() {
    let dir = tempfile::tempdir().unwrap();
    let position = Position::path(dir.path(), "binding");
    let bytes = br#"{"cursor":{"segment":4},"carry":{"partial":"synthetic"}}"#;
    std::fs::write(&position, bytes).unwrap();
    let error = Position::load(dir.path(), "binding")
        .unwrap_err()
        .to_string();
    assert!(error.contains("invalid encoded producer state"), "{error}");
    assert_eq!(std::fs::read(&position).unwrap(), bytes);
    // Missing optional fields still default inside the current encoded format.
    store_state(&position, &serde_json::from_slice::<Value>(bytes).unwrap()).unwrap();
    let loaded = Position::load(dir.path(), "binding").unwrap();
    assert_eq!(loaded.cursor, json!({"segment":4}));
    assert_eq!(loaded.carry, json!({"partial":"synthetic"}));
    assert!(loaded.capture_failures.is_empty());
    let path = UnacknowledgedFrames::path(dir.path(), "binding");
    let bytes = br#"{"frames":[{"kind":"large_frame","frame":"saved","blob":"synthetic","length":12}],"position":{"cursor":{},"carry":null}}"#;
    std::fs::write(&path, bytes).unwrap();
    let error = Producer::unacknowledged_position("binding", dir.path())
        .unwrap_err()
        .to_string();
    assert!(error.contains(path.to_str().unwrap()), "{error}");
    assert!(error.contains("drain the old producer first"), "{error}");
    assert_eq!(std::fs::read(path).unwrap(), bytes);
}

#[devkit::test(multi_thread)]
async fn a_stale_malformed_acknowledgment_does_not_refuse_another_frame() {
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let received = standin(&nats, &subjects, "delayed").await;
    let mut producer = Producer::connect(
        nats.url(),
        None,
        subjects.clone(),
        "delayed",
        &ProducerHello::default(),
    )
    .await
    .unwrap();
    let client = async_nats::connect(nats.url()).await.unwrap();
    let stale = sinex_protocol::AckHint {
        number: 999,
        frame_hash: blake3::hash(b"malformed/another-frame")
            .to_hex()
            .to_string(),
    };
    client
        .publish(
            subjects.ack("delayed"),
            serde_json::to_vec(&stale).unwrap().into(),
        )
        .await
        .unwrap();
    client.flush().await.unwrap();
    let frame = Ingress::Events {
        source: None,
        frame: "valid".into(),
        events: vec![event(1)],
        failures: vec![],
    };
    let (submission, staged) = Submission::sized(&frame, producer.max_message).unwrap();
    assert!(staged.is_none());
    let ack = producer.send(submission).await.unwrap();
    assert_eq!(ack.frame, "valid");
    assert_eq!(ack.admitted().len(), 1);
    assert_eq!(received.lock().unwrap().len(), 1);
}

#[devkit::test]
fn failed_segments_survive_cleanup_and_raw_paths_survive_restart() {
    use std::os::unix::ffi::OsStringExt;
    let dir = tempfile::tempdir().unwrap();
    let spool = dir
        .path()
        .join(std::ffi::OsString::from_vec(b"spool-\xff".to_vec()));
    std::fs::create_dir(&spool).unwrap();
    let segment = |n: u64| {
        let suffix = if n.is_multiple_of(2) {
            "stream"
        } else {
            "ndjson"
        };
        spool.join(format!("{n:012}.{suffix}"))
    };
    for n in 0..=64 {
        std::fs::write(segment(n), n.to_le_bytes()).unwrap();
    }
    let position = Position {
        cursor: serde_json::to_value(super::super::live_stream::Cursor {
            segment: 64,
            ..Default::default()
        })
        .unwrap(),
        capture_failures: (0..32)
            .map(|n| CaptureFailure {
                ranges: vec![CapturedRange {
                    path: segment(n),
                    offset: 3,
                    length: 4,
                    blob: "synthetic".into(),
                }],
                reason: "three byte refusals".into(),
            })
            .collect(),
        ..Position::default()
    };
    position.save(dir.path(), "binding").unwrap();
    let restored = Position::load(dir.path(), "binding").unwrap();
    assert_eq!(restored.capture_failures[0].ranges[0].path, segment(0));
    let mut driver = super::super::live_stream::LiveStream::new(
        spool.clone(),
        sinex_model::InputRef {
            kind: "socket".into(),
            locator: "synthetic".into(),
            host: "test".into(),
        },
    );
    assert_eq!(restored.release_spool(&mut driver).unwrap(), 32);
    assert_eq!(restored.release_spool(&mut driver).unwrap(), 0);
    for n in 0..=64 {
        if n < 32 || n == 64 {
            assert_eq!(std::fs::read(segment(n)).unwrap(), n.to_le_bytes());
        } else {
            assert!(!segment(n).exists());
        }
    }
    assert_eq!(driver.committed(&restored.cursor).unwrap(), 32);
    assert!(segment(64).exists());
}

#[devkit::test(multi_thread)]
async fn byte_mismatch_count_survives_a_producer_restart() {
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let received =
        standin_with_refusal(&nats, &subjects, "restart", None, 4, FrameRefusal::Bytes).await;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let state = dir.path().join("positions");
    let spool = dir.path().join("spool.ndjson");
    std::fs::write(&spool, b"synthetic spool range\n").unwrap();
    let sources = vec![CapturedRange {
        path: spool.clone(),
        offset: 0,
        length: 22,
        blob: "synthetic".into(),
    }];
    let mismatch = ByteMismatch {
        fingerprint: fingerprint(&sources).unwrap(),
        reason: "synthetic invalid event".into(),
        attempts: 2,
    };
    let material = sinex_model::MaterialId::new();
    let mut events = vec![event(1), event(2)];
    for (index, event) in events.iter_mut().enumerate() {
        event.location = Some(sinex_model::RecordLocation {
            material,
            record_offset: index as u64,
        });
    }
    UnacknowledgedFrames {
        frames: vec![Ingress::Events {
            source: None,
            frame: "events".into(),
            events,
            failures: vec![],
        }],
        position: Position {
            cursor: json!({"segment":1}),
            ..Default::default()
        },
        sources,
        mismatch: Some(mismatch),
        skip_position: None,
        records: 0,
        refusal: None,
        reporting_failure: false,
    }
    .save(&state, "binding")
    .unwrap();
    let mut producer = Producer::connect(
        nats.url(),
        None,
        subjects.clone(),
        "restart",
        &ProducerHello::default(),
    )
    .await
    .unwrap();
    assert!(matches!(
        producer.position("binding", &state, &store).await,
        Err(Error::Refused {
            kind: FrameRefusal::Bytes,
            ..
        })
    ));
    assert!(Position::load(&state, "binding").unwrap().cursor.is_null());
    let pending = UnacknowledgedFrames::load(&state, "binding")
        .unwrap()
        .unwrap();
    assert!(pending.reporting_failure);
    assert_eq!(pending.position.capture_failures.len(), 1);
    drop(producer);
    let mut producer = Producer::connect(
        nats.url(),
        None,
        subjects,
        "restart",
        &ProducerHello::default(),
    )
    .await
    .unwrap();
    let (position, recovered) = producer.position("binding", &state, &store).await.unwrap();
    assert!(recovered);
    let received = received.lock().unwrap();
    assert_eq!(received.len(), 5);
    let Ingress::Events {
        events, failures, ..
    } = &received[4]
    else {
        panic!("failure frame")
    };
    assert!(events.is_empty());
    assert_eq!(failures.len(), 2);
    assert!(
        failures
            .iter()
            .all(|failure| failure.location.material == material
                && failure.reason.contains("three identical byte refusals"))
    );
    assert_eq!(
        Position::load(&state, "binding").unwrap().cursor,
        json!({"segment":1})
    );
    assert_eq!(position.capture_failures.len(), 1);
    assert_eq!(position.capture_failures[0].ranges[0].path, spool);
}

#[devkit::test(multi_thread)]
async fn a_saved_invalid_name_restarts_under_a_valid_attempt_name() {
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let received = standin(&nats, &subjects, "restart-name").await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("positions");
    let store = Store::open(&dir.path().join("store")).unwrap();
    let material = sinex_model::MaterialId::new();
    let prefix = format!("synthetic:/spool/\0@host/events/{material}/0/0");
    UnacknowledgedFrames {
        frames: vec![Ingress::Events {
            source: None,
            frame: prefix,
            events: vec![event(1)],
            failures: vec![],
        }],
        position: Position {
            cursor: json!({"segment":1}),
            ..Default::default()
        },
        sources: vec![],
        mismatch: None,
        skip_position: None,
        records: 1,
        refusal: Some(FrameRefusal::Malformed),
        reporting_failure: false,
    }
    .save(&state, "binding")
    .unwrap();
    let mut producer = Producer::connect(
        nats.url(),
        None,
        subjects,
        "restart-name",
        &ProducerHello::default(),
    )
    .await
    .unwrap();
    let (position, recovered) = producer.position("binding", &state, &store).await.unwrap();
    assert!(recovered);
    assert_eq!(position.cursor, json!({"segment":1}));
    let received = received.lock().unwrap();
    assert_eq!(received.len(), 1);
    let mut frame = received[0].clone();
    assert!(!frame.frame().contains('\0'));
    assert!(frame.frame().starts_with(&format!(
        "synthetic:/spool/\\0@host/events/{material}/0/0/retry/"
    )));
    let first_name = frame.frame().to_owned();
    retry(&mut frame);
    assert_ne!(frame.frame(), first_name);
    assert_eq!(frame.frame().len(), first_name.len());
}

#[devkit::test(multi_thread)]
async fn missing_spool_needs_verified_stored_material_bytes() {
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    standin(&nats, &subjects, "stored").await;
    let mut producer = Producer::connect(
        nats.url(),
        None,
        subjects,
        "stored",
        &ProducerHello::default(),
    )
    .await
    .unwrap();
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    use drivers::live_stream::SpoolWriter;
    use std::io::Write;
    let spool = tempfile::tempdir().unwrap();
    let mut writer = SpoolWriter::open_unwatched(
        sinex_model::Timestamp::now,
        spool.path(),
        Default::default(),
    )
    .unwrap();
    let at = sinex_model::Timestamp::from_unix_secs(3).unwrap();
    let path = spool.path().join("000000000000.stream");
    writer.append(at, b"earlier").unwrap();
    let offset = std::fs::metadata(&path).unwrap().len();
    writer.append(at, b"synthetic ").unwrap();
    writer.append(at, b"stored ").unwrap();
    writer.sync().unwrap();
    drop(writer);
    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"bytes")
        .unwrap();
    let bytes = b"synthetic stored bytes";
    let blob = format!("blake3:{}", blake3::hash(bytes));
    let frame = Ingress::Material {
        frame: "stored/material".into(),
        material: Box::new(MaterialFrame {
            source: sinex_model::SourceRef {
                name: "synthetic.source".into(),
                version: 1,
            },
            id: sinex_model::MaterialId::new(),
            input: sinex_model::InputRef {
                kind: "file".into(),
                locator: "/synthetic".into(),
                host: "fixture".into(),
            },
            blob: blob.clone(),
            length: bytes.len() as u64,
            chunks: Vec::new(),
            parser: "fixture".into(),
            parser_version: 1,
            part_index: 0,
            previous_part: None,
            manifest: sinex_model::Manifest::from_json(json!({
                "file_offset": offset,
                "spool_segment": 0,
                "received_ns": [3000000000_i64, 3000000000_i64, null],
            })),
        }),
    };
    let Ingress::Material { material, .. } = &frame else {
        unreachable!()
    };
    let ranges = [CapturedRange::for_material(spool.path(), material)];
    assert_eq!(ranges[0].path, path);
    assert_eq!(ranges[0].offset, offset);
    assert_eq!(
        ranges[0].length,
        std::fs::metadata(&path).unwrap().len() - offset
    );
    // Rebuild from the physical spool, then from the shorter, verified
    // stored material after its segment disappears.
    producer.rebuild(&frame, &ranges, &store).unwrap();
    // A shortened range that only contains the plain payload still has the
    // expected material hash. It cannot stand in for the captured frames.
    let mut shortened = std::fs::read(&path).unwrap();
    shortened.truncate(offset as usize);
    shortened.extend_from_slice(bytes);
    std::fs::write(&path, shortened).unwrap();
    let without_copy = tempfile::tempdir().unwrap();
    assert!(matches!(
        producer.rebuild(&frame, &ranges, &Store::open(without_copy.path()).unwrap()),
        Err(Error::Refused {
            kind: FrameRefusal::Bytes,
            ..
        })
    ));
    // A copy that cannot be read for now is not a missing one.
    use std::os::unix::fs::PermissionsExt;
    let copy = frame_bytes::directory(&store.0, "stored", frame.frame())
        .join(blob.strip_prefix("blake3:").unwrap());
    let mode = |mode| {
        std::fs::set_permissions(&copy, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    mode(0o000);
    assert!(matches!(
        producer.rebuild(&frame, &ranges, &store),
        Err(Error::Local(_))
    ));
    mode(0o600);
    // A power loss can cut the spool after the synced copy was made. The copy
    // serves then, and also once the segment is gone.
    assert!(producer.rebuild(&frame, &ranges, &store).is_ok());
    std::fs::remove_file(&path).unwrap();
    assert!(producer.rebuild(&frame, &ranges, &store).is_ok());
    // Changing the message budget after restart must preserve the frame
    // directory and the original bytes, even without the source segment.
    let encoded = serde_json::to_vec(&frame).unwrap();
    producer.max_message = encoded.len() + 4096;
    assert_eq!(
        producer.rebuild(&frame, &ranges, &store).unwrap().as_ref(),
        &frame
    );
    producer.max_message -= 1;
    let large = producer.rebuild(&frame, &ranges, &store).unwrap();
    assert_eq!(
        large.as_ref(),
        &Ingress::LargeFrame {
            frame: frame.frame().into(),
            blob: format!("blake3:{}", blake3::hash(&encoded)),
            length: encoded.len() as u64,
        }
    );
    let stored = frame_bytes::directory(&store.0, "stored", frame.frame())
        .join(blob.strip_prefix("blake3:").unwrap());
    // A same-length replacement must fail the hash check; truncation must fail the length check.
    for replacement in [vec![b'x'; bytes.len()], vec![]] {
        std::fs::write(&stored, replacement).unwrap();
        assert!(matches!(
            producer.rebuild(&frame, &ranges, &store),
            Err(Error::Local(_))
        ));
    }
    assert!(!ranges[0].path.exists());
}

#[devkit::test]
fn producer_positions_and_fact_journals_persist_only_the_shared_encoding() {
    let directory = tempfile::tempdir().unwrap();
    let value = "synthetic unfinished record ".repeat(20_000);
    let position = Position {
        carry: json!({"unfinished":value}),
        cursor: json!({"offset":42}),
        ..Default::default()
    };
    position.save(directory.path(), "binding").unwrap();
    let path = Position::path(directory.path(), "binding");
    let disk = std::fs::read(&path).unwrap();
    let json = serde_json::to_vec(&position).unwrap();
    assert!(disk.len() < json.len() / 20);
    assert!(
        !disk
            .windows(4096)
            .any(|bytes| bytes == &value.as_bytes()[..4096])
    );
    assert_eq!(
        Position::load(directory.path(), "binding").unwrap().carry,
        position.carry
    );
    let frames = UnacknowledgedFrames {
        frames: vec![Ingress::Events {
            source: None,
            frame: "synthetic".into(),
            events: vec![event(1_000_000)],
            failures: vec![],
        }],
        position,
        sources: vec![],
        mismatch: None,
        skip_position: None,
        records: 1,
        refusal: None,
        reporting_failure: false,
    };
    frames.save(directory.path(), "binding").unwrap();
    let path = UnacknowledgedFrames::path(directory.path(), "binding");
    let disk = std::fs::read(&path).unwrap();
    let json = serde_json::to_vec(&frames).unwrap();
    assert!(disk.len() < json.len() / 20);
    assert_eq!(
        UnacknowledgedFrames::load(directory.path(), "binding")
            .unwrap()
            .unwrap()
            .frames,
        frames.frames
    );
}

#[devkit::test]
fn failed_readings_keep_source_and_reject_mixed_sources() {
    let source = sinex_model::SourceRef {
        name: "test.synthetic".into(),
        version: 7,
    };
    let make = |source| {
        let mut reading = event(1);
        reading.location = Some(sinex_model::RecordLocation {
            material: sinex_model::MaterialId::new(),
            record_offset: 0,
        });
        Ingress::Events {
            source: Some(source),
            frame: "test/reading".into(),
            events: vec![reading],
            failures: vec![],
        }
    };
    let frame = make(source.clone());
    let Ingress::Events {
        source: failed_source,
        events,
        failures,
        ..
    } = failed_events(std::slice::from_ref(&frame), "synthetic byte refusal").unwrap()
    else {
        panic!("failure must be an event frame")
    };
    assert_eq!(failed_source, Some(source));
    assert!(events.is_empty());
    assert_eq!(failures.len(), 1);
    assert!(
        failed_events(
            &[
                frame,
                make(sinex_model::SourceRef {
                    name: "test.other".into(),
                    version: 7
                })
            ],
            "synthetic refusal"
        )
        .is_err()
    );
}

#[devkit::test(multi_thread)]
async fn local_material_is_one_frame() {
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let received = standin(&nats, &subjects, "local").await;
    let root = tempfile::tempdir().unwrap();
    let store = Store::open(root.path()).unwrap();
    let snapshots = Snapshots::default();
    let bytes = synthetic_bytes(3 * CHUNK_BYTES);
    let source = root.path().join("input");
    std::fs::write(&source, &bytes).unwrap();
    let blob = snapshots.put_file(&source).unwrap();
    let frame = Ingress::Material {
        frame: "one-material".into(),
        material: Box::new(MaterialFrame {
            source: sinex_model::SourceRef {
                name: "synthetic.source".into(),
                version: 1,
            },
            id: sinex_model::MaterialId::new(),
            input: sinex_model::InputRef {
                kind: "file".into(),
                locator: "/synthetic/input".into(),
                host: "fixture".into(),
            },
            blob: blob.clone(),
            length: bytes.len() as u64,
            chunks: vec![],
            parser: "p".into(),
            parser_version: 1,
            part_index: 0,
            previous_part: None,
            manifest: sinex_model::Manifest::from_json(json!({})),
        }),
    };
    let mut producer = Producer::connect(
        nats.url(),
        None,
        subjects,
        "local",
        &sinex_protocol::ProducerHello::default(),
    )
    .await
    .unwrap();
    let prepared = producer.prepare(&frame, &snapshots, &store).unwrap();
    assert!(std::ptr::eq(prepared.as_ref(), &frame));
    let ack = producer.deliver(prepared, &store).await.unwrap();
    assert_eq!(ack.refusal(), None);
    assert_eq!(*received.lock().unwrap(), vec![frame]);
    let mut stored = Vec::new();
    frame_bytes::reader(
        root.path(),
        "local",
        "one-material",
        &blob,
        bytes.len() as u64,
    )
    .unwrap()
    .read_to_end(&mut stored)
    .unwrap();
    assert_eq!(stored, bytes);
}
