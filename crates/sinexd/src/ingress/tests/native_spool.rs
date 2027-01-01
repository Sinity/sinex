use super::*;
use crate::replay;
use sinex_source_core::drivers::{
    live_stream::{Rotation, SpoolWriter},
    producer::Store,
};
use sinex_sources::live;

const RECEIVED: i64 = 1_700_000_000;

#[devkit::test(multi_thread)]
async fn session_spool_upload_survives_restart_and_daemon_replay(db: devkit::pg::TestDatabase) {
    let readings = roundtrip(
        db,
        "session",
        "hyprland",
        "workspace.switched",
        [b"workspacev2>>1,first\n", b"workspacev2>>2,second\n"],
    )
    .await;
    for (i, (time, payload)) in readings.iter().enumerate() {
        assert_eq!(*time, RECEIVED + i as i64);
        assert_eq!(payload["workspace_id"], i + 1);
        assert_eq!(payload["host"], "test-host");
    }
}

#[devkit::test(multi_thread)]
async fn journal_spool_upload_keeps_repeated_binary_fields_and_provider_time(
    db: devkit::pg::TestDatabase,
) {
    let readings = roundtrip(db, "node", "journald", "journal.entry", [
        b"__CURSOR=s=0123456789abcdef0123456789abcdef;i=1;b=sample\n__REALTIME_TIMESTAMP=1600000000000000\nMESSAGE=first\nMESSAGE\n\x04\0\0\0\0\0\0\0\n\n\xff\0\n\n",
        b"__CURSOR=second\n__REALTIME_TIMESTAMP=1600000001000000\nMESSAGE=second\n\n",
    ]).await;
    assert_eq!(readings[0].0, 1_600_000_000);
    assert_eq!(
        readings[0].1["fields"]["MESSAGE"],
        json!(["first", [10, 10, 255, 0]])
    );
    assert_eq!(readings[1].0, 1_600_000_001);
    assert_eq!(readings[1].1["cursor"], "second");
}

/// Drain native bytes through the real publisher and broker. Neither the
/// publisher store nor the spool is available when the daemon replays.
async fn roundtrip(
    db: devkit::pg::TestDatabase,
    producer: &str,
    name: &str,
    kind: &str,
    lines: [&[u8]; 2],
) -> Vec<(i64, Value)> {
    let dir = tempfile::tempdir().unwrap();
    use sinex_sources::discovery::{self, CapturedBy, DiscoveryContext};
    let spool = dir.path().join("spool").join(name);
    std::fs::create_dir_all(&spool).unwrap();
    let context = DiscoveryContext {
        host: "test-host".into(),
        spool: dir.path().join("spool"),
        ..Default::default()
    };
    let (format, binding) = if producer == "session" {
        discovery::spools(&context, CapturedBy::Session)
            .unwrap()
            .into_iter()
            .find(|(_, b)| b.source == "desktop.hyprland")
            .unwrap()
    } else {
        live::binding(name, &spool, "test-host", Value::Null).unwrap()
    };
    assert_eq!(binding.input, spool);
    let spec = (format.specs)()[0];
    let grants = serde_json::from_value(json!({
        (producer): {"kind_prefixes": [], "classes": [], "write": {
            "family": "sinex", "host": "test-host",
            "source_prefixes": [spec.name],
            "kind_prefixes": spec.event_types, "classes": ["guarded"]
        }}
    }))
    .unwrap();
    write_access::validate(&grants).unwrap();
    let h = Harness::start_with_grants(db, grants).await;
    let connection = live::Connection {
        clock: sinex_model::Timestamp::now,
        url: h.nats.url().into(),
        password_file: None,
        subjects: h.subjects.clone(),
        producer: producer.into(),
        upload: true,
        ack_wait: Duration::from_secs(10),
        retry: live::Backoff::PUBLISHING,
    };
    let mut capture = SpoolWriter::open(
        sinex_model::Timestamp::now,
        &spool,
        Rotation {
            max_bytes: 1,
            ..Default::default()
        },
    )
    .unwrap();
    for (i, line) in lines.iter().enumerate() {
        capture
            .append(
                sinex_model::Timestamp::from_unix_secs(RECEIVED + i as i64).unwrap(),
                line,
            )
            .unwrap();
    }
    capture.sync().unwrap();
    drop(capture);
    for _ in 0..2 {
        let store = Store::open(&dir.path().join("store")).unwrap();
        live::drain(
            &connection,
            &store,
            &dir.path().join("positions"),
            &Default::default(),
            vec![(format, binding.clone())],
        )
        .await
        .unwrap();
    }
    let mut lines = lines.to_vec();
    if producer == "session" {
        handoff(&h, &connection, dir.path(), format, &binding, kind).await;
        lines.extend(LATER);
    }
    let count = lines.len();
    dir.close().unwrap();

    let before = readings(&h, kind).await;
    assert_eq!(before.len(), count);
    if kind == "journal.entry" {
        // A native sequence and an opaque cursor coexist after publication
        // and replay. Only the native one has an ordered physical key.
        let tags: Vec<i32> = sqlx::query_scalar(
            "SELECT get_byte(equivalence_key,0) FROM core.live_equivalence
             WHERE event_type='journal.entry' AND record_hash IS NULL ORDER BY 1",
        )
        .fetch_all(&h.reads)
        .await
        .unwrap();
        assert_eq!(tags, [0, 4]);
    }
    assert_ne!(before[0].1, before[1].1);
    for (line, (_, material, offset, _, _)) in lines.into_iter().zip(&before) {
        assert_eq!(h.stored(MaterialId(*material)).await, line);
        assert_eq!(*offset, 0);
    }
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    let report = replay::run(
        &mut conn,
        &h.blobs,
        &h.writer,
        replay::Options {
            scope: replay::Scope {
                materials: before.iter().map(|r| r.1).collect(),
                ..Default::default()
            },
            compare: false,
            resume: None,
            actor: "operator".into(),
            unlock: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        (report.materials, report.admitted, report.failures),
        (count, count, 0),
        "{report}"
    );
    let after = readings(&h, kind).await;
    assert_eq!(after.len(), before.len());
    for (
        (id, material, offset, time, payload),
        (new_id, new_material, new_offset, new_time, new_payload),
    ) in before.iter().zip(&after)
    {
        assert_ne!(id, new_id);
        assert_eq!(
            (material, offset, time, payload),
            (new_material, new_offset, new_time, new_payload)
        );
    }
    after
        .into_iter()
        .map(|(_, _, _, time, payload)| (time, payload))
        .collect()
}

#[devkit::test(multi_thread)]
async fn unavailable_capture_reaches_status_without_an_event_and_recovers(
    db: devkit::pg::TestDatabase,
) {
    use sinex_sources::discovery::{self, CapturedBy, DiscoveryContext};
    let root = tempfile::tempdir().unwrap();
    let mut context = DiscoveryContext {
        host: "test-host".into(),
        spool: root.path().join("private-spool"),
        ..Default::default()
    };
    context
        .environment
        .insert("PATH".into(), root.path().display().to_string());
    let grant = |host: &str| {
        json!({"kind_prefixes": [], "classes": [], "write": {
            "family": "sinex", "host": host, "source_prefixes": ["machine.journald"],
            "kind_prefixes": ["journal.entry","capture.gap"], "classes": ["guarded"]
        }})
    };
    let grants =
        serde_json::from_value(json!({"node":grant("test-host"),"elsewhere":grant("other-host")}))
            .unwrap();
    let h = Harness::start_with_grants(db, grants).await;
    let subject = h.subjects.connect("node");
    let mut reports = h.observer.subscribe(subject.clone()).await.unwrap();
    h.observer.flush().await.unwrap();
    let connection = live::Connection {
        clock: sinex_model::Timestamp::now,
        url: h.nats.url().into(),
        password_file: None,
        subjects: h.subjects.clone(),
        producer: "node".into(),
        upload: true,
        ack_wait: Duration::from_secs(10),
        retry: live::Backoff::PUBLISHING,
    };
    let store = Store::open(&root.path().join("store")).unwrap();
    let state = root.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    let positions = state.join("positions");
    let producer = live::run(
        connection,
        &store,
        &positions,
        &context,
        false,
        || {
            let mut plan = discovery::captures(&context, CapturedBy::System)?;
            plan.bindings.clear();
            plan.unavailable
                .retain(|_, stream| stream.report.format == "journald");
            Ok(plan)
        },
        Duration::from_secs(1),
        None,
    );
    let received = async {
        while let Some(message) = reports.next().await {
            if message.reply.is_none() {
                let body: Value = serde_json::from_slice(&message.payload).unwrap();
                assert_eq!(
                    body,
                    json!({"unavailable":[{"format":"journald","stream":"journald","missing":["journalctl"]}]})
                );
                return;
            }
        }
        panic!("report subscription closed")
    };
    tokio::select! {
        result = producer => panic!("producer exited: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(15), received) => result.unwrap(),
    }
    // A reply on the same subscription fences preceding one-way updates.
    let barrier = || async {
        rpc(
            &h.client,
            subject.clone(),
            serde_json::to_vec(&ProducerHello {
                class: sinex_model::Class::Guarded,
                ..Default::default()
            })
            .unwrap(),
        )
        .await
        .unwrap();
    };
    barrier().await;
    let status = h
        .socket::<Value>("reader", "/v1/status", "status", json!({}))
        .await;
    assert_eq!(
        status.value().unwrap()["capture_unavailable"],
        json!([{"producer":"node","source":"machine.journald","stream":"journald","reason":"capture requires journalctl"}])
    );
    let cached = discovery::status(&context).unwrap();
    h.api.source_status.lock().unwrap().discovery = Some(cached.into());
    let journal = async |last_plan: bool| {
        let answer = h
            .socket::<Value>(
                "reader",
                "/v1/discover",
                "discover",
                json!({"last_plan":last_plan}),
            )
            .await;
        answer.value().unwrap()["inputs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["source"] == "machine.journald" && row["capture"] == true)
            .unwrap()
            .clone()
    };
    let row = journal(false).await;
    assert_eq!(journal(true).await["reason"], "capture requires journalctl");
    assert_eq!(row["availability"], json!({"unavailable":"failed"}));
    assert_eq!(row["reason"], "capture requires journalctl");
    let send = async |body: Value| {
        h.client
            .publish(subject.clone(), serde_json::to_vec(&body).unwrap().into())
            .await
            .unwrap();
        barrier().await;
    };
    for (format, stream, missing) in [
        ("hyprland", "hyprland", "hyprland"),
        ("journald", "journald", "/private/path"),
    ] {
        send(json!({"unavailable":[{"format":format,"stream":stream,"missing":[missing]}]})).await;
        assert_eq!(journal(true).await["reason"], "capture requires journalctl");
    }
    let previous = h.api.source_status.lock().unwrap().capture.clone();
    h.api
        .source_status
        .lock()
        .unwrap()
        .capture
        .get_mut("node")
        .unwrap()
        .received -= Duration::from_secs(151);
    assert_eq!(journal(true).await["availability"], "producer_reported");
    h.api.source_status.lock().unwrap().capture = previous;
    send(json!({"unavailable":[]})).await;
    assert_eq!(journal(true).await["availability"], "producer_reported");
    h.requests.capture_status(
        "elsewhere",
        br#"{"unavailable":[{"format":"journald","stream":"journald","missing":["journalctl"]}]}"#,
    );
    assert!(
        h.api
            .source_status
            .lock()
            .unwrap()
            .capture
            .contains_key("elsewhere")
    );
    assert_eq!(journal(true).await["availability"], "producer_reported");
}

#[devkit::test(multi_thread)]
async fn held_spool_counts_expire_without_claiming_unseen_work(db: devkit::pg::TestDatabase) {
    use sinex_source_core::binding::InputFormat;
    use sinex_sources::discovery::{CapturePlan, DiscoveryContext};
    // Keep an actual closed native segment queued at startup. Never open a
    // desktop socket. The first snapshot precedes the first publication.
    static PASSIVE: InputFormat = InputFormat {
        capture: Some(|_, _, stop| {
            while !stop.wait(Duration::from_secs(1)) {}
            Ok(0)
        }),
        ..sinex_sources::sources::hyprland::FORMAT
    };
    let root = tempfile::tempdir().unwrap();
    let spool = root.path().join("private-spool");
    let (_, binding) = live::binding("hyprland", &spool, "test-host", Value::Null).unwrap();
    let mut writer =
        SpoolWriter::open(sinex_model::Timestamp::now, &spool, Rotation::default()).unwrap();
    writer
        .append(sinex_model::Timestamp::now(), b"workspacev2>>1,private\n")
        .unwrap();
    writer.sync().unwrap();
    drop(writer);
    let bytes = sinex_source_core::drivers::spool_health::Spool::Lines
        .backlog(&spool, &Value::Null)
        .unwrap()
        .bytes;
    assert!(bytes > 0);
    let spec = (PASSIVE.specs)()[0];
    let grants = serde_json::from_value(json!({
        "session": {"kind_prefixes": [], "classes": [], "write": {
            "family": "sinex", "host": "test-host", "source_prefixes": [spec.name],
            "kind_prefixes": spec.event_types, "classes": ["guarded"]
        }}
    }))
    .unwrap();
    let h = Harness::start_with_grants(db, grants).await;
    let subject = h.subjects.connect("session");
    let mut reports = h.observer.subscribe(subject.clone()).await.unwrap();
    h.observer.flush().await.unwrap();
    let store = Store::open(&root.path().join("store")).unwrap();
    let context = DiscoveryContext {
        host: "test-host".into(),
        ..Default::default()
    };
    let positions = root.path().join("positions");
    let producer = live::run(
        live::Connection {
            clock: sinex_model::Timestamp::now,
            url: h.nats.url().into(),
            password_file: None,
            subjects: h.subjects.clone(),
            producer: "session".into(),
            upload: true,
            ack_wait: Duration::from_secs(10),
            retry: live::Backoff::PUBLISHING,
        },
        &store,
        &positions,
        &context,
        false,
        || {
            Ok(CapturePlan {
                bindings: vec![(&PASSIVE, binding.clone())],
                ..Default::default()
            })
        },
        Duration::from_secs(1),
        None,
    );
    let received = async {
        while let Some(message) = reports.next().await {
            if message.reply.is_none() {
                let body: Value = serde_json::from_slice(&message.payload).unwrap();
                assert_eq!(
                    body,
                    json!({"unavailable":[],"unpublished":{(spec.name):{"bytes":bytes,"frames":0}}})
                );
                return;
            }
        }
        panic!("report subscription closed")
    };
    tokio::select! {
        result = producer => panic!("producer exited: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(15), received) => result.unwrap(),
    }
    let status = async |token: &str| {
        let reply = h
            .socket::<Value>(token, "/v1/status", "status", json!({}))
            .await;
        reply.value().unwrap()["capture_publication"].clone()
    };
    rpc(
        &h.client,
        subject,
        serde_json::to_vec(&ProducerHello {
            class: sinex_model::Class::Guarded,
            ..Default::default()
        })
        .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(status("reader").await, json!([]));
    let held = json!([{"producer":"session","source":spec.name,"state":"held",
        "unpublished":{"bytes":bytes,"frames":0}}]);
    assert_eq!(status("operator").await, held);
    h.requests.capture_status(
        "session",
        br#"{"unavailable":[],"unpublished":{"machine.journald":{"bytes":123,"frames":0}}}"#,
    );
    assert_eq!(status("operator").await, held);
    h.api
        .source_status
        .lock()
        .unwrap()
        .capture
        .get_mut("session")
        .unwrap()
        .received -= Duration::from_secs(151);
    assert_eq!(
        status("operator").await,
        json!([{"producer":"session","source":spec.name,"state":"contact_lost"}])
    );
    let recovered = json!({"unavailable":[],"unpublished":{(spec.name):{"bytes":0,"frames":0}}});
    h.requests
        .capture_status("session", &serde_json::to_vec(&recovered).unwrap());
    assert_eq!(
        status("operator").await,
        json!([{"producer":"session","source":spec.name,"state":"reported",
        "unpublished":{"bytes":0,"frames":0}}])
    );
}

async fn readings(h: &Harness, kind: &str) -> Vec<(Uuid, Uuid, i64, i64, Value)> {
    sqlx::query_as("SELECT e.id,e.material_id,e.record_offset,extract(epoch FROM e.ts_orig)::bigint,e.payload
            FROM (SELECT event_id FROM core.live_locations UNION SELECT event_id FROM core.live_equivalence) l JOIN core.events e ON e.id=l.event_id
            WHERE e.event_type=$1 AND e.class='guarded' ORDER BY e.ts_orig")
            .bind(kind).fetch_all(&h.reads).await.unwrap()
}

const LATER: [&[u8]; 3] = [
    b"workspacev2>>3,third\n",
    b"workspacev2>>4,fourth\n",
    b"workspacev2>>5,fifth\n",
];

/// Move the sealed position in this disposable database only. The first
/// daemon read must accept it only with the recorded owner and grant.
async fn handoff(
    h: &Harness,
    connection: &live::Connection,
    root: &std::path::Path,
    format: &'static sinex_source_core::InputFormat,
    binding: &sinex_source_core::Binding,
    kind: &str,
) {
    use crate::binding_reader::{self, BindingReader};
    use sinex_source_core::drivers::{
        live_stream,
        producer::{Position, Producer},
    };
    let spool = &binding.input;
    let positions = root.join("positions");
    let checkpoint = Position::load(&positions, &binding.name).unwrap();
    live_stream::verify_drained(spool, &checkpoint.cursor).unwrap();
    assert!(checkpoint.capture_failures.is_empty());
    assert_eq!(
        Producer::unacknowledged_frames(&binding.name, &positions).unwrap(),
        0
    );
    let initial = readings(h, kind).await;
    assert_eq!(initial.len(), 2);
    assert_eq!(checkpoint.cursor["last_material"], json!(initial[1].1));
    assert_eq!(checkpoint.cursor["part_base"], 2);
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    assert!(
        sinex_store::positions::load(&mut conn, &binding.name)
            .await
            .unwrap()
            .is_none()
    );
    let inserted = sqlx::query("INSERT INTO raw.positions(binding,cursor,carry,committed_seq)
        SELECT $1,$2,$3,value FROM core.counters WHERE name='commit_seq' AND EXISTS (SELECT 1 FROM core.events WHERE id=$4 AND material_id=$5)")
        .bind(&binding.name).bind(&checkpoint.cursor).bind(&checkpoint.carry)
        .bind(initial[1].0).bind(initial[1].1).execute(&mut conn).await.unwrap();
    assert_eq!(inserted.rows_affected(), 1);
    let grants = &h.writer.producer_grants;
    assert!(
        crate::binding_runner::backup_bindings(
            &mut conn,
            vec![binding.clone()],
            grants,
            "test-host",
            &root.join("spool")
        )
        .await
        .is_err()
    );
    crate::stage::record(&mut conn, binding).await.unwrap();
    let input = format
        .spool_reader(sinex_model::Timestamp::now, binding)
        .unwrap()
        .0
        .line_input()
        .unwrap();
    let row = sinex_store::bindings::load(&mut conn, &binding.name)
        .await
        .unwrap()
        .unwrap();
    let material = MaterialId(initial[1].1);
    let frame = sinex_source_core::drivers::producer::material_frame(&binding.name, material);
    let spec = (format.specs)()[0];
    assert!(
        sinex_store::bindings::producer_head(
            &mut conn,
            material,
            &frame,
            &input,
            (spec.parser, spec.parser_version + 1),
            &binding.name,
            1
        )
        .await
        .unwrap()
        .is_none()
    );
    {
        let mut legacy = conn.begin().await.unwrap();
        let cleared=sqlx::query("UPDATE core.ingress_frames SET source_fingerprint=NULL WHERE producer='session' AND frame=$1 AND source_fingerprint IS NOT NULL")
            .bind(&frame).execute(&mut *legacy).await.unwrap();
        assert_eq!(cleared.rows_affected(), 1);
        assert!(
            crate::binding_runner::backup_bindings(
                &mut legacy,
                vec![binding.clone()],
                grants,
                "test-host",
                &root.join("spool")
            )
            .await
            .is_err()
        );
        legacy.rollback().await.unwrap();
    }
    for bad in [
        "stale",
        "wrong binding",
        "wrong part",
        "nonempty",
        "host",
        "kind",
        "source",
        "missing",
    ] {
        let mut candidate = binding.clone();
        let mut cursor = checkpoint.cursor.clone();
        let mut changed = grants.as_ref().clone();
        let grant = changed.get_mut("session").unwrap().write.as_mut().unwrap();
        match bad {
            "stale" => {
                cursor["last_material"] = json!(initial[0].1);
                cursor["part_base"] = json!(1);
            }
            "wrong binding" => candidate.name.push_str("-other"),
            "wrong part" => cursor["part_base"] = json!(3),
            "nonempty" => cursor["inner"]["size"] = json!(7),
            "host" => grant.host = Some("other-host".into()),
            "kind" => grant.kind_prefixes.clear(),
            "source" => grant.source_prefixes.clear(),
            "missing" => changed.clear(),
            _ => unreachable!(),
        }
        let id = serde_json::from_value(cursor["last_material"].clone()).unwrap();
        let saved = crate::stage::stored_binding(&candidate).unwrap();
        assert!(
            crate::ingress::recorded::verify_spool_head(
                &mut conn, &changed, &candidate, &input, &cursor, id, &saved
            )
            .await
            .is_err(),
            "{bad}"
        );
    }
    // Keep an older prefix-only receipt throughout the rest of the test.
    // Its ordinary NATS acknowledgment and retained-material replay still
    // work. Only using it as an ownership transfer is disallowed.
    let first = sinex_source_core::drivers::producer::material_frame(
        &binding.name,
        MaterialId(initial[0].1),
    );
    let ack = h.recorded("session", &[&first]).await;
    assert_eq!(ack.len(), 1);
    let old=sqlx::query("UPDATE core.ingress_frames SET source_fingerprint=NULL WHERE producer='session' AND frame=$1")
        .bind(&first).execute(&mut conn).await.unwrap();
    assert_eq!(old.rows_affected(), 1);
    assert_eq!(h.recorded("session", &[&first]).await, ack);
    // A restart without its grant must neither borrow the producer's parser
    // nor replace the prior binding with a new one.
    let mut revoked = h.writer.clone();
    revoked.producer_grants = Default::default();
    assert!(
        crate::binding_runner::backup_bindings(
            &mut conn,
            vec![binding.clone()],
            &revoked.producer_grants,
            "test-host",
            &root.join("spool")
        )
        .await
        .is_err()
    );
    let reader = BindingReader::new(format, binding.clone()).unwrap();
    assert!(
        binding_reader::once(&mut conn, &h.blobs, &revoked, vec![reader])
            .await
            .is_err()
    );
    let mut changed = binding.clone();
    changed.settings.options = json!({"different":true});
    let reader = BindingReader::new(format, changed).unwrap();
    assert!(
        binding_reader::once(&mut conn, &h.blobs, &h.writer, vec![reader])
            .await
            .is_err()
    );
    assert_eq!(
        sinex_store::bindings::load(&mut conn, &binding.name)
            .await
            .unwrap()
            .unwrap(),
        row
    );
    assert_eq!(
        sinex_store::positions::load(&mut conn, &binding.name)
            .await
            .unwrap()
            .unwrap(),
        (checkpoint.cursor.clone(), checkpoint.carry.clone())
    );
    drop(conn);
    let mut capture =
        SpoolWriter::open(sinex_model::Timestamp::now, spool, Rotation::default()).unwrap();
    for (i, line) in [Some(LATER[0]), Some(LATER[1]), None]
        .into_iter()
        .enumerate()
    {
        if let Some(line) = line {
            capture
                .append(
                    sinex_model::Timestamp::from_unix_secs(RECEIVED + 2 + i as i64).unwrap(),
                    line,
                )
                .unwrap();
            capture.sync().unwrap();
        }
        if i == 0 {
            {
                let publication = h.writer.source_publication();
                let _guard: tokio::sync::OwnedRwLockWriteGuard<()> = publication.pause().await;
                let inventory = crate::binding_runner::backup_bindings(
                    &mut PgConnection::connect(&h.url).await.unwrap(),
                    vec![binding.clone()],
                    &h.writer.producer_grants,
                    "test-host",
                    &root.join("spool"),
                )
                .await
                .unwrap();
                assert_eq!(inventory.len(), 1);
                assert_eq!(inventory[0].name, binding.name);
                let captured = live::capture_backup(&inventory, &Default::default()).unwrap();
                let seg = capture.segment();
                assert_eq!(seg, checkpoint.cursor["segment"].as_u64().unwrap() + 1);
                let file = format!("{seg:012}.stream");
                let pending = std::fs::read(spool.join(&file)).unwrap();
                assert!(!pending.is_empty());
                assert_eq!(
                    std::fs::read(captured.directory.path().join("spool/0").join(file)).unwrap(),
                    pending
                );
                assert!(!captured.directory.path().join("positions").exists());
                assert_eq!(
                    sinex_store::positions::load(
                        &mut PgConnection::connect(&h.url).await.unwrap(),
                        &binding.name
                    )
                    .await
                    .unwrap()
                    .unwrap()
                    .0,
                    checkpoint.cursor
                );
            }
            let mut raw = (format.reader.unwrap())(sinex_model::Timestamp::now, binding)
                .unwrap()
                .into_polled()
                .unwrap();
            let orphan = raw
                .poll(sinex_model::Timestamp::now, &Value::Null)
                .unwrap()
                .material
                .unwrap();
            assert_eq!(orphan.part_index, 0);
            assert!(orphan.previous_part.is_none());
        }
        let mut conn = PgConnection::connect(&h.url).await.unwrap();
        let reader = BindingReader::new(format, binding.clone()).unwrap();
        binding_reader::once(&mut conn, &h.blobs, &h.writer, vec![reader])
            .await
            .unwrap();
        let (cursor, _) = sinex_store::positions::load(&mut conn, &binding.name)
            .await
            .unwrap()
            .unwrap();
        let segment = cursor["segment"].as_u64().unwrap();
        assert_eq!(
            cursor["inner"]["offset"],
            std::fs::metadata(spool.join(format!("{segment:012}.stream")))
                .unwrap()
                .len()
        );
        let admitted = readings(h, kind).await;
        assert_eq!(admitted.len(), (3 + i).min(4));
        assert_eq!(cursor["last_material"], json!(admitted.last().unwrap().1));
        for (index, row) in admitted.iter().enumerate() {
            let part: (i32, Option<Uuid>) =
                sqlx::query_as("SELECT part_index,previous_part_id FROM raw.materials WHERE id=$1")
                    .bind(row.1)
                    .fetch_one(&mut conn)
                    .await
                    .unwrap();
            assert_eq!(
                part,
                (index as i32, index.checked_sub(1).map(|p| admitted[p].1))
            );
        }
        let exact: i64 = sqlx::query_scalar("SELECT count(*) FROM core.events WHERE event_type=$1")
            .bind(kind)
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(exact, admitted.len() as i64);
    }
    // Once the daemon has admitted a later part, even a previously
    // verified producer checkpoint cannot be installed a second time.
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    assert!(
        crate::ingress::recorded::verify_spool_head(
            &mut conn,
            grants,
            binding,
            &input,
            &checkpoint.cursor,
            material,
            &row
        )
        .await
        .is_err()
    );
    drop(capture);
    // Reverse the cut under the same exclusive lock the admin drain uses.
    let seal = live_stream::close_for_drain(spool).unwrap();
    let reader = BindingReader::new(format, binding.clone()).unwrap();
    binding_reader::once(&mut conn, &h.blobs, &h.writer, vec![reader])
        .await
        .unwrap();
    let (cursor, carry) = sinex_store::positions::load(&mut conn, &binding.name)
        .await
        .unwrap()
        .unwrap();
    live_stream::verify_drained(spool, &cursor).unwrap();
    assert!(live_stream::verify_drained(spool, &checkpoint.cursor).is_err());
    let fourth = readings(h, kind).await[3].1;
    assert_eq!(cursor["last_material"], json!(fourth));
    assert_eq!(cursor["part_base"], 4);
    Position {
        cursor,
        carry,
        ..checkpoint
    }
    .save(&positions, &binding.name)
    .unwrap();
    drop(seal);
    let fifth = LATER[2];
    let mut capture =
        SpoolWriter::open(sinex_model::Timestamp::now, spool, Rotation::default()).unwrap();
    capture
        .append(
            sinex_model::Timestamp::from_unix_secs(RECEIVED + 4).unwrap(),
            fifth,
        )
        .unwrap();
    capture.sync().unwrap();
    drop(capture);
    for _ in 0..2 {
        let store = Store::open(&root.join("store")).unwrap();
        live::drain(
            connection,
            &store,
            &positions,
            &Default::default(),
            vec![(format, binding.clone())],
        )
        .await
        .unwrap();
    }
    let final_position = Position::load(&positions, &binding.name).unwrap();
    live_stream::verify_drained(spool, &final_position.cursor).unwrap();
    let admitted = readings(h, kind).await;
    assert_eq!(admitted.len(), 5);
    assert_eq!(final_position.cursor["last_material"], json!(admitted[4].1));
    let part: (i32, Option<Uuid>) =
        sqlx::query_as("SELECT part_index,previous_part_id FROM raw.materials WHERE id=$1")
            .bind(admitted[4].1)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(part, (4, Some(fourth)));
    let exact: i64 = sqlx::query_scalar("SELECT count(*) FROM core.events WHERE event_type=$1")
        .bind(kind)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(exact, 5);
}
