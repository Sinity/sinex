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
    let spool = dir.path().join("spool");
    let (format, binding) = live::binding(name, &spool, "test-host", Value::Null).unwrap();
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
        url: h.nats.url().into(),
        password_file: None,
        subjects: h.subjects.clone(),
        producer: producer.into(),
        upload: true,
        ack_wait: Duration::from_secs(10),
        retry: live::Backoff::PUBLISHING,
    };
    let mut capture = SpoolWriter::open(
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
    dir.close().unwrap();

    async fn readings(h: &Harness, kind: &str) -> Vec<(Uuid, Uuid, i64, i64, Value)> {
        sqlx::query_as("SELECT e.id,e.material_id,e.record_offset,extract(epoch FROM e.ts_orig)::bigint,e.payload
            FROM (SELECT event_id FROM core.live_locations UNION SELECT event_id FROM core.live_equivalence) l JOIN core.events e ON e.id=l.event_id
            WHERE e.event_type=$1 AND e.class='guarded' ORDER BY e.ts_orig")
            .bind(kind).fetch_all(&h.reads).await.unwrap()
    }
    let before = readings(&h, kind).await;
    assert_eq!(before.len(), 2);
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
        (2, 2, 0),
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
