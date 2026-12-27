//! What is live does not depend on the order deliveries arrive in, as long as
//! each record's own readings keep theirs and a child follows its parent.
use super::*;

/// One live reading as its readers see it, without commit positions.
type Live = (
    Uuid,
    String,
    Option<Uuid>,
    Option<i64>,
    Option<i64>,
    serde_json::Value,
    String,
    Vec<Uuid>,
);

async fn state(conn: &mut PgConnection) -> (Vec<Live>, Vec<(Uuid, i64, String)>) {
    let live = sqlx::query_as(
        "SELECT e.id, e.event_type, e.material_id, e.record_offset, e.reading_order, e.payload,
                e.class, ARRAY(SELECT p FROM unnest(core.event_parent_ids(e.id)) p ORDER BY p)
         FROM (SELECT event_id FROM core.live_locations
               UNION SELECT event_id FROM core.live_equivalence) l
         JOIN core.events e ON e.id = l.event_id ORDER BY e.id",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    let failures = sqlx::query_as(
        "SELECT material_id, record_offset, reason FROM raw.failures ORDER BY record_offset",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    (live, failures)
}

#[devkit::test]
async fn deliveries_in_any_order_leave_the_same_readings_and_failures() {
    let material = MaterialId::new();
    let at = |record_offset| Origin::Record {
        location: RecordLocation {
            material,
            record_offset,
        },
        output_index: 0,
    };
    let read = |key, content, order, offset| {
        let mut event = keyed("sample", key, content, order);
        event.origin = at(offset);
        event
    };
    let older = read(1, 1, 1, 0);
    let newer = read(1, 2, 2, 1);
    let other = read(2, 3, 1, 2);
    // An untimed import is identified by where it stands.
    let placed = Event::build(
        &CommandImported {
            command: "ls".into(),
            hostname: "h".into(),
            started_at: None,
            header_elapsed: None,
            paths: vec![],
            n: 0,
        },
        "history",
        at(3),
        ReadingOrder(1),
        *blake3::hash(b"ls").as_bytes(),
        Class::Guarded,
    )
    .unwrap();
    let mut child = keyed("derived", 4, 4, 1);
    child.origin = Origin::Derived {
        parents: vec![other.id],
    };
    let failed = || RecordOutcome::Failure {
        location: RecordLocation {
            material,
            record_offset: 4,
        },
        reason: "no time".into(),
    };
    let mut expected: Vec<(Uuid, Vec<Uuid>)> = vec![
        (newer.id.0, vec![]),
        (other.id.0, vec![]),
        (placed.id.0, vec![]),
        (child.id.0, vec![other.id.0]),
    ];
    expected.sort();

    let deliver = |name: &str| match name {
        "older" => batch(vec![older.clone()]),
        "newer" => batch(vec![newer.clone()]),
        "other" => batch(vec![other.clone()]),
        "placed" => batch(vec![placed.clone()]),
        "child" => batch(vec![child.clone()]),
        "together" => batch(vec![older.clone(), newer.clone(), placed.clone()]),
        "failed" => Batch {
            records: vec![failed()],
            ..batch(vec![])
        },
        _ => unreachable!("{name}"),
    };
    let mut first = None;
    for order in [
        &["older", "newer", "other", "placed", "failed", "child"][..],
        &["failed", "other", "child", "placed", "older", "newer"],
        &["placed", "older", "other", "newer", "child", "failed"],
        &["other", "together", "failed", "child"],
        // Every delivery twice, the older reading again after the newer one.
        &[
            "other", "older", "newer", "older", "child", "placed", "other", "newer", "child",
            "failed", "placed",
        ],
    ] {
        let db = devkit::pg::test_database().unwrap();
        let mut conn = crate::AdmissionContext::connect(&db.url(None))
            .await
            .unwrap();
        let mut stored = batch(vec![]);
        stored.kind = BatchKind::Source(Box::new(synthetic::progress(material, b"abcdef")));
        admit_one(&mut conn, &stored).await;
        for name in order {
            admit_one(&mut conn, &deliver(name)).await;
        }
        let got = state(&mut conn).await;
        let readings: Vec<(Uuid, Vec<Uuid>)> =
            got.0.iter().map(|row| (row.0, row.7.clone())).collect();
        assert_eq!(readings, expected, "{order:?}");
        assert_eq!(got.1, [(material.0, 4, "no time".to_owned())], "{order:?}");
        assert_eq!(first.get_or_insert_with(|| got.clone()), &got, "{order:?}");
    }
}
