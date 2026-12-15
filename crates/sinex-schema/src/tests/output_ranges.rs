use super::*;
use serde_json::{Value, json};
use sqlx::Executor;
use sqlx::types::Uuid;
use std::collections::BTreeSet;

/// What a stored event of a derivation is besides its payload.
#[derive(Clone, Copy)]
struct Stored<'a> {
    derivation: &'a str,
    event_type: &'a str,
    /// The keys it is an output of.
    keys: &'a [&'a str],
    live: bool,
}

async fn store(conn: &mut PgConnection, stored: Stored<'_>, payload: Value) -> Uuid {
    let id = sinex_model::EventId::new().0;
    sqlx::query(
        "INSERT INTO core.events (id,event_type,source,run_id,material_id,record_offset,ts_quality,commit_seq,payload,reading_order,record_hash)
         VALUES ($1,$2,$3,$1,$1,0,'unknown',(SELECT count(*) + 1 FROM core.events),$4,1,decode(repeat('01',32),'hex'))",
    )
    .bind(id)
    .bind(stored.event_type)
    .bind(stored.derivation)
    .bind(payload)
    .execute(&mut *conn)
    .await
    .unwrap();
    if stored.live {
        sqlx::query(
            "INSERT INTO core.live_equivalence (source,event_type,equivalence_key,event_id,reading_order,record_hash)
             VALUES ($1,$2,uuid_send($3),$3,1,decode(repeat('01',32),'hex'))",
        )
        .bind(stored.derivation)
        .bind(stored.event_type)
        .bind(id)
        .execute(&mut *conn)
        .await
        .unwrap();
    }
    for key in stored.keys {
        sqlx::query("INSERT INTO derivation.outputs (derivation,key,event_id) VALUES ($1,$2,$3)")
            .bind(stored.derivation)
            .bind(json!({ "key": key }))
            .bind(id)
            .execute(&mut *conn)
            .await
            .unwrap();
    }
    id
}

#[devkit::test]
async fn version_62_memberships_keep_live_and_archived_readings(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    event_layout_before_time_check(&mut conn).await;
    restore_fusion_liveness_column(&mut conn).await;
    // Dropping only the column would leave a reserved physical column
    // number. Build the predecessor's table before seeding its rows.
    conn.execute(
        "DROP TABLE derivation.outputs;
         UPDATE sinex_schema.applied SET version = 62",
    )
    .await
    .unwrap();
    conn.execute(OUTPUTS.replace("  selected boolean,\n", "").as_str())
        .await
        .unwrap();
    conn.execute("CREATE INDEX outputs_event ON derivation.outputs (event_id)")
        .await
        .unwrap();
    for index in crate::output_ranges::COVERAGE_INDEXES {
        conn.execute(*index).await.unwrap();
    }
    let planned = Stored {
        derivation: "synthetic.derived",
        event_type: "synthetic.output",
        keys: &["a", "b"],
        live: true,
    };
    let live = store(&mut conn, planned, json!({})).await;
    let old = store(
        &mut conn,
        Stored {
            live: false,
            ..planned
        },
        json!({}),
    )
    .await;
    conn.execute(
        "INSERT INTO audit.archive_changes (event_id, commit_seq, archived, reason)
         SELECT id, 3, true, 'recomputed' FROM core.events WHERE commit_seq = 2",
    )
    .await
    .unwrap();
    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: 62,
            to: VERSION
        }
    );
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    let ids: Vec<Uuid> = sqlx::query_scalar(
        "SELECT event_id FROM derivation.outputs
         WHERE selected IS NOT FALSE
           AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = outputs.event_id)",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(ids, [live, live]);
    let preserved: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM derivation.outputs WHERE event_id = $1 AND selected IS NULL",
    )
    .bind(old)
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(preserved, 2);
}

/// Keys recording their reads replace output coverage and waking keys. The
/// upgrade drops both and removes the boots keys of unit runs. Each keyed
/// derivation owes a whole-history recompute, recorded as a pending
/// operation; existing dirty marks stay, and nothing is marked for a
/// per-event derivation or an outside producer.
#[devkit::test]
async fn recorded_reads_replace_coverage_and_owe_each_keyed_derivation_a_recompute(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    let before = super::version_before(|step| {
        matches!(
            step,
            upgrades::Step::Sql {
                name: "derivation_reads",
                ..
            }
        )
    });
    conn.execute(
        format!(
            "DROP TABLE derivation.reads;
             DROP INDEX derivation.waiting_due;
             ALTER TABLE derivation.waiting ADD COLUMN woken_by jsonb;
             {any}; {woken}; {refresh};
             ALTER TABLE derivation.outputs ADD COLUMN coverage_type text,
               ADD COLUMN coverage_start timestamptz, ADD COLUMN coverage_end timestamptz,
               ADD CONSTRAINT outputs_coverage_check CHECK (
                 (coverage_type IS NOT NULL AND coverage_start IS NOT NULL)
                 OR (coverage_type IS NULL AND coverage_start IS NULL AND coverage_end IS NULL));
             {coverage};
             DELETE FROM sinex_schema.applied;
             INSERT INTO sinex_schema.applied(version) VALUES({before});
             UPDATE core.counters SET value = 40 WHERE name = 'commit_seq';
             INSERT INTO registry.derivations (name,version,kind,inputs,outputs) VALUES
               ('state.intervals',1,'keyed','{{}}','{{}}'),
               ('unit.intervals',1,'keyed','{{}}','{{}}'),
               ('tags.applier',1,'per_event','{{}}','{{}}');
             INSERT INTO derivation.outputs (derivation,key,event_id,selected) VALUES
               ('state.intervals','{{\"day\":1}}',gen_random_uuid(),true),
               ('state.intervals','{{\"day\":2}}',gen_random_uuid(),false),
               ('outside.producer','{{\"day\":1}}',gen_random_uuid(),true);
             INSERT INTO derivation.waiting (derivation,key,woken_by) VALUES
               ('state.intervals','{{\"day\":3}}','{{\"day\":3}}'),
               ('unit.intervals','{{\"boots_of\":\"host\"}}',NULL);
             INSERT INTO derivation.dirty (derivation,key,first_dirty_seq,last_dirty_seq) VALUES
               ('state.intervals','{{\"day\":1}}',7,9),
               ('unit.intervals','{{\"boots_of\":\"host\"}}',7,9)",
            any = crate::tables::WAITING_ANY_INPUT,
            woken = crate::tables::WAITING_WOKEN_BY,
            refresh = crate::tables::WAITING_REFRESH,
            coverage = crate::output_ranges::COVERAGE_INDEXES.join(";"),
        )
        .as_str(),
    )
    .await
    .unwrap();
    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: before,
            to: VERSION
        }
    );
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    let dirty: BTreeSet<(String, String, i64, i64)> = sqlx::query_as(
        "SELECT derivation, key::text, first_dirty_seq, last_dirty_seq FROM derivation.dirty",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap()
    .into_iter()
    .collect();
    assert_eq!(
        dirty,
        BTreeSet::from([("state.intervals".into(), r#"{"day": 1}"#.into(), 7, 9)])
    );
    let owed: BTreeSet<(String, Option<i64>, Option<String>)> = sqlx::query_as(
        "SELECT scope->>'derivation', start_seq, result FROM core.operations
         WHERE kind = 'derivation_recompute'",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap()
    .into_iter()
    .collect();
    assert_eq!(
        owed,
        BTreeSet::from([
            ("state.intervals".into(), Some(40), None),
            ("unit.intervals".into(), Some(40), None),
        ])
    );
    let waiting: i64 = sqlx::query_scalar("SELECT count(*) FROM derivation.waiting")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(waiting, 1);
}

/// `derivation.outputs` before output ranges were selected.
const OUTPUTS: &str = "CREATE TABLE derivation.outputs (
  derivation text NOT NULL,
  key jsonb NOT NULL,
  event_id uuid NOT NULL,
  coverage_type text,
  coverage_start timestamptz,
  coverage_end timestamptz,
  selected boolean,
  PRIMARY KEY (derivation, key, event_id),
  CONSTRAINT outputs_coverage_check CHECK (
    (coverage_type IS NOT NULL AND coverage_start IS NOT NULL)
    OR (coverage_type IS NULL AND coverage_start IS NULL AND coverage_end IS NULL))
)";
