use super::*;
use crate::kinds::KindPrefixes;
use crate::test_support::*;

/// A payload field named like one of the view's event columns makes the
/// kind's view, and so the whole schema, fail to apply.
#[devkit::test]
fn no_payload_field_shadows_an_event_column() {
    let event_columns = [
        "id",
        "source",
        "ts_orig",
        "ts_quality",
        "ts_coided",
        "record_state",
        "kind_version",
        "validation",
    ];
    for kind in event_types::ALL {
        let schema = (kind.json_schema)();
        let props = schema.get("properties").and_then(|p| p.as_object());
        for field in props.into_iter().flat_map(|p| p.keys()) {
            assert!(
                !event_columns.contains(&field.as_str()),
                "{} has a payload field {field:?} that shadows an event column",
                kind.event_type
            );
        }
    }
}

#[devkit::test]
fn declarations_are_deterministic_and_named() {
    assert_eq!(declarations(), declarations());
    assert_eq!(declaration_hash().len(), 16);
    let all = declarations().join("\n");
    for table in [
        "core.events",
        "core.live_locations",
        "core.live_equivalence",
        "audit.archive_changes",
        "raw.materials",
        "raw.positions",
        "derivation.dirty",
        "core.admission_stage",
        "core.source_counts",
        "raw.material_changes",
        "core.operations",
    ] {
        assert!(all.contains(&format!("TABLE {table} (")), "{table}");
    }
    assert!(all.contains("CREATE VIEW event_types.\"command_executed\""));
}

/// The daemon starts only on the declarations its database was installed
/// with, so a changed kind, table or view needs a step in `upgrades::STEPS`
/// before the next release, even one without statements. Without the step a
/// build refuses every database the build before it made. Once the version
/// here has been deployed, only a new version may bring a new identity.
#[devkit::test]
fn changed_declarations_come_with_a_schema_version() {
    assert_eq!(
        (VERSION, declaration_identity()),
        (
            93,
            "0c893779b1e8e57cb267ced85da92a8bb67adaf5a561b928b3393eb996844e46"
        ),
        "the declarations changed: add an upgrade step, then record its version and identity here"
    );
}

/// An installed kind keeps its definition, and the upgrade adds the versions
/// this build raised.
#[devkit::test]
async fn precision_upgrade_preserves_registrations_and_known_days(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let kinds = "SELECT name, version FROM registry.event_types
        WHERE name IN ('query.saved', 'analysis.request') ORDER BY name, version";
    let raised: Vec<(String, i64)> = sqlx::query_as(kinds).fetch_all(&mut conn).await.unwrap();
    assert_eq!(raised.len(), 2);
    conn.execute(
        "ALTER TABLE core.events DROP COLUMN ts_precision CASCADE, DROP COLUMN ts_until CASCADE;
         ALTER TABLE core.admission_stage DROP COLUMN ts_precision, DROP COLUMN ts_until;
         ALTER TABLE core.event_tombstones DROP COLUMN ts_precision, DROP COLUMN ts_until;
         ALTER TABLE registry.event_types DISABLE TRIGGER USER;
         DELETE FROM registry.event_types WHERE name IN ('query.saved', 'analysis.request');
         ALTER TABLE registry.event_types ENABLE TRIGGER USER;
         INSERT INTO core.events(id,event_type,source,run_id,material_id,record_offset,ts_orig,ts_quality,commit_seq,payload,reading_order,record_hash)
         SELECT uuidv7(),kind,'synthetic.time',uuidv7(),uuidv7(),0,'2026-03-01 00:00:00Z','intrinsic',n,'{}',1,decode(repeat('01',32),'hex')
         FROM (VALUES ('book.status',1),('test.instant',2)) AS records(kind,n);
         UPDATE sinex_schema.applied SET version = 85, declaration_hash = 'before'",
    )
    .await
    .unwrap();
    assert!(matches!(
        initialize(&mut conn, &KindPrefixes::default()).await,
        Err(Error::UpgradeNeeded { found: 85 })
    ));
    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: 85,
            to: VERSION
        }
    );
    require_current(&mut conn).await.unwrap();
    let after: Vec<(String, i64)> = sqlx::query_as(kinds).fetch_all(&mut conn).await.unwrap();
    assert_eq!(after, raised);
    let refused = conn
        .execute("UPDATE core.events SET ts_precision='instant' WHERE source='synthetic.time'")
        .await
        .unwrap_err();
    assert!(refused.to_string().contains("immutable"), "{refused}");
    let precision:Vec<(String,Option<String>)>=sqlx::query_as("SELECT event_type, ts_precision FROM core.visible_events WHERE source='synthetic.time' ORDER BY event_type").fetch_all(&mut conn).await.unwrap();
    assert_eq!(
        precision,
        vec![
            ("book.status".into(), Some("day".into())),
            ("test.instant".into(), None)
        ]
    );
}

async fn applied_version(conn: &mut PgConnection) -> Option<i32> {
    sqlx::query_scalar("SELECT max(version) FROM sinex_schema.applied")
        .fetch_one(conn)
        .await
        .unwrap()
}

/// A database at a version this build has no steps from, newer or older, is
/// refused by every entry point and left as it was.
#[devkit::test]
async fn a_version_without_steps_to_this_one_is_refused_unchanged(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let kind_prefixes = KindPrefixes::default();
    let fresh = catalog(&mut conn).await.unwrap();
    for found in [VERSION + 1, upgrades::LANDED_VERSION - 1] {
        sqlx::query("DELETE FROM sinex_schema.applied")
            .execute(&mut conn)
            .await
            .unwrap();
        sqlx::query("INSERT INTO sinex_schema.applied (version) VALUES ($1)")
            .bind(found)
            .execute(&mut conn)
            .await
            .unwrap();
        assert!(
            matches!(require_current(&mut conn).await, Err(Error::Version { found: f }) if f == found)
        );
        assert!(
            matches!(initialize(&mut conn, &kind_prefixes).await, Err(Error::Version { found: f }) if f == found)
        );
        assert!(matches!(apply(&mut conn).await, Err(Error::Version { found: f }) if f == found));
        assert_eq!(applied_version(&mut conn).await, Some(found));
        assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    }
}

#[devkit::test]
async fn current_startup_checks_without_writer_lock_or_static_ddl(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut owner = PgConnection::connect(&url).await.unwrap();
    let mut startup = PgConnection::connect(&url).await.unwrap();

    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(WRITER_LOCK)
        .execute(&mut owner)
        .await
        .unwrap();
    startup
        .execute("SET default_transaction_read_only = on")
        .await
        .unwrap();
    require_current(&mut startup).await.unwrap();
    assert_eq!(
        initialize(&mut startup, &KindPrefixes::default())
            .await
            .unwrap(),
        Applied::Current { version: VERSION }
    );
    assert!(matches!(
        apply(&mut startup).await,
        Err(Error::WriterRunning)
    ));
}

#[devkit::test]
async fn current_schema_rejects_a_different_declaration_without_reinstalling(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    conn.execute("UPDATE sinex_schema.applied SET declaration_hash='different declaration'")
        .await
        .unwrap();
    assert!(matches!(
        require_current(&mut conn).await,
        Err(Error::DeclarationMismatch)
    ));
    assert!(matches!(
        initialize(&mut conn, &KindPrefixes::default()).await,
        Err(Error::DeclarationMismatch)
    ));
    assert!(matches!(
        apply(&mut conn).await,
        Err(Error::DeclarationMismatch)
    ));
    let stored: String = sqlx::query_scalar("SELECT declaration_hash FROM sinex_schema.applied")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(stored, "different declaration");
}

#[devkit::test]
async fn predecessor_adoption_requires_exclusive_authority_preserves_prefix_owner(
    db: devkit::pg::TestDatabase,
) {
    let url = db.url(None);
    let mut first = PgConnection::connect(&url).await.unwrap();
    let mut second = PgConnection::connect(&url).await.unwrap();
    let fresh = catalog(&mut first).await.unwrap();

    first.execute(
        "ALTER TABLE registry.kind_prefixes DISABLE TRIGGER keep_declaring_producer;
         UPDATE registry.kind_prefixes SET declaring_producer='custom-polylogue' WHERE prefix='polylogue';
         ALTER TABLE registry.kind_prefixes ENABLE TRIGGER keep_declaring_producer",
    ).await.unwrap();
    ledger_before_declaration_identity(&mut first).await;
    assert!(matches!(
        initialize(&mut second, &KindPrefixes::default()).await,
        Err(Error::UpgradeNeeded { found: 64 })
    ));

    // An installer that loses the claim has not selected a migration basis.
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(WRITER_LOCK)
        .execute(&mut first)
        .await
        .unwrap();
    assert!(matches!(
        apply(&mut second).await,
        Err(Error::WriterRunning)
    ));
    assert_eq!(applied_version(&mut second).await, Some(64));
    assert_eq!(
        apply(&mut first).await.unwrap(),
        Applied::Upgraded {
            from: 64,
            to: VERSION
        }
    );
    // Closing the connection can return before PostgreSQL releases its session locks.
    let released: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
        .bind(WRITER_LOCK)
        .fetch_one(&mut first)
        .await
        .unwrap();
    assert!(released, "first session should still hold the writer lock");

    assert_eq!(
        apply(&mut second).await.unwrap(),
        Applied::Current { version: VERSION }
    );
    assert_eq!(catalog(&mut second).await.unwrap(), fresh);
    let mut prefixes = KindPrefixes::default();
    prefixes
        .prefixes
        .insert("polylogue".into(), "custom-polylogue".into());
    initialize(&mut second, &prefixes).await.unwrap();
    prefixes.prefixes.insert("polylogue".into(), "other".into());
    assert!(initialize(&mut second, &prefixes).await.is_err());
}

/// A forward step runs from its own version and records the next one.
#[devkit::test]
async fn a_forward_step_runs_from_its_version_and_records_the_next(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let mut steps = upgrades::STEPS.to_vec();
    steps.push(upgrades::Step::Sql {
        name: "synthetic",
        statements: || vec!["CREATE TABLE core.synthetic_step (value integer NOT NULL)".into()],
    });
    let mut tx = conn.begin().await.unwrap();
    run_steps(&mut tx, VERSION, &steps).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(applied_version(&mut conn).await, Some(VERSION + 1));
    sqlx::query("INSERT INTO core.synthetic_step VALUES (1)")
        .execute(&mut conn)
        .await
        .unwrap();
}

async fn requests_before_outcomes(conn: &mut PgConnection) {
    reading_orders::positions_without_reading_orders(conn).await;
    sqlx::query("DROP TABLE core.operation_rows")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("DROP TABLE core.operation_requests")
        .execute(conn)
        .await
        .unwrap();
}

async fn sources_before_exclusions(conn: &mut PgConnection) {
    requests_before_outcomes(conn).await;
    sqlx::query("DROP TABLE registry.sources")
        .execute(&mut *conn)
        .await
        .unwrap();
    let definition = crate::source_expectations::sources().replace("  exclusion text,\n", "");
    sqlx::query(&definition).execute(&mut *conn).await.unwrap();
    for statement in crate::query_cursors::triggers()
        .into_iter()
        .filter(|statement| statement.contains(" ON registry.sources "))
    {
        sqlx::query(&statement).execute(&mut *conn).await.unwrap();
    }
}

/// The plain-names step takes a database at the landed version, holding a
/// compressed chunk of events, to the schema a fresh database is created
/// with, and keeps the rows.
#[devkit::test]
async fn plain_names_step_reaches_the_described_schema_and_keeps_compressed_rows(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    sources_before_exclusions(&mut conn).await;
    let id = sinex_model::MaterialId::new().0;
    sqlx::query(
        "INSERT INTO core.events (id, event_type, source, run_id, material_id, record_offset, ts_quality, commit_seq, payload, reading_order, record_hash)
         VALUES ($1, 'test.step', 'test.source', $1, $1, 4096, 'unknown', 1, '{}', 0, decode(repeat('00', 32), 'hex'))",
    )
    .bind(id)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query("SELECT compress_chunk(chunk) FROM show_chunks('core.events') chunk")
        .execute(&mut conn)
        .await
        .unwrap();
    for statement in [
        "ALTER TABLE core.events RENAME COLUMN record_offset TO anchor",
        "ALTER TABLE core.event_tombstones RENAME COLUMN record_offset TO anchor",
        "ALTER TABLE core.live_locations RENAME COLUMN record_offset TO anchor",
        "ALTER TABLE raw.failures RENAME COLUMN record_offset TO anchor",
        "ALTER TABLE core.admission_stage RENAME COLUMN record_offset TO anchor",
        "ALTER TABLE core.events RENAME CONSTRAINT record_offset_in_range TO anchor_in_range",
        "ALTER VIEW core.visible_events RENAME COLUMN record_offset TO anchor",
        "ALTER TABLE core.store_secret RENAME TO owner_protocol_key",
        "CREATE TABLE core.library_shown (
  item text NOT NULL,
  target text NOT NULL,
  kind text NOT NULL CHECK (kind IN ('tag', 'property')),
  key text NOT NULL,
  state text NOT NULL,
  level text NOT NULL,
  value jsonb,
  supporters jsonb NOT NULL,
  PRIMARY KEY (target, kind, key)
)",
        "CREATE INDEX library_shown_item ON core.library_shown (item)",
        "ALTER TRIGGER keep_declaring_producer ON registry.kind_prefixes RENAME TO keep_owner",
        "CREATE OR REPLACE FUNCTION registry.keep_definition() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'kind definitions and owners are immutable'; END $$",
        "DROP INDEX core.blob_extents_deleting, core.blobs_deleting",
        "CREATE INDEX events_parents_idx ON core.events USING gin (parents) WITH (fastupdate = off) WHERE parents IS NOT NULL",
        "DROP TABLE raw.waiting_histories",
        "DROP TABLE raw.bindings",
        "CREATE TABLE raw.bindings (
  binding text PRIMARY KEY,
  source text NOT NULL,
  input text NOT NULL,
  settings jsonb NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
)",
        "DELETE FROM sinex_schema.applied",
        "INSERT INTO sinex_schema.applied (version) VALUES (40)",
    ] {
        sqlx::query(statement).execute(&mut conn).await.unwrap();
    }
    assert_eq!(upgrades::LANDED_VERSION, 40);
    let applied = apply(&mut conn).await.unwrap();
    assert!(
        matches!(
            applied,
            Applied::Upgraded {
                from: 40,
                to: VERSION
            }
        ),
        "{applied}"
    );
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    let offset: i64 = sqlx::query_scalar("SELECT record_offset FROM core.events WHERE id = $1")
        .bind(id)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(offset, 4096);
}

/// Decoding an encoded key returns it, and distinct keys encode distinctly,
/// so the compact stored form keeps every key and never merges two.
#[devkit::test]
async fn equivalence_key_encoding_round_trips_and_keeps_keys_distinct(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let (changed, merged): (i64, i64) = sqlx::query_as(
        r#"WITH digests AS (SELECT md5(i::text)||md5((i+1)::text) AS digest FROM generate_series(1,500) i),
         keys(key) AS (
           SELECT digest FROM digests UNION SELECT upper(digest) FROM digests
           UNION SELECT 'hash:'||digest FROM digests UNION SELECT 'sealed:'||digest FROM digests
           UNION SELECT 'hash:'||upper(digest) FROM digests UNION SELECT 'sealed:'||left(digest,63) FROM digests
           UNION SELECT digest||chr(10) FROM digests UNION SELECT left(digest,63)||'g' FROM digests
           UNION SELECT 'Hash:'||digest FROM digests UNION SELECT '01'||left(digest,62) FROM digests
           UNION SELECT chr(1)||digest FROM digests UNION SELECT chr(3)||digest FROM digests
           UNION SELECT 'zażółć 🦀 '||digest FROM digests UNION SELECT digest||' 字Ωж' FROM digests
           UNION VALUES (''), ('zażółć 🦀'), ('03a7'), ('hash:'), ('sealed:'))
         SELECT count(*) FILTER (WHERE core.decode_equivalence_key(core.encode_equivalence_key(key)) IS DISTINCT FROM key),
                count(*) - count(DISTINCT core.encode_equivalence_key(key))
         FROM keys"#,
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!((changed, merged), (0, 0));
}

#[devkit::test]
async fn query_kinds_keep_their_definitions_when_upgrade_installs_views(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = <PgConnection as Connection>::connect(&db.url(None))
        .await
        .unwrap();
    let before = crate::kinds::all(&mut conn).await.unwrap();
    conn.execute("DROP VIEW event_types.query_saved")
        .await
        .unwrap();
    ledger_before_declaration_identity(&mut conn).await;
    apply(&mut conn).await.unwrap();
    assert_eq!(crate::kinds::all(&mut conn).await.unwrap(), before);
    conn.execute("SELECT * FROM event_types.query_saved LIMIT 0")
        .await
        .unwrap();
    assert!(
        conn.execute(
            "UPDATE registry.event_types SET payload_schema='{}'::jsonb WHERE name='query.saved'"
        )
        .await
        .is_err()
    );
}

mod kinds;

#[devkit::test]
async fn source_exclusions_step_keeps_version_41_rows(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    sources_before_exclusions(&mut conn).await;
    for statement in [
        "INSERT INTO registry.sources (name, shapes, version, event_types, purpose, expectation) VALUES ('example.export', ARRAY['export-archive'], 1, ARRAY['example.record'], 'stored source description', 'export')",
        "DELETE FROM sinex_schema.applied",
        "INSERT INTO sinex_schema.applied (version) VALUES (41)",
    ] {
        sqlx::query(statement).execute(&mut conn).await.unwrap();
    }
    assert!(matches!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: 41,
            to: VERSION
        }
    ));
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    let row: (String, Option<String>) = sqlx::query_as(
        "SELECT purpose, exclusion FROM registry.sources WHERE name = 'example.export'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(row, ("stored source description".into(), None));
    sqlx::query("UPDATE registry.sources SET exclusion = 'input intentionally excluded' WHERE name = 'example.export'").execute(&mut conn).await.unwrap();
    let reason: String =
        sqlx::query_scalar("SELECT exclusion FROM registry.sources WHERE name = 'example.export'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(reason, "input intentionally excluded");
}

/// A text column holding an enum accepts exactly the enum's stored names:
/// a source's minimum class takes each class and refuses any other word.
#[devkit::test]
async fn an_enum_column_accepts_each_variant_and_refuses_other_text(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let insert = |class: &'static str| {
        sqlx::query(
            "INSERT INTO privacy.source_classes (source, class, author)
             VALUES ('example.source', $1, 'synthetic')",
        )
        .bind(class)
    };
    for class in ["open", "guarded", "sealed"] {
        insert(class).execute(&mut conn).await.unwrap();
        assert_eq!(
            sinex_model::Class::from_db(class).map(|c| c.as_db()),
            Some(class)
        );
    }
    for other in ["secret", "Open", ""] {
        let error = insert(other).execute(&mut conn).await.unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("23514"),
            "{other:?}"
        );
    }
}

#[devkit::test]
async fn non_ascii_text_round_trips(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let text = "café 漢 🦀";
    sqlx::query("INSERT INTO registry.sources (name, shapes, version, event_types, purpose, expectation) VALUES ('example.unicode', '{}', 1, '{}', $1, 'on_demand')")
        .bind(text).execute(&mut conn).await.unwrap();
    let (stored, characters, constructed): (String, i32, String) = sqlx::query_as("SELECT purpose, char_length(purpose), chr(233) || ' ' || chr(28450) || ' ' || chr(129408) FROM registry.sources WHERE name = 'example.unicode'")
        .fetch_one(&mut conn).await.unwrap();
    assert_eq!(stored, text);
    assert_eq!(characters, 8);
    assert_eq!(constructed, "é 漢 🦀");
}

#[devkit::test]
async fn request_outcomes_upgrade_preserves_operations(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    requests_before_outcomes(&mut conn).await;
    let id = sinex_model::OperationId::new();
    sqlx::query("INSERT INTO core.operations (id,kind,actor,scope,progress) VALUES ($1,'stage','fixture','{}','{\"accepted\":true}')")
        .bind(id.0).execute(&mut conn).await.unwrap();
    sqlx::query("DELETE FROM sinex_schema.applied")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("INSERT INTO sinex_schema.applied(version) VALUES (42)")
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(matches!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: 42,
            to: VERSION
        }
    ));
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    let progress: serde_json::Value =
        sqlx::query_scalar("SELECT progress FROM core.operations WHERE id=$1")
            .bind(id.0)
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(progress, serde_json::json!({"accepted":true}));
}

#[devkit::test]
async fn copy_fields_upgrade_indexes_only_copy_payloads_including_archived_readings(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    published_before_references(&mut conn).await;
    conn.execute(
        "DROP TABLE derivation.refusals; DROP TABLE core.library_copy_fields; DELETE FROM sinex_schema.applied;
        INSERT INTO sinex_schema.applied(version) VALUES (45)",
    )
    .await
    .unwrap();

    let live = sinex_model::EventId::new().0;
    let archived = sinex_model::EventId::new().0;
    let unrelated = sinex_model::EventId::new().0;
    let long_path = format!("/fixture/{}", "é".repeat(1600));
    for (sequence, (event, kind, payload)) in [
        (
            live,
            COPY_FIELDS_EVENT_TYPE,
            serde_json::json!({"content":"live", "path":long_path}),
        ),
        (
            archived,
            COPY_FIELDS_EVENT_TYPE,
            serde_json::json!({"content":"older", "path":null}),
        ),
        (
            unrelated,
            "test.unrelated",
            serde_json::json!({"content":"ignore", "path":"/fixture/unrelated"}),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        sqlx::query("INSERT INTO core.events (id,event_type,source,run_id,material_id,record_offset,ts_quality,commit_seq,payload,reading_order,record_hash)
            VALUES ($1,$2,'fixture',$1,$1,0,'unknown',$3,$4,1,decode(repeat('01',32),'hex'))")
            .bind(event).bind(kind).bind(sequence as i64 + 1).bind(payload)
            .execute(&mut conn).await.unwrap();
    }
    lifecycle::archive_v60(&mut conn, &[archived], 4).await;
    conn.execute("SELECT compress_chunk(chunk) FROM show_chunks('core.events') chunk")
        .await
        .unwrap();

    assert!(matches!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: 45,
            to: VERSION
        }
    ));
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM core.library_copy_fields")
            .fetch_one(&mut conn)
            .await
            .unwrap(),
        2
    );
    let matching: bool = sqlx::query_scalar("SELECT f.content_hash=sha256(convert_to('live','UTF8'))
        AND f.path_hash=sha256(convert_to($2,'UTF8')) FROM core.library_copy_fields f WHERE event_id=$1")
        .bind(live).bind(long_path).fetch_one(&mut conn).await.unwrap();
    let archived_matching: bool = sqlx::query_scalar(
        "SELECT f.content_hash=sha256(convert_to('older','UTF8'))
        AND f.path_hash IS NULL FROM core.library_copy_fields f WHERE event_id=$1",
    )
    .bind(archived)
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert!(matching && archived_matching);
    assert!(
        !sqlx::query_scalar::<_, bool>(
            "SELECT has_table_privilege('sinex_reader','core.library_copy_fields','SELECT')"
        )
        .fetch_one(&mut conn)
        .await
        .unwrap()
    );
}

mod compression;
mod coverage_hours;
mod cursor_changes;
mod delivery_steps;
mod lifecycle;
mod live_intervals;
mod output_ranges;
mod parent_blocks;
mod positions;
mod reading_orders;
mod search_text;
mod selection;
mod signal_checkpoints;
mod status_readings;

#[devkit::test]
async fn refusal_upgrade_keeps_existing_derivation_work_and_positions(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    published_before_references(&mut conn).await;
    conn.execute("DROP TABLE derivation.refusals; DELETE FROM sinex_schema.applied; INSERT INTO sinex_schema.applied(version) VALUES(46);
        INSERT INTO derivation.dirty(derivation,key,first_dirty_seq,last_dirty_seq) VALUES('fixture','{\"day\":\"unknown\"}',7,11);
        INSERT INTO derivation.waiting(derivation,key,refresh_at) VALUES('fixture','{\"day\":\"unknown\"}','2026-01-01T00:00:00Z');
        INSERT INTO derivation.positions(derivation,commit_seq,reading_order) VALUES('fixture.events',19,23)")
        .await.unwrap();
    // The positions are read from the table that holds them in each shape.
    async fn retained(conn: &mut PgConnection, positions: &str) -> serde_json::Value {
        sqlx::query_scalar(&format!("SELECT jsonb_build_object('dirty',(SELECT jsonb_agg(to_jsonb(d) - 'held_by') FROM derivation.dirty d),'waiting',(SELECT jsonb_agg(to_jsonb(w) - 'woken_by') FROM derivation.waiting w),'positions',({positions}),'copies',(SELECT jsonb_agg(to_jsonb(c)) FROM core.library_copy_fields c))"))
            .fetch_one(conn).await.unwrap()
    }
    const BEFORE: &str = "SELECT jsonb_agg(jsonb_build_array(derivation,commit_seq,reading_order)) FROM derivation.positions";
    const AFTER: &str = "SELECT jsonb_agg(jsonb_build_array(substr(consumer,12),commit_seq,reading_order)) FROM core.consumer_positions WHERE consumer LIKE 'derivation/%'";
    let before = retained(&mut conn, BEFORE).await;
    assert_eq!(
        before["positions"],
        serde_json::json!([["fixture.events", 19, 23]])
    );
    assert!(matches!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: 46,
            to: VERSION
        }
    ));
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    assert_eq!(retained(&mut conn, AFTER).await, before);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM derivation.refusals")
            .fetch_one(&mut conn)
            .await
            .unwrap(),
        0
    );
    assert!(matches!(
        apply(&mut conn).await.unwrap(),
        Applied::Current { version: VERSION }
    ));
    assert_eq!(retained(&mut conn, AFTER).await, before);
}

/// The step that drops the shown-value table runs on a database holding it
/// and again on one where it is already gone, as a repeated upgrade does.
#[devkit::test]
async fn shown_value_table_drop_runs_twice(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    sqlx::query(
        "CREATE TABLE core.library_shown (item text NOT NULL, target text NOT NULL,
           kind text NOT NULL, key text NOT NULL, state text NOT NULL, level text NOT NULL,
           value jsonb, supporting_records jsonb NOT NULL, PRIMARY KEY (target, kind, key))",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query("INSERT INTO core.library_shown VALUES ('i', 't', 'tag', 'k', 'applies', 'operator', NULL, '{}')")
        .execute(&mut conn)
        .await
        .unwrap();
    for _ in 0..2 {
        before_lifecycle_state(&mut conn).await;
        sqlx::query("DELETE FROM sinex_schema.applied")
            .execute(&mut conn)
            .await
            .unwrap();
        sqlx::query("INSERT INTO sinex_schema.applied (version) VALUES ($1)")
            .bind(59)
            .execute(&mut conn)
            .await
            .unwrap();
        let applied = apply(&mut conn).await.unwrap();
        assert!(
            matches!(applied, Applied::Upgraded { to: VERSION, .. }),
            "{applied}"
        );
        assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    }
}

/// A binding stored before keys gets the part its name spells; a name that
/// does not follow the planned spelling gets none, and the key input waits
/// for the binding's own host.
#[devkit::test]
async fn binding_keys_upgrade_takes_parts_from_planned_names(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    conn.execute(
        "DROP INDEX raw.bindings_key;
         ALTER TABLE raw.bindings DROP COLUMN key_input, DROP COLUMN part;
         INSERT INTO raw.bindings (binding, source, input, settings) VALUES
           ('example.rows:/data/a#b.db#table@host@x', 'example.rows', '/data/a#b.db', '{\"host\":\"host@x\"}'),
           ('example.rows:/data/a#b.db@host@x', 'example.rows', '/data/a#b.db', '{\"host\":\"host@x\"}'),
           ('request:named', 'example.request', 'named', '{\"host\":\"h\"}');
         DELETE FROM sinex_schema.applied;",
    )
    .await
    .unwrap();
    // The version this step upgrades from; later steps run after it.
    let before = version_before(
        |step| matches!(step, upgrades::Step::Sql { name, .. } if *name == "binding_keys"),
    );
    sqlx::query("INSERT INTO sinex_schema.applied(version) VALUES ($1)")
        .bind(before)
        .execute(&mut conn)
        .await
        .unwrap();
    apply(&mut conn).await.unwrap();
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    let keys: Vec<(String, Option<String>, Option<String>)> =
        sqlx::query_as("SELECT binding, part, key_input FROM raw.bindings ORDER BY binding")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(
        keys,
        [
            (
                "example.rows:/data/a#b.db#table@host@x".into(),
                Some("table".into()),
                None
            ),
            ("example.rows:/data/a#b.db@host@x".into(), None, None),
            ("request:named".into(), None, None),
        ]
    );
}

/// The registration step extends an installed registry without rewriting older definitions.
#[devkit::test]
async fn access_upgrade_registers_both_kinds(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let kinds = "SELECT name, version FROM registry.event_types ORDER BY name, version";
    let expected: Vec<(String, i64)> = sqlx::query_as(kinds).fetch_all(&mut conn).await.unwrap();
    for name in ["service.accessed", "account.device"] {
        assert!(expected.contains(&(name.to_owned(), 1)));
    }
    conn.execute(
        "ALTER TABLE registry.event_types DISABLE TRIGGER USER;
         DELETE FROM registry.event_types WHERE name IN ('service.accessed','account.device');
         ALTER TABLE registry.event_types ENABLE TRIGGER USER;
         UPDATE sinex_schema.applied SET version = 86, declaration_hash = 'before'",
    )
    .await
    .unwrap();
    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: 86,
            to: VERSION
        }
    );
    require_current(&mut conn).await.unwrap();
    let actual: Vec<(String, i64)> = sqlx::query_as(kinds).fetch_all(&mut conn).await.unwrap();
    assert_eq!(actual, expected);
}

#[devkit::test]
async fn sparse_heads_upgrade_keeps_old_digest_head_and_confirmation_order(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    conn.execute(
        "ALTER TABLE core.blob_segments DROP COLUMN storage;
         DROP FUNCTION core.head_hashes(uuid[]);
         ALTER TABLE core.live_equivalence RESET (fillfactor);
         ALTER TABLE core.live_equivalence ALTER COLUMN record_hash SET NOT NULL;
         INSERT INTO core.live_equivalence VALUES ('machine.journald','journal.entry',
              core.encode_equivalence_key(repeat('ab',32)),uuidv7(),700,decode(repeat('cd',32),'hex'));
         UPDATE sinex_schema.applied SET version=91, declaration_hash='before'",
    ).await.unwrap();
    let snapshot = "SELECT pg_relation_filenode('core.live_equivalence')::bigint, to_jsonb(h) FROM core.live_equivalence h";
    let before: (i64, serde_json::Value) =
        sqlx::query_as(snapshot).fetch_one(&mut conn).await.unwrap();
    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: 91,
            to: VERSION
        }
    );
    assert_eq!(
        sqlx::query_as::<_, (i64, serde_json::Value)>(snapshot)
            .fetch_one(&mut conn)
            .await
            .unwrap(),
        before
    );
    conn.execute("SELECT storage FROM core.blob_segments LIMIT 0")
        .await
        .unwrap();
    conn.execute(
        "INSERT INTO core.live_equivalence VALUES ('machine.journald','journal.entry',
              core.encode_equivalence_key(repeat('bc',32)),uuidv7(),701,NULL)",
    )
    .await
    .unwrap();
    require_current(&mut conn).await.unwrap();
}
