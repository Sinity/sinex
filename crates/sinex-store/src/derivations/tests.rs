use super::*;
use sinex_model::{Class, MaterialId, Origin, ReadingOrder, RecordState};

#[devkit::test]
fn ten_thousand_field_values_share_one_paged_read() {
    let windows = (0..10_000)
        .map(|index| {
            InputQuery::window(
                &["synthetic.reading"],
                Timestamp(OffsetDateTime::UNIX_EPOCH),
                Timestamp(OffsetDateTime::UNIX_EPOCH + time::Duration::DAY),
            )
            .only("item", serde_json::json!(format!("item-{index}")))
        })
        .collect();
    let reader = Windows::new(windows, 100, 4096);
    assert_eq!(reader.values.len(), 1);
    assert_eq!(reader.values[0].open.len(), 10_000);
    assert!(reader.groups.is_empty());
    assert!(reader.alone.is_empty());
}

#[devkit::test]
async fn input_provenance_keeps_parser_versions_and_missing_manifests(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let run = crate::runs::start(
        &mut conn,
        &crate::runs::Manifest {
            name: "source runner",
            kind: "source",
            version: "1",
            build: "synthetic-build",
            emits: &["command.executed"],
        },
        "synthetic-host",
    )
    .await
    .unwrap();
    let hash = format!("blake3:{}", "0".repeat(64));
    sqlx::query!(
        "INSERT INTO core.blobs (hash,size,status) VALUES ($1,0,'present')",
        hash
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    let mut selected = Vec::new();
    for (index, command) in ["pwd", "ls"].into_iter().enumerate() {
        let material = sinex_model::MaterialId::new();
        sqlx::query!("INSERT INTO raw.materials (id,blob,length,manifest,parser,parser_version) VALUES ($1,$2,0,'{}','atuin-history',$3)",material.0,hash,i32::try_from(index+1).unwrap())
            .execute(&mut *conn).await.unwrap();
        let at =
            sinex_model::Timestamp::from_unix_secs(1_800_000_000 + i64::try_from(index).unwrap())
                .unwrap();
        let observed=(sinex_model::event_types::find("command.executed").unwrap().build)(
            &serde_json::json!({"native_id":format!("provenance-{index}"),"command":command,"cwd":"/work","session":"synthetic","hostname":"synthetic-host","started_at":at,"duration_ns":null,"exit_code":null,"deleted_at":null,"author":null,"intent":null,"shell":null}),
            "terminal.atuin",sinex_model::Origin::Record{location:sinex_model::RecordLocation{material,record_offset:0},output_index:0},sinex_model::ReadingOrder(1),[1;32],sinex_model::Class::Open,
        ).unwrap();
        let fused=(sinex_model::event_types::find("command.fused").unwrap().build)(
            &serde_json::json!({"record":format!("command.executed:{}",observed.id),"command":command,"host":"synthetic-host","started_at":at,"cwd":"/work","session":"synthetic","duration_ns":null,"exit_code":null,"execution":null,"members":[{"record":"fixture:terminal.atuin","source":"terminal.atuin","event_type":"command.executed","joined":{"by":"lead"}}],"basis":"rule","ambiguous":1,"competitors":[],"rule_version":1}),
            "derive.shell-fusion",sinex_model::Origin::Derived{parents:vec![observed.id]},sinex_model::ReadingOrder(1),[2;32],sinex_model::Class::Open,
        ).unwrap();
        selected.push(fused.id);
        // The source manifest belongs to the immutable reading on first append;
        // the derived reading deliberately has no run manifest.
        for (event, event_run) in [(observed, run), (fused, sinex_model::RunId::new())] {
            let mut tx = conn.begin().await.unwrap();
            tx.admit(
                &sinex_model::Batch {
                    run: event_run,
                    kind: sinex_model::BatchKind::Api {
                        actor: "synthetic".into(),
                    },
                    records: vec![sinex_model::RecordOutcome::Events {
                        location: None,
                        events: vec![event],
                    }],
                    archive: vec![],
                },
                &crate::NoDerivations,
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
        }
    }
    let versions = producer_versions(&mut conn, &selected).await.unwrap();
    let rows = versions.as_array().unwrap();
    let readings: Vec<_> = rows
        .iter()
        .filter(|row| row["producer"] == "terminal.atuin")
        .collect();
    assert_eq!(readings.len(), 2);
    assert_eq!(readings[0]["parser_version"], 1);
    assert_eq!(readings[1]["parser_version"], 2);
    assert!(
        readings
            .iter()
            .all(|row| row["manifest"] == "source runner" && row["build"] == "synthetic-build")
    );
    let unknown = rows
        .iter()
        .find(|row| row["producer"] == "derive.shell-fusion")
        .unwrap();
    assert!(unknown["version"].is_null());
    assert!(unknown["build"].is_null());
    assert_eq!(unknown["events"], 2);

    // A single seed's ancestor has a different ID, so seed bounds would lose it.
    // Repeating the seed must leave both counts at one.
    let seed = selected[0];
    let versions = producer_versions(&mut conn, &[seed, seed]).await.unwrap();
    assert_eq!(
        versions,
        serde_json::json!([
            {"producer":"derive.shell-fusion", "manifest":null, "version":null,
             "build":null, "parser":null, "parser_version":null, "events":1},
            {"producer":"terminal.atuin", "manifest":"source runner", "version":"1",
             "build":"synthetic-build", "parser":"atuin-history", "parser_version":1, "events":1},
        ])
    );
    for inputs in [vec![], vec![sinex_model::EventId::new()]] {
        assert_eq!(
            producer_versions(&mut conn, &inputs).await.unwrap(),
            serde_json::json!([])
        );
    }
}

mod children_outputs;
mod key_outputs;
mod page_fetch;
mod reaching;
mod reading_orders;

/// A switch left unfinished by a stopped daemon is resumed at the next start,
/// so its derivation's keys wait with no hold in any writer's memory, until
/// the switch ends or is abandoned.
#[devkit::test]
async fn an_unfinished_switch_holds_its_derivation_without_a_writer(db: devkit::pg::TestDatabase) {
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    sqlx::query(
        "INSERT INTO derivation.dirty (derivation, key, first_dirty_seq, last_dirty_seq)
         VALUES ('switching', '{\"day\":1}', 1, 1), ('steady', '{\"day\":1}', 1, 1)",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let switch = uuid::Uuid::now_v7();
    sqlx::query(
        "INSERT INTO core.operations (id, kind, actor, scope, start_seq)
         VALUES ($1, 'producer_switch', 'operator', '{\"derivation\":\"switching\"}', 1)",
    )
    .bind(switch)
    .execute(&mut conn)
    .await
    .unwrap();
    let names = ["switching".to_owned(), "steady".to_owned()];
    let fresh = crate::HeldKeys::default();
    let free = |rows: Vec<DirtyKey>| -> Vec<String> {
        rows.into_iter().map(|row| row.derivation).collect()
    };
    assert_eq!(
        free(dirty(&mut conn, &names, &fresh, 10).await.unwrap()),
        ["steady"]
    );
    // A switch that cannot finish is abandoned, which releases the hold.
    assert_eq!(
        selection::abandon_switches(&mut conn, "switching")
            .await
            .unwrap(),
        [switch]
    );
    let mut ended = free(dirty(&mut conn, &names, &fresh, 10).await.unwrap());
    ended.sort();
    assert_eq!(ended, ["steady", "switching"]);
}

/// One call answers for every derivation of a pass, each key under its own
/// derivation, and leaves out keys that are not yet due or are refused.
#[devkit::test]
async fn due_waiting_keys_of_several_derivations_come_in_one_answer(db: devkit::pg::TestDatabase) {
    use sqlx::Connection;
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    sqlx::raw_sql(
        r#"INSERT INTO derivation.waiting (derivation, key, since, refresh_at) VALUES
             ('first', '"later"', now() - interval '3 hours', now() + interval '1 hour'),
             ('first', '"due"', now() - interval '2 hours', now() - interval '1 hour'),
             ('second', '"older"', now() - interval '4 hours', now() - interval '1 hour'),
             ('second', '"newer"', now() - interval '1 hours', now() - interval '1 minute'),
             ('second', '"refused"', now() - interval '1 hours', now() - interval '1 minute'),
             ('third', '"other"', now() - interval '1 hours', now() - interval '1 minute');
           WITH r AS (INSERT INTO core.runs (id, name, host) VALUES (uuidv7(), 'earlier', 'h') RETURNING id)
           INSERT INTO derivation.refusals (derivation, input, input_seq, reason, run_id)
             SELECT 'second', '{"key": "refused"}', 1, 'fixture', id FROM r"#,
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let names = ["first".to_owned(), "second".to_owned()];
    let found: Vec<(String, Value)> = waiting(
        &mut conn,
        &names,
        &Default::default(),
        OffsetDateTime::now_utc(),
    )
    .await
    .unwrap()
    .into_iter()
    .map(|w| (w.derivation, w.key))
    .collect();
    let expected: Vec<(String, Value)> =
        [("first", "due"), ("second", "older"), ("second", "newer")]
            .into_iter()
            .map(|(d, k)| (d.to_owned(), serde_json::json!(k)))
            .collect();
    assert_eq!(found, expected);
}

/// A pending key whose deadline passed is computed like a dirty key, so it
/// waits for the same holds: a running operation's position and an
/// unfinished version switch.
#[devkit::test]
async fn a_due_waiting_key_waits_for_holds(db: devkit::pg::TestDatabase) {
    use sqlx::Connection;
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    sqlx::raw_sql(
        r#"INSERT INTO derivation.waiting (derivation, key, since, refresh_at) VALUES
             ('fixture', '"held"', now() - interval '2 hours', now() - interval '1 hour'),
             ('fixture', '"free"', now() - interval '2 hours', now() - interval '1 hour');
           INSERT INTO derivation.dirty (derivation, key, first_dirty_seq, last_dirty_seq)
             VALUES ('fixture', '"held"', 7, 7)"#,
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let held = crate::HeldKeys::default();
    held.before_commit(&[crate::held_keys::HoldChange::Hold {
        operation: uuid::Uuid::now_v7(),
        position: 7,
    }]);
    let now = OffsetDateTime::now_utc();
    let keys = |rows: Vec<Waiting>| rows.into_iter().map(|w| w.key).collect::<Vec<_>>();
    assert_eq!(
        keys(
            waiting(&mut conn, &["fixture".to_owned()], &held, now)
                .await
                .unwrap()
        ),
        [serde_json::json!("free")]
    );
    sqlx::query(
        r#"INSERT INTO core.operations (id, kind, actor, scope, start_seq)
           VALUES (uuidv7(), 'producer_switch', 'sinex', '{"derivation": "fixture"}', 1)"#,
    )
    .execute(&mut conn)
    .await
    .unwrap();
    assert!(
        waiting(&mut conn, &["fixture".to_owned()], &Default::default(), now)
            .await
            .unwrap()
            .is_empty()
    );
}
