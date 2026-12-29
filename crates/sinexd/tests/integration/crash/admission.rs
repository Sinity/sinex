//! Interrupt the writer between the readings and the write that acknowledges them.
use super::*;
use serde_json::{Value, json};

/// Stop at the specific row write. Locking the table would stop earlier
/// registration and could pass without testing admission at all.
async fn interrupt(
    target: &Target,
    command: &mut Command,
    table: &str,
    action: &str,
    condition: &str,
) {
    let mut conn = target.connect().await;
    sqlx::raw_sql(&format!(
        "CREATE FUNCTION core.pause_ack() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN
             IF NOT EXISTS (SELECT 1 FROM core.events WHERE xmin = pg_current_xact_id()::text::xid) THEN
               RAISE EXCEPTION 'the acknowledgment has no reading in its transaction';
             END IF;
             PERFORM pg_advisory_xact_lock(hashtextextended('sinex.test.admission_ack',0));
             RETURN NEW;
           END $$;
         CREATE TRIGGER pause_ack BEFORE {action} ON {table} FOR EACH ROW WHEN ({condition})
         EXECUTE FUNCTION core.pause_ack();"
    )).execute(&mut conn).await.unwrap();
    kill_at(
        target,
        command,
        None,
        "SELECT pg_advisory_xact_lock(hashtextextended('sinex.test.admission_ack',0))",
    )
    .await;
    sqlx::raw_sql(&format!(
        "DROP TRIGGER pause_ack ON {table}; DROP FUNCTION core.pause_ack();"
    ))
    .execute(&mut conn)
    .await
    .unwrap();
}

#[devkit::test]
async fn writer_killed_saving_stage_accounting() {
    let inputs = Inputs::first_transaction();
    let reference = Target::new(inputs.dir.path());
    finish(&mut reference.stage_inputs(&inputs));
    let target = Target::new(inputs.dir.path());
    interrupt(&target, &mut target.stage_inputs(&inputs), "core.operations", "UPDATE",
        "NEW.kind = 'stage' AND NEW.progress->'checkpoints' IS DISTINCT FROM OLD.progress->'checkpoints'").await;
    let mut conn = target.connect().await;
    assert_eq!(
        scalar(
            &mut conn,
            "SELECT count(*) FROM core.events WHERE event_type='command.imported'"
        )
        .await,
        0
    );
    assert_eq!(
        scalar(
            &mut conn,
            "SELECT count(*) FROM core.operations WHERE progress ? 'checkpoints'"
        )
        .await,
        0
    );
    finish(&mut target.stage_inputs(&inputs));
    consistent(&target).await;
    same(
        &verified_stage_state(&target, &inputs).await,
        &verified_stage_state(&reference, &inputs).await,
        "after interrupted accounting",
    );
    async fn counts(store: &Target) -> Value {
        sqlx::query_scalar("SELECT counts FROM core.operations WHERE kind='stage' AND result='ok'")
            .fetch_one(&mut store.connect().await)
            .await
            .unwrap()
    }
    assert_eq!(counts(&target).await, counts(&reference).await);
}

/// A source observation is an ordinary live source batch, with no stage
/// checkpoint. A repeat look owes exactly one observation per binding.
#[devkit::test]
async fn writer_killed_saving_source_cursor() {
    let inputs = Inputs::first_transaction();
    let bindings = [
        inputs.zsh_binding(),
        format!("terminal.atuin-history:{}@{HOST}", inputs.atuin.display()),
    ];
    for interrupted in [false, true] {
        let target = Target::new(inputs.dir.path());
        finish(&mut target.stage_inputs(&inputs));
        let before = material_ids(&target, None).await;
        let cursors = || async {
            sqlx::query_as::<_, (String, Value, i64)>(
                "SELECT binding, cursor, committed_seq FROM raw.positions WHERE binding LIKE 'source.observation:%' ORDER BY binding"
            ).fetch_all(&mut target.connect().await).await.unwrap()
        };
        if interrupted {
            let prior = cursors().await;
            interrupt(
                &target,
                &mut target.stage_inputs(&inputs),
                "raw.positions",
                "INSERT",
                "NEW.binding LIKE 'source.observation:%'",
            )
            .await;
            assert_eq!(cursors().await, prior);
            assert_eq!(material_ids(&target, None).await, before);
        }
        finish(&mut target.stage_inputs(&inputs));
        checked_unchanged_coverage(&target, &bindings, &before).await;
        assert_eq!(cursors().await.len(), bindings.len());
        consistent(&target).await;
    }
}

#[devkit::test]
async fn writer_killed_saving_a_request_step() {
    let root = support::scenario_dir();
    let request = support::daemon::typed(
        "rows",
        json!({
            "selection":"events", "steps":[{"verb":"save","name":"fixture"}]
        }),
    );
    for interrupted in [false, true] {
        let target = Target::new(root.path());
        let save = || {
            let mut command = target.sinexd(&["admin", "request"]);
            command.arg("--request").arg(&request);
            command
        };
        let mut conn = target.connect().await;
        if interrupted {
            interrupt(&target, &mut save(), "core.operations", "UPDATE",
                "NEW.kind = 'request' AND NEW.progress->'steps' IS DISTINCT FROM OLD.progress->'steps'").await;
            assert_eq!(
                scalar(
                    &mut conn,
                    "SELECT count(*) FROM core.events WHERE event_type='query.saved'"
                )
                .await,
                0
            );
            assert_eq!(
                scalar(
                    &mut conn,
                    "SELECT count(*) FROM core.operations WHERE progress ? 'steps'"
                )
                .await,
                0
            );
        }
        let run = || serde_json::from_str::<Value>(&finish(&mut save())).unwrap();
        let reply = run();
        assert_eq!(reply["outcome"], "ok", "{reply}");
        assert_eq!(
            run()["value"]["steps"][0]["outcome"],
            reply["value"]["steps"][0]["outcome"]
        );
        let saved: Vec<(String, String)> = sqlx::query_as(
            "SELECT e.payload->>'name', e.payload->>'query' FROM core.events e JOIN core.operations o
             ON o.progress#>>'{steps,0,reply,event}' = e.id::text
             WHERE o.kind='request' AND e.event_type='query.saved'"
        ).fetch_all(&mut conn).await.unwrap();
        assert_eq!(saved, [("fixture".to_owned(), "events".to_owned())]);
        assert_eq!(
            scalar(
                &mut conn,
                "SELECT count(*) FROM core.events WHERE event_type='query.saved'"
            )
            .await,
            1
        );
        consistent(&target).await;
    }
}
