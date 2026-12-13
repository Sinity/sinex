//! Rule-local refusals, changed delivery bases and checkpoint conflicts.
use super::*;

const WITHDRAWN: &str = "SELECT count(*) FROM core.events WHERE event_type='signal.outcome' AND payload->'outcome'->'result'->>'reason'='basis_changed'";

async fn watch_pair(
    socket: &Path,
    conn: &mut PgConnection,
    query: &str,
) -> Vec<::signals::RuleVersion> {
    // The affected rule sorts first, so the healthy one must still be able
    // to query the same snapshot after a refusal.
    let mut affected = rule("affected", "notice");
    affected["query"] = json!(query);
    for watch in [affected, rule("healthy", "notice")] {
        ok(
            socket,
            json!({"method":"watch","action":"add","rule":watch.to_string()}),
        );
    }
    wait_scalar(conn, ADOPTED, 2).await;
    let saved = sinex_store::signals::load(conn, "fixture")
        .await
        .unwrap()
        .unwrap();
    saved.checkpoint.evaluator.incomplete()
}

async fn assert_isolated(conn: &mut PgConnection, expected: &[&str]) {
    wait_scalar(
        conn,
        "SELECT count(*) FROM core.signal_checkpoints WHERE (state->>'observed_seq')::bigint >=
         (SELECT max(commit_seq) FROM core.events WHERE event_type='operator.mark')",
        1,
    )
    .await;
    let state = sinex_store::signals::load(conn, "fixture")
        .await
        .unwrap()
        .unwrap()
        .checkpoint;
    let affected = state
        .rules
        .values()
        .find(|rule| rule.active.rule.name == "affected")
        .unwrap();
    assert_eq!(
        state.evaluator.incomplete(),
        std::slice::from_ref(&affected.active.version)
    );
    assert!(state.cancelled.is_empty());
    assert_eq!(state.evaluator.next_due(), None);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(WITHDRAWN)
            .fetch_one(&mut *conn)
            .await
            .unwrap(),
        0
    );
    // Include archived deliveries so replay cannot hide a second firing.
    let deliveries: Vec<(String, String)> = sqlx::query_as(
        "SELECT payload#>>'{delivery,fired,rule_name}',
                payload#>>'{delivery,fired,basis,0,evidence,payload,text}'
         FROM core.events WHERE event_type='signal.delivery' ORDER BY commit_seq",
    )
    .fetch_all(conn)
    .await
    .unwrap();
    assert_eq!(
        deliveries,
        expected
            .iter()
            .map(|text| ("healthy".to_owned(), (*text).to_owned()))
            .collect::<Vec<_>>()
    );
}

#[devkit::test]
async fn a_sql_expression_refusal_leaves_the_next_watch_running(db: devkit::pg::TestDatabase) {
    let nats = devkit::nats::test_nats().unwrap();
    let root = tempfile::tempdir().unwrap();
    let (process, socket, mut conn) =
        quiet_daemon(&db.url(None), root.path(), &nats, &["sinex.signals"]).await;
    // Valid on the empty baseline. The first mark supplies an object to
    // PostgreSQL's string-only text() expression.
    let incomplete = watch_pair(
        &socket,
        &mut conn,
        "events where event_type = operator.mark | fields text(payload) as checked",
    )
    .await;
    assert!(incomplete.is_empty());
    moment_note(&socket, "first");
    assert_isolated(&mut conn, &["first"]).await;
    moment_note(&socket, "second");
    assert_isolated(&mut conn, &["first", "second"]).await;
    process.stop().await;
}

#[devkit::test]
async fn an_out_of_range_json_result_leaves_the_next_watch_running(db: devkit::pg::TestDatabase) {
    let nats = devkit::nats::test_nats().unwrap();
    let root = tempfile::tempdir().unwrap();
    let (process, socket, mut conn) = quiet_daemon(
        &db.url(None),
        root.path(),
        &nats,
        &["sinex.signals", "terminal.zsh-history"],
    )
    .await;
    stage_history(&socket, &root.path().join("history"), "synthetic command\n");
    wait_scalar(
        &mut conn,
        "SELECT count(*) FROM core.events WHERE event_type='command.imported'",
        1,
    )
    .await;

    // PostgreSQL can compute the score on the existing row. Only decoding
    // the evaluated answer into JSON fails, so registration still succeeds.
    let incomplete = watch_pair(
        &socket,
        &mut conn,
        "commands | fields len(command) + 1e1000 as score",
    )
    .await;
    assert_eq!(incomplete.len(), 1);
    moment_note(&socket, "after result overflow");
    assert_isolated(&mut conn, &["after result overflow"]).await;
    process.stop().await;
}

#[devkit::test]
async fn archived_revisions_leave_only_the_archive_watch_incomplete(db: devkit::pg::TestDatabase) {
    let nats = devkit::nats::test_nats().unwrap();
    let root = tempfile::tempdir().unwrap();
    let (process, socket, mut conn) = quiet_daemon(
        &db.url(None),
        root.path(),
        &nats,
        &["sinex.signals", "query.request"],
    )
    .await;
    let archive = "archive where event_type = operator.mark | fields id";
    assert!(watch_pair(&socket, &mut conn, archive).await.is_empty());
    moment_note(&socket, "original");
    wait_scalar(
        &mut conn,
        "SELECT count(*) FROM core.events WHERE event_type='signal.delivery'",
        1,
    )
    .await;
    // Two historical readings share a logical occurrence. Both remain
    // queryable, neither is a live delivery parent.
    for count in 1..=2 {
        ok(&socket, json!({"method":"replay","kind":["operator.mark"]}));
        assert_eq!(daemon::rows(&socket, TOKEN, archive, 10)["total"], count);
        assert_isolated(&mut conn, &["original"]).await;
    }
    moment_note(&socket, "later");
    assert_isolated(&mut conn, &["original", "later"]).await;
    process.stop().await;
}

/// Replaying the mark a pending firing cites archives that reading and makes a
/// new one of the same record. The firing is withdrawn rather than delivered
/// citing the archived reading, and fires again citing the new one.
#[devkit::test]
async fn a_firing_whose_reading_was_replayed_is_withdrawn_then_cites_the_new_reading() {
    let db = devkit::pg::test_database().unwrap();
    let database = db.url(None);
    let nats = devkit::nats::test_nats().unwrap();
    let root = tempfile::tempdir().unwrap();
    let (mut process, socket, mut conn) = quiet_daemon(
        &database,
        root.path(),
        &nats,
        &["sinex.signals", "query.request"],
    )
    .await;
    // Hold only the original reading's pending firing until the public replay
    // has archived it. The evaluator persists millisecond deadlines; the next
    // checkpoint then releases that firing, while a rearmed firing keeps
    // the rule's genuine five-second delay. i64::MAX is the evaluator's
    // no-wakeup boundary; the replay's commit wakes the next step.
    for statement in [
        r#"CREATE FUNCTION test_hold_original_firing() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
        DECLARE original uuid; pending record; replayed boolean; due bigint;
        BEGIN
            IF NEW.host <> 'fixture' THEN RETURN NEW; END IF;
            SELECT id INTO original FROM core.events
            WHERE event_type='operator.mark' AND payload->>'text'='synthetic replayed occurrence'
            ORDER BY commit_seq LIMIT 1;
            IF original IS NULL THEN RETURN NEW; END IF;
            SELECT EXISTS(SELECT 1 FROM audit.archived WHERE event_id=original AND reason='replay') INTO replayed;
            FOR pending IN SELECT key,value FROM jsonb_each(NEW.state#>'{evaluator,pending}') LOOP
                IF EXISTS(SELECT 1 FROM jsonb_array_elements(pending.value->'basis') basis
                          WHERE basis#>>'{evidence,result,id}'=original::text) THEN
                    due := CASE WHEN replayed THEN (NEW.state#>>'{evaluator,now}')::bigint + 1
                                ELSE 9223372036854775807 END;
                    NEW.state := jsonb_set(NEW.state, ARRAY['evaluator','pending',pending.key,'due'], to_jsonb(due));
                END IF;
            END LOOP;
            RETURN NEW;
        END $$"#,
        "CREATE TRIGGER test_hold_original_firing BEFORE UPDATE ON core.signal_checkpoints FOR EACH ROW EXECUTE FUNCTION test_hold_original_firing()",
    ] {
        sqlx::query(statement).execute(&mut conn).await.unwrap();
    }
    let mut held = rule("held", "notice");
    held["for"] = json!(5000);
    ok(
        &socket,
        json!({"method":"watch","action":"add","name":"held","rule":held.to_string()}),
    );
    wait_scalar(&mut conn, ADOPTED, 1).await;
    moment_note(&socket, "synthetic replayed occurrence");
    wait_scalar(
        &mut conn,
        "SELECT count(*) FROM core.signal_checkpoints WHERE state#>'{evaluator,pending}' <> '{}'::jsonb",
        1,
    )
    .await;
    let held_due: Vec<i64> = sqlx::query_scalar(
        "SELECT (pending.value->>'due')::bigint FROM core.signal_checkpoints checkpoint CROSS JOIN LATERAL jsonb_each(checkpoint.state#>'{evaluator,pending}') pending WHERE checkpoint.host='fixture' AND EXISTS (SELECT 1 FROM jsonb_array_elements(pending.value->'basis') basis JOIN core.events original ON original.id=(basis#>>'{evidence,result,id}')::uuid WHERE original.event_type='operator.mark' AND original.payload->>'text'='synthetic replayed occurrence')",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        held_due,
        vec![i64::MAX],
        "the original firing is still held before replay"
    );
    ok(&socket, json!({"method":"replay","kind":["operator.mark"]}));
    let replaced: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM audit.archived a JOIN core.events e ON e.id = a.event_id WHERE e.event_type = 'operator.mark' AND a.reason = 'replay'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(replaced, 1, "the replay archives the cited reading");

    wait_scalar(&mut conn, WITHDRAWN, 1).await;
    wait_scalar(
        &mut conn,
        "SELECT count(*) FROM core.events WHERE event_type='signal.delivery'",
        1,
    )
    .await;
    let citing_archived: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM core.events d WHERE d.event_type='signal.delivery' AND EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = ANY(core.event_parent_ids(d.id)))",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        citing_archived, 0,
        "the delivery cites the replayed reading"
    );
    let citing_mark: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM core.events d WHERE d.event_type='signal.delivery' AND core.event_parent_ids(d.id) && ARRAY(SELECT id FROM core.events WHERE event_type='operator.mark')",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(citing_mark, 1);
    let withdrawn: i64 = sqlx::query_scalar(WITHDRAWN)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(withdrawn, 1, "withdrawn once, never retried");
    process.running();
    process.stop().await;
}

/// A step refused for a conflict that is not about its basis (here its
/// checkpoint changed under it) is taken again from the committed state and
/// delivers once.
#[devkit::test]
async fn a_step_refused_for_a_changed_checkpoint_is_taken_again() {
    let db = devkit::pg::test_database().unwrap();
    let database = db.url(None);
    let nats = devkit::nats::test_nats().unwrap();
    let root = tempfile::tempdir().unwrap();
    let (mut process, socket, mut conn) =
        quiet_daemon(&database, root.path(), &nats, &["sinex.signals"]).await;
    ok(
        &socket,
        json!({"method":"watch","action":"add","name":"plain","rule":rule("plain","notice").to_string()}),
    );
    wait_scalar(&mut conn, ADOPTED, 1).await;
    // The next checkpoint save finds no row to update, as when another step
    // committed first. A sequence counts saves outside the refused
    // transaction, so exactly one is refused.
    for statement in [
        "CREATE SEQUENCE test_checkpoint_saves",
        "CREATE FUNCTION test_refuse_one_save() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$ BEGIN IF nextval('test_checkpoint_saves') = 1 THEN RETURN NULL; END IF; RETURN NEW; END $$",
        "CREATE TRIGGER test_refuse_one_save BEFORE UPDATE ON core.signal_checkpoints FOR EACH ROW EXECUTE FUNCTION test_refuse_one_save()",
    ] {
        sqlx::query(statement).execute(&mut conn).await.unwrap();
    }
    moment_note(&socket, "synthetic contested occurrence");
    wait_scalar(
        &mut conn,
        "SELECT count(*) FROM core.events WHERE event_type='signal.delivery'",
        1,
    )
    .await;
    let saves: i64 = sqlx::query_scalar("SELECT last_value FROM test_checkpoint_saves")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert!(saves >= 2, "one save was refused and a later one committed");
    let delivered: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.events WHERE event_type='signal.delivery'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(delivered, 1, "the retried step delivers once");
    let withdrawn: i64 = sqlx::query_scalar(WITHDRAWN)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(withdrawn, 0, "a conflict is not a changed basis");
    process.running();
    process.stop().await;
}

/// Change attention in the fixture's checkpoint without clock-dependent quiet hours.
async fn presence(conn: &mut PgConnection, presence: ::signals::Presence) {
    let mut saved = sinex_store::signals::load(conn, "fixture")
        .await
        .unwrap()
        .unwrap();
    let host = &mut saved.checkpoint.host;
    host.observe(host.now(), ::signals::AttentionInput::Presence { presence })
        .unwrap();
    sinex_store::signals::save(conn, "fixture", Some(saved.revision), &saved.checkpoint)
        .await
        .unwrap();
}

#[devkit::test]
async fn held_threshold_cites_the_crossing_after_a_later_count_and_restart() {
    held_threshold(false).await;
}

#[devkit::test]
async fn archiving_the_second_contributor_withdraws_the_held_threshold() {
    held_threshold(true).await;
}

async fn held_threshold(archive_second: bool) {
    let db = devkit::pg::test_database().unwrap();
    let database = db.url(None);
    let nats = devkit::nats::test_nats().unwrap();
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let (process, socket, mut conn) =
        quiet_daemon(&database, root, &nats, &["sinex.signals"]).await;
    moment_note(&socket, "first");
    let mut crossing = rule("crossing", "notice");
    crossing["query"] = json!("events where event_type = operator.mark | count");
    crossing["fires"] = json!({"on_threshold":{"value":1,"compare":">"}});
    crossing["interrupt"] = json!(true);
    ok(
        &socket,
        json!({"method":"watch","action":"add","name":"crossing","rule":crossing.to_string()}),
    );
    wait_scalar(&mut conn, ADOPTED, 1).await;
    presence(&mut conn, ::signals::Presence::Away).await;
    moment_note(&socket, "second");
    wait_scalar(
        &mut conn,
        "SELECT count(*) FROM core.signal_checkpoints WHERE state#>'{host,pending}' <> '{}'::jsonb",
        1,
    )
    .await;
    moment_note(&socket, "third");
    wait_scalar(&mut conn, "SELECT count(*) FROM core.signal_checkpoints WHERE (state->>'observed_seq')::bigint >= (SELECT max(commit_seq) FROM core.events WHERE event_type='operator.mark')", 1).await;
    if archive_second {
        // The current count stays above one. Only the original crossing
        // loses a contributor, so it must be withdrawn without firing again.
        let second: uuid::Uuid = sqlx::query_scalar(
            "SELECT id FROM core.events WHERE event_type='operator.mark' AND payload->>'text'='second'"
        ).fetch_one(&mut conn).await.unwrap();
        let request = json!({
            "operation":"rows", "request_id":sinex_model::OperationId::new(), "deadline":null,
            "arguments":{"selection":second.to_string(),"steps":[{"verb":"archive","all":true}]}
        });
        let reply = call_route_as(&socket, "/v1/rows", request, TOKEN);
        assert_eq!(
            reply["value"]["steps"][0]["outcome"]["status"], "done",
            "{reply}"
        );
    }
    process.stop().await;
    presence(&mut conn, ::signals::Presence::Present).await;
    let mut process = start(&database, &root.join("store"), root, &nats);
    ready(&mut process, &socket).await;
    if archive_second {
        wait_scalar(&mut conn, WITHDRAWN, 1).await;
        wait_scalar(
            &mut conn,
            "SELECT count(*) FROM core.signal_checkpoints WHERE state->'withdrawn' = '[]'::jsonb",
            1,
        )
        .await;
    } else {
        wait_scalar(
            &mut conn,
            "SELECT count(*) FROM core.events WHERE event_type='signal.delivery'",
            1,
        )
        .await;
    }
    process.stop().await;
    let deliveries: i64 =
        sqlx::query_scalar("SELECT count(*) FROM core.events WHERE event_type='signal.delivery'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    let withdrawn: i64 = sqlx::query_scalar(WITHDRAWN)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    if archive_second {
        assert_eq!((deliveries, withdrawn), (0, 1));
        return;
    }
    assert_eq!((deliveries, withdrawn), (1, 0));
    let (payload, parents): (Value, Vec<uuid::Uuid>) = sqlx::query_as(
        "SELECT payload,core.event_parent_ids(id) AS parents FROM core.events WHERE event_type='signal.delivery'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    let expected: Vec<uuid::Uuid> = sqlx::query_scalar("SELECT id FROM core.events WHERE event_type='signal.rule' OR (event_type='operator.mark' AND payload->>'text' IN ('first','second')) ORDER BY id").fetch_all(&mut conn).await.unwrap();
    assert_eq!(expected.len(), 3);
    let fired = &payload["delivery"]["fired"];
    assert_eq!(fired["basis"][0]["evidence"], json!({"count":2}));
    assert_eq!(fired["value"], 2.0);
    for id in &expected {
        assert!(!payload.to_string().contains(&id.to_string()));
    }
    assert_eq!(parents, expected);
}

#[devkit::test]
async fn disjoint_groups_cite_only_their_own_mark_readings() {
    let db = devkit::pg::test_database().unwrap();
    let database = db.url(None);
    let nats = devkit::nats::test_nats().unwrap();
    let root = tempfile::tempdir().unwrap();
    let (process, socket, mut conn) =
        quiet_daemon(&database, root.path(), &nats, &["sinex.signals"]).await;
    for i in 0..16 {
        moment_note(&socket, &format!("group-{i}"));
        moment_note(&socket, &format!("group-{i}"));
    }
    let mut grouped = rule("grouped", "notice");
    grouped["query"] = json!(
        "events where event_type = operator.mark | group by payload.text | count | fields count"
    );
    ok(
        &socket,
        json!({"method":"watch","action":"add","name":"grouped","rule":grouped.to_string()}),
    );
    wait_scalar(&mut conn, ADOPTED, 1).await;
    let (references, bytes): (i64, i32) = sqlx::query_as(
        "SELECT sum(regexp_count(state::text, e.id::text)), max(octet_length(state::text)) FROM core.signal_checkpoints CROSS JOIN core.events e WHERE e.event_type='operator.mark'"
    ).fetch_one(&mut conn).await.unwrap();
    eprintln!("32 readings, 16 groups: {references} reading IDs in {bytes} checkpoint JSON bytes");
    assert_eq!(references, 32, "one reading ID per disjoint contribution");
    moment_note(&socket, "new group");
    wait_scalar(
        &mut conn,
        "SELECT count(*) FROM core.events WHERE event_type='signal.delivery'",
        1,
    )
    .await;
    process.stop().await;
    let cited: Vec<String> = sqlx::query_scalar("SELECT p.payload->>'text' FROM core.events d JOIN core.events p ON p.id=ANY(core.event_parent_ids(d.id)) WHERE d.event_type='signal.delivery' AND p.event_type='operator.mark'").fetch_all(&mut conn).await.unwrap();
    assert_eq!(cited, ["new group"]);
}
