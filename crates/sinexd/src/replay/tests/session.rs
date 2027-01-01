use super::*;
use crate::ingress::{Ingest, fetch::ProducerGrants, write_access};
use sinex_protocol::{FrameResult, Ingress, MaterialFrame, ProducerEvent, Subjects};
use sinex_source_core::{Reader, discovery::DiscoveryContext, drivers::live_stream::SpoolWriter};
use sinex_sources::sources::session_socket;
use sqlx::Connection;

async fn offer(ingress: &mut Ingest, frame: Ingress) -> FrameResult {
    ingress
        .handle("session", None, &serde_json::to_vec(&frame).unwrap())
        .await
        .unwrap()
        .result
}

async fn replay_as(ctx: &mut ReaderContext, scope: Scope, actor: &str) -> Result<Report> {
    let mut request = options(scope, false);
    request.actor = actor.into();
    run(&mut ctx.read_conn, &ctx.blobs, &ctx.writer, request).await
}

fn session_batch(f: &Fixture) -> (sinex_model::Batch, Vec<String>) {
    let spool = f.dir.join("session");
    let (_, binding) =
        sinex_sources::live::binding(session_socket::FORMAT.name, &spool, "fixture", Value::Null)
            .unwrap();
    let source = sources::source_for(&binding).unwrap();
    let context = DiscoveryContext {
        environment: [("SINEX_EXECUTION_CAPTURE".into(), "1".into())].into(),
        ..Default::default()
    };
    let kinds: Vec<String> = source
        .publication_kinds(&context)
        .iter()
        .map(|k| (*k).to_owned())
        .collect();
    let at = Timestamp::from_unix_secs(123).unwrap();
    let mut writer =
        SpoolWriter::open_unwatched(sinex_model::Timestamp::now, &spool, Default::default())
            .unwrap();
    for line in [
        json!({"source":"shell","event":"command","execution":"cmd-1","shell":"zsh",
            "host":"fixture","command":"echo sunny","started_at":at}),
        json!({"source":"kitty","event":"cmd_end","execution":"cmd-1","output":"sunny"}),
        json!({"source":"asciinema","event":"recording_gap","session":"fixture","reason":"offline"}),
        json!({"source":"neovim","event":"save","path":"editor.txt"}),
    ] {
        writer.append_json(at, &line).unwrap();
    }
    writer.sync().unwrap();
    drop(writer);
    let acquired = session_socket::STREAM
        .open(spool, "fixture".into())
        .poll(sinex_model::Timestamp::now, &Value::Null)
        .unwrap();
    let batches = drivers::batches(
        source.as_ref(),
        &binding.name,
        RunId::new(),
        acquired,
        Value::Null,
        &Sink(f.ctx.blobs.clone()),
        Limits::default(),
    )
    .unwrap();
    let [batch]: [sinex_model::Batch; 1] = batches.try_into().unwrap();
    (batch, kinds)
}

#[devkit::test]
async fn locally_read_session_without_a_producer_receipt_replays_all_kinds(
    db: devkit::pg::TestDatabase,
) {
    let mut f = fixture(db).await;
    let (batch, _) = session_batch(&f);
    f.ctx.writer.submit(Priority::Bulk, batch).await.unwrap();
    let before = placed(&mut f.ctx.read_conn).await;
    assert_eq!(before.0.len(), 4);
    assert_eq!(before.0[3].1, "editor.reported");
    let report = replay_as(&mut f.ctx, Scope::default(), "agent:test")
        .await
        .unwrap();
    assert_eq!((report.archived, report.admitted), (4, 4));
    assert_eq!(placed(&mut f.ctx.read_conn).await, before);
}

async fn check_restored_grant(f: &Fixture, scope: &Scope, old: &[Uuid], kinds: &[String]) {
    let (target, store, _) = preparation::backup_and_restore(&f.dir, &f.ctx).await;
    let mut restored = ReaderContext::open(
        &target.url(None),
        &store,
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    )
    .await
    .unwrap();
    let stored = replay::materials_of(&mut restored.read_conn, &[], &scope.materials)
        .await
        .unwrap();
    assert_eq!(stored[0].prefixes(), Some(kinds));
    let refusal = replay_as(&mut restored, scope.clone(), "operator")
        .await
        .unwrap_err();
    assert!(
        refusal.to_string().contains("editor.reported (1)"),
        "{refusal}"
    );
    assert_eq!(live_ids(&mut restored.read_conn).await, old);

    let mut runner = preparation::session_runner(&target, &restored, "fixture").await;
    runner.catch_up().await.unwrap();
    let work = runner.recompute_all("shell.sessions", None).await.unwrap();
    assert!(work.inputs_read > 0 && work.keys_marked > 0);
    runner.catch_up().await.unwrap();
    runner.end_runs().await.unwrap();
    drop(runner);
    let counts = sqlx::query!(
        r#"SELECT count(*) FILTER (WHERE event_type = 'editor.reported') AS "editors!",
                  count(*) FILTER (WHERE event_type = 'shell.session') AS "sessions!"
           FROM core.events"#
    )
    .fetch_one(&mut restored.read_conn)
    .await
    .unwrap();
    assert_eq!(counts.editors, 0);
    assert!(counts.sessions > 0);
    let live = live_ids(&mut restored.read_conn).await;
    assert!(old.iter().all(|id| live.contains(id)));
    restored.close().await.unwrap();
}

#[devkit::test]
async fn replay_keeps_the_execution_grant_unless_the_operator_names_an_extra_kind(
    db: devkit::pg::TestDatabase,
) {
    let mut f = fixture(db).await;
    let (batch, kinds) = session_batch(&f);
    let grants: ProducerGrants = serde_json::from_value(json!({
        "session": {"kind_prefixes": [], "classes": [], "write": {
            "family": "sinex", "host": "fixture",
            "source_prefixes": [session_socket::SPEC.name],
            "kind_prefixes": kinds, "classes": ["guarded"]
        }}
    }))
    .unwrap();
    write_access::validate(&grants).unwrap();
    for &kind in session_socket::SPEC.event_types {
        assert_eq!(
            write_access::event(&grants, "session", kind, sinex_model::Class::Guarded).is_ok(),
            kinds.iter().any(|name| name == kind),
            "{kind}"
        );
    }
    let mut ingress = Ingest::new(
        Subjects::new("fixture"),
        f.ctx.writer.clone(),
        PgConnection::connect(&f._db.url(None)).await.unwrap(),
        f.ctx.blobs.clone(),
        "fixture".into(),
        std::sync::Arc::new(grants),
    )
    .unwrap();

    // The material is published before its event frames. A refused frame's
    // raw bytes therefore still reach the parser when the material is replayed.
    let sinex_model::BatchKind::Source(progress) = &batch.kind else {
        unreachable!()
    };
    let m = progress.material.as_ref().unwrap();
    let frame = Ingress::Material {
        frame: "part".into(),
        material: Box::new(MaterialFrame {
            source: progress.source.clone().unwrap(),
            id: m.id,
            input: progress.input.clone(),
            blob: m.blob.clone(),
            length: m.length,
            chunks: vec![],
            parser: m.parser.clone(),
            parser_version: m.parser_version,
            part_index: m.part_index,
            previous_part: m.previous_part,
            manifest: m.manifest.clone(),
        }),
    };
    let result = offer(&mut ingress, frame).await;
    assert!(
        matches!(result, FrameResult::Admitted { material: Some(id), .. } if id == m.id),
        "{result:?}"
    );

    let mut events: Vec<_> = batch
        .events()
        .map(|event| {
            let (location, output_index) = event.location().unwrap();
            ProducerEvent {
                kind: event.kind_ref(),
                payload: event.payload.clone(),
                location: Some(location),
                output_index,
                parents: vec![],
                reading_order: Some(event.reading_order.0),
                class: event.class,
            }
        })
        .collect();
    let editor = events.pop().unwrap();
    assert_eq!(editor.kind.name, "editor.reported");
    assert_eq!(editor.class, sinex_model::Class::Guarded);
    let frame = |name: &str, events| Ingress::Events {
        frame: name.into(),
        source: progress.source.clone(),
        events,
        failures: vec![],
    };
    let result = offer(&mut ingress, frame("execution", events)).await;
    assert!(
        matches!(&result, FrameResult::Admitted { admitted, .. } if admitted.len() == 3),
        "{result:?}"
    );
    let result = offer(&mut ingress, frame("editor", vec![editor])).await;
    let FrameResult::Refused { kind, reason } = result else {
        panic!("expected editor grant refusal, got {result:?}");
    };
    assert_eq!(kind, sinex_model::FrameRefusal::Configuration);
    assert!(reason.contains("kind or class"), "{reason}");

    let before = placed(&mut f.ctx.read_conn).await;
    assert!(before.1.is_empty());
    let [command, terminal, gap] = before.0.as_slice() else {
        panic!("{before:?}")
    };
    assert_eq!(command.1, "command.reported");
    assert_eq!(command.3["command"], "echo sunny");
    assert_eq!(terminal.1, "terminal.reported");
    assert_eq!(terminal.3["output"], "sunny");
    assert_eq!(gap.1, "capture.gap");
    assert_eq!(gap.3["reason"], "offline");
    let old = live_ids(&mut f.ctx.read_conn).await;
    // Put the refused record in a later writer turn. Even the first
    // permitted reading must keep its ID when the last record would widen access.
    let scope = Scope {
        materials: vec![m.id.0],
        batch_events: Some(1),
        ..Scope::default()
    };
    let refusal = replay_as(&mut f.ctx, scope.clone(), "operator")
        .await
        .unwrap_err()
        .to_string();
    for hint in [
        "editor.reported (1)",
        "--allow-kind editor.reported",
        "--kind command.reported",
    ] {
        assert!(refusal.contains(hint), "{refusal}");
    }
    assert_eq!(live_ids(&mut f.ctx.read_conn).await, old);

    check_restored_grant(&f, &scope, &old, &kinds).await;
    let wildcard = Scope {
        allow_kind: vec!["editor.*".into()],
        ..scope.clone()
    };
    let refusal = replay_as(&mut f.ctx, wildcard, "operator")
        .await
        .unwrap_err();
    assert!(
        refusal.to_string().contains("exact declared event kind"),
        "{refusal}"
    );
    assert_eq!(live_ids(&mut f.ctx.read_conn).await, old);

    let narrowed = Scope {
        event_types: Some(kinds),
        ..scope.clone()
    };
    let report = replay_as(&mut f.ctx, narrowed, "agent:test").await.unwrap();
    assert!(report.refused.is_empty(), "{report:?}");
    assert_eq!(
        (report.archived, report.admitted, report.failures),
        (3, 3, 0)
    );
    assert_eq!(placed(&mut f.ctx.read_conn).await, before);
    let replaced = live_ids(&mut f.ctx.read_conn).await;
    assert!(replaced.iter().all(|id| !old.contains(id)));

    let widened = Scope {
        allow_kind: vec!["editor.reported".into()],
        ..scope
    };
    let refusal = replay_as(&mut f.ctx, widened.clone(), "agent:test")
        .await
        .unwrap_err();
    assert!(refusal.to_string().contains("operator"), "{refusal}");
    assert_eq!(live_ids(&mut f.ctx.read_conn).await, replaced);

    let report = replay_as(&mut f.ctx, widened, "operator").await.unwrap();
    assert!(report.refused.is_empty(), "{report:?}");
    assert_eq!(
        (report.archived, report.admitted, report.failures),
        (3, 4, 0)
    );
    let (readings, failures) = placed(&mut f.ctx.read_conn).await;
    assert!(failures.is_empty());
    assert_eq!(&readings[..3], before.0.as_slice());
    assert_eq!(readings[3].1, "editor.reported");
    assert_eq!(readings[3].3["path"], "editor.txt");
    let receipt = sqlx::query!(
        "SELECT actor, scope FROM core.operations WHERE id = $1 AND kind = 'replay'",
        report.operation.0
    )
    .fetch_one(&mut f.ctx.read_conn)
    .await
    .unwrap();
    assert_eq!(receipt.actor, "operator");
    assert_eq!(receipt.scope["allow_kind"], json!(["editor.reported"]));
}
