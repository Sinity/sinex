use super::*;
use clap::Parser;
use sinex_source_core::drivers::live_stream::SpoolWriter;
use sinex_source_core::{Binding, Settings};
use sinex_sources::sources::telemetry;
use sqlx::{Connection, PgConnection};

#[devkit::test]
async fn drain_resumes_the_saved_binding_and_commits_the_empty_segment(
    db: devkit::pg::TestDatabase,
) {
    let url = db.url(None);
    let root = tempfile::tempdir().unwrap();
    let store = root.path().join("store");
    let spool = crate::telemetry::spool(&store);
    let mut capture =
        SpoolWriter::open(sinex_model::Timestamp::now, &spool, Default::default()).unwrap();
    let append = |capture: &mut SpoolWriter, component: &str| {
        let sample = serde_json::json!({"component":component, "measures":{"count":1}});
        capture
            .append(sinex_model::Timestamp::now(), sample.to_string().as_bytes())
            .unwrap();
        capture.sync().unwrap();
    };
    append(&mut capture, "before");
    let mut binding = Binding::of(&telemetry::SPEC, &spool, Settings::new("synthetic-host"));
    // The daemon must reuse a previously registered name for this input.
    binding.name = "saved-telemetry".into();
    let mut ctx = ReaderContext::open(
        &url,
        &store,
        sinex_model::time_settings::TimeSettings::new("UTC", 4, 0).unwrap(),
    )
    .await
    .unwrap();
    let reader = BindingReader::new(&telemetry::FORMAT, binding.clone()).unwrap();
    binding_reader::once(&mut ctx.read_conn, &ctx.blobs, &ctx.writer, vec![reader])
        .await
        .unwrap();
    ctx.close().await.unwrap();
    append(&mut capture, "pending");

    let command = |name: &str| {
        let cli = crate::Cli::try_parse_from([
            "sinexd",
            "admin",
            "drain-spool",
            "--database",
            &url,
            "--store",
            store.to_str().unwrap(),
            "--host",
            "synthetic-host",
            "--zone",
            "UTC",
            name,
        ])
        .unwrap();
        let crate::Command::Admin {
            command: crate::admin::Admin::DrainSpool(args),
        } = cli.command
        else {
            panic!("expected drain-spool")
        };
        args.run(None, false)
    };
    assert!(command("wrong-binding").await.is_err());
    assert!(command(&binding.name).await.is_err());
    drop(capture);
    assert_eq!(live_stream::segments(&spool).unwrap(), [0]);
    let mut conn = PgConnection::connect(&url).await.unwrap();
    for _ in 0..2 {
        command(&binding.name).await.unwrap();
        let (cursor, _) = sinex_store::positions::load(&mut conn, &binding.name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cursor["segment"], 1);
        assert_eq!(cursor["inner"]["offset"], 0);
        assert_eq!(live_stream::segments(&spool).unwrap(), [1]);
        assert_eq!(
            std::fs::read(spool.join("000000000001.stream"))
                .unwrap()
                .len(),
            0
        );
        let components: Vec<String> = sqlx::query_scalar(
            "SELECT payload->>'component' FROM core.events WHERE source='sinex.telemetry' ORDER BY 1",
        ).fetch_all(&mut conn).await.unwrap();
        assert_eq!(components, ["before", "pending"]);
    }

    let before = sinex_store::positions::load(&mut conn, &binding.name)
        .await
        .unwrap();
    let mut rival = sinex_store::bindings::load(&mut conn, &binding.name)
        .await
        .unwrap()
        .unwrap();
    // The unique index covers recorded keys. An older name predating that
    // column still resolves through its spelling and can collide at discovery.
    let alias = root.path().join("old-telemetry");
    std::os::unix::fs::symlink(&spool, &alias).unwrap();
    rival.binding = "other-telemetry".into();
    rival.input = alias.to_str().unwrap().into();
    rival.key_input = None;
    sinex_store::bindings::save(&mut conn, &rival)
        .await
        .unwrap();
    let error = command(&binding.name).await.unwrap_err();
    assert!(
        error.to_string().contains("several saved bindings match"),
        "{error}"
    );
    assert_eq!(live_stream::segments(&spool).unwrap(), [1]);
    assert_eq!(
        sinex_store::positions::load(&mut conn, &binding.name)
            .await
            .unwrap(),
        before
    );
}
