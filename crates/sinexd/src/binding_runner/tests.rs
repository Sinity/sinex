use super::*;
use serde_json::{Value, json};
use std::io::Write as _;

mod remote;

async fn local_backup_bindings(
    conn: &mut PgConnection,
    bindings: Vec<Binding>,
    host: &str,
    root: &std::path::Path,
) -> Result<Vec<Binding>> {
    backup_bindings(conn, bindings, &Default::default(), host, root).await
}

fn config(json: Value) -> Config {
    serde_json::from_value(json).unwrap()
}

/// What a plan pass knows when every binding `config` plans, and every saved
/// one, was recorded by an earlier read.
fn all_positioned(config: &Config, saved: &[SavedBinding]) -> FirstSight {
    FirstSight {
        recorded: plan(config, "h")
            .unwrap()
            .into_iter()
            .map(|(_, binding)| binding.name)
            .chain(saved.iter().map(|binding| binding.name.clone()))
            .collect(),
        ..FirstSight::default()
    }
}

async fn save_binding_with_material(
    conn: &mut PgConnection,
    binding: &Binding,
    parser: &str,
) -> sinex_model::MaterialId {
    sinex_store::bindings::save(
        conn,
        &sinex_store::bindings::Stored {
            binding: binding.name.clone(),
            source: binding.source.clone(),
            input: binding.input.to_str().unwrap().into(),
            key_input: Some(binding.key_input.display().to_string()),
            part: binding.part.clone(),
            settings: serde_json::to_value(&binding.settings).unwrap(),
        },
    )
    .await
    .unwrap();
    let input = uuid::Uuid::now_v7();
    let material = sinex_model::MaterialId(uuid::Uuid::now_v7());
    let hash = format!("blake3:{}", blake3::hash(material.0.as_bytes()).to_hex());
    sqlx::query("INSERT INTO core.blobs(hash,size,status) VALUES($1,0,'present')")
        .bind(&hash)
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("INSERT INTO raw.inputs(id,binding,kind,locator,host) VALUES($1,$2,'file',$3,$4)")
        .bind(input)
        .bind(&binding.name)
        .bind(binding.input.to_str().unwrap())
        .bind(&binding.settings.host)
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("INSERT INTO raw.materials(id,input_id,blob,length,manifest,parser,parser_version) VALUES($1,$2,$3,0,'{}',$4,1)")
        .bind(material.0).bind(input).bind(hash).bind(parser).execute(&mut *conn).await.unwrap();
    sqlx::query(
        "INSERT INTO raw.positions(binding,cursor,carry,committed_seq) VALUES($1,$2,'{}',0)",
    )
    .bind(&binding.name)
    .bind(json!({"material":material,"through":0}))
    .execute(&mut *conn)
    .await
    .unwrap();
    material
}

#[devkit::test]
async fn backup_keeps_configured_spools_after_empty_poll(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    for (spec, options, empty, malformed) in [
        (
            &sources::clipboard::SPEC,
            Value::Null,
            serde_json::to_value(sinex_source_core::drivers::live_stream::Cursor::default())
                .unwrap(),
            json!({"segment":0,"inner":{"offset":1},"part_base":0,"last_material":null}),
        ),
        (
            &sources::media_capture::SPEC,
            json!({"kind":"screen"}),
            serde_json::to_value(sinex_source_core::drivers::media::Cursor::default()).unwrap(),
            json!({"last":null,"material":null,"part_index":1}),
        ),
    ] {
        let binding = Binding::of(
            spec,
            &root.path().join(spec.parser),
            Settings {
                options,
                ..Settings::new("synthetic-host")
            },
        );
        sinex_store::bindings::save(
            &mut conn,
            &sinex_store::bindings::Stored {
                binding: binding.name.clone(),
                source: binding.source.clone(),
                input: binding.input.to_str().unwrap().into(),
                key_input: Some(binding.key_input.display().to_string()),
                part: binding.part.clone(),
                settings: serde_json::to_value(&binding.settings).unwrap(),
            },
        )
        .await
        .unwrap();
        assert!(
            local_backup_bindings(
                &mut conn,
                vec![binding.clone()],
                "synthetic-host",
                root.path()
            )
            .await
            .unwrap()
            .contains(&binding)
        );
        sqlx::query("INSERT INTO raw.positions(binding,cursor,carry,committed_seq) VALUES($1,'null','{}',0)")
            .bind(&binding.name).execute(&mut conn).await.unwrap();
        assert!(
            local_backup_bindings(
                &mut conn,
                vec![binding.clone()],
                "synthetic-host",
                root.path()
            )
            .await
            .unwrap()
            .contains(&binding)
        );
        for (valid, cursor) in [(true, empty), (false, malformed)] {
            sqlx::query("UPDATE raw.positions SET cursor=$2 WHERE binding=$1")
                .bind(&binding.name)
                .bind(&cursor)
                .execute(&mut conn)
                .await
                .unwrap();
            let result = local_backup_bindings(
                &mut conn,
                vec![binding.clone()],
                "synthetic-host",
                root.path(),
            )
            .await;
            if !valid {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("no material that identifies")
                );
            } else {
                assert!(result.unwrap().contains(&binding));
            }
        }
        sqlx::query("DELETE FROM raw.positions WHERE binding=$1")
            .bind(&binding.name)
            .execute(&mut conn)
            .await
            .unwrap();
        sqlx::query("DELETE FROM raw.bindings WHERE binding=$1")
            .bind(&binding.name)
            .execute(&mut conn)
            .await
            .unwrap();
    }
}

#[devkit::test]
async fn backup_keeps_spool_apart_from_same_named_lake_file(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let historical = root.path().join("historical.jsonl");
    std::fs::write(&historical, b"original historical capture\n").unwrap();
    let specs = sources::specs();
    let lake = specs
        .iter()
        .find(|spec| spec.name == "desktop.clipboard" && spec.parser.starts_with("sinnix-lake:"))
        .unwrap();
    let live = &sources::clipboard::SPEC;
    let old = Binding::of(lake, &historical, Settings::new("synthetic-host"));
    save_binding_with_material(&mut conn, &old, lake.parser).await;
    let spool = root.path().join("live-spool");
    std::fs::create_dir(&spool).unwrap();
    let spool_binding = Binding::of(live, &spool, Settings::new("synthetic-host"));
    let material = save_binding_with_material(&mut conn, &spool_binding, live.parser).await;
    sqlx::query("UPDATE raw.positions SET cursor=$2 WHERE binding=$1")
        .bind(&spool_binding.name)
        .bind(json!({"segment":0,"inner":{},"part_base":0,"last_material":material}))
        .execute(&mut conn)
        .await
        .unwrap();
    // Telemetry writes its spool in the daemon and declares no launcher callback.
    let telemetry = Binding::of(
        &sources::telemetry::SPEC,
        &root.path().join("telemetry"),
        Settings::new("synthetic-host"),
    );
    std::fs::create_dir(&telemetry.input).unwrap();
    assert_eq!(
        local_backup_bindings(
            &mut conn,
            vec![telemetry.clone()],
            "synthetic-host",
            root.path()
        )
        .await
        .unwrap(),
        vec![spool_binding.clone(), telemetry.clone()]
    );
    let material = save_binding_with_material(&mut conn, &telemetry, &telemetry.parser).await;
    sqlx::query("UPDATE raw.positions SET cursor=$2 WHERE binding=$1")
        .bind(&telemetry.name)
        .bind(json!({"segment":0,"inner":{},"part_base":0,"last_material":material}))
        .execute(&mut conn)
        .await
        .unwrap();
    let selected = local_backup_bindings(
        &mut conn,
        vec![spool_binding.clone(), telemetry.clone(), old.clone()],
        "synthetic-host",
        root.path(),
    )
    .await
    .unwrap();
    assert_eq!(selected, vec![spool_binding.clone(), telemetry.clone()]);
    assert_eq!(
        std::fs::read(&historical).unwrap(),
        b"original historical capture\n"
    );
    // A stored spool still has to be copied even when its binding is no longer configured.
    assert_eq!(
        local_backup_bindings(&mut conn, vec![], "synthetic-host", root.path())
            .await
            .unwrap(),
        vec![spool_binding, telemetry]
    );
}

/// The saved position of a removed source stays. Its input was never the
/// daemon's to copy, unless it lies in the daemon's own spool root.
#[devkit::test]
async fn backup_passes_over_a_removed_source_outside_the_spool_root(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let input = root.path().join("lake");
    let binding = Binding {
        source: "synthetic.removed".into(),
        ..Binding::of(
            &sources::clipboard::SPEC,
            &input,
            Settings::new("synthetic-host"),
        )
    };
    save_binding_with_material(&mut conn, &binding, &binding.parser).await;
    let spool = root.path().join("spool");
    let selected = local_backup_bindings(&mut conn, vec![], "synthetic-host", &spool).await;
    assert!(selected.unwrap().is_empty());
    let error = local_backup_bindings(&mut conn, vec![], "synthetic-host", &input)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("unknown source"), "{error}");
}

#[devkit::test]
async fn backup_refuses_unresolved_or_contradictory_binding(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let binding = Binding::of(
        &sources::clipboard::SPEC,
        root.path(),
        Settings::new("synthetic-host"),
    );
    let material =
        save_binding_with_material(&mut conn, &binding, "sinnix-lake:desktop.clipboard").await;
    assert!(
        sinex_store::bindings::material_parser(&mut conn, "another-binding", material)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        local_backup_bindings(
            &mut conn,
            vec![binding.clone()],
            "synthetic-host",
            root.path()
        )
        .await
        .unwrap_err()
        .to_string()
        .contains("disagrees")
    );
    sqlx::query("UPDATE raw.positions SET cursor='{}' WHERE binding=$1")
        .bind(&binding.name)
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(
        local_backup_bindings(&mut conn, vec![], "synthetic-host", root.path())
            .await
            .unwrap_err()
            .to_string()
            .contains("no material that identifies")
    );
    assert!(
        local_backup_bindings(
            &mut conn,
            vec![binding.clone()],
            "synthetic-host",
            root.path()
        )
        .await
        .unwrap_err()
        .to_string()
        .contains("no material that identifies")
    );
    sqlx::query("UPDATE raw.positions SET cursor=$2 WHERE binding=$1")
        .bind(&binding.name)
        .bind(json!({"material":uuid::Uuid::now_v7()}))
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(
        local_backup_bindings(&mut conn, vec![], "synthetic-host", root.path())
            .await
            .unwrap_err()
            .to_string()
            .contains("no recorded parser")
    );
}

#[devkit::test]
fn plans_present_inputs_without_source_enables() {
    let dir = tempfile::tempdir().unwrap();
    for name in ["b.zip", "a.zip"] {
        std::fs::write(dir.path().join(name), b"x").unwrap();
    }
    let planned = plan(
        &config(json!({"discovery": {"inputs": {"spotify": [dir.path()]}}})),
        "h",
    )
    .unwrap();
    assert_eq!(planned.len(), 2);
    assert!(
        planned
            .iter()
            .all(|(format, binding)| format.name == "spotify"
                && binding.source == "media.spotify-history"
                && binding.settings.host == "h")
    );
}

#[devkit::test]
fn exclusions_cover_every_binding_without_requiring_a_run() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.zip"), b"x").unwrap();
    let config = config(
        json!({"discovery":{"inputs":{"spotify":[dir.path()]}},"exclude":{"media.spotify-history":{"reason":"fixture exclusion"}}}),
    );
    assert!(plan(&config, "h").unwrap().is_empty());
    let found = discovery::discover(&config.context("h")).unwrap();
    assert!(
        found
            .iter()
            .any(|input| input.source == "media.spotify-history"
                && input.availability == Availability::Excluded
                && input.reason.as_deref() == Some("fixture exclusion"))
    );
}

#[devkit::test]
fn rejects_unknown_names_input_formats_and_removed_source_settings() {
    assert!(
        plan(&config(json!({"sources":{"no.such":{}}})), "h")
            .unwrap_err()
            .to_string()
            .contains("no.such")
    );
    assert!(
        plan(
            &config(json!({"discovery":{"inputs":{"no-such-format":["/x"]}}})),
            "h"
        )
        .unwrap_err()
        .to_string()
        .contains("no-such-format")
    );
    // Where a source reads is found by discovery, never configured per source.
    for removed in [
        json!({"enable":true}),
        json!({"paths":["/x"]}),
        json!({"format":"spotify"}),
    ] {
        assert!(
            serde_json::from_value::<Config>(json!({"sources":{"desktop.clipboard":removed}}))
                .is_err()
        );
    }
}

#[devkit::test]
fn replanning_adds_late_files_once_and_keeps_other_inputs_running() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(
        json!({"discovery":{"inputs":{"spotify":[dir.path()],"atuin":["/missing-sinex-fixture"]}}}),
    );
    let mut bindings = Bindings::default();
    let pass = |bindings: &mut Bindings| {
        bindings.extend(
            &config,
            "h",
            &[],
            &all_positioned(&config, &[]),
            &mut Default::default(),
        )
    };
    assert!(pass(&mut bindings).is_empty());
    assert!(bindings.readers.is_empty());
    std::fs::write(dir.path().join("a.zip"), b"x").unwrap();
    pass(&mut bindings);
    pass(&mut bindings);
    assert_eq!(bindings.readers.len(), 1);
    std::fs::write(dir.path().join("b.zip"), b"x").unwrap();
    pass(&mut bindings);
    assert_eq!(bindings.readers.len(), 2);
    // A file never read before is decided apart, not started by the plan.
    std::fs::write(dir.path().join("c.zip"), b"x").unwrap();
    let unseen = bindings.extend(
        &config,
        "h",
        &[],
        &FirstSight::default(),
        &mut Default::default(),
    );
    assert_eq!(unseen.len(), 1);
    assert_eq!(bindings.readers.len(), 2);
    assert!(
        bindings
            .said
            .values()
            .any(|message| message.contains("missing-sinex-fixture"))
    );
}

#[devkit::test]
fn every_built_in_source_declares_its_version_before_input() {
    let declarations = crate::catalog::source_declarations();
    for spec in sources::specs() {
        let declaration = declarations
            .iter()
            .find(|declaration| {
                declaration.source.name == spec.name
                    && declaration.source.version == spec.parser_version
            })
            .expect("every built-in source has a declaration for its parser version");
        for event_type in spec.event_types {
            assert!(
                declaration
                    .kinds
                    .iter()
                    .any(|kind| kind.kind.name == *event_type),
                "{} v{} omits {event_type}",
                spec.name,
                spec.parser_version
            );
        }
    }
    let configured = config(json!({"derivations":{"metric.hourly":false}}));
    assert_eq!(configured.runs("metric.hourly"), Some(false));
    assert_eq!(configured.runs("command.fusion"), None);
}

#[devkit::test]
async fn rediscovery_reuses_saved_alias_and_cursor_after_restart(db: devkit::pg::TestDatabase) {
    use sqlx::Connection;
    use std::os::unix::fs::symlink;
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let real = root.path().join("history");
    let alias = root.path().join("alias");
    std::fs::write(&real, b"").unwrap();
    symlink(&real, &alias).unwrap();
    let format = sources::format("zsh").unwrap();
    let original = format.plan(&alias, &Settings::new("h")).unwrap().remove(0);
    crate::stage::record(&mut conn, &original).await.unwrap();
    let cursor = json!({"synthetic_offset":17});
    sqlx::query(
        "INSERT INTO raw.positions(binding,cursor,carry,committed_seq) VALUES($1,$2,'null',0)",
    )
    .bind(&original.name)
    .bind(&cursor)
    .execute(&mut conn)
    .await
    .unwrap();
    let config = config(
        json!({"discovery":{"inputs":{"zsh":[real]}},"sources":{"terminal.zsh-history":{"zone":"UTC","class":"guarded"}}}),
    );
    for _ in 0..2 {
        let saved = saved(&mut conn, &db.url(None), "h").await.unwrap();
        let (_, plan) = plan_with_saved(&config, "h", &saved).unwrap();
        let planned = plan.bindings;
        assert_eq!(planned.len(), 1);
        assert_eq!(planned[0].1.name, original.name);
        assert_eq!(planned[0].1.input, alias);
        assert_eq!(
            planned[0].1.settings.class,
            Some(sinex_model::Class::Guarded)
        );
        crate::stage::record(&mut conn, &planned[0].1)
            .await
            .unwrap();
        assert_eq!(
            sinex_store::positions::load(&mut conn, &original.name)
                .await
                .unwrap()
                .unwrap()
                .0,
            cursor
        );
    }
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM raw.bindings")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(count, 1);
}

#[devkit::test]
async fn rediscovery_keeps_location_admissions_and_progress(db: devkit::pg::TestDatabase) {
    use crate::reader_context::ReaderContext;
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let history = root.path().join("history");
    let alias = root.path().join("alias");
    std::fs::write(&history, b": 1700000000:0;echo synthetic\n").unwrap();
    symlink(&history, &alias).unwrap();
    let format = sources::format("zsh").unwrap();
    let original = format.plan(&alias, &Settings::new("h")).unwrap().remove(0);
    let store = root.path().join("store");
    let url = db.url(None);
    let mut context = ReaderContext::open(
        &url,
        &store,
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    )
    .await
    .unwrap();
    binding_reader::once(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        vec![BindingReader::new(format, original.clone()).unwrap()],
    )
    .await
    .unwrap();
    let position = sinex_store::positions::load(&mut context.read_conn, &original.name)
        .await
        .unwrap()
        .unwrap();
    context.close().await.unwrap();
    let configuration = config(json!({"discovery":{"inputs":{"zsh":[history]}}}));
    let mut context = ReaderContext::open(
        &url,
        &store,
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    )
    .await
    .unwrap();
    let mut bindings = Bindings::default();
    plan_pass(&mut context, &url, &mut bindings, &configuration).await;
    assert_eq!(bindings.readers[0].binding.input, alias);

    // Keep the original file configured and move only the saved alias.
    let other = root.path().join("unrelated");
    std::fs::write(&other, b": 1700000001:0;echo unrelated\n").unwrap();
    std::fs::remove_file(&alias).unwrap();
    symlink(&other, &alias).unwrap();
    plan_pass(&mut context, &url, &mut bindings, &configuration).await;
    assert_eq!(bindings.readers.len(), 1);
    let resumed = &bindings.readers[0].binding;
    assert_eq!(resumed.name, original.name);
    assert_eq!(resumed.input, history);
    assert_eq!(resumed.key_input, original.key_input);
    let readers = std::mem::take(&mut bindings.readers);
    binding_reader::once(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        readers,
    )
    .await
    .unwrap();
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM core.events WHERE event_type = 'command.imported'",
    )
    .fetch_one(&mut context.read_conn)
    .await
    .unwrap();
    assert_eq!(count, 1, "rediscovery must not admit the location again");
    assert_eq!(
        sinex_store::positions::load(&mut context.read_conn, &original.name)
            .await
            .unwrap()
            .unwrap(),
        position
    );
    std::fs::OpenOptions::new()
        .append(true)
        .open(&history)
        .unwrap()
        .write_all(b": 1700000002:0;echo after-move\n")
        .unwrap();
    plan_pass(&mut context, &url, &mut bindings, &configuration).await;
    binding_reader::once(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        bindings.readers,
    )
    .await
    .unwrap();
    assert_eq!(
        imported_commands(&mut context.read_conn).await,
        ["echo synthetic", "echo after-move"]
    );
    context.close().await.unwrap();
}

#[devkit::test]
fn unrecorded_alias_change_decides_first_sight_again() {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let alias = root.path().join("alias");
    let history = root.path().join("history");
    let other = root.path().join("other");
    std::fs::write(&history, b"").unwrap();
    std::fs::write(&other, b"").unwrap();
    symlink(&history, &alias).unwrap();
    let configuration = config(json!({"discovery":{"inputs":{"zsh":[alias]}}}));
    let mut bindings = Bindings::default();
    let first = FirstSight::default();
    let mut coverage = Coverage::default();
    let mut unseen = bindings.extend(&configuration, "h", &[], &first, &mut coverage);
    let (format, original) = unseen.pop().unwrap();
    let mut reader = BindingReader::new(format, original.clone()).unwrap();
    reader.start_from(Some(json!({"offset":17})));
    bindings.readers.push(reader);
    std::fs::remove_file(&alias).unwrap();
    symlink(&other, &alias).unwrap();
    let unseen = bindings.extend(&configuration, "h", &[], &first, &mut coverage);
    assert!(bindings.readers.is_empty());
    assert_eq!(unseen.len(), 1);
    assert_eq!(unseen[0].1.name, original.name);
    assert_ne!(unseen[0].1.key_input, original.key_input);
}

#[devkit::test]
async fn failed_replacement_retires_the_live_reader_and_retries_the_saved_name(
    db: devkit::pg::TestDatabase,
) {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let repo = root.path().join("repo");
    let alias = root.path().join("alias");
    std::fs::create_dir(&repo).unwrap();
    symlink(&repo, &alias).unwrap();
    let format = sources::format("github").unwrap();
    let mut settings = Settings::new("h");
    settings.class = Some(sinex_model::Class::Guarded);
    settings.options = json!({"token_file": root.path().join("fixture")});
    let original = format.plan(&alias, &settings).unwrap().remove(0);
    let name = original.name.clone();
    let saved = [SavedBinding::from(original)];
    let first = FirstSight {
        recorded: [name.clone()].into_iter().collect(),
        ..FirstSight::default()
    };
    let mut bindings = Bindings::default();
    let mut coverage = Coverage::default();
    // Construct readers only. No provider request or credential is needed.
    let proposal = |settings: &Settings| {
        let binding = format.plan(&repo, settings).unwrap().remove(0);
        discovery::reconcile([(format, binding)], &saved)
    };
    bindings.install(proposal(&settings), &first, &mut coverage);
    assert_eq!(bindings.readers[0].binding.input, alias);
    std::fs::remove_file(&alias).unwrap();
    // The provider cannot initialise without its token_file option.
    let mut invalid = settings.clone();
    invalid.options = Value::Null;
    bindings.install(proposal(&invalid), &first, &mut coverage);
    assert!(bindings.readers.is_empty());
    let mut context = open_context(&db.url(None), &root.path().join("store")).await;
    flush_coverage(&mut context, &mut coverage).await;
    assert!(coverage.has_reading(&name, "h"));
    let shown: Value = sqlx::query_scalar(
        "SELECT payload FROM core.visible_events WHERE event_type='source.coverage'",
    )
    .fetch_one(&mut context.read_conn)
    .await
    .unwrap();
    assert_eq!(shown, json!({"withheld":"guarded"}));
    coverage.end(&mut context.read_conn).await.unwrap();
    context.close().await.unwrap();
    let mut coverage = Coverage::default();
    let error = bindings.status.lock().unwrap().failures[&name]
        .error
        .clone();
    assert!(!error.contains("token_file"));
    assert!(!error.contains(&repo.display().to_string()));
    bindings.install(proposal(&settings), &first, &mut coverage);
    assert_eq!(bindings.readers.len(), 1);
    assert_eq!(bindings.readers[0].binding.name, name);
    assert_eq!(bindings.readers[0].binding.input, repo);
    assert_eq!(bindings.readers[0].binding.settings.class, settings.class);
    assert!(!bindings.status.lock().unwrap().failures.contains_key(&name));
}

#[devkit::test]
fn conflicting_saved_aliases_leave_other_inputs_reading_and_retry_when_resolved() {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let input = root.path().join("history");
    let alias = root.path().join("alias");
    let independent = root.path().join("other-history");
    for path in [&input, &independent] {
        std::fs::write(path, b"").unwrap();
    }
    symlink(&input, &alias).unwrap();
    let format = sources::format("zsh").unwrap();
    let saved: Vec<_> = [&input, &alias]
        .into_iter()
        .map(|path| {
            format
                .plan(path, &Settings::new("h"))
                .unwrap()
                .remove(0)
                .into()
        })
        .collect();
    let config = config(json!({"discovery":{"inputs":{"zsh":[input, independent]}}}));
    let mut bindings = Bindings::default();
    let first = all_positioned(&config, &saved);
    bindings.extend(&config, "h", &saved, &first, &mut Default::default());
    assert_eq!(bindings.readers.len(), 1);
    assert_eq!(bindings.readers[0].binding.input, independent);
    {
        let status = bindings.status.lock().unwrap();
        for alias in &saved {
            assert!(
                status.failures[&alias.name]
                    .error
                    .contains("discovery conflict")
            );
        }
    }
    // The conflict has no reader to report a later success. The plan must
    // retire the abandoned alias as well as start the retained spelling.
    bindings.extend(&config, "h", &saved[..1], &first, &mut Default::default());
    assert_eq!(bindings.readers.len(), 2);
    assert!(bindings.status.lock().unwrap().failures.is_empty());
    bindings.extend(&config, "h", &saved, &first, &mut Default::default());
    assert_eq!(
        bindings.readers.len(),
        1,
        "a newly conflicting input stops reading"
    );
}

#[devkit::test]
async fn a_replan_retires_only_failures_no_reader_still_owns(db: devkit::pg::TestDatabase) {
    let root = tempfile::tempdir().unwrap();
    let paths = ["retired", "away", "kept"].map(|file| root.path().join(file));
    for path in &paths {
        std::fs::write(path, b"").unwrap();
    }
    let before = config(json!({"discovery":{"inputs":{"zsh":paths}}}));
    let after = config(json!({"discovery":{"inputs":{"zsh":[paths[2]]}}}));
    let first = all_positioned(&before, &[]);
    let mut bindings = Bindings::default();
    let mut coverage = Coverage::default();
    bindings.extend(&before, "h", &[], &first, &mut coverage);
    let [retired, away, kept] = paths.map(|path| {
        let binding = bindings
            .readers
            .iter()
            .find(|r| r.binding.input == path)
            .unwrap()
            .binding
            .clone();
        bindings.unreadable(&binding, Error::internal("read failed"), &mut coverage);
        binding
    });
    let mut context = open_context(&db.url(None), &root.path().join("store")).await;
    flush_coverage(&mut context, &mut coverage).await;
    let prior = bindings.status.lock().unwrap().failures[&kept.name].clone();
    bindings.readers.retain(|reader| reader.binding != away);
    bindings.away.push(away.clone());
    bindings.extend(&after, "h", &[], &first, &mut coverage);
    {
        let status = bindings.status.lock().unwrap();
        assert!(!status.failures.contains_key(&retired.name));
        assert!(status.failures.contains_key(&away.name));
        assert_eq!(status.failures[&kept.name], prior);
    }
    flush_coverage(&mut context, &mut coverage).await;
    assert_eq!(
        remote::outcome(&mut context.read_conn, &retired.name)
            .await
            .unwrap()
            .1
            .as_deref(),
        Some(binding_reader::coverage::NOT_PLANNED)
    );
    for binding in [&away, &kept] {
        assert_eq!(
            remote::outcome(&mut context.read_conn, &binding.name)
                .await
                .unwrap()
                .0,
            "missing"
        );
    }
    bindings.away.clear();
    bindings.extend(&after, "h", &[], &first, &mut coverage);
    {
        let status = bindings.status.lock().unwrap();
        assert!(!status.failures.contains_key(&away.name));
        assert_eq!(status.failures[&kept.name], prior);
    }
    flush_coverage(&mut context, &mut coverage).await;
    assert_eq!(
        remote::outcome(&mut context.read_conn, &away.name)
            .await
            .unwrap()
            .1
            .as_deref(),
        Some(binding_reader::coverage::NOT_PLANNED)
    );
    coverage.end(&mut context.read_conn).await.unwrap();
    context.close().await.unwrap();
}

#[devkit::test]
async fn saved_names_need_no_material_scan_and_a_bad_row_does_not_hide_other_bindings(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::Connection;
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    for (name, settings) in [
        ("valid", json!({"host":"h"})),
        ("invalid", json!({"host":7})),
        ("elsewhere", json!({"host":"peer"})),
    ] {
        sinex_store::bindings::save(
            &mut conn,
            &sinex_store::bindings::Stored {
                binding: name.into(),
                source: "desktop.clipboard".into(),
                input: format!("/synthetic/{name}"),
                key_input: None,
                part: None,
                settings,
            },
        )
        .await
        .unwrap();
    }
    // A binding can be recorded before it produces any materials.
    let bindings = saved(&mut conn, &db.url(None), "h").await.unwrap();
    assert_eq!(bindings.len(), 1);
    assert_eq!(bindings[0].name, "valid");
    // The local clipboard and its archived lane really share a source name.
    // One saved row participates in exactly the proposed parser groups.
    let proposed = sources::specs()
        .into_iter()
        .filter(|spec| spec.name == "desktop.clipboard")
        .map(|spec| {
            let format = sources::format_of_source(spec.name, spec.parser).unwrap();
            let binding = Binding::of(spec, &bindings[0].input, Settings::new("h"));
            (format, binding)
        })
        .collect::<Vec<_>>();
    assert!(proposed.len() >= 2);
    for count in [0, 1, proposed.len()] {
        let planned = discovery::reconcile(proposed[..count].iter().cloned(), &bindings);
        assert!(planned.unavailable.is_empty());
        assert_eq!(planned.bindings.len(), count);
        assert!(planned.bindings.iter().all(|(_, b)| b.name == "valid"));
        let parsers = |rows: &[(&'static InputFormat, Binding)]| {
            rows.iter()
                .map(|(_, b)| b.parser.clone())
                .collect::<BTreeSet<_>>()
        };
        assert_eq!(parsers(&planned.bindings), parsers(&proposed[..count]));
    }
}

#[devkit::test]
async fn saved_bindings_reconnect_after_the_database_connection_is_lost(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::Connection;
    let url = db.url(None);
    let mut conn = PgConnection::connect(&url).await.unwrap();
    sinex_store::bindings::save(
        &mut conn,
        &sinex_store::bindings::Stored {
            binding: "saved-name".into(),
            source: "terminal.zsh-history".into(),
            input: "/synthetic/history".into(),
            key_input: None,
            part: None,
            settings: json!({"host":"h"}),
        },
    )
    .await
    .unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    let mut second_connection = PgConnection::connect(&url).await.unwrap();
    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(pid)
        .fetch_one(&mut second_connection)
        .await
        .unwrap();
    assert!(terminated);
    let bindings = saved(&mut conn, &url, "h").await.unwrap();
    assert_eq!(bindings.len(), 1);
    assert_eq!(bindings[0].name, "saved-name");
    let alive: i32 = sqlx::query_scalar("SELECT 1")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(alive, 1);
}

#[devkit::test]
fn tag_rules_apply_only_after_an_explicit_choice() {
    let c = config(serde_json::json!({
        "tags":[{"tag":"x","event_type":"command.imported"}]}));
    assert!(c.derivation_configuration().tags.is_empty());
}

#[devkit::test]
fn disabling_the_tag_applier_supplies_empty_rules_for_cleanup() {
    let c = config(serde_json::json!({"derivations":{"tag.applier":false},
        "tags":[{"tag":"x","event_type":"command.imported"}]}));
    assert!(c.derivation_configuration().tags.is_empty());
    let c = config(serde_json::json!({"derivations":{"tag.applier":true},
        "tags":[{"tag":"x","event_type":"command.imported"}]}));
    assert_eq!(c.derivation_configuration().tags.len(), 1);
}

#[devkit::test]
fn activity_break_threshold_is_configured_and_zero_is_refused() {
    let c = config(serde_json::json!({"activity":{"break_seconds":600}}));
    assert_eq!(c.derivation_configuration().activity.break_seconds, 600);
    assert!(
        serde_json::from_value::<Config>(serde_json::json!({"activity":{"break_seconds":0}}))
            .is_err()
    );
}

#[devkit::test]
fn project_registry_reaches_the_versioned_derivation() {
    let c = config(serde_json::json!({"project_attribution":{"projects":[{
        "project":"example","common_dirs":["/captured/example/.git"]}]}}));
    let configuration = c.derivation_configuration();
    assert_eq!(
        configuration.project_attribution.projects[0]["project"],
        "example"
    );
}

#[devkit::test]
fn read_failures_keep_their_start_until_a_read_succeeds() {
    let status = SourceStatus::default();
    assert!(note(&status, "b", Some("database is locked")));
    assert!(!note(&status, "b", Some("database is locked")));
    let since = status.lock().unwrap().failures["b"].since.clone();
    assert!(note(
        &status,
        "b",
        Some("attempt to write a readonly database")
    ));
    let failure = status.lock().unwrap().failures["b"].clone();
    assert_eq!(failure.error, "attempt to write a readonly database");
    assert_eq!(failure.since, since);
    note(&status, "b", None);
    assert!(status.lock().unwrap().failures.is_empty());
}

#[devkit::test]
fn read_failure_status_keeps_the_cause_without_quoting_the_source() {
    let status = SourceStatus::default();
    let io = std::io::Error::new(std::io::ErrorKind::PermissionDenied, "synthetic input text");
    outcome(
        &status,
        "b",
        Some(&Error::file("synthetic private path", io)),
    );
    let denied = status.lock().unwrap().failures["b"].clone();
    assert_eq!(denied.error, "permission denied");
    let bad = sinex_source_core::DriverError::Cursor("synthetic input text".into());
    outcome(&status, "b", Some(&Error::from(bad)));
    let cursor = status.lock().unwrap().failures["b"].clone();
    assert_eq!(cursor.error, "invalid saved cursor");
    assert_eq!(cursor.since, denied.since);
}

async fn flush_coverage(
    context: &mut crate::reader_context::ReaderContext,
    coverage: &mut Coverage,
) {
    let mut errors = Vec::new();
    coverage
        .flush(
            &mut context.read_conn,
            &context.blobs,
            &context.writer,
            crate::material_access::Access::default(),
            &mut errors,
        )
        .await;
    let errors: Vec<_> = errors
        .into_iter()
        .filter_map(|(source, result)| result.err().map(|error| format!("{source}: {error}")))
        .collect();
    assert!(errors.is_empty(), "{errors:?}");
}

/// Plan `configuration` once, admit the coverage it observed, and return the
/// live spotify coverage readings as binding and state.
async fn admit(
    context: &mut crate::reader_context::ReaderContext,
    bindings: &mut Bindings,
    coverage: &mut binding_reader::coverage::Coverage,
    configuration: &Config,
) -> Vec<(String, String)> {
    bindings.extend(
        configuration,
        "h",
        &[],
        &all_positioned(configuration, &[]),
        coverage,
    );
    flush_coverage(context, coverage).await;
    sqlx::query_as(
        "SELECT e.payload->>'binding', e.payload->>'state' FROM core.events e
         WHERE e.event_type='source.coverage' AND e.payload->>'observed_source'='media.spotify-history'
           AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)
         ORDER BY 1",
    )
    .fetch_all(&mut context.read_conn)
    .await
    .unwrap()
}

#[devkit::test]
async fn an_input_not_present_yet_is_not_missing_coverage(db: devkit::pg::TestDatabase) {
    let root = tempfile::tempdir().unwrap();
    let absent = root.path().join("never-staged.zip");
    // A path under a regular file cannot be read: the input is unavailable.
    let blocker = root.path().join("blocker");
    std::fs::write(&blocker, b"").unwrap();
    let blocked = blocker.join("export.zip");
    let configuration =
        config(json!({"discovery":{"inputs":{"spotify":[absent.clone(), blocked.clone()]}}}));
    let mut context = crate::reader_context::ReaderContext::open(
        &db.url(None),
        &root.path().join("store"),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    )
    .await
    .unwrap();
    let mut coverage = binding_reader::coverage::Coverage::default();
    let mut bindings = Bindings::default();
    let key = |path: &std::path::Path| {
        format!(
            "input media.spotify-history spotify read {}",
            path.display()
        )
    };
    let live = admit(&mut context, &mut bindings, &mut coverage, &configuration).await;
    assert_eq!(live, [(key(&blocked), "missing".to_owned())]);
    let status = bindings.status.clone();
    let availability = || {
        status
            .lock()
            .unwrap()
            .discovery
            .as_ref()
            .unwrap()
            .iter()
            .find(|input| input.input.as_ref() == Some(&blocked))
            .unwrap()
            .availability
    };
    assert!(
        matches!(availability(), Availability::Unavailable(cause) if cause != Cause::NotPresent)
    );
    // Planned again a minute later, nothing changed and nothing is written.
    admit(&mut context, &mut bindings, &mut coverage, &configuration).await;
    let readings: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM core.events WHERE event_type='source.coverage' AND payload->>'observed_source'='media.spotify-history'",
    )
    .fetch_one(&mut context.read_conn)
    .await
    .unwrap();
    assert_eq!(readings, 1);
    // Once the path can be looked at, the input is waiting, no longer missing.
    std::fs::remove_file(&blocker).unwrap();
    std::fs::create_dir(&blocker).unwrap();
    let live = admit(&mut context, &mut bindings, &mut coverage, &configuration).await;
    assert_eq!(
        live,
        [(key(&blocked), "recorded_unknown_coverage".to_owned())]
    );
    assert!(matches!(
        availability(),
        Availability::Unavailable(Cause::NotPresent)
    ));
    coverage.end(&mut context.read_conn).await.unwrap();
    context.close().await.unwrap();
}

#[devkit::test]
async fn a_moved_input_no_longer_keeps_its_source_stalled_after_a_restart(
    db: devkit::pg::TestDatabase,
) {
    let root = tempfile::tempdir().unwrap();
    // A path under a regular file cannot be read: the input is unavailable.
    let blocker = root.path().join("blocker");
    std::fs::write(&blocker, b"").unwrap();
    let moved = blocker.join("moved.zip");
    let failing = blocker.join("failing.zip");
    let mut context = crate::reader_context::ReaderContext::open(
        &db.url(None),
        &root.path().join("store"),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    )
    .await
    .unwrap();
    let key = |path: &std::path::Path| {
        format!(
            "input media.spotify-history spotify read {}",
            path.display()
        )
    };
    let before =
        config(json!({"discovery":{"inputs":{"spotify":[moved.clone(), failing.clone()]}}}));
    let mut coverage = binding_reader::coverage::Coverage::default();
    let live = admit(
        &mut context,
        &mut Bindings::default(),
        &mut coverage,
        &before,
    )
    .await;
    assert_eq!(
        live,
        [
            (key(&failing), "missing".to_owned()),
            (key(&moved), "missing".to_owned())
        ]
    );
    coverage.end(&mut context.read_conn).await.unwrap();

    // The daemon restarts with the input moved to a readable place; the
    // other configured input still fails.
    let replacement = root.path().join("replacement");
    std::fs::create_dir(&replacement).unwrap();
    let after =
        config(json!({"discovery":{"inputs":{"spotify":[replacement.clone(), failing.clone()]}}}));
    let mut coverage = binding_reader::coverage::Coverage::stored(&mut context.read_conn, "h")
        .await
        .unwrap();
    let live = admit(
        &mut context,
        &mut Bindings::default(),
        &mut coverage,
        &after,
    )
    .await;
    assert_eq!(
        live,
        [
            (key(&failing), "missing".to_owned()),
            (key(&moved), "recorded_unknown_coverage".to_owned())
        ]
    );
    let (retired, history): (String, i64) = sqlx::query_as(
        "SELECT (array_agg(payload->>'reason' ORDER BY commit_seq DESC))[1], count(*)
         FROM core.events WHERE event_type='source.coverage' AND payload->>'binding'=$1",
    )
    .bind(key(&moved))
    .fetch_one(&mut context.read_conn)
    .await
    .unwrap();
    assert_eq!(retired, binding_reader::coverage::NOT_PLANNED);
    // The earlier missing reading is kept as history, not erased.
    assert_eq!(history, 2);
    coverage.end(&mut context.read_conn).await.unwrap();
    context.close().await.unwrap();
}

#[devkit::test]
fn a_configuration_names_every_built_derivation() {
    use crate::derivation_runner::Catalog;
    let names = Catalog::declared(&Default::default())
        .unwrap()
        .built_names();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sources.json");
    std::fs::write(&path, b"{}").unwrap();
    let Err(error) = Catalog::load(Some(&path), Catalog::new) else {
        panic!("an incomplete switch list should be refused")
    };
    let error = error.to_string();
    for name in &names {
        assert!(error.contains(name), "missing {name}: {error}");
    }
    let derivations: BTreeMap<_, _> = names.iter().cloned().map(|name| (name, false)).collect();
    std::fs::write(
        &path,
        serde_json::to_vec(&json!({"derivations":derivations})).unwrap(),
    )
    .unwrap();
    let (mut config, catalog) = Catalog::load(Some(&path), Catalog::declared).unwrap();
    for name in names {
        assert_eq!(config.runs(&name), Some(false));
    }
    config.derivations.insert("unknown.name".into(), false);
    let error = config
        .validate_derivations(&catalog.built_names())
        .unwrap_err();
    assert!(error.to_string().contains("unknown.name"), "{error}");
}

/// One plan pass as the runner makes it: saved bindings and what decides a
/// first sight, then the plan, then the first sights.
async fn plan_pass(
    context: &mut crate::reader_context::ReaderContext,
    url: &str,
    bindings: &mut Bindings,
    configuration: &Config,
) {
    let saved = saved(&mut context.read_conn, url, "h").await.unwrap();
    let first = FirstSight::load(&mut context.read_conn, "h").await.unwrap();
    let mut coverage = Coverage::default();
    let unseen = bindings.extend(configuration, "h", &saved, &first, &mut coverage);
    bindings
        .first_seen(&mut context.read_conn, &first, unseen, &mut coverage)
        .await;
}

async fn open_context(url: &str, store: &std::path::Path) -> crate::reader_context::ReaderContext {
    crate::reader_context::ReaderContext::open(
        url,
        store,
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    )
    .await
    .unwrap()
}

/// The commands admitted from shell history, in reading order.
async fn imported_commands(conn: &mut PgConnection) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT payload->>'command' FROM core.events WHERE event_type = 'command.imported'
         ORDER BY reading_order",
    )
    .fetch_all(conn)
    .await
    .unwrap()
}

/// The bytes stored as materials of the bindings of `source`.
async fn material_bytes(conn: &mut PgConnection, source: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT coalesce(sum(m.length), 0)::bigint FROM raw.materials m
         JOIN raw.inputs i ON i.id = m.input_id JOIN raw.bindings b ON b.binding = i.binding
         WHERE b.source = $1",
    )
    .bind(source)
    .fetch_one(conn)
    .await
    .unwrap()
}

#[devkit::test]
async fn a_found_history_waits_while_records_written_after_discovery_are_read_once(
    db: devkit::pg::TestDatabase,
) {
    let root = tempfile::tempdir().unwrap();
    let history = root.path().join("history");
    let existing = ": 1700000000:0;echo synthetic-old-1\n: 1700000001:0;echo synthetic-old-2\n";
    std::fs::write(&history, existing).unwrap();
    let configuration = config(json!({"discovery":{"inputs":{"zsh":[history]}}}));
    let url = db.url(None);
    let store = root.path().join("store");
    let mut context = open_context(&url, &store).await;
    let mut bindings = Bindings::default();
    // Two plan passes before anything is read decide the input once.
    plan_pass(&mut context, &url, &mut bindings, &configuration).await;
    plan_pass(&mut context, &url, &mut bindings, &configuration).await;
    assert_eq!(bindings.readers.len(), 1);
    let waiting = sinex_store::waiting_histories::all(&mut context.read_conn)
        .await
        .unwrap();
    assert_eq!(waiting.len(), 1);
    assert_eq!(waiting[0].binding, bindings.readers[0].binding.name);
    assert_eq!(waiting[0].existing_bytes, existing.len() as i64);
    assert_eq!(waiting[0].reason, None);
    let boundary: sinex_source_core::drivers::append_file::Cursor =
        serde_json::from_value(waiting[0].follow_from.clone().unwrap()).unwrap();
    assert_eq!(boundary.offset, existing.len() as u64);
    binding_reader::once(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        std::mem::take(&mut bindings.readers),
    )
    .await
    .unwrap();
    assert!(imported_commands(&mut context.read_conn).await.is_empty());
    assert_eq!(
        material_bytes(&mut context.read_conn, "terminal.zsh-history").await,
        0
    );

    // A record written after discovery is read, across a restart and more
    // plan passes; the existing ones still wait.
    std::fs::OpenOptions::new()
        .append(true)
        .open(&history)
        .unwrap()
        .write_all(b": 1700000002:0;echo synthetic-new\n")
        .unwrap();
    context.close().await.unwrap();
    for _ in 0..2 {
        let mut context = open_context(&url, &store).await;
        let mut bindings = Bindings::default();
        plan_pass(&mut context, &url, &mut bindings, &configuration).await;
        plan_pass(&mut context, &url, &mut bindings, &configuration).await;
        assert_eq!(bindings.readers.len(), 1);
        binding_reader::once(
            &mut context.read_conn,
            &context.blobs,
            &context.writer,
            std::mem::take(&mut bindings.readers),
        )
        .await
        .unwrap();
        assert_eq!(
            imported_commands(&mut context.read_conn).await,
            ["echo synthetic-new"]
        );
        assert_eq!(
            sinex_store::waiting_histories::all(&mut context.read_conn)
                .await
                .unwrap(),
            waiting
        );
        context.close().await.unwrap();
    }
}

#[devkit::test]
async fn a_found_history_without_a_boundary_reads_nothing_and_a_later_file_is_new_activity(
    db: devkit::pg::TestDatabase,
) {
    let root = tempfile::tempdir().unwrap();
    let exports = root.path().join("exports");
    std::fs::create_dir(&exports).unwrap();
    let existing = exports.join("existing.zip");
    std::fs::write(&existing, b"synthetic export bytes").unwrap();
    let configuration = config(json!({"discovery":{"inputs":{"spotify":[exports]}}}));
    let url = db.url(None);
    let store = root.path().join("store");
    for _ in 0..2 {
        // Two plan passes, then a restart.
        let mut context = open_context(&url, &store).await;
        let mut bindings = Bindings::default();
        plan_pass(&mut context, &url, &mut bindings, &configuration).await;
        plan_pass(&mut context, &url, &mut bindings, &configuration).await;
        assert!(bindings.readers.is_empty());
        let waiting = sinex_store::waiting_histories::all(&mut context.read_conn)
            .await
            .unwrap();
        assert_eq!(waiting.len(), 1);
        assert_eq!(waiting[0].input, existing.display().to_string());
        assert_eq!(waiting[0].existing_bytes, 22);
        assert_eq!(waiting[0].follow_from, None);
        assert!(
            waiting[0]
                .reason
                .as_deref()
                .unwrap()
                .contains("export-archive input has no reliable boundary"),
            "{:?}",
            waiting[0].reason
        );
        assert_eq!(
            material_bytes(&mut context.read_conn, "media.spotify-history").await,
            0
        );
        context.close().await.unwrap();
    }
    // A file created after Sinex began following the source is new activity.
    let later = exports.join("later.zip");
    std::fs::write(&later, b"synthetic later export").unwrap();
    let mut context = open_context(&url, &store).await;
    let mut bindings = Bindings::default();
    plan_pass(&mut context, &url, &mut bindings, &configuration).await;
    let reading: Vec<_> = bindings
        .readers
        .iter()
        .map(|reader| reader.binding.input.clone())
        .collect();
    assert_eq!(reading, [later]);
    assert_eq!(
        sinex_store::waiting_histories::all(&mut context.read_conn)
            .await
            .unwrap()
            .len(),
        1
    );
    context.close().await.unwrap();
}

#[devkit::test]
async fn accepting_one_whole_history_reads_existing_and_later_visits_once(
    db: devkit::pg::TestDatabase,
) {
    let root = tempfile::tempdir().unwrap();
    let profile = root.path().canonicalize().unwrap().join("Default");
    std::fs::create_dir(&profile).unwrap();
    let history = profile.join("History");
    let browser = rusqlite::Connection::open(&history).unwrap();
    browser
        .execute_batch(
            "PRAGMA locking_mode=EXCLUSIVE; PRAGMA journal_mode=PERSIST;
             CREATE TABLE urls (id INTEGER PRIMARY KEY, url TEXT, title TEXT);
             CREATE TABLE visits (id INTEGER PRIMARY KEY, url INTEGER, visit_time INTEGER,
                 from_visit INTEGER, transition INTEGER, visit_duration INTEGER);
             INSERT INTO urls VALUES (1,'https://example.org','Page');
             INSERT INTO visits VALUES (1,1,13370000000000000,0,1,0);",
        )
        .unwrap();
    let configuration = config(json!({"discovery":{"inputs":{"chromium":[history]}}}));
    let url = db.url(None);
    let store = root.path().join("store");
    let mut context = open_context(&url, &store).await;
    let mut bindings = Bindings::default();
    plan_pass(&mut context, &url, &mut bindings, &configuration).await;
    assert!(bindings.readers.is_empty());
    let waiting = sinex_store::waiting_histories::all(&mut context.read_conn)
        .await
        .unwrap();
    assert_eq!(waiting.len(), 2);
    let visits = waiting
        .iter()
        .find(|w| w.source == "browser.chromium-visits")
        .unwrap();
    let accept = || {
        crate::admin::run(
            crate::admin::Admin::AcceptWholeHistory {
                dry_run: false,
                database: url.clone(),
                binding: visits.binding.clone(),
            },
            None,
            root.path().join("library"),
            false,
        )
    };
    assert!(accept().await.is_err());
    context.close().await.unwrap();
    accept().await.unwrap();
    assert!(accept().await.is_err());
    for expected in [1_i64, 2, 2] {
        let mut context = open_context(&url, &store).await;
        let mut bindings = Bindings::default();
        plan_pass(&mut context, &url, &mut bindings, &configuration).await;
        assert_eq!(bindings.readers.len(), 1);
        assert_eq!(bindings.readers[0].binding.name, visits.binding);
        binding_reader::once(
            &mut context.read_conn,
            &context.blobs,
            &context.writer,
            bindings.readers,
        )
        .await
        .unwrap();
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM core.events WHERE event_type = 'browser.visit'",
        )
        .fetch_one(&mut context.read_conn)
        .await
        .unwrap();
        assert_eq!(count, expected);
        context.close().await.unwrap();
        if expected == 1 {
            browser
                .execute_batch("INSERT INTO visits VALUES (2,1,13370000001000000,1,1,0)")
                .unwrap();
        }
    }
}

#[devkit::test]
async fn first_sight_persists_the_table_and_mailbox_positions_across_rediscovery(
    db: devkit::pg::TestDatabase,
) {
    use std::io::{BufRead, BufReader};
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("samples.sqlite");
    let table = rusqlite::Connection::open(&path).unwrap();
    table.execute_batch("CREATE TABLE metric_sample(id INTEGER PRIMARY KEY); INSERT INTO metric_sample VALUES(21)").unwrap();
    let mail = root.path().join("account.json");
    let password = root.path().join("password");
    std::fs::write(&password, "synthetic").unwrap();
    let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    std::fs::write(&mail,json!({"host":"127.0.0.1","username":"fixture","password_file":password,"tls":false,"port":server.local_addr().unwrap().port()}).to_string()).unwrap();
    let configuration =
        config(json!({"discovery":{"inputs":{"machine-telemetry":[path],"imap":[mail]}}}));
    let url = db.url(None);
    let mut context = open_context(&url, &root.path().join("store")).await;
    let mut bindings = Bindings::default();
    let mut first = FirstSight::default();
    first.followed_since.insert(
        "communication.imap".into(),
        sinex_model::Timestamp::from_unix_ns(0).unwrap(),
    );
    let mut coverage = Coverage::default();
    let unseen = bindings.extend(&configuration, "h", &[], &first, &mut coverage);
    bindings
        .first_seen(&mut context.read_conn, &first, unseen, &mut coverage)
        .await;
    let remote = bindings.readers.iter_mut().find(|r| r.remote()).unwrap();
    assert!(remote.pending_provider.is_some());
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = server.accept().unwrap();
        let mut lines = BufReader::new(stream.try_clone().unwrap()).lines();
        write!(stream, "* OK ready\r\n").unwrap();
        for command in ["LOGIN", "SELECT", "LOGOUT"] {
            let line = lines.next().unwrap().unwrap();
            let (tag, request) = line.split_once(' ').unwrap();
            assert!(request.starts_with(command));
            if command == "SELECT" {
                write!(
                    stream,
                    "* 3 EXISTS\r\n* OK [UIDNEXT 81] ok\r\n* OK [UIDVALIDITY 72] ok\r\n"
                )
                .unwrap();
            }
            write!(stream, "{tag} OK finished\r\n").unwrap();
        }
    });
    super::remote::start_provider(&mut context.read_conn, remote)
        .await
        .unwrap();
    handle.join().unwrap();
    table
        .execute_batch("INSERT INTO metric_sample VALUES(22)")
        .unwrap();
    let mut restarted = Bindings::default();
    plan_pass(&mut context, &url, &mut restarted, &configuration).await;
    let waiting = sinex_store::waiting_histories::all(&mut context.read_conn)
        .await
        .unwrap();
    assert_eq!(waiting.len(), 2);
    for reader in &restarted.readers {
        let start = reader.start().unwrap();
        assert_eq!(
            Some(start),
            waiting
                .iter()
                .find(|w| w.binding == reader.binding.name)
                .unwrap()
                .follow_from
                .as_ref()
        );
        if reader.remote() {
            assert!(reader.pending_provider.is_none());
            assert_eq!(start["uid_next"], 81);
            assert_eq!(start["uid_validity"], 72);
        } else {
            assert_eq!(start["max_rowid"], 21);
            assert!(start["database_generation"].is_string());
        }
    }
    assert_eq!(restarted.readers.len(), 2);
}

/// A historical correction names the original readings, never a profile,
/// time interval or material. Compare the two admitted histories, since the
/// live SQLite file can change after the acceptance preview.
async fn archive_and_restore_only_the_exact_copy(
    context: &mut crate::reader_context::ReaderContext,
    copy: &str,
    accepted: &str,
) {
    use crate::lifecycle::{Answer, run};
    use sinex_model::lifecycle::{Act, Scope};

    // Keep the IDs and citations of every surviving visit, including the
    // earlier visit which only exists in the copy.
    async fn visits(conn: &mut sqlx::PgConnection) -> Vec<(uuid::Uuid, uuid::Uuid, i64, String)> {
        sqlx::query_as(
            "SELECT e.id,e.material_id,e.record_offset,m.blob
             FROM core.live_equivalence l JOIN core.events e ON e.id=l.event_id
             JOIN raw.materials m ON m.id=e.material_id
             WHERE l.event_type='browser.visit' ORDER BY e.id",
        )
        .fetch_all(conn)
        .await
        .unwrap()
    }
    let conn = &mut context.read_conn;
    sinex_store::query::set_grants(conn, "guarded")
        .await
        .unwrap();
    let before = visits(conn).await;
    let matches: Vec<(uuid::Uuid, i64)> = sqlx::query_as(
        "WITH visits AS (
            SELECT e.id,i.binding,e.ts_orig,e.payload->'visit_id' AS native,e.payload->>'url' AS url
            FROM core.live_equivalence l JOIN core.events e ON e.id=l.event_id
            JOIN raw.materials m ON m.id=e.material_id JOIN raw.inputs i ON i.id=m.input_id
            WHERE l.event_type='browser.visit' AND e.record_state='present'
              AND core.class_visible(e.class) AND i.binding IN ($1,$2)
         )
         SELECT c.id,c.native::bigint FROM visits c
         WHERE c.binding=$1 AND c.url<>'' AND EXISTS (
             SELECT FROM visits v WHERE v.binding=$2 AND v.native=c.native
               AND v.ts_orig=c.ts_orig AND v.url=c.url
         )",
    )
    .bind(copy)
    .bind(accepted)
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    let [(id, 1)] = matches.as_slice() else {
        panic!("unexpected overlap {matches:?}")
    };
    let scope = Scope::Events {
        events: vec![sinex_model::EventId(*id)],
        query: None,
    };
    let Answer::Done(plan) = run(
        conn,
        &context.writer,
        Act::Archive,
        "operator",
        scope.clone(),
        true,
    )
    .await
    .unwrap() else {
        panic!("preview refused")
    };
    assert_eq!(plan["cascade"]["archived"]["browser.visit"], 1);
    assert_eq!(visits(conn).await, before);
    let Answer::Done(done) = run(
        conn,
        &context.writer,
        Act::Archive,
        "operator",
        scope,
        false,
    )
    .await
    .unwrap() else {
        panic!("archive refused")
    };
    assert_eq!(done["cascade"], plan["cascade"]);
    assert_eq!(
        visits(conn).await,
        before
            .iter()
            .filter(|v| v.0 != *id)
            .cloned()
            .collect::<Vec<_>>()
    );

    let operation = serde_json::from_value(done["operation"].clone()).unwrap();
    let restored = run(
        conn,
        &context.writer,
        Act::Restore,
        "operator",
        Scope::Operation { operation },
        false,
    )
    .await
    .unwrap();
    assert!(matches!(restored, Answer::Done(_)), "{restored:?}");
    assert_eq!(visits(conn).await, before);
}

#[devkit::test]
async fn whole_history_plan_counts_exact_prior_visits_and_acceptance_keeps_both(
    db: devkit::pg::TestDatabase,
) {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().canonicalize().unwrap();
    let history = dir.join("Chrome/Default/History");
    let copy = dir.join("Copy/Other/History");
    for path in [&history, &copy] {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    }
    rusqlite::Connection::open(&history)
        .unwrap()
        .execute_batch(
            "CREATE TABLE urls (id INTEGER PRIMARY KEY, url TEXT, title TEXT, visit_count INTEGER,
            typed_count INTEGER, last_visit_time INTEGER, hidden INTEGER);
         CREATE TABLE visits (id INTEGER PRIMARY KEY, url INTEGER, visit_time INTEGER,
            from_visit INTEGER, transition INTEGER, visit_duration INTEGER);
         INSERT INTO urls VALUES (1,'https://example.org','Page',4,0,13370000000000000,0),
            (2,'https://example.net','Different',1,0,13370000000000000,0);
         INSERT INTO visits VALUES (1,1,13370000000000000,0,1,0),
            (2,1,13370000000000001,0,1,0),(3,1,13370000000000002,0,1,0),
            (4,1,13370000000000003,0,1,0),(5,99,13370000000000004,0,1,0);",
        )
        .unwrap();
    std::fs::copy(&history, &copy).unwrap();
    rusqlite::Connection::open(&copy)
        .unwrap()
        .execute_batch(
            "UPDATE urls SET title='Earlier';
         UPDATE visits SET visit_time=visit_time+1 WHERE id=2;
         UPDATE visits SET url=2 WHERE id=3;
         UPDATE visits SET id=6 WHERE id=4;
         INSERT INTO visits VALUES (7,1,13360000000000000,0,1,0);",
        )
        .unwrap();
    let url = db.url(None);
    let store = dir.join("store");
    let outcome = crate::stage::tests::local(
        &url,
        &store,
        crate::stage::Request {
            items: vec![sinex_sources::stage::Item {
                path: copy,
                parser: Some("chromium".into()),
            }],
            account: None,
            export_date: None,
            host: "example-host".into(),
            zone: Some("Europe/Warsaw".into()),
            batch_events: None,
        },
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    )
    .await
    .unwrap();
    assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
    let configuration = config(json!({"discovery":{"inputs":{"chromium":[history]}}}));
    let mut context = open_context(&url, &store).await;
    plan_pass(&mut context, &url, &mut Bindings::default(), &configuration).await;
    let waiting = sinex_store::waiting_histories::all(&mut context.read_conn)
        .await
        .unwrap();
    let binding = &waiting
        .iter()
        .find(|w| w.source == "browser.chromium-visits")
        .unwrap()
        .binding;
    let prior: String = sqlx::query_scalar(
        "SELECT binding FROM raw.bindings WHERE source='browser.chromium-visits' AND binding<>$1",
    )
    .bind(binding)
    .fetch_one(&mut context.read_conn)
    .await
    .unwrap();
    let plan = crate::admin::history_plan(&url, binding).await.unwrap();
    assert_eq!(plan["visits"], 5);
    assert_eq!(
        plan["visible_matches_by_binding"],
        json!({(prior.clone()): 1})
    );
    assert!(!plan.to_string().contains("example.org"));
    std::fs::rename(&history, dir.join("away")).unwrap();
    assert!(crate::admin::history_plan(&url, binding).await.is_err());
    std::fs::rename(dir.join("away"), &history).unwrap();
    assert_eq!(
        sinex_store::waiting_histories::all(&mut context.read_conn)
            .await
            .unwrap(),
        waiting
    );
    context.close().await.unwrap();
    crate::admin::run(
        crate::admin::Admin::AcceptWholeHistory {
            dry_run: false,
            database: url.clone(),
            binding: binding.clone(),
        },
        None,
        dir.join("library"),
        false,
    )
    .await
    .unwrap();
    assert!(crate::admin::history_plan(&url, binding).await.is_err());
    let mut context = open_context(&url, &store).await;
    let mut bindings = Bindings::default();
    plan_pass(&mut context, &url, &mut bindings, &configuration).await;
    binding_reader::once(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        bindings.readers,
    )
    .await
    .unwrap();
    let profiles: Vec<(String, i64)> = sqlx::query_as(
        "SELECT e.payload->>'profile',count(*) FROM core.live_equivalence l
         JOIN core.events e ON e.id=l.event_id WHERE l.event_type='browser.visit'
         GROUP BY 1 ORDER BY 1",
    )
    .fetch_all(&mut context.read_conn)
    .await
    .unwrap();
    assert_eq!(
        profiles,
        [("Chrome/Default".into(), 5), ("Copy/Other".into(), 6)]
    );
    archive_and_restore_only_the_exact_copy(&mut context, &prior, binding).await;
    let (cursor, _) = sinex_store::positions::load(&mut context.read_conn, binding)
        .await
        .unwrap()
        .unwrap();
    context.close().await.unwrap();

    // Reaching the same file through a different parent preserves its saved
    // profile and generation. A different file, even a byte copy, starts a new one.
    std::os::unix::fs::symlink(&dir, dir.join("alias")).unwrap();
    let alias = dir.join("alias/Chrome/Default/History");
    let through_alias = config(json!({"discovery":{"inputs":{"chromium":[alias]}}}));
    for replace in [false, true] {
        if replace {
            std::fs::copy(&history, dir.join("replacement")).unwrap();
            std::fs::rename(dir.join("replacement"), &history).unwrap();
        }
        let mut context = open_context(&url, &store).await;
        let mut bindings = Bindings::default();
        plan_pass(&mut context, &url, &mut bindings, &through_alias).await;
        assert_eq!(bindings.readers.len(), 1);
        assert_eq!(&bindings.readers[0].binding.name, binding);
        binding_reader::once(
            &mut context.read_conn,
            &context.blobs,
            &context.writer,
            bindings.readers,
        )
        .await
        .unwrap();
        let (next, _) = sinex_store::positions::load(&mut context.read_conn, binding)
            .await
            .unwrap()
            .unwrap();
        assert!(next["database_generation"].is_string());
        assert_eq!(
            next["database_generation"] != cursor["database_generation"],
            replace
        );
        assert_eq!(next["material"] != cursor["material"], replace);
        let counts: (i64, i64) = sqlx::query_as(
            "SELECT count(*), count(DISTINCT e.payload->>'database_generation')
             FROM core.live_equivalence l JOIN core.events e ON e.id=l.event_id
             WHERE l.event_type='browser.visit' AND e.payload->>'profile'='Chrome/Default'",
        )
        .fetch_one(&mut context.read_conn)
        .await
        .unwrap();
        assert_eq!(counts, if replace { (10, 2) } else { (5, 1) });
        context.close().await.unwrap();
    }
}
