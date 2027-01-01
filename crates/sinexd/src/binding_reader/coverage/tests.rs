use super::*;
use sinex_source_core::Settings;

fn binding() -> Binding {
    Binding::of(
        &sinex_sources::sources::zsh::SPEC,
        std::path::Path::new("/synthetic/history"),
        Settings::new("synthetic"),
    )
}

#[devkit::test]
fn source_read_outcomes_distinguish_empty_partial_and_failed_reads() {
    let at = Timestamp::from_unix_secs(10).unwrap();
    let empty = outcome(&binding(), at, &Ok(Totals::default()));
    assert_eq!(empty.state, CoverageState::RecordedUnknownCoverage);
    assert_eq!(empty.completeness, CoverageCompleteness::Unknown);
    assert_eq!(empty.events, 0);
    assert!(empty.reason.unwrap().contains("successfully"));
    let mut totals = Totals::default();
    totals.accounting.failures = 2;
    totals.accounting.readings = 3;
    let partial = outcome(&binding(), at, &Ok(totals));
    assert_eq!(partial.state, CoverageState::Partial);
    assert_eq!(partial.events, 3);
    assert_eq!(partial.failures, 2);
    let failed = outcome(
        &binding(),
        at,
        &Err(crate::Error::internal("input unavailable")),
    );
    assert_eq!(failed.state, CoverageState::Missing);
    assert_eq!(failed.reason.as_deref(), Some("input unavailable"));
}

#[devkit::test]
fn unchanged_scheduled_read_refreshes_before_its_deadline() {
    let binding = binding();
    let at = Timestamp::from_unix_secs(10).unwrap();
    let mut observation = outcome(&binding, at, &Ok(Totals::default()));
    observation.ended_at = at;
    let mut coverage = Coverage::default();
    let key = (binding.name.clone(), binding.settings.host.clone());
    coverage.current.insert(key, Reading::from(&observation));
    let every = Duration::from_secs(3600);

    observation.ended_at = Timestamp::from_unix_secs(1809).unwrap();
    coverage.observe(observation.clone(), Some(every));
    assert!(coverage.pending.is_empty());

    observation.ended_at = Timestamp::from_unix_secs(1810).unwrap();
    coverage.observe(observation.clone(), None);
    assert!(coverage.pending.is_empty());
    coverage.observe(observation, Some(every));
    assert_eq!(coverage.pending.len(), 1);
    assert_eq!(
        coverage.pending[0].completeness,
        CoverageCompleteness::Unknown
    );
    assert_eq!(coverage.pending[0].events, 0);
}

async fn open(
    db: &devkit::pg::TestDatabase,
    root: &std::path::Path,
) -> crate::reader_context::ReaderContext {
    crate::reader_context::ReaderContext::open(
        &db.url(None),
        &root.join("store"),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    )
    .await
    .unwrap()
}

fn zsh_reader(input: &std::path::Path) -> crate::binding_reader::BindingReader {
    let binding = Binding::of(
        &sinex_sources::sources::zsh::SPEC,
        input,
        Settings::new("synthetic"),
    );
    crate::binding_reader::BindingReader::new(&sinex_sources::sources::zsh::FORMAT, binding)
        .unwrap()
}

/// One round of `readers`, returning whether each binding's read failed.
async fn round(
    context: &mut crate::reader_context::ReaderContext,
    readers: &mut [crate::binding_reader::BindingReader],
    rounds: &mut crate::binding_reader::Rounds,
) -> Vec<bool> {
    let (_stop, stop) = tokio::sync::watch::channel(false);
    crate::binding_reader::read(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        &crate::material_access::Sink(context.blobs.clone()),
        readers,
        rounds,
        stop,
        Access::default(),
        crate::stage::ReadMode::ToEnd,
        &mut |_, _| {},
    )
    .await
    .into_iter()
    .map(|(_, result)| result.is_err())
    .collect()
}

async fn count(context: &mut crate::reader_context::ReaderContext, sql: &str) -> i64 {
    sqlx::query_scalar(sql)
        .fetch_one(&mut context.read_conn)
        .await
        .unwrap()
}

const COVERAGE_READINGS: &str =
    "SELECT count(*) FROM core.events WHERE event_type='source.coverage'";
const LIVE_COVERAGE: &str = "SELECT count(*) FROM core.events e WHERE e.event_type='source.coverage' AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)";
const OBSERVATION_MATERIALS: &str = "SELECT count(*) FROM raw.materials m JOIN raw.inputs i ON i.id=m.input_id WHERE i.kind='source-observation'";
const RUNS: &str =
    "SELECT count(*) FROM core.runs WHERE name IN ('terminal.zsh-history','source.observation')";
const OPEN_RUNS: &str = "SELECT count(*) FROM core.runs WHERE name IN ('terminal.zsh-history','source.observation') AND ended_at IS NULL";

#[devkit::test]
async fn coverage_restart_keeps_guarded_state_and_client_masking(db: devkit::pg::TestDatabase) {
    let root = tempfile::tempdir().unwrap();
    let input = root.path().join("history");
    std::fs::write(&input, b"").unwrap();
    let mut context = open(&db, root.path()).await;
    let mut reader = zsh_reader(&input);
    reader.binding.settings.class = Some(Class::Guarded);
    let mut readers = vec![reader];
    let mut rounds = crate::binding_reader::Rounds::default();
    assert_eq!(
        round(&mut context, &mut readers, &mut rounds).await,
        [false]
    );
    rounds.end(&mut context.read_conn).await.unwrap();
    let stored: serde_json::Value =
        sqlx::query_scalar("SELECT payload FROM core.events WHERE event_type='source.coverage'")
            .fetch_one(&mut context.read_conn)
            .await
            .unwrap();
    context.close().await.unwrap();

    for _ in 0..2 {
        let mut context = open(&db, root.path()).await;
        let mut reader = zsh_reader(&input);
        reader.binding.settings.class = Some(Class::Guarded);
        let mut readers = vec![reader];
        let mut rounds = crate::binding_reader::Rounds::resume(&mut context.read_conn, "synthetic")
            .await
            .unwrap();
        assert_eq!(
            round(&mut context, &mut readers, &mut rounds).await,
            [false]
        );
        assert_eq!(count(&mut context, COVERAGE_READINGS).await, 1);
        let visible =
            sinex_store::live::of_types(&mut context.read_conn, &["source.coverage".into()])
                .await
                .unwrap();
        assert_eq!(
            visible[0].payload,
            Some(serde_json::json!({"withheld":"guarded"}))
        );
        let unchanged: serde_json::Value = sqlx::query_scalar(
            "SELECT payload FROM core.events WHERE event_type='source.coverage'",
        )
        .fetch_one(&mut context.read_conn)
        .await
        .unwrap();
        assert_eq!(unchanged, stored);
        rounds.end(&mut context.read_conn).await.unwrap();
        context.close().await.unwrap();
    }
}

#[devkit::test]
async fn coverage_restart_keeps_old_readings_and_resumes_current_state(
    db: devkit::pg::TestDatabase,
) {
    let root = tempfile::tempdir().unwrap();
    let input = root.path().join("history");
    std::fs::write(&input, b"").unwrap();
    let mut context = open(&db, root.path()).await;
    let mut readers = vec![zsh_reader(&input)];
    let mut rounds = crate::binding_reader::Rounds::default();
    assert_eq!(
        round(&mut context, &mut readers, &mut rounds).await,
        [false]
    );
    rounds.end(&mut context.read_conn).await.unwrap();

    // Recreate a reading of an older kind version that the current admission
    // path would never write. Its source field predates observed_source.
    let (old_id, old_payload): (uuid::Uuid, serde_json::Value) = sqlx::query_as(
        "INSERT INTO core.events
           (id,event_type,source,run_id,material_id,record_offset,ts_orig,ts_quality,
            commit_seq,payload,reading_order,record_hash,class,kind_version,validation)
         SELECT uuidv7(),event_type,source,run_id,material_id,record_offset,ts_orig,ts_quality,
           commit_seq,(payload-'observed_source') || jsonb_build_object('source',payload->'observed_source'),
           reading_order,record_hash,class,$1,validation
         FROM core.events WHERE event_type='source.coverage' LIMIT 1 RETURNING id,payload",
    )
    .bind((SourceCoverage::VERSION - 1) as i64)
    .fetch_one(&mut context.read_conn)
    .await
    .unwrap();
    context.close().await.unwrap();

    let mut context = open(&db, root.path()).await;
    let mut readers = vec![zsh_reader(&input)];
    let mut rounds = crate::binding_reader::Rounds::resume(&mut context.read_conn, "synthetic")
        .await
        .unwrap();
    assert_eq!(
        round(&mut context, &mut readers, &mut rounds).await,
        [false]
    );
    assert_eq!(count(&mut context, COVERAGE_READINGS).await, 2);
    let stored: serde_json::Value =
        sqlx::query_scalar("SELECT payload FROM core.events WHERE id=$1")
            .bind(old_id)
            .fetch_one(&mut context.read_conn)
            .await
            .unwrap();
    assert_eq!(stored, old_payload);
    let current: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM core.events e WHERE event_type='source.coverage' AND kind_version=$1
         AND NOT EXISTS(SELECT 1 FROM audit.archived a WHERE a.event_id=e.id)",
    )
    .bind(SourceCoverage::VERSION as i64)
    .fetch_one(&mut context.read_conn)
    .await
    .unwrap();
    assert_eq!(current, 1);
    rounds.end(&mut context.read_conn).await.unwrap();
    context.close().await.unwrap();

    let mut context = open(&db, root.path()).await;
    let mut readers = vec![zsh_reader(&input)];
    let mut rounds = crate::binding_reader::Rounds::resume(&mut context.read_conn, "synthetic")
        .await
        .unwrap();
    assert_eq!(
        round(&mut context, &mut readers, &mut rounds).await,
        [false]
    );
    assert_eq!(count(&mut context, COVERAGE_READINGS).await, 2);
    rounds.end(&mut context.read_conn).await.unwrap();
    context.close().await.unwrap();
}

#[devkit::test]
async fn coverage_restart_reports_a_malformed_current_reading(db: devkit::pg::TestDatabase) {
    let root = tempfile::tempdir().unwrap();
    let input = root.path().join("history");
    std::fs::write(&input, b"").unwrap();
    let mut context = open(&db, root.path()).await;
    let mut readers = vec![zsh_reader(&input)];
    let mut rounds = crate::binding_reader::Rounds::default();
    assert_eq!(
        round(&mut context, &mut readers, &mut rounds).await,
        [false]
    );
    rounds.end(&mut context.read_conn).await.unwrap();
    sqlx::query(
        "INSERT INTO core.events
           (id,event_type,source,run_id,material_id,record_offset,ts_orig,ts_quality,
            commit_seq,payload,reading_order,record_hash,class,kind_version,validation)
         SELECT uuidv7(),event_type,source,run_id,material_id,record_offset,ts_orig,ts_quality,
           commit_seq,payload-'observed_source',reading_order,record_hash,class,kind_version,validation
         FROM core.events WHERE event_type='source.coverage' LIMIT 1",
    )
    .execute(&mut context.read_conn)
    .await
    .unwrap();
    let Err(error) = Coverage::stored(&mut context.read_conn, "synthetic").await else {
        panic!("malformed current coverage must be reported");
    };
    assert!(error.to_string().contains("observed_source"));
    context.close().await.unwrap();
}

#[devkit::test]
async fn coverage_on_change(db: devkit::pg::TestDatabase) {
    let root = tempfile::tempdir().unwrap();
    let input = root.path().join("history");
    std::fs::write(&input, b"").unwrap();
    let mut context = open(&db, root.path()).await;
    let mut readers = vec![zsh_reader(&input)];
    let mut rounds = crate::binding_reader::Rounds::default();
    for _ in 0..100 {
        assert_eq!(
            round(&mut context, &mut readers, &mut rounds).await,
            [false]
        );
    }
    assert_eq!(count(&mut context, COVERAGE_READINGS).await, 1);
    assert_eq!(count(&mut context, OBSERVATION_MATERIALS).await, 1);
    assert_eq!(
        count(&mut context, RUNS).await,
        2,
        "one source run and one coverage run over every round"
    );
    rounds.end(&mut context.read_conn).await.unwrap();
    assert_eq!(count(&mut context, OPEN_RUNS).await, 0);

    // A restarted reader continues from the stored reading.
    let mut rounds = crate::binding_reader::Rounds::resume(&mut context.read_conn, "synthetic")
        .await
        .unwrap();
    let mut readers = vec![zsh_reader(&input)];
    assert_eq!(
        round(&mut context, &mut readers, &mut rounds).await,
        [false]
    );
    assert_eq!(count(&mut context, COVERAGE_READINGS).await, 1);

    // A failure replaces the current reading; the earlier one stays in history.
    std::fs::remove_file(&input).unwrap();
    for _ in 0..3 {
        assert_eq!(round(&mut context, &mut readers, &mut rounds).await, [true]);
    }
    assert_eq!(count(&mut context, COVERAGE_READINGS).await, 2);
    assert_eq!(count(&mut context, LIVE_COVERAGE).await, 1);
    // Coverage of a guarded source is guarded; read it with that grant.
    sinex_store::query::set_grants(&mut context.read_conn, "guarded")
        .await
        .unwrap();
    let live = sinex_store::live::of_types(&mut context.read_conn, &["source.coverage".into()])
        .await
        .unwrap();
    assert_eq!(live[0].payload.as_ref().unwrap()["state"], "missing");
    rounds.end(&mut context.read_conn).await.unwrap();
    context.close().await.unwrap();
}

#[devkit::test]
async fn binding_reads_store_coverage_with_bytes_in_one_run(db: devkit::pg::TestDatabase) {
    let root = tempfile::tempdir().unwrap();
    let input = root.path().join("history");
    std::fs::write(&input, b"").unwrap();
    let mut context = open(&db, root.path()).await;
    let mut readers = vec![zsh_reader(&input)];
    let mut rounds = crate::binding_reader::Rounds::default();
    for failed in [false, false, true] {
        if failed {
            std::fs::remove_file(&input).unwrap();
        }
        assert_eq!(
            round(&mut context, &mut readers, &mut rounds).await,
            [failed]
        );
    }
    rounds.end(&mut context.read_conn).await.unwrap();
    let coverage: Vec<(serde_json::Value, Option<uuid::Uuid>)> = sqlx::query_as(
        "SELECT payload, material_id FROM core.events WHERE event_type='source.coverage' ORDER BY commit_seq"
    ).fetch_all(&mut context.read_conn).await.unwrap();
    assert_eq!(
        coverage.len(),
        2,
        "the unchanged second read writes nothing"
    );
    assert_eq!(coverage[0].0["state"], "recorded_unknown_coverage");
    assert_eq!(coverage[1].0["state"], "missing");
    let mut observed_runs = std::collections::BTreeSet::new();
    for (payload, material) in coverage {
        let blob: String = sqlx::query_scalar("SELECT blob FROM raw.materials WHERE id=$1")
            .bind(material.expect("coverage has stored material"))
            .fetch_one(&mut context.read_conn)
            .await
            .unwrap();
        let bytes = context
            .blobs
            .read(
                &context
                    .blobs
                    .locate(&mut context.read_conn, &blob)
                    .await
                    .unwrap(),
            )
            .unwrap();
        let stored: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(stored, payload);
        assert_eq!(payload["observed_source"], "terminal.zsh-history");
        let observed_run: uuid::Uuid =
            serde_json::from_value(payload["observed_run"].clone()).unwrap();
        observed_runs.insert(observed_run);
        let observed: (String, String, String, String, String) = sqlx::query_as(
            "SELECT m.name,m.kind,m.version,m.build,r.host FROM core.runs r JOIN core.manifests m ON m.id=r.manifest_id WHERE r.id=$1"
        ).bind(observed_run).fetch_one(&mut context.read_conn).await.unwrap();
        assert_eq!(observed.0, "terminal.zsh-history");
        assert_eq!(observed.1, "source");
        assert_eq!(
            observed.2,
            sinex_sources::sources::zsh::SPEC.parser_version.to_string()
        );
        assert!(!observed.3.is_empty(), "the observed run records its build");
        assert_eq!(observed.4, "synthetic");
        let identity: (String, String) = sqlx::query_as("SELECT m.name,m.kind FROM core.events e JOIN core.runs r ON r.id=e.run_id JOIN core.manifests m ON m.id=r.manifest_id WHERE e.material_id=$1")
            .bind(material.unwrap()).fetch_one(&mut context.read_conn).await.unwrap();
        assert_eq!(
            identity,
            (coverage::REQUEST.spec.name.into(), "source".into())
        );
    }
    assert_eq!(
        observed_runs.len(),
        1,
        "every read of a binding belongs to the one source run of its reader"
    );
    context.close().await.unwrap();
}

#[devkit::test]
async fn invalid_saved_binding_settings_do_not_publish_open_coverage(db: devkit::pg::TestDatabase) {
    let root = tempfile::tempdir().unwrap();
    let url = db.url(None);
    let mut context = crate::reader_context::ReaderContext::open(
        &url,
        &root.path().join("store"),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    )
    .await
    .unwrap();
    let binding = binding();
    bindings::save(
        &mut context.read_conn,
        &bindings::Stored {
            binding: binding.name.clone(),
            source: binding.source.clone(),
            input: "synthetic".into(),
            key_input: Some(binding.key_input.display().to_string()),
            part: binding.part.clone(),
            settings: serde_json::json!({"host":"synthetic","class":false}),
        },
    )
    .await
    .unwrap();
    let observation = outcome(&binding, Timestamp::now(), &Ok(Totals::default()));
    let error = record(
        &mut context.read_conn,
        &context.blobs,
        &context.writer,
        Access::default(),
        &mut std::collections::BTreeMap::new(),
        observation,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("invalid settings"));
    let records = sinex_store::live::of_types(&mut context.read_conn, &["source.coverage".into()])
        .await
        .unwrap();
    assert!(
        records.is_empty(),
        "invalid source privacy settings must refuse publication"
    );
    context.close().await.unwrap();
}
