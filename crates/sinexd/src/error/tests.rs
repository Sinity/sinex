use super::*;

#[test]
fn a_file_error_keeps_its_kind_and_path() {
    let missing = Error::file(
        "/srv/inputs/history.db",
        std::io::Error::from(std::io::ErrorKind::NotFound),
    );
    assert!(missing.to_string().starts_with("/srv/inputs/history.db: "));
    assert_eq!(missing.failure().kind, FailureKind::NotFound);
    let forbidden = Error::from(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
    assert_eq!(forbidden.failure().kind, FailureKind::Refused);
    let full = Error::from(std::io::Error::from(std::io::ErrorKind::StorageFull));
    assert_eq!(full.failure().kind, FailureKind::Io);
}

#[test]
fn a_query_error_is_placed_in_its_text_only_where_the_text_is_known() {
    let text = "events where nosuch = 1";
    let error = sinex_query::QueryError::at(13, "no field `nosuch`");
    let unplaced = Error::from(error.clone()).failure();
    assert_eq!(unplaced.kind, FailureKind::InvalidQuery);
    assert!(unplaced.caret().is_none());
    let placed = Error::from(sinex_store::Error::Query(error))
        .in_query(text)
        .failure();
    assert_eq!(placed.position.map(|span| span.offset), Some(13));
    assert!(placed.caret().unwrap().starts_with(text));
}

#[test]
fn a_note_keeps_the_kind_and_retryability() {
    let error = Error::from(sqlx::Error::PoolTimedOut).with_note("backup hold 7 remains open");
    let failure = error.failure();
    assert_eq!(failure.kind, FailureKind::Timeout);
    assert!(failure.retryable);
    assert!(failure.message.ends_with("; backup hold 7 remains open"));
}

#[test]
fn driver_io_error_keeps_kind() {
    let missing = std::env::temp_dir().join(format!("sinex-missing-{}.zip", uuid::Uuid::now_v7()));
    let Err(error) = sinex_source_core::drivers::export_archive::group::members(
        &missing,
        &sinex_source_core::input::InputAccess::Local,
    ) else {
        panic!("a missing archive has no members");
    };
    assert_eq!(error.io_kind(), Some(std::io::ErrorKind::NotFound));
    let failure = Error::from(error).failure();
    assert_eq!(failure.kind, FailureKind::NotFound);
    assert!(
        failure.message.contains(&missing.display().to_string()),
        "{failure:?}"
    );
}

#[tokio::test]
async fn internal_failure_names_the_product_fault() {
    let semaphore = tokio::sync::Semaphore::new(0);
    semaphore.close();
    let failure = Error::from(semaphore.acquire().await.unwrap_err()).failure();
    assert_eq!(failure.kind, FailureKind::Internal);
    assert_eq!(failure.kind.exit_code(), 4);
    assert!(!failure.retryable);
}

#[tokio::test]
async fn stopped_task_reports_internal() {
    let task = tokio::spawn(std::future::pending::<()>());
    task.abort();
    let failure = Error::from(task.await.unwrap_err()).failure();
    assert_eq!(failure.kind, FailureKind::Internal);
    assert!(!failure.retryable);
}

#[test]
fn wrapped_startup_refusals_keep_their_no_restart_exit_codes() {
    let upgrade = || {
        Error::from(sinex_store::Error::Schema(
            sinex_schema::Error::UpgradeNeeded { found: 1 },
        ))
    };
    assert_eq!(upgrade().exit_code(), SCHEMA_UPGRADE_NEEDED_EXIT);
    assert_eq!(
        upgrade()
            .within("writer")
            .with_note("task stopped")
            .exit_code(),
        SCHEMA_UPGRADE_NEEDED_EXIT
    );
    let ahead = Error::from(sinex_store::Error::SegmentAhead {
        segment: "segment-0".into(),
        length: 2,
        committed: 1,
        reason: "synthetic tail",
    });
    assert_eq!(ahead.within("blob store").exit_code(), SEGMENT_AHEAD_EXIT);
    assert_eq!(
        Error::refused("other refusal").within("writer").exit_code(),
        FailureKind::Refused.exit_code()
    );
}

#[test]
fn corrupt_stored_bytes_are_a_refused_input_and_io_stays_retryable() {
    let corrupt = Error::Blob(hashed_blobs::Error::Corrupt {
        segment: "segment".into(),
        offset: 0,
        len: 1,
        what: "digest mismatch".into(),
    });
    assert!(matches!(
        sinex_derivations::ComputationError::from(corrupt),
        sinex_derivations::ComputationError::Input(_)
    ));
    let io = Error::Blob(hashed_blobs::Error::Io(std::io::Error::other("busy")));
    assert!(matches!(
        sinex_derivations::ComputationError::from(io),
        sinex_derivations::ComputationError::Unavailable(_)
    ));
}

#[test]
fn status_shows_only_the_fixed_stage_of_a_source_read_error() {
    use sinex_source_core::DriverError;
    let read = || DriverError::Read("synthetic private URL and response".into());
    assert_eq!(Error::from(read()).category(), "source read failed");
    let staged = read()
        .at_stage("GitHub issue listing")
        .at_stage("GitHub poll");
    assert_eq!(
        Error::from(staged).category(),
        "GitHub issue listing failed"
    );
}
