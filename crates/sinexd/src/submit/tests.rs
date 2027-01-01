use super::*;
use crate::Result;
use crate::writer::WriteError;
use sinex_model::Timestamp;
use sinex_model::event_types::forecast::{ForecastRecord, Issued};
use sinex_sources::sources::request::forecast;

fn acquisition(id: &str) -> drivers::Acquired {
    let at = Timestamp::from_unix_secs(1_700_000_000).unwrap();
    forecast::REQUEST.material(
        ForecastRecord::Issued(Issued {
            forecast: id.into(),
            target: "synthetic event".into(),
            probability: 0.5,
            criteria: "synthetic completion".into(),
            horizon: Timestamp::from_unix_secs(1_800_000_000).unwrap(),
            information_cutoff: at,
            information: Vec::new(),
            information_position: 0,
            by: "untrusted author".into(),
            at,
        }),
        "operator",
        "synthetic",
        at,
    )
}

async fn request_run(conn: &mut PgConnection, expected_events: i64) {
    type RequestRun = (String, String, String, Vec<String>, String, i64, bool);
    let rows: Vec<RequestRun> = sqlx::query_as(
        "SELECT m.name,m.version,m.build,m.emits,r.host,r.events,r.ended_at IS NOT NULL FROM core.runs r JOIN core.manifests m ON m.id=r.manifest_id WHERE m.name='forecast.request'"
    ).fetch_all(&mut *conn).await.unwrap();
    assert_eq!(
        rows.len(),
        1,
        "every request attempt has one real source run"
    );
    let (name, version, build, emits, host, events, ended) = &rows[0];
    assert_eq!(name, forecast::REQUEST.spec.name);
    assert_eq!(version, &forecast::REQUEST.spec.parser_version.to_string());
    assert_eq!(build, crate::build_identity::current().unwrap());
    assert_eq!(emits, forecast::REQUEST.spec.event_types);
    assert_eq!(host, "synthetic");
    assert_eq!(*events, expected_events);
    assert!(*ended, "the request run is finalized on its exit path");
    let linked: i64 = sqlx::query_scalar("SELECT count(*) FROM core.events e JOIN core.runs r ON r.id=e.run_id JOIN core.manifests m ON m.id=r.manifest_id WHERE m.name='forecast.request'").fetch_one(conn).await.unwrap();
    assert_eq!(
        linked, expected_events,
        "stored request events name their producer manifest"
    );
}

/// Two callers can both prepare material before the writer accepts either.
/// Only the winning run produces an event. The retry returns that material's
/// identity and closes its own run without evaluating the reply again.
#[devkit::test]
async fn a_prepared_retry_finishes_its_run_with_the_original_receipt(db: devkit::pg::TestDatabase) {
    use crate::writer::{NewRequest, RequestStep, StepRequest};
    use serde_json::json;
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = crate::reader_context::ReaderContext::open(
        &db.url(None),
        dir.path(),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    )
    .await
    .unwrap();
    let first = acquisition("same");
    let retry = acquisition("same");
    let original = first.material.as_ref().unwrap().id;
    assert_ne!(original, retry.material.as_ref().unwrap().id);
    let mut receipt = None;
    for acquired in [first, retry] {
        let material = acquired.material.as_ref().unwrap().id;
        let step = RequestStep {
            request: StepRequest::Whole(NewRequest {
                caller: "agent".into(),
                id: "same".into(),
                actor: "agent".into(),
                arguments: json!({"operation":"forecast","arguments":{"forecast":"same"}}),
            }),
            index: 0,
            response: Arc::new(move |outcome| {
                assert_eq!(material, original);
                Ok(json!({"material":material, "events":outcome.admitted_ids}))
            }),
        };
        let answer = request(
            &mut ctx.read_conn,
            &ctx.writer,
            &ctx.blobs,
            Arc::new(forecast::REQUEST.source()),
            "synthetic-request",
            "synthetic",
            acquired,
            Admission::Step(step, None),
        )
        .await
        .unwrap()
        .into_reply()
        .unwrap();
        assert_eq!(answer["material"], json!(original));
        if let Some(first) = receipt {
            assert_eq!(answer, first);
        }
        receipt = Some(answer);
    }
    let runs: Vec<(i64,bool)> = sqlx::query_as(
        "SELECT events, ended_at IS NOT NULL FROM core.runs WHERE name='forecast.request' ORDER BY events"
    ).fetch_all(&mut ctx.read_conn).await.unwrap();
    assert_eq!(runs, [(0, true), (1, true)]);
    let events: Vec<uuid::Uuid> = sqlx::query_scalar("SELECT id FROM core.events")
        .fetch_all(&mut ctx.read_conn)
        .await
        .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(receipt.unwrap()["events"], json!(events));
    ctx.close().await.unwrap();
}

#[devkit::test]
async fn request_refuses_all_records_when_one_does_not_parse(db: devkit::pg::TestDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = crate::reader_context::ReaderContext::open(
        &db.url(None),
        dir.path(),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    )
    .await
    .unwrap();
    let mut acquired = acquisition("first");
    let material = acquired.material.as_mut().unwrap();
    let start = material.bytes.len();
    material
        .bytes
        .extend_from_slice(b"{\"record\":\"not_a_forecast\"}\n");
    material.records.push((start, material.bytes.len()));
    let error = request(
        &mut ctx.read_conn,
        &ctx.writer,
        &ctx.blobs,
        Arc::new(forecast::REQUEST.source()),
        "synthetic-request",
        "synthetic",
        acquired,
        crate::submit::Admission::Plain(None),
    )
    .await
    .err()
    .unwrap();
    assert!(error.to_string().contains("failed to read back"), "{error}");
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM core.events")
        .fetch_one(&mut ctx.read_conn)
        .await
        .unwrap();
    assert_eq!(count, 0);
    request_run(&mut ctx.read_conn, 0).await;
    assert!(
        sinex_store::positions::load(&mut ctx.read_conn, "synthetic-request")
            .await
            .unwrap()
            .is_none()
    );
    ctx.close().await.unwrap();
}

#[devkit::test]
async fn request_commits_its_records_together_with_the_source_class(db: devkit::pg::TestDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = crate::reader_context::ReaderContext::open(
        &db.url(None),
        dir.path(),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    )
    .await
    .unwrap();
    let mut acquired = acquisition("first");
    let second = acquisition("second").material.unwrap();
    let material = acquired.material.as_mut().unwrap();
    let start = material.bytes.len();
    material.bytes.extend(second.bytes);
    material.records.push((start, material.bytes.len()));
    let submitted = request(
        &mut ctx.read_conn,
        &ctx.writer,
        &ctx.blobs,
        Arc::new(forecast::REQUEST.source()),
        "synthetic-request",
        "synthetic",
        acquired,
        crate::submit::Admission::Plain(None),
    )
    .await
    .unwrap();
    assert_eq!(submitted.outcome.admitted, 2);
    let rows: Vec<(uuid::Uuid, String, serde_json::Value)> = sqlx::query_as(
        "SELECT material_id, class::text, payload FROM core.events ORDER BY record_offset",
    )
    .fetch_all(&mut ctx.read_conn)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2);
    for (material, class, payload) in rows {
        assert_eq!(Some(MaterialId(material)), submitted.material);
        assert_eq!(class, "guarded");
        assert_eq!(payload["by"], "operator");
    }
    request_run(&mut ctx.read_conn, 2).await;
    ctx.close().await.unwrap();
}

#[devkit::test]
async fn submission_checks_again_inside_the_writer(db: devkit::pg::TestDatabase) {
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = crate::reader_context::ReaderContext::open(
        &db.url(None),
        dir.path(),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    )
    .await
    .unwrap();
    let stopped = Arc::new(AtomicBool::new(false));
    let checked_stop = stopped.clone();
    let result = Submitter {
        host: None,
        writer: &ctx.writer,
        source: Arc::new(forecast::REQUEST.source()),
        binding: "synthetic-check",
        run: RunId::new(),
        material: materials(ctx.blobs.clone()),
        check: Arc::new(move || {
            if checked_stop.load(Ordering::SeqCst) {
                Err(Error::internal("capture stopped"))
            } else {
                Ok(())
            }
        }),
        priority: Priority::Bulk,
        atomic: false,
        batch_events: None,
        registered: None,
    }
    .submit_using(
        acquisition("first"),
        Value::Null,
        &mut Totals::default(),
        |batch, check, _| {
            // Cancellation after the caller's final check must still refuse admission.
            stopped.store(true, Ordering::SeqCst);
            let writer = &ctx.writer;
            async move {
                writer
                    .submit_checked(Priority::Bulk, batch, check, None)
                    .await
                    .map(|outcome| (outcome, None))
                    .map_err(crate::Error::from)
            }
        },
    )
    .await;
    assert!(
        result
            .err()
            .unwrap()
            .to_string()
            .contains("capture stopped")
    );
    assert!(
        sinex_store::positions::load(&mut ctx.read_conn, "synthetic-check")
            .await
            .unwrap()
            .is_none()
    );
    ctx.close().await.unwrap();
}

mod explicit_imports;

struct CountedSource {
    source: Box<dyn Source>,
    parsed: Arc<std::sync::atomic::AtomicUsize>,
    second: Arc<tokio::sync::Notify>,
    closed: Arc<std::sync::atomic::AtomicBool>,
}

impl Source for CountedSource {
    fn spec(&self) -> &sinex_source_core::SourceSpec {
        self.source.spec()
    }
    fn drainer<'a>(
        &'a self,
        mut input: sinex_source_core::DrainInput<'a>,
    ) -> Result<
        Box<
            dyn Iterator<
                    Item = Result<sinex_source_core::DrainOutput, sinex_source_core::RecordError>,
                > + Send
                + 'a,
        >,
        sinex_source_core::RecordError,
    > {
        input.limits.max_events = 1;
        let batches = self.source.drainer(input)?;
        struct Counted<'a> {
            batches: Box<
                dyn Iterator<
                        Item = Result<
                            sinex_source_core::DrainOutput,
                            sinex_source_core::RecordError,
                        >,
                    > + Send
                    + 'a,
            >,
            source: &'a CountedSource,
        }
        impl Iterator for Counted<'_> {
            type Item = Result<sinex_source_core::DrainOutput, sinex_source_core::RecordError>;
            fn next(&mut self) -> Option<Self::Item> {
                let batch = self.batches.next()?;
                if self
                    .source
                    .parsed
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                    == 1
                {
                    self.source.second.notify_one();
                }
                Some(batch)
            }
        }
        impl Drop for Counted<'_> {
            fn drop(&mut self) {
                self.source
                    .closed
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        Ok(Box::new(Counted {
            batches,
            source: self,
        }))
    }
}

fn three_records() -> drivers::Acquired {
    let mut acquired = acquisition("first");
    for id in ["second", "third"] {
        let next = acquisition(id).material.unwrap();
        let material = acquired.material.as_mut().unwrap();
        let start = material.bytes.len();
        material.bytes.extend(next.bytes);
        material.records.push((start, material.bytes.len()));
    }
    acquired
}

async fn overlap(fail_first: bool) {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let parsed = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicBool::new(false));
    let second = Arc::new(tokio::sync::Notify::new());
    let source = CountedSource {
        source: Box::new(forecast::REQUEST.source()),
        parsed: parsed.clone(),
        second: second.clone(),
        closed: closed.clone(),
    };
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(dir.path()).unwrap();
    let (writer, _queues) = crate::writer::channels();
    let submitter = Submitter {
        host: None,
        writer: &writer,
        source: Arc::new(source),
        binding: "synthetic-overlap",
        run: RunId::new(),
        material: materials(blobs),
        check: Arc::new(|| Ok(())),
        priority: Priority::Bulk,
        atomic: false,
        batch_events: None,
        registered: None,
    };
    let mut submitted = 0;
    let mut record_offsets = Vec::new();
    let mut totals = Totals::default();
    let result = submitter
        .submit_using(
            three_records(),
            Value::Null,
            &mut totals,
            |batch, check, _| {
                submitted += 1;
                let first = submitted == 1;
                let second = second.clone();
                let parsed = parsed.clone();
                let location = match &batch.records[0] {
                    RecordOutcome::Events { location, .. } => location.unwrap(),
                    RecordOutcome::Failure { .. } => panic!("synthetic records must parse"),
                };
                record_offsets.push(location.record_offset);
                async move {
                    check()?;
                    if first {
                        // The admission answer is held until the blocking parser produces batch two.
                        tokio::time::timeout(std::time::Duration::from_secs(5), second.notified())
                            .await
                            .unwrap();
                        assert_eq!(parsed.load(Ordering::SeqCst), 2);
                        if fail_first {
                            return Err(Error::internal("first commit failed"));
                        }
                    }
                    check()?;
                    Ok((
                        Outcome {
                            admitted: batch.event_count(),
                            ..Outcome::default()
                        },
                        None,
                    ))
                }
            },
        )
        .await;
    assert!(
        closed.load(Ordering::SeqCst),
        "the parser must be joined before returning"
    );
    if fail_first {
        assert_eq!(result.err().unwrap().to_string(), "first commit failed");
        assert_eq!(submitted, 1);
        assert_eq!(parsed.load(Ordering::SeqCst), 2);
    } else {
        assert_eq!(result.unwrap().outcome.admitted, 3);
        assert_eq!(submitted, 3);
        assert!(record_offsets.windows(2).all(|a| a[0] < a[1]));
    }
}

#[tokio::test(flavor = "current_thread")]
async fn parsing_the_next_batch_overlaps_the_commit_answer() {
    overlap(false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn failed_commit_discards_the_batch_ahead_and_joins_the_parser() {
    overlap(true).await;
}

struct SlowSink {
    entered: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    sink: crate::material_access::Sink,
}
impl SlowSink {
    fn wait(&self) -> Result<(), String> {
        let entered = self.entered.lock().unwrap().take();
        if let Some(entered) = entered {
            entered.send(()).unwrap();
            self.release
                .lock()
                .unwrap()
                .recv_timeout(std::time::Duration::from_secs(5))
                .map_err(|error| format!("runtime did not progress during storage: {error}"))?;
        }
        Ok(())
    }
}
impl drivers::MaterialSink for SlowSink {
    fn put_file(&self, path: &std::path::Path) -> Result<String, String> {
        self.wait()?;
        drivers::MaterialSink::put_file(&self.sink, path)
    }

    fn put(&self, bytes: &[u8]) -> Result<String, String> {
        self.wait()?;
        drivers::MaterialSink::put(&self.sink, bytes)
    }
}

#[tokio::test(flavor = "current_thread")]
async fn synchronous_storage_does_not_stop_other_runtime_tasks() {
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(dir.path()).unwrap();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, resume) = std::sync::mpsc::channel();
    let sink = SlowSink {
        entered: std::sync::Mutex::new(Some(entered)),
        release: std::sync::Mutex::new(resume),
        sink: crate::material_access::Sink(blobs),
    };
    let mut batches = blocking::Batches::start(Priority::Live, move |send| {
        let started = Instant::now();
        let source = forecast::REQUEST.source();
        let prepared = drivers::prepare(
            &source,
            "synthetic-slow-sink",
            RunId::new(),
            acquisition("first"),
            Value::Null,
            &sink,
            Limits::default(),
        )?;
        let permit = send.permit().ok_or_else(|| {
            Error::new(
                command_surface::FailureKind::Cancelled,
                "submission cancelled",
            )
        })?;
        let batch = prepared.batches()?.next().unwrap()?;
        send.send(blocking::Parsed {
            batch,
            elapsed: started.elapsed(),
            material_length: Some(prepared.material_len()),
            framed: None,
            permit,
        });
        Ok(())
    })
    .await
    .unwrap();
    let unrelated = async {
        waiting.await.unwrap();
        release.send(()).unwrap();
    };
    let consume = async {
        let parsed = batches.next().await.unwrap().unwrap();
        let count = parsed.batch.event_count();
        let mut permit = parsed.permit;
        permit.committed();
        drop(permit);
        assert!(batches.next().await.is_none());
        batches.finish().await.unwrap();
        count
    };
    let (count, ()) = tokio::join!(consume, unrelated);
    assert_eq!(count, 1);
}

async fn queued_submission(db: devkit::pg::TestDatabase, cancel: bool, source_publication: bool) {
    use sqlx::Connection;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(dir.path()).unwrap();
    let url = db.url(None);
    let mut connection = sinex_store::AdmissionContext::connect(&url).await.unwrap();
    crate::catalog::install_built_in_sources(&mut connection)
        .await
        .unwrap();
    let (writer, queues) = crate::writer::channels();
    let worker_writer = writer.clone();
    let worker_blobs = blobs.clone();
    let queued = Arc::new(tokio::sync::Notify::new());
    let worker_queued = queued.clone();
    let second = Arc::new(tokio::sync::Notify::new());
    let source = CountedSource {
        source: Box::new(forecast::REQUEST.source()),
        parsed: Arc::new(AtomicUsize::new(0)),
        second: second.clone(),
        closed: Arc::new(AtomicBool::new(false)),
    };
    let mut submission = tokio::spawn(async move {
        let submitter = Submitter {
            host: None,
            writer: &worker_writer,
            source: Arc::new(source),
            binding: "synthetic-queued",
            run: RunId::new(),
            material: materials(worker_blobs),
            check: Arc::new(|| Ok(())),
            priority: Priority::Bulk,
            atomic: false,
            batch_events: None,
            registered: None,
        };
        let mut first = true;
        submitter
            .submit_using(
                three_records(),
                Value::Null,
                &mut Totals::default(),
                |batch, check, _| {
                    let writer = worker_writer.clone();
                    let queued = worker_queued.clone();
                    let first = std::mem::take(&mut first);
                    async move {
                        let mut answer = Box::pin(async move {
                            if source_publication {
                                writer
                                    .submit_source(Priority::Bulk, batch, check, None)
                                    .await
                            } else {
                                writer
                                    .submit_checked(Priority::Bulk, batch, check, None)
                                    .await
                            }
                        });
                        if first {
                            // The empty queue accepts the batch; the writer has not started to answer it.
                            assert!(matches!(
                                futures::poll!(answer.as_mut()),
                                std::task::Poll::Pending
                            ));
                            queued.notify_one();
                        }
                        answer
                            .await
                            .map(|outcome| (outcome, None))
                            .map_err(crate::Error::from)
                    }
                },
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(queued.notified(), second.notified());
    })
    .await
    .unwrap();
    let publication = writer.source_publication();
    let mut pause = Box::pin(publication.pause());
    // Queued source work holds publication until its answer is committed.
    if source_publication {
        assert!(matches!(
            futures::poll!(pause.as_mut()),
            std::task::Poll::Pending
        ));
    }
    if cancel {
        submission.abort();
        assert!((&mut submission).await.err().unwrap().is_cancelled());
    }
    let worker = tokio::spawn(crate::writer::run(
        url.clone(),
        connection,
        queues,
        Arc::new(sinex_store::NoDerivations),
        Some(blobs),
    ));
    if source_publication {
        let paused = tokio::time::timeout(std::time::Duration::from_secs(5), pause)
            .await
            .unwrap();
        // The queued exclusive guard wins before another source batch. The
        // writer must still serve the snapshot while that guard is held.
        let mut snapshot = writer
            .backup_snapshot(sinex_model::OperationId::new(), "synthetic-backup")
            .await
            .unwrap();
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM core.events")
            .fetch_one(snapshot.connection())
            .await
            .unwrap();
        assert_eq!(count, if cancel { 0 } else { 1 });
        let cursor = sinex_store::positions::load(snapshot.connection(), "synthetic-queued")
            .await
            .unwrap();
        assert_eq!(
            cursor,
            if cancel {
                None
            } else {
                Some((Value::Null, Value::Null))
            }
        );
        snapshot.close().await.unwrap();
        drop(paused);
    }
    if !cancel {
        assert_eq!(submission.await.unwrap().unwrap().outcome.admitted, 3);
    }
    drop(writer);
    worker.await.unwrap().unwrap();
    let mut read = sqlx::PgConnection::connect(&url).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM core.events")
        .fetch_one(&mut read)
        .await
        .unwrap();
    assert_eq!(count, if cancel { 0 } else { 3 });
    assert_eq!(
        sinex_store::positions::load(&mut read, "synthetic-queued")
            .await
            .unwrap()
            .is_some(),
        !cancel
    );
}

#[devkit::test]
async fn queued_batches_commit_in_order_after_the_writer_starts(db: devkit::pg::TestDatabase) {
    queued_submission(db, false, false).await;
}

#[devkit::test]
async fn dropping_a_submission_refuses_its_queued_batch(db: devkit::pg::TestDatabase) {
    queued_submission(db, true, false).await;
}

#[devkit::test]
async fn backup_pauses_between_batches_after_commit(db: devkit::pg::TestDatabase) {
    queued_submission(db, false, true).await;
}

#[devkit::test]
async fn cancelled_queued_source_batch_does_not_advance_the_backup_cursor(
    db: devkit::pg::TestDatabase,
) {
    queued_submission(db, true, true).await;
}

fn materials(blobs: Blobs) -> crate::material_access::MaterialAccess {
    crate::material_access::MaterialAccess::new(
        blobs,
        Class::Guarded,
        crate::material_access::Access::default(),
    )
    .unwrap()
}
mod imported_text;

#[devkit::test]
async fn an_unavailable_request_finalizes_its_observed_source_run(db: devkit::pg::TestDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = crate::reader_context::ReaderContext::open(
        &db.url(None),
        dir.path(),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0).unwrap(),
    )
    .await
    .unwrap();
    let mut acquired = acquisition("unavailable");
    acquired.observation.unavailable = Some("synthetic unavailable bytes".into());
    let error = request(
        &mut ctx.read_conn,
        &ctx.writer,
        &ctx.blobs,
        Arc::new(forecast::REQUEST.source()),
        "synthetic-request",
        "synthetic",
        acquired,
        crate::submit::Admission::Plain(None),
    )
    .await
    .err()
    .unwrap();
    assert!(
        error.to_string().contains("synthetic unavailable bytes"),
        "{error}"
    );
    request_run(&mut ctx.read_conn, 0).await;
    ctx.close().await.unwrap();
}

#[test]
fn a_stale_write_stays_stale_and_retryable_through_the_daemon_error() {
    // Whatever the words, the variant decides.
    for what in ["signal checkpoint changed", "inputs moved", ""] {
        let error = crate::Error::from(WriteError::Stale(what.into()));
        assert!(matches!(error, crate::Error::Write(WriteError::Stale(_))));
        let failure = error.failure();
        assert_eq!(failure.kind, command_surface::FailureKind::Conflict);
        assert!(failure.retryable);
    }
}

#[test]
fn other_write_failures_are_not_stale() {
    for (error, kind) in [
        (
            WriteError::Refused("signal checkpoint changed; evaluate again".into()),
            command_surface::FailureKind::BadValue,
        ),
        (
            WriteError::Unavailable("database unavailable".into()),
            command_surface::FailureKind::NotRunning,
        ),
        (
            WriteError::Stopped,
            command_surface::FailureKind::NotRunning,
        ),
    ] {
        let error = crate::Error::from(error);
        assert!(!matches!(error, crate::Error::Write(WriteError::Stale(_))));
        assert_eq!(error.failure().kind, kind);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn abandoned_submission_cancels_owned_file_preparation() {
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(dir.path()).unwrap();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, resume) = std::sync::mpsc::channel();
    let (finished, result) = tokio::sync::oneshot::channel();
    let mut acquired = acquisition("cancelled-owned-file");
    // The original is unavailable: cancellation must be checked before trying to open it.
    acquired
        .material
        .as_mut()
        .unwrap()
        .owned_files
        .push(drivers::OwnedFile {
            inputs: Default::default(),
            path: dir.path().join("unavailable-original"),
            blob: "blake3:synthetic".into(),
        });
    let work = Preparation {
        source: Arc::new(forecast::REQUEST.source()),
        binding: "synthetic-owned-file".into(),
        host: None,
        run: RunId::new(),
        material: materials(blobs),
        atomic: false,
        batch_events: None,
        registered: None,
        check: Arc::new(|| Ok(())),
    };
    let batches = blocking::Batches::start(Priority::Live, move |send| {
        entered.send(()).unwrap();
        resume.recv().unwrap();
        let outcome = work.run(acquired, Value::Null, send);
        finished
            .send(outcome.map_err(|error| error.to_string()))
            .unwrap();
        Ok(())
    })
    .await
    .unwrap();
    waiting.await.unwrap();
    drop(batches);
    release.send(()).unwrap();
    let error = result.await.unwrap().unwrap_err();
    assert_eq!(error, "submission cancelled");
}

#[devkit::test]
async fn partial_owned_file_preparation_closes_every_incoming_file(db: devkit::pg::TestDatabase) {
    let dir = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(&dir.path().join("store")).unwrap();
    let mut acquired = acquisition("partial-files");
    let files = &mut acquired.material.as_mut().unwrap().owned_files;
    for name in ["first", "second", "absent"] {
        let path = dir.path().join(name);
        if name != "absent" {
            std::fs::write(&path, name).unwrap();
        }
        files.push(drivers::OwnedFile {
            inputs: Default::default(),
            path,
            blob: blobs
                .prepare_seekable(std::io::Cursor::new(name.as_bytes()))
                .unwrap()
                .hash()
                .to_string(),
        });
    }
    let incoming = blobs.root().canonicalize().unwrap().join("incoming");
    let count = || {
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
            .filter(|p| p.starts_with(&incoming))
            .count()
    };
    let owner = materials(blobs.clone());
    let failure = drivers::prepare(
        &forecast::REQUEST.source(),
        "partial-files",
        RunId::new(),
        acquired,
        Value::Null,
        &owner.sink(Arc::new(|| Ok(()))),
        Limits::default(),
    )
    .err()
    .unwrap();
    assert!(failure.to_string().contains("absent"), "{failure}");
    assert_eq!(count(), 3);
    drop(owner);
    assert_eq!(count(), 0);
    let mut reader = <PgConnection as sqlx::Connection>::connect(&db.url(None))
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM core.blob_extents")
            .fetch_one(&mut reader)
            .await
            .unwrap(),
        0
    );
}
