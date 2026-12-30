//! One writer turn for a batch and the progress or answer it commits.
//! Only a source content refusal can retry with a different batch.
use super::*;
mod refusal;

/// A staged binding's accounting once a batch commits, short of admission's
/// decisions for that batch: the writer adds them and saves it under the
/// batch's binding in the transaction that saves its cursor, so a
/// resumed stage's accounting includes exactly what was committed.
#[derive(Clone, Debug)]
pub(crate) struct StageCheckpoint {
    pub operation: OperationId,
    pub accounting: sinex_model::Accounting,
}

/// A queued write carries only the combinations accepted by its producer.
/// In particular, a source always has records to charge a refusal to, and
/// a request or watch may commit just a receipt or a checkpoint.
pub(super) struct Admit {
    check: AdmissionCheck,
    work: Work,
}

enum Work {
    Batch {
        batch: Arc<Batch>,
        precondition: Option<Precondition>,
    },
    Source {
        batch: Arc<Batch>,
        stage: Option<StageCheckpoint>,
    },
    Request {
        batch: Option<Arc<Batch>>,
        step: RequestStep,
        precondition: Option<Precondition>,
    },
    Signals {
        batch: Option<Arc<Batch>>,
        commit: Box<sinex_store::signals::Commit>,
    },
}

impl Admit {
    pub(super) fn plain(batch: Arc<Batch>) -> Self {
        Self {
            check: Arc::new(|| Ok(())),
            work: Work::Batch {
                batch,
                precondition: None,
            },
        }
    }

    pub(super) fn batch(&self) -> Option<&Batch> {
        match &self.work {
            Work::Batch { batch, .. } | Work::Source { batch, .. } => Some(batch),
            Work::Request { batch, .. } | Work::Signals { batch, .. } => batch.as_deref(),
        }
    }
}

/// The request identity is resolved in the transaction, before checking a
/// plan that may already have committed on an earlier attempt.
enum SideWrite<'a> {
    None,
    Stage(&'a Batch, &'a StageCheckpoint),
    Request(&'a RequestStep, OperationId),
    Signals(&'a sinex_store::signals::Commit),
}

type ResponseBuilder = Arc<dyn Fn(&Outcome) -> Result<Value> + Send + Sync>;

/// The committed answer is computed from admission's actual outcome.
#[derive(Clone)]
pub(crate) struct RequestStep {
    pub request: StepRequest,
    pub index: usize,
    pub response: ResponseBuilder,
}

/// The original request crosses the writer queue before acceptance.
#[derive(Clone)]
pub(crate) struct NewRequest {
    pub caller: String,
    pub id: String,
    pub actor: String,
    pub arguments: Value,
}

impl NewRequest {
    pub(super) async fn begin(
        &self,
        conn: &mut PgConnection,
    ) -> sinex_store::Result<sinex_store::requests::Accepted> {
        let request = sinex_store::requests::Request {
            caller: &self.caller,
            id: &self.id,
            actor: &self.actor,
            arguments: &self.arguments,
        };
        sinex_store::requests::begin(conn, &request).await
    }
}

/// The request whose step this is.
#[derive(Clone)]
pub(crate) enum StepRequest {
    /// Accepted before its steps ran.
    Accepted(OperationId),
    /// Accepted and finished with this one step, so a refusal leaves no
    /// request behind and its ID stays free.
    Whole(NewRequest),
}

pub(super) type BatchResult = Admitted<Option<Value>>;

pub(crate) struct Admitted<R> {
    pub outcome: Outcome,
    /// A request step's committed answer.
    pub reply: R,
}

impl WriterHandle {
    pub(crate) async fn submit_request(
        &self,
        priority: Priority,
        batch: Option<Batch>,
        step: RequestStep,
        check: AdmissionCheck,
        precondition: Option<Precondition>,
    ) -> Result<Admitted<Value>, WriteError> {
        let admitted = self
            .admit(
                priority,
                Admit {
                    check,
                    work: Work::Request {
                        batch: batch.map(Arc::new),
                        step,
                        precondition,
                    },
                },
            )
            .await?;
        Ok(Admitted {
            outcome: admitted.outcome,
            reply: admitted.reply.ok_or_else(|| {
                WriteError::Internal("request admission omitted its reply".into())
            })?,
        })
    }

    /// A batch admitted only while `check` passes and, when given,
    /// `precondition` holds in its transaction.
    pub(crate) async fn submit_checked(
        &self,
        priority: Priority,
        batch: Batch,
        check: AdmissionCheck,
        precondition: Option<Precondition>,
    ) -> Result<Outcome, WriteError> {
        self.admit(
            priority,
            Admit {
                check,
                work: Work::Batch {
                    batch: batch.into(),
                    precondition,
                },
            },
        )
        .await
        .map(|admitted| admitted.outcome)
    }

    /// A source advances past refused content, retaining its bytes and failures.
    pub(crate) async fn submit_source(
        &self,
        priority: Priority,
        batch: Batch,
        check: AdmissionCheck,
        stage: Option<StageCheckpoint>,
    ) -> Result<Outcome, WriteError> {
        // Backup pauses publication before asking this writer for its snapshot.
        let _publication: tokio::sync::OwnedRwLockReadGuard<()> =
            self.source_publication.enter().await;
        self.admit(
            priority,
            Admit {
                check,
                work: Work::Source {
                    batch: batch.into(),
                    stage,
                },
            },
        )
        .await
        .map(|admitted| admitted.outcome)
    }

    pub(crate) async fn submit_signals(
        &self,
        batch: Option<Batch>,
        checkpoint: Box<sinex_store::signals::Commit>,
        check: Option<AdmissionCheck>,
    ) -> Result<Outcome, WriteError> {
        let admit = Admit {
            check: check.unwrap_or_else(|| Arc::new(|| Ok(()))),
            work: Work::Signals {
                batch: batch.map(Arc::new),
                commit: checkpoint,
            },
        };
        self.admit(Priority::Live, admit)
            .await
            .map(|admitted| admitted.outcome)
    }

    /// Submit a batch and wait until it is committed (or refused).
    pub(crate) async fn submit(
        &self,
        priority: Priority,
        batch: impl Into<Arc<Batch>>,
    ) -> Result<Outcome, WriteError> {
        self.admit(priority, Admit::plain(batch.into()))
            .await
            .map(|admitted| admitted.outcome)
    }

    /// Admit one batch with what it requires and what commits beside it.
    async fn admit(&self, priority: Priority, admit: Admit) -> Result<BatchResult, WriteError> {
        self.ask(priority, |reply| WriterJob::Admit(Box::new(admit), reply))
            .await
    }
}

/// Admit one batch in one transaction, with its precondition and side write.
pub(super) async fn admit_batch(
    connection: &mut AdmissionContext,
    admit: &Admit,
    keys: &dyn DirtyKeys,
    store: Option<&Blobs>,
) -> Result<BatchResult, WriteError> {
    let error = match admit_attempt(connection, admit, keys, store).await? {
        Attempt::Committed(done) => return Ok(done),
        Attempt::Refused(error) => error,
    };
    refusal::retry(connection, admit, keys, store, error).await
}

/// Only admission can refuse source content. A failed precondition, side
/// write or final check aborts the job, even if it reports invalid data.
enum Attempt {
    Committed(BatchResult),
    Refused(sinex_store::Error),
}

async fn admit_attempt(
    connection: &mut AdmissionContext,
    admit: &Admit,
    keys: &dyn DirtyKeys,
    store: Option<&Blobs>,
) -> Result<Attempt, WriteError> {
    let batch = admit.batch();
    let check = &*admit.check;
    let unavailable = |e: &dyn std::fmt::Display| WriteError::Unavailable(e.to_string());
    let checks_started = std::time::Instant::now();
    check().map_err(|error| WriteError::Refused(error.to_string()))?;
    let names: Vec<String> = batch
        .into_iter()
        .flat_map(Batch::stored_bytes)
        .map(str::to_owned)
        .collect();
    if !names.is_empty() {
        let missing = match store {
            Some(store) => store
                .first_missing(connection, &names)
                .await
                .map_err(|e| unavailable(&e))?,
            None => names.first().cloned(),
        };
        if let Some(name) = missing {
            return Err(WriteError::Unavailable(format!(
                "the content store does not hold {name}; store the bytes again and resubmit"
            )));
        }
    }
    let checks_time = checks_started.elapsed();
    let begin_started = std::time::Instant::now();
    let mut tx = connection.begin().await?;
    let begin_time = begin_started.elapsed();
    let (precondition, side_write) = match &admit.work {
        Work::Batch { precondition, .. } => (precondition.as_ref(), SideWrite::None),
        Work::Source { batch, stage } => (
            None,
            match stage {
                Some(stage) => SideWrite::Stage(batch, stage),
                None => SideWrite::None,
            },
        ),
        Work::Signals { commit, .. } => (None, SideWrite::Signals(commit)),
        Work::Request {
            step, precondition, ..
        } => {
            let (operation, recorded) = match &step.request {
                StepRequest::Accepted(operation) => (
                    *operation,
                    sinex_store::requests::step(tx.connection(), *operation, step.index).await?,
                ),
                StepRequest::Whole(request) => {
                    let accepted = request.begin(tx.connection()).await?;
                    (accepted.operation, accepted.step(step.index).cloned())
                }
            };
            // A competing attempt can have prepared a separate acquisition.
            // Close its run on either successful path. A refusal rolls this
            // back with the rest of the transaction.
            if let Some(batch) = batch {
                sinex_store::runs::end(tx.connection(), batch.run).await?;
            }
            if let Some(recorded) = recorded {
                let recorded: sinex_store::requests::CommittedStep =
                    serde_json::from_value(recorded).map_err(|error| {
                        WriteError::Internal(format!("committed request outcome: {error}"))
                    })?;
                tx.commit().await?;
                return Ok(Attempt::Committed(Admitted {
                    outcome: recorded.outcome(),
                    reply: Some(recorded.reply),
                }));
            }
            (precondition.as_ref(), SideWrite::Request(step, operation))
        }
    };
    if let Some(precondition) = precondition
        && let Err(refusal) = precondition(tx.connection(), batch).await
    {
        tx.rollback().await?;
        return Err(refusal);
    }
    let mut outcome = match batch {
        None => Outcome::default(),
        Some(batch) => match tx.admit(batch, keys).await {
            Ok(outcome) => outcome,
            Err(error) => {
                tx.rollback().await?;
                return Ok(Attempt::Refused(error));
            }
        },
    };
    let saved = async {
        let reply = save_side_write(&mut tx, side_write, &mut outcome, keys).await?;
        check().map_err(|error| WriteError::Refused(error.to_string()))?;
        Ok(reply)
    }
    .await;
    let reply = match saved {
        Ok(reply) => reply,
        Err(error) => {
            tx.rollback().await?;
            return Err(error);
        }
    };
    let started = Instant::now();
    tx.commit().await?;
    outcome.timings.insert("commit", started.elapsed());
    outcome.timings.insert("checks", checks_time);
    outcome.timings.insert("begin", begin_time);
    Ok(Attempt::Committed(Admitted { outcome, reply }))
}

/// Side writes use the actual admission outcome and share its transaction.
async fn save_side_write(
    tx: &mut sinex_store::AdmissionTransaction<'_>,
    side_write: SideWrite<'_>,
    outcome: &mut Outcome,
    keys: &dyn DirtyKeys,
) -> Result<Option<Value>, WriteError> {
    match side_write {
        SideWrite::None => {}
        SideWrite::Stage(batch, stage) => {
            save_stage(tx.connection(), batch, stage, outcome).await?;
        }
        SideWrite::Request(step, operation) => {
            let reply = (step.response)(outcome)
                .map_err(|error| WriteError::Internal(error.to_string()))?;
            let recorded = sinex_store::requests::CommittedStep::new(reply.clone(), outcome);
            let recorded = serde_json::to_value(recorded)
                .map_err(|error| WriteError::Internal(error.to_string()))?;
            sinex_store::requests::save_step(tx.connection(), operation, step.index, &recorded)
                .await?;
            if matches!(step.request, StepRequest::Whole(_)) {
                sinex_store::requests::finish(tx.connection(), operation, false).await?;
            }
            return Ok(Some(reply));
        }
        SideWrite::Signals(commit) => save_signal_commit(tx, keys, commit, outcome).await?,
    }
    Ok(None)
}

/// A signal checkpoint may be accompanied by several deliveries. Each is
/// admitted in the same transaction before recording the dispatch.
async fn save_signal_commit(
    tx: &mut sinex_store::AdmissionTransaction<'_>,
    keys: &dyn DirtyKeys,
    commit: &sinex_store::signals::Commit,
    outcome: &mut Outcome,
) -> Result<(), WriteError> {
    if let Some(handed) = &commit.deliveries {
        let position = commit.checkpoint.observed_seq;
        if handed
            .inputs
            .changed(tx.connection(), position, &commit.host)
            .await?
        {
            return Err(WriteError::Stale("watch changed before delivery".into()));
        }
        for (event, read) in &handed.events {
            let delivery = Batch {
                run: handed.run,
                kind: sinex_model::BatchKind::Derived {
                    derivation: crate::signals::DELIVERIES.into(),
                    scope: sinex_model::batch::DerivedScope::Keys {
                        position,
                        keys: vec![sinex_model::batch::ComputedKey {
                            key: event.payload["delivery_id"].clone(),
                            dirty_seq: position,
                            wait: None,
                            reads: Vec::new(),
                        }],
                        read: *read,
                        replaces_at_most: None,
                    },
                },
                records: vec![sinex_model::RecordOutcome::Events {
                    location: None,
                    events: vec![event.clone()],
                }],
                archive: vec![],
            };
            let admitted = tx.admit(&delivery, keys).await?;
            if admitted.superseded_input != 0 {
                return Err(WriteError::Stale(
                    "delivery inputs stopped being available".into(),
                ));
            }
            *outcome += admitted;
        }
    }
    sinex_store::signals::save(
        tx,
        &commit.host,
        commit.expected_revision,
        &commit.checkpoint,
    )
    .await?;
    Ok(())
}

/// Save a staged binding's accounting, with admission's decisions for the
/// batch. The cursor stays in `raw.positions`, saved by the same transaction.
async fn save_stage(
    conn: &mut PgConnection,
    batch: &Batch,
    stage: &StageCheckpoint,
    outcome: &Outcome,
) -> Result<(), sinex_store::Error> {
    let sinex_model::BatchKind::Source(progress) = &batch.kind else {
        return Err(sinex_store::Error::Invalid(
            "a stage checkpoint comes with a source batch".into(),
        ));
    };
    let mut accounting = stage.accounting.clone();
    crate::stage::decided(&mut accounting, outcome);
    sinex_store::stages::checkpoint(
        conn,
        stage.operation,
        &progress.binding,
        &sinex_model::stage::Checkpoint { accounting },
    )
    .await
}
