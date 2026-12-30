//! A failed read or write stops new work. A retry still reports every
//! committed step, even when selection itself failed before the first step.
use super::selection::{Cut, Selection};
use super::*;
use sinex_protocol::rows::{Step, StepOutcome, StepReply, StepReport};
use sinex_store::requests::{Accepted, CommittedStep};
use sqlx::PgConnection;

pub(super) struct Line<'a> {
    pub api: &'a Api,
    pub caller: &'a Caller,
    pub metadata: &'a RequestContext,
    pub plan: &'a plan::Plan,
    pub accepted: Option<&'a Accepted>,
    pub cut: &'a Cut,
}

pub(super) struct Reports {
    pub steps: Vec<StepReport>,
    pub next: Vec<command_surface::RunnableRequest>,
    pub failed: bool,
}

impl Line<'_> {
    pub(super) async fn execute(
        &self,
        conn: &mut PgConnection,
        selected: Result<&Selection>,
    ) -> Result<Reports> {
        let request = &self.plan.request;
        let mut steps = Vec::with_capacity(request.steps.len());
        let mut next = Vec::new();
        let mut failed = selected.is_err();
        let (selection, mut error) = match selected {
            Ok(selection) => (Some(selection), None),
            Err(error) => (None, Some(error.failure())),
        };
        for (index, step) in request.steps.iter().enumerate() {
            let result = match step {
                Step::Read(_) if failed => Ok(match error.take() {
                    Some(error) => StepOutcome::Failed { error },
                    None => StepOutcome::NotRun,
                }),
                Step::Read(read) => selection
                    .expect("selected before reading")
                    .read(conn, read, self.plan, self.cut, self.metadata, &mut next)
                    .await
                    .map(|reply| StepOutcome::Done { reply }),
                Step::Recall(_) => unreachable!("recall runs alone"),
                Step::Archive(_) | Step::Restore(_) | Step::Undo(_) if failed => {
                    lifecycle::committed_lifecycle(conn, self.accepted, index)
                        .await
                        .map(|outcome| outcome.unwrap_or(StepOutcome::NotRun))
                }
                Step::Archive(_) | Step::Restore(_) | Step::Undo(_) => {
                    self.api
                        .lifecycle_line(
                            request,
                            self.caller,
                            conn,
                            self.cut
                                .lifecycle
                                .as_ref()
                                .expect("lifecycle selection accepted"),
                            self.accepted,
                            index,
                        )
                        .await
                }
                Step::Save(_) | Step::Note(_) => {
                    let accepted = self.accepted.expect("write request accepted");
                    if let Some(recorded) = accepted.step(index) {
                        let recorded: CommittedStep = serde_json::from_value(recorded.clone())?;
                        Ok(written(recorded.reply))
                    } else if failed {
                        Ok(StepOutcome::NotRun)
                    } else {
                        let result = match step {
                            Step::Save(save) => {
                                self.api
                                    .save_question(
                                        request.selection.as_deref().expect("save has a question"),
                                        save,
                                        self.caller,
                                        accepted.operation,
                                        index,
                                    )
                                    .await
                            }
                            Step::Note(note) => {
                                self.api
                                    .note_moment(note, self.caller, accepted.operation, index)
                                    .await
                            }
                            _ => unreachable!("authored step"),
                        };
                        if result.is_ok()
                            && request.steps[index + 1..]
                                .iter()
                                .any(|step| matches!(step, Step::Read(_)))
                        {
                            crate::request_deadline::release_read_deadline(conn).await?;
                        }
                        result.map(written)
                    }
                }
            };
            let outcome = result.unwrap_or_else(|error| StepOutcome::Failed {
                error: error.failure(),
            });
            failed |= matches!(
                outcome,
                StepOutcome::Failed { .. } | StepOutcome::StoppedEarly { .. }
            );
            steps.push(StepReport {
                verb: step.verb().into(),
                outcome,
            });
        }
        Ok(Reports {
            steps,
            next,
            failed,
        })
    }
}

fn written(reply: Value) -> StepOutcome {
    StepOutcome::Done {
        reply: StepReply::Written(reply),
    }
}
