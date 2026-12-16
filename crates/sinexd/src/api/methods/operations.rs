//! Operations that change what is stored: the lifecycle (archive, restore,
//! tombstone, undo, resume), replay, recomputing a derivation, and the crawl.
use super::*;
use crate::writer::WriterHandle;
use crate::{Error, Result};
use sinex_model::lifecycle::{Act, Scope};
use sinex_store::query::{LifecycleUnits, Question};
use sqlx::Connection;

/// A lifecycle request's scope options, as the command table names them.
struct ScopeArgs {
    pub target: Option<String>,
    pub material: Vec<String>,
    pub run: Option<String>,
    pub source: Option<String>,
    pub since: Option<String>,
    pub until: Option<String>,
    pub operation: Option<String>,
    pub material_only: bool,
}

enum TombstoneTarget {
    Scope(Scope),
    Selection(String),
}

impl ScopeArgs {
    fn target(self, ctx: &Context) -> Result<TombstoneTarget> {
        let provided = [
            self.target.is_some(),
            !self.material.is_empty(),
            self.run.is_some(),
            self.source.is_some(),
            self.operation.is_some(),
        ];
        if provided.into_iter().filter(|given| *given).count() != 1 {
            return Err(Error::bad_request(
                "name exactly one scope: a reference or query, --material, --run, --source or --operation",
            ));
        }
        if self.source.is_none()
            && (self.since.is_some() || self.until.is_some() || self.material_only)
        {
            return Err(Error::bad_request(
                "--since, --until and --material-only narrow --source",
            ));
        }
        let scope = if !self.material.is_empty() {
            Scope::Materials {
                materials: self
                    .material
                    .iter()
                    .map(|material| uuid("material", material).map(sinex_model::MaterialId))
                    .collect::<Result<_>>()?,
            }
        } else if let Some(run) = &self.run {
            Scope::Run {
                run: RunId(uuid("run", run)?),
            }
        } else if let Some(operation) = &self.operation {
            Scope::Operation {
                operation: OperationId(uuid("operation", operation)?),
            }
        } else if let Some(source) = self.source {
            let after = self
                .since
                .as_deref()
                .map(|text| timestamp(ctx, "since", text))
                .transpose()?;
            let before = self
                .until
                .as_deref()
                .map(|text| timestamp(ctx, "until", text))
                .transpose()?;
            if self.material_only {
                let declaration = sinex_sources::sources::sinnix_lake::lake_source(&source)
                    .filter(|source| source.material_only.is_some())
                    .ok_or_else(|| {
                        Error::bad_request("the source declares no material-only rule")
                    })?;
                Scope::MaterialOnly {
                    source,
                    parser_version: declaration.spec.parser_version,
                    after,
                    before,
                }
            } else {
                Scope::Source {
                    source,
                    after,
                    before,
                }
            }
        } else {
            return Ok(TombstoneTarget::Selection(
                self.target.expect("one scope was given"),
            ));
        };
        Ok(TombstoneTarget::Scope(scope))
    }
}

fn uuid(what: &str, text: &str) -> Result<uuid::Uuid> {
    uuid::Uuid::parse_str(text).map_err(|e| Error::bad_value(format!("{what} {text}: {e}")))
}

impl Api {
    pub(super) async fn tombstone_request(
        &self,
        caller: &Caller,
        request: Request,
    ) -> Result<Reply> {
        let Request::Tombstone {
            material_only,
            target,
            material,
            run,
            source,
            since,
            until,
            operation,
            dry_run,
        } = request
        else {
            unreachable!("tombstone request")
        };
        let target = ScopeArgs {
            target,
            material,
            run,
            source,
            since,
            until,
            operation,
            material_only,
        }
        .target(&self.context())?;
        let writer = self.writer()?;
        let mut conn = self.acquire(caller).await?;
        let operation = match target {
            TombstoneTarget::Scope(scope) => {
                sinex_store::lifecycle::begin(&mut conn, Act::Tombstone, caller.actor, scope)
                    .await?
            }
            TombstoneTarget::Selection(text) => {
                let (scope, position) = if let Ok(reference) = query::parse_reference(&text) {
                    let mut snapshot = conn.begin().await?;
                    sinex_store::query::read_one_snapshot(&mut snapshot).await?;
                    let (events, position) =
                        sinex_store::query::resolve_events(&mut snapshot, &[reference]).await?;
                    snapshot.commit().await?;
                    (
                        Scope::Events {
                            events,
                            query: None,
                        },
                        position,
                    )
                } else {
                    let (_, population) = Question::select_lifecycle(
                        &mut conn,
                        &text,
                        &self.context(),
                        LifecycleUnits::Events,
                    )
                    .await
                    .map_err(|error| match error {
                        sinex_store::Error::Query(error) => Error::from(error).in_query(&text),
                        other => other.into(),
                    })?;
                    let Scope::Events { mut events, .. } = population.scope else {
                        return Err(Error::internal("tombstone query needs event subjects"));
                    };
                    events.sort_unstable_by_key(|event| event.0);
                    events.dedup();
                    (
                        Scope::Events {
                            events,
                            query: Some(text),
                        },
                        population.position,
                    )
                };
                sinex_store::lifecycle::begin_at(Act::Tombstone, caller.actor, scope, position)?
            }
        };
        Ok(
            crate::lifecycle::run_operation(
                &mut conn,
                writer,
                &operation,
                dry_run.unwrap_or(false),
            )
            .await?
            .reply(),
        )
    }

    pub(super) async fn replay_request(&self, caller: &Caller, request: Request) -> Result<Reply> {
        let Request::Replay {
            sealed,
            material,
            binding,
            kind,
            since,
            until,
            dry_run,
            every_change,
            batch_events,
        } = request
        else {
            unreachable!("replay request");
        };
        if batch_events == Some(0) {
            return Err(Error::bad_request(
                "--batch-events needs at least one reading per batch",
            ));
        }
        let context = self.context();
        let scope = crate::replay::Scope {
            materials: material
                .iter()
                .map(|material| uuid("material", material))
                .collect::<Result<_>>()?,
            binding,
            event_types: (!kind.is_empty()).then_some(kind),
            from: since
                .as_deref()
                .map(|text| timestamp(&context, "since", text))
                .transpose()?,
            until: until
                .as_deref()
                .map(|text| timestamp(&context, "until", text))
                .transpose()?,
            batch_events,
        };
        self.replay(
            caller,
            crate::replay::Options {
                scope,
                compare: dry_run.unwrap_or(false),
                resume: None,
                actor: caller.actor.to_owned(),
                unlock: None,
            },
            every_change.unwrap_or(false),
            sealed.unwrap_or(false),
        )
        .await
    }

    pub(super) async fn recompute_request(
        &self,
        caller: &Caller,
        request: Request,
    ) -> Result<Reply> {
        let Request::Recompute {
            derivation,
            compare,
            switch,
            since,
            until,
            examples,
        } = request
        else {
            unreachable!("recompute request");
        };
        let context = self.context();
        let since = since
            .as_deref()
            .map(|text| timestamp(&context, "since", text))
            .transpose()?;
        let until = until
            .as_deref()
            .map(|text| timestamp(&context, "until", text))
            .transpose()?;
        let range = (since.is_some() || until.is_some()).then(|| {
            (
                since.unwrap_or(sinex_model::Timestamp(time::OffsetDateTime::UNIX_EPOCH)),
                until.unwrap_or_else(sinex_model::Timestamp::now),
            )
        });
        self.recompute(
            caller,
            &derivation,
            compare.unwrap_or(false),
            switch,
            range,
            usize::try_from(examples.unwrap_or(5)).unwrap_or(usize::MAX),
        )
        .await
    }

    pub(super) async fn comparisons(&self, caller: &Caller, request: Request) -> Result<Reply> {
        let Request::Comparisons {
            derivation,
            page_size,
            cursor,
        } = request
        else {
            unreachable!("comparisons request");
        };
        let page_size = i64::try_from(page_size.unwrap_or(50)).unwrap_or(i64::MAX);
        if page_size == 0 {
            return Err(Error::bad_value("page size must be positive"));
        }
        let before = cursor
            .as_deref()
            .map(str::parse::<i64>)
            .transpose()
            .map_err(Error::bad_value)?;
        let mut conn = self.acquire(caller).await?;
        let mut kept = sinex_store::derivations::comparisons(
            &mut conn,
            derivation.as_deref(),
            page_size.saturating_add(1),
            before,
        )
        .await?;
        let has_more = kept.len() as u64 > page_size as u64;
        kept.truncate(usize::try_from(page_size).unwrap_or(usize::MAX));
        let cursor = if has_more {
            kept.last().map(|row| row.id.to_string())
        } else {
            None
        };
        let rows: Vec<Value> = kept.into_iter().map(|comparison| json!({
            "id": comparison.id, "derivation": comparison.derivation, "version": comparison.version,
            "context": comparison.context, "since": comparison.range.and_then(|range| range.0),
            "until": comparison.range.and_then(|range| range.1), "made_at": comparison.made_at,
            "keys": comparison.keys, "unchanged": comparison.unchanged, "added": comparison.added,
            "changed": comparison.changed, "removed": comparison.removed, "examples": comparison.examples,
        })).collect();
        Ok(Reply::Ok {
            result: json!({ "total": rows.len(), "rows": rows, "page": { "cursor": cursor } }),
        })
    }

    pub(super) async fn stage_request(&self, caller: &Caller, request: Request) -> Result<Reply> {
        let Request::Stage {
            path,
            parser,
            account,
            export_date,
            follow,
            batch_events,
        } = request
        else {
            unreachable!("stage request");
        };
        self.stage(
            caller,
            &path,
            &parser,
            account,
            export_date,
            follow.unwrap_or(false),
            batch_events,
        )
        .await
    }

    pub(super) async fn stage_list(&self, caller: &Caller, active: bool) -> Result<Reply> {
        let mut conn = self.acquire(caller).await?;
        let stages = sinex_store::stages::list(&mut conn, active).await?;
        Ok(Reply::Ok {
            result: json!({ "stages": stages }),
        })
    }

    /// The writer, which only `sinexd run` holds.
    pub(in crate::api) fn writer(&self) -> Result<&WriterHandle> {
        self.writer.as_ref().ok_or_else(Error::no_writer)
    }

    /// Continue an operation from its saved position: a lifecycle operation
    /// or a replay.
    pub(super) async fn resume(&self, caller: &Caller, operation: &str) -> Result<Reply> {
        let operation = OperationId(uuid("operation", operation)?);
        let writer = self.writer()?;
        let mut conn = self.acquire(caller).await?;
        let kind = sinex_store::lifecycle::operation_kind(&mut conn, operation).await?;
        match kind.as_deref() {
            None => Err(Error::not_found(format!("no operation {}", operation.0))),
            Some(sinex_store::stages::KIND) => {
                drop(conn);
                self.resume_stage(caller, operation).await
            }
            Some("replay") => {
                // A replay started with the unlock reads sealed materials; its
                // resume needs the same authority, checked again now.
                let sealed = sinex_store::replay::scope_of(&mut conn, operation)
                    .await?
                    .is_some_and(|scope| scope["sealed"] == serde_json::Value::Bool(true));
                drop(conn);
                self.replay(
                    caller,
                    crate::replay::Options {
                        scope: crate::replay::Scope::default(),
                        compare: false,
                        resume: Some(operation),
                        actor: caller.actor.to_string(),
                        unlock: None,
                    },
                    false,
                    sealed,
                )
                .await
            }
            Some("tombstone") if caller.actor != "operator" => {
                Err(Error::refused("only the operator can continue a tombstone"))
            }
            Some(kind) => {
                let grants = matches!(kind, "archive" | "restore" | "undo")
                    .then_some(caller.grants.as_str());
                Ok(
                    crate::lifecycle::resume(&mut conn, writer, operation, grants)
                        .await?
                        .reply(),
                )
            }
        }
    }

    pub(super) async fn replay(
        &self,
        caller: &Caller,
        mut o: crate::replay::Options,
        all: bool,
        sealed: bool,
    ) -> Result<Reply> {
        if sealed {
            if caller.actor != "operator" || !caller.grants.split(',').any(|g| g == "sealed") {
                return Err(Error::refused(
                    "sealed replay needs the operator unlock and --sealed: run `sinexctl unlock IDENTITY_FILE` first",
                ));
            }
            let unlock = self.unlock.lock().await;
            let session = unlock
                .as_ref()
                .ok_or_else(|| Error::refused("sealed replay needs an operator unlock: run `sinexctl unlock IDENTITY_FILE` first"))?;
            session.unlock.check()?;
            o.unlock = Some(session.unlock.clone());
        }
        let writer = self.writer()?;
        let mut conn = self.acquire(caller).await?;
        let compare = o.compare;
        let report = crate::replay::run(&mut conn, &self.blobs, writer, o).await?;
        Ok(Reply::Ok {
            result: report.to_json(compare, all),
        })
    }

    pub(super) async fn recompute(
        &self,
        caller: &Caller,
        derivation: &str,
        compare: bool,
        switch: Option<i64>,
        range: Option<(sinex_model::Timestamp, sinex_model::Timestamp)>,
        examples: usize,
    ) -> Result<Reply> {
        let writer = self.writer()?;
        let conn = self.acquire(caller).await?;
        let mut driver = crate::derivation_runner::DerivationRunner::for_one(
            conn,
            writer.clone(),
            derivation,
            &self.host,
            &self.derivations,
            sinex_model::time_settings::TimeSettings::from_parts(self.zone.clone(), self.day_start),
            crate::build_identity::current()?,
        )
        .await?
        .with_blobs(self.blobs.clone());
        let result = if let Some(comparison) = switch {
            if compare || range.is_some() {
                Err(Error::bad_request(
                    "switch requires a comparison ID and no compare or range options",
                ))
            } else {
                driver.switch(derivation, comparison, caller.actor).await
                    .map(|count| json!({"derivation": derivation, "comparison": comparison, "keys_marked": count}))
            }
        } else if compare {
            driver
                .compare(derivation, range, examples)
                .await
                .map(|cmp| json!({ "comparison": cmp.id, "summary": cmp.to_string() }))
        } else {
            driver.recompute_all(derivation, range).await.map(|r| {
                json!({
                    "derivation": derivation,
                    "keys_marked": r.keys_marked,
                    "inputs_read": r.inputs_read,
                })
            })
        };
        let ended = driver.end_runs().await;
        let result = result?;
        ended?;
        Ok(Reply::Ok { result })
    }

    pub(super) async fn crawl(
        &self,
        caller: &Caller,
        urls: Vec<String>,
        limit: Option<u64>,
        pause: u64,
    ) -> Result<Reply> {
        let writer = self.writer()?;
        let mut conn = self.acquire(caller).await?;
        let totals = crate::crawl::run(
            &mut conn,
            &self.blobs,
            writer,
            &self.host,
            urls,
            limit.map(|l| usize::try_from(l).unwrap_or(usize::MAX)),
            std::time::Duration::from_secs(pause),
        )
        .await?;
        Ok(Reply::Ok {
            result: json!({ "crawl": totals.to_json() }),
        })
    }
}

impl Api {
    /// Stage `paths`, each with the parser named for it or recognised by
    /// detection, in the background; with `follow`, answer when it ends.
    #[expect(
        clippy::too_many_arguments,
        reason = "Keep stage options aligned with the public command fields before building the validated plan"
    )]
    pub(super) async fn stage(
        &self,
        caller: &Caller,
        paths: &[String],
        parsers: &[String],
        account: Option<String>,
        export_date: Option<String>,
        follow: bool,
        batch_events: Option<u64>,
    ) -> Result<Reply> {
        let items = crate::stage::items(paths, parsers)?;
        if let Some(date) = &export_date {
            sinex_source_core::binding::export_order(date).map_err(Error::bad_request)?;
        }
        if batch_events == Some(0) {
            return Err(Error::bad_request(
                "--batch-events needs at least one reading per batch",
            ));
        }
        let request = crate::stage::Request {
            items,
            account,
            export_date,
            host: self.host.clone(),
            zone: self.zone.iana_name().map(str::to_owned),
            batch_events,
        };
        self.start_stage(caller, OperationId::new(), request, false, follow)
            .await
    }

    /// Read a stage that did not end again, from its recorded plan, its
    /// saved progress and its bindings' cursors, and answer when it ends.
    async fn resume_stage(&self, caller: &Caller, operation: OperationId) -> Result<Reply> {
        let mut conn = self.acquire(caller).await?;
        let stored = sinex_store::stages::show(&mut conn, operation)
            .await?
            .ok_or_else(|| Error::not_found(format!("no stage operation {}", operation.0)))?;
        drop(conn);
        if stored.result == Some(sinex_model::lifecycle::OperationResult::Ok) {
            return Err(Error::conflict(format!(
                "stage {} already ended ok",
                operation.0
            )));
        }
        let request = crate::stage::Request::from_scope(&stored.scope)?;
        self.start_stage(caller, operation, request, true, true)
            .await
    }

    /// Plan and claim the stage, then read in a task of its own.
    async fn start_stage(
        &self,
        caller: &Caller,
        operation: OperationId,
        request: crate::stage::Request,
        resume: bool,
        follow: bool,
    ) -> Result<Reply> {
        let writer = self.writer()?.clone();
        let planned = request.clone();
        let config = self.source_config.clone();
        let host = self.host.clone();
        // The operator's token stages any path the daemon can read; an
        // agent's only under the declared and configured roots.
        let operator = caller.actor == "operator";
        let (plan, confine) = tokio::task::spawn_blocking(move || {
            let confine = if operator {
                None
            } else {
                Some(config.agent_stage_roots(&host)?)
            };
            let plan = match &confine {
                Some(roots) => planned.plan_within(roots)?,
                None => planned.plan()?,
            };
            crate::stage::not_continuous(&plan, &crate::binding_runner::plan(&config, &host)?)?;
            Ok::<_, Error>((plan, confine))
        })
        .await??;
        let claim = crate::stage::Claim::take(&self.running_stages, operation, &plan)?;
        let unlock = if caller.actor == "operator" {
            self.unlock
                .lock()
                .await
                .as_ref()
                .filter(|session| session.unlock.check().is_ok())
                .map(|session| session.unlock.clone())
        } else {
            None
        };
        let reads = self.reads.clone();
        let blobs = self.blobs.clone();
        let stop = self.stop.clone();
        let actor = caller.actor.to_owned();
        let (begun, started) = tokio::sync::oneshot::channel();
        crate::request_deadline::admit()?;
        let task = tokio::spawn(async move {
            let _claim = claim;
            let mut conn = reads.acquire().await?;
            let mut staging = crate::stage::Staging {
                confine,
                read_conn: &mut conn,
                blobs: &blobs,
                writer: &writer,
                access: crate::material_access::Access {
                    recipient: writer.class_recipient.as_deref(),
                    unlock: unlock.as_ref(),
                },
                stop,
            };
            let outcome = if resume {
                staging.resume(operation, &request, plan, begun).await
            } else {
                staging.run(operation, &actor, &request, plan, begun).await
            };
            match &outcome {
                Ok(report) if !report.failures.is_empty() => {
                    eprintln!(
                        "<3>sinexd: stage {} stopped early: {}",
                        operation.0,
                        report.failures.join("; ")
                    );
                }
                Err(error) => eprintln!("<3>sinexd: stage {} failed: {error}", operation.0),
                _ => {}
            }
            outcome
        });
        if !follow && let Ok(started) = started.await {
            return Ok(Reply::Ok {
                result: serde_json::to_value(started).expect("stage report serializes"),
            });
        }
        let outcome = task.await??;
        let result = serde_json::to_value(&outcome).expect("stage report serializes");
        if outcome.failures.is_empty() {
            return Ok(Reply::Ok { result });
        }
        let reason = format!(
            "stage {} stopped early; `resume {}` reads it again once the cause is cleared: {}",
            outcome.operation.0,
            outcome.operation.0,
            outcome.failures.join("; ")
        );
        Ok(Reply::StoppedEarly {
            failure: sinex_protocol::stopped_early(command_surface::Failure::new(
                command_surface::FailureKind::Io,
                reason,
            )),
            result,
        })
    }

    pub(super) async fn stage_show(&self, caller: &Caller, operation: &str) -> Result<Reply> {
        let operation = OperationId(uuid("operation", operation)?);
        let mut conn = self.acquire(caller).await?;
        let stage = sinex_store::stages::show(&mut conn, operation)
            .await?
            .ok_or_else(|| Error::not_found(format!("no stage operation {}", operation.0)))?;
        Ok(Reply::Ok {
            result: json!(stage),
        })
    }
}
