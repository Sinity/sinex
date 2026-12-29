//! SQL, status, declaration, saved-question, completion, coverage and discovery reads.
use super::*;
use sinex_commands::Status;
use sinex_protocol::reads::{Complete, Coverage, CoverageReply, Discover, Kinds, Saved};

/// Run `read` under the request's accepted read deadline and attach the
/// data notice; a returned cursor becomes the ready request for the next page.
pub(super) async fn answered<T: Send + 'static, F>(
    name: &'static str,
    context: &RequestContext,
    arguments: &Value,
    read: F,
) -> SurfaceAnswer<T>
where
    F: std::future::Future<Output = Result<(T, Option<String>)>> + Send + 'static,
{
    match crate::request_deadline::run(name, context, read).await {
        Ok((value, cursor)) => {
            let mut answer = SurfaceAnswer::ok(value);
            answer
                .envelope
                .notes
                .push(sinex_protocol::DATA_NOTICE.into());
            if let Some(cursor) = cursor {
                match read_continuation(context, arguments, Some(cursor)) {
                    Ok(request) => answer.envelope.next.push(command_surface::Next {
                        label: "next".into(),
                        request,
                    }),
                    Err(error) => return SurfaceAnswer::error(error.failure()),
                }
            }
            answer
        }
        Err(error) => SurfaceAnswer::error(error.failure()),
    }
}

fn caller(context: &RequestContext, operation: &str) -> std::result::Result<Caller, Error> {
    context
        .caller()
        .identity::<Caller>()
        .cloned()
        .ok_or_else(|| Error::refused(format!("{operation} needs an authenticated Sinex caller")))
}

pub(super) struct SqlOperation(pub Api);

impl Operation for SqlOperation {
    type Request = sinex_protocol::sql::Sql;
    type Response = sinex_protocol::sql::SqlReply;

    fn accepts_native_failure_code(&self, code: &str, kind: command_surface::FailureKind) -> bool {
        sinex_store::failure::accepts_database_failure_code(code, kind)
    }

    fn execute(
        &self,
        request: Self::Request,
        context: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<Self::Response>> {
        Box::pin(async move {
            let caller = match caller(&context, "SQL") {
                Ok(caller) => caller,
                Err(error) => return SurfaceAnswer::error(error.failure()),
            };
            let api = self.0.clone();
            let cursor = context.request().cursor.clone();
            answered("sql", &context, &context.request().arguments, async move {
                let page = api
                    .sql(&caller, request.sql, request.page_size, cursor)
                    .await?;
                let next = page.page.cursor.clone();
                Ok((page, next))
            })
            .await
        })
    }
}

pub(super) struct StatusOperation(pub Api);

impl Operation for StatusOperation {
    type Request = Status;
    type Response = Value;

    fn execute(
        &self,
        request: Status,
        context: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<Value>> {
        Box::pin(async move {
            let caller = match caller(&context, "status") {
                Ok(caller) => caller,
                Err(error) => return SurfaceAnswer::error(error.failure()),
            };
            let api = self.0.clone();
            let progress = context.clone();
            answered("status", &context, &Value::Null, async move {
                // The enclosing deadline cancels the read. Report which parts
                // were still outstanding so its timeout can name them.
                let report = move |stage: String, parts: u64| {
                    progress.progress(stage, parts, None).ok();
                };
                Ok((api.status(&caller, request.brief, &report).await?, None))
            })
            .await
        })
    }
}

/// `kinds` lists declarations; `fields` lists the fields they declare.
pub(super) struct KindsOperation {
    pub api: Api,
    pub fields: bool,
}

impl Operation for KindsOperation {
    type Request = Kinds;
    type Response = Value;
    fn execute(
        &self,
        request: Kinds,
        context: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<Value>> {
        Box::pin(async move {
            let name = if self.fields { "fields" } else { "kinds" };
            let caller = match caller(&context, name) {
                Ok(caller) => caller,
                Err(error) => return SurfaceAnswer::error(error.failure()),
            };
            let arguments = context.request().arguments.clone();
            let cursor = context.request().cursor.clone();
            let api = self.api.clone();
            let fields = self.fields;
            answered(name, &context, &arguments, async move {
                let mut page = api
                    .kind_fields_page(&caller, request.kind, request.page_size, cursor, fields)
                    .await?;
                let cursor = page
                    .as_object_mut()
                    .and_then(|page| page.remove("cursor"))
                    .and_then(|cursor| cursor.as_str().map(str::to_owned));
                Ok((page, cursor))
            })
            .await
        })
    }
}

pub(super) struct SavedOperation(pub Api);

impl Operation for SavedOperation {
    type Request = Saved;
    type Response = Value;
    fn execute(
        &self,
        _: Saved,
        context: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<Value>> {
        Box::pin(async move {
            let caller = match caller(&context, "saved") {
                Ok(caller) => caller,
                Err(error) => return SurfaceAnswer::error(error.failure()),
            };
            let api = self.0.clone();
            answered("saved", &context, &Value::Null, async move {
                let mut conn = api.acquire(&caller).await?;
                let queries = sinex_store::query::saved_records(&mut conn).await?;
                Ok((json!({ "queries": queries }), None))
            })
            .await
        })
    }
}

pub(super) struct CompleteOperation;

impl Operation for CompleteOperation {
    type Request = Complete;
    type Response = Value;
    fn execute(
        &self,
        request: Complete,
        _: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<Value>> {
        Box::pin(
            async move { SurfaceAnswer::ok(json!({ "fields": query::complete(&request.query) })) },
        )
    }
}

pub(super) struct DiscoverOperation(pub Api);

impl Operation for DiscoverOperation {
    type Request = Discover;
    type Response = Value;
    fn execute(
        &self,
        request: Discover,
        context: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<Value>> {
        Box::pin(async move {
            let api = self.0.clone();
            answered("discover", &context, &Value::Null, async move {
                Ok((api.sources_discover(request.last_plan).await?, None))
            })
            .await
        })
    }
}

pub(super) struct CoverageOperation(pub Api);

impl Operation for CoverageOperation {
    type Request = Coverage;
    type Response = CoverageReply;
    fn execute(
        &self,
        request: Coverage,
        context: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<CoverageReply>> {
        Box::pin(async move {
            let caller = match caller(&context, "coverage") {
                Ok(caller) => caller,
                Err(error) => return SurfaceAnswer::error(error.failure()),
            };
            let api = self.0.clone();
            answered("coverage", &context, &Value::Null, async move {
                let day = |s: &str| {
                    s.parse::<jiff::civil::Date>().map_err(|error| {
                        Error::bad_value(format!(
                            "expected a logical day like 2026-09-14, got {s}: {error}"
                        ))
                    })
                };
                let first = day(&request.first)?;
                let last = day(&request.last)?;
                if first > last {
                    return Err(Error::bad_value(
                        "the first coverage day must not follow the last",
                    ));
                }
                let ctx = api.context();
                let settings =
                    sinex_model::time_settings::TimeSettings::from_parts(ctx.zone, ctx.day_start)?;
                let mut conn = api.acquire(&caller).await?;
                let mut tx = conn.begin().await?;
                sinex_store::query::read_one_snapshot(&mut tx).await?;
                let reply = crate::gaps::gaps(
                    &mut tx,
                    &settings,
                    request.source.as_deref(),
                    first,
                    last,
                    ctx.now,
                )
                .await?;
                tx.commit().await?;
                Ok((reply, None))
            })
            .await
        })
    }
}

pub(super) struct MaterialBytes(pub Api);
impl Operation for MaterialBytes {
    type Request = sinex_protocol::FetchMaterial;
    type Response = sinex_protocol::reads::MaterialPage;
    fn execute(
        &self,
        mut request: Self::Request,
        context: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<Self::Response>> {
        Box::pin(async move {
            let scope = match events::Scope::authenticated(&context) {
                Ok(caller) => caller,
                Err(error) => return SurfaceAnswer::error(error.failure()),
            };
            if context.request().cursor.is_some() {
                return SurfaceAnswer::error(
                    Error::bad_value("use the returned byte offset to continue").failure(),
                );
            }
            let api = self.0.clone();
            let arguments = context.request().arguments.clone();
            // Same page size as the producer client. The next offset reaches
            // the rest even when the caller asks for a larger range.
            request.byte_budget = request
                .byte_budget
                .min(sinex_protocol::FetchMaterial::new(request.material).byte_budget);
            answered("material_bytes", &context, &arguments, async move {
                use sinex_protocol::FetchRefusalKind as Kind;
                let mut conn = crate::request_deadline::acquire(&api.reads).await?;
                sinex_store::query::set_grants(&mut conn, &scope.classes()).await?;
                let mut tx = conn.begin().await?;
                sinex_store::query::read_one_snapshot(&mut tx).await?;
                let page =
                    crate::material_access::read::page(&mut tx, &api.blobs, &request, &scope)
                        .await
                        .map_err(|failure| match failure.kind {
                            Kind::Invalid => Error::bad_value(failure.reason),
                            Kind::Missing => Error::not_found(failure.reason),
                            Kind::Denied => Error::refused(failure.reason),
                            Kind::Locked => Error::from(
                                command_surface::Failure::new(
                                    command_surface::FailureKind::Refused,
                                    failure.reason,
                                )
                                .with_code("material_locked"),
                            ),
                            Kind::Unavailable => {
                                Error::new(command_surface::FailureKind::NotRunning, failure.reason)
                            }
                        })?;
                tx.commit().await?;
                Ok((page, None))
            })
            .await
        })
    }
}

pub(super) struct PublicContext(pub Api);
impl Operation for PublicContext {
    type Request = sinex_protocol::PublicContextRequest;
    type Response = sinex_protocol::PublicContext;

    fn execute(
        &self,
        sinex_protocol::PublicContextRequest {}: Self::Request,
        context: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<Self::Response>> {
        Box::pin(async move {
            let api = self.0.clone();
            if let Some(producer) = context.caller().identity::<crate::ingress::Producer>() {
                if !producer
                    .requests
                    .read_grants
                    .get(&producer.name)
                    .is_some_and(|grant| grant.public_context)
                {
                    return SurfaceAnswer::error(
                        Error::refused("public context is not granted to this producer").failure(),
                    );
                }
            } else if let Err(error) = caller(&context, "public_context") {
                return SurfaceAnswer::error(error.failure());
            }
            answered(
                "public_context",
                &context,
                &context.request().arguments,
                async move {
                    let provider = api.public_context()?;
                    let mut conn = api.reads.acquire().await?;
                    let mut tx = conn.begin().await?;
                    sinex_store::query::read_one_snapshot(&mut tx).await?;
                    let policy = provider
                        .snapshot(&mut tx, sinex_model::Timestamp::now())
                        .await?;
                    tx.commit().await?;
                    Ok((policy, None))
                },
            )
            .await
        })
    }
}
