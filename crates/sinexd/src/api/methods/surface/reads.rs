//! Typed reads under a shared deadline, with operation-specific grants and pagination.
use super::*;
use command_surface::{JsonSchema, OperationTable};
use serde::{Serialize, de::DeserializeOwned};
use sinex_commands::Status;
use sinex_protocol::{
    FetchEvents, FetchMaterial, FetchedEvent, PublicContext, PublicContextRequest,
    nats::ExecutionLookup,
    reads::{Complete, Coverage, CoverageReply, Discover, Kinds, MaterialPage, Saved},
    sql::{Sql, SqlReply},
};

/// Run `read` under the request's accepted read deadline and attach the
/// data notice; a returned cursor becomes the ready request for the next page.
pub(super) async fn answered<T: Send + 'static, F>(
    name: &'static str,
    context: &RequestContext,
    read: F,
) -> SurfaceAnswer<T>
where
    F: std::future::Future<Output = Result<(T, Option<String>)>> + Send + 'static,
{
    let (value, cursor) = match crate::request_deadline::run(name, context, read).await {
        Ok(page) => page,
        Err(error) => return SurfaceAnswer::error(error.failure()),
    };
    let answer = SurfaceAnswer::ok(value).with_note(DATA_NOTICE);
    let Some(cursor) = cursor else { return answer };
    match read_continuation(context, &context.request().arguments, Some(cursor)) {
        Ok(request) => answer.with_next("next", request),
        Err(error) => SurfaceAnswer::error(error.failure()),
    }
}

fn caller(context: &RequestContext, operation: &str) -> Result<Caller> {
    context
        .caller()
        .identity::<Caller>()
        .cloned()
        .ok_or_else(|| Error::refused(format!("{operation} needs an authenticated Sinex caller")))
}

// Authentication and argument checks can reject the request before starting
// the cancellable database work. Only SQL accepts native database errors.
type ReadFuture<R> = OperationFuture<'static, Result<(R, Option<String>)>>;
type Prepare<Q, R> = fn(Api, Q, &RequestContext) -> Result<ReadFuture<R>>;

struct Read<Q, R> {
    api: Api,
    name: &'static str,
    prepare: Prepare<Q, R>,
}

impl<Q, R> Operation for Read<Q, R>
where
    Q: Serialize + DeserializeOwned + JsonSchema + Send + 'static,
    R: Serialize + DeserializeOwned + JsonSchema + Send + 'static,
{
    type Request = Q;
    type Response = R;

    fn accepts_native_failure_code(&self, code: &str, kind: command_surface::FailureKind) -> bool {
        self.name == "sql" && sinex_store::failure::accepts_database_failure_code(code, kind)
    }

    fn execute(
        &self,
        request: Q,
        context: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<R>> {
        Box::pin(async move {
            match (self.prepare)(self.api.clone(), request, &context) {
                Ok(read) => answered(self.name, &context, read).await,
                Err(error) => SurfaceAnswer::error(error.failure()),
            }
        })
    }
}

fn read<Q, R>(table: &mut OperationTable, api: &Api, name: &'static str, prepare: Prepare<Q, R>)
where
    Read<Q, R>: Operation,
{
    table
        .bind(
            name,
            Read {
                api: api.clone(),
                name,
                prepare,
            },
        )
        .expect("read handler agrees with the declared request and reply");
}

pub(super) fn bind(table: &mut OperationTable, api: &Api) {
    table
        .bind("complete", CompleteOperation)
        .expect("completion binds its typed request");
    read::<Sql, SqlReply>(table, api, "sql", |api, request, context| {
        let caller = caller(context, "SQL")?;
        let cursor = context.request().cursor.clone();
        Ok(Box::pin(async move {
            let page = api
                .sql(&caller, request.sql, request.page_size, cursor)
                .await?;
            let next = page.page.cursor.clone();
            Ok((page, next))
        }))
    });
    read::<Status, Value>(table, api, "status", |api, request, context| {
        let caller = caller(context, "status")?;
        let progress = context.clone();
        Ok(Box::pin(async move {
            let report = move |stage: String, parts: u64| {
                progress.progress(stage, parts, None).ok();
            };
            Ok((api.status(&caller, request.brief, &report).await?, None))
        }))
    });
    for name in ["kinds", "fields"] {
        read::<Kinds, Value>(table, api, name, |api, request, context| {
            let name = &context.request().operation;
            let caller = caller(context, name)?;
            let fields = name == "fields";
            let cursor = context.request().cursor.clone();
            Ok(Box::pin(async move {
                api.kind_fields_page(&caller, request.kind, request.page_size, cursor, fields)
                    .await
            }))
        });
    }
    read::<Saved, Value>(table, api, "saved", |api, _, context| {
        let caller = caller(context, "saved")?;
        Ok(Box::pin(async move {
            let mut conn = api.acquire(&caller).await?;
            let queries = sinex_store::query::saved_records(&mut conn).await?;
            Ok((json!({ "queries": queries }), None))
        }))
    });
    read::<Discover, Value>(table, api, "discover", |api, request, _| {
        Ok(Box::pin(async move {
            Ok((api.sources_discover(request.last_plan).await?, None))
        }))
    });
    read::<Coverage, CoverageReply>(table, api, "coverage", |api, request, context| {
        let caller = caller(context, "coverage")?;
        Ok(Box::pin(async move {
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
        }))
    });
    read::<FetchEvents, Vec<FetchedEvent>>(table, api, "event_page", |api, request, context| {
        let scope = events::Scope::authenticated(context);
        Ok(Box::pin(async move {
            Ok((api.events_for(&scope?, &request.events).await?, None))
        }))
    });
    read::<ExecutionLookup, Value>(table, api, "execution", |api, request, context| {
        let scope = events::Scope::authenticated(context);
        Ok(Box::pin(async move {
            Ok((api.fetch_execution(&scope?, request).await?, None))
        }))
    });
    read::<FetchMaterial, MaterialPage>(
        table,
        api,
        "material_bytes",
        |api, mut request, context| {
            let scope = events::Scope::authenticated(context)?;
            if context.request().cursor.is_some() {
                return Err(Error::bad_value("use the returned byte offset to continue"));
            }
            // Same page size as the producer client. The next offset reaches
            // the rest even when the caller asks for a larger range.
            request.byte_budget = request
                .byte_budget
                .min(FetchMaterial::new(request.material).byte_budget);
            Ok(Box::pin(async move {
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
            }))
        },
    );
    read::<PublicContextRequest, PublicContext>(table, api, "public_context", |api, _, context| {
        if let Some(producer) = context.caller().identity::<crate::ingress::Producer>() {
            if !producer
                .requests
                .read_grants
                .get(&producer.name)
                .is_some_and(|grant| grant.public_context)
            {
                return Err(Error::refused(
                    "public context is not granted to this producer",
                ));
            }
        } else {
            caller(context, "public_context")?;
        }
        Ok(Box::pin(async move {
            let provider = api.public_context()?;
            let mut conn = api.reads.acquire().await?;
            let mut tx = conn.begin().await?;
            sinex_store::query::read_one_snapshot(&mut tx).await?;
            let policy = provider
                .snapshot(&mut tx, sinex_model::Timestamp::now())
                .await?;
            tx.commit().await?;
            Ok((policy, None))
        }))
    });
}

struct CompleteOperation;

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
