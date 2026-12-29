//! Typed requests whose read budget ends when the writer takes ownership.
use super::super::forecast::Forecast;
use super::{Api, Caller, Operation, OperationFuture, RequestContext, data, read_continuation};
use crate::{Error, Result};
use command_surface::{Answer, OperationTable, Outcome, RunnableRequest};
use serde_json::Value;
use sinex_model::event_types::duplicate::Decision;
use sinex_protocol::domain::*;

type Action<T> =
    fn(Api, Caller, T, RunnableRequest) -> OperationFuture<'static, Result<Answer<Value>>>;

struct Handler<T> {
    api: Api,
    action: Action<T>,
}

impl<T: DomainRequest> Operation for Handler<T> {
    type Request = T;
    type Response = Value;

    fn accepts_native_failure_code(&self, code: &str, kind: command_surface::FailureKind) -> bool {
        sinex_store::failure::accepts_database_failure_code(code, kind)
    }

    fn has_read_phase(&self, _: &T) -> bool {
        // The writer's queue reservation determines when cancellation stops.
        false
    }

    fn execute(&self, request: T, context: RequestContext) -> OperationFuture<'_, Answer<Value>> {
        Box::pin(async move {
            let Some(caller) = context.caller().identity::<Caller>().cloned() else {
                return Answer::error(Error::refused("a Sinex caller is required").failure());
            };
            let metadata = context.request().clone();
            let paged = page_field(T::OPERATION).is_some();
            if metadata.cursor.is_some() && !paged {
                return Answer::error(
                    Error::bad_request("this operation takes no cursor").failure(),
                );
            }
            let duration = sinex_commands::declarations().deadline(&metadata);
            let original = context.clone();
            let api = self.api.clone();
            let action = self.action;
            let result = crate::request_deadline::run(T::OPERATION, duration, async move {
                let sealed = caller.grants.split(',').any(|g| g == "sealed");
                let mut answer = action(api.clone(), caller, request, metadata).await?;
                if sealed && let Outcome::Ok(value) = &mut answer.outcome {
                    api.unseal(value).await?;
                }
                if paged
                    && let Some(cursor) = answer
                        .value()
                        .and_then(|value| value.pointer("/page/cursor"))
                        .and_then(Value::as_str)
                {
                    let next = read_continuation(
                        &context,
                        &context.request().arguments,
                        Some(cursor.to_owned()),
                    )?;
                    answer = answer.with_next("next", next);
                }
                Ok(answer)
            })
            .await;
            result.unwrap_or_else(|error| {
                Answer::error(sinex_commands::request_failure(
                    original.request(),
                    error.failure(),
                ))
            })
        })
    }
}

pub(super) fn bind(table: &mut OperationTable, api: &Api) {
    macro_rules! bind {
        ($request:ident, $method:ident, $render:path) => {
            bind!($request, |api, caller, args, _meta| api
                .$method(&caller, args)
                .await
                .map($render));
        };
        ($request:ident, |$api:ident, $caller:ident, $args:ident, $meta:ident| $body:expr) => {
            table
                .bind(
                    $request::OPERATION,
                    Handler::<$request> {
                        api: api.clone(),
                        action: |$api, $caller, $args, $meta| Box::pin(async move { $body }),
                    },
                )
                .expect("handler agrees with the declared domain request");
        };
    }
    bind!(Backup, |api, caller, args, meta| api
        .backup(&caller, args, meta.cursor)
        .await);
    bind!(Watch, |api, caller, args, meta| api
        .watch_request(&caller, args, meta.cursor)
        .await);
    bind!(ForecastIssue, |api, caller, args, meta| api
        .forecast(Forecast::Issue(args), &caller, meta.request_id)
        .await
        .map(data));
    bind!(ForecastResolve, |api, caller, args, meta| api
        .forecast(Forecast::Resolve(args), &caller, meta.request_id)
        .await
        .map(data));
    bind!(ForecastReport, |api, caller, _args, _meta| api
        .forecast_report(&caller)
        .await
        .map(data));
    bind!(Stage, |api, caller, args, _meta| api
        .stage_request(&caller, args)
        .await);
    bind!(StageList, |api, caller, args, _meta| api
        .stage_list(&caller, args.active.unwrap_or(false))
        .await);
    bind!(StageShow, |api, caller, args, _meta| api
        .stage_show(&caller, &args.operation)
        .await);
    bind!(Replay, |api, caller, args, _meta| api
        .replay_request(&caller, args)
        .await);
    bind!(Recompute, |api, caller, args, _meta| api
        .recompute_request(&caller, args)
        .await);
    bind!(Comparisons, |api, caller, args, meta| api
        .comparisons(&caller, args, meta.cursor)
        .await);
    bind!(Crawl, |api, caller, args, _meta| api
        .crawl(&caller, args.url, args.limit, args.pause.unwrap_or(2))
        .await);
    bind!(Tombstone, |api, caller, args, _meta| api
        .tombstone_request(&caller, args)
        .await);
    bind!(Resume, |api, caller, args, _meta| api
        .resume(&caller, &args.operation)
        .await);
    bind!(Same, |api, caller, args, _meta| api
        .decide_pair(&caller, Some(Decision::Same), args.a, args.b)
        .await
        .map(data));
    bind!(Distinct, |api, caller, args, _meta| api
        .decide_pair(&caller, Some(Decision::Distinct), args.a, args.b)
        .await
        .map(data));
    bind!(WithdrawDecision, |api, caller, args, _meta| api
        .decide_pair(&caller, None, args.a, args.b)
        .await
        .map(data));
    bind!(PrivacyRules, privacy_rules, Answer::ok);
    bind!(PrivacyRule, privacy_rule, Answer::ok);
    bind!(PrivacyEnd, privacy_end, Answer::ok);
    bind!(PrivacyClass, privacy_class, Answer::ok);
    bind!(PrivacyVerify, privacy_verify, Answer::ok);
    bind!(Unlock, unlock, Answer::ok);
    bind!(Lock, lock, Answer::ok);
    bind!(AnalysisCatalog, |api, _caller, _args, _meta| Ok(data(
        api.analysis_catalog()
    )));
    bind!(AnalysisRun, analysis_run, data);
    bind!(AnalysisPanel, analysis_panel, data);
    bind!(AnalysisWhy, analysis_why, data);
    bind!(Brief, brief, data);
    bind!(LibraryAdd, library_add, data);
    bind!(LibraryReleaseCopy, library_release_copy, data);
    bind!(LibraryItem, library_item, data);
    bind!(LibraryCurate, |api, caller, args, meta| api
        .library_curate(&caller, args, Some(meta.request_id))
        .await
        .map(data));
    bind!(LibraryCollection, library_collection, data);
    bind!(LibraryRank, library_rank, data);
    bind!(LibraryOpen, library_open, data);
    bind!(LibraryViewed, library_viewed, data);
    bind!(LibraryPreview, library_preview, data);
    bind!(LibraryImport, library_import, data);
}
