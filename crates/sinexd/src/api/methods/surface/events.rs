//! A caller's authenticated scope is independent of the request arguments.
use super::*;
use crate::ingress::{
    Producer,
    fetch::{Grants, denied, missing, unavailable},
};
use sinex_model::{Class, DbCheck, EventId};
use sinex_protocol::{
    FetchEvents, FetchRefusal as Refusal, FetchRefusalKind, FetchedEvent, nats::ExecutionLookup,
};
use std::collections::BTreeMap;

type ReadResult<T> = Result<T, sinex_protocol::FetchRefusal>;

pub(crate) enum Scope {
    Producer(Box<Grants>),
    Client(Caller),
}

impl Scope {
    pub(crate) fn authenticated(context: &RequestContext) -> Result<Self> {
        if let Some(producer) = context.caller().identity::<Producer>() {
            return producer
                .requests
                .grants(&producer.name)
                .cloned()
                .map(Box::new)
                .map(Self::Producer)
                .map_err(|refusal| Error::refused(refusal.reason));
        }
        context
            .caller()
            .identity::<Caller>()
            .cloned()
            .map(Self::Client)
            .ok_or_else(|| Error::refused("an authenticated reader is required"))
    }

    pub(crate) fn kind(&self, name: &str) -> bool {
        match self {
            Self::Producer(grant) => grant.kind(name),
            Self::Client(_) => true,
        }
    }

    pub(crate) fn class(&self, class: Class) -> bool {
        match self {
            Self::Producer(grant) => grant.class(class),
            Self::Client(caller) => {
                class == Class::Open
                    || caller
                        .grants
                        .split(',')
                        .any(|name| name == sinex_store::privacy::class_name(class))
            }
        }
    }

    pub(crate) fn classes(&self) -> String {
        match self {
            Self::Producer(grant) => grant
                .classes
                .iter()
                .copied()
                .map(sinex_store::privacy::class_name)
                .collect::<Vec<_>>()
                .join(","),
            Self::Client(caller) => caller.grants.clone(),
        }
    }
}

pub(super) struct EventPage(pub Api);
impl Operation for EventPage {
    type Request = FetchEvents;
    type Response = Vec<FetchedEvent>;
    fn execute(
        &self,
        request: Self::Request,
        context: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<Self::Response>> {
        Box::pin(async move {
            let api = self.0.clone();
            let scope = Scope::authenticated(&context);
            reads::answered(
                "event_page",
                &context,
                &context.request().arguments,
                async move {
                    let events = api.events_for(&scope?, &request.events).await?;
                    Ok((events, None))
                },
            )
            .await
        })
    }
}

pub(super) struct Execution(pub Api);
impl Operation for Execution {
    type Request = ExecutionLookup;
    type Response = Value;
    fn execute(
        &self,
        request: Self::Request,
        context: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<Value>> {
        Box::pin(async move {
            let api = self.0.clone();
            let scope = Scope::authenticated(&context);
            reads::answered(
                "execution",
                &context,
                &context.request().arguments,
                async move {
                    let result = api.fetch_execution(&scope?, request).await?;
                    Ok((result, None))
                },
            )
            .await
        })
    }
}

impl Api {
    async fn fetch_execution(&self, grant: &Scope, request: ExecutionLookup) -> Result<Value> {
        use sinex_commands::execution::{KINDS, MAX_OBSERVATIONS, SOURCE, project};
        use sinex_store::query;
        if !grant.class(Class::Guarded) || !KINDS.iter().all(|kind| grant.kind(kind)) {
            return Err(Error::refused(
                "execution reads require access to guarded command and terminal observations",
            ));
        }
        if request.execution.get_version_num() != 7 || request.as_of.is_some_and(|cut| cut < 0) {
            return Err(Error::bad_value(
                "expected an execution UUIDv7 and a nonnegative read position",
            ));
        }
        let mut connection = self.reads.acquire().await?;
        let mut tx = connection.begin().await?;
        query::read_one_snapshot(&mut tx).await?;
        let head = query::current_seq(&mut tx).await?;
        let position = request.as_of.unwrap_or(head);
        if position > head {
            return Err(Error::bad_value(
                "read position is outside the known archive",
            ));
        }
        let rows = query::guarded_payload_matches(
            &mut tx,
            SOURCE,
            &KINDS.map(str::to_owned),
            &serde_json::json!({"execution": request.execution}),
            position,
            i64::from(MAX_OBSERVATIONS) + 1,
        )
        .await?;
        let excluded = request.as_of.is_none()
            && rows.is_empty()
            && query::source_excluded(&mut tx, SOURCE).await?;
        Ok(project(
            request.execution,
            position,
            &rows,
            rows.len() > MAX_OBSERVATIONS as usize,
            excluded.then_some("excluded"),
            request.include_contents,
        ))
    }
    /// Read a page of events at one snapshot. A refusal of the whole page
    /// means the caller has no read grant or the store is unavailable; each
    /// event the grant does not allow is refused on its own.
    async fn events_for(&self, grant: &Scope, ids: &[EventId]) -> Result<Vec<FetchedEvent>> {
        let mut connection = self.reads.acquire().await?;
        let mut conn = connection.begin().await?;
        sinex_store::query::read_one_snapshot(&mut conn).await?;
        let requested = ids.iter().map(|id| id.0).collect::<Vec<_>>();
        let erased = sinex_store::commit_log::erased_readings(&mut conn, &requested).await?;
        let outputs = sinex_store::producer_reads::event_outputs(&mut conn, &requested).await?;
        let classes = grant.classes();
        sinex_store::query::set_grants(&mut conn, &classes).await?;
        let mut answers = BTreeMap::new();
        let mut readable = Vec::new();
        for &id in ids {
            let answer = if let Some(erased) = erased.get(&id.0) {
                Some(erasure(grant, id, erased))
            } else if let Some(output) = outputs.get(&id.0) {
                match Class::from_db(&output.class) {
                    None => Some(Err(unavailable(format!(
                        "unknown event class {:?}",
                        output.class
                    )))),
                    Some(class) if !grant.kind(&output.kind) || !grant.class(class) => {
                        Some(Err(denied()))
                    }
                    Some(Class::Sealed) => Some(Err(Refusal {
                        kind: FetchRefusalKind::Locked,
                        reason: "sealed producer reads require an operator unlock".into(),
                    })),
                    Some(_) => {
                        readable.push(id.0);
                        None
                    }
                }
            } else {
                Some(Err(missing()))
            };
            if let Some(answer) = answer {
                answers.insert(id, answer);
            }
        }
        let rows = sinex_store::confirmed::rows(&mut conn, &readable).await?;
        let built: BTreeMap<_, _> = crate::confirmed_event::build(&mut conn, rows)
            .await?
            .into_iter()
            .map(|event| (event.id, event))
            .collect();
        Ok(ids
            .iter()
            .map(|&id| {
                let answer = match answers.get(&id) {
                    Some(answer) => answer.clone(),
                    None => built
                        .get(&id)
                        .map(|event| FetchedEvent::Event(Box::new(event.clone())))
                        .ok_or_else(missing),
                };
                answer.unwrap_or_else(|refusal| FetchedEvent::Refused { event: id, refusal })
            })
            .collect())
    }
}
fn erasure(
    grant: &Scope,
    id: EventId,
    erased: &sinex_store::commit_log::ErasedReading,
) -> ReadResult<FetchedEvent> {
    if !grant.kind(&erased.event_type) {
        return Err(denied());
    }
    let class = erased.class.as_deref().ok_or_else(|| {
        unavailable("erased event has unknown historical class; confirmed history has a gap")
    })?;
    let class = Class::from_db(class).ok_or_else(|| unavailable("unknown erased event class"))?;
    if !grant.class(class) {
        return Err(denied());
    }
    let (Some(commit_seq), Some(original_commit_seq)) =
        (erased.commit_seq, erased.original_commit_seq)
    else {
        return Err(unavailable(
            "erased event has unknown historical positions; confirmed history has a gap",
        ));
    };
    Ok(FetchedEvent::Erased(sinex_protocol::ErasedEvent {
        event: id,
        commit_seq,
        original_commit_seq,
    }))
}
