//! Running queries: the language compiled to SQL, provenance walks, recall,
//! `show`, and read-only SQL. Each page uses one read-only repeatable snapshot.
//! Continuations keep the original question, clock and event position; a
//! changed visible ordered answer requires a fresh query. Rows use the table's
//! field names; times use the query context zone.
mod compile;
pub mod continuation;
mod cursor;
mod fields;
mod follow;
mod products;
mod question;
pub use question::{LifecycleUnits, Question};
mod recall;
mod saved;
mod selected;
pub mod signals;
pub use products::{
    current_grants, event_payload, guarded_payload_matches, key_dirty, live_payload,
    source_excluded,
};
pub use saved::{matching_save, saved_records, validate_saved};
pub use selected::{RecallRead, read_recall};
mod source_views;
pub use source_views::{SourceWatch, source_watches};
pub(crate) mod sql;
mod walk;

pub mod read_sql;

use crate::{Error, Result};
use compile::Compiled;
use compile::calendar::compile as compile_query;
pub(crate) use compile::calendar::initialize as initialize_calendar;
pub(crate) use compile::time_bound;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use sinex_model::query_reply::{QueryPage, QueryPageInfo, ResolvedRead, Trace};
use sinex_query::{
    AsOf, Context, Expr, FieldRef, Operand, Plan, ReadDependencies, Source, Stage, Table, read_as,
};
use sql::SqlFragment;
use sqlx::{Connection, PgConnection};

pub use follow::{
    FollowPage, FollowRange, follow_boundary, follow_position, followable, read_follow,
};
pub use walk::{read_events, read_live_event, resolve, resolve_events, show};

/// Which page of an answer to return.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Page {
    /// Rows per page; 50 when not given. The page is not the answer: every
    /// row is reachable through the cursor.
    pub size: Option<u64>,
    /// The cursor from the previous page.
    pub cursor: Option<String>,
    /// Count the whole answer when the first page does not hold it. Without
    /// it the page reports a lower bound, which saves a second scan of the
    /// answer; continued pages keep what the first page reported.
    #[serde(default)]
    pub total: bool,
}

pub const DEFAULT_PAGE: u64 = 50;

/// The newest commit position.
pub async fn current_seq(conn: &mut PgConnection) -> Result<i64> {
    Ok(
        sqlx::query_scalar!("SELECT value FROM core.counters WHERE name = 'commit_seq'")
            .fetch_one(&mut *conn)
            .await?,
    )
}

/// Let this session see the classes in `grants` (comma-separated) through the
/// visibility views.
pub async fn set_grants(conn: &mut PgConnection, grants: &str) -> sqlx::Result<()> {
    sqlx::query_scalar!("SELECT set_config('sinex.grants', $1, false)", grants)
        .fetch_one(&mut *conn)
        .await?;
    Ok(())
}

/// Clear a session's grants before its pooled connection serves another
/// caller, which then sees only what its own [`set_grants`] allows.
pub async fn reset_grants(conn: &mut PgConnection) -> sqlx::Result<()> {
    set_grants(conn, "").await
}

/// Read connections that forget the previous holder's grants when released.
/// A connection whose reset fails is closed rather than reused.
pub fn read_pool() -> sqlx::postgres::PgPoolOptions {
    sqlx::postgres::PgPoolOptions::new()
        .after_release(|conn, _| Box::pin(async move { Ok(reset_grants(conn).await.is_ok()) }))
}

/// Identify the task owning a database connection, including after reconnect.
pub async fn name_connection(conn: &mut PgConnection, task: &str) -> sqlx::Result<()> {
    sqlx::query_scalar!("SELECT set_config('application_name', $1, false)", task)
        .fetch_one(conn)
        .await?;
    Ok(())
}

/// The backend remains owned by its connection until cancellation completes.
pub async fn backend_pid(conn: &mut PgConnection) -> sqlx::Result<i32> {
    sqlx::query_scalar!(r#"SELECT pg_backend_pid() AS "pid!""#)
        .fetch_one(conn)
        .await
}

/// Cancel work on an independently owned read connection.
pub async fn cancel_backend(conn: &mut PgConnection, pid: i32) -> sqlx::Result<()> {
    sqlx::query!("SELECT pg_cancel_backend($1)", pid)
        .fetch_one(conn)
        .await?;
    Ok(())
}

/// Return a healthy pooled reader without a prior request's budget.
pub async fn reset_request_deadline(conn: &mut PgConnection) -> sqlx::Result<()> {
    sqlx::query!("RESET statement_timeout")
        .execute(&mut *conn)
        .await?;
    sqlx::query!("RESET sinex.request_deadline")
        .execute(conn)
        .await?;
    Ok(())
}

/// Carry a request's remaining budget on its connection. Other daemon tasks
/// leave it unset; no product-wide statement cap is installed.
pub async fn set_request_deadline(
    conn: &mut PgConnection,
    remaining: Option<std::time::Duration>,
) -> Result<()> {
    let milliseconds = remaining.map(|duration| duration.as_millis().max(1));
    let deadline: String = sqlx::query_scalar("SELECT CASE WHEN $1::text IS NULL THEN '' ELSE ceil(extract(epoch FROM clock_timestamp()) * 1000 + $1::numeric)::text END")
        .bind(milliseconds.map(|value| value.to_string())).fetch_one(&mut *conn).await?;
    // These values come only from numeric arithmetic above and our duration,
    // never from SQL supplied by a reader. SET works under the read-only role;
    // set_config remains unavailable to user SQL.
    sqlx::query(&format!("SET sinex.request_deadline = '{deadline}'"))
        .execute(&mut *conn)
        .await?;
    let timeout = milliseconds
        .filter(|value| *value <= i32::MAX as u128)
        .unwrap_or(0);
    sqlx::query(&format!("SET statement_timeout = '{timeout}ms'"))
        .execute(conn)
        .await?;
    Ok(())
}

/// The transaction uses the same request budget, reduced by acquisition and
/// earlier statements. PostgreSQL interprets zero as unlimited, so an expired
/// finite budget is one millisecond and is also checked by the request handler.
pub async fn local_request_deadline(conn: &mut PgConnection) -> Result<()> {
    let remaining: Option<i32> = sqlx::query_scalar("SELECT CASE WHEN remaining IS NULL OR remaining > 2147483647 THEN 0 ELSE greatest(1, ceil(remaining))::int END FROM (SELECT nullif(current_setting('sinex.request_deadline', true), '')::numeric - extract(epoch FROM clock_timestamp()) * 1000 AS remaining) budget WHERE current_setting('sinex.request_deadline', true) IS NOT NULL")
        .fetch_optional(&mut *conn).await?;
    if let Some(remaining) = remaining {
        sqlx::query(&format!("SET LOCAL statement_timeout = '{remaining}ms'"))
            .execute(conn)
            .await?;
    }
    Ok(())
}

/// Make the transaction just begun on `conn` read-only, with every statement
/// seeing the same snapshot.
pub async fn read_one_snapshot(conn: &mut PgConnection) -> Result<()> {
    sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *conn)
        .await?;
    local_request_deadline(conn).await?;
    Ok(())
}

/// Every current source row through the query compiler's source relation.
/// Status needs these rows, without calendar scratch or authenticated pages.
pub async fn source_rows(conn: &mut PgConnection, ctx: &Context, brief: bool) -> Result<Vec<Json>> {
    let mut query = Plan::sources();
    if brief {
        // Project before compilation. Gap, drift and failure counts each read
        // other relations and contribute neither to the verdict nor its causes.
        query.stages.push(Stage::Fields(
            ["binding", "state", "reason", "last_event"]
                .into_iter()
                .map(|name| {
                    Operand::Field(FieldRef::Field(
                        Table::Sources.field(name).expect("source status field"),
                    ))
                })
                .collect(),
        ));
    }
    let mut tx = conn.begin().await?;
    read_one_snapshot(&mut tx).await?;
    sqlx::query!("SET LOCAL TimeZone = 'UTC'")
        .execute(&mut *tx)
        .await?;
    let seq = current_seq(&mut tx).await?;
    let compiled = compile::Compiler::for_head(ctx, seq).compile(&query)?;
    let select = format!("SELECT {}", compiled.json_object());
    let rows = compiled.project(select);
    let (sql, values) = rows.render();
    let rows = sql::bind_scalar(sqlx::query_scalar(&sql), values)
        .fetch_all(&mut *tx)
        .await
        .map_err(expression_error)?;
    tx.commit().await?;
    Ok(rows)
}

async fn catalog(
    conn: &mut PgConnection,
    refs: Option<&[sinex_model::KindRef]>,
) -> Result<sinex_query::QueryCatalog> {
    Ok(sinex_query::QueryCatalog::from_definitions(
        sinex_schema::kinds::definitions(conn, refs).await?,
    ))
}

async fn current_catalog(
    conn: &mut PgConnection,
    ctx: &Context,
) -> Result<sinex_query::QueryCatalog> {
    match &ctx.catalog {
        Some(catalog) => Ok(catalog.clone()),
        None => catalog(conn, None).await,
    }
}

fn check_recall(query: &Plan, text: &str, recall_only: bool, saved: bool) -> Result<()> {
    if recall_only
        && !(!saved
            && query.ranked
            && matches!(
                query.source,
                Source::Table {
                    table: Table::Events,
                    alias: None
                }
            )
            && !query.has_as_of())
        && !matches!(
            query.source,
            Source::Recall { .. } | Source::RecallLast { .. } | Source::RecallMark { .. }
        )
    {
        return Err(Error::Invalid(format!(
            "{text} is not a recall question; read it with sinexctl '{text}'"
        )));
    }
    Ok(())
}

fn recall_events(query: &Plan, selection: &recall::Selection) -> Plan {
    Plan {
        source: Source::Table {
            table: Table::Events,
            alias: None,
        },
        filter: Some(Expr::And(
            vec![selection.filter(), recall::input_filter()]
                .into_iter()
                .chain(query.filter.clone())
                .collect(),
        )),
        stages: query.stages.clone(),
        ranked: query.ranked,
    }
}

/// Continuations retain their resolved position. Only execution may
/// translate a timestamp by consulting persisted events.
fn read_position(query: &Plan, initial: i64, head: i64, continuing: bool) -> Result<AsOf> {
    let requested = if continuing {
        None
    } else {
        query.stages.iter().rev().find_map(|stage| match stage {
            Stage::AsOf(position) => Some(*position),
            _ => None,
        })
    };
    match requested.unwrap_or(AsOf::Seq(initial)) {
        AsOf::Seq(seq) if !(0..=head).contains(&seq) => Err(Error::Invalid(
            "as-of position is outside the known archive".into(),
        )),
        position => Ok(position),
    }
}

/// The SQL is the parameterized relation, before ordering and paging. Do
/// not evaluate event-dependent selectors or initialize calendar inputs.
pub async fn explain(
    conn: &mut PgConnection,
    text: &str,
    context: &Context,
    recall_only: bool,
    windows: Option<&[sinex_model::query_reply::QueryWindow]>,
) -> Result<sinex_model::query_reply::Explanation> {
    let mut tx = conn.begin().await?;
    read_one_snapshot(&mut tx).await?;
    let mut ctx = context.clone();
    ctx.catalog = Some(current_catalog(&mut tx, &ctx).await?);
    let (input, _) = continuation::query_input(text, &ctx)?;
    let saved = matches!(
        input.relation.source,
        query_language::ast::Source::Saved { .. }
    );
    let query = saved::resolve(&mut tx, input).await?.bind(&ctx)?;
    check_recall(&query, text, recall_only, saved)?;
    let head = current_seq(&mut tx).await?;
    tx.commit().await?;
    use sinex_model::query_reply::SelectionKind;
    let classification = match &query.source {
        _ if saved => SelectionKind::Saved,
        Source::Walk { .. } => SelectionKind::Walk,
        Source::Table { .. } if query.ranked => SelectionKind::Search,
        Source::Table { .. } => SelectionKind::Query,
        _ => SelectionKind::Recall,
    };
    let position = read_position(&query, head, head, false)?;
    let mut lookup = None;
    let mut bounds = query.coverage_scope().map(|scope| (scope.from, scope.to));
    let events;
    let mut executable = &query;
    let relation = match &query.source {
        Source::Table { table, alias } => alias.map_or_else(|| table.name(), |a| a.name),
        Source::Recall { from, to } => {
            bounds = Some((*from, *to));
            events = recall_events(
                &query,
                &recall::Selection::Window {
                    from: *from,
                    to: *to,
                    inclusive: false,
                    session: None,
                },
            );
            executable = &events;
            "events"
        }
        Source::RecallLast { .. } => {
            lookup = Some("select the latest visible session");
            "events"
        }
        Source::RecallMark { .. } => {
            lookup = Some("locate the visible mark");
            "events"
        }
        Source::Walk { .. } => {
            lookup = Some("resolve the starting reference and traverse provenance");
            "events"
        }
    };
    if matches!(position, AsOf::Time(_)) {
        lookup = Some("resolve the historical position");
    }
    let (fields, statement) = if let (None, AsOf::Seq(seq)) = (lookup, position) {
        let mut compiled = compile::Compiler::describe(&ctx, seq, head, executable)?;
        if let Some(windows) = windows {
            compiled.join_windows(windows)?;
        }
        (compiled.columns, Some(compiled.answer.render().0))
    } else {
        (Vec::new(), None)
    };
    Ok(sinex_model::query_reply::Explanation {
        zone: ctx.zone_name(),
        day_start: ctx.day_start.to_string(),
        now: ctx.now.to_string(),
        from: bounds.map(|(from, _)| from.to_string()),
        until: bounds.map(|(_, until)| until.to_string()),
        relation: relation.to_owned(),
        units: executable.units(&fields),
        fields,
        read_as: read_as(&query, &ctx.zone),
        statement,
        lookup: lookup.map(str::to_owned),
        classification,
    })
}

/// Bind the authored or structured question against this transaction's declarations.
pub async fn run(
    conn: &mut PgConnection,
    text: &str,
    operation: Option<&sinex_model::query_definition::Template>,
    ctx: &Context,
    page: &Page,
) -> Result<QueryPage> {
    run_inner(
        conn,
        ReadInput::Text(text),
        None,
        ctx,
        page,
        false,
        None,
        operation,
        None,
    )
    .await
    .map(|selected| selected.answer)
}

/// A named selection already resolved under the caller's snapshot, or
/// exact identities that must be checked in a new snapshot at the cut.
pub enum TraceRoots<'a> {
    Resolved(&'a [uuid::Uuid]),
    Exact(&'a [uuid::Uuid]),
}

/// Give each selected root its own page and continuation, sharing only
/// work that is valid within this one read position and grant snapshot.
pub async fn trace_pages(
    conn: &mut PgConnection,
    roots: TraceRoots<'_>,
    ctx: &Context,
    page: &Page,
    position: i64,
    options: Trace,
) -> Result<Vec<QueryPage>> {
    let (events, resolved, mut tx) = match roots {
        TraceRoots::Resolved(events) => (events, true, conn.begin().await?),
        TraceRoots::Exact(events) => (events, false, query_snapshot(conn).await?),
    };
    let mut pages: Vec<QueryPage> = Vec::with_capacity(events.len());
    let mut first = std::collections::HashMap::<uuid::Uuid, usize>::new();
    let mut graph = (events.len() > 1).then(walk::Graph::default);
    for &event in events {
        if let Some(&index) = first.get(&event) {
            pages.push(pages[index].clone());
            continue;
        }
        let trace = walk::TraceRead {
            options,
            resolved,
            graph: graph.as_mut(),
        };
        let result = run_in_snapshot(
            &mut tx,
            ReadInput::Trace { event, trace },
            None,
            ctx,
            page,
            false,
            Some(position),
            None,
            None,
        )
        .await?;
        first.insert(event, pages.len());
        pages.push(result.answer);
    }
    // A named read uses a savepoint. Restore the caller's local time zone.
    if resolved {
        tx.rollback().await?;
    } else {
        tx.commit().await?;
    }
    Ok(pages)
}

/// One display page with identities taken from the compiler's hidden columns,
/// never from names a user can project or rename.
pub struct QueryRead {
    pub answer: QueryPage,
    pub event_ids: Vec<Option<uuid::Uuid>>,
}

/// The accepted identities and ordinals select and order the final rows.
/// A group identity contains its keys, not its contributors. Recompute its
/// values with the complete input to the last aggregation (including count
/// without keys). Per-group first selects rows without changing their identity.
fn accepted_subjects(query: &Plan) -> Plan {
    let output = query
        .stages
        .iter()
        .rposition(|s| matches!(s, Stage::Group(_)))
        .map_or(0, |i| i + 1);
    let (input, tail) = query.stages.split_at(output);
    let mut stages = input.to_vec();
    // Keep the inner relation and choice at their original scope. The outer
    // predicate already selected these subjects, even if the match is gone.
    let matched = |e: &Expr| e.exposed_order().cloned().map(Stage::Match);
    let filter = if input.is_empty() {
        stages.extend(query.filter.as_ref().and_then(matched));
        None
    } else {
        query.filter.clone()
    };
    stages.extend(tail.iter().filter_map(|stage| match stage {
        Stage::Where(e) => matched(e),
        Stage::Sort(_) | Stage::Limit(_) | Stage::GroupFirst { .. } => None,
        _ => Some(stage.clone()),
    }));
    Plan {
        source: query.source.clone(),
        filter,
        stages,
        ranked: query.ranked,
    }
}

pub async fn read_page(
    conn: &mut PgConnection,
    text: &str,
    ctx: &Context,
    page: &Page,
    windows: Option<&[sinex_model::query_reply::QueryWindow]>,
) -> Result<QueryRead> {
    let selected = run_inner(
        conn,
        match windows {
            Some(windows) => ReadInput::Windows(text, windows),
            None => ReadInput::Text(text),
        },
        None,
        ctx,
        page,
        false,
        None,
        None,
        None,
    )
    .await?;
    Ok(QueryRead {
        answer: selected.answer,
        event_ids: selected.event_ids,
    })
}

/// Execute a product operation with its already parsed shared relation body.
pub async fn run_operation(
    conn: &mut PgConnection,
    text: &str,
    operation: &sinex_model::query_definition::Template,
    ctx: &Context,
    page: &Page,
) -> Result<QueryPage> {
    run(conn, text, Some(operation), ctx, page).await
}

enum ReadInput<'a> {
    Text(&'a str),
    Trace {
        event: uuid::Uuid,
        trace: walk::TraceRead<'a>,
    },
    Windows(&'a str, &'a [sinex_model::query_reply::QueryWindow]),
}

/// A calendar query needs its temporary schema before opening the read-only
/// snapshot. Plain event reads only need the snapshot.
pub async fn query_snapshot(
    conn: &mut PgConnection,
) -> Result<sqlx::Transaction<'_, sqlx::Postgres>> {
    initialize_calendar(conn).await?;
    let mut tx = conn.begin().await?;
    read_one_snapshot(&mut tx).await?;
    Ok(tx)
}

#[allow(clippy::too_many_arguments)]
async fn run_inner(
    conn: &mut PgConnection,
    question: ReadInput<'_>,
    follow: Option<FollowRange>,
    ctx: &Context,
    page: &Page,
    recall_only: bool,
    position: Option<i64>,
    operation: Option<&sinex_model::query_definition::Template>,
    accepted: Option<&Question>,
) -> Result<selected::SelectedPage> {
    let mut tx = query_snapshot(conn).await?;
    let selected = run_in_snapshot(
        &mut tx,
        question,
        follow,
        ctx,
        page,
        recall_only,
        position,
        operation,
        accepted,
    )
    .await?;
    tx.commit().await?;
    Ok(selected)
}

#[allow(clippy::too_many_arguments)]
async fn run_in_snapshot(
    tx: &mut PgConnection,
    read_input: ReadInput<'_>,
    follow: Option<FollowRange>,
    ctx: &Context,
    page: &Page,
    recall_only: bool,
    position: Option<i64>,
    operation: Option<&sinex_model::query_definition::Template>,
    accepted: Option<&Question>,
) -> Result<selected::SelectedPage> {
    let size = page.size.unwrap_or(DEFAULT_PAGE).max(1);
    if size > i64::MAX as u64 {
        return Err(Error::Invalid("page size is out of range".into()));
    }
    let seal = continuation::seal_key(tx).await?;
    let pending = page
        .cursor
        .as_deref()
        .map(|raw| cursor::Pending::authenticate(&seal, raw))
        .transpose()?;
    let mut ctx = ctx.clone();
    let population = accepted.and_then(|question| question.population);
    let pinned = pending.as_ref().map(cursor::Pending::declarations);
    let snapshot = if let Some(question) = accepted {
        question.catalog(tx).await?
    } else if let Some(declarations) = pinned {
        catalog(tx, Some(&declarations.references())).await?
    } else {
        current_catalog(tx, &ctx).await?
    };
    if let Some(pinned) = pinned {
        pinned.check(&snapshot)?;
    }
    ctx.catalog = Some(snapshot);
    let grants = current_grants(tx).await?;
    use query_language::depth::NormalForm;
    let (input, question_form, text) = match read_input {
        ReadInput::Windows(text, windows) => {
            let (input, mut identity) = continuation::query_input(text, &ctx)?;
            (
                Some(input),
                NormalForm(Json::Array(vec![
                    identity.0.take(),
                    serde_json::json!(windows),
                ])),
                std::borrow::Cow::Borrowed(text),
            )
        }
        ReadInput::Text(text) => {
            let (input, identity) = continuation::query_input(text, &ctx)?;
            (Some(input), identity, std::borrow::Cow::Borrowed(text))
        }
        ReadInput::Trace { event, ref trace } => {
            let options = trace.options;
            use sinex_model::query_definition::{Direction, Operation, Template};
            let reference = format!("sinex:ev/{event}");
            let text = format!("trace {reference}");
            // Use the same identity as the public spelling so issued continuations still bind.
            let identity = sinex_query::template::identity(&Template {
                relation: sinex_query::syntax::parse("events", &ctx)?,
                operation: Some(Operation::Walk {
                    direction: Direction::Trace,
                    reference,
                }),
            })?;
            let identity = if options == Trace::default() {
                identity
            } else {
                serde_json::json!([identity, options])
            };
            (None, NormalForm(identity), std::borrow::Cow::Owned(text))
        }
    };
    let text = text.as_ref();
    let query_id = continuation::identity("query", &question_form, &grants)?;
    let prior = pending
        .map(|cursor| cursor.bind(query_id, &mut ctx))
        .transpose()?;
    ctx.clock()?;
    sqlx::query(&format!(
        "SET LOCAL TimeZone = '{}'",
        ctx.zone_name().replace('\'', "''")
    ))
    .execute(&mut *tx)
    .await?;
    let mut programmatic = None;
    if let (Some(operation), Some(input)) = (operation, input.as_ref()) {
        let explicit = NormalForm(sinex_query::template::identity(operation)?);
        if let Some((id, _)) = population {
            // Different accepted requests can retain different ordered identities
            // at the same event cut, even when their authored text is identical.
            programmatic = Some(
                serde_json::to_string(&(id, &explicit))
                    .map_err(|e| Error::Invalid(e.to_string()))?,
            );
        } else if explicit != NormalForm(sinex_query::template::identity(input)?) {
            programmatic =
                Some(serde_json::to_string(&explicit).map_err(|e| Error::Invalid(e.to_string()))?);
        }
    }
    if let Some(range) = follow {
        programmatic = Some(serde_json::json!(range).to_string());
    }
    // A supplied template at a retained position already belongs to the
    // accepted question, including expansions made when it was accepted.
    let resolved = match (operation, position, input) {
        (Some(_), Some(_), _) => None,
        (Some(template), None, _) => Some(saved::resolve(tx, template.clone()).await?),
        (None, _, Some(template)) => Some(saved::resolve(tx, template).await?),
        (None, _, None) => None,
    };
    let execution = resolved
        .as_ref()
        .map(|resolved| &resolved.template)
        .or(operation);
    let saved_context = resolved
        .as_ref()
        .map(|resolved| &resolved.definitions)
        .filter(|definitions| !definitions.is_empty());
    let mut bound = match read_input {
        ReadInput::Trace { event, .. } => Plan {
            source: Source::Walk {
                walk: sinex_query::Walk::Trace,
                reference: sinex_query::Reference::Event(event),
            },
            filter: None,
            stages: Vec::new(),
            ranked: false,
        },
        ReadInput::Text(_) | ReadInput::Windows(..) => match &resolved {
            Some(resolved) => resolved.bind(&ctx)?,
            None => {
                sinex_query::template::bind(execution.expect("retained question template"), &ctx)?
            }
        },
    };
    if let Some(range) = follow {
        range.apply(&mut bound)?;
    }
    let query = &bound;
    check_recall(query, text, recall_only, saved_context.is_some())?;
    if matches!(read_input, ReadInput::Windows(..))
        && (!matches!(query.source, Source::Table { .. })
            || query
                .stages
                .iter()
                .any(|stage| matches!(stage, Stage::Group(_))))
    {
        return Err(Error::Invalid(
            "windows needs an ungrouped table query".into(),
        ));
    }
    let scope = sqlx::query!(
        r#"SELECT current_user::text AS "user!", coalesce(current_setting('sinex.grants', true), '') AS "grants!""#,
    )
    .fetch_one(&mut *tx)
    .await?;
    let scope = (scope.user, scope.grants);
    let saved_definitions = saved_context
        .map(serde_json::to_value)
        .transpose()
        .map_err(|error| Error::Invalid(error.to_string()))?;
    let question = cursor::question_identity(
        question_form,
        programmatic,
        saved_definitions.as_ref(),
        &ctx,
        &scope,
    )?;
    let current = current_seq(tx).await?;
    let mut seq = match &prior {
        Some(cursor) => {
            cursor.check_question(&question)?;
            if cursor.seq > current {
                return Err(Error::Invalid(
                    "query cursor is ahead of the archive".into(),
                ));
            }
            cursor.seq
        }
        None => position.unwrap_or(current),
    };
    if position.is_some_and(|position| position != seq) {
        return Err(Error::Invalid(
            "read cursor belongs to another position".into(),
        ));
    }
    seq = match read_position(query, seq, current, page.cursor.is_some())? {
        AsOf::Seq(seq) => seq,
        AsOf::Time(t) => seq_at(tx, t).await?,
    };
    if position.is_some_and(|position| position != seq) {
        return Err(Error::Invalid(
            "query context differs from the accepted read position".into(),
        ));
    }
    if matches!(query.source, Source::Walk { .. })
        && (query.filter.is_some() || !query.stages.is_empty())
    {
        return Err(Error::Invalid(
            "provenance walks do not support query stages; use a separate event query".into(),
        ));
    }
    let subjects = population.map(|_| accepted_subjects(query));
    let dependencies = match &subjects {
        Some(subjects) => subjects.retained_dependencies(seq == current),
        None => query.read_dependencies(seq == current),
    };
    let availability = availability(tx, &dependencies, seq, current).await?;
    let mut read = ReadPage {
        question,
        ctx,
        seq,
        size,
        prior,
        seal,
        query_id,
        availability,
        dependencies,
        accepted: accepted.is_some(),
        accepted_count: population.map(|(_, count)| count),
        want_total: page.total,
        first_events: if let [Stage::Limit(n)] = query.stages.as_slice()
            && matches!(
                query.source,
                Source::Table {
                    table: Table::Events,
                    alias: None
                }
            )
            && query.filter.is_none()
            && !query.ranked
            && *n > 0
            && *n <= size
            && seq == current
            && page.cursor.is_none()
            && accepted.is_none()
            && population.is_none()
            && follow.is_none()
            && matches!(read_input, ReadInput::Text(_))
        {
            Some(*n)
        } else {
            None
        },
    };
    let table = match &query.source {
        Source::Table { alias: Some(a), .. } => a.name.to_string(),
        Source::Table { table, .. } => table.name().to_string(),
        Source::Walk { walk, .. } => format!("{walk:?}").to_lowercase(),
        Source::Recall { .. } | Source::RecallLast { .. } | Source::RecallMark { .. } => {
            "recall".to_string()
        }
    };
    let mut historical_parents = None;
    let (answer, event_ids) = match &query.source {
        Source::Walk { walk, reference } => {
            let options = match read_input {
                ReadInput::Trace { trace, .. } => Some(trace),
                ReadInput::Text(_) | ReadInput::Windows(..) => None,
            };
            let rows = walk::nodes(tx, *walk, reference, read.seq, current, options).await?;
            read.availability.graph = Some(cursor::digest(&serde_json::json!(rows))?);
            read.validate(tx).await?;
            let total = rows.len() as i64;
            let reading = read_as(query, &read.ctx.zone);
            use continuation::{Direction, Position, compare_positions};
            let position = |row: &Json| Position {
                values: vec![
                    row["depth"].clone(),
                    if matches!(
                        query.source,
                        Source::Walk {
                            walk: sinex_query::Walk::Trace,
                            ..
                        }
                    ) {
                        Json::Null
                    } else {
                        row["when"].clone()
                    },
                ],
                row_identity: row["id"].as_str().unwrap_or("").to_owned(),
            };
            let directions = [Direction::Ascending, Direction::Ascending];
            let mut chosen = Vec::new();
            let mut more = false;
            for row in rows {
                if let Some(prior) = &read.prior
                    && !compare_positions(&position(&row), &prior.after, &directions)
                        .map_err(|e| Error::Invalid(e.to_string()))?
                        .is_gt()
                {
                    continue;
                }
                if chosen.len() as u64 == read.size {
                    more = true;
                    break;
                }
                chosen.push(row);
            }
            let last = chosen.last().map(|row| {
                (
                    position(row),
                    vec!["numeric".into(), "timestamp with time zone".into()],
                )
            });
            let chosen = walk::details(tx, *walk, chosen, read.seq).await?;
            let columns = chosen
                .first()
                .and_then(Json::as_object)
                .map(|o| o.keys().cloned().collect())
                .unwrap_or_default();
            let event_ids = chosen
                .iter()
                .map(|row| {
                    row["id"]
                        .as_str()
                        .map(str::parse)
                        .transpose()
                        .map_err(|error| {
                            Error::Invalid(format!("invalid selected event identity: {error}"))
                        })
                })
                .collect::<Result<Vec<Option<uuid::Uuid>>>>()?;
            (
                QueryPage {
                    table,
                    query: text.into(),
                    read_as: reading,
                    resolved: read.resolved(),
                    columns,
                    // Walks project identities, links, depth and reading data.
                    // They expose no duration expressions.
                    units: Default::default(),
                    total,
                    total_exact: true,
                    page: read.info(
                        cursor::Total {
                            value: total,
                            exact: true,
                            seen: 0,
                        },
                        more,
                        last,
                    )?,
                    rows: chosen,
                    recall: None,
                    coverage: None,
                },
                event_ids,
            )
        }
        Source::Table { .. } => {
            let executed = subjects.as_ref().unwrap_or(query);
            let mut compiled = compile_query(tx, &read.ctx, read.seq, executed).await?;
            if let Some(range) = follow {
                range.restrict(&mut compiled);
            }
            if let ReadInput::Windows(_, windows) = read_input {
                compiled.join_windows(windows)?;
            }
            if let Some((operation, _)) = population {
                compiled = compiled.accepted_population(operation, executed);
            }
            let seq = read.seq;
            let now = read.ctx.now;
            let (mut answer, event_ids) =
                page_of(tx, compiled, table, text, query, read, None).await?;
            if let Some(scope) = query.coverage_scope() {
                answer.coverage =
                    Some(crate::coverage::facet(tx, &scope, seq, current, now).await?);
            }
            (answer, event_ids)
        }
        Source::Recall { .. } | Source::RecallLast { .. } | Source::RecallMark { .. } => {
            let selection = recall::select(tx, &query.source, &read.ctx, read.seq, None).await?;
            let as_events = recall_events(query, &selection);
            let compiled = compile_query(tx, &read.ctx, read.seq, &as_events).await?;
            // A bare window also counts presentation products, without
            // admitting them as activity or provenance of the preview.
            let bare =
                query.filter.is_none() && query.stages.iter().all(|s| matches!(s, Stage::AsOf(_)));
            let mut population_summary = as_events.clone();
            if bare {
                population_summary.filter = Some(selection.filter());
            }
            let (mut account, present) = selection
                .account(tx, read.seq, &population_summary, &read.ctx)
                .await?;
            if !bare && let Some(entries) = account["classes"].as_array_mut() {
                for entry in entries {
                    entry.as_object_mut().expect("class entry").remove("query");
                }
            }
            if recall_only && query.has_as_of() {
                historical_parents = Some(
                    selected::historical_parents(tx, &read.ctx, read.seq, &selection, &as_events)
                        .await?,
                );
            }
            let seq = read.seq;
            let ctx = read.ctx.clone();
            let (mut answer, ids) =
                page_of(tx, compiled, table, text, query, read, Some(account)).await?;
            // Coverage hours and liveness describe the current snapshot.
            // Never substitute today's evidence for a historical cut.
            if let recall::Selection::Window {
                from,
                to,
                inclusive,
                ..
            } = selection
                && !query.has_as_of()
                && seq == current
            {
                let to = if inclusive {
                    to.checked_add(jiff::SignedDuration::from_micros(1))
                        .unwrap_or(to)
                } else {
                    to
                };
                let scope = sinex_query::CoverageScope {
                    from,
                    to,
                    sources: None,
                    kinds: None,
                };
                let mut coverage =
                    crate::coverage::facet(tx, &scope, seq, current, ctx.now).await?;
                recall::explain_absences(tx, &present, &mut coverage, &ctx, &scope).await?;
                answer.coverage = Some(coverage);
            }
            (answer, ids)
        }
    };
    Ok(selected::SelectedPage {
        answer,
        event_ids,
        historical_parents,
    })
}

async fn validate_references(
    conn: &mut PgConnection,
    reads: &ReadDependencies,
    seq: i64,
) -> Result<()> {
    for reference in &reads.embeddings {
        crate::vectors::validate_reference(conn, *reference, seq).await?;
    }
    Ok(())
}

async fn require_indexed_references(
    conn: &mut PgConnection,
    reads: &ReadDependencies,
) -> Result<()> {
    for reference in &reads.embeddings {
        crate::vectors::require_read_model(conn, *reference).await?;
    }
    Ok(())
}

/// Consumer writes and positions commit together. Once indexed through the
/// event cut, later progress cannot add text or rank to a visible reading.
async fn availability(
    conn: &mut PgConnection,
    reads: &ReadDependencies,
    seq: i64,
    head: i64,
) -> Result<cursor::Availability> {
    use crate::read_models::read_model_position;
    use sinex_model::{EventPayload, event_types::coverage::SourceCoverage};
    let tombstoned = sqlx::query_scalar!("SELECT value FROM core.counters WHERE name='tombstoned'")
        .fetch_optional(&mut *conn)
        .await?
        .unwrap_or(0);
    let metadata = if reads.metadata {
        let epoch =
            sqlx::query_scalar!("SELECT value FROM core.counters WHERE name='query_metadata'")
                .fetch_one(&mut *conn)
                .await?;
        // Neither the small binding directory, its waiting histories nor kind
        // declarations are covered by query_metadata. Only their queried
        // values matter.
        let binding_sources = if reads.binding_sources {
            let sources = sqlx::query_scalar!(r#"SELECT jsonb_build_object(
                  'sources', (SELECT coalesce(jsonb_object_agg(binding, source), '{}'::jsonb) FROM raw.bindings),
                  'waiting', (SELECT coalesce(jsonb_object_agg(binding, existing_bytes), '{}'::jsonb) FROM raw.waiting_histories)
                ) AS "sources!""#)
                .fetch_one(&mut *conn).await?;
            Some(cursor::digest(&sources)?)
        } else {
            None
        };
        let coverage_version = if reads.coverage_version {
            sqlx::query_scalar!(
                "SELECT max(version) FROM registry.event_types WHERE name=$1",
                SourceCoverage::EVENT_TYPE
            )
            .fetch_one(&mut *conn)
            .await?
        } else {
            None
        };
        Some(cursor::MetadataPosition {
            version: cursor::MetadataVersion {
                epoch,
                head,
                binding_sources,
                coverage_version,
            },
            answer: None,
        })
    } else {
        None
    };
    let search_text = if reads.search_text {
        Some(read_model_position(conn, crate::read_models::SEARCH_TEXT, seq).await?)
    } else {
        None
    };
    let embeddings = if reads.embeddings.is_empty() {
        None
    } else {
        Some(read_model_position(conn, crate::vectors::CONSUMER, seq).await?)
    };
    Ok(cursor::Availability {
        tombstoned,
        metadata,
        search_text,
        embeddings,
        graph: None,
    })
}

/// One authenticated question and immutable read position.
struct ReadPage {
    question: String,
    query_id: query_language::identity::QueryId,
    seal: query_language::cursor::CursorSeal,
    ctx: Context,
    seq: i64,
    size: u64,
    prior: Option<cursor::Cursor>,
    availability: cursor::Availability,
    dependencies: ReadDependencies,
    accepted: bool,
    accepted_count: Option<i64>,
    /// The caller asked for an exact total.
    want_total: bool,
    /// An entire plain chronological limit fits in this first page.
    first_events: Option<u64>,
}
impl ReadPage {
    /// A mixed request may advance its own metadata epoch and event head
    /// after rendering a page. Compare what the caller can actually read,
    /// including the hidden seek keys. Reuse that proof for unchanged inputs.
    async fn bind_answer(
        &mut self,
        tx: &mut PgConnection,
        compiled: &Compiled,
        recall: Option<&Json>,
    ) -> Result<Option<i64>> {
        let Some(metadata) = self
            .availability
            .metadata
            .as_mut()
            .filter(|_| self.accepted)
        else {
            return Ok(None);
        };
        if let Some(cached) = self
            .prior
            .as_ref()
            .and_then(|prior| prior.availability.metadata.as_ref())
            .filter(|old| old.version == metadata.version)
            .and_then(|old| old.answer.as_ref())
        {
            metadata.answer = Some(cached.clone());
            return Ok(None);
        }
        let (hash, count) = compiled.answer_digest(tx, recall).await?;
        metadata.answer = Some(hash);
        Ok(Some(count))
    }
    async fn validate(&self, tx: &mut PgConnection) -> Result<()> {
        if self
            .prior
            .as_ref()
            .is_some_and(|prior| prior.availability != self.availability)
        {
            return Err(Error::StaleCursor);
        }
        validate_references(tx, &self.dependencies, self.seq).await?;
        require_indexed_references(tx, &self.dependencies).await
    }
    fn resolved(&self) -> ResolvedRead {
        ResolvedRead {
            now: self.ctx.now.to_string(),
            zone: self.ctx.zone_name(),
            day_start: self.ctx.day_start.to_string(),
            commit_seq: self.seq,
        }
    }
    fn info(
        &self,
        total: cursor::Total,
        more: bool,
        last: Option<(query_language::cursor::OrderPosition, Vec<String>)>,
    ) -> Result<QueryPageInfo> {
        let cursor = if more {
            let (position, types) =
                last.ok_or_else(|| Error::Invalid("query page did not advance".into()))?;
            Some(cursor::Cursor::encode(
                &self.seal,
                self.query_id,
                &self.question,
                &self.ctx,
                self.seq,
                total,
                types,
                position,
                self.availability.clone(),
            )?)
        } else {
            None
        };
        Ok(QueryPageInfo {
            size: self.size,
            cursor,
        })
    }
}
fn typed_boundary(value: &Json, ty: &str) -> Result<SqlFragment> {
    let cast = match ty {
        "smallint"
        | "integer"
        | "bigint"
        | "numeric"
        | "real"
        | "double precision"
        | "boolean"
        | "uuid"
        | "timestamp with time zone"
        | "timestamp without time zone"
        | "date"
        | "text"
        | "character varying"
        | "jsonb"
        | "text[]"
        | "uuid[]" => ty,
        _ => {
            return Err(Error::Invalid(format!("{ty} cannot be used as a page key")));
        }
    };
    let text = match value {
        Json::Null => None,
        Json::String(text) => Some(text.clone()),
        Json::Bool(_) | Json::Number(_) => Some(value.to_string()),
        _ => return Err(Error::Invalid("invalid page key encoding".into())),
    };
    let mut f = SqlFragment::new();
    f.param(sql::Param::Text(text)).push("::").push(cast);
    Ok(f)
}
fn render_page(compiled: &Compiled, read: &ReadPage) -> Result<SqlFragment> {
    let order = compiled.order_by();
    let mut rows = SqlFragment::text(format!("SELECT {} FROM (", compiled.page_record()));
    rows.append(compiled.answer.clone()).push(") q");
    if let Some(prior) = &read.prior {
        if prior.after.values.len() != compiled.keys.len()
            || prior.key_types.len() != compiled.keys.len()
        {
            return Err(Error::StaleCursor);
        }
        let mut disjunction = Vec::new();
        let mut equals = Vec::new();
        for (((name, desc), value), ty) in compiled
            .keys
            .iter()
            .zip(&prior.after.values)
            .zip(&prior.key_types)
        {
            let key = format!("q.\"{name}\"");
            let boundary = typed_boundary(value, ty)?;
            if !value.is_null() {
                let mut next = SqlFragment::text(format!(
                    "({key} IS NULL OR {key} {} ",
                    if *desc { "<" } else { ">" }
                ));
                next.append(boundary.clone()).push(")");
                let mut chain = equals.clone();
                chain.push(next);
                disjunction.push(SqlFragment::join(chain, " AND "));
            }
            let mut equal = SqlFragment::text(format!("{key} IS NOT DISTINCT FROM "));
            equal.append(boundary);
            equals.push(equal);
        }
        rows.push(" WHERE (")
            .append(if disjunction.is_empty() {
                SqlFragment::text("false")
            } else {
                SqlFragment::join(disjunction, " OR ")
            })
            .push(")");
    }
    rows.push(format!(" ORDER BY {order} LIMIT ")).param(
        i64::try_from(
            read.size
                .checked_add(1)
                .ok_or_else(|| Error::Invalid("page size overflow".into()))?,
        )
        .map_err(|error| Error::Invalid(format!("page size overflow: {error}")))?,
    );
    Ok(rows)
}
fn expression_error(error: sqlx::Error) -> Error {
    if let sqlx::Error::Database(database) = &error
        && database.code().as_deref() == Some("22023")
    {
        return Error::Invalid(database.message().into());
    }
    Error::from(error)
}

async fn fetch_page(
    tx: &mut PgConnection,
    compiled: &Compiled,
    query: &Plan,
    read: &ReadPage,
) -> Result<Vec<Json>> {
    async fn fetch(
        tx: &mut PgConnection,
        compiled: &Compiled,
        read: &ReadPage,
    ) -> Result<Vec<Json>> {
        let (sql, values) = render_page(compiled, read)?.render();
        sql::bind_scalar(sqlx::query_scalar(&sql), values)
            .fetch_all(tx)
            .await
            .map_err(expression_error)
    }

    // Chunk skipping needs a bound parameter, not a scalar subquery. The
    // oldest source time is only a hint: those events may be archived.
    // Use no lower bound. If a day fills the limit, all omitted rows sort
    // strictly later (including NULL), and all ties went through the normal
    // identity order. A short prefix proves nothing about the total.
    if let Some(n) = read.first_events
        && let Some(start) = sqlx::query_scalar::<_, Option<time::OffsetDateTime>>(
            "SELECT min(first_event) FROM core.source_counts",
        )
        .fetch_one(&mut *tx)
        .await?
        && let Ok(end) =
            jiff::Timestamp::from_nanosecond(start.unix_timestamp_nanos() + 86_400_000_000_000)
    {
        let mut prefix = query.clone();
        prefix.filter = Some(Expr::Compare {
            lhs: Operand::Field(FieldRef::Field(
                Table::Events.field("when").expect("when declared"),
            )),
            op: sinex_query::Op::Le,
            rhs: sinex_query::Value::Time(end),
        });
        let bounded = compile::Compiler::for_head(&read.ctx, read.seq).compile(&prefix)?;
        let rows = fetch(tx, &bounded, read).await?;
        if rows.len() as u64 == n {
            return Ok(rows);
        }
    }
    fetch(tx, compiled, read).await
}

async fn page_of(
    tx: &mut PgConnection,
    compiled: Compiled,
    table: String,
    text: &str,
    query: &Plan,
    mut read: ReadPage,
    recall: Option<Json>,
) -> Result<(QueryPage, Vec<Option<uuid::Uuid>>)> {
    if read.prior.is_some() {
        read.bind_answer(tx, &compiled, recall.as_ref()).await?;
    }
    read.validate(tx).await?;
    let mut selected = fetch_page(tx, &compiled, query, &read).await?;
    if let Some(count) = read.accepted_count {
        let mut ordinal = read
            .prior
            .as_ref()
            .and_then(|cursor| cursor.after.values.first())
            .and_then(Json::as_i64)
            .unwrap_or(0);
        for row in &selected {
            ordinal += 1;
            if row["keys"][0].as_i64() != Some(ordinal) {
                return Err(Error::NotFound(
                    "an accepted subject is no longer available".into(),
                ));
            }
        }
        if (selected.len() as u64) <= read.size && ordinal < count {
            return Err(Error::NotFound(
                "an accepted subject is no longer available".into(),
            ));
        }
    }
    let more = selected.len() as u64 > read.size;
    if more {
        selected.pop();
    }
    let measured = if more && read.prior.is_none() {
        read.bind_answer(tx, &compiled, recall.as_ref()).await?
    } else {
        None
    };
    let seen = read.prior.as_ref().map_or(0, |cursor| cursor.total.seen) + selected.len() as i64;
    let total = if let Some(count) = read.accepted_count.or(measured) {
        cursor::Total {
            value: count,
            exact: true,
            seen,
        }
    } else {
        match &read.prior {
            Some(cursor) if cursor.total.exact => cursor::Total {
                seen,
                ..cursor.total
            },
            // A lower bound grows with the pages read and is exact on the last.
            Some(_) => cursor::Total {
                value: seen + i64::from(more),
                exact: !more,
                seen,
            },
            None if !more => cursor::Total {
                value: seen,
                exact: true,
                seen,
            },
            None => {
                let counted = if let Some(total) = recall
                    .as_ref()
                    .and_then(|account| walk::recall_total(query, account))
                {
                    Some(total)
                } else if read.want_total {
                    let (sql, values) = compiled.count.render();
                    Some(
                        sql::bind_scalar(sqlx::query_scalar::<_, i64>(&sql), values)
                            .fetch_one(&mut *tx)
                            .await
                            .map_err(expression_error)?,
                    )
                } else {
                    None
                };
                match counted {
                    Some(value) => cursor::Total {
                        value,
                        exact: true,
                        seen,
                    },
                    None => cursor::Total {
                        value: seen + 1,
                        exact: false,
                        seen,
                    },
                }
            }
        }
    };
    let last = selected
        .last()
        .filter(|_| more)
        .map(|row| -> Result<_> {
            let values = row["keys"]
                .as_array()
                .ok_or_else(|| Error::Invalid("missing page keys".into()))?
                .clone();
            let types: Vec<String> = serde_json::from_value(row["types"].clone())
                .map_err(|e| Error::Invalid(e.to_string()))?;
            if types.len() != values.len() {
                return Err(Error::Invalid("missing page key types".into()));
            }
            for (value, ty) in values.iter().zip(&types) {
                typed_boundary(value, ty)?;
            }
            let identity = row["id"]
                .as_str()
                .ok_or_else(|| Error::Invalid("missing row identity".into()))?
                .into();
            Ok((
                query_language::cursor::OrderPosition {
                    values,
                    row_identity: identity,
                },
                types,
            ))
        })
        .transpose()?;
    let page = read.info(total, more, last)?;
    let event_ids = selected
        .iter()
        .map(|row| {
            serde_json::from_value(row["event_id"].clone()).map_err(|error| {
                Error::Invalid(format!("invalid selected event identity: {error}"))
            })
        })
        .collect::<Result<Vec<Option<uuid::Uuid>>>>()?;
    Ok((
        QueryPage {
            table,
            query: text.into(),
            read_as: read_as(query, &read.ctx.zone),
            resolved: read.resolved(),
            units: query.units(&compiled.columns),
            columns: compiled.columns,
            rows: selected
                .into_iter()
                .map(|mut row| row["row"].take())
                .collect(),
            total: total.value,
            total_exact: total.exact,
            page,
            recall,
            coverage: None,
        },
        event_ids,
    ))
}

/// The commit position Sinex had reached at a time.
async fn seq_at(conn: &mut PgConnection, t: jiff::Timestamp) -> Result<i64> {
    let odt = compile::time_bound(t, sinex_query::Op::Le)?;
    Ok(sqlx::query_scalar!(
        r#"SELECT coalesce(max(commit_seq), 0) AS "seq!" FROM (
               SELECT commit_seq FROM core.events WHERE ts_persisted <= $1
               UNION ALL
               SELECT commit_seq FROM audit.archive_changes WHERE recorded_at <= $1
           ) positions"#,
        odt
    )
    .fetch_one(&mut *conn)
    .await?)
}

#[cfg(test)]
pub(crate) mod tests;
