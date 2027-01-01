//! Compiling a bound query to SQL. The boolean structure is kept exactly: two
//! conditions joined by `and` are both required, and a comparison with an
//! unknown value is unknown, never true. Every query reads events live at one
//! commit position, so the pages of one answer agree with each other and
//! `as of` is the same rule at an earlier position.
//!
//! A text read's parsed relation is both the question identity and the
//! executable template; a continuation binds it against its pinned
//! declaration snapshot and clock. Extraction is planned from the kinds that
//! can reach each branch and stage, and projected columns keep their physical
//! types when grouped, joined or selected through `match.*`. At the head of
//! its snapshot an event query excludes current archive members with an anti
//! join; an earlier position reads the recorded transitions. Calendar
//! boundaries and UTC offset spans are prepared in an operation-local
//! temporary relation under the input snapshot, streamed in batches and
//! cleared before the next outer snapshot. Required word or phrase
//! predicates before relation-changing stages select keys from the full-text
//! index before fetching rows, authorizing each candidate once and carrying
//! its search tuple and rank through page evaluation.
use super::fields;
use super::sql::{Param, SqlFragment};
use crate::{Error, Result};
use sinex_query::text::{like_escape, regex_escape};
use sinex_query::{
    AggFn, Alias, BuiltInField, Context, Expr, FieldRef, FieldType, Join, JoinKind, Op, Operand,
    OrderingOp, Plan, SortBy, Source, Stage, Table, TimeFn, TimePoint, Value, Words,
};
use std::collections::{BTreeMap, BTreeSet};

pub(super) mod calendar;
mod expr;
mod fill;
mod join;

/// A compiled answer with hidden typed sort keys and a stable row identity.
pub(crate) struct Compiled {
    /// The complete relation, including its hidden keyset columns.
    pub answer: SqlFragment,
    /// The number of rows, without ordering or numbering them.
    pub count: SqlFragment,
    pub columns: Vec<String>,
    pub keys: Vec<(String, bool)>,
    table: Table,
    exact_times: BTreeSet<String>,
    withheld_columns: Vec<String>,
}

// Only conjunctions make a word predicate necessary for every selected row.
fn required_words<'a>(filter: &'a Expr, out: &mut Vec<&'a Words>) {
    let mut remaining = vec![filter];
    while let Some(filter) = remaining.pop() {
        match filter {
            Expr::Words(words) => out.push(words),
            Expr::And(items) => remaining.extend(items.iter().rev()),
            _ => {}
        }
    }
}

impl Compiled {
    /// Join after projection and limit, before paging. The input ordinal
    /// distinguishes even identical windows and is the leading seek key.
    pub(super) fn join_windows(
        &mut self,
        windows: &[sinex_model::query_reply::QueryWindow],
    ) -> Result<()> {
        if self.columns.iter().any(|name| name == "window_index") {
            return Err(invalid("window_index is the outer row of a window join"));
        }
        if windows.iter().any(|w| w.from >= w.until) {
            return Err(invalid("each window needs from before until"));
        }
        // Bind one array regardless of the number of outer rows. Numeric
        // nanoseconds keep a fractional boundary on its original side.
        let bounds: Vec<_> = windows
            .iter()
            .map(|w| [w.from.unix_ns().to_string(), w.until.unix_ns().to_string()])
            .collect();
        let mut fields: Vec<_> = (0..self.columns.len())
            .map(|index| format!("q._value{index}"))
            .collect();
        fields.extend(self.keys.iter().map(|(key, _)| format!("q.{key}")));
        fields.push(format!("w.n - 1 AS _value{}", self.columns.len()));
        let mut joined = SqlFragment::text(format!(
            "SELECT {}, q._event_id, q._parents, q._withheld, w.n AS _outer_row,
            jsonb_build_array('bigint'::text) || q._key_types AS _key_types,
            jsonb_build_array(w.n, q._row_identity)::text AS _row_identity FROM (",
            fields.join(", ")
        ));
        joined
            .append(std::mem::take(&mut self.answer))
            .push(") q JOIN jsonb_array_elements(")
            .param(serde_json::json!(bounds).to_string())
            .push(
                "::jsonb) WITH ORDINALITY w(bounds,n)
                ON extract(epoch FROM q._t) >= (w.bounds->>0)::numeric * 0.000000001
                AND extract(epoch FROM q._t) < (w.bounds->>1)::numeric * 0.000000001",
            );
        self.keys.insert(0, ("_outer_row".into(), false));
        self.columns.push("window_index".into());
        self.count = SqlFragment::text("SELECT count(*) FROM (");
        self.count.append(joined.clone()).push(") matches");
        self.answer = joined;
        Ok(())
    }

    pub(crate) fn order_by(&self) -> String {
        self.keys
            .iter()
            .map(|(name, desc)| {
                format!(
                    "q.\"{name}\" {} NULLS LAST",
                    if *desc { "DESC" } else { "ASC" }
                )
            })
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// The consumer that exposes rows owns the final ordering. Intermediate
    /// relations need only the order that decides membership (a limit).
    pub(super) fn project(self, select: impl Into<String>) -> SqlFragment {
        let order = self.order_by();
        let mut rows = SqlFragment::text(select);
        rows.push(" FROM (")
            .append(self.answer)
            .push(format!(") q ORDER BY {order}"));
        rows
    }

    /// Membership and order come from accepted subject identities, not a new
    /// evaluation of the original predicate. Values still pass the normal reader.
    pub(crate) fn accepted_population(
        mut self,
        operation: sinex_model::OperationId,
        plan: &Plan,
    ) -> Self {
        let mut columns: Vec<_> = self
            .columns
            .iter()
            .enumerate()
            .map(|(index, _)| format!("q.\"_value{index}\""))
            .collect();
        columns.extend(["q.\"_event_id\"".into(), "q.\"_parents\"".into()]);
        if !self.withheld_columns.is_empty() {
            columns.push("q.\"_withheld\"".into());
        }
        let mut answer = SqlFragment::text(format!(
            "SELECT {}, s.identity AS \"_row_identity\", s.ordinal AS \"_accepted_order\", '[\"bigint\"]'::jsonb AS \"_key_types\" FROM core.operation_rows s JOIN (",
            columns.join(", ")
        ));
        // Cast the retained value, never the table's primary key. An indexed
        // point lookup then suffices for an ordinary subject. A pair or a
        // group has a compound identity.
        let membership = if plan
            .stages
            .iter()
            .any(|s| matches!(s, Stage::Join(_) | Stage::Group(_)))
        {
            identity::retained_membership(plan)
        } else {
            match plan.source.table() {
                Table::Sources => r#"q."_id" = s.identity"#,
                Table::Failures => r#"q."_id" = s.identity::bigint"#,
                Table::Events
                | Table::Archive
                | Table::Drift
                | Table::Gaps
                | Table::Materials
                | Table::Runs
                | Table::Operations => r#"q."_id" = s.identity::uuid"#,
            }
            .to_owned()
        };
        answer
            .append(self.answer)
            .push(format!(") q ON {membership} WHERE s.operation_id="))
            .param(operation.0);
        let mut count = SqlFragment::text("SELECT count(*) FROM (");
        count.append(answer.clone()).push(") accepted");
        self.answer = answer;
        self.count = count;
        self.keys = vec![("_accepted_order".into(), false)];
        self
    }

    /// The visible row and the exact coordinates used for the next seek.
    pub(super) fn page_record(&self) -> String {
        // Page event IDs enable full event reads and traces. A restricted
        // view keeps its reading for lineage without granting those views.
        let event_id = if self.table.is_events() {
            r#"q."_event_id""#
        } else {
            "NULL::uuid"
        };
        let keys = self.keys.iter().map(|(name, _)| {
            let key = format!("q.\"{name}\"");
            // Preserve decimal precision, bounds and JSON null versus SQL NULL.
            format!("CASE WHEN pg_typeof({key}) IN ('numeric'::regtype, 'jsonb'::regtype, 'text[]'::regtype, 'uuid[]'::regtype) THEN to_jsonb({key}::text) ELSE to_jsonb({key}) END")
        }).collect::<Vec<_>>().join(", ");
        format!(
            r#"jsonb_build_object('row',({}),'keys',jsonb_build_array({keys}),'types',q."_key_types",'id',q."_row_identity",'event_id',{event_id})"#,
            self.json_object()
        )
    }

    /// Hash fixed-size row digests in display order. This pass also gives
    /// the exact total, including duplicates, without storing a second result.
    pub(super) async fn answer_digest(
        &self,
        conn: &mut sqlx::PgConnection,
        recall: Option<&serde_json::Value>,
    ) -> Result<(String, i64)> {
        use super::sql;
        use futures::TryStreamExt;

        let mut statement = SqlFragment::text(format!(
            "SELECT sha256(convert_to({}::text, 'UTF8')) FROM (",
            self.page_record()
        ));
        statement
            .append(self.answer.clone())
            .push(format!(") q ORDER BY {}", self.order_by()));
        let (text, params) = statement.render();
        let mut hashes =
            sql::bind_scalar(sqlx::query_scalar::<_, Vec<u8>>(&text), params).fetch(conn);
        let mut result = blake3::Hasher::new();
        if let Some(account) = recall {
            result.update(super::cursor::digest(account)?.as_bytes());
        }
        let mut count = 0i64;
        while let Some(hash) = hashes.try_next().await.map_err(super::expression_error)? {
            result.update(&hash);
            count += 1;
        }
        Ok((result.finalize().to_hex().to_string(), count))
    }

    /// SQL identifier of an output value in the private answer relation.
    pub(crate) fn output_column(&self, output: &str) -> Result<String> {
        self.columns
            .iter()
            .position(|name| name == output)
            .map(|index| quote(&format!("_value{index}")))
            .ok_or_else(|| invalid(format!("no output column `{output}`")))
    }

    /// Public row object, independent of the private pagination columns.
    pub(crate) fn json_object(&self) -> String {
        self.json_values("q.\"_withheld\"", |name, column| {
            let value = format!("q.{}", quote(column));
            let value = if self.exact_times.contains(name) {
                time_text(&value)
            } else {
                value
            };
            format!("to_jsonb({value})")
        })
    }

    fn json_values(&self, withheld: &str, value: impl Fn(&str, &str) -> String) -> String {
        let parts: Vec<_> = self
            .columns
            .chunks(50)
            .enumerate()
            .map(|(chunk_index, chunk)| {
                let pairs: Vec<_> = chunk
                    .iter()
                    .enumerate()
                    .map(|(index, name)| {
                        let value = value(name, &format!("_value{}", chunk_index * 50 + index));
                        let value = if self.withheld_columns.contains(name) {
                            format!(
                                "CASE WHEN {withheld} IS NOT NULL THEN {withheld} ELSE {value} END"
                            )
                        } else {
                            value
                        };
                        format!("'{}', {value}", name.replace('\'', "''"))
                    })
                    .collect();
                format!("jsonb_build_object({})", pairs.join(", "))
            })
            .collect();
        if parts.is_empty() {
            "'{}'::jsonb".into()
        } else {
            parts.join(" || ")
        }
    }
}

pub(crate) struct Compiler<'c> {
    ctx: &'c Context,
    seq: i64,
    /// The read position is the store's head, so `core.live_intervals` holds
    /// exactly the live intervals this read sees and can supply the
    /// intervals that reach a window by index.
    at_head: bool,
    /// An explicit historical read uses evidence even when it names the head.
    source_history: bool,
    /// Watch queries exclude the deliverer at every input relation.
    watch_source: Option<crate::query::signals::WatchSource>,
    next: usize,
    calendar: Option<String>,
    indexed_words: bool,
    native_output: bool,
}

/// How field names resolve in a relation.
#[derive(Clone)]
enum Cols {
    /// The table's own tables, under aliases `t` (and `a` for the archive).
    Base {
        table: Table,
        alias: Option<&'static Alias>,
        t: String,
        a: String,
    },
    /// The named columns of a subquery `r`.
    Named {
        r: String,
        table: Table,
        grouped: bool,
        renamed: BTreeMap<String, String>,
        exact_times: BTreeSet<String>,
        ordinal: Option<String>,
    },
}

struct NeededColumns {
    output: Vec<FieldRef>,
    withheld_columns: Vec<String>,
    needed: Vec<FieldRef>,
    snippet_requested: bool,
}

struct SearchColumns<'a> {
    indexed: Vec<&'a Words>,
    order_candidates: bool,
    ranked: bool,
    words: &'a [String],
    similar: Option<uuid::Uuid>,
    snippet_requested: bool,
}

struct CompileState {
    table: Table,
    ranked: bool,
    rel: SqlFragment,
    columns: Vec<String>,
    withheld_columns: Vec<String>,
    renamed: BTreeMap<String, String>,
    exact_times: BTreeSet<String>,
    ordinal: Option<String>,
    group_order: Vec<String>,
    is_grouped: bool,
    sort: Option<Vec<sinex_query::SortKey>>,
    limit: Option<u64>,
    internal: Vec<String>,
}

impl CompileState {
    fn set_column(&mut self, name: String, alias: String, exact_time: bool) {
        if exact_time {
            self.exact_times.insert(name.clone());
        } else {
            self.exact_times.remove(&name);
        }
        self.renamed.insert(name, alias);
    }

    fn cols(&self, r: &str) -> Cols {
        Cols::Named {
            r: r.into(),
            table: self.table,
            grouped: self.is_grouped,
            renamed: self.renamed.clone(),
            exact_times: self.exact_times.clone(),
            ordinal: self.ordinal.clone(),
        }
    }
}

/// What kind of value an operand yields, for choosing comparisons.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Typed(FieldType),
    /// Numeric Unix seconds. Physical only; the bound operand is still a time.
    ExactTime,
    TimeLiteral(jiff::Timestamp),
    /// A time function's text or number.
    Derived,
}

impl Kind {
    fn is_exact_time(self) -> bool {
        matches!(self, Self::ExactTime | Self::TimeLiteral(_))
    }

    fn field_type(self) -> Option<FieldType> {
        match self {
            Self::Typed(ty) => Some(ty),
            Self::ExactTime | Self::TimeLiteral(_) => Some(FieldType::Time),
            Self::Derived => None,
        }
    }
}

fn invalid(msg: impl Into<String>) -> Error {
    Error::Invalid(msg.into())
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A Postgres text array literal: `{"a","b"}`.
pub(crate) fn text_array(items: &[String]) -> String {
    let quoted: Vec<String> = items
        .iter()
        .map(|s| format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\"")))
        .collect();
    format!("{{{}}}", quoted.join(","))
}

/// PostgreSQL timestamps are on a microsecond grid. Bind an aligned threshold
/// so SQLx's epoch-relative truncation cannot change the predicate.
pub(crate) fn time_bound(t: jiff::Timestamp, op: Op) -> Result<time::OffsetDateTime> {
    let ns = t.as_nanosecond();
    let remainder = ns.rem_euclid(1000);
    let floor = ns - remainder;
    let bound = if remainder != 0 && matches!(op, Op::Lt | Op::Ge) {
        floor + 1000
    } else {
        floor
    };
    time::OffsetDateTime::from_unix_timestamp_nanos(bound)
        .map_err(|e| invalid(format!("time out of range: {e}")))
}

fn exact_time(t: jiff::Timestamp) -> SqlFragment {
    let mut sql = SqlFragment::text("(");
    sql.param(t.as_nanosecond().to_string())
        .push("::numeric * 0.000000001)");
    sql
}

fn epoch_seconds(sql: SqlFragment, kind: Kind) -> SqlFragment {
    if kind.is_exact_time() {
        return sql;
    }
    let mut out = SqlFragment::text("extract(epoch from ");
    out.append(sql).push(")");
    out
}

// Render seconds and fractional seconds independently. Timestamp conversion
// sees only integral seconds, split into days and seconds to keep both exact.
fn time_text(seconds: &str) -> String {
    let whole = format!("floor({seconds})::bigint");
    let utc = format!(
        "timestamp 'epoch' + ({whole}/86400)::int * interval '1 day' + ({whole}%86400) * interval '1 second'"
    );
    let nanos = format!("trunc(({seconds}-floor({seconds}))*1000000000)::text");
    let fraction = format!("coalesce('.' || nullif(rtrim(lpad({nanos},9,'0'),'0'),''),'')");
    format!(
        r"regexp_replace(to_jsonb(({utc}) AT TIME ZONE 'UTC') #>> '{{}}', '(T[0-9]{{2}}:[0-9]{{2}}:[0-9]{{2}})', '\1' || {fraction})"
    )
}

fn native_time_comparison(lhs: SqlFragment, op: Op, t: jiff::Timestamp) -> Result<SqlFragment> {
    if matches!(op, Op::Eq | Op::Ne) && t.as_nanosecond().rem_euclid(1000) != 0 {
        // No known timestamp equals both adjacent ticks. PostgreSQL can
        // discard the contradictory seek, and NULL stays unknown under NOT.
        let mut out = SqlFragment::text(if op == Op::Ne { "(NOT (" } else { "((" });
        out.append(lhs.clone())
            .push(" = ")
            .param(time_bound(t, Op::Le)?)
            .push(" AND ")
            .append(lhs)
            .push(" = ")
            .param(time_bound(t, Op::Ge)?)
            .push("))");
        return Ok(out);
    }
    let mut out = SqlFragment::text("(");
    out.append(lhs)
        .push(" ")
        .push(op_sql(op))
        .push(" ")
        .param(time_bound(t, op)?)
        .push(")");
    Ok(out)
}

fn reverse_order(op: Op) -> Op {
    match op {
        Op::Lt => Op::Gt,
        Op::Le => Op::Ge,
        Op::Gt => Op::Lt,
        Op::Ge => Op::Le,
        _ => op,
    }
}

fn value_param(v: &Value) -> Result<Param> {
    Ok(match v {
        Value::Text(s) => Param::from(s.clone()),
        Value::Integer(i) => Param::from(*i),
        Value::Number(n) => Param::from(*n),
        Value::Bool(b) => Param::from(*b),
        Value::Time(_) => return Err(invalid("time parameter needs a physical representation")),
        Value::Id(u) => Param::from(*u),
        Value::List(_) | Value::Unknown | Value::Operand(_) => {
            return Err(invalid("non-scalar SQL parameter"));
        }
        Value::PlaceholderText(_) => return Err(invalid("unbound saved-query parameter")),
        Value::TimeRange { .. } => return Err(invalid("period comparison needs two bounds")),
    })
}

fn op_sql(op: Op) -> &'static str {
    match op {
        Op::Eq => "=",
        Op::Ne => "<>",
        Op::Lt => "<",
        Op::Le => "<=",
        Op::Gt => ">",
        Op::Ge => ">=",
        Op::Contains | Op::Prefix => unreachable!("handled before"),
    }
}

/// Every row field an expression names (not inside joins).
fn operand_fields(operand: &Operand, out: &mut Vec<FieldRef>) {
    operand.visit_fields(&mut |field| out.push(field.clone()));
}

fn column_name(f: &FieldRef) -> String {
    f.name()
}

impl<'c> Compiler<'c> {
    pub(crate) fn new(ctx: &'c Context, seq: i64) -> Self {
        Self {
            ctx,
            seq,
            at_head: false,
            source_history: false,
            watch_source: None,
            next: 0,
            calendar: None,
            indexed_words: false,
            native_output: false,
        }
    }

    /// Compile with the same calendar relations as execution, without
    /// populating them from the rows of the question.
    pub(super) fn describe(ctx: &'c Context, seq: i64, head: i64, plan: &Plan) -> Result<Compiled> {
        let mut compiler = Self::new(ctx, seq);
        compiler.at_head = seq == head;
        if calendar::needs_calendar(plan) {
            compiler.calendar = Some(calendar::setting(ctx));
        }
        compiler.compile(plan)
    }

    pub(super) fn for_head(ctx: &'c Context, seq: i64) -> Self {
        Self {
            at_head: true,
            ..Self::new(ctx, seq)
        }
    }

    fn alias(&mut self, prefix: &str) -> String {
        self.next += 1;
        format!("{prefix}{}", self.next)
    }

    fn template(cols: &Cols, s: &str) -> String {
        match cols {
            Cols::Base { t, a, .. } => s.replace("{t}", t).replace("{a}", a),
            Cols::Named { r, .. } => s.replace("{t}", r),
        }
    }

    fn named(cols: &Cols, name: &str) -> String {
        let Cols::Named { r, renamed, .. } = cols else {
            unreachable!("named columns require a relation")
        };
        format!(
            "{r}.{}",
            quote(renamed.get(name).map(String::as_str).unwrap_or(name))
        )
    }

    /// The SQL of a field at this read position: its relation, the end of a
    /// report as of the position, and the position itself as a parameter.
    fn positioned(&self, cols: &Cols, sql: &str) -> SqlFragment {
        let sql = sql.replace(fields::REPORT_END, &fields::report_end(self.at_head));
        let sql = Self::template(cols, &sql);
        let mut parts = sql.split("{seq}");
        let mut out = SqlFragment::text(parts.next().expect("one part"));
        for part in parts {
            out.param(self.seq).push(part);
        }
        out
    }

    fn table_of(cols: &Cols) -> Table {
        match cols {
            Cols::Base { table, .. } | Cols::Named { table, .. } => *table,
        }
    }

    /// Compile a whole query into its numbered answer.
    pub(crate) fn compile(&mut self, q: &Plan) -> Result<Compiled> {
        let inherited = self.source_history;
        self.source_history |= q.has_as_of();
        let result = self.compile_query(q);
        self.source_history = inherited;
        result
    }

    fn current_source_health(&self) -> bool {
        self.at_head && !self.source_history
    }

    fn order_candidates(q: &Plan) -> bool {
        fn exact_words(filter: &Expr) -> bool {
            match filter {
                Expr::Words(w) => !w.prefix(),
                Expr::And(items) => items.iter().all(exact_words),
                _ => false,
            }
        }
        q.ranked
            && matches!(
                &q.source,
                Source::Table {
                    table: Table::Events,
                    alias: None
                }
            )
            && q.filter.as_ref().is_some_and(exact_words)
            && q.stages
                .iter()
                .all(|stage| matches!(stage, Stage::Fields(_)))
    }

    fn compile_query(&mut self, q: &Plan) -> Result<Compiled> {
        let order_candidates = Self::order_candidates(q);
        let mut compiled = self.compile_relation(q, order_candidates)?;
        if order_candidates {
            // A count visits the whole selected relation and needs no rank sort.
            compiled.count = self.compile_relation(q, false)?.count;
        }
        Ok(compiled)
    }

    fn start_relation(
        &mut self,
        q: &Plan,
        order_candidates: bool,
        required: &[&Operand],
    ) -> Result<CompileState> {
        let (table, alias, similar) = self.check_source(q)?;
        let t = self.alias("t");
        let a = self.alias("a");
        let base = Cols::Base { table, alias, t, a };
        let (search, words) = self.word_search(q, table);
        let needed = self.needed_columns(q, table, alias, required);
        let search = SearchColumns {
            indexed: search,
            order_candidates,
            ranked: q.ranked && table.is_events(),
            words: &words,
            similar,
            snippet_requested: needed.snippet_requested,
        };
        self.base_relation(&base, needed, &search)
    }

    fn stages(&mut self, q: &Plan, state: &mut CompileState) -> Result<()> {
        if let Some(expression) = &q.filter {
            self.where_stage(state, expression)?;
        }
        for stage in &q.stages {
            match stage {
                Stage::Where(e) => self.where_stage(state, e)?,
                Stage::Sort(keys) => self.sort_stage(state, keys)?,
                Stage::Limit(n) => self.limit_stage(state, n)?,
                Stage::GroupFirst { keys, count } => self.group_first_stage(state, keys, count)?,
                Stage::Group(g) => self.group_stage(state, g)?,
                Stage::Join(join) => self.join_stage(state, join, join::Rows::Pairs)?,
                Stage::Match(join) => self.join_stage(state, join, join::Rows::Optional)?,
                Stage::Fields(operands) => self.fields_stage(state, operands)?,
                Stage::Attach {
                    name,
                    child,
                    window,
                } => self.attach(state, name, child, *window)?,
                Stage::AsOf(_) => {
                    self.alias("r");
                }
            }
        }
        Ok(())
    }

    fn compile_relation(&mut self, q: &Plan, order_candidates: bool) -> Result<Compiled> {
        let mut state = self.start_relation(q, order_candidates, &[])?;
        // A recall account displays native rows even when its selection
        // filters or orders by an intermediate user projection.
        let native = self.native_output.then(|| {
            let names = state
                .columns
                .iter()
                .map(|name| {
                    let alias = state.renamed[name].clone();
                    (name.clone(), alias)
                })
                .collect::<BTreeMap<_, _>>();
            state.internal.extend(names.values().cloned());
            (state.columns.clone(), state.withheld_columns.clone(), names)
        });
        self.stages(q, &mut state)?;
        let native = native.map(|(columns, withheld, names)| {
            state
                .internal
                .retain(|column| !names.values().any(|alias| alias == column));
            state.columns = columns;
            state.withheld_columns = withheld;
            names
        });
        self.numbered_answer(state, native.as_ref())
    }

    fn check_source(
        &self,
        q: &Plan,
    ) -> Result<(Table, Option<&'static Alias>, Option<uuid::Uuid>)> {
        let Source::Table { table, alias } = &q.source else {
            return Err(invalid(
                "walks and recall are answered by their own readers",
            ));
        };
        let table = *table;
        let similar = q.similar_reference()?;
        if similar.is_some() && !table.is_events() {
            return Err(invalid("similar ranks event rows"));
        }
        if q.stages.iter().any(|s| matches!(s, Stage::AsOf(_)))
            && !table.has_event_identity()
            && table != Table::Sources
        {
            return Err(invalid(format!(
                "`as of` supports event and source observations. {} have no commit history",
                table.name()
            )));
        }
        Ok((table, *alias, similar))
    }

    fn word_search<'a>(&mut self, q: &'a Plan, table: Table) -> (Vec<&'a Words>, Vec<String>) {
        let mut search = Vec::new();
        if table == Table::Events {
            if let Some(filter) = &q.filter {
                required_words(filter, &mut search);
            }
            for stage in &q.stages {
                let Stage::Where(filter) = stage else { break };
                required_words(filter, &mut search);
            }
        }
        self.indexed_words = !search.is_empty();

        // Words, for ranking and snippets.
        let mut words = Vec::new();
        if let Some(f) = &q.filter {
            words.extend(
                f.positive_words()
                    .into_iter()
                    .flat_map(|w| w.words.iter().cloned()),
            );
        }
        for s in &q.stages {
            if let Stage::Where(e) = s {
                words.extend(
                    e.positive_words()
                        .into_iter()
                        .flat_map(|w| w.words.iter().cloned()),
                );
            }
        }

        (search, words)
    }

    fn needed_columns(
        &self,
        q: &Plan,
        table: Table,
        alias: Option<&'static Alias>,
        required: &[&Operand],
    ) -> NeededColumns {
        let mut output: Vec<FieldRef> = Vec::new();
        for name in table.default_fields() {
            if alias.is_some() && *name == "payload" {
                continue;
            }
            output.push(FieldRef::Field(
                table.field(name).expect("default fields exist"),
            ));
        }
        if let Some(a) = alias {
            output.extend(a.fields.iter().map(FieldRef::Field));
        }
        let withheld_columns: Vec<String> = alias
            .into_iter()
            .flat_map(|a| a.fields.iter().map(|f| f.name.to_owned()))
            .collect();
        let mut needed = output.clone();
        q.visit_fields(&mut |field| needed.push(field.clone()));
        for operand in required {
            operand.visit_fields(&mut |field| needed.push(field.clone()));
        }
        let snippet_requested = needed
            .iter()
            .any(|field| matches!(field, FieldRef::BuiltIn(BuiltInField::Snippet)));
        needed.retain(|f| {
            !matches!(
                f,
                FieldRef::Output(_) | FieldRef::BuiltIn(BuiltInField::Snippet)
            )
        });
        let mut seen = std::collections::HashSet::new();
        needed.retain(|field| seen.insert(column_name(field)));

        NeededColumns {
            output,
            withheld_columns,
            needed,
            snippet_requested,
        }
    }

    fn base_relation(
        &mut self,
        base: &Cols,
        needed: NeededColumns,
        search: &SearchColumns<'_>,
    ) -> Result<CompileState> {
        let NeededColumns {
            output,
            withheld_columns,
            needed,
            ..
        } = needed;
        let table = Self::table_of(base);
        let ranked = search.ranked;
        let conds = self.base_conditions(base);
        let (select, renamed) = self.base_select(base, table, &needed, search)?;
        let from = self.base_from(base, table, search);
        let mut rel = SqlFragment::text("SELECT ");
        rel.append(SqlFragment::join(select, ", "))
            .push(" FROM ")
            .append(from);
        if !conds.is_empty() {
            rel.push(" WHERE ")
                .append(SqlFragment::join(conds, " AND "));
        }

        let mut columns: Vec<String> = output.iter().map(column_name).collect();
        if ranked {
            columns.push("snippet".into());
        }
        let group_order = Vec::new();
        let is_grouped = false;
        let sort: Option<Vec<sinex_query::SortKey>> = None;
        let limit: Option<u64> = None;
        let mut internal: Vec<String> = vec![
            "_withheld".into(),
            "_id".into(),
            "_event_id".into(),
            "_t".into(),
            "_s".into(),
            "_e".into(),
            "_inclusive".into(),
            "_has_span".into(),
            "_reach_unindexed".into(),
            "_parents".into(),
        ];
        if ranked {
            internal.push("_rank".into());
        }

        Ok(CompileState {
            table,
            ranked,
            rel,
            columns,
            withheld_columns,
            renamed,
            exact_times: BTreeSet::new(),
            ordinal: None,
            group_order,
            is_grouped,
            sort,
            limit,
            internal,
        })
    }

    fn base_select(
        &mut self,
        base: &Cols,
        table: Table,
        needed: &[FieldRef],
        search: &SearchColumns<'_>,
    ) -> Result<(Vec<SqlFragment>, BTreeMap<String, String>)> {
        let mut renamed = BTreeMap::new();
        let mut select = Vec::new();
        for f in needed {
            // Share the raw path across branches. Each consumer chooses
            // its own extraction from the event types selected in that branch.
            let mut c = match f {
                FieldRef::Payload { path, .. } => Self::payload_path(base, path),
                _ => self.field(base, f)?.0,
            };
            let alias = self.alias("c");
            renamed.insert(column_name(f), alias.clone());
            c.push(format!(" AS {}", quote(&alias)));
            select.push(c);
        }
        self.base_metadata(base, table, &mut select)?;
        if search.ranked {
            let mut r = if let Some(reference) = search.similar {
                crate::vectors::rank_sql(&Self::template(base, "{t}.id"), reference, self.seq)
            } else {
                self.rank(base, search.words)
            };
            r.push(" AS \"_rank\"");
            select.push(r);
        }
        if search.ranked || search.snippet_requested {
            let mut snippet = if search.ranked {
                self.snippet(base, search.words)
            } else {
                SqlFragment::text("NULL::text")
            };
            let alias = self.alias("c");
            renamed.insert("snippet".into(), alias.clone());
            snippet.push(format!(" AS {}", quote(&alias)));
            select.push(snippet);
        }
        Ok((select, renamed))
    }

    fn base_metadata(
        &self,
        base: &Cols,
        table: Table,
        select: &mut Vec<SqlFragment>,
    ) -> Result<()> {
        let withheld = if table.is_events() {
            Self::template(
                base,
                "CASE WHEN {t}.payload ? 'withheld' THEN {t}.payload END",
            )
        } else {
            "NULL::jsonb".into()
        };
        select.push(SqlFragment::text(format!("{withheld} AS \"_withheld\"")));
        let id = Self::template(base, fields::tiebreak(table));
        select.push(SqlFragment::text(format!("{id} AS \"_id\"")));
        let (event_id, parents) = if table.has_event_identity() {
            (id.as_str(), format!("ARRAY[{id}]::uuid[]"))
        } else {
            ("NULL::uuid", "ARRAY[]::uuid[]".into())
        };
        select.push(SqlFragment::text(format!("{event_id} AS \"_event_id\"")));
        select.push(SqlFragment::text(format!("{parents} AS \"_parents\"")));
        let when = self.main_time(base)?;
        let mut timestamp = when.clone();
        timestamp.push(" AS \"_t\"");
        select.push(timestamp);
        let (mut start, mut end, mut inclusive, mut has_span) = self.span_metadata(base)?;
        start.push(" AS \"_s\"");
        end.push(" AS \"_e\"");
        inclusive.push(" AS \"_inclusive\"");
        has_span.push(" AS \"_has_span\"");
        let mut reach_unindexed = self.reach_unindexed(base);
        reach_unindexed.push(" AS \"_reach_unindexed\"");
        select.extend([start, end, inclusive, has_span, reach_unindexed]);
        Ok(())
    }

    // A word outside PostgreSQL's most-common list can have the same
    // estimate as one with thousands of matches. Probe at most two mandatory
    // terms. A posting list which ends before the sentinel (including an
    // empty one) covers every possible winner. A full probe proves nothing.
    fn rank_pieces(from: &mut SqlFragment, first: &Words, indexed: &[&Words]) {
        let mut seen = BTreeSet::new();
        if !first.prefix() {
            seen.extend(first.words.iter());
        }
        let others: Vec<_> = indexed
            .iter()
            .filter(|w| !w.approximate() && !w.phrase() && !w.prefix())
            .flat_map(|w| &w.words)
            .filter(|term| seen.insert(*term))
            .collect();
        let probe = first
            .words
            .first()
            .zip(others.first().copied())
            .filter(|_| !first.prefix());
        let mut together = vec![Self::word_query(first).parenthesized()];
        for term in &others {
            let mut query = SqlFragment::text("plainto_tsquery('simple', ");
            query.param((*term).clone()).push(")");
            together.push(query);
        }
        for phrase in indexed.iter().filter(|w| w.phrase() && w.words.len() > 1) {
            together.push(Self::word_query(phrase).parenthesized());
        }
        if together.len() == 1 {
            from.push("core.search_text WHERE tsv @@ (")
                .append(Self::word_query(first))
                .push(")");
            return;
        }
        let together = SqlFragment::join(together, " && ");
        // A seed hit and a split event can both contain just the first
        // word. Require the remaining exact terms by event before opening
        // its compressed row. They need not occur in the ranking piece.
        let require_peers = |from: &mut SqlFragment, id: &str| {
            for term in &others {
                from.push(" AND EXISTS (SELECT 1 FROM core.search_text peer WHERE peer.event_id=")
                    .push(id)
                    .push(" AND peer.tsv @@ plainto_tsquery('simple', ")
                    .param((*term).clone())
                    .push(") OFFSET 0)");
            }
        };
        from.push("(");
        if let Some((head, other)) = probe {
            from.push(
                "WITH seed AS MATERIALIZED (
                SELECT ids FROM (
                  SELECT ARRAY(SELECT event_id FROM core.search_text
                    WHERE tsv @@ plainto_tsquery('simple', term) LIMIT 65) AS ids
                  FROM (VALUES (",
            )
            .param(head.clone())
            .push("), (")
            .param(other.clone())
            .push(
                ")) terms(term) OFFSET 0
                ) probes WHERE cardinality(ids) < 65 LIMIT 1
              ) SELECT event_id, part, text, tsv FROM core.search_text candidate
              WHERE event_id = ANY((SELECT ids FROM seed)::uuid[]) AND tsv @@ ",
            )
            .append(Self::word_query(first));
            require_peers(from, "candidate.event_id");
            from.push(" UNION ALL ");
        }
        // A single piece must satisfy all mandatory words together. For
        // split events also admit every other first-word piece, including
        // one outranking the piece that actually contains the phrase.
        // The visible event still undergoes the full predicate below.
        from.push("SELECT event_id, part, text, tsv FROM core.search_text WHERE tsv @@ (")
            .append(together.clone())
            .push(")");
        if probe.is_some() {
            from.push(" AND NOT EXISTS (SELECT 1 FROM seed)");
        }
        from.push(
            " UNION ALL SELECT p.event_id, p.part, p.text, p.tsv
             FROM (SELECT DISTINCT event_id FROM core.search_text WHERE part > 0) split
             CROSS JOIN LATERAL (SELECT event_id, part, text, tsv FROM core.search_text
                 WHERE event_id=split.event_id AND tsv @@ (",
        )
        .append(Self::word_query(first))
        .push(") AND NOT (tsv @@ (")
        .append(together)
        .push(")) OFFSET 0) p");
        if probe.is_some() {
            from.push(" WHERE NOT EXISTS (SELECT 1 FROM seed)");
            require_peers(from, "split.event_id");
        }
        from.push(") matching_pieces");
    }

    // Dense mandatory matches can repeatedly decompress the same segment
    // just to reject hidden rows. Read IDs and classes together by UUIDv7
    // day, source and kind. The range prunes chunks, ANY keeps exact IDs.
    // A few dozen scattered hits can span most of a cold segment. Keep
    // individual equality probes below 64 hits so Timescale can skip
    // compressed batches by ID. Unkeyed history and guarded readers also
    // keep direct seeks. All survivors still require the full event
    // visibility check and text predicate.
    // OFFSET 0 keeps that lookup after the screening join.
    fn screen_word_groups(from: &mut SqlFragment, hits: &str) {
        from.push(format!(
            "), groups AS (
                SELECT source, event_type, array_agg(event_id ORDER BY event_id) AS ids,
                       source IS NULL OR count(*) < 64 OR core.class_visible('guarded') AS direct
                FROM candidates
                GROUP BY source, event_type,
                    date_bin('1 day', uuid_extract_timestamp(event_id), '2000-01-01 00:00+00')
             ), screened AS MATERIALIZED (
                SELECT v.id FROM groups g CROSS JOIN LATERAL (
                    SELECT unnest(g.ids) AS id WHERE g.direct
                    UNION ALL
                    SELECT e.id FROM core.visible_events e
                    WHERE NOT g.direct AND e.source=g.source AND e.event_type=g.event_type
                      AND e.id BETWEEN g.ids[1] AND g.ids[cardinality(g.ids)]
                      AND e.id=ANY(g.ids) AND core.class_visible(e.class) OFFSET 0
                ) v
             )
             SELECT c.* FROM candidates c JOIN screened a ON a.id=c.event_id
             ORDER BY c.rank DESC NULLS LAST OFFSET 0) {hits}"
        ));
    }

    fn base_from(&mut self, base: &Cols, table: Table, search: &SearchColumns<'_>) -> SqlFragment {
        let current_health = self.current_source_health();
        let sql = fields::from(table, current_health);
        let mut from = if table == Table::Sources && current_health {
            let health = super::source_views::current(self.ctx);
            let (before, after) = health
                .split_once("{now}")
                .expect("source health needs a clock");
            let mut from = SqlFragment::text(Self::template(base, before));
            from.param(self.ctx.now.to_string())
                .push(Self::template(base, after));
            from
        } else {
            self.positioned(base, sql)
        };
        if let Some(&words) = search.indexed.first() {
            let hits = self.alias("words");
            let event = self.alias("event");
            let first = Words {
                words: words.words.iter().take(1).cloned().collect(),
                mode: if words.prefix() && words.words.len() == 1 {
                    query_language::ast::TextMode::Prefix
                } else {
                    query_language::ast::TextMode::Word
                },
            };
            let visible = self.alias("visible");
            // The first word is necessary on every selected row. Use the
            // index to find those events, choose one piece for ranking, then
            // let the complete filter examine the visible event and its text.
            let batch = search.order_candidates
                && search.words.len() > 1
                && search.indexed.iter().all(|word| !word.approximate());
            let key = self.alias("key");
            let text = if batch {
                format!(
                    "(SELECT text FROM core.search_text WHERE event_id={hits}.event_id AND part={hits}.part)"
                )
            } else {
                format!("{hits}.text")
            };
            from = SqlFragment::text(format!(
                "(SELECT {visible}.*, {hits}.rank AS _search_rank, {text} AS _search_text FROM ("
            ));
            if batch {
                from.push(format!(
                    "WITH candidates AS MATERIALIZED (
                    SELECT {hits}.*, {key}.source, {key}.event_type FROM ("
                ));
            }
            from.push("SELECT * FROM (SELECT DISTINCT ON (event_id) event_id, ")
                .push(if batch { "part, " } else { "text, " });
            if words.approximate() {
                // Compare with a matching extent of each piece, so an
                // unrelated paragraph does not dilute the word's score.
                let term = words.words.join(" ");
                from.push("word_similarity(")
                    .param(term.clone())
                    .push(", text) AS rank FROM core.search_text WHERE trigram AND text %> ")
                    .param(term);
            } else {
                from.push("ts_rank(tsv, plainto_tsquery('simple', ")
                    .param(search.words.join(" "))
                    .push(")) AS rank FROM ");
                Self::rank_pieces(&mut from, &first, &search.indexed);
            }
            // Archive membership depends only on the event ID. Reject a
            // whole archived hit before opening its compressed event chunk.
            from.push(" ORDER BY event_id, rank DESC, part) pieces WHERE ")
                .append(self.live_event_at("pieces.event_id"));
            if search.order_candidates && !batch {
                from.push(" ORDER BY rank DESC NULLS LAST");
            }
            // Compressed chunks are segmented by source and kind. A live
            // key gives both for this immutable ID. It is not a membership
            // test: unkeyed readings and historical hits may have no key.
            // Keep the two seeks separate so the planner can prune segments.
            from.push(format!(
                " OFFSET 0) {hits}
                 LEFT JOIN LATERAL (
                    SELECT source, event_type FROM core.live_equivalence
                    WHERE event_id={hits}.event_id LIMIT 1
                 ) {key} ON true"
            ));
            let key = if batch {
                Self::screen_word_groups(&mut from, &hits);
                &hits
            } else {
                &key
            };
            let lookup = format!(
                "SELECT {event}.* FROM core.visible_events {event}
                 WHERE {event}.id={hits}.event_id AND core.class_visible({event}.class)"
            );
            from.push(format!(
                " CROSS JOIN LATERAL (
                    {lookup} AND {key}.source IS NOT NULL
                      AND {event}.source={key}.source AND {event}.event_type={key}.event_type
                    UNION ALL
                    {lookup} AND {key}.source IS NULL
                    LIMIT 1
                 ) {visible}) "
            ));
            from.push(Self::template(base, "{t}"));
        }
        from
    }

    fn attach(
        &mut self,
        state: &mut CompileState,
        name: &str,
        child: &Plan,
        window: Option<sinex_query::ChildWindow>,
    ) -> Result<()> {
        use sinex_query::ChildWindow;
        if state.columns.iter().any(|column| column == name) {
            return Err(invalid(format!("duplicate attached column {name}")));
        }
        let parent = self.alias("parent");
        let column = self.alias("children");
        let compiled = self.inner_compiler(child)?.compile(child)?;
        let object = compiled.json_object();
        // Restrict candidates to the direct edges of this parent. The
        // normal child plan still applies visibility and the same read cut.
        let mut attached = SqlFragment::text(format!(
            "SELECT {parent}.*, (SELECT coalesce(jsonb_agg(child.value ORDER BY child._t NULLS LAST,child._event_id),'[]'::jsonb) FROM (SELECT {object} AS value,q._t,q._event_id FROM core.event_children_of({parent}._event_id) edge JOIN ("
        ));
        attached
            .append(compiled.answer)
            .push(") q ON q._event_id=edge.child");
        if let Some(window) = window {
            let count = match window {
                ChildWindow::First(n) => {
                    attached.push(" ORDER BY q._t NULLS LAST,q._event_id");
                    n
                }
                ChildWindow::Last(n) => {
                    attached.push(" ORDER BY q._t DESC NULLS FIRST,q._event_id DESC");
                    n
                }
            };
            attached
                .push(" LIMIT ")
                .param(i64::try_from(count).unwrap_or(i64::MAX));
        }
        attached
            .push(format!(") child) AS {} FROM (", quote(&column)))
            .append(std::mem::take(&mut state.rel))
            .push(format!(") {parent}"));
        state.rel = attached;
        state.columns.push(name.to_owned());
        state.set_column(name.to_owned(), column, false);
        Ok(())
    }

    fn sort_stage(
        &mut self,
        state: &mut CompileState,
        keys: &[sinex_query::SortKey],
    ) -> Result<()> {
        let r = self.alias("r");
        let cols = state.cols(&r);

        if state.limit.is_some() {
            state.rel = self.wrap(state, &r, &cols, false)?;
        }
        state.sort = Some(keys.to_vec());
        Ok(())
    }

    fn limit_stage(&mut self, state: &mut CompileState, n: &u64) -> Result<()> {
        let r = self.alias("r");
        let cols = state.cols(&r);

        if state.limit.is_some() {
            state.rel = self.wrap(state, &r, &cols, false)?;
        }
        state.limit = Some(*n);
        Ok(())
    }

    fn group_first_stage(
        &mut self,
        state: &mut CompileState,
        keys: &[Operand],
        count: &u64,
    ) -> Result<()> {
        let r = self.alias("r");
        let cols = state.cols(&r);

        state.rel = self.wrap(state, &r, &cols, false)?;
        let order = self.order(
            &cols,
            state.sort.as_deref(),
            state.is_grouped,
            state.ranked,
            &state.group_order,
        )?;
        let partition = keys
            .iter()
            .map(|key| self.operand(&cols, key).map(|(sql, _)| sql))
            .collect::<Result<Vec<_>>>()?;
        let rank = self.alias("group_rank");
        let next_ordinal = self.alias("o");
        let selected = self.alias("selected");
        let mut ranked_rows = SqlFragment::text(format!("SELECT {r}.*, row_number() OVER ("));
        if !partition.is_empty() {
            ranked_rows
                .push("PARTITION BY ")
                .append(SqlFragment::join(partition, ", "))
                .push(" ");
        }
        ranked_rows
            .push("ORDER BY ")
            .append(order.clone())
            .push(format!(
                ") AS {}, row_number() OVER (ORDER BY ",
                quote(&rank)
            ))
            .append(order)
            .push(format!(") AS {} FROM (", quote(&next_ordinal)))
            .append(std::mem::take(&mut state.rel))
            .push(format!(") {r}"));
        let mut survivors = SqlFragment::text("SELECT * FROM (");
        survivors
            .append(ranked_rows)
            .push(format!(
                ") {selected} WHERE {selected}.{} <= ",
                quote(&rank)
            ))
            .param(i64::try_from(*count).unwrap_or(i64::MAX));
        state.rel = survivors;
        state.ordinal = Some(next_ordinal);
        state.sort = None;
        Ok(())
    }

    fn group_stage(&mut self, state: &mut CompileState, g: &sinex_query::Group) -> Result<()> {
        let r = self.alias("r");
        let cols = state.cols(&r);

        state.rel = self.wrap(state, &r, &cols, true)?;
        let gr = self.alias("g");
        let gcols = Cols::Named {
            r: gr.clone(),
            table: state.table,
            grouped: state.is_grouped,
            renamed: state.renamed.clone(),
            exact_times: state.exact_times.clone(),
            ordinal: state.ordinal.clone(),
        };
        let mut identity_keys = Vec::new();
        let mut select = Vec::new();
        let mut names = Vec::new();
        let mut group_names = BTreeMap::new();
        let mut exact_times = BTreeSet::new();
        for k in &g.keys {
            let (sql, kind) = self.operand(&gcols, k)?;
            if kind.is_exact_time() {
                exact_times.insert(k.column());
            }
            let mut c = sql;
            let alias = self.alias("c");
            group_names.insert(k.column(), alias.clone());
            c.push(format!(" AS {}", quote(&alias)));
            identity_keys.push((alias, kind));
            select.push(c);
            names.push(k.column());
        }
        for agg in &g.aggregates {
            let (mut c, exact_time) = self.aggregate(&gcols, agg)?;
            if exact_time {
                exact_times.insert(agg.column());
            }
            let alias = self.alias("c");
            group_names.insert(agg.column(), alias.clone());
            c.push(format!(" AS {}", quote(&alias)));
            select.push(c);
            names.push(agg.column());
        }
        select.push(SqlFragment::text(format!(
    "ARRAY(SELECT DISTINCT parent::uuid FROM jsonb_array_elements(jsonb_agg(to_jsonb({gr}.\"_parents\"))) a(parents) CROSS JOIN LATERAL jsonb_array_elements_text(a.parents) p(parent) ORDER BY parent::uuid) AS \"_parents\""
)));
        let mut f = SqlFragment::text("SELECT ");
        f.append(SqlFragment::join(select, ", "))
            .push(" FROM (")
            .append(std::mem::take(&mut state.rel))
            .push(format!(") {gr}"));
        // By position: a key's parameters (zone, day start) are
        // separate placeholders each time they are written.
        if !identity_keys.is_empty() {
            let positions: Vec<String> = (1..=identity_keys.len()).map(|i| i.to_string()).collect();
            f.push(" GROUP BY ").push(positions.join(", "));
        }
        if let Some(fill) = &g.fill {
            f = self.fill(f, g, fill, &group_names)?;
            group_names.insert("coverage".into(), "coverage".into());
            names.push("coverage".into());
        }
        let identity = identity::group(&identity_keys);
        let mut identified = SqlFragment::text(format!(
            "SELECT g_identity.*, ({identity})::text AS \"_id\", NULL::uuid AS \"_event_id\", NULL::timestamptz AS \"_t\", NULL::timestamptz AS \"_s\", NULL::timestamptz AS \"_e\", true AS \"_inclusive\", false AS \"_has_span\", false AS \"_reach_unindexed\" FROM ("
        ));
        identified.append(f).push(") g_identity");
        state.rel = identified;
        state.withheld_columns.clear();
        state.columns = names;
        state.renamed = group_names;
        state.exact_times = exact_times;
        state.ordinal = None;
        state.group_order = state.columns.clone();
        state.internal = vec![
            "_id".into(),
            "_event_id".into(),
            "_t".into(),
            "_s".into(),
            "_e".into(),
            "_inclusive".into(),
            "_has_span".into(),
            "_reach_unindexed".into(),
            "_parents".into(),
        ];
        state.is_grouped = true;
        Ok(())
    }

    fn where_stage(&mut self, state: &mut CompileState, e: &Expr) -> Result<()> {
        if matches!(e, Expr::Similar { .. }) {
            return Ok(());
        }
        let r = self.alias("r");
        let cols = state.cols(&r);
        let filter = self.filter(&cols, e)?;
        self.apply_filter(state, &r, &cols, filter)
    }

    fn join_stage(
        &mut self,
        state: &mut CompileState,
        join: &Join,
        rows: join::Rows,
    ) -> Result<()> {
        let r = self.alias("r");
        let cols = state.cols(&r);
        let mut filter = expr::Filter::default();
        self.project_join(&cols, join, rows, &mut filter)?;
        self.apply_filter(state, &r, &cols, filter)
    }

    /// Apply a pending limit before matching. Only order that survives
    /// as part of a pair or a displayed row needs an ordinal.
    fn match_input(
        &mut self,
        state: &mut CompileState,
        r: &str,
        cols: &Cols,
        ordinal: Option<String>,
    ) -> Result<SqlFragment> {
        let input = self.wrap(state, r, cols, false)?;
        let Some(ordinal) = ordinal else {
            return Ok(input);
        };
        let order = self.order(
            cols,
            state.sort.as_deref(),
            state.is_grouped,
            state.ranked,
            &state.group_order,
        )?;
        let mut ordered = SqlFragment::text(format!("SELECT {r}.*, row_number() OVER (ORDER BY "));
        ordered
            .append(order)
            .push(format!(") AS {} FROM (", quote(&ordinal)))
            .append(input)
            .push(format!(") {r}"));
        state.ordinal = Some(ordinal);
        state.sort = None;
        Ok(ordered)
    }

    /// Predicates, order and citations all read the incoming names. Only
    /// the projection can replace a previous match or create a pair.
    fn apply_filter(
        &mut self,
        state: &mut CompileState,
        r: &str,
        cols: &Cols,
        filter: expr::Filter,
    ) -> Result<()> {
        let expr::Filter {
            inputs,
            chosen,
            condition,
            parents,
        } = filter;
        let mut sql = SqlFragment::new();
        if !inputs.is_empty() {
            sql.push("WITH ")
                .append(SqlFragment::join(inputs, ", "))
                .push(" ");
        }
        let ordinal = chosen.as_ref().map(|_| self.alias("o"));
        let outer = self.match_input(state, r, cols, ordinal)?;
        if parents.is_empty() {
            sql.push("SELECT *");
        } else {
            let kept = state
                .renamed
                .values()
                .chain(
                    state
                        .internal
                        .iter()
                        .filter(|name| !matches!(name.as_str(), "_id" | "_parents")),
                )
                .chain(state.ordinal.iter())
                .collect::<BTreeSet<_>>();
            let mut select: Vec<_> = kept
                .into_iter()
                .map(|name| SqlFragment::text(format!("{r}.{}", quote(name))))
                .collect();
            if let Some(i) = chosen.as_ref().and_then(|j| j.pair.as_ref()) {
                let pair_ordinal = self.alias("o");
                select.push(SqlFragment::text(format!(
                    "jsonb_build_array({r}.\"_id\", {i}.\"_id\")::text AS \"_id\", row_number() OVER (ORDER BY {r}.{}, {i}.\"_ordinal\") AS {}",
                    quote(state.ordinal.as_deref().expect("ordered outer relation")),
                    quote(&pair_ordinal)
                )));
                state.ordinal = Some(pair_ordinal);
            } else {
                select.push(SqlFragment::text(format!("{r}.\"_id\"")));
            }
            let mut cited =
                SqlFragment::text(format!("ARRAY(SELECT DISTINCT unnest({r}.\"_parents\" || "));
            cited
                .append(SqlFragment::join(parents, " || "))
                .push(")) AS \"_parents\"");
            select.push(cited);
            if let Some(joined) = &chosen {
                for (visible, (name, value, exact_time)) in joined
                    .columns
                    .iter()
                    .map(|column| (true, column))
                    .chain(joined.hidden_columns.iter().map(|column| (false, column)))
                {
                    let alias = self.alias("c");
                    select.push(SqlFragment::text(format!("{value} AS {}", quote(&alias))));
                    if visible && !state.columns.contains(name) {
                        state.columns.push(name.clone());
                    }
                    state.set_column(name.clone(), alias, *exact_time);
                }
            }
            sql.push("SELECT ").append(SqlFragment::join(select, ", "));
        }
        sql.push(" FROM (").append(outer).push(format!(") {r}"));
        if let Some(row) = chosen {
            sql.push(" ").append(row.lateral);
        }
        if !condition.is_empty() {
            sql.push(" WHERE ").append(condition);
        }
        state.rel = sql;
        Ok(())
    }

    fn fields_stage(&mut self, state: &mut CompileState, operands: &[Operand]) -> Result<()> {
        let r = self.alias("r");
        let cols = state.cols(&r);

        let mut selected_fields = SqlFragment::text(format!("SELECT {r}.*"));
        // Projection preserves the hidden time, identity and any earlier
        // ordinal. Only materialize an order that projection can hide or
        // change, such as explicit sort keys or a group's original columns.
        if state.sort.is_some() || (state.ordinal.is_none() && (state.is_grouped || state.ranked)) {
            let order = self.order(
                &cols,
                state.sort.as_deref(),
                state.is_grouped,
                state.ranked,
                &state.group_order,
            )?;
            let next_ordinal = self.alias("o");
            selected_fields
                .push(", row_number() OVER (ORDER BY ")
                .append(order)
                .push(format!(") AS {}", quote(&next_ordinal)));
            state.ordinal = Some(next_ordinal);
        }
        let mut selected_names = BTreeMap::new();
        let mut exact_times = BTreeSet::new();
        for operand in operands {
            let (value, kind) = self.operand(&cols, operand)?;
            if kind.is_exact_time() {
                exact_times.insert(operand.column());
            }
            let alias = self.alias("c");
            selected_fields
                .push(", ")
                .append(value)
                .push(format!(" AS {}", quote(&alias)));
            selected_names.insert(operand.column(), alias);
        }
        selected_fields
            .push(" FROM (")
            .append(std::mem::take(&mut state.rel))
            .push(format!(") {r}"));
        if let Some(n) = state.limit.take() {
            let order = self.order(
                &cols,
                state.sort.as_deref(),
                state.is_grouped,
                state.ranked,
                &state.group_order,
            )?;
            selected_fields
                .push(" ORDER BY ")
                .append(order)
                .push(" LIMIT ")
                .param(n as i64);
        }
        state.rel = selected_fields;
        state.withheld_columns = operands
            .iter()
            .filter_map(|operand| {
                let mut fields = Vec::new();
                operand_fields(operand, &mut fields);
                fields
                    .iter()
                    .any(|field| state.withheld_columns.contains(&column_name(field)))
                    .then(|| operand.column())
            })
            .collect();
        state.columns = operands.iter().map(Operand::column).collect();
        state.renamed = selected_names;
        state.exact_times = exact_times;
        state.sort = None;
        Ok(())
    }

    fn aggregate(&self, gcols: &Cols, agg: &sinex_query::Aggregate) -> Result<(SqlFragment, bool)> {
        Ok(match (&agg.function, &agg.argument) {
            (AggFn::Count, None) => (SqlFragment::text("count(*)"), false),
            (func, Some(f)) => {
                let (arg, kind) = self.operand(gcols, f)?;
                let arg = if kind == Kind::Typed(FieldType::Json)
                    && matches!(func, AggFn::Sum | AggFn::Avg)
                {
                    Self::json_as(arg, &Value::Number(0.0))
                } else {
                    arg
                };
                let mut c = SqlFragment::text(match func {
                    AggFn::Count => "count(",
                    AggFn::Sum => "sum(",
                    AggFn::Min => "min(",
                    AggFn::Max => "max(",
                    AggFn::Avg => "avg(",
                    AggFn::CountDistinct => "count(DISTINCT ",
                });
                c.append(arg).push(")");
                (
                    c,
                    matches!(func, AggFn::Min | AggFn::Max) && kind.is_exact_time(),
                )
            }
            (_, None) => return Err(invalid("this aggregate needs a field")),
        })
    }

    fn numbered_answer(
        &mut self,
        mut state: CompileState,
        native: Option<&BTreeMap<String, String>>,
    ) -> Result<Compiled> {
        let r = self.alias("z");
        let cols = Cols::Named {
            r: r.clone(),
            table: state.table,
            grouped: state.is_grouped,
            renamed: state.renamed,
            exact_times: state.exact_times.clone(),
            ordinal: state.ordinal,
        };
        let order = self.order(
            &cols,
            state.sort.as_deref(),
            state.is_grouped,
            state.ranked,
            &state.group_order,
        )?;
        let mut out_cols: Vec<String> = state
            .columns
            .iter()
            .enumerate()
            .map(|(index, c)| {
                format!(
                    "{} AS {}",
                    native.and_then(|names| names.get(c)).map_or_else(
                        || Self::named(&cols, c),
                        |alias| format!("{r}.{}", quote(alias)),
                    ),
                    quote(&format!("_value{index}"))
                )
            })
            .collect();
        out_cols.extend(state.internal.iter().map(|c| format!("{r}.{}", quote(c))));
        let mut count = SqlFragment::text("SELECT count(*) FROM (");
        match state.limit {
            Some(n) => count
                .push("SELECT 1 FROM (")
                .append(state.rel.clone())
                .push(format!(") {r} ORDER BY "))
                .append(order.clone())
                .push(" LIMIT ")
                .param(n as i64),
            None => count.append(state.rel.clone()),
        };
        count.push(") c");
        let terms = self.order_terms(
            &cols,
            state.sort.as_deref(),
            state.is_grouped,
            state.ranked,
            &state.group_order,
        )?;
        let mut keys = Vec::new();
        let mut key_columns = Vec::new();
        let mut types = Vec::new();
        for (index, (term, descending)) in terms.into_iter().enumerate() {
            let name = format!("_k{index}");
            let mut ty = SqlFragment::text("pg_typeof(");
            ty.append(term.clone()).push(")::text");
            types.push(ty);
            let mut key_column = term;
            key_column.push(format!(" AS {}", quote(&name)));
            key_columns.push(key_column);
            keys.push((name, descending));
        }
        let mut type_array = SqlFragment::text("jsonb_build_array(");
        type_array
            .append(SqlFragment::join(types, ", "))
            .push(") AS \"_key_types\"");
        key_columns.push(type_array);
        key_columns.push(SqlFragment::text(format!(
            "{r}.\"_id\"::text AS \"_row_identity\""
        )));
        let mut answer = SqlFragment::text("SELECT ");
        answer
            .push(out_cols.join(", "))
            .push(", ")
            .append(SqlFragment::join(key_columns, ", "))
            .push(" FROM (")
            .append(std::mem::take(&mut state.rel))
            .push(format!(") {r}"));
        if let Some(n) = state.limit {
            answer.push(" ORDER BY ").append(order);
            answer.push(" LIMIT ").param(n as i64);
        }
        Ok(Compiled {
            answer,
            count,
            table: state.table,
            columns: state.columns,
            keys,
            exact_times: if native.is_some() {
                BTreeSet::new()
            } else {
                state.exact_times
            },
            withheld_columns: state.withheld_columns,
        })
    }

    /// Apply a pending sort and limit by wrapping the relation.
    fn wrap(
        &mut self,
        state: &mut CompileState,
        r: &str,
        cols: &Cols,
        take_sort: bool,
    ) -> Result<SqlFragment> {
        let rel = std::mem::take(&mut state.rel);
        let sort = if take_sort {
            state.sort.take()
        } else {
            state.sort.clone()
        };
        let Some(n) = state.limit.take() else {
            return Ok(rel);
        };
        let order = self.order(
            cols,
            sort.as_deref(),
            state.is_grouped,
            state.ranked,
            &state.group_order,
        )?;
        let mut f = SqlFragment::text("SELECT * FROM (");
        f.append(rel)
            .push(format!(") {r} ORDER BY "))
            .append(order)
            .push(" LIMIT ")
            .param(n as i64);
        Ok(f)
    }

    /// The order of rows: the explicit sort with unknowns last, then the
    /// default (relevance when ranked, else time), then the row's own key.
    fn order(
        &self,
        cols: &Cols,
        sort: Option<&[sinex_query::SortKey]>,
        grouped: bool,
        ranked: bool,
        group_columns: &[String],
    ) -> Result<SqlFragment> {
        let terms = self.order_terms(cols, sort, grouped, ranked, group_columns)?;
        Ok(SqlFragment::join(
            terms
                .into_iter()
                .map(|(mut f, descending)| {
                    f.push(if descending {
                        " DESC NULLS LAST"
                    } else {
                        " ASC NULLS LAST"
                    });
                    f
                })
                .collect(),
            ", ",
        ))
    }
    fn order_terms(
        &self,
        cols: &Cols,
        sort: Option<&[sinex_query::SortKey]>,
        grouped: bool,
        ranked: bool,
        group_columns: &[String],
    ) -> Result<Vec<(SqlFragment, bool)>> {
        let Cols::Named { r, .. } = cols else {
            unreachable!("order requires a named relation")
        };
        let mut parts = Vec::new();
        if let Some(keys) = sort {
            for k in keys {
                let f = match &k.key {
                    SortBy::Rank if ranked && !grouped => {
                        SqlFragment::text(format!("{r}.\"_rank\""))
                    }
                    SortBy::Rank => {
                        return Err(invalid("sort rank needs a ranked query over rows"));
                    }
                    SortBy::Operand(o) => self.operand(cols, o)?.0,
                };
                parts.push((f, k.descending));
            }
        }
        if let Cols::Named {
            ordinal: Some(ordinal),
            ..
        } = cols
        {
            parts.push((SqlFragment::text(format!("{r}.{}", quote(ordinal))), false));
        } else if grouped {
            for c in group_columns {
                parts.push((SqlFragment::text(Self::named(cols, c)), false));
            }
        } else {
            if sort.is_none() && ranked {
                parts.push((SqlFragment::text(format!("{r}.\"_rank\"")), true));
            }
            parts.push((SqlFragment::text(format!("{r}.\"_t\"")), false));
        }
        parts.push((
            SqlFragment::text(format!("{r}.\"_id\"::text COLLATE \"C\"")),
            false,
        ));
        Ok(parts)
    }
}

pub(super) mod identity;
