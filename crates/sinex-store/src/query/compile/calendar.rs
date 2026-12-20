//! Operation-local SQL lowering of the shared logical-day boundaries.
//! The private temporary relation belongs to one trusted connection. It is
//! initialized before its outer read-only snapshot; preparation writes only
//! temporary rows and reads all operands through that same input snapshot.
use super::*;
use crate::query::{signals, sql};
use jiff::civil::Date;
use query_language::time::DaySetting;
use std::{collections::BTreeMap, future::Future, pin::Pin};

const BATCH: usize = 2048;

pub async fn initialize(conn: &mut sqlx::PgConnection) -> Result<()> {
    sqlx::query("CREATE TEMP TABLE IF NOT EXISTS sinex_query_days (setting text NOT NULL, ordinal bigint NOT NULL, day text NOT NULL, week text, weekday text NOT NULL, month text NOT NULL, year bigint NOT NULL, month_day text NOT NULL, week_from_ns numeric, month_from_ns numeric, from_ns numeric NOT NULL, until_ns numeric NOT NULL, PRIMARY KEY(setting,ordinal)) ON COMMIT PRESERVE ROWS").execute(&mut *conn).await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS sinex_query_days_start ON sinex_query_days(setting,from_ns)",
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query("CREATE TEMP TABLE IF NOT EXISTS sinex_query_offsets (setting text NOT NULL, from_ns numeric NOT NULL, until_ns numeric NOT NULL, offset_seconds integer NOT NULL, PRIMARY KEY(setting,from_ns)) ON COMMIT PRESERVE ROWS").execute(&mut *conn).await?;
    sqlx::query("TRUNCATE pg_temp.sinex_query_days, pg_temp.sinex_query_offsets")
        .execute(conn)
        .await?;
    Ok(())
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Stats {
    pub input_rows: u64,
    pub max_input_batch: usize,
    pub max_boundary_batch: usize,
}

pub(crate) fn setting(ctx: &Context) -> String {
    format!("{} {}", ctx.zone_name(), ctx.day_start)
}

fn calendar_operands(operand: &Operand, out: &mut Vec<(TimeFn, FieldRef)>) {
    query_language::depth::deeper(|| match operand {
        Operand::TimeFn(func, field) => out.push((*func, field.clone())),
        Operand::Arithmetic { left, right, .. } | Operand::Glob { left, right } => {
            calendar_operands(left, out);
            calendar_operands(right, out);
        }
        Operand::CaseEqual { left, right, value } => {
            calendar_operands(left, out);
            calendar_operands(right, out);
            calendar_operands(value, out);
        }
        Operand::Text(value)
        | Operand::Absolute(value)
        | Operand::Length(value)
        | Operand::Named { operand: value, .. } => calendar_operands(value, out),
        Operand::Literal {
            value: Value::Operand(value),
            ..
        } => calendar_operands(value, out),
        _ => {}
    })
}
fn expression_operands(e: &Expr, out: &mut Vec<(TimeFn, FieldRef)>) {
    query_language::depth::deeper(|| match e {
        Expr::And(items) | Expr::Or(items) => {
            items.iter().for_each(|item| expression_operands(item, out))
        }
        Expr::Not(e) => expression_operands(e, out),
        Expr::Compare { lhs, rhs, .. } => {
            calendar_operands(lhs, out);
            if let Value::Operand(rhs) = rhs {
                calendar_operands(rhs, out);
            }
        }
        Expr::Exists(lhs) | Expr::Within { lhs, .. } => calendar_operands(lhs, out),
        Expr::Truth { operand, .. } => calendar_operands(operand, out),
        _ => {}
    })
}
fn without_calendar_operands(e: &Expr) -> Option<Expr> {
    query_language::depth::deeper(|| {
        let mut needs = Vec::new();
        expression_operands(e, &mut needs);
        if needs.is_empty() {
            return Some(e.clone());
        }
        if let Expr::And(items) = e {
            let mut kept: Vec<_> = items.iter().filter_map(without_calendar_operands).collect();
            match kept.len() {
                0 => None,
                1 => kept.pop(),
                _ => Some(Expr::And(kept)),
            }
        } else {
            None
        }
    })
}
fn stage_operands(stage: &Stage) -> Vec<(TimeFn, FieldRef)> {
    let mut out = Vec::new();
    match stage {
        Stage::Where(e) => expression_operands(e, &mut out),
        Stage::GroupFirst { keys, .. } => {
            for key in keys {
                calendar_operands(key, &mut out);
            }
        }
        Stage::Group(g) => {
            for key in &g.keys {
                calendar_operands(key, &mut out);
            }
            for aggregate in &g.aggregates {
                if let Some(argument) = &aggregate.argument {
                    calendar_operands(argument, &mut out);
                }
            }
        }
        Stage::Fields(columns) => {
            for column in columns {
                calendar_operands(column, &mut out);
            }
        }
        Stage::Sort(keys) => {
            for key in keys {
                if let SortBy::Operand(op) = &key.key {
                    calendar_operands(op, &mut out);
                }
            }
        }
        _ => {}
    }
    let mut unique = Vec::new();
    for op in out {
        if !unique.contains(&op) {
            unique.push(op);
        }
    }
    unique
}
fn order_queries(filter: &Expr) -> Vec<&Join> {
    let mut pending = vec![filter];
    let mut orders = Vec::new();
    while let Some(expr) = pending.pop() {
        match expr {
            Expr::Order(join) => orders.push(join.as_ref()),
            Expr::And(items) | Expr::Or(items) => pending.extend(items.iter().rev()),
            Expr::Not(inner) => pending.push(inner),
            _ => {}
        }
    }
    orders
}

fn choice_operands(join: &Join) -> Vec<(TimeFn, FieldRef)> {
    let mut fields = Vec::new();
    for key in &join.pick {
        if let SortBy::Operand(operand) = &key.key {
            calendar_operands(operand, &mut fields);
        }
    }
    fields
}

pub(super) fn needs_calendar(q: &Plan) -> bool {
    query_language::depth::deeper(|| {
        let nested = |join: &Join| !choice_operands(join).is_empty() || needs_calendar(&join.inner);
        let mut out = Vec::new();
        if let Some(filter) = &q.filter {
            expression_operands(filter, &mut out);
            if order_queries(filter).into_iter().any(nested) {
                return true;
            }
        }
        !out.is_empty()
            || q.stages.iter().any(|stage| {
                !stage_operands(stage).is_empty()
                    || match stage {
                        Stage::Join(join) | Stage::Match(join) => nested(join),
                        Stage::Where(filter) => order_queries(filter).into_iter().any(nested),
                        _ => false,
                    }
            })
    })
}

pub(crate) async fn compile(
    conn: &mut sqlx::PgConnection,
    ctx: &Context,
    seq: i64,
    q: &Plan,
) -> Result<Compiled> {
    let (compiled, _) = compile_with_stats(conn, ctx, seq, q).await?;
    Ok(compiled)
}
pub(crate) async fn compile_with_stats(
    conn: &mut sqlx::PgConnection,
    ctx: &Context,
    seq: i64,
    q: &Plan,
) -> Result<(Compiled, Stats)> {
    let (mut compiler, stats) = prepare_compiler(conn, ctx, seq, q, None).await?;
    Ok((compiler.compile(q)?, stats))
}

pub(in crate::query) async fn compile_watch(
    conn: &mut sqlx::PgConnection,
    ctx: &Context,
    seq: i64,
    q: &Plan,
    scope: signals::Scope,
) -> Result<Compiled> {
    let (mut compiler, _) = prepare_compiler(conn, ctx, seq, q, Some(scope)).await?;
    compiler.compile(q)
}

/// Keep the authored selection and expose its native event columns.
pub(in crate::query) async fn compile_native(
    conn: &mut sqlx::PgConnection,
    ctx: &Context,
    seq: i64,
    q: &Plan,
) -> Result<Compiled> {
    let (mut compiler, _) = prepare_compiler(conn, ctx, seq, q, None).await?;
    compiler.native_output = true;
    compiler.compile(q)
}

async fn prepare_compiler<'c>(
    conn: &mut sqlx::PgConnection,
    ctx: &'c Context,
    seq: i64,
    q: &Plan,
    scope: Option<signals::Scope>,
) -> Result<(Compiler<'c>, Stats)> {
    let mut compiler = Compiler::new(ctx, seq);
    compiler.at_head = match scope {
        Some(scope) => scope.head == seq,
        None => crate::query::current_seq(conn).await? == seq,
    };
    compiler.watch_source = scope.map(|scope| scope.source);
    if !needs_calendar(q) {
        return Ok((compiler, Stats::default()));
    }
    let day = ctx.clock()?.day;
    compiler.calendar = Some(setting(ctx));
    if matches!(scope.map(|s| s.purpose), Some(signals::Purpose::Author)) {
        // PostgreSQL needs the relations to check the SQL. Only execution
        // needs their contents, which can require scanning unbounded inputs.
        initialize(conn).await?;
        return Ok((compiler, Stats::default()));
    }
    let exists: bool =
        sqlx::query_scalar("SELECT to_regclass('pg_temp.sinex_query_days') IS NOT NULL")
            .fetch_one(&mut *conn)
            .await?;
    if !exists {
        return Err(invalid(
            "initialize the trusted query calendar before its read-only snapshot",
        ));
    }
    let mut prepare = Preparation {
        compiler,
        day,
        cursor: 0,
        stats: Stats::default(),
    };
    prepare.query(conn, q).await?;
    Ok((prepare.compiler, prepare.stats))
}

impl Compiler<'_> {
    /// A selected calendar label keeps its shared bucket boundary.
    pub(super) fn time_bucket_label(
        &self,
        func: TimeFn,
        value: SqlFragment,
    ) -> Result<SqlFragment> {
        let (label, boundary) = match func {
            TimeFn::Day => ("day", "from_ns"),
            TimeFn::Week => ("week", "week_from_ns"),
            TimeFn::Month => ("month", "month_from_ns"),
            _ => return Err(invalid("this calendar label does not yield a time bucket")),
        };
        let setting = self
            .calendar
            .as_ref()
            .ok_or_else(|| invalid("logical-day SQL requires shared boundary preparation"))?;
        let mut out = SqlFragment::text(format!(
            "(SELECT d.{boundary} * 0.000000001 FROM pg_temp.sinex_query_days d WHERE d.setting="
        ));
        out.param(setting.clone())
            .push(format!(" AND d.{label}="))
            .append(value)
            .push(" ORDER BY d.from_ns LIMIT 1)");
        Ok(out)
    }
    /// Calendar arithmetic uses the instant at the shared bucket boundary.
    pub(super) fn time_bucket(&self, func: TimeFn, seconds: SqlFragment) -> Result<SqlFragment> {
        let column = match func {
            TimeFn::Day => "from_ns",
            TimeFn::Week => "week_from_ns",
            TimeFn::Month => "month_from_ns",
            _ => {
                return Err(invalid(
                    "this calendar function does not yield a time bucket",
                ));
            }
        };
        let setting = self
            .calendar
            .as_ref()
            .ok_or_else(|| invalid("logical-day SQL requires shared boundary preparation"))?;
        let mut ns = SqlFragment::text("(");
        ns.append(seconds).push("*1000000000)");
        let mut out = SqlFragment::text(format!(
            "(SELECT d.{column} * 0.000000001 FROM pg_temp.sinex_query_days d WHERE d.setting="
        ));
        out.param(setting.clone())
            .push(" AND d.from_ns<=")
            .append(ns.clone())
            .push(" AND ")
            .append(ns)
            .push("<d.until_ns ORDER BY d.from_ns DESC LIMIT 1)");
        Ok(out)
    }
}

#[derive(serde::Serialize)]
struct Boundary {
    ordinal: i64,
    day: String,
    week: Option<String>,
    weekday: &'static str,
    month: String,
    year: i16,
    month_day: String,
    week_from_ns: Option<String>,
    month_from_ns: Option<String>,
    from_ns: String,
    until_ns: String,
}
#[derive(serde::Serialize)]
struct OffsetSpan {
    from_ns: String,
    until_ns: String,
    offset_seconds: i32,
}
struct Preparation<'a> {
    compiler: Compiler<'a>,
    day: DaySetting,
    cursor: usize,
    stats: Stats,
}
impl Preparation<'_> {
    fn row(&self, date: Date, func: TimeFn) -> Result<Boundary> {
        let bounds = self.day.day(date).map_err(|e| invalid(e.to_string()))?;
        let monday = date
            .checked_sub(jiff::Span::new().days(i64::from(date.weekday().to_monday_zero_offset())))
            .ok();
        if func == TimeFn::Week && monday.is_none() {
            return Err(invalid("week is outside the supported calendar"));
        }
        let month = Date::new(date.year(), date.month(), 1).map_err(|e| invalid(e.to_string()))?;
        let bucket_start = |date: Option<Date>, required: bool| -> Result<Option<String>> {
            match date.map(|date| self.day.day(date)).transpose() {
                Ok(bounds) => Ok(bounds.map(|bounds| bounds.start.as_nanosecond().to_string())),
                Err(error) if required => Err(invalid(error.to_string())),
                Err(_) => Ok(None),
            }
        };
        let ordinal = query_language::time::days_between(jiff::civil::date(1970, 1, 1), date)
            .map_err(|e| invalid(e.to_string()))?;
        use query_language::time::label;
        Ok(Boundary {
            ordinal,
            day: label::day(date),
            week: monday.map(|_| label::week(date)),
            weekday: label::weekday(date),
            month: label::month(date),
            year: date.year(),
            week_from_ns: bucket_start(monday, func == TimeFn::Week)?,
            month_from_ns: bucket_start(Some(month), func == TimeFn::Month)?,
            month_day: label::month_day(date),
            from_ns: bounds.start.as_nanosecond().to_string(),
            until_ns: bounds.end.as_nanosecond().to_string(),
        })
    }
    async fn insert(&mut self, conn: &mut sqlx::PgConnection, rows: Vec<Boundary>) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        self.stats.max_boundary_batch = self.stats.max_boundary_batch.max(rows.len());
        let mut offsets = Vec::new();
        for row in &rows {
            self.offset_spans(row, &mut offsets)?;
        }
        let setting = self
            .compiler
            .calendar
            .as_deref()
            .expect("calendar prepared");
        let offsets = serde_json::to_string(&offsets).map_err(|e| invalid(e.to_string()))?;
        sqlx::query("INSERT INTO pg_temp.sinex_query_offsets(setting,from_ns,until_ns,offset_seconds) SELECT $1,r.* FROM jsonb_to_recordset($2::jsonb) AS r(from_ns numeric,until_ns numeric,offset_seconds integer) ON CONFLICT(setting,from_ns) DO NOTHING").bind(setting).bind(offsets).execute(&mut *conn).await?;
        let rows = serde_json::to_string(&rows).map_err(|e| invalid(e.to_string()))?;
        sqlx::query("INSERT INTO pg_temp.sinex_query_days(setting,ordinal,day,week,weekday,month,year,month_day,week_from_ns,month_from_ns,from_ns,until_ns) SELECT $1,r.* FROM jsonb_to_recordset($2::jsonb) AS r(ordinal bigint,day text,week text,weekday text,month text,year bigint,month_day text,week_from_ns numeric,month_from_ns numeric,from_ns numeric,until_ns numeric) ON CONFLICT(setting,ordinal) DO NOTHING").bind(setting).bind(rows).execute(conn).await?;
        Ok(())
    }
    fn offset_spans(&self, row: &Boundary, out: &mut Vec<OffsetSpan>) -> Result<()> {
        let instant = |ns: &str| -> Result<jiff::Timestamp> {
            let ns = ns.parse::<i128>().map_err(|e| invalid(e.to_string()))?;
            jiff::Timestamp::from_nanosecond(ns).map_err(|e| invalid(e.to_string()))
        };
        let mut from = instant(&row.from_ns)?;
        let until = instant(&row.until_ns)?;
        for end in self
            .compiler
            .ctx
            .zone
            .following(from)
            .map(|transition| transition.timestamp())
            .take_while(|at| *at < until)
            .chain(std::iter::once(until))
        {
            out.push(OffsetSpan {
                from_ns: from.as_nanosecond().to_string(),
                until_ns: end.as_nanosecond().to_string(),
                offset_seconds: self.compiler.ctx.zone.to_offset(from).seconds(),
            });
            from = end;
        }
        Ok(())
    }
    async fn interval(
        &mut self,
        conn: &mut sqlx::PgConnection,
        from: jiff::Timestamp,
        to: jiff::Timestamp,
        func: TimeFn,
    ) -> Result<()> {
        if from >= to {
            return Ok(());
        }
        let mut date = self
            .day
            .logical_day(from)
            .map_err(|e| invalid(e.to_string()))?;
        let end = self
            .day
            .logical_day(
                to.checked_sub(jiff::SignedDuration::from_nanos(1))
                    .map_err(|e| invalid(e.to_string()))?,
            )
            .map_err(|e| invalid(e.to_string()))?;
        let mut rows = Vec::new();
        loop {
            rows.push(self.row(date, func)?);
            if rows.len() == BATCH {
                self.insert(conn, std::mem::take(&mut rows)).await?;
            }
            if date == end {
                break;
            }
            date = date.tomorrow().map_err(|e| invalid(e.to_string()))?;
        }
        self.insert(conn, rows).await
    }
    async fn field(
        &mut self,
        conn: &mut sqlx::PgConnection,
        prefix: &Plan,
        field: &FieldRef,
        func: TimeFn,
    ) -> Result<()> {
        if let Some((from, to)) = prefix.finite_time_bounds(field) {
            // SQL timestamp parameters have a microsecond grid. Include the
            // adjacent grid points in this candidate superset; SQL keeps the
            // original predicates and boundary membership compares full nanoseconds.
            let from = from
                .checked_sub(jiff::SignedDuration::from_micros(1))
                .unwrap_or(from);
            let to = to
                .checked_add(jiff::SignedDuration::from_micros(1))
                .unwrap_or(to);
            return self.interval(conn, from, to, func).await;
        }
        let mut selected = prefix.clone();
        selected
            .stages
            .push(Stage::Fields(vec![Operand::Field(field.clone())]));
        let (sql, params) = {
            let compiled = self.compiler.compile(&selected)?;
            let mut value = SqlFragment::text(compiled.output_column(&field.name())?);
            let mut kind = Kind::Typed(FieldType::Time);
            if let FieldRef::Output(column) = field
                && let Some(func @ (TimeFn::Day | TimeFn::Week | TimeFn::Month)) =
                    column.time_function()
            {
                value = self.compiler.time_bucket_label(func, value)?;
                kind = Kind::ExactTime;
            } else if matches!(Operand::Field(field.clone()).field_type()?, FieldType::Json) {
                value = Compiler::typed_json(value, FieldType::Time);
            } else if compiled.exact_times.contains(&field.name()) {
                kind = Kind::ExactTime;
            }
            // Boundaries are aligned to nanoseconds, so the containing tick
            // prepares the same day even after fractional duration arithmetic.
            let mut input = SqlFragment::text("SELECT DISTINCT floor(");
            input
                .append(epoch_seconds(value.clone(), kind))
                .push("*1000000000)::text FROM (")
                .append(compiled.answer)
                .push(") q WHERE ")
                .append(value)
                .push(" IS NOT NULL");
            self.cursor += 1;
            let mut statement = SqlFragment::text(format!(
                "DECLARE sinex_day_inputs_{} NO SCROLL CURSOR FOR ",
                self.cursor
            ));
            statement.append(input);
            statement.render()
        };
        sql::bind_scalar(sqlx::query_scalar::<_, String>(&sql), params)
            .fetch_optional(&mut *conn)
            .await?;
        let name = format!("sinex_day_inputs_{}", self.cursor);
        let result = async {
            loop {
                let values: Vec<String> =
                    sqlx::query_scalar(&format!("FETCH FORWARD {BATCH} FROM {name}"))
                        .fetch_all(&mut *conn)
                        .await?;
                if values.is_empty() {
                    break;
                }
                self.stats.input_rows += values.len() as u64;
                self.stats.max_input_batch = self.stats.max_input_batch.max(values.len());
                let mut dates = BTreeMap::new();
                for value in values {
                    let (integer, fraction) = value.split_once('.').unwrap_or((&value, ""));
                    if !fraction.bytes().all(|b| b == b'0') {
                        return Err(invalid("nonintegral timestamp nanoseconds"));
                    }
                    let ns = integer
                        .parse::<i128>()
                        .map_err(|e| invalid(e.to_string()))?;
                    let at =
                        jiff::Timestamp::from_nanosecond(ns).map_err(|e| invalid(e.to_string()))?;
                    let date = self
                        .day
                        .logical_day(at)
                        .map_err(|e| invalid(e.to_string()))?;
                    dates.entry(date).or_insert(self.row(date, func)?);
                }
                self.insert(conn, dates.into_values().collect()).await?;
            }
            Ok::<_, Error>(())
        }
        .await;
        let closed = sqlx::query(&format!("CLOSE {name}")).execute(conn).await;
        result?;
        closed?;
        Ok(())
    }
    async fn join(&mut self, conn: &mut sqlx::PgConnection, join: &Join) -> Result<()> {
        self.query(conn, &join.inner).await?;
        for (func, field) in choice_operands(join) {
            let name = field.name();
            let input = join
                .columns
                .iter()
                .find(|column| column.column() == name)
                .and_then(|column| match column.unnamed() {
                    Operand::Field(input) => Some(input),
                    _ => None,
                })
                .ok_or_else(|| invalid(format!("match candidate has no calendar input {name}")))?;
            self.field(conn, &join.inner, input, func).await?;
        }
        Ok(())
    }

    fn query<'a>(
        &'a mut self,
        conn: &'a mut sqlx::PgConnection,
        q: &'a Plan,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let mut prefix = Plan {
                source: q.source.clone(),
                filter: q.filter.as_ref().and_then(without_calendar_operands),
                stages: vec![],
                ranked: q.ranked,
            };
            if let Some(e) = &q.filter {
                for join in order_queries(e) {
                    self.join(conn, join).await?;
                }
                let mut fields = Vec::new();
                expression_operands(e, &mut fields);
                for (func, field) in fields {
                    self.field(conn, &prefix, &field, func).await?;
                }
            }
            prefix.filter = q.filter.clone();
            for stage in &q.stages {
                match stage {
                    Stage::Join(join) | Stage::Match(join) => self.join(conn, join).await?,
                    Stage::Where(filter) => {
                        for join in order_queries(filter) {
                            self.join(conn, join).await?;
                        }
                    }
                    _ => {}
                }
                let mut input = prefix.clone();
                if let Stage::Where(e) = stage
                    && let Some(e) = without_calendar_operands(e)
                {
                    input.stages.push(Stage::Where(e));
                }
                for (func, field) in stage_operands(stage) {
                    self.field(conn, &input, &field, func).await?;
                }
                if let Stage::Group(group) = stage
                    && let Some(fill) = &group.fill
                {
                    let func = group
                        .keys
                        .iter()
                        .find_map(|key| {
                            if let Operand::TimeFn(func, _) = key.unnamed() {
                                Some(*func)
                            } else {
                                None
                            }
                        })
                        .ok_or_else(|| invalid("fill needs a time key"))?;
                    if func != TimeFn::Hour {
                        self.interval(conn, fill.from, fill.to, func).await?;
                    }
                }
                prefix.stages.push(stage.clone());
            }
            Ok(())
        })
    }
}
