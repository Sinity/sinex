//! Fields, operands, comparisons, search words and the conditions every base
//! relation carries, as SQL fragments.
use super::join::Joined;
use super::*;

impl Compiler<'_> {
    /// The SQL of a field, and what kind of value it is.
    pub(super) fn field(&self, cols: &Cols, f: &FieldRef) -> Result<(SqlFragment, Kind)> {
        match (cols, f) {
            (Cols::Base { .. }, FieldRef::BuiltIn(BuiltInField::Identity)) => {
                let sql = self.positioned(cols, fields::tiebreak(Self::table_of(cols)));
                Ok((sql, Kind::Typed(FieldType::Text)))
            }
            (Cols::Base { .. }, FieldRef::BuiltIn(field)) => {
                let (start, end, _, known) = self.span_metadata(cols)?;
                let value = match field {
                    BuiltInField::SpanStart => start,
                    BuiltInField::SpanEnd => end,
                    BuiltInField::Snippet | BuiltInField::Identity => {
                        return Err(invalid("snippet is generated with its search relation"));
                    }
                };
                let mut sql = SqlFragment::text("CASE WHEN ");
                sql.append(known).push(" THEN ").append(value).push(" END");
                Ok((sql, Kind::Typed(field.field_type())))
            }
            (Cols::Named { .. }, FieldRef::BuiltIn(field)) => Ok((
                SqlFragment::text(Self::named(cols, field.name())),
                Self::named_kind(cols, field.name(), field.field_type()),
            )),
            (Cols::Base { alias, .. }, FieldRef::Field(field)) => {
                let sql = alias
                    .filter(|a| a.field(field.name).is_some())
                    .and_then(|a| fields::alias_field(a.name, field.name))
                    .or_else(|| fields::field(field.id))
                    .ok_or_else(|| invalid(format!("no SQL for field {}", field.name)))?;
                Ok((self.positioned(cols, &sql), Kind::Typed(field.ty)))
            }
            (Cols::Base { .. }, FieldRef::Payload { path, ty }) => Ok((
                Self::typed_json(Self::payload_path(cols, path), *ty),
                Kind::Typed(*ty),
            )),
            (Cols::Base { .. }, FieldRef::Output(column)) => Err(invalid(format!(
                "`{}` names a group column outside a grouping",
                column.name()
            ))),
            (Cols::Named { .. }, FieldRef::Output(column)) => Ok((
                SqlFragment::text(Self::named(cols, column.name())),
                Self::named_kind(cols, column.name(), column.field_type()),
            )),
            (Cols::Named { .. }, FieldRef::Field(field)) => Ok((
                SqlFragment::text(Self::named(cols, field.name)),
                Self::named_kind(cols, field.name, field.ty),
            )),
            (Cols::Named { .. }, FieldRef::Payload { ty, .. }) => Ok((
                Self::typed_json(SqlFragment::text(Self::named(cols, &column_name(f))), *ty),
                Kind::Typed(*ty),
            )),
        }
    }

    fn named_kind(cols: &Cols, name: &str, ty: FieldType) -> Kind {
        match cols {
            Cols::Named { exact_times, .. }
                if ty == FieldType::Time && exact_times.contains(name) =>
            {
                Kind::ExactTime
            }
            _ => Kind::Typed(ty),
        }
    }

    pub(super) fn payload_path(cols: &Cols, path: &[String]) -> SqlFragment {
        let mut raw = SqlFragment::text(Self::template(cols, "({t}.payload #> "));
        raw.param(text_array(path)).push("::text[])");
        raw
    }

    pub(super) fn typed_json(raw: SqlFragment, ty: FieldType) -> SqlFragment {
        let mut out = SqlFragment::new();
        if ty == FieldType::Time {
            out.push("core.payload_time(")
                .append(raw)
                .push(" #>> '{}')");
            return out;
        }
        if ty == FieldType::TextList {
            out.push("(CASE WHEN jsonb_typeof(")
                .append(raw.clone())
                .push(") = 'array' THEN ARRAY(SELECT jsonb_array_elements_text(")
                .append(raw)
                .push(")) END)");
            return out;
        }
        let (kind, cast) = match ty {
            FieldType::Integer => ("number", "numeric"),
            FieldType::Number => ("number", "numeric"),
            FieldType::Bool => ("boolean", "boolean"),
            FieldType::Time => ("string", "timestamptz"),
            FieldType::Text => ("string", "text"),
            _ => return raw,
        };
        out.push("(CASE WHEN jsonb_typeof(")
            .append(raw.clone())
            .push(") = '")
            .push(kind)
            .push("' THEN (")
            .append(raw)
            .push(" #>> '{}')::")
            .push(cast)
            .push(" END)");
        out
    }

    fn time_fn(&self, func: TimeFn, seconds: SqlFragment) -> Result<SqlFragment> {
        let setting = self
            .calendar
            .as_ref()
            .ok_or_else(|| invalid("logical-day SQL requires shared boundary preparation"))?;
        let mut ns = SqlFragment::text("(");
        ns.append(seconds.clone()).push("*1000000000)");
        if func == TimeFn::Hour {
            let mut out = SqlFragment::text("(SELECT mod(mod(floor(");
            out.append(seconds)
                .push(")::bigint + o.offset_seconds,86400)+86400,86400)/3600 FROM pg_temp.sinex_query_offsets o WHERE o.setting=")
                .param(setting.clone())
                .push(" AND o.from_ns<=")
                .append(ns.clone())
                .push(" AND ")
                .append(ns)
                .push("<o.until_ns ORDER BY o.from_ns DESC LIMIT 1)");
            return Ok(out);
        }
        let column = match func {
            TimeFn::Day => "day",
            TimeFn::Week => "week",
            TimeFn::Weekday => "weekday",
            TimeFn::Month => "month",
            TimeFn::MonthDay => "month_day",
            TimeFn::Year => "year",
            TimeFn::Hour => unreachable!(),
        };
        let mut out = SqlFragment::text(format!(
            "(SELECT d.{column} FROM pg_temp.sinex_query_days d WHERE d.setting="
        ));
        out.param(setting.clone())
            .push(" AND d.from_ns<=")
            .append(ns.clone())
            .push(" AND ")
            .append(ns)
            .push("<d.until_ns ORDER BY d.from_ns DESC LIMIT 1)");
        Ok(out)
    }

    pub(super) fn operand(&self, cols: &Cols, o: &Operand) -> Result<(SqlFragment, Kind)> {
        query_language::depth::deeper(|| match o {
            Operand::Field(f) => self.field(cols, f),
            Operand::Named { operand, .. } => self.operand(cols, operand),
            Operand::Literal { value, kind } => {
                use query_language::catalog::FieldKind as K;
                let ty = o.field_type().map_err(|e| invalid(e.to_string()))?;
                if let Value::Time(t) = value {
                    return Ok((exact_time(*t), Kind::TimeLiteral(*t)));
                }
                let cast = match kind {
                    K::Integer | K::Number | K::Money | K::Duration => "numeric",
                    K::Bool => "boolean",
                    K::Time => "numeric",
                    K::Reference => "uuid",
                    K::Json => "jsonb",
                    _ => "text",
                };
                let mut sql = SqlFragment::new();
                if matches!(value, Value::Unknown) {
                    sql.push(format!("NULL::{cast}"));
                } else {
                    sql.param(value_param(value)?).push(format!("::{cast}"));
                }
                Ok((
                    sql,
                    if ty == FieldType::Time {
                        Kind::ExactTime
                    } else {
                        Kind::Typed(ty)
                    },
                ))
            }
            Operand::Glob { left, right } => {
                let (mut text, text_kind) = self.operand(cols, left)?;
                let (mut pattern, pattern_kind) = self.operand(cols, right)?;
                if text_kind == Kind::Typed(FieldType::Json) {
                    text = Self::typed_json(text, FieldType::Text);
                }
                if pattern_kind == Kind::Typed(FieldType::Json) {
                    pattern = Self::typed_json(pattern, FieldType::Text);
                }
                let mut out = SqlFragment::text("(");
                out.append(text)
                    .push("::text LIKE replace(replace(replace(replace(")
                    .append(pattern)
                    .push("::text, ");
                for (index, (from, to)) in [("\\", "\\\\"), ("%", "\\%"), ("_", "\\_"), ("*", "%")]
                    .into_iter()
                    .enumerate()
                {
                    if index > 0 {
                        out.push(", ");
                    }
                    out.param(from).push(", ").param(to).push(")");
                }
                out.push(" ESCAPE ").param("\\").push(")");
                Ok((out, Kind::Typed(FieldType::Bool)))
            }
            Operand::Text(value) => {
                let (value, kind) = self.operand(cols, value)?;
                if kind.is_exact_time() {
                    let mut out = SqlFragment::text(format!(
                        "(SELECT {} FROM (SELECT ",
                        time_text("instant.seconds")
                    ));
                    out.append(value).push(" AS seconds) instant)");
                    return Ok((out, Kind::Typed(FieldType::Text)));
                }
                let mut out = SqlFragment::text(if kind == Kind::Typed(FieldType::Json) {
                    "core.query_text("
                } else {
                    "("
                });
                out.append(value)
                    .push(if kind == Kind::Typed(FieldType::Json) {
                        ")"
                    } else {
                        ")::text"
                    });
                Ok((out, Kind::Typed(FieldType::Text)))
            }
            Operand::Absolute(value) => {
                if matches!(
                    &**value,
                    Operand::Literal {
                        value: Value::Unknown,
                        ..
                    }
                ) {
                    return Ok((
                        SqlFragment::text("NULL::numeric"),
                        Kind::Typed(FieldType::Number),
                    ));
                }
                let (sql, kind) = self.operand(cols, value)?;
                let mut out = SqlFragment::text("abs((");
                out.append(sql).push(")::numeric)");
                Ok((out, kind))
            }
            Operand::Length(value) => {
                let (sql, kind) = self.operand(cols, value)?;
                let mut out = SqlFragment::text(match kind {
                    Kind::Typed(FieldType::TextList | FieldType::PathList | FieldType::IdList) => {
                        "cardinality("
                    }
                    Kind::Typed(FieldType::Json) => "(CASE jsonb_typeof(",
                    _ => "char_length(",
                });
                if kind == Kind::Typed(FieldType::Json) {
                    out.append(sql.clone())
                        .push(") WHEN 'array' THEN jsonb_array_length(")
                        .append(sql.clone())
                        .push(") WHEN 'string' THEN char_length(")
                        .append(sql)
                        .push(" #>> '{}') END)");
                } else {
                    out.append(sql).push(")");
                }
                Ok((out, Kind::Typed(FieldType::Integer)))
            }
            Operand::Arithmetic {
                operator,
                left,
                right,
                ..
            } => {
                use query_language::{ast::Arithmetic as A, catalog::FieldKind as K};
                let left_time = left.kind() == K::Time;
                let right_time = right.kind() == K::Time;
                let (mut l, lk) = self.semantic_operand(cols, left)?;
                let (mut r, rk) = self.semantic_operand(cols, right)?;
                if lk == Kind::Typed(FieldType::Json) {
                    l = Self::typed_json(l, FieldType::Number);
                }
                if rk == Kind::Typed(FieldType::Json) {
                    r = Self::typed_json(r, FieldType::Number);
                }
                let mut out = SqlFragment::new();
                if left_time {
                    l = epoch_seconds(l, lk);
                }
                if right_time {
                    r = epoch_seconds(r, rk);
                }
                out.push("((")
                    .append(l)
                    .push(")::numeric ")
                    .push(operator.symbol());
                if *operator == A::Divide {
                    out.push(" NULLIF((").append(r).push(")::numeric, 0))");
                } else {
                    out.push(" (").append(r).push(")::numeric)");
                }
                let ty = o.field_type().map_err(|e| invalid(e.to_string()))?;
                Ok((
                    out,
                    if ty == FieldType::Time {
                        Kind::ExactTime
                    } else {
                        Kind::Typed(ty)
                    },
                ))
            }
            Operand::CaseEqual { left, right, value } => {
                let (left, left_kind) = self.semantic_operand(cols, left)?;
                let (right, right_kind) = self.semantic_operand(cols, right)?;
                let condition =
                    self.compare_operands(left, left_kind, Op::Eq, right, right_kind)?;
                let (value, kind) = self.operand(cols, value)?;
                let mut out = SqlFragment::text("(CASE WHEN ");
                out.append(condition)
                    .push(" THEN ")
                    .append(value)
                    .push(" ELSE NULL END)");
                Ok((
                    out,
                    if kind.is_exact_time() {
                        Kind::ExactTime
                    } else {
                        kind
                    },
                ))
            }
            Operand::TimeFn(func, f) => {
                let (t, kind) = self.semantic_operand(cols, &Operand::Field(f.clone()))?;
                let t = if kind == Kind::Typed(FieldType::Json) {
                    Self::typed_json(t, FieldType::Time)
                } else {
                    t
                };
                Ok((
                    self.time_fn(*func, epoch_seconds(t, kind))?,
                    if matches!(func, TimeFn::Hour | TimeFn::Year) {
                        Kind::Typed(FieldType::Integer)
                    } else {
                        Kind::Derived
                    },
                ))
            }
        })
    }

    fn semantic_operand(&self, cols: &Cols, operand: &Operand) -> Result<(SqlFragment, Kind)> {
        match operand.unnamed() {
            Operand::TimeFn(func @ (TimeFn::Day | TimeFn::Week | TimeFn::Month), field) => {
                let (value, kind) = self.field(cols, field)?;
                let value = if kind == Kind::Typed(FieldType::Json) {
                    Self::typed_json(value, FieldType::Time)
                } else {
                    value
                };
                Ok((
                    self.time_bucket(*func, epoch_seconds(value, kind))?,
                    Kind::ExactTime,
                ))
            }
            Operand::Field(FieldRef::Output(column))
                if matches!(
                    column.time_function(),
                    Some(TimeFn::Day | TimeFn::Week | TimeFn::Month)
                ) =>
            {
                let (value, _) = self.operand(cols, operand)?;
                Ok((
                    self.time_bucket_label(
                        column.time_function().expect("calendar lineage"),
                        value,
                    )?,
                    Kind::ExactTime,
                ))
            }
            _ => self.operand(cols, operand),
        }
    }

    pub(super) fn compare_operands(
        &self,
        mut left: SqlFragment,
        mut left_kind: Kind,
        op: Op,
        mut right: SqlFragment,
        mut right_kind: Kind,
    ) -> Result<SqlFragment> {
        if left_kind == Kind::Typed(FieldType::Json) && right_kind != Kind::Typed(FieldType::Json) {
            let Some(ty) = right_kind.field_type() else {
                return Err(invalid(
                    "dynamic JSON cannot compare to an untyped calendar label",
                ));
            };
            left = Self::typed_json(left, ty);
            left_kind = Kind::Typed(ty);
        }
        if right_kind == Kind::Typed(FieldType::Json) && left_kind != Kind::Typed(FieldType::Json) {
            let Some(ty) = left_kind.field_type() else {
                return Err(invalid(
                    "dynamic JSON cannot compare to an untyped calendar label",
                ));
            };
            right = Self::typed_json(right, ty);
            right_kind = Kind::Typed(ty);
        }
        if left_kind == Kind::Typed(FieldType::Json) && right_kind == left_kind {
            let null_if = |value| {
                let mut out = SqlFragment::text("NULLIF(");
                out.append(value).push(", 'null'::jsonb)");
                out
            };
            left = null_if(left);
            right = null_if(right);
        }
        if left_kind == Kind::Typed(FieldType::Time)
            && let Kind::TimeLiteral(t) = right_kind
        {
            return native_time_comparison(left, op, t);
        }
        if right_kind == Kind::Typed(FieldType::Time)
            && let Kind::TimeLiteral(t) = left_kind
        {
            return native_time_comparison(right, reverse_order(op), t);
        }
        if left_kind.is_exact_time() && right_kind == Kind::Typed(FieldType::Time) {
            right = epoch_seconds(right, right_kind);
        }
        if right_kind.is_exact_time() && left_kind == Kind::Typed(FieldType::Time) {
            left = epoch_seconds(left, left_kind);
        }
        let mut out = SqlFragment::text("(");
        match op {
            Op::Contains => {
                out.push("position(lower(")
                    .append(right)
                    .push(") in lower(")
                    .append(left)
                    .push(")) > 0");
            }
            Op::Prefix if left_kind == Kind::Typed(FieldType::Path) => {
                out.append(left.clone())
                    .push(" = rtrim(")
                    .append(right.clone())
                    .push(", '/') OR starts_with(")
                    .append(left)
                    .push(", rtrim(")
                    .append(right)
                    .push(", '/') || '/')");
            }
            Op::Prefix => {
                out.push("starts_with(")
                    .append(left)
                    .push(", ")
                    .append(right)
                    .push(")");
            }
            _ => {
                out.append(left)
                    .push(" ")
                    .push(op_sql(op))
                    .push(" ")
                    .append(right);
            }
        }
        out.push(")");
        Ok(out)
    }

    pub(super) fn json_as(raw: SqlFragment, value: &Value) -> SqlFragment {
        let ty = match value {
            Value::Integer(_) | Value::Number(_) => FieldType::Number,
            Value::Bool(_) => FieldType::Bool,
            Value::Time(_) => FieldType::Time,
            _ => FieldType::Text,
        };
        Self::typed_json(raw, ty)
    }

    /// A schemaless comparison gets its scalar type from the current selected
    /// JSON value. The query spelling stays unchanged until that row is known.
    fn compare_json_scalar(&self, lhs: SqlFragment, op: Op, raw: &str) -> Result<SqlFragment> {
        let string = self.compare(
            Self::typed_json(lhs.clone(), FieldType::Text),
            Kind::Typed(FieldType::Text),
            op,
            &Value::Text(raw.into()),
        )?;
        let mut number = Self::typed_json(lhs.clone(), FieldType::Number);
        number.push(" ").push(op_sql(op)).push(" (CASE WHEN ")
            .param(raw)
            .push(" ~ '^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$' AND pg_input_is_valid(")
            .param(raw).push(", 'numeric') THEN ")
            .param(raw).push("::numeric END)");
        let boolean = if matches!(op, Op::Eq | Op::Ne) {
            match raw {
                "true" => self.compare(
                    Self::typed_json(lhs.clone(), FieldType::Bool),
                    Kind::Typed(FieldType::Bool),
                    op,
                    &Value::Bool(true),
                )?,
                "false" => self.compare(
                    Self::typed_json(lhs.clone(), FieldType::Bool),
                    Kind::Typed(FieldType::Bool),
                    op,
                    &Value::Bool(false),
                )?,
                _ => SqlFragment::text("NULL::boolean"),
            }
        } else {
            SqlFragment::text("NULL::boolean")
        };
        let mut out = SqlFragment::text("(CASE jsonb_typeof(");
        out.append(lhs)
            .push(") WHEN 'string' THEN ")
            .append(string)
            .push(" WHEN 'number' THEN ")
            .append(number)
            .push(" WHEN 'boolean' THEN ")
            .append(boolean)
            .push(" ELSE NULL::boolean END)");
        Ok(out)
    }

    pub(super) fn compare(
        &self,
        lhs: SqlFragment,
        kind: Kind,
        op: Op,
        v: &Value,
    ) -> Result<SqlFragment> {
        if matches!(v, Value::Unknown) {
            return Ok(SqlFragment::text("NULL::boolean"));
        }
        if let Value::List(items) = v {
            let parts = items
                .iter()
                .map(|item| self.compare(lhs.clone(), kind, op, item))
                .collect::<Result<Vec<_>>>()?;
            // `= [a, b]` is any of; `!= [a, b]` is none of.
            let sep = if op == Op::Ne { " AND " } else { " OR " };
            return Ok(SqlFragment::join(parts, sep).parenthesized());
        }
        if let Value::TimeRange { from, to } = v {
            let mut range = SqlFragment::text(if op == Op::Ne { "(NOT (" } else { "((" });
            range
                .append(self.compare(lhs.clone(), kind, Op::Ge, &Value::Time(*from))?)
                .push(" AND ")
                .append(self.compare(lhs, kind, Op::Lt, &Value::Time(*to))?)
                .push("))");
            return Ok(range);
        }
        if let Value::Time(t) = v {
            return self.compare_operands(lhs, kind, op, exact_time(*t), Kind::TimeLiteral(*t));
        }
        if matches!(kind, Kind::Typed(FieldType::PathList | FieldType::TextList)) {
            let paths = kind == Kind::Typed(FieldType::PathList);
            if op.ordering() || (paths && op == Op::Contains) {
                return Err(invalid(
                    "lists compare their members with = != ^ or ~ (text only)",
                ));
            }
            let comparison = self.compare(
                SqlFragment::text("member.value"),
                Kind::Typed(if paths {
                    FieldType::Path
                } else {
                    FieldType::Text
                }),
                if op == Op::Ne { Op::Eq } else { op },
                v,
            )?;
            let mut out = SqlFragment::text("(CASE WHEN ");
            out.append(lhs.clone()).push(" IS NULL THEN NULL ELSE ");
            if op == Op::Ne {
                out.push("NOT ");
            }
            out.push("EXISTS (SELECT 1 FROM unnest(")
                .append(lhs)
                .push(") AS member(value) WHERE ")
                .append(comparison)
                .push(") END)");
            return Ok(out);
        }
        if kind == Kind::Typed(FieldType::Json)
            && !matches!(op, Op::Contains | Op::Prefix)
            && let Value::Text(raw) = v
        {
            return self.compare_json_scalar(lhs, op, raw);
        }
        if matches!(kind, Kind::Typed(FieldType::Integer | FieldType::Number))
            && let Value::Text(raw) = v
        {
            if matches!(op, Op::Contains | Op::Prefix) {
                return Err(invalid("~ and ^ require text"));
            }
            let mut out = SqlFragment::text("(");
            out.append(lhs)
                .push(" ")
                .push(op_sql(op))
                .push(" ")
                .param(raw.clone())
                .push("::numeric)");
            return Ok(out);
        }
        let l = if kind == Kind::Typed(FieldType::Json) {
            Self::json_as(lhs, v)
        } else {
            lhs
        };
        let mut out = SqlFragment::text("(");
        match (op, v, kind) {
            (Op::Contains, Value::Text(s), _) => {
                out.append(l)
                    .push(" ILIKE ")
                    .param(format!("%{}%", like_escape(s)))
                    .push(" ESCAPE '\\'");
            }
            (Op::Prefix, Value::Text(s), Kind::Typed(FieldType::Path)) => {
                let root = if s == "/" {
                    s.clone()
                } else {
                    s.trim_end_matches('/').to_string()
                };
                if root == "/" {
                    out.append(l).push(" LIKE '/%'");
                } else {
                    // Whole components, case-sensitive, never LIKE: `_` and
                    // `%` in a path are not wildcards.
                    out.append(l.clone())
                        .push(" = ")
                        .param(root.clone())
                        .push(" OR left(")
                        .append(l)
                        .push(", ")
                        .param(root.chars().count() as i32 + 1)
                        .push(") = ")
                        .param(format!("{root}/"));
                }
            }
            (Op::Prefix, Value::Text(s), _) => {
                let mut prefix = SqlFragment::new();
                prefix.param(s.clone());
                return self.compare_operands(
                    l,
                    Kind::Typed(FieldType::Text),
                    op,
                    prefix,
                    Kind::Typed(FieldType::Text),
                );
            }
            (Op::Contains | Op::Prefix, _, _) => {
                return Err(invalid("`~` and `^` compare with text"));
            }
            (Op::Eq | Op::Ne, Value::Id(id), Kind::Typed(FieldType::IdList)) => {
                if op == Op::Ne {
                    out.push("NOT ");
                }
                out.push("(")
                    .param(*id)
                    .push(" = ANY(")
                    .append(l)
                    .push("))");
            }
            (_, v, _) => {
                out.append(l)
                    .push(" ")
                    .push(op_sql(op))
                    .push(" ")
                    .param(value_param(v)?);
            }
        }
        out.push(")");
        Ok(out)
    }

    pub(super) fn id_of(cols: &Cols) -> Result<SqlFragment> {
        match cols {
            Cols::Base { table, .. } if table.is_events() => {
                Ok(SqlFragment::text(Self::template(cols, "{t}.id")))
            }
            Cols::Named {
                r,
                table,
                grouped: false,
                ..
            } if table.is_events() => Ok(SqlFragment::text(format!("{r}.\"_event_id\""))),
            _ => Err(invalid(
                "full-text words search events; this relation has no event rows",
            )),
        }
    }

    pub(super) fn words(&self, cols: &Cols, w: &Words) -> Result<SqlFragment> {
        let id = Self::id_of(cols)?;
        // base_from admits an indexed hit only through the class-visible
        // event with this exact ID. visible_search_text would join that
        // same event again for every word. Other sources can still contain
        // withheld rows and must use the view.
        let pieces = if self.indexed_words {
            "core.search_text"
        } else {
            "core.visible_search_text"
        };
        if w.approximate() {
            let mut out = SqlFragment::text(format!(
                "EXISTS (SELECT 1 FROM {pieces} s WHERE s.event_id = "
            ));
            out.append(id)
                .push(" AND s.trigram AND s.text %> ")
                .param(w.words.join(" "))
                .push(")");
            return Ok(out);
        }
        if w.phrase() || w.prefix() {
            let mut out = SqlFragment::text(format!(
                "(EXISTS (SELECT 1 FROM {pieces} s WHERE s.event_id = "
            ));
            out.append(id.clone())
                .push(" AND s.tsv @@ ")
                .append(Self::word_query(w));
            let normalized_phrase = || {
                w.words
                    .iter()
                    .map(|word| regex_escape(word))
                    .collect::<Vec<_>>()
                    .join(" ")
            };
            // PostgreSQL may divide a normalized word differently. Require
            // the prefix to start at the stored word boundary after the seek.
            if w.prefix() {
                out.push(" AND s.text ~ ")
                    .param(format!("(^| ){}", normalized_phrase()));
            }
            out.push(")");
            // Only split text can contain a match across two pieces. Match
            // against the same normalized words joined in their stored order.
            if w.words.len() > 1 {
                let phrase = normalized_phrase();
                let end = if w.prefix() { "" } else { "( |$)" };
                out.push(format!(" OR EXISTS (SELECT 1 FROM {pieces} s WHERE s.event_id = "))
                    .append(id)
                    .push(" GROUP BY s.event_id HAVING max(s.part) > 0 AND string_agg(s.text, ' ' ORDER BY s.part) ~ ")
                    .param(format!("(^| ){phrase}{end}"))
                    .push(")");
            }
            out.push(")");
            return Ok(out);
        }
        let mut out = SqlFragment::text("(");
        for (index, word) in w.words.iter().enumerate() {
            if index != 0 {
                out.push(" AND ");
            }
            out.push(format!(
                "EXISTS (SELECT 1 FROM {pieces} s WHERE s.event_id = "
            ))
            .append(id.clone())
            .push(" AND s.tsv @@ plainto_tsquery('simple', ")
            .param(word.clone())
            .push(")");
            // The ranked source already selected candidate event IDs. Keep
            // the complete word check local to that event. Otherwise
            // PostgreSQL can pull this EXISTS into a join over every visible
            // match for a common word, even if the intersection is tiny.
            if self.indexed_words {
                out.push(" OFFSET 0");
            }
            out.push(")");
        }
        out.push(")");
        Ok(out)
    }

    pub(super) fn word_query(w: &Words) -> SqlFragment {
        let mut out = SqlFragment::new();
        if w.prefix() {
            let mut words = w.words.iter();
            if let Some(last) = words.next_back() {
                for word in words {
                    out.push("plainto_tsquery('simple', ")
                        .param(word.clone())
                        .push(") <-> ");
                }
                let quoted = last.replace('\\', "\\\\").replace('\'', "''");
                out.push("to_tsquery('simple', ")
                    .param(format!("'{quoted}':*"))
                    .push(")");
            }
        } else {
            out.push(if w.phrase() {
                "phraseto_tsquery('simple', "
            } else {
                "plainto_tsquery('simple', "
            })
            .param(w.words.join(" "))
            .push(")");
        }
        out
    }
}

/// Each positive temporal predicate can supply the filter, the source
/// references and the chosen row. Name its input once in this SQL scope.
#[derive(Default)]
pub(super) struct Filter {
    pub inputs: Vec<SqlFragment>,
    pub chosen: Option<Joined>,
    pub condition: SqlFragment,
    pub parents: Vec<SqlFragment>,
}

#[derive(Clone, Copy, PartialEq)]
enum MatchUse {
    Test,
    Cite,
    Show,
}

impl Compiler<'_> {
    pub(super) fn filter(&mut self, cols: &Cols, e: &Expr) -> Result<Filter> {
        let mut filter = Filter::default();
        let usage = if e.exposed_order().is_some() {
            MatchUse::Show
        } else {
            MatchUse::Cite
        };
        self.write_expr(cols, e, usage, &mut filter)?;
        Ok(filter)
    }

    fn write_expr(
        &mut self,
        cols: &Cols,
        e: &Expr,
        usage: MatchUse,
        out: &mut Filter,
    ) -> Result<()> {
        query_language::depth::deeper(|| {
            match e {
                Expr::And(items) | Expr::Or(items) => {
                    let and = matches!(e, Expr::And(_));
                    out.condition.push("(");
                    for (index, item) in items.iter().enumerate() {
                        if index > 0 {
                            out.condition.push(if and { " AND " } else { " OR " });
                        }
                        if and || usage == MatchUse::Test {
                            self.write_expr(cols, item, usage, out)?;
                        } else {
                            // A false disjunct can still contain a successful
                            // match. Only a true branch contributes evidence.
                            let mut branch = Filter::default();
                            self.write_expr(cols, item, MatchUse::Cite, &mut branch)?;
                            out.inputs.extend(branch.inputs);
                            if !branch.parents.is_empty() {
                                let mut cited = SqlFragment::text("(CASE WHEN ");
                                cited
                                    .append(branch.condition.clone())
                                    .push(" IS TRUE THEN ")
                                    .append(SqlFragment::join(branch.parents, " || "))
                                    .push(" ELSE ARRAY[]::uuid[] END)");
                                out.parents.push(cited);
                            }
                            out.condition.append(branch.condition);
                        }
                    }
                    out.condition.push(")");
                }
                Expr::Not(inner) => {
                    let mut positive = false;
                    let mut inner = inner.as_ref();
                    while let Expr::Not(next) = inner {
                        positive = !positive;
                        inner = next;
                    }
                    if !positive {
                        out.condition.push("(NOT ");
                    }
                    self.write_expr(cols, inner, MatchUse::Test, out)?;
                    if !positive {
                        out.condition.push(")");
                    }
                }
                Expr::Order(join) if usage == MatchUse::Show => {
                    // This predicate is required by a positive conjunction.
                    // The lateral join already rejects absent and unknown rows.
                    self.project_join(cols, join, join::Rows::Required, out)?;
                    out.condition.push("true");
                }
                Expr::Order(join) => {
                    let (mut inner, _) = self.compile_inner(join, false)?;
                    if usage != MatchUse::Test {
                        out.inputs.push(self.name_candidates(&mut inner));
                        out.parents.push(self.order_parents(cols, join, &inner)?);
                    }
                    out.condition
                        .append(self.order_predicate(cols, join, &inner)?);
                }
                _ => {
                    out.condition.append(self.atom(cols, e)?);
                }
            }
            Ok(())
        })
    }

    fn atom(&self, cols: &Cols, e: &Expr) -> Result<SqlFragment> {
        Ok(match e {
            Expr::Order(_) | Expr::And(_) | Expr::Or(_) | Expr::Not(_) => {
                unreachable!("boolean expression is emitted in place")
            }
            Expr::Truth { value, operand } => {
                self.operand(cols, operand)?;
                SqlFragment::text(match value {
                    query_language::semantics::Truth::True => "true",
                    query_language::semantics::Truth::False => "false",
                    query_language::semantics::Truth::Unknown => "NULL::boolean",
                })
            }
            Expr::Compare { lhs, op, rhs } => {
                if let Value::Operand(right) = rhs {
                    let (left, left_kind) = self.semantic_operand(cols, lhs)?;
                    let (right, right_kind) = self.semantic_operand(cols, right)?;
                    self.compare_operands(left, left_kind, *op, right, right_kind)?
                } else {
                    let (left, kind) = self.operand(cols, lhs)?;
                    self.compare(left, kind, *op, rhs)?
                }
            }
            Expr::Exists(o) => {
                let (l, kind) = self.operand(cols, o)?;
                let mut f = SqlFragment::text("(");
                if matches!(kind, Kind::Typed(FieldType::Json)) {
                    f.append(l.clone())
                        .push(" IS NOT NULL AND jsonb_typeof(")
                        .append(l)
                        .push(") <> 'null'");
                } else {
                    f.append(l).push(" IS NOT NULL");
                }
                f.push(")");
                f
            }
            Expr::Words(w) => self.words(cols, w)?,
            Expr::FieldWords { operand, words } => {
                let (value, _) = self.operand(cols, operand)?;
                let mut out = SqlFragment::text("(CASE WHEN ");
                out.append(value.clone()).push(" IS NULL THEN NULL ELSE EXISTS (SELECT 1 FROM regexp_split_to_table(lower(")
                    .append(value).push("), '[^[:alnum:]]+') AS matched_word(word) WHERE word = ")
                    .param(words.words.join(" ")).push(") END)");
                out
            }
            Expr::Within { lhs, from, to } => {
                let (l, kind) = self.semantic_operand(cols, lhs)?;
                self.compare(
                    l,
                    kind,
                    Op::Eq,
                    &Value::TimeRange {
                        from: *from,
                        to: *to,
                    },
                )?
            }
            Expr::Similar { .. } => SqlFragment::text("true"),
            Expr::Overlaps { from, to } => self.overlaps(cols, *from, *to)?,
        })
    }

    fn overlaps(
        &self,
        cols: &Cols,
        from: jiff::Timestamp,
        to: Option<jiff::Timestamp>,
    ) -> Result<SqlFragment> {
        let end = to.unwrap_or(from);
        let start_op = if to.is_some() { Op::Lt } else { Op::Le };
        let latest_start = time_bound(end, start_op)?;
        let exclusive_end = time_bound(from, Op::Gt)?;
        let inclusive_end = time_bound(from, Op::Ge)?;
        if let Cols::Named {
            r,
            grouped: false,
            table,
            ..
        } = cols
        {
            let mut out = SqlFragment::text("(");
            if self.at_head && table.is_events() {
                // Candidates first, so the planner reads the reaching
                // intervals by index instead of every span kind's history;
                // the exact test below still decides each row. An interval
                // kind's recorded reach starts at its event time, which is
                // its span start, and ends where its span ends or at the
                // bound of an unknown end, so the candidates hold every row
                // the exact test accepts. Instants are not recorded there;
                // the window's own time test selects them.
                let kinds = text_array(&reach_indexed_kinds());
                out.push(format!(
                    "({r}.\"_id\" = ANY(ARRAY(SELECT li.event_id FROM core.live_intervals li WHERE li.ended_at IS NOT NULL AND li.event_type = ANY("
                ))
                .param(kinds.clone())
                .push("::text[]) AND tstzrange(li.started_at, li.ended_at, '[]') && tstzrange(")
                // Expand outwards for the GiST candidate search. A window
                // wholly between ticks can still intersect a stored span.
                .param(time_bound(from, Op::Le)?)
                .push(", ")
                .param(time_bound(end, Op::Ge)?)
                .push(", '[]') UNION ALL SELECT li.event_id FROM core.live_intervals li WHERE li.ended_at IS NULL AND li.event_type = ANY(")
                .param(kinds)
                .push(format!(
                    "::text[]) AND li.started_at {} ",
                    op_sql(start_op)
                ))
                .param(latest_start)
                .push(format!(")) OR {r}.\"_reach_unindexed\") AND "));
            }
            out.push(format!(
                "{r}.\"_has_span\" AND {r}.\"_s\" {} ",
                op_sql(start_op)
            ));
            out.param(latest_start)
                .push(format!(" AND ({r}.\"_e\" IS NULL OR {r}.\"_e\" > "))
                .param(exclusive_end)
                .push(format!(" OR ({r}.\"_inclusive\" AND {r}.\"_e\" >= "))
                .param(inclusive_end)
                .push(")))");
            return Ok(out);
        }
        let Cols::Base { table, alias, .. } = cols else {
            return Err(invalid("overlaps applies before grouping or limiting"));
        };
        if !table.is_events() {
            return Err(invalid("overlaps requires event spans"));
        }
        let mut parts = Vec::new();
        for a in sinex_query::ALIASES
            .iter()
            .filter(|a| a.spans && alias.is_none_or(|selected| selected.name == a.name))
        {
            let Some((start, end, inclusive)) = fields::span(*table, Some(a.name)) else {
                continue;
            };
            let start = self.positioned(cols, &start);
            let end = self.positioned(cols, &end);
            let mut f = SqlFragment::text("(");
            f.append(SqlFragment::join(Self::alias_rows(cols, a), " AND "))
                .push(" AND ")
                .append(start)
                .push(format!(" {} ", op_sql(start_op)))
                .param(latest_start)
                .push(" AND (")
                .append(end.clone())
                .push(" IS NULL OR ")
                .append(end)
                .push(format!(" {} ", if inclusive { ">=" } else { ">" }))
                .param(if inclusive {
                    inclusive_end
                } else {
                    exclusive_end
                })
                .push("))");
            parts.push(f);
        }
        if parts.is_empty() {
            Ok(SqlFragment::text("false"))
        } else {
            Ok(SqlFragment::join(parts, " OR ").parenthesized())
        }
    }

    /// Current membership and its transitions commit together. Compare the selected
    /// position to the head in this statement's snapshot, including on cursor reads.
    pub(super) fn live_event_at(&self, id: &str) -> SqlFragment {
        // As a separate NOT EXISTS clause this can use an anti join over the
        // archive table instead of probing the table for every candidate.
        let head = "(SELECT value FROM core.counters WHERE name='commit_seq')";
        let mut condition = SqlFragment::text(format!(
            "(NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id={id} AND {head} = "
        ));
        condition
            .param(self.seq)
            .push(format!(") AND CASE WHEN {head} = "))
            .param(self.seq)
            .push(format!(" THEN true ELSE NOT audit.is_archived_at({id}, "))
            .param(self.seq)
            .push(") END)");
        condition
    }

    /// The conditions every base relation carries: live at the commit
    /// position, and the alias's kinds.
    pub(super) fn base_conditions(&self, cols: &Cols) -> Vec<SqlFragment> {
        let Cols::Base { table, alias, .. } = cols else {
            return Vec::new();
        };
        let mut out = Vec::new();
        if let Some(source) = self.watch_source {
            let condition = |sql: &str| SqlFragment::text(Self::template(cols, sql));
            match table {
                Table::Events | Table::Archive | Table::Drift => {
                    // Filter before grouping, ranking or taking a limited set
                    // of partners.
                    out.push(condition(&crate::query::signals::read_by_watches(
                        "{t}", source,
                    )));
                }
                Table::Runs | Table::Materials | Table::Sources => {
                    let (field, value) = match table {
                        Table::Materials => ("{t}.parser", source.parser),
                        Table::Runs => ("{t}.name", source.parser),
                        _ => ("{t}.name", source.name),
                    };
                    let mut filter = condition(field);
                    filter.push(" <> ").param(value);
                    out.push(filter);
                }
                Table::Operations | Table::Failures | Table::Gaps => {}
            }
        }
        match table {
            Table::Events | Table::Drift | Table::Gaps => {
                let mut f = SqlFragment::text(Self::template(cols, "{t}.commit_seq <= "));
                f.param(self.seq);
                // Indexed word searches already checked this position on
                // the hit. The event itself must still exist by this commit.
                if !self.indexed_words {
                    f.push(" AND ")
                        .append(self.live_event_at(&Self::template(cols, "{t}.id")));
                }
                out.push(f);
            }
            Table::Archive => {
                let mut f = SqlFragment::text(Self::template(cols, "{t}.commit_seq <= "));
                f.param(self.seq)
                    .push(Self::template(cols, " AND {a}.archived AND {a}.commit_seq <= "))
                    .param(self.seq)
                    .push(Self::template(cols, " AND NOT EXISTS (SELECT 1 FROM audit.archive_changes later WHERE later.event_id={t}.id AND later.commit_seq>{a}.commit_seq AND later.commit_seq <= "))
                    .param(self.seq).push(")");
                out.push(f);
            }
            _ => {}
        }
        if *table == Table::Drift {
            out.push(self.positioned(cols, super::super::source_views::DRIFT));
        }
        if *table == Table::Gaps {
            out.push(self.positioned(cols, &super::super::source_views::RECORDED_GAP));
        }
        if let Some(a) = alias {
            out.extend(Self::alias_rows(cols, a));
            if let Some(fused) = a.fused {
                // A source record a live fused record joins is that record's member.
                let mut f = SqlFragment::text(Self::template(
                    cols,
                    "NOT EXISTS (SELECT 1 FROM core.event_children_of({t}.id) edge \
                     JOIN core.visible_events fused ON fused.id = edge.child WHERE fused.event_type = ",
                ));
                f.param(fused.to_owned())
                    .push(" AND fused.commit_seq <= ")
                    .param(self.seq)
                    .push(" AND ")
                    .append(self.live_event_at("fused.id"))
                    .push(")");
                out.push(f);
            }
        }
        out
    }

    /// The rows an alias reads: its kinds, its fixed field value and each
    /// kind's row conditions. Span metadata and overlap use the same rows, so
    /// an event of the alias's kinds that the alias excludes is no span.
    fn alias_rows(cols: &Cols, a: &sinex_query::Alias) -> Vec<SqlFragment> {
        let mut out = Vec::new();
        let mut f = SqlFragment::text(Self::template(cols, "{t}.event_type = ANY("));
        let kinds: Vec<String> = a.kinds.iter().map(|k| k.to_string()).collect();
        f.param(text_array(&kinds)).push("::text[])");
        out.push(f);
        if let Some((field, value)) = a.only
            && let Some(sql) = fields::alias_field(a.name, field)
        {
            let mut f = SqlFragment::text(format!("(({})::text = ", Self::template(cols, &sql)));
            f.param(value.to_owned()).push(")");
            out.push(f);
        }
        for rows in a.kind_rows {
            let mut f = SqlFragment::text(Self::template(cols, "({t}.event_type <> "));
            f.param(rows.kind.to_owned()).push(" OR (true");
            for (field, value) in rows.equal {
                f.push(Self::template(cols, " AND {t}.payload ->> "))
                    .param((*field).to_owned())
                    .push(" = ")
                    .param((*value).to_owned());
            }
            for field in rows.present {
                f.push(Self::template(cols, " AND {t}.payload ->> "))
                    .param((*field).to_owned())
                    .push(" IS NOT NULL");
            }
            for (field, values) in rows.not_in {
                let values: Vec<String> = values.iter().map(|v| v.to_string()).collect();
                f.push(Self::template(cols, " AND coalesce({t}.payload ->> "))
                    .param((*field).to_owned())
                    .push(", '') <> ALL(")
                    .param(text_array(&values))
                    .push("::text[])");
            }
            f.push("))");
            out.push(f);
        }
        out
    }

    pub(super) fn main_time(&self, cols: &Cols) -> Result<SqlFragment> {
        if let Cols::Named { r, .. } = cols {
            return Ok(SqlFragment::text(format!("{r}.\"_t\"")));
        }
        let table = Self::table_of(cols);
        let field = table
            .field(table.main_time())
            .expect("every table's main time is a field");
        Ok(self.field(cols, &FieldRef::Field(field))?.0)
    }

    /// Whether a row's span kind keeps no recorded reach in
    /// `core.live_intervals`, so a window read tests it by its payload.
    pub(super) fn reach_unindexed(&self, cols: &Cols) -> SqlFragment {
        if let Cols::Named { r, .. } = cols {
            return SqlFragment::text(format!("{r}.\"_reach_unindexed\""));
        }
        let Cols::Base { table, alias, .. } = cols else {
            unreachable!()
        };
        if !table.is_events() {
            return SqlFragment::text("false");
        }
        let kinds: Vec<String> = span_kinds(*alias)
            .filter(|kind| sinex_model::clock::IntervalKind::of(kind).is_none())
            .collect();
        if kinds.is_empty() {
            return SqlFragment::text("false");
        }
        let mut out = SqlFragment::text(Self::template(cols, "{t}.event_type = ANY("));
        out.param(text_array(&kinds)).push("::text[])");
        out
    }

    /// Private time metadata survives the fields stage independently of aliases.
    /// Events choose an interval schema by kind; other rows are points.
    pub(super) fn span_metadata(
        &self,
        cols: &Cols,
    ) -> Result<(SqlFragment, SqlFragment, SqlFragment, SqlFragment)> {
        if let Cols::Named { r, .. } = cols {
            return Ok((
                SqlFragment::text(format!("{r}.\"_s\"")),
                SqlFragment::text(format!("{r}.\"_e\"")),
                SqlFragment::text(format!("{r}.\"_inclusive\"")),
                SqlFragment::text(format!("{r}.\"_has_span\"")),
            ));
        }
        let when = self.main_time(cols)?;
        let Cols::Base { table, alias, .. } = cols else {
            unreachable!()
        };
        if let Some((start, end, inclusive)) = self.span(cols) {
            return Ok((
                start,
                end,
                SqlFragment::text(inclusive.to_string()),
                SqlFragment::text("true"),
            ));
        }
        if !table.is_events() || alias.is_some() {
            return Ok((
                when.clone(),
                when,
                SqlFragment::text("true"),
                SqlFragment::text("false"),
            ));
        }
        let mut start = SqlFragment::text("CASE ");
        let mut end = SqlFragment::text("CASE ");
        let mut inclusive = SqlFragment::text("CASE ");
        let mut spans = vec![];
        for alias in sinex_query::ALIASES.iter().filter(|a| a.spans) {
            let Some((s, e, inc)) = fields::span(*table, Some(alias.name)) else {
                continue;
            };
            let selected =
                SqlFragment::join(Self::alias_rows(cols, alias), " AND ").parenthesized();
            start
                .push("WHEN ")
                .append(selected.clone())
                .push(" THEN ")
                .append(self.positioned(cols, &s))
                .push(" ");
            end.push("WHEN ")
                .append(selected.clone())
                .push(" THEN ")
                .append(self.positioned(cols, &e))
                .push(" ");
            inclusive
                .push("WHEN ")
                .append(selected.clone())
                .push(format!(" THEN {inc} "));
            spans.push(selected);
        }
        if spans.is_empty() {
            return Ok((
                when.clone(),
                when,
                SqlFragment::text("true"),
                SqlFragment::text("false"),
            ));
        }
        start.push("ELSE ").append(when.clone()).push(" END");
        end.push("ELSE ").append(when).push(" END");
        inclusive.push("ELSE true END");
        Ok((
            start,
            end,
            inclusive,
            SqlFragment::join(spans, " OR ").parenthesized(),
        ))
    }

    pub(super) fn span(&self, cols: &Cols) -> Option<(SqlFragment, SqlFragment, bool)> {
        if let Cols::Named {
            r, grouped: false, ..
        } = cols
        {
            return Some((
                SqlFragment::text(format!("{r}.\"_s\"")),
                SqlFragment::text(format!("{r}.\"_e\"")),
                false,
            ));
        }
        let Cols::Base { table, alias, .. } = cols else {
            return None;
        };
        let (s, e, inclusive) = fields::span(*table, alias.map(|a| a.name))?;
        Some((
            self.positioned(cols, &s),
            self.positioned(cols, &e),
            inclusive,
        ))
    }

    pub(super) fn rank(&self, cols: &Cols, words: &[String]) -> SqlFragment {
        if self.indexed_words {
            return SqlFragment::text(Self::template(cols, "{t}._search_rank"));
        }
        let mut f = SqlFragment::text(Self::template(
            cols,
            "(SELECT max(ts_rank(s.tsv, plainto_tsquery('simple', ",
        ));
        f.param(words.join(" ")).push(Self::template(
            cols,
            "))) FROM core.visible_search_text s WHERE s.event_id = {t}.id)",
        ));
        f
    }

    pub(super) fn snippet(&self, cols: &Cols, words: &[String]) -> SqlFragment {
        // Leave display work outside the lateral event lookup so PostgreSQL
        // can skip unused snippets or evaluate them after sorting the page.
        let (start, end) = if self.indexed_words {
            (
                "ts_headline('simple', {t}._search_text, plainto_tsquery('simple', ",
                "",
            )
        } else {
            (
                "(SELECT ts_headline('simple', s.text, plainto_tsquery('simple', ",
                " FROM core.visible_search_text s WHERE s.event_id = {t}.id ORDER BY s.part LIMIT 1)",
            )
        };
        let mut f = SqlFragment::text(Self::template(cols, start));
        f.param(words.join(" "))
            .push("), 'MaxFragments=2, MaxWords=24, MinWords=6, StartSel=[, StopSel=]')")
            .push(Self::template(cols, end));
        f
    }
}

/// The kinds with a query span, under `alias` or every alias.
fn span_kinds(alias: Option<&'static sinex_query::Alias>) -> impl Iterator<Item = String> {
    let mut kinds: Vec<String> = sinex_query::ALIASES
        .iter()
        .filter(|a| a.spans && alias.is_none_or(|selected| selected.name == a.name))
        .flat_map(|a| a.kinds.iter().map(|kind| (*kind).to_owned()))
        .collect();
    kinds.sort();
    kinds.dedup();
    kinds.into_iter()
}

/// The span kinds whose live events' reach `core.live_intervals` records.
fn reach_indexed_kinds() -> Vec<String> {
    span_kinds(None)
        .filter(|kind| sinex_model::clock::IntervalKind::of(kind).is_some())
        .collect()
}
