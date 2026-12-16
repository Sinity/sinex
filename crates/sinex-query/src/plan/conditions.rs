//! Resolve scalar values and predicates to SQL operands.
use super::operands::CheckedOperand;
use super::*;

impl Planner<'_> {
    pub(super) fn value(
        &self,
        lhs: &CheckedOperand,
        op: Op,
        value: &syntax::Value,
        at: usize,
        kind_argument: Option<&str>,
        kinds: &Kinds,
    ) -> Result<Value, QueryError> {
        use FieldType as F;
        use syntax::Value as V;
        match value {
            V::Unknown => return Ok(Value::Unknown),
            V::Any => {
                return Err(QueryError::not_built(
                    at,
                    "wildcard comparison requires the field:* match form",
                ));
            }
            V::Set { values } => {
                if !matches!(op, Op::Eq | Op::Ne) {
                    return Err(QueryError::at(at, "a list compares with = or !="));
                }
                return values
                    .iter()
                    .map(|v| self.value(lhs, op, v, at, kind_argument, kinds))
                    .collect::<Result<_, _>>()
                    .map(Value::List);
            }
            _ => {}
        }
        let ty = lhs.field_type()?;
        let calendar = match &lhs.operand {
            Operand::TimeFn(func, _) => Some(*func),
            Operand::Field(FieldRef::Output(column)) => column.time_function(),
            _ => None,
        };
        if matches!(value, V::Parameter { .. }) {
            if !self.validating {
                return Err(QueryError::at(at, "unbound saved query parameter"));
            }
            return match (calendar, ty) {
                (Some(func), _) => calendar::time_fn_value(
                    self.ctx,
                    func,
                    match func {
                        TimeFn::Day | TimeFn::Week => "2000-01-01",
                        TimeFn::Hour | TimeFn::Year => "1",
                        TimeFn::Weekday => "mon",
                        TimeFn::Month => "2000-01",
                        TimeFn::MonthDay => "01-01",
                    },
                    at,
                ),
                (None, F::Id | F::IdList) => Ok(Value::Id(uuid::Uuid::nil())),
                (None, F::Enum(values)) => Ok(Value::Text(values[0].into())),
                (None, F::Integer | F::Number | F::Bool | F::Time) => Err(QueryError::at(
                    at,
                    "a text parameter does not have this field type",
                )),
                _ => Ok(kind_argument.map_or_else(
                    || Value::PlaceholderText("/synthetic".into()),
                    |kind| Value::Text(kind.into()),
                )),
            };
        }
        let raw = self.scalar(value, at)?;
        self.comparison_operator(&lhs.operand, ty, op, raw, at)?;
        if let Some(func) = calendar {
            return calendar::time_fn_value(self.ctx, func, raw, at);
        }
        if lhs.kind() == FieldKind::Duration {
            return time::duration_decimal(raw)
                .or_else(|| query_language::number::is_decimal(raw).then(|| raw.to_owned()))
                .map(Value::Text)
                .ok_or_else(|| QueryError::at(at, "expected a duration or seconds"));
        }
        Ok(match ty {
            F::Time => {
                let time = self.resolved_time(value, at)?;
                match (op, time.range()) {
                    (Op::Eq | Op::Ne, Some(range)) if written_clock(raw, range) => {
                        Value::TimeRange {
                            from: range.start,
                            to: range.end,
                        }
                    }
                    _ => Value::Time(time.start()),
                }
            }
            F::Bool => Value::Bool(
                raw.parse()
                    .map_err(|e| QueryError::at(at, format!("expected true or false: {e}")))?,
            ),
            F::Id | F::IdList => Value::Id(
                super::reference::parse_id(raw)
                    .ok_or_else(|| QueryError::at(at, "expected an event ID"))?,
            ),
            F::Integer if !query_language::number::is_integer(raw) => {
                return Err(QueryError::at(at, "value must be integer"));
            }
            F::Number if !query_language::number::is_decimal(raw) => {
                return Err(QueryError::at(at, "value must be number"));
            }
            F::Enum(values) if !values.contains(&raw) => {
                return Err(QueryError::at(
                    at,
                    format!("value is one of {}", values.join(", ")),
                ));
            }
            _ => {
                if let Operand::Field(FieldRef::Payload { path, .. }) = &lhs.operand {
                    let name = super::catalog::path_name(path);
                    let mut definitions = self.payloads.selected(&name, kinds).peekable();
                    if definitions.peek().is_some()
                        && let Some(choices) = definitions
                            .map(|definition| definition.values.as_ref())
                            .collect::<Option<Vec<_>>>()
                        && !choices
                            .iter()
                            .any(|choices| choices.iter().any(|choice| choice == raw))
                    {
                        let choices = choices
                            .into_iter()
                            .flatten()
                            .map(String::as_str)
                            .collect::<BTreeSet<_>>();
                        return Err(QueryError::at(
                            at,
                            format!(
                                "payload.{name} is one of: {}",
                                choices.into_iter().collect::<Vec<_>>().join(", ")
                            ),
                        ));
                    }
                }
                Value::Text(raw.to_owned())
            }
        })
    }

    fn comparison_operator(
        &self,
        lhs: &Operand,
        ty: FieldType,
        op: Op,
        raw: &str,
        at: usize,
    ) -> Result<(), QueryError> {
        use FieldType as F;
        if matches!(op, Op::Contains | Op::Prefix)
            && !matches!(
                ty,
                F::Text | F::Path | F::TextList | F::PathList | F::Enum(_)
            )
            && !(ty == F::Json && self.ctx.catalog.is_some())
        {
            return Err(QueryError::at(at, "~ and ^ require a text payload field"));
        }
        if op.ordering()
            && matches!(
                ty,
                F::Bool | F::Id | F::IdList | F::Enum(_) | F::TextList | F::PathList | F::Json
            )
            && !(ty == F::Json && self.ctx.catalog.is_some())
        {
            return Err(QueryError::at(at, "this field cannot be ordered"));
        }
        if matches!(lhs, Operand::Field(FieldRef::Field(f)) if f.ty == F::Json) {
            return Err(QueryError::at(at, "compare payload by its field path"));
        }
        if ty == F::PathList && op == Op::Contains {
            return Err(QueryError::at(at, "path lists compare with = != or ^"));
        }
        if matches!(ty, F::Path | F::PathList) && op == Op::Prefix && !raw.starts_with('/') {
            return Err(QueryError::at(at, "path prefix must be absolute"));
        }
        Ok(())
    }

    fn natural_match(
        &self,
        field: &str,
        value: &syntax::Value,
        rows: &Rows<'_>,
        at: usize,
        kind_argument: Option<&str>,
    ) -> Result<Expr, QueryError> {
        use query_language::catalog::NaturalMatch as M;
        use syntax::Value as V;
        if let V::Set { values } = value {
            if values.is_empty() {
                return Err(QueryError::at(at, "empty match set"));
            }
            return Ok(Expr::Or(
                values
                    .iter()
                    .map(|value| self.natural_match(field, value, rows, at, kind_argument))
                    .collect::<Result<_, _>>()?,
            ));
        }
        let lhs = Operand::Field(self.resolve(field, rows, at)?);
        let natural = rows
            .scope
            .field(field)
            .expect("resolved field")
            .field
            .natural_match();
        let op = match value {
            V::Any => {
                return Ok(Expr::Truth {
                    value: query_language::semantics::Truth::True,
                    operand: lhs,
                });
            }
            V::Unknown => return Ok(Expr::Not(Box::new(Expr::Exists(lhs)))),
            V::Known => return Ok(Expr::Exists(lhs)),
            _ => match natural {
                M::Contains => Op::Contains,
                M::Subtree => Op::Prefix,
                M::Words => {
                    return Ok(Expr::FieldWords {
                        operand: lhs,
                        words: Words {
                            words: vec![self.scalar(value, at)?.to_lowercase()],
                            phrase: false,
                            prefix: false,
                        },
                    });
                }
                M::Period => {
                    if let Some(range) = self.resolved_time(value, at)?.range() {
                        return Ok(Expr::Within {
                            lhs,
                            from: range.start,
                            to: range.end,
                        });
                    }
                    Op::Eq
                }
                M::Equal | M::Same => Op::Eq,
            },
        };
        let lhs = lhs.into();
        let rhs = self.value(&lhs, op, value, at, kind_argument, rows.kinds)?;
        Ok(Expr::Compare {
            lhs: lhs.operand,
            op,
            rhs,
        })
    }

    pub(super) fn condition(
        &self,
        condition: &syntax::Condition,
        rows: &Rows<'_>,
        path: &mut NodePath,
        refine: &Conditions,
        kind_argument: Option<&str>,
        matched: &mut Matches,
    ) -> Result<Expr, QueryError> {
        use syntax::{ConditionKind as C, Expression as E};
        let at = condition.span.start;
        let local_kinds = refine.constraint(condition).map(|kinds| {
            let mut selected = rows.kinds.clone();
            intersect(&mut selected, kinds);
            selected
        });
        let rows = rows.with_kinds(local_kinds.as_ref().unwrap_or(rows.kinds));
        let literal_argument = kind_argument.filter(|_| matches!(&condition.kind,
            C::Match { field, .. } | C::Compare { left: E::Field { name: field }, .. } if field == "event_type"));
        let depth = path.0.len();
        path.0.push(PathElement::Field("kind".into()));
        let result = query_language::depth::deeper(|| {
            Ok(match &condition.kind {
                C::And { conditions } | C::Or { conditions } => {
                    if conditions.is_empty() {
                        return Err(QueryError::at(at, "empty condition"));
                    }
                    let is_and = matches!(condition.kind, C::And { .. });
                    let mut branches = Vec::with_capacity(conditions.len());
                    for (index, child) in conditions.iter().enumerate() {
                        let mut child_match = Matches::None;
                        path.0.push(PathElement::Field("conditions".into()));
                        path.0.push(PathElement::Index(index));
                        let branch = self.condition(
                            child,
                            &rows,
                            path,
                            refine,
                            kind_argument,
                            &mut child_match,
                        )?;
                        path.0.truncate(depth + 1);
                        branches.push(branch);
                        if is_and {
                            matched.add(child_match);
                        }
                    }
                    if is_and {
                        Expr::And(branches)
                    } else {
                        Expr::Or(branches)
                    }
                }
                C::Not { condition } => {
                    path.0.push(PathElement::Field("condition".into()));
                    let mut inner = condition.as_ref();
                    let mut count = 1;
                    while let C::Not { condition } = &inner.kind {
                        path.0.push(PathElement::Field("kind".into()));
                        path.0.push(PathElement::Field("condition".into()));
                        inner = condition;
                        count += 1;
                    }
                    let mut expression = self.condition(
                        inner,
                        &rows,
                        path,
                        refine,
                        kind_argument,
                        &mut Matches::None,
                    )?;
                    // Preserve every written negation and the hidden match scope.
                    for _ in 0..count {
                        expression = Expr::Not(Box::new(expression));
                    }
                    expression
                }
                C::Match { field, value } => {
                    self.natural_match(field, value, &rows, at, literal_argument)?
                }
                C::Compare { left, op, right } => {
                    let lhs = self.checked_operand(left, &rows, at)?;
                    let rhs = match right {
                        E::Value { value } => {
                            self.value(&lhs, *op, value, at, literal_argument, rows.kinds)?
                        }
                        expression => {
                            let right = self.checked_operand(expression, &rows, at)?;
                            let types = (lhs.field_type()?, right.field_type()?);
                            if types.0 != types.1
                                && !matches!(
                                    types,
                                    (
                                        FieldType::Integer | FieldType::Number,
                                        FieldType::Integer | FieldType::Number
                                    ) | (FieldType::Json, _)
                                        | (_, FieldType::Json)
                                )
                                && matches!(lhs.operand, Operand::Field(_))
                            {
                                return Err(QueryError::at(
                                    at,
                                    "comparison expressions have incompatible physical types",
                                ));
                            }
                            Value::Operand(Box::new(right.operand))
                        }
                    };
                    Expr::Compare {
                        lhs: lhs.operand,
                        op: *op,
                        rhs,
                    }
                }
                C::Since { field, value } | C::Until { field, value } => {
                    let mut field = self.resolve(field, &rows, at)?;
                    self.time_input(&mut field, at)?;
                    let resolved = self.resolved_time(value, at)?;
                    let until = matches!(condition.kind, C::Until { .. });
                    Expr::Compare {
                        lhs: Operand::Field(field),
                        op: if until { Op::Lt } else { Op::Ge },
                        rhs: Value::Time(if until {
                            resolved.until_bound()
                        } else {
                            resolved.start()
                        }),
                    }
                }
                C::Rank {
                    list: syntax::RankList::Similar,
                    value,
                } => {
                    let reference = super::reference::parse_id(self.scalar(value, at)?).ok_or_else(|| {
                    QueryError::not_built(at, "similar requires a supplied text.embedding event reference; no embedding provider is configured for text")
                })?;
                    Expr::Similar { reference }
                }
                C::Text { text, mode } => {
                    if *mode == syntax::TextMode::Approximate {
                        return Err(QueryError::not_built(at, "approximate search is not built"));
                    }
                    let words = text::words(text);
                    if words.is_empty() {
                        return Err(QueryError::at(at, "search contains no words"));
                    }
                    Expr::Words(Words {
                        phrase: *mode == syntax::TextMode::Phrase || words.len() > 1,
                        prefix: *mode == syntax::TextMode::Prefix,
                        words,
                    })
                }
                C::TimeRange { left, value } => {
                    let mut lhs = self.operand(left, &rows, at)?;
                    let field = match &mut lhs {
                        Operand::Field(field) | Operand::TimeFn(_, field) => field,
                        _ => return Err(QueryError::at(at, "time range requires a time field")),
                    };
                    self.time_input(field, at)?;
                    let range = self
                        .resolved_time(value, at)?
                        .range()
                        .ok_or_else(|| QueryError::at(at, "expected a time range"))?;
                    Expr::Within {
                        lhs,
                        from: range.start,
                        to: range.end,
                    }
                }
                C::Between { left, from, to } => {
                    let lhs = self.checked_operand(left, &rows, at)?;
                    let low = self.value(&lhs, Op::Ge, from, at, None, rows.kinds)?;
                    let high = self.value(&lhs, Op::Le, to, at, None, rows.kinds)?;
                    Expr::And(vec![
                        Expr::Compare {
                            lhs: lhs.operand.clone(),
                            op: Op::Ge,
                            rhs: low,
                        },
                        Expr::Compare {
                            lhs: lhs.operand,
                            op: Op::Le,
                            rhs: high,
                        },
                    ])
                }
                C::Extension { name, arguments } if name == "holding" || name == "overlaps" => {
                    self.interval(name, arguments, at)?
                }
                C::Order {
                    relation,
                    query,
                    within,
                    at: point,
                    scope,
                    pick,
                } => {
                    let on =
                        self.order_on(*relation, within.as_ref(), *point, scope.as_deref(), at)?;
                    let inner_path = path.field("query");
                    let inner = self.query(query, &inner_path, None, true)?;
                    let mut candidate = inner.slots.clone();
                    for (name, ty, kind) in [
                        ("match.id", FieldType::Id, FieldKind::Reference),
                        ("match.coarse", FieldType::Bool, FieldKind::Bool),
                        ("match.distance", FieldType::Number, FieldKind::Duration),
                    ] {
                        candidate.insert(
                            name.into(),
                            Ok(OutputColumn::generated_with_kind(name, ty, kind)),
                        );
                    }
                    let pick = match pick {
                        syntax::MatchChoice::Nearest => Vec::new(),
                        syntax::MatchChoice::FirstBy { keys } => self.sort(
                            keys,
                            &Rows {
                                scope: self.output_scope(&inner_path)?,
                                slots: &candidate,
                                kinds: &None,
                            },
                            at,
                            false,
                        )?,
                    };
                    let expose_distance = within.is_some();
                    matched.add(Matches::One(self.match_columns(&inner, expose_distance)));
                    Expr::Order(Box::new(Join {
                        on,
                        pick,
                        columns: inner.columns,
                        required: vec![],
                        inner: Box::new(inner.query),
                    }))
                }
                C::Reference { reference } => {
                    let Reference::Event(id) = super::reference::parse_reference(reference)? else {
                        return Err(QueryError::at(
                            at,
                            "use read or trace for a source-coordinate reference",
                        ));
                    };
                    Expr::Compare {
                        lhs: Operand::Field(self.resolve("id", &rows, at)?),
                        op: Op::Eq,
                        rhs: Value::Id(id),
                    }
                }
                _ => {
                    return Err(QueryError::not_built(
                        at,
                        "this query operator has no Sinex execution adapter",
                    ));
                }
            })
        });
        path.0.truncate(depth);
        result
    }
}

// Common returns the extent for every period. For an explicit comparison,
// preserve the start-point meaning of calendar and relative periods.
fn written_clock(raw: &str, range: query_language::time::TimeRange) -> bool {
    let raw = raw.trim();
    matches!(range.duration().as_secs(), 1 | 60)
        && (raw.parse::<Timestamp>().is_ok()
            || raw.parse::<jiff::civil::DateTime>().is_ok()
                && raw.parse::<jiff::civil::Date>().is_err()
            || raw.parse::<jiff::civil::Time>().is_ok())
}
