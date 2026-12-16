//! Pair relations and order predicates over the output of an inner query.
//! Joins keep every matching pair; a single positive order predicate also
//! exposes one deterministic nearest matching row without changing the outer grain.
use super::*;
use sinex_query::JoinOn;

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Rows {
    Pairs,
    Optional,
    Required,
}

pub(super) struct Joined {
    pub lateral: SqlFragment,
    pub columns: Vec<(String, String, bool)>,
    pub hidden_columns: Vec<(String, String, bool)>,
    pub pair: Option<String>,
}

impl Compiler<'_> {
    pub(super) fn inner_compiler(&self, query: &Plan) -> Result<Compiler<'_>> {
        for stage in &query.stages {
            if let Stage::AsOf(context) = stage
                && !matches!(context, sinex_query::AsOf::Seq(position) if *position == self.seq)
            {
                return Err(invalid(
                    "an inner query's as of context must resolve to the outer read position",
                ));
            }
        }
        let mut compiler = Compiler::new(self.ctx, self.seq);
        compiler.at_head = self.at_head;
        compiler.source_history = self.source_history || query.has_as_of();
        compiler.watch_source = self.watch_source;
        compiler.calendar = self.calendar.clone();
        Ok(compiler)
    }

    /// Supply hidden fields to the base scan before applying the pipeline.
    /// Only the final projection needs to know which are already on display.
    pub(super) fn compile_inner(&self, join: &Join, pairs: bool) -> Result<(CompileState, usize)> {
        query_language::depth::deeper(|| {
            let q = &join.inner;
            let mut compiler = self.inner_compiler(q)?;
            let required: Vec<_> = join
                .required
                .iter()
                .filter_map(|name| join.columns.iter().find(|c| c.column() == *name))
                .collect();
            let mut state = compiler.start_relation(q, Self::order_candidates(q), &required)?;
            compiler.stages(q, &mut state)?;
            let visible = state.columns.len();
            let extra = required
                .into_iter()
                .filter(|c| !state.columns.contains(&c.column()))
                .collect::<Vec<_>>();
            if !extra.is_empty() {
                let mut fields = Vec::new();
                for name in &state.columns {
                    if let Some(column) = join.columns.iter().find(|c| c.column() == *name) {
                        fields.push(column.clone());
                    } else if name == "snippet" {
                        fields.push(Operand::Named {
                            operand: Box::new(Operand::Field(FieldRef::Output(
                                sinex_query::OutputColumn::generated("snippet", FieldType::Text),
                            ))),
                            name: name.clone(),
                        });
                    } else {
                        return Err(invalid(format!("missing bound inner column {name}")));
                    }
                }
                fields.extend(extra.into_iter().cloned());
                compiler.fields_stage(&mut state, &fields)?;
            }
            // Candidates are relations, not pageable answers. Keep their
            // physical columns, without count queries or cursor values.
            let r = compiler.alias("r");
            let cols = state.cols(&r);
            state.rel = compiler.match_input(
                &mut state,
                &r,
                &cols,
                pairs.then(|| "_ordinal".to_owned()),
            )?;
            Ok((state, visible))
        })
    }

    fn matched_point(at: TimePoint) -> bool {
        matches!(
            at,
            TimePoint::MatchWhen | TimePoint::MatchStart | TimePoint::MatchEnd
        )
    }

    fn join_point(&self, outer: &Cols, at: TimePoint) -> Result<SqlFragment> {
        let (start, end, _, _) = self.span_metadata(outer)?;
        Ok(match at {
            TimePoint::Start => start,
            TimePoint::End => end,
            _ => self.main_time(outer)?,
        })
    }

    fn inner_point(at: TimePoint, i: &str) -> String {
        match at {
            TimePoint::MatchWhen => format!("{i}.\"_t\""),
            TimePoint::MatchStart => format!("CASE WHEN {i}.\"_has_span\" THEN {i}.\"_s\" END"),
            TimePoint::MatchEnd => format!("CASE WHEN {i}.\"_has_span\" THEN {i}.\"_e\" END"),
            _ => format!("{i}.\"_s\""),
        }
    }

    fn join_condition(
        &self,
        outer: &Cols,
        on: &JoinOn,
        inner: &CompileState,
        i: &str,
    ) -> Result<SqlFragment> {
        let (relation, within, at, outer_point, inner_point) = match on {
            JoinOn::Key { left, right } => {
                let (left, left_kind) = self.field(outer, left)?;
                let right_kind = if inner.exact_times.contains(&right.name()) {
                    Kind::ExactTime
                } else {
                    Kind::Typed(
                        Operand::Field(right.clone())
                            .field_type()
                            .map_err(|error| invalid(error.to_string()))?,
                    )
                };
                let name = right.name();
                let right_column = inner
                    .renamed
                    .get(&name)
                    .ok_or_else(|| invalid(format!("no output column `{name}`")))?;
                return self.compare_operands(
                    left,
                    left_kind,
                    Op::Eq,
                    SqlFragment::text(format!("{i}.{}", quote(right_column))),
                    right_kind,
                );
            }
            JoinOn::Order {
                relation,
                within_secs,
                at,
            } => (
                *relation,
                within_secs.as_deref(),
                *at,
                self.join_point(outer, *at)?,
                Self::inner_point(*at, i),
            ),
        };
        let mut conditions = vec![];
        let mut condition = SqlFragment::text("(");
        match relation {
            JoinKind::Near => {
                condition
                    .push("CASE WHEN ")
                    .append(outer_point.clone())
                    .push(format!(
                        " IS NULL OR ({inner_point}) IS NULL THEN NULL::boolean ELSE true END"
                    ));
            }
            JoinKind::Before | JoinKind::After => {
                condition
                    .append(outer_point.clone())
                    .push(if relation == JoinKind::Before {
                        " < "
                    } else {
                        " > "
                    })
                    .push(&inner_point);
            }
            JoinKind::During => {
                if Self::matched_point(at) {
                    condition.push(format!(
                        "CASE WHEN NOT {i}.\"_has_span\" THEN NULL::boolean ELSE "
                    ));
                }
                condition
                    .append(outer_point.clone())
                    .push(format!(" >= {i}.\"_s\" AND ({i}.\"_e\" IS NULL OR "))
                    .append(outer_point.clone())
                    .push(format!(" < {i}.\"_e\" OR ({i}.\"_inclusive\" AND "))
                    .append(outer_point.clone())
                    .push(format!(" = {i}.\"_e\"))"));
                if Self::matched_point(at) {
                    condition.push(" END");
                }
            }
            JoinKind::Containing => {
                let (start, end, inclusive, has_span) = self.span_metadata(outer)?;
                if Self::matched_point(at) {
                    condition
                        .push("CASE WHEN ")
                        .append(self.main_time(outer)?)
                        .push(" IS NULL OR NOT ")
                        .append(has_span)
                        .push(" THEN NULL::boolean ELSE (")
                        .push(&inner_point)
                        .push(") >= ")
                        .append(start)
                        .push(" AND (")
                        .append(end.clone())
                        .push(" IS NULL OR (")
                        .push(&inner_point)
                        .push(") < ")
                        .append(end.clone())
                        .push(" OR (")
                        .append(inclusive)
                        .push(" AND (")
                        .push(&inner_point)
                        .push(") = ")
                        .append(end)
                        .push(")) END");
                } else {
                    condition
                        .push(&inner_point)
                        .push(" >= ")
                        .append(start)
                        .push(" AND (")
                        .append(end.clone())
                        .push(" IS NULL OR (CASE WHEN ")
                        .push(format!(
                            "{i}.\"_has_span\" AND {i}.\"_e\" IS NULL THEN false ELSE {i}.\"_e\" < "
                        ))
                        .append(end.clone())
                        .push(format!(" OR ({i}.\"_e\" = "))
                        .append(end)
                        .push(" AND (")
                        .append(inclusive)
                        .push(format!(" OR NOT {i}.\"_inclusive\")) END))"));
                }
            }
        }
        condition.push(")");
        conditions.push(condition);
        if let Some(seconds) = within {
            let mut window = SqlFragment::text("abs(extract(epoch from (");
            let distance_point = if relation == JoinKind::During && Self::matched_point(at) {
                format!("{i}.\"_s\"")
            } else {
                inner_point
            };
            window
                .push(distance_point)
                .push(" - ")
                .append(outer_point)
                .push("))) <= ")
                .param(seconds)
                .push("::numeric");
            conditions.push(window);
        }
        Ok(SqlFragment::join(conditions, " AND "))
    }

    /// A true candidate wins; absent that, any unknown comparison keeps the
    /// semijoin unknown. The inner query is evaluated once.
    pub(super) fn order_predicate(
        &self,
        outer: &Cols,
        join: &Join,
        inner: &CompileState,
    ) -> Result<SqlFragment> {
        let condition = self.join_condition(outer, &join.on, inner, "order_inner")?;
        let known = match &join.on {
            JoinOn::Key { left, .. } => self.field(outer, left)?.0,
            JoinOn::Order { at, .. } => self.join_point(outer, *at)?,
        };
        let mut sql = SqlFragment::text(
            "(SELECT CASE WHEN bool_or(order_candidate.predicate) IS TRUE THEN true WHEN count(*) FILTER (WHERE order_candidate.predicate IS NULL) > 0 OR ",
        );
        sql.append(known)
            .push(" IS NULL THEN NULL::boolean ELSE false END FROM (SELECT ")
            .append(condition)
            .push(" AS predicate FROM (")
            .append(inner.rel.clone())
            .push(") order_inner) order_candidate)");
        Ok(sql)
    }

    pub(super) fn order_parents(
        &self,
        outer: &Cols,
        join: &Join,
        inner: &CompileState,
    ) -> Result<SqlFragment> {
        let condition = self.join_condition(outer, &join.on, inner, "matched_inner")?;
        let mut out =
            SqlFragment::text("ARRAY(SELECT DISTINCT unnest(matched_inner.\"_parents\") FROM (");
        out.append(inner.rel.clone())
            .push(") matched_inner WHERE ")
            .append(condition)
            .push(")");
        Ok(out)
    }

    /// These are independent relations, even when matching against an
    /// outer row is correlated. A repeated reference never embeds a copy
    /// of the candidate query and its parameters.
    pub(super) fn name_candidates(&mut self, inner: &mut CompileState) -> SqlFragment {
        let name = self.alias("candidates");
        let mut definition = SqlFragment::text(format!("{name} AS ("));
        definition
            .append(std::mem::replace(
                &mut inner.rel,
                SqlFragment::text(format!("SELECT * FROM {name}")),
            ))
            .push(")");
        definition
    }

    fn join_distance(&self, outer: &Cols, on: &JoinOn, i: &str) -> Result<Option<SqlFragment>> {
        let JoinOn::Order { relation, at, .. } = on else {
            return Ok(None);
        };
        let inner_point = if *relation == JoinKind::During && Self::matched_point(*at) {
            format!("{i}.\"_s\"")
        } else {
            Self::inner_point(*at, i)
        };
        let mut out = SqlFragment::text(format!("extract(epoch from (({inner_point}) - "));
        out.append(self.join_point(outer, *at)?).push("))");
        Ok(Some(out))
    }

    pub(super) fn project_join(
        &mut self,
        outer: &Cols,
        join: &Join,
        rows: Rows,
        out: &mut expr::Filter,
    ) -> Result<()> {
        let (mut inner, visible) = self.compile_inner(join, rows == Rows::Pairs)?;
        if rows != Rows::Pairs {
            out.inputs.push(self.name_candidates(&mut inner));
            out.parents.push(self.order_parents(outer, join, &inner)?);
        }
        let joined = self.join_lateral(outer, join, rows, inner, visible)?;
        if let Some(i) = &joined.pair {
            out.parents
                .push(SqlFragment::text(format!("{i}.\"_parents\"")));
        }
        out.chosen = Some(joined);
        Ok(())
    }

    fn join_lateral(
        &mut self,
        outer: &Cols,
        join: &Join,
        rows: Rows,
        mut inner: CompileState,
        visible: usize,
    ) -> Result<Joined> {
        let nearest = rows != Rows::Pairs;
        let i = self.alias("joined");
        let condition = self.join_condition(outer, &join.on, &inner, &i)?;
        let distance = self.join_distance(outer, &join.on, &i)?;
        let mut relation = std::mem::take(&mut inner.rel);
        if let Some(distance) = &distance {
            let mut candidates = SqlFragment::text(format!("SELECT {i}.*, "));
            candidates
                .append(distance.clone())
                .push(" AS \"_distance\", false AS \"_coarse\" FROM (")
                .append(relation)
                .push(format!(") {i}"));
            relation = candidates;
        }
        let mut lateral = SqlFragment::text(if rows == Rows::Optional {
            "LEFT JOIN LATERAL (SELECT "
        } else {
            "JOIN LATERAL (SELECT "
        });
        lateral.push(format!("{i}.*"));
        lateral
            .push(" FROM (")
            .append(relation)
            .push(format!(") {i} WHERE "))
            .append(condition);
        if nearest {
            lateral.push(" ORDER BY ");
            if join.pick.is_empty() {
                if distance.is_some() {
                    // Equally near candidates: the earlier one, then identity,
                    // as the shared language picks.
                    lateral.push(format!("abs({i}.\"_distance\"), {i}.\"_distance\", "));
                }
            } else {
                let mut renamed = inner.renamed.clone();
                for (name, alias) in [
                    ("match.id", "_id"),
                    ("match.distance", "_distance"),
                    ("match.coarse", "_coarse"),
                ] {
                    renamed.insert(name.into(), alias.into());
                }
                let candidate = Cols::Named {
                    r: i.clone(),
                    table: join.inner.source.table(),
                    grouped: false,
                    renamed,
                    exact_times: inner.exact_times.clone(),
                    ordinal: None,
                };
                for key in &join.pick {
                    let SortBy::Operand(operand) = &key.key else {
                        return Err(invalid(
                            "choosing the matched row needs explicit candidate expressions",
                        ));
                    };
                    lateral
                        .append(self.operand(&candidate, operand)?.0)
                        .push(if key.descending {
                            " DESC NULLS LAST, "
                        } else {
                            " ASC NULLS LAST, "
                        });
                }
            }
            lateral.push(format!("{i}.\"_id\" LIMIT 1"));
        }
        lateral.push(format!(") {i} ON true"));
        let mut columns = vec![];
        let mut hidden_columns = vec![];
        for (index, name) in inner.columns.iter().enumerate() {
            let column = (
                format!("match.{name}"),
                format!("{i}.{}", quote(&inner.renamed[name])),
                inner.exact_times.contains(name),
            );
            if index < visible {
                columns.push(column);
            } else {
                hidden_columns.push(column);
            }
        }
        let expose_distance = match &join.on {
            JoinOn::Order { within_secs, .. } => !nearest || within_secs.is_some(),
            _ => false,
        };
        if expose_distance {
            columns.push(("match.distance".into(), format!("{i}.\"_distance\""), false));
        }
        Ok(Joined {
            lateral,
            columns,
            hidden_columns,
            pair: (!nearest).then_some(i),
        })
    }
}
