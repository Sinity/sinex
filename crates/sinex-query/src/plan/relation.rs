//! Plan each relation in the shared tree’s transform order.
use super::*;

impl Planner<'_> {
    pub(super) fn output_scope(&self, path: &NodePath) -> Result<&Scope, QueryError> {
        let scope = self
            .typing
            .query(path)
            .ok_or_else(|| QueryError::new("bound relation has no output scope"))?;
        Ok(scope
            .transforms
            .last()
            .map_or(&scope.source, |stage| &stage.after))
    }

    fn column(
        &self,
        column: &syntax::Column,
        rows: &Rows<'_>,
        at: usize,
    ) -> Result<Operand, QueryError> {
        let operand = self.operand(&column.expression, rows, at)?;
        let name = column.column();
        if operand.column() == name {
            Ok(operand)
        } else {
            Ok(Operand::Named {
                operand: Box::new(operand),
                name,
            })
        }
    }

    pub(super) fn sort(
        &self,
        keys: &[syntax::SortKey],
        rows: &Rows<'_>,
        at: usize,
        rank: bool,
    ) -> Result<Vec<SortKey>, QueryError> {
        keys.iter().map(|key| {
            let order = if rank && matches!(&key.expression, syntax::Expression::Field { name } if name == "rank")
                && rows.scope.field("rank").is_none()
            {
                SortBy::Rank
            } else {
                SortBy::Operand(self.operand(&key.expression, rows, at)?)
            };
            Ok(SortKey { key: order, descending: key.descending })
        }).collect()
    }

    fn output_columns(&self, rows: &Rows<'_>, at: usize) -> (Vec<Operand>, Columns) {
        let mut columns = Vec::new();
        let mut slots = Columns::new();
        for info in rows.scope.fields.iter() {
            let name = &info.field.name;
            let field = self.resolve(name, rows, at);
            let slot = field.as_ref().map_err(Clone::clone).and_then(|field| {
                Ok(OutputColumn::from_info(info, types::output_type(field)?)
                    .with_kind(Operand::Field(field.clone()).kind()))
            });
            slots.insert(name.clone(), slot);
            // The physical compiler adds hidden payload extraction on demand.
            // An absent path is never demanded if the matched field was unused.
            if let Ok(field) = field {
                columns.push(Operand::Named {
                    operand: Box::new(Operand::Field(field)),
                    name: name.clone(),
                });
            }
        }
        (columns, slots)
    }

    pub(super) fn match_columns(&self, inner: &Planned, expose_distance: bool) -> Columns {
        let mut matched = inner
            .slots
            .iter()
            .map(|(name, slot)| {
                let name = format!("match.{name}");
                let slot = slot.clone().map(|slot| slot.renamed(name.clone()));
                (name, slot)
            })
            .collect::<Columns>();
        if expose_distance {
            matched.insert(
                "match.distance".into(),
                Ok(OutputColumn::generated_with_kind(
                    "match.distance",
                    FieldType::Number,
                    FieldKind::Duration,
                )),
            );
        }
        matched
    }

    fn projection(
        &self,
        slots: &mut Columns,
        scope: &Scope,
        values: &[Operand],
    ) -> Result<(), QueryError> {
        slots.clear();
        for value in values {
            let name = value.column();
            let ty = value.field_type()?;
            let column = if let Some(info) = scope.field(&name) {
                OutputColumn::from_info(info, ty).with_kind(value.kind())
            } else {
                OutputColumn::generated_with_kind(&name, ty, value.kind())
            };
            slots.insert(name, Ok(column));
        }
        Ok(())
    }

    fn aggregate_slots(
        &self,
        slots: &mut Columns,
        scope: &Scope,
        aggregates: &[Aggregate],
    ) -> Result<(), QueryError> {
        for aggregate in aggregates {
            let argument = aggregate.argument.as_ref();
            let (ty, kind) = match aggregate.function {
                AggFn::Count | AggFn::CountDistinct => (FieldType::Integer, FieldKind::Integer),
                AggFn::Avg if argument.is_some_and(|a| a.kind() == FieldKind::Duration) => {
                    (FieldType::Number, FieldKind::Duration)
                }
                AggFn::Avg => (FieldType::Number, FieldKind::Number),
                _ => {
                    let argument =
                        argument.ok_or_else(|| QueryError::new("aggregate argument is missing"))?;
                    (argument.field_type()?, argument.kind())
                }
            };
            let name = aggregate.column();
            let column = scope.field(&name).map_or_else(
                || OutputColumn::generated_with_kind(&name, ty, kind.clone()),
                |info| OutputColumn::from_info(info, ty).with_kind(kind.clone()),
            );
            slots.insert(name, Ok(column));
        }
        Ok(())
    }

    pub(super) fn query(
        &self,
        input: &syntax::Query,
        path: &NodePath,
        source: Option<Source>,
        nested: bool,
    ) -> Result<Planned, QueryError> {
        use syntax::TransformKind as T;
        let scope = self
            .typing
            .query(path)
            .ok_or_else(|| QueryError::new("bound query scope is missing"))?;
        let syntax::Source::Unit {
            unit, condition, ..
        } = &input.source
        else {
            return Err(QueryError::not_built(
                0,
                "saved queries must be resolved before binding",
            ));
        };
        let alias = Alias::from_name(unit);
        let table = Table::from_name(unit)
            .or(alias.map(|_| Table::Events))
            .ok_or_else(|| QueryError::new(format!("unknown table {unit}")))?;
        let source = source.unwrap_or(Source::Table { table, alias });
        let mut facts = Conditions::default();
        if let Some(condition) = condition {
            facts.gather(condition, &self.payloads, None);
        }
        for (transform, scopes) in input.transforms.iter().zip(&scope.transforms) {
            if let T::Where { condition } = &transform.kind
                && scopes.before.field("event_type").is_some_and(|info| {
                    matches!(&info.origin, Origin::Catalog { field, .. } if field == "event_type")
                })
            {
                facts.gather(condition, &self.payloads, None);
            }
        }
        if self.validating && self.ctx.catalog.is_none() && facts.parameter {
            let mut first = None;
            // A definition with a text argument selecting the kind is valid if
            // a declared kind makes its payload expressions runnable.
            for kind in sinex_model::event_types::ALL {
                let kind_argument = Some(kind.event_type);
                let mut facts = Conditions::default();
                if let Some(condition) = condition {
                    facts.gather(condition, &self.payloads, kind_argument);
                }
                for transform in &input.transforms {
                    if let T::Where { condition } = &transform.kind {
                        facts.gather(condition, &self.payloads, kind_argument);
                    }
                }
                match self.relation(input, path, source.clone(), nested, facts, kind_argument) {
                    Ok(ready) => return Ok(ready),
                    Err(error) => {
                        first.get_or_insert(error);
                    }
                }
            }
            return Err(first.unwrap_or_else(|| QueryError::new("no event type is declared")));
        }
        self.relation(input, path, source, nested, facts, None)
    }

    fn relation(
        &self,
        input: &syntax::Query,
        path: &NodePath,
        source: Source,
        nested: bool,
        facts: Conditions,
        kind_argument: Option<&str>,
    ) -> Result<Planned, QueryError> {
        use syntax::TransformKind as T;
        let typing = self
            .typing
            .query(path)
            .expect("query scope resolved before planning");
        let syntax::Source::Unit { condition, .. } = &input.source else {
            unreachable!()
        };
        let mut kinds = source
            .alias()
            .map(|alias| alias.kinds.iter().map(|kind| (*kind).into()).collect());
        if let Some(selected) = condition
            .as_ref()
            .and_then(|condition| facts.constraint(condition))
        {
            intersect(&mut kinds, selected);
        }
        let group_first = |index: usize| {
            input
                .transforms
                .get(index + 1)
                .is_some_and(|transform| matches!(transform.kind, T::First { .. }))
        };
        let mut kind_scopes = Vec::with_capacity(input.transforms.len());
        let mut group = false;
        let mut start = 0;
        for (index, transform) in input.transforms.iter().enumerate() {
            if !group
                && let T::Where { condition } = &transform.kind
                && let Some(selected) = facts.constraint(condition)
            {
                intersect(&mut kinds, selected);
            }
            let grouped = matches!(transform.kind, T::Aggregate { .. })
                || matches!(transform.kind, T::Group { .. }) && !group_first(index);
            let last = index + 1 == input.transforms.len();
            if last || grouped || matches!(transform.kind, T::Limit { .. } | T::First { .. }) {
                kind_scopes.extend(std::iter::repeat_n(kinds.clone(), index + 1 - start));
                start = index + 1;
            }
            group |= grouped;
        }
        let mut slots = Columns::new();
        let mut matched = Matches::None;
        let filter = condition
            .as_ref()
            .map(|condition| {
                let mut at = path.field("source").field("condition");
                let rows = Rows {
                    scope: &typing.source,
                    slots: &slots,
                    kinds: kind_scopes.first().unwrap_or(&kinds),
                };
                self.condition(
                    condition,
                    &rows,
                    &mut at,
                    &facts,
                    kind_argument,
                    &mut matched,
                )
            })
            .transpose()?;
        matched.expose(&mut slots);

        let mut stages = Vec::new();
        let mut group_input = None;
        for (index, transform) in input.transforms.iter().enumerate() {
            let at = transform.span.start;
            let mut stage_path = path.field("transforms").index(index).field("kind");
            let scopes = &typing.transforms[index];
            let kinds = &kind_scopes[index];
            let rows = Rows {
                scope: &scopes.before,
                slots: &slots,
                kinds,
            };
            let stage = match &transform.kind {
                T::Where { condition } => {
                    let mut matched = Matches::None;
                    stage_path.0.push(PathElement::Field("condition".into()));
                    let expression = self.condition(
                        condition,
                        &rows,
                        &mut stage_path,
                        &facts,
                        kind_argument,
                        &mut matched,
                    )?;
                    matched.expose(&mut slots);
                    Stage::Where(expression)
                }
                T::AsOf { value, sequence } => {
                    Stage::AsOf(if *sequence {
                        AsOf::Seq(self.scalar(value, at)?.parse().map_err(|e| {
                            QueryError::at(at, format!("invalid commit position: {e}"))
                        })?)
                    } else {
                        AsOf::Time(self.instant(value, at)?)
                    })
                }
                T::Group { keys } => {
                    let keys = keys
                        .iter()
                        .map(|key| self.column(key, &rows, at))
                        .collect::<Result<Vec<_>, _>>()?;
                    group_input = Some((index, std::mem::take(&mut slots)));
                    self.projection(&mut slots, &scopes.after, &keys)?;
                    slots.insert(
                        "count".into(),
                        Ok(OutputColumn::generated("count", FieldType::Integer)),
                    );
                    Stage::Group(Group {
                        keys,
                        aggregates: vec![],
                        fill: None,
                    })
                }
                T::Aggregate { aggregates } => {
                    let previous = group_input.as_ref().filter(|(group, _)| group + 1 == index);
                    let input = previous.map_or(rows, |(group, slots)| Rows {
                        scope: &typing.transforms[*group].before,
                        slots,
                        kinds: &kind_scopes[*group],
                    });
                    let aggregates = aggregates
                        .iter()
                        .map(|aggregate| self.aggregate(aggregate, &input, at))
                        .collect::<Result<Vec<_>, _>>()?;
                    if let Some(Stage::Group(group)) = stages.last_mut()
                        && group.aggregates.is_empty()
                    {
                        slots.remove("count");
                        self.aggregate_slots(&mut slots, &scopes.after, &aggregates)?;
                        group.aggregates = aggregates;
                        continue;
                    }
                    slots.clear();
                    self.aggregate_slots(&mut slots, &scopes.after, &aggregates)?;
                    Stage::Group(Group {
                        keys: vec![],
                        aggregates,
                        fill: None,
                    })
                }
                T::Fill => {
                    let Some(Stage::Group(group)) = stages.last_mut() else {
                        return Err(QueryError::at(at, "fill follows a grouped relation"));
                    };
                    group.fill = Some(Fill {
                        from: self.ctx.now,
                        to: self.ctx.now,
                    });
                    slots.insert(
                        "coverage".into(),
                        Ok(OutputColumn::generated("coverage", FieldType::Text)),
                    );
                    continue;
                }
                T::Sort { keys } => Stage::Sort(self.sort(keys, &rows, at, true)?),
                T::Limit { count } => {
                    if *count == 0 {
                        return Err(QueryError::at(at, "limit takes a positive integer"));
                    }
                    Stage::Limit(*count)
                }
                T::First { count } => {
                    if matches!(stages.last(), Some(Stage::Group(group)) if group.aggregates.is_empty() && group.fill.is_none())
                    {
                        let Some(Stage::Group(group)) = stages.pop() else {
                            unreachable!()
                        };
                        let (_, input_slots) =
                            group_input.take().expect("a group records its input slots");
                        slots = input_slots;
                        Stage::GroupFirst {
                            keys: group.keys,
                            count: *count,
                        }
                    } else {
                        Stage::Limit(*count)
                    }
                }
                T::Fields { columns } => {
                    let values = columns
                        .iter()
                        .map(|column| self.column(column, &rows, at))
                        .collect::<Result<Vec<_>, _>>()?;
                    self.projection(&mut slots, &scopes.after, &values)?;
                    Stage::Fields(values)
                }
                T::Join { query, on } => {
                    let inner_path = stage_path.field("query");
                    let inner = self.query(query, &inner_path, None, true)?;
                    let on = match on {
                        syntax::JoinOn::Order {
                            relation,
                            within,
                            at: point,
                            scope,
                        } => {
                            self.order_on(*relation, within.as_ref(), *point, scope.as_deref(), at)?
                        }
                        syntax::JoinOn::Key { left, right } => JoinOn::Key {
                            left: self.resolve(left, &rows, at)?,
                            right: self.resolve(
                                right,
                                &Rows {
                                    scope: self.output_scope(&inner_path)?,
                                    slots: &inner.slots,
                                    kinds: &None,
                                },
                                at,
                            )?,
                        },
                    };
                    slots.extend(self.match_columns(&inner, matches!(on, JoinOn::Order { .. })));
                    let required = match &on {
                        JoinOn::Key { right, .. } => vec![right.name()],
                        _ => Vec::new(),
                    };
                    Stage::Join(Join {
                        on,
                        pick: vec![],
                        columns: inner.columns,
                        required,
                        inner: Box::new(inner.query),
                    })
                }
                _ => {
                    return Err(QueryError::not_built(
                        at,
                        "this stage has no Sinex execution adapter",
                    ));
                }
            };
            stages.push(stage);
        }
        for stage in &mut stages {
            if let Stage::Group(group) = stage
                && group.aggregates.is_empty()
            {
                group.aggregates.push(Aggregate {
                    function: AggFn::Count,
                    argument: None,
                    name: None,
                });
            }
        }
        let ranked = filter.as_ref().is_some_and(|expression| !expression.positive_words().is_empty())
            || stages.iter().any(|stage| matches!(stage, Stage::Where(expression) if !expression.positive_words().is_empty()));
        for attachment in &input.attach {
            use syntax::Window;
            let at = attachment.span.start;
            if !source.table().has_event_identity()
                || stages.iter().any(|stage| matches!(stage, Stage::Group(_)))
            {
                return Err(QueryError::at(at, "a child relation needs a parent event"));
            }
            let mut window = None;
            let mut transforms = Vec::new();
            for item in &attachment.windows {
                let next = match item {
                    Window::First(n) => ChildWindow::First(*n),
                    Window::Last(n) => ChildWindow::Last(*n),
                    Window::Where(condition) => {
                        transforms.push(syntax::Transform {
                            span: condition.span,
                            kind: T::Where {
                                condition: condition.clone(),
                            },
                        });
                        continue;
                    }
                };
                if window.replace(next).is_some() {
                    return Err(QueryError::at(at, "choose one child window"));
                }
            }
            transforms.push(syntax::Transform {
                span: attachment.span,
                kind: T::Fields {
                    columns: attachment
                        .fields
                        .iter()
                        .cloned()
                        .map(syntax::Column::field)
                        .collect(),
                },
            });
            let child = super::bind_syntax(
                &syntax::Query {
                    source: syntax::Source::Unit {
                        unit: attachment.unit.clone(),
                        implicit: false,
                        condition: None,
                    },
                    attach: vec![],
                    transforms,
                },
                self.ctx,
                None,
                self.validating,
            )?;
            if !child.source.table().has_event_identity() {
                return Err(QueryError::at(
                    at,
                    "the attached relation must name event readings",
                ));
            }
            stages.push(Stage::Attach {
                name: attachment.unit.clone(),
                child: Box::new(child),
                window,
            });
        }
        let mut query = Plan {
            source,
            filter,
            stages,
            ranked,
        };
        query.ranked |= query.similar_reference()?.is_some();
        super::fill::bind(&mut query, self.ctx)?;
        let (columns, slots) = if nested {
            self.output_columns(
                &Rows {
                    scope: self.output_scope(path)?,
                    slots: &slots,
                    kinds: &kinds,
                },
                0,
            )
        } else {
            (Vec::new(), Columns::new())
        };
        Ok(Planned {
            query,
            columns,
            slots,
        })
    }

    fn aggregate(
        &self,
        aggregate: &syntax::Aggregate,
        rows: &Rows<'_>,
        at: usize,
    ) -> Result<Aggregate, QueryError> {
        use syntax::AggregateFunction as A;
        let function = match aggregate.function {
            A::Count => AggFn::Count,
            A::Sum => AggFn::Sum,
            A::Avg => AggFn::Avg,
            A::Min => AggFn::Min,
            A::Max => AggFn::Max,
            A::CountDistinct => AggFn::CountDistinct,
            _ => return Err(QueryError::not_built(at, "aggregate is not built")),
        };
        let argument = aggregate
            .arguments
            .first()
            .map(|expression| self.operand(expression, rows, at))
            .transpose()?;
        if let Some(argument) = &argument {
            let ty = argument.field_type()?;
            if matches!(function, AggFn::Min | AggFn::Max)
                && matches!(
                    ty,
                    FieldType::Bool
                        | FieldType::Json
                        | FieldType::TextList
                        | FieldType::PathList
                        | FieldType::IdList
                        | FieldType::Id
                )
            {
                return Err(QueryError::new(
                    "min and max require an ordered scalar field",
                ));
            }
            if matches!(function, AggFn::Sum | AggFn::Avg)
                && !matches!(ty, FieldType::Integer | FieldType::Number)
                && !(self.ctx.catalog.is_some() && ty == FieldType::Json)
            {
                return Err(QueryError::new(format!(
                    "{} requires a numeric field declared by the event schema",
                    function.name()
                )));
            }
        }
        Ok(Aggregate {
            function,
            argument,
            name: Some(aggregate.column()),
        })
    }
}
