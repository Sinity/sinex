//! Inputs of a bound relation, including hidden values read by enclosing matches.
use super::*;
use std::collections::BTreeSet;

/// Mutable inputs in addition to the common event cut and visibility policy.
/// These are discovered after saved queries and field origins are resolved.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReadDependencies {
    pub metadata: bool,
    pub coverage_version: bool,
    pub binding_sources: bool,
    pub search_text: bool,
    pub embeddings: BTreeSet<uuid::Uuid>,
}

// Keep relation boundaries explicit. A join's left key belongs to this
// relation. Its right key and pick operands are required inner columns.
enum Input<'a> {
    Field(&'a FieldRef),
    Join(&'a Join),
    Child(&'a Plan),
    Words,
    Similar(uuid::Uuid),
}

fn operand(value: &Operand, visit: &mut impl FnMut(Input<'_>)) {
    value.visit_fields(&mut |field| visit(Input::Field(field)));
}

fn join_inputs(join: &Join, visit: &mut impl FnMut(Input<'_>)) {
    if let JoinOn::Key { left, .. } = &join.on {
        visit(Input::Field(left));
    }
    visit(Input::Join(join));
}

impl Expr {
    fn visit_inputs(&self, visit: &mut impl FnMut(Input<'_>)) {
        query_language::depth::deeper(|| match self {
            Expr::And(items) | Expr::Or(items) => items.iter().for_each(|e| e.visit_inputs(visit)),
            Expr::Not(e) => e.visit_inputs(visit),
            Expr::Order(join) => join_inputs(join, visit),
            Expr::Compare { lhs, rhs, .. } => {
                operand(lhs, visit);
                if let Value::Operand(rhs) = rhs {
                    operand(rhs, visit);
                }
            }
            Expr::Exists(value)
            | Expr::Within { lhs: value, .. }
            | Expr::Truth { operand: value, .. }
            | Expr::FieldWords { operand: value, .. } => operand(value, visit),
            Expr::Words(_) => visit(Input::Words),
            Expr::Similar { reference } => visit(Input::Similar(*reference)),
            Expr::Overlaps { .. } => {}
        })
    }
}

impl Stage {
    fn visit_inputs(&self, visit: &mut impl FnMut(Input<'_>)) {
        match self {
            Stage::Where(e) => e.visit_inputs(visit),
            Stage::Attach { child, .. } => visit(Input::Child(child)),
            Stage::Join(join) | Stage::Match(join) => join_inputs(join, visit),
            Stage::GroupFirst { keys, .. } | Stage::Fields(keys) => {
                for key in keys {
                    operand(key, visit);
                }
            }
            Stage::Sort(keys) => {
                for key in keys {
                    if let SortBy::Operand(value) = &key.key {
                        operand(value, visit);
                    }
                }
            }
            Stage::Group(group) => {
                for key in &group.keys {
                    operand(key, visit);
                }
                for agg in &group.aggregates {
                    if let Some(value) = &agg.argument {
                        operand(value, visit);
                    }
                }
            }
            Stage::AsOf(_) | Stage::Limit(_) => {}
        }
    }
}

impl Plan {
    fn visit_inputs(&self, visit: &mut impl FnMut(Input<'_>)) {
        if let Some(filter) = &self.filter {
            filter.visit_inputs(visit);
        }
        for stage in &self.stages {
            stage.visit_inputs(visit);
        }
    }

    /// Columns needed in this relation's SQL scope. Nested relations have their own scope.
    pub fn visit_fields(&self, visit: &mut impl FnMut(&FieldRef)) {
        self.visit_inputs(&mut |input| {
            if let Input::Field(field) = input {
                visit(field);
            }
        });
    }

    pub fn has_as_of(&self) -> bool {
        self.stages
            .iter()
            .any(|stage| matches!(stage, Stage::AsOf(_)))
    }

    /// Historical source observations, including an explicit cut at the head,
    /// read recorded evidence without current health or policy.
    pub fn read_dependencies(&self, at_head: bool) -> ReadDependencies {
        let mut reads = ReadDependencies::default();
        reads.relation(self, at_head, false);
        reads
    }

    /// The accepted identities supply membership and order. Mutable fields
    /// and aggregates are still evaluated when a page is read.
    pub fn retained_dependencies(&self, at_head: bool) -> ReadDependencies {
        let mut reads = ReadDependencies::default();
        reads.relation(self, at_head, true);
        reads
    }
}

impl ReadDependencies {
    fn relation(&mut self, plan: &Plan, at_head: bool, retained: bool) {
        let current = at_head && !plan.has_as_of();
        let table = plan.source.table();
        self.metadata |= match table {
            Table::Events | Table::Archive | Table::Drift | Table::Gaps => false,
            Table::Sources => current,
            Table::Runs | Table::Materials | Table::Failures => true,
            // The fields exposed on an individual operation are immutable.
            Table::Operations => {
                !retained || plan.stages.iter().any(|s| matches!(s, Stage::Group(_)))
            }
        };
        // Recall also renders the latest native row per source, independent
        // of the display projection. Ranked native rows include a snippet.
        let recall = matches!(
            plan.source,
            Source::Recall { .. } | Source::RecallLast { .. } | Source::RecallMark { .. }
        );
        if recall
            || !plan
                .stages
                .iter()
                .any(|s| matches!(s, Stage::Fields(_) | Stage::Group(_)))
        {
            self.search_text |= plan.ranked;
            for name in table.default_fields() {
                self.field(
                    table.field(name).expect("declared default field").id,
                    current,
                );
            }
        }
        plan.visit_inputs(&mut |input| self.input(input, current, plan.ranked));
        if let Source::RecallLast {
            filter: Some(filter),
        } = &plan.source
        {
            filter.visit_inputs(&mut |input| self.input(input, at_head, false));
        }
    }

    fn field(&mut self, id: FieldId, current: bool) {
        match id {
            FieldId::Event(EventField::Text) => self.search_text = true,
            FieldId::Failure(FailureField::Source) => self.binding_sources = true,
            FieldId::Source(SourceField::State | SourceField::Reason | SourceField::StateSince)
                if current =>
            {
                self.coverage_version = true;
                self.binding_sources = true
            }
            FieldId::Source(SourceField::LastError | SourceField::ExpiryMargin) if current => {
                self.coverage_version = true
            }
            FieldId::Source(
                SourceField::RecordFailures | SourceField::Failed24h | SourceField::WaitingBytes,
            ) if current => self.binding_sources = true,
            _ => {}
        }
    }

    fn input(&mut self, input: Input<'_>, current: bool, ranked: bool) {
        match input {
            Input::Child(child) => self.relation(child, current, false),
            Input::Words => self.search_text = true,
            Input::Similar(reference) => {
                self.embeddings.insert(reference);
            }
            Input::Field(FieldRef::Field(field)) => self.field(field.id, current),
            Input::Field(FieldRef::BuiltIn(BuiltInField::Snippet)) => self.search_text |= ranked,
            Input::Field(_) => {}
            Input::Join(join) => {
                query_language::depth::deeper(|| self.relation(&join.inner, current, false));
                let inner_current = current && !join.inner.has_as_of();
                for column in &join.columns {
                    if join.required.binary_search(&column.column()).is_ok() {
                        operand(column, &mut |input| {
                            self.input(input, inner_current, join.inner.ranked)
                        });
                    }
                }
            }
        }
    }
}

/// Resolve every authored operand before discarding unused projection values.
/// Keep the stage itself: it fixes the incoming order and consumes a pending limit.
pub(super) fn keep_required_columns(query: &mut Plan) {
    requirements(query, &[], true);
}

// A JSON text cast can deliberately refuse a non-string, even inside another
// expression. It is not interchangeable with a missing value.
fn can_refuse(value: &Operand) -> bool {
    query_language::depth::deeper(|| match value {
        Operand::Text(arg) => matches!(arg.field_type(), Ok(FieldType::Json)) || can_refuse(arg),
        Operand::Arithmetic { left, right, .. } | Operand::Glob { left, right } => {
            can_refuse(left) || can_refuse(right)
        }
        Operand::CaseEqual { left, right, value } => {
            can_refuse(left) || can_refuse(right) || can_refuse(value)
        }
        Operand::Named { operand, .. }
        | Operand::Length(operand)
        | Operand::Absolute(operand)
        | Operand::Literal {
            value: Value::Operand(operand),
            ..
        } => can_refuse(operand),
        Operand::Field(_) | Operand::TimeFn(..) | Operand::Literal { .. } => false,
    })
}

// A matched relation's projection is visible only when its enclosing
// relation still displays it. Its explicit consumers survive either way.
fn requirements(query: &mut Plan, extra: &[String], mut display: bool) {
    let mut names = extra.iter().cloned().collect::<BTreeSet<_>>();
    for stage in query.stages.iter_mut().rev() {
        match stage {
            Stage::Fields(columns) => {
                if !display {
                    columns.retain(|column| names.contains(&column.column()) || can_refuse(column));
                }
                display = false;
                names.clear();
            }
            Stage::Group(_) => {
                display = false;
                names.clear();
            }
            Stage::Where(value) => condition(value, &mut names, display),
            Stage::Join(join) => {
                assign(join, &mut names, true);
                inner(join, display);
            }
            Stage::Match(join) => {
                assign(join, &mut names, false);
                inner(join, display);
            }
            _ => {}
        }
        // All operands read the same input scope, before any output of this
        // stage shadows an earlier projection or match.
        stage.visit_inputs(&mut |input| {
            if let Input::Field(FieldRef::Output(column)) = input {
                names.insert(column.name().to_owned());
            }
        });
    }
    if let Some(value) = &mut query.filter {
        condition(value, &mut names, display);
    }
    if let Source::RecallLast {
        filter: Some(filter),
    } = &mut query.source
    {
        nested(filter, false);
    }
}

fn condition(value: &mut Expr, names: &mut BTreeSet<String>, display: bool) {
    let exposed = value.exposed_order_mut();
    let show_match = display && exposed.is_some();
    if let Some(join) = exposed {
        assign(join, names, false);
    }
    nested(value, show_match);
}

fn nested(value: &mut Expr, display: bool) {
    query_language::depth::deeper(|| match value {
        Expr::Order(join) => inner(join, display),
        Expr::And(items) => items.iter_mut().for_each(|item| nested(item, display)),
        Expr::Or(items) => items.iter_mut().for_each(|item| nested(item, false)),
        Expr::Not(value) => nested(value, false),
        _ => {}
    })
}

fn assign(join: &mut Join, names: &mut BTreeSet<String>, pair: bool) {
    if let JoinOn::Order { within_secs, .. } = &join.on
        && (pair || within_secs.is_some())
    {
        names.remove("match.distance");
    }
    for column in &join.columns {
        if names.is_empty() {
            break;
        }
        let name = column.column();
        if names.remove(&format!("match.{name}")) {
            join.required.push(name);
        }
    }
}

fn inner(join: &mut Join, display: bool) {
    for key in &join.pick {
        if let SortBy::Operand(value) = &key.key {
            value.visit_fields(&mut |field| {
                let name = field.name();
                if !matches!(
                    name.as_str(),
                    "match.id" | "match.distance" | "match.coarse"
                ) {
                    join.required.push(name);
                }
            });
        }
    }
    join.required.sort();
    join.required.dedup();
    query_language::depth::deeper(|| requirements(&mut join.inner, &join.required, display));
}
