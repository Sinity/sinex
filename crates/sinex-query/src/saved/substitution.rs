//! Substitute scalar arguments in a saved definition before expansion.
use super::QueryError;
use crate::template::{Operation, Subject, Template};
use query_language::{ast::*, depth::deeper};
use std::collections::{BTreeMap, BTreeSet};

pub(super) fn replace(
    template: &mut Template,
    arguments: &BTreeMap<String, Value>,
    validating: bool,
) -> Result<BTreeSet<String>, QueryError> {
    let mut substitution = Substitution {
        arguments,
        used: BTreeSet::new(),
        validating,
    };
    if let Some(Operation::Recall { subject }) = &mut template.operation {
        match subject {
            Subject::Last { selector } => substitution.query(selector, false)?,
            Subject::Mark { number, radius } => {
                substitution.value(number, false)?;
                if let Some(value) = radius {
                    substitution.value(value, false)?;
                }
            }
            Subject::Time { value, radius } => {
                for value in value.iter_mut().chain(radius) {
                    substitution.value(value, false)?;
                }
            }
        }
    }
    substitution.query(&mut template.relation, false)?;
    Ok(substitution.used)
}

struct Substitution<'a> {
    arguments: &'a BTreeMap<String, Value>,
    used: BTreeSet<String>,
    validating: bool,
}

impl Substitution<'_> {
    fn value(&mut self, value: &mut Value, upper: bool) -> Result<(), QueryError> {
        deeper(|| match value {
            Value::Set { values } => {
                for value in values {
                    self.value(value, upper)?;
                }
                Ok(())
            }
            Value::Parameter { name } => {
                let replacement = self
                    .arguments
                    .get(name)
                    .ok_or_else(|| QueryError::new(format!("undeclared parameter {name}")))?;
                self.used.insert(name.clone());
                // Give paired time bounds nonempty sample ranges during validation.
                *value = if self.validating
                    && upper
                    && matches!(replacement, Value::Scalar { text, .. } if text == "2000-01-01T00:00:00Z")
                {
                    Value::scalar("2000-01-02T00:00:00Z")
                } else {
                    replacement.clone()
                };
                Ok(())
            }
            Value::Scalar { .. } | Value::Any | Value::Unknown | Value::Known => Ok(()),
        })
    }

    fn query(&mut self, query: &mut Query, upper: bool) -> Result<(), QueryError> {
        deeper(|| {
            let condition = match &mut query.source {
                Source::Unit { condition, .. } | Source::Result { condition, .. } => condition,
                Source::Saved {
                    arguments,
                    condition,
                    ..
                } => {
                    self.arguments(arguments, upper)?;
                    condition
                }
            };
            if let Some(condition) = condition {
                self.condition(condition, upper)?;
            }
            for attachment in &mut query.attach {
                for window in &mut attachment.windows {
                    if let Window::Where(condition) = window {
                        self.condition(condition, upper)?;
                    }
                }
            }
            for transform in &mut query.transforms {
                use TransformKind as T;
                match &mut transform.kind {
                    T::Where { condition }
                    | T::Scope {
                        condition: Some(condition),
                        ..
                    } => self.condition(condition, upper)?,
                    T::Combine { query, .. } | T::Diff { query } => self.query(query, upper)?,
                    T::Join { query, on } => {
                        self.query(query, upper)?;
                        if let JoinOn::Order { within, .. } = on {
                            self.distance(within.as_mut(), upper)?;
                        }
                    }
                    T::Sort { keys } => self.sort(keys, upper)?,
                    T::Group { keys } | T::Fields { columns: keys } => {
                        for key in keys {
                            self.expression(&mut key.expression, upper)?;
                        }
                    }
                    T::Aggregate { aggregates } => {
                        for aggregate in aggregates {
                            for argument in &mut aggregate.arguments {
                                self.expression(argument, upper)?;
                            }
                            if let AggregateFunction::Share(condition) = &mut aggregate.function {
                                self.condition(condition, upper)?;
                            }
                        }
                    }
                    T::AsOf { value, .. } => self.value(value, upper)?,
                    T::Extension { name, arguments } => self.extension(name, arguments, upper)?,
                    T::Scope {
                        condition: None, ..
                    }
                    | T::Limit { .. }
                    | T::Offset { .. }
                    | T::First { .. }
                    | T::Distinct
                    | T::Matches
                    | T::Fill => {}
                }
            }
            Ok(())
        })
    }

    fn condition(&mut self, condition: &mut Condition, upper: bool) -> Result<(), QueryError> {
        deeper(|| {
            use ConditionKind as C;
            match &mut condition.kind {
                C::And { conditions } | C::Or { conditions } => {
                    for condition in conditions {
                        self.condition(condition, upper)?;
                    }
                }
                C::Sequence { steps, gaps, .. } => {
                    for step in steps {
                        self.condition(step, upper)?;
                    }
                    for gap in gaps {
                        if let Gap::Within { distance } = gap {
                            self.distance(Some(distance), upper)?;
                        }
                    }
                }
                C::Not { condition }
                | C::Exists {
                    condition: Some(condition),
                    ..
                } => {
                    self.condition(condition, upper)?;
                }
                C::Count {
                    condition: Some(condition),
                    op,
                    ..
                } => {
                    self.condition(condition, upper || matches!(op, Op::Lt | Op::Le))?;
                }
                C::Match { value, .. }
                | C::Since { value, .. }
                | C::Until { value, .. }
                | C::Rank { value, .. } => self.value(value, upper)?,
                C::Compare { left, op, right } => {
                    let upper = upper || matches!(op, Op::Lt | Op::Le);
                    self.expression(left, upper)?;
                    self.expression(right, upper)?;
                }
                C::Between { left, from, to } => {
                    self.expression(left, upper)?;
                    self.value(from, upper)?;
                    self.value(to, true)?;
                }
                C::TimeRange { left, value } => {
                    self.expression(left, upper)?;
                    self.value(value, upper)?;
                }
                C::In { left, query } => {
                    self.expression(left, upper)?;
                    self.query(query, upper)?;
                }
                C::Order {
                    query,
                    within,
                    pick,
                    ..
                } => {
                    self.query(query, upper)?;
                    self.distance(within.as_mut(), upper)?;
                    if let MatchChoice::FirstBy { keys } = pick {
                        self.sort(keys, upper)?;
                    }
                }
                C::Saved { arguments, .. } => self.arguments(arguments, upper)?,
                C::Extension { name, arguments } => self.extension(name, arguments, upper)?,
                C::Text { .. }
                | C::Reference { .. }
                | C::Exists {
                    condition: None, ..
                }
                | C::Count {
                    condition: None, ..
                } => {}
            }
            Ok(())
        })
    }

    fn expression(&mut self, expression: &mut Expression, upper: bool) -> Result<(), QueryError> {
        deeper(|| {
            match expression {
                Expression::Value { value } => self.value(value, upper)?,
                Expression::Arithmetic { left, right, .. } => {
                    self.expression(left, upper)?;
                    self.expression(right, upper)?;
                }
                Expression::Function { arguments, .. } => {
                    for argument in arguments {
                        self.expression(argument, upper)?;
                    }
                }
                Expression::Field { .. } => {}
            }
            Ok(())
        })
    }

    fn arguments(&mut self, arguments: &mut [Argument], upper: bool) -> Result<(), QueryError> {
        for argument in arguments {
            self.value(&mut argument.value, upper)?;
        }
        Ok(())
    }

    fn distance(&mut self, distance: Option<&mut Distance>, upper: bool) -> Result<(), QueryError> {
        if let Some(Distance::Time { duration }) = distance {
            self.value(duration, upper)?;
        }
        Ok(())
    }

    fn sort(&mut self, keys: &mut [SortKey], upper: bool) -> Result<(), QueryError> {
        for key in keys {
            self.expression(&mut key.expression, upper)?;
        }
        Ok(())
    }

    fn extension(
        &mut self,
        name: &str,
        arguments: &mut [ExtensionArgument],
        upper: bool,
    ) -> Result<(), QueryError> {
        for (index, argument) in arguments.iter_mut().enumerate() {
            self.extension_argument(argument, upper || name == "overlaps" && index == 1)?;
        }
        Ok(())
    }

    fn extension_argument(
        &mut self,
        argument: &mut ExtensionArgument,
        upper: bool,
    ) -> Result<(), QueryError> {
        use ExtensionArgument as A;
        deeper(|| match argument {
            A::Value(value) => self.value(value, upper),
            A::Expression(expression) => self.expression(expression, upper),
            A::Condition(condition) => self.condition(condition, upper),
            A::Query(query) => self.query(query, upper),
            A::List(arguments) | A::Optional(arguments) => self.extension("", arguments, upper),
            A::Name(_) | A::Field(_) | A::Unit(_) | A::Keyword(_) => Ok(()),
        })
    }
}
