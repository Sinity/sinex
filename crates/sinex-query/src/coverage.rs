//! What a timed answer over events read, for its coverage facet: the span
//! every row's time lies in, and the kinds and sources its conditions limit
//! it to, read from the conditions on the rows before any grouping. A
//! condition this cannot read as a limit (a pattern, an OR) leaves the
//! answer unlimited there, which can only name more
//! sources in the facet, never fewer.
use super::*;
use jiff::Timestamp;
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq)]
pub struct CoverageScope {
    pub from: Timestamp,
    pub to: Timestamp,
    /// `None`: every kind.
    pub kinds: Option<BTreeSet<String>>,
    /// `None`: every source that read one of `kinds`.
    pub sources: Option<BTreeSet<String>>,
}

impl Plan {
    /// The scope of the coverage facet, when this is a query over live events
    /// whose time has a finite span.
    pub fn coverage_scope(&self) -> Option<CoverageScope> {
        let Source::Table {
            table: Table::Events,
            alias,
        } = &self.source
        else {
            return None;
        };
        // A grouped answer counts these rows, so its span is theirs.
        let when = FieldRef::Field(Table::Events.field("when")?);
        let (from, to) = super::fill::input_time_bounds(self, &when)?;
        let mut kinds: Option<BTreeSet<String>> =
            alias.map(|alias| alias.kinds.iter().map(|kind| (*kind).to_owned()).collect());
        let mut sources = None;
        let filters = self.filter.iter().chain(
            self.stages
                .iter()
                .take_while(|stage| !matches!(stage, Stage::Group(_) | Stage::GroupFirst { .. }))
                .filter_map(|stage| match stage {
                    Stage::Where(e) => Some(e),
                    _ => None,
                }),
        );
        for e in filters {
            limit(e, "event_type", &mut kinds);
            limit(e, "source", &mut sources);
        }
        Some(CoverageScope {
            from,
            to,
            kinds,
            sources,
        })
    }
}

/// Narrow `values` by every `field = text` or `field = [texts]` that holds
/// for all rows of `e`.
fn limit(e: &Expr, field: &str, values: &mut Option<BTreeSet<String>>) {
    query_language::depth::deeper(|| match e {
        Expr::And(items) => {
            for item in items {
                limit(item, field, values);
            }
        }
        Expr::Compare {
            lhs: Operand::Field(FieldRef::Field(f)),
            op: Op::Eq,
            rhs,
        } if f.name == field => {
            let named: Option<BTreeSet<String>> = match rhs {
                Value::Text(text) => Some(BTreeSet::from([text.clone()])),
                Value::List(items) => items
                    .iter()
                    .map(|item| match item {
                        Value::Text(text) => Some(text.clone()),
                        _ => None,
                    })
                    .collect(),
                _ => None,
            };
            if let Some(named) = named {
                *values = Some(match values.take() {
                    Some(old) => old.intersection(&named).cloned().collect(),
                    None => named,
                });
            }
        }
        _ => {}
    })
}

#[cfg(test)]
mod tests;
