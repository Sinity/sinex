//! Map the shared checked tree to PostgreSQL operations and column layouts.
use super::*;
use crate::refinement::{Conditions, Kinds, Payloads, intersect, physical_kind};
use jiff::Timestamp;
use query_language::ast as syntax;
use query_language::catalog::FieldKind;
use query_language::scope::{FieldInfo, NodePath, Origin, PathElement, Scope, Typing};
use std::collections::{BTreeMap, BTreeSet};

mod calendar;
mod conditions;
mod interval;
mod operands;
mod order;
mod relation;
mod types;
pub(crate) use types::operand_type;

pub fn bind(text: &str, ctx: &Context) -> Result<Plan, QueryError> {
    let catalog = super::syntax::catalog(ctx);
    let input = super::syntax::parse_in(text, &catalog)?;
    bind_in(&input, &catalog, ctx, None, false)
}

pub(super) fn bind_syntax(
    input: &syntax::Query,
    ctx: &Context,
    source: Option<Source>,
    validating: bool,
) -> Result<Plan, QueryError> {
    bind_in(input, &super::syntax::catalog(ctx), ctx, source, validating)
}

fn bind_in(
    input: &syntax::Query,
    catalog: &query_language::catalog::Catalog,
    ctx: &Context,
    source: Option<Source>,
    validating: bool,
) -> Result<Plan, QueryError> {
    query_language::depth::deeper(|| {
        // The bound tree owns the common operand lineage until planning
        // finishes. Drop it on the same stack segment as the binding.
        let bound = query_language::bind::bind(input, catalog)?;
        plan(&bound, ctx, source, validating)
    })
}

fn plan(
    bound: &query_language::bind::BoundQuery,
    ctx: &Context,
    source: Option<Source>,
    validating: bool,
) -> Result<Plan, QueryError> {
    let planner = Planner {
        ctx,
        clock: ctx.clock()?,
        typing: bound.typing(),
        payloads: Payloads::new(ctx),
        validating,
    };
    let mut query = planner
        .query(bound.query(), &NodePath::default(), source, false)?
        .query;
    super::requirements::keep_required_columns(&mut query);
    Ok(query)
}

struct Planner<'a> {
    ctx: &'a Context,
    clock: query_language::time::Clock,
    typing: &'a Typing,
    payloads: Payloads<'a>,
    validating: bool,
}

/// Slots already materialized by a physical operator. A match's implicit payload
/// paths can be absent from the inner kind. Report that only if a caller uses one.
type Columns = BTreeMap<String, Result<OutputColumn, QueryError>>;

struct Planned {
    query: Plan,
    columns: Vec<Operand>,
    slots: Columns,
}

#[derive(Default)]
enum Matches {
    #[default]
    None,
    One(Columns),
    Several,
}
impl Matches {
    fn add(&mut self, next: Self) {
        match next {
            Self::None => {}
            other if matches!(self, Self::None) => *self = other,
            _ => *self = Self::Several,
        }
    }
    fn expose(self, slots: &mut Columns) {
        if let Self::One(columns) = self {
            slots.extend(columns);
        }
    }
}

struct Rows<'a> {
    scope: &'a Scope,
    slots: &'a Columns,
    kinds: &'a Kinds,
}
impl<'a> Rows<'a> {
    fn with_kinds(&self, kinds: &'a Kinds) -> Self {
        Self { kinds, ..*self }
    }
}
