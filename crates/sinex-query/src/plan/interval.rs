//! Resolve the Sinex span predicates against the shared clock.
use super::*;

impl Planner<'_> {
    pub(super) fn interval(
        &self,
        name: &str,
        arguments: &[syntax::ExtensionArgument],
        at: usize,
    ) -> Result<Expr, QueryError> {
        use syntax::ExtensionArgument as A;
        let (from, to) = if name == "holding" {
            let [A::Name(mode), A::Value(value)] = arguments else {
                return Err(QueryError::at(
                    at,
                    "holding takes at INSTANT or during PERIOD",
                ));
            };
            let resolved =
                query_language::time::resolve(self.scalar(value, at)?, &self.ctx.clock()?)
                    .map_err(QueryError::from)?
                    .value;
            match mode.as_str() {
                "at" => (resolved.start(), None),
                "during" => {
                    let range = resolved
                        .range()
                        .ok_or_else(|| QueryError::at(at, "holding during takes a period"))?;
                    (range.start, Some(range.end))
                }
                _ => {
                    return Err(QueryError::at(
                        at,
                        "holding takes at INSTANT or during PERIOD",
                    ));
                }
            }
        } else {
            let [A::Value(from), A::Optional(rest)] = arguments else {
                return Err(QueryError::at(at, "invalid interval arguments"));
            };
            let end = match rest.as_slice() {
                [] => None,
                [A::Keyword(_), A::Value(to)] => Some(self.instant(to, at)?),
                _ => return Err(QueryError::at(at, "invalid interval end")),
            };
            (self.instant(from, at)?, end)
        };
        if to.is_some_and(|to| to <= from) {
            return Err(QueryError::at(at, "interval end must follow its start"));
        }
        Ok(Expr::Overlaps { from, to })
    }
}
