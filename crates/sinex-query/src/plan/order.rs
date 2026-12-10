//! Resolve temporal join parameters to physical distances and points.
use super::*;
impl Planner<'_> {
    pub(super) fn order_on(
        &self,
        relation: syntax::OrderRelation,
        within: Option<&syntax::Distance>,
        point: syntax::TimePoint,
        scope: Option<&str>,
        at: usize,
    ) -> Result<JoinOn, QueryError> {
        if scope.is_some() {
            return Err(QueryError::not_built(
                at,
                "Sinex has no declared step-order scope",
            ));
        }
        let within_secs = within
            .map(|distance| match distance {
                syntax::Distance::Time { duration } => self.seconds(duration, at),
                syntax::Distance::Steps { .. } => Err(QueryError::not_built(
                    at,
                    "Sinex has no declared step-order scope",
                )),
            })
            .transpose()?;
        Ok(JoinOn::Order {
            relation: match relation {
                syntax::OrderRelation::Near => JoinKind::Near,
                syntax::OrderRelation::Before => JoinKind::Before,
                syntax::OrderRelation::After => JoinKind::After,
                syntax::OrderRelation::During => JoinKind::During,
                syntax::OrderRelation::Containing => JoinKind::Containing,
            },
            within_secs,
            at: match point {
                syntax::TimePoint::When => TimePoint::When,
                syntax::TimePoint::Start => TimePoint::Start,
                syntax::TimePoint::End => TimePoint::End,
                syntax::TimePoint::MatchWhen => TimePoint::MatchWhen,
                syntax::TimePoint::MatchStart => TimePoint::MatchStart,
                syntax::TimePoint::MatchEnd => TimePoint::MatchEnd,
            },
        })
    }
}
