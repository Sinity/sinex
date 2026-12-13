//! Follow reads advance only through materialized, bounded commit ranges.
use super::*;
use sinex_query::{Op, SortBy, SortKey};

/// The position a follow read of a query with these reads may advance to:
/// committed, and taken in by every read model the query uses.
pub async fn follow_position(conn: &mut PgConnection, reads: &ReadDependencies) -> Result<i64> {
    let committed = current_seq(conn).await?;
    Ok(committed.min(crate::read_models::caught_up_through(conn, reads).await?))
}

#[derive(Clone, Copy)]
pub(super) struct FollowRange {
    pub(super) after: i64,
    pub(super) through: i64,
}

/// A follow read returns each new matching event once, so it takes only a
/// query over events without grouping, a limit or an as-of read.
pub fn followable(query: &Plan) -> Result<()> {
    let follows_rows = matches!(
        query.source,
        Source::Table {
            table: Table::Events,
            ..
        }
    ) && !query.stages.iter().any(|stage| {
        matches!(
            stage,
            Stage::Group(_) | Stage::GroupFirst { .. } | Stage::Limit(_) | Stage::AsOf(_)
        )
    });
    if !follows_rows {
        return Err(Error::Invalid(
            "follow takes a query over events, without grouping, limit or as of".into(),
        ));
    }
    Ok(())
}

impl FollowRange {
    /// Apply the captured commit range to the plan bound at the page snapshot.
    pub(super) fn apply(self, query: &mut Plan) -> Result<()> {
        followable(query)?;
        let field = || {
            FieldRef::Field(
                Table::Events
                    .field("commit_seq")
                    .expect("events have commit_seq"),
            )
        };
        let range = [
            Expr::Compare {
                lhs: Operand::Field(field()),
                op: Op::Gt,
                rhs: sinex_query::Value::Integer(self.after),
            },
            Expr::Compare {
                lhs: Operand::Field(field()),
                op: Op::Le,
                rhs: sinex_query::Value::Integer(self.through),
            },
        ];
        query.filter = Some(Expr::And(
            query.filter.take().into_iter().chain(range).collect(),
        ));
        query.stages.push(Stage::Sort(vec![SortKey {
            key: SortBy::Operand(Operand::Field(field())),
            descending: false,
        }]));
        Ok(())
    }
}

pub async fn read_follow(
    conn: &mut PgConnection,
    text: &str,
    ctx: &Context,
    page: &Page,
    after: i64,
    through: i64,
) -> Result<QueryPage> {
    run_inner(
        conn,
        super::ReadInput::Text(text),
        Some(FollowRange { after, through }),
        ctx,
        page,
        false,
        None,
        None,
        None,
    )
    .await
    .map(|selected| selected.answer)
}
