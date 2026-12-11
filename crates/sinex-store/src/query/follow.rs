//! Follow reads advance only through materialized, bounded commit ranges.
use super::*;
use sinex_query::{Op, SortBy, SortKey};

/// Safe upper position for event subscriptions. Requiring the search read model
/// for every event query also covers text fields selected or used by joins.
pub async fn follow_position(conn: &mut PgConnection) -> Result<i64> {
    let committed = current_seq(conn).await?;
    let indexed =
        crate::commit_log::consumer_position(conn, crate::read_models::SEARCH_TEXT).await?;
    Ok(committed.min(indexed))
}

#[derive(Clone, Copy)]
pub(super) struct FollowRange {
    pub(super) after: i64,
    pub(super) through: i64,
}

impl FollowRange {
    /// Apply the captured commit range to the plan bound at the page snapshot.
    pub(super) fn apply(self, query: &mut Plan) -> Result<()> {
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
