//! Follow reads advance only through materialized, bounded commit ranges.
use super::*;
use sinex_query::{Op, SortBy, SortKey};

/// The position a follow read of a query with these reads may advance to:
/// committed, and taken in by every read model the query uses.
pub async fn follow_position(conn: &mut PgConnection, reads: &ReadDependencies) -> Result<i64> {
    let committed = current_seq(conn).await?;
    Ok(committed.min(crate::read_models::caught_up_through(conn, reads).await?))
}

/// Each change boundary separates admissions from the rows moving out
/// of and into the live set. A scalar position covers the whole boundary.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct FollowRange {
    pub(super) after: i64,
    pub through: i64,
    pub(super) archived: Option<bool>,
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
    pub fn events(after: i64, through: i64) -> Self {
        Self {
            after,
            through,
            archived: None,
        }
    }

    pub fn movement(self, archived: bool) -> Self {
        Self {
            archived: Some(archived),
            ..self
        }
    }

    /// Apply the same caller-scoped plan just before removal or just after
    /// restoration. The hidden identity survives user-selected projections.
    pub(super) fn restrict(self, compiled: &mut Compiled) {
        let Some(archived) = self.archived else {
            return;
        };
        let mut rows = SqlFragment::text("SELECT q.* FROM (");
        rows.append(std::mem::take(&mut compiled.answer))
            .push(") q WHERE EXISTS (SELECT 1 FROM audit.archive_changes a WHERE a.event_id=q.\"_event_id\" AND a.commit_seq=")
            .param(self.through).push(" AND a.archived=").param(archived).push(")");
        let mut count = SqlFragment::text("SELECT count(*) FROM (");
        count.append(rows.clone()).push(") moved");
        compiled.count = count;
        compiled.answer = rows;
    }

    /// Apply the captured commit range to the plan bound at the page snapshot.
    pub(super) fn apply(self, query: &mut Plan) -> Result<()> {
        followable(query)?;
        if self.archived.is_some() {
            return Ok(());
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
        // Sort on the native position while it is still in scope. A projection
        // may omit it or reuse the name for a different column.
        query
            .stages
            .retain(|stage| !matches!(stage, Stage::Sort(_)));
        let index = query
            .stages
            .iter()
            .position(|stage| matches!(stage, Stage::Fields(_)))
            .unwrap_or(query.stages.len());
        query.stages.insert(
            index,
            Stage::Sort(vec![SortKey {
                key: SortBy::Operand(Operand::Field(field())),
                descending: false,
            }]),
        );
        Ok(())
    }
}

/// Stop on each lifecycle boundary so later moves cannot hide earlier
/// admissions. An erased reading cannot be re-evaluated against a predicate.
pub async fn follow_boundary(
    conn: &mut PgConnection,
    after: i64,
    through: i64,
) -> Result<Option<i64>> {
    let (movement, erased) = sqlx::query_as::<_,(Option<i64>,bool)>(
        "SELECT (SELECT min(commit_seq) FROM audit.archive_changes WHERE commit_seq > $1 AND commit_seq <= $2),
                EXISTS(SELECT 1 FROM core.event_tombstones WHERE
                    (original_commit_seq > $1 AND original_commit_seq <= $2 OR commit_seq > $1 AND commit_seq <= $2)
                    AND core.class_visible(class))")
        .bind(after).bind(through).fetch_one(conn).await?;
    if erased {
        return Err(Error::Invalid(
            "follow position gap: erased history cannot be matched".into(),
        ));
    }
    Ok(movement)
}

pub struct FollowPage {
    pub answer: QueryPage,
    pub positions: Vec<i64>,
}

pub async fn read_follow(
    conn: &mut PgConnection,
    text: &str,
    ctx: &Context,
    page: &Page,
    range: FollowRange,
) -> Result<FollowPage> {
    let selected = run_inner(
        conn,
        super::ReadInput::Text(text),
        Some(range),
        ctx,
        page,
        false,
        Some(range.through - i64::from(range.archived == Some(true))),
        None,
        None,
    )
    .await?;
    if let Some(archived) = range.archived {
        let mut answer = selected.answer;
        if archived {
            for (row, id) in answer.rows.iter_mut().zip(selected.event_ids) {
                *row = serde_json::json!({"id":id.ok_or_else(||Error::Invalid("missing archived reading identity".into()))?});
            }
        }
        return Ok(FollowPage {
            positions: vec![range.through; answer.rows.len()],
            answer,
        });
    }
    // Only the identities selected by the authorized query can contribute.
    // Join by ordinality so a missing reading cannot shift the following IDs.
    let positions = sqlx::query_scalar::<_, Option<i64>>(
        "SELECT e.commit_seq FROM unnest($1::uuid[]) WITH ORDINALITY wanted(id,ord)
         LEFT JOIN core.visible_events e ON e.id=wanted.id ORDER BY wanted.ord",
    )
    .bind(&selected.event_ids)
    .fetch_all(conn)
    .await?
    .into_iter()
    .collect::<Option<Vec<_>>>()
    .ok_or_else(|| Error::Invalid("follow position gap: selected reading unavailable".into()))?;
    if positions.len() != selected.answer.rows.len() {
        return Err(Error::Invalid(
            "follow position gap: incomplete page".into(),
        ));
    }
    Ok(FollowPage {
        answer: selected.answer,
        positions,
    })
}
