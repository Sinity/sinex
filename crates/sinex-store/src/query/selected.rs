//! Recall page identities are independent of displayed fields. Historical
//! previews additionally cite the full selection, including its anchor.
use super::*;
use sinex_model::EventId;

pub(super) struct SelectedPage {
    pub answer: QueryPage,
    pub event_ids: Vec<Option<uuid::Uuid>>,
    pub historical_parents: Option<Vec<EventId>>,
}

pub struct RecallRead {
    pub answer: QueryPage,
    pub event_ids: Vec<EventId>,
    pub historical_parents: Option<Vec<EventId>>,
    pub producer_versions: Json,
}

pub(super) async fn historical_parents(
    conn: &mut PgConnection,
    ctx: &Context,
    seq: i64,
    selection: &recall::Selection,
    rows: &Plan,
) -> Result<Vec<EventId>> {
    let selector = walk::recall_rows(rows);
    let compiled = compile::calendar::compile_native(conn, ctx, seq, &selector).await?;
    // Only membership matters. Keep any ordering that decides a limit inside
    // the relation and never transport projected payloads for a preview.
    let mut statement = SqlFragment::text(r#"SELECT DISTINCT unnest(q."_parents") FROM ("#);
    statement.append(compiled.answer).push(") q");
    let (sql, values) = statement.render();
    let mut ids: Vec<uuid::Uuid> = sql::bind_scalar(sqlx::query_scalar(&sql), values)
        .fetch_all(&mut *conn)
        .await?;
    ids.extend(selection.around_ids());
    ids.sort_unstable();
    ids.dedup();
    let visible: i64 = sqlx::query_scalar("SELECT count(*) FROM core.visible_events WHERE id = ANY($1) AND commit_seq <= $2 AND NOT audit.is_archived_at(id, $2)")
        .bind(&ids).bind(seq).fetch_one(&mut *conn).await?;
    if visible != ids.len() as i64 {
        return Err(Error::Invalid(
            "selected query provenance changed while being read".into(),
        ));
    }
    Ok(ids.into_iter().map(EventId).collect())
}

/// Resolve the page, historical provenance and producer versions in one snapshot.
pub async fn read_recall(
    conn: &mut PgConnection,
    text: &str,
    ctx: &Context,
    page: &Page,
) -> Result<RecallRead> {
    let mut tx = query_snapshot(conn).await?;
    let selected = run_in_snapshot(
        &mut tx,
        ReadInput::Text(text),
        None,
        ctx,
        page,
        true,
        None,
        None,
        None,
    )
    .await?;
    let event_ids: Vec<_> = selected
        .event_ids
        .into_iter()
        .flatten()
        .map(EventId)
        .collect();
    let parents = selected.historical_parents.as_deref().unwrap_or(&event_ids);
    let producer_versions = crate::derivations::producer_versions(&mut tx, parents).await?;
    tx.commit().await?;
    Ok(RecallRead {
        answer: selected.answer,
        event_ids,
        historical_parents: selected.historical_parents,
        producer_versions,
    })
}
