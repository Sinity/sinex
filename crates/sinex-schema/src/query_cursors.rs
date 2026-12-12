//! Availability of mutable query relations, changed atomically with their rows.
pub(crate) const KEY_INIT: &str = "INSERT INTO core.query_cursor_key (id, secret) VALUES (true, decode(replace(gen_random_uuid()::text || gen_random_uuid()::text, '-', ''), 'hex'))";

/// A logical restore can diverge from the original database at the same
/// event position. Never authenticate continuations from that history.
pub async fn renew_query_cursor_key(
    connection: &mut sqlx::PgConnection,
) -> Result<(), sqlx::Error> {
    let statement = format!("{KEY_INIT} ON CONFLICT (id) DO UPDATE SET secret = excluded.secret");
    sqlx::query(&statement).execute(connection).await?;
    Ok(())
}

pub(crate) const INIT: &str = "INSERT INTO core.counters (name,value) VALUES ('query_metadata',0)";
pub(crate) const RELATIONS: &[&str] = &[
    "core.runs",
    "core.manifests",
    "registry.sources",
    "raw.materials",
    "raw.material_changes",
    "raw.inputs",
    "raw.revisions",
    "raw.failures",
    "core.operations",
    "core.source_counts",
];
pub(crate) fn triggers() -> Vec<String> {
    let mut statements = vec![
        "CREATE FUNCTION core.advance_query_metadata() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
      PERFORM value FROM core.counters WHERE name='commit_seq' FOR UPDATE;
      UPDATE core.counters SET value=value+1 WHERE name='query_metadata';
      RETURN NULL;
    END $$"
            .into(),
    ];
    statements.extend(RELATIONS.iter().map(|table| trigger(table)));
    statements
}
/// The trigger that marks `table`'s rows changed for query cursors.
pub(crate) fn trigger(table: &str) -> String {
    format!(
        "CREATE TRIGGER query_metadata BEFORE INSERT OR UPDATE OR DELETE ON {table} FOR EACH STATEMENT EXECUTE FUNCTION core.advance_query_metadata()"
    )
}
