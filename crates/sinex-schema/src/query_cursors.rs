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
/// Relations whose rows queries read outside the event cut. Event fields
/// read through a run (host, producer, producer version) are fixed when the
/// run and its manifest are inserted, so they need no epoch.
pub(crate) const RELATIONS: &[&str] = &[
    "core.runs",
    "raw.bindings",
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
/// A run's event count changes only with a commit position, which every
/// cursor already compares, so updates of that count alone leave the epoch.
/// Bindings and the source registry are rewritten in place by discovery and
/// startup; only rows that actually change advance the epoch.
pub(crate) fn trigger(table: &str) -> String {
    let (when, events, each) = match table {
        "core.runs" => (
            "BEFORE",
            "INSERT OR DELETE OR UPDATE OF id, manifest_id, name, host, started_at, ended_at",
            "STATEMENT",
        ),
        "raw.bindings" | "registry.sources" => ("AFTER", "INSERT OR UPDATE OR DELETE", "ROW"),
        _ => ("BEFORE", "INSERT OR UPDATE OR DELETE", "STATEMENT"),
    };
    format!(
        "CREATE TRIGGER query_metadata {when} {events} ON {table} FOR EACH {each} EXECUTE FUNCTION core.advance_query_metadata()"
    )
}

/// Replace the triggers whose form changed, and add the bindings'.
pub(crate) fn narrow_epoch() -> Vec<String> {
    let mut statements = vec![
        "DROP TRIGGER query_metadata ON core.runs".to_string(),
        "DROP TRIGGER query_metadata ON registry.sources".to_string(),
    ];
    statements.extend(["core.runs", "registry.sources", "raw.bindings"].map(trigger));
    statements
}
