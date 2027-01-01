//! Predecessor layouts for real PostgreSQL upgrade tests.
//! Start with a fresh template. Each older layout removes the newer
//! changes in reverse order so schema and daemon tests cannot drift.

use sqlx::{Executor, PgConnection};

pub(crate) async fn before_parent_blocks(conn: &mut PgConnection) {
    conn.execute(include_str!("../tests/fixtures/lineage-v68.sql"))
        .await
        .unwrap();
}

pub(crate) async fn event_layout_before_time_check(conn: &mut PgConnection) {
    before_parent_blocks(conn).await;
    conn.execute("ALTER TABLE core.events DROP CONSTRAINT compressible_event_time")
        .await
        .unwrap();
}

/// Layout at version 64, before the ledger identified its declarations.
pub async fn ledger_before_declaration_identity(conn: &mut PgConnection) {
    event_layout_before_time_check(conn).await;
    conn.execute(
        "DROP TABLE sinex_schema.applied;
         CREATE TABLE sinex_schema.applied (
           version integer PRIMARY KEY,
           applied_at timestamptz NOT NULL DEFAULT now()
         );
         INSERT INTO sinex_schema.applied (version) VALUES (64)",
    )
    .await
    .unwrap();
}

/// The fusion read model stored liveness from schema 54 through 63.
pub(crate) async fn restore_fusion_liveness_column(conn: &mut PgConnection) {
    conn.execute("ALTER TABLE core.fusion_readings ADD COLUMN live boolean NOT NULL")
        .await
        .unwrap();
}

pub(crate) async fn before_lifecycle_state(conn: &mut PgConnection) {
    event_layout_before_time_check(conn).await;
    restore_fusion_liveness_column(conn).await;
    conn.execute(include_str!("../tests/fixtures/lifecycle-v60.sql"))
        .await
        .unwrap();
    for view in crate::description::Description::current().views {
        conn.execute(
            view.statement
                .replacen("CREATE VIEW", "CREATE OR REPLACE VIEW", 1)
                .as_str(),
        )
        .await
        .unwrap();
    }
    conn.execute("DROP VIEW audit.archived_v61").await.unwrap();
    conn.execute(
        "DROP TABLE derivation.outputs;
         CREATE TABLE derivation.outputs (
           derivation text NOT NULL, key jsonb NOT NULL, event_id uuid NOT NULL,
           PRIMARY KEY (derivation, key, event_id)
         );
         CREATE INDEX outputs_event ON derivation.outputs (event_id)",
    )
    .await
    .unwrap();
    conn.execute(crate::output_ranges::TABLE).await.unwrap();
    for index in crate::output_ranges::INDEXES {
        conn.execute(*index).await.unwrap();
    }
}

/// The shape before every reader's position shared one table: the search
/// position and the derivation positions in tables of their own, a change
/// position beside each consumer's commit position, and a durable mark of the
/// operation holding a dirty key.
pub(crate) async fn positions_in_three_tables(conn: &mut PgConnection) {
    before_lifecycle_state(conn).await;
    conn.execute(include_str!(
        "../tests/fixtures/positions-in-three-tables.sql"
    ))
    .await
    .unwrap();
}

pub(crate) async fn search_before_pieces(conn: &mut PgConnection) {
    positions_in_three_tables(conn).await;
    conn.execute(include_str!("../tests/fixtures/search-before-pieces.sql"))
        .await
        .unwrap();
}

pub(crate) async fn before_status_readings(conn: &mut PgConnection) {
    search_before_pieces(conn).await;
    conn.execute(include_str!("../tests/fixtures/before_status_readings.sql"))
        .await
        .unwrap();
}

/// The schema before output ranges were kept.
pub(crate) async fn outputs_before_ranges(conn: &mut PgConnection) {
    before_status_readings(conn).await;
    conn.execute("DROP TABLE derivation.output_ranges")
        .await
        .unwrap();
}

/// The registry while a selection also named the build that made it.
pub(crate) async fn derivations_with_selected_build(conn: &mut PgConnection) {
    outputs_before_ranges(conn).await;
    conn.execute("ALTER TABLE registry.derivations ADD COLUMN build text NOT NULL DEFAULT ''")
        .await
        .unwrap();
}

/// The schema before live intervals were kept.
pub(crate) async fn events_before_live_intervals(conn: &mut PgConnection) {
    derivations_with_selected_build(conn).await;
    conn.execute(
        "DROP TABLE core.live_intervals;
         DROP FUNCTION core.interval_end(text, timestamptz, jsonb)",
    )
    .await
    .unwrap();
}

/// Layout before player reports were interval kinds: no index of intervals
/// by start and no report rows.
#[cfg(test)]
pub(crate) async fn before_player_report_intervals(conn: &mut PgConnection) {
    conn.execute(
        "DROP INDEX core.live_intervals_started;
         DELETE FROM core.live_intervals WHERE event_type = 'player.changed'",
    )
    .await
    .unwrap();
}

/// The version a named step upgrades from.
#[cfg(test)]
pub(crate) fn version_before(step: impl Fn(&crate::upgrades::Step) -> bool) -> i32 {
    crate::upgrades::LANDED_VERSION
        + i32::try_from(crate::upgrades::STEPS.iter().position(step).unwrap()).unwrap()
}

/// The waiting table before a key could name what wakes it, and no stored
/// inputs.
pub(crate) async fn waiting_before_wakers(conn: &mut PgConnection) {
    events_before_live_intervals(conn).await;
    conn.execute(
        "DROP TABLE derivation.inputs; DROP TABLE derivation.waiting;
         CREATE TABLE derivation.waiting (
           derivation text NOT NULL,
           key jsonb NOT NULL,
           since timestamptz NOT NULL DEFAULT now(),
           refresh_at timestamptz,
           PRIMARY KEY (derivation, key)
         )",
    )
    .await
    .unwrap();
}

/// Layout at version 47, with each event's confirmed stream copies.
pub async fn published_before_references(conn: &mut PgConnection) {
    waiting_before_wakers(conn).await;
    sqlx::query(
        "CREATE TABLE core.published (
  event_id uuid NOT NULL,
  stream_seq bigint NOT NULL,
  stream_instance text NOT NULL DEFAULT '',
  CONSTRAINT published_pairs_pkey PRIMARY KEY (event_id, stream_seq, stream_instance)
)",
    )
    .execute(conn)
    .await
    .unwrap();
}

/// Run upgrade 70 (`signal_checkpoints`) alone over the stored checkpoints,
/// so a daemon test can load and route what the upgrade wrote.
pub async fn upgrade_signal_checkpoints(conn: &mut PgConnection) {
    crate::signal_checkpoints::upgrade(conn).await.unwrap();
}

pub(crate) const V94: &str = "cea75a0f2c67779902b26dc5409d89139c908c96c5724431b22c8afca5aa49ba";

/// Only the v95 build and its exact v94 predecessor share this reversal.
/// Later registrations survive, including kinds absent from the bundled set.
pub async fn restore_v94(conn: &mut PgConnection) -> Result<(), crate::Error> {
    if crate::VERSION != 95
        || crate::schema_identity(94, sinex_model::KindDeclaration::document_hash) != V94
    {
        return Err(crate::Error::DeclarationMismatch);
    }
    before_kind_contracts(conn, V94).await
}

pub(crate) async fn before_kind_contracts(
    conn: &mut PgConnection,
    identity: &str,
) -> Result<(), crate::Error> {
    use sqlx::Connection;
    let mut tx = conn.begin().await?;
    if !sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_xact_lock($1)")
        .bind(crate::WRITER_LOCK)
        .fetch_one(&mut *tx)
        .await?
    {
        return Err(crate::Error::WriterRunning);
    }
    crate::require_current(&mut tx).await?;
    let installed = crate::kinds::all(&mut tx).await?;
    if !sinex_model::event_types::declarations()
        .iter()
        .all(|d| installed.get(&d.kind) == Some(d))
    {
        return Err(crate::Error::DeclarationMismatch);
    }
    crate::kinds::rewrite_hashes(
        &mut tx,
        sinex_model::KindDeclaration::document_hash,
        sinex_model::KindDeclaration::definition_hash,
    )
    .await?;
    tx.execute("DELETE FROM sinex_schema.applied WHERE version>94")
        .await?;
    let saved = sqlx::query("INSERT INTO sinex_schema.applied(version,declaration_hash) VALUES(94,$1)
        ON CONFLICT(version) DO UPDATE SET declaration_hash=EXCLUDED.declaration_hash
        WHERE applied.declaration_hash IS NULL OR applied.declaration_hash=EXCLUDED.declaration_hash")
        .bind(identity).execute(&mut *tx).await?.rows_affected();
    if saved != 1 {
        return Err(crate::Error::DeclarationMismatch);
    }
    tx.commit().await?;
    Ok(())
}

/// Construct the v93 fixture through both predecessor layouts. The
/// discovery reversal itself continues to require the exact v94 ledger.
pub async fn before_discovery(conn: &mut PgConnection) -> Result<(), crate::Error> {
    before_kind_contracts(conn, V94).await?;
    conn.execute(include_str!("../tests/fixtures/discovery-v93.sql"))
        .await?;
    Ok(())
}
