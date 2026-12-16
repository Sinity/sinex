use super::*;
use sqlx::Executor;

/// A database at the version before the coverage read model (the deployed
/// shape: no table, no view) upgrades to the schema a fresh database has, and
/// the reader sees the hours of every class, as it sees every reading's time.
#[devkit::test]
async fn coverage_hours_step_reaches_the_described_schema(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    let before = version_before(
        |step| matches!(step, upgrades::Step::Sql { name, .. } if *name == "coverage_hours"),
    );
    conn.execute(
        format!(
            "DROP VIEW core.visible_coverage_hours; DROP TABLE core.coverage_hours;
             UPDATE sinex_schema.applied SET version = {before}, declaration_hash = NULL"
        )
        .as_str(),
    )
    .await
    .unwrap();
    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: before,
            to: VERSION
        }
    );
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    require_current(&mut conn).await.unwrap();
    conn.execute(
        "INSERT INTO core.coverage_hours (source, hour, event_type, class, readings) VALUES
           ('fixture', '2026-01-01T10:00:00Z', 'fixture.event', 'open', 2),
           ('fixture', '2026-01-01T11:00:00Z', 'fixture.event', 'sealed', 1)",
    )
    .await
    .unwrap();
    let mut reader = conn.begin().await.unwrap();
    reader.execute("SET LOCAL ROLE sinex_reader").await.unwrap();
    let hours: Vec<i64> =
        sqlx::query_scalar("SELECT readings FROM core.visible_coverage_hours ORDER BY hour")
            .fetch_all(&mut *reader)
            .await
            .unwrap();
    assert_eq!(hours, [2, 1]);
}

/// The step after it adds the delivery index and gives the view its class
/// column, from the shape the coverage_hours step installed.
#[devkit::test]
async fn coverage_liveness_step_reaches_the_described_schema(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let fresh = catalog(&mut conn).await.unwrap();
    let before = version_before(
        |step| matches!(step, upgrades::Step::Sql { name, .. } if *name == "coverage_liveness"),
    );
    conn.execute(
        format!(
            "DROP INDEX core.ingress_frames_source_received;
             DROP VIEW core.visible_coverage_hours;
             CREATE VIEW core.visible_coverage_hours AS
               SELECT source, hour, event_type, readings FROM core.coverage_hours
               WHERE core.class_visible(class);
             UPDATE sinex_schema.applied SET version = {before}, declaration_hash = NULL"
        )
        .as_str(),
    )
    .await
    .unwrap();
    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: before,
            to: VERSION
        }
    );
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
}
