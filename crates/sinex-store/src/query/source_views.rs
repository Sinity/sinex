//! Current source health and historical source evidence.

use sinex_model::{
    EventPayload, Timestamp,
    event_types::{capture::Gap, coverage::SourceCoverage},
};
use std::sync::LazyLock;

pub(super) static CURRENT: LazyLock<String> = LazyLock::new(|| {
    CURRENT_SQL.replace(
        "{coverage_version}",
        &format!(
            "(SELECT max(version) FROM registry.event_types WHERE name = '{}')",
            SourceCoverage::EVENT_TYPE
        ),
    )
});

/// Reuse the declarations of this read, including a continued read's pinned
/// versions. Standalone health reads resolve the version in their statement.
pub(super) fn current(ctx: &sinex_query::Context) -> std::borrow::Cow<'static, str> {
    match ctx.catalog.as_ref().and_then(|catalog| {
        catalog
            .declarations
            .iter()
            .filter(|(kind, _)| kind.name == SourceCoverage::EVENT_TYPE)
            .map(|(kind, _)| kind.version)
            .max()
    }) {
        Some(version) => CURRENT_SQL
            .replace("{coverage_version}", &version.to_string())
            .into(),
        None => std::borrow::Cow::Borrowed(&CURRENT),
    }
}

pub(super) async fn next_change(
    conn: &mut sqlx::PgConnection,
    at: jiff::Timestamp,
) -> crate::Result<Option<Timestamp>> {
    static NEXT_CHANGE: LazyLock<String> = LazyLock::new(|| {
        let health = CURRENT
            .replace("{now}", "$1::text")
            .replace("{t}", "health");
        format!("SELECT min(next_health_change) FROM {health}")
    });
    let next: Option<time::OffsetDateTime> = sqlx::query_scalar(&NEXT_CHANGE)
        .bind(at.to_string())
        .fetch_one(conn)
        .await?;
    Ok(next.map(Timestamp))
}

/// A current rule and its authority. A deadline alone can change the
/// result. Absence of a reading cannot authorize a derived delivery.
#[derive(sqlx::FromRow)]
pub struct SourceWatch {
    pub name: String,
    pub event: uuid::Uuid,
    pub stalled: Option<time::OffsetDateTime>,
    pub reason: Option<String>,
    pub next_change: Option<time::OffsetDateTime>,
    pub expiring: Option<time::OffsetDateTime>,
    pub urgent: Option<time::OffsetDateTime>,
}

/// Cite the failed read, the successful poll or the last stream event. The
/// source counter carries the millisecond of the UUIDv7, so the seek covers
/// only that millisecond even when the source has been quiet for months.
pub async fn source_watches(
    conn: &mut sqlx::PgConnection,
    at: Timestamp,
) -> crate::Result<Vec<SourceWatch>> {
    static WATCHES: LazyLock<String> = LazyLock::new(|| {
        let health = CURRENT.replace("{now}", "$1").replace("{t}", "s");
        format!(
            r#"SELECT s.name, evidence.id AS event, s.reason,
          CASE WHEN s.state = 'stalled' THEN s.state_since END AS stalled,
          s.next_health_change AS next_change,
          s.expires_at - 2 * coalesce(s.every, s.silent_after) AS expiring,
          s.expires_at - coalesce(s.every, s.silent_after) AS urgent
        FROM {health}
        CROSS JOIN LATERAL (
          SELECT lpad(to_hex(floor(extract(epoch FROM s.last_seen) * 1000)::bigint), 12, '0') AS prefix
        ) ms
        CROSS JOIN LATERAL (
          SELECT s.coverage_id AS id WHERE s.coverage_id IS NOT NULL
          UNION ALL
          (SELECT e.id FROM core.visible_events e
           WHERE s.coverage_id IS NULL AND e.source = s.name AND core.class_visible(e.class)
             AND e.id BETWEEN (ms.prefix || '70008000000000000000')::uuid
                          AND (ms.prefix || '7fffbfffffffffffffff')::uuid
             AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)
           ORDER BY e.id DESC LIMIT 1)
        ) evidence
        WHERE s.exclusion IS NULL AND (s.expectation IN ('continuous','cadence') OR s.coverage_id IS NOT NULL)
        ORDER BY s.name"#
        )
    });
    Ok(sqlx::query_as(&WATCHES).bind(at.0).fetch_all(conn).await?)
}

// Current health only seeks the newest boundary, missing reading and sighting
// per visible class. A source with nothing taken in but a found history that
// waits for acceptance is waiting, with the bytes that history holds. Policy and run metadata are available at the head.
// A boundary is inclusive. The change takes effect one PostgreSQL tick later.
const CURRENT_SQL: &str = r#"(
    SELECT s.*, clock.evaluated_at, coalesce(sc.events, 0) AS events,
      sc.first_event, sc.last_event, sc.last_seen,
      CASE
        WHEN s.exclusion IS NOT NULL THEN 'excluded'
        WHEN c.missing OR f.silent OR f.overdue THEN 'stalled'
        WHEN f.absent AND w.waiting THEN 'waiting'
        WHEN f.absent THEN 'unavailable'
        WHEN f.recent THEN 'capturing'
        ELSE 'quiet'
      END AS state,
      CASE
        WHEN s.exclusion IS NOT NULL THEN NULL
        WHEN c.missing THEN c.failed_at
        WHEN f.silent OR f.overdue THEN least(b.silence, b.cadence) + interval '1 microsecond'
        WHEN NOT f.absent AND f.recent IS FALSE THEN b.quiet + interval '1 microsecond'
      END AS state_since,
      contact.at + s.expires_after AS expires_at,
      CASE WHEN c.missing THEN c.failed_id
           WHEN s.expectation <> 'continuous' OR (contact.at = c.ended_at AND contact.at > sc.last_seen) OR sc.last_seen IS NULL
           THEN c.boundary_id END AS coverage_id,
      CASE
        WHEN s.exclusion IS NOT NULL THEN s.exclusion
        WHEN c.missing THEN c.last_error
        WHEN f.silent OR f.overdue THEN
          CASE WHEN f.silent THEN 'no reading within ' || s.silent_after::text
               ELSE 'no coverage read within ' || s.every::text END
          || CASE WHEN w.held THEN '. At least one input cannot follow new records until its history is accepted'
                  ELSE '' END
        WHEN f.absent AND w.waiting THEN 'existing history waits for acceptance'
        WHEN f.absent THEN 'not_present'
      END AS reason,
      c.last_error, w.waiting_bytes,
      CASE
        WHEN s.exclusion IS NULL AND NOT c.missing
          AND f.silent IS NOT TRUE AND f.overdue IS NOT TRUE THEN
          least(b.silence, b.cadence, CASE WHEN NOT f.absent AND f.recent THEN b.quiet END)
            + interval '1 microsecond'
      END AS next_health_change
    FROM (
      SELECT r.name, r.shapes, r.version, r.event_types, r.purpose, r.expectation,
        r.silent_after, r.every, r.expires_after, r.exclusion FROM registry.sources r
      UNION ALL
      SELECT sc.source, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
      FROM core.source_counts sc
      WHERE NOT EXISTS (SELECT 1 FROM registry.sources r WHERE r.name = sc.source)
    ) s
    LEFT JOIN core.source_counts sc ON sc.source = s.name
    CROSS JOIN (SELECT {now}::timestamptz AS evaluated_at) clock
    CROSS JOIN (
      SELECT {coverage_version} AS version
    ) coverage_kind
    LEFT JOIN LATERAL (
      SELECT count(boundary.commit_seq) AS readings, count(failed.commit_seq) > 0 AS missing,
        (array_agg(boundary.ended_at ORDER BY boundary.commit_seq DESC NULLS LAST))[1] AS ended_at,
        max(sighting.seen_at) AS last_seen,
        (array_agg(boundary.event_id ORDER BY boundary.commit_seq DESC NULLS LAST))[1] AS boundary_id,
        (array_agg(failed.event_id ORDER BY failed.commit_seq DESC NULLS LAST))[1] AS failed_id,
        (array_agg(failed.ended_at ORDER BY failed.commit_seq DESC NULLS LAST))[1] AS failed_at,
        (array_agg(failed.reason ORDER BY failed.commit_seq DESC NULLS LAST))[1] AS last_error
      FROM (VALUES ('open'), ('guarded'), ('sealed')) allowed(class)
      LEFT JOIN LATERAL (
        SELECT commit_seq, event_id, ended_at FROM core.visible_coverage_readings
        WHERE source = s.name AND kind_version = coverage_kind.version AND class = allowed.class AND live
          AND (seen_at IS NOT NULL OR missing)
        ORDER BY commit_seq DESC LIMIT 1
      ) boundary ON true
      LEFT JOIN LATERAL (
        SELECT commit_seq, event_id, ended_at, reason FROM core.visible_coverage_readings
        WHERE source = s.name AND kind_version = coverage_kind.version AND class = allowed.class AND live AND missing
          AND boundary.commit_seq IS NOT NULL
        ORDER BY commit_seq DESC LIMIT 1
      ) failed ON true
      LEFT JOIN LATERAL (
        SELECT seen_at FROM core.visible_coverage_readings
        WHERE source = s.name AND kind_version = coverage_kind.version AND class = allowed.class AND live
          AND boundary.commit_seq IS NOT NULL
        ORDER BY seen_at DESC NULLS LAST LIMIT 1
      ) sighting ON true
      WHERE core.class_visible(allowed.class)
    ) c ON true
    CROSS JOIN LATERAL (
      SELECT count(*) > 0 AS waiting, sum(wh.existing_bytes)::bigint AS waiting_bytes,
        bool_or(wh.follow_from IS NULL) AS held
      FROM raw.waiting_histories wh JOIN raw.bindings wb ON wb.binding = wh.binding
      WHERE wb.source = s.name
    ) w
    LEFT JOIN LATERAL (
      SELECT received_at FROM core.ingress_frames
      WHERE s.expectation = 'continuous' AND source_name = s.name AND refusal IS NULL
      ORDER BY received_at DESC LIMIT 1
    ) frame ON true
    CROSS JOIN LATERAL (
      SELECT greatest(sc.last_seen, frame.received_at, CASE WHEN NOT c.missing
        AND (s.expectation = 'cadence' OR NOT (s.shapes && ARRAY['live-stream','media']))
        THEN c.ended_at END) AS at
    ) contact
    CROSS JOIN LATERAL (
      SELECT
        CASE WHEN s.expectation = 'continuous' THEN contact.at + s.silent_after END AS silence,
        CASE WHEN s.expectation = 'cadence' THEN c.ended_at + s.every END AS cadence,
        greatest(sc.last_seen, frame.received_at, c.last_seen) + interval '1 hour' AS quiet
    ) b
    CROSS JOIN LATERAL (
      SELECT
        b.silence < clock.evaluated_at AS silent,
        b.cadence < clock.evaluated_at AS overdue,
        coalesce(sc.events, 0) = 0 AND frame.received_at IS NULL AND coalesce(c.readings, 0) = 0 AS absent,
        clock.evaluated_at <= b.quiet AS recent
    ) f
) {t}"#;

// An older position has admitted readings and observations, but no versioned
// source policy, run lifetimes or failure ledger. Count the retained readings
// live at the cut and keep the times and errors of evidence visible now.
pub(super) const HISTORICAL: &str = r#"(
    SELECT source AS name,
      NULL::text[] AS shapes, NULL::integer AS version, NULL::text[] AS event_types,
      NULL::text AS purpose, NULL::text AS expectation, NULL::interval AS silent_after,
      NULL::interval AS every, NULL::interval AS expires_after, NULL::text AS exclusion,
      NULL::text AS state, NULL::text AS reason,
      NULL::timestamptz AS state_since, NULL::timestamptz AS expires_at,
      NULL::bigint AS waiting_bytes,
      (array_agg(reason ORDER BY commit_seq DESC, id DESC) FILTER (WHERE missing))[1] AS last_error,
      NULL::timestamptz AS evaluated_at,
      count(*) FILTER (WHERE event_live) AS events,
      min(event_at) AS first_event, max(event_at) AS last_event, max(seen_at) AS last_seen
    FROM (
      SELECT e.source, e.commit_seq, e.id, NULL::text AS reason, false AS missing,
        NOT audit.is_archived_at(e.id, {seq}) AS event_live,
        e.ts_orig AS event_at, e.ts_coided AS seen_at
      FROM core.visible_events e
      WHERE e.commit_seq <= {seq} AND core.class_visible(e.class)
      UNION ALL
      SELECT source, commit_seq, event_id, reason, missing, false, NULL, NULL
      FROM core.visible_coverage_readings
      WHERE commit_seq <= {seq} AND NOT audit.is_archived_at(event_id, {seq})
    ) evidence
    GROUP BY source
) {t}"#;

pub(super) static RECORDED_GAP: LazyLock<String> = LazyLock::new(|| {
    format!(
        "{{t}}.event_type = '{}' AND core.class_visible({{t}}.class)",
        Gap::EVENT_TYPE
    )
});

pub(super) const DRIFT: &str = "jsonb_typeof({t}.payload->'unknown_fields')='array'
    AND {t}.payload->'unknown_fields' <> '[]'::jsonb";

/// The source's disclosed gap records at the query cut. A zero count makes
/// no claim about continuous capture.
pub(super) fn gaps() -> String {
    format!(
        "(SELECT count(*) FROM core.visible_events e WHERE e.source={{t}}.name AND {}
          AND e.commit_seq <= {{seq}} AND NOT audit.is_archived_at(e.id, {{seq}}))",
        RECORDED_GAP.replace("{t}", "e")
    )
}

/// The payload schema changes a source's parsers recorded.
pub(super) fn drift() -> String {
    format!("(SELECT jsonb_build_object('status',CASE WHEN count(*)=0 THEN 'unknown' ELSE 'changes_recorded' END,
            'reason','only payload field changes explicitly recorded by parsers are known', 'count',count(*))
            FROM core.visible_events e WHERE e.source={{t}}.name AND {}
            AND e.commit_seq <= {{seq}} AND NOT audit.is_archived_at(e.id, {{seq}}))", DRIFT.replace("{t}", "e"))
}

/// A failure `{f}` belongs to source `{t}.name`: through its binding when the
/// daemon read it, or through the ingress frame that sent its material when
/// an outside producer did.
pub(super) const FAILURE_OF_SOURCE: &str = "(EXISTS (SELECT 1 FROM raw.materials fm
      JOIN raw.inputs fi ON fi.id = fm.input_id JOIN raw.bindings fb ON fb.binding = fi.binding
      WHERE fm.id = {f}.material_id AND fb.source = {t}.name)
    OR EXISTS (SELECT 1 FROM core.ingress_frames ff
      WHERE ff.material_id = {f}.material_id AND ff.source_name = {t}.name))";

/// The records of a source that failed to parse.
pub(super) fn record_failures() -> String {
    format!(
        "(CASE WHEN {{t}}.evaluated_at IS NOT NULL THEN (SELECT count(*) FROM raw.failures f
            WHERE {}) END)",
        FAILURE_OF_SOURCE.replace("{f}", "f")
    )
}
