//! Current source health and historical source evidence.

use sinex_model::{EventPayload, event_types::coverage::SourceCoverage};
use std::sync::LazyLock;

pub(super) static CURRENT: LazyLock<String> =
    LazyLock::new(|| CURRENT_SQL.replace("{coverage_kind}", SourceCoverage::EVENT_TYPE));

// Current health only seeks the newest boundary, missing reading and sighting
// per visible class. Policy and run metadata are available at the head.
const CURRENT_SQL: &str = r#"(
    SELECT s.*, clock.evaluated_at, coalesce(sc.events, 0) AS events,
      sc.first_event, sc.last_event, sc.last_seen,
      CASE
        WHEN s.exclusion IS NOT NULL THEN 'excluded'
        WHEN c.missing OR f.silent OR f.overdue THEN 'stalled'
        WHEN f.absent THEN 'unavailable'
        WHEN f.recent THEN 'capturing'
        ELSE 'quiet'
      END AS state,
      CASE
        WHEN s.exclusion IS NOT NULL THEN s.exclusion
        WHEN c.missing THEN c.last_error
        WHEN f.silent THEN 'no reading within ' || s.silent_after::text
        WHEN f.overdue THEN 'no coverage read within ' || s.every::text
        WHEN f.absent THEN 'not_present'
      END AS reason,
      c.last_error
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
      SELECT max(version) AS version FROM registry.event_types WHERE name = '{coverage_kind}'
    ) coverage_kind
    LEFT JOIN LATERAL (
      SELECT count(boundary.commit_seq) AS readings, count(failed.commit_seq) > 0 AS missing,
        (array_agg(boundary.ended_at ORDER BY boundary.commit_seq DESC NULLS LAST))[1] AS ended_at,
        max(sighting.seen_at) AS last_seen,
        (array_agg(failed.reason ORDER BY failed.commit_seq DESC NULLS LAST))[1] AS last_error
      FROM (VALUES ('open'), ('guarded'), ('sealed')) allowed(class)
      LEFT JOIN LATERAL (
        SELECT commit_seq, ended_at FROM core.visible_coverage_readings
        WHERE source = s.name AND kind_version = coverage_kind.version AND class = allowed.class AND live
        ORDER BY commit_seq DESC LIMIT 1
      ) boundary ON true
      LEFT JOIN LATERAL (
        SELECT commit_seq, reason FROM core.visible_coverage_readings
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
      SELECT
        s.expectation = 'continuous' AND sc.last_seen < clock.evaluated_at - s.silent_after AS silent,
        s.expectation = 'cadence' AND c.ended_at < clock.evaluated_at - s.every AS overdue,
        coalesce(sc.events, 0) = 0 AND coalesce(c.readings, 0) = 0 AS absent,
        greatest(sc.last_seen, c.last_seen) >= clock.evaluated_at - interval '1 hour' AS recent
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

pub(super) const GAPS: &str =
    "(SELECT source, id AS run, prior_end AS start, started_at AS \"end\",
    'between recorded live runs'::text AS reason FROM (
      SELECT source, id, started_at,
        max(ended_at) OVER (PARTITION BY source ORDER BY started_at, ended_at, id
          ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_end FROM (
        SELECT e.source, r.id, r.started_at, coalesce(r.ended_at, max(e.ts_orig)) AS ended_at
        FROM core.visible_events e JOIN core.runs r ON r.id=e.run_id
        JOIN registry.sources s ON s.name=e.source AND s.shapes=ARRAY['live-stream']
        WHERE e.commit_seq <= {seq}
        GROUP BY e.source, r.id, r.started_at, r.ended_at
      ) runs
    ) spans WHERE prior_end < started_at)";

pub(super) const DRIFT: &str = "jsonb_typeof({t}.payload->'unknown_fields')='array'
    AND {t}.payload->'unknown_fields' <> '[]'::jsonb";

/// A source's continuity rows (gaps and coverage), over source row `{t}`.
pub(super) fn continuity() -> String {
    "(CASE WHEN {t}.shapes=ARRAY['live-stream'] AND EXISTS (SELECT 1 FROM core.visible_events e JOIN core.runs r ON r.id=e.run_id WHERE e.source={t}.name AND e.commit_seq <= {seq}) THEN 'run_lifetimes' ELSE 'unknown' END)".into()
}

/// The gaps between a source's recorded live runs.
pub(super) fn gaps() -> String {
    format!(
        "(CASE WHEN {{t}}.evaluated_at IS NOT NULL THEN (SELECT count(*) FROM {GAPS} gaps WHERE gaps.source={{t}}.name) END)"
    )
}

/// The payload schema changes a source's parsers recorded.
pub(super) fn drift() -> String {
    format!("(SELECT jsonb_build_object('status',CASE WHEN count(*)=0 THEN 'unknown' ELSE 'changes_recorded' END,
            'reason','only payload field changes explicitly recorded by parsers are known', 'count',count(*))
            FROM core.visible_events e WHERE e.source={{t}}.name AND {}
            AND e.commit_seq <= {{seq}} AND NOT audit.is_archived_at(e.id, {{seq}}))", DRIFT.replace("{t}", "e"))
}

/// The records of a source that failed to parse.
pub(super) fn record_failures() -> String {
    "(CASE WHEN {t}.evaluated_at IS NOT NULL THEN (SELECT count(*)
            FROM raw.failures f JOIN raw.materials m ON m.id=f.material_id JOIN raw.inputs i ON i.id=m.input_id
            JOIN raw.bindings b ON b.binding=i.binding WHERE b.source={t}.name) END)".into()
}
