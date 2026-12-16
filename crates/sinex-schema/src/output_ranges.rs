//! The time each live output of a keyed derivation covers. An input can
//! change a key whose stored output covers part of the input's range; the
//! range an output covers is recorded only in its payload, and no index
//! reaches a payload value. Admission therefore keeps the range here for
//! every live output of the types a derivation declares, under indexes that
//! answer "which outputs of this derivation overlap this range" and "which
//! keys have an output with no end" at the cost of what they return.

/// Key membership with output coverage, before keys recorded their reads;
/// for historical upgrades. A covered output with no end is open.
#[cfg(test)]
pub(crate) const OUTPUTS: &str = "CREATE TABLE derivation.outputs (
  derivation text NOT NULL,
  key jsonb NOT NULL,
  event_id uuid NOT NULL,
  coverage_type text,
  coverage_start timestamptz,
  coverage_end timestamptz,
  selected boolean,
  PRIMARY KEY (derivation, key, event_id),
  CONSTRAINT outputs_coverage_check CHECK (
    (coverage_type IS NOT NULL AND coverage_start IS NOT NULL)
    OR (coverage_type IS NULL AND coverage_start IS NULL AND coverage_end IS NULL))
)";

pub(crate) fn select_output_memberships() -> Vec<String> {
    // No selection history was recorded before this change. A retained
    // link without that evidence contributes only while its reading is live.
    vec!["ALTER TABLE derivation.outputs ADD COLUMN selected boolean".into()]
}

pub(crate) const COVERAGE_INDEXES: &[&str] = &[
    "CREATE INDEX outputs_coverage_ended ON derivation.outputs USING gist (derivation, coverage_type, tstzrange(least(coverage_start, coverage_end), greatest(coverage_start, coverage_end), '[]')) WHERE coverage_end IS NOT NULL",
    "CREATE INDEX outputs_coverage_open ON derivation.outputs (derivation, coverage_type, key, coverage_start) WHERE coverage_start IS NOT NULL AND coverage_end IS NULL",
];

pub(crate) fn fold_into_outputs() -> Vec<String> {
    [
        "ALTER TABLE derivation.outputs ADD COLUMN coverage_type text,
           ADD COLUMN coverage_start timestamptz, ADD COLUMN coverage_end timestamptz",
        "ALTER TABLE derivation.outputs ADD CONSTRAINT outputs_coverage_check CHECK (
           (coverage_type IS NOT NULL AND coverage_start IS NOT NULL)
           OR (coverage_type IS NULL AND coverage_start IS NULL AND coverage_end IS NULL))",
        "DO $$ BEGIN
           IF EXISTS (SELECT 1 FROM derivation.output_ranges r
                      WHERE NOT EXISTS (SELECT 1 FROM derivation.outputs o
                        WHERE (o.derivation, o.key, o.event_id) = (r.derivation, r.key, r.event_id))) THEN
             RAISE EXCEPTION 'schema 62: output range has no owning key membership';
           END IF;
         END $$",
        "UPDATE derivation.outputs o SET coverage_type = r.event_type,
           coverage_start = r.started_at, coverage_end = r.ended_at
         FROM derivation.output_ranges r
         WHERE (o.derivation, o.key, o.event_id) = (r.derivation, r.key, r.event_id)",
        "DROP TABLE derivation.output_ranges",
    ]
    .into_iter()
    .chain(COVERAGE_INDEXES.iter().copied())
    .map(String::from)
    .collect()
}

/// The version 53–61 projection. These definitions are for historical
/// upgrades, where range data is filled before it moves onto key membership.
/// One row per key and live output. `ended_at` is null for an output with
/// no recorded end and no fence, and for one its payload declares open. An
/// archived output has no row.
pub(crate) const TABLE: &str = "CREATE TABLE derivation.output_ranges (
  derivation text NOT NULL,
  key jsonb NOT NULL,
  event_id uuid NOT NULL,
  event_type text NOT NULL,
  started_at timestamptz NOT NULL,
  ended_at timestamptz,
  PRIMARY KEY (derivation, key, event_id)
)";

/// Ended outputs by the range they cover, open ones by key and start, and
/// every row by its event for the archive. The range is built from the
/// lesser and greater bound, so an output recorded as ending before it
/// starts never fails the index; the lookup compares the stored bounds.
pub(crate) const INDEXES: &[&str] = &[
    "CREATE INDEX output_ranges_ended ON derivation.output_ranges USING gist (derivation, event_type, tstzrange(least(started_at, ended_at), greatest(started_at, ended_at), '[]')) WHERE ended_at IS NOT NULL",
    "CREATE INDEX output_ranges_open ON derivation.output_ranges (derivation, event_type, key, started_at) WHERE ended_at IS NULL",
    "CREATE INDEX output_ranges_event ON derivation.output_ranges (event_id)",
];

type UpgradeRange = (
    &'static str,
    &'static str,
    &'static str,
    &'static str,
    Option<&'static str>,
    Option<&'static str>,
);

/// The output ranges declared when this step landed, as `(derivation,
/// output type, start field, end field, open field, fence field)`. Admission
/// writes a row when an output is admitted, so a range declared later for
/// stored outputs is filled by its own step, or by the switch that
/// recomputes its derivation's history.
const RANGES_AT_UPGRADE: &[UpgradeRange] = &[
    (
        "activity.days",
        "activity.day",
        "started_at",
        "ended_at",
        Some("provisional"),
        None,
    ),
    (
        "activity.sessions",
        "activity.session",
        "started_at",
        "ended_at",
        None,
        None,
    ),
    (
        "analysis.products",
        "analysis.panel",
        "started_at",
        "ended_at",
        None,
        None,
    ),
    (
        "state.intervals",
        "state.interval",
        "started_at",
        "ended_at",
        None,
        Some("fenced_at"),
    ),
    (
        "work.episodes",
        "work.episode",
        "started_at",
        "last_activity",
        None,
        None,
    ),
];

/// Create the table and fill it from the live outputs of the declared
/// derivations. Only those derivations' events of those types are read, by
/// their segments in compressed chunks; no event row is written. The indexes
/// are built after the fill.
pub(crate) fn upgrade() -> Vec<String> {
    let quoted = |text: &str| format!("'{text}'");
    let optional = |text: Option<&str>| text.map_or("NULL".into(), quoted);
    let rows: Vec<String> = RANGES_AT_UPGRADE
        .iter()
        .map(|(derivation, output_type, start, end, open, fence)| {
            format!(
                "({}, {}, {}, {}, {}, {})",
                quoted(derivation),
                quoted(output_type),
                quoted(start),
                quoted(end),
                optional(*open),
                optional(*fence)
            )
        })
        .collect();
    let derivations: Vec<String> = RANGES_AT_UPGRADE
        .iter()
        .map(|range| quoted(range.0))
        .collect();
    let output_types: Vec<String> = RANGES_AT_UPGRADE
        .iter()
        .map(|range| quoted(range.1))
        .collect();
    // The inner query ends at OFFSET 0 so that the memberships and liveness
    // are joined to the five computed columns, not to whole event rows.
    let fill = format!(
        "INSERT INTO derivation.output_ranges (derivation, key, event_id, event_type, started_at, ended_at)
         SELECT o.derivation, o.key, s.id, s.event_type, s.started_at, s.ended_at
         FROM (
           SELECT e.id, e.source, e.event_type,
                  core.payload_time(e.payload->>d.start_field) AS started_at,
                  CASE WHEN e.payload->d.open_field = 'true'::jsonb THEN NULL
                       ELSE coalesce(core.payload_time(e.payload->>d.end_field),
                                     core.payload_time(e.payload->>d.fence_field)) END AS ended_at
           FROM core.events e
           JOIN (VALUES {rows}) AS d(derivation, output_type, start_field, end_field, open_field, fence_field)
             ON d.derivation = e.source AND d.output_type = e.event_type
           WHERE e.source IN ({derivations}) AND e.event_type IN ({output_types})
           OFFSET 0) s
         JOIN derivation.outputs o ON o.event_id = s.id AND o.derivation = s.source
         WHERE s.started_at IS NOT NULL
           AND EXISTS (SELECT 1 FROM core.live_equivalence l WHERE l.event_id = s.id)",
        rows = rows.join(", "),
        derivations = derivations.join(", "),
        output_types = output_types.join(", "),
    );
    let mut statements = vec![TABLE.into(), fill];
    statements.extend(INDEXES.iter().map(|sql| (*sql).into()));
    statements
}
