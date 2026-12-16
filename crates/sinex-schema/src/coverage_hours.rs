//! The coverage read model: per source, kind, privacy class and UTC hour of
//! event time, how many readings Sinex admitted. It is kept from the commit
//! log by its own consumer (`read.coverage_hours`), so resetting that
//! position rebuilds the same rows from the events and the skeletons their
//! tombstones keep. Readings of unknown time belong to no hour.
//!
//! A reading's existence, kind and time are visible to every caller (as in
//! `core.visible_events`), so every caller sees every hour's count: an hour
//! with readings of a class it may not read is captured, never empty.

pub(crate) const TABLE: &str = "CREATE TABLE core.coverage_hours (
  source text NOT NULL,
  hour timestamptz NOT NULL,
  event_type text NOT NULL,
  class text NOT NULL,
  readings bigint NOT NULL CHECK (readings > 0),
  PRIMARY KEY (source, hour, event_type, class)
)";

/// Which sources have read a kind, without visiting their hours.
pub(crate) const BY_KIND: &str =
    "CREATE INDEX coverage_hours_by_kind ON core.coverage_hours (event_type, source)";

pub(crate) const VIEW: &str = "CREATE VIEW core.visible_coverage_hours AS
  SELECT source, hour, event_type, class, readings FROM core.coverage_hours";

/// A producer's deliveries per source in time order: the liveness evidence
/// of sources written through the ingress.
pub(crate) const FRAMES_BY_SOURCE: &str =
    "CREATE INDEX ingress_frames_source_received ON core.ingress_frames (source_name, received_at)";

/// An empty model at position zero: the commit-log reader fills it from the
/// first event on the next start.
pub(crate) fn upgrade() -> Vec<String> {
    vec![
        TABLE.replacen("CREATE TABLE", "CREATE TABLE IF NOT EXISTS", 1),
        BY_KIND.replacen("CREATE INDEX", "CREATE INDEX IF NOT EXISTS", 1),
    ]
}

/// Find a source's deliveries by time; the hours view now shows every class.
pub(crate) fn liveness() -> Vec<String> {
    vec![
        FRAMES_BY_SOURCE.replacen("CREATE INDEX", "CREATE INDEX IF NOT EXISTS", 1),
        // The view gains a column; CREATE OR REPLACE cannot reorder columns.
        "DROP VIEW IF EXISTS core.visible_coverage_hours".into(),
    ]
}
