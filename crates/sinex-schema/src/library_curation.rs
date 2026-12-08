//! The table that held the library's shown values: for each target and tag
//! or property, the value the library shows, its level and state, and the
//! records supporting it. Reads now compute these from the curation records
//! and nothing writes or reads the table; its rows are rebuildable from the
//! events, so dropping it loses nothing.

pub(crate) const SHOWN: &str = "CREATE TABLE core.library_shown (
  item text NOT NULL,
  target text NOT NULL,
  kind text NOT NULL CHECK (kind IN ('tag', 'property')),
  key text NOT NULL,
  state text NOT NULL,
  level text NOT NULL,
  value jsonb,
  supporting_records jsonb NOT NULL,
  PRIMARY KEY (target, kind, key)
)";

pub(crate) const SHOWN_ITEM: &str = "CREATE INDEX library_shown_item ON core.library_shown (item)";

pub(crate) fn tables() -> Vec<String> {
    vec![SHOWN.into(), SHOWN_ITEM.into()]
}
