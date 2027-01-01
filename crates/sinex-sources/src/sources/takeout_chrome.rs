//! Google Takeout Chrome history (`Takeout/Chrome/BrowserHistory.json`, or
//! `History.json` in older exports), on `ExportArchive`: the elements of its
//! `Browser History` array. Times are microseconds since the Unix epoch.
use super::fields;
use serde_json::{Map, Value};
use sinex_model::Class;
use sinex_model::event_types::browser::BrowserHistoryEntry;
use sinex_source_core::InputFormat;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::export_archive::Framing;
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::stage::Structure;
use sinex_source_core::{Framer, RecordError, Stateless, StatelessParser};

pub const SPEC: SourceSpec = SourceSpec {
    name: "browser.takeout-chrome-history",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "browsing recall before live capture",
    parser: "takeout-chrome-history",
    event_types: &["browser.history_entry"],
    framer: Framer::export(Framing::JsonArray("/Browser History")),
    ..SourceSpec::of_class(Class::Guarded)
};

const KNOWN: &[&str] = &[
    "url",
    "title",
    "time_usec",
    "page_transition",
    "client_id",
    "favicon_url",
];

pub struct TakeoutChromeParser;

impl StatelessParser for TakeoutChromeParser {
    type Record<'a> = Map<String, Value>;
    type Payload = BrowserHistoryEntry;

    fn parse(
        &self,
        row: &Map<String, Value>,
        _context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<Vec<BrowserHistoryEntry>, RecordError> {
        let payload = BrowserHistoryEntry {
            url: fields::text(row, "url")?,
            title: fields::optional_text(row, "title"),
            visited_at: fields::from_unix_us(fields::int(row, "time_usec")?)?,
            page_transition: fields::optional_text(row, "page_transition"),
            client_id: fields::optional_text(row, "client_id"),
            favicon_url: fields::optional_text(row, "favicon_url"),
            extra: fields::extra(row, KNOWN),
        };
        Ok(vec![payload])
    }
}

pub fn select(member: &str) -> bool {
    member.ends_with("Chrome/BrowserHistory.json") || member.ends_with("Chrome/History.json")
}

/// `stage --parser takeout-chrome PATH`: each Takeout Chrome history in PATH.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec::system(&[Location::new("input", "takeout-chrome")]),
    accepts: &[Structure::ArchiveLayout(select)],
    plan: Some(|i, s, walk| walk.per_file(&SPEC, i, s, false, sinex_source_core::binding::any)),
    reader: Some(|_, b| SPEC.framer.archive_reader(b, select)),
    ..crate::sources::declare(
        "takeout-chrome",
        || vec![&SPEC],
        |_b| Ok(SPEC.boxed(Stateless(TakeoutChromeParser))),
    )
};

#[cfg(test)]
mod tests;
