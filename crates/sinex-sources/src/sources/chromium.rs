//! Chromium-family browser history (`<profile>/History`), on `SqliteRows`:
//! `visits` joined with `urls` gives one event per visit, and `urls` alone
//! gives each page's running counts. Every profile directory with a `History`
//! file is its own binding, however many there are; the profile is named from
//! the material's path, so a replay reads it the same way.
//!
//! Chromium writes a visit when it starts and fills in `visit_duration` when
//! the page is left, and it updates a URL's counts and last visit in place, so
//! both are newer readings of the same key. Times are microseconds since
//! 1601-01-01; 0 means "none".
use super::fields;
use serde_json::{Map, Value};
use sinex_model::Class;
use sinex_model::event_types::browser::{BrowserUrl, BrowserVisit};
use sinex_model::json::JsonExt;
use sinex_source_core::InputFormat;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drain::RecordContext;
use sinex_source_core::drivers::sqlite_rows::{Changes, SqliteRows};
use sinex_source_core::input::InputAccess;
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{RecordError, RecordResult, Stateless, StatelessParser, binding};
use std::path::{Path, PathBuf};

pub const VISITS: SourceSpec = SourceSpec {
    name: "browser.chromium-visits",
    intake: Intake::Input(Shape::SqliteRows),
    expect: Expectation::continuous_days(2),
    expires_after: Some(sinex_source_core::registry::days(90)),
    purpose: "browsing recall and the attention stream",
    parser: "chromium-visits",
    parser_version: 4,
    event_types: &["browser.visit"],
    framer: sinex_source_core::Framer::LINES,
    ..SourceSpec::of_class(Class::Guarded)
};

pub const URLS: SourceSpec = SourceSpec {
    name: "browser.chromium-urls",
    intake: Intake::Input(Shape::SqliteRows),
    expect: Expectation::continuous_days(2),
    expires_after: Some(sinex_source_core::registry::days(90)),
    purpose: "browsing recall and page titles",
    parser: "chromium-urls",
    parser_version: 2,
    event_types: &["browser.url"],
    framer: sinex_source_core::Framer::LINES,
    ..SourceSpec::of_class(Class::Guarded)
};

/// The profile a `History` path belongs to: `<browser dir>/<profile dir>`.
fn profile_of(history: &str) -> String {
    let mut parts = Path::new(history).components().rev().skip(1);
    let profile = parts
        .next()
        .map(|c| c.as_os_str().to_string_lossy().into_owned());
    let browser = parts
        .next()
        .map(|c| c.as_os_str().to_string_lossy().into_owned());
    match (browser, profile) {
        (Some(b), Some(p)) => format!("{b}/{p}"),
        (None, Some(p)) => p,
        _ => history.to_owned(),
    }
}

fn profile(context: &RecordContext<'_>) -> Result<String, RecordError> {
    context
        .path()
        .map(profile_of)
        .record("a Chromium row needs its History path")
}

fn database_generation(context: &RecordContext<'_>) -> Result<String, RecordError> {
    context.manifest.detail("database_generation").as_str()
        .map(str::to_owned)
        .record("Chromium database generation is unknown; keep this material and establish its original generation before replay")
}

const VISIT_COLUMNS: &[&str] = &[
    "id",
    "url",
    "visit_time",
    "from_visit",
    "transition",
    "visit_duration",
];

pub struct VisitParser;

impl StatelessParser for VisitParser {
    type Record<'a> = Map<String, Value>;
    type Payload = BrowserVisit;

    fn parse(
        &self,
        row: &Map<String, Value>,
        context: &RecordContext<'_>,
    ) -> Result<Vec<BrowserVisit>, RecordError> {
        // Chromium writes 0 for a visit with no referrer; a value that is
        // present but not an integer is a damaged row, not "none".
        let from_visit = match row.get("from_visit") {
            None | Some(Value::Null) => 0,
            Some(_) => fields::int(row, "from_visit")?,
        };
        let duration = row.i64("visit_duration").unwrap_or(0);
        let transition = fields::int(row, "transition")?;
        let (transition_core, transition_qualifiers, redirect_hop) =
            sinex_model::event_types::browser::decode_transition(transition);
        let payload = BrowserVisit {
            database_generation: database_generation(context)?,
            profile: profile(context)?,
            visit_id: fields::int(row, "id")?,
            url: fields::optional_text(row, "_url"),
            title: fields::optional_text(row, "_title"),
            visited_at: fields::from_webkit_us(fields::int(row, "visit_time")?)?,
            from_visit: (from_visit != 0).then_some(from_visit),
            transition,
            transition_core,
            transition_qualifiers,
            redirect_hop,
            duration_us: (duration > 0).then_some(duration),
            extra: fields::extra_columns(
                row,
                VISIT_COLUMNS,
                &["_rowid", "rowid", "_url", "_title"],
            ),
        };
        Ok(vec![payload])
    }
}

const URL_COLUMNS: &[&str] = &[
    "id",
    "url",
    "title",
    "visit_count",
    "typed_count",
    "last_visit_time",
    "hidden",
];

pub struct UrlParser;

impl StatelessParser for UrlParser {
    type Record<'a> = Map<String, Value>;
    type Payload = BrowserUrl;

    fn parse(
        &self,
        row: &Map<String, Value>,
        context: &RecordContext<'_>,
    ) -> Result<Vec<BrowserUrl>, RecordError> {
        let last = fields::int(row, "last_visit_time")?;
        let payload = BrowserUrl {
            database_generation: database_generation(context)?,
            profile: profile(context)?,
            url_id: fields::int(row, "id")?,
            url: fields::text(row, "url")?,
            title: fields::optional_text(row, "title"),
            visit_count: fields::int(row, "visit_count")?,
            typed_count: fields::int(row, "typed_count")?,
            last_visited_at: if last == 0 {
                None
            } else {
                Some(fields::from_webkit_us(last)?)
            },
            hidden: fields::int(row, "hidden")? != 0,
            extra: fields::extra_columns(row, URL_COLUMNS, &["_rowid"]),
        };
        Ok(vec![payload])
    }
}

// `?1` is the start of the mutable window in Unix nanoseconds; Chromium's
// times are microseconds since 1601 (`fields::WEBKIT_EPOCH_OFFSET_US` later).
const RECENT_VISIT: &str = "visit_duration = 0 OR visit_time > ?1 / 1000 + 11644473600000000";
const RECENT_URL: &str = "last_visit_time > ?1 / 1000 + 11644473600000000";

pub fn visits_driver(history: PathBuf, host: String) -> SqliteRows {
    SqliteRows {
        path: history,
        host,
        table: "visits",
        from: Some(
            "(SELECT visits.id AS rowid, visits.*, urls.url AS _url, urls.title AS _title FROM visits LEFT JOIN urls ON urls.id = visits.url)",
        ),
        required: VISIT_COLUMNS,
        // Chromium expires history itself (`expires_after`): a visit or URL
        // gone from the database was expired, not deleted.
        changes: Changes::InPlaceWithExpiry {
            mutable: RECENT_VISIT,
            full_pass_secs: 3600,
        },
    }
}

pub fn urls_driver(history: PathBuf, host: String) -> SqliteRows {
    SqliteRows {
        path: history,
        host,
        table: "urls",
        from: None,
        required: URL_COLUMNS,
        // Chromium expires history itself (`expires_after`): a visit or URL
        // gone from the database was expired, not deleted.
        changes: Changes::InPlaceWithExpiry {
            mutable: RECENT_URL,
            full_pass_secs: 3600,
        },
    }
}

/// Every profile under a browser's user-data directory
/// (`~/.config/google-chrome`, `~/.config/chromium`): each directory holding
/// a `History` database, named `<browser dir>/<profile dir>`.
fn profiles(user_data: &Path, inputs: &InputAccess) -> Result<Vec<(String, PathBuf)>, String> {
    if inputs
        .metadata(user_data)
        .map_err(|error| format!("{}: {error}", user_data.display()))?
        .is_file()
    {
        return Ok(vec![(
            profile_of(&user_data.display().to_string()),
            user_data.to_owned(),
        )]);
    }
    let entries = inputs
        .entries(user_data)
        .map_err(|error| format!("{}: {error}", user_data.display()))?;
    let mut out = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|error| format!("{}: {error}", user_data.display()))?;
        // Chromium keeps unrelated links such as SingletonSocket beside profiles.
        if matches!(inputs, InputAccess::Within(_))
            && !entry
                .file_type()
                .map_err(|error| format!("{}: {error}", user_data.display()))?
                .is_dir()
        {
            continue;
        }
        let history = user_data.join(entry.file_name()).join("History");
        match inputs.metadata(&history) {
            Ok(metadata) if metadata.is_file() => {
                out.push((profile_of(&history.display().to_string()), history));
            }
            Ok(_) => {
                return Err(format!(
                    "{}: History is not a regular database",
                    history.display()
                ));
            }
            Err(error)
                if error.kind() == std::io::ErrorKind::NotFound
                    || error.kind() == std::io::ErrorKind::NotADirectory => {}
            Err(error) => return Err(format!("{}: {error}", history.display())),
        }
    }
    out.sort();
    Ok(out)
}

/// `stage --parser chromium PATH`: every profile under a browser's user-data
/// directory, its visits and its URLs each a binding.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec::system(&[
        Location::new("config", "chromium"),
        Location::new("config", "google-chrome"),
        Location::new("config", "google-chrome-beta"),
        Location::new("config", "BraveSoftware/Brave-Browser"),
        Location::new("input", "chromium"),
    ]),
    plan: Some(|input, settings, _| {
        Ok(profiles(input, &settings.inputs)?
            .into_iter()
            .flat_map(|(profile, history)| {
                [&VISITS, &URLS].map(|spec| {
                    binding::Binding::of(spec, &history, settings.clone()).named(&profile)
                })
            })
            .collect())
    }),
    reader: Some(|_, b| {
        let (input, host) = (b.input.clone(), b.settings.host.clone());
        // Chrome can keep an exclusive lock between transactions. Use the
        // confined snapshot reader, keeping any existing stage restrictions.
        let access = match &b.settings.inputs {
            InputAccess::Local => InputAccess::within(vec![
                input
                    .parent()
                    .ok_or("History needs a profile directory")?
                    .to_owned(),
            ]),
            access => access.clone(),
        };
        let driver = if b.source == VISITS.name {
            visits_driver(input, host)
        } else {
            urls_driver(input, host)
        };
        Ok(binding::rows_with_access(driver, access))
    }),
    ..crate::sources::declare(
        "chromium",
        || vec![&VISITS, &URLS],
        |b| {
            if b.source == VISITS.name {
                Ok(VISITS.boxed(Stateless(VisitParser)))
            } else {
                Ok(URLS.boxed(Stateless(UrlParser)))
            }
        },
    )
};

/// A preview never emits the URLs it compares.
pub struct WaitingVisits(std::collections::HashMap<i64, (sinex_model::Timestamp, Option<String>)>);

impl WaitingVisits {
    pub fn count(&self) -> usize {
        self.0.len()
    }

    /// The instant belongs to the visit. Titles, durations and referrers may
    /// change, and two missing URLs do not establish that the pages matched.
    pub fn matches(&self, at: sinex_model::Timestamp, payload: &Value) -> bool {
        let Some(id) = payload["visit_id"].as_i64() else {
            return false;
        };
        matches!(self.0.get(&id), Some((instant, Some(url))) if *instant == at && Some(url.as_str()) == payload["url"].as_str())
    }
}

/// Use the same confined, committed SQLite view, URL join and visit
/// interpretation as the first full read.
pub fn waiting_visits(
    clock: sinex_source_core::Clock,
    history: PathBuf,
    settings: binding::Settings,
) -> Result<WaitingVisits, sinex_source_core::DriverError> {
    use sinex_source_core::DriverError;
    let input = binding::Binding::of(&VISITS, &history, settings);
    let mut reader = (FORMAT.reader.expect("Chromium reads from a file"))(clock, &input)
        .and_then(binding::Reading::into_polled)
        .map_err(DriverError::Read)?;
    let acquired = reader.poll(clock, &Value::Null)?;
    if let Some(reason) = acquired.observation.unavailable {
        return Err(DriverError::Read(reason));
    }
    let mut visits = std::collections::HashMap::new();
    if let Some(material) = acquired.material {
        let context = RecordContext {
            location: None,
            manifest: &material.manifest,
            member: None,
        };
        let bytes = material.record_bytes();
        for (start, end) in material.records.iter().copied() {
            let row = serde_json::from_slice(&bytes.record(start, end)?)
                .map_err(|error| DriverError::InvalidMaterial(error.to_string()))?;
            // Parser diagnostics may include source values. Locate the bad
            // visit by its byte range without quoting browser history.
            let parsed = VisitParser
                .parse(&row, &context)
                .map_err(|RecordError(_)| {
                    DriverError::InvalidMaterial(format!(
                        "cannot compare a malformed Chromium visit at bytes {start}..{end}"
                    ))
                })?;
            for visit in parsed {
                if visits
                    .insert(visit.visit_id, (visit.visited_at, visit.url))
                    .is_some()
                {
                    return Err(DriverError::InvalidMaterial(
                        "duplicate Chromium visit id".into(),
                    ));
                }
            }
        }
    }
    Ok(WaitingVisits(visits))
}

#[cfg(test)]
mod tests;
