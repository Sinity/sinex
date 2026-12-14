//! ActivityWatch (`~/.local/share/activitywatch/aw-server-rust/sqlite.db`), on
//! `SqliteRows`. Each watcher writes events into its bucket; ActivityWatch
//! extends the latest event of a bucket in place while nothing changes
//! (heartbeat merging), so rows change after they are first read.
//!
//! Each window row is read independently. Its corrected title drops kitty's
//! spinner frame, while the stored row keeps the uncorrected title. The
//! ActivityWatch window derivation joins adjacent readings after admission.
use serde_json::{Map, Value};
use sinex_model::event_types::desktop::{
    ActivityWatchOther, BrowserTabActive, PresenceSpan, WindowRow,
};
use sinex_model::{Class, Event, Manifest, RecordLocation, Timestamp, json::JsonExt};
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drain::RecordRead;
use sinex_source_core::drivers::DriverError;
use sinex_source_core::drivers::sqlite_rows::{Changes, SqliteRows, recorded_removals};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Parser, RecordError, RecordResult};
use std::collections::HashMap;
use std::path::PathBuf;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

pub const SPEC: SourceSpec = SourceSpec {
    name: "desktop.activitywatch",
    intake: Intake::Input(Shape::SqliteRows),
    expect: Expectation::continuous_days(2),
    purpose: "attention, presence and recall",
    class: Class::Guarded,
    parser: "activitywatch-events",
    parser_version: 4,
    event_types: &[
        "window.row",
        "presence.span",
        "browser.tab_active",
        "activitywatch.other",
    ],
    framer: sinex_source_core::Framer::LINES,
    ..SourceSpec::DEFAULT
};

/// Coding agents animate kitty's window title with a spinner frame.
fn corrected_title<'a>(app: &str, title: &'a str) -> &'a str {
    if app.eq_ignore_ascii_case("kitty") {
        return super::titles::without_progress(title);
    }
    title
}

sinex_model::payload_enum! {
    #[derive(Clone, Debug, PartialEq)]
    pub enum Activity {
        Window(WindowRow),
        Presence(PresenceSpan),
        Tab(BrowserTabActive),
        Other(ActivityWatchOther),
    }
}

pub struct ActivityWatchParser;

/// The readings this replay actually offers from one database generation.
/// A captured row that failed interpretation, or a reading outside the
/// accepted scope, cannot stand in for an offered reading.
#[derive(Default)]
pub struct ReplayRows(HashMap<i64, RecordLocation>);

impl ReplayRows {
    pub fn remember(&mut self, location: RecordLocation, events: &[Event]) {
        if let Some(row) = events.iter().find_map(|event| event.payload.i64("row")) {
            self.0.insert(row, location);
        }
    }

    /// Apply observed withdrawals after the offered readings in this part.
    pub fn withdraw(
        &mut self,
        manifest: &Manifest,
        body: &dyn RecordRead,
        admitted: Option<u64>,
    ) -> Result<Vec<RecordLocation>, DriverError> {
        Ok(recorded_removals(manifest, body, admitted)?
            .into_iter()
            .filter_map(|row| self.0.remove(&row))
            .collect())
    }
}

/// Older bindings can still have a saved span carry. No reading depends on
/// it, and the next committed part stores null.
#[derive(Clone, Default, serde::Serialize)]
pub struct NoCarry;

impl<'de> serde::Deserialize<'de> for NoCarry {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        <serde::de::IgnoredAny as serde::Deserialize>::deserialize(input)?;
        Ok(Self)
    }
}

fn timestamp_ns(value: Option<&Value>) -> Option<i128> {
    match value? {
        Value::Number(n) => n.as_i64().map(i128::from),
        Value::String(s) => s.parse::<i128>().ok().or_else(|| {
            OffsetDateTime::parse(s, &Rfc3339)
                .ok()
                .map(|t| t.unix_timestamp_nanos())
        }),
        _ => None,
    }
}

fn ts(ns: i128) -> Result<Timestamp, RecordError> {
    Timestamp::from_unix_ns(ns).record("ActivityWatch time out of range")
}

impl Parser for ActivityWatchParser {
    type Record<'a> = Map<String, Value>;
    type Carry = NoCarry;
    type Payload = Activity;

    fn parse(
        &self,
        row: &Map<String, Value>,
        _: &NoCarry,
        context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<(Vec<Activity>, NoCarry), RecordError> {
        let id = row.i64("rowid").record("row has no rowid")?;
        let bucket = row.str("bucket").record("row has no bucket")?.to_owned();
        let bucket_type = row.str("bucket_type").unwrap_or("");
        let started_ns = timestamp_ns(row.get("starttime")).record("starttime is not a time")?;
        let ended_ns = timestamp_ns(row.get("endtime")).record("endtime is not a time")?;
        let data: Map<String, Value> = match row.get("data") {
            Some(Value::String(raw)) => {
                serde_json::from_str(raw).record("data is not a JSON object")?
            }
            Some(Value::Object(o)) => o.clone(),
            _ => return Err(RecordError::new("row has no data")),
        };
        // The watchers always write these; an empty string is a real empty
        // value, and a missing one is not made to look like it.
        let field = |name: &str| -> Result<String, RecordError> {
            data.str(name)
                .map(str::to_owned)
                .record_with(|| format!("row {id} has no text {name}"))
        };

        let is = |type_name: &str, prefix: &str| {
            bucket_type == type_name || (bucket_type.is_empty() && bucket.starts_with(prefix))
        };
        let host = context.manifest.detail("host").as_str();
        let scope = || host.map(|host| serde_json::json!([host, null]).to_string());
        let event = if is("currentwindow", "aw-watcher-window") {
            let app = field("app")?;
            let title = corrected_title(&app, &field("title")?).to_owned();
            let database_generation = context
                .manifest
                .detail("database_generation")
                .as_str()
                .record("window row has no database generation")?
                .to_owned();
            let subject = serde_json::to_vec(&(&database_generation, &bucket, &app, &title))
                .expect("strings serialize");
            Activity::Window(WindowRow {
                host: host.map(str::to_owned),
                scope: scope(),
                database_generation,
                bucket,
                row: id,
                subject: blake3::hash(&subject).to_hex().to_string(),
                started_at: ts(started_ns)?,
                ended_at: ts(ended_ns)?,
                title,
                app,
            })
        } else if is("afkstatus", "aw-watcher-afk") {
            Activity::Presence(PresenceSpan {
                host: host.map(str::to_owned),
                scope: scope(),
                bucket,
                row: id,
                started_at: ts(started_ns)?,
                ended_at: ts(ended_ns)?,
                status: field("status")?,
            })
        } else if is("web.tab.current", "aw-watcher-web") {
            let browser = bucket
                .strip_prefix("aw-watcher-web-")
                .and_then(|b| b.split('_').next())
                .unwrap_or("")
                .to_owned();
            Activity::Tab(BrowserTabActive {
                bucket,
                row: id,
                started_at: ts(started_ns)?,
                ended_at: ts(ended_ns)?,
                browser,
                url: field("url")?,
                title: field("title")?,
                incognito: data.bool("incognito"),
                audible: data.bool("audible"),
                tab_count: data.i64("tabCount"),
            })
        } else {
            Activity::Other(ActivityWatchOther {
                bucket,
                row: id,
                started_at: ts(started_ns)?,
                ended_at: ts(ended_ns)?,
                data: Value::Object(data),
            })
        };
        Ok((vec![event], NoCarry))
    }
}

pub fn driver(path: PathBuf, host: String) -> SqliteRows {
    SqliteRows {
        path,
        host,
        table: "events",
        from: Some(
            "(SELECT e.id AS rowid, b.name AS bucket, b.type AS bucket_type, e.starttime AS starttime, e.endtime AS endtime, e.data AS data FROM events e JOIN buckets b ON e.bucketrow = b.id)",
        ),
        required: &["id", "bucketrow", "starttime", "endtime", "data"],
        // A bucket's latest event grows while the watcher heartbeats.
        changes: Changes::InPlace {
            mutable: "endtime >= ?1",
            full_pass_secs: 86_400,
        },
    }
}

input_format! {
    /// `stage --parser activitywatch PATH`: `aw-server-rust`'s database.
    pub FORMAT = "activitywatch" {
    specs: [SPEC],
    parser: |_b| ActivityWatchParser,
    discovery: DiscoverySpec::system(&[Location::new("data", "activitywatch/aw-server-rust/sqlite.db")]),
    plan: single,
    reader: rows(driver),
} }

#[cfg(test)]
mod tests;
