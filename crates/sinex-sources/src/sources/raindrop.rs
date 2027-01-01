//! Raindrop bookmarks, on `ExportArchive`: the CSV export the web app writes
//! (`id,title,note,excerpt,url,folder,tags,created,cover,highlights,favorite`)
//! and the API export (`raindrops-all.jsonl`, `raindrops-trash.jsonl`, one
//! raindrop object per line). Both are exports of one service and key on its
//! ID, so they are one source: every export, in either format, is a reading of
//! the same bookmarks, and the newest export's reading is the live one.
use super::fields;
use serde_json::{Map, Value};
use sinex_model::Class;
use sinex_model::event_types::media::BookmarkSaved;
use sinex_model::json::JsonExt;
use sinex_source_core::InputFormat;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::export_archive::{ExportArchive, Framing, PART_BYTES};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Framer, Parser, RecordError, RecordResult};
use std::path::PathBuf;

pub const SPEC: SourceSpec = SourceSpec {
    name: "reading.raindrop",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "saved reading and URL recall",
    parser: "raindrop-export",
    parser_version: 2,
    event_types: &["bookmark.saved"],
    framer: Framer::detected(framing),
    ..SourceSpec::of_class(Class::Guarded)
};

/// Raindrop's trash collection.
const TRASH_COLLECTION: i64 = -99;

/// Reads a CSV row or an API JSON line. A CSV file's header row comes first
/// and is carried to the rows after it; JSON lines carry nothing.
pub struct RaindropParser;

impl Parser for RaindropParser {
    type Record<'a> = &'a [u8];
    type Carry = Vec<String>;
    type Payload = BookmarkSaved;

    fn parse(
        &self,
        record: &&[u8],
        header: &Vec<String>,
        _context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<(Vec<BookmarkSaved>, Vec<String>), RecordError> {
        if record.trim_ascii_start().starts_with(b"{") {
            let row: Map<String, Value> =
                serde_json::from_slice(record).record("not a raindrop object")?;
            return Ok((vec![api_row(row)?], header.clone()));
        }
        csv_row(record, header)
    }
}

fn csv_row(
    record: &[u8],
    header: &[String],
) -> Result<(Vec<BookmarkSaved>, Vec<String>), RecordError> {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .from_reader(record);
    let row = reader
        .records()
        .next()
        .record("empty CSV record")?
        .record("CSV")?;
    let cells: Vec<String> = row.iter().map(str::to_owned).collect();
    if header.is_empty() {
        let mut names = cells;
        if let Some(first) = names.first_mut() {
            *first = first.trim_start_matches('\u{feff}').to_owned();
        }
        return Ok((vec![], names));
    }
    let mut object = Map::new();
    for (i, name) in header.iter().enumerate() {
        object.insert(
            name.clone(),
            Value::String(cells.get(i).cloned().unwrap_or_default()),
        );
    }
    let mut row = fields::FieldReader::new(object);
    let tags = row
        .optional_text("tags")
        .map(|s| {
            s.split(',')
                .map(|t| t.trim().to_owned())
                .filter(|t| !t.is_empty())
                .collect()
        })
        .unwrap_or_default();
    let payload = BookmarkSaved {
        service: "raindrop".into(),
        native_id: row.literal_text("id")?,
        url: row.literal_text("url")?,
        title: row.optional_text("title"),
        note: row.optional_text("note"),
        excerpt: row.optional_text("excerpt"),
        folder: row.optional_text("folder"),
        tags,
        created_at: row
            .optional_text("created")
            .map(|c| fields::rfc3339(&c))
            .transpose()?,
        updated_at: None,
        cover: row.optional_text("cover"),
        highlights: row.optional_text("highlights").map(Value::String),
        favorite: row.optional_text("favorite").map(|f| f == "true"),
        trashed: false,
        trashed_at: None,
        extra: row.rest(),
    };
    Ok((vec![payload], header.to_vec()))
}

fn api_row(row: Map<String, Value>) -> Result<BookmarkSaved, RecordError> {
    let collection = row
        .get("collection")
        .and_then(|c| c.get("$id"))
        .and_then(Value::as_i64)
        .or_else(|| row.i64("collectionId"));
    let mut row = fields::FieldReader::new(row);
    let id = match row.raw("_id") {
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::String(s)) => s,
        other => return Err(RecordError::new(format!("_id is not an ID: {other:?}"))),
    };
    let updated_at = row
        .optional_text("lastUpdate")
        .map(|u| fields::rfc3339(&u))
        .transpose()?;
    let trashed =
        row.optional_bool("removed") == Some(true) || collection == Some(TRASH_COLLECTION);
    Ok(BookmarkSaved {
        service: "raindrop".into(),
        native_id: id,
        url: row.literal_text("link")?,
        title: row.optional_text("title"),
        note: row.optional_text("note"),
        excerpt: row.optional_text("excerpt"),
        // The API names the collection by ID only (kept under `extra`); its
        // name is in the export's collections file, not on the bookmark.
        folder: None,
        tags: match row.raw("tags") {
            Some(Value::Array(tags)) => tags
                .into_iter()
                .filter_map(|v| match v {
                    Value::String(tag) => Some(tag),
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        },
        created_at: row
            .optional_text("created")
            .map(|c| fields::rfc3339(&c))
            .transpose()?,
        updated_at,
        cover: row.optional_text("cover"),
        highlights: row
            .raw("highlights")
            .filter(|h| h.as_array().is_none_or(|a| !a.is_empty())),
        favorite: row.optional_bool("important"),
        trashed,
        // The export says a bookmark is in the trash, not when it went there.
        trashed_at: None,
        extra: row.rest(),
    })
}

/// A stored export's records: JSON lines, or CSV rows.
fn framing(bytes: &[u8]) -> Framing {
    if bytes.trim_ascii_start().starts_with(b"{") {
        Framing::Lines
    } else {
        Framing::Csv
    }
}

/// A CSV export (`.csv`) or an API export (`.jsonl`), by the file's name.
pub fn driver(path: PathBuf, host: String) -> ExportArchive {
    let jsonl = path.extension().is_some_and(|e| e == "jsonl");
    ExportArchive {
        path,
        host,
        select: if jsonl {
            |m| m.ends_with(".jsonl")
        } else {
            |m| m.ends_with(".csv")
        },
        framing: if jsonl { Framing::Lines } else { Framing::Csv },
        part_bytes: PART_BYTES,
    }
}

/// The files of a Raindrop export directory that hold bookmarks: the web
/// app's CSV exports, whatever they are named, and the API export's
/// `raindrops-*.jsonl`. The API export's other files (collections, tags,
/// highlights, its manifest) are not bookmarks.
pub fn bookmark_file(path: &std::path::Path) -> bool {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    name.ends_with(".csv") || (name.starts_with("raindrops-") && name.ends_with(".jsonl"))
}

/// `stage --parser raindrop PATH`: each Raindrop export in PATH.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec::system(&[Location::new("input", "raindrop")]),
    plan: Some(|input, settings, walk| walk.per_file(&SPEC, input, settings, false, bookmark_file)),
    reader: Some(|_, b| Ok(sinex_source_core::binding::shared(b.driver(driver)))),
    ..crate::sources::declare(
        "raindrop",
        || vec![&SPEC],
        |_b| Ok(SPEC.boxed(RaindropParser)),
    )
};

#[cfg(test)]
mod tests;
