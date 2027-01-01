//! A public archive's copy of the operator's Reddit posts and comments
//! (Arctic Shift's `comments.jsonl` and `submissions.jsonl`, one Pushshift
//! object per line), on `ExportArchive`. The archive copied each item when
//! Reddit served it, so it holds items the operator later deleted and items
//! newer than the last GDPR export. Its items carry Reddit's own IDs, which
//! the GDPR export writes too; the two stay separate records.
use super::fields;
use serde_json::{Map, Value};
use sinex_model::Class;
use sinex_model::event_types::social::PostPublished;
use sinex_model::json::JsonExt;
use sinex_source_core::InputFormat;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::export_archive::Framing;
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Framer, RecordError, RecordResult, Stateless, StatelessParser};

pub const SPEC: SourceSpec = SourceSpec {
    name: "social.reddit-archive",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "what the operator wrote at Reddit, including what the GDPR export lacks",
    parser: "reddit-archive",
    event_types: &["post.published"],
    framer: Framer::export(Framing::Lines),
    ..SourceSpec::of_class(Class::Guarded)
};

pub struct RedditArchiveParser;

impl StatelessParser for RedditArchiveParser {
    type Record<'a> = Map<String, Value>;
    type Payload = PostPublished;

    fn parse(
        &self,
        item: &Map<String, Value>,
        _context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<Vec<PostPublished>, RecordError> {
        // `t1_` names a comment and `t3_` a post (a submission).
        let mut row = fields::BorrowedRow::new(item);
        let name = row.read("name", fields::text)?;
        let comment = match name.split_once('_') {
            Some(("t1", _)) => true,
            Some(("t3", _)) => false,
            _ => {
                return Err(RecordError::new(format!(
                    "{name:?} is not a comment or post"
                )));
            }
        };
        let created = match row.read("created_utc", Map::get) {
            Some(Value::Number(n)) => n.as_i64(),
            Some(Value::String(s)) => s.parse().ok(),
            _ => None,
        }
        .record("created_utc is not a number")?;
        // A post and a comment share an export schema. Consume both
        // alternatives even when a provider includes both on one line.
        let body = row.read("body", JsonExt::str);
        let self_text = row.read("selftext", JsonExt::str);
        let parent = row
            .read("parent_id", JsonExt::str)
            .filter(|s| !s.is_empty());
        let link = row.read("link_id", JsonExt::str).filter(|s| !s.is_empty());
        Ok(vec![PostPublished {
            service: "reddit".into(),
            kind: if comment { "comment" } else { "post" }.into(),
            native_id: row.read("id", fields::text)?,
            created_at: Some(
                sinex_model::Timestamp::from_unix_secs(created)
                    .record_with(|| format!("created_utc {created} out of range"))?,
            ),
            title: row.read("title", fields::optional_text),
            body: if comment { body } else { self_text }
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            url: row
                .read("permalink", fields::optional_text)
                .map(|p| format!("https://www.reddit.com{p}")),
            parent: if comment {
                parent.or(link).map(str::to_owned)
            } else {
                None
            },
            community: row.read("subreddit", fields::optional_text),
            tags: vec![],
            score: row.read("score", JsonExt::i64),
            extra: row.rest(),
        }])
    }
}

/// The archive's files: `comments.jsonl` and `submissions.jsonl`.
fn archive_file(path: &std::path::Path) -> bool {
    path.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n == "comments.jsonl" || n == "submissions.jsonl")
}

/// `stage --parser reddit-archive PATH`: an Arctic Shift pull of the operator's
/// items, a directory holding its two files.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec::system(&[Location::new("input", "reddit-archive")]),
    plan: Some(|input, settings, walk| walk.per_file(&SPEC, input, settings, false, archive_file)),
    reader: Some(|_, b| SPEC.framer.archive_reader(b, |m| m.ends_with(".jsonl"))),
    ..crate::sources::declare(
        "reddit-archive",
        || vec![&SPEC],
        |_b| Ok(SPEC.boxed(Stateless(RedditArchiveParser))),
    )
};

#[cfg(test)]
mod tests;
