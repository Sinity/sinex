//! Wykop account scrape (`wykop_*.jsonl`, one object per line with a `kind`),
//! on `ExportArchive`. The operator's entries, comments and links become
//! `post.published`; entries plused and links dug or buried become `vote.cast`.
//! The activity feed (`wykop_actions`) repeats the operator's own posts and
//! votes under the same identities, adds down-votes on entries and favourites
//! (`bookmark.saved`), and lists items the operator only commented on, which
//! yield nothing here because the comment files carry the comments. Each action
//! names the export subject in its top-level `username`; a post is its own only
//! when `author.username` matches exactly. Missing, non-text or blank subjects
//! fail that record. Tag notifications become `notification.received` (the grouped listing names the
//! same notifications), and blacklisted users, tags and domains become
//! `account.setting`. The observer feeds of other people's content
//! (`wykop_observed_*`) are not read.
//!
//! Every `*_created_at` is zoneless and is Warsaw local time, as Wykop's own
//! frontend reads it; read as UTC it would be an hour or two early.
use crate::sources::fields;
use serde_json::{Map, Value};
use sinex_model::Class;
use sinex_model::Timestamp;
use sinex_model::event_types::media::BookmarkSaved;
use sinex_model::event_types::social::{
    AccountSetting, NotificationReceived, PostPublished, VoteCast,
};
use sinex_model::json::JsonExt;
use sinex_source_core::InputFormat;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::export_archive::Framing;
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Framer, RecordError, RecordResult, Stateless, StatelessParser};

pub const SPEC: SourceSpec = SourceSpec {
    name: "social.wykop",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "what the operator wrote and voted on at Wykop",
    parser: "wykop",
    parser_version: 5,
    event_types: &[
        "post.published",
        "vote.cast",
        "bookmark.saved",
        "notification.received",
        "account.setting",
    ],
    framer: Framer::export(Framing::Lines),
    ..SourceSpec::of_class(Class::Guarded)
};

sinex_model::payload_enum! {
    #[derive(Clone, Debug, PartialEq)]
    pub enum WykopEvent {
        Post(PostPublished),
        Vote(VoteCast),
        Saved(BookmarkSaved),
        Notification(NotificationReceived),
        Setting(AccountSetting),
    }
}

pub struct WykopParser;

impl StatelessParser for WykopParser {
    type Record<'a> = Map<String, Value>;
    type Payload = WykopEvent;

    fn parse(
        &self,
        row: &Map<String, Value>,
        _context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<Vec<WykopEvent>, RecordError> {
        let mut input = fields::BorrowedRow::new(row);
        let kind = input.read("kind", fields::text)?;
        match kind.as_str() {
            "action" => return action(row),
            "notification" | "notification_group_item" => {
                return Ok(vec![notification(row)?]);
            }
            "setting_item" => return Ok(vec![setting(row)?]),
            _ => {}
        }

        // The post and vote files share columns. A sibling's columns stay
        // in the original, even when this particular event does not use them.
        for key in ["page", "platform", "username", "link_slug"] {
            input.omit(key);
        }
        let entry_id = input.read("entry_id", required_id);
        let comment_id = input.read("comment_id", required_id);
        let link_id = input.read("link_id", required_id);
        let entry_content = input.read("entry_content", JsonExt::str);
        let entry_url = input.read("entry_url", JsonExt::str);
        let entry_author = input.read("entry_author", JsonExt::str);
        let entry_tags = input.read("entry_tags", JsonExt::array);
        let votes_score = input.read("votes_score", JsonExt::i64);
        let comment_content = input.read("comment_content", JsonExt::str);
        let comment_url = input.read("comment_url", JsonExt::str);
        let comment_rating = input.read("comment_rating", JsonExt::i64);
        let link_title = input.read("link_title", JsonExt::str);
        let link_url = input.read("link_url", JsonExt::str);
        let link_tags = input.read("link_tags", JsonExt::array);

        // A repeated local hour is evidence even on a sibling column.
        // Only a malformed time selected below rejects the record.
        let mut local = Map::new();
        let mut time =
            |name| input.read(name, |record, key| optional_time(record, key, &mut local));
        let entry_created_at = time("entry_created_at");
        let comment_created_at = time("comment_created_at");
        let link_created_at = time("link_created_at");
        let mut extra = input.rest();
        extra.extend(local);

        let text = |value: Option<&str>| value.filter(|s| !s.is_empty()).map(str::to_owned);
        let post =
            |kind: &str, native_id, created_at, title, body, url, parent, tags, score, extra| {
                WykopEvent::Post(PostPublished {
                    service: "wykop".into(),
                    kind: kind.into(),
                    native_id,
                    created_at,
                    title,
                    body,
                    url,
                    parent,
                    community: None,
                    tags,
                    score,
                    extra,
                })
            };
        let vote =
            |target_kind: &str, target_id, direction: &str, created, title, url, author, extra| {
                WykopEvent::Vote(VoteCast {
                    service: "wykop".into(),
                    target_kind: target_kind.into(),
                    target_id,
                    direction: direction.into(),
                    cast_at: None,
                    target_created_at: created,
                    target_title: title,
                    target_url: url,
                    target_author: author,
                    withdrawn: false,
                    withdrawn_at: None,
                    extra,
                })
            };
        let event = match kind.as_str() {
            "entry" => post(
                "entry",
                entry_id()?,
                entry_created_at?,
                None,
                text(entry_content),
                text(entry_url),
                None,
                tags(entry_tags),
                votes_score,
                extra,
            ),
            "entry_comment" => post(
                "entry_comment",
                comment_id()?,
                comment_created_at?,
                None,
                text(comment_content),
                text(comment_url),
                Some(format!("entry:{}", entry_id()?)),
                vec![],
                comment_rating,
                extra,
            ),
            "link_comment" => post(
                "link_comment",
                comment_id()?,
                comment_created_at?,
                text(link_title),
                text(comment_content),
                text(comment_url),
                Some(format!("link:{}", link_id()?)),
                tags(link_tags),
                comment_rating,
                extra,
            ),
            "link_added" | "link_opublikowane" | "link_powiazane" => post(
                match kind.as_str() {
                    "link_powiazane" => "related_link",
                    _ => "link",
                },
                link_id()?,
                link_created_at?,
                text(link_title),
                None,
                text(link_url),
                None,
                tags(link_tags),
                None,
                extra,
            ),
            "entry_plusowane" => vote(
                "entry",
                entry_id()?,
                "up",
                entry_created_at?,
                None,
                text(entry_url),
                text(entry_author).map(|a| a.split_whitespace().collect::<Vec<_>>().join(" ")),
                extra,
            ),
            "link_wykopane" | "link_zakopane" => vote(
                "link",
                link_id()?,
                if kind == "link_wykopane" {
                    "up"
                } else {
                    "down"
                },
                link_created_at?,
                text(link_title),
                text(link_url),
                None,
                extra,
            ),
            other => return Err(RecordError::new(format!("unknown Wykop kind {other:?}"))),
        };
        Ok(vec![event])
    }
}

fn object<'a>(row: &'a Map<String, Value>, name: &str) -> Option<&'a Map<String, Value>> {
    row.object(name)
}

/// Check a required ID only if the selected kind needs it, in the same
/// order as its other required fields. A malformed sibling ID is harmless.
fn required_id(
    row: &Map<String, Value>,
    key: &'static str,
) -> impl FnOnce() -> Result<String, RecordError> {
    move || {
        let value = row.get(key);
        id_text(value).record_with(|| format!("{key} missing: {value:?}"))
    }
}

fn id_text(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::Number(n) => Some(n.to_string()),
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        _ => None,
    }
}

fn item_url(resource: &str, id: &str, slug: Option<&str>) -> String {
    let path = if resource == "link" { "link" } else { "wpis" };
    match slug {
        Some(s) => format!("https://wykop.pl/{path}/{id}/{s}"),
        None => format!("https://wykop.pl/{path}/{id}"),
    }
}

fn tags(values: Option<&Vec<Value>>) -> Vec<String> {
    values
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

/// Preserve the written Warsaw time when the local clock repeated that hour.
fn optional_time(
    row: &Map<String, Value>,
    name: &str,
    extra: &mut Map<String, Value>,
) -> Result<Option<Timestamp>, RecordError> {
    let Some(raw) = row.str(name).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let instant = warsaw(raw)?;
    if instant.is_none() {
        extra.insert(format!("{name}_local"), Value::String(raw.into()));
    }
    Ok(instant)
}

/// One activity-feed item: the operator's own post, a vote, a favourite, or an
/// item the operator commented on (nothing: the comment files carry it).
fn action(row: &Map<String, Value>) -> Result<Vec<WykopEvent>, RecordError> {
    let subject = row
        .str("username")
        .filter(|name| !name.trim().is_empty())
        .record("action username must be nonempty text")?;
    let resource = fields::text(row, "resource")?;
    let id = id_text(row.get("id")).record("action without id")?;
    let slug = fields::optional_text(row, "slug");
    let url = item_url(&resource, &id, slug.as_deref());
    let mut extra = Map::new();
    let created = optional_time(row, "created_at", &mut extra)?;
    let author = object(row, "author")
        .and_then(|a| a.get("username"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let tags = tags(row.array("tags"));
    let title = fields::optional_text(row, "title");
    let votes = object(row, "votes");
    let up = votes.and_then(|v| v.get("up")).and_then(Value::as_i64);
    let down = votes.and_then(|v| v.get("down")).and_then(Value::as_i64);

    for key in [
        "source",
        "media",
        "parent",
        "published_at",
        "status",
        "deleted",
        "archive",
    ] {
        if let Some(v) = row.get(key).filter(|v| !v.is_null()) {
            extra.insert(key.into(), v.clone());
        }
    }
    let mut out = Vec::new();
    if author.as_deref() == Some(subject) {
        out.push(WykopEvent::Post(PostPublished {
            service: "wykop".into(),
            kind: if resource == "link" {
                "link".into()
            } else {
                "entry".into()
            },
            native_id: id.clone(),
            created_at: created,
            title: title.clone(),
            body: fields::optional_text(row, "content"),
            url: Some(url.clone()),
            parent: None,
            community: None,
            tags: tags.clone(),
            score: up.zip(down).map(|(u, d)| u - d),
            extra: extra.clone(),
        }));
    }
    match row.i64("voted") {
        Some(v) if v != 0 => out.push(WykopEvent::Vote(VoteCast {
            service: "wykop".into(),
            target_kind: resource.clone(),
            target_id: id.clone(),
            direction: if v > 0 { "up" } else { "down" }.into(),
            cast_at: None,
            target_created_at: created,
            target_title: title.clone(),
            target_url: Some(url.clone()),
            target_author: author.clone(),
            withdrawn: false,
            withdrawn_at: None,
            extra: extra.clone(),
        })),
        _ => {}
    }
    if row.bool("favourite") == Some(true) {
        out.push(WykopEvent::Saved(BookmarkSaved {
            service: "wykop".into(),
            native_id: format!("{resource}:{id}"),
            url,
            title,
            note: None,
            excerpt: fields::optional_text(row, "content"),
            folder: None,
            tags,
            created_at: None,
            updated_at: None,
            cover: None,
            highlights: None,
            favorite: Some(true),
            trashed: false,
            trashed_at: None,
            extra,
        }));
    }
    Ok(out)
}

/// A tag notification: a new entry or link under an observed tag.
fn notification(row: &Map<String, Value>) -> Result<WykopEvent, RecordError> {
    let id = id_text(row.get("id")).record("notification without id")?;
    let (target, target_url) = ["entry", "link"]
        .iter()
        .find_map(|r| {
            let o = object(row, r)?;
            let tid = id_text(o.get("id"))?;
            let slug = o.str("slug");
            Some((Some(format!("{r}:{tid}")), Some(item_url(r, &tid, slug))))
        })
        .unwrap_or((None, None));
    let mut extra = Map::new();
    let created_at = optional_time(row, "created_at", &mut extra);
    for key in [
        "group_id",
        "group_count",
        "group_updated_at",
        "show_as_group",
        "scope",
    ] {
        if let Some(v) = row.get(key).filter(|v| !v.is_null()) {
            extra.insert(key.into(), v.clone());
        }
    }
    Ok(WykopEvent::Notification(NotificationReceived {
        service: "wykop".into(),
        native_id: id,
        kind: fields::text(row, "type")?,
        created_at: created_at?,
        read: row.i64("read").map(|r| r != 0),
        target,
        target_url,
        actor: object(row, "user")
            .and_then(|u| u.get("username"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        channel: object(row, "tag")
            .and_then(|t| t.get("name"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        extra,
    }))
}

/// One blacklisted user, tag or domain. The scrape stamps these with a
/// placeholder 1970 time, so no time is read.
fn setting(row: &Map<String, Value>) -> Result<WykopEvent, RecordError> {
    let endpoint = fields::text(row, "endpoint")?;
    let setting = endpoint
        .strip_prefix("settings/")
        .unwrap_or(&endpoint)
        .replace("blacklists", "blacklist");
    let value = ["username", "name", "domain", "url"]
        .iter()
        .find_map(|k| fields::optional_text(row, k))
        .record_with(|| format!("{endpoint} item without a value"))?;
    Ok(WykopEvent::Setting(AccountSetting {
        service: "wykop".into(),
        setting,
        value,
        extra: Map::new(),
    }))
}

/// `YYYY-MM-DD HH:MM:SS`, Warsaw local time; unknown in the repeated hour.
fn warsaw(raw: &str) -> Result<Option<Timestamp>, RecordError> {
    let civil = jiff::civil::DateTime::strptime("%Y-%m-%d %H:%M:%S", raw.trim())
        .record_with(|| format!("invalid time {raw:?}"))?;
    let tz = jiff::tz::TimeZone::get("Europe/Warsaw").record("Europe/Warsaw")?;
    fields::local_instant(&tz, civil)
}

/// The operator's own activity files; the observer feeds are other people's.
fn is_own(path: &std::path::Path) -> bool {
    path.file_name().and_then(|n| n.to_str()).is_some_and(|n| {
        n.starts_with("wykop_") && n.ends_with(".jsonl") && !n.contains("observed")
    })
}

/// `stage --parser wykop PATH`: each of the account's own Wykop export files in PATH.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec::system(&[Location::new("input", "wykop")]),
    plan: Some(|input, settings, walk| walk.per_file(&SPEC, input, settings, false, is_own)),
    reader: Some(|_, b| SPEC.framer.archive_reader(b, |m| m.ends_with(".jsonl"))),
    ..crate::sources::declare(
        "wykop",
        || vec![&SPEC],
        |_b| Ok(SPEC.boxed(Stateless(WykopParser))),
    )
};

#[cfg(test)]
mod tests;
