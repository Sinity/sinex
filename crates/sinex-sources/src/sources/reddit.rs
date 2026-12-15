//! Reddit GDPR export (`export_<user>_<date>.zip` of CSVs), on `ExportArchive`:
//! comments and posts become `post.published`, votes `vote.cast`, saved items
//! `bookmark.saved`, messages and chats `conversation.message`. The `ip`
//! columns are dropped as read; account metadata files stay in the material,
//! unread. Exports are cumulative, so an older one adds only older readings of
//! the same items.
use crate::sources::fields;
use serde::{Deserialize, Serialize};
use sinex_model::Class;
use sinex_model::event_types::communication::ConversationMessage;
use sinex_model::event_types::media::BookmarkSaved;
use sinex_model::event_types::social::{PostPublished, VoteCast};
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::export_archive::{ExportArchive, Framing, PART_BYTES};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::stage::Structure;
use sinex_source_core::{Framer, Parser, RecordContext, RecordError, RecordResult, binding};
use std::path::PathBuf;

pub const SPEC: SourceSpec = SourceSpec {
    name: "social.reddit",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "what the operator wrote, voted on, saved and sent at Reddit",
    parser: "reddit-gdpr",
    parser_version: 4,
    event_types: &[
        "post.published",
        "vote.cast",
        "bookmark.saved",
        "conversation.message",
    ],
    framer: Framer::export(frame, Framing::Csv),
    ..SourceSpec::of_class(Class::Guarded)
};

/// The members read; the rest (account metadata) are kept, not parsed.
const MEMBERS: &[&str] = &[
    "comments.csv",
    "posts.csv",
    "comment_votes.csv",
    "post_votes.csv",
    "saved_comments.csv",
    "saved_posts.csv",
    "messages_archive.csv",
    "chat_history.csv",
];

sinex_model::payload_enum! {
    #[derive(Clone, Debug, PartialEq)]
    pub enum RedditEvent {
        Post(PostPublished),
        Vote(VoteCast),
        Saved(BookmarkSaved),
        Message(ConversationMessage),
    }
}

/// The member the last row came from and its header row.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Carry {
    pub member: String,
    pub header: Vec<String>,
}

pub struct RedditParser;

impl Parser for RedditParser {
    type Record<'a> = &'a [u8];
    type Carry = Carry;
    type Payload = RedditEvent;

    fn parse(
        &self,
        record: &&[u8],
        carry: &Carry,
        context: &RecordContext<'_>,
    ) -> Result<(Vec<RedditEvent>, Carry), RecordError> {
        let path = context.path().unwrap_or_default();
        let member = path.rsplit('/').next().unwrap_or(path).to_owned();
        let cells = fields::csv_cells(record)?;
        if carry.member != member || carry.header.is_empty() {
            return Ok((
                vec![],
                Carry {
                    member,
                    header: cells,
                },
            ));
        }
        let get = |name: &str| -> Option<String> {
            carry
                .header
                .iter()
                .position(|h| h == name)
                .and_then(|i| cells.get(i))
                .filter(|v| !v.is_empty())
                .cloned()
        };
        let need = |name: &str| get(name).record_with(|| format!("{member}: no {name}"));
        let time = |name: &str| get(name).map(|t| utc(&t)).transpose();
        let service = || "reddit".to_owned();
        let event = match member.as_str() {
            "comments.csv" | "posts.csv" => {
                let comment = member == "comments.csv";
                RedditEvent::Post(PostPublished {
                    service: service(),
                    kind: if comment { "comment" } else { "post" }.into(),
                    native_id: need("id")?,
                    created_at: time("date")?,
                    title: get("title"),
                    body: get("body"),
                    url: get("permalink"),
                    parent: if comment {
                        get("parent").or_else(|| get("link"))
                    } else {
                        None
                    },
                    community: get("subreddit"),
                    tags: vec![],
                    score: None,
                    extra: [
                        ("gildings", get("gildings")),
                        ("link", get("link")),
                        ("url", get("url")),
                        ("media", get("media")),
                    ]
                    .into_iter()
                    .filter_map(|(k, v)| v.map(|v| (k.to_owned(), serde_json::Value::String(v))))
                    .collect(),
                })
            }
            "comment_votes.csv" | "post_votes.csv" => {
                let direction = need("direction")?;
                RedditEvent::Vote(VoteCast {
                    service: service(),
                    target_kind: if member.starts_with("comment") {
                        "comment"
                    } else {
                        "post"
                    }
                    .into(),
                    target_id: need("id")?,
                    // `none` is a vote taken back; the export gives no time.
                    withdrawn: direction == "none",
                    withdrawn_at: None,
                    direction,
                    cast_at: None,
                    target_created_at: None,
                    target_title: None,
                    target_url: get("permalink"),
                    target_author: None,
                    extra: Default::default(),
                })
            }
            "saved_comments.csv" | "saved_posts.csv" => {
                let kind = if member.starts_with("saved_comments") {
                    "comment"
                } else {
                    "post"
                };
                RedditEvent::Saved(BookmarkSaved {
                    service: "reddit".into(),
                    native_id: format!("{kind}:{}", need("id")?),
                    url: need("permalink")?,
                    title: None,
                    note: None,
                    excerpt: None,
                    folder: Some(format!("saved {kind}s")),
                    tags: vec![],
                    created_at: None,
                    updated_at: None,
                    cover: None,
                    highlights: None,
                    favorite: None,
                    trashed: false,
                    trashed_at: None,
                    extra: Default::default(),
                })
            }
            "messages_archive.csv" => {
                let from = get("from").unwrap_or_default();
                let to = get("to").unwrap_or_default();
                let mut participants = vec![from.clone(), to];
                participants.sort();
                participants.dedup();
                RedditEvent::Message(ConversationMessage {
                    service: service(),
                    thread: get("thread_id").unwrap_or_else(|| participants.join("|")),
                    thread_name: get("subject"),
                    participants,
                    sender: from,
                    sent_at: time("date")?.record("message without a date")?,
                    text: get("body"),
                    kind: Some("message".into()),
                    media: vec![],
                    reactions: vec![],
                    message_id: get("id"),
                    unsent: false,
                    occurrence: 0,
                    unsent_at: None,
                })
            }
            "chat_history.csv" => RedditEvent::Message(ConversationMessage {
                service: service(),
                thread: get("channel_url")
                    .or_else(|| get("channel_name"))
                    .unwrap_or_else(|| "chat".into()),
                thread_name: get("channel_name"),
                participants: vec![],
                sender: get("username").unwrap_or_default(),
                sent_at: time("created_at")?.record("chat without a time")?,
                text: get("message"),
                kind: get("conversation_type"),
                media: vec![],
                reactions: vec![],
                message_id: get("message_id"),
                unsent: false,
                occurrence: 0,
                unsent_at: None,
            }),
            _ => return Ok((vec![], carry.clone())),
        };
        Ok((vec![event], carry.clone()))
    }
}

/// `2014-08-27 00:59:46 UTC`.
fn utc(raw: &str) -> Result<sinex_model::Timestamp, RecordError> {
    let body = raw.trim().trim_end_matches(" UTC");
    let civil = jiff::civil::DateTime::strptime("%Y-%m-%d %H:%M:%S", body)
        .record_with(|| format!("invalid time {raw:?}"))?;
    let ts = civil
        .to_zoned(jiff::tz::TimeZone::UTC)
        .record("invalid time")?;
    sinex_model::Timestamp::from_unix_ns(ts.timestamp().as_nanosecond()).record("time out of range")
}

pub fn frame(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    Framing::Csv.frame(bytes, true)
}

pub fn select(member: &str) -> bool {
    let name = member.rsplit('/').next().unwrap_or(member);
    MEMBERS.contains(&name)
}

pub fn driver(path: PathBuf, host: String) -> ExportArchive {
    ExportArchive {
        path,
        host,
        select,
        framing: Framing::Csv,
        part_bytes: PART_BYTES,
    }
}

super::input_format! {
    /// `stage --parser reddit PATH`: each Reddit export ZIP in PATH.
    pub FORMAT = "reddit" {
    specs: [SPEC],
    parser: |_b| RedditParser,
    discovery: DiscoverySpec::system(&[Location::new("input", "reddit")]),
    accepts: [Structure::ArchiveLayout(select)],
    plan: |input, settings| {
        Ok(binding::per_file(&SPEC, input, settings, false, |p| {
            p.extension().is_some_and(|e| e == "zip")
        }))
    },
    reader: shared(driver),
} }

#[cfg(test)]
mod tests;
