//! Spotify streaming history, on `ExportArchive`: the extended history
//! (`Streaming_History_Audio_*.json`, `..._Video_*.json`) and the older
//! account-data history (`StreamingHistory*.json`), each a JSON array.
//!
//! Spotify records when playback *stopped*: `ts` (RFC 3339) in the extended
//! export, `endTime` (`YYYY-MM-DD HH:MM`, UTC) in the account-data export. The
//! start is the stop time less the milliseconds played; reading `ts` as the
//! start would shift every play by its length.
//!
//! The two forms keep separate identities (`history`): the same play has a
//! different stop time in each, so they cannot be keyed together. Rows of one
//! member that agree on every key field are told apart by an occurrence
//! number in file order, counted along a run of rows with the same stop time.
use super::fields;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sinex_model::Class;
use sinex_model::Timestamp;
use sinex_model::event_types::media::MusicPlayed;
use sinex_model::json::JsonExt;
use sinex_source_core::InputFormat;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::export_archive::Framing;
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::stage::Structure;
use sinex_source_core::{Framer, Parser, RecordContext, RecordError, RecordResult};
use std::collections::BTreeMap;

pub const SPEC: SourceSpec = SourceSpec {
    name: "media.spotify-history",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "listening history and the attention stream",
    parser: "spotify-streaming-history",
    parser_version: 3,
    event_types: &["music.played"],
    framer: Framer::export(Framing::JsonArray("")),
    ..SourceSpec::of_class(Class::Guarded)
};

const INFERRED_SKIP_MS: i64 = 30_000;

pub struct SpotifyParser;

/// The member being read, the stop time of its last row, and how many rows
/// with that stop time had each identity.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Carry {
    member: Option<(String, Option<u64>)>,
    ended_at: Option<Timestamp>,
    seen: BTreeMap<String, u32>,
}

impl Parser for SpotifyParser {
    type Record<'a> = Map<String, Value>;
    type Carry = Carry;
    type Payload = MusicPlayed;

    fn parse(
        &self,
        row: &Map<String, Value>,
        carry: &Carry,
        context: &RecordContext<'_>,
    ) -> Result<(Vec<MusicPlayed>, Carry), RecordError> {
        let mut play = if row.contains_key("ts") {
            extended(row)?
        } else if row.contains_key("endTime") {
            basic(row)?
        } else {
            return Err(RecordError::new(
                "neither ts nor endTime: not a Spotify play",
            ));
        };
        let member = context.path().map(|path| {
            let index = context.member.and_then(|m| m.details.u64("member_index"));
            (path.to_owned(), index)
        });
        let mut next = if carry.member == member && carry.ended_at == Some(play.ended_at) {
            carry.clone()
        } else {
            Carry {
                member,
                ended_at: Some(play.ended_at),
                seen: BTreeMap::new(),
            }
        };
        let identity = serde_json::to_string(&(
            &play.history,
            play.played_ms,
            &play.track_uri,
            &play.episode_uri,
            &play.track_name,
            &play.artist_name,
        ))
        .record("play identity")?;
        let seen = next.seen.entry(identity).or_insert(0);
        play.occurrence = *seen;
        *seen = seen.checked_add(1).record("occurrence count overflow")?;
        Ok((vec![play], next))
    }
}

fn started(ended: Timestamp, played_ms: i64) -> Result<Timestamp, RecordError> {
    Timestamp::from_unix_ns(ended.unix_ns() - i128::from(played_ms) * 1_000_000)
        .record("start time out of range")
}

fn extended(row: &Map<String, Value>) -> Result<MusicPlayed, RecordError> {
    let mut row = fields::BorrowedRow::new(row);
    let ended_at = fields::rfc3339(&row.read("ts", fields::text)?)?;
    let played_ms = row.read("ms_played", fields::int)?;
    Ok(MusicPlayed {
        history: "extended".into(),
        occurrence: 0,
        started_at: started(ended_at, played_ms)?,
        ended_at,
        played_ms,
        skipped_inferred: played_ms < INFERRED_SKIP_MS,
        track_uri: row.read("spotify_track_uri", fields::optional_text),
        track_name: row.read("master_metadata_track_name", fields::optional_text),
        artist_name: row.read("master_metadata_album_artist_name", fields::optional_text),
        album_name: row.read("master_metadata_album_album_name", fields::optional_text),
        episode_uri: row.read("spotify_episode_uri", fields::optional_text),
        episode_name: row.read("episode_name", fields::optional_text),
        show_name: row.read("episode_show_name", fields::optional_text),
        audiobook_title: row.read("audiobook_title", fields::optional_text),
        audiobook_chapter_title: row.read("audiobook_chapter_title", fields::optional_text),
        platform: row.read("platform", fields::optional_text),
        conn_country: row.read("conn_country", fields::optional_text),
        reason_start: row.read("reason_start", fields::optional_text),
        reason_end: row.read("reason_end", fields::optional_text),
        shuffle: row.read("shuffle", JsonExt::bool),
        skipped: row.read("skipped", JsonExt::bool),
        offline: row.read("offline", JsonExt::bool),
        incognito_mode: row.read("incognito_mode", JsonExt::bool),
        extra: row.rest(),
    })
}

fn basic(row: &Map<String, Value>) -> Result<MusicPlayed, RecordError> {
    let mut row = fields::BorrowedRow::new(row);
    let raw = row.read("endTime", fields::text)?;
    let format = time::macros::format_description!("[year]-[month]-[day] [hour]:[minute]");
    let ended_at = time::PrimitiveDateTime::parse(&raw, format)
        .map(|t| Timestamp(t.assume_utc()))
        .record_with(|| format!("invalid endTime {raw:?}"))?;
    let played_ms = row.read("msPlayed", fields::int)?;
    Ok(MusicPlayed {
        history: "account".into(),
        occurrence: 0,
        started_at: started(ended_at, played_ms)?,
        ended_at,
        played_ms,
        skipped_inferred: played_ms < INFERRED_SKIP_MS,
        track_uri: None,
        track_name: row.read("trackName", fields::optional_text),
        artist_name: row.read("artistName", fields::optional_text),
        album_name: None,
        episode_uri: None,
        episode_name: row.read("episodeName", fields::optional_text),
        show_name: row.read("podcastName", fields::optional_text),
        audiobook_title: None,
        audiobook_chapter_title: None,
        platform: None,
        conn_country: None,
        reason_start: None,
        reason_end: None,
        shuffle: None,
        skipped: None,
        offline: None,
        incognito_mode: None,
        extra: row.rest(),
    })
}

pub fn select(member: &str) -> bool {
    let name = member.rsplit('/').next().unwrap_or(member);
    name.ends_with(".json")
        && (name.starts_with("Streaming_History_") || name.starts_with("StreamingHistory"))
}

/// `stage --parser spotify PATH`: each Spotify export archive in PATH.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec::system(&[Location::new("input", "spotify")]),
    accepts: &[Structure::ArchiveLayout(select)],
    plan: Some(|i, s, walk| walk.per_file(&SPEC, i, s, false, sinex_source_core::binding::any)),
    reader: Some(|_, b| SPEC.framer.archive_reader(b, select)),
    ..crate::sources::declare(
        "spotify",
        || vec![&SPEC],
        |_b| Ok(SPEC.boxed(SpotifyParser)),
    )
};

#[cfg(test)]
mod tests;
