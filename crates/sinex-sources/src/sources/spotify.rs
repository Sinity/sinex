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
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::export_archive::{
    ExportArchive, Framing, PART_BYTES, frame_json_array,
};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::stage::Structure;
use sinex_source_core::{Framer, Parser, RecordContext, RecordError, RecordResult};
use std::collections::BTreeMap;
use std::path::PathBuf;

pub const SPEC: SourceSpec = SourceSpec {
    name: "media.spotify-history",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "listening history and the attention stream",
    parser: "spotify-streaming-history",
    parser_version: 3,
    event_types: &["music.played"],
    framer: Framer::export(frame_json_array, Framing::JsonArray("")),
    ..SourceSpec::of_class(Class::Guarded)
};

const EXTENDED: &[&str] = &[
    "ts",
    "ms_played",
    "platform",
    "conn_country",
    "master_metadata_track_name",
    "master_metadata_album_artist_name",
    "master_metadata_album_album_name",
    "spotify_track_uri",
    "episode_name",
    "episode_show_name",
    "spotify_episode_uri",
    "audiobook_title",
    "audiobook_chapter_title",
    "reason_start",
    "reason_end",
    "shuffle",
    "skipped",
    "offline",
    "incognito_mode",
];

const BASIC: &[&str] = &[
    "endTime",
    "msPlayed",
    "artistName",
    "trackName",
    "podcastName",
    "episodeName",
];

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
    let ended_at = fields::rfc3339(&fields::text(row, "ts")?)?;
    let played_ms = fields::int(row, "ms_played")?;
    let t = |name| fields::optional_text(row, name);
    Ok(MusicPlayed {
        history: "extended".into(),
        occurrence: 0,
        started_at: started(ended_at, played_ms)?,
        ended_at,
        played_ms,
        skipped_inferred: played_ms < INFERRED_SKIP_MS,
        track_uri: t("spotify_track_uri"),
        track_name: t("master_metadata_track_name"),
        artist_name: t("master_metadata_album_artist_name"),
        album_name: t("master_metadata_album_album_name"),
        episode_uri: t("spotify_episode_uri"),
        episode_name: t("episode_name"),
        show_name: t("episode_show_name"),
        audiobook_title: t("audiobook_title"),
        audiobook_chapter_title: t("audiobook_chapter_title"),
        platform: t("platform"),
        conn_country: t("conn_country"),
        reason_start: t("reason_start"),
        reason_end: t("reason_end"),
        shuffle: fields::optional_bool(row, "shuffle"),
        skipped: fields::optional_bool(row, "skipped"),
        offline: fields::optional_bool(row, "offline"),
        incognito_mode: fields::optional_bool(row, "incognito_mode"),
        extra: fields::extra(row, EXTENDED),
    })
}

fn basic(row: &Map<String, Value>) -> Result<MusicPlayed, RecordError> {
    let raw = fields::text(row, "endTime")?;
    let format = time::macros::format_description!("[year]-[month]-[day] [hour]:[minute]");
    let ended_at = time::PrimitiveDateTime::parse(&raw, format)
        .map(|t| Timestamp(t.assume_utc()))
        .record_with(|| format!("invalid endTime {raw:?}"))?;
    let played_ms = fields::int(row, "msPlayed")?;
    let t = |name| fields::optional_text(row, name);
    Ok(MusicPlayed {
        history: "account".into(),
        occurrence: 0,
        started_at: started(ended_at, played_ms)?,
        ended_at,
        played_ms,
        skipped_inferred: played_ms < INFERRED_SKIP_MS,
        track_uri: None,
        track_name: t("trackName"),
        artist_name: t("artistName"),
        album_name: None,
        episode_uri: None,
        episode_name: t("episodeName"),
        show_name: t("podcastName"),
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
        extra: fields::extra(row, BASIC),
    })
}

pub fn select(member: &str) -> bool {
    let name = member.rsplit('/').next().unwrap_or(member);
    name.ends_with(".json")
        && (name.starts_with("Streaming_History_") || name.starts_with("StreamingHistory"))
}

pub fn driver(path: PathBuf, host: String) -> ExportArchive {
    ExportArchive {
        path,
        host,
        select,
        framing: Framing::JsonArray(""),
        part_bytes: PART_BYTES,
    }
}

super::input_format! {
    /// `stage --parser spotify PATH`: each Spotify export archive in PATH.
    pub FORMAT = "spotify" {
    specs: [SPEC],
    parser: |_b| SpotifyParser,
    discovery: DiscoverySpec::system(&[Location::new("input", "spotify")]),
    accepts: [Structure::ArchiveLayout(select)],
    plan: per_file,
    reader: shared(driver),
} }

#[cfg(test)]
mod tests;
