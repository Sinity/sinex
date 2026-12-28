//! The media library as an application outside the daemon. It finds an item's
//! files through the public client and decides here which of them to open.
use command_surface::Failure;
use sinex_client::{Client, any_of, quoted};
use sinex_model::EventPayload;
use sinex_model::event_types::library::FileCopy;
use sinex_transport::verified_file::verified;
use std::collections::BTreeSet;
use std::path::PathBuf;

/// The known copies of some bytes.
#[derive(Debug)]
pub struct Copies {
    /// The commit position they were read at.
    pub as_of: i64,
    /// Copies still present at the last scan first, then by host, root and
    /// path.
    pub copies: Vec<FileCopy>,
}

/// The copies holding `content` (`blake3:<hex>`), at commit position `at` or
/// the current one.
///
/// Archived copies do not count, except at a position before they were
/// archived. A path whose bytes changed since is not a copy, and one that a
/// scan found gone is, with the time it vanished. A copy the client's token
/// may not see is absent, as if it had never been scanned.
pub async fn copies_of(client: &Client, content: &str, at: Option<i64>) -> Result<Copies, Failure> {
    let kind = format!("events where event_type = {}", FileCopy::EVENT_TYPE);
    let found = client
        .events::<FileCopy>(
            &format!("{kind} AND payload.content = {}", quoted(content)),
            at,
        )
        .await?;
    let as_of = found.resolved.commit_seq;
    let paths: BTreeSet<String> = found.rows.into_iter().map(|(_, copy)| copy.path).collect();
    let mut at_paths = Vec::new();
    // Whether a path still holds these bytes takes every copy recorded there.
    let paths: Vec<&str> = paths.iter().map(String::as_str).collect();
    for some in paths.chunks(PATHS_PER_READ) {
        let read = client
            .events::<FileCopy>(
                &format!(
                    "{kind} AND {} | sort by commit_seq",
                    any_of("payload.path", some.iter().copied())
                ),
                Some(as_of),
            )
            .await?;
        at_paths.extend(read.rows.into_iter().map(|(_, copy)| copy));
    }
    Ok(Copies {
        as_of,
        copies: FileCopy::holding(at_paths, content),
    })
}

/// Widely duplicated bytes are read in several queries of bounded length.
const PATHS_PER_READ: usize = 32;

/// A file on this machine that holds exactly `content` now. A recorded copy
/// whose file moved, changed or belongs to another machine fails the check.
pub async fn verified_copy(client: &Client, content: &str) -> Result<Option<PathBuf>, Failure> {
    let known = copies_of(client, content, None).await?.copies;
    for copy in known.into_iter().filter(|copy| copy.vanished_at.is_none()) {
        let content = content.to_owned();
        let checked = tokio::task::spawn_blocking(move || {
            let path = PathBuf::from(copy.path);
            verified(&path, copy.size, &content).then_some(path)
        });
        if let Some(path) = checked.await.expect("checking a file does not panic") {
            return Ok(Some(path));
        }
    }
    Ok(None)
}

/// The program that opens files of this media type.
pub fn player_for(media_type: &str) -> &'static str {
    if media_type.starts_with("video/") || media_type.starts_with("audio/") {
        "mpv"
    } else {
        "xdg-open"
    }
}
