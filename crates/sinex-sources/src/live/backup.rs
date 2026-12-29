//! Copy producer state while publication and spool removal are paused.
use super::*;
use notify::{RecursiveMode, Watcher};
use sinex_source_core::drivers::{live_stream, media};
use sinex_transport::backup::{Captured, capture_tree};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
};

type Events = std::sync::mpsc::Receiver<notify::Result<notify::Event>>;

type MediaLatch = (
    notify::RecommendedWatcher,
    Events,
    BTreeMap<PathBuf, Vec<String>>,
);

/// Audio and screen capture publish one completed pair by renaming data last.
/// Latch only generations present now. Subsequent capture continues into new
/// generations, which cannot extend this wait indefinitely.
fn latch_media(bindings: &[Binding]) -> Result<MediaLatch, String> {
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    let mut watcher = notify::recommended_watcher(move |event| {
        // One pending wakeup covers all changes; once the receiver closes
        // the backup watcher has no consumer.
        send.try_send(event).ok();
    })
    .map_err(|e| e.to_string())?;
    let mut latched = BTreeMap::<PathBuf, Vec<String>>::new();
    for binding in bindings
        .iter()
        .filter(|binding| binding.source == "session.media")
    {
        watcher
            .watch(&binding.input, RecursiveMode::NonRecursive)
            .map_err(|e| e.to_string())?;
        let mut generations = Vec::new();
        for entry in std::fs::read_dir(&binding.input).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            let name = entry
                .file_name()
                .to_str()
                .ok_or("non UTF-8 media generation")?
                .to_owned();
            if let Some(name) = name.strip_suffix(".partial") {
                let (stem, _) = name.rsplit_once('.').ok_or("missing media generation")?;
                generations.push(stem.to_owned());
            }
        }
        generations.sort();
        generations.dedup();
        latched.insert(binding.input.clone(), generations);
    }
    Ok((watcher, receive, latched))
}
fn seal_media(bindings: &[Binding], cancelled: &AtomicBool) -> Result<(), String> {
    let (_watcher, receive, latched) = latch_media(bindings)?;
    wait_media(&latched, &receive, cancelled)
}
fn wait_media(
    latched: &BTreeMap<PathBuf, Vec<String>>,
    receive: &Events,
    cancelled: &AtomicBool,
) -> Result<(), String> {
    loop {
        if cancelled.load(Ordering::Acquire) {
            return Err("producer capture cancelled while sealing media".into());
        }
        let mut complete = true;
        for (spool, generations) in latched {
            // Observe the writer first. If it has released this reservation,
            // its final rename is visible to the following directory scan.
            let active = media::active(spool).map_err(|e| e.to_string())?;
            let ready = media::complete(spool).map_err(|e| e.to_string())?;
            for generation in generations {
                if ready.iter().any(|(stem, _)| stem == generation) {
                    continue;
                }
                if active.as_ref() != Some(generation) {
                    return Err(format!(
                        "media generation {generation} abandoned before sealing"
                    ));
                }
                complete = false;
            }
        }
        if complete {
            return Ok(());
        }
        // A recorder can exit without changing another directory entry.
        match receive.recv_timeout(Duration::from_secs(1)) {
            Ok(Ok(_)) | Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
            Ok(Err(error)) => return Err(error.to_string()),
            Err(error) => return Err(error.to_string()),
        }
    }
}

/// A live watch renews this file in place. Copy the contents before
/// latching the stream, and keep the inode open to detect replacement.
fn pin_watch(input: &Path, pinned: &Path) -> std::io::Result<Option<std::fs::File>> {
    use rustix::fs::{Mode, OFlags, open};
    let mut file = match open(
        input.join(live_stream::UNABLE_FILE),
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
    ) {
        Ok(fd) => std::fs::File::from(fd),
        Err(rustix::io::Errno::NOENT) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::other("unsupported watch mark"));
    }
    let mut copy = std::fs::File::create_new(pinned.join(live_stream::UNABLE_FILE))?;
    std::io::copy(&mut file, &mut copy)?;
    Ok(Some(file))
}

fn check_watch(input: &Path, pinned: Option<&std::fs::File>) -> std::io::Result<()> {
    use std::os::unix::fs::MetadataExt;
    let current = match input.join(live_stream::UNABLE_FILE).symlink_metadata() {
        Ok(metadata) => Some(metadata.ino()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e),
    };
    if pinned
        .map(|file| file.metadata().map(|m| m.ino()))
        .transpose()?
        != current
    {
        return Err(std::io::Error::other(
            "watch changed during producer backup",
        ));
    }
    Ok(())
}

pub(super) fn capture(
    positions: Option<&Path>,
    bindings: &[Binding],
    cancelled: &AtomicBool,
) -> Result<Captured, String> {
    seal_media(bindings, cancelled)?;
    let directory = tempfile::tempdir().map_err(|e| e.to_string())?;
    let mut files = Vec::new();
    let add = |source: &Path, relative: &str, files: &mut Vec<_>| -> Result<(), String> {
        let mut copied = capture_tree(source, &directory.path().join(relative), cancelled)?;
        for file in &mut copied {
            file.path = format!("{relative}/{}", file.path);
        }
        files.extend(copied);
        Ok(())
    };
    if let Some(positions) = positions {
        std::fs::create_dir_all(positions).map_err(|e| e.to_string())?;
        add(positions, "positions", &mut files)?;
    }
    for (index, binding) in bindings.iter().enumerate() {
        if cancelled.load(Ordering::Acquire) {
            return Err("producer capture cancelled".into());
        }
        let pinned = tempfile::tempdir_in(&binding.input).map_err(|e| e.to_string())?;
        // The acquisition cursor precedes the append-only bytes it covers.
        // Pin it before enumerating segments, so concurrent rotation can only
        // add a superset beyond this saved cursor. Spool removal by the publisher is paused.
        let resume = binding.input.join("resume-cursor");
        match std::fs::hard_link(&resume, pinned.path().join("resume-cursor")) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.to_string()),
        }
        let watch = pin_watch(&binding.input, pinned.path()).map_err(|e| e.to_string())?;
        if binding.source == "session.media" {
            for (stem, path) in media::complete(&binding.input).map_err(|e| e.to_string())? {
                if cancelled.load(Ordering::Acquire) {
                    return Err("producer capture cancelled while pinning media".into());
                }
                std::fs::hard_link(
                    &path,
                    pinned
                        .path()
                        .join(path.file_name().ok_or("media file has no name")?),
                )
                .map_err(|e| e.to_string())?;
                std::fs::hard_link(
                    binding.input.join(format!("{stem}.json")),
                    pinned.path().join(format!("{stem}.json")),
                )
                .map_err(|e| e.to_string())?;
            }
            // The recorder never changes an abandoned take after setting
            // it aside. Back it up without treating it as finished media.
            for entry in std::fs::read_dir(&binding.input).map_err(|e| e.to_string())? {
                let entry = entry.map_err(|e| e.to_string())?;
                let name = entry.file_name();
                if let Some(name) = name.to_str().filter(|s| s.starts_with(media::ABANDONED)) {
                    if !entry.file_type().map_err(|e| e.to_string())?.is_dir() {
                        return Err("unsupported abandoned media entry".into());
                    }
                    add(&entry.path(), &format!("spool/{index}/{name}"), &mut files)?;
                }
            }
            // Pin the latest reservation after the pairs. A restored recorder
            // must never reuse a number included in this copy.
            match std::fs::hard_link(
                binding.input.join(media::SEQUENCE),
                pinned.path().join(media::SEQUENCE),
            ) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.to_string()),
            }
        } else {
            let segments = if binding.source == sources::bus::SPEC.name {
                Vec::new()
            } else {
                let position = Position::load(&directory.path().join("positions"), &binding.name)
                    .map_err(|e| e.to_string())?;
                live_stream::backup_segments(
                    &binding.input,
                    position.cursor.get("segment").and_then(Value::as_u64),
                )
                .map_err(|e| e.to_string())?
            };
            let pin = |path: &Path| -> Result<(), String> {
                if cancelled.load(Ordering::Acquire) {
                    return Err("producer capture cancelled while pinning source".into());
                }
                if !path
                    .symlink_metadata()
                    .map_err(|e| e.to_string())?
                    .is_file()
                {
                    return Err("unsupported spool entry".into());
                }
                std::fs::hard_link(
                    path,
                    pinned
                        .path()
                        .join(path.file_name().ok_or("missing spool name")?),
                )
                .map_err(|e| e.to_string())
            };
            for path in &segments {
                pin(path)?;
            }
            for entry in std::fs::read_dir(&binding.input).map_err(|e| e.to_string())? {
                let entry = entry.map_err(|e| e.to_string())?;
                let name = entry.file_name();
                let path = entry.path();
                if name == "resume-cursor"
                    || name == live_stream::UNABLE_FILE
                    || matches!(
                        path.extension().and_then(|ext| ext.to_str()),
                        Some("tmp" | "stream" | "ndjson")
                    )
                    || path == pinned.path()
                {
                    continue;
                }
                pin(&path)?;
            }
            // Closed segments, including any torn tail, go into the ordinary
            // tree copy. Cut the open segment at the last complete frame.
            if let Some(active) = segments.last()
                && active.extension().is_some_and(|ext| ext == "stream")
            {
                let name = active.file_name().ok_or("stream has no name")?;
                let data = pinned.path().join(name);
                let length = live_stream::backup_prefix(&data).map_err(|e| e.to_string())?;
                let output = directory.path().join(format!("spool/{index}"));
                std::fs::create_dir_all(&output).map_err(|e| e.to_string())?;
                files.push(sinex_transport::backup::capture_file(
                    &data,
                    &output.join(name),
                    directory.path(),
                    Some(length),
                    cancelled,
                )?);
                std::fs::remove_file(data).map_err(|e| e.to_string())?;
            }
        }
        check_watch(&binding.input, watch.as_ref()).map_err(|e| e.to_string())?;
        add(pinned.path(), &format!("spool/{index}"), &mut files)?;
    }
    let inventory = serde_json::to_vec(bindings).map_err(|e| e.to_string())?;
    use std::io::Write;
    let mut file =
        std::fs::File::create(directory.path().join("bindings.json")).map_err(|e| e.to_string())?;
    file.write_all(&inventory)
        .and_then(|()| file.sync_all())
        .map_err(|e| e.to_string())?;
    files.push(sinex_model::backup::File {
        path: "bindings.json".into(),
        bytes: inventory.len() as u64,
        blake3: blake3::hash(&inventory).to_hex().to_string(),
    });
    std::fs::File::open(directory.path())
        .and_then(|f| f.sync_all())
        .map_err(|e| e.to_string())?;
    Ok(Captured { directory, files })
}

#[cfg(test)]
mod tests;
