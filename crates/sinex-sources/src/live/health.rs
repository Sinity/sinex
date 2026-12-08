//! Local capture health is refreshed independently of bus requests.
use super::*;
use sinex_model::json::JsonExt;
use sinex_source_core::drivers::spool_health::{self, Backlog, Counter};

/// Count bytes after the acknowledged cursor using only file metadata.
fn backlog(binding: &Binding, cursor: &Value) -> Result<Backlog, String> {
    let mut backlog = Backlog::default();
    let media = sources::source_for(binding)?.spec().origin
        == sinex_source_core::Origin::Input(sinex_source_core::Shape::Media);
    let scan = || -> std::io::Result<Backlog> {
        if media {
            let last = cursor.str("last");
            for (stem, path) in sinex_source_core::drivers::media::complete(&binding.input)? {
                if last.is_some_and(|last| stem.as_str() <= last) {
                    continue;
                }
                let length = match std::fs::metadata(path) {
                    Ok(metadata) => metadata.len(),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error),
                };
                let sidecar = std::fs::metadata(binding.input.join(format!("{stem}.json")))?;
                backlog.captured_media(stem, length + sidecar.len());
            }
        } else {
            let segment = cursor.u64("segment").unwrap_or(0);
            for index in sinex_source_core::drivers::live_stream::segments(&binding.input)? {
                if index < segment {
                    continue;
                }
                let path = binding.input.join(format!("{index:012}.ndjson"));
                let length = match std::fs::metadata(path) {
                    Ok(metadata) => metadata.len(),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error),
                };
                let start = if index == segment {
                    spool_health::line_offset(cursor)
                } else {
                    0
                };
                backlog.captured_line(index, length.saturating_sub(start));
            }
        }
        Ok(backlog)
    };
    scan().map_err(|error| format!("{}: {error}", binding.input.display()))
}

pub(super) fn initialize(positions: &Path, binding: &Binding) -> Result<Counter, String> {
    let position = Position::load(positions, &binding.name).map_err(|e| e.to_string())?;
    let mut initial = backlog(binding, &position.cursor)?;
    initial.cursor = position.cursor;
    initial.capture_failures = position.capture_failures.len();
    initial.last_capture_failure = position
        .capture_failures
        .last()
        .map(|failure| failure.reason.clone());
    initial.frames =
        Producer::unacknowledged_frames(&binding.name, positions).map_err(|e| e.to_string())?;
    Ok(spool_health::register(&binding.input, initial))
}

fn snapshot(positions: &Path, bindings: &[(Binding, Counter)]) -> Result<(), String> {
    // Streams that cannot run, planned or not: a stream whose program or
    // socket is missing has no capture and no spool counter, and reads as
    // quiet everywhere else.
    let unable = sinex_source_core::drivers::live_stream::unable();
    let unable_to_run: Vec<_> = unable
        .iter()
        .map(|(spool, unable)| {
            serde_json::json!({
                "spool": spool.to_string_lossy(),
                "since": unable.since,
                "reason": unable.reason,
            })
        })
        .collect();
    let spools: Vec<_> = bindings
        .iter()
        .map(|(binding, counter)| {
            let counter = counter.lock().unwrap();
            let unable = unable
                .iter()
                .find(|(spool, _)| *spool == binding.input)
                .map(|(_, unable)| unable);
            serde_json::json!({
                "binding": binding.name,
                "spool": binding.input.to_string_lossy(),
                "error": counter.error,
                "state": match (&counter.error, unable) {
                    (Some(reason), _) => format!("error: {reason}"),
                    (None, Some(unable)) => format!("unable to run: {}", unable.reason),
                    (None, None) => "capturing".into(),
                },
                "capture_failures": counter.capture_failures,
                "last_capture_failure": counter.last_capture_failure,
                "unpublished": {"bytes": counter.bytes, "frames": counter.frames},
            })
        })
        .collect();
    let report = serde_json::json!({
        "observed_at": sinex_model::Timestamp::now(),
        "spools": spools,
        "unable_to_run": unable_to_run,
    });
    let root = positions
        .parent()
        .ok_or("positions need a state directory")?;
    let local = |error| format!("capture health in {}: {error}", root.display());
    std::fs::create_dir_all(root).map_err(local)?;
    let temporary = root.join("health.tmp");
    std::fs::write(
        &temporary,
        serde_json::to_vec(&report).expect("health serializes"),
    )
    .map_err(local)?;
    std::fs::rename(temporary, root.join("health.json")).map_err(local)
}

pub(super) async fn report(
    positions: &Path,
    bindings: tokio::sync::watch::Receiver<Vec<(Binding, Counter)>>,
) -> Result<(), String> {
    loop {
        let positions = positions.to_owned();
        let bindings = bindings.borrow().clone();
        tokio::task::spawn_blocking(move || snapshot(&positions, &bindings))
            .await
            .map_err(|e| e.to_string())??;
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

#[cfg(test)]
mod tests;
