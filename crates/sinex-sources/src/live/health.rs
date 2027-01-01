//! Local capture health is refreshed independently of bus requests.
use super::*;
use sinex_source_core::drivers::spool_health::{self, Counter, Spool};

pub(super) fn initialize(
    positions: &Path,
    binding: &Binding,
    spool: Spool,
) -> Result<Counter, String> {
    let position = Position::load(positions, &binding.name).map_err(|e| e.to_string())?;
    let mut initial = spool
        .backlog(&binding.input, &position.cursor)
        .map_err(|error| format!("{}: {error}", binding.input.display()))?;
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

/// How old the written report may be while only its counts move.
const REFRESH: Duration = Duration::from_secs(10);

fn read(bindings: &[(Binding, Counter)]) -> Value {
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
            let error = counter.error.as_ref().or(counter.publisher_error.as_ref());
            let unable = unable
                .iter()
                .find(|(spool, _)| *spool == binding.input)
                .map(|(_, unable)| unable);
            serde_json::json!({
                "binding": binding.name,
                "spool": binding.input.to_string_lossy(),
                "error": error,
                "state": match (error, unable) {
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
    serde_json::json!({"spools": spools, "unable_to_run": unable_to_run})
}

fn write(
    clock: sinex_source_core::Clock,
    positions: &Path,
    mut report: Value,
) -> Result<(), String> {
    report["observed_at"] = serde_json::json!(clock());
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
    clock: sinex_source_core::Clock,
    positions: &Path,
    bindings: tokio::sync::watch::Receiver<Vec<(Binding, Counter)>>,
) -> Result<(), String> {
    let mut written: Option<(Instant, Value)> = None;
    loop {
        let report = read(&bindings.borrow());
        let mut state = report.clone();
        for spool in state["spools"].as_array_mut().expect("a list") {
            spool["unpublished"] = Value::Null;
        }
        // Counts move with every record. Only a changed state is written at
        // once, or a busy stream would replace the file at every look.
        if written
            .as_ref()
            .is_none_or(|(at, before)| at.elapsed() >= REFRESH || *before != state)
        {
            let positions = positions.to_owned();
            tokio::task::spawn_blocking(move || write(clock, &positions, report))
                .await
                .map_err(|e| e.to_string())??;
            written = Some((Instant::now(), state));
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

#[cfg(test)]
mod tests;
