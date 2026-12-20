//! A directory is published once every read continuation has succeeded.
//! The request carries no local path, endpoint or credential.
use super::{Failure, FailureKind, Rows, RunnableRequest, Step};
use crate::Client;
use rustix::fs::{CWD, RenameFlags, renameat_with};
use sinex_protocol::rows::{RowsReply, StepOutcome, StepReply};
use std::collections::{HashSet, VecDeque};
use std::fs::{File, Permissions};
use std::io::{BufWriter, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

pub(super) async fn write(
    client: &Client,
    request: RunnableRequest,
    destination: &Path,
) -> Result<usize, Failure> {
    let parent = destination
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let io = |error: std::io::Error| {
        Failure::new(
            FailureKind::Io,
            format!("write {}: {error}", destination.display()),
        )
    };
    let mut pending = tempfile::Builder::new()
        .permissions(Permissions::from_mode(0o700))
        .tempdir_in(parent)
        .map_err(io)?;
    let mut manifest =
        BufWriter::new(File::create(pending.path().join("manifest.json")).map_err(io)?);
    manifest.write_all(b"{\"replay\":").map_err(io)?;
    serde_json::to_writer(&mut manifest, &request).map_err(|error| io(error.into()))?;
    manifest.write_all(b",\"pages\":[").map_err(io)?;
    let mut queue = VecDeque::from([request]);
    let mut seen = HashSet::new();
    let invalid = |reason: &str| crate::client::protocol_mismatch("rows", reason);
    while let Some(call) = queue.pop_front() {
        // Server continuations are executable input. A bundle cannot authorize
        // a write or turn an unrelated operation into a read of this question.
        let arguments: Rows = serde_json::from_value(call.arguments.clone())
            .map_err(|error| crate::client::protocol_mismatch("rows", error))?;
        if call.operation != "rows" || !matches!(arguments.steps.as_slice(), [Step::Read(_)]) {
            return Err(invalid("expected a single read"));
        }
        arguments.validate()?;
        if !seen.insert(call.request_id.clone()) {
            return Err(invalid("repeated read continuation"));
        }
        let answer = client
            .surface::<RowsReply>(&call)
            .await
            .map_err(|error| error.failure("rows"))?;
        if let Some(error) = answer.outcome.failure() {
            return Err(error.clone());
        }
        let rows = answer
            .value()
            .ok_or_else(|| invalid("missing read answer"))?;
        if let Some(error) = rows.failure() {
            return Err(error.clone());
        }
        let [report] = rows.steps.as_slice() else {
            return Err(invalid("expected one read result"));
        };
        let trace = match &report.outcome {
            StepOutcome::Done {
                reply: StepReply::Trace(pages),
            } => pages.as_slice(),
            StepOutcome::Done {
                reply: StepReply::Records(_) | StepReply::Timeline(_),
            } => &[],
            _ => return Err(invalid("read did not complete")),
        };
        let cursors = rows
            .population
            .iter()
            .chain(trace)
            .filter_map(|page| page.page.cursor.as_deref())
            .collect::<Vec<_>>();
        if cursors.len() != answer.envelope.next.len() {
            return Err(invalid("missing or extra page continuation"));
        }
        for next in &answer.envelope.next {
            let request = &next.request;
            let cursor = request
                .cursor
                .as_deref()
                .or_else(|| request.arguments["steps"][0]["cursor"].as_str());
            if !cursor.is_some_and(|value| cursors.contains(&value)) {
                return Err(invalid("continuation does not match the returned page"));
            }
        }
        let name = format!("page-{}.json", seen.len());
        let mut page = BufWriter::new(File::create(pending.path().join(&name)).map_err(io)?);
        serde_json::to_writer(&mut page, &answer).map_err(|error| io(error.into()))?;
        page.flush().map_err(io)?;
        if seen.len() > 1 {
            manifest.write_all(b",").map_err(io)?;
        }
        serde_json::to_writer(
            &mut manifest,
            &serde_json::json!({
                "file":name,
                "resolved":rows.population.as_ref().map(|p|&p.resolved),
                "trace":trace.iter().map(|page|&page.resolved).collect::<Vec<_>>(),
                "references":rows.references,
                "left_out":answer.envelope.left_out,
                "outcome":answer.outcome.name(),
            }),
        )
        .map_err(|error| io(error.into()))?;
        queue.extend(answer.envelope.next.into_iter().map(|next| next.request));
    }
    manifest.write_all(b"]}\n").map_err(io)?;
    manifest.flush().map_err(io)?;
    renameat_with(
        CWD,
        pending.path(),
        CWD,
        destination,
        RenameFlags::NOREPLACE,
    )
    .map_err(|error| io(error.into()))?;
    pending.disable_cleanup(true);
    Ok(seen.len())
}
