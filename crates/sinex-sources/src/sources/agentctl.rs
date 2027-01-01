//! AgentCTL's event log (`events.jsonl` in its state directory), on
//! `AppendFile`: one JSON line per thing AgentCTL recorded, most of them a
//! job queued, started or finished, with the job's project, operation, pool,
//! outcome and checkout. Sinex only reads the log; AgentCTL and pueue keep
//! owning the jobs.
//!
//! Lines written over AgentCTL's history differ in shape; every line is an
//! `agentctl.event` with the fields it has. A finished job's execution
//! receipt and evidence (manifests of the checkout's files, up to megabytes)
//! stay in the stored line; the event carries the checkout's HEAD at the
//! job's start and end from them.
use crate::sources::fields;
use serde_json::{Map, Value};
use sinex_model::Class;
use sinex_model::{event_types::work::AgentctlEvent, json::JsonExt};
use sinex_source_core::InputFormat;
use sinex_source_core::{
    Expectation, Framer, Intake, RecordContext, RecordError, Shape, SourceSpec, Stateless,
    StatelessParser,
    discovery::{DiscoverySpec, Location},
};

pub const SPEC: SourceSpec = SourceSpec {
    name: "work.agentctl",
    intake: Intake::Input(Shape::AppendFile),
    expect: Expectation::continuous_days(2),
    purpose: "the builds, tests and agent jobs run on this host, and how they ended",
    parser: "agentctl-events",
    event_types: &["agentctl.event"],
    framer: Framer::LINES,
    ..SourceSpec::of_class(Class::Open)
};

pub struct AgentctlParser;

impl StatelessParser for AgentctlParser {
    type Record<'a> = Map<String, Value>;
    type Payload = AgentctlEvent;

    fn parse(
        &self,
        line: &Map<String, Value>,
        _context: &RecordContext<'_>,
    ) -> Result<Vec<AgentctlEvent>, RecordError> {
        let mut row = fields::BorrowedRow::new(line);
        // Only the two heads leave the execution manifests.
        row.omit("execution_evidence");
        let receipt = row.read("execution_receipt", Map::get);
        let head = |side: &str| {
            receipt
                .and_then(|r| r.get(side))
                .and_then(|side| side.str("head"))
                .map(str::to_owned)
        };
        // Fallback clocks also remain in extra, as in older readings.
        let at = [
            row.read("emitted_at", JsonExt::str),
            row.read("completed_at", JsonExt::str),
            line.str("at"),
            line.str("ended_at"),
        ]
        .into_iter()
        .flatten()
        .find(|t| !t.is_empty())
        .map(fields::rfc3339)
        .transpose()?;
        Ok(vec![AgentctlEvent {
            record_kind: row.read("kind", fields::text)?,
            phase: row.read("phase", fields::optional_text),
            job_id: row.read("job_id", fields::optional_text),
            project: row.read("project", fields::optional_text),
            operation: row.read("operation", fields::optional_text),
            pool: row.read("pool", fields::optional_text),
            attempt: row.read("attempt", JsonExt::u64),
            outcome: row.read("outcome", fields::optional_text),
            exit_code: row.read("exit_code", JsonExt::i64),
            working_directory: row.read("working_directory", fields::optional_text),
            start_head: head("start"),
            end_head: head("end"),
            at,
            extra: row.rest(),
        }])
    }
}

/// `stage --parser agentctl PATH`: AgentCTL's event log.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec::system(&[Location::new("input", "agentctl")]),
    plan: Some(|i, s, _| Ok(sinex_source_core::binding::single(&SPEC, i, s))),
    reader: Some(|_, b| Ok(SPEC.framer.append_reader(b))),
    ..crate::sources::declare(
        "agentctl",
        || vec![&SPEC],
        |_b| Ok(SPEC.boxed(Stateless(AgentctlParser))),
    )
};
