//! Sinex's own state: the daemon samples its parts every minute (how far the
//! publisher and each derivation are behind, how many keys wait, each source's
//! events) and spools one JSON line per part, which this source reads like any
//! live capture. Samples use the same event admission and replay as other sources.
use serde::{Deserialize, Serialize};
use sinex_model::Class;

use sinex_model::event_types::telemetry::SinexTelemetry;
use sinex_source_core::InputFormat;
use sinex_source_core::RecordError;
use sinex_source_core::RecordResult;
use sinex_source_core::discovery::{CaptureStream, CapturedBy, DiscoverySpec};
use sinex_source_core::drivers::live_stream;
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Stateless, StatelessParser};
use std::collections::BTreeMap;

pub const SPEC: SourceSpec = SourceSpec {
    name: "sinex.telemetry",
    intake: Intake::Input(Shape::LiveStream),
    expect: Expectation::continuous_hours(1),
    purpose: "Sinex's sampled state",
    parser: "sinex-telemetry",
    parser_version: 3,
    event_types: &["sinex.telemetry", "capture.gap"],
    framer: sinex_source_core::Framer::LINES,
    ..SourceSpec::of_class(Class::Open)
};

/// One spooled sample of one part.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Sample {
    pub component: String,
    #[serde(default)]
    pub name: String,
    pub measures: BTreeMap<String, f64>,
}

pub struct TelemetryParser;

impl StatelessParser for TelemetryParser {
    type Record<'a> = live_stream::Captured;
    type Payload = SinexTelemetry;

    fn parse(
        &self,
        record: &live_stream::Captured,

        _context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<Vec<SinexTelemetry>, RecordError> {
        let sampled_at = record.received;
        let sample: Sample = serde_json::from_slice(&record.bytes).record("telemetry sample")?;
        Ok(vec![SinexTelemetry {
            component: sample.component,
            name: sample.name,
            sampled_at,
            measures: sample.measures,
        }])
    }
}

pub const STREAM: live_stream::StreamInput = live_stream::StreamInput {
    kind: "spool",
    locator: "sinexd:telemetry",
};

/// `stage --parser sinex-telemetry SPOOL`: the samples a daemon spooled into SPOOL.
/// The daemon reads its own spool without configuration.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec {
        captured_by: CapturedBy::System,
        streams: &[CaptureStream {
            spool: "telemetry",
            options: &[],
            capabilities: &[],
        }],
        ..DiscoverySpec::DEFAULT
    },
    plan: Some(|i, s, _| Ok(sinex_source_core::binding::single(&SPEC, i, s))),
    reader: Some(|_, b| Ok(STREAM.reader(b))),
    ..crate::sources::declare(
        "sinex-telemetry",
        || vec![&SPEC],
        |_b| Ok(SPEC.boxed(Stateless(TelemetryParser))),
    )
};

#[cfg(test)]
mod tests;
