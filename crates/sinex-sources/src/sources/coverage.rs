//! Source reader outcomes stored as JSON-line materials.
use serde_json::{Map, Value, json};
use sinex_model::{
    Class, InputRef,
    event_types::coverage::{CoverageState, SourceCoverage},
};
use sinex_source_core::{
    DeclaredSource, Expectation, Framer, Intake, RecordContext, RecordError, RecordResult,
    SourceSpec, Stateless, StatelessParser,
    discovery::DiscoverySpec,
    drivers::{
        Acquired,
        export_archive::{Framing, frame_lines},
    },
};

pub const OBSERVATION: SourceSpec = SourceSpec {
    name: "source.observation",
    intake: Intake::Request,
    expect: Expectation::OnDemand,
    purpose: "source read outcomes and coverage observations",
    parser: "source-observation",
    event_types: &["source.coverage"],
    framer: Framer::export(frame_lines, Framing::Lines),
    ..SourceSpec::of_class(Class::Open)
};

pub struct ObservationParser;
impl StatelessParser for ObservationParser {
    type Record<'a> = Map<String, Value>;
    type Payload = SourceCoverage;

    fn parse(
        &self,
        record: &Map<String, Value>,
        context: &RecordContext<'_>,
    ) -> Result<Vec<SourceCoverage>, RecordError> {
        let observation: SourceCoverage =
            serde_json::from_value(Value::Object(record.clone())).record("invalid record")?;
        if observation.observed_source.is_empty()
            || observation.binding.is_empty()
            || observation.started_at > observation.ended_at
            || context.manifest.detail("host").as_str() != Some(observation.host.as_str())
            || (observation.state == CoverageState::Missing && observation.reason.is_none())
            || (observation.state == CoverageState::Observed && observation.failures != 0)
        {
            return Err(RecordError::new("invalid source coverage observation"));
        }
        Ok(vec![observation])
    }
}

pub fn observation_source() -> DeclaredSource<Stateless<ObservationParser>> {
    DeclaredSource {
        spec: OBSERVATION,
        parser: Stateless(ObservationParser),
    }
}

pub fn observation_material(observation: SourceCoverage) -> Acquired {
    let at = observation.ended_at;
    super::request::material(
        InputRef {
            kind: "source-observation".into(),
            locator: observation.binding.clone(),
            host: observation.host.clone(),
        },
        at,
        json!({
            "path": "source-observation",
            "host": observation.host,
            "read_at_ns": super::request::order(at),
            "media_type": "application/x-sinex-source-observation",
        }),
        [observation],
    )
}

input_format! { pub FORMAT = "source-observation" {
    specs: [OBSERVATION], parser: |_b| Stateless(ObservationParser),
    discovery: DiscoverySpec::DEFAULT,
    plan: none, reader: none,
} }

#[cfg(test)]
mod tests;
