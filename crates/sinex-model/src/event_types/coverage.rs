//! Source read outcomes whose stored bytes can parent derived coverage.
use crate::Timestamp;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Discovery can clear an obsolete failure without polling the provider.
/// This exact stored bound distinguishes that boundary from a successful read.
pub const DISCOVERY_ONLY: &str = "discovery; no read attempt";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CoverageState {
    Observed,
    Partial,
    RecordedUnknownCoverage,
    Missing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CoverageCompleteness {
    Complete,
    Sample,
    Unknown,
}

/// The current read state of one binding on one host: a newer reading
/// replaces it when the state or its reason changes. A successful read proves
/// access, including when the input was unchanged; it establishes temporal
/// coverage only when the source declares its bounds.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 3, type = "source.coverage", key = ["binding", "host"], replace = newer, time = ended_at, quality = captured)]
pub struct SourceCoverage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_run: Option<crate::RunId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_class: Option<crate::Class>,
    pub observed_source: String,
    pub binding: String,
    pub host: String,
    pub started_at: Timestamp,
    pub ended_at: Timestamp,
    pub state: CoverageState,
    pub reason: Option<String>,
    pub completeness: CoverageCompleteness,
    pub bounded_by: String,
    pub events: u64,
    pub failures: u64,
}
