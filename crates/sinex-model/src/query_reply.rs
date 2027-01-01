//! Query pages carried by every client, independent of database execution.
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

/// Whether this observation still holds file bytes. A later acquisition
/// of the same digest has its own custody and its own release, if any.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct FileCustody {
    pub stored: bool,
    pub release_operation: Option<crate::OperationId>,
}

impl FileCustody {
    pub fn new(stored: bool, release_operation: Option<crate::OperationId>) -> Self {
        Self {
            stored: stored && release_operation.is_none(),
            release_operation,
        }
    }
}

/// A bound question before any event access. A data-dependent selection
/// states what must be resolved before SQL can be produced.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct Explanation {
    pub zone: String,
    pub day_start: String,
    pub now: String,
    pub from: Option<String>,
    pub until: Option<String>,
    pub relation: String,
    pub fields: Vec<String>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub units: std::collections::BTreeMap<String, String>,
    pub read_as: String,
    pub statement: Option<String>,
    pub lookup: Option<String>,
    pub classification: SelectionKind,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SelectionKind {
    Query,
    Search,
    Saved,
    Recall,
    Walk,
}

/// An outer row's half-open interval in a window join.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct QueryWindow {
    pub from: crate::Timestamp,
    pub until: crate::Timestamp,
}

/// One page of an answer.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct QueryPage {
    pub table: String,
    pub query: String,
    pub read_as: String,
    pub resolved: ResolvedRead,
    pub columns: Vec<String>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub units: std::collections::BTreeMap<String, String>,
    pub rows: Vec<Json>,
    /// Rows in the whole answer when `total_exact`; otherwise at least this
    /// many. An exact total is counted only on request ([`QueryPage`] readers
    /// ask with the page's `total` flag) or when the rows read so far are the
    /// whole answer.
    pub total: i64,
    #[serde(default = "exact")]
    pub total_exact: bool,
    pub page: QueryPageInfo,
    /// What a recall found per source, and which sources had no data.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recall: Option<Json>,
    /// What Sinex knows of the capture of each source the answer read, over
    /// its span: present on a query over events whose time has a finite span.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coverage: Option<CoverageFacet>,
}

/// Recorded counts that differ between two explicitly selected sources.
/// A missing count means no reading was observed, not proof of an empty hour.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct HourDifference {
    pub hour: String,
    pub readings: std::collections::BTreeMap<String, Option<i64>>,
}

/// The coverage of a timed answer, hour by UTC hour of event time. Each hour
/// of a source is `captured` (Sinex holds a reading of the answer's kinds
/// from it), else a recorded `gap`, else `empty` (the source was live through
/// the whole hour and had nothing to capture), else `unknown` (no evidence
/// either way). An hour with nothing is never reported as zero events
/// unless the source is known to have been live.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct CoverageFacet {
    pub from: String,
    pub to: String,
    /// The commit position through which the coverage read model has taken
    /// in readings. Below the answer's position, readings admitted since
    /// may be missing from the captured hours.
    pub through: i64,
    /// A count over this span is only a lower bound: some source was not
    /// known live over all of it, or the hourly consumer is behind.
    pub lower_bound: bool,
    pub sources: Vec<SourceCoverageFacet>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct SourceCoverageFacet {
    pub source: String,
    /// A recall with no selected rows for this source can explain why.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub absence: Option<Absence>,
    /// The UTC hours the span touches.
    pub hours: u64,
    pub captured_hours: u64,
    pub empty_hours: u64,
    pub gap_hours: u64,
    pub unknown_hours: u64,
    /// The share of the span the source is known to have been live for,
    /// outside its recorded gaps.
    pub covered_fraction: f64,
    /// The recorded capture gaps that overlap the span, with the bounds their
    /// streams knew (`None`: unknown) and their reasons.
    pub gaps: Vec<RecordedGap>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct Absence {
    pub state: WindowCoverage,
    pub reason: String,
}

/// The answer for one interval. The stored source.coverage state describes
/// an individual read, which cannot by itself establish a quiet interval.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum WindowCoverage {
    Quiet,
    Gap,
    OutsideSpan,
    Excluded,
    Unavailable,
    NotYet,
    Unknown,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct RecordedGap {
    pub from: Option<String>,
    pub to: Option<String>,
    pub reason: String,
}

/// What the query used: `now`, the zone, the day start and the commit
/// position it read at.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct ResolvedRead {
    pub now: String,
    pub zone: String,
    pub day_start: String,
    pub commit_seq: i64,
}

fn exact() -> bool {
    true
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
pub struct QueryPageInfo {
    pub size: u64,
    /// `None` on the last page.
    pub cursor: Option<String>,
}

/// Follow ancestors, descendants or both branches from one reading.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TraceDirection {
    #[default]
    Up,
    Down,
    Both,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Trace {
    pub direction: TraceDirection,
    pub depth: Option<u64>,
}

/// A reading's shortest path relative to the trace root.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TraceLink {
    Root,
    Up,
    Down,
    Both,
}
