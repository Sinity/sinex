//! Typed requests for the declaration, saved-question, completion and
//! coverage and input-discovery reads. Each is one operation of the shared table.
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Event kind declarations, or the fields they declare.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Kinds {
    /// One event kind, such as command.executed; every kind when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u64>,
}

/// The caller's visible saved questions: current definitions only, without
/// withheld ones, ordered by name and author.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Saved {}

/// The fields a query prefix can use next.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Complete {
    pub query: String,
}

/// Which inputs this machine has, whether each is captured, and why one is
/// unavailable or excluded.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Discover {
    /// The binding runner's most recent discovery plan instead of a new scan.
    #[serde(default)]
    pub last_plan: bool,
}

/// Source coverage over inclusive logical days.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Coverage {
    pub first: String,
    pub last: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct CoverageReply {
    /// The hourly reading and liveness evidence used by timed event queries.
    pub coverage: sinex_model::query_reply::CoverageFacet,
    pub day_setting: String,
    pub gaps: Vec<Gap>,
    /// Present for a comparison of two distinct requested sources.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub differences: Option<Vec<sinex_model::query_reply::HourDifference>>,
}

/// A recorded gap retains unknown bounds. Inferred stretches without
/// evidence of temporal coverage are unknown, not observed outages.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Gap {
    pub source: String,
    pub from: Option<String>,
    pub to: Option<String>,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// A decoded page of the selected material. Offsets count original bytes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct MaterialPage {
    /// The original source and parser are disclosed only to a granted producer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub descriptor: Option<Box<crate::MaterialFrame>>,
    pub material: sinex_model::MaterialId,
    pub offset: u64,
    pub bytes: Vec<u8>,
    /// Exclusive end of the requested range.
    pub end: u64,
    pub next_offset: Option<u64>,
}
