//! Typed requests for the declaration, saved-question, completion and
//! input-discovery reads. Each is one operation of the shared table.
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
