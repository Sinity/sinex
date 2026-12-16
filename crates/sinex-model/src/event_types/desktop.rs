//! The desktop: windows, workspaces and monitors as a compositor reports them
//! live, and ActivityWatch's watcher spans. A focus change is the same event
//! whichever compositor saw it, so the types name what happened, not the
//! program that said so.
//!
//! Live streams carry no record IDs; each received line is its own record
//! location, and a later reading of that location is a repeat. The time is
//! when Sinex received the line.
use crate::Timestamp;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// A window took keyboard focus.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "window.focused", key = location, replace = repeat, time = received_at, quality = captured)]
pub struct WindowFocused {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    pub received_at: Timestamp,
    /// The compositor's window address; `None` when only class and title were
    /// reported before the next event arrived.
    pub window: Option<String>,
    pub class: Option<String>,
    pub title: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "window.opened", key = location, replace = repeat, time = received_at, quality = captured)]
pub struct WindowOpened {
    pub received_at: Timestamp,
    pub window: String,
    pub workspace_id: Option<i64>,
    pub workspace_name: String,
    pub class: String,
    pub title: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "window.closed", key = location, replace = repeat, time = received_at, quality = captured)]
pub struct WindowClosed {
    pub received_at: Timestamp,
    pub window: String,
}

/// A window moved to another workspace.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "window.moved", key = location, replace = repeat, time = received_at, quality = captured)]
pub struct WindowMoved {
    pub received_at: Timestamp,
    pub window: String,
    pub workspace_id: Option<i64>,
    pub workspace_name: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "window.title_changed", key = location, replace = repeat, time = received_at, quality = captured)]
pub struct WindowTitleChanged {
    pub received_at: Timestamp,
    pub window: String,
    pub title: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "workspace.switched", key = location, replace = repeat, time = received_at, quality = captured)]
pub struct WorkspaceSwitched {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    pub received_at: Timestamp,
    pub workspace_id: Option<i64>,
    pub workspace_name: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "monitor.focused", key = location, replace = repeat, time = received_at, quality = captured)]
pub struct MonitorFocused {
    pub received_at: Timestamp,
    pub monitor: String,
    pub workspace_name: String,
}

/// A compositor event Sinex has no type for yet, kept whole.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "desktop.other", key = location, replace = repeat, time = received_at, quality = captured)]
pub struct DesktopOther {
    pub received_at: Timestamp,
    pub name: String,
    pub data: String,
}

/// One row of ActivityWatch's window watcher. Heartbeats revise the row in
/// place. The database generation and row identify the native observation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 3, type = "window.row", key = ["database_generation", "bucket", "row"], replace = newer, time = started_at, quality = intrinsic)]
pub struct WindowRow {
    pub scope: Option<String>,
    pub host: Option<String>,
    pub database_generation: String,
    pub bucket: String,
    pub row: i64,
    pub subject: String,
    pub started_at: Timestamp,
    pub ended_at: Timestamp,
    pub app: String,
    /// Unknown when the watcher wrote none; an empty title is kept as empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

/// Adjacent window rows with the same app and corrected title.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 4, type = "window.span", key = ["database_generation", "bucket", "span_id"], replace = newer, time = started_at, quality = intrinsic)]
pub struct WindowSpan {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(default)]
    pub database_generation: Option<String>,
    pub bucket: String,
    /// The row ID of the first ActivityWatch event in this span.
    pub span_id: i64,
    pub started_at: Timestamp,
    pub ended_at: Timestamp,
    pub app: String,
    /// The title with animation glyphs removed (see the ActivityWatch source);
    /// unknown when the rows had none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// How many ActivityWatch events this span combines.
    pub merged: u32,
}

/// ActivityWatch's AFK watcher: whether the operator was at the machine.
/// The database generation and row identify the native observation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 4, type = "presence.span", key = ["database_generation", "bucket", "row"], replace = newer, time = started_at, quality = intrinsic)]
pub struct PresenceSpan {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    pub database_generation: String,
    pub bucket: String,
    pub row: i64,
    pub started_at: Timestamp,
    pub ended_at: Timestamp,
    /// `afk` or `not-afk`, as reported; unknown when the watcher wrote none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
}

/// Presence reconciled from physical input, recorded acts and absence boundaries.
/// AFK reports remain separate observations, including when contradicted.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 3, type = "presence.interval", key = ["scope", "started_at"], replace = newer, time = started_at, quality = intrinsic)]
pub struct PresenceInterval {
    pub scope: String,
    pub day: String,
    pub started_at: Timestamp,
    pub ended_at: Timestamp,
    pub state: String,
    pub method: String,
    pub support: Vec<super::activity::CitedReading>,
    pub claims: Vec<String>,
    pub contradictions: Vec<String>,
    pub profile: String,
}

/// An ActivityWatch event from a watcher Sinex has no type for yet, kept whole.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 3, type = "activitywatch.other", key = ["database_generation", "bucket", "row"], replace = newer, time = started_at, quality = intrinsic)]
pub struct ActivityWatchOther {
    pub database_generation: String,
    pub bucket: String,
    pub row: i64,
    pub started_at: Timestamp,
    pub ended_at: Timestamp,
    pub data: serde_json::Value,
}

/// ActivityWatch's browser watcher: the active tab over a span.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 4, type = "browser.tab_active", key = ["database_generation", "bucket", "row"], replace = newer, time = started_at, quality = intrinsic)]
pub struct BrowserTabActive {
    pub database_generation: String,
    pub bucket: String,
    pub row: i64,
    pub started_at: Timestamp,
    pub ended_at: Timestamp,
    pub browser: String,
    /// Unknown when the watcher wrote none, as aw-android rows do.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub incognito: Option<bool>,
    pub audible: Option<bool>,
    pub tab_count: Option<i64>,
}

/// One sample of a window-sampling tracker (arbtt): every open window, which
/// one was active, and how long input had been idle, taken every `rate_ms`.
/// The sample's place in the log is its identity.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "window.sampled", key = location, replace = repeat, time = sampled_at, quality = intrinsic)]
pub struct WindowSampled {
    pub sampled_at: Timestamp,
    /// The sampling interval the tracker recorded.
    pub rate_ms: i64,
    /// Milliseconds since the last keyboard or mouse input.
    pub idle_ms: i64,
    /// The active window's title and program, when one was active.
    pub active_title: Option<String>,
    pub active_program: Option<String>,
    pub desktop: Option<String>,
    pub windows: Vec<SampledWindow>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SampledWindow {
    pub active: bool,
    pub title: String,
    pub program: String,
}

/// Seconds attributed to a domain on one civil day by a usage export. The
/// source supplies no zone, so the civil day does not identify an instant.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "domain.usage", key = ["day", "domain"], replace = newer)]
pub struct DomainUsage {
    pub day: String,
    pub domain: String,
    pub seconds: u64,
}
