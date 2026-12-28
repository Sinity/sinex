//! Account exports: activity an online account recorded about the operator
//! (Google My Activity, YouTube history), and what the operator kept there
//! (Keep notes, Tasks, purchases, calendars).
use crate::Timestamp;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// One entry of an account's activity log (Google My Activity): a search, a
/// visit, an app action. The instant is the identity across exports: each
/// export writes its times in the zone of the export day, and restates titles,
/// so neither the time text nor the title can be.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "action.recorded",
    key = ["service", "at", "title_url", "unlinked_text"],
    replace = newer,
    time = at,
    quality = intrinsic
)]
pub struct ActionRecorded {
    /// The service heading the entry: `Search`, `Chrome`, `Maps`.
    pub service: String,
    pub at: Timestamp,
    /// The words before the link (`Searched for`, `Visited`); a field, never
    /// part of the identity, since Google rewords it between exports.
    pub verb: Option<String>,
    /// The linked text, or the whole first line when nothing is linked.
    pub title: String,
    pub title_url: Option<String>,
    /// For an entry without a link, its first line; the identity then rests
    /// on it beside the instant, so two unlinked actions in one second stay
    /// apart.
    pub unlinked_text: Option<String>,
    /// Lines between the title and the time.
    pub lines: Vec<String>,
    pub products: Vec<String>,
    pub locations: Vec<String>,
    pub details: Vec<String>,
    /// The time zone label the export printed (`UTC`, `CEST`); the export
    /// day's zone, kept for reference.
    pub zone_label: String,
}

/// A video watched on a video service (YouTube watch history).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "video.watched",
    key = ["service", "video_id", "watched_at"],
    replace = newer,
    time = watched_at,
    quality = intrinsic,
    keep_known = ["title", "channel", "channel_url"]
)]
pub struct VideoWatched {
    pub service: String,
    /// `None` when the entry links no video: a removed video Google lists
    /// without a link, or a link to something other than a video.
    pub video_id: Option<String>,
    pub watched_at: Timestamp,
    pub url: Option<String>,
    /// `None` when the export names no title: the video is gone and Google
    /// writes `Watched <url>`. A later export that drops a title an earlier
    /// one had does not erase it (`keep_known`).
    pub title: Option<String>,
    pub channel: Option<String>,
    pub channel_url: Option<String>,
    pub products: Vec<String>,
    pub details: Vec<String>,
}

/// A search on a video service (YouTube search history).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "video.searched",
    key = ["service", "searched_at", "query"],
    replace = newer,
    time = searched_at,
    quality = intrinsic
)]
pub struct VideoSearched {
    pub service: String,
    pub searched_at: Timestamp,
    pub query: String,
    pub url: Option<String>,
    pub products: Vec<String>,
}

/// A note kept in a notes service (Google Keep). Keep writes no note ID and
/// names files after titles, so the creation time is the identity; a later
/// edit is a newer reading.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 3, type = "note.observed",
    key = ["service", "created_at"],
    replace = newer,
    time = created_at,
    quality = intrinsic,
    removed_if = trashed
)]
pub struct NoteObserved {
    pub service: String,
    pub created_at: Timestamp,
    pub edited_at: Option<Timestamp>,
    pub title: Option<String>,
    pub text: Option<String>,
    /// Checklist items, in order.
    pub items: Vec<NoteItem>,
    pub labels: Vec<String>,
    pub color: Option<String>,
    pub pinned: Option<bool>,
    pub archived: Option<bool>,
    /// In the service's trash: removed at the source.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub trashed: bool,
    /// When it went to the trash, where the service says; unknown otherwise.
    pub trashed_at: Option<Timestamp>,
    /// Attached files, by the name Takeout wrote them under.
    pub attachments: Vec<String>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct NoteItem {
    pub text: String,
    pub checked: bool,
}

/// A task in a task list (Google Tasks, Taskwarrior, a Beads store),
/// identified by the service's own ID; a later reading (a later export, a
/// changed issue) replaces it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 4, type = "task.revised",
    key = ["service", "task_id"],
    replace = newer,
    time = created_at,
    quality = intrinsic,
    removed_if = deleted
)]
pub struct TaskRevised {
    pub service: String,
    pub task_id: String,
    pub list_id: String,
    pub list_title: Option<String>,
    pub title: Option<String>,
    pub notes: Option<String>,
    pub status: Option<String>,
    pub parent: Option<String>,
    pub created_at: Option<Timestamp>,
    pub updated_at: Option<Timestamp>,
    pub due: Option<String>,
    pub completed_at: Option<Timestamp>,
    /// Deleted in the service: removed at the source.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deleted: bool,
    /// When it was deleted, where the service says; unknown otherwise.
    pub deleted_at: Option<Timestamp>,
    /// The priority as the service writes it (`0` to `4` in Beads, `H`, `M`
    /// or `L` in Taskwarrior).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<String>,
    /// Labels or tags.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee: Option<String>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

/// An order, install, library item or purchase an account store recorded
/// (Google Play, Purchases). The time is the wrapped item's own field.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "purchase.observed",
    key = ["service", "record_kind", "native_id"],
    replace = newer,
    time = at,
    quality = intrinsic
)]
pub struct PurchaseObserved {
    pub service: String,
    /// The wrapper the item came in: `orderHistory`, `install`,
    /// `purchaseHistory`, `libraryDoc`.
    pub record_kind: String,
    /// The provider's ID, or a hash of the item when it has none.
    pub native_id: String,
    pub at: Option<Timestamp>,
    pub title: Option<String>,
    pub item: Value,
}

/// One event of a calendar (RFC 5545 `VEVENT`), from an export or a calendar
/// API. A repeating series is one event with its rule; a changed instance is
/// its own event with a recurrence ID. Expanding a rule into its instances is
/// a derivation (`calendar.instance`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 5, type = "calendar.event",
    key = ["calendar", "uid", "recurrence_id"],
    replace = newer,
    time = start,
    quality = intrinsic,
    removed_if = cancelled
)]
pub struct CalendarEvent {
    /// The calendar it belongs to: its own ID (`X-WR-RELCALID`), else its
    /// name (`X-WR-CALNAME`), else the export file's name when the calendar
    /// names itself nowhere.
    pub calendar: String,
    /// The calendar's display name (`X-WR-CALNAME`), when it gives one.
    #[serde(default)]
    pub calendar_name: Option<String>,
    pub uid: String,
    /// For one changed instance of a series, the start the series gives it,
    /// as written.
    pub recurrence_id: Option<String>,
    pub summary: Option<String>,
    pub description: Option<String>,
    pub location: Option<String>,
    pub start: Option<Timestamp>,
    pub end: Option<Timestamp>,
    /// A date without a time: the event spans whole days.
    pub all_day: bool,
    /// The zone the times were written in (`Europe/Warsaw`, `UTC`), or
    /// `floating` for local times the export ties to no zone, read in the
    /// configured zone.
    pub zone: String,
    /// The zone floating times and whole days were read in (the binding's
    /// configured zone); `None` in readings made before it was recorded.
    #[serde(default)]
    pub local_zone: Option<String>,
    pub status: Option<String>,
    pub rrule: Option<String>,
    /// `EXDATE` values, as written.
    pub exdates: Vec<String>,
    /// The instant `recurrence_id` names, read in its zone.
    #[serde(default)]
    pub recurrence_start: Option<Timestamp>,
    /// The starts `EXDATE` takes out of the series, read in their zone.
    #[serde(default)]
    pub excluded_starts: Vec<Timestamp>,
    /// The starts `RDATE` adds to the series, read in their zone.
    #[serde(default)]
    pub added_starts: Vec<Timestamp>,
    pub organizer: Option<String>,
    pub attendees: Vec<String>,
    pub created_at: Option<Timestamp>,
    pub last_modified: Option<Timestamp>,
    pub sequence: Option<i64>,
    /// The status is `CANCELLED`: removed at the source.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cancelled: bool,
    /// When it was cancelled, where the source says; unknown otherwise (an
    /// iCalendar export gives no such time).
    pub cancelled_at: Option<Timestamp>,
    /// Properties not modelled above, by name, as written.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

/// One dated instance of a calendar event: each start a repeating event's
/// rule gives, with a changed instance's own times and text when the calendar
/// holds one, or the single instance of an event that does not repeat. Derived
/// from the series' `calendar.event` readings, which it names as parents; a
/// calendar entry is a plan, not evidence that it happened.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2,
    type = "calendar.instance",
    key = ["calendar", "uid", "series_start"],
    replace = newer,
    time = start,
    quality = intrinsic
)]
pub struct CalendarInstance {
    pub calendar: String,
    pub uid: String,
    /// The start the series gives this instance (its recurrence ID); for an
    /// event that does not repeat, its start.
    pub series_start: Timestamp,
    pub start: Timestamp,
    pub end: Option<Timestamp>,
    pub all_day: bool,
    pub summary: Option<String>,
    pub location: Option<String>,
    pub status: Option<String>,
    /// Whether the calendar holds a changed version of this instance.
    pub changed: bool,
    /// Why the series' rule was not expanded, when it was not; the series
    /// then gives only its first start and its `RDATE` starts.
    pub rule_not_expanded: Option<String>,
}

pub mod record;
pub use record::AccountRow;

/// A location fix an account recorded (Google Location History): where the
/// device was, how sure it was, and what it thought the operator was doing.
/// The device and the instant identify it across exports.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "location.sample",
    key = ["provider", "device", "at"],
    replace = newer,
    time = at,
    quality = intrinsic
)]
pub struct LocationSample {
    pub provider: String,
    /// The export's device tag; `None` in older exports, which carry none.
    pub device: Option<String>,
    pub at: Timestamp,
    pub latitude: f64,
    pub longitude: f64,
    /// Meters, as the provider reported it.
    pub accuracy_m: Option<f64>,
    pub altitude_m: Option<f64>,
    pub velocity_mps: Option<f64>,
    pub heading_deg: Option<f64>,
    /// Activity guesses with their confidences, as exported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity: Option<Value>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

/// A service access reported by Google. Several identical rows may share a
/// second. Record position preserves their multiplicity within each export.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 1, type = "service.accessed",
    key = location, replace = repeat, time = at, quality = intrinsic
)]
pub struct ServiceAccessed {
    pub gaia_id: String,
    pub at: Timestamp,
    pub ip: Option<String>,
    pub proxied_host_ip: Option<String>,
    pub non_routable: Option<bool>,
    pub country: Option<String>,
    pub region: Option<String>,
    pub city: Option<String>,
    pub user_agent: Option<String>,
    pub product: Option<String>,
    pub sub_product: Option<String>,
    pub activity_type: Option<String>,
    pub gmail_channel: Option<String>,
}

/// A device in the same export. Google supplies neither an observation
/// time nor a device identifier shared with individual service accesses.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 1, type = "account.device", key = location, replace = repeat)]
pub struct AccountDevice {
    pub gaia_id: String,
    pub device_type: Option<String>,
    pub brand: Option<String>,
    pub marketing_name: Option<String>,
    pub os: Option<String>,
    pub os_version: Option<String>,
    pub model: Option<String>,
    pub name: Option<String>,
    /// Free text, sometimes multiple lines.
    pub last_location: Option<String>,
}
