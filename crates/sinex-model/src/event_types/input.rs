//! Keyboard and pointer input as the input logger (scribe-tap) wrote it: one
//! event per logged record, pointer motion included.
//!
//! The logger's records have no IDs. A record is identified by its logger
//! session, its times, what it reports and `n`, its number among
//! records of that session identical in all of those (a mouse writes many
//! equal motion records within one millisecond). The parser numbers records in
//! file order, so a re-read from the start numbers them the same way and is a
//! repeat.
use crate::Timestamp;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// A key went down, or repeated while held.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2,
    type = "key.pressed",
    key = ["session", "logged_at", "kernel_at", "key", "value", "n"],
    replace = repeat,
    time = [kernel_at, logged_at],
    quality = captured
)]
pub struct KeyPressed {
    /// The logger process that wrote the record, one per input device.
    #[event(class = guarded)]
    pub session: String,
    /// When the logger wrote the record (milliseconds).
    #[event(class = guarded)]
    pub logged_at: Timestamp,
    /// The kernel's time of the key event (microseconds): the keystroke's own
    /// timing. Older logs do not have it. The logger's time can trail it by
    /// seconds when the pipeline backs up.
    #[event(class = guarded)]
    pub kernel_at: Option<Timestamp>,
    /// The key's name as the logger wrote it (`KEY_A`, or `KEY_106` when it
    /// had no name for the code).
    #[event(class = guarded)]
    pub key: String,
    /// The kernel's key code; absent in older logs.
    #[event(class = guarded)]
    pub code: Option<u16>,
    /// The kernel's value: 1 pressed, 2 repeated while held; absent in older
    /// logs, which logged presses only.
    #[event(class = guarded)]
    pub value: Option<i32>,
    /// Whether the key changed the logger's typed-text buffer.
    #[event(class = guarded)]
    pub changed: Option<bool>,
    /// The clipboard text the logger read when the key was a paste.
    #[event(class = guarded)]
    pub clipboard: Option<String>,
    /// The focused window, as older logs recorded it.
    #[event(class = guarded)]
    pub window: Option<String>,
    #[event(class = guarded)]
    pub n: u32,
    /// Fields this parser does not know yet, kept by name.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    #[event(class = guarded)]
    pub extra: Map<String, Value>,
}

/// A key went up.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2,
    type = "key.released",
    key = ["session", "logged_at", "kernel_at", "key", "value", "n"],
    replace = repeat,
    time = [kernel_at, logged_at],
    quality = captured
)]
pub struct KeyReleased {
    #[event(class = guarded)]
    pub session: String,
    #[event(class = guarded)]
    pub logged_at: Timestamp,
    /// The kernel's time of the key event; see [`KeyPressed::kernel_at`].
    #[event(class = guarded)]
    pub kernel_at: Option<Timestamp>,
    #[event(class = guarded)]
    pub key: String,
    #[event(class = guarded)]
    pub code: Option<u16>,
    #[event(class = guarded)]
    pub value: Option<i32>,
    #[event(class = guarded)]
    pub changed: Option<bool>,
    #[event(class = guarded)]
    pub n: u32,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    #[event(class = guarded)]
    pub extra: Map<String, Value>,
}

/// A pointer button went down or up. The logger records no kernel time for
/// pointer records, so the time is the logger's.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2,
    type = "pointer.button",
    key = ["session", "logged_at", "button", "pressed", "n"],
    replace = repeat,
    time = logged_at,
    quality = captured
)]
pub struct PointerButton {
    #[event(class = guarded)]
    pub session: String,
    #[event(class = guarded)]
    pub logged_at: Timestamp,
    /// `BTN_LEFT`, `BTN_RIGHT`, `BTN_SIDE`…
    #[event(class = guarded)]
    pub button: String,
    #[event(class = guarded)]
    pub pressed: bool,
    /// The kernel's value as logged (1 down, 0 up).
    #[event(class = guarded)]
    pub value: i64,
    #[event(class = guarded)]
    pub n: u32,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    #[event(class = guarded)]
    pub extra: Map<String, Value>,
}

/// The pointer moved along one axis: a relative step (`REL_X`, `REL_Y`) or an
/// absolute position (`ABS_X`, a tablet's).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2,
    type = "pointer.moved",
    key = ["session", "logged_at", "axis", "value", "n"],
    replace = repeat,
    time = logged_at,
    quality = captured
)]
pub struct PointerMoved {
    #[event(class = guarded)]
    pub session: String,
    #[event(class = guarded)]
    pub logged_at: Timestamp,
    #[event(class = guarded)]
    pub axis: String,
    /// The step (relative axes) or the position (absolute axes).
    #[event(class = guarded)]
    pub value: i64,
    #[event(class = guarded)]
    pub absolute: bool,
    #[event(class = guarded)]
    pub n: u32,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    #[event(class = guarded)]
    pub extra: Map<String, Value>,
}

/// A scroll wheel turned: `REL_WHEEL` and `REL_HWHEEL` in detents,
/// `REL_WHEEL_HI_RES` and `REL_HWHEEL_HI_RES` in 1/120 of one.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2,
    type = "pointer.scrolled",
    key = ["session", "logged_at", "axis", "value", "n"],
    replace = repeat,
    time = logged_at,
    quality = captured
)]
pub struct PointerScrolled {
    #[event(class = guarded)]
    pub session: String,
    #[event(class = guarded)]
    pub logged_at: Timestamp,
    #[event(class = guarded)]
    pub axis: String,
    #[event(class = guarded)]
    pub value: i64,
    #[event(class = guarded)]
    pub n: u32,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    #[event(class = guarded)]
    pub extra: Map<String, Value>,
}

/// A record about the logger itself (`start`, `stop`, a `focus` change in
/// older logs, a typed-text `snapshot`), or one of a kind this parser has no
/// type for, with its fields as written.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2,
    type = "input.logger",
    key = ["session", "logged_at", "event", "n"],
    replace = repeat,
    time = logged_at,
    quality = captured
)]
pub struct InputLogger {
    #[event(class = guarded)]
    pub session: String,
    #[event(class = guarded)]
    pub logged_at: Timestamp,
    /// The record's `event` as written.
    #[event(class = guarded)]
    pub event: String,
    #[event(class = guarded)]
    pub n: u32,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    #[event(class = guarded)]
    pub fields: Map<String, Value>,
}
