//! What the operator's graphical session reports live: desktop notifications,
//! the clipboard, media players, the editor and the terminal, screen and audio
//! segments. Like the compositor's events, these exist only while they happen;
//! each received record is its own record location and a later reading of it
//! is a repeat. The time is when Sinex received the record.
use crate::Timestamp;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// The program that observed a record, independent of the ingress producer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CaptureProgram {
    Sinex,
    Sinnix,
}

/// The hints that hold an image as raw pixels: `image-data`, and the two
/// names earlier versions of the notification specification gave it.
const IMAGE_HINTS: [&str; 3] = ["image-data", "image_data", "icon_data"];

/// Replace each raw image hint, `(width, height, rowstride, has_alpha,
/// bits_per_sample, channels, pixel bytes)`, by its description and the
/// number of pixel bytes. A megabyte of pixels written as a JSON array of
/// numbers is not something a reading's payload should hold: the stored
/// record keeps them, at the reading's location. A hint of another shape is
/// left as sent.
pub fn describe_image_hints(hints: &mut Map<String, Value>) {
    for name in IMAGE_HINTS {
        let Some(Value::Array(image)) = hints.get(name) else {
            continue;
        };
        let [
            width,
            height,
            rowstride,
            has_alpha,
            bits_per_sample,
            channels,
            Value::Array(pixels),
        ] = image.as_slice()
        else {
            continue;
        };
        let described = serde_json::json!({
            "width": width,
            "height": height,
            "rowstride": rowstride,
            "has_alpha": has_alpha,
            "bits_per_sample": bits_per_sample,
            "channels": channels,
            "pixel_bytes": pixels.len(),
        });
        hints.insert(name.into(), described);
    }
}

/// A desktop notification was asked for (`org.freedesktop.Notifications.Notify`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 3, type = "notification.shown", key = location, key_when_nonempty(field = bus_message, fields = ["bus_message"]), replace = repeat, time = received_at, quality = captured)]
pub struct NotificationShown {
    /// Capture UUID and sequence of the originating bus packet, when derived.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bus_message: Option<String>,
    pub captured_by: CaptureProgram,
    pub received_at: Timestamp,
    /// The application name the sender gave.
    pub app: String,
    pub summary: String,
    pub body: String,
    pub icon: Option<String>,
    /// A server ID supplied by the source. For bus captures the reply is
    /// a separate `notification.reply` reading citing its own packet.
    #[serde(default)]
    pub notification_id: Option<u32>,
    /// The notification this one replaces, when the sender gave one.
    pub replaces_id: Option<u32>,
    /// Action identifiers and labels, in the order sent.
    pub actions: Vec<String>,
    /// Hints the sender attached (urgency, category, desktop entry…), as sent.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub hints: Map<String, Value>,
    /// How long the sender asked it to stay, in milliseconds (`-1`: the
    /// server decides, `0`: until dismissed).
    pub expire_timeout_ms: i32,
    /// The sender's unique bus name.
    pub sender: String,
    /// Fields the capture wrote that this type does not name, kept by name.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

/// A notification closed (`NotificationClosed`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 3, type = "notification.closed", key = location, key_when_nonempty(field = bus_message, fields = ["bus_message"]), replace = repeat, time = received_at, quality = captured)]
pub struct NotificationClosed {
    /// Capture UUID and sequence of the originating bus packet, when derived.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bus_message: Option<String>,
    pub received_at: Timestamp,
    pub notification_id: u32,
    /// `expired`, `dismissed`, `closed` (by the sender) or `undefined`.
    pub reason: String,
}

/// The operator picked one of a notification's actions (`ActionInvoked`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 3, type = "notification.action", key = location, key_when_nonempty(field = bus_message, fields = ["bus_message"]), replace = repeat, time = received_at, quality = captured)]
pub struct NotificationAction {
    /// Capture UUID and sequence of the originating bus packet, when derived.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bus_message: Option<String>,
    pub received_at: Timestamp,
    pub notification_id: u32,
    pub action: String,
}

/// The clipboard or the primary selection changed.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 3, type = "clipboard.copied", key = location, replace = repeat, time = received_at, quality = captured)]
pub struct ClipboardCopied {
    pub captured_by: CaptureProgram,
    pub received_at: Timestamp,
    /// `clipboard` or `primary`.
    pub selection: String,
    /// The types the owner offered, in its order; `None` when the capture
    /// did not record them.
    pub mime_types: Option<Vec<String>>,
    /// The type whose content was read.
    pub mime_type: Option<String>,
    /// The content when it is text; binary content stays in the stored bytes.
    pub text: Option<String>,
    pub bytes: Option<u64>,
    /// BLAKE3 of the content, so a repeated copy can be recognized.
    pub content_hash: Option<String>,
    /// SHA-256 of the content, when the capture recorded that hash instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// The window that held focus when the selection changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<FocusedWindow>,
    /// Where an imported copy came from (a clipboard manager's history),
    /// when it was not seen live.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub imported_from: Option<String>,
    /// The owner marked it a secret (a password manager's hint); its content
    /// was not read.
    pub secret: bool,
    /// Fields the capture wrote that this type does not name, kept by name.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

/// A window by its class and title, as the compositor reported them.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FocusedWindow {
    pub class: Option<String>,
    pub title: Option<String>,
}

/// A media player's state changed (MPRIS `PropertiesChanged`), or was read
/// when capture started.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 3, type = "player.changed", key = location, key_when_nonempty(field = bus_message, fields = ["bus_message"]), replace = repeat, time = received_at, quality = captured)]
pub struct PlayerChanged {
    /// Capture UUID and sequence of the originating bus packet, when derived.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bus_message: Option<String>,
    pub captured_by: CaptureProgram,
    pub received_at: Timestamp,
    /// The player's well-known name (`org.mpris.MediaPlayer2.spotify`) when
    /// known, else its unique bus name.
    pub player: String,
    /// `Playing`, `Paused` or `Stopped`, when it changed.
    pub status: Option<String>,
    pub title: Option<String>,
    pub artists: Vec<String>,
    pub album: Option<String>,
    pub url: Option<String>,
    pub length_us: Option<i64>,
    /// Where playback was, when the player reported it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position_us: Option<i64>,
    /// `true` when this is the state read at capture start, not a change.
    pub snapshot: bool,
    /// `true` when this is a periodic report while playing, not a change.
    #[serde(default)]
    pub heartbeat: bool,
    /// Every changed property as sent, decoded from D-Bus types.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub properties: Map<String, Value>,
}

/// Something the editor reported (a Neovim autocommand).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "editor.reported", key = location, replace = repeat, time = received_at, quality = captured)]
pub struct EditorReport {
    pub received_at: Timestamp,
    pub editor: String,
    /// The autocommand (`BufEnter`, `BufWritePost`, `VimLeave`…).
    pub event: String,
    pub path: Option<String>,
    pub filetype: Option<String>,
    pub cwd: Option<String>,
    pub pid: Option<u32>,
    /// Any other fields the editor sent.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

/// Something the terminal reported (a kitty watcher callback).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 3, type = "terminal.reported", key = location, replace = repeat, time = received_at, quality = captured)]
pub struct TerminalReport {
    pub received_at: Timestamp,
    pub terminal: String,
    /// The execution token Sinex's shell integration minted for the command
    /// (`cmd_start`, `cmd_end`), when the shell ran the integration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<String>,
    /// `cmd_start`, `cmd_end`, `focus`, `close`, `title`…
    pub event: String,
    pub window_id: Option<i64>,
    pub cwd: Option<String>,
    pub cmdline: Option<String>,
    pub exit_status: Option<i64>,
    pub title: Option<String>,
    /// What the command printed, escape sequences removed (`cmd_end` with
    /// kitty's shell integration).
    pub output: Option<String>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

/// A segment of screen or audio capture: the stored material is the segment
/// itself (an image or an audio file).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "media.segment", key = location, replace = repeat, time = started_at, quality = captured)]
pub struct MediaSegment {
    /// `screen` or `audio`.
    pub kind: String,
    pub started_at: Timestamp,
    pub ended_at: Timestamp,
    pub mime: String,
    pub bytes: u64,
    /// The output (monitor) or audio target captured.
    pub target: Option<String>,
    pub width: Option<u32>,
    pub height: Option<u32>,
    /// Text captured by the accessibility adapter for this same frame. Empty text
    /// is an observed empty result, distinct from unavailable accessibility.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accessibility_text: Option<String>,
}

/// A still of the focused window, taken when what it shows changes (a
/// compositor event, a pause in typing) or at least periodically. The image
/// is its own file, named by `image` and identified by its hash.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "frame.captured", key = location, replace = repeat, time = captured_at, quality = captured)]
pub struct FrameCaptured {
    pub captured_at: Timestamp,
    pub window_class: Option<String>,
    pub window_title: Option<String>,
    pub workspace: Option<String>,
    pub monitor: Option<String>,
    pub x: Option<i64>,
    pub y: Option<i64>,
    pub width: Option<i64>,
    pub height: Option<i64>,
    /// SHA-256 of the image file.
    pub sha256: Option<String>,
    /// What made the capture take it (`hyprland-event`, `idle-pause`,
    /// `periodic-floor`).
    pub trigger: Option<String>,
    /// The image file's path, as the capture wrote it.
    pub image: Option<String>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

/// Text explicitly supplied by nodes of one observed accessibility tree.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "accessibility.text", index_text = words_and_trigram, text_fields = ["text"], key = ["observation"], replace = newer, time = observed_at, quality = captured)]
pub struct AccessibilityText {
    pub observation: String,
    pub observed_at: Timestamp,
    pub host: String,
    pub app: Option<String>,
    pub window: Option<String>,
    /// Zero means no text field was observed, even if the window has a name.
    pub text_nodes: u64,
    pub text: String,
    /// The source marked at least one traversal limit.
    pub truncated: bool,
}

/// Text read from a screen segment by a local OCR engine. Derived from the
/// segment's event; recomputed when the engine version changes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "screen.text", index_text = words_and_trigram, key = ["segment"], replace = newer, time = started_at, quality = captured)]
pub struct ScreenText {
    /// The `media.segment` event this text was read from.
    pub segment: String,
    pub started_at: Timestamp,
    pub engine: String,
    pub text: String,
}

/// A page from browser history, fetched by the forward crawl. The stored
/// material is the response body as received (possibly partial); a later
/// fetch of the same URL is a newer reading, and every attempt stays citable.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 3, type = "page.fetched", key = ["url"], replace = newer, time = fetched_at, quality = captured)]
pub struct PageFetched {
    pub url: String,
    pub final_url: String,
    pub fetched_at: Timestamp,
    pub status: u16,
    pub content_type: Option<String>,
    pub bytes: u64,
    pub title: Option<String>,
    /// What the attempt established: `complete` (a whole response the server
    /// did not ask to retry), `retry` (a whole 429 or 5xx response),
    /// `incomplete` (the body ended early; `bytes` is what arrived),
    /// `unavailable` (no response, or robots.txt could not be read) or
    /// `blocked` (robots.txt disallows it; nothing was requested). Only
    /// `complete` and `blocked` end a URL's eligibility for the crawl.
    pub outcome: String,
    /// The transport or body error, when there was one.
    pub error: Option<String>,
}
