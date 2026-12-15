//! Browser history: Chromium-family `History` databases and Takeout exports.
use crate::Timestamp;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// One visit in a Chromium-family browser's `History` database (`visits`
/// joined with `urls`). Chromium writes the visit when it starts and fills in
/// its duration when the page is left, so a newer reading replaces the live
/// one.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 4, type = "browser.visit",
    key = ["profile", "database_generation", "visit_id"],
    replace = newer,
    time = visited_at,
    quality = intrinsic
)]
pub struct BrowserVisit {
    /// Native file generation scoped by the event's host and profile.
    pub database_generation: String,
    /// The profile directory, such as `google-chrome/Default`.
    pub profile: String,
    /// Chromium's `visits.id`.
    pub visit_id: i64,
    /// `None` when the visit's `urls` row is gone.
    pub url: Option<String>,
    pub title: Option<String>,
    pub visited_at: Timestamp,
    /// The visit this one came from (a link click); `None` when it had none.
    pub from_visit: Option<i64>,
    /// Chromium's page transition as stored: the core type in the low byte,
    /// transition flags above it.
    pub transition: i64,
    /// The core type decoded from `transition` (`link`, `typed`, `reload`,
    /// ...); `None` for a value Chromium does not define.
    pub transition_core: Option<String>,
    /// The qualifier bits set in `transition`, by Chromium's names
    /// (`chain_start`, `server_redirect`, ...), in bit order. Unknown bits
    /// stay only in `transition`.
    pub transition_qualifiers: Vec<String>,
    /// The browser reached this page by a server or client redirect rather
    /// than by the user's own navigation; counts of pages the user opened
    /// leave it out, while the visit itself stays recorded.
    pub redirect_hop: bool,
    /// How long the page stayed open; `None` while it is still open (0).
    pub duration_us: Option<i64>,
    /// Columns this parser does not know yet, kept by name.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

/// One row of a Chromium-family browser's `urls` table: a page and its
/// running counts, updated in place as it is visited again.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 3, type = "browser.url",
    key = ["profile", "database_generation", "url_id"],
    replace = newer,
    time = last_visited_at,
    quality = intrinsic
)]
pub struct BrowserUrl {
    /// Native file generation scoped by the event's host and profile.
    pub database_generation: String,
    pub profile: String,
    /// Chromium's `urls.id`.
    pub url_id: i64,
    pub url: String,
    pub title: Option<String>,
    pub visit_count: i64,
    pub typed_count: i64,
    /// `None` when Chromium stored 0 (never).
    pub last_visited_at: Option<Timestamp>,
    pub hidden: bool,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

/// One entry of a Google Takeout Chrome history export. It has no ID, so the
/// URL and time identify it, and a later export of the same entry is a repeat.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "browser.history_entry",
    key = ["url", "visited_at"],
    replace = repeat,
    time = visited_at,
    quality = intrinsic
)]
pub struct BrowserHistoryEntry {
    pub url: String,
    pub title: Option<String>,
    pub visited_at: Timestamp,
    /// Takeout's `page_transition`, such as `LINK` or `TYPED`.
    pub page_transition: Option<String>,
    /// The synced device the visit came from.
    pub client_id: Option<String>,
    pub favicon_url: Option<String>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

/// A link was followed from one page to another, as the browser extension
/// reported it: the page it was on, the page it led to and the link's text.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "link.followed", key = location, replace = repeat, time = followed_at, quality = captured)]
pub struct LinkFollowed {
    pub followed_at: Timestamp,
    pub from_url: Option<String>,
    pub from_title: Option<String>,
    pub to_url: Option<String>,
    pub to_title: Option<String>,
    pub link_text: Option<String>,
    /// How it was followed (`click`, `middle-click`…).
    pub trigger: Option<String>,
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

/// A page was put on, or taken off, the reading stack.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "reading_stack.changed", key = location, replace = repeat, time = changed_at, quality = captured)]
pub struct ReadingStackChanged {
    pub changed_at: Timestamp,
    /// `push` or `pop`.
    pub action: String,
    pub url: Option<String>,
    pub title: Option<String>,
    /// The page the link to it was found on.
    pub from_url: Option<String>,
    pub from_title: Option<String>,
    pub link_text: Option<String>,
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

/// Chromium's core transition types (`ui::PageTransition`, low byte).
const TRANSITION_CORES: &[&str] = &[
    "link",
    "typed",
    "auto_bookmark",
    "auto_subframe",
    "manual_subframe",
    "generated",
    "auto_toplevel",
    "form_submit",
    "reload",
    "keyword",
    "keyword_generated",
];

/// Chromium's transition qualifier bits, by name.
const TRANSITION_QUALIFIERS: &[(u32, &str)] = &[
    (0x0080_0000, "blocked"),
    (0x0100_0000, "forward_back"),
    (0x0200_0000, "from_address_bar"),
    (0x0400_0000, "home_page"),
    (0x0800_0000, "from_api"),
    (0x1000_0000, "chain_start"),
    (0x2000_0000, "chain_end"),
    (0x4000_0000, "client_redirect"),
    (0x8000_0000, "server_redirect"),
];

/// A Chromium `transition` value decoded: core type, qualifier names and
/// whether the visit is a redirect hop. The stored integer is 32 bits wide;
/// a value written sign-extended reads the same.
pub fn decode_transition(transition: i64) -> (Option<String>, Vec<String>, bool) {
    let bits = transition as u32;
    let core = TRANSITION_CORES
        .get((bits & 0xff) as usize)
        .map(|name| (*name).to_owned());
    let qualifiers: Vec<String> = TRANSITION_QUALIFIERS
        .iter()
        .filter(|(bit, _)| bits & bit != 0)
        .map(|(_, name)| (*name).to_owned())
        .collect();
    let hop = bits & 0xc000_0000 != 0;
    (core, qualifiers, hop)
}

#[cfg(test)]
mod tests;
