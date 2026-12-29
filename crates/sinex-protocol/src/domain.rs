//! Typed command arguments. Field documentation and positional spellings
//! also supply the command line. Cursors and request IDs travel in the
//! shared request envelope on every transport.
use schemars::JsonSchema;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

/// The declaration and the handler use the same operation name.
pub trait DomainRequest: Serialize + DeserializeOwned + JsonSchema + Send + 'static {
    const OPERATION: &'static str;
}

/// The array returned on each page. Commands with an action page only
/// their list reads. Other actions never have a continuation.
pub fn page_field(operation: &str) -> Option<&'static str> {
    match operation {
        Backup::OPERATION => Some("holds"),
        Watch::OPERATION | Comparisons::OPERATION => Some("rows"),
        _ => None,
    }
}

macro_rules! request {
    ($name:ident, $operation:literal, { $($fields:tt)* }) => {
        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
        #[serde(deny_unknown_fields)]
        pub struct $name { $($fields)* }

        impl DomainRequest for $name {
            const OPERATION: &'static str = $operation;
        }
    };
}

request!(Backup, "backup", {
    /// hold (pause cleanup), prepare, release or list
    #[schemars(extend("argument_form" = "positional"))]
    pub action: String,
    /// the pause's ID, with release
    #[schemars(extend("argument_form" = "positional"))]
    pub hold: Option<String>,
    /// a new absolute private folder, with prepare
    pub to: Option<String>,
    /// rows per page (default 50)
    pub page_size: Option<u64>,
});

request!(Watch, "watch", {
    /// add, list, enable, disable or remove
    #[schemars(extend("argument_form" = "positional"))]
    pub action: String,
    /// rule name
    pub name: Option<String>,
    /// a rule as JSON; shape: docs/interfaces.md#watches
    pub rule: Option<String>,
    /// rows per page (default 50)
    pub page_size: Option<u64>,
});

request!(ForecastIssue, "forecast_issue", {
    /// the predicted proposition
    #[schemars(extend("argument_form" = "positional"))]
    pub target: String,
    /// probability from 0 to 1
    #[schemars(extend("argument_form" = "positional"))]
    pub probability: f64,
    /// how the outcome will be decided
    #[schemars(extend("argument_form" = "positional"))]
    pub criteria: String,
    /// when it resolves: a duration from now (30d), a day (2026-12-31) or an RFC 3339 instant; must be in the future
    #[schemars(extend("argument_form" = "positional"))]
    pub horizon: String,
    /// information cutoff: a duration back from now (2h), a day or an RFC 3339 instant; must not be in the future
    #[schemars(extend("argument_form" = "positional"))]
    pub cutoff: String,
    /// event citations available at issuance
    #[serde(default)]
    pub information: Vec<String>,
});

request!(ForecastResolve, "forecast_resolve", {
    /// issued forecast event citation
    #[schemars(extend("argument_form" = "positional"))]
    pub forecast: String,
    /// true, false or unknown
    #[schemars(extend("argument_form" = "positional"))]
    pub outcome: String,
    /// when the outcome occurred, RFC3339; unknown if omitted
    pub at: Option<String>,
    /// event citations supporting the resolution
    pub evidence: Vec<String>,
});

request!(ForecastReport, "forecast_report", {});

request!(Stage, "stage", {
    /// absolute paths the daemon can read; a directory without --parser stages each file in it
    #[schemars(extend("argument_form" = "words"))]
    pub path: Vec<String>,
    /// the format the paths are read with, instead of detection: once for every path, or once per path in order
    #[serde(default)]
    pub parser: Vec<String>,
    /// the account the staged export belongs to
    pub account: Option<String>,
    /// when the staged export was taken
    pub export_date: Option<String>,
    /// wait for the stage to end and return the files and counts per result
    pub follow: Option<bool>,
    /// target readings per stage batch
    pub batch_events: Option<u64>,
});

request!(StageList, "stage_list", {
    /// only stages that have not ended: running, or interrupted and waiting for resume
    pub active: Option<bool>,
});

request!(StageShow, "stage_show", {
    /// the stage's operation
    #[schemars(extend("argument_form" = "positional"))]
    pub operation: String,
});

request!(Replay, "replay", {
    /// use the operator's unlocked most-private values for this operation
    pub sealed: Option<bool>,
    /// a saved source file to read again (repeatable)
    #[serde(default)]
    pub material: Vec<String>,
    /// saved files from one source on one machine, such as terminal.atuin@host
    pub binding: Option<String>,
    /// event kind, such as command.executed (repeatable)
    #[serde(default)]
    pub kind: Vec<String>,
    /// operator only: allow this exact additional kind outside a material's recorded grant (repeatable)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow_kind: Vec<String>,
    /// parsed events at or after this time (RFC 3339)
    pub since: Option<String>,
    /// parsed events before this time (RFC 3339)
    pub until: Option<String>,
    /// show what the replay would change and keep nothing
    pub dry_run: Option<bool>,
    /// list every change, not only the first few of each kind
    pub every_change: Option<bool>,
    /// target readings per replay batch; related records stay in one transaction
    pub batch_events: Option<u64>,
});

request!(Recompute, "recompute", {
    /// the derivation
    #[schemars(extend("argument_form" = "positional"))]
    pub derivation: String,
    /// show old against new without writing outputs
    pub compare: Option<bool>,
    /// switch to the new computation using the ID of the kept comparison
    pub switch: Option<i64>,
    /// only keys touched by inputs at or after this time (RFC 3339)
    pub since: Option<String>,
    /// only keys touched by inputs before this time (RFC 3339)
    pub until: Option<String>,
    /// examples of each kind of difference to show (default 5)
    pub examples: Option<u64>,
});

request!(Comparisons, "comparisons", {
    /// only comparisons of this derivation
    #[schemars(extend("argument_form" = "positional"))]
    pub derivation: Option<String>,
    /// rows per page (default 50)
    pub page_size: Option<u64>,
});

request!(Crawl, "crawl", {
    /// fetch these URLs instead of the stored history (repeatable)
    #[serde(default)]
    pub url: Vec<String>,
    /// fetch at most this many pages
    pub limit: Option<u64>,
    /// seconds between two requests to the same host (default 2)
    pub pause: Option<u64>,
});

request!(Tombstone, "tombstone", {
    /// an event reference, or a query whose event rows are the scope
    #[schemars(extend("argument_form" = "rest"))]
    pub target: Option<String>,
    /// a whole saved source file (repeatable)
    #[serde(default)]
    pub material: Vec<String>,
    /// every parsed event one run produced
    pub run: Option<String>,
    /// one source's parsed events
    pub source: Option<String>,
    /// with --source: events at or after this time (RFC 3339)
    pub since: Option<String>,
    /// with --source: events before this time (RFC 3339)
    pub until: Option<String>,
    /// the events an earlier operation archived together
    pub operation: Option<String>,
    /// with --source: archive and tombstone readings its parser now leaves in material
    #[serde(default)]
    pub material_only: bool,
    /// show what would move and what would be refused, changing nothing
    pub dry_run: Option<bool>,
});

request!(Resume, "resume", {
    /// the operation to continue
    #[schemars(extend("argument_form" = "positional"))]
    pub operation: String,
});

request!(Same, "same", {
    /// one record: an event citation
    #[schemars(extend("argument_form" = "positional"))]
    pub a: String,
    /// the other record: an event citation
    #[schemars(extend("argument_form" = "positional"))]
    pub b: String,
});

request!(Distinct, "distinct", {
    /// one record: an event citation
    #[schemars(extend("argument_form" = "positional"))]
    pub a: String,
    /// the other record: an event citation
    #[schemars(extend("argument_form" = "positional"))]
    pub b: String,
});

request!(WithdrawDecision, "withdraw_decision", {
    /// one record: an event citation
    #[schemars(extend("argument_form" = "positional"))]
    pub a: String,
    /// the other record: an event citation
    #[schemars(extend("argument_form" = "positional"))]
    pub b: String,
});

request!(PrivacyRules, "privacy_rules", {
    /// every version and end, with author and time
    pub history: Option<bool>,
});

request!(PrivacyRule, "privacy_rule", {
    /// the rule's name; reusing it writes a new version
    #[schemars(extend("argument_form" = "positional"))]
    pub name: String,
    /// the source it applies to
    pub source: String,
    /// only this event type
    pub kind: Option<String>,
    /// a JSON Pointer into the payload, such as /command; default every string
    pub field: Option<String>,
    /// all (default), pattern, terms, luhn or iban
    pub matcher: Option<String>,
    /// the regular expression, or the terms separated by commas
    pub pattern: Option<String>,
    /// the class a match gives: open (default), guarded or sealed
    pub class: Option<String>,
    /// mask, hash, drop_field or classify; restricted rules default to mask
    pub action: Option<String>,
});

request!(PrivacyEnd, "privacy_end", {
    /// the rule's name
    #[schemars(extend("argument_form" = "positional"))]
    pub name: String,
});

request!(PrivacyClass, "privacy_class", {
    /// the source
    #[schemars(extend("argument_form" = "positional"))]
    pub source: String,
    /// open, guarded or sealed
    #[schemars(extend("argument_form" = "positional"))]
    pub class: String,
});

request!(PrivacyVerify, "privacy_verify", {});

request!(Unlock, "unlock", {
    /// your age key file (sinexctl reads it and sends its key)
    #[schemars(extend("argument_form" = "positional"))]
    pub identity: String,
    /// how long (default 480)
    pub minutes: Option<u64>,
});

request!(Lock, "lock", {});

request!(AnalysisCatalog, "analysis_catalog", {});

request!(AnalysisRun, "analysis_run", {
    /// correlations, trends or deviations
    #[schemars(extend("argument_form" = "positional"))]
    pub recipe: String,
    /// first logical day, YYYY-MM-DD
    #[schemars(extend("argument_form" = "positional"))]
    pub first: String,
    /// last logical day, included
    #[schemars(extend("argument_form" = "positional"))]
    pub last: String,
    /// also use partly observed days covering at least this fraction (0 to 1)
    pub partial: Option<f64>,
});

request!(AnalysisPanel, "analysis_panel", {
    /// first logical day, YYYY-MM-DD
    #[schemars(extend("argument_form" = "positional"))]
    pub first: String,
    /// last logical day, included
    #[schemars(extend("argument_form" = "positional"))]
    pub last: String,
    /// only this metric; repeat for more (default: all)
    pub metric: Option<Vec<String>>,
    /// break down by this dimension (host, app, repository, unit)
    pub by: Option<String>,
});

request!(AnalysisWhy, "analysis_why", {
    /// the metric
    #[schemars(extend("argument_form" = "positional"))]
    pub metric: String,
    /// the logical day, YYYY-MM-DD
    #[schemars(extend("argument_form" = "positional"))]
    pub day: String,
});

request!(Brief, "brief", {
    /// YYYY-MM-DD or a saved brief's ID; default today
    pub day: Option<String>,
    /// bytes of findings (default 4000)
    pub bytes: Option<u64>,
});

request!(LibraryAdd, "library_add", {
    /// the file or folder (read recursively)
    #[schemars(extend("argument_form" = "positional"))]
    pub path: String,
    /// index by reference only: describe and hash, but do not store the bytes
    pub reference: Option<bool>,
});

request!(LibraryReleaseCopy, "library_release_copy", {
    /// the library.copy reading ID
    #[schemars(extend("argument_form" = "positional"))]
    pub event: String,
    /// the expected blake3 content name
    #[schemars(extend("argument_form" = "positional"))]
    pub content: String,
});

request!(LibraryItem, "library_item", {
    /// the item ID
    #[schemars(extend("argument_form" = "positional"))]
    pub item: String,
});

pub use sinex_model::event_types::library::Act as CurationAct;

request!(LibraryCurate, "library_curate", {
    /// one JSON object per --writes, applied in order, e.g.
    /// {"act":"tag","target":{"item":"item-id"},"tag":"sky"}
    pub writes: Vec<CurationAct>,
});

request!(LibraryCollection, "library_collection", {
    /// the collection's name
    #[schemars(extend("argument_form" = "positional"))]
    pub collection: Option<String>,
});

request!(LibraryRank, "library_rank", {
    /// the scale's name
    #[schemars(extend("argument_form" = "positional"))]
    pub scale: String,
    /// whose comparisons count: `all`, or authors separated by commas (default: the operator)
    pub judges: Option<String>,
    /// rank this collection's items, compared or not
    pub collection: Option<String>,
    /// number of items in the next set to judge (default 2)
    pub next_size: Option<u64>,
    /// how the next set is chosen: information (default, pick the comparison that teaches most), random or uncompared-first
    pub rule: Option<String>,
});

request!(LibraryOpen, "library_open", {
    /// the item ID
    #[schemars(extend("argument_form" = "positional"))]
    pub item: String,
    /// a converted copy's ID instead of the original
    pub rendition: Option<String>,
});

request!(LibraryViewed, "library_viewed", {
    /// the item ID
    #[schemars(extend("argument_form" = "positional"))]
    pub item: String,
    /// how long it was open, in seconds
    pub seconds: Option<f64>,
    /// the program it was opened with
    pub player: Option<String>,
});

request!(LibraryPreview, "library_preview", {
    /// the item ID
    #[schemars(extend("argument_form" = "positional"))]
    pub item: String,
});

request!(LibraryImport, "library_import", {
    /// the file or folder
    #[schemars(extend("argument_form" = "positional"))]
    pub path: String,
});
