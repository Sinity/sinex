//! Each command takes its argument names, help and parsing from its request
//! type. Only the transport policy belongs here.
use command_surface::{
    Access::{self, Permanent, Read, Write},
    ArgumentForm, ArgumentSpec, DeclarationsBuilder, FailureKind, LatencyClass, OperationKind,
    OperationSpec, TextStyle, arguments_from_schema,
};
use serde_json::Value;
use sinex_protocol::domain::*;

pub(super) const CURATE: &str = "library_curate applies writes atomically in order. Each object names one act from tag, untag, reject, set, note, rate, collect, uncollect, move, judge, define_scale, define_property, define_tag, relate, dismiss, withdraw or undo. Reuse the request ID on retry.";

/// A revision conditional on an old head, an additive act or a sequence
/// that can reverse its own writes needs its original receipt on retry.
pub(super) fn sets_state(arguments: &Value) -> bool {
    let Some([write]) = arguments["writes"].as_array().map(Vec::as_slice) else {
        return false;
    };
    write["expects"].is_null()
        && matches!(
            write["act"].as_str(),
            Some(
                "tag"
                    | "untag"
                    | "reject"
                    | "set"
                    | "rate"
                    | "define_tag"
                    | "define_scale"
                    | "define_property"
                    | "relate"
                    | "dismiss"
            )
        )
}

enum Exposure {
    Direct(Access),
    Tool(Access),
}
use Exposure::{Direct, Tool};

struct Commands<'a> {
    table: &'a mut DeclarationsBuilder,
    paginate: bool,
}

impl Commands<'_> {
    fn declare<T: DomainRequest>(&mut self, exposure: Exposure, summary: &str) {
        let (access, tool) = match exposure {
            Direct(access) => (access, None),
            Tool(access) => (access, Some(access.name().to_owned())),
        };
        let name = T::OPERATION;
        let command = name.replace('_', "-");
        let mut arguments = arguments_from_schema(&schemars::schema_for!(T).to_value(), false)
            .expect("command fields have valid CLI forms");
        // A URL, path, citation or JSON object can contain commas. Each repeat
        // of an option supplies exactly one value.
        for argument in &mut arguments {
            argument.value_delimiter = None;
        }
        if self.paginate && page_field(name).is_some() {
            arguments.push(
                ArgumentSpec::new("all", ArgumentForm::Flag, "follow every page").calling_process(),
            );
        }
        let latency = match name {
            Brief::OPERATION
            | ForecastReport::OPERATION
            | AnalysisRun::OPERATION
            | AnalysisPanel::OPERATION
            | AnalysisWhy::OPERATION
            | LibraryRank::OPERATION => LatencyClass::Aggregate,
            _ => LatencyClass::Read,
        };
        let spec = OperationSpec {
            name: name.into(),
            http_route: Some(format!("/v1/{command}")),
            command: vec![command],
            summary: summary.into(),
            reason: match access {
                Read => "The request returns a domain result outside the row selection language",
                Write => "The writer applies this request under the authenticated caller's grant",
                Permanent => "The operator credential is required for this request",
            }
            .into(),
            kind: OperationKind::Request { tool },
            latency,
            failures: FailureKind::ALL.to_vec(),
            access,
            arguments,
            listed: true,
        };
        self.table
            .declare::<T, Value>(spec, render)
            .expect("command agrees with its request");
    }
}

fn render(value: &Value, style: TextStyle) -> String {
    match value.get("text").and_then(Value::as_str) {
        Some(text) => text.to_owned(),
        None => super::render_value(value, style),
    }
}

pub(super) fn commands(table: &mut DeclarationsBuilder, paginate: bool) {
    let mut commands = Commands { table, paginate };
    commands.declare::<Backup>(
        Direct(Permanent),
        "Hold cleanup for a backup, prepare a local copy, release a hold or list open holds.",
    );
    commands.declare::<Watch>(
        Tool(Write),
        "Write or inspect watch rules that raise notices",
    );
    commands.declare::<ForecastIssue>(Tool(Write), "Record a binary probability forecast");
    commands.declare::<ForecastResolve>(
        Tool(Write),
        "Record an outcome and the events supporting it",
    );
    commands.declare::<ForecastReport>(
        Tool(Read),
        "Brier score (lower is better) and how often predicted probabilities came true, for visible resolved forecasts",
    );
    commands.declare::<Stage>(
        Tool(Write),
        "Read files, directories or databases once. Use --parser to choose a parser or let the daemon detect it. Unrecognized files keep their original bytes.",
    );
    commands.declare::<StageList>(
        Tool(Read),
        "Stage operations, newest first, with each one's files, counts per result and outcome.",
    );
    commands.declare::<StageShow>(
        Tool(Read),
        "One stage: its files and what became of each, each product's counts per result, and how it ended.",
    );
    commands.declare::<Replay>(
        Direct(Write),
        "Read saved source files again with current parsers and rules; earlier parsed events are archived. With no scope, read every saved file.",
    );
    commands.declare::<Recompute>(
        Direct(Write),
        "Recompute values from other events. With --compare, compare the current and new values and keep the comparison without writing the new values.",
    );
    commands.declare::<Comparisons>(
        Tool(Read),
        "Comparisons kept by `recompute --compare`, newest first.",
    );
    commands.declare::<Crawl>(
        Direct(Permanent),
        "Fetch pages from stored browser history, respecting robots.txt, per-host pauses and server backoff. Failed and incomplete fetches remain eligible.",
    );
    commands.declare::<Tombstone>(
        Direct(Permanent),
        "Irreversibly remove archived events' fields and everything computed from them, keeping a record that they existed. A saved source file's bytes go when no event uses them. Use --dry-run first.",
    );
    commands.declare::<Resume>(
        Tool(Write),
        "Continue an operation that stopped early (archive, restore, tombstone, undo, replay or stage) from its saved position.",
    );
    commands.declare::<Same>(
        Tool(Write),
        "Decide that two records describe the same event, replacing your earlier ruling on the pair. The operator's rulings govern; an agent's governs where the source allows agents to decide.",
    );
    commands.declare::<Distinct>(
        Tool(Write),
        "Decide that two records describe separate events, so duplicate merging keeps them apart. Replaces your earlier ruling on the pair.",
    );
    commands.declare::<WithdrawDecision>(
        Tool(Write),
        "Withdraw your ruling on two records; the source's duplicate rules decide the pair again.",
    );
    commands.declare::<PrivacyRules>(
        Tool(Write),
        "List the privacy rules in force, or with --history every rule row ever written.",
    );
    commands.declare::<PrivacyRule>(
        Tool(Write),
        "Add a privacy rule, or a new version of the rule with this name. Applies to newly parsed events; replay applies it to the past.",
    );
    commands.declare::<PrivacyEnd>(
        Direct(Permanent),
        "End a privacy rule (weakens protection, so the operator's alone).",
    );
    commands.declare::<PrivacyClass>(
        Tool(Write),
        "Set the lowest privacy level a source's events get; lowering it is the operator's alone.",
    );
    commands.declare::<PrivacyVerify>(
        Tool(Read),
        "Count live events below the lowest privacy level their source requires. Replay applies the current privacy rules to earlier events.",
    );
    commands.declare::<Unlock>(
        Direct(Permanent),
        "Unlock the most private values for a while, making them readable with the operator token.",
    );
    commands.declare::<Lock>(Direct(Permanent), "Lock the most private values now.");
    commands.declare::<AnalysisCatalog>(
        Tool(Read),
        "Available analyses and metrics, with the events they count and the sources that observe them.",
    );
    commands.declare::<AnalysisRun>(
        Tool(Read),
        "Read the stored answer of an analysis question (correlations, trends, deviations), with how well its inputs were observed, the supporting events and the selected write position.",
    );
    commands.declare::<AnalysisPanel>(
        Tool(Read),
        "Daily metric values, whether each day was observed, and how much of it the sources recorded.",
    );
    commands.declare::<AnalysisWhy>(
        Tool(Read),
        "Why a metric's cell for one logical day is missing, partial or observed: its state and the coverage each of its sources had.",
    );
    commands.declare::<Brief>(
        Tool(Read),
        "Summarize data quality, metrics, changes, associations and machine health for one logical day.",
    );
    commands.declare::<LibraryAdd>(
        Direct(Write),
        "Add a folder or file to the media library: store its bytes, describe it, and make or continue items.",
    );
    commands.declare::<LibraryReleaseCopy>(
        Direct(Permanent),
        "Release one stored copy after verifying its original file. Keeps the library reading and its metadata.",
    );
    commands.declare::<LibraryItem>(
        Tool(Read),
        "One library item: its versions, converted copies, copies on disk, shown tags and properties, ratings, views and collections.",
    );
    commands.declare::<LibraryCurate>(Tool(Write), CURATE);
    commands.declare::<LibraryCollection>(
        Tool(Read),
        "A collection's entries in order, or every collection when no name is given.",
    );
    commands.declare::<LibraryRank>(
        Tool(Read),
        "Items ranked from comparisons on a scale, with uncertainty intervals, rank ranges, how settled the ranking is, and the next set worth judging.",
    );
    commands.declare::<LibraryOpen>(
        Direct(Read),
        "Where to open an item's bytes: a verified copy on disk, or the stored bytes written out.",
    );
    commands.declare::<LibraryViewed>(
        Direct(Write),
        "Record that an item was viewed or played, and for how long.",
    );
    commands.declare::<LibraryPreview>(
        Direct(Write),
        "Make a preview copy of an item (a still of a video, a small image).",
    );
    commands.declare::<LibraryImport>(
        Direct(Write),
        "Import tags and metadata from sidecar files beside a folder's media (gallery-dl JSON, Hydrus tag text).",
    );
}

#[cfg(test)]
mod tests;
