//! One resolved selection followed by typed steps. CLI spelling is a boundary;
//! these requests carry the same fields over MCP and HTTP.
use command_surface::{Failure, FailureKind};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Rows {
    /// One query or source reference, as one argument.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<String>,
    /// Return one match per enclosing window, in input order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub windows: Option<Vec<sinex_model::query_reply::QueryWindow>>,
    /// An ordered explicit population, instead of selection text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub references: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steps: Vec<Step>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u64>,
    /// Count the whole answer. Without it a first page that does not hold the
    /// answer reports a lower bound rather than scanning the answer again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub total: bool,
    /// Resolve the question and describe all steps without executing any of them.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub explain: bool,
    /// Continue a read from an accepted write request's original question.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted: Option<sinex_model::OperationId>,
}

impl Rows {
    /// Population constraints are independent of transport and verb spelling.
    pub fn validate(&self) -> Result<(), Failure> {
        if self.explain
            && (self.accepted.is_some()
                || self.references.is_some()
                || self.selection.is_none() && !matches!(self.steps.as_slice(), [Step::Recall(_)]))
        {
            return Err(Failure::new(
                FailureKind::BadRequest,
                "explain needs a new query or recall selection",
            ));
        }
        if self.windows.is_some()
            && (self.selection.is_none() || self.accepted.is_some() || !self.steps.is_empty())
        {
            return Err(Failure::new(
                FailureKind::BadRequest,
                "windows needs a query listing without steps",
            ));
        }
        if self.selection.is_some() && self.references.is_some() {
            return Err(Failure::new(
                FailureKind::BadRequest,
                "use selection or references, not both",
            ));
        }
        if self
            .selection
            .as_ref()
            .is_some_and(|text| text.trim().is_empty())
        {
            return Err(Failure::new(FailureKind::BadRequest, "selection is empty"));
        }
        if self.references.as_ref().is_some_and(|references| {
            references
                .iter()
                .any(|reference| reference.trim().is_empty())
        }) {
            return Err(Failure::new(
                FailureKind::BadRequest,
                "a reference is empty",
            ));
        }
        if self
            .steps
            .iter()
            .any(|step| matches!(step, Step::Recall(_)))
        {
            // A recall pack is built from the recall compiler's own read of
            // the selection; it is not a step over an accepted population.
            if self.steps.len() != 1 {
                return Err(Failure::new(
                    FailureKind::BadRequest,
                    "recall is the only step of its line",
                ));
            }
            if self.references.is_some() {
                return Err(Failure::new(
                    FailureKind::BadRequest,
                    "recall reads a selection, not references",
                ));
            }
            if self.accepted.is_some() {
                return Err(Failure::new(
                    FailureKind::BadRequest,
                    "recall continues with its cursor, not an accepted request",
                ));
            }
            return Ok(());
        }
        if self.selection.is_none()
            && self.references.is_none()
            && (self.steps.is_empty()
                || self.steps.iter().any(|step| !matches!(step, Step::Note(_))))
        {
            return Err(Failure::new(
                FailureKind::BadRequest,
                "this line needs a selection or references",
            ));
        }
        if self.accepted.is_some() && self.steps.iter().any(|step| !matches!(step, Step::Read(_))) {
            return Err(Failure::new(
                FailureKind::BadRequest,
                "an accepted read continuation contains only reads",
            ));
        }
        if self.steps.iter().any(|step| matches!(step, Step::Save(_))) && self.selection.is_none() {
            return Err(Failure::new(
                FailureKind::BadRequest,
                "save needs a question in selection",
            ));
        }
        if self.steps.iter().any(|step| matches!(step, Step::Note(_)))
            && (self.selection.is_some() || self.references.is_some())
        {
            return Err(Failure::new(
                FailureKind::BadRequest,
                "a moment note takes no selection",
            ));
        }
        for step in &self.steps {
            let Step::Read(read) = step else { continue };
            if (read.wait.is_some() || read.hold.is_some() || read.until_empty)
                && (read.wait.is_none()
                    || self.steps.len() != 1
                    || self.selection.is_none()
                    || self.accepted.is_some()
                    || self.page_size.is_some()
                    || self.total
                    || self.windows.is_some()
                    || read.at.is_some()
                    || read.view != ReadView::Full
                    || (read.hold.is_some() && read.until_empty))
            {
                return Err(Failure::new(
                    FailureKind::BadRequest,
                    "wait needs a single query read, with either hold or until_empty",
                ));
            }
            if read.view != ReadView::Trace
                && (read.page_size.is_some()
                    || read.cursor.is_some()
                    || read.direction.is_some()
                    || read.depth.is_some())
            {
                return Err(Failure::new(
                    FailureKind::BadRequest,
                    "read page_size, cursor, direction and depth require the trace view",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "verb", rename_all = "snake_case")]
pub enum Step {
    Read(Read),
    Recall(Recall),
    Save(Save),
    Note(Note),
    Archive(Lifecycle),
    Restore(Lifecycle),
    Undo(Lifecycle),
}

impl Step {
    pub fn verb(&self) -> &'static str {
        match self {
            Self::Read(_) => "read",
            Self::Recall(_) => "recall",
            Self::Save(_) => "save",
            Self::Note(_) => "note",
            Self::Archive(_) => "archive",
            Self::Restore(_) => "restore",
            Self::Undo(_) => "undo",
        }
    }
}

/// Move the selected readings or materials with their provenance chains.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Lifecycle {
    /// Authorize every selected row, beyond the displayed page.
    #[serde(default)]
    pub all: bool,
    /// Compute the same cascade and refusals without recording a request or move.
    #[serde(default)]
    pub dry_run: bool,
}

/// A moment note with context explicitly observed by its client.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Note {
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command_record: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub focus_record: Option<String>,
}

/// A cited recall pack around the selection: a time or day, `last` (the
/// latest shell session), `mark [N]`, a window reference or a saved recall
/// question; without a selection, around now.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Recall {
    /// With `latest`: the latest shell session with a member in this directory
    /// or below.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
}

/// Store the selected question without requiring its current data to exist.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Save {
    pub name: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parameter: Vec<String>,
}

/// Views with an existing reader. Future domain views join this type with
/// their implementation, so discovery cannot advertise an empty substitute.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ReadView {
    #[default]
    Full,
    Trace,
    Timeline,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Read {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub until_empty: bool,
    #[serde(default)]
    pub view: ReadView,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direction: Option<sinex_model::query_reply::TraceDirection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub depth: Option<u64>,
    /// Number of rows in a trace page; its continuation reaches the rest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Exact accepted commit position for a continued provenance read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<String>,
}

#[cfg(test)]
mod tests;

/// The accepted population and the results of steps run against it.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct RowsReply {
    /// Reused an accepted write request, including its committed steps.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub repeat: bool,
    pub population: Option<sinex_model::query_reply::QueryPage>,
    pub references: Vec<String>,
    pub steps: Vec<StepReport>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct StepReport {
    pub verb: String,
    pub outcome: StepOutcome,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum StepOutcome {
    Done {
        reply: StepReply,
    },
    Failed {
        error: Failure,
    },
    StoppedEarly {
        error: Failure,
        reply: serde_json::Value,
    },
    NotRun,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", content = "reply", rename_all = "snake_case")]
pub enum StepReply {
    Wait(Box<signals::WaitEnd>),
    Explain {
        plan: Box<sinex_model::query_reply::Explanation>,
        would_write: bool,
        steps: Vec<Step>,
    },
    Records(Vec<serde_json::Value>),
    Timeline(Vec<TimelineLane>),
    Trace(Vec<sinex_model::query_reply::QueryPage>),
    /// The rendered pack of the population page: its text, presentation,
    /// producer versions and, for a past read context, the preview account.
    Recall(serde_json::Value),
    Written(serde_json::Value),
}

/// Source lanes share the position and continuation of the selected page.
#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct TimelineLane {
    pub source: String,
    pub points: Vec<TimelinePoint>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct TimelinePoint {
    pub when: Option<sinex_model::Timestamp>,
    pub event_type: String,
    pub citation: String,
}

impl RowsReply {
    pub fn wait_timed_out(&self) -> bool {
        self.steps.iter().any(|step|matches!(&step.outcome,StepOutcome::Done{reply:StepReply::Wait(end)} if matches!(end.as_ref(),signals::WaitEnd::Timeout{..})))
    }

    /// A failed step keeps prior results, while clients still report failure.
    pub fn failure(&self) -> Option<&Failure> {
        self.steps.iter().find_map(|step| match &step.outcome {
            StepOutcome::Failed { error } | StepOutcome::StoppedEarly { error, .. } => Some(error),
            StepOutcome::Done { .. } | StepOutcome::NotRun => None,
        })
    }
}

/// Show each reading once under its first nearer neighbour on this page.
/// All parent references remain visible, including edges across pages.
fn trace_tree(rows: &[serde_json::Value]) -> Result<String, serde_json::Error> {
    use sinex_model::query_reply::TraceLink;
    #[derive(Deserialize)]
    struct Link<'a> {
        id: &'a str,
        direction: TraceLink,
        depth: u64,
    }
    let links = rows
        .iter()
        .map(Link::deserialize)
        .collect::<Result<Vec<_>, _>>()?;
    use std::collections::HashMap;
    use std::fmt::Write;
    let mut children = vec![Vec::new(); rows.len()];
    let mut linked = vec![false; rows.len()];
    let index: HashMap<_, _> = links
        .iter()
        .enumerate()
        .map(|(i, link)| (link.id, i))
        .collect();
    for (child, row) in rows.iter().enumerate() {
        for parent in row["parents"].as_array().into_iter().flatten() {
            let Some(&parent) = parent.as_str().and_then(|id| index.get(id)) else {
                continue;
            };
            let (near, far) = if child < parent {
                (child, parent)
            } else {
                (parent, child)
            };
            if !linked[far] && links[near].depth.checked_add(1) == Some(links[far].depth) {
                children[near].push(far);
                linked[far] = true;
            }
        }
    }
    let mut pending: Vec<_> = (0..rows.len())
        .rev()
        .filter(|i| !linked[*i])
        .map(|i| (i, 0_usize))
        .collect();
    let mut text = String::new();
    while let Some((i, level)) = pending.pop() {
        let row = &rows[i];
        let arrow = match links[i].direction {
            TraceLink::Up => "↑",
            TraceLink::Down => "↓",
            TraceLink::Both => "↕",
            TraceLink::Root => "root",
        };
        let id = links[i].id;
        writeln!(
            text,
            "{}{arrow} {id} {} {} depth {} parents {}",
            "  ".repeat(level),
            row["event_type"],
            row["state"],
            row["depth"],
            row["parents"]
        )
        .expect("writing to a string");
        pending.extend(children[i].iter().rev().map(|&child| (child, level + 1)));
    }
    Ok(text)
}

impl RowsReply {
    /// The compiler has already selected whole lines within the caller's budget.
    pub fn recall_text(&self) -> Option<&str> {
        let [
            StepReport {
                outcome:
                    StepOutcome::Done {
                        reply: StepReply::Recall(pack),
                    },
                ..
            },
        ] = self.steps.as_slice()
        else {
            return None;
        };
        pack["text"].as_str()
    }

    pub fn trace_text(&self) -> Result<Option<String>, serde_json::Error> {
        let [
            StepReport {
                outcome:
                    StepOutcome::Done {
                        reply: StepReply::Trace(pages),
                    },
                ..
            },
        ] = self.steps.as_slice()
        else {
            return Ok(None);
        };
        if pages.is_empty() {
            return Ok(None);
        }
        let mut text = String::new();
        for page in pages {
            text.push_str(&format!(
                "{} at position {} ({} of {})\n",
                page.query,
                page.resolved.commit_seq,
                page.rows.len(),
                page.total
            ));
            text.push_str(&trace_tree(&page.rows)?);
        }
        Ok(Some(text))
    }
}
