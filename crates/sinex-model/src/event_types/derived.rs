//! Derived activity: state intervals, metric figures, and hourly and daily
//! health figures.
use crate::{EventId, TimeQuality, Timestamp};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Which timestamp of the parent establishes this boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum IntervalTimeBoundary {
    Transition,
    ObservedEnd,
}

/// The exact parent and inherited quality of one interval boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct IntervalTimeEvidence {
    pub parent: EventId,
    pub boundary: IntervalTimeBoundary,
    pub quality: TimeQuality,
}

/// A span during which some state held: a focused window, a workspace, an
/// ActivityWatch bout. Derived from transitions by the
/// interval derivation. Identified by its start evidence; the end may still
/// be unknown (`ended_at` is `None` while the state holds).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct StateInterval {
    /// `<state kind>:<subject>:<start record location or start time>`.
    pub interval_id: String,
    pub state_kind: String,
    pub subject_id: Option<String>,
    pub label: Option<String>,
    pub started_at: Timestamp,
    pub ended_at: Option<Timestamp>,
    /// Absent in older readings whose boundary support was not recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at_evidence: Option<IntervalTimeEvidence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at_evidence: Option<IntervalTimeEvidence>,
    /// A later boot bounds an earlier unknown end without claiming uptime until it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fenced_at: Option<Timestamp>,
    pub start_event_type: String,
    /// What ended it: the next transition, a fence, a stop, or the observed
    /// duration (`None` while open).
    pub end_event_type: Option<String>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub attributes: std::collections::BTreeMap<String, String>,
}

impl crate::EventPayload for StateInterval {
    const VERSION: u64 = 3;
    const EVENT_TYPE: &'static str = "state.interval";
    const REPLACE: crate::ReplaceRule = crate::ReplaceRule::ReplaceWhenNewer;

    fn key_rule() -> &'static crate::kinds::KeyRule {
        static RULE: std::sync::OnceLock<crate::kinds::KeyRule> = std::sync::OnceLock::new();
        RULE.get_or_init(|| crate::kinds::KeyRule::Fields {
            fields: vec!["interval_id".into()],
        })
    }

    fn ts_orig(&self) -> crate::TsOrig {
        self.started_at_evidence
            .filter(|evidence| evidence.quality != TimeQuality::Unknown)
            .map_or_else(crate::TsOrig::unknown, |evidence| {
                crate::TsOrig::known(self.started_at, evidence.quality)
            })
    }

    fn payload_schema() -> serde_json::Value {
        serde_json::to_value(schemars::schema_for!(Self)).expect("interval schema serializes")
    }

    fn declaration() -> crate::KindDeclaration {
        let mut declaration = crate::KindDeclaration::schemaless(
            crate::KindRef {
                name: Self::EVENT_TYPE.into(),
                version: Self::VERSION,
            },
            "sinex".into(),
        );
        declaration.normalization = crate::kinds::Normalization::Rust;
        declaration.payload_schema = Some(Self::payload_schema());
        declaration.key_rule = Some(Self::key_rule().clone());
        declaration.replace_rule = Some(Self::REPLACE);
        declaration.time_rule = Some(crate::kinds::TimeRule::Inherited {
            field: "started_at".into(),
            evidence_field: "started_at_evidence".into(),
        });
        declaration.search = Self::SEARCH;
        declaration
    }
}

/// One metric over one local hour or logical day: how many input events it
/// counted and the metric's number for them, in total or for one value of a
/// breakdown field. Hourly figures are computed from the metric's input
/// events, daily ones from the day's hourly figures. A period nothing was
/// counted in has no figure; whether that means zero or unobserved depends on
/// whether the sources were observing, which is read with the figures.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "metric.figure",
    key = ["metric", "grain", "period_start", "dimension", "dimension_value"],
    replace = newer,
    time = period_start,
    quality = intrinsic
)]
pub struct MetricFigure {
    /// The metric's name (`shell.commands`).
    pub metric: String,
    /// `hour` or `day`.
    pub grain: String,
    pub period_start: Timestamp,
    pub period_end: Timestamp,
    /// The logical day the period belongs to (`YYYY-MM-DD`).
    pub day: String,
    /// The breakdown field (`cwd`), and the value this figure counts for;
    /// both empty for the total.
    pub dimension: String,
    pub dimension_value: String,
    /// The metric's number; `None` where it is undefined (a ratio of zero
    /// commands with a known exit code).
    pub value: Option<f64>,
    /// A ratio's parts, summed from hours to the day.
    pub numerator: Option<f64>,
    pub denominator: Option<f64>,
    /// Input events counted.
    pub rows: u64,
}

/// Figures over one series of health points in one local hour or logical
/// day: how many points started in the period and, for each numeric value
/// position, their count, sum, minimum and maximum. Hourly figures are
/// computed from the points, daily ones from the day's hourly figures.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "health.figure",
    key = ["grain", "period_start", "provider", "series"],
    replace = newer,
    time = period_start,
    quality = intrinsic
)]
pub struct HealthFigure {
    /// `hour` or `day`.
    pub grain: String,
    pub period_start: Timestamp,
    pub period_end: Timestamp,
    /// The logical day the period belongs to (`YYYY-MM-DD`).
    pub day: String,
    pub provider: String,
    /// The points' data type.
    pub category: String,
    /// Where the points came from: a Fit data source.
    pub series: String,
    pub points: u64,
    pub values: Vec<FigureValue>,
}

/// One numeric value position of a series' points, over a period.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FigureValue {
    pub position: u32,
    pub count: u64,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
}

/// A tag assigned by declared rules. The parent is the reading the rules
/// matched, and the record identity survives replay. Each rule is recorded
/// as its JSON declaration; an unknown input time stays unknown.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2, type = "tag.applied", key = ["tag", "record"], replace = newer, time = at, quality = intrinsic)]
pub struct TagApplied {
    pub tag: String,
    pub record: String,
    pub event_type: String,
    pub rules: Vec<String>,
    pub at: Option<Timestamp>,
}

/// One conversation's messages on one logical day: a chat buffer, a message
/// thread (Messenger, SMS) or a mail thread, with who wrote and when. A
/// thread over many days is its days.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema, crate::EventPayload)]
#[event(version = 2,
    type = "conversation.day",
    key = ["channel", "conversation", "day"],
    replace = newer,
    time = first_at,
    quality = intrinsic
)]
pub struct ConversationDay {
    /// `chat`, `messages` or `mail`.
    pub channel: String,
    /// The buffer, the thread's participants, or a mail identity prefixed
    /// with `thread:` for a recorded thread ID and `message:` otherwise.
    pub conversation: String,
    /// The logical day (`YYYY-MM-DD`).
    pub day: String,
    pub messages: u64,
    /// Who wrote, sorted.
    pub senders: Vec<String>,
    pub first_at: Timestamp,
    pub last_at: Timestamp,
}
