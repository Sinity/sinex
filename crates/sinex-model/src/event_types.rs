//! Bundled payload validators. One Rust type per bundled event type; `ALL`
//! is the single list the schema registry, NixOS options and documentation are
//! generated from.
//!
//! A payload type's doc comments and name are part of its kind's registered
//! schema; changing them for a registered kind version needs a new version.
use crate::EventPayload;

pub mod account;
pub mod activity;
pub mod analysis;
pub mod browser;
pub mod bus;
pub mod capture;
pub mod code;
pub mod communication;
pub mod coverage;
pub mod derived;
pub mod desktop;
pub mod documents;
pub mod duplicate;
pub mod embedding;
pub mod environment;
pub mod finance;
pub mod forecast;
pub mod fused;
pub mod gmail;
pub mod health;
pub mod imported_text;
pub mod input;
pub mod library;
pub mod machine;
pub mod media;
pub mod operator;
pub mod peripheral;
pub mod portfolio;
pub mod query;
pub mod records;
pub mod router;
pub mod session;
pub mod shell;
pub mod signal;
pub mod social;
pub mod system;
pub mod telemetry;
pub mod work;

pub use activity::{ActivitySession, ActivitySpan, ActivityWindow};
pub use derived::{
    ConversationDay, FigureValue, HealthFigure, IntervalTimeBoundary, IntervalTimeEvidence,
    MetricFigure, StateInterval, TagApplied,
};
pub use fused::CommandFused;
use serde_json::Value;
pub use shell::{CommandExecuted, CommandImported, CommandReported, ShellSession};

/// A kind's role when reading a time span.
#[derive(
    Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, crate::DbCheck,
)]
#[serde(rename_all = "snake_case")]
pub enum RecallClass {
    State,
    Act,
    Incident,
    Ambient,
    Measure,
    Presentation,
}

#[derive(Clone, Copy, Debug)]
pub struct IncidentRule {
    pub field: &'static str,
    pub values: &'static [&'static str],
}

impl RegisteredEventType {
    const fn incidents(mut self, rules: &'static [IncidentRule]) -> Self {
        self.incidents = rules;
        self
    }
}

const FAILED_CHECK: &[IncidentRule] = &[
    IncidentRule {
        field: "status",
        values: &["failure", "error"],
    },
    IncidentRule {
        field: "conclusion",
        values: &["failure", "timed_out"],
    },
];

/// A registered event type, as the schema registry stores it.
#[derive(Clone, Debug)]
pub struct RegisteredEventType {
    pub recall_class: RecallClass,
    /// A visible field matching one of these alternatives promotes this reading to an incident.
    pub incidents: &'static [IncidentRule],
    /// Search read models maintained for this bundled kind.
    pub search_fields: Option<crate::kinds::SearchFields>,
    pub event_type: &'static str,
    pub replace: crate::ReplaceRule,
    /// See [`crate::EventPayload::KEEP_KNOWN`].
    pub keep_known: &'static [&'static str],
    pub declaration: fn() -> &'static crate::KindDeclaration,
    pub json_schema: fn() -> Value,
    /// Build an event of this type from a JSON payload, as arriving over the
    /// NATS ingress: the payload is decoded into the Rust type first, then
    /// the kind's declaration is evaluated exactly as for in-process sources.
    pub build: Build,
    /// Validate and normalize the payload without assigning event metadata or an order.
    pub normalize: fn(&Value) -> Result<Value, crate::BuildError>,
}

/// See [`RegisteredEventType::build`].
pub type Build = fn(
    &Value,
    &str,
    crate::Origin,
    crate::ReadingOrder,
    [u8; 32],
    crate::Class,
) -> Result<crate::Event, crate::BuildError>;

const fn info<P: EventPayload>(recall_class: RecallClass) -> RegisteredEventType {
    RegisteredEventType {
        recall_class,
        incidents: &[],
        search_fields: P::SEARCH_FIELDS,
        event_type: P::EVENT_TYPE,
        replace: P::REPLACE,
        keep_known: P::KEEP_KNOWN,
        declaration: P::declaration,
        json_schema: P::payload_schema,
        build: build_from_json::<P>,
        normalize: normalize_from_json::<P>,
    }
}

fn build_from_json<P: EventPayload>(
    payload: &Value,
    source: &str,
    origin: crate::Origin,
    reading_order: crate::ReadingOrder,
    record_hash: [u8; 32],
    class: crate::Class,
) -> Result<crate::Event, crate::BuildError> {
    let typed = decode_payload::<P>(payload)?;
    crate::Event::build(&typed, source, origin, reading_order, record_hash, class)
}
fn normalize_from_json<P: EventPayload>(payload: &Value) -> Result<Value, crate::BuildError> {
    let value = serde_json::to_value(decode_payload::<P>(payload)?)
        .map_err(|e| crate::BuildError::Payload(P::EVENT_TYPE.into(), e.to_string()))?;
    if !value.is_object() {
        return Err(crate::BuildError::NotAnObject(P::EVENT_TYPE.into()));
    }
    Ok(value)
}
fn decode_payload<P: EventPayload>(payload: &Value) -> Result<P, crate::BuildError> {
    use serde::de::IntoDeserializer;
    let typed: P =
        serde_path_to_error::deserialize(payload.clone().into_deserializer()).map_err(|error| {
            let mut pointer = error
                .path()
                .iter()
                .map(|s| s.to_string().replace('~', "~0").replace('/', "~1"))
                .collect::<Vec<_>>()
                .join("/");
            let mut keyword = "decode";
            let reason = error.inner().to_string();
            if pointer.is_empty()
                && let Some(field) = reason
                    .strip_prefix("missing field `")
                    .and_then(|s| s.strip_suffix('`'))
                && P::payload_schema()
                    .get("properties")
                    .and_then(Value::as_object)
                    .is_some_and(|fields| fields.contains_key(field))
            {
                pointer = field.replace('~', "~0").replace('/', "~1");
                keyword = "required";
            }
            crate::BuildError::Payload(P::EVENT_TYPE.into(), format!("{keyword} at /{pointer}"))
        })?;
    Ok(typed)
}

/// Bundled metadata is immutable for this executable. Admission compares a
/// saved declaration with these values once per kind in its batch.
pub fn declarations() -> &'static [crate::KindDeclaration] {
    static DECLARATIONS: std::sync::OnceLock<Vec<crate::KindDeclaration>> =
        std::sync::OnceLock::new();
    DECLARATIONS.get_or_init(|| {
        ALL.iter()
            .map(|kind| (kind.declaration)().clone())
            .collect()
    })
}

type Definitions =
    std::collections::BTreeMap<&'static crate::KindRef, (&'static crate::KindDeclaration, String)>;

/// Exact executable definitions, indexed by version as well as name.
pub fn definitions() -> &'static Definitions {
    static DEFINITIONS: std::sync::LazyLock<Definitions> = std::sync::LazyLock::new(|| {
        declarations()
            .iter()
            .map(|d| (&d.kind, (d, d.definition_hash())))
            .collect()
    });
    &DEFINITIONS
}

/// Every bundled payload validator. Outside kinds are stored declarations.
pub const ALL: &[RegisteredEventType] = &[
    info::<signal::RuleWritten>(RecallClass::Presentation),
    info::<signal::DeliveryRecorded>(RecallClass::Presentation),
    info::<signal::OutcomeRecorded>(RecallClass::Presentation),
    info::<signal::ReportReceived>(RecallClass::Presentation),
    info::<analysis::AnalysisRequest>(RecallClass::Presentation),
    info::<analysis::AnalysisPanel>(RecallClass::Presentation),
    info::<analysis::RecipeAnswer>(RecallClass::Presentation),
    info::<analysis::Finding>(RecallClass::Presentation),
    info::<coverage::SourceCoverage>(RecallClass::Measure),
    info::<work::ProjectSpan>(RecallClass::State),
    info::<query::Mark>(RecallClass::Act),
    info::<query::Saved>(RecallClass::Presentation),
    info::<documents::DocumentCaptured>(RecallClass::Ambient),
    info::<library::FilenameHints>(RecallClass::Presentation),
    info::<imported_text::TranscriptCue>(RecallClass::Ambient),
    info::<imported_text::OcrText>(RecallClass::Ambient),
    info::<bus::BusMessage>(RecallClass::Ambient),
    info::<bus::BusBootstrap>(RecallClass::State),
    info::<bus::NotificationReply>(RecallClass::Act),
    info::<capture::Gap>(RecallClass::Incident),
    info::<forecast::Issued>(RecallClass::Act),
    info::<forecast::Resolved>(RecallClass::Presentation),
    info::<CommandExecuted>(RecallClass::Act),
    info::<CommandImported>(RecallClass::Act),
    info::<CommandReported>(RecallClass::Act),
    info::<finance::TransactionPosted>(RecallClass::Act),
    info::<finance::JournalDirective>(RecallClass::Act),
    info::<finance::JournalImported>(RecallClass::Ambient),
    // Desktop
    info::<desktop::WindowFocused>(RecallClass::State),
    info::<desktop::WindowOpened>(RecallClass::Act),
    info::<desktop::WindowClosed>(RecallClass::Act),
    info::<desktop::WindowMoved>(RecallClass::Act),
    info::<desktop::WindowTitleChanged>(RecallClass::Ambient),
    info::<desktop::WorkspaceSwitched>(RecallClass::Act),
    info::<desktop::MonitorFocused>(RecallClass::State),
    info::<desktop::DesktopOther>(RecallClass::Ambient),
    // Session
    info::<session::NotificationShown>(RecallClass::Act),
    info::<session::NotificationClosed>(RecallClass::Act),
    info::<session::NotificationAction>(RecallClass::Act),
    info::<session::ClipboardCopied>(RecallClass::Act),
    info::<session::PlayerChanged>(RecallClass::State),
    info::<session::EditorReport>(RecallClass::Act),
    info::<session::TerminalReport>(RecallClass::Ambient),
    info::<session::MediaSegment>(RecallClass::Ambient),
    info::<session::FrameCaptured>(RecallClass::Ambient),
    info::<session::AccessibilityText>(RecallClass::Ambient),
    info::<session::ScreenText>(RecallClass::Ambient),
    info::<session::PageFetched>(RecallClass::Act),
    info::<desktop::WindowRow>(RecallClass::State),
    info::<desktop::WindowSpan>(RecallClass::State),
    info::<desktop::PresenceSpan>(RecallClass::State),
    info::<desktop::PresenceInterval>(RecallClass::State),
    info::<desktop::BrowserTabActive>(RecallClass::State),
    info::<desktop::ActivityWatchOther>(RecallClass::Ambient),
    info::<desktop::WindowSampled>(RecallClass::Ambient),
    // Machine
    info::<machine::JournalEntry>(RecallClass::Ambient).incidents(&[IncidentRule {
        field: "priority",
        values: &["0", "1", "2", "3", "4"],
    }]),
    info::<machine::LakeObservation>(RecallClass::Ambient),
    info::<machine::FileChanged>(RecallClass::Act),
    info::<machine::TerminalSession>(RecallClass::State),
    info::<machine::TerminalOutput>(RecallClass::Ambient),
    info::<machine::TerminalScreen>(RecallClass::Ambient),
    info::<machine::ScrollbackCaptured>(RecallClass::Ambient),
    info::<machine::ScrollbackWindow>(RecallClass::Ambient),
    info::<desktop::DomainUsage>(RecallClass::Measure),
    // Keyboard and pointer
    info::<input::KeyPressed>(RecallClass::Ambient),
    info::<input::KeyReleased>(RecallClass::Ambient),
    info::<input::PointerButton>(RecallClass::Ambient),
    info::<input::PointerMoved>(RecallClass::Ambient),
    info::<input::PointerScrolled>(RecallClass::Ambient),
    info::<input::InputLogger>(RecallClass::Ambient),
    // Accessibility, audio, devices, network and the room
    info::<peripheral::DisplaySampled>(RecallClass::Ambient),
    info::<peripheral::BatterySampled>(RecallClass::Ambient),
    info::<peripheral::BluetoothAudioSampled>(RecallClass::Ambient),
    info::<environment::AirSampled>(RecallClass::Ambient),
    info::<system::UnitStarted>(RecallClass::State),
    info::<system::UnitStopped>(RecallClass::Ambient).incidents(&[IncidentRule {
        field: "outcome",
        values: &["failed", "start_failed"],
    }]),
    info::<system::UnitReloaded>(RecallClass::Ambient),
    info::<system::BootStarted>(RecallClass::State),
    info::<system::SleepStarted>(RecallClass::State),
    info::<system::SleepEnded>(RecallClass::State),
    info::<system::ShutdownStarted>(RecallClass::State),
    info::<system::DeviceChanged>(RecallClass::Ambient),
    // Machine records and the router
    info::<records::GenerationActivated>(RecallClass::Act),
    info::<records::BackupChecked>(RecallClass::Ambient).incidents(&[
        IncidentRule {
            field: "ok",
            values: &["false"],
        },
        IncidentRule {
            field: "state",
            values: &["red"],
        },
    ]),
    info::<records::BackupDrilled>(RecallClass::Ambient),
    info::<records::TaskStoreDrilled>(RecallClass::Ambient),
    info::<records::SandboxAuditFinding>(RecallClass::Incident),
    info::<records::UsageAssessed>(RecallClass::Measure),
    info::<records::UsageCensusTaken>(RecallClass::Measure),
    info::<records::ConfigDriftChecked>(RecallClass::Ambient),
    info::<records::ExperimentStarted>(RecallClass::Act),
    info::<records::ExperimentRun>(RecallClass::Ambient),
    info::<router::RouterLogLine>(RecallClass::Ambient),
    info::<router::DhcpLeaseSampled>(RecallClass::Ambient),
    info::<router::DeviceTrafficSampled>(RecallClass::Ambient),
    info::<router::WifiClientSampled>(RecallClass::Ambient),
    // Machine telemetry
    info::<telemetry::ResourceCounter>(RecallClass::Ambient),
    info::<telemetry::ResourceSampled>(RecallClass::Ambient),
    info::<telemetry::ProcessKilled>(RecallClass::Incident),
    info::<telemetry::HardwareState>(RecallClass::State),
    // Code and the development tools observed
    info::<code::GitCommit>(RecallClass::Act),
    // Sinex's own state
    info::<telemetry::SinexTelemetry>(RecallClass::Ambient),
    info::<code::GitRefUpdated>(RecallClass::Act),
    info::<code::GithubPullRequest>(RecallClass::Act),
    info::<code::GithubReview>(RecallClass::Act),
    info::<code::GithubCheck>(RecallClass::Ambient).incidents(FAILED_CHECK),
    info::<code::GithubWorkflowRun>(RecallClass::Ambient).incidents(FAILED_CHECK),
    info::<code::GithubIssue>(RecallClass::Act),
    info::<work::AgentctlEvent>(RecallClass::Act),
    // Derived
    info::<CommandFused>(RecallClass::Act),
    info::<fused::MailFused>(RecallClass::Act),
    info::<fused::ConsideredPair>(RecallClass::Presentation),
    info::<duplicate::Duplicate>(RecallClass::Presentation),
    info::<ShellSession>(RecallClass::State),
    info::<StateInterval>(RecallClass::State),
    info::<MetricFigure>(RecallClass::Measure),
    info::<HealthFigure>(RecallClass::Measure),
    info::<ActivitySpan>(RecallClass::State),
    info::<ActivityWindow>(RecallClass::State),
    info::<ActivitySession>(RecallClass::State),
    info::<activity::InputCoverageInterval>(RecallClass::State),
    info::<portfolio::InputBout>(RecallClass::State),
    info::<portfolio::InputWorkload>(RecallClass::Measure),
    info::<portfolio::RhythmDeviation>(RecallClass::Measure),
    info::<portfolio::MarkLink>(RecallClass::Presentation),
    info::<work::WorkAct>(RecallClass::Act),
    info::<work::WorkCoverage>(RecallClass::Measure),
    info::<embedding::SuppliedEmbedding>(RecallClass::Presentation),
    info::<embedding::TextEmbedding>(RecallClass::Presentation),
    info::<work::WorkEpisode>(RecallClass::State),
    info::<work::WorkSuspension>(RecallClass::Act),
    info::<work::WorkResumption>(RecallClass::Act),
    info::<work::ContextPack>(RecallClass::Presentation),
    info::<work::ActivityDay>(RecallClass::Presentation),
    info::<TagApplied>(RecallClass::Act),
    info::<ConversationDay>(RecallClass::Presentation),
    // Browsing, listening, reading, notes, communication
    info::<browser::BrowserVisit>(RecallClass::Act),
    info::<browser::BrowserUrl>(RecallClass::Ambient),
    info::<browser::BrowserHistoryEntry>(RecallClass::Act),
    info::<browser::LinkFollowed>(RecallClass::Act),
    info::<browser::ReadingStackChanged>(RecallClass::Act),
    info::<media::MusicPlayed>(RecallClass::State),
    info::<media::BookmarkSaved>(RecallClass::Act),
    info::<media::NoteDocument>(RecallClass::Act),
    info::<communication::ChatMessage>(RecallClass::Act),
    info::<communication::MailMessage>(RecallClass::Act),
    info::<communication::CallLogged>(RecallClass::Act),
    info::<gmail::ProviderMessage>(RecallClass::Act),
    info::<gmail::MailChanged>(RecallClass::Act),
    info::<gmail::HistoryGap>(RecallClass::Incident),
    info::<gmail::ProviderMissing>(RecallClass::Incident),
    // Account exports
    info::<account::ServiceAccessed>(RecallClass::Ambient),
    info::<account::AccountDevice>(RecallClass::State),
    info::<account::ActionRecorded>(RecallClass::Act),
    info::<account::VideoWatched>(RecallClass::Act),
    info::<account::VideoSearched>(RecallClass::Act),
    info::<account::NoteObserved>(RecallClass::Act),
    info::<account::TaskRevised>(RecallClass::Act),
    info::<account::PurchaseObserved>(RecallClass::Act),
    info::<account::CalendarEvent>(RecallClass::State),
    info::<account::CalendarInstance>(RecallClass::State),
    info::<account::AccountRow>(RecallClass::Ambient),
    info::<account::LocationSample>(RecallClass::State),
    info::<communication::ConversationMessage>(RecallClass::Act),
    info::<media::BookStatus>(RecallClass::State),
    info::<health::HealthRecord>(RecallClass::Ambient),
    info::<social::PostPublished>(RecallClass::Act),
    info::<social::VoteCast>(RecallClass::Act),
    info::<social::NotificationReceived>(RecallClass::Act),
    info::<social::AccountSetting>(RecallClass::State),
    info::<operator::LogEntry>(RecallClass::Act),
    info::<operator::SteeringRow>(RecallClass::Act),
    // Library
    info::<library::FileCopy>(RecallClass::Ambient),
    info::<library::DocumentNoText>(RecallClass::Ambient),
    info::<library::DocumentText>(RecallClass::Ambient),
    info::<library::Item>(RecallClass::Ambient),
    info::<library::Rendition>(RecallClass::Ambient),
    info::<library::Curation>(RecallClass::Act),
    info::<library::View>(RecallClass::Act),
];

/// The registered type named `event_type`, for code that holds a type name
/// read from the database and needs the static one.
pub fn find(event_type: &str) -> Option<&'static RegisteredEventType> {
    ALL.iter().find(|k| k.event_type == event_type)
}

/// Rust validators are tied to the complete contract of one kind
/// version. Stored documentation can predate the executable.
pub fn validator_for(declaration: &crate::KindDeclaration) -> Option<&'static RegisteredEventType> {
    ALL.iter()
        .zip(declarations())
        .find(|(_, bundled)| bundled.kind == declaration.kind && bundled.same_contract(declaration))
        .map(|(kind, _)| kind)
}

/// Whether an event records Sinex's own sampled state.
pub fn is_telemetry(event_type: &str) -> bool {
    telemetry::TYPES.contains(&event_type)
}

#[cfg(test)]
mod tests;
