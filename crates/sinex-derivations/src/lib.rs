//! Derivations as pure functions. Two kinds:
//!
//! - a **per-event derivation** reads committed events in commit order and
//!   writes zero or more outputs for each (document text, OCR, mark linking);
//! - a **keyed derivation** keeps each key's outputs equal to a function of the
//!   key's current inputs (fused records, sessions, activity spans, intervals,
//!   figures).
//!
//! Admission marks keys dirty when an input of a keyed derivation is admitted
//! or archived: the keys its key function names, and the keys whose recorded
//! reads covered it; the driver in `sinexd` recomputes only dirty keys and submits
//! the outputs as a `Derived` batch that replaces the key's previous outputs.
//! Order independence holds by construction: `compute` always sees the key's
//! full current input set, sorted by `ts_orig`.
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use sinex_model::clock::IntervalKind;
pub use sinex_model::derivation::Wait;
use sinex_model::derivation::{InputQuery, InputRange, Kind, Neighbour};
use sinex_model::time_settings::TimeSettings;
use sinex_model::{Event, EventId, Timestamp};

pub mod accessibility;
pub mod activity;
pub mod activitywatch;
pub mod attribution;
pub mod bus;
pub mod calendar;
pub mod conversation;
pub mod derived_event;
pub mod embedding;
pub mod figures;
pub mod fusion;
pub mod health;
pub mod keys;
pub mod library;
pub mod observed;
pub mod portfolio;
pub mod presence;
pub mod session;
pub mod state_interval;
pub mod tags;
pub mod terminal;
pub mod unit_interval;
pub mod work;

/// What a key function sees of an admitted or archived event.
#[derive(Clone, Copy, Debug)]
pub struct KeyView<'a> {
    pub event_type: &'a str,
    pub ts_orig: Option<Timestamp>,
    pub payload: &'a Value,
}

/// The declarations of the interval kinds a window reads by overlap. The
/// store keeps ends only for declared interval kinds, so naming any other
/// type is a defect in the derivation.
pub(crate) fn overlapping(event_types: &[&str]) -> Vec<&'static IntervalKind> {
    event_types
        .iter()
        .map(|event_type| {
            IntervalKind::of(event_type)
                .unwrap_or_else(|| panic!("{event_type} is not a declared interval kind"))
        })
        .collect()
}

/// Whether a key can still receive inputs. Joins take closed inputs only;
/// open keys are visible as provisional snapshots.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyState {
    Open,
    Closed,
}

/// Configuration and clocks a derivation may read, so `compute` stays pure.
#[derive(Clone, Debug)]
pub struct Env {
    /// The outside input versions visible in the same snapshot as the readings.
    pub outside_classes:
        std::collections::BTreeMap<sinex_model::KindRef, sinex_model::event_types::RecallClass>,
    pub now: Timestamp,
    /// The operator's zone and logical-day start, one setting.
    pub time_settings: TimeSettings,
    pub settings: Value,
}

impl Env {
    pub fn at(now: Timestamp, time_settings: TimeSettings) -> Self {
        Self {
            outside_classes: Default::default(),
            now,
            time_settings,
            settings: Value::Null,
        }
    }
}

/// What one key's computation produced.
#[derive(Clone, Debug, Default)]
pub struct Computed {
    pub error: Option<sinex_model::BuildError>,
    pub outputs: Vec<Event>,
    /// Computed alongside the outputs, before their boundaries are clipped.
    pub wait: Option<Wait>,
}

impl Computed {
    /// One key publishes its complete output set or its first typed failure.
    pub fn from_outputs(
        outputs: impl IntoIterator<Item = Result<Event, sinex_model::BuildError>>,
        wait: Option<Wait>,
    ) -> Self {
        match outputs.into_iter().collect::<Result<Vec<_>, _>>() {
            Ok(outputs) => Self {
                outputs,
                wait,
                error: None,
            },
            Err(error) => Self {
                error: Some(error),
                ..Self::default()
            },
        }
    }
}

/// Supplemental reads determined by the primary window's evidence.
/// The runner resolves these in the same snapshot and records all spans.
pub type Context<K> = fn(&K, &[Event], &Env) -> Vec<InputQuery>;

pub trait Keyed: Send + Sync {
    type Key: Serialize + DeserializeOwned + Send + Sync;
    const HISTORY: sinex_model::DerivationHistory = sinex_model::DerivationHistory::Recompute;
    /// Registered name, also the `derivation.dirty` key.
    const NAME: &'static str;
    const VERSION: u32;
    const USES_TIME_SETTINGS: bool = false;
    const INPUTS: &'static [&'static str];
    const OUTPUTS: &'static [&'static str];

    fn version(&self) -> u32 {
        Self::VERSION
    }

    /// The keys an input event affects. Windows are keyed by `ts_orig`, so a
    /// late or historical event lands in the right key.
    fn keys_for(&self, input: &KeyView<'_>, env: &Env) -> Vec<Self::Key>;

    fn inputs(&self, key: &Self::Key, env: &Env) -> Option<InputQuery>;

    const CONTEXT: Option<Context<Self::Key>> = None;

    /// Whether this key's inputs are exactly the events `keys_for` names it
    /// for. The store then keeps that list as the events are admitted, and
    /// the key is read by event ID; `inputs` adds what no event names the
    /// key for (a neighbour of a rare kind). A key selected by a payload
    /// field rather than a time window declares this: events are not
    /// reachable by payload field.
    const STORE_ALL_INPUTS: bool = false;

    fn stores_inputs(&self, _: &Self::Key) -> bool {
        Self::STORE_ALL_INPUTS
    }
    fn reads_type(&self, event_type: &str) -> bool {
        Self::INPUTS.contains(&event_type)
    }

    /// The key's outputs, as events derived from `inputs` (each names its
    /// parents). `inputs` are sorted by `ts_orig`, then commit order.
    fn compute(&self, key: &Self::Key, inputs: &[Event], env: &Env) -> Computed;

    fn key_state(&self, _: &Self::Key, _: &Env) -> KeyState {
        KeyState::Closed
    }
}

/// One input of a per-event derivation: the committed event, and the stored
/// bytes the derivation reads for it ([`Reads`]), when there are any.
#[derive(Clone, Copy, Debug)]
pub struct Input<'a> {
    pub event: &'a Event,
    pub bytes: Option<&'a [u8]>,
}

/// Which stored bytes a per-event derivation reads for each input. Stored
/// bytes are content-addressed and never change, so the output is still a
/// function of the input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reads {
    Nothing,
    /// The material the input cites (a screen still).
    Material,
    /// The member of its material that the input's record starts: one file
    /// of a directory capture (a captured document's bytes).
    Member,
    /// The stored blob a payload field names (a library copy's `content`);
    /// none when the field is absent or the bytes were not stored.
    Blob(&'static str),
}

/// Why one input could not produce outputs. Native build failures keep their
/// typed field diagnosis instead of being flattened into arbitrary text.
#[derive(Debug, thiserror::Error)]
pub enum ComputationError {
    #[error(transparent)]
    Build(#[from] sinex_model::BuildError),
    #[error("{0}")]
    Input(String),
    /// A failed read or local resource can be retried; it is not bad input.
    #[error("{0}")]
    Unavailable(String),
}

impl From<String> for ComputationError {
    fn from(reason: String) -> Self {
        Self::Input(reason)
    }
}
impl From<&str> for ComputationError {
    fn from(reason: &str) -> Self {
        Self::Input(reason.into())
    }
}
impl ComputationError {
    /// Unknown reader error text can contain input data. Keep only its class
    /// in stored diagnostics; native build failures have a safe field pointer.
    pub fn failure_reason(&self) -> String {
        match self {
            Self::Build(error) => error.failure_reason(),
            Self::Input(_) => "input_unreadable".into(),
            Self::Unavailable(_) => "input_unavailable".into(),
        }
    }
}

pub trait PerEvent: Send + Sync {
    const HISTORY: sinex_model::DerivationHistory = sinex_model::DerivationHistory::Recompute;
    const NAME: &'static str;
    const VERSION: u32;
    const INPUTS: &'static [&'static str];
    const OUTPUTS: &'static [&'static str];
    /// A tool's availability and version may change what this run can read.
    fn version(&self) -> u32 {
        Self::VERSION
    }
    /// The stored bytes `derive` reads for each input.
    const READS: Reads = Reads::Nothing;
    /// Select bytes before the runner reads them: a document reader does not
    /// read an image or video simply because both are library copies.
    fn reads_for(&self, _: &Event) -> Reads {
        Self::READS
    }

    /// The input's outputs. An error fails this input alone; the driver counts
    /// it and moves on.
    fn derive(&self, input: Input<'_>, env: &Env) -> Result<Vec<Event>, ComputationError>;
}

/// The declared behaviour of a derivation.
#[derive(Clone, Copy, Debug)]
pub struct DerivationSpec {
    pub name: &'static str,
    pub history: sinex_model::DerivationHistory,
    pub inputs: &'static [&'static str],
    pub outputs: &'static [&'static str],
}

/// A keyed derivation with its type erased, for the registry, admission's
/// dirty-key marking and the driver.
pub trait AnyKeyed: Send + Sync {
    fn spec(&self) -> DerivationSpec;
    fn history_policy(&self) -> sinex_model::DerivationHistory {
        self.spec().history
    }
    fn name(&self) -> &'static str {
        self.spec().name
    }
    fn version(&self) -> u32;
    fn version_for(&self, _: &TimeSettings) -> u32 {
        self.version()
    }
    fn inputs_types(&self) -> &'static [&'static str] {
        self.spec().inputs
    }
    fn output_types(&self) -> &'static [&'static str] {
        self.spec().outputs
    }
    fn keys_for(&self, input: &KeyView<'_>, env: &Env) -> Vec<Value>;
    fn inputs(&self, key: &Value, env: &Env) -> Option<InputQuery>;

    fn context(&self) -> Option<Context<Value>> {
        None
    }
    /// Every key uses stored membership, reconstructible by whole-history
    /// discovery before first selection. Mixed key shapes remain eager.
    fn stores_all_inputs(&self) -> bool {
        false
    }
    fn stores_inputs(&self, _: &Value) -> bool {
        false
    }
    fn reads_type(&self, event_type: &str) -> bool {
        self.inputs_types().contains(&event_type)
    }
    fn compute(&self, key: &Value, inputs: &[Event], env: &Env) -> Computed;
    fn key_state(&self, key: &Value, env: &Env) -> KeyState;
    /// Why `key` is not a key of this version, as a refusal diagnosis. The
    /// input selectors read such a key as having no inputs; the runner
    /// decides whether that retires an obsolete key or refuses a broken one.
    fn key_error(&self, key: &Value) -> Option<String>;
}

impl<K: Keyed> AnyKeyed for K {
    fn spec(&self) -> DerivationSpec {
        DerivationSpec {
            name: K::NAME,
            history: K::HISTORY,
            inputs: K::INPUTS,
            outputs: K::OUTPUTS,
        }
    }
    fn version(&self) -> u32 {
        Keyed::version(self)
    }
    fn version_for(&self, time_settings: &TimeSettings) -> u32 {
        if !K::USES_TIME_SETTINGS {
            return self.version();
        }
        let mut hash = blake3::Hasher::new();
        hash.update(&self.version().to_le_bytes());
        hash.update(time_settings.label().as_bytes());
        1 + (u32::from_le_bytes(hash.finalize().as_bytes()[..4].try_into().unwrap()) >> 2)
    }
    fn keys_for(&self, input: &KeyView<'_>, env: &Env) -> Vec<Value> {
        Keyed::keys_for(self, input, env)
            .into_iter()
            .map(|key| serde_json::to_value(key).expect("derivation keys serialize"))
            .collect()
    }
    fn inputs(&self, key: &Value, env: &Env) -> Option<InputQuery> {
        Keyed::inputs(
            self,
            &serde_json::from_value::<K::Key>(key.clone()).ok()?,
            env,
        )
    }
    fn context(&self) -> Option<Context<Value>> {
        K::CONTEXT.map(|_| {
            (|key: &Value, inputs: &[Event], env: &Env| {
                serde_json::from_value::<K::Key>(key.clone())
                    .map_or_else(|_| Vec::new(), |key| K::CONTEXT.unwrap()(&key, inputs, env))
            }) as Context<Value>
        })
    }
    fn stores_all_inputs(&self) -> bool {
        K::STORE_ALL_INPUTS
    }
    fn stores_inputs(&self, key: &Value) -> bool {
        serde_json::from_value::<K::Key>(key.clone())
            .is_ok_and(|key| Keyed::stores_inputs(self, &key))
    }
    fn reads_type(&self, event_type: &str) -> bool {
        Keyed::reads_type(self, event_type)
    }
    fn compute(&self, key: &Value, inputs: &[Event], env: &Env) -> Computed {
        match serde_json::from_value::<K::Key>(key.clone()) {
            Ok(key) => Keyed::compute(self, &key, inputs, env),
            Err(error) => Computed {
                error: Some(sinex_model::BuildError::Key(error.to_string())),
                ..Computed::default()
            },
        }
    }
    fn key_state(&self, key: &Value, env: &Env) -> KeyState {
        serde_json::from_value::<K::Key>(key.clone())
            .map_or(KeyState::Closed, |key| Keyed::key_state(self, &key, env))
    }
    fn key_error(&self, key: &Value) -> Option<String> {
        serde_json::from_value::<K::Key>(key.clone())
            .err()
            .map(|error| sinex_model::BuildError::Key(error.to_string()).failure_reason())
    }
}

/// A per-event derivation with its type erased.
pub trait AnyPerEvent: Send + Sync {
    fn spec(&self) -> DerivationSpec;
    fn history_policy(&self) -> sinex_model::DerivationHistory {
        self.spec().history
    }
    fn name(&self) -> &'static str {
        self.spec().name
    }
    fn version(&self) -> u32;
    fn inputs_types(&self) -> &'static [&'static str] {
        self.spec().inputs
    }
    fn output_types(&self) -> &'static [&'static str] {
        self.spec().outputs
    }
    fn reads(&self, event: &Event) -> Reads;
    fn derive(&self, input: Input<'_>, env: &Env) -> Result<Vec<Event>, ComputationError>;
}

impl<P: PerEvent> AnyPerEvent for P {
    fn spec(&self) -> DerivationSpec {
        DerivationSpec {
            name: P::NAME,
            history: P::HISTORY,
            inputs: P::INPUTS,
            outputs: P::OUTPUTS,
        }
    }
    fn version(&self) -> u32 {
        PerEvent::version(self)
    }
    fn reads(&self, event: &Event) -> Reads {
        PerEvent::reads_for(self, event)
    }
    fn derive(&self, input: Input<'_>, env: &Env) -> Result<Vec<Event>, ComputationError> {
        PerEvent::derive(self, input, env)
    }
}

/// What the configuration declares for derivations.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Configuration {
    #[serde(default)]
    pub tags: Vec<tags::TagRule>,
    #[serde(default)]
    pub activity: activity::ActivityProfile,
    #[serde(default)]
    pub project_attribution: attribution::AttributionProfile,
    #[serde(default)]
    pub rhythm: portfolio::rhythm::RhythmProfile,
    #[serde(default)]
    pub screen_text: ScreenTextProfile,
}

/// How the local OCR engine reads screen stills: the operator's languages,
/// in the engine's names (`eng`, `pol`). A change is a new reader version.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScreenTextProfile {
    pub languages: Vec<String>,
}

impl Default for ScreenTextProfile {
    fn default() -> Self {
        Self {
            languages: vec!["eng".into()],
        }
    }
}

impl ScreenTextProfile {
    /// The engine's `-l` argument; refuses an empty list or a name that is
    /// not a plain language identifier.
    pub fn engine_languages(&self) -> Result<String, String> {
        if self.languages.is_empty() {
            return Err("screen_text.languages must name at least one language".into());
        }
        if let Some(bad) = self.languages.iter().find(|name| {
            name.is_empty()
                || !name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        }) {
            return Err(format!(
                "screen_text.languages: invalid language name {bad:?}"
            ));
        }
        Ok(self.languages.join("+"))
    }
}

/// Every keyed derivation, in dependency order.
pub fn keyed_with(configuration: &Configuration) -> Vec<Box<dyn AnyKeyed>> {
    let mut all: Vec<Box<dyn AnyKeyed>> = fusion::families()
        .iter()
        .map(|family| Box::new(fusion::Fusion(family)) as Box<dyn AnyKeyed>)
        .collect();
    all.extend::<[Box<dyn AnyKeyed>; 25]>([
        Box::new(library::LibraryItems),
        Box::new(session::ShellSessions),
        Box::new(terminal::Screens),
        Box::new(activitywatch::Windows),
        Box::new(activity::InputCoverage),
        Box::new(portfolio::input::InputWorkloads),
        Box::new(portfolio::rhythm::RhythmDeviations(
            configuration.rhythm.clone(),
        )),
        Box::new(work::WorkActs),
        Box::new(activity::ActivitySpans),
        Box::new(attribution::ProjectSpans(
            configuration.project_attribution.clone(),
        )),
        Box::new(activity::ActivityWindows),
        Box::new(activity::ActivitySessions(configuration.activity.clone())),
        Box::new(conversation::ConversationDays),
        Box::new(state_interval::StateIntervals),
        Box::new(unit_interval::UnitIntervals),
        Box::new(figures::HourlyMetrics),
        Box::new(figures::DailyMetrics),
        Box::new(presence::Presence),
        Box::new(work::WorkEpisodes),
        Box::new(work::ContextPacks),
        Box::new(work::ActivityDays),
        Box::new(health::HourlyFigures),
        Box::new(health::DailyFigures),
        Box::new(calendar::Instances),
        Box::new(portfolio::marks::MarkLinks),
    ]);
    all
}

/// Every pure per-event derivation. Those that need a local tool (screen text
/// through an OCR engine) are added by `sinexd`, which may run them.
pub fn per_event_with(configuration: &Configuration) -> Result<Vec<Box<dyn AnyPerEvent>>, String> {
    let mut all: Vec<Box<dyn AnyPerEvent>> = vec![
        Box::new(accessibility::Accessibility),
        Box::new(bus::DesktopBus),
        Box::new(embedding::Embeddings),
        Box::new(library::Hints),
    ];
    if !configuration.tags.is_empty() {
        all.push(Box::new(tags::TagApplier::new(configuration.tags.clone())?));
    }
    Ok(all)
}

/// The parent IDs of a set of input events, in input order, without repeats.
pub fn parents_of<'a>(inputs: impl IntoIterator<Item = &'a Event>) -> Vec<EventId> {
    let mut out: Vec<EventId> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for e in inputs {
        if seen.insert(e.id) {
            out.push(e.id);
        }
    }
    out
}
