//! Derivations as pure functions. Two kinds:
//!
//! - a **per-event derivation** reads committed events in commit order and
//!   writes zero or more outputs for each (document text, OCR, mark linking);
//! - a **keyed derivation** keeps each key's outputs equal to a function of the
//!   key's current inputs (fused records, sessions, activity spans, intervals,
//!   figures).
//!
//! Admission marks keys dirty when an input of a keyed derivation is admitted
//! or archived; the driver in `sinexd` recomputes only dirty keys and submits
//! the outputs as a `Derived` batch that replaces the key's previous outputs.
//! Order independence holds by construction: `compute` always sees the key's
//! full current input set, sorted by `ts_orig`.
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use sinex_model::clock::IntervalKind;
use sinex_model::derivation::{InputQuery, InputRange, Kind, Neighbour};
use sinex_model::time_settings::TimeSettings;
use sinex_model::{Event, EventId, Timestamp};

pub mod activity;
pub mod activitywatch;
pub mod attribution;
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

/// The time a stored output of a keyed derivation covers, by the payload
/// fields that record it. The store keeps this range for every live output
/// of the type, so the outputs an input's range overlaps are found by index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OutputRange {
    pub output_type: &'static str,
    pub start_field: &'static str,
    pub end_field: &'static str,
    /// A true field means the stored output is still open after its recorded end.
    pub open_field: Option<&'static str>,
    /// A stored output with no end stops overlapping after this field's
    /// time: something later bounded it without ending it.
    pub fence_field: Option<&'static str>,
}

/// An input can change a key whose existing output of `output_type` covers
/// part of this range ([`Keyed::OUTPUT_RANGES`] declares what an output
/// covers).
#[derive(Clone, Debug)]
pub struct AffectedRange {
    pub output_type: &'static str,
    pub start: Timestamp,
    pub end: Timestamp,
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
    pub now: Timestamp,
    /// The operator's zone and logical-day start, one setting.
    pub time_settings: TimeSettings,
    pub settings: Value,
}

impl Env {
    pub fn at(now: Timestamp, time_settings: TimeSettings) -> Self {
        Self {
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
    /// Some output still waits for input that may arrive later and outside
    /// the key's window (an interval still open, a session still growing).
    /// The driver recomputes such keys whenever the derivation runs again.
    pub waiting: bool,
    /// While waiting: the key of this derivation whose dirty mark recomputes
    /// this one. A waiting key that names none recomputes whenever the
    /// derivation has dirty keys.
    pub woken_by: Option<Value>,
}

impl Computed {
    /// One key publishes its complete output set or its first typed failure.
    pub fn from_outputs(
        outputs: impl IntoIterator<Item = Result<Event, sinex_model::BuildError>>,
        waiting: bool,
    ) -> Self {
        match outputs.into_iter().collect::<Result<Vec<_>, _>>() {
            Ok(outputs) => Self {
                outputs,
                waiting,
                error: None,
                woken_by: None,
            },
            Err(error) => Self {
                error: Some(error),
                ..Self::default()
            },
        }
    }
}

pub trait Keyed: Send + Sync {
    type Key: Serialize + DeserializeOwned + Send + Sync;
    const HISTORY: sinex_model::DerivationHistory = sinex_model::DerivationHistory::Recompute;
    /// Registered name, also the `derivation.dirty` key.
    const NAME: &'static str;
    const VERSION: u32;
    const USES_TIME_SETTINGS: bool = false;
    const INPUTS: &'static [&'static str];
    const OUTPUTS: &'static [&'static str];
    /// The output types whose stored outputs an input can change by
    /// overlapping them ([`Keyed::affected_ranges`]), with the fields that
    /// record what each covers.
    const OUTPUT_RANGES: &'static [OutputRange] = &[];

    fn version(&self) -> u32 {
        Self::VERSION
    }

    /// The keys an input event affects. Windows are keyed by `ts_orig`, so a
    /// late or historical event lands in the right key.
    fn keys_for(&self, input: &KeyView<'_>, env: &Env) -> Vec<Self::Key>;

    fn inputs(&self, key: &Self::Key, env: &Env) -> Option<InputQuery>;

    /// The live readings this key needs, named by event ID, including readings with unknown time.

    fn exact_inputs(&self, _: &Self::Key, _: &Env) -> Option<Vec<EventId>> {
        None
    }
    /// Whether this key's inputs are exactly the events `keys_for` names it
    /// for. The store then keeps that list as the events are admitted, and
    /// the key is read by event ID; `inputs` adds what no event names the
    /// key for (a neighbour of a rare kind). A key selected by a payload
    /// field rather than a time window declares this: events are not
    /// reachable by payload field.
    fn stores_inputs(&self, _: &Self::Key) -> bool {
        false
    }
    fn reads_type(&self, event_type: &str) -> bool {
        Self::INPUTS.contains(&event_type)
    }
    fn affected_ranges(&self, _: &KeyView<'_>, _: &Env) -> Vec<AffectedRange> {
        Vec::new()
    }
    fn nearby_inputs(&self, _: &KeyView<'_>, _: &Env) -> Option<InputQuery> {
        None
    }
    fn refresh_at(&self, _: &[Event], _: &[Event], _: &Env) -> Option<Timestamp> {
        None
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
    fn output_ranges(&self) -> &'static [OutputRange] {
        &[]
    }
    fn keys_for(&self, input: &KeyView<'_>, env: &Env) -> Vec<Value>;
    fn inputs(&self, key: &Value, env: &Env) -> Option<InputQuery>;
    fn exact_inputs(&self, _: &Value, _: &Env) -> Option<Vec<EventId>> {
        None
    }
    fn stores_inputs(&self, _: &Value) -> bool {
        false
    }
    fn reads_type(&self, event_type: &str) -> bool {
        self.inputs_types().contains(&event_type)
    }
    fn affected_ranges(&self, _: &KeyView<'_>, _: &Env) -> Vec<AffectedRange> {
        Vec::new()
    }
    fn nearby_inputs(&self, _: &KeyView<'_>, _: &Env) -> Option<InputQuery> {
        None
    }
    fn refresh_at(&self, _: &[Event], _: &[Event], _: &Env) -> Option<Timestamp> {
        None
    }
    fn compute(&self, key: &Value, inputs: &[Event], env: &Env) -> Computed;
    fn key_state(&self, key: &Value, env: &Env) -> KeyState;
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
    fn output_ranges(&self) -> &'static [OutputRange] {
        K::OUTPUT_RANGES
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
    fn exact_inputs(&self, key: &Value, env: &Env) -> Option<Vec<EventId>> {
        Keyed::exact_inputs(
            self,
            &serde_json::from_value::<K::Key>(key.clone()).ok()?,
            env,
        )
    }
    fn stores_inputs(&self, key: &Value) -> bool {
        serde_json::from_value::<K::Key>(key.clone())
            .is_ok_and(|key| Keyed::stores_inputs(self, &key))
    }
    fn reads_type(&self, event_type: &str) -> bool {
        Keyed::reads_type(self, event_type)
    }
    fn affected_ranges(&self, input: &KeyView<'_>, env: &Env) -> Vec<AffectedRange> {
        Keyed::affected_ranges(self, input, env)
    }
    fn nearby_inputs(&self, input: &KeyView<'_>, env: &Env) -> Option<InputQuery> {
        Keyed::nearby_inputs(self, input, env)
    }
    fn refresh_at(&self, inputs: &[Event], outputs: &[Event], env: &Env) -> Option<Timestamp> {
        Keyed::refresh_at(self, inputs, outputs, env)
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

/// What the configuration declares for derivations: the tag rules.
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
}

/// Every keyed derivation, in dependency order.
pub fn keyed() -> Vec<Box<dyn AnyKeyed>> {
    keyed_with(&Configuration::default())
}

pub fn keyed_with(configuration: &Configuration) -> Vec<Box<dyn AnyKeyed>> {
    builtin(configuration)
}

fn builtin(configuration: &Configuration) -> Vec<Box<dyn AnyKeyed>> {
    let mut all: Vec<Box<dyn AnyKeyed>> = fusion::families()
        .iter()
        .map(|family| Box::new(fusion::Fusion(family)) as Box<dyn AnyKeyed>)
        .collect();
    all.extend::<[Box<dyn AnyKeyed>; 24]>([
        Box::new(library::LibraryItems),
        Box::new(session::ShellSessions),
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
pub fn per_event() -> Vec<Box<dyn AnyPerEvent>> {
    per_event_with(&Configuration::default()).expect("empty rules are valid")
}

/// Pure per-event derivations using the declared rules.
pub fn per_event_with(configuration: &Configuration) -> Result<Vec<Box<dyn AnyPerEvent>>, String> {
    let mut all: Vec<Box<dyn AnyPerEvent>> =
        vec![Box::new(embedding::Embeddings), Box::new(library::Hints)];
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
