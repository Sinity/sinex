//! Host facts and format declarations used to find inputs without changing them.
use crate::{Binding, InputFormat, Settings};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::PathBuf;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CapturedBy {
    System,
    Session,
}

/// A location relative to a host-declared root, or an application environment variable.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct Location {
    pub root: &'static str,
    pub path: &'static str,
}

impl Location {
    pub const fn new(root: &'static str, path: &'static str) -> Self {
        Self { root, path }
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct CaptureStream {
    pub spool: &'static str,
    pub options: &'static [CaptureOption],
    pub capabilities: &'static [&'static str],
}

/// A capture option declared with its value's type.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct CaptureOption {
    pub name: &'static str,
    pub value: CaptureValue,
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(untagged)]
pub enum CaptureValue {
    Text(&'static str),
    Boolean(bool),
}

impl CaptureStream {
    pub fn settings(&self) -> Value {
        Value::Object(
            self.options
                .iter()
                .map(|option| {
                    (
                        option.name.to_owned(),
                        serde_json::to_value(option.value).expect("capture value"),
                    )
                })
                .collect(),
        )
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct DiscoverySpec {
    /// The exclusion to use only when the deployment has made no choice.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_exclusion: Option<&'static str>,
    pub captured_by: CapturedBy,
    pub locations: &'static [Location],
    pub capabilities: &'static [&'static str],
    pub credentials: &'static [&'static str],
    pub streams: &'static [CaptureStream],
}

impl DiscoverySpec {
    pub const DEFAULT: Self = Self {
        default_exclusion: None,
        captured_by: CapturedBy::System,
        locations: &[],
        capabilities: &[],
        credentials: &[],
        streams: &[],
    };
    pub const fn system(locations: &'static [Location]) -> Self {
        Self {
            locations,
            ..Self::DEFAULT
        }
    }
}

pub type Capture =
    fn(&Binding, &DiscoveryContext, &crate::capture::CaptureStop) -> Result<u64, String>;

/// What a deployment sets for one source. Where its inputs are is never a
/// setting: discovery finds them at canonical locations.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct SourceConfig {
    pub zone: Option<String>,
    pub class: Option<sinex_model::Class>,
    pub options: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Exclusion {
    pub reason: String,
}

/// All paths are supplied by the host or derived from the application's declared roots.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct DiscoveryContext {
    /// Runtime default only for planners that interpret local times.
    #[serde(skip)]
    pub local_zone: Option<jiff::tz::TimeZone>,
    pub host: String,
    pub home: Option<PathBuf>,
    pub data_home: Option<PathBuf>,
    pub config_home: Option<PathBuf>,
    pub runtime_dir: Option<PathBuf>,
    pub input_roots: BTreeMap<String, Vec<PathBuf>>,
    pub inputs: BTreeMap<String, Vec<PathBuf>>,
    pub environment: BTreeMap<String, String>,
    pub spool: PathBuf,
    pub layout_file: Option<PathBuf>,
    pub watch: Vec<PathBuf>,
    pub sources: BTreeMap<String, SourceConfig>,
    pub exclude: BTreeMap<String, Option<Exclusion>>,
}

/// Why an input cannot be read now. Unavailable is a state, never an empty
/// source.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Cause {
    /// The input does not exist on this host.
    NotPresent,
    /// The host has not configured the root that locates the input.
    UndeclaredRoot,
    /// The input exists and this account may not read it.
    PermissionDenied,
    /// The input needs a credential the host does not have.
    AwaitingCredentials,
    /// The host lacks what the input needs: a display server, a bus, a program.
    NotApplicable,
    /// Reading the input or planning its bindings failed.
    Failed,
}

/// What discovery knows about one input before any record is read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Availability {
    /// Found and read: an existing input, or a stream captured into a spool.
    Capturing,
    Unavailable(Cause),
    /// The operator excluded the source, with a reason.
    Excluded,
    /// Records are written by request; there is no input to find.
    OnDemand,
    /// Captured by an outside producer (a session producer or a capture unit),
    /// which alone knows its state.
    ProducerReported,
}

/// The declared spool and the capabilities missing at discovery time.
/// The public discovery report exposes only whether this input is a capture.
#[derive(Clone, Debug)]
pub struct DiscoveredStream {
    pub spool: &'static str,
    pub missing: Vec<&'static str>,
}

fn is_capture<S: serde::Serializer>(
    capture: &Option<DiscoveredStream>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_bool(capture.is_some())
}

#[derive(Clone, Debug, Serialize)]
pub struct DiscoveredInput {
    pub format: String,
    pub source: String,
    pub input: Option<PathBuf>,
    pub settings: Settings,
    pub availability: Availability,
    /// Present for acquisition into a spool, absent for an existing input.
    #[serde(serialize_with = "is_capture")]
    pub capture: Option<DiscoveredStream>,
    pub reason: Option<String>,
    /// Planned bindings preserve each format's distinguishing suffix.
    pub bindings: Vec<Binding>,
}

pub type Discover = fn(&InputFormat, &DiscoveryContext) -> Vec<DiscoveredInput>;

impl DiscoveryContext {
    /// Runtime facts of the account doing discovery. System services receive the
    /// operator's roots explicitly instead of using their own home directory.
    pub fn from_environment(
        host: &str,
        spool: PathBuf,
        environment: BTreeMap<String, String>,
    ) -> Self {
        // A variable set to the empty string counts as unset, as the XDG base
        // directory specification says.
        let get = |variable: &str| {
            environment
                .get(variable)
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
        };
        let home = get("HOME");
        let root =
            |variable, suffix| get(variable).or_else(|| home.as_ref().map(|h| h.join(suffix)));
        Self {
            host: host.into(),
            data_home: root("XDG_DATA_HOME", ".local/share"),
            config_home: root("XDG_CONFIG_HOME", ".config"),
            home,
            runtime_dir: get("XDG_RUNTIME_DIR"),
            environment,
            spool,
            ..Self::default()
        }
    }
}

/// The generated host configuration shared by discovery and capture producers.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Configuration {
    pub sources: BTreeMap<String, SourceConfig>,
    pub exclude: BTreeMap<String, Option<Exclusion>>,
    pub discovery: DiscoveryContext,
    pub derivations: BTreeMap<String, bool>,
    /// Daemon-only derivation settings pass through capture configuration unchanged.
    pub tags: Vec<serde_json::Value>,
    pub activity: serde_json::Value,
    pub project_attribution: serde_json::Value,
    #[serde(default)]
    pub rhythm: serde_json::Value,
    pub signals: serde_json::Value,
}

impl Configuration {
    pub fn load(path: &std::path::Path) -> Result<Self, String> {
        let bytes = std::fs::read(path).map_err(|error| format!("{}: {error}", path.display()))?;
        serde_json::from_slice(&bytes).map_err(|error| format!("{}: {error}", path.display()))
    }

    pub fn runs(&self, name: &str) -> bool {
        self.derivations.get(name).copied().unwrap_or(true)
    }

    pub fn context(&self, host: &str) -> DiscoveryContext {
        let mut context = self.discovery.clone();
        context.host = host.into();
        context.sources.clone_from(&self.sources);
        context.exclude.clone_from(&self.exclude);
        context
    }

    /// The discovery context of a producer run with this rendered
    /// configuration. Configured home, XDG paths, roots, inputs, layout and
    /// environment values win over the process's own. An XDG path the
    /// deployment leaves empty derives from its configured home; process facts
    /// fill only what the deployment says nothing about. The command line's
    /// host and spool are used as given, and its watch roots, when it names
    /// any, replace the configured ones.
    pub fn resolve(
        &self,
        host: &str,
        spool: PathBuf,
        process_environment: BTreeMap<String, String>,
        watch: &[PathBuf],
    ) -> DiscoveryContext {
        let mut context = self.context(host);
        let mut environment = process_environment;
        environment.extend(self.discovery.environment.clone());
        let process = DiscoveryContext::from_environment(host, spool, environment);
        let under_home = |suffix: &str| context.home.as_ref().map(|home| home.join(suffix));
        let data_home = under_home(".local/share");
        let config_home = under_home(".config");
        context.data_home = context.data_home.take().or(data_home).or(process.data_home);
        context.config_home = context
            .config_home
            .take()
            .or(config_home)
            .or(process.config_home);
        context.home = context.home.take().or(process.home);
        context.runtime_dir = context.runtime_dir.take().or(process.runtime_dir);
        context.environment = process.environment;
        context.spool = process.spool;
        if !watch.is_empty() {
            context.watch = watch.to_vec();
        }
        context
    }
}

#[cfg(test)]
mod tests;
