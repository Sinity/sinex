//! Read-only discovery from application locations and the host's declared inputs.
use crate::sources;
use serde_json::json;
pub use sinex_source_core::discovery::*;
use sinex_source_core::{Binding, BindingKey, InputFormat, Settings};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

#[cfg(not(feature = "full"))]
fn catalog_sources() -> &'static Vec<serde_json::Value> {
    static CATALOG: std::sync::OnceLock<Vec<serde_json::Value>> = std::sync::OnceLock::new();
    CATALOG.get_or_init(|| {
        let catalog: serde_json::Value =
            serde_json::from_str(include_str!("../../../nix/catalog.json"))
                .expect("generated catalog");
        catalog["sources"]
            .as_array()
            .expect("catalog sources")
            .clone()
    })
}

/// A recorded exclusion and an explicit inclusion (null) both take
/// precedence over the declaration. Never turn an absent setting into consent.
pub fn apply_exclusions(exclude: &mut BTreeMap<String, Option<Exclusion>>) {
    for format in sources::formats() {
        if let Some(reason) = format.discovery.default_exclusion {
            for spec in (format.specs)() {
                exclude.entry(spec.name.to_owned()).or_insert_with(|| {
                    Some(Exclusion {
                        reason: reason.to_owned(),
                    })
                });
            }
        }
    }
}

fn resolved(context: &DiscoveryContext) -> std::borrow::Cow<'_, DiscoveryContext> {
    let mut result = std::borrow::Cow::Borrowed(context);
    if sources::formats().iter().any(|format| {
        format.discovery.default_exclusion.is_some()
            && (format.specs)()
                .iter()
                .any(|spec| !context.exclude.contains_key(spec.name))
    }) {
        apply_exclusions(&mut result.to_mut().exclude);
    }
    result
}

fn known_source(name: &str) -> bool {
    if sources::spec(name).is_some() {
        return true;
    }
    #[cfg(not(feature = "full"))]
    return catalog_sources()
        .iter()
        .any(|source| source["name"] == name);
    #[cfg(feature = "full")]
    false
}
fn known_format(name: &str) -> bool {
    if sources::format(name).is_some() {
        return true;
    }
    #[cfg(not(feature = "full"))]
    return catalog_sources()
        .iter()
        .filter_map(|source| source["discovery"].as_array())
        .flatten()
        .any(|entry| entry["format"] == name);
    #[cfg(feature = "full")]
    false
}

pub fn validate(context: &DiscoveryContext) -> Result<(), String> {
    for source in context.sources.keys() {
        if !known_source(source) {
            return Err(format!("{source}: no such source"));
        }
    }
    for (name, exclusion) in &context.exclude {
        if !known_source(name) {
            return Err(format!("exclude {name}: no such source"));
        }
        if exclusion
            .as_ref()
            .is_some_and(|e| e.reason.trim().is_empty())
        {
            return Err(format!(
                "exclude {name}: reason must contain non-whitespace text"
            ));
        }
    }
    for name in context.inputs.keys() {
        if !known_format(name)
            && !sources::formats().iter().any(|format| {
                format.discovery.locations.iter().any(|location| {
                    matches!(location.root, "capture" | "input") && location.path == name
                })
            })
        {
            return Err(format!("input format {name}: no such format"));
        }
    }
    Ok(())
}

pub fn discover(context: &DiscoveryContext) -> Result<Vec<DiscoveredInput>, String> {
    let context = resolved(context);
    let context = context.as_ref();
    validate(context)?;
    Ok(sources::formats()
        .iter()
        .flat_map(|format| (format.discover)(format, context))
        .map(|mut input| {
            if let Some(Some(exclusion)) = context.exclude.get(&input.source) {
                input.availability = Availability::Excluded;
                input.reason = Some(exclusion.reason.clone());
                input.bindings.clear();
            }
            input
        })
        .collect())
}

/// The daemon's view of inputs. The daemon runs no capture: a session producer
/// or a capture unit runs each capture stream in its own environment, so the
/// programs and capabilities a stream needs are the producer's to report, not
/// facts about the daemon's account.
pub fn status(context: &DiscoveryContext) -> Result<Vec<DiscoveredInput>, String> {
    let context = resolved(context);
    let context = context.as_ref();
    validate(context)?;
    Ok(sources::formats()
        .iter()
        .flat_map(|format| status_format(format, context))
        .collect())
}

fn status_format(format: &InputFormat, context: &DiscoveryContext) -> Vec<DiscoveredInput> {
    let specs = (format.specs)();
    // Explicit archives and local locations still need their real discovery.
    // A producer-only stream has no local availability for this account to read.
    let producer_only = format.capture.is_some()
        && !format.discovery.streams.is_empty()
        && specs.len() == 1
        && !format.on_demand(specs[0])
        && format.discovery.locations.is_empty()
        && context.inputs.get(format.name).is_none_or(Vec::is_empty);
    let mut inputs = if producer_only {
        if context
            .exclude
            .get(specs[0].name)
            .is_some_and(Option::is_some)
        {
            discover_format(format, context)
        } else {
            capture_format_inputs(context, format, false)
                .into_iter()
                .map(|stream| stream.input)
                .collect()
        }
    } else {
        (format.discover)(format, context)
    };
    for input in &mut inputs {
        if let Some(Some(exclusion)) = context.exclude.get(&input.source) {
            input.availability = Availability::Excluded;
            input.reason = Some(exclusion.reason.clone());
            input.bindings.clear();
        } else if input.capture && input.availability != Availability::Excluded {
            let producer =
                match sources::format(&input.format).map(|format| format.discovery.captured_by) {
                    Some(CapturedBy::System) => "capture unit",
                    _ => "session producer",
                };
            input.availability = Availability::ProducerReported;
            input.reason = Some(format!(
                "capture status is reported by the {producer}; no status frame received"
            ));
            input.bindings.clear();
        }
    }
    inputs
}

/// Every location a declared source reads on this host, resolved: the
/// places an agent may stage from. A location that cannot be resolved (an
/// unreadable host layout, say) fails the whole list by name.
pub fn declared_locations(context: &DiscoveryContext) -> Result<Vec<PathBuf>, String> {
    let mut out = BTreeSet::new();
    for format in sources::formats() {
        for location in format.discovery.locations {
            out.extend(paths(location, context)?);
        }
    }
    Ok(out.into_iter().collect())
}

/// Available files are opened for reading; no input is created or changed.
pub(crate) fn availability(path: &Path) -> (Availability, Option<String>) {
    let result = std::fs::metadata(path).and_then(|metadata| {
        if metadata.is_dir() {
            std::fs::read_dir(path).map(|_| ())
        } else {
            std::fs::File::open(path).map(|_| ())
        }
    });
    match result {
        Ok(()) => (Availability::Capturing, None),
        Err(error) => (
            Availability::Unavailable(match error.kind() {
                std::io::ErrorKind::NotFound => Cause::NotPresent,
                std::io::ErrorKind::PermissionDenied => Cause::PermissionDenied,
                _ => Cause::Failed,
            }),
            Some(format!("{}: {error}", path.display())),
        ),
    }
}

pub(crate) fn paths(
    location: &Location,
    context: &DiscoveryContext,
) -> Result<Vec<PathBuf>, String> {
    let joined =
        |root: &Option<PathBuf>| root.iter().map(|root| root.join(location.path)).collect();
    Ok(match location.root {
        "home" => joined(&context.home),
        "data" => joined(&context.data_home),
        "config" => joined(&context.config_home),
        "runtime" => joined(&context.runtime_dir),
        "environment" => context
            .environment
            .get(location.path)
            .map(PathBuf::from)
            .into_iter()
            .collect(),
        "input" => context
            .inputs
            .get(location.path)
            .cloned()
            .unwrap_or_default(),
        "declared" => context
            .input_roots
            .get(location.path)
            .cloned()
            .unwrap_or_default(),
        "spool" => vec![context.spool.join(location.path)],
        "capture" => {
            let mut out = context
                .inputs
                .get(location.path)
                .cloned()
                .unwrap_or_default();
            if let Some(layout) = &context.layout_file {
                let bytes = std::fs::read(layout)
                    .map_err(|error| format!("{}: {error}", layout.display()))?;
                let layout: serde_json::Value = serde_json::from_slice(&bytes)
                    .map_err(|error| format!("{}: {error}", layout.display()))?;
                if let Some(lane) = layout
                    .get("activity_lanes")
                    .and_then(|lanes| lanes.get(location.path))
                    .and_then(serde_json::Value::as_str)
                {
                    out.extend(
                        context
                            .input_roots
                            .get("realm")
                            .into_iter()
                            .flatten()
                            .map(|root| root.join("activity").join(lane)),
                    );
                }
            }
            out
        }
        "projects" => {
            let mut out = Vec::new();
            for root in context.input_roots.get("projects").into_iter().flatten() {
                match std::fs::read_dir(root) {
                    Ok(entries) => {
                        for entry in entries {
                            let path = entry
                                .map_err(|error| error.to_string())?
                                .path()
                                .join("repo");
                            if path.join(".git").exists() {
                                out.push(path);
                            }
                        }
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(format!("{}: {error}", root.display())),
                }
            }
            out.sort();
            out
        }
        _ => Vec::new(),
    })
}

/// A format declares its locations and planner. A source name several formats share keeps all of them.
pub fn discover_format(format: &InputFormat, context: &DiscoveryContext) -> Vec<DiscoveredInput> {
    let mut out = Vec::new();
    for spec in (format.specs)() {
        let configured = context.sources.get(spec.name).cloned().unwrap_or_default();
        let settings = Settings {
            host: context.host.clone(),
            class: configured.class,
            zone: configured.zone,
            options: configured.options,
            export_date: None,
            inputs: Default::default(),
        };
        let make = |input, availability, reason, bindings| DiscoveredInput {
            format: format.name.into(),
            source: spec.name.into(),
            input,
            settings: settings.clone(),
            availability,
            capture: false,
            reason,
            bindings,
        };
        if let Some(Some(exclusion)) = context.exclude.get(spec.name) {
            out.push(make(
                None,
                Availability::Excluded,
                Some(exclusion.reason.clone()),
                vec![],
            ));
            continue;
        }
        if format.on_demand(spec) {
            out.push(make(None, Availability::OnDemand, None, vec![]));
            continue;
        }
        let mut inputs: Vec<PathBuf> = context
            .inputs
            .get(format.name)
            .into_iter()
            .flatten()
            .cloned()
            .collect();
        for location in format.discovery.locations {
            match paths(location, context) {
                Ok(paths) => inputs.extend(paths),
                Err(error) => out.push(make(
                    None,
                    Availability::Unavailable(Cause::Failed),
                    Some(error),
                    vec![],
                )),
            }
        }
        let mut seen = std::collections::BTreeSet::new();
        inputs.retain(|input| seen.insert(input.clone()));
        for input in inputs {
            let (mut state, mut reason) = availability(&input);
            let mut bindings = Vec::new();
            if state == Availability::Capturing
                && let Some(plan) = format.plan
            {
                let mut walk = sinex_source_core::binding::Walk {
                    local_zone: context.local_zone.clone(),
                    ..Default::default()
                };
                let planned = plan(&input, &settings, &mut walk);
                for (path, error) in walk.failures {
                    let cause = match error.kind() {
                        std::io::ErrorKind::PermissionDenied => Cause::PermissionDenied,
                        _ => Cause::Failed,
                    };
                    let message = format!("{}: {error}", path.display());
                    if path == input {
                        state = Availability::Unavailable(cause);
                        reason = Some(message);
                    } else {
                        out.push(make(
                            Some(path),
                            Availability::Unavailable(cause),
                            Some(message),
                            vec![],
                        ));
                    }
                }
                match planned {
                    Ok(planned) => {
                        bindings = planned
                            .into_iter()
                            .filter(|b| b.source == spec.name)
                            .collect()
                    }
                    Err(error) => {
                        state = Availability::Unavailable(Cause::Failed);
                        reason = Some(error);
                    }
                }
            }
            out.push(make(Some(input), state, reason, bindings));
        }
        if format.capture.is_some() {
            out.extend(
                capture_inputs(context, format.discovery.captured_by, true)
                    .into_iter()
                    .map(|stream| stream.input)
                    .filter(|input| input.format == format.name && input.source == spec.name),
            );
        }
        if out.iter().all(|input| input.source != spec.name) {
            let roots: Vec<_> = format
                .discovery
                .locations
                .iter()
                .filter_map(|location| {
                    let root = match location.root {
                        "declared" => location.path,
                        "projects" => "projects",
                        _ => return None,
                    };
                    context
                        .input_roots
                        .get(root)
                        .is_none_or(Vec::is_empty)
                        .then_some(root)
                })
                .collect();
            let (cause, reason) = if roots.is_empty() {
                (Cause::NotPresent, "no declared input is present".into())
            } else {
                (
                    Cause::UndeclaredRoot,
                    format!("no input root declared for {}", roots.join(", ")),
                )
            };
            out.push(make(
                None,
                Availability::Unavailable(cause),
                Some(reason),
                vec![],
            ));
        }
    }
    out
}

fn executable(context: &DiscoveryContext, name: &str) -> bool {
    use std::os::unix::fs::PermissionsExt;
    context.environment.get("PATH").is_some_and(|path| {
        std::env::split_paths(path).any(|root| {
            std::fs::metadata(root.join(name))
                .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
        })
    })
}

fn capability(context: &DiscoveryContext, name: &str) -> bool {
    let variable = |name: &str| {
        context
            .environment
            .get(name)
            .filter(|value| !value.is_empty())
    };
    match name {
        "runtime" => context
            .runtime_dir
            .as_ref()
            .is_some_and(|path| path.is_dir()),
        "wayland" => variable("WAYLAND_DISPLAY").is_some_and(|display| {
            let path = Path::new(display);
            if path.is_absolute() {
                path.exists()
            } else {
                context
                    .runtime_dir
                    .as_ref()
                    .is_some_and(|root| root.join(path).exists())
            }
        }),
        "session_bus" => variable("DBUS_SESSION_BUS_ADDRESS").is_some_and(|address| {
            address.split(';').any(|address| {
                address
                    .strip_prefix("unix:path=")
                    .is_some_and(|path| Path::new(path.split(',').next().unwrap_or(path)).exists())
            })
        }),
        // An instance's event socket under the runtime directory: found
        // there, so a producer started before the desktop session exported
        // its instance signature still finds the instance once it runs.
        "hyprland" => !crate::sources::hyprland::event_sockets(context).is_empty(),
        "pipewire" => context
            .runtime_dir
            .as_ref()
            .is_some_and(|root| root.join("pipewire-0").exists()),
        "watch" => context.watch.iter().any(|root| root.is_dir()),
        command => executable(context, command),
    }
}

/// Unavailable acquisition inputs leave their existing spool readers selected.
#[derive(Debug, Default)]
pub struct CapturePlan {
    pub bindings: Vec<(&'static InputFormat, Binding)>,
    pub exclude: BTreeSet<String>,
    /// The capture streams this producer owns and cannot run, by source and
    /// spool, each with the reason (a missing program or capability).
    pub unavailable: BTreeMap<String, UnavailableStream>,
}

/// A capture stream its producer cannot run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnavailableStream {
    pub report: sinex_protocol::nats::UnavailableStream,
    /// The spool the stream would be captured into.
    pub spool: PathBuf,
    pub reason: String,
}

impl CapturePlan {
    /// Add another capture kind's plan (a capture unit runs both).
    pub fn extend(&mut self, other: CapturePlan) {
        self.bindings.extend(other.bindings);
        self.exclude.extend(other.exclude);
        self.unavailable.extend(other.unavailable);
    }

    /// What to log after the plan that left `previous` unavailable: each
    /// stream that became unavailable or whose reason changed, and each that
    /// can run again. An unchanged plan says nothing.
    pub fn changes(&self, previous: &BTreeMap<String, UnavailableStream>) -> Vec<String> {
        let mut lines: Vec<String> = self
            .unavailable
            .iter()
            .filter(|(stream, now)| {
                previous.get(*stream).map(|before| &before.reason) != Some(&now.reason)
            })
            .map(|(stream, now)| format!("{stream} is not captured: {}", now.reason))
            .collect();
        lines.extend(
            previous
                .keys()
                .filter(|stream| !self.unavailable.contains_key(*stream))
                .map(|stream| format!("{stream} can be captured again")),
        );
        lines
    }
}

/// The same spool names as explicit session selections, so positions survive discovery.
pub fn captures(
    context: &DiscoveryContext,
    captured_by: CapturedBy,
) -> Result<CapturePlan, String> {
    let context = resolved(context);
    let context = context.as_ref();
    validate(context)?;
    Ok(CapturePlan {
        bindings: select_captures(context, captured_by, sources::formats()),
        unavailable: capture_inputs(context, captured_by, true)
            .into_iter()
            .filter(|stream| matches!(stream.input.availability, Availability::Unavailable(_)))
            .map(
                |CaptureInput {
                     input,
                     stream,
                     missing,
                 }| {
                    let report = sinex_protocol::nats::UnavailableStream {
                        format: input.format,
                        stream: stream.into(),
                        missing: missing.into_iter().map(str::to_owned).collect(),
                    };
                    let spool = input.input.unwrap_or_default();
                    let name = spool
                        .file_name()
                        .map(|name| name.to_string_lossy().into_owned())
                        .unwrap_or_default();
                    (
                        format!("{} ({name})", input.source),
                        UnavailableStream {
                            report,
                            spool,
                            reason: input
                                .reason
                                .unwrap_or_else(|| "unavailable for an unstated reason".into()),
                        },
                    )
                },
            )
            .collect(),
        exclude: context
            .exclude
            .iter()
            .filter(|(_, exclusion)| exclusion.is_some())
            .map(|(source, _)| source.clone())
            .collect(),
    })
}

/// Existing spools can drain after their session capabilities have disappeared.
pub fn spools(
    context: &DiscoveryContext,
    captured_by: CapturedBy,
) -> Result<Vec<(&'static InputFormat, Binding)>, String> {
    let context = resolved(context);
    let context = context.as_ref();
    validate(context)?;
    let inputs = capture_inputs(context, captured_by, false);
    let mut bindings = Vec::new();
    for CaptureInput { input, .. } in inputs {
        if matches!(input.availability, Availability::Unavailable(_)) {
            return Err(input.reason.unwrap_or_else(|| "spool unavailable".into()));
        }
        let format = sources::format(&input.format).expect("capture format");
        bindings.extend(input.bindings.into_iter().map(|binding| (format, binding)));
    }
    Ok(bindings)
}

fn select_captures(
    context: &DiscoveryContext,
    captured_by: CapturedBy,
    formats: &[&'static InputFormat],
) -> Vec<(&'static InputFormat, Binding)> {
    formats
        .iter()
        .copied()
        .filter(|format| format.capture.is_some() && format.discovery.captured_by == captured_by)
        .flat_map(|format| {
            (format.discover)(format, context)
                .into_iter()
                .filter(|input| input.capture && input.availability == Availability::Capturing)
                .flat_map(move |input| {
                    input
                        .bindings
                        .into_iter()
                        .filter(move |binding| {
                            !context
                                .exclude
                                .get(&binding.source)
                                .is_some_and(Option::is_some)
                        })
                        .map(move |binding| (format, binding))
                })
        })
        .collect()
}

struct CaptureInput {
    input: DiscoveredInput,
    stream: &'static str,
    missing: Vec<&'static str>,
}

fn capture_inputs(
    context: &DiscoveryContext,
    captured_by: CapturedBy,
    check_capabilities: bool,
) -> Vec<CaptureInput> {
    sources::formats()
        .iter()
        .copied()
        .filter(|format| format.capture.is_some() && format.discovery.captured_by == captured_by)
        .flat_map(|format| capture_format_inputs(context, format, check_capabilities))
        .collect()
}

fn capture_format_inputs(
    context: &DiscoveryContext,
    format: &InputFormat,
    check_capabilities: bool,
) -> Vec<CaptureInput> {
    let mut out = Vec::new();
    let spec = (format.specs)()[0];
    if context.exclude.get(spec.name).is_some_and(Option::is_some) {
        return out;
    }
    let configured = context.sources.get(spec.name).cloned().unwrap_or_default();
    for stream in format.discovery.streams {
        let mut options: serde_json::Value = stream.settings();
        if stream.capabilities.contains(&"watch") {
            options["roots"] = json!(context.watch);
        }
        if let Some(configured) = configured.options.as_object() {
            if !options.is_object() {
                options = json!({});
            }
            options.as_object_mut().unwrap().extend(configured.clone());
        }
        let input = context.spool.join(stream.spool);
        let settings = Settings {
            host: context.host.clone(),
            class: configured.class,
            zone: configured.zone.clone(),
            options: options.clone(),
            export_date: None,
            inputs: Default::default(),
        };
        let missing: Vec<_> = format
            .discovery
            .capabilities
            .iter()
            .chain(stream.capabilities)
            .filter(|name| check_capabilities && !capability(context, name))
            .copied()
            .collect();
        let mut found = DiscoveredInput {
            format: format.name.into(),
            source: spec.name.into(),
            input: Some(input.clone()),
            settings,
            availability: Availability::Unavailable(Cause::NotApplicable),
            capture: true,
            reason: None,
            bindings: vec![],
        };
        if !missing.is_empty() {
            found.reason = Some(format!("capture requires {}", missing.join(", ")));
        } else {
            match crate::live::binding(format.name, &input, &context.host, options) {
                Ok((_, mut binding)) => {
                    binding.settings.class = configured.class;
                    binding.settings.zone = configured.zone.clone();
                    found.settings = binding.settings.clone();
                    found.bindings.push(binding);
                    found.availability = Availability::Capturing;
                }
                Err(error) => {
                    found.availability = Availability::Unavailable(Cause::Failed);
                    found.reason = Some(error);
                }
            }
        }
        out.push(CaptureInput {
            input: found,
            stream: stream.spool,
            missing,
        });
    }
    out
}

/// A stored cursor has no parser. Keep its original spelling separately
/// from its resolved key because a symlink can move or disappear.
#[derive(Clone, Debug)]
pub struct SavedBinding {
    pub name: String,
    pub input: PathBuf,
    pub key: BindingKey,
}

impl From<Binding> for SavedBinding {
    fn from(binding: Binding) -> Self {
        Self {
            key: binding.key(),
            name: binding.name,
            input: binding.input,
        }
    }
}

/// Reconciled bindings and inputs that cannot be read without choosing a cursor.
#[derive(Default)]
pub struct BindingPlan {
    pub bindings: Vec<(&'static InputFormat, Binding)>,
    pub unavailable: Vec<(SavedBinding, String)>,
}

/// Reuse persisted spellings and names. A conflict leaves that input's cursors untouched.
pub fn reconcile(
    proposed: impl IntoIterator<Item = (&'static InputFormat, Binding)>,
    saved: &[SavedBinding],
) -> BindingPlan {
    let mut out = BindingPlan::default();
    let mut saved_by_input = BTreeMap::<_, Vec<_>>::new();
    let mut saved_names = BTreeSet::new();
    for old in saved {
        saved_by_input.entry(&old.key).or_default().push(old);
        saved_names.insert(old.name.as_str());
    }
    let mut proposed_by_input = BTreeMap::<_, Vec<_>>::new();
    for (format, binding) in proposed {
        proposed_by_input
            .entry((binding.key(), binding.parser.clone()))
            .or_default()
            .push((format, binding));
    }
    for ((identity, _parser), group) in proposed_by_input {
        let mut group = group.into_iter();
        let (format, mut binding) = group.next().expect("grouped a proposal");
        let aliases = group.as_slice();
        // Several real parsers can read the same input. Looking up the saved
        // key for each group never manufactures readers for other parsers.
        let candidates = saved_by_input.get(&identity).map_or(&[][..], Vec::as_slice);
        let reason = if candidates.len() > 1 {
            Some("several saved bindings match")
        } else if candidates.is_empty()
            && (saved_names.contains(binding.name.as_str())
                || aliases
                    .iter()
                    .any(|(_, alias)| saved_names.contains(alias.name.as_str())))
        {
            Some("saved name identifies another input")
        } else if aliases
            .iter()
            .any(|(_, alias)| alias.settings != binding.settings)
        {
            Some("conflicting settings")
        } else {
            None
        };
        if let Some(reason) = reason {
            let reason = format!("discovery conflict for {}: {reason}", binding.name);
            for alias in group
                .map(|(_, alias)| SavedBinding::from(alias))
                .chain(candidates.iter().copied().cloned())
                .chain(std::iter::once(binding.into()))
            {
                out.unavailable.push((alias, reason.clone()));
            }
            continue;
        }
        if let Some(old) = candidates.first() {
            binding.name.clone_from(&old.name);
            // The saved spelling is kept while it still names the keyed
            // input; once it does not (a dead symlink), the planned one is read.
            if sinex_source_core::binding::resolved(&old.input) == old.key.input {
                binding.input.clone_from(&old.input);
            }
        }
        out.bindings.push((format, binding));
    }
    out
}

#[cfg(test)]
mod tests;
