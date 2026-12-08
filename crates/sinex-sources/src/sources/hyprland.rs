//! Hyprland's event socket (`$XDG_RUNTIME_DIR/hypr/<instance>/.socket2.sock`),
//! on `LiveStream`. Each line is `NAME>>DATA`. Hyprland keeps no history of
//! these, so capture spools every line as it arrives and the stored line is the
//! only record.
//!
//! Hyprland sends many events twice, an old form and a `v2` form, for the
//! same change. Exactly one form of each is read, the one with more
//! information; the other is accounted as read with no event, so nothing is
//! stored twice. Focus is the exception: `activewindow` carries the class and
//! title and `activewindowv2` the address, so the first is carried until the
//! second arrives and they become one `window.focused`.
//!
//! A terminal running a busy program animates a spinner at the start of its
//! title, many times a second. A title change that only alters such a leading
//! progress glyph is read with no event; the stored line keeps every frame.
use super::titles::without_progress;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sinex_model::event_types::desktop::{
    DesktopOther, MonitorFocused, WindowClosed, WindowFocused, WindowMoved, WindowOpened,
    WindowTitleChanged, WorkspaceSwitched,
};
use sinex_model::{Class, InputRef, Timestamp};
use sinex_source_core::RecordResult;
use sinex_source_core::discovery::{CaptureStream, CapturedBy, DiscoverySpec};
use sinex_source_core::drivers::live_stream::{self, LiveStream, Rotation, SpoolWriter};
use sinex_source_core::registry::{DeclaredSource, Expectation, Origin, Shape, SourceSpec};
use sinex_source_core::{Parser, RecordError};
use std::collections::BTreeMap;
use std::io::BufReader;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub const SPEC: SourceSpec = SourceSpec {
    name: "desktop.hyprland",
    origin: Origin::Input(Shape::LiveStream),
    expect: Expectation::continuous_days(2),
    purpose: "focus intervals, attention and recall",
    // Window titles are free text that can contain anything.
    class: Class::Guarded,
    parser: "hyprland-socket2",
    parser_version: 4,
    event_types: &[
        "capture.gap",
        "window.focused",
        "window.opened",
        "window.closed",
        "window.moved",
        "window.title_changed",
        "workspace.switched",
        "monitor.focused",
        "desktop.other",
    ],
    framer: sinex_source_core::Framer::LINES,
    ..SourceSpec::DEFAULT
};

sinex_model::payload_enum! {
    #[derive(Clone, Debug, PartialEq)]
    pub enum Desktop {
        Focused(WindowFocused),
        Opened(WindowOpened),
        Closed(WindowClosed),
        Moved(WindowMoved),
        TitleChanged(WindowTitleChanged),
        Workspace(WorkspaceSwitched),
        Monitor(MonitorFocused),
        Other(DesktopOther),
        Gap(sinex_source_core::gaps::Gap),
    }
}

/// Forms that duplicate another form of the same change, which is read instead.
const DUPLICATE_FORMS: &[&str] = &[
    "windowtitle",      // windowtitlev2 has the title
    "workspace",        // workspacev2 has the id too
    "movewindow",       // movewindowv2 has the id too
    "focusedmonv2",     // focusedmon has the workspace name
    "createworkspace",  // createworkspacev2
    "destroyworkspace", // destroyworkspacev2
    "moveworkspace",    // moveworkspacev2
    "activespecial",    // activespecialv2
    "screencast",       // screencastv2
];

/// `activewindow`'s class and title, waiting for `activewindowv2`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pending {
    pub class: String,
    pub title: String,
    pub received_ns: String,
}

/// What one line leaves for the next: a waiting first half of a focus change,
/// and each open window's last stored title without its progress glyph.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Carry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<Pending>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub titles: BTreeMap<String, String>,
}

impl Carry {
    /// Keep the events of one line, dropping a title change whose text apart
    /// from progress glyphs equals the window's last stored title, and carry
    /// `pending` and the windows' titles on.
    fn next(&self, mut out: Vec<Desktop>, pending: Option<Pending>) -> (Vec<Desktop>, Carry) {
        let mut titles = self.titles.clone();
        out.retain(|event| match event {
            Desktop::Opened(opened) => {
                titles.insert(
                    opened.window.clone(),
                    without_progress(&opened.title).into(),
                );
                true
            }
            Desktop::Closed(closed) => {
                titles.remove(&closed.window);
                true
            }
            Desktop::TitleChanged(changed) => {
                let text = without_progress(&changed.title);
                let same = titles.get(&changed.window).is_some_and(|last| last == text);
                titles.insert(changed.window.clone(), text.into());
                !same
            }
            _ => true,
        });
        (out, Carry { pending, titles })
    }
}

pub struct HyprlandParser;

/// The first half of a focus change whose second half never came, read at
/// its own time (`fallback` when it recorded none).
fn waiting_focus(
    p: &Pending,
    context: &sinex_source_core::RecordContext<'_>,
    fallback: Timestamp,
) -> Desktop {
    Desktop::Focused(WindowFocused {
        host: context.manifest.detail("host").as_str().map(str::to_owned),
        scope: context
            .manifest
            .detail("host")
            .as_str()
            .map(|host| serde_json::json!([host, context.manifest.detail("session")]).to_string()),
        received_at: pending_time(p).unwrap_or(fallback),
        window: None,
        class: nonempty(&p.class),
        title: nonempty(&p.title),
    })
}

fn nonempty(s: &str) -> Option<String> {
    (!s.is_empty()).then(|| s.to_owned())
}

impl Parser for HyprlandParser {
    type Record<'a> = Map<String, Value>;
    type Carry = Carry;
    type Payload = Desktop;

    fn parse(
        &self,
        record: &Map<String, Value>,
        carry: &Carry,
        _context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<(Vec<Desktop>, Carry), RecordError> {
        let pending = &carry.pending;
        if let Some(gap) = live_stream::gap(record) {
            // The first half of a focus change that was waiting cannot be
            // completed across the gap: keep what it said.
            let gap = gap.map_err(RecordError::new)?;
            let mut out: Vec<Desktop> = pending
                .iter()
                .filter_map(|p| Some(waiting_focus(p, _context, pending_time(p).or(gap.start)?)))
                .collect();
            out.push(Desktop::Gap(gap));
            return Ok(carry.next(out, None));
        }
        let (received_at, bytes) = live_stream::received(record).map_err(RecordError::new)?;
        let line = String::from_utf8(bytes).record("Hyprland event is not UTF-8")?;
        let mut out = Vec::new();
        // Anything but the second half of a focus change ends a waiting first
        // half: keep what it said rather than drop it.
        let flush = |out: &mut Vec<Desktop>, pending: &Option<Pending>| {
            if let Some(p) = pending {
                out.push(waiting_focus(p, _context, received_at));
            }
        };
        let Some((name, data)) = line.split_once(">>") else {
            flush(&mut out, pending);
            if !line.is_empty() {
                out.push(Desktop::Other(DesktopOther {
                    received_at,
                    name: String::new(),
                    data: line,
                }));
            }
            return Ok(carry.next(out, None));
        };
        match name {
            "activewindow" => {
                flush(&mut out, pending);
                let (class, title) = data.split_once(',').unwrap_or((data, ""));
                let next = Pending {
                    class: class.to_owned(),
                    title: title.to_owned(),
                    received_ns: received_at.unix_ns().to_string(),
                };
                return Ok(carry.next(out, Some(next)));
            }
            "activewindowv2" => {
                let (class, title, at) = match pending {
                    Some(p) => (
                        nonempty(&p.class),
                        nonempty(&p.title),
                        pending_time(p).unwrap_or(received_at),
                    ),
                    None => (None, None, received_at),
                };
                out.push(Desktop::Focused(WindowFocused {
                    host: _context.manifest.detail("host").as_str().map(str::to_owned),
                    scope: _context.manifest.detail("host").as_str().map(|host| {
                        serde_json::json!([host, _context.manifest.detail("session")]).to_string()
                    }),
                    received_at: at,
                    window: nonempty(data.trim()),
                    class,
                    title,
                }));
                return Ok(carry.next(out, None));
            }
            _ => flush(&mut out, pending),
        }
        if DUPLICATE_FORMS.contains(&name) {
            return Ok(carry.next(out, None));
        }
        let event = match name {
            // openwindow>>ADDRESS,WORKSPACENAME,CLASS,TITLE
            "openwindow" => {
                let mut parts = data.splitn(4, ',');
                Desktop::Opened(WindowOpened {
                    received_at,
                    window: parts.next().unwrap_or_default().to_owned(),
                    workspace_id: None,
                    workspace_name: parts.next().unwrap_or_default().to_owned(),
                    class: parts.next().unwrap_or_default().to_owned(),
                    title: parts.next().unwrap_or_default().to_owned(),
                })
            }
            "closewindow" => Desktop::Closed(WindowClosed {
                received_at,
                window: data.trim().to_owned(),
            }),
            // movewindowv2>>ADDRESS,WORKSPACEID,WORKSPACENAME
            "movewindowv2" => {
                let mut parts = data.splitn(3, ',');
                Desktop::Moved(WindowMoved {
                    received_at,
                    window: parts.next().unwrap_or_default().to_owned(),
                    workspace_id: parts.next().and_then(|s| s.trim().parse().ok()),
                    workspace_name: parts.next().unwrap_or_default().to_owned(),
                })
            }
            // windowtitlev2>>ADDRESS,TITLE
            "windowtitlev2" => {
                let (window, title) = data.split_once(',').unwrap_or((data, ""));
                Desktop::TitleChanged(WindowTitleChanged {
                    received_at,
                    window: window.to_owned(),
                    title: title.to_owned(),
                })
            }
            // workspacev2>>WORKSPACEID,WORKSPACENAME
            "workspacev2" => {
                let (id, name) = data.split_once(',').unwrap_or((data, ""));
                Desktop::Workspace(WorkspaceSwitched {
                    host: _context.manifest.detail("host").as_str().map(str::to_owned),
                    scope: _context.manifest.detail("host").as_str().map(|host| {
                        serde_json::json!([host, _context.manifest.detail("session")]).to_string()
                    }),
                    received_at,
                    workspace_id: id.trim().parse().ok(),
                    workspace_name: nonempty(name),
                })
            }
            // focusedmon>>MONITORNAME,WORKSPACENAME
            "focusedmon" => {
                let (monitor, workspace) = data.split_once(',').unwrap_or((data, ""));
                Desktop::Monitor(MonitorFocused {
                    received_at,
                    monitor: monitor.trim().to_owned(),
                    workspace_name: workspace.to_owned(),
                })
            }
            _ => Desktop::Other(DesktopOther {
                received_at,
                name: name.to_owned(),
                data: data.to_owned(),
            }),
        };
        out.push(event);
        Ok(carry.next(out, None))
    }
}

fn pending_time(p: &Pending) -> Option<Timestamp> {
    p.received_ns
        .parse()
        .ok()
        .and_then(|ns| Timestamp::from_unix_ns(ns).ok())
}

pub fn source() -> DeclaredSource<HyprlandParser> {
    DeclaredSource {
        spec: SPEC,
        parser: HyprlandParser,
    }
}

/// The event sockets of the Hyprland instances under the runtime directory
/// (`hypr/<instance signature>/.socket2.sock`), the one the environment
/// names first, then the most recently started. The environment is the
/// producer's own from its start, which can predate the desktop session, so
/// it only orders the instances found; an instance that exited uncleanly
/// leaves its socket file behind, which is why there can be several.
pub(crate) fn event_sockets(
    context: &sinex_source_core::discovery::DiscoveryContext,
) -> Vec<PathBuf> {
    let Some(instances) = context.runtime_dir.as_ref().map(|root| root.join("hypr")) else {
        return Vec::new();
    };
    let named = context.environment.get("HYPRLAND_INSTANCE_SIGNATURE");
    let mut found: Vec<(bool, std::time::SystemTime, PathBuf)> = std::fs::read_dir(&instances)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let socket = entry.path().join(".socket2.sock");
            let started = std::fs::metadata(&socket).ok()?.modified().ok()?;
            let named = named.is_some_and(|name| entry.file_name().to_str() == Some(name));
            Some((named, started, socket))
        })
        .collect();
    found.sort_by(|a, b| (b.0, b.1, &b.2).cmp(&(a.0, a.1, &a.2)));
    found.into_iter().map(|(_, _, socket)| socket).collect()
}

/// Connect to the first instance that answers.
fn connect(sockets: &[PathBuf]) -> Result<UnixStream, String> {
    let mut refused = Vec::new();
    for socket in sockets {
        match UnixStream::connect(socket) {
            Ok(stream) => return Ok(stream),
            Err(error) => refused.push(format!("{}: {error}", socket.display())),
        }
    }
    Err(if refused.is_empty() {
        "no Hyprland instance has an event socket under the runtime directory".into()
    } else {
        format!("no Hyprland instance answers ({})", refused.join("; "))
    })
}

pub fn driver(spool: PathBuf, host: String) -> LiveStream {
    LiveStream::new(
        spool,
        InputRef {
            kind: "socket".into(),
            locator: "hyprland:socket2".into(),
            host,
        },
    )
}

/// Capture the event socket of the running instance among `sockets` into
/// `spool` until the socket closes (Hyprland exited) or `stop`. Returns the
/// number of lines captured.
///
/// While no instance answers, the stream is marked unable to run with the
/// reason. Once one does, the interval it could not run for is written to
/// the spool as a gap before the first line. The end of a connection marks
/// the stream unable again, so the time until the next connection is a gap
/// too.
fn capture(
    sockets: &[PathBuf],
    spool: &Path,
    stop: &sinex_source_core::capture::CaptureStop,
) -> Result<u64, String> {
    let stream = connect(sockets).inspect_err(|reason| {
        live_stream::mark_unable(spool, Timestamp::now(), reason);
    })?;
    let io = |error: std::io::Error| error.to_string();
    let _woken_by_stop = stop.shutdown_on_stop(&stream).map_err(io)?;
    let mut writer = SpoolWriter::open(spool, Rotation::default()).map_err(io)?;
    writer.resume(SPEC.name, Timestamp::now()).map_err(io)?;
    let lines =
        live_stream::capture_lines(BufReader::new(stream), &mut writer, Duration::from_secs(1))
            .map_err(io);
    if !stop.stopped() {
        live_stream::mark_unable(
            spool,
            Timestamp::now(),
            "the Hyprland instance closed its event socket",
        );
    }
    lines
}

super::input_format! {
    /// `stage --parser hyprland SPOOL`: Hyprland's event socket, captured into SPOOL.
    pub FORMAT = "hyprland" {
    specs: [SPEC],
    parser: |_b| HyprlandParser,
    discovery: DiscoverySpec {
        captured_by: CapturedBy::Session,
        capabilities: &["hyprland"],
        streams: &[CaptureStream { spool: "hyprland", options: &[], capabilities: &[] }],
        ..DiscoverySpec::DEFAULT
    },
    plan: single,
    reader: polled(driver),
    capture: |b, context, stop| capture(&event_sockets(context), &b.input, stop),
} }

#[cfg(test)]
mod tests;
