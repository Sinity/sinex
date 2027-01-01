//! fish history files (`~/.local/share/fish/fish_history`), on `AppendFile`.
//!
//! fish writes each command as a small YAML-like block:
//!
//! ```text
//! - cmd: cp notes.txt /tmp
//!   when: 1700000000
//!   paths:
//!     - notes.txt
//! ```
//!
//! `cmd` and the paths are escaped: a backslash is written `\\` and a newline
//! `\n`. `when` is the start in epoch seconds. fish appends blocks and now and
//! then rewrites the file without duplicates; records are numbered like zsh's
//! ([`Seen`]), so a block read again is a repeat.
use crate::sources::shell_history::Seen;
use sinex_model::Class;
use sinex_model::{Timestamp, event_types::CommandImported};
use sinex_source_core::InputFormat;
use sinex_source_core::RecordResult;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Parser, RecordError};

pub const SPEC: SourceSpec = SourceSpec {
    name: "terminal.fish-history",
    intake: Intake::Input(Shape::AppendFile),
    expect: Expectation::continuous_days(2),
    purpose: "command fusion and shell recall",
    parser: "fish-history",
    parser_version: 2,
    event_types: &["command.imported"],
    // A command of several lines can be caught half written: the last
    // record is read as it stands and again when the file grows.
    framer: sinex_source_core::Framer::incremental_with_growing_tail(frame)
        .dropped_records_expire(),
    ..SourceSpec::of_class(Class::Guarded)
};

pub struct FishParser {
    /// The host whose history file this is; fish does not record it.
    pub host: String,
}

/// fish's escaping undone: `\\` is a backslash and `\n` a newline; any other
/// backslash stays as written.
pub fn unescape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('\\') => out.push('\\'),
            Some('n') => out.push('\n'),
            Some(other) => {
                out.push('\\');
                out.push(other);
            }
            None => out.push('\\'),
        }
    }
    out
}

impl Parser for FishParser {
    type Record<'a> = &'a [u8];
    type Carry = Seen;
    type Payload = CommandImported;

    fn parse(
        &self,
        record: &&[u8],
        seen: &Seen,
        _context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<(Vec<CommandImported>, Seen), RecordError> {
        let text = std::str::from_utf8(record).record("fish history record is not UTF-8")?;
        let mut lines = text.lines();
        let command = lines
            .next()
            .and_then(|l| l.strip_prefix("- cmd:"))
            .record("a fish history record starts with `- cmd:`")?;
        let command = unescape(command.strip_prefix(' ').unwrap_or(command));
        let mut when = None;
        let mut paths = Vec::new();
        let mut in_paths = false;
        for line in lines {
            if let Some(value) = line.strip_prefix("  when:") {
                let value = value.trim();
                when = Some(
                    value
                        .parse::<i64>()
                        .record_with(|| format!("invalid fish `when` {value:?}"))?,
                );
                in_paths = false;
            } else if line.trim_end() == "  paths:" {
                in_paths = true;
            } else if let Some(path) = line.strip_prefix("    - ").filter(|_| in_paths) {
                paths.push(unescape(path));
            } else if !line.trim().is_empty() {
                return Err(RecordError::new(format!(
                    "unknown line in a fish history record: {line:?}"
                )));
            }
        }
        let started_at = when
            .map(Timestamp::from_unix_secs)
            .transpose()
            .record("fish start time out of range")?;
        let (n, seen) = match when {
            Some(when) => seen.next(when, &command),
            None => (0, seen.clone()),
        };
        Ok((
            vec![CommandImported {
                command,
                hostname: self.host.clone(),
                started_at,
                header_elapsed: None,
                paths,
                n,
            }],
            seen,
        ))
    }
}

/// A record is a `- cmd:` line and the indented lines after it; any other
/// line is a record alone, which the parser refuses. Only complete lines are
/// framed.
pub fn frame(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    let mut out: Vec<(usize, usize)> = Vec::new();
    let mut open = false;
    let mut start = 0;
    while let Some(newline) = bytes[start..].iter().position(|b| *b == b'\n') {
        let end = start + newline + 1;
        let line = &bytes[start..end];
        if line.starts_with(b"- cmd:") {
            out.push((start, end));
            open = true;
        } else if let Some(last) = out.last_mut().filter(|_| open && line.starts_with(b" ")) {
            last.1 = end;
        } else {
            out.push((start, end));
            open = false;
        }
        start = end;
    }
    (out, start)
}

/// `stage --parser fish PATH`: a fish history file.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec::system(&[Location::new("data", "fish/fish_history")]),
    plan: Some(|i, s, _| Ok(sinex_source_core::binding::single(&SPEC, i, s))),
    reader: Some(|_, b| Ok(SPEC.framer.append_reader(b))),
    ..crate::sources::declare(
        "fish",
        || vec![&SPEC],
        |b| {
            Ok(SPEC.boxed(FishParser {
                host: b.settings.host.clone(),
            }))
        },
    )
};

#[cfg(test)]
mod tests;
