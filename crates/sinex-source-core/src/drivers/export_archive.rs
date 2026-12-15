//! Export declarations and record framing. `group` traverses a stored archive
//! and stores the decoded record parts, separately from its captured
//! original. Callers use that traversal for one binding or compatible bindings.
#[cfg(feature = "archives")]
pub mod group;
pub(crate) mod records;

#[cfg(feature = "archives")]
use super::DriverError;
#[cfg(feature = "archives")]
use sinex_model::InputRef;
use std::path::PathBuf;

/// Complete record ranges and the decided byte end, given true EOF or a buffer prefix.
pub type RecordFramer = fn(&[u8], bool) -> (Vec<(usize, usize)>, usize);

/// Records and defaults read from one complete document. Ranges refer to
/// the retained document bytes, including any wrapper and metadata.
pub struct DocumentIndex {
    pub records: Vec<(usize, usize)>,
    pub metadata: std::collections::BTreeMap<&'static str, (usize, usize)>,
}

/// How records are framed inside one member (or a plain file).
#[derive(Clone, Copy, Debug)]
pub enum Framing {
    /// A source-supplied pure framer. Equal names must identify the same
    /// framing rule so compatible bindings can share one read.
    Custom {
        name: &'static str,
        frame: RecordFramer,
    },
    /// One record per line; a final line without a newline counts at the end.
    Lines,
    /// The elements of the JSON array at this JSON pointer (`""` for a
    /// top-level array, `"/Browser History"` for one inside an object).
    JsonArray(&'static str),
    /// CSV rows, the header row included (the parser carries it).
    Csv,
    /// mbox messages, each starting at a `From ` line.
    Mbox,
    /// The whole member is one record.
    Whole,
    /// Keep the exact member and index its records without packing them.
    IndexedDocument {
        name: &'static str,
        index: fn(&[u8]) -> Result<DocumentIndex, crate::RecordError>,
    },
    /// A record starts at each occurrence of this byte pattern and runs to the
    /// next (an HTML export's repeated cell); bytes before the first are not a
    /// record.
    Delimited(&'static [u8]),
}

impl PartialEq for Framing {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Lines, Self::Lines)
            | (Self::Csv, Self::Csv)
            | (Self::Mbox, Self::Mbox)
            | (Self::Whole, Self::Whole) => true,
            (Self::JsonArray(a), Self::JsonArray(b)) => a == b,
            (Self::Delimited(a), Self::Delimited(b)) => a == b,
            (Self::Custom { name: a, .. }, Self::Custom { name: b, .. }) => a == b,
            (Self::IndexedDocument { name: a, .. }, Self::IndexedDocument { name: b, .. }) => {
                a == b
            }
            _ => false,
        }
    }
}

impl Eq for Framing {}

impl Framing {
    #[cfg(feature = "archives")]
    fn name(self) -> String {
        match self {
            Self::Custom { name, .. } => name.into(),
            Self::IndexedDocument { name, .. } => name.into(),
            Self::Lines => "lines".into(),
            Self::JsonArray(p) => format!("json-array:{p}"),
            Self::Csv => "csv".into(),
            Self::Mbox => "mbox".into(),
            Self::Whole => "whole".into(),
            Self::Delimited(d) => format!("delimited:{}", String::from_utf8_lossy(d)),
        }
    }

    /// Record ranges in `bytes`, and how many bytes they cover. When `eof` is
    /// false a trailing record that may be incomplete is left out.
    pub fn frame(self, bytes: &[u8], eof: bool) -> (Vec<(usize, usize)>, usize) {
        match self {
            Self::Custom { frame, .. } => frame(bytes, eof),
            Self::Lines => lines(bytes, eof),
            Self::JsonArray(pointer) => match json_array(bytes, pointer) {
                Ok(records) => (records, bytes.len()),
                // Not the expected document: one record, which the parser
                // then fails, so the bytes are kept and the failure is named.
                Err(_) if !bytes.is_empty() => (vec![(0, bytes.len())], bytes.len()),
                Err(_) => (vec![], 0),
            },
            Self::Csv => csv_rows(bytes, eof),
            Self::Mbox => mbox(bytes, eof),
            Self::Whole if bytes.is_empty() => (vec![], 0),
            Self::Whole => (vec![(0, bytes.len())], bytes.len()),
            Self::IndexedDocument { .. } if !eof || bytes.is_empty() => (vec![], 0),
            Self::IndexedDocument { index, .. } => (
                index(bytes).map_or_else(|_| vec![(0, bytes.len())], |doc| doc.records),
                bytes.len(),
            ),
            Self::Delimited(delimiter) => delimited(bytes, delimiter, eof),
        }
    }
}

use sinex_model::stage::Container;

#[derive(Clone)]
pub struct ExportArchive {
    pub path: PathBuf,
    pub host: String,
    /// Which archive members to read, by path inside the archive. A plain
    /// file is always read.
    pub select: fn(&str) -> bool,
    pub framing: Framing,
    /// Target bytes per decoded record part.
    pub part_bytes: usize,
}

/// Default target size for decoded record parts. One record can exceed it.
pub const PART_BYTES: usize = 64 << 20;

#[cfg(feature = "archives")]
impl ExportArchive {
    fn input(&self) -> InputRef {
        InputRef {
            kind: "export".into(),
            locator: self.path.display().to_string(),
            host: self.host.clone(),
        }
    }
}

/// Bytes through the tar header's `ustar` magic.
#[cfg(feature = "archives")]
const TAR_HEAD: usize = 262;

#[cfg(feature = "archives")]
fn is_tar(head: &[u8]) -> bool {
    head.len() >= TAR_HEAD && &head[257..TAR_HEAD] == b"ustar"
}

#[cfg(feature = "archives")]
fn file_name(path: &std::path::Path) -> String {
    path.file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// An archive member that cannot be read: a file error keeps its kind, any
/// other zip failure is unreadable input.
#[cfg(feature = "archives")]
impl From<zip::result::ZipError> for DriverError {
    fn from(error: zip::result::ZipError) -> Self {
        match error {
            zip::result::ZipError::Io(source) => source.into(),
            other => Self::Read(other.to_string()),
        }
    }
}

fn lines(bytes: &[u8], eof: bool) -> (Vec<(usize, usize)>, usize) {
    let mut out = Vec::new();
    let mut start = 0;
    for (i, b) in bytes.iter().enumerate() {
        if *b == b'\n' {
            out.push((start, i + 1));
            start = i + 1;
        }
    }
    if eof && start < bytes.len() {
        out.push((start, bytes.len()));
        start = bytes.len();
    }
    (out, start)
}

/// The byte ranges of the elements of the JSON array at `pointer`.
fn json_array(bytes: &[u8], pointer: &str) -> Result<Vec<(usize, usize)>, String> {
    use serde_json::value::RawValue;
    let text = std::str::from_utf8(bytes).map_err(|e| e.to_string())?;
    let mut current: &RawValue = serde_json::from_str(text).map_err(|e| e.to_string())?;
    for segment in pointer.split('/').skip(1) {
        let object: std::collections::HashMap<String, &RawValue> =
            serde_json::from_str(current.get()).map_err(|e| e.to_string())?;
        current = object
            .get(segment)
            .copied()
            .ok_or_else(|| format!("no {segment} in the document"))?;
    }
    let items: Vec<&RawValue> = serde_json::from_str(current.get()).map_err(|e| e.to_string())?;
    let base = text.as_ptr() as usize;
    Ok(items
        .iter()
        .map(|item| {
            let start = item.get().as_ptr() as usize - base;
            (start, start + item.get().len())
        })
        .collect())
}

fn csv_rows(bytes: &[u8], eof: bool) -> (Vec<(usize, usize)>, usize) {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .from_reader(bytes);
    let mut out = Vec::new();
    let mut record = csv::ByteRecord::new();
    loop {
        let start = reader.position().byte() as usize;
        match reader.read_byte_record(&mut record) {
            Ok(true) => out.push((start, reader.position().byte() as usize)),
            Ok(false) => break,
            // A malformed row: keep it as one record so it fails by name.
            Err(_) => {
                let end = reader.position().byte() as usize;
                if end <= start {
                    break;
                }
                out.push((start, end));
            }
        }
    }
    // Without the end of the file, the last row may be cut short.
    if !eof {
        out.pop();
    }
    let consumed = out.last().map_or(0, |(_, e)| *e);
    (out, consumed)
}

/// Records starting at each `delimiter`. Before `eof` the last one may be
/// incomplete, so it is left for the next part.
fn delimited(bytes: &[u8], delimiter: &[u8], eof: bool) -> (Vec<(usize, usize)>, usize) {
    let mut starts = Vec::new();
    let mut i = 0;
    while let Some(p) = find(&bytes[i..], delimiter) {
        starts.push(i + p);
        i += p + delimiter.len();
    }
    let mut out: Vec<(usize, usize)> = starts.windows(2).map(|w| (w[0], w[1])).collect();
    match starts.last() {
        Some(&last) if eof => {
            out.push((last, bytes.len()));
            (out, bytes.len())
        }
        Some(&last) => (out, last),
        // No record yet: everything before a delimiter could still be one, so
        // only the bytes that cannot hold the start of a delimiter are covered.
        None if eof => (out, bytes.len()),
        None => (out, bytes.len().saturating_sub(delimiter.len())),
    }
}

/// Messages of an mbox file. A message starts at a `From_` line: `From `, the
/// envelope sender and a ctime date (`Mon Jan  1 00:00:00 2024`), at the start
/// of the file or after an empty line. Any other line starting with `From `
/// belongs to the message body. Before `eof`, a candidate line not yet ended
/// cannot be judged, so the bytes from the last known start are left for the
/// next part.
fn mbox(bytes: &[u8], eof: bool) -> (Vec<(usize, usize)>, usize) {
    let mut starts = Vec::new();
    let mut candidate = Some(0).filter(|_| bytes.starts_with(b"From "));
    let mut i = 0;
    loop {
        if let Some(at) = candidate.take() {
            match bytes[at..].iter().position(|&b| b == b'\n') {
                Some(len) if is_from_line(&bytes[at..at + len]) => starts.push(at),
                Some(_) => {}
                None if eof => {
                    if is_from_line(&bytes[at..]) {
                        starts.push(at);
                    }
                }
                None => break,
            }
        }
        let Some(p) = find(&bytes[i..], b"\nFrom ") else {
            break;
        };
        let at = i + p + 1;
        i = at;
        let before = &bytes[..at - 1];
        if before.is_empty()
            || before.ends_with(b"\n")
            || before.ends_with(b"\n\r")
            || before == b"\r"
        {
            candidate = Some(at);
        }
    }
    let mut out = Vec::new();
    // Bytes before the first separator, or a whole member without one, belong
    // to no message: they stay one record, so the parser reads or fails them.
    match starts.first() {
        Some(&first) if first > 0 => out.push((0, first)),
        None if eof && !bytes.is_empty() => return (vec![(0, bytes.len())], bytes.len()),
        _ => {}
    }
    for w in starts.windows(2) {
        out.push((w[0], w[1]));
    }
    match starts.last() {
        Some(&last) if eof => {
            out.push((last, bytes.len()));
            (out, bytes.len())
        }
        Some(&last) => (out, last),
        None => (out, 0),
    }
}

/// Whether `line` has the mbox `From_` shape: `From `, a sender (possibly
/// quoted, as `readpst` writes it), then a ctime date with a weekday, month,
/// day and time.
fn is_from_line(line: &[u8]) -> bool {
    const DAYS: [&[u8]; 7] = [b"Mon", b"Tue", b"Wed", b"Thu", b"Fri", b"Sat", b"Sun"];
    const MONTHS: [&[u8]; 12] = [
        b"Jan", b"Feb", b"Mar", b"Apr", b"May", b"Jun", b"Jul", b"Aug", b"Sep", b"Oct", b"Nov",
        b"Dec",
    ];
    let Some(rest) = line.strip_prefix(b"From ") else {
        return false;
    };
    if rest.first().is_none_or(|b| b.is_ascii_whitespace()) {
        return false;
    }
    // The date follows the sender: find a weekday and month after a space.
    (1..rest.len()).any(|at| {
        if rest[at - 1] != b' ' {
            return false;
        }
        let tail = &rest[at..];
        let Some(tail) = DAYS.iter().find_map(|d| tail.strip_prefix(*d)) else {
            return false;
        };
        let Some(tail) = tail.strip_prefix(b" ") else {
            return false;
        };
        let Some(tail) = MONTHS.iter().find_map(|m| tail.strip_prefix(*m)) else {
            return false;
        };
        let tail = tail.trim_ascii_start();
        let digits = tail.iter().take_while(|b| b.is_ascii_digit()).count();
        if !(1..=2).contains(&digits) {
            return false;
        }
        let time = tail[digits..].trim_ascii_start();
        time.len() >= 5
            && time[0].is_ascii_digit()
            && (time[1] == b':' && time[2..4].iter().all(u8::is_ascii_digit)
                || time[1].is_ascii_digit()
                    && time[2] == b':'
                    && time[3..5].iter().all(u8::is_ascii_digit))
    })
}

/// Framers for a source's stored plain-file parts, so a replay finds the
/// records the driver read. (A compressed export's records
/// are in its decoded member stream, which these do not decode.)
pub fn frame_lines(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    Framing::Lines.frame(bytes, true)
}

pub fn frame_csv(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    Framing::Csv.frame(bytes, true)
}

pub fn frame_mbox(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    Framing::Mbox.frame(bytes, true)
}

pub fn frame_json_array(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    Framing::JsonArray("").frame(bytes, true)
}

/// One record per stored material; for directory snapshots the manifest
/// lists the records instead.
pub fn frame_whole(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    Framing::Whole.frame(bytes, true)
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

#[cfg(test)]
mod tests;
