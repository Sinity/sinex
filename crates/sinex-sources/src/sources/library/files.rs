//! File digests, media types and dimensions.
use serde_json::Value;
use sinex_model::json::JsonExt;
use std::io::Read;
use std::path::Path;

pub struct Digests {
    pub blake3: String,
    pub sha256: String,
    pub md5: String,
    /// The first bytes, for sniffing the type and reading image dimensions.
    pub head: Vec<u8>,
    pub media_type: String,
}

/// Hash a file once with all three digests, streaming it.
pub fn digest(path: &Path) -> std::io::Result<Digests> {
    digest_file(path, &mut std::fs::File::open(path)?)
}

pub(super) fn digest_file(path: &Path, file: &mut std::fs::File) -> std::io::Result<Digests> {
    use md5::Digest as _;
    let mut b3 = blake3::Hasher::new();
    let mut sha = sha2::Sha256::new();
    let mut md = md5::Md5::new();
    let mut head = Vec::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        let chunk = &buf[..n];
        if head.len() < 64 * 1024 {
            let take = (64 * 1024 - head.len()).min(n);
            head.extend_from_slice(&chunk[..take]);
        }
        b3.update(chunk);
        sha.update(chunk);
        md.update(chunk);
    }
    let media_type = media_type_for_path(sniff(&head), &path.to_string_lossy()).to_owned();
    Ok(Digests {
        blake3: b3.finalize().to_hex().to_string(),
        sha256: hex(&sha.finalize()),
        md5: hex(&md.finalize()),
        head,
        media_type,
    })
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        write!(s, "{b:02x}").expect("writing to a String");
    }
    s
}

const STRUCTURED: &[(&str, &str)] = &[
    ("json", "application/json"),
    ("jsonl", "application/x-ndjson"),
    ("ndjson", "application/x-ndjson"),
    ("csv", "text/csv"),
    ("tsv", "text/tab-separated-values"),
];

/// Tables and serialized records have their own readers.
pub fn is_structured(media_type: &str) -> bool {
    media_type == "application/jsonl" || STRUCTURED.iter().any(|(_, media)| *media == media_type)
}

/// Refine generic UTF-8 text by its declared structured-data extension.
/// This also classifies older library copies captured as `text/plain`.
/// A binary signature keeps precedence over the filename.
pub fn media_type_for_path<'a>(media_type: &'a str, path: &str) -> &'a str {
    if media_type != "text/plain" {
        return media_type;
    }
    let extension = path
        .rsplit('/')
        .next()
        .unwrap_or(path)
        .rsplit_once('.')
        .map(|(_, extension)| extension);
    extension
        .and_then(|ext| {
            STRUCTURED
                .iter()
                .find(|(suffix, _)| ext.eq_ignore_ascii_case(suffix))
        })
        .map_or(media_type, |(_, media)| *media)
}

pub(super) use crate::media_type::sniff;

/// Image dimensions from the header bytes; `(width, height, duration)`.
pub fn dimensions(head: &[u8], media_type: &str) -> (Option<u32>, Option<u32>, Option<u64>) {
    let be16 = |o: usize| {
        head.get(o..o + 2)
            .map(|b| u16::from_be_bytes([b[0], b[1]]) as u32)
    };
    let le16 = |o: usize| {
        head.get(o..o + 2)
            .map(|b| u16::from_le_bytes([b[0], b[1]]) as u32)
    };
    let be32 = |o: usize| {
        head.get(o..o + 4)
            .map(|b| u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    };
    let le24 = |o: usize| {
        head.get(o..o + 3)
            .map(|b| u32::from_le_bytes([b[0], b[1], b[2], 0]))
    };
    let (w, h) = match media_type {
        "image/png" => (be32(16), be32(20)),
        "image/gif" => (le16(6), le16(8)),
        "image/bmp" => (
            head.get(18..22)
                .map(|b| u32::from_le_bytes([b[0], b[1], b[2], b[3]])),
            head.get(22..26)
                .map(|b| i32::from_le_bytes([b[0], b[1], b[2], b[3]]).unsigned_abs()),
        ),
        "image/webp" => match head.get(12..16) {
            Some(b"VP8 ") => (le16(26).map(|v| v & 0x3FFF), le16(28).map(|v| v & 0x3FFF)),
            Some(b"VP8L") => head
                .get(21..25)
                .map(|b| {
                    let v = u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
                    (Some((v & 0x3FFF) + 1), Some(((v >> 14) & 0x3FFF) + 1))
                })
                .unwrap_or((None, None)),
            Some(b"VP8X") => (le24(24).map(|v| v + 1), le24(27).map(|v| v + 1)),
            _ => (None, None),
        },
        "image/jpeg" => {
            // Walk the segments to the first start-of-frame marker.
            let mut i = 2;
            let mut found = (None, None);
            while i + 9 < head.len() {
                if head[i] != 0xFF {
                    break;
                }
                let marker = head[i + 1];
                let len = be16(i + 2).unwrap_or(0) as usize;
                if matches!(marker, 0xC0..=0xC3 | 0xC5..=0xC7 | 0xC9..=0xCB | 0xCD..=0xCF) {
                    found = (be16(i + 7), be16(i + 5));
                    break;
                }
                if len < 2 {
                    break;
                }
                i += 2 + len;
            }
            found
        }
        _ => (None, None),
    };
    (w.filter(|v| *v > 0), h.filter(|v| *v > 0), None)
}

/// Width, height and duration from `ffprobe`, when it is installed.
pub(super) fn ffprobe(
    path: &Path,
    confined: Option<std::fs::File>,
) -> Option<(Option<u32>, Option<u32>, Option<u64>)> {
    let mut command = std::process::Command::new("ffprobe");
    command.args([
        "-v",
        "error",
        "-print_format",
        "json",
        "-show_entries",
        "format=duration:stream=width,height",
    ]);
    if let Some(mut file) = confined {
        // Probe the same seekable file we hashed. A playlist must not
        // authorize additional files or network requests.
        use std::io::Seek;
        if let Err(error) = file.rewind() {
            eprintln!(
                "cannot rewind {} for media metadata: {error}",
                path.display()
            );
            return None;
        }
        command
            .args(["-protocol_whitelist", "fd", "-fd", "0", "fd:"])
            .stdin(file);
    } else {
        command.arg(path).stdin(std::process::Stdio::null());
    }
    let out = match command.output() {
        Ok(out) if out.status.success() => out,
        Ok(out) => {
            eprintln!("ffprobe failed for {}: {}", path.display(), out.status);
            return None;
        }
        Err(error) => {
            eprintln!("cannot run ffprobe for {}: {error}", path.display());
            return None;
        }
    };
    let v: Value = match serde_json::from_slice(&out.stdout) {
        Ok(value) => value,
        Err(error) => {
            eprintln!("invalid ffprobe response for {}: {error}", path.display());
            return None;
        }
    };
    let stream = v
        .array("streams")
        .and_then(|s| s.iter().find(|s| s.get("width").is_some()));
    let dim = |k: &str| {
        stream
            .and_then(|s| s.get(k))
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
    };
    let duration = v
        .pointer("/format/duration")
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<f64>().ok())
        .map(|s| (s * 1000.0).round() as u64);
    Some((dim("width"), dim("height"), duration))
}

#[cfg(test)]
mod tests;
