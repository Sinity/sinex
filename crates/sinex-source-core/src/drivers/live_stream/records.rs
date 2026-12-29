//! One append per record: payload length, receive time, BLAKE3 of both
//! fields and the payload, complemented length, then the original bytes.
use super::*;
use crate::{RecordError, RecordShape};
use serde_json::Map;
use std::io::{self, BufReader, Read};

pub const HEADER_LEN: usize = 56;

#[derive(Debug)]
pub struct Captured {
    pub received: Timestamp,
    pub bytes: Vec<u8>,
}

impl<'a> RecordShape<'a> for Captured {
    fn decode(raw: &'a [u8]) -> Result<Self, RecordError> {
        // Already stored materials and unfinished pre-upgrade segments.
        let record = serde_json::from_slice(raw).map_err(|e| RecordError::new(e.to_string()))?;
        let (received, bytes) = received(&record).map_err(RecordError::new)?;
        Ok(Self { received, bytes })
    }

    fn decode_in(raw: &'a [u8], at: Option<Timestamp>) -> Result<Self, RecordError> {
        match at {
            Some(received) => Ok(Self {
                received,
                bytes: raw.to_vec(),
            }),
            None => Self::decode(raw),
        }
    }
}

fn digest(fields: &[u8], payload: &[u8]) -> blake3::Hash {
    blake3::Hasher::new()
        .update(fields)
        .update(payload)
        .finalize()
}

pub(super) fn header(received: Timestamp, bytes: &[u8]) -> io::Result<[u8; HEADER_LEN]> {
    let at = i64::try_from(received.unix_ns()).map_err(io::Error::other)?;
    let mut header = [0; HEADER_LEN];
    header[..8].copy_from_slice(&(bytes.len() as u64).to_le_bytes());
    header[8..16].copy_from_slice(&at.to_le_bytes());
    let hash = digest(&header[..16], bytes);
    header[16..48].copy_from_slice(hash.as_bytes());
    header[48..].copy_from_slice(&(!(bytes.len() as u64)).to_le_bytes());
    Ok(header)
}

// Even a fully verified suffix can be a nested spool inside this payload.
// Trust a damaged frame's boundary only if both length fields agree.
fn length(header: &[u8]) -> Option<u64> {
    let len = u64::from_le_bytes(header[..8].try_into().unwrap());
    (header[48..] == (!len).to_le_bytes()).then_some(len)
}

fn time(header: &[u8]) -> i64 {
    i64::from_le_bytes(header[8..16].try_into().unwrap())
}

fn valid(header: &[u8], payload: &[u8]) -> bool {
    !payload.is_empty() && digest(&header[..16], payload).as_bytes() == &header[16..48]
}

/// A damaged length is never an allocation request.
fn declared_end(bytes: &[u8]) -> Option<usize> {
    let len = usize::try_from(length(bytes.get(..HEADER_LEN)?)?).ok()?;
    HEADER_LEN.checked_add(len)
}

fn complete(bytes: &[u8]) -> Option<usize> {
    let end = declared_end(bytes)?;
    valid(&bytes[..HEADER_LEN], bytes.get(HEADER_LEN..end)?).then_some(end)
}

pub(super) fn frames(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    let mut ranges = Vec::new();
    let mut end = 0;
    let limit = crate::Limits::default().max_events;
    while ranges.len() < limit
        && let Some(n) = complete(&bytes[end..])
    {
        ranges.push((end, end + n));
        end += n;
    }
    (ranges, end)
}

/// Only a closed segment has a fixed end. Try the one boundary named
/// by the damaged frame, never search arbitrary payload bytes for headers.
/// A second fault leaves the whole suffix together as one failed record.
fn resume_at(bytes: &[u8]) -> Option<usize> {
    let end = declared_end(bytes)?;
    let mut tail = bytes.get(end..)?;
    if end == HEADER_LEN || tail.is_empty() {
        return None;
    }
    while !tail.is_empty() {
        tail = &tail[complete(tail)?..];
    }
    Some(end)
}

pub(super) fn closed_frames(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    let (mut ranges, end) = frames(bytes);
    if end < bytes.len() && ranges.len() < crate::Limits::default().max_events {
        // The failure ends this material. The next poll starts at an
        // ordinary physical frame boundary and needs no recovery state.
        let stop = end + resume_at(&bytes[end..]).unwrap_or(bytes.len() - end);
        ranges.push((end, stop));
        return (ranges, stop);
    }
    (ranges, end)
}

/// The append cursor hashes and counts physical bytes. Citations, through
/// offsets and record boundaries in a material refer only to source bytes.
/// Keep a damaged suffix verbatim as one record without a receive time.
pub(super) fn unpack(material: &mut crate::drivers::NewMaterial) -> Result<(), DriverError> {
    use crate::drivers::StoredBytes;
    let Some(StoredBytes::FramedMemory(data)) = material.stored.take() else {
        return Err(DriverError::Read(
            "expected an in-memory stream segment".into(),
        ));
    };
    let mut body = Vec::with_capacity(data.len());
    let mut times = Vec::with_capacity(material.records.len());
    let mut ends = Vec::with_capacity(material.records.len());
    let last = material.records.len() - 1;
    for (i, range) in material.records.iter_mut().enumerate() {
        let bytes = &data[range.0..range.1];
        let start = body.len();
        if i == last && complete(bytes).is_none() {
            times.push(None);
            body.extend_from_slice(bytes);
        } else {
            times.push(Some(time(bytes)));
            body.extend_from_slice(&bytes[HEADER_LEN..]);
        }
        ends.push((body.len(), range.1));
        *range = (start, body.len());
    }
    material.stored = Some(StoredBytes::FramedMemory(std::sync::Arc::new(body)));
    material
        .manifest
        .details
        .insert("received_ns".into(), json!(times));
    let physical = material.cursor_at.clone();
    material.cursor_at = std::sync::Arc::new(move |end| {
        let offset = if end == 0 {
            0
        } else {
            let i = ends
                .binary_search_by_key(&end, |pair| pair.0)
                .map_err(|next| {
                    DriverError::Cursor(format!("stream cursor {end} is inside record {next}"))
                })?;
            ends[i].1
        };
        let mut cursor = physical(offset)?;
        cursor["through"] = json!(end);
        Ok(cursor)
    });
    Ok(())
}

/// Rebuild a refused material from its exact physical range in the spool.
pub(crate) fn material_bytes(mut input: impl Read) -> io::Result<Vec<u8>> {
    let mut data = Vec::new();
    input.read_to_end(&mut data)?;
    let (mut src, mut dest) = (0, 0);
    while let Some(n) = complete(&data[src..]) {
        data.copy_within(src + HEADER_LEN..src + n, dest);
        src += n;
        dest += n - HEADER_LEN;
    }
    data.copy_within(src.., dest);
    data.truncate(dest + data.len() - src);
    Ok(data)
}

/// Visit verified frames in a fixed prefix, holding at most one payload.
/// A declared length past the snapshot can be an append in progress.
/// Return no safe backup cut if a fully present frame fails verification.
fn scan(file: &File, mut visit: impl FnMut(u64, usize, i64)) -> io::Result<Option<u64>> {
    let size = file.metadata()?.len();
    let mut reader = BufReader::new(file.take(size));
    let mut start = 0;
    let mut header = [0; HEADER_LEN];
    let mut bytes = Vec::new();
    while size - start >= HEADER_LEN as u64 {
        reader.read_exact(&mut header)?;
        let offset = start + HEADER_LEN as u64;
        let Some(len) = length(&header) else {
            return Ok(None);
        };
        if len > size - offset {
            break;
        }
        bytes.clear();
        reader.by_ref().take(len).read_to_end(&mut bytes)?;
        if bytes.len() as u64 != len || !valid(&header, &bytes) {
            return Ok(None);
        }
        visit(offset, bytes.len(), time(&header));
        start = offset + len;
    }
    Ok(Some(start))
}

pub fn backup_prefix(path: &Path) -> io::Result<u64> {
    scan(&File::open(path)?, |_, _, _| {})?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("damaged frame in {}", path.display()),
        )
    })
}

/// A journal resume cursor comes from the newest intact entry. Historical
/// segments and gap controls have no native frames.
pub fn segment_records(
    dir: &Path,
    index: u64,
) -> io::Result<impl DoubleEndedIterator<Item = io::Result<Captured>>> {
    let mut frames = Vec::new();
    let file = if segment_path(dir, index).try_exists()? {
        None
    } else {
        let file = File::open(dir.join(format!("{index:012}.stream")))?;
        let _prefix = scan(&file, |offset, len, at| frames.push((offset, len, at)))?;
        Some(file)
    };
    Ok(frames.into_iter().map(move |(offset, len, at)| {
        let mut bytes = vec![0; len];
        file.as_ref().unwrap().read_exact_at(&mut bytes, offset)?;
        Ok(Captured {
            received: Timestamp::from_unix_ns(at as i128).map_err(io::Error::other)?,
            bytes,
        })
    }))
}

/// Decode a spooled record: when it arrived and the bytes that arrived.
fn received(record: &Map<String, Value>) -> Result<(Timestamp, Vec<u8>), String> {
    let ns: i128 = record
        .str("received_ns")
        .and_then(|s| s.parse().ok())
        .ok_or("spooled record has no received_ns")?;
    let at = Timestamp::from_unix_ns(ns).map_err(|e| format!("received_ns out of range: {e}"))?;
    let bytes = match (record.get("line"), record.get("line_hex")) {
        (Some(Value::String(text)), _) => text.as_bytes().to_vec(),
        (_, Some(Value::String(hex))) => (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(hex.get(i..i + 2).unwrap_or("zz"), 16))
            .collect::<Result<_, _>>()
            .map_err(|e| format!("line_hex is not hex: {e}"))?,
        _ => return Err("spooled record has no line".into()),
    };
    Ok((at, bytes))
}

pub(crate) fn received_at(
    manifest: &sinex_model::Manifest,
    start: usize,
) -> Result<Option<Timestamp>, RecordError> {
    let Some(times) = manifest.details.get("received_ns") else {
        return Ok(None);
    };
    let ns = manifest
        .records
        .as_ref()
        .and_then(|records| records.binary_search_by_key(&start, |r| r.0).ok())
        .and_then(|i| times.get(i))
        .and_then(Value::as_i64)
        .ok_or_else(|| RecordError::new("incomplete record in a closed spool segment"))?;
    Timestamp::from_unix_ns(ns as i128)
        .map(Some)
        .map_err(|e| RecordError::new(e.to_string()))
}
