//! A record's end in the native byte stream and its receive time, in order.
//! Reading the index never requires scanning the data or allocating a segment.
use super::*;
use crate::{RecordError, RecordShape};
use serde_json::Map;
use std::io::{self, BufReader, Read, Seek, SeekFrom};

const WIDTH: u64 = 16;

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

pub(super) fn entry(end: u64, received: Timestamp) -> io::Result<[u8; 16]> {
    let at = i64::try_from(received.unix_ns()).map_err(io::Error::other)?;
    let mut bytes = [0; 16];
    bytes[..8].copy_from_slice(&end.to_le_bytes());
    bytes[8..].copy_from_slice(&at.to_le_bytes());
    Ok(bytes)
}

fn end(bytes: &[u8; 16]) -> u64 {
    u64::from_le_bytes(bytes[..8].try_into().unwrap())
}

fn time(bytes: &[u8; 16]) -> i64 {
    i64::from_le_bytes(bytes[8..].try_into().unwrap())
}

fn at(file: &File, index: u64) -> io::Result<[u8; 16]> {
    let mut bytes = [0; 16];
    file.read_exact_at(&mut bytes, index * WIDTH)?;
    Ok(bytes)
}

pub(crate) struct Index {
    pub file: File,
    pub closed: bool,
    pub times: Vec<Option<i64>>,
}

impl Index {
    /// Find a saved byte boundary without rescanning a growing stream's prefix.
    pub(crate) fn ranges(
        &mut self,
        start: u64,
        size: u64,
        limit: u64,
    ) -> io::Result<Vec<(usize, usize)>> {
        let count = self.file.metadata()?.len() / WIDTH;
        let (mut lo, mut hi) = (0, count);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if end(&at(&self.file, mid)?) <= start {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        // A closed segment's unindexed suffix is a retained failure. Its
        // committed cursor can therefore be beyond the final index entry.
        if start == size {
            return Ok(Vec::new());
        }
        if start != 0 && (lo == 0 || end(&at(&self.file, lo - 1)?) != start) {
            return Err(io::Error::other("spool cursor is not a recorded boundary"));
        }
        self.file.seek(SeekFrom::Start(lo * WIDTH))?;
        let mut reader = BufReader::new(&self.file);
        let mut records = Vec::new();
        let mut offset = 0;
        // Bound the manifest as well as the data, even for empty lines.
        let max_records = crate::Limits::default().max_events;
        for _ in lo..count {
            if records.len() >= max_records {
                return Ok(records);
            }
            let mut bytes = [0; 16];
            reader.read_exact(&mut bytes)?;
            let next = end(&bytes);
            if next > size {
                break;
            }
            if next <= start + offset as u64 {
                return Err(io::Error::other("spool record ends out of order"));
            }
            if offset > 0 && next - start > limit {
                return Ok(records);
            }
            let through = usize::try_from(next - start).map_err(io::Error::other)?;
            records.push((offset, through));
            self.times.push(Some(time(&bytes)));
            offset = through;
        }
        if self.closed && start + (offset as u64) < size {
            records.push((
                offset,
                usize::try_from(size - start).map_err(io::Error::other)?,
            ));
            self.times.push(None);
        }
        Ok(records)
    }
}

/// Latch the index first. Any record it names has already been written
/// into the data file. Bytes of a subsequent append belong to a later cut.
pub fn backup_prefixes(path: &Path) -> io::Result<(u64, u64)> {
    let times = File::open(path.with_extension("times"))?;
    let count = times.metadata()?.len() / WIDTH;
    let size = path.metadata()?.len();
    let data = if count == 0 {
        0
    } else {
        end(&at(&times, count - 1)?)
    };
    if data > size {
        return Err(io::Error::other("spool time index extends beyond data"));
    }
    Ok((data, count * WIDTH))
}

/// Read complete native records in either direction, for a capture's resume
/// cursor. A historical segment or a gap has no native records.
pub fn segment_records(
    dir: &Path,
    index: u64,
) -> io::Result<impl DoubleEndedIterator<Item = io::Result<Captured>>> {
    let files = if segment_path(dir, index).try_exists()? {
        None
    } else {
        let times = File::open(dir.join(format!("{index:012}.times")))?;
        let data = File::open(dir.join(format!("{index:012}.stream")))?;
        Some((times, data))
    };
    let mut count = 0;
    if let Some((times, data)) = &files {
        count = times.metadata()?.len() / WIDTH;
        let len = data.metadata()?.len();
        while count > 0 && end(&at(times, count - 1)?) > len {
            count -= 1;
        }
    }
    Ok((0..count).map(move |i| {
        let (times, data) = files.as_ref().unwrap();
        let start = if i == 0 { 0 } else { end(&at(times, i - 1)?) };
        let row = at(times, i)?;
        let len = end(&row)
            .checked_sub(start)
            .filter(|len| *len > 0)
            .ok_or_else(|| io::Error::other("spool record ends out of order"))?;
        let mut bytes = vec![0; usize::try_from(len).map_err(io::Error::other)?];
        data.read_exact_at(&mut bytes, start)?;
        Ok(Captured {
            received: Timestamp::from_unix_ns(time(&row) as i128).map_err(io::Error::other)?,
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
