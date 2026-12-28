//! `Media`: screen and audio capture, which produce whole files rather than
//! lines. Capture writes each finished segment into the spool directory as
//! `<started_ns>-<ended_ns>.<kind>.<ext>` with a JSON sidecar of the same stem
//! (`<stem>.json`: kind, times, MIME type, target, dimensions), the data file
//! renamed into place last, so a segment is complete exactly when both exist.
//!
//! Each poll stores the oldest complete segment after the cursor as one
//! material holding one record (the whole file), its sidecar as the manifest.
//! Segments are linked as parts of one input, like a growing file's parts.
use super::{Acquired, DriverError, NewMaterial};
use crate::binding::Reader;
use crate::input::InputAccess;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sinex_model::json::JsonExt;
use sinex_model::{InputRef, MaterialId, ObservationFacts, RevisionChange, Timestamp};
use std::io::Read;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

/// One record, the whole stored file.
pub fn whole(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    (vec![(0, bytes.len())], bytes.len())
}

pub struct Media {
    pub staged: Option<InputAccess>,
    pub spool: PathBuf,
    pub input: InputRef,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Cursor {
    /// The stem of the last segment stored.
    pub last: Option<String>,
    pub material: Option<MaterialId>,
    pub part_index: u32,
}

/// Complete segments in `dir`, oldest first: (stem, data file).
pub fn complete(dir: &Path) -> std::io::Result<Vec<(String, PathBuf)>> {
    complete_in(dir, &InputAccess::Local)
}

fn complete_in(dir: &Path, inputs: &InputAccess) -> std::io::Result<Vec<(String, PathBuf)>> {
    let mut out = Vec::new();
    for entry in inputs.entries(dir)? {
        let path = dir.join(entry?.file_name());
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.ends_with(".json") || name.ends_with(".partial") || name.starts_with('.') {
            continue;
        }
        // `<started>-<ended>.<kind>.<ext>`: the stem is everything before the extension.
        let Some((stem, _ext)) = name.rsplit_once('.') else {
            continue;
        };
        match inputs.metadata(&dir.join(format!("{stem}.json"))) {
            Ok(_) => out.push((stem.to_owned(), path)),
            // A producer publishes both files before a segment is complete.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        }
    }
    out.sort();
    Ok(out)
}

impl Reader for Media {
    fn stage_from(&mut self, access: InputAccess) -> Result<(), String> {
        self.staged = Some(access);
        Ok(())
    }

    fn spool(&self) -> Option<super::spool_health::Spool> {
        Some(super::spool_health::Spool::Segments)
    }

    fn poll(&mut self, cursor: &Value) -> Result<Acquired, DriverError> {
        let previous: Cursor = if cursor.is_null() {
            Cursor::default()
        } else {
            serde_json::from_value(cursor.clone())
                .map_err(|e| DriverError::Cursor(e.to_string()))?
        };
        let io = |e: std::io::Error| DriverError::file(&self.spool, e);
        let inputs = self.staged.as_ref().unwrap_or(&InputAccess::Local);
        let next = complete_in(&self.spool, inputs)
            .map_err(io)?
            .into_iter()
            .find(|(stem, _)| previous.last.as_ref().is_none_or(|last| stem > last));
        let now = Timestamp::now();
        let Some((stem, path)) = next else {
            return Ok(Acquired {
                memory: None,
                input: self.input.clone(),
                observation: ObservationFacts {
                    observed_at: Some(now),
                    changed: false,
                    ..Default::default()
                },
                revision: RevisionChange::Same,
                material: None,
                cursor_without_material: cursor.clone(),
            });
        };
        let mut bytes = Vec::new();
        inputs
            .open(&path)
            .and_then(|mut file| file.read_to_end(&mut bytes))
            .map_err(io)?;
        let sidecar: Value = serde_json::from_reader(std::io::BufReader::new(
            inputs
                .open(&self.spool.join(format!("{stem}.json")))
                .map_err(io)?,
        ))
        .map_err(|e| DriverError::Cursor(format!("segment sidecar {stem}.json: {e}")))?;
        let mut manifest: sinex_model::Manifest = serde_json::from_value(sidecar)
            .map_err(|e| DriverError::Cursor(format!("segment sidecar {stem}.json: {e}")))?;
        manifest.details.insert(
            "file".into(),
            json!(path.file_name().and_then(|n| n.to_str())),
        );
        manifest.read_at_ns = Some(i64::try_from(now.unix_ns()).unwrap_or(i64::MAX));
        let id = MaterialId::new();
        let part_index = if previous.material.is_some() {
            previous.part_index + 1
        } else {
            0
        };
        let size = bytes.len() as u64;
        let records = vec![(0, bytes.len())];
        let next_cursor = Cursor {
            last: Some(stem),
            material: Some(id),
            part_index,
        };
        Ok(Acquired {
            memory: None,
            input: self.input.clone(),
            observation: ObservationFacts {
                observed_at: Some(now),
                size: Some(size),
                changed: true,
                ..Default::default()
            },
            revision: RevisionChange::Snapshot,
            material: Some(NewMaterial {
                id,
                bytes,
                stored: None,
                records,
                part_index,
                previous_part: previous.material,
                reading_order: super::reading_order(&manifest),
                manifest,
                cursor_at: Box::new({
                    let cursor =
                        move |_| serde_json::to_value(&next_cursor).expect("cursor serializes");
                    move |end| Ok(cursor(end))
                }),
                aligned: false,
                removed: Vec::new(),

                owned_files: Vec::new(),
            }),
            cursor_without_material: Value::Null,
        })
    }

    /// Delete segments up to the committed cursor: their bytes are in the
    /// content store.
    fn committed(&mut self, committed: &Value) -> Result<usize, DriverError> {
        // A staged read never owns the producer's spool.
        if self.staged.is_some() {
            return Ok(0);
        }
        (|| -> std::io::Result<usize> {
            let Ok(Cursor {
                last: Some(last), ..
            }) = serde_json::from_value::<Cursor>(committed.clone())
            else {
                return Ok(0);
            };
            let mut n = 0;
            for (stem, path) in complete(&self.spool)? {
                let keep = committed.array("keep_files").is_some_and(|paths| {
                    paths.iter().any(|p| {
                        serde_json::from_value::<Vec<u8>>(p.clone())
                            .is_ok_and(|keep| path.as_os_str().as_bytes() == keep.as_slice())
                    })
                });
                if stem <= last && !keep {
                    std::fs::remove_file(&path)?;
                    // A segment may have no sidecar. Other cleanup errors belong to the caller.
                    if let Err(e) = std::fs::remove_file(self.spool.join(format!("{stem}.json")))
                        && e.kind() != std::io::ErrorKind::NotFound
                    {
                        return Err(e);
                    }
                    n += 1;
                }
            }
            Ok(n)
        })()
        .map_err(DriverError::from)
    }
}

/// Capture into `dir` watches from now until the result is dropped. The time
/// since it last did, if any, goes to `publish_gap` first, as start, end and
/// reason.
pub fn watching(
    dir: &Path,
    publish_gap: impl FnOnce(Timestamp, Timestamp, &str) -> std::io::Result<()>,
) -> std::io::Result<super::live_stream::Watch> {
    let now = Timestamp::now();
    if let Some(unable) = super::live_stream::stored_unable(dir)? {
        publish_gap(unable.since, now.max(unable.since), unable.outage.as_str())?;
    }
    super::live_stream::Watch::begin(dir, now)
}

/// Write a finished segment: the sidecar first, the data renamed into place
/// last. `data` is a file capture already wrote in `dir` (with `.partial`).
/// Each file is synced before it gets its final name, so after a host crash a
/// published name never holds short data.
pub fn publish_segment(
    dir: &Path,
    partial: &Path,
    stem: &str,
    ext: &str,
    sidecar: &Value,
) -> std::io::Result<PathBuf> {
    let side = dir.join(format!("{stem}.json"));
    let tmp = dir.join(format!(".{stem}.json.tmp"));
    std::fs::write(&tmp, serde_json::to_vec(sidecar).expect("JSON serializes"))?;
    sinex_transport::durable::place(&tmp, &side)?;
    let data = dir.join(format!("{stem}.{ext}"));
    let counter = super::spool_health::counter(dir);
    let mut health = counter.as_ref().map(|counter| counter.lock().unwrap());
    let length = std::fs::metadata(partial)?.len() + std::fs::metadata(&side)?.len();
    sinex_transport::durable::place(partial, &data)?;
    if let Some(health) = &mut health {
        health.captured_media(stem.to_owned(), length);
    }
    Ok(data)
}

#[cfg(test)]
mod tests;
