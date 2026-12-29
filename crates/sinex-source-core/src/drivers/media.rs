//! `Media`: screen and audio capture, which produce whole files rather than
//! lines. Capture writes each finished segment into the spool directory as
//! `m<sequence>.<ext>` with a JSON sidecar of the same stem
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
use std::fs::File;
use std::io::{self, Read, Write};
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
        // Timestamp names from earlier recordings sort before every numbered segment.
        let Some((stem, _ext)) = name.rsplit_once('.') else {
            continue;
        };
        match inputs.metadata(&dir.join(format!("{stem}.json"))) {
            Ok(_) => out.push((stem.to_owned(), path)),
            // Numbered data appears last. Do not pass an incomplete pair.
            Err(e) if e.kind() == io::ErrorKind::NotFound && !numbered(stem) => continue,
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
        // A directory scan may see the next recording without seeing a rename
        // earlier in the same scan. Only the reservation at the start of the
        // scan can still be in flight, since its owner holds the directory lock.
        let through = if self.staged.is_none() {
            let end = reserved(&self.spool).map_err(io)?;
            if previous
                .last
                .as_ref()
                .is_some_and(|last| numbered(last) && last > &end)
            {
                return Err(DriverError::Cursor(
                    "media sequence behind committed recording".into(),
                ));
            }
            Some(end)
        } else {
            None
        };
        let next = complete_in(&self.spool, inputs)
            .map_err(io)?
            .into_iter()
            .find(|(stem, _)| {
                previous.last.as_ref().is_none_or(|last| stem > last)
                    && through
                        .as_ref()
                        .is_none_or(|end| !numbered(stem) || stem <= end)
            });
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
        if numbered(&stem) && sidecar.str("media_segment") != Some(stem.as_str()) {
            return Err(DriverError::Cursor(format!("wrong segment in {stem}.json")));
        }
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

    /// Numbered recordings publish in reservation order. An earlier timestamp
    /// alone never proves that an old-format recording was admitted.
    fn committed(&mut self, committed: &Value) -> Result<usize, DriverError> {
        // A staged read never owns the producer's spool.
        if self.staged.is_some() {
            return Ok(0);
        }
        (|| -> std::io::Result<usize> {
            let Ok(Cursor {
                last: Some(last),
                material: Some(_),
                ..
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
                if !keep && (stem == last || (numbered(&stem) && numbered(&last) && stem < last)) {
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

/// The latest reservation survives removal of every acknowledged pair.
pub const SEQUENCE: &str = ".media-sequence";

fn numbered(stem: &str) -> bool {
    stem.len() == 21 && stem.starts_with('m') && stem[1..].bytes().all(|b| b.is_ascii_digit())
}

fn reserved(dir: &Path) -> io::Result<String> {
    match std::fs::read_to_string(dir.join(SEQUENCE)) {
        Ok(stem) if numbered(&stem) => Ok(stem),
        Ok(_) => Err(io::Error::other("invalid media sequence")),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok("m00000000000000000000".into()),
        Err(e) => Err(e),
    }
}

/// Interrupted data, diagnostics and any published sidecar stay together.
/// The regular reader and old releases ignore this hidden directory.
pub const ABANDONED: &str = ".abandoned-media-";

/// Called only under the recorder lock. A partial can no longer become a
/// completed recording. Preserve the bytes without claiming a successful take.
fn set_aside(dir: &Path, owner: &File, last: &str) -> io::Result<()> {
    let mut partials = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        // A partial restore must not reuse a number that still names data.
        if last == "m00000000000000000000"
            && name
                .to_str()
                .and_then(|n| n.split_once('.'))
                .is_some_and(|(stem, _)| numbered(stem))
        {
            return Err(io::Error::other(
                "media sequence missing from a numbered spool",
            ));
        }
        if name.as_bytes().ends_with(b".partial") {
            if !entry.file_type()?.is_file() {
                return Err(io::Error::other("unsupported partial media entry"));
            }
            partials.push(entry.path());
        }
    }
    if partials.is_empty() {
        return Ok(());
    }
    // A new directory avoids replacing evidence even if an old recorder
    // reused a timestamp. Never let a temporary guard unlink source files.
    let saved = tempfile::Builder::new()
        .prefix(ABANDONED)
        .tempdir_in(dir)?
        .keep();
    owner.sync_all()?;
    for path in partials {
        let side = path.with_extension("").with_extension("json");
        let copy = saved.join(side.file_name().expect("spool sidecar"));
        if !copy.try_exists()? {
            match std::fs::hard_link(&side, &copy) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        File::open(&path)?.sync_all()?;
        std::fs::rename(&path, saved.join(path.file_name().expect("spool entry")))?;
    }
    File::open(saved)?.sync_all()?;
    owner.sync_all()
}

/// The previous recorder produces timestamp names, all of which sort below
/// a numbered cursor. Clear only its filename once the spool is drained.
/// Keep the material link and part index for the next admission.
pub fn prepare_rollback(dir: &Path, cursor: &mut Value) -> io::Result<()> {
    let owner = File::open(dir)?;
    owner.try_lock()?;
    if !complete(dir)?.is_empty() {
        return Err(io::Error::other("drain all media pairs before rollback"));
    }
    set_aside(dir, &owner, &reserved(dir)?)?;
    owner.sync_all()?;
    if !cursor.is_null() {
        serde_json::from_value::<Cursor>(cursor.clone()).map_err(io::Error::other)?;
        cursor["last"] = Value::Null;
    }
    Ok(())
}

/// One recording, including encoding or reporting a capture failure. Holding
/// the directory lock through the final rename prevents out-of-order publication.
pub struct Recording<'a> {
    dir: &'a Path,
    stem: String,
    _owner: File,
}

impl<'a> Recording<'a> {
    pub fn begin(dir: &'a Path) -> io::Result<Self> {
        let owner = File::open(dir)?;
        owner.lock()?;
        let last = reserved(dir)?;
        set_aside(dir, &owner, &last)?;
        let next = last[1..]
            .parse::<u64>()
            .ok()
            .and_then(|n| n.checked_add(1))
            .ok_or_else(|| io::Error::other("media sequence exhausted"))?;
        let stem = format!("m{next:020}");
        sinex_transport::durable::write_replacing(&dir.join(SEQUENCE), 0o600, |file| {
            file.write_all(stem.as_bytes())
        })
        .map_err(|(_, e)| e)?;
        Ok(Self {
            dir,
            stem,
            _owner: owner,
        })
    }

    pub fn partial(&self, ext: &str) -> PathBuf {
        self.dir.join(format!("{}.{ext}.partial", self.stem))
    }

    /// Sync each file before publishing its name. The data rename makes
    /// the pair visible to readers.
    pub fn publish(self, ext: &str, mut sidecar: Value) -> io::Result<PathBuf> {
        let partial = self.partial(ext);
        let Self { dir, stem, _owner } = self;
        sidecar["media_segment"] = json!(stem);
        let side = dir.join(format!("{stem}.json"));
        sinex_transport::durable::write_replacing(&side, 0o600, |file| {
            serde_json::to_writer(file, &sidecar).map_err(io::Error::other)
        })
        .map_err(|(_, e)| e)?;
        let data = dir.join(format!("{stem}.{ext}"));
        let counter = super::spool_health::counter(dir);
        let mut health = counter.as_ref().map(|counter| counter.lock().unwrap());
        let length = std::fs::metadata(&partial)?.len() + std::fs::metadata(&side)?.len();
        sinex_transport::durable::place(&partial, &data)?;
        if let Some(health) = &mut health {
            health.captured_media(stem, length);
        }
        Ok(data)
    }
}

/// Check the active reservation before looking for a completed pair. Once
/// the owner releases the lock, that recording can no longer publish.
pub fn active(dir: &Path) -> io::Result<Option<String>> {
    let directory = File::open(dir)?;
    match directory.try_lock_shared() {
        Ok(()) => Ok(None),
        Err(std::fs::TryLockError::WouldBlock) => reserved(dir).map(Some),
        Err(std::fs::TryLockError::Error(e)) => Err(e),
    }
}

#[cfg(test)]
mod tests;
