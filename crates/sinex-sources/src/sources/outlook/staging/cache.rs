//! Only readers keep conversions alive; weak entries share immutable folders without keeping scratch.
use super::*;
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock, Weak};

pub(super) struct Conversion {
    pub(super) facts: ObservationFacts,
    pub(super) version: String,
    pub(super) files: Vec<ConvertedFolder>,
    pub(super) empty: Option<PathBuf>,
    // Readers retain the conversion directory until the last one drops.
    _stage: tempfile::TempDir,
}

#[derive(PartialEq, Eq, Hash)]
struct Key {
    input: PathBuf,
    converter: PathBuf,
    version: String,
    size: Option<u64>,
    mtime: Option<i128>,
    ctime: Option<i128>,
    inode: Option<u64>,
    device: Option<u64>,
}

pub(super) fn get(
    clock: Option<sinex_source_core::Clock>,
    input: &Path,
    converter: &Path,
    inputs: &InputAccess,
) -> Result<Arc<Conversion>, String> {
    let original = match inputs {
        InputAccess::Local => None,
        InputAccess::Within(_) => Some(inputs.open(input).map_err(|error| error.to_string())?),
    };
    let mut facts = match &original {
        Some(file) => sinex_source_core::drivers::file_revision_of(file),
        None => inputs.revision(input),
    }
    .map_err(|error| error.to_string())?;
    facts.observed_at = clock.map(|now| now());
    let version = Command::new(converter)
        .arg("-V")
        .output()
        .map_err(|error| format!("readpst version: {error}"))?;
    if !version.status.success() {
        return Err(format!("readpst version failed: {}", version.status));
    }
    let mut bytes = version.stdout;
    bytes.extend(version.stderr);
    let version = String::from_utf8(bytes).map_err(|error| format!("readpst version: {error}"))?;
    let version = version.trim().to_owned();
    if version.is_empty() {
        return Err("readpst returned an empty version".into());
    }
    let key = Key {
        input: input.to_owned(),
        converter: converter.to_owned(),
        version: version.clone(),
        size: facts.size,
        mtime: facts.mtime_ns,
        ctime: facts.ctime_ns,
        inode: facts.inode,
        device: facts.device,
    };
    static CONVERSIONS: OnceLock<Mutex<HashMap<Key, Weak<Conversion>>>> = OnceLock::new();
    let mut conversions = CONVERSIONS
        .get_or_init(Mutex::default)
        .lock()
        .map_err(|error| format!("Outlook conversion lock: {error}"))?;
    conversions.retain(|_, conversion| conversion.strong_count() > 0);
    if let Some(conversion) = conversions.get(&key).and_then(Weak::upgrade) {
        return Ok(conversion);
    }
    let stage = scratch()?;
    let files = convert(input, original, stage.path(), converter)?;
    let empty = if files.is_empty() {
        let path = stage.path().join("empty-conversion.mbox");
        std::fs::File::create(&path).map_err(|error| error.to_string())?;
        Some(path)
    } else {
        None
    };
    let after = inputs.revision(input).map_err(|error| error.to_string())?;
    if !same_revision(&facts, &after) {
        return Err("PST changed during conversion; retry an unchanged revision".into());
    }
    let conversion = Arc::new(Conversion {
        facts,
        version,
        files,
        empty,
        _stage: stage,
    });
    // A planning pass may reuse a reader, but cannot supply untimed bytes to one.
    if clock.is_some() {
        conversions.insert(key, Arc::downgrade(&conversion));
    }
    Ok(conversion)
}
