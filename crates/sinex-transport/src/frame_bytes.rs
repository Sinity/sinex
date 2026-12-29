//! Encoded frame bytes for one authenticated producer frame. Blob names and
//! lengths describe decoded bytes; frame byte files use the shared frame codec.
//!
//! Material bytes, oversized frame JSON and saved fact journals all use this
//! encoding. A location-free descriptor binds the codec, frame index, encoded
//! digest and decoded identity; chunk offsets and totals count encoded bytes.
//! The daemon checks every identity before append and the encoded digest again
//! while appending, so plaintext never needs a staging file. A local hardlink of
//! the producer's frozen inode is an optimization; cross-filesystem custody
//! copies only encoded bytes. Parser snapshots copy encoded bytes and expose a
//! bounded decoded reader. Custody errors keep the original I/O kind and OS
//! code; invalid names, mismatched bytes and group or mode violations are
//! distinct validation errors. The `frame_permissions` example checks
//! numeric-UID custody when run as root; unprivileged permission tests stay in
//! the default suite.
mod permissions;

use hashed_blobs::{EncodedBlob, Hash, Kind, Preparation, Prepared, ReadLimits};
use std::io::{Read, Seek, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    Mismatch(String),
    /// A filesystem or codec I/O failure, preserving its original kind and OS code.
    #[error("{0}")]
    Storage(#[source] std::io::Error),
    /// Existing frame bytes does not meet the configured group or mode policy.
    #[error("{0}")]
    Permissions(String),
}
impl From<&str> for Error {
    fn from(value: &str) -> Self {
        Self::Invalid(value.into())
    }
}
fn encoding_error(value: hashed_blobs::Error) -> Error {
    match value {
        hashed_blobs::Error::Io(error) => Error::Storage(error),
        other => Error::Mismatch(other.to_string()),
    }
}

/// Producer text never becomes a path component.
pub fn directory(root: &Path, producer: &str, frame: &str) -> PathBuf {
    let mut hash = blake3::Hasher::new();
    hash.update(b"sinex frame bytes\0");
    hash.update(producer.as_bytes());
    hash.update(&[0]);
    hash.update(frame.as_bytes());
    root.join("incoming")
        .join("producers")
        .join(hash.finalize().to_hex().as_str())
}
fn file_name(blob: &str) -> Result<String, Error> {
    blob.strip_prefix("blake3:")
        .filter(|hex| blake3::Hash::from_hex(hex).is_ok())
        .map(str::to_owned)
        .ok_or_else(|| Error::Invalid(format!("invalid blob name {blob}")))
}
fn validate(descriptor: &EncodedBlob, blob: &str, length: Option<u64>) -> Result<(), Error> {
    file_name(blob)?;
    if descriptor.hash.to_string() != blob
        || length.is_some_and(|length| length != descriptor.decoded_len)
    {
        return Err(Error::Mismatch(
            "encoded frame bytes differs from the blob name or length".into(),
        ));
    }
    if descriptor.kind != Kind::Plain {
        return Err(Error::Invalid(
            "outside producer encodings must be plain; the daemon decides sealing".into(),
        ));
    }
    Ok(())
}
fn prepare_directory(
    root: &Path,
    producer: &str,
    frame: &str,
) -> Result<(PathBuf, Option<u32>), Error> {
    let dir = directory(root, producer, frame);
    // The upper levels outlive their frames. Only a level that is not there
    // yet needs its name made durable in the level above.
    let existing = dir
        .ancestors()
        .take_while(|at| at.starts_with(root))
        .find(|at| at.is_dir())
        .unwrap_or(root)
        .to_owned();
    let group = permissions::prepare_directory(root, &dir)?;
    sync_directories(&existing, &dir)?;
    Ok((dir, group))
}
fn descriptor_path(dir: &Path, name: &str) -> PathBuf {
    dir.join(format!("{name}.descriptor"))
}
fn store_descriptor(dir: &Path, descriptor: &EncodedBlob, group: Option<u32>) -> Result<(), Error> {
    let name = file_name(&descriptor.hash.to_string())?;
    let path = descriptor_path(dir, &name);
    permissions::check_existing_file(&path, group)?;
    crate::durable::write_replacing(&path, 0o600, |file| {
        file.write_all(&descriptor.encode())?;
        permissions::share_completed_file(file, group).map_err(|error| match error {
            Error::Storage(error) => error,
            error => std::io::Error::other(error.to_string()),
        })
    })
    .map_err(|(_, error)| Error::Storage(error))
}
fn load_descriptor(dir: &Path, blob: &str) -> Result<EncodedBlob, Error> {
    let file =
        std::fs::File::open(descriptor_path(dir, &file_name(blob)?)).map_err(Error::Storage)?;
    let plain = EncodedBlob {
        hash: Hash([0; 32]),
        decoded_len: 0,
        stored_len: 0,
        kind: Kind::Plain,
        index_hash: Hash([0; 32]),
        encoded_hash: Hash([0; 32]),
    };
    let mut bytes = Vec::new();
    file.take(plain.encode().len() as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(Error::Storage)?;
    let descriptor =
        EncodedBlob::decode(&bytes).map_err(|error| Error::Invalid(error.to_string()))?;
    validate(&descriptor, blob, None)?;
    Ok(descriptor)
}
fn finish(
    root: &Path,
    producer: &str,
    frame: &str,
    temporary: tempfile::NamedTempFile,
    descriptor: &EncodedBlob,
) -> Result<(), Error> {
    let (dir, group) = prepare_directory(root, producer, frame)?;
    let path = dir.join(file_name(&descriptor.hash.to_string())?);
    permissions::check_existing_file(&path, group)?;
    permissions::share_completed_file(temporary.as_file(), group)?;
    store_descriptor(&dir, descriptor, group)?;
    crate::durable::place(temporary.path(), &path).map_err(Error::Storage)
}

/// A raw-reader convenience: the encoding is written directly into its frame byte file
/// and synced to disk.
pub fn write(
    root: &Path,
    producer: &str,
    frame: &str,
    blob: &str,
    length: u64,
    input: impl Read,
) -> Result<(), Error> {
    file_name(blob)?;
    let (dir, _) = prepare_directory(root, producer, frame)?;
    let temporary = tempfile::NamedTempFile::new_in(&dir).map_err(Error::Storage)?;
    let prepared = Preparation::new(&dir)
        .map_err(encoding_error)?
        .plain_into_checked(
            temporary.reopen().map_err(Error::Storage)?,
            input,
            3,
            || Ok::<_, hashed_blobs::Error>(()),
        )
        .map_err(encoding_error)?;
    let descriptor = prepared.descriptor();
    validate(&descriptor, blob, Some(length))?;
    drop(prepared);
    finish(root, producer, frame, temporary, &descriptor)
}
/// Copy only already encoded bytes, including from a pinned file whose source path
/// was removed.
pub fn write_prepared(
    root: &Path,
    producer: &str,
    frame: &str,
    prepared: Prepared,
) -> Result<(), Error> {
    let descriptor = prepared.descriptor();
    write_encoded(root, producer, frame, &descriptor, prepared.into_file())
}
/// Copy an encoding from a file or network reader and verify every identity before persistence.
pub fn write_encoded(
    root: &Path,
    producer: &str,
    frame: &str,
    descriptor: &EncodedBlob,
    mut input: impl Read,
) -> Result<(), Error> {
    validate(descriptor, &descriptor.hash.to_string(), None)?;
    let (dir, _) = prepare_directory(root, producer, frame)?;
    let mut temporary = tempfile::NamedTempFile::new_in(&dir).map_err(Error::Storage)?;
    copy_encoded(&mut input, &mut temporary, descriptor)?;
    let checked = Prepared::from_encoded(
        temporary.reopen().map_err(Error::Storage)?,
        descriptor.clone(),
        None,
        ReadLimits::default(),
    )
    .map_err(encoding_error)?;
    drop(checked);
    finish(root, producer, frame, temporary, descriptor)
}
/// A local, owned-spool optimization. This path is never part of the wire protocol.
/// Cross-filesystem or incompatible group-owned frame bytes copies encoded bytes instead.
pub fn link_encoded(
    root: &Path,
    producer: &str,
    frame: &str,
    descriptor: &EncodedBlob,
    source: &Path,
) -> Result<(), Error> {
    let source_file = std::fs::File::open(source).map_err(Error::Storage)?;
    link_file(root, producer, frame, descriptor, source, source_file)
}
/// Pass on a pinned immutable spool inode. If its name was removed meanwhile,
/// the pinned file still supplies the encoding without reopening that name.
pub fn link_file(
    root: &Path,
    producer: &str,
    frame: &str,
    descriptor: &EncodedBlob,
    source: &Path,
    source_file: std::fs::File,
) -> Result<(), Error> {
    validate(descriptor, &descriptor.hash.to_string(), None)?;
    let checked = Prepared::from_encoded(
        source_file.try_clone().map_err(Error::Storage)?,
        descriptor.clone(),
        None,
        ReadLimits::default(),
    )
    .map_err(encoding_error)?;
    let (dir, group) = prepare_directory(root, producer, frame)?;
    if group.is_some_and(|group| {
        source_file
            .metadata()
            .map(|metadata| metadata.gid() != group)
            .unwrap_or(true)
    }) {
        return write_prepared(root, producer, frame, checked);
    }
    let target = dir.join(file_name(&descriptor.hash.to_string())?);
    permissions::check_existing_file(&target, group)?;
    permissions::share_completed_file(&source_file, group)?;
    source_file.sync_all().map_err(Error::Storage)?;
    match std::fs::hard_link(source, &target) {
        Ok(()) => {
            let source = source_file.metadata().map_err(Error::Storage)?;
            let linked = std::fs::metadata(&target).map_err(Error::Storage)?;
            if source.dev() != linked.dev() || source.ino() != linked.ino() {
                return Err(Error::Mismatch(
                    "spool path changed its pinned inode".into(),
                ));
            }
        }
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::CrossesDevices | std::io::ErrorKind::NotFound
            ) =>
        {
            return write_prepared(root, producer, frame, checked);
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let existing = std::fs::File::open(&target).map_err(Error::Storage)?;
            Prepared::from_encoded(existing, descriptor.clone(), None, ReadLimits::default())
                .map_err(encoding_error)?;
        }
        Err(error) => return Err(Error::Storage(error)),
    }
    store_descriptor(&dir, descriptor, group)
}
/// Open the encoded stream for transfer; the fixed frame directory owns its location.
pub fn encoded(
    root: &Path,
    producer: &str,
    frame: &str,
    blob: &str,
) -> Result<(EncodedBlob, std::fs::File), Error> {
    let dir = directory(root, producer, frame);
    let descriptor = load_descriptor(&dir, blob)?;
    let file = std::fs::File::open(dir.join(file_name(blob)?)).map_err(Error::Storage)?;
    if file.metadata().map_err(Error::Storage)?.len() != descriptor.stored_len {
        return Err(Error::Mismatch("encoded frame bytes length differs".into()));
    }
    Ok((descriptor, file))
}
/// Verify the owned encoding before admission. Append checks it again against later mutation.
pub fn prepared(
    root: &Path,
    producer: &str,
    frame: &str,
    blob: &str,
    length: u64,
) -> Result<Prepared, Error> {
    let (descriptor, file) = encoded(root, producer, frame, blob)?;
    validate(&descriptor, blob, Some(length))?;
    Prepared::from_encoded(file, descriptor, None, ReadLimits::default()).map_err(encoding_error)
}
/// A receiver-owned encoded snapshot gives parsers a stable bounded decoded reader.
pub fn reader(
    root: &Path,
    producer: &str,
    frame: &str,
    blob: &str,
    length: u64,
) -> Result<hashed_blobs::BlobReader, Error> {
    let (descriptor, mut input) = encoded(root, producer, frame, blob)?;
    validate(&descriptor, blob, Some(length))?;
    let mut file =
        tempfile::tempfile_in(directory(root, producer, frame)).map_err(Error::Storage)?;
    copy_encoded(&mut input, &mut file, &descriptor)?;
    file.rewind().map_err(Error::Storage)?;
    let prepared = Prepared::from_encoded(file, descriptor, None, ReadLimits::default())
        .map_err(encoding_error)?;
    prepared
        .reader(None, ReadLimits::default())
        .map_err(encoding_error)
}
fn copy_encoded(
    mut input: impl Read,
    mut output: impl Write,
    descriptor: &EncodedBlob,
) -> Result<(), Error> {
    let mut hash = blake3::Hasher::new();
    let mut copied = 0u64;
    let mut buffer = [0; 65536];
    loop {
        let n = input.read(&mut buffer).map_err(Error::Storage)?;
        if n == 0 {
            break;
        }
        copied = copied
            .checked_add(n as u64)
            .ok_or("encoded length overflow")?;
        if copied > descriptor.stored_len {
            return Err(Error::Mismatch(
                "encoded frame bytes exceeds its length".into(),
            ));
        }
        hash.update(&buffer[..n]);
        output.write_all(&buffer[..n]).map_err(Error::Storage)?;
    }
    if copied != descriptor.stored_len
        || Hash(*hash.finalize().as_bytes()) != descriptor.encoded_hash
    {
        return Err(Error::Mismatch(
            "encoded frame bytes differs from its digest or length".into(),
        ));
    }
    Ok(())
}

/// Receive one ordered encoded unit. The final unit validates the encoded digest;
/// admission also verifies the decoded identity before appending.
pub fn receive(
    root: &Path,
    producer: &str,
    frame: &str,
    descriptor: &EncodedBlob,
    offset: u64,
    data: &[u8],
) -> Result<bool, Error> {
    let blob = descriptor.hash.to_string();
    let blob = blob.as_str();
    let total = descriptor.stored_len;
    validate(descriptor, blob, None)?;
    let end = offset
        .checked_add(data.len() as u64)
        .ok_or("producer chunk offset overflow")?;
    if end > total {
        return Err("producer chunk extends past its total".into());
    }
    let (dir, group) = prepare_directory(root, producer, frame)?;
    let name = file_name(blob)?;
    if descriptor_path(&dir, &name).exists() {
        if load_descriptor(&dir, blob)? != *descriptor {
            return Err(Error::Mismatch(
                "producer resend changed its encoded descriptor".into(),
            ));
        }
    } else {
        store_descriptor(&dir, descriptor, group)?;
    }
    let completed = match std::fs::File::open(dir.join(&name)) {
        Ok(file) => Some(file),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(Error::Storage(error)),
    };
    if let Some(mut file) = completed {
        if file.metadata().map_err(Error::Storage)?.len() != total {
            return Err(Error::Mismatch(
                "received encoding has a different length".into(),
            ));
        }
        file.seek(std::io::SeekFrom::Start(offset))
            .map_err(Error::Storage)?;
        if !same_bytes(&mut file, data)? {
            return Err(Error::Mismatch(
                "producer resend differs from received encoding".into(),
            ));
        }
        return Ok(true);
    }
    let path = dir.join(format!("{name}.partial"));
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .mode(0o600)
        .open(&path)
        .map_err(Error::Storage)?;
    file.lock().map_err(Error::Storage)?;
    let have = file.metadata().map_err(Error::Storage)?.len();
    if have > total || offset > have {
        return Err("producer chunks are not an ordered prefix".into());
    }
    let overlap = (have.min(end) - offset) as usize;
    file.seek(std::io::SeekFrom::Start(offset))
        .map_err(Error::Storage)?;
    if !same_bytes(&mut file, &data[..overlap])? {
        return Err(Error::Mismatch(
            "producer resend differs from received prefix".into(),
        ));
    }
    file.seek(std::io::SeekFrom::End(0))
        .map_err(Error::Storage)?;
    file.write_all(&data[overlap..]).map_err(Error::Storage)?;
    file.sync_all().map_err(Error::Storage)?;
    sync_directory(&dir)?;
    if have.max(end) < total {
        return Ok(false);
    }
    file.rewind().map_err(Error::Storage)?;
    if let Err(error) = copy_encoded(&mut file, std::io::sink(), descriptor) {
        drop(file);
        std::fs::remove_file(&path).map_err(Error::Storage)?;
        sync_directory(&dir)?;
        return Err(error);
    }
    permissions::share_completed_file(&file, group)?;
    crate::durable::place(&path, &dir.join(name)).map_err(Error::Storage)?;
    Ok(true)
}
fn same_bytes(file: &mut std::fs::File, data: &[u8]) -> Result<bool, Error> {
    let mut buffer = [0; 65536];
    let mut at = 0;
    while at < data.len() {
        let n = (data.len() - at).min(buffer.len());
        file.read_exact(&mut buffer[..n]).map_err(Error::Storage)?;
        if buffer[..n] != data[at..at + n] {
            return Ok(false);
        }
        at += n;
    }
    Ok(true)
}

/// Remove only frame byte files this frame owns, preserving unrelated entries.
pub fn discard(root: &Path, producer: &str, frame: &str) -> Result<(), Error> {
    let dir = directory(root, producer, frame);
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(Error::Storage(error)),
    };
    for entry in entries {
        let entry = entry.map_err(Error::Storage)?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let hash = name
            .strip_suffix(".partial")
            .or_else(|| name.strip_suffix(".descriptor"))
            .unwrap_or(&name);
        if blake3::Hash::from_hex(hash).is_ok() {
            match std::fs::remove_file(entry.path()) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(Error::Storage(error)),
            }
        }
    }
    match std::fs::remove_dir(&dir) {
        Ok(()) => sync_directory(dir.parent().expect("frame has parent")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::DirectoryNotEmpty => sync_directory(&dir),
        Err(error) => Err(Error::Storage(error)),
    }
}
fn sync_directory(dir: &Path) -> Result<(), Error> {
    std::fs::File::open(dir)
        .and_then(|file| file.sync_all())
        .map_err(Error::Storage)
}
/// Sync each level above `leaf`, up to and including `existing`. The leaf is
/// synced when a file is placed in it.
fn sync_directories(existing: &Path, leaf: &Path) -> Result<(), Error> {
    let mut at = leaf;
    while at != existing {
        at = at.parent().ok_or("producer frame left store root")?;
        sync_directory(at)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
