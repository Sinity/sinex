//! PAX members keep raw file names, file metadata and sparse data ranges.
use super::{DriverError, metadata_mtime, same_file};
use sinex_model::manifest::{ExtendedAttribute, FileExtent, FileNode};
use sinex_transport::sparse;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

pub(super) type Archive = tar::Builder<File>;

pub(super) struct Captured {
    pub offset: usize,
    pub length: usize,
    pub node: FileNode,
    pub located: Option<&'static str>,
}

/// The outer error belongs to the archive; the inner error belongs to the file.
pub(super) fn capture(
    access: &crate::input::InputAccess,
    path: &Path,
    relative: &Path,
    output: &mut Archive,
    size: u64,
    changed: i128,
    locate: Option<super::Locate>,
) -> Result<Result<Option<Captured>, String>, DriverError> {
    let mut input = match access.open(path) {
        Ok(file) => file,
        Err(error) => return Ok(Err(error.to_string())),
    };
    let facts = (|| -> std::io::Result<_> {
        let before = input.metadata()?;
        if !before.is_file() {
            return Err(std::io::Error::other("input is not a regular file"));
        }
        if before.len() != size || change_time(&before) != changed {
            return Ok(None);
        }
        let attributes = attributes(&input)?;
        let sparse = extents(&input, size)?;
        Ok(Some((before, attributes, sparse)))
    })();
    let (before, attributes, sparse) = match facts {
        Ok(Some(facts)) => facts,
        Ok(None) => return Ok(Ok(None)),
        Err(error) => {
            if input
                .metadata()
                .ok()
                .is_some_and(|after| after.len() != size || change_time(&after) != changed)
            {
                return Ok(Ok(None));
            }
            return Ok(Err(error.to_string()));
        }
    };
    let mut node = FileNode {
        mode: before.mode(),
        uid: before.uid(),
        gid: before.gid(),
        size,
        inode: before.ino(),
        device_id: before.dev(),
        links: before.nlink(),
        mtime_ns: metadata_mtime(&before).to_string(),
        atime_ns: nanos(before.atime(), before.atime_nsec()).to_string(),
        ctime_ns: change_time(&before).to_string(),
        content_hash: [0; 32],
        extended_attributes: Vec::new(),
        sparse,
    };
    let located = if let Some(classify) = locate {
        // Sparse extent discovery uses seek and may leave this descriptor at EOF.
        if let Err(error) = input.rewind() {
            return Ok(Err(error.to_string()));
        }
        let mut head = [0; 4096];
        let count = usize::try_from(size.min(head.len() as u64)).expect("bounded head");
        if let Err(error) = input.read_exact(&mut head[..count]) {
            return Ok(Err(error.to_string()));
        }
        classify(&head[..count])
    } else {
        None
    };
    if located.is_some() {
        // These extents describe the external file, not bytes in this tar.
        node.sparse = None;
        node.content_hash = match digest(&mut input, size) {
            Ok(hash) => hash,
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(Ok(None)),
            Err(error) => return Ok(Err(error.to_string())),
        };
    }
    let mut fields = BTreeMap::from([
        (b"path".to_vec(), relative.as_os_str().as_bytes().to_vec()),
        (
            b"mtime".to_vec(),
            time(metadata_mtime(&before)).into_bytes(),
        ),
        (
            b"atime".to_vec(),
            time(nanos(before.atime(), before.atime_nsec())).into_bytes(),
        ),
        (b"ctime".to_vec(), time(change_time(&before)).into_bytes()),
    ]);
    if let Some(media_type) = located {
        // The listing is self-contained source evidence, including without
        // its database manifest. PAX headers retain the external file facts.
        fields.insert(b"SINEX.located".to_vec(), b"true".to_vec());
        fields.insert(
            b"SINEX.content_hash".to_vec(),
            blake3::Hash::from(node.content_hash)
                .to_hex()
                .as_bytes()
                .to_vec(),
        );
        fields.insert(b"SINEX.size".to_vec(), size.to_string().into_bytes());
        fields.insert(b"SINEX.media_type".to_vec(), media_type.as_bytes().to_vec());
    }
    if relative.to_str().is_none() {
        fields.insert(b"hdrcharset".to_vec(), b"BINARY".to_vec());
    }
    for attribute in &attributes {
        let mut name = b"SCHILY.xattr.".to_vec();
        name.extend_from_slice(&attribute.name);
        fields.insert(name, attribute.value.clone());
        if attribute.name == b"system.posix_acl_access" {
            match acl(&attribute.value) {
                Ok(value) => {
                    fields.insert(b"SCHILY.acl.access".to_vec(), value.into_bytes());
                }
                Err(error) => return Ok(Err(error.to_string())),
            }
        }
    }
    let length = if located.is_some() {
        0
    } else {
        match &node.sparse {
            None => size,
            Some(extents) => {
                let mut map = extents
                    .iter()
                    .flat_map(|extent| [extent.offset.to_string(), extent.length.to_string()])
                    .collect::<Vec<_>>();
                // The trailing zero range keeps a hole reaching the logical EOF.
                map.extend([size.to_string(), "0".into()]);
                fields.insert(b"GNU.sparse.map".to_vec(), map.join(",").into_bytes());
                fields.insert(b"GNU.sparse.size".to_vec(), size.to_string().into_bytes());
                fields.insert(
                    b"GNU.sparse.numblocks".to_vec(),
                    (extents.len() + 1).to_string().into_bytes(),
                );
                fields.insert(
                    b"GNU.sparse.name".to_vec(),
                    relative.as_os_str().as_bytes().to_vec(),
                );
                extents.iter().map(|extent| extent.length).sum()
            }
        }
    };
    node.extended_attributes = extensions(output, fields)?;
    let mut header = header(
        length,
        before.mode(),
        before.uid(),
        before.gid(),
        before.mtime().max(0) as u64,
    )?;
    let offset = position(output)?
        .checked_add(512)
        .ok_or_else(|| DriverError::Read("tar offset exceeds addressable size".into()))?;
    if located.is_some() {
        // Keep a distinct tar coordinate for each zero-length listing record.
        output.append(&header, std::io::empty())?;
    } else {
        let path = if node.sparse.is_some() {
            "GNUSparseFile/data"
        } else {
            "file"
        };
        let mut member = output.append_writer(&mut header, path)?;
        let mut extents = node.sparse.as_deref().map(|ranges| ranges.iter());
        let result = sparse::transfer(
            &mut input,
            size,
            |_, position, size| {
                Ok(match &mut extents {
                    None => (position, size),
                    Some(ranges) => match ranges.next() {
                        Some(range) => (range.offset, range.offset + range.length),
                        None => (size, size),
                    },
                })
            },
            || Ok(()),
            |_, bytes| member.write_all(bytes).map_err(MemberError::Archive),
        );
        member.finish()?;
        match result {
            Ok(hash) => node.content_hash = *hash.as_bytes(),
            Err(MemberError::Archive(error)) => return Err(error.into()),
            Err(MemberError::Input(error)) => {
                if input
                    .metadata()
                    .is_ok_and(|after| !same_file(&before, &after))
                {
                    return Ok(Ok(None));
                }
                return Ok(Err(error.to_string()));
            }
        }
    }
    match input.metadata() {
        Ok(after) if same_file(&before, &after) => Ok(Ok(Some(Captured {
            offset,
            length: usize::try_from(length)
                .map_err(|e| DriverError::Read(format!("file exceeds addressable size: {e}")))?,
            node,
            located,
        }))),
        Ok(_) => Ok(Ok(None)),
        Err(error) => Ok(Err(error.to_string())),
    }
}

pub(super) fn marker(output: &mut Archive, name: &str, bytes: &[u8]) -> Result<usize, DriverError> {
    extensions(
        output,
        BTreeMap::from([(b"path".to_vec(), name.as_bytes().to_vec())]),
    )?;
    let header = header(bytes.len() as u64, 0o600, 0, 0, 0)?;
    let offset = position(output)? + 512;
    output.append(&header, bytes)?;
    Ok(offset)
}

pub(super) fn position(output: &mut Archive) -> Result<usize, DriverError> {
    usize::try_from(output.get_mut().stream_position()?)
        .map_err(|e| DriverError::Read(format!("tar exceeds addressable size: {e}")))
}

pub(super) fn rewind(output: &mut Archive, at: usize) -> Result<(), DriverError> {
    output.get_mut().set_len(at as u64)?;
    output.get_mut().seek(SeekFrom::Start(at as u64))?;
    Ok(())
}

/// A current observation for an older-format cache with no known change time.
/// Neither the file nor its observed baseline is accepted if it changed while read.
pub(super) fn observe_hash(
    access: &crate::input::InputAccess,
    path: &Path,
    size: u64,
    changed: i128,
) -> std::io::Result<Option<[u8; 32]>> {
    let mut input = access.open(path)?;
    let before = input.metadata()?;
    if !before.is_file() || before.len() != size || change_time(&before) != changed {
        return Ok(None);
    }
    let hash = digest(&mut input, size);
    if !same_file(&before, &input.metadata()?) {
        return Ok(None);
    }
    hash.map(Some)
}

fn digest(input: &mut File, size: u64) -> std::io::Result<[u8; 32]> {
    let hash = sparse::copy(
        input,
        None,
        size,
        || Ok::<_, std::io::Error>(()),
        sparse::data_range,
    )?;
    Ok(*hash.as_bytes())
}

fn header(
    length: u64,
    mode: u32,
    uid: u32,
    gid: u32,
    mtime: u64,
) -> Result<tar::Header, DriverError> {
    let mut header = tar::Header::new_ustar();
    header.set_path("file")?;
    header.set_entry_type(tar::EntryType::Regular);
    header.set_size(length);
    header.set_mode(mode & 0o7777);
    header.set_uid(uid.into());
    header.set_gid(gid.into());
    header.set_mtime(mtime);
    header.set_cksum();
    Ok(header)
}

fn extensions(
    output: &mut Archive,
    fields: BTreeMap<Vec<u8>, Vec<u8>>,
) -> std::io::Result<Vec<ExtendedAttribute>> {
    let base = output.get_mut().stream_position()? + 512;
    let mut bytes = Vec::new();
    let mut attributes = Vec::new();
    let mut fields: Vec<_> = fields.into_iter().collect();
    // Charset and sparse counts precede the values they describe.
    fields.sort_by_key(|(name, _)| match name.as_slice() {
        b"hdrcharset" => 0,
        b"GNU.sparse.size" => 1,
        b"GNU.sparse.numblocks" => 2,
        b"GNU.sparse.name" => 3,
        b"GNU.sparse.map" => 4,
        _ => 5,
    });
    for (key, value) in fields {
        let rest = key.len() + value.len() + 3;
        let mut length = rest + 1;
        loop {
            let next = rest + length.to_string().len();
            if next == length {
                break;
            }
            length = next;
        }
        write!(bytes, "{length} ")?;
        bytes.extend(&key);
        bytes.push(b'=');
        if let Some(name) = key.strip_prefix(b"SCHILY.xattr.") {
            attributes.push(ExtendedAttribute {
                name: name.to_vec(),
                value_at: base + bytes.len() as u64,
                length: value.len() as u64,
                hash: *blake3::hash(&value).as_bytes(),
            });
        }
        bytes.extend(value);
        bytes.push(b'\n');
    }
    let mut header = tar::Header::new_ustar();
    header.set_path("PaxHeaders/file")?;
    header.set_entry_type(tar::EntryType::XHeader);
    header.set_size(bytes.len() as u64);
    header.set_cksum();
    output.append(&header, bytes.as_slice())?;
    Ok(attributes)
}

struct Attribute {
    name: Vec<u8>,
    value: Vec<u8>,
}

fn attributes(input: &File) -> std::io::Result<Vec<Attribute>> {
    use rustix::fs::{fgetxattr, flistxattr};
    // A file system without extended attributes, or a sandbox that filters
    // the calls, reports EOPNOTSUPP: the file has none to capture.
    let size = match flistxattr(input, &mut [] as &mut [u8]) {
        Ok(size) => size,
        Err(rustix::io::Errno::OPNOTSUPP) => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut names = vec![0; size];
    let count = flistxattr(input, names.as_mut_slice())?;
    names.truncate(count);
    let mut attributes = Vec::new();
    for name in names
        .split(|byte| *byte == 0)
        .filter(|name| !name.is_empty())
    {
        let name_arg = std::ffi::OsStr::from_bytes(name);
        let mut value = vec![0; fgetxattr(input, name_arg, &mut [] as &mut [u8])?];
        let count = fgetxattr(input, name_arg, value.as_mut_slice())?;
        value.truncate(count);
        attributes.push(Attribute {
            name: name.to_vec(),
            value,
        });
    }
    attributes.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(attributes)
}

fn extents(input: &File, size: u64) -> std::io::Result<Option<Vec<FileExtent>>> {
    let mut at = 0;
    let mut ranges = Vec::new();
    while at < size {
        let (data, end) = match sparse::data_range(input, at, size) {
            Ok(range) => range,
            Err(error) if error.kind() == std::io::ErrorKind::Unsupported => return Ok(None),
            Err(error) => return Err(error),
        };
        if data == size {
            break;
        }
        ranges.push(FileExtent {
            offset: data,
            length: end - data,
        });
        at = end;
    }
    if ranges.iter().map(|range| range.length).sum::<u64>() == size {
        Ok(None)
    } else {
        Ok(Some(ranges))
    }
}

#[derive(Debug, thiserror::Error)]
enum MemberError {
    #[error(transparent)]
    Input(#[from] std::io::Error),
    #[error(transparent)]
    Archive(std::io::Error),
}

pub(super) fn change_time(metadata: &std::fs::Metadata) -> i128 {
    nanos(metadata.ctime(), metadata.ctime_nsec())
}
fn nanos(seconds: i64, nanos: i64) -> i128 {
    i128::from(seconds) * 1_000_000_000 + i128::from(nanos)
}
fn time(ns: i128) -> String {
    let sign = if ns < 0 { "-" } else { "" };
    let absolute = ns.unsigned_abs();
    format!(
        "{sign}{}.{:09}",
        absolute / 1_000_000_000,
        absolute % 1_000_000_000
    )
}

fn acl(bytes: &[u8]) -> std::io::Result<String> {
    if bytes.len() < 4 || bytes[..4] != 2u32.to_le_bytes() || !(bytes.len() - 4).is_multiple_of(8) {
        return Err(std::io::Error::other("invalid POSIX access ACL"));
    }
    let mut entries = Vec::new();
    for entry in bytes[4..].as_chunks::<8>().0 {
        let tag = u16::from_le_bytes(entry[..2].try_into().unwrap());
        let permissions = u16::from_le_bytes(entry[2..4].try_into().unwrap());
        let id = u32::from_le_bytes(entry[4..].try_into().unwrap());
        let name = match tag {
            1 => "user:".into(),
            2 => format!("user:{id}"),
            4 => "group:".into(),
            8 => format!("group:{id}"),
            16 => "mask:".into(),
            32 => "other:".into(),
            _ => return Err(std::io::Error::other("unknown POSIX access ACL tag")),
        };
        let perms: String = [(4, 'r'), (2, 'w'), (1, 'x')]
            .into_iter()
            .map(|(bit, character)| {
                if permissions & bit != 0 {
                    character
                } else {
                    '-'
                }
            })
            .collect();
        entries.push(format!("{name}:{perms}"));
    }
    Ok(entries.join(","))
}
