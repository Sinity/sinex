//! Directory tar coordinates index stored member data, excluding tar headers.
use crate::RecordError;
use crate::RecordResult;
use sinex_model::Manifest;

pub(crate) const MEDIA_TYPE: &str = "application/x-tar";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DirectoryFormat {
    Tar,
    FramedBundle,
}

pub(super) fn stored_format(manifest: &Manifest) -> Option<DirectoryFormat> {
    if !manifest.details.contains_key("scan_complete") {
        return None;
    }
    match manifest.media_type.as_deref() {
        Some(MEDIA_TYPE) => Some(DirectoryFormat::Tar),
        Some("application/x-sinex-file-bundle") => Some(DirectoryFormat::FramedBundle),
        _ => None,
    }
}

pub(crate) fn is_directory(manifest: &Manifest) -> bool {
    stored_format(manifest).is_some()
}

/// Check that a tar's records are distinct, ordered and each exactly one
/// member's range.
pub(crate) fn validate(manifest: &Manifest, records: &[(usize, usize)]) -> Result<(), RecordError> {
    if !is_directory(manifest) {
        return Ok(());
    }
    if records.windows(2).any(|pair| pair[0].0 >= pair[1].0) {
        return Err(RecordError::new(
            "directory record offsets are not distinct and increasing",
        ));
    }
    if records.windows(2).any(|pair| pair[0].1 > pair[1].0) {
        return Err(RecordError::new("directory record ranges overlap"));
    }
    let mut paths = std::collections::HashSet::new();
    for &(start, end) in records {
        if start > end {
            return Err(RecordError::new("invalid directory record range"));
        }
        let member = manifest
            .member_at(start)
            .record("directory record has no unambiguous member")?;
        let path = super::paths::member_path(member).record("invalid record")?;
        if !paths.insert(path) {
            return Err(RecordError::new("directory capture repeats a member path"));
        }
        if member.stream_offset != start as u64 || member.length != (end - start) as u64 {
            return Err(RecordError::new(
                "directory record range differs from its member",
            ));
        }
    }
    Ok(())
}

/// A PAX member is addressed by packed offsets, but its parser and
/// revision hash see logical bytes, including zeroes in every hole.
pub struct Sparse<'a> {
    ranges: &'a [sinex_model::manifest::FileExtent],
    pub(crate) size: u64,
}

impl<'a> Sparse<'a> {
    /// Validate sparse extents against both logical size and packed length.
    pub fn at(
        manifest: &'a Manifest,
        start: usize,
        packed: u64,
    ) -> Result<Option<Self>, RecordError> {
        if !is_directory(manifest) {
            return Ok(None);
        }
        let Some(node) = manifest
            .member_at(start)
            .and_then(|member| member.node.as_ref())
        else {
            return Ok(None);
        };
        let Some(ranges) = &node.sparse else {
            return Ok(None);
        };
        let mut previous = 0;
        let mut remaining = packed;
        for range in ranges {
            previous = range
                .offset
                .checked_add(range.length)
                .filter(|end| *end <= node.size && range.offset >= previous)
                .record("invalid sparse file range")?;
            remaining = remaining
                .checked_sub(range.length)
                .record("sparse file data is incomplete")?;
        }
        if remaining != 0 {
            return Err(RecordError::new("sparse file has unindexed data"));
        }
        Ok(Some(Self {
            ranges,
            size: node.size,
        }))
    }

    /// The length after reconstructing the holes.
    pub fn logical_size(&self) -> u64 {
        self.size
    }

    pub fn reader<R: std::io::Read + 'a>(self, packed: R) -> impl std::io::Read + 'a {
        SparseReader {
            file: self,
            packed,
            position: 0,
        }
    }
}

struct SparseReader<'a, R> {
    file: Sparse<'a>,
    packed: R,
    position: u64,
}

impl<R: std::io::Read> std::io::Read for SparseReader<'_, R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if out.is_empty() || self.position == self.file.size {
            return Ok(0);
        }
        while let Some(range) = self.file.ranges.first() {
            if self.position < range.offset {
                break;
            }
            let end = range.offset + range.length;
            if self.position < end {
                let count = (end - self.position).min(out.len() as u64) as usize;
                self.packed.read_exact(&mut out[..count])?;
                self.position += count as u64;
                return Ok(count);
            }
            self.file.ranges = &self.file.ranges[1..];
        }
        let next = self
            .file
            .ranges
            .first()
            .map_or(self.file.size, |range| range.offset);
        let count = (next - self.position).min(out.len() as u64) as usize;
        out[..count].fill(0);
        self.position += count as u64;
        Ok(count)
    }
}

/// Borrowed record shapes need a contiguous slice for the lifetime of a parse.
pub(crate) fn decode<'a>(
    manifest: &Manifest,
    start: usize,
    raw: std::borrow::Cow<'a, [u8]>,
) -> Result<std::borrow::Cow<'a, [u8]>, RecordError> {
    use std::io::Read;
    let Some(sparse) = Sparse::at(manifest, start, raw.len() as u64)? else {
        return Ok(raw);
    };
    let size = usize::try_from(sparse.size).record("sparse file exceeds addressable size")?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(size)
        .record("cannot allocate sparse record")?;
    sparse
        .reader(raw.as_ref())
        .read_to_end(&mut bytes)
        .record("read sparse record")?;
    Ok(std::borrow::Cow::Owned(bytes))
}
