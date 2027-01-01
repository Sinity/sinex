//! Additional document roots store file bytes independently of text extraction.
//!
//! A declared Downloads root sets `locate_media` and uses a separate
//! `#located` binding, so its first scan establishes file facts independently
//! of an older `#directory` binding. Video and audio are identified from
//! their first 4,096 bytes and hashed as a stream; their listing members keep
//! metadata and media type with zero data bytes. Unchanged files reuse
//! admitted facts after restart.
use serde::{Deserialize, Serialize};
use sinex_model::event_types::documents::DocumentCaptured;
use sinex_model::json::JsonExt;
use sinex_model::{Class, Timestamp};
use sinex_source_core::binding::{Binding, InputFormat};
use sinex_source_core::discovery::{
    Availability, Cause, DiscoveredInput, DiscoveryContext, DiscoverySpec, Location,
};
use sinex_source_core::drivers::dir_snapshot::DirSnapshot;
use sinex_source_core::drivers::export_archive::Framing;
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{
    Framer, RecordContext, RecordError, RecordResult, RecordShape, Stateless, StatelessParser,
    binding,
};
use std::path::{Path, PathBuf};

pub const SPEC: SourceSpec = SourceSpec {
    name: "knowledge.documents",
    intake: Intake::Input(Shape::DirSnapshot),
    expect: Expectation::cadence_hours(1),
    purpose: "configured document bytes for recall and text extraction",
    parser: "documents",
    parser_version: 2,
    event_types: &["document.captured"],
    framer: Framer::export(Framing::Whole),
    ..SourceSpec::of_class(Class::Guarded)
};
/// Subtrees assigned to another binding are excluded before this reader walks.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Options {
    pub excluded_roots: Vec<PathBuf>,
    /// Video and audio keep their hash and file facts instead of copied bytes.
    pub locate_media: bool,
}

impl Options {
    fn from_settings(settings: &sinex_source_core::Settings) -> Result<Self, String> {
        if settings.options.is_null() {
            Ok(Self::default())
        } else {
            serde_json::from_value(settings.options.clone()).map_err(|error| error.to_string())
        }
    }
}

/// Document capture needs the logical digest and media type, never a
/// contiguous copy of the complete file.
pub struct DocumentRecord {
    size: u64,
    hash: blake3::Hash,
    media_type: &'static str,
}

impl<'a> RecordShape<'a> for DocumentRecord {
    const STREAMING: bool = true;

    fn decode(mut raw: &'a [u8]) -> Result<Self, RecordError> {
        Self::decode_reader(&mut raw)
    }

    fn decode_reader(reader: &mut dyn std::io::Read) -> Result<Self, RecordError> {
        let mut hash = blake3::Hasher::new();
        let mut size = 0;
        let mut head = Vec::with_capacity(8);
        let mut text = true;
        let mut pending = 0;
        let mut buffer = vec![0; 64 << 10];
        loop {
            let count = reader
                .read(&mut buffer[pending..])
                .record("read document")?;
            if count == 0 {
                break;
            }
            let end = pending + count;
            let fresh = &buffer[pending..end];
            hash.update(fresh);
            size += count as u64;
            head.extend_from_slice(&fresh[..count.min(8 - head.len())]);
            if text {
                text = !fresh.contains(&0);
                pending = 0;
                if text && let Err(error) = std::str::from_utf8(&buffer[..end]) {
                    if error.error_len().is_some() {
                        text = false;
                    } else {
                        // Carry an incomplete UTF-8 code point into the next read.
                        pending = end - error.valid_up_to();
                        buffer.copy_within(error.valid_up_to()..end, 0);
                    }
                }
            }
        }
        Ok(Self {
            size,
            hash: hash.finalize(),
            media_type: media_type(&head, text && pending == 0),
        })
    }
}

pub struct DocumentParser;
impl StatelessParser for DocumentParser {
    type Record<'a> = DocumentRecord;
    type Payload = DocumentCaptured;
    const READS_BLANK_RECORDS: bool = true;

    fn contextualize_hash(&self, hash: blake3::Hash, context: &RecordContext<'_>) -> blake3::Hash {
        if let Some(member) = context.member
            && member.details.bool("located") == Some(true)
            && let Some(node) = &member.node
        {
            return context.hash_with_path(blake3::hash(&node.content_hash));
        }
        context.hash_with_path(hash)
    }

    fn parse(
        &self,
        record: &DocumentRecord,
        context: &RecordContext<'_>,
    ) -> Result<Vec<DocumentCaptured>, RecordError> {
        let member = context
            .member
            .record("document needs its directory member")?;
        let time = |key: &str| -> Result<Option<Timestamp>, RecordError> {
            member
                .details
                .get(key)
                .map(|v| {
                    v.as_str()
                        .and_then(|s| s.parse::<i128>().ok())
                        .and_then(|ns| Timestamp::from_unix_ns(ns).ok())
                        .record_with(|| format!("invalid document {key}"))
                })
                .transpose()
        };
        let removed_at = time("removed_at_ns")?;
        let located = member.details.bool("located").unwrap_or(false);
        let located_node = if located {
            if removed_at.is_some() || record.size != 0 || member.length != 0 {
                return Err(RecordError::new(
                    "located file needs an empty listing member",
                ));
            }
            Some(
                member
                    .node
                    .as_ref()
                    .record("located file needs recorded file facts")?,
            )
        } else {
            None
        };
        let digest = if let Some(node) = located_node {
            Some(blake3::Hash::from(node.content_hash))
        } else {
            removed_at.is_none().then_some(record.hash)
        };
        let content = digest
            .as_ref()
            .map(|hash| format!("blake3:{}", hash.to_hex()));
        if let Some(expected) = member.details.str("hash")
            && let Some(digest) = digest
            && expected != digest.to_hex().as_str()
        {
            return Err(RecordError::new(
                "document content differs from member digest",
            ));
        }
        Ok(vec![DocumentCaptured {
            host: context
                .manifest
                .detail("host")
                .as_str()
                .record("document needs its recorded host")?
                .into(),
            root: context
                .manifest
                .path
                .clone()
                .record("document needs its recorded root")?,
            path: member.path.clone(),
            size: located_node
                .map(|node| node.size)
                .or_else(|| removed_at.is_none().then_some(record.size)),
            modified_at: time("mtime_ns")?,
            media_type: if located {
                Some(
                    member
                        .details
                        .str("media_type")
                        .record("located file needs its media type")?
                        .into(),
                )
            } else {
                removed_at.is_none().then(|| record.media_type.into())
            },
            native_path_bytes: member.details.str("native_path_bytes").map(str::to_owned),
            content,
            removed_at,
            located,
        }])
    }
}
fn media_type(bytes: &[u8], text: bool) -> &'static str {
    if bytes.starts_with(b"%PDF-") {
        "application/pdf"
    } else if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        "image/png"
    } else if bytes.starts_with(b"\xff\xd8\xff") {
        "image/jpeg"
    } else if bytes.starts_with(b"PK\x03\x04") {
        "application/zip"
    } else if text {
        "text/plain"
    } else {
        "application/octet-stream"
    }
}
pub fn driver(root: PathBuf, host: String) -> DirSnapshot {
    DirSnapshot {
        root,
        host,
        select: |_| true,
        part_bytes: 64 << 20,
        locate: None,
        removed_at_source: false,
    }
}

fn locate_audio_video(head: &[u8]) -> Option<&'static str> {
    let kind = crate::media_type::sniff(head);
    (kind.starts_with("audio/") || kind.starts_with("video/")).then_some(kind)
}

// A declared subtree can be absent while the parent is discovered, then
// appear before its walk. Resolve existing ancestors so a symlink spelling
// of the parent cannot let that subtree fall under the parent's policy.
fn declared_root(path: &Path) -> PathBuf {
    for ancestor in path.ancestors() {
        if let Ok(mut root) = std::fs::canonicalize(ancestor) {
            if ancestor != path {
                root.push(path.strip_prefix(ancestor).expect("ancestor"));
            }
            return root;
        }
    }
    path.to_owned()
}

fn discover(format: &InputFormat, context: &DiscoveryContext) -> Vec<DiscoveredInput> {
    let mut found = crate::discovery::discover_format(format, context);
    // Roots that notes or the library read stay theirs even when that reader is excluded.
    let mut readers = context.clone();
    readers.exclude.remove(super::notes::SPEC.name);
    readers.exclude.remove(super::library::SCAN.name);
    let mut claimed = Vec::new();
    for format in [super::notes::FORMAT, super::library::FORMAT] {
        for input in (format.discover)(&format, &readers) {
            if let Some(path) = input.input {
                claimed.push(declared_root(&path));
            }
        }
    }
    // Every more specific declaration owns its own walk, even when it
    // currently has no reader. Equal roots are aliases, not descendants.
    let roots: std::collections::BTreeMap<_, _> = found
        .iter()
        .filter_map(|input| {
            let path = input.input.as_ref()?;
            let root = input
                .bindings
                .first()
                .map(|b| b.key_input.clone())
                .unwrap_or_else(|| declared_root(path));
            Some((path.clone(), root))
        })
        .collect();
    let downloads: Vec<_> = context
        .input_roots
        .get("downloads")
        .into_iter()
        .flatten()
        .filter_map(|path| roots.get(path))
        .collect();
    for input in &mut found {
        if let Some(path) = &input.input {
            let resolved = &roots[path];
            if claimed.iter().any(|other| resolved.starts_with(other)) {
                input.bindings.clear();
                input.availability = Availability::Excluded;
                input.reason = Some("root is read by notes or the library".into());
                continue;
            }
            // Members retain native bytes, but discovery persists a text
            // key. A lossy root could reuse another binding's cursor.
            if path.to_str().is_none() || resolved.to_str().is_none() {
                input.bindings.clear();
                input.availability = Availability::Unavailable(Cause::Failed);
                input.reason = Some("document root cannot be represented exactly".into());
                continue;
            }
            if std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink()) {
                input.reason = Some(format!(
                    "symbolic-link root resolves to {}",
                    resolved.display()
                ));
            }
            let excluded = claimed
                .iter()
                .chain(roots.values())
                .filter(|p| *p != resolved && p.starts_with(resolved));
            input.bindings.retain_mut(|binding| {
                let mut options = match Options::from_settings(&binding.settings) {
                    Ok(options) => options,
                    Err(reason) => {
                        input.availability = Availability::Unavailable(Cause::Failed);
                        input.reason = Some(reason);
                        return false;
                    }
                };
                options.excluded_roots.extend(excluded.clone().cloned());
                options.excluded_roots.sort();
                options.excluded_roots.dedup();
                options.locate_media = downloads.contains(&resolved);
                let suffix = if options.locate_media {
                    "located"
                } else {
                    "directory"
                };
                let Ok(settings) = serde_json::to_value(options) else {
                    input.availability = Availability::Unavailable(Cause::Failed);
                    input.reason = Some("document exclusion cannot be represented exactly".into());
                    return false;
                };
                binding.settings.options = settings;
                *binding = binding.clone().named(suffix);
                true
            });
        }
    }
    found
}

pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec::system(&[
        Location::new("declared", "documents"),
        Location::new("declared", "downloads"),
    ]),
    discover,
    plan: Some(|input, settings, _| {
        let options = Options::from_settings(settings)?;
        if input.as_os_str().is_empty() {
            return Err("document acquisition needs a root".into());
        }
        let input = std::path::absolute(input).map_err(|e| e.to_string())?;
        let is_file = match settings.inputs.metadata(&input) {
            Ok(metadata) => metadata.is_file(),
            // A configured directory may be created after discovery.
            Err(error)
                if error.kind() == std::io::ErrorKind::NotFound
                    && matches!(
                        settings.inputs,
                        sinex_source_core::input::InputAccess::Local
                    ) =>
            {
                false
            }
            Err(error) => return Err(format!("{}: {error}", input.display())),
        };
        if is_file {
            return Err("document acquisition needs a directory root".into());
        }
        Ok(vec![Binding::of(&SPEC, &input, settings.clone()).named(
            if options.locate_media {
                "located"
            } else {
                "directory"
            },
        )])
    }),
    reader: Some(|_, binding| {
        let options = Options::from_settings(&binding.settings)?;
        let mut driver = driver(binding.input.clone(), binding.settings.host.clone());
        driver.locate = options.locate_media.then_some(locate_audio_video);
        Ok(binding::walked_excluding(driver, options.excluded_roots))
    }),
    ..crate::sources::declare(
        "documents",
        || vec![&SPEC],
        |_b| Ok(SPEC.boxed(Stateless(DocumentParser))),
    )
};
#[cfg(test)]
mod tests;
