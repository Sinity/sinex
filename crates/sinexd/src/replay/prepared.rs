//! Complete replacement batches, ready before the writer owns a transaction.
//! Parsing in the daemon uses a private unlinked file in the blob preparation directory;
//! one batch is encoded or decoded at a time. This is disposable preparation,
//! not replay progress. Only admission records a completed range.
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use sinex_model::{
    ArchiveRequest, Batch, BatchKind, MaterialId, RecordLocation, RecordOutcome, ReplayScope,
    RunId, SourceRef,
};
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufReader, BufWriter, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;

pub(crate) enum Batches {
    Ready(std::vec::IntoIter<Batch>),
    Prepared(Box<Prepared>),
}

impl Batches {
    pub(crate) fn ready(batches: Vec<Batch>) -> Self {
        Self::Ready(batches.into_iter())
    }

    pub(crate) fn range(&self) -> std::ops::Range<Option<RecordLocation>> {
        match self {
            Self::Ready(_) => None..None,
            Self::Prepared(p) => p.range.clone(),
        }
    }

    pub(super) fn counts(&self) -> (usize, usize) {
        match self {
            Self::Ready(_) => (0, 0),
            Self::Prepared(p) => (p.events, p.failures),
        }
    }

    pub(crate) fn bytes(&self) -> u64 {
        match self {
            Self::Ready(_) => 0,
            Self::Prepared(p) => p.bytes,
        }
    }

    pub(crate) fn next(&mut self) -> Option<Result<Batch>> {
        match self {
            Self::Ready(batches) => batches.next().map(Ok),
            Self::Prepared(prepared) => prepared.next(),
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct ReadBatch {
    pub(super) source: Option<SourceRef>,
    pub(super) host: Option<String>,
    pub(super) records: Vec<RecordOutcome>,
    pub(super) removals: Vec<RecordLocation>,
}

/// A cut after this chunk must also include every chunk through `through`.
/// Overlapping dependencies form one transaction, without buffering payloads.
struct Chunk {
    start: RecordLocation,
    last_offset: u64,
    bytes: u64,
    events: usize,
    file_offset: u64,
    through: usize,
    failures: Vec<RecordLocation>,
}

#[derive(Default)]
struct Cuts {
    chunks: Vec<Chunk>,
    by_material: HashMap<MaterialId, std::ops::Range<usize>>,
    offers: HashMap<[u8; 16], usize>,
}

fn identity(source: &str, kind: &str, key: &str) -> [u8; 16] {
    // A collision only joins two transactions. Admission still uses the
    // complete keys. No payload or plaintext key is saved in this index.
    let mut hash = blake3::Hasher::new();
    hash.update(source.as_bytes())
        .update(&[0])
        .update(kind.as_bytes())
        .update(&[0])
        .update(key.as_bytes());
    hash.finalize().as_bytes()[..16]
        .try_into()
        .expect("16-byte prefix")
}

impl Cuts {
    fn index(&self, location: RecordLocation) -> Option<usize> {
        let span = self.by_material.get(&location.material)?;
        let count = self.chunks[span.clone()]
            .partition_point(|c| c.start.record_offset <= location.record_offset);
        Some(span.start + count.checked_sub(1)?)
    }

    fn join(&mut self, a: usize, b: usize) {
        let first = &mut self.chunks[a.min(b)];
        first.through = first.through.max(a.max(b));
    }

    fn old_key(&mut self, location: RecordLocation, source: &str, kind: &str, key: &str) {
        if let Some(&new) = self.offers.get(&identity(source, kind, key))
            && let Some(old) = self.index(location)
        {
            self.join(old, new);
        }
    }
}

pub(crate) struct Builder {
    keys: sinex_store::privacy::StorageKeys,
    file: BufWriter<Arc<File>>,
    cuts: Cuts,
}

/// Sequences checked together append serially to one unlinked file.
/// Writer turns seek to their own first chunk before reading.
pub(super) fn scratch(blob_root: &Path) -> Result<Arc<File>> {
    let scratch = blob_root.join("incoming");
    std::fs::create_dir_all(&scratch)?;
    Ok(Arc::new(tempfile::tempfile_in(scratch)?))
}

impl Builder {
    pub(super) fn new(file: Arc<File>, keys: sinex_store::privacy::StorageKeys) -> Self {
        Self {
            keys,
            file: BufWriter::new(file),
            cuts: Cuts::default(),
        }
    }

    pub(super) fn push(
        &mut self,
        batch: ReadBatch,
        start: RecordLocation,
        bytes: u64,
    ) -> Result<()> {
        let index = self.cuts.chunks.len();
        self.cuts.chunks.push(Chunk {
            start,
            last_offset: start.record_offset,
            bytes,
            events: 0,
            file_offset: self.file.stream_position()?,
            through: index,
            failures: Vec::new(),
        });
        self.cuts
            .by_material
            .entry(start.material)
            .and_modify(|span| span.end = index + 1)
            .or_insert(index..index + 1);
        // The gap beside a record and a zero-width record can occupy the
        // next chunk's starting byte. Neither can be archived separately.
        if index > 0 {
            let previous = &self.cuts.chunks[index - 1];
            if previous.start.material == start.material
                && previous.last_offset >= start.record_offset
            {
                self.cuts.join(index - 1, index);
            }
        }
        for record in &batch.records {
            let location = match record {
                RecordOutcome::Events { location, .. } => *location,
                RecordOutcome::Failure { location, .. } => Some(*location),
            };
            if let Some(at) = location {
                if at.record_offset < start.record_offset
                    && let Some(previous) = self.cuts.index(at)
                {
                    self.cuts.join(previous, index);
                }
                let here = &mut self.cuts.chunks[index];
                here.last_offset = here.last_offset.max(at.record_offset);
            }
            let RecordOutcome::Events { events, .. } = record else {
                continue;
            };
            self.cuts.chunks[index].events += events.len();
            for event in events {
                for key in self.keys.candidates(event) {
                    let key = identity(&event.source, &event.event_type, &key);
                    if let Some(previous) = self.cuts.offers.insert(key, index) {
                        self.cuts.join(previous, index);
                    }
                }
            }
        }
        for &location in &batch.removals {
            if let Some(offered) = self.cuts.index(location) {
                self.cuts.join(offered, index);
            }
        }
        serde_json::to_writer(&mut self.file, &batch)?;
        self.file.write_all(b"\n")?;
        Ok(())
    }

    pub(super) fn finish(
        mut self,
        operation: sinex_model::OperationId,
        mut scope: ReplayScope,
        failed_records: Vec<RecordLocation>,
    ) -> Result<Plan> {
        scope
            .materials
            .retain(|material| self.cuts.by_material.contains_key(material));
        for failed in failed_records {
            let index = self
                .cuts
                .index(failed)
                .ok_or_else(|| Error::internal("replay failure has no prepared record"))?;
            self.cuts.chunks[index].failures.push(failed);
        }
        Ok(Plan {
            file: self.file.into_inner().map_err(|e| e.into_error())?,
            operation,
            scope,
            cuts: self.cuts,
            next: 0,
        })
    }
}

/// Each writer turn reads a contiguous range of the preparation. After
/// interruption the same build reconstructs parser carry from the originals.
pub(crate) struct Plan {
    file: Arc<File>,
    operation: sinex_model::OperationId,
    scope: ReplayScope,
    cuts: Cuts,
    next: usize,
}

impl Plan {
    pub(crate) async fn prepare(
        &mut self,
        conn: &mut sqlx::PgConnection,
        root: uuid::Uuid,
    ) -> Result<()> {
        if self.cuts.chunks.len() > 1 && !self.cuts.offers.is_empty() {
            let materials: Vec<_> = self.scope.materials.iter().map(|m| m.0).collect();
            sinex_store::replay::visit_keys(conn, &materials, |at, source, kind, key| {
                self.cuts.old_key(at, source, kind, key);
            })
            .await?;
        }
        self.cuts.offers = HashMap::new();
        self.resume(conn, root).await?;
        Ok(())
    }

    pub(super) async fn resume(
        &mut self,
        conn: &mut sqlx::PgConnection,
        root: uuid::Uuid,
    ) -> Result<bool> {
        let Some(at) = sinex_store::replay::next_record(conn, self.operation, root).await? else {
            return Ok(false);
        };
        self.next = self
            .cuts
            .chunks
            .iter()
            .position(|c| c.start == at)
            .ok_or_else(|| Error::conflict("stored replay boundary changed"))?;
        if self.cuts.chunks[..self.next]
            .iter()
            .any(|c| c.through >= self.next)
        {
            return Err(Error::conflict(
                "a replay key now crosses the committed boundary",
            ));
        }
        Ok(true)
    }

    pub(crate) fn next(&mut self, size: usize) -> Result<Option<Batches>> {
        let chunks = &self.cuts.chunks;
        let begin = self.next;
        if begin >= chunks.len() && begin != 0 {
            return Ok(None);
        }
        let mut end = begin.saturating_add(size).min(chunks.len());
        let mut i = begin;
        while i < end {
            end = end.max(chunks[i].through + 1);
            i += 1;
        }
        self.next = end.max(1);
        let selected = &chunks[begin..end];
        let start = (begin > 0).then(|| chunks[begin].start);
        let next = chunks.get(end).map(|c| c.start);
        // Material spans and the archive selection are in parser order.
        // Locate this range without cloning or walking the whole selection.
        let materials = &self.scope.materials;
        let first = materials.partition_point(|m| self.cuts.by_material[m].end <= begin);
        let past = materials.partition_point(|m| self.cuts.by_material[m].start < end);
        let scope = ReplayScope {
            materials: materials[first..past].to_vec(),
            event_types: self.scope.event_types.clone(),
            from: self.scope.from,
            until: self.scope.until,
        };
        let lower = start.filter(|s| Some(&s.material) == scope.materials.first());
        let upper = next.filter(|s| Some(&s.material) == scope.materials.last());
        let offset = |at: RecordLocation| {
            i64::try_from(at.record_offset).map_err(|error| {
                Error::internal(format!("replay offset exceeds database range: {error}"))
            })
        };
        let operation = self.operation;
        let first = Batch {
            run: RunId(operation.0),
            kind: BatchKind::Replay {
                operation,
                source: None,
                host: None,
            },
            records: Vec::new(),
            archive: vec![ArchiveRequest::Replay {
                scope,
                operation,
                offsets: lower.map(offset).transpose()?..upper.map(offset).transpose()?,
                failed_records: selected
                    .iter()
                    .flat_map(|c| c.failures.iter().copied())
                    .collect(),
            }],
        };
        let mut file = self.file.try_clone()?;
        file.seek(SeekFrom::Start(
            selected.first().map_or(0, |c| c.file_offset),
        ))?;
        let mut records = serde_json::Deserializer::from_reader(BufReader::new(file));
        // These readings have already been built by the parser. Wrapping them
        // in preparation must not impose a smaller payload nesting allowance.
        records.disable_recursion_limit();
        Ok(Some(Batches::Prepared(Box::new(Prepared {
            run: first.run,
            operation,
            first: Some(first),
            range: start..next,
            bytes: selected.iter().map(|c| c.bytes).sum(),
            events: selected.iter().map(|c| c.events).sum(),
            failures: selected.iter().map(|c| c.failures.len()).sum(),
            remaining: selected.len(),
            records: records.into_iter(),
        }))))
    }
}

#[cfg(test)]
mod tests;

pub(crate) struct Prepared {
    run: RunId,
    operation: sinex_model::OperationId,
    first: Option<Batch>,
    remaining: usize,
    events: usize,
    failures: usize,
    range: std::ops::Range<Option<RecordLocation>>,
    bytes: u64,
    records:
        serde_json::StreamDeserializer<'static, serde_json::de::IoRead<BufReader<File>>, ReadBatch>,
}

impl Prepared {
    fn next(&mut self) -> Option<Result<Batch>> {
        if let Some(first) = self.first.take() {
            return Some(Ok(first));
        }
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        Some(match self.records.next() {
            Some(Ok(read)) => Ok(Batch {
                run: self.run,
                kind: BatchKind::Replay {
                    operation: self.operation,
                    source: read.source,
                    host: read.host,
                },
                records: read.records,
                archive: if read.removals.is_empty() {
                    Vec::new()
                } else {
                    vec![ArchiveRequest::RemovedAtSource {
                        locations: read.removals,
                    }]
                },
            }),
            Some(Err(error)) => Err(error.into()),
            None => Err(Error::internal(
                "prepared replay ended before its last batch",
            )),
        })
    }
}
