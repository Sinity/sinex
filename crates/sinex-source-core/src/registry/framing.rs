//! Slice and reader framing share the source's declaration.
use crate::drivers::export_archive::Framing;
use std::io::Read;

type SliceFramer = fn(&[u8]) -> (Vec<(usize, usize)>, usize);

#[derive(Clone, Copy, Debug)]
pub struct Framer {
    reader: ReaderFraming,
    last_record_grows: bool,
    rewrites_expire: bool,
    pub(crate) within_records: bool,
}

#[derive(Clone, Copy, Debug)]
enum ReaderFraming {
    Incremental(SliceFramer),
    Media,
    Export(Framing),
    Detected(fn(&[u8]) -> Framing),
}

impl Framer {
    pub const LINES: Self = Self::incremental(crate::drivers::append_file::lines);

    /// Like a whole export, but even an empty recording is a record.
    pub const MEDIA: Self = Self::new(ReaderFraming::Media);

    const fn new(reader: ReaderFraming) -> Self {
        Self {
            reader,
            last_record_grows: false,
            rewrites_expire: false,
            within_records: false,
        }
    }

    /// Append framing whose completed records do not change when later bytes arrive.
    /// Keep its last record undecided until another record or true EOF is seen.
    pub const fn incremental(slice: SliceFramer) -> Self {
        Self::new(ReaderFraming::Incremental(slice))
    }

    /// Append framing whose last record can still grow after it is read: a
    /// log entry that takes continuation lines until the next entry begins.
    /// The append reader reads that record as it stands and looks at it
    /// again when the file grows.
    pub const fn incremental_with_growing_tail(slice: SliceFramer) -> Self {
        Self {
            last_record_grows: true,
            ..Self::incremental(slice)
        }
    }

    /// A listed range selects source bytes and may contain several complete
    /// records. Frame the original stream so delimiters outside a trimmed
    /// range remain visible, without assigning them to the record.
    pub const fn within_records(mut self) -> Self {
        self.within_records = true;
        self
    }

    pub const fn last_record_grows(self) -> bool {
        self.last_record_grows
    }

    /// For a file whose writer trims it (a shell expiring old history): a
    /// record a rewrite no longer holds was expired by the writer, not
    /// deleted, so its reading stays as it is.
    pub const fn dropped_records_expire(mut self) -> Self {
        self.rewrites_expire = true;
        self
    }

    pub const fn rewrites_expire(self) -> bool {
        self.rewrites_expire
    }

    pub const fn export(framing: Framing) -> Self {
        Self::new(ReaderFraming::Export(framing))
    }

    /// Keep the declaration's growing-tail and rewrite rules during acquisition.
    pub fn append_driver(
        self,
        path: std::path::PathBuf,
        host: String,
    ) -> crate::drivers::append_file::AppendFile {
        crate::drivers::append_file::AppendFile {
            path,
            host,
            framer: self,
        }
    }

    pub fn append_reader(self, binding: &crate::binding::Binding) -> crate::binding::Reading {
        crate::binding::appended(
            self.append_driver(binding.input.clone(), binding.settings.host.clone()),
        )
    }

    /// A fixed-format archive uses the same framing at acquisition and replay.
    /// Detected formats choose the reader from the input instead.
    #[cfg(feature = "archives")]
    pub fn archive_reader(
        self,
        binding: &crate::binding::Binding,
        select: fn(&str) -> bool,
    ) -> Result<crate::binding::Reading, String> {
        self.archive_driver(binding, select)
            .map(crate::binding::shared)
    }

    #[cfg(feature = "archives")]
    pub fn archive_driver(
        self,
        binding: &crate::binding::Binding,
        select: fn(&str) -> bool,
    ) -> Result<crate::drivers::export_archive::ExportArchive, String> {
        self.archive_at(binding, binding.input.clone(), select)
    }

    /// The file being opened may be a converted folder. Keep the original
    /// binding as the authority for its source and host in either case.
    #[cfg(feature = "archives")]
    pub fn archive_at(
        self,
        binding: &crate::binding::Binding,
        path: std::path::PathBuf,
        select: fn(&str) -> bool,
    ) -> Result<crate::drivers::export_archive::ExportArchive, String> {
        use crate::drivers::export_archive::{ExportArchive, PART_BYTES};
        let ReaderFraming::Export(framing) = self.reader else {
            return Err(format!("{} needs fixed export framing", binding.source));
        };
        Ok(ExportArchive {
            path,
            host: binding.settings.host.clone(),
            select,
            framing,
            part_bytes: PART_BYTES,
        })
    }

    /// Choose the export framing from the first bytes of the stream.
    pub const fn detected(detect: fn(&[u8]) -> Framing) -> Self {
        Self::new(ReaderFraming::Detected(detect))
    }

    pub fn frame(self, bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
        match self.reader {
            ReaderFraming::Incremental(slice) => slice(bytes),
            ReaderFraming::Media => crate::drivers::media::whole(bytes),
            ReaderFraming::Export(framing) => framing.frame(bytes, true),
            ReaderFraming::Detected(detect) => detect(bytes).frame(bytes, true),
        }
    }

    /// Source byte ranges. Bodies hold only the undecided record and read
    /// buffer; the returned range metadata grows with record count. A whole
    /// record can be large.
    pub fn ranges(self, reader: &mut dyn Read) -> std::io::Result<Vec<(usize, usize)>> {
        use crate::drivers::export_archive::records::ranges;
        match self.reader {
            ReaderFraming::Export(framing) => ranges(reader, framing),
            ReaderFraming::Media => {
                let records = ranges(reader, Framing::Whole)?;
                Ok(if records.is_empty() {
                    self.frame(&[]).0
                } else {
                    records
                })
            }
            ReaderFraming::Detected(detect) => {
                let mut prefix = Vec::new();
                let mut block = [0; 65536];
                loop {
                    let n = reader.read(&mut block)?;
                    prefix.extend_from_slice(&block[..n]);
                    if n == 0 || !prefix.trim_ascii_start().is_empty() {
                        break;
                    }
                }
                let framing = detect(&prefix);
                ranges(&mut std::io::Cursor::new(prefix).chain(reader), framing)
            }
            ReaderFraming::Incremental(_) => {
                let mut ranges = Vec::new();
                self.visit_incremental(reader, |range| {
                    ranges.push(range);
                    Ok::<_, std::io::Error>(())
                })?;
                Ok(ranges)
            }
        }
    }

    /// The newest completed ranges, bounded by record count and record bytes.
    /// One record larger than the byte window is kept whole. The boolean says
    /// whether every completed record fit, so a restart knows when to stop.
    pub fn tail_ranges(
        self,
        reader: &mut dyn Read,
        bounds: crate::drivers::append_file::TailBounds,
    ) -> std::io::Result<(Vec<(usize, usize)>, bool)> {
        self.tail_with(reader, bounds, |range| Ok(Some(range)))
    }

    /// Visit every framed range, retaining only the bounded tail of selected records.
    pub(crate) fn tail_with<T, E: From<std::io::Error>>(
        self,
        reader: &mut dyn Read,
        bounds: crate::drivers::append_file::TailBounds,
        mut select: impl FnMut((usize, usize)) -> Result<Option<T>, E>,
    ) -> Result<(Vec<T>, bool), E> {
        let mut complete = true;
        let mut tail = std::collections::VecDeque::new();
        let mut bytes = 0usize;
        let mut remember = |(start, end)| -> Result<(), E> {
            if let Some(record) = select((start, end))? {
                let length = end - start;
                tail.push_back((record, length));
                bytes += length;
                while tail.len() > bounds.records || (bytes > bounds.bytes && tail.len() > 1) {
                    let (_, length) = tail.pop_front().expect("nonempty tail");
                    bytes -= length;
                    complete = false;
                }
            }
            Ok(())
        };
        if matches!(self.reader, ReaderFraming::Incremental(_)) {
            self.visit_incremental(reader, &mut remember)?;
        } else {
            for range in self.ranges(reader)? {
                remember(range)?;
            }
        }
        Ok((
            tail.into_iter().map(|(record, _)| record).collect(),
            complete,
        ))
    }

    fn visit_incremental<E: From<std::io::Error>>(
        self,
        reader: &mut dyn Read,
        mut visit: impl FnMut((usize, usize)) -> Result<(), E>,
    ) -> Result<(), E> {
        const CHUNK: usize = 64 << 10;
        let mut pending = Vec::new();
        let mut base = 0usize;
        let mut block = [0; CHUNK];
        loop {
            let n = reader.read(&mut block)?;
            let eof = n == 0;
            pending.extend_from_slice(&block[..n]);
            let (records, _) = self.frame(&pending);
            let count = if eof {
                records.len()
            } else {
                records.len().saturating_sub(1)
            };
            for &(start, end) in &records[..count] {
                if start > end || end > pending.len() || base.checked_add(end).is_none() {
                    return Err(std::io::Error::other("invalid source record range").into());
                }
                visit((base + start, base + end))?;
            }
            if eof {
                return Ok(());
            }
            if count > 0 {
                let consumed = records[count].0;
                let Some(next) = base
                    .checked_add(consumed)
                    .filter(|_| consumed <= pending.len())
                else {
                    return Err(std::io::Error::other("invalid source record boundary").into());
                };
                pending.drain(..consumed);
                base = next;
            }
        }
    }
}
