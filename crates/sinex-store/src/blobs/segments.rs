//! Segment offsets are local to a file. The owner and acknowledgement
//! watermark count committed bytes across files, so they never go backwards.
use super::*;

pub(super) fn name(base: u64) -> String {
    if base == 0 {
        SEGMENT.to_owned()
    } else {
        format!("segments/part-{base:020}.hb")
    }
}

pub(super) fn base(path: &str) -> Result<u64> {
    if path == SEGMENT {
        return Ok(0);
    }
    path.strip_prefix("segments/part-")
        .and_then(|s| s.strip_suffix(".hb"))
        .and_then(|s| s.parse().ok())
        .filter(|&n| name(n) == path)
        .ok_or_else(|| crate::Error::Invalid("invalid blob segment name".into()))
}

pub(super) fn position(base: u64, length: u64) -> Result<u64> {
    base.checked_add(length)
        .ok_or_else(|| crate::Error::Invalid("committed segment position overflows".into()))
}

/// The first file keeps its original name. Numbered successors sort
/// after it, including when a later segment is shorter than its predecessor.
pub(super) async fn active(conn: &mut sqlx::PgConnection) -> Result<Option<(u64, u64)>> {
    let row = sqlx::query!(
        r#"SELECT segment,committed_end,storage FROM core.blob_segments
           ORDER BY segment COLLATE "C" DESC LIMIT 1"#
    )
    .fetch_optional(conn)
    .await?;
    row.map(|r| {
        if r.storage != "present" {
            return Err(crate::Error::Invalid(
                "active segment has been retired".into(),
            ));
        }
        let start = base(&r.segment)?;
        let len = u64::try_from(r.committed_end).map_err(|error| {
            crate::Error::Invalid(format!("negative committed segment end: {error}"))
        })?;
        position(start, len)?;
        Ok((start, len))
    })
    .transpose()
}

impl State {
    pub(super) fn position(&self) -> Result<u64> {
        position(self.base, self.committed_end)
    }
}

impl Blobs {
    /// A sealed file must end where the next one begins. Check only
    /// boundaries at writer recovery, never the individual extent rows.
    pub(super) async fn check_sealed(&self, conn: &mut sqlx::PgConnection) -> Result<()> {
        let active = self.state()?.base;
        if active == 0 {
            return Ok(());
        }
        let mut next = 0;
        for row in sqlx::query!(
            r#"SELECT segment,committed_end,storage FROM core.blob_segments
               WHERE segment <> $1 ORDER BY segment COLLATE "C""#,
            name(active)
        )
        .fetch_all(conn)
        .await?
        {
            let path = self.root().join(&row.segment);
            if base(&row.segment)? != next
                || row.committed_end <= 0
                || (row.storage == "present"
                    && path.symlink_metadata()?.len() != row.committed_end as u64)
            {
                return Err(crate::Error::Invalid(
                    "sealed segment boundary mismatch".into(),
                ));
            }
            next = position(next, row.committed_end as u64)?;
        }
        if next != active {
            return Err(crate::Error::Invalid("gap before active segment".into()));
        }
        Ok(())
    }

    /// Never change files under an in-flight group. One large admission
    /// can exceed the target, as can work awaiting a commit or retry.
    pub(super) fn rotate_if_full(&self, state: &mut State) -> Result<()> {
        if !state.groups.is_empty() || state.committed_end < self.0.segment_bytes.get() {
            return Ok(());
        }
        let next = state.position()?;
        let path = name(next);
        if self.root().join(&path).try_exists()? && self.root().join(&path).metadata()?.len() != 0 {
            return Err(crate::Error::Invalid(
                "unexpected bytes in the next segment".into(),
            ));
        }
        let writer = SegmentWriter::open(self.root(), path, 0, &[], 0o600)?;
        state.writer = Some(writer);
        state.base = next;
        state.committed_end = 0;
        Ok(())
    }

    /// The first transaction in a new file can fail before publishing
    /// its boundary. Resolve this tail under the original owner record,
    /// even if the configured rotation target has since changed.
    pub(super) fn recover_successor(&self, state: &State) -> Result<()> {
        let next = state.position()?;
        let mut tail = None;
        for entry in std::fs::read_dir(self.root().join("segments"))? {
            let entry = entry?;
            let file = entry.file_name();
            let Some(file) = file
                .to_str()
                .filter(|n| n.starts_with("part-") && n.ends_with(".hb"))
            else {
                continue;
            };
            let path = format!("segments/{file}");
            let start = base(&path)?;
            if !entry.file_type()?.is_file() {
                return Err(crate::Error::Invalid(
                    "expected a regular segment file".into(),
                ));
            }
            if start <= state.base || entry.metadata()?.len() == 0 {
                continue;
            }
            if start != next {
                return Err(crate::Error::Invalid(
                    "a later segment is absent from the database".into(),
                ));
            }
            tail = Some(path);
        }
        // Check the whole directory before changing any candidate tail.
        if let Some(path) = tail {
            self.refuse_foreign_tail(state, &path, 0)?;
            drop(SegmentWriter::open(self.root(), path, 0, &[], 0o600)?);
        }
        Ok(())
    }
}
