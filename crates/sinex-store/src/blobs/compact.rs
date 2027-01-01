//! Offline relocation under the database writer claim. Keep the old
//! segment's logical length in the boundary chain even after unlink.
use super::*;
use sqlx::{Connection, PgConnection};
use std::fs::File;
use std::os::unix::fs::MetadataExt;

/// The caller holds the database writer claim and there are no live readers.
/// Open a private writer so an interrupted copy cannot be reused by an
/// admission. Its uncommitted tail follows the ordinary recovery protocol.
pub async fn compact_segment(conn: &mut PgConnection, root: &Path, segment: &str) -> Result<u64> {
    let source_base = segments::base(segment)?;
    let store = Blobs::open(root)?;
    store.load(conn).await?;
    {
        let state = store.state()?;
        let owner = store
            .read_owner()?
            .ok_or_else(|| crate::Error::Invalid("missing segment owner".into()))?;
        if state.database.as_ref() != Some(&owner.database)
            || owner.committed != state.position()?
            || !owner.cited
            || source_base >= state.base
        {
            return Err(crate::Error::Invalid(
                "expected a sealed segment of the recovered store".into(),
            ));
        }
    }
    store.recover(conn).await?;
    let mut tx = conn.begin().await?;
    let end = sqlx::query_scalar!("SELECT committed_end FROM core.blob_segments WHERE segment=$1 AND storage='present' FOR UPDATE",segment)
        .fetch_optional(&mut *tx).await?.ok_or_else(|| crate::Error::Invalid("no such sealed segment".into()))?;
    let rows = sqlx::query!(
        "SELECT hash,descriptor,deleting FROM core.blob_extents WHERE segment=$1 FOR UPDATE",
        segment
    )
    .fetch_all(&mut *tx)
    .await?;
    let mut entries = Vec::with_capacity(rows.len());
    for row in rows {
        if row.deleting {
            return Err(crate::Error::Invalid(
                "finish pending extent deletions before relocation".into(),
            ));
        }
        entries.push(decode_extent(
            parse(&row.hash)?,
            &row.descriptor,
            segment,
            Some(end),
        )?);
    }
    entries.sort_unstable_by_key(|e| e.offset);
    if entries.windows(2).any(|p| p[0].end() > p[1].offset) {
        return Err(crate::Error::Invalid("overlapping source extents".into()));
    }
    let live: u64 = entries.iter().map(|e| e.len).sum();
    if live >= end as u64 {
        return Err(crate::Error::Invalid(
            "no dead space in selected segment".into(),
        ));
    }
    let path = root.join(segment);
    let meta = path.symlink_metadata()?;
    if !meta.is_file() || meta.len() != end as u64 {
        return Err(crate::Error::Invalid(
            "sealed segment is not the committed file".into(),
        ));
    }
    let source = File::open(path)?;
    let opened = source.metadata()?;
    if (opened.dev(), opened.ino()) != (meta.dev(), meta.ino()) {
        return Err(crate::Error::Invalid(
            "sealed segment changed during open".into(),
        ));
    }
    let group = {
        let mut state = store.state()?;
        state
            .writer
            .as_mut()
            .expect("recovered writer")
            .relocate(&source, &entries)?
            .wait()?
    };
    drop(source);
    let active = segments::name(store.state()?.base);
    let hashes: Vec<_> = group.extents.iter().map(|e| e.hash.to_string()).collect();
    let descriptors: Vec<_> = group.extents.iter().map(Extent::encode).collect();
    let changed = sqlx::query!(
        "UPDATE core.blob_extents e SET segment=$1, descriptor=m.descriptor
         FROM unnest($2::text[], $3::bytea[]) m(hash,descriptor)
         WHERE e.hash=m.hash AND e.segment=$4 AND NOT e.deleting",
        active,
        &hashes,
        &descriptors,
        segment
    )
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if changed != entries.len() as u64 {
        return Err(crate::Error::Invalid("relocation lost an extent".into()));
    }
    let new_end = i64::try_from(group.end)
        .map_err(|error| crate::Error::Invalid(format!("segment end overflow: {error}")))?;
    segments::position(store.state()?.base, group.end)?;
    let appended = sqlx::query!(
        "UPDATE core.blob_segments SET committed_end=$2 WHERE segment=$1 AND storage='present'",
        active,
        new_end
    )
    .execute(&mut *tx)
    .await?;
    let retired = sqlx::query!(
        "UPDATE core.blob_segments SET storage='retiring' WHERE segment=$1 AND storage='present'",
        segment
    )
    .execute(&mut *tx)
    .await?;
    if appended.rows_affected() != 1 || retired.rows_affected() != 1 {
        return Err(crate::Error::Invalid(
            "segment boundary changed during relocation".into(),
        ));
    }
    tx.commit().await?;
    {
        let mut state = store.state()?;
        state
            .writer
            .as_mut()
            .expect("recovered writer")
            .acknowledge(&group)?;
        state.committed_end = group.end;
        store.advance_owner(
            state.database.as_deref().expect("loaded store"),
            state.position()?,
        )?;
    }
    store.finish_retired(conn).await?;
    Ok(live)
}

impl Blobs {
    /// Only the writer can create a hold. New holds omit retired files.
    /// A crash after unlink but before confirmation repeats the directory sync.
    pub async fn finish_retired(&self, conn: &mut PgConnection) -> Result<()> {
        if self.state()?.base == 0 {
            return Ok(());
        }
        let retired = sqlx::query!(
            "SELECT segment,committed_end FROM core.blob_segments s WHERE storage='retiring'
             AND NOT EXISTS (SELECT 1 FROM core.backup_segments b JOIN core.backup_holds h
             ON h.operation_id=b.hold_id WHERE b.segment=s.segment AND h.released_at IS NULL)"
        )
        .fetch_all(&mut *conn)
        .await?;
        for row in retired {
            {
                let state = self.state()?;
                let owner = self
                    .read_owner()?
                    .ok_or_else(|| crate::Error::Invalid("missing segment owner".into()))?;
                if state.writer_lock.is_none()
                    || !state.cited
                    || !owner.cited
                    || Some(&owner.database) != state.database.as_ref()
                    || owner.committed != state.position()?
                    || segments::base(&row.segment)? >= state.base
                {
                    return Err(crate::Error::Invalid(
                        "cannot confirm sealed segment ownership".into(),
                    ));
                }
            }
            let path = self.root().join(&row.segment);
            match path.symlink_metadata() {
                Ok(m) if m.is_file() && m.len() == row.committed_end as u64 => {
                    std::fs::remove_file(&path)?
                }
                Ok(_) => return Err(crate::Error::Invalid("retiring segment changed".into())),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                Err(e) => return Err(e.into()),
            }
            File::open(self.root().join("segments"))?.sync_all()?;
            sqlx::query!("UPDATE core.blob_segments SET storage='removed' WHERE segment=$1 AND storage='retiring'",row.segment).execute(&mut *conn).await?;
        }
        Ok(())
    }
}
