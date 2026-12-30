//! SQL decides which extents and segment boundaries exist.
use super::*;
#[cfg(any(test, feature = "test-faults"))]
use sqlx::Connection;

/// Admit catalog names in the owning transaction. Readmission can reclaim
/// an extent whose marker committed before its bytes were punched. A
/// transaction that adds or revives a name is marked as changing the blob
/// catalog, so its commit takes a position ([`changed_in_transaction`]).
pub(crate) async fn register(
    conn: &mut sqlx::PgConnection,
    names: &[String],
    sizes: &[i64],
) -> Result<()> {
    sqlx::query!(
        r#"WITH registered AS (
             INSERT INTO core.blobs (hash, size, status)
             SELECT DISTINCT ON (b) b, s, 'present' FROM unnest($1::text[], $2::bigint[]) AS c(b, s)
             ON CONFLICT (hash) DO UPDATE SET status = 'present'
               WHERE core.blobs.status IN ('deleting', 'removed') RETURNING hash
           ), revived AS (
             UPDATE core.blob_extents SET deleting=false
             WHERE hash IN (SELECT hash FROM registered) AND deleting
           )
           SELECT set_config('sinex.blobs_changed', 'on', true) FROM registered LIMIT 1"#,
        names,
        sizes,
    )
    .fetch_optional(conn)
    .await?;
    Ok(())
}

/// Whether this transaction added or revived a blob catalog name.
pub(crate) async fn changed_in_transaction(conn: &mut sqlx::PgConnection) -> Result<bool> {
    Ok(sqlx::query_scalar!(
        r#"SELECT coalesce(current_setting('sinex.blobs_changed', true) = 'on', false) AS "changed!""#
    )
    .fetch_one(conn)
    .await?)
}

/// Groups covered by one database transaction. Acknowledgment follows its commit.
pub(crate) struct Commit {
    groups: Vec<Arc<SyncedGroup>>,
    published: BTreeSet<Hash>,
    chunk_lists: Vec<Hash>,
}
impl Blobs {
    /// Load only the committed segment boundary. Reads resolve selected catalog rows.
    pub async fn load(&self, conn: &mut sqlx::PgConnection) -> Result<()> {
        let end: Option<i64> = sqlx::query_scalar!(
            "SELECT committed_end FROM core.blob_segments WHERE segment=$1",
            SEGMENT,
        )
        .fetch_optional(&mut *conn)
        .await?;
        let database = database_identity(conn).await?;
        let mut state = self.state()?;
        if state.writer.is_some() || !state.groups.is_empty() {
            return Err(crate::Error::Invalid(
                "cannot reload an active blob writer".into(),
            ));
        }
        state.committed_end = u64::try_from(end.unwrap_or(0)).map_err(|error| {
            crate::Error::Invalid(format!("negative committed segment end: {error}"))
        })?;
        state.recorded = end.is_some();
        state.database = Some(database);
        state.initialized = true;
        Ok(())
    }
    /// Wait until the owner record is synced through the segment end that
    /// `conn`'s snapshot holds committed. A commit is in the database before
    /// its record is synced, so whatever that snapshot shows as recorded is
    /// acknowledged only after this returns. Refuses when the sync failed or
    /// does not finish within `limit`.
    pub async fn await_owner_synced(
        &self,
        conn: &mut sqlx::PgConnection,
        limit: std::time::Duration,
    ) -> Result<()> {
        let end: Option<i64> = sqlx::query_scalar!(
            "SELECT committed_end FROM core.blob_segments WHERE segment=$1",
            SEGMENT,
        )
        .fetch_optional(&mut *conn)
        .await?;
        let end = u64::try_from(end.unwrap_or(0)).map_err(|error| {
            crate::Error::Invalid(format!("negative committed segment end: {error}"))
        })?;
        let mut synced = self.0.synced.subscribe();
        let waited = tokio::time::timeout(
            limit,
            synced.wait_for(|synced| *synced >= end || self.owner_unsynced()),
        )
        .await;
        self.refuse_if_owner_unsynced()?;
        match waited {
            Ok(_) => Ok(()),
            Err(_) => Err(crate::Error::Invalid(format!(
                "the segment owner record is not yet synced through committed end {end}"
            ))),
        }
    }
    /// The caller holds the database writer claim. Startup truncates tails and replays punches.
    pub async fn recover(&self, conn: &mut sqlx::PgConnection) -> Result<()> {
        self.load(conn).await?;
        {
            let mut state = self.state()?;
            self.open_writer(&mut state)?;
        }
        if !self.state()?.cited {
            // A legacy writer could publish uncited extents. A restored dump
            // has a different database identity or no owner file. Commit the
            // marks before recording the new invariant, then replay them by
            // the same path as an interrupted tombstone.
            super::reclaim::mark_legacy_orphans(conn).await?;
            let mut state = self.state()?;
            state.cited = true;
            self.replace_owner(&state)?;
        }
        crate::lifecycle::remove_unreferenced(conn, self).await?;
        Ok(())
    }
    /// The caller owns the database writer claim. Its serialized admissions
    /// deduplicate and append these names, then publish their durable prefix.
    pub(crate) async fn commit_extents(
        &self,
        conn: &mut sqlx::PgConnection,
        names: &[String],
    ) -> Result<Commit> {
        self.refuse_if_owner_unsynced()?;
        self.state()?.require_known_punch()?;
        if self.state()?.database.is_none() {
            let database = database_identity(&mut *conn).await?;
            self.state()?.database = Some(database);
        }
        // Marked bytes that remain in this writer are intact. Reuse the
        // descriptor so admitting the hash cannot strand an older held range.
        let required: BTreeSet<Hash> = names
            .iter()
            .map(|name| parse(name))
            .collect::<Result<_>>()?;
        // Admission already owns the single database writer. Resolve only this
        // admission's representation before appending, never from a reader snapshot.
        let mut known = super::located::catalog_extents(conn, names, true).await?;
        let recorded_lists = super::located::chunk_lists(conn, names).await?;
        let pending_lists: Vec<(Hash, Vec<Hash>)> = {
            let state = self.state()?;
            state
                .unrecorded_chunk_lists
                .iter()
                .filter(|(hash, _)| required.contains(hash))
                .map(|(hash, chunks)| (*hash, chunks.iter().map(|chunk| chunk.hash).collect()))
                .collect()
        };
        let mut parts = BTreeSet::new();
        for hash in &required {
            if known.contains_key(hash) {
                parts.insert(*hash);
            } else if let Some(chunks) = recorded_lists.get(hash).or_else(|| {
                pending_lists
                    .iter()
                    .find(|(blob, _)| blob == hash)
                    .map(|(_, chunks)| chunks)
            }) {
                parts.extend(chunks.iter().copied());
            } else {
                parts.insert(*hash);
            }
        }
        let missing: Vec<_> = parts
            .iter()
            .filter(|hash| !known.contains_key(hash))
            .map(Hash::to_string)
            .collect();
        known.extend(super::located::catalog_extents(conn, &missing, true).await?);
        // Pending claims may still own an extent marked for deletion; their
        // lifecycle hold keeps its bytes and row until this admission publishes.
        known.extend(self.state()?.pending_stored(&parts));
        {
            let mut state = self.state()?;
            for hash in &required {
                // A whole-file preparation can repeat bytes already held as
                // chunks. Keep the recorded representation and append nothing.
                if let (Some(prepared), Some(chunks)) =
                    (state.prepared.get(hash), recorded_lists.get(hash))
                {
                    let length = chunks.iter().try_fold(0u64, |length, chunk| {
                        let extent = known
                            .get(chunk)
                            .cloned()
                            .or_else(|| state.pending_extent(chunk))
                            .ok_or_else(|| {
                                crate::Error::Invalid(format!("chunk {chunk} has no stored extent"))
                            })?;
                        length.checked_add(extent.decoded_len).ok_or_else(|| {
                            crate::Error::Invalid("chunk length exceeds address space".into())
                        })
                    })?;
                    if prepared.kind() != &Kind::Plain || prepared.decoded_len() != length {
                        return Err(crate::Error::Invalid(
                            "repeated blob name has a different length or sealing key reference"
                                .into(),
                        ));
                    }
                }
            }
            for hash in recorded_lists.keys() {
                state.prepared.remove(hash);
            }
        }
        if !names.is_empty() {
            let store = self.clone();
            let parts = parts.clone();
            let known = known.clone();
            tokio::task::spawn_blocking(move || store.sync_pending(&parts, &known))
                .await
                .map_err(|error| crate::Error::Invalid(error.to_string()))??;
        }
        // A synced group may belong to a rolled-back admission. The segment
        // boundary advances in append order, ownership only by citation.
        let (groups, selected) = {
            let state = self.state()?;
            let mut selected = Vec::new();
            for hash in &parts {
                if let Some(extent) = state.pending_extent(hash) {
                    selected.push(extent);
                } else if !known.contains_key(hash) {
                    return Err(hashed_blobs::Error::Refused(format!(
                        "admitted blob {hash} has no synced extent"
                    ))
                    .into());
                }
            }
            let through = state
                .groups
                .iter()
                .rposition(|group| group.extents.iter().any(|e| parts.contains(&e.hash)))
                .map_or(0, |i| i + 1);
            (state.groups[..through].to_vec(), selected)
        };
        for extent in &selected {
            let name = extent.hash.to_string();
            let descriptor = extent.encode();
            sqlx::query!("INSERT INTO core.blob_extents(hash,descriptor,deleting) VALUES($1,$2,COALESCE((SELECT status='deleting' FROM core.blobs WHERE hash=$1),false) AND NOT EXISTS(SELECT 1 FROM core.blob_chunks c JOIN core.blobs b ON b.hash=c.blob WHERE c.chunk=$1 AND c.blob<>$1 AND b.status<>'removed')) ON CONFLICT(hash) DO UPDATE SET descriptor=EXCLUDED.descriptor,deleting=EXCLUDED.deleting",name,descriptor).execute(&mut *conn).await?;
        }
        if let Some(group) = groups.last() {
            let end = i64::try_from(group.end).map_err(|error| {
                crate::Error::Invalid(format!("segment end exceeds i64: {error}"))
            })?;
            sqlx::query!("INSERT INTO core.blob_segments(segment,committed_end) VALUES($1,$2) ON CONFLICT(segment) DO UPDATE SET committed_end=greatest(core.blob_segments.committed_end,EXCLUDED.committed_end)",SEGMENT,end).execute(&mut *conn).await?;
        }
        // Only newly selected lists are recorded. Previously committed direct
        // bytes or chunks retain their canonical representation.
        let chunk_lists: Vec<_> = pending_lists
            .iter()
            .filter(|(blob, _)| !known.contains_key(blob) && !recorded_lists.contains_key(blob))
            .collect();
        for (blob, chunks) in &chunk_lists {
            let chunks: Vec<String> = chunks.iter().map(Hash::to_string).collect();
            sqlx::query!(
                "INSERT INTO core.blob_chunks (blob, ordinal, chunk)
                 SELECT $1, (n - 1)::integer, chunk FROM unnest($2::text[]) WITH ORDINALITY AS c(chunk, n)
                 ON CONFLICT DO NOTHING",
                blob.to_string(),
                &chunks
            )
            .execute(&mut *conn)
            .await?;
            // A newly held blob can reuse an extent whose own blob row
            // was already marked for removal.
            sqlx::query!(
                "UPDATE core.blob_extents SET deleting=false WHERE hash=ANY($1) AND deleting",
                &chunks,
            )
            .execute(&mut *conn)
            .await?;
        }
        Ok(Commit {
            groups,
            published: selected.iter().map(|e| e.hash).collect(),
            chunk_lists: pending_lists.into_iter().map(|(blob, _)| blob).collect(),
        })
    }
    pub(crate) fn acknowledge(&self, commit: Commit) -> Result<()> {
        self.refuse_if_owner_unsynced()?;
        let mut state = self.state()?;
        for blob in &commit.chunk_lists {
            state.unrecorded_chunk_lists.remove(blob);
        }
        for hash in &commit.published {
            state.crossed.remove(hash);
        }
        let mut advanced = false;
        for group in commit.groups {
            state
                .writer
                .as_mut()
                .ok_or_else(|| {
                    crate::Error::Invalid("no segment writer for committed group".into())
                })?
                .acknowledge(&group)?;
            state.committed_end = group.end;
            if state
                .groups
                .first()
                .is_none_or(|pending| pending.id != group.id)
            {
                return Err(crate::Error::Invalid(
                    "segment groups acknowledged out of order".into(),
                ));
            }
            for extent in &group.extents {
                if !commit.published.contains(&extent.hash) {
                    state.crossed.insert(extent.hash, extent.clone());
                }
            }
            state.groups.remove(0);
            state.recorded = true;
            advanced = true;
        }
        let synced = match (advanced, &state.database) {
            (true, Some(database)) => Some((database.clone(), state.committed_end)),
            _ => None,
        };
        drop(state);
        if let Some((database, end)) = synced {
            self.advance_owner(&database, end)?;
        }
        Ok(())
    }
}

/// The PostgreSQL cluster and database a store's segment is bound to. A
/// restored dump or a new database has a different identity.
async fn database_identity(conn: &mut sqlx::PgConnection) -> Result<String> {
    Ok(sqlx::query_scalar!(
        r#"SELECT (pg_control_system()).system_identifier::text || '/' || oid::text AS "identity!"
           FROM pg_database WHERE datname = current_database()"#
    )
    .fetch_one(conn)
    .await?)
}
/// Bytes already committed by admission need no separate filesystem marker ledger.
#[cfg(any(test, feature = "test-faults"))]
pub async fn commit_pending_extents(
    conn: &mut sqlx::PgConnection,
    blobs: &Blobs,
    names: &[String],
) -> Result<()> {
    let mut tx = conn.begin().await?;
    let extent_commit = blobs.commit_extents(&mut tx, names).await?;
    tx.commit().await?;
    blobs.acknowledge(extent_commit)
}
