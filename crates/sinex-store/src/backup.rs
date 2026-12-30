//! Backup holds and their immutable operation boundary. Call mutations through the writer.
use crate::{Error, Result};
use futures::TryStreamExt;
use sinex_model::backup::{Hold, Segment};
use sinex_model::{OperationId, Timestamp};
use sqlx::{Connection, PgConnection};

/// Optional private output of a successful restore. The caller publishes
/// it only after the database and the pair have both passed.
pub struct CaptureInventory<'a> {
    pub realm: &'a std::path::Path,
    pub host: &'a str,
    pub output: &'a mut (dyn std::io::Write + Send),
}

/// Hold the database writer lock across both pg_restore processes. A failed
/// or interrupted restore is discarded and retried in a new database.
pub struct Restore(PgConnection);

impl Restore {
    pub async fn begin(database: &str) -> Result<Self> {
        let mut conn = PgConnection::connect(database).await?;
        if !crate::writer_lock::try_claim(&mut conn).await? {
            return Err(Error::Invalid(
                "stop the Sinex writer before restoring".into(),
            ));
        }
        let fresh = sqlx::query_scalar!(r#"SELECT to_regnamespace('core') IS NULL AS "fresh!""#)
            .fetch_one(&mut conn)
            .await?;
        if !fresh {
            return Err(Error::Invalid(
                "database restore requires a newly created database prepared with the Sinex extensions and roles".into(),
            ));
        }
        sqlx::query!("SELECT public.timescaledb_pre_restore()")
            .fetch_one(&mut conn)
            .await?;
        Ok(Self(conn))
    }

    /// Check the dump against its original hold before changing restored state.
    pub async fn verify(
        &mut self,
        manifest: &sinex_model::backup::Manifest,
        main: &std::path::Path,
        inventory: Option<CaptureInventory<'_>>,
    ) -> Result<()> {
        let mut tx = self.0.begin().await?;
        let conn = &mut *tx;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *conn)
            .await?;
        let boundary = &manifest.boundary;
        let version = sqlx::query_scalar!("SELECT max(version) FROM sinex_schema.applied")
            .fetch_one(&mut *conn)
            .await?;
        if boundary.released_at.is_some()
            || get(conn, boundary.id).await?.as_ref() != Some(boundary)
            || crate::commit_log::latest(conn).await? != boundary.commit_position
            || version != Some(boundary.schema_version)
        {
            return Err(Error::Invalid(
                "restored database differs from the open backup boundary".into(),
            ));
        }
        let held = segments(conn, boundary.id).await?;
        let current =
            sqlx::query!("SELECT segment, committed_end FROM core.blob_segments ORDER BY segment")
                .fetch_all(&mut *conn)
                .await?;
        if current.len() != held.len()
            || current.iter().zip(&held).any(|(row, segment)| {
                row.segment != segment.name
                    || u64::try_from(row.committed_end).ok() != Some(segment.committed_end)
            })
        {
            return Err(Error::Invalid(
                "restored segments differ from the held prefixes".into(),
            ));
        }
        let mut files = std::collections::BTreeMap::new();
        for file in &manifest.files {
            if files.insert(file.path.as_str(), file).is_some() {
                return Err(Error::Invalid("duplicate backup file".into()));
            }
        }
        for segment in held {
            if files
                .remove(format!("main/{}", segment.name).as_str())
                .is_none_or(|f| f.bytes != segment.committed_end)
            {
                return Err(Error::Invalid(
                    "backup file differs from the held segment prefix".into(),
                ));
            }
        }
        for snapshot in &manifest.producer_snapshots {
            let prefix = if snapshot.producer == "@daemon" {
                "main/local-sources/".to_owned()
            } else {
                format!("main/producers/{}/", snapshot.producer)
            };
            for file in &snapshot.files {
                if !file.path.starts_with(&prefix)
                    || file
                        .path
                        .split('/')
                        .any(|part| matches!(part, "" | "." | ".."))
                    || files.remove(file.path.as_str()) != Some(file)
                {
                    return Err(Error::Invalid(
                        "backup producer files differ from the manifest".into(),
                    ));
                }
            }
        }
        if files.remove("main/sinex.dump").is_none()
            || files.remove("keys/data-keys.dump").is_none()
            || !files.is_empty()
        {
            return Err(Error::Invalid(
                "backup file inventory differs from the restored database".into(),
            ));
        }
        validate_copy(conn, boundary.id, main).await?;
        if let Some(inventory) = inventory {
            closed_captures(conn, boundary, inventory).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn finish(mut self) -> Result<()> {
        // Old dumps include a key. New ones include only the table. In both
        // cases the restored history must authenticate its own cursors.
        sinex_schema::renew_query_cursor_key(&mut self.0).await?;
        crate::read_models::rewind_search(&mut self.0).await?;
        sqlx::query!("SELECT public.timescaledb_post_restore()")
            .fetch_one(&mut self.0)
            .await?;
        self.0.close().await?;
        Ok(())
    }
}

/// The scan has checked every non-deleting extent against its name in
/// this very snapshot. Only a single plain extent proves the decoded
/// whole-file digest directly. A chunk, sealed encoding or located file
/// cannot stand for it. No segment or original is opened a second time.
async fn closed_captures(
    conn: &mut PgConnection,
    boundary: &Hold,
    inventory: CaptureInventory<'_>,
) -> Result<()> {
    let today = boundary.created_at.0.to_offset(time::UtcOffset::UTC).date();
    // A lake writer can append to a past day. Require the exact end of
    // the committed revision, and the backup must still compare the
    // immutable file with this digest before omitting it.
    let mut rows = sqlx::query!(
        r#"SELECT i.locator, m.length AS "length!", x.descriptor,
                  count(*) OVER (PARTITION BY i.locator) AS "versions!"
           FROM raw.inputs i
           JOIN raw.positions p ON p.binding=i.binding
           JOIN raw.material_state m ON m.input_id=i.id
             AND p.cursor->>'material'=m.id::text
           JOIN core.blobs b ON b.hash=m.blob AND b.status='present' AND b.size=m.length
           JOIN core.blob_extents x ON x.hash=m.blob AND NOT x.deleting
           WHERE i.kind='file' AND i.host=$1 AND m.parser LIKE 'sinnix-lake:%'
             AND m.status='live' AND m.previous_part_id IS NULL AND m.part_index=0
             AND m.length>0 AND m.manifest->>'path'=i.locator
             AND coalesce(m.manifest->>'role','input')='input'
             AND m.manifest->'file_offset'='0'::jsonb
             AND p.cursor->'size'=to_jsonb(m.length)
             AND p.cursor->'offset'=to_jsonb(m.length)
             AND p.cursor->'through'=to_jsonb(m.length)
             AND NOT (p.cursor ?| ARRAY['open_record','left','history_waits','unrecorded_rewrite'])
           ORDER BY i.locator"#,
        inventory.host,
    )
    .fetch(conn);
    while let Some(row) = rows.try_next().await? {
        let Some(path) = std::path::Path::new(&row.locator)
            .strip_prefix(inventory.realm)
            .ok()
            .and_then(|path| path.to_str())
        else {
            continue;
        };
        if row.versions != 1
            || !path.starts_with("activity/")
            || path.contains(['\r', '\n'])
            || path
                .split('/')
                .any(|p| matches!(p, "" | "." | "..") || p.trim() != p)
        {
            continue;
        }
        let Some((_, day)) = path
            .strip_suffix(".jsonl")
            .and_then(|name| name.rsplit_once('-'))
        else {
            continue;
        };
        let Ok(day) =
            time::Date::parse(day, time::macros::format_description!("[year][month][day]"))
        else {
            continue;
        };
        let extent = hashed_blobs::Extent::decode(&row.descriptor)?;
        if day >= today
            || extent.kind != hashed_blobs::Kind::Plain
            || u64::try_from(row.length).ok() != Some(extent.decoded_len)
        {
            continue;
        }
        let line = serde_json::json!({
            "path":path, "bytes":extent.decoded_len, "blake3":extent.hash.hex(), "closed":true
        });
        writeln!(inventory.output, "{line}")?;
    }
    Ok(())
}

fn timestamp(value: time::OffsetDateTime) -> Result<Timestamp> {
    Timestamp::from_unix_ns(value.unix_timestamp_nanos()).map_err(|e| Error::Invalid(e.to_string()))
}

/// Count open holds and report the oldest committed boundary for status.
pub async fn open_summary(conn: &mut PgConnection) -> Result<(i64, Option<Timestamp>)> {
    let row = sqlx::query!(
        r#"SELECT count(*) AS "open!", min(o.at) AS oldest
           FROM core.backup_holds h JOIN core.operations o ON o.id=h.operation_id
           WHERE h.released_at IS NULL"#
    )
    .fetch_one(conn)
    .await?;
    Ok((row.open, row.oldest.map(timestamp).transpose()?))
}

pub async fn get(conn: &mut PgConnection, id: OperationId) -> Result<Option<Hold>> {
    let row = sqlx::query!("SELECT o.actor,o.at,h.commit_position,h.schema_version,h.released_at
        FROM core.backup_holds h JOIN core.operations o ON o.id=h.operation_id WHERE h.operation_id=$1",id.0)
        .fetch_optional(conn).await?;
    row.map(|row| {
        Ok(Hold {
            id,
            actor: row.actor,
            created_at: timestamp(row.at)?,
            released_at: row.released_at.map(timestamp).transpose()?,
            commit_position: row.commit_position,
            schema_version: row.schema_version,
        })
    })
    .transpose()
}

/// The caller holds the existing one-writer claim. `false` means an identical retry.
/// Snapshot staging must not attach a new snapshot to that older boundary.
pub async fn hold(conn: &mut PgConnection, id: OperationId, actor: &str) -> Result<(Hold, bool)> {
    if let Some(existing) = get(conn, id).await? {
        if existing.actor != actor {
            return Err(Error::Invalid(
                "backup operation belongs to a different actor".into(),
            ));
        }
        return Ok((existing, false));
    }
    let mut tx = conn.begin().await?;
    let position = crate::commit_log::allocate_position(&mut tx).await?;
    let scope = serde_json::json!({"scope":"core"});
    // Copy preparation may already own the operation before its boundary exists.
    let recorded = sqlx::query!("INSERT INTO core.operations(id,kind,actor,scope,start_seq,end_seq,result) VALUES($1,'backup_hold',$2,$3,$4,$4,'ok') ON CONFLICT(id) DO UPDATE SET start_seq=EXCLUDED.start_seq,end_seq=EXCLUDED.end_seq,result=EXCLUDED.result WHERE core.operations.kind='backup_hold' AND core.operations.actor=EXCLUDED.actor AND core.operations.start_seq IS NULL",id.0,actor,scope,position).execute(&mut *tx).await?;
    if recorded.rows_affected() != 1 {
        return Err(Error::Invalid(
            "backup operation already has a different boundary or owner".into(),
        ));
    }
    sqlx::query!("INSERT INTO core.backup_holds(operation_id,commit_position,schema_version) VALUES($1,$2,$3)",id.0,position,sinex_schema::VERSION).execute(&mut *tx).await?;
    // Whole prefixes are protected, including existing holes and deleting extents.
    sqlx::query!("INSERT INTO core.backup_segments(hold_id,segment,committed_end) SELECT $1,segment,committed_end FROM core.blob_segments",id.0).execute(&mut *tx).await?;

    // A readback failure must still be able to roll back this hold.
    let hold = get(&mut tx, id).await?.expect("hold just inserted");
    tx.commit().await?;
    Ok((hold, true))
}

/// Release is an operation, not expiry. Every other open hold still protects its prefix.
pub async fn release(
    conn: &mut PgConnection,
    id: OperationId,
    operation: OperationId,
    actor: &str,
) -> Result<Hold> {
    let mut tx = conn.begin().await?;
    let released = sqlx::query_scalar!(
        "SELECT released_at FROM core.backup_holds WHERE operation_id=$1 FOR UPDATE",
        id.0
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| Error::NotFound(format!("no backup hold {id}")))?;
    if released.is_none() {
        let position = crate::commit_log::allocate_position(&mut tx).await?;
        let scope = serde_json::json!({"hold":id});
        sqlx::query!("INSERT INTO core.operations(id,kind,actor,scope,start_seq,end_seq,result) VALUES($1,'backup_release',$2,$3,$4,$4,'ok')",operation.0,actor,scope,position).execute(&mut *tx).await?;
        sqlx::query!("UPDATE core.backup_holds SET released_operation=$2,released_at=now() WHERE operation_id=$1",id.0,operation.0).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(get(conn, id)
        .await?
        .expect("released hold remains recorded"))
}

pub async fn segments(conn: &mut PgConnection, id: OperationId) -> Result<Vec<Segment>> {
    let rows = sqlx::query!(
        "SELECT segment,committed_end FROM core.backup_segments WHERE hold_id=$1 ORDER BY segment",
        id.0
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(Segment {
                name: row.segment,
                committed_end: u64::try_from(row.committed_end)
                    .map_err(|error| Error::Invalid(format!("negative backup prefix: {error}")))?,
            })
        })
        .collect()
}

/// A change to segment bytes is covered by any open prefix intersecting its start.
/// Append-only allocation guarantees an extent never starts before an older prefix and ends beyond it.
pub async fn covers(conn: &mut PgConnection, segment: &str, offset: u64) -> Result<bool> {
    let offset = i64::try_from(offset).map_err(|error| {
        Error::Invalid(format!("backup offset exceeds PostgreSQL range: {error}"))
    })?;
    Ok(sqlx::query_scalar!(
        r#"SELECT core.backup_covers($1,$2) AS "covered!""#,
        segment,
        offset
    )
    .fetch_one(conn)
    .await?)
}

/// Union of open prefix holds, loaded once for startup's deferred punches.
pub(crate) async fn open_prefixes(
    conn: &mut PgConnection,
) -> Result<std::collections::BTreeMap<String, u64>> {
    let rows = sqlx::query!(
        r#"SELECT s.segment,max(s.committed_end) AS "committed_end!"
        FROM core.backup_segments s JOIN core.backup_holds h ON h.operation_id=s.hold_id
        WHERE h.released_at IS NULL GROUP BY s.segment"#
    )
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok((
                row.segment,
                u64::try_from(row.committed_end)
                    .map_err(|error| Error::Invalid(format!("negative backup prefix: {error}")))?,
            ))
        })
        .collect()
}

/// Open holds are paged without expiry or a total-result cap.
pub async fn list(
    conn: &mut PgConnection,
    after: Option<OperationId>,
    page: i64,
) -> Result<Vec<Hold>> {
    let after = after.map(|id| id.0);
    let ids=sqlx::query_scalar!("SELECT operation_id FROM core.backup_holds WHERE released_at IS NULL AND ($1::uuid IS NULL OR operation_id>$1) ORDER BY operation_id LIMIT $2",after,page).fetch_all(&mut *conn).await?;
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        out.push(
            get(conn, OperationId(id))
                .await?
                .expect("hold rows are kept"),
        );
    }
    Ok(out)
}

#[cfg(test)]
mod tests;

/// One SQL snapshot of a backup: exported by the daemon while the writer
/// still holds the hold's commit position, or imported from it by the client
/// that copies the backup. The exported snapshot lives as long as its
/// exporting connection; an old hold cannot recreate it.
pub struct Snapshot {
    connection: PgConnection,
    database_url: String,
    pub exported: String,
    pub hold: Hold,
    pub database: sinex_model::backup::Database,
}

impl Snapshot {
    pub async fn export(
        mut connection: PgConnection,
        hold: Hold,
        database_url: String,
    ) -> Result<Self> {
        sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut connection)
            .await?;
        let exported: String = sqlx::query_scalar("SELECT pg_export_snapshot()")
            .fetch_one(&mut connection)
            .await?;
        Self::checked(connection, exported, hold, database_url).await
    }

    /// Read under the snapshot `exported`, which its exporter must still hold
    /// open.
    pub async fn import(
        mut connection: PgConnection,
        exported: String,
        hold: Hold,
        database_url: String,
    ) -> Result<Self> {
        sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut connection)
            .await?;
        // A snapshot name is not a bindable parameter; it is checked to be the
        // hexadecimal form PostgreSQL exports.
        if exported.is_empty() || !exported.chars().all(|c| c.is_ascii_hexdigit() || c == '-') {
            return Err(Error::Invalid(format!(
                "{exported:?} is not a snapshot name"
            )));
        }
        sqlx::query(&format!("SET TRANSACTION SNAPSHOT '{exported}'"))
            .execute(&mut connection)
            .await?;
        Self::checked(connection, exported, hold, database_url).await
    }

    async fn checked(
        mut connection: PgConnection,
        exported: String,
        hold: Hold,
        database_url: String,
    ) -> Result<Self> {
        let (name, oid): (String, i64) = sqlx::query_as(
            "SELECT datname,oid::bigint FROM pg_database WHERE datname=current_database()",
        )
        .fetch_one(&mut connection)
        .await?;
        // The first snapshot read must include the hold this job just committed.
        let observed = get(&mut connection, hold.id).await?;
        // Every transaction that registers stored bytes takes a position.
        let position: i64 =
            sqlx::query_scalar("SELECT value FROM core.counters WHERE name='commit_seq'")
                .fetch_one(&mut connection)
                .await?;
        if position != hold.commit_position
            || observed.as_ref() != Some(&hold)
            || hold.released_at.is_some()
        {
            return Err(Error::Invalid(
                "the exported snapshot does not contain its open backup hold".into(),
            ));
        }
        Ok(Self {
            connection,
            database_url,
            exported,
            hold,
            database: sinex_model::backup::Database { name, oid },
        })
    }

    /// Keep the original connection URI private. Child adapters must remove its
    /// password before constructing arguments; manifests never contain it.
    pub fn database_url(&self) -> &str {
        &self.database_url
    }

    pub fn connection(&mut self) -> &mut PgConnection {
        &mut self.connection
    }

    pub async fn validate_copy(&mut self, root: &std::path::Path) -> Result<()> {
        validate_copy(&mut self.connection, self.hold.id, root).await
    }

    pub async fn close(mut self) -> Result<()> {
        sqlx::query("ROLLBACK")
            .execute(&mut self.connection)
            .await?;
        self.connection.close().await?;
        Ok(())
    }
}

/// Extents checked together. The descriptors of one batch take a few MiB.
const EXTENT_BATCH: usize = 8192;

/// Validate copied live descriptors in bounded batches against their encoded bytes.
/// Descriptors being deleted are not readable and may already be punched after a crash.
async fn validate_copy(
    conn: &mut PgConnection,
    id: OperationId,
    root: &std::path::Path,
) -> Result<()> {
    validate_batches(conn, id, root, EXTENT_BATCH).await
}

/// Rows come in the table's own order, which is close to the order the extents
/// were appended, and each batch is checked by position. The segments are then
/// read forward. In hash order every extent is a read at a random place, and
/// readahead fetches much of the segment more than once.
async fn validate_batches(
    conn: &mut PgConnection,
    id: OperationId,
    root: &std::path::Path,
    batch: usize,
) -> Result<()> {
    let prefixes: std::collections::BTreeMap<_, _> = segments(conn, id)
        .await?
        .into_iter()
        .map(|s| (s.name, s.committed_end))
        .collect();
    let mut rows = sqlx::query!("SELECT hash,descriptor FROM core.blob_extents WHERE NOT deleting")
        .fetch(conn);
    let mut extents = Vec::with_capacity(batch);
    while let Some(row) = rows.try_next().await? {
        let extent = hashed_blobs::Extent::decode(&row.descriptor)?;
        if !std::path::Path::new(&extent.segment)
            .components()
            .all(|part| matches!(part, std::path::Component::Normal(_)))
        {
            return Err(Error::Invalid(
                "backup descriptor has a non-relative segment path".into(),
            ));
        }
        if prefixes
            .get(&extent.segment)
            .is_none_or(|end| extent.end() > *end)
        {
            return Err(Error::Invalid(
                "backup extent exceeds its protected committed prefix".into(),
            ));
        }
        if extent.hash != crate::blobs::parse(&row.hash)? {
            return Err(Error::Invalid(format!(
                "backup descriptor differs from {}",
                row.hash
            )));
        }
        extents.push(extent);
        if extents.len() == batch {
            check_extents(root, std::mem::take(&mut extents)).await?;
        }
    }
    check_extents(root, extents).await
}

async fn check_extents(
    root: &std::path::Path,
    mut extents: Vec<hashed_blobs::Extent>,
) -> Result<()> {
    let root = root.to_owned();
    tokio::task::spawn_blocking(move || -> Result<()> {
        extents.sort_unstable_by(|a, b| (&a.segment, a.offset).cmp(&(&b.segment, b.offset)));
        let reader = hashed_blobs::Reader::new(&root);
        for extent in extents {
            if let Some(mismatch) = reader.scan(&[extent]).first() {
                return Err(Error::Invalid(format!(
                    "backup extent cannot be read: {}",
                    mismatch.error
                )));
            }
        }
        Ok(())
    })
    .await
    .map_err(|error| Error::Invalid(error.to_string()))?
}

pub mod policy;
