//! A validated writer connection and its admission transactions.
use crate::held_keys::HoldChange;
use crate::{DirtyKeys, Outcome, Result, privacy};
use sinex_model::Batch;
use sqlx::{Connection, PgConnection, Postgres, Transaction};
use std::collections::BTreeSet;
use std::ops::{Deref, DerefMut};

/// Holds the writer claim, schema validation and privacy cache for one session.
/// A reconnect creates a new context and validates after claiming again.
pub struct AdmissionContext {
    connection: PgConnection,
    privacy: privacy::Cache,
    blobs: Option<crate::Blobs>,
    releasable_blob_kind: Option<&'static str>,
    held: crate::HeldKeys,
}

impl AdmissionContext {
    /// Claim the session before validating or initializing admission state.
    pub async fn claim(mut connection: PgConnection) -> Result<Self> {
        // Closing an interrupted writer must cancel its server-side statement,
        // not leave it running until the next response reaches the socket.
        // This checks only disconnection; it does not limit connected queries.
        sqlx::query("SET client_connection_check_interval = '1s'")
            .execute(&mut connection)
            .await?;
        if !crate::writer_lock::claim_waiting(&mut connection, std::time::Duration::from_secs(5))
            .await?
        {
            return Err(crate::Error::Invalid(
                "another sinexd writer is running against this database".into(),
            ));
        }
        let initialized: Result<_> = async {
            sinex_schema::require_current(&mut connection).await?;
            // The key must commit before any admission can cache or use it.
            let mut tx = connection.begin().await?;
            let key = privacy::hash_key(&mut tx).await?;
            // Keep the declared table for checked SQL and logical restore. Batch
            // rows belong to this writer alone, beyond pg_dump's relation locks.
            for statement in [
                "CREATE TEMP TABLE admission_stage (LIKE core.admission_stage INCLUDING ALL) ON COMMIT DELETE ROWS",
                "SET search_path = pg_temp, core, public",
                "DELETE FROM core.admission_stage",
            ] {
                sqlx::query(statement).execute(&mut *tx).await?;
            }
            tx.commit().await?;
            Ok(key)
        }
        .await;
        let key = match initialized {
            Ok(key) => key,
            Err(error) => {
                // Drop only closes the socket asynchronously. Release the
                // acquired claim before reporting that initialization refused it.
                let released = sqlx::query("SELECT pg_advisory_unlock($1)")
                    .bind(sinex_schema::WRITER_LOCK)
                    .execute(&mut connection)
                    .await;
                let closed = connection.close().await;
                // The refusal is what the caller acts on (an upgrade, a
                // foreign segment); a failure to release on the way out
                // must not replace it. Closing the connection releases the
                // session lock in any case.
                if let Err(release) = released.map(drop).and(closed) {
                    eprintln!("sinex: releasing the refused writer claim: {release}");
                }
                return Err(error);
            }
        };
        Ok(Self {
            connection,
            privacy: privacy::Cache::new(key),
            blobs: None,
            releasable_blob_kind: None,
            held: crate::HeldKeys::default(),
        })
    }

    /// Record which dirty keys wait for a running operation in `held`, which
    /// the derivation runner of the same daemon reads.
    pub fn with_held_keys(mut self, held: crate::HeldKeys) -> Self {
        self.held = held;
        self
    }

    pub fn with_blobs(mut self, blobs: Option<crate::Blobs>) -> Self {
        self.blobs = blobs;
        self
    }

    /// The domain's kind with individually releasable owned bytes.
    pub fn with_releasable_blob_kind(mut self, kind: &'static str) -> Self {
        self.releasable_blob_kind = Some(kind);
        self
    }

    pub async fn connect(url: &str) -> Result<Self> {
        Self::claim(PgConnection::connect(url).await?).await
    }

    /// All admissions in a replay share this transaction and this session cache.
    pub async fn begin(&mut self) -> Result<AdmissionTransaction<'_>> {
        Ok(AdmissionTransaction {
            transaction: Some(self.connection.begin().await?),
            committed: false,
            privacy: &mut self.privacy,
            blobs: self.blobs.clone(),
            releasable_blob_kind: self.releasable_blob_kind,
            required_blobs: BTreeSet::new(),
            positioned: false,
            held: self.held.clone(),
            hold_changes: Vec::new(),
        })
    }

    pub async fn close(self) -> Result<()> {
        self.connection.close().await?;
        Ok(())
    }
}

impl Deref for AdmissionContext {
    type Target = PgConnection;
    fn deref(&self) -> &Self::Target {
        &self.connection
    }
}
impl DerefMut for AdmissionContext {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.connection
    }
}

/// An admission transaction can only be opened by a validated writer context.
pub struct AdmissionTransaction<'a> {
    transaction: Option<Transaction<'a, Postgres>>,
    committed: bool,
    privacy: &'a mut privacy::Cache,
    blobs: Option<crate::Blobs>,
    releasable_blob_kind: Option<&'static str>,
    required_blobs: BTreeSet<String>,
    /// Whether this transaction already took a commit position.
    positioned: bool,
    held: crate::HeldKeys,
    hold_changes: Vec<HoldChange>,
}

impl AdmissionTransaction<'_> {
    pub async fn admit(&mut self, batch: &Batch, keys: &dyn DirtyKeys) -> Result<Outcome> {
        self.admit_with_receipt(batch, keys, None).await
    }

    /// Admit a chunk under the final receipt reserved by this replay transaction.
    pub async fn admit_producer_replay(
        &mut self,
        batch: &Batch,
        keys: &dyn DirtyKeys,
        receipt_number: i64,
    ) -> Result<Outcome> {
        self.admit_with_receipt(batch, keys, Some(receipt_number))
            .await
    }

    async fn admit_with_receipt(
        &mut self,
        batch: &Batch,
        keys: &dyn DirtyKeys,
        replay_receipt: Option<i64>,
    ) -> Result<Outcome> {
        let (outcome, required_blobs, hold_change) = crate::admission::admit(
            self.transaction.as_mut().expect("open transaction"),
            self.privacy,
            batch,
            keys,
            self.releasable_blob_kind,
            replay_receipt,
        )
        .await?;
        self.required_blobs.extend(required_blobs);
        self.positioned |= outcome.commit_seq.is_some();
        self.hold_changes.extend(hold_change);
        Ok(outcome)
    }

    /// One batch of a lifecycle operation, as [`crate::lifecycle::step`]. The
    /// keys a batch dirties wait until the operation's last batch commits or
    /// [`Self::end_operation`] stops it.
    pub async fn lifecycle_step(
        &mut self,
        operation: &crate::lifecycle::Operation,
        progress: crate::lifecycle::Progress,
        roots: crate::lifecycle::Roots,
        keys: &dyn DirtyKeys,
        grants: Option<&str>,
    ) -> Result<crate::lifecycle::Step> {
        let (step, position) = crate::lifecycle::step_at(
            self.transaction.as_mut().expect("open transaction"),
            operation,
            progress,
            roots,
            keys,
            grants,
        )
        .await?;
        self.positioned |= position.is_some();
        if let (crate::lifecycle::Step::Moved { done, .. }, Some(position)) = (&step, position) {
            self.hold_changes.push(if *done {
                HoldChange::Release {
                    operation: operation.id.0,
                }
            } else {
                HoldChange::Hold {
                    operation: operation.id.0,
                    position,
                }
            });
        }
        Ok(step)
    }

    /// End an operation that stopped early, as [`crate::lifecycle::end`]; the
    /// keys it held are computed.
    pub async fn end_operation(
        &mut self,
        operation: sinex_model::OperationId,
        result: sinex_model::lifecycle::OperationResult,
        refusals: &[crate::lifecycle::Refusal],
    ) -> Result<()> {
        crate::lifecycle::end(
            self.transaction.as_mut().expect("open transaction"),
            operation,
            result,
            refusals,
        )
        .await?;
        self.hold_changes.push(HoldChange::Release {
            operation: operation.0,
        });
        Ok(())
    }
    /// The transaction's connection, for statements outside admission that
    /// commit with it.
    pub fn connection(&mut self) -> &mut sqlx::PgConnection {
        self.transaction.as_mut().expect("open transaction")
    }

    /// Register a staged file stored with no parser; committing the
    /// transaction commits its bytes' extents with the rows that cite them.
    pub async fn register_unparsed(&mut self, unparsed: &crate::stages::Unparsed) -> Result<()> {
        crate::stages::register_unparsed(
            self.transaction.as_mut().expect("open transaction"),
            unparsed,
        )
        .await?;
        self.required_blobs.insert(unparsed.blob.clone());
        Ok(())
    }

    pub async fn commit(mut self) -> Result<()> {
        // Adding or reviving stored bytes takes a commit position, so a backup
        // snapshot that matches its hold's position holds the same blobs.
        if !self.required_blobs.is_empty() && !self.positioned {
            let tx = self.transaction.as_mut().expect("open transaction");
            if crate::blobs::changed_in_transaction(tx).await? {
                crate::commit_log::allocate_position(tx).await?;
            }
        }
        let extent_commit = if let Some(blobs) = &self.blobs {
            let required: Vec<_> = self.required_blobs.iter().cloned().collect();
            Some(
                blobs
                    .commit_extents(
                        self.transaction.as_mut().expect("open transaction"),
                        &required,
                    )
                    .await?,
            )
        } else {
            None
        };
        self.held.before_commit(&self.hold_changes);
        if let Err(error) = self
            .transaction
            .take()
            .expect("open transaction")
            .commit()
            .await
        {
            self.held.not_committed(&self.hold_changes);
            return Err(error.into());
        }
        self.held.after_commit(&self.hold_changes);
        self.committed = true;
        if let (Some(blobs), Some(extent_commit)) = (&self.blobs, extent_commit) {
            blobs.acknowledge(extent_commit)?;
        }
        Ok(())
    }
    pub async fn rollback(mut self) -> Result<()> {
        self.transaction
            .take()
            .expect("open transaction")
            .rollback()
            .await?;
        Ok(())
    }
}
impl Drop for AdmissionTransaction<'_> {
    fn drop(&mut self) {
        if !self.committed {
            // A transaction can see its own rule changes before they commit.
            self.privacy.invalidate();
        }
    }
}

impl Deref for AdmissionTransaction<'_> {
    type Target = PgConnection;
    fn deref(&self) -> &Self::Target {
        self.transaction.as_ref().expect("open transaction")
    }
}
impl DerefMut for AdmissionTransaction<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.transaction.as_mut().expect("open transaction")
    }
}

impl std::fmt::Debug for AdmissionContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdmissionContext").finish_non_exhaustive()
    }
}

impl<'c> sqlx::Executor<'c> for &'c mut AdmissionContext {
    type Database = Postgres;

    fn fetch_many<'e, 'q: 'e, E>(
        self,
        query: E,
    ) -> futures::stream::BoxStream<
        'e,
        std::result::Result<
            sqlx::Either<sqlx::postgres::PgQueryResult, sqlx::postgres::PgRow>,
            sqlx::Error,
        >,
    >
    where
        'c: 'e,
        E: 'q + sqlx::Execute<'q, Postgres>,
    {
        (&mut self.connection).fetch_many(query)
    }
    fn fetch_optional<'e, 'q: 'e, E>(
        self,
        query: E,
    ) -> futures::future::BoxFuture<
        'e,
        std::result::Result<Option<sqlx::postgres::PgRow>, sqlx::Error>,
    >
    where
        'c: 'e,
        E: 'q + sqlx::Execute<'q, Postgres>,
    {
        (&mut self.connection).fetch_optional(query)
    }
    fn prepare_with<'e, 'q: 'e>(
        self,
        sql: &'q str,
        parameters: &'e [sqlx::postgres::PgTypeInfo],
    ) -> futures::future::BoxFuture<
        'e,
        std::result::Result<sqlx::postgres::PgStatement<'q>, sqlx::Error>,
    >
    where
        'c: 'e,
    {
        (&mut self.connection).prepare_with(sql, parameters)
    }
    fn describe<'e, 'q: 'e>(
        self,
        sql: &'q str,
    ) -> futures::future::BoxFuture<'e, std::result::Result<sqlx::Describe<Postgres>, sqlx::Error>>
    where
        'c: 'e,
    {
        (&mut self.connection).describe(sql)
    }
}

#[cfg(test)]
impl AdmissionTransaction<'_> {
    /// Tests of later processing supply synthetic readings without an
    /// acquisition. Register their inputs before using normal admission.
    pub(crate) async fn admit_fixture(
        &mut self,
        batch: &Batch,
        keys: &dyn DirtyKeys,
    ) -> Result<Outcome> {
        crate::fixtures::register(self.connection(), batch.events()).await?;
        self.admit(batch, keys).await
    }
}
