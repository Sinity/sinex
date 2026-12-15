//! Shared context for readers and commands: the
//! schema checked, the content store open, and the one writer task. Reads go
//! through `read_conn`, never the writer's connection.
use crate::dirty_keys::Registered;
use crate::writer::{self, WriterHandle};
use crate::{Error, Result};
use sinex_store::Blobs;
use sqlx::{Connection, PgConnection};
use std::path::Path;
use std::sync::Arc;
use tokio::task::JoinHandle;

pub(crate) struct ReaderContext {
    pub read_conn: PgConnection,
    pub blobs: Blobs,
    pub writer: WriterHandle,
    task: JoinHandle<Result<()>>,
}

impl ReaderContext {
    #[cfg(test)]
    pub(crate) async fn open(
        database: &str,
        store: &Path,
        time_settings: sinex_model::time_settings::TimeSettings,
    ) -> Result<Self> {
        let keyed: Vec<_> = crate::analysis::keyed()
            .into_iter()
            .map(Arc::from)
            .collect();
        Self::open_with_keys(
            database,
            store,
            Registered::new(&keyed, time_settings),
            false,
        )
        .await
    }

    /// Open the reader and its writer; with `report_timings` the writer prints
    /// each admission batch's timings for `cargo xtask bench`.
    pub(crate) async fn open_with_keys(
        database: &str,
        store: &Path,
        keys: Registered,
        report_timings: bool,
    ) -> Result<Self> {
        let mut read_conn = PgConnection::connect(database).await?;
        sinex_schema::require_current(&mut read_conn).await?;
        let blobs = Blobs::open(store)?;
        let writer_conn = PgConnection::connect(database).await?;
        let mut writer_conn = writer::claim(writer_conn).await?;
        crate::catalog::install_built_in_sources(&mut writer_conn).await?;
        blobs.recover(&mut writer_conn).await?;
        sinex_store::blobs::delete_unreferenced_extents(&mut writer_conn, &blobs).await?;
        let (writer, queues) = writer::channels();
        let task = tokio::spawn(writer::run(
            database.to_owned(),
            writer_conn,
            queues.reporting_timings(report_timings),
            Arc::new(keys),
            Some(blobs.clone()),
        ));
        Ok(Self {
            read_conn,
            blobs,
            writer,
            task,
        })
    }

    /// Stop the writer once everything submitted is done.
    pub(crate) async fn close(self) -> Result<()> {
        drop(self.writer);
        self.task.await??;
        let mut conn = writer::claim(self.read_conn).await?;
        sinex_store::blobs::commit_pending_extents(&mut conn, &self.blobs, &[])
            .await
            .map_err(Error::from)
    }
}

#[cfg(test)]
mod tests;
