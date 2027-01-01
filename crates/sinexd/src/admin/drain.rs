use crate::binding_reader::{self, BindingReader};
use crate::derivation_runner::Catalog;
use crate::reader_context::ReaderContext;
use crate::{Error, Result, binding_runner};
use sinex_source_core::Reading;
use sinex_source_core::drivers::{live_stream, spool_health::Spool};
use std::path::PathBuf;
use std::sync::Arc;

#[derive(clap::Args)]
pub(crate) struct Args {
    #[arg(long)]
    database: String,
    #[arg(long)]
    store: PathBuf,
    #[arg(long)]
    host: String,
    /// Use the same sources, telemetry spool and time settings as sinexd run.
    #[arg(long)]
    sources: Option<PathBuf>,
    #[arg(long)]
    telemetry_spool: Option<PathBuf>,
    #[arg(long)]
    zone: Option<String>,
    #[arg(long, default_value = "04:00")]
    day_start: String,
    /// The exact daemon binding, including its input and host.
    binding: String,
}

impl Args {
    pub(super) async fn run(
        self,
        class_recipient: Option<Arc<sinex_sealing::Recipient>>,
        report_timings: bool,
    ) -> Result<()> {
        let (mut config, catalog) = Catalog::load(self.sources.as_deref(), Catalog::new)?;
        config
            .discovery
            .inputs
            .entry(sinex_sources::sources::telemetry::FORMAT.name.into())
            .or_default()
            .push(
                self.telemetry_spool
                    .clone()
                    .unwrap_or_else(|| crate::telemetry::spool(&self.store)),
            );
        let keys = crate::dirty_keys::Registered::new(
            &catalog.keyed,
            crate::effective_time_settings(self.zone.as_deref(), &self.day_start)?,
        );
        let mut ctx =
            ReaderContext::open_with_keys(&self.database, &self.store, keys, report_timings)
                .await?;
        ctx.writer.class_recipient = class_recipient;
        let result = self.drain(&mut ctx, &config).await;
        ctx.close().await?;
        result?;
        super::emit(&format!(
            "{}\n",
            serde_json::json!({"drained": self.binding})
        ));
        Ok(())
    }

    async fn drain(&self, ctx: &mut ReaderContext, config: &binding_runner::Config) -> Result<()> {
        let plan = binding_runner::plan(config, &self.host)?;
        let saved = binding_runner::saved(&mut ctx.read_conn, &self.database, &self.host).await?;
        // Use the daemon's saved name even if discovery now spells the path differently.
        let plan = sinex_sources::discovery::reconcile(plan, &saved);
        let mut matches = plan
            .bindings
            .into_iter()
            .filter(|(_, b)| b.name == self.binding);
        let (format, binding) = matches.next().ok_or_else(|| {
            Error::bad_request(format!("{}: no available local binding", self.binding))
        })?;
        if matches.next().is_some()
            || saved
                .iter()
                .any(|old| old.name == self.binding && old.key_input != binding.key_input)
        {
            return Err(Error::bad_request(format!(
                "{}: ambiguous spool input",
                self.binding
            )));
        }
        let not_lines = || Error::bad_request(format!("{}: expected a line spool", self.binding));
        if format.discovery.streams.is_empty() {
            return Err(not_lines());
        }
        let read = format.reader.ok_or_else(not_lines)?;
        let driver = read(sinex_model::Timestamp::now, &binding)
            .and_then(Reading::into_polled)
            .map_err(Error::bad_value)?;
        if driver.spool() != Some(Spool::Lines) {
            return Err(not_lines());
        }
        let dir = binding.input.clone();
        let reader = BindingReader::with_reading(format, binding, Reading::Polled(driver))?;
        let _drain =
            live_stream::close_for_drain(&dir).map_err(|error| Error::file(&dir, error))?;
        binding_reader::once(&mut ctx.read_conn, &ctx.blobs, &ctx.writer, vec![reader]).await?;
        let cursor = sinex_store::positions::load(&mut ctx.read_conn, &self.binding)
            .await?
            .map(|(cursor, _)| cursor)
            .unwrap_or_default();
        live_stream::verify_drained(&dir, &cursor).map_err(|error| Error::file(dir, error))
    }
}

#[cfg(test)]
mod tests;
