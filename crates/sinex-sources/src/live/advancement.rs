//! Live capture and stopped-spool drains advance the same durable position.
use super::*;
use sinex_source_core::drivers::{live_stream, media, spool_health::Spool};

pub(super) struct SpoolReader {
    clock: sinex_source_core::Clock,
    reader: Box<dyn Reader>,
    kind: Spool,
    pub(super) health: Counter,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mode {
    Live,
    Drain,
}

impl SpoolReader {
    pub(super) fn open(
        clock: sinex_source_core::Clock,
        format: &'static InputFormat,
        binding: &Binding,
        positions: &Path,
    ) -> Result<Self, String> {
        let reader = (format
            .reader
            .ok_or_else(|| format!("{}: no spool reader", format.name))?)(
            clock, binding
        )?
        .into_polled()?;
        let kind = reader
            .spool()
            .ok_or_else(|| format!("{}: no spool reader", binding.name))?;
        let health = health::initialize(positions, binding, kind)?;
        Ok(Self {
            clock,
            reader,
            kind,
            health,
        })
    }

    /// A live turn yields after one batch. A stopped spool stays sealed until
    /// its last cursor-only advance and drain verification have finished.
    pub(super) async fn publish(
        &mut self,
        producer: &mut Producer,
        store: &Store,
        positions: &Path,
        source: &dyn Source,
        binding: &Binding,
        mode: Mode,
    ) -> Result<Option<Instant>, Error> {
        let publication = producer.publication();
        let _publication: tokio::sync::OwnedRwLockReadGuard<()> = publication.enter().await;
        let fault = |e: std::io::Error| Error::Local(format!("{}: {e}", binding.input.display()));
        let _seal = if mode == Mode::Drain && self.kind == Spool::Lines {
            Some(live_stream::close_for_drain(&binding.input).map_err(fault)?)
        } else {
            None
        };
        let (mut position, recovering) = producer.position(&binding.name, positions, store).await?;
        if recovering {
            self.remove_passed(&position)?;
            if mode == Mode::Live {
                return Ok(Some(Instant::now()));
            }
        }
        loop {
            let clock = self.clock;
            let acquired = match mode {
                Mode::Live => {
                    match self
                        .reader
                        .poll_live(clock, &position.cursor, Instant::now())?
                    {
                        std::ops::ControlFlow::Break(until) => return Ok(Some(until)),
                        std::ops::ControlFlow::Continue(acquired) => acquired,
                    }
                }
                Mode::Drain => self.reader.poll(clock, &position.cursor)?,
            };
            if let Some(reason) = &acquired.observation.unavailable {
                return Err(Error::Local(format!("{}: {reason}", binding.name)));
            }
            let had_material = acquired.material.is_some();
            let previous = (mode == Mode::Drain && !had_material).then(|| position.cursor.clone());
            position = producer
                .produce(source, binding, position, acquired, store, positions)
                .await?;
            self.remove_passed(&position)?;
            if mode == Mode::Live {
                return Ok(had_material.then(Instant::now));
            }
            if previous.as_ref() == Some(&position.cursor) {
                break;
            }
        }

        if !position.capture_failures.is_empty() {
            return Err(Error::Local(format!(
                "{}: unresolved capture failures prevent a complete drain",
                binding.name
            )));
        }
        match self.kind {
            Spool::Lines => {
                live_stream::verify_drained(&binding.input, &position.cursor).map_err(fault)?
            }
            Spool::Segments => media::verify_drained(&binding.input).map_err(fault)?,
            Spool::Pcapng => {}
        }
        Ok(None)
    }
    fn remove_passed(&mut self, position: &Position) -> Result<(), Error> {
        {
            let mut health = self.health.lock().unwrap();
            health.capture_failures = position.capture_failures.len();
            health.last_capture_failure = position
                .capture_failures
                .last()
                .map(|failure| failure.reason.clone());
        }
        let mut cursor = position.cursor.clone();
        if !position.capture_failures.is_empty() {
            cursor["keep_files"] = serde_json::to_value(
                position
                    .capture_failures
                    .iter()
                    .flat_map(|failure| {
                        failure
                            .ranges
                            .iter()
                            .map(|range| range.path.as_os_str().as_bytes().to_vec())
                    })
                    .collect::<Vec<_>>(),
            )
            .expect("paths serialize");
        }
        self.reader.committed(&cursor)?;
        Ok(())
    }
}

/// Drain finished spools without starting capture. The caller stops the producer first.
pub async fn drain(
    connection: &Connection,
    store: &Store,
    positions: &Path,
    context: &DiscoveryContext,
    bindings: Vec<(&'static InputFormat, Binding)>,
) -> Result<(), String> {
    let sources = bindings
        .iter()
        .map(|(format, binding)| sources::source_in_format(format, binding))
        .collect::<Result<Vec<_>, _>>()?;
    let hello = declaration(sources.iter().map(Box::as_ref), context)?;
    let mut producer = connection
        .connect(&hello, store)
        .await
        .map_err(|e| e.to_string())?;
    for ((format, binding), source) in bindings.into_iter().zip(sources) {
        if !binding
            .input
            .try_exists()
            .map_err(|e| format!("{}: {e}", binding.input.display()))?
        {
            // The producer can finish saved frames from the store without
            // reopening the spool. Never create a missing spool to seal it.
            let publication = producer.publication();
            let _publication: tokio::sync::OwnedRwLockReadGuard<()> = publication.enter().await;
            let (position, recovered) = producer
                .position(&binding.name, positions, store)
                .await
                .map_err(|error| error.to_string())?;
            if !recovered
                && position.cursor.is_null()
                && position.carry.is_null()
                && position.capture_failures.is_empty()
            {
                continue;
            }
            return Err(format!(
                "spool {} is absent after saved progress; restore it before draining",
                binding.input.display()
            ));
        }
        let mut spool = SpoolReader::open(connection.clock, format, &binding, positions)?;
        producer.monitor(&binding.name, spool.health.clone());
        spool
            .publish(
                &mut producer,
                store,
                positions,
                source.as_ref(),
                &binding,
                Mode::Drain,
            )
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}
