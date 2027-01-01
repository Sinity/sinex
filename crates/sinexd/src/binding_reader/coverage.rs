//! A read outcome is worth recording even when no source record changed. Each binding
//! on each host has one current coverage reading; a newer one is admitted only
//! when the state or reason changes, or a scheduled source needs a recent
//! read time. Unchanged reads between those updates write nothing.
use crate::material_access::Access;
use crate::stage::Totals;
use crate::writer::{Priority, WriterHandle};
use crate::{Error, Result};
use sinex_model::event_types::coverage::{CoverageCompleteness, CoverageState, SourceCoverage};
use sinex_model::{Class, EventPayload, KindRef, RunId, Timestamp};
use sinex_source_core::Binding;
use sinex_sources::sources::request::coverage;
use sinex_store::{Blobs, bindings};
use sqlx::PgConnection;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

/// Why a successful read establishes no observed coverage. One reason for
/// every successful read, so a binding that alternates between new records
/// and none stays in one state.
const READ_SUCCEEDED: &str = "input read successfully; temporal coverage is not declared";

pub(crate) fn outcome(
    binding: &Binding,
    started_at: Timestamp,
    result: &Result<Totals>,
) -> SourceCoverage {
    let (state, reason, events, failures) = match result {
        Ok(totals) if totals.accounting.failures == 0 => (
            CoverageState::RecordedUnknownCoverage,
            Some(READ_SUCCEEDED.into()),
            totals.accounting.readings,
            0,
        ),
        Ok(totals) => (
            CoverageState::Partial,
            Some("some source records failed to parse".into()),
            totals.accounting.readings,
            totals.accounting.failures,
        ),
        Err(error) => (CoverageState::Missing, Some(error.to_string()), 0, 1),
    };
    SourceCoverage {
        observed_run: None,
        observed_class: binding.settings.class,
        observed_source: binding.source.clone(),
        binding: binding.name.clone(),
        host: binding.settings.host.clone(),
        started_at,
        ended_at: Timestamp::now(),
        state,
        reason,
        completeness: CoverageCompleteness::Unknown,
        bounded_by: "read attempt; source coverage interval is unknown".into(),
        events,
        failures,
    }
}

/// A binding's coverage identity: its name and host.
type Key = (String, String);

struct Reading {
    source: String,
    class: Option<Class>,
    state: CoverageState,
    reason: Option<String>,
    ended_at: Timestamp,
}

/// Why a binding's missing reading was replaced without a read: discovery on
/// its host no longer plans it, so its failure is not a current one.
pub(crate) const NOT_PLANNED: &str =
    "binding is no longer planned on this host; its input was moved or removed";

impl From<&SourceCoverage> for Reading {
    fn from(row: &SourceCoverage) -> Self {
        Self {
            source: row.observed_source.clone(),
            class: row.observed_class,
            state: row.state,
            reason: row.reason.clone(),
            ended_at: row.ended_at,
        }
    }
}

/// The coverage a reader has admitted, the observations waiting to be
/// admitted, and the one open run per host that admits them.
#[derive(Default)]
pub(crate) struct Coverage {
    current: BTreeMap<Key, Reading>,
    pending: Vec<SourceCoverage>,
    runs: BTreeMap<String, RunId>,
}

impl Coverage {
    /// Coverage that continues from the current readings stored for `host`, so
    /// a restarted reader writes nothing for a binding whose state is unchanged.
    pub(crate) async fn stored(conn: &mut PgConnection, host: &str) -> Result<Self> {
        let payloads = bindings::observations(
            conn,
            &KindRef {
                name: SourceCoverage::EVENT_TYPE.into(),
                version: SourceCoverage::VERSION,
            },
        )
        .await?;
        let mut current = BTreeMap::new();
        for payload in payloads {
            let row: SourceCoverage = serde_json::from_value(payload)?;
            if row.host == host {
                let reading = Reading::from(&row);
                current.insert((row.binding, row.host), reading);
            }
        }
        Ok(Self {
            current,
            ..Self::default()
        })
    }

    /// Queue a changed outcome or refresh the time of a scheduled read. Use
    /// half the cadence to leave time for the next read before status reports
    /// a missed poll.
    pub(crate) fn observe(&mut self, observation: SourceCoverage, every: Option<Duration>) {
        self.pending.retain(|waiting| {
            (&waiting.binding, &waiting.host) != (&observation.binding, &observation.host)
        });
        let key = (observation.binding.clone(), observation.host.clone());
        if self.current.get(&key).is_none_or(|current| {
            current.state != observation.state
                || current.reason != observation.reason
                || (observation.state != CoverageState::Missing
                    && every.is_some_and(|interval| {
                        let elapsed = observation.ended_at.unix_ns() - current.ended_at.unix_ns();
                        u128::try_from(elapsed).is_ok_and(|ns| ns >= (interval / 2).as_nanos())
                    }))
        }) {
            self.pending.push(observation);
        }
    }

    /// Take over from `other` what it holds for the bindings `taken` accepts.
    /// Two sets of rounds read different bindings at once, and each keeps the
    /// coverage of its own.
    pub(crate) fn take(&mut self, other: &mut Self, taken: impl Fn(&str) -> bool) {
        let (moved, kept) = std::mem::take(&mut other.current)
            .into_iter()
            .partition(|((binding, _), _)| taken(binding));
        other.current = kept;
        self.current.extend::<BTreeMap<_, _>>(moved);
        self.pending.extend(
            other
                .pending
                .extract_if(.., |waiting| taken(&waiting.binding)),
        );
    }

    /// Whether `binding` on `host` has a current reading.
    pub(crate) fn has_reading(&self, binding: &str, host: &str) -> bool {
        self.current
            .contains_key(&(binding.to_owned(), host.to_owned()))
    }

    /// Replace the missing reading of each binding on `host` of a source in
    /// `sources` that `planned` no longer names. Such a binding is never read
    /// again, so without a newer reading its old failure would keep its source
    /// stalled. The missing reading stays in history; only bindings of sources
    /// this plan covers are retired, so failures of other inputs remain.
    pub(crate) fn retire_unplanned(
        &mut self,
        host: &str,
        sources: &std::collections::BTreeSet<&str>,
        planned: &std::collections::BTreeSet<&str>,
    ) {
        let at = Timestamp::now();
        let retired: Vec<_> = self
            .current
            .iter()
            .filter(|((binding, on), reading)| {
                on == host
                    && reading.state == CoverageState::Missing
                    && sources.contains(reading.source.as_str())
                    && !planned.contains(binding.as_str())
            })
            .map(|((binding, _), reading)| SourceCoverage {
                observed_run: None,
                observed_class: reading.class,
                observed_source: reading.source.clone(),
                binding: binding.clone(),
                host: host.into(),
                started_at: at,
                ended_at: at,
                state: CoverageState::RecordedUnknownCoverage,
                reason: Some(NOT_PLANNED.into()),
                completeness: CoverageCompleteness::Unknown,
                bounded_by: sinex_model::event_types::coverage::DISCOVERY_ONLY.into(),
                events: 0,
                failures: 0,
            })
            .collect();
        for observation in retired {
            self.observe(observation, None);
        }
    }

    /// Admit every waiting observation. One that fails is reported in
    /// `results` and observed again on the binding's next read.
    pub(crate) async fn flush(
        &mut self,
        conn: &mut PgConnection,
        blobs: &Blobs,
        writer: &WriterHandle,
        access: Access<'_>,
        results: &mut Vec<(String, Result<Totals>)>,
    ) {
        for observation in std::mem::take(&mut self.pending) {
            let source = observation.observed_source.clone();
            let key = (observation.binding.clone(), observation.host.clone());
            let reading = Reading::from(&observation);
            match record(conn, blobs, writer, access, &mut self.runs, observation).await {
                Ok(()) => {
                    self.current.insert(key, reading);
                }
                Err(error) => {
                    eprintln!("sinexd: source coverage reading for {source}: {error}");
                    results.push((
                        source,
                        Err(Error::internal(format!("source coverage reading: {error}"))),
                    ));
                }
            }
        }
    }

    /// End the runs that admitted coverage.
    pub(crate) async fn end(self, conn: &mut PgConnection) -> Result<()> {
        for run in self.runs.into_values() {
            sinex_store::runs::end(conn, run).await?;
        }
        Ok(())
    }
}

async fn record(
    conn: &mut PgConnection,
    blobs: &Blobs,
    writer: &WriterHandle,
    access: Access<'_>,
    runs: &mut BTreeMap<String, RunId>,
    observation: SourceCoverage,
) -> Result<()> {
    let binding = format!("source.observation:{}", observation.binding);
    let acquired = coverage::REQUEST.material(observation.clone());
    bindings::save(
        conn,
        &bindings::Stored {
            binding: binding.clone(),
            source: coverage::REQUEST.spec.name.into(),
            input: acquired.input.locator.clone(),
            key_input: None,
            part: None,
            settings: serde_json::json!({"host": observation.host}),
        },
    )
    .await?;
    let minimum_class = sinex_store::privacy::load(
        conn,
        [
            observation.observed_source.as_str(),
            coverage::REQUEST.spec.name,
        ]
        .into_iter(),
    )
    .await?
    .minimum_classes
    .values()
    .copied()
    .max()
    .unwrap_or_default();
    let declared = sinex_sources::sources::specs()
        .into_iter()
        .filter(|spec| spec.name == observation.observed_source)
        .map(|spec| spec.class)
        .max()
        .unwrap_or_default();
    let settings = bindings::load(conn, &observation.binding)
        .await?
        .map(|saved| {
            serde_json::from_value::<sinex_source_core::Settings>(saved.settings).map_err(|error| {
                Error::from(error).within(format!(
                    "binding {} has invalid settings",
                    observation.binding
                ))
            })
        })
        .transpose()?
        .and_then(|settings| settings.class)
        .unwrap_or_default();
    let class = Class::Open
        .max(minimum_class)
        .max(declared)
        .max(settings)
        .max(observation.observed_class.unwrap_or_default());
    let material = crate::material_access::MaterialAccess::new(blobs.clone(), class, access)?;
    let run = match runs.get(&observation.host) {
        Some(run) => *run,
        None => {
            let version = coverage::REQUEST.spec.parser_version.to_string();
            let run = sinex_store::runs::start(
                conn,
                &sinex_store::runs::Manifest {
                    name: coverage::REQUEST.spec.name,
                    kind: "source",
                    version: &version,
                    build: crate::build_identity::current()?,
                    emits: coverage::REQUEST.spec.event_types,
                },
                &observation.host,
            )
            .await?;
            runs.insert(observation.host.clone(), run);
            run
        }
    };
    let result = crate::submit::Submitter {
        host: Some(&observation.host),
        writer,
        source: Arc::new(coverage::REQUEST.source()),
        binding: &binding,
        run,
        material,
        check: Arc::new(|| Ok(())),
        priority: Priority::Live,
        atomic: true,
        batch_events: None,
        registered: None,
    }
    .submit(acquired, serde_json::Value::Null, &mut Totals::default())
    .await;
    let admitted = result?;
    if admitted.outcome.failures != 0 || admitted.outcome.admitted != 1 {
        return Err(Error::internal(
            "read outcome was not admitted as one coverage event",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
