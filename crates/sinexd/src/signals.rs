//! The host's deliverer. Sinex's rules are read through its own query
//! engine and evaluated by the shared evaluator; evaluator reports other
//! products forward are taken in beside them; the one host policy dispatches
//! every firing; the outlets show, send away, write or run what it dispatches.
use crate::{Error, Result};
mod config;
mod evaluate;
mod outlets;
use crate::api::Api;
use crate::writer::WriteError;
pub(crate) use config::Config;
use sinex_model::batch::ReadMark;
use sinex_model::event_types::signal::{
    DeliveryRecorded, OutcomeRecorded, ReportReceived, SignalRecord,
};
use sinex_model::{Class, EventPayload, Timestamp};
use sinex_store::signals::{Checkpoint, Commit, Deliveries, Evidence, Forwarded, Pending};
use sqlx::Connection;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

/// The product that owns Sinex's own rules and the deliverer's summaries.
const PRODUCT: &str = "sinex";
/// The derivation that writes deliveries.
pub(crate) const DELIVERIES: &str = "sinex.signals.deliveries";
/// Why a cancelled delivery was not sent: the readings it cited no longer
/// remain live.
const BASIS_CHANGED: &str = "basis_changed";

fn millis(at: Timestamp) -> Result<i64> {
    i64::try_from(at.unix_ns() / 1_000_000).map_err(Error::from)
}
fn deadline_millis(at: Timestamp) -> Result<i64> {
    // The host wakes on whole milliseconds. A fractional deadline must
    // remain in the future until the source relation actually changes.
    i64::try_from((at.unix_ns() + 999_999).div_euclid(1_000_000)).map_err(Error::from)
}
fn timestamp(at: i64) -> Result<Timestamp> {
    Timestamp::from_unix_ns(i128::from(at) * 1_000_000).map_err(Error::from)
}

pub(crate) const SOURCE: sinex_store::query::signals::WatchSource =
    sinex_store::query::signals::WatchSource {
        name: sinex_sources::sources::request::signals::REQUEST.spec.name,
        parser: sinex_sources::sources::request::signals::REQUEST
            .spec
            .parser,
        notification: sinex_model::event_types::session::NotificationShown::EVENT_TYPE,
    };

enum Step {
    /// A step committed; its outlets may run.
    Committed,
    /// The rules were evaluated and nothing came of it. The state is kept
    /// in memory until it is worth a write.
    Held,
    /// Another step committed first; start again from the saved state.
    Again,
    /// Nothing to do until the store changes, the instant passes, or the
    /// desktop deliverer reports.
    Wait { due: Option<i64>, incomplete: bool },
}

/// Evaluated state that owes nothing. The whole checkpoint is one value of
/// about 200 bytes per watched source, too much to rewrite after every commit
/// of a busy host. A crash loses what a stop of at most a minute would.
struct Held {
    revision: u64,
    checkpoint: Checkpoint,
    since: Instant,
    last: Instant,
}

impl Held {
    /// Once commits pause, or after a minute of them.
    fn due(&self) -> Instant {
        (self.last + Duration::from_secs(10)).min(self.since + Duration::from_secs(60))
    }
}

/// What each rule matches now. A recovery held only in memory would make a
/// relapse after a crash look like the old problem going on.
#[derive(PartialEq, serde::Deserialize)]
struct Matches {
    rules: BTreeMap<String, Matched>,
}

#[derive(PartialEq, serde::Deserialize)]
struct Matched {
    rows: BTreeMap<String, serde::de::IgnoredAny>,
    /// A value, so that a checkpoint without the field is refused.
    threshold: serde_json::Value,
}

/// The parts of the state a restart could not work out again from the stored
/// readings. A step that changes one of them is saved at once.
fn owed(state: &Checkpoint) -> Result<impl PartialEq + use<>> {
    let matches: Matches = serde_json::from_value(serde_json::to_value(&state.evaluator)?)?;
    let held: Vec<_> = state
        .host
        .held()
        .map(|held| held.fired.id.clone())
        .collect();
    let versions: Vec<_> = state
        .rules
        .values()
        .map(|rule| rule.active.version.clone())
        .collect();
    Ok((
        versions,
        matches,
        state.evaluator.incomplete(),
        state.evaluator.pending_count(),
        held,
        state.open.keys().cloned().collect::<Vec<_>>(),
        state.outbox.clone(),
        state.forwarded.clone(),
        state.cancelled.clone(),
    ))
}

/// What every part of the deliverer reads: the daemon, the deployment's
/// signal settings and their public identity, the logical day and the
/// derivation run that writes deliveries.
struct Host<'a> {
    api: &'a Api,
    config: &'a Config,
    calendar: &'a ::signals::DayCalendar,
    settings_identity: &'a str,
    run: sinex_model::RunId,
}

pub(crate) async fn run(
    api: Api,
    settings_identity: String,
    mut commits: watch::Receiver<u64>,
    mut read_models: watch::Receiver<()>,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    let config =
        api.source_config.signals.clone().ok_or_else(|| {
            Error::not_configured("the deliverer requires configured host policy")
        })?;
    let calendar = ::signals::DayCalendar::new(api.context().clock()?.day);
    let run = {
        let mut conn = api.reads.acquire().await?;
        sinex_store::runs::start(
            &mut conn,
            &sinex_store::runs::Manifest {
                name: DELIVERIES,
                kind: "derivation",
                version: "1",
                build: crate::build_identity::current()?,
                emits: &[DeliveryRecorded::EVENT_TYPE],
            },
            &api.host,
        )
        .await?
    };
    let host = Host {
        api: &api,
        config: &config,
        calendar: &calendar,
        settings_identity: &settings_identity,
        run,
    };
    let (notices, mut updates, worker) = outlets::notifications(&api, &config).await?;
    let mut resumed = false;
    let mut source_changes = BTreeMap::new();
    // The first snapshot must also cover progress while signals were offline.
    // Keep a wake across a stale write or an unchanged clock until committed.
    let mut recheck = true;
    let mut held: Option<Held> = None;
    // Requests sent to the desktop deliverer by this process, so a request
    // whose result is not persisted yet is not sent again.
    let mut requested = BTreeSet::new();
    let mut outcome = async {
        loop {
            if *stop.borrow() || worker.is_finished() {
                break;
            }
            // Desktop state commits before the deliverer goes on.
            if let Ok(update) = updates.try_recv() {
                persist_update(&host, update).await?;
                continue;
            }
            if held
                .as_ref()
                .is_some_and(|held| held.due() <= Instant::now())
            {
                save_held(&host, &mut held).await?;
            }
            commits.borrow_and_update();
            if recheck {
                read_models.borrow_and_update();
            }
            let step = step(
                &host,
                resumed,
                recheck,
                &mut source_changes,
                &mut held,
                Timestamp::now,
            );
            match step.await? {
                Step::Committed => {
                    resumed = true;
                    recheck = false;
                    dispatch(&host, &notices, &mut requested).await?;
                }
                Step::Held => recheck = false,
                Step::Again => {}
                Step::Wait { due, incomplete } => {
                    let save = held.as_ref().map(Held::due);
                    tokio::select! {
                        _ = commits.changed() => {}
                        _ = stop.changed() => {}
                        update = updates.recv() => if let Some(update) = update {
                            persist_update(&host, update).await?;
                        },
                        _ = wait_until(due) => {}
                        () = tokio::time::sleep_until(save.unwrap_or_else(Instant::now)),
                            if save.is_some() => {}
                        changed = read_models.changed(), if incomplete => {
                            if changed.is_err() {
                                break;
                            }
                            recheck = true;
                        }
                    }
                }
            }
        }
        save_held(&host, &mut held).await
    }
    .await;
    // Closing the channel stops the deliverer; what it reports until then is
    // still persisted.
    drop(notices);
    let mut worker = worker;
    loop {
        tokio::select! {
            result = &mut worker => return outcome.and(result?),
            update = updates.recv() => match update {
                Some(update) => if let Err(failure) = persist_update(&host, update).await {
                    outcome = Err(failure);
                },
                None => return outcome.and(worker.await?),
            },
        }
    }
}

/// The saved checkpoint and its revision, or a fresh one before the first
/// step commits.
async fn load(
    host: &Host<'_>,
    conn: &mut sqlx::PgConnection,
    now: Timestamp,
) -> Result<(Option<u64>, Checkpoint)> {
    if let Some(saved) = sinex_store::signals::load(conn, &host.api.host).await? {
        return Ok((Some(saved.revision), saved.checkpoint));
    }
    let start = millis(now)?.saturating_sub(1);
    Ok((
        None,
        Checkpoint {
            settings_identity: host.settings_identity.into(),
            evaluator: ::signals::Evaluator::new(start, vec![], host.calendar)?,
            host: host.config.host_policy(),
            notifications: Default::default(),
            rules: Default::default(),
            cancelled: Default::default(),
            open: Default::default(),
            outbox: Default::default(),
            forwarded: Default::default(),
            reports_seq: -1,
            observed_seq: -1,
        },
    ))
}

/// One step of the deliverer: evaluate the rules if their inputs changed, take
/// in forwarded reports, advance the evaluator and the host policy to now,
/// and commit what was dispatched together with the new checkpoint.
async fn step(
    host: &Host<'_>,
    resumed: bool,
    recheck: bool,
    source_changes: &mut BTreeMap<String, i64>,
    held: &mut Option<Held>,
    clock: impl FnOnce() -> Timestamp,
) -> Result<Step> {
    let (api, config, calendar) = (host.api, host.config, host.calendar);
    let mut conn = api.reads.acquire().await?;
    let now = clock();
    if let Some(kept) = held.as_ref()
        && sinex_store::signals::revision(&mut conn, &api.host).await? != Some(kept.revision)
    {
        // An outlet's record was saved meanwhile. Its state is the current
        // one, and the rules are read again from there.
        *held = None;
    }
    let (revision, mut state) = match held.as_ref() {
        Some(kept) => (Some(kept.revision), kept.checkpoint.clone()),
        None => load(host, &mut conn, now).await?,
    };
    let before = owed(&state)?;
    let at = millis(now)?;
    // Outlet settings are private and deliberately absent from the public identity.
    let settings = config.host_settings();
    let settings_changed = state.settings_identity != host.settings_identity
        || state.host.settings() != &settings
        || state.host.budget.per_hour != config.interrupt_budget_per_hour;
    if settings_changed {
        state.settings_identity = host.settings_identity.into();
        state.host.set_settings(settings);
        state.host.budget.per_hour = config.interrupt_budget_per_hour;
    }
    let mut tx = sinex_store::query::query_snapshot(&mut conn).await?;
    let seq = sinex_store::query::current_seq(&mut tx).await?;
    // Work the host policy holds that is already due (a snooze ended, a
    // forwarded firing for an earlier instant) is due now, never dropped.
    let due = state
        .evaluator
        .next_due()
        .into_iter()
        .chain(state.host.next_due())
        .chain(source_changes.values().copied())
        .min();
    // An incomplete evaluation has no answer yet. The read-model commit
    // that completes it need not move the writer's sequence number.
    let incomplete = !state.evaluator.incomplete().is_empty();
    // Rebuild the in-memory deadlines when resuming, even at the same cut.
    let reselect = revision.is_none()
        || !resumed
        || state.observed_seq != seq
        || !state.cancelled.is_empty()
        || (recheck && incomplete);
    if !settings_changed && !reselect && due.is_none_or(|due| due > at) {
        tx.rollback().await?;
        return Ok(Step::Wait { due, incomplete });
    }
    if at <= state.evaluator.now() {
        tx.rollback().await?;
        return Ok(Step::Wait {
            due: Some(state.evaluator.now().saturating_add(1)),
            incomplete: false,
        });
    }
    let read_mark = sinex_store::admission::read_mark(&mut tx).await?;
    let due_sources = if reselect {
        BTreeSet::new()
    } else {
        source_changes
            .iter()
            .filter(|(_, due)| **due <= at)
            .map(|(id, _)| id.clone())
            .collect()
    };
    let next_changes = if reselect || !due_sources.is_empty() {
        let next = evaluate::evaluate(
            host,
            &mut tx,
            &mut state,
            now,
            seq,
            read_mark,
            (!reselect).then_some(&due_sources),
        )
        .await?;
        // An advance also visits the previous checkpoint instant. Retracting
        // there would immediately fire again from the refused observation.
        for id in std::mem::take(&mut state.cancelled) {
            state.evaluator.retract(&id, at)?;
        }
        next
    } else {
        BTreeMap::new()
    };
    absorb_reports(&mut tx, &mut state, seq).await?;
    tx.commit().await?;
    // After a restart, what was observed while down is taken in without
    // dispatching anything for past instants.
    let output = if resumed {
        state.evaluator.advance(at, calendar, &mut state.host)
    } else {
        state.evaluator.resume(at, calendar, &mut state.host)
    }?;
    let inputs = watch_inputs(&output.deliveries);
    let (deliveries, mut records) = record_output(config, &mut state, output, read_mark, now)?;
    state
        .cancelled
        .extend(changed_basis(&mut conn, &deliveries).await?);
    let deliveries = cancel(&mut state, deliveries, &mut records, now)?;
    // Never claim a later writer position. The next step must still see
    // everything that committed during evaluation, even on a busy replay.
    state.observed_seq = seq;
    let keep_deadlines = || {
        // A stale write keeps the deadlines from the last accepted read.
        if reselect {
            *source_changes = next_changes;
        } else {
            for id in due_sources {
                source_changes.remove(&id);
            }
            source_changes.extend(next_changes);
        }
    };
    if let Some(revision) = revision
        && resumed
        && !settings_changed
        && deliveries.is_empty()
        && records.is_empty()
        && before == owed(&state)?
    {
        keep_deadlines();
        let last = Instant::now();
        *held = Some(Held {
            revision,
            checkpoint: state,
            since: held.as_ref().map_or(last, |held| held.since),
            last,
        });
        return Ok(Step::Held);
    }
    let commit = Commit {
        host: api.host.clone(),
        class: Class::Guarded,
        deliveries: (!deliveries.is_empty()).then_some(Deliveries {
            inputs,
            run: host.run,
            events: deliveries,
        }),
        expected_revision: revision,
        checkpoint: state,
    };
    // A conflicting commit retries the step. A basis that changed after the
    // check above is found by the next step's check and cancelled there, so
    // the same frozen inputs are never retried twice.
    match persist(api, &mut conn, records, commit, now).await {
        Ok(()) => {
            keep_deadlines();
            *held = None;
            Ok(Step::Committed)
        }
        Err(Error::Write(WriteError::Stale(_))) => Ok(Step::Again),
        Err(error) => Err(error),
    }
}

/// Take in the evaluator reports other products forwarded since the last
/// step. A firing remembers the reading that carried it, which becomes its
/// delivery's parent.
async fn absorb_reports(
    conn: &mut sqlx::PgConnection,
    state: &mut Checkpoint,
    seq: i64,
) -> Result<()> {
    sinex_store::query::set_grants(conn, "guarded").await?;
    let reports =
        sinex_store::signals::reports(conn, ReportReceived::EVENT_TYPE, state.reports_seq, seq)
            .await?;
    for report in reports {
        if report.payload.get("withheld").is_some() {
            continue;
        }
        let Ok(received) = serde_json::from_value::<ReportReceived>(report.payload) else {
            continue;
        };
        // A producer clears or retracts only its own product's deliveries.
        if let ::signals::Report::Cleared { delivery, .. }
        | ::signals::Report::Retracted { delivery, .. } = &received.report
        {
            let product = state
                .open
                .get(delivery)
                .map(|open| &open.fired.trigger.rule.product)
                .or_else(|| {
                    state
                        .host
                        .held()
                        .find(|held| held.fired.id == *delivery)
                        .map(|held| &held.fired.trigger.rule.product)
                });
            if product != Some(&received.family) {
                continue;
            }
        }
        if let ::signals::Report::Fired(fired) = received.report {
            let id = fired.id.clone();
            if state.host.submit_fired(*fired) {
                state.forwarded.insert(
                    id,
                    Forwarded {
                        report: report.event,
                        class: report.class,
                    },
                );
            }
        } else {
            state.host.absorb([received.report]);
        }
    }
    state.reports_seq = seq;
    Ok(())
}

/// A new same-name rule can override a shipped watch. Disk and source
/// warnings can also recover without archiving the original measurement.
fn watch_inputs(deliveries: &[::signals::Delivery]) -> sinex_store::signals::WatchInputs {
    let mut inputs = sinex_store::signals::WatchInputs::default();
    for delivery in deliveries {
        let fired = &delivery.fired;
        let rule = &fired.trigger.rule;
        if rule.product == PRODUCT {
            inputs.rules.push(fired.rule_name.clone());
            let names = fired.basis.iter().map(|row| row.occurrence.id.clone());
            if rule.id.starts_with("source/") {
                inputs.sources.extend(names);
            } else if rule.id.starts_with("storage/") {
                inputs.filesystems.extend(names);
            }
        }
    }
    inputs
}

/// Turn one advance's output into events and outlet work: a derived
/// delivery event per delivery, an outcome record per outcome, and the
/// notices, clears, values and actions the outlets still owe.
#[allow(clippy::type_complexity)]
fn record_output(
    config: &Config,
    state: &mut Checkpoint,
    output: ::signals::AdvanceOutput,
    read_mark: ReadMark,
    now: Timestamp,
) -> Result<(Vec<(sinex_model::Event, ReadMark)>, Vec<SignalRecord>)> {
    let mut deliveries = Vec::new();
    let mut records = Vec::new();
    let desktop = config.notifications.is_some();
    'delivery: for mut delivery in output.deliveries {
        let id = delivery.id().to_owned();
        let rule = &delivery.fired.trigger.rule;
        let own = (rule.product == PRODUCT)
            .then(|| state.rules.get(&rule.id))
            .flatten()
            .cloned();
        let (mut parents, class) = match (&own, state.forwarded.remove(&id)) {
            (Some(own), _) => (vec![own.event], own.class),
            (None, Some(forwarded)) => (vec![forwarded.report], forwarded.class),
            (None, None) => {
                return Err(Error::internal(format!(
                    "delivery {id} names neither a rule this host runs nor a forwarded report"
                )));
            }
        };
        // Strip private inputs before building the event, keeping an open
        // delivery or constructing any outlet. Forwarded evidence is opaque.
        let mut oldest: Option<ReadMark> = None;
        if own.is_some() {
            for row in &mut delivery.fired.basis {
                let Evidence { result, inputs } = serde_json::from_value(row.evidence.take())?;
                let Some(inputs) = inputs else {
                    state.cancelled.insert(id);
                    continue 'delivery;
                };
                row.evidence = result;
                parents.extend(inputs.parents);
                oldest = oldest
                    .into_iter()
                    .chain([inputs.read])
                    .min_by_key(|read| (read.changes, read.tombstoned));
            }
        }
        let read = oldest.unwrap_or(read_mark);
        parents.sort_unstable();
        parents.dedup();
        let recorded = DeliveryRecorded {
            delivery_id: id.clone(),
            delivery: delivery.clone(),
            handed_at: timestamp(delivery.at)?,
        };
        deliveries.push((
            sinex_model::Event::build(
                &recorded,
                sinex_sources::sources::request::signals::REQUEST.spec.name,
                sinex_model::Origin::Derived { parents },
                sinex_model::ReadingOrder(i64::try_from(now.unix_ns())?),
                *canonical_json::canonical_hash("sinex-signal-delivery", &recorded)
                    .map_err(|error| Error::internal(error.to_string()))?
                    .as_bytes(),
                class,
            )?,
            read,
        ));
        match &delivery.decision {
            decision if decision.interrupts() => {
                if desktop {
                    state.outbox.insert(
                        id.clone(),
                        Pending::Notice {
                            notice: outlets::notice(&delivery, 0),
                        },
                    );
                }
            }
            ::signals::Decision::Run => {
                let reference = outlets::reference(&delivery);
                let rule = own.as_ref().map(|own| &own.active.rule);
                let pending = match delivery.fired.channel {
                    ::signals::Channel::Value => {
                        rule.and_then(|rule| rule.target.clone())
                            .map(|target| Pending::Value {
                                target,
                                delivery: Box::new(delivery.clone()),
                            })
                    }
                    ::signals::Channel::Action => rule
                        .and_then(|rule| rule.command.clone())
                        .map(|command| Pending::Action { command, reference }),
                    _ => None,
                };
                match pending {
                    Some(pending) => {
                        state.outbox.insert(id.clone(), pending);
                    }
                    // A forwarded value or action names its own product's
                    // configured outlet, which this host does not hold.
                    None => records.push(outcome(
                        &id,
                        ::signals::Outcome::Attempt {
                            result: ::signals::AttemptResult::NotSent(
                                "outlet_not_configured_on_this_host".into(),
                            ),
                        },
                        now,
                    )),
                }
            }
            _ => {}
        }
        if delivery.fired.current {
            state.open.insert(id, delivery);
        }
    }
    for record in output.outcomes {
        let id = record.delivery.clone();
        match &record.outcome {
            ::signals::Outcome::Cleared => {
                state.open.remove(&id);
                // A notice not yet shown is never shown; one shown is closed.
                // A notice already handed to the desktop deliverer but not yet
                // begun is closed too: requests reach it in order.
                let owed = matches!(state.outbox.get(&id), Some(Pending::Notice { .. }));
                if owed {
                    state.outbox.remove(&id);
                }
                if owed || state.notifications.attempt(&id).is_some() {
                    state.outbox.insert(id.clone(), Pending::Clear);
                }
            }
            ::signals::Outcome::Released { decision } if decision.interrupts() && desktop => {
                let shown = state
                    .notifications
                    .attempt(&id)
                    .map(|attempt| &attempt.notice);
                let showing = shown.map_or(0, |notice| notice.showing.saturating_add(1));
                // A current-state notice is shown from its delivery with the
                // new decision; a snoozed historical one as it was shown.
                let notice = match (state.open.get(&id), shown) {
                    (Some(delivery), _) => {
                        let mut released = delivery.clone();
                        released.decision = decision.clone();
                        Some(outlets::notice(&released, showing))
                    }
                    (None, Some(notice)) => Some(::signals::notifications::Notice {
                        showing,
                        ..notice.clone()
                    }),
                    (None, None) => None,
                };
                if let Some(notice) = notice {
                    state.outbox.insert(id.clone(), Pending::Notice { notice });
                }
            }
            _ => {}
        }
        records.push(outcome(&id, record.outcome, timestamp(record.at)?));
    }
    if desktop {
        for summary in output.summaries {
            state.outbox.insert(
                summary.id.clone(),
                Pending::Notice {
                    notice: ::signals::notifications::Notice::for_summary(
                        &summary,
                        PRODUCT,
                        "dialog-information",
                        "status",
                    ),
                },
            );
        }
    }
    // A forwarded firing the host policy dropped no longer needs its report.
    let held: BTreeSet<&str> = state
        .host
        .held()
        .map(|held| held.fired.id.as_str())
        .collect();
    state.forwarded.retain(|id, _| held.contains(id.as_str()));
    Ok((deliveries, records))
}

/// The deliveries whose cited readings no longer stand: one was archived (by
/// a replay or a lifecycle step) or the privacy policy changed since they
/// were selected.
async fn changed_basis(
    conn: &mut sqlx::PgConnection,
    deliveries: &[(sinex_model::Event, ReadMark)],
) -> Result<BTreeSet<String>> {
    let mut changed = BTreeSet::new();
    for (event, _) in deliveries {
        let parents: Vec<uuid::Uuid> = match &event.origin {
            sinex_model::Origin::Derived { parents } => parents.iter().map(|id| id.0).collect(),
            sinex_model::Origin::Record { .. } => Vec::new(),
        };
        if !sinex_store::admission::readings_live(conn, &parents).await? {
            changed.insert(delivery_id(event)?);
        }
    }
    Ok(changed)
}

fn delivery_id(event: &sinex_model::Event) -> Result<String> {
    event.payload["delivery_id"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| Error::internal("a delivery lacks its identity"))
}

/// A changed or unrecoverable basis leaves only a not-sent outcome. The
/// checkpoint makes the next step read the rules again before retraction.
fn cancel(
    state: &mut Checkpoint,
    deliveries: Vec<(sinex_model::Event, ReadMark)>,
    records: &mut Vec<SignalRecord>,
    now: Timestamp,
) -> Result<Vec<(sinex_model::Event, ReadMark)>> {
    if state.cancelled.is_empty() {
        return Ok(deliveries);
    }
    let mut kept = Vec::with_capacity(deliveries.len());
    for (event, read) in deliveries {
        if !state.cancelled.contains(&delivery_id(&event)?) {
            kept.push((event, read));
        }
    }
    records.retain(|record| {
        !matches!(record, SignalRecord::Outcome(recorded) if state.cancelled.contains(&recorded.delivery_id))
    });
    for id in &state.cancelled {
        state.outbox.remove(id);
        state.open.remove(id);
        records.push(outcome(
            id,
            ::signals::Outcome::Attempt {
                result: ::signals::AttemptResult::NotSent(BASIS_CHANGED.into()),
            },
            now,
        ));
    }
    Ok(kept)
}

fn outcome(delivery: &str, outcome: ::signals::Outcome, at: Timestamp) -> SignalRecord {
    SignalRecord::Outcome(Box::new(OutcomeRecorded {
        delivery_id: delivery.into(),
        outcome,
        recorded_at: at,
    }))
}

/// Notices already begun by the desktop deliverer leave the outbox: their
/// attempt is in its persisted state from then on.
fn drop_begun_notices(state: &mut Checkpoint) {
    let notifications = &state.notifications;
    state.outbox.retain(|id, pending| match pending {
        Pending::Notice { notice } => notifications
            .attempt(id)
            .is_none_or(|attempt| attempt.notice.showing < notice.showing),
        // Kept until the deliverer has closed it, or while its notice may
        // still be on the way to the deliverer.
        Pending::Clear => notifications
            .attempt(id)
            .is_none_or(|attempt| attempt.active),
        Pending::Value { .. } | Pending::Action { .. } => true,
    });
}

async fn persist(
    api: &Api,
    conn: &mut sqlx::PgConnection,
    records: Vec<SignalRecord>,
    mut commit: Commit,
    at: Timestamp,
) -> Result<()> {
    drop_begun_notices(&mut commit.checkpoint);
    let writer = api
        .writer
        .as_ref()
        .ok_or_else(|| Error::not_configured("watches require the writer"))?;
    if records.is_empty() {
        writer.submit_signals(None, Box::new(commit), None).await?;
        return Ok(());
    }
    crate::submit::request(
        conn,
        writer,
        &api.blobs,
        Arc::new(sinex_sources::sources::request::signals::REQUEST.source()),
        &format!("signals.host:{}", api.host),
        &api.host,
        sinex_sources::sources::request::signals::REQUEST
            .material(&records, "sinexd", "host", &api.host, at),
        crate::submit::Admission::Signals(Box::new(commit)),
    )
    .await?;
    Ok(())
}

/// Write the state kept in memory, unless another step was saved since.
async fn save_held(host: &Host<'_>, held: &mut Option<Held>) -> Result<()> {
    let Some(kept) = held.take() else {
        return Ok(());
    };
    let mut conn = host.api.reads.acquire().await?;
    let commit = Commit {
        host: host.api.host.clone(),
        class: Class::Guarded,
        deliveries: None,
        expected_revision: Some(kept.revision),
        checkpoint: kept.checkpoint,
    };
    match persist(host.api, &mut conn, vec![], commit, Timestamp::now()).await {
        Err(Error::Write(WriteError::Stale(_))) => Ok(()),
        result => result,
    }
}

/// A missing outbox entry needs no write. An empty record list still
/// commits the checkpoint under the revision that was read.
async fn update_outlet(
    host: &Host<'_>,
    change: impl FnOnce(&mut Checkpoint, Timestamp) -> Result<Option<Vec<SignalRecord>>>,
) -> Result<bool> {
    let api = host.api;
    let mut conn = api.reads.acquire().await?;
    let at = Timestamp::now();
    let (expected_revision, mut checkpoint) = load(host, &mut conn, at).await?;
    let Some(records) = change(&mut checkpoint, at)? else {
        return Ok(false);
    };
    let commit = Commit {
        host: api.host.clone(),
        class: Class::Guarded,
        deliveries: None,
        expected_revision,
        checkpoint,
    };
    persist(api, &mut conn, records, commit, at).await?;
    Ok(true)
}

async fn persist_update(host: &Host<'_>, update: delivery::NotificationUpdate) -> Result<()> {
    update_outlet(host, |state, at| {
        state.notifications = update.state;
        let now = millis(at)?;
        // A snooze holds the notice again. Its end wakes the deliverer.
        let mut records = Vec::new();
        for receipt in &update.receipts {
            for record in state.host.apply_receipt(receipt, now).outcomes {
                records.push(outcome(
                    &record.delivery,
                    record.outcome,
                    timestamp(record.at)?,
                ));
            }
        }
        Ok(Some(records))
    })
    .await?;
    // The commit survives cancellation of its waiter.
    update.persisted.send(()).ok();
    Ok(())
}

/// Run the outlets the committed outbox still owes. Notices and clears go to
/// the desktop deliverer; a value or an action is recorded unknown, committed,
/// and only then run, so a restart never runs it twice.
async fn dispatch(
    host: &Host<'_>,
    notices: &mpsc::UnboundedSender<delivery::NotificationRequest>,
    requested: &mut BTreeSet<String>,
) -> Result<()> {
    let state = {
        let mut conn = host.api.reads.acquire().await?;
        load(host, &mut conn, Timestamp::now()).await?.1
    };
    requested.retain(|request| {
        request
            .split(' ')
            .nth(1)
            .is_some_and(|id| state.outbox.contains_key(id))
    });
    for (id, pending) in state.outbox {
        match pending {
            Pending::Notice { notice } => {
                if requested.insert(format!("show {id} {}", notice.showing)) {
                    notices.send(delivery::NotificationRequest::Deliver(Box::new(notice)))?;
                }
            }
            Pending::Clear => {
                // A clear for a notice never sent from this process, and never
                // begun, has nothing to close.
                if state.notifications.attempt(&id).is_none()
                    && !requested.iter().any(|request| {
                        request.starts_with("show ") && request.split(' ').nth(1) == Some(&id)
                    })
                {
                    update_outlet(host, |state, _| {
                        Ok(state.outbox.remove(&id).map(|_| vec![]))
                    })
                    .await?;
                    continue;
                }
                if requested.insert(format!("clear {id}")) {
                    notices.send(delivery::NotificationRequest::Clear(id))?;
                }
            }
            effect @ (Pending::Value { .. } | Pending::Action { .. }) => {
                if !record_effect(host, &id, ::signals::AttemptResult::Unknown).await? {
                    continue;
                }
                let result = outlets::effect(host.config, &effect).await;
                // An uncertain effect keeps its committed unknown.
                if result != ::signals::AttemptResult::Unknown {
                    record_effect(host, &id, result).await?;
                }
            }
        }
    }
    Ok(())
}

/// Record one outlet attempt for a value or action. The first record, the
/// unknown before the effect, also removes it from the outbox; it returns
/// false when another step already took it.
async fn record_effect(
    host: &Host<'_>,
    id: &str,
    result: ::signals::AttemptResult,
) -> Result<bool> {
    update_outlet(host, |state, at| {
        if result == ::signals::AttemptResult::Unknown && state.outbox.remove(id).is_none() {
            return Ok(None);
        }
        Ok(Some(vec![outcome(
            id,
            ::signals::Outcome::Attempt { result },
            at,
        )]))
    })
    .await
}

async fn wait_until(due: Option<i64>) {
    match due {
        Some(due) => {
            let now = millis(Timestamp::now()).unwrap_or(due);
            tokio::time::sleep(Duration::from_millis(
                u64::try_from(due.saturating_sub(now)).unwrap_or(0),
            ))
            .await;
        }
        None => std::future::pending::<()>().await,
    }
}

#[cfg(test)]
mod tests;
