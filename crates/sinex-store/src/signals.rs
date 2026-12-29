//! The host deliverer's checkpoint, committed by the writer in the same
//! transaction as the signal events each step produced.
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use sinex_model::{Class, EventId, Timestamp};
use sqlx::PgConnection;
use std::collections::{BTreeMap, BTreeSet};

/// A rule the evaluator runs, with the authored reading that declared it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Rule {
    pub active: ::signals::ActiveRule,
    pub event: EventId,
    /// The highest class any of its answers read. Its deliveries carry the
    /// rows they matched, so they are stored at least this guarded.
    pub class: Class,
}

/// An outlet a dispatched delivery still needs: a desktop notification, a
/// value written to a configured target, or a configured action command.
/// Removed once its attempt is recorded, so a restart never sends twice.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outlet", rename_all = "snake_case")]
#[expect(
    clippy::large_enum_variant,
    reason = "Only notices selected for delivery need a box. Keep checkpoint reads and clones free of that extra allocation"
)]
pub enum Pending {
    Notice {
        notice: ::signals::notifications::Notice,
    },
    Clear,
    Value {
        target: String,
        delivery: Box<::signals::Delivery>,
    },
    Action {
        command: String,
        reference: String,
    },
}

/// Private evaluator evidence. Only `result` leaves the checkpoint at dispatch.
/// `inputs` is `None` only for a row whose readings the signal checkpoint
/// schema upgrade could not establish; the daemon cancels such a delivery
/// rather than cite readings it cannot name. An empty `parents` is a row known
/// to have matched no readings.
#[derive(Debug, Serialize, Deserialize)]
pub struct Evidence {
    pub result: serde_json::Value,
    pub inputs: Option<Inputs>,
}

/// The readings one matched row was computed from, and the read mark of the
/// snapshot they were read in: a delivery is admitted under that mark, so an
/// input archived since then is detected.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Inputs {
    pub parents: Vec<EventId>,
    pub read: sinex_model::batch::ReadMark,
}

/// A firing another product forwarded that the host policy still holds: the
/// report reading that carried it becomes its delivery's parent.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Forwarded {
    pub report: EventId,
    pub class: Class,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Checkpoint {
    /// The public host settings this state was built under.
    pub settings_identity: String,
    pub evaluator: ::signals::Evaluator,
    pub host: ::signals::HostPolicy,
    pub notifications: ::signals::notifications::NotificationState,
    pub rules: BTreeMap<String, Rule>,
    /// Retract these cancelled deliveries at the next fresh observation, even
    /// when the commit position hasn't moved. Earlier rows may be stale.
    #[serde(rename = "withdrawn")]
    pub cancelled: BTreeSet<String>,
    /// Dispatched current-state deliveries whose condition has not cleared:
    /// a released or cleared outcome refers back to them.
    pub open: BTreeMap<String, ::signals::Delivery>,
    pub outbox: BTreeMap<String, Pending>,
    pub forwarded: BTreeMap<String, Forwarded>,
    /// Forwarded reports up to this commit position are taken in.
    pub reports_seq: i64,
    /// The commit position the rules were last evaluated at.
    pub observed_seq: i64,
}

/// The deliveries one step dispatched: derived events, each citing its rule
/// or forwarded report and the readings its rows matched, with the read mark
/// those readings were selected under, written by the deliverer's run.
pub struct Deliveries {
    pub inputs: WatchInputs,
    pub run: sinex_model::RunId,
    pub events: Vec<(sinex_model::Event, sinex_model::batch::ReadMark)>,
}

/// New readings can supersede an alert even when they leave its parents
/// live. Check only the names behind pending deliveries. Admission itself
/// checks the liveness of every cited parent, including authored rules.
#[derive(Default)]
pub struct WatchInputs {
    pub rules: Vec<String>,
    pub sources: Vec<String>,
    pub filesystems: Vec<String>,
}

impl WatchInputs {
    pub async fn changed(
        &self,
        conn: &mut PgConnection,
        position: i64,
        host: &str,
    ) -> Result<bool> {
        if self.rules.is_empty() {
            return Ok(false);
        }
        Ok(sqlx::query_scalar!(
            r#"SELECT EXISTS (
                SELECT 1 FROM core.events e WHERE e.commit_seq > $1 AND (
                    (e.event_type = 'signal.rule' AND e.payload->>'name' = ANY($2))
                    OR e.source = ANY($3)
                    OR (e.event_type = 'source.coverage' AND e.payload->>'observed_source' = ANY($3))
                    OR (e.event_type = 'sinex.telemetry' AND e.payload->>'component' = 'filesystem'
                        AND e.payload->>'name' = ANY($4)
                        AND EXISTS (SELECT 1 FROM core.runs r WHERE r.id = e.run_id AND r.host = $5))
                )
            ) AS "changed!""#,
            position, &self.rules, &self.sources, &self.filesystems, host,
        ).fetch_one(conn).await?)
    }
}

/// A writer-owned state transition, never deserialized from an authored rule.
pub struct Commit {
    pub host: String,
    /// The class of the material holding this step's outcome records.
    pub class: Class,
    pub deliveries: Option<Deliveries>,
    pub expected_revision: Option<u64>,
    pub checkpoint: Checkpoint,
}

pub struct Saved {
    pub revision: u64,
    pub checkpoint: Checkpoint,
}

/// The saved checkpoint's revision alone, to tell whether another step
/// committed since it was read.
pub async fn revision(conn: &mut PgConnection, host: &str) -> Result<Option<u64>> {
    sqlx::query_scalar::<_, i64>("SELECT revision FROM core.signal_checkpoints WHERE host=$1")
        .bind(host)
        .fetch_optional(conn)
        .await?
        .map(|revision| {
            u64::try_from(revision).map_err(|error| {
                Error::Invalid(format!("negative watch checkpoint revision: {error}"))
            })
        })
        .transpose()
}

pub async fn load(conn: &mut PgConnection, host: &str) -> Result<Option<Saved>> {
    let row: Option<(i64, serde_json::Value)> =
        sqlx::query_as("SELECT revision,state FROM core.signal_checkpoints WHERE host=$1")
            .bind(host)
            .fetch_optional(conn)
            .await?;
    row.map(|(revision, state)| {
        Ok(Saved {
            revision: u64::try_from(revision).map_err(|error| {
                Error::Invalid(format!("negative watch checkpoint revision: {error}"))
            })?,
            checkpoint: serde_json::from_value(state)
                .map_err(|error| Error::Invalid(format!("watch checkpoint: {error}")))?,
        })
    })
    .transpose()
}

/// Called inside the admission transaction. A stale computation cannot replace
/// a newer evaluator, host policy or notification attempt.
pub async fn save(
    conn: &mut PgConnection,
    host: &str,
    expected: Option<u64>,
    checkpoint: &Checkpoint,
) -> Result<u64> {
    let next = expected
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| Error::Invalid("watch checkpoint revision exceeds u64".into()))?;
    let stored = i64::try_from(next).map_err(|error| {
        Error::Invalid(format!("watch checkpoint revision exceeds bigint: {error}"))
    })?;
    let state =
        serde_json::to_value(checkpoint).map_err(|error| Error::Invalid(error.to_string()))?;
    let changed=match expected {
        None=>sqlx::query("INSERT INTO core.signal_checkpoints(host,revision,state) VALUES($1,$2,$3) ON CONFLICT DO NOTHING")
            .bind(host).bind(stored).bind(state).execute(conn).await?.rows_affected(),
        Some(expected)=>sqlx::query("UPDATE core.signal_checkpoints SET revision=$2,state=$3 WHERE host=$1 AND revision=$4")
            .bind(host).bind(stored).bind(state).bind(i64::try_from(expected).map_err(|error| Error::Invalid(format!("watch checkpoint revision exceeds bigint: {error}")))?).execute(conn).await?.rows_affected(),
    };
    if changed != 1 {
        return Err(Error::StaleCheckpoint);
    }
    Ok(next)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InterruptBudgetView {
    pub per_hour: u64,
    pub used: u64,
    pub remaining: u64,
    pub window_ms: i64,
}

/// The public context carries limits and budget use, never delivery
/// identities, notification attempts, rule match details or outlet commands.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum HostPolicyView {
    Available {
        checkpoint_revision: u64,
        settings_identity: String,
        quiet_hours: Option<::signals::QuietHours>,
        interrupt_budget: InterruptBudgetView,
        observed_at: Timestamp,
    },
    Pending {
        reason: String,
    },
    Unavailable {
        reason: String,
    },
}

pub async fn public_host_policy(
    conn: &mut PgConnection,
    host: &str,
    configured: bool,
    current_identity: &str,
    at: Timestamp,
) -> Result<HostPolicyView> {
    if !configured {
        return Ok(HostPolicyView::Unavailable {
            reason: "signals_not_configured".into(),
        });
    }
    let Some(saved) = load(conn, host).await? else {
        return Ok(HostPolicyView::Pending {
            reason: "host_policy_not_initialized".into(),
        });
    };
    if saved.checkpoint.settings_identity != current_identity {
        return Ok(HostPolicyView::Pending {
            reason: "host_policy_settings_changed".into(),
        });
    }
    let now = i64::try_from(at.unix_ns() / 1_000_000).map_err(|error| {
        Error::Invalid(format!(
            "host policy observation clock exceeds milliseconds: {error}"
        ))
    })?;
    if now < saved.checkpoint.evaluator.now() {
        return Ok(HostPolicyView::Pending {
            reason: "daemon_clock_precedes_checkpoint".into(),
        });
    }
    let budget = &saved.checkpoint.host.budget;
    // The host budget records only charged (agent and producer) interrupting deliveries.
    let used = u64::try_from(budget.used(now))
        .map_err(|error| Error::Invalid(format!("interrupt budget count exceeds u64: {error}")))?;
    let per_hour = u64::try_from(budget.per_hour)
        .map_err(|error| Error::Invalid(format!("interrupt budget limit exceeds u64: {error}")))?;
    Ok(HostPolicyView::Available {
        checkpoint_revision: saved.revision,
        settings_identity: saved.checkpoint.settings_identity,
        quiet_hours: saved.checkpoint.host.settings().quiet_hours,
        interrupt_budget: InterruptBudgetView {
            per_hour,
            used,
            remaining: per_hour.saturating_sub(used),
            window_ms: ::signals::HOUR,
        },
        observed_at: at,
    })
}

#[cfg(test)]
mod tests;

/// Visible authored rule rows at the evaluation position.
pub async fn rule_rows(
    conn: &mut PgConnection,
    kind: &str,
    seq: i64,
) -> Result<Vec<(EventId, serde_json::Value)>> {
    Ok(sqlx::query!(r#"SELECT id AS "id!",payload AS "payload!" FROM core.visible_events e WHERE event_type=$1 AND NOT audit.is_archived_at(id,$2) AND commit_seq<=$2 ORDER BY payload->>'name',commit_seq"#,kind,seq)
        .fetch_all(conn).await?.into_iter().map(|row|(EventId(row.id),row.payload)).collect())
}

/// A forwarded report as read: its reading, class and payload.
pub struct Report {
    pub event: EventId,
    pub class: Class,
    pub payload: serde_json::Value,
}

/// Live forwarded reports committed after `after` and up to `through`, in
/// commit order.
pub async fn reports(
    conn: &mut PgConnection,
    kind: &str,
    after: i64,
    through: i64,
) -> Result<Vec<Report>> {
    sqlx::query!(r#"SELECT id AS "id!",class::text AS "class!",payload AS "payload!" FROM core.visible_events WHERE event_type=$1 AND commit_seq>$2 AND commit_seq<=$3 AND NOT audit.is_archived_at(id,$3) ORDER BY commit_seq,id"#,kind,after,through)
        .fetch_all(conn)
        .await?
        .into_iter()
        .map(|row| {
            Ok(Report {
                event: EventId(row.id),
                class: crate::event_row::stored(&row.class, "report class")?,
                payload: row.payload,
            })
        })
        .collect()
}
