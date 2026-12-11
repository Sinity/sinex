//! Accepted requests and committed step outcomes in the operations log.
//! The writer saves an outcome in the transaction that applies its effects.
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sinex_model::{DbCheck, OperationId, lifecycle::Scope};
use sqlx::{Connection, PgConnection};

/// The authenticated retry namespace and original normalized request.
pub struct Request<'a> {
    pub caller: &'a str,
    pub id: &'a str,
    pub actor: &'a str,
    pub arguments: &'a Value,
}

/// One accepted request. The step map contains only committed outcomes.
#[derive(Clone, Debug)]
pub struct Accepted {
    pub operation: OperationId,
    pub progress: Value,
    pub question: Option<crate::query::Question>,
}

impl Accepted {
    pub fn step(&self, index: usize) -> Option<&Value> {
        self.progress.get("steps")?.get(index.to_string())
    }
}

/// The entire selection of a lifecycle line, shared by its ordered steps.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LifecyclePopulation {
    pub scope: Scope,
    pub count: u64,
    pub position: i64,
}

impl Accepted {
    pub fn lifecycle(&self, index: usize) -> Result<Option<crate::lifecycle::Operation>> {
        self.progress
            .get("lifecycle")
            .and_then(|plans| plans.get(index.to_string()))
            .cloned()
            .map(decode)
            .transpose()
    }

    pub fn lifecycle_population(&self) -> Result<Option<LifecyclePopulation>> {
        if let Some(population) = self.progress.get("lifecycle_population") {
            return decode(population.clone()).map(Some);
        }
        // Requests accepted before the line owned its selection already have
        // exact scopes on their plans. Use the earliest plan for unbound steps.
        let Some(plan) = self.progress["lifecycle"].as_object().and_then(|plans| {
            plans
                .iter()
                .min_by_key(|(index, _)| index.parse::<usize>().ok())
        }) else {
            return Ok(None);
        };
        let operation: crate::lifecycle::Operation = decode(plan.1.clone())?;
        let count = match &operation.scope {
            Scope::Events { events, .. } => events.len() as u64,
            Scope::Materials { materials } => materials.len() as u64,
            _ => 1,
        };
        Ok(Some(LifecyclePopulation {
            scope: operation.scope,
            count,
            position: operation.start_seq,
        }))
    }
}

fn decode<T: serde::de::DeserializeOwned>(value: Value) -> Result<T> {
    serde_json::from_value(value).map_err(|error| Error::Invalid(error.to_string()))
}

/// The caller holds the request lock across selection and all of its steps.
pub async fn accept_lifecycle_population(
    conn: &mut PgConnection,
    operation: OperationId,
    population: &LifecyclePopulation,
) -> Result<()> {
    let value =
        serde_json::to_value(population).map_err(|error| Error::Invalid(error.to_string()))?;
    sqlx::query!(
        r#"UPDATE core.operations SET progress=jsonb_set(progress,'{lifecycle_population}',$2)
           WHERE id=$1 AND kind='request' AND NOT progress ? 'lifecycle_population'"#,
        operation.0,
        value,
    )
    .execute(conn)
    .await?;
    Ok(())
}

/// Accept once, or return the same operation after a lost response or restart.
/// Call this through the writer, which serializes request creation with effects.
pub async fn begin(conn: &mut PgConnection, request: &Request<'_>) -> Result<Accepted> {
    if let Some(accepted) = lookup(conn, request).await? {
        return Ok(accepted);
    }
    let id = OperationId::new();
    let verbs: Vec<_> = request.arguments["arguments"]["steps"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|step| step["verb"].as_str())
        .collect();
    let scope = serde_json::json!({"operation":request.arguments["operation"],"steps":verbs});
    sqlx::query!(
        r#"INSERT INTO core.operations (id, kind, actor, scope, start_seq)
           VALUES ($1, 'request', $2, $3,
                   (SELECT value FROM core.counters WHERE name='commit_seq'))"#,
        id.0,
        request.actor,
        scope,
    )
    .execute(&mut *conn)
    .await?;
    sqlx::query!("INSERT INTO core.operation_requests (operation_id,caller,request_id,input) VALUES ($1,$2,$3,$4)",id.0,request.caller,request.id,request.arguments).execute(conn).await?;
    Ok(Accepted {
        operation: id,
        progress: serde_json::json!({}),
        question: None,
    })
}

/// A repeat can return its committed outcome before preparing source material.
pub async fn lookup(conn: &mut PgConnection, request: &Request<'_>) -> Result<Option<Accepted>> {
    let row = sqlx::query!(
        r#"SELECT o.id, o.actor, o.progress, r.input, r.question FROM core.operations o
           JOIN core.operation_requests r ON r.operation_id=o.id
           WHERE r.caller=$1 AND r.request_id=$2 AND o.kind='request'"#,
        request.caller,
        request.id,
    )
    .fetch_optional(conn)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    if row.actor != request.actor || row.input != *request.arguments {
        return Err(Error::RequestConflict);
    }
    let question = row
        .question
        .map(serde_json::from_value)
        .transpose()
        .map_err(|error| Error::Invalid(format!("accepted question: {error}")))?;
    Ok(Some(Accepted {
        operation: OperationId(row.id),
        progress: row.progress,
        question,
    }))
}

/// Accept subject identities and their question in one owned snapshot. This
/// private request state does not take the event-admission writer or positions.
pub async fn accept_question(
    conn: &mut PgConnection,
    operation: OperationId,
    mut question: crate::query::Question,
    lifecycle: bool,
) -> Result<crate::query::Question> {
    let mut tx = conn.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await?;
    crate::query::local_request_deadline(&mut tx).await?;
    let stored = sqlx::query_scalar!(
        "SELECT question FROM core.operation_requests WHERE operation_id=$1 FOR UPDATE",
        operation.0
    )
    .fetch_one(&mut *tx)
    .await?;
    if let Some(stored) = stored {
        tx.rollback().await?;
        return serde_json::from_value(stored)
            .map_err(|error| Error::Invalid(format!("accepted question: {error}")));
    }
    let zone = question.context()?.zone_name();
    sqlx::query_scalar!("SELECT set_config('TimeZone',$1,true)", zone)
        .fetch_one(&mut *tx)
        .await?;
    question
        .accept_population(&mut tx, operation, lifecycle)
        .await?;
    let stored =
        serde_json::to_value(&question).map_err(|error| Error::Invalid(error.to_string()))?;
    sqlx::query!(
        "UPDATE core.operation_requests SET question=$2 WHERE operation_id=$1",
        operation.0,
        stored
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(question)
}

/// A continuation may read only the question accepted for its authenticated owner.
pub async fn question(
    conn: &mut PgConnection,
    operation: OperationId,
    caller: &str,
) -> Result<crate::query::Question> {
    let row = sqlx::query!(
        r#"SELECT r.question, o.progress FROM core.operation_requests r
           JOIN core.operations o ON o.id=r.operation_id
           WHERE r.operation_id=$1 AND r.caller=$2 AND r.question IS NOT NULL"#,
        operation.0,
        caller,
    )
    .fetch_optional(&mut *conn)
    .await?
    .ok_or_else(|| Error::NotFound("accepted question is unavailable for this caller".into()))?;
    let question = decode(row.question.expect("selected non-null question"))?;
    let accepted = Accepted {
        operation,
        progress: row.progress,
        question: None,
    };
    if let Some(population) = accepted.lifecycle_population()? {
        crate::lifecycle::check_scope_grants(conn, &population.scope, population.position).await?;
    }
    Ok(question)
}

/// Read a committed outcome before preparing a repeated step.
pub async fn step(
    conn: &mut PgConnection,
    operation: OperationId,
    index: usize,
) -> Result<Option<Value>> {
    let index = index.to_string();
    Ok(sqlx::query_scalar!(
        r#"SELECT progress->'steps'->$2 AS "reply?" FROM core.operations WHERE id=$1 AND kind='request'"#,
        operation.0, index,
    ).fetch_one(conn).await?)
}

/// Bind a lifecycle step before its first batch can commit. The operation's
/// own progress remains the authority after a lost response or daemon restart.
pub async fn accept_lifecycle(
    conn: &mut PgConnection,
    request: OperationId,
    index: usize,
    proposed: crate::lifecycle::Operation,
) -> Result<crate::lifecycle::Operation> {
    let mut tx = conn.begin().await?;
    let progress = sqlx::query_scalar!(
        "SELECT progress FROM core.operations WHERE id=$1 AND kind='request' FOR UPDATE",
        request.0
    )
    .fetch_one(&mut *tx)
    .await?;
    let key = index.to_string();
    if let Some(stored) = progress.get("lifecycle").and_then(|plans| plans.get(&key)) {
        tx.rollback().await?;
        return serde_json::from_value(stored.clone())
            .map_err(|error| Error::Invalid(format!("accepted lifecycle: {error}")));
    }
    let proposed_json =
        serde_json::to_value(&proposed).map_err(|error| Error::Invalid(error.to_string()))?;
    sqlx::query!(
        r#"UPDATE core.operations SET progress=jsonb_set(
             progress || jsonb_build_object('lifecycle',COALESCE(progress->'lifecycle','{}'::jsonb)),
             ARRAY['lifecycle',$2::text],$3)
           WHERE id=$1 AND kind='request'"#,
        request.0,key,proposed_json
    ).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(proposed)
}

/// Record the exact reply beside a mutation, never after its commit.
/// An existing outcome is immutable; the caller returns it before applying effects.
pub async fn save_step(
    conn: &mut PgConnection,
    operation: OperationId,
    index: usize,
    reply: &Value,
) -> Result<()> {
    let index = index.to_string();
    let updated = sqlx::query!(
        r#"UPDATE core.operations SET progress = jsonb_set(
             progress || jsonb_build_object('steps', COALESCE(progress->'steps', '{}'::jsonb)),
             ARRAY['steps', $2::text], $3),
             end_seq=(SELECT value FROM core.counters WHERE name='commit_seq')
           WHERE id=$1 AND kind='request' AND NOT (COALESCE(progress->'steps', '{}'::jsonb) ? $2)"#,
        operation.0,
        index,
        reply,
    )
    .execute(conn)
    .await?;
    if updated.rows_affected() != 1 {
        return Err(Error::Invalid(
            "request step is missing or already committed".into(),
        ));
    }
    Ok(())
}

/// Finish the attempt after its ordered steps. A completed request remains
/// complete when a later read retry finds a subject unavailable.
pub async fn finish(conn: &mut PgConnection, operation: OperationId, failed: bool) -> Result<()> {
    let current = sqlx::query_scalar!(
        "SELECT result FROM core.operations WHERE id=$1 AND kind='request'",
        operation.0
    )
    .fetch_one(&mut *conn)
    .await?;
    let result = if failed {
        sinex_model::lifecycle::OperationResult::StoppedEarly
    } else {
        sinex_model::lifecycle::OperationResult::Ok
    };
    if current.as_deref() == Some("ok") || current.as_deref() == Some(result.as_db()) {
        return Ok(());
    }
    sqlx::query!("UPDATE core.operations SET result=$2,end_seq=(SELECT value FROM core.counters WHERE name='commit_seq') WHERE id=$1 AND kind='request'",operation.0,result.as_db()).execute(conn).await?;
    Ok(())
}

/// The exact outcome persisted with a step's effects.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CommittedStep {
    pub reply: Value,
    pub counts: sinex_model::AdmissionCounts,
    pub commit_seq: Option<(i64, i64)>,
    pub admitted_ids: Vec<sinex_model::EventId>,
}

impl CommittedStep {
    pub fn new(reply: Value, outcome: &crate::Outcome) -> Self {
        Self {
            reply,
            counts: outcome.counts(),
            commit_seq: outcome.commit_seq,
            admitted_ids: outcome.admitted_ids.clone(),
        }
    }

    pub fn outcome(&self) -> crate::Outcome {
        crate::Outcome {
            commit_seq: self.commit_seq,
            admitted_ids: self.admitted_ids.clone(),
            ..crate::Outcome::from_counts(self.counts)
        }
    }
}

#[cfg(test)]
mod tests;
