//! Isolate source content errors with rolled-back trials. Infrastructure
//! errors, unsealed material and invalid citations never advance a cursor.
use super::*;
use std::collections::BTreeMap;

pub(super) async fn retry(
    connection: &mut AdmissionContext,
    admit: &Admit,
    keys: &dyn DirtyKeys,
    store: Option<&Blobs>,
    error: sinex_store::Error,
) -> Result<BatchResult, WriteError> {
    let Work::Source { batch, stage } = &admit.work else {
        return Err(error.into());
    };
    if !refusable_source(batch) {
        return Err(error.into());
    }
    let retry = |batch: Batch| Admit {
        check: admit.check.clone(),
        work: Work::Source {
            batch: batch.into(),
            stage: stage.clone(),
        },
    };
    let reason = recordable_refusal(error)?;
    // Charge records refused on their own first. If the remaining records
    // still conflict as a group, charge the original refusal to the batch.
    if let Some(records) = refused_records(connection, batch, keys).await?
        && !records.is_empty()
    {
        let partial = refused_source(batch, &records);
        match admit_attempt(connection, &retry(partial), keys, store).await? {
            Attempt::Committed(done) => return Ok(done),
            Attempt::Refused(error) => {
                recordable_refusal(error)?;
            }
        }
    }
    let failed = refused_source(batch, &whole_batch(batch, &reason));
    match admit_attempt(connection, &retry(failed), keys, store).await? {
        Attempt::Committed(done) => Ok(done),
        Attempt::Refused(error) => Err(error.into()),
    }
}

/// A missing seal or invalid citation gives no evidence that could
/// justify advancing the source cursor, even when isolating a single row.
fn recordable_refusal(error: sinex_store::Error) -> Result<String, WriteError> {
    if matches!(
        error,
        sinex_store::Error::Unsealed(_) | sinex_store::Error::InvalidCitation(_)
    ) {
        return Err(error.into());
    }
    let error = WriteError::from(error);
    error.content_refusal().ok_or(error)
}

/// Whether a refused source batch may record its records as failures: each
/// event lies within its record, and none carries separately owned files,
/// which need a material reference before their events can be discarded.
fn refusable_source(batch: &Batch) -> bool {
    matches!(batch.kind, sinex_model::BatchKind::Source(_))
        && batch.events().all(|event| event.owned_blobs.is_empty())
        && batch.records.iter().all(|record| match record {
            // Validation can fail before admission checks the event origins.
            // Never charge an unrelated enclosing record for such a refusal.
            sinex_model::RecordOutcome::Events { location, events } => {
                location.is_some_and(|location| {
                    events
                        .iter()
                        .all(|e| e.location().map(|(l, _)| l) == Some(location))
                })
            }
            _ => true,
        })
}

/// Every event-bearing record of `batch` refused for `reason`.
fn whole_batch(batch: &Batch, reason: &str) -> BTreeMap<usize, String> {
    batch
        .records
        .iter()
        .enumerate()
        .filter(|(_, record)| matches!(record, sinex_model::RecordOutcome::Events { .. }))
        .map(|(index, _)| (index, reason.to_owned()))
        .collect()
}

/// `batch` with the `refused` records replaced by failures.
fn refused_source(batch: &Batch, refused: &BTreeMap<usize, String>) -> Batch {
    let mut failed = batch.clone();
    for (index, reason) in refused {
        if let sinex_model::RecordOutcome::Events {
            location: Some(location),
            ..
        } = failed.records[*index]
        {
            failed.records[*index] = sinex_model::RecordOutcome::Failure {
                location,
                reason: format!("content refused: {reason}"),
            };
        }
    }
    failed
}

/// The event-bearing records of `batch` that admission refuses on their own,
/// with their reasons, found by halving the records in transactions that are
/// rolled back. `None` when the batch without any records is refused too:
/// the refusal belongs to the batch, not to a record.
async fn refused_records(
    connection: &mut AdmissionContext,
    batch: &Batch,
    keys: &dyn DirtyKeys,
) -> Result<Option<BTreeMap<usize, String>>, WriteError> {
    let records: Vec<usize> = batch
        .records
        .iter()
        .enumerate()
        .filter(|(_, record)| matches!(record, sinex_model::RecordOutcome::Events { .. }))
        .map(|(index, _)| index)
        .collect();
    if trial(connection, batch, &[], keys).await?.is_some() {
        return Ok(None);
    }
    let mut refused = BTreeMap::new();
    let mut pending = vec![records.as_slice()];
    while let Some(part) = pending.pop() {
        let Some(reason) = trial(connection, batch, part, keys).await? else {
            continue;
        };
        if let [index] = part {
            refused.insert(*index, reason);
        } else {
            let (left, right) = part.split_at(part.len() / 2);
            pending.extend([right, left]);
        }
    }
    Ok(Some(refused))
}

/// The content refusal of admitting `batch` with only the event-bearing
/// `records`, in a transaction that is always rolled back.
async fn trial(
    connection: &mut AdmissionContext,
    batch: &Batch,
    records: &[usize],
    keys: &dyn DirtyKeys,
) -> Result<Option<String>, WriteError> {
    let mut part = batch.clone();
    part.records = batch
        .records
        .iter()
        .enumerate()
        .filter(|(index, record)| {
            !matches!(record, sinex_model::RecordOutcome::Events { .. })
                || records.binary_search(index).is_ok()
        })
        .map(|(_, record)| record.clone())
        .collect();
    let mut tx = connection.begin().await?;
    let admitted = tx.admit(&part, keys).await;
    tx.rollback().await?;
    match admitted {
        Ok(_) => Ok(None),
        Err(error) => recordable_refusal(error).map(Some),
    }
}
