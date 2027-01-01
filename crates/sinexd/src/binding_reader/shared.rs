//! One pass over a stored file shared by every compatible binding of it:
//! the file is stored once (sealed when the bindings' class is), read forward
//! once, and each binding's acquisitions are admitted as the pass reaches them.
use super::{BindingReader, Reading};
use crate::{Error, Result};
use command_surface::Failure;
mod acquisition;
use crate::material_access::{Access, CheckedReader};
use crate::stage::Totals;
use crate::writer::WriterHandle;
use serde_json::Value;
use sinex_model::{Class, ObservationFacts, RunId};
use sinex_source_core::drivers;
use sinex_source_core::shared_pass::{self, StoredFile};
use sinex_store::{Blobs, positions};
use sqlx::PgConnection;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::{mpsc, watch};

/// Bindings read in one shared pass over the same file.
pub(super) struct SharedFileRead {
    pub(super) inputs: sinex_source_core::input::InputAccess,
    pub(super) indices: Vec<usize>,
    /// The stored copy of the file a binding's cursor names, if any.
    pub(super) stored: Option<StoredFile>,
    pub(super) facts: ObservationFacts,
    pub(super) class: Class,
    pub(super) host: String,
    /// The reading order the bindings' stated export date gives the file.
    pub(super) export_order: Option<i64>,
}

struct PollDelivery {
    index: usize,
    acquired: Result<drivers::Acquired, drivers::DriverError>,
    ack: std::sync::mpsc::SyncSender<bool>,
}
struct Cancel(Arc<AtomicBool>);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}
#[allow(clippy::too_many_arguments)]
pub(super) async fn read_shared(
    conn: &mut PgConnection,
    blobs: &Blobs,
    writer: &WriterHandle,
    runs: &[Result<RunId, Failure>],
    readers: &mut [BindingReader],
    pass: &SharedFileRead,
    mut stop: watch::Receiver<bool>,
    access: Access<'_>,
) -> Result<Vec<Result<Totals, Failure>>> {
    let started = std::time::Instant::now();
    let cancel = Cancel(Arc::new(AtomicBool::new(false)));
    let material =
        crate::material_access::MaterialAccess::archive(blobs.clone(), pass.class, access)?;
    material.restore_archive(conn, pass.stored.as_ref()).await?;
    let stored_copy = pass
        .stored
        .as_ref()
        .map(|stored| (stored.blob.clone(), stored.length));
    let mut routes = Vec::new();
    let mut slots = Vec::new();
    let mut totals: Vec<Result<Totals, Failure>> = pass
        .indices
        .iter()
        .map(|&index| Ok(Totals::committed(readers[index].committed.clone())))
        .collect();
    for (slot, &index) in pass.indices.iter().enumerate() {
        let route = async {
            let b = &mut readers[index];
            let cursor = positions::load(conn, &b.binding.name)
                .await?
                .map(|(cursor, _)| cursor)
                .unwrap_or(Value::Null);
            let Reading::Shared(shared) = &b.reading else {
                unreachable!("only bindings read in a shared pass are grouped")
            };
            Ok::<_, Error>(shared.route(cursor, pass.class))
        }
        .await;
        match route {
            Ok(route) => {
                routes.push(route);
                slots.push(slot);
            }
            Err(error) => totals[slot] = Err(error.failure()),
        }
    }
    if routes.is_empty() {
        return Ok(totals);
    }
    let Reading::Shared(shared) = &readers[pass.indices[slots[0]]].reading else {
        unreachable!("only bindings read in a shared pass are grouped")
    };
    let original = shared.acquisition().cloned();
    let acquisition_material = match original {
        Some(original) => Some(
            acquisition::store_original(
                conn,
                blobs,
                writer,
                *runs[pass.indices[slots[0]]]
                    .as_ref()
                    .map_err(Clone::clone)?,
                &readers[pass.indices[slots[0]]],
                pass.class,
                access,
                original,
                totals[slots[0]].as_mut().map_err(|error| error.clone())?,
            )
            .await?,
        ),
        None => None,
    };
    let inputs = pass.inputs.clone();
    let path = shared.path().to_owned();
    let facts = pass.facts.clone();
    let export_order = pass.export_order;
    let worker_material = material.clone();
    let operation = material.clone();
    let cancelled = Arc::clone(&cancel.0);
    let stopped = cancelled.clone();
    let check: crate::writer::AdmissionCheck = Arc::new(move || {
        if stopped.load(Ordering::Relaxed) {
            Err(Error::new(
                command_surface::FailureKind::Cancelled,
                "capture cancelled",
            ))
        } else {
            Ok(())
        }
    });
    let prepare_material = worker_material.clone();
    let prepare_facts = facts.clone();
    let prepare_check = check.clone();
    let mut preparing = tokio::task::spawn_blocking(move || -> Result<_> {
        let captured = stored_copy.is_none();
        let (blob, length) = match stored_copy {
            Some(captured) => captured,
            None => {
                let input = inputs.open(&path)?;
                let input = CheckedReader {
                    input,
                    check: prepare_check.clone(),
                };
                let blob = prepare_material.store_validated_reader(input, || {
                    prepare_check()?;
                    let after = inputs.revision(&path)?;
                    if !drivers::same_file(&prepare_facts, &after) {
                        return Err(Error::conflict(
                            "file changed during capture; retry from an unchanged revision",
                        ));
                    }
                    Ok(())
                })?;
                (
                    blob,
                    prepare_facts
                        .size
                        .ok_or_else(|| Error::internal("file size unavailable"))?,
                )
            }
        };
        Ok((blob, length, captured))
    });
    let prepared = tokio::select! {
        result = &mut preparing => Some(result??),
        _ = stop.wait_for(|value| *value) => None,
    };
    // Drop the watch Ref from select before awaiting the owned file worker.
    let Some((blob, length, captured)) = prepared else {
        cancel.0.store(true, Ordering::Relaxed);
        preparing.await??;
        return Err(Error::new(
            command_surface::FailureKind::Cancelled,
            "capture cancelled",
        ));
    };
    // Capture owns a prepared encoding; old stored copies resolve one selected
    // catalog entry. Neither path appends bytes merely to read them.
    let located = blobs.locate(conn, &blob).await?;
    let (send, mut receive) = mpsc::channel::<PollDelivery>(1);
    let worker = tokio::task::spawn_blocking(move || {
        let verify_stop = Arc::clone(&cancelled);
        let verify = move || {
            if verify_stop.load(Ordering::Relaxed) {
                return Err(std::io::Error::other("verification cancelled"));
            }
            operation.check().map_err(std::io::Error::other)?;
            Ok(())
        };
        let input = match worker_material.archive_input(&located, length, verify)? {
            shared_pass::Input::Seekable(input) => {
                shared_pass::Input::Seekable(Box::new(CheckedReader {
                    input,
                    check: check.clone(),
                }))
            }
            shared_pass::Input::Sequential(input) => {
                shared_pass::Input::Sequential(Box::new(CheckedReader {
                    input,
                    check: check.clone(),
                }))
            }
        };
        shared_pass::read(
            input,
            blob,
            length,
            facts,
            export_order,
            cancelled,
            routes,
            &worker_material.sink(check.clone()),
            &mut |index, acquired| {
                let (ack, answer) = std::sync::mpsc::sync_channel(0);
                // Dropping either half of the rendezvous cancels this pass.
                if send
                    .blocking_send(PollDelivery {
                        index,
                        acquired,
                        ack,
                    })
                    .is_err()
                {
                    return Err(drivers::DriverError::Cancelled);
                }
                answer
                    .recv()
                    .map_err(|std::sync::mpsc::RecvError| drivers::DriverError::Cancelled)
            },
        )
        .map(|work| (work, captured))
        .map_err(Error::from)
    });
    loop {
        let next = tokio::select! {
            delivery = receive.recv() => delivery,
            _ = stop.wait_for(|s| *s) => { cancel.0.store(true, Ordering::Relaxed); receive.close(); None }
        };
        let Some(delivery) = next else {
            break;
        };
        let slot = slots[delivery.index];
        let index = pass.indices[slot];
        let b = &mut readers[index];
        let result = async {
            let mut acquired = delivery.acquired?;
            if let (Some(original), Some(material)) =
                (acquisition_material, acquired.material.as_mut())
            {
                material
                    .manifest
                    .details
                    .insert("acquisition_material".into(), serde_json::json!(original));
            }
            material.check()?;
            let (cursor, carry) = positions::load(conn, &b.binding.name)
                .await?
                .unwrap_or((Value::Null, Value::Null));
            drivers::note_previous_through(&cursor, &mut acquired);
            let carry = material
                .carry(conn, &b.binding.name, carry, &acquired)
                .await?;
            let total = totals[slot].as_mut().map_err(|e| e.clone())?;
            let checked_stop = stop.clone();
            crate::submit::Submitter {
                host: Some(&b.binding.settings.host),
                writer,
                run: *runs[pass.indices[slot]].as_ref().map_err(Clone::clone)?,
                source: b.source.clone(),
                binding: &b.binding.name,
                material: material.clone(),
                check: Arc::new(move || {
                    if *checked_stop.borrow() {
                        Err(Error::new(
                            command_surface::FailureKind::Cancelled,
                            "capture cancelled; admission stopped",
                        ))
                    } else {
                        Ok(())
                    }
                }),
                priority: crate::writer::Priority::Bulk,
                atomic: false,
                batch_events: b.batch_events,
                registered: acquired.material.as_ref().and_then(|material| {
                    matches!(
                        &material.stored,
                        Some(drivers::StoredBytes::Blob {
                            records: Some(_),
                            ..
                        })
                    )
                    .then_some(material.id)
                }),
            }
            .submit(acquired, carry, total)
            .await
            .map(|_| ())
        }
        .await;
        let keep = result.is_ok();
        if let Err(e) = result {
            totals[slot] = Err(e.failure());
        }
        if delivery.ack.send(keep).is_err() {
            // The worker exited. Its join below carries the pass failure.
            break;
        }
    }
    drop(receive);
    let result = worker.await?;
    if let Ok((work, captured)) = &result
        && let Some(total) = totals.iter_mut().find_map(|t| t.as_mut().ok())
    {
        total.pass_work(work, *captured);
    }
    if let Err(e) = result {
        // A stopped route has its own error; a traversal-wide error affects every
        // route still running, without claiming completed source progress.
        let failure = e.failure();
        for total in &mut totals {
            if total.is_ok() {
                *total = Err(failure.clone());
            }
        }
    }
    for total in totals.iter_mut().filter_map(|t| t.as_mut().ok()) {
        total.finish(started);
    }
    Ok(totals)
}
