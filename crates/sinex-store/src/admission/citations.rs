//! The writer checks the actual record origins and failed records, before
//! classification can suppress an offer or an order counter can advance.
//!
//! Every offered origin, repeats included, and the locations of failed and
//! removed records must cite a registered live material at a decoded offset
//! from zero through its length, inclusive; replay also checks every material
//! in scope. Materials registered in this transaction use the facts just
//! inserted; other distinct IDs, including repeated registrations, are read in
//! pages of 256. Derived-parent checks deduplicate IDs before forming arrays
//! and read class and membership in pages of 256, preserving parent order,
//! repeats and identities.
use super::*;
use crate::Error;
use sinex_model::{FrameRefusal, MaterialRef, RecordLocation, RecordOutcome, SourceRef};
use std::collections::{BTreeSet, HashMap};

// Bound the SQL transfer, not the number of materials in a batch.
const PAGE: usize = 256;

#[derive(Clone, Copy)]
struct Producer<'a> {
    identity: &'a str,
    family: &'a str,
    source: &'a SourceRef,
    replay: bool,
}

struct Material {
    id: Uuid,
    length: i64,
    status: String,
    has_input: bool,
    // None means no accepted frame by this credential and family. A
    // different source on their accepted frame is a configuration mismatch.
    source_matches: Option<bool>,
}

impl Material {
    fn live(&self, action: &str) -> Result<()> {
        if self.status == "live" {
            return Ok(());
        }
        Err(Error::InvalidCitation(format!(
            "material {} is {}; {}",
            self.id,
            self.status,
            if self.status == "archived" {
                format!("restore it before {action}")
            } else {
                "it is never read again".into()
            }
        )))
    }

    fn receipt(&self) -> Result<()> {
        match self.source_matches {
            Some(true) => Ok(()),
            Some(false) => Err(Error::MaterialSource),
            None => Err(Error::InvalidCitation(
                "the producer or family that wrote the material is unknown or different".into(),
            )),
        }
    }
}

async fn lookup(
    conn: &mut PgConnection,
    ids: &[Uuid],
    producer: Option<Producer<'_>>,
) -> Result<Vec<Material>> {
    // The correlated aggregate yields one answer even for a material with
    // many receipts. Neither unrelated frames nor native captures need a
    // scan of the journal.
    Ok(sqlx::query_as!(
        Material,
        r#"SELECT m.id AS "id!", m.length AS "length!", m.status AS "status!",
                  m.input_id IS NOT NULL AS "has_input!",
                  CASE WHEN $2::text IS NOT NULL THEN (
                    SELECT bool_or((f.source_name = $4
                                    AND ($6 OR f.source_version = $5)) IS TRUE)
                    FROM core.ingress_frames f
                    WHERE f.material_id = m.id AND f.refusal IS NULL
                      AND f.producer = $2 AND f.family = $3
                  ) END AS "source_matches?"
           FROM raw.material_state m WHERE m.id = ANY($1)"#,
        ids,
        producer.map(|p| p.identity),
        producer.map(|p| p.family),
        producer.map(|p| p.source.name.as_str()),
        producer.map(|p| i64::from(p.source.version)),
        producer.is_some_and(|p| p.replay),
    )
    .fetch_all(conn)
    .await?)
}

/// A replay owns the complete sequence, including parts yielding no records.
/// The target declaration can be newer than the material's original one.
pub async fn producer_replay_materials(
    conn: &mut PgConnection,
    identity: &str,
    family: &str,
    source: &SourceRef,
    parts: &[Uuid],
) -> Result<bool> {
    let producer = Producer {
        identity,
        family,
        source,
        replay: true,
    };
    for page in parts.chunks(PAGE) {
        let materials = lookup(conn, page, Some(producer)).await?;
        if materials.len() != page.len() || materials.iter().any(|m| m.receipt().is_err()) {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) struct Failure<'a> {
    pub material: Uuid,
    pub offset: i64,
    pub reason: &'a str,
}

pub(super) async fn check<'a>(
    conn: &mut PgConnection,
    batch: &'a Batch,
    new: Option<&MaterialRef>,
    events: &[Event],
    built_in: bool,
) -> Result<Vec<Failure<'a>>> {
    let mut ids = BTreeSet::new();
    for event in events {
        if let Some((location, _)) = event.location() {
            ids.insert(location.material.0);
        }
    }
    for record in &batch.records {
        if let RecordOutcome::Failure { location, .. } = record {
            ids.insert(location.material.0);
        }
    }
    for request in &batch.archive {
        let locations = match request {
            ArchiveRequest::Replay {
                scope,
                failed_records,
                ..
            } => {
                ids.extend(scope.materials.iter().map(|id| id.0));
                failed_records
            }
            ArchiveRequest::RemovedAtSource { locations } => locations,
        };
        ids.extend(locations.iter().map(|l| l.material.0));
    }
    if ids.is_empty() {
        return Ok(vec![]);
    }
    let producer = match &batch.kind {
        BatchKind::Ingress(frame) => frame
            .family
            .as_deref()
            .zip(frame.built_in_source.as_ref())
            .map(|(family, source)| Producer {
                identity: &frame.producer,
                family,
                source,
                replay: false,
            }),
        BatchKind::ProducerReplay(replay) => Some(Producer {
            identity: &replay.producer,
            family: &replay.family,
            source: &replay.source,
            replay: true,
        }),
        _ => None,
    };
    let mut materials = HashMap::with_capacity(ids.len());
    // Only an actual insert proves fresh state. A repeated registration
    // must still observe the material's lifecycle and original receipts.
    if let Some(m) = new {
        ids.remove(&m.id.0);
        materials.insert(
            m.id.0,
            Material {
                id: m.id.0,
                length: i64::try_from(m.length).expect("registration checked the stored length"),
                status: "live".into(),
                has_input: true,
                source_matches: None,
            },
        );
    }
    for page in ids.into_iter().collect::<Vec<_>>().chunks(PAGE) {
        for m in lookup(conn, page, producer).await? {
            materials.insert(m.id, m);
        }
    }

    let material = |id: Uuid, action: &str| -> Result<&Material> {
        let m = materials
            .get(&id)
            .ok_or_else(|| Error::InvalidCitation(format!("material {id} is not registered")))?;
        if matches!(
            batch.kind,
            BatchKind::Ingress(_) | BatchKind::ProducerReplay(_)
        ) && new.is_none_or(|n| n.id.0 != id)
        {
            m.receipt()?;
        }
        m.live(action)?;
        Ok(m)
    };
    let offset = |location: RecordLocation, keyed: bool| {
        let m = material(location.material.0, "admitting readings from it")?;
        if built_in && keyed && !m.has_input {
            return Err(Error::InvalidCitation(
                "built-in source reading has no daemon-registered immutable input".into(),
            ));
        }
        i64::try_from(location.record_offset)
            .ok()
            .filter(|offset| *offset <= m.length)
            .ok_or_else(|| Error::InvalidCitation("record location is outside its material".into()))
    };
    for request in &batch.archive {
        let locations = match request {
            ArchiveRequest::Replay {
                scope,
                failed_records,
                ..
            } => {
                for id in &scope.materials {
                    material(id.0, "replaying it")?;
                }
                failed_records
            }
            ArchiveRequest::RemovedAtSource { locations } => locations,
        };
        for location in locations {
            offset(*location, false)?;
        }
    }
    for event in events {
        if let Some((location, _)) = event.location() {
            offset(location, event.equivalence_key.is_some())?;
        }
    }
    // These are proposed diagnoses of a refused frame. An ordinary parser
    // failure is itself part of the input and cannot be silently dropped.
    let refused = matches!(&batch.kind, BatchKind::Ingress(frame)
        if matches!(frame.refusal, Some((FrameRefusal::Content, _))));
    let mut failures = Vec::new();
    for record in &batch.records {
        if let RecordOutcome::Failure { location, reason } = record {
            match offset(*location, false) {
                Ok(offset) => failures.push(Failure {
                    material: location.material.0,
                    offset,
                    reason,
                }),
                Err(_) if refused => continue,
                Err(error) => return Err(error),
            }
        }
    }
    Ok(failures)
}
