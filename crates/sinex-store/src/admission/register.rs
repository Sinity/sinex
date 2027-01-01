//! Registering what a batch was read from (input, observation, revision,
//! material) and the acknowledgment of an ingress frame.
use super::*;
use crate::Error;
use crate::commit_log::{FrameOutcome, FrameResult};
use sinex_model::{
    FrameRefusal, InputId, ObservationId, RecordOutcome, RevisionChange, RevisionId,
    SourceProgress, Timestamp,
};
use sqlx::types::Json;
use std::collections::BTreeSet;

/// Upsert the input, record the observation, open a revision when the content
/// changed in a way that is not a plain append, and register the material.
/// Bytes are already in the content store, so they exist before any row refers
/// to them. Returns the material when this transaction is the one that
/// registered it.
pub(super) async fn source<'a>(
    conn: &mut PgConnection,
    p: &'a SourceProgress,
) -> Result<Option<&'a sinex_model::MaterialRef>> {
    if let Some(material) = &p.material
        && material_matches(conn, &p.binding, &p.input, material).await? == Some(false)
    {
        return Err(Error::Invalid(
            "material identity already belongs to different stored facts".into(),
        ));
    }

    for key in &p.data_keys {
        crate::sealed::store_key(conn, key.material, &key.key_ref, &key.wrapped).await?;
    }
    let (input, revision) =
        observed(conn, &p.binding, &p.input, &p.observation, p.revision).await?;

    let Some(m) = &p.material else {
        return Ok(None);
    };
    Ok(material(conn, input, revision, m).await?.then_some(m))
}

/// Upsert the input, record the observation, and open a revision when the
/// content changed in a way that is not a plain append. Returns the input's
/// and the current revision's IDs.
pub(crate) async fn observed(
    conn: &mut PgConnection,
    binding: &str,
    input: &sinex_model::InputRef,
    observation: &sinex_model::ObservationFacts,
    revision: RevisionChange,
) -> Result<(Uuid, Uuid)> {
    // An input registered before keeps its row; it is rewritten only when its
    // kind changed, so a registration writes no row version for a known input.
    let changed = sqlx::query_scalar!(
        r#"INSERT INTO raw.inputs (id, binding, kind, locator, host) VALUES ($1, $2, $3, $4, $5)
           ON CONFLICT (binding, locator, host) DO UPDATE SET kind = EXCLUDED.kind
             WHERE raw.inputs.kind IS DISTINCT FROM EXCLUDED.kind
           RETURNING id"#,
        InputId::new().0,
        binding,
        input.kind,
        input.locator,
        input.host,
    )
    .fetch_optional(&mut *conn)
    .await?;
    let input_id = match changed {
        Some(id) => id,
        None => {
            sqlx::query_scalar!(
                "SELECT id FROM raw.inputs WHERE binding = $1 AND locator = $2 AND host = $3",
                binding,
                input.locator,
                input.host,
            )
            .fetch_one(&mut *conn)
            .await?
        }
    };

    let at = observation.observed_at.unwrap_or_else(Timestamp::now).0;
    let o = observation;
    if o.changed || o.unavailable.is_some() {
        sqlx::query!(
            r#"INSERT INTO raw.observations (id, input_id, observed_at, size, mtime_ns, ctime_ns, inode, device, unavailable, last_looked_at)
               VALUES ($1, $2, $3, $4::text::numeric, $5::text::numeric, $6::text::numeric, $7::text::numeric, $8::text::numeric, $9, $3)"#,
            ObservationId::new().0,
            input_id,
            at,
            o.size.map(|v| v.to_string()),
            o.mtime_ns.map(|v| v.to_string()),
            o.ctime_ns.map(|v| v.to_string()),
            o.inode.map(|v| v.to_string()),
            o.device.map(|v| v.to_string()),
            o.unavailable,
        )
        .execute(&mut *conn)
        .await?;
    } else {
        sqlx::query!(
            r#"UPDATE raw.observations SET unchanged_looks = unchanged_looks + 1, last_looked_at = $2
               WHERE id = (SELECT id FROM raw.observations WHERE input_id = $1 ORDER BY observed_at DESC LIMIT 1)"#,
            input_id,
            at,
        )
        .execute(&mut *conn)
        .await?;
    }

    let current = sqlx::query_scalar!(
        "SELECT id FROM raw.revisions WHERE input_id = $1 ORDER BY started_at DESC, id DESC LIMIT 1",
        input_id
    )
    .fetch_optional(&mut *conn)
    .await?;
    let revision_id = match (revision, current) {
        (RevisionChange::Same | RevisionChange::Appended, Some(current)) => current,
        (change, previous) => {
            let kind = match change {
                RevisionChange::Same | RevisionChange::Appended => "appended",
                RevisionChange::Rewritten => "rewritten",
                RevisionChange::Replaced => "replaced",
                RevisionChange::Truncated => "truncated",
                RevisionChange::Snapshot => "snapshot",
            };
            sqlx::query_scalar!(
                "INSERT INTO raw.revisions (id, input_id, previous_id, kind) VALUES ($1, $2, $3, $4) RETURNING id",
                RevisionId::new().0,
                input_id,
                previous,
                kind,
            )
            .fetch_one(&mut *conn)
            .await?
        }
    };

    Ok((input_id, revision_id))
}

/// Whether a registered material with this ID has these facts; `None` when no
/// material has the ID. Checked before the input's kind is upserted.
async fn material_matches(
    conn: &mut PgConnection,
    binding: &str,
    input: &sinex_model::InputRef,
    material: &sinex_model::MaterialRef,
) -> Result<Option<bool>> {
    let length = i64::try_from(material.length)
        .map_err(|error| Error::Invalid(format!("material length beyond i64: {error}")))?;
    let part = i32::try_from(material.part_index)
        .map_err(|error| Error::Invalid(format!("material part beyond i32: {error}")))?;
    let version = i32::try_from(material.parser_version)
        .map_err(|error| Error::Invalid(format!("material parser version beyond i32: {error}")))?;
    Ok(sqlx::query_scalar!(
        r#"SELECT (m.blob = $2 AND m.length = $3 AND m.part_index = $4
                   AND m.previous_part_id IS NOT DISTINCT FROM $5
                   AND m.parser = $6 AND m.parser_version = $7 AND m.manifest = $8
                   AND i.binding = $9 AND i.kind = $10 AND i.locator = $11 AND i.host = $12) AS "matches!"
           FROM raw.materials m JOIN raw.inputs i ON i.id = m.input_id WHERE m.id = $1"#,
        material.id.0,
        material.blob,
        length,
        part,
        material.previous_part.map(|id| id.0),
        material.parser,
        version,
        serde_json::to_value(&material.manifest).expect("manifests serialize"),
        binding,
        input.kind,
        input.locator,
        input.host,
    )
    .fetch_optional(conn)
    .await?)
}

/// Register the material unless it is registered already; whether it was new.
async fn material(
    conn: &mut PgConnection,
    input: Uuid,
    revision: Uuid,
    m: &sinex_model::MaterialRef,
) -> Result<bool> {
    let length = i64::try_from(m.length)
        .map_err(|error| Error::Invalid(format!("material length beyond i64: {error}")))?;
    crate::blobs::register(conn, std::slice::from_ref(&m.blob), &[length]).await?;
    Ok(sqlx::query!(
        r#"INSERT INTO raw.materials (id, input_id, revision_id, part_index, previous_part_id, blob, length, manifest, parser, parser_version)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT (id) DO NOTHING"#,
        m.id.0,
        input,
        revision,
        i32::try_from(m.part_index).map_err(|error| Error::Invalid(format!("part index beyond i32: {error}")))?,
        m.previous_part.map(|p| p.0),
        m.blob,
        length,
        serde_json::to_value(&m.manifest).expect("manifests serialize"),
        m.parser,
        i32::try_from(m.parser_version).map_err(|error| Error::Invalid(format!("parser version beyond i32: {error}")))?,
    )
    .execute(&mut *conn)
    .await?
    .rows_affected()
        == 1)
}

/// The producer's persisted acknowledgment of one ingress frame, written with
/// its events.
pub(super) async fn frame(
    conn: &mut PgConnection,
    frame: &sinex_model::IngressFrame,
    records: &[RecordOutcome],
    outcome: &Outcome,
    provenance: &Provenance,
    number: i64,
) -> Result<()> {
    let admitted: Vec<Uuid> = outcome.admitted_ids.iter().map(|id| id.0).collect();
    let recorded = Json(outcome.frame_outcome(frame, records));
    sqlx::query!(
        r#"INSERT INTO core.ingress_frames (producer, frame, material_id, admitted, outcome, refusal, commit_seq, family, write_kind_prefixes, number, source_name, source_version, source_fingerprint, producer_host)
           OVERRIDING SYSTEM VALUE VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)"#,
        frame.producer,
        frame.frame,
        frame
            .material
            .as_ref()
            .and_then(|m| m.material.as_ref())
            .map(|m| m.id.0),
        &admitted,
        recorded as _,
        frame.refusal.as_ref().map(|(_, reason)| reason.as_str()),
        outcome.commit_seq.map(|(_, last)| last),
        frame.family,
        &frame.write_kind_prefixes,
        number,
        frame.built_in_source.as_ref().map(|source|source.name.as_str()),
        frame.built_in_source.as_ref().map(|source|i64::from(source.version)),
        // Native materials can be authorized by prefix. Keep the same
        // installed declaration admission verified even without an explicit
        // declaration in that producer's configuration.
        if frame.material.is_some() { provenance.source_fingerprint.as_deref() }
            else { frame.source_fingerprint.as_deref() },
        frame.host,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// Identical frame retries return the committed result before advancing any order.
pub(crate) async fn recorded(
    conn: &mut PgConnection,
    frame: &sinex_model::IngressFrame,
) -> Result<Option<Outcome>> {
    let row = sqlx::query!(
        r#"SELECT admitted, outcome AS "outcome: Json<FrameOutcome>", refusal
           FROM core.ingress_frames WHERE producer=$1 AND frame=$2"#,
        frame.producer,
        frame.frame
    )
    .fetch_optional(conn)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let Json(recorded) = row.outcome;
    if recorded.body.conflicts_with(&frame.body) {
        return Err(Error::Invalid("frame_body_conflict".into()));
    }
    if let Some(refusal) = row.refusal {
        return Err(Error::Invalid(format!("recorded_frame_refused: {refusal}")));
    }
    let admitted_ids: Vec<EventId> = row.admitted.into_iter().map(EventId).collect();
    Ok(Some(match recorded.result {
        FrameResult::Admitted {
            counts,
            commit_range,
        } => Outcome {
            commit_seq: commit_range,
            admitted_ids,
            ..Outcome::from_counts(counts)
        },
        FrameResult::KindsRegistered { kinds } => Outcome {
            registered_kinds: kinds,
            ..Outcome::default()
        },
        FrameResult::Replayed { .. } => Outcome {
            admitted: admitted_ids.len(),
            admitted_ids,
            ..Outcome::default()
        },
        FrameResult::Refused { .. } => {
            return Err(Error::Invalid(
                "recorded frame records a refusal without its reason".into(),
            ));
        }
    }))
}

#[derive(Default)]
pub(super) struct Provenance {
    pub family: Option<String>,
    pub identity: Option<String>,
    pub host: Option<String>,
    pub frame: Option<i64>,
    pub source_version: Option<i64>,
    pub source_fingerprint: Option<String>,
}

pub(super) async fn provenance(
    conn: &mut PgConnection,
    batch: &Batch,
    number: Option<i64>,
) -> Result<Provenance> {
    let (source, mut provenance) = match &batch.kind {
        BatchKind::Ingress(frame) => (
            frame.built_in_source.as_ref(),
            Provenance {
                family: frame.family.clone(),
                identity: Some(frame.producer.clone()),
                host: frame.host.clone(),
                frame: number,
                source_version: None,
                source_fingerprint: frame.source_fingerprint.clone(),
            },
        ),
        BatchKind::ProducerReplay(replay) => (
            Some(&replay.source),
            Provenance {
                family: Some(replay.family.clone()),
                identity: Some(replay.producer.clone()),
                host: replay.host.clone(),
                frame: number,
                ..Default::default()
            },
        ),
        BatchKind::Source(progress) => (
            progress.source.as_ref(),
            Provenance {
                host: progress.host.clone(),
                ..Default::default()
            },
        ),
        BatchKind::Replay { source, host, .. } => (
            source.as_ref(),
            Provenance {
                host: host.clone(),
                ..Default::default()
            },
        ),
        BatchKind::Derived { .. } | BatchKind::Api { .. } => {
            return Ok(Provenance::default());
        }
    };
    let Some(source) = source else {
        return Ok(provenance);
    };
    let declaration = crate::source_declarations::load(conn, source)
        .await?
        .ok_or_else(|| {
            Error::Invalid(format!(
                "built-in source {} version {} is not registered",
                source.name, source.version
            ))
        })?;
    if provenance
        .family
        .as_ref()
        .is_some_and(|family| family != &declaration.family)
    {
        return Err(Error::Invalid(
            "built-in source belongs to another configured family".into(),
        ));
    }
    let fingerprint = declaration.fingerprint();
    if provenance
        .source_fingerprint
        .as_ref()
        .is_some_and(|known| known != &fingerprint)
    {
        return Err(Error::Invalid(
            "built-in source fingerprint differs from the installed catalog".into(),
        ));
    }
    let refs = batch.events().map(Event::kind_ref).collect::<BTreeSet<_>>();
    let kinds = sinex_schema::kinds::load(conn, &refs.into_iter().collect::<Vec<_>>()).await?;
    // Definitions and the source contract are immutable within this admission
    // snapshot. Validate each kind version once; every event still checks source
    // and membership below, including repeated kinds with a different source.
    if kinds
        .values()
        .any(|kind| !declaration.allows(&kind.kind, &kind.definition_hash()))
    {
        return Err(Error::Invalid(
            "event is outside its built-in source declaration".into(),
        ));
    }
    for event in batch.events() {
        if event.source != source.name || !kinds.contains_key(&event.kind_ref()) {
            return Err(Error::Invalid(
                "event is outside its built-in source declaration".into(),
            ));
        }
    }
    provenance.family = Some(declaration.family);
    if matches!(batch.kind, BatchKind::Source(_) | BatchKind::Replay { .. }) {
        provenance.identity = Some("sinexd".into());
    }
    provenance.source_version = Some(i64::from(source.version));
    provenance.source_fingerprint = Some(fingerprint);
    Ok(provenance)
}

impl Outcome {
    /// What the frame's row records of this admission.
    fn frame_outcome(
        &self,
        frame: &sinex_model::IngressFrame,
        records: &[RecordOutcome],
    ) -> FrameOutcome {
        let result = match &frame.refusal {
            Some((kind, _)) => FrameResult::Refused {
                // No proposed location survived the writer's check. The
                // producer must retain this frame for diagnosis.
                kind: if *kind == FrameRefusal::Content
                    && self.failures == 0
                    && records
                        .iter()
                        .any(|r| matches!(r, RecordOutcome::Failure { .. }))
                {
                    FrameRefusal::Malformed
                } else {
                    *kind
                },
                failures: self.failures,
                source: frame.source.clone(),
                event_types: frame.event_types.clone(),
            },
            None if !frame.declarations.is_empty() => FrameResult::KindsRegistered {
                kinds: self.registered_kinds.clone(),
            },
            None => FrameResult::Admitted {
                counts: self.counts(),
                commit_range: self.commit_seq,
            },
        };
        FrameOutcome {
            body: frame.body.clone(),
            result,
        }
    }
}
