//! Complete outside replacements use the same writer transaction as local replay.
use super::*;
use crate::{Error, Result};
use sinex_model::{ArchiveRequest, KindDeclaration, KindRef, MaterialId, ReplayScope};
use sinex_protocol::{
    ProducerReplay, ReplayMaterial, ReplayScopePage, ReplayScopeQuery, ReplaySelection,
};
use sinex_store::replay::ProducerPartGroup;
use sqlx::Connection;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone)]
pub(crate) struct CheckedReplay {
    pub content_hash: String,
    pub host: Option<String>,
    pub family: String,
    pub write_kind_prefixes: Vec<String>,
    pub producer: String,
    pub frame: String,
    pub sequence: ProducerReplay,
}

async fn part_groups(
    conn: &mut PgConnection,
    producer: &str,
    query: &ReplayScopeQuery,
    limit: usize,
) -> Result<Vec<ProducerPartGroup>, Check> {
    let selected = query.materials.iter().map(|id| id.0).collect::<Vec<_>>();
    let groups = sinex_store::replay::producer_part_groups(
        conn,
        producer,
        &selected,
        query.after.map(|id| id.0),
        limit,
    )
    .await
    .map_err(|error| Check::Unavailable(error.to_string()))?
    .map_err(|issue| Check::Refused(issue.to_string()))?;
    if let Some(issue) = groups.iter().find_map(|group| group.issue) {
        return Err(Check::Refused(issue.to_string()));
    }
    Ok(groups)
}

async fn qualify(
    conn: &mut PgConnection,
    producer: &str,
    family: &str,
    query: &ReplayScopeQuery,
    groups: Vec<ProducerPartGroup>,
) -> Result<Vec<ReplaySelection>, Check> {
    if groups.is_empty() {
        return Ok(Vec::new());
    }
    let ids = groups
        .iter()
        .flat_map(|group| group.parts.iter().copied())
        .collect::<Vec<_>>();
    let unknown = sinex_store::producer_reads::family_unknown(conn, producer, &ids, family)
        .await
        .map_err(|error| Check::Unavailable(error.to_string()))?;
    if unknown {
        return Err(Check::Refused(
            "historical material from an unknown family requires an explicit mapping".into(),
        ));
    }
    let mut extents: BTreeMap<_, _> = sinex_store::producer_reads::replay_extents(conn, &ids)
        .await
        .map_err(|error| Check::Unavailable(error.to_string()))?
        .into_iter()
        .map(|extent| (extent.id, extent))
        .collect();
    let mut selections = Vec::with_capacity(groups.len());
    for group in groups {
        let mut materials = Vec::with_capacity(group.parts.len());
        for &id in &group.parts {
            let missing = || Check::Unavailable(format!("material {id} has no committed extent"));
            let extent = extents.remove(&id).ok_or_else(missing)?;
            if extent.status == "tombstoned" {
                return Err(Check::Refused(format!("material {id} is tombstoned")));
            }
            materials.push(ReplayMaterial {
                id: MaterialId(id),
                blob: extent.blob,
                length: u64::try_from(extent.length)
                    .map_err(|error| Check::Unavailable(error.to_string()))?,
                extents: extent.descriptors.ok_or_else(missing)?,
            });
        }
        let (rows, expected_live_hash) = live_hash(conn, family, &group.parts, query).await?;
        selections.push(ReplaySelection {
            root: MaterialId(group.root),
            materials,
            rows,
            expected_live_hash,
        });
    }
    Ok(selections)
}

pub(super) async fn select_page(
    conn: &mut PgConnection,
    producer: &str,
    family: &str,
    query: &ReplayScopeQuery,
) -> Result<ReplayScopePage, Check> {
    const PAGE_SIZE: usize = 64;
    let unavailable = |error: sqlx::Error| Check::Unavailable(error.to_string());
    let mut tx = conn.begin().await.map_err(unavailable)?;
    sinex_store::query::read_one_snapshot(&mut tx)
        .await
        .map_err(|error| Check::Unavailable(error.to_string()))?;
    let groups = part_groups(&mut tx, producer, query, PAGE_SIZE).await?;
    let next =
        (groups.len() == PAGE_SIZE).then(|| MaterialId(groups.last().expect("full page").root));
    let sequences = qualify(&mut tx, producer, family, query, groups).await?;
    tx.commit().await.map_err(unavailable)?;
    Ok(ReplayScopePage { sequences, next })
}

async fn live_hash(
    conn: &mut PgConnection,
    family: &str,
    ids: &[Uuid],
    query: &ReplayScopeQuery,
) -> Result<(u64, String), Check> {
    sinex_store::replay::producer_live_hash(
        conn,
        family,
        &ReplayScope {
            materials: ids.iter().copied().map(MaterialId).collect(),
            event_types: query.event_types.clone(),
            from: query.from,
            until: query.until,
        },
    )
    .await
    .map_err(|e| Check::Unavailable(e.to_string()))
}

pub(crate) async fn recorded(
    conn: &mut PgConnection,
    request: &CheckedReplay,
) -> Result<Option<sinex_store::Outcome>, Check> {
    let frames = commit_log::frames(
        conn,
        &request.producer,
        std::slice::from_ref(&request.frame),
    )
    .await
    .map_err(|e| Check::Unavailable(e.to_string()))?;
    if let Some(frame) = frames.first() {
        if frame
            .content_hash()
            .is_some_and(|hash| hash != request.content_hash)
        {
            return Err(Check::Refused("frame_body_conflict".into()));
        }
        if let Some(reason) = &frame.refusal {
            return Err(Check::Refused(format!("recorded_frame_refused: {reason}")));
        }
    }
    Ok(frames.first().map(|_| sinex_store::Outcome::default()))
}

pub(crate) async fn check_scope(
    conn: &mut PgConnection,
    request: &CheckedReplay,
) -> Result<BTreeMap<KindRef, KindDeclaration>, Check> {
    let sequence = &request.sequence;
    let source = sinex_store::source_declarations::load(conn, &sequence.source)
        .await
        .map_err(|error| Check::Unavailable(error.to_string()))?
        .ok_or_else(|| {
            Check::Configuration("replay source version is not in the installed catalog".into())
        })?;
    if source.family != request.family {
        return Err(Check::Configuration(
            "replay source belongs to another family".into(),
        ));
    }
    if sequence.parser_build.trim().is_empty() || sequence.parser_version.trim().is_empty() {
        return Err(Check::Refused(
            "replay needs the producer parser build and version".into(),
        ));
    }
    let query = ReplayScopeQuery {
        after: None,
        materials: sequence.materials.iter().map(|m| m.id).collect(),
        event_types: sequence.event_types.clone(),
        from: sequence.from,
        until: sequence.until,
    };
    let incomplete = || {
        Check::Refused(
            "replacement must name the complete registered part sequence and its digests".into(),
        )
    };
    if query.materials.is_empty() {
        return Err(incomplete());
    }
    let groups = part_groups(conn, &request.producer, &query, 2).await?;
    let [group] = groups.as_slice() else {
        return Err(incomplete());
    };
    if group.root != sequence.root.0
        || !group
            .parts
            .iter()
            .copied()
            .eq(query.materials.iter().map(|id| id.0))
    {
        return Err(incomplete());
    }
    let material_ids = sequence
        .materials
        .iter()
        .map(|material| material.id.0)
        .collect::<Vec<_>>();
    let material_sources = sinex_store::producer_reads::material_sources(conn, &material_ids)
        .await
        .map_err(|error| Check::Unavailable(error.to_string()))?;
    if material_ids.iter().any(|id| {
        !material_sources.iter().any(|(known, name, _)| {
            known == id && name.as_deref() == Some(sequence.source.name.as_str())
        })
    }) {
        return Err(Check::Configuration(
            "replay cannot relabel a material source or invent a historical material source".into(),
        ));
    }
    let selected = qualify(conn, &request.producer, &request.family, &query, groups)
        .await?
        .pop()
        .expect("one complete part group");
    if selected.materials != sequence.materials {
        return Err(incomplete());
    }
    if selected.expected_live_hash != sequence.expected_live_hash {
        return Err(Check::Refused(
            "replay_live_changed: readings changed while parsing".into(),
        ));
    }
    let references: Vec<_> = sequence
        .declarations
        .iter()
        .map(|d| d.kind.clone())
        .collect();
    let declarations = sinex_schema::kinds::load(conn, &references)
        .await
        .map_err(|e| Check::Unavailable(e.to_string()))?;
    for supplied in &sequence.declarations {
        if !source.allows(&supplied.kind, &supplied.hash) {
            return Err(Check::Configuration(
                "replay kind is outside its source declaration".into(),
            ));
        }
        if !declarations
            .get(&supplied.kind)
            .is_some_and(|d| d.definition_hash() == supplied.hash)
        {
            return Err(Check::Refused(
                "replay_build_changed: target declaration differs".into(),
            ));
        }
    }
    Ok(declarations)
}

pub(crate) async fn check(conn: &mut PgConnection, request: &CheckedReplay) -> Result<(), Check> {
    let declarations = check_scope(conn, request).await?;
    let sequence = &request.sequence;
    for batch in &sequence.batches {
        for event in &batch.events {
            let declaration = declarations
                .get(&event.kind)
                .ok_or_else(|| Error::bad_request("replacement uses an unpinned declaration"))?;
            let payload = if declaration.normalization == sinex_model::kinds::Normalization::Rust {
                let validator = sinex_model::event_types::find(&event.kind.name)
                    .filter(|k| (k.declaration)() == declaration)
                    .ok_or_else(|| Error::bad_request("validator_unavailable"))?;
                (validator.normalize)(&event.payload)
                    .map_err(|_| Error::bad_request("invalid bundled replacement"))?
            } else {
                event.payload.clone()
            };
            let evaluated = declaration
                .evaluate(&payload, event.class)
                .map_err(|error| Check::Refused(error.to_string()))?;
            if sequence
                .event_types
                .as_ref()
                .is_some_and(|types| !types.contains(&event.kind.name))
                || sequence
                    .from
                    .is_some_and(|from| evaluated.ts_orig.at.is_none_or(|at| at < from))
                || sequence
                    .until
                    .is_some_and(|until| evaluated.ts_orig.at.is_none_or(|at| at >= until))
            {
                return Err(Check::Refused(
                    "replacement emits readings outside its scope".into(),
                ));
            }
            let Some(location) = event.location else {
                return Err(Check::Refused(
                    "outside replay replaces material readings only".into(),
                ));
            };
            if !sequence.materials.iter().any(|m| m.id == location.material) {
                return Err(Check::Refused(
                    "replacement location is outside the sequence".into(),
                ));
            }
            if !event.parents.is_empty() {
                return Err(Check::Refused(
                    "a material reading cannot also name parents".into(),
                ));
            }
        }
        for failure in &batch.failures {
            if !sequence
                .materials
                .iter()
                .any(|m| m.id == failure.location.material)
            {
                return Err(Check::Refused(
                    "failure location is outside the sequence".into(),
                ));
            }
        }
    }
    Ok(())
}

pub(crate) async fn finish(
    conn: &mut PgConnection,
    request: &CheckedReplay,
    outcomes: &[sinex_store::Outcome],
    number: i64,
) -> Result<(), Check> {
    let ids: Vec<_> = outcomes
        .iter()
        .flat_map(|o| o.admitted_ids.iter().map(|e| e.0))
        .collect();
    let s = &request.sequence;
    let in_scope = sinex_store::replay::producer_outputs_in_scope(
        conn,
        &request.family,
        &ids,
        &ReplayScope {
            materials: s.materials.iter().map(|m| m.id).collect(),
            event_types: s.event_types.clone(),
            from: s.from,
            until: s.until,
        },
    )
    .await
    .map_err(|e| Check::Unavailable(e.to_string()))?;
    if !in_scope {
        return Err(Check::Refused(
            "replacement emits readings outside its scope".into(),
        ));
    }
    let last = outcomes
        .iter()
        .filter_map(|o| o.commit_seq.map(|s| s.1))
        .max();
    let declaration = sinex_store::source_declarations::load(conn, &request.sequence.source)
        .await
        .map_err(|error| Check::Unavailable(error.to_string()))?
        .ok_or_else(|| Error::not_found("replay source declaration disappeared"))?;
    commit_log::record_replay_frame(
        conn,
        &request.producer,
        &request.frame,
        &request.family,
        &request.write_kind_prefixes,
        s.operation,
        &ids,
        last,
        number,
        &request.content_hash,
        &request.sequence.source,
        &declaration.fingerprint(),
        request.host.as_deref(),
    )
    .await
    .map_err(|e| Check::Unavailable(e.to_string()))?;
    Ok(())
}

impl Ingest {
    pub(super) async fn replay_sequence(
        &mut self,
        producer: &str,
        frame: &str,
        run: RunId,
        sequence: ProducerReplay,
        content_hash: String,
    ) -> Result<Acknowledgment> {
        self.built_in_declaration(producer, &sequence.source)
            .await?;
        let write = write_access::write(&self.grants, producer)?;
        let request = CheckedReplay {
            content_hash,
            host: write.host.clone(),
            family: write.family.clone(),
            write_kind_prefixes: write.kind_prefixes.clone(),
            producer: producer.into(),
            frame: frame.into(),
            sequence,
        };
        let result = self.prepare_replay(&request, run).await;
        match result {
            Ok(replay) => match self.writer.replay(replay).await {
                Ok(_) => {}
                Err(
                    error @ (WriteError::Unavailable(_)
                    | WriteError::StorageRefused(_)
                    | WriteError::Stopped
                    | WriteError::ReadDeadline
                    | WriteError::LifecycleBatchTimeout
                    | WriteError::Internal(_)
                    | WriteError::RequestConflict),
                ) => {
                    return Err(error.into());
                }
                // Only signal steps compute from inputs that can move under them.
                // Only a batch of computed keys is told to archive outputs first.
                Err(error @ (WriteError::Stale(_) | WriteError::ArchiveFirst(_))) => {
                    return Err(error.into());
                }
                Err(
                    error @ (WriteError::Refused(_)
                    | WriteError::InvalidData(_)
                    | WriteError::Unauthorized(_)),
                ) => {
                    let (kind, reason) = match error {
                        WriteError::Unauthorized(reason) => {
                            (sinex_model::FrameRefusal::Configuration, reason)
                        }
                        error => (
                            sinex_model::FrameRefusal::Content,
                            error.content_refusal().expect("matched a content refusal"),
                        ),
                    };
                    self.writer
                        .submit(
                            Priority::Live,
                            frozen_refusal(
                                refusal(run, producer, frame, kind, reason),
                                &request.content_hash,
                            ),
                        )
                        .await?;
                }
            },
            Err(error) => {
                let (kind, reason) = match error {
                    Check::Unavailable(error) => {
                        return Err(Error::new(command_surface::FailureKind::NotRunning, error));
                    }
                    Check::Refused(reason) => (sinex_model::FrameRefusal::Content, reason),
                    Check::Bytes(reason) => (sinex_model::FrameRefusal::Bytes, reason),
                    Check::Malformed(reason) => (sinex_model::FrameRefusal::Malformed, reason),
                    Check::Configuration(reason) => {
                        (sinex_model::FrameRefusal::Configuration, reason)
                    }
                    Check::Stale(reason) => (sinex_model::FrameRefusal::Conflict, reason),
                };
                self.writer
                    .submit(
                        Priority::Live,
                        frozen_refusal(
                            refusal(run, producer, frame, kind, reason),
                            &request.content_hash,
                        ),
                    )
                    .await?;
            }
        }
        let stored = self
            .stored(producer, frame)
            .await?
            .ok_or_else(|| Error::not_found("replay acknowledgment is missing"))?;
        self.discard(producer, frame);
        acknowledgment(stored)
    }

    async fn prepare_replay(
        &mut self,
        request: &CheckedReplay,
        run: RunId,
    ) -> Result<crate::writer::ReplaySequence, Check> {
        let s = &request.sequence;
        let mut batches = Vec::new();
        let mut read_materials = BTreeSet::new();
        let mut failed_records = Vec::new();
        for batch in &s.batches {
            let records = self
                .events(
                    &request.producer,
                    Some(&request.sequence.source),
                    &batch.events,
                    &batch.failures,
                    true,
                )
                .await?;
            for record in &records {
                match record {
                    RecordOutcome::Events {
                        location: Some(location),
                        events,
                    } if !events.is_empty() => {
                        read_materials.insert(location.material);
                    }
                    RecordOutcome::Failure { location, .. } => failed_records.push(*location),
                    _ => {}
                }
            }
            let assign_orders = batch
                .events
                .iter()
                .zip(records.iter().flat_map(|record| match record {
                    RecordOutcome::Events { events, .. } => events.as_slice(),
                    RecordOutcome::Failure { .. } => &[],
                }))
                .filter_map(|(offered, stored)| {
                    offered.reading_order.is_none().then_some(stored.id)
                })
                .collect();
            batches.push(Batch {
                run,
                kind: BatchKind::Ingress(Box::new(IngressFrame {
                    content_hash: None,
                    ack_number: None,
                    built_in_source: Some(request.sequence.source.clone()),
                    source_fingerprint: None,
                    host: self
                        .grants
                        .get(&request.producer)
                        .and_then(|grant| grant.write.as_ref())
                        .and_then(|write| write.host.clone()),
                    family: Some(request.family.clone()),
                    write_kind_prefixes: request.write_kind_prefixes.clone(),
                    assign_orders,
                    producer: request.producer.clone(),
                    frame: String::new(),
                    material: None,
                    refusal: None,
                    declarations: vec![],
                    source: None,
                    event_types: vec![],
                    replace: None,
                })),
                records,
                archive: vec![],
            });
        }
        batches.insert(
            0,
            Batch {
                run,
                kind: BatchKind::Replay {
                    operation: s.operation,
                    source: None,
                    host: None,
                },
                records: vec![],
                archive: vec![ArchiveRequest::Replay {
                    operation: s.operation,
                    failed_records,
                    scope: ReplayScope {
                        materials: read_materials.into_iter().collect(),
                        event_types: s.event_types.clone(),
                        from: s.from,
                        until: s.until,
                    },
                }],
            },
        );
        let content =
            serde_json::to_vec(s).map_err(|_| Check::Refused("invalid replay scope".into()))?;
        let mut scope = serde_json::json!({"root":s.root,"materials":s.materials,"event_types":s.event_types,"from":s.from,"until":s.until,
            "declarations":s.declarations,"parser_build":s.parser_build,"parser_version":s.parser_version,
            "expected_live_hash":s.expected_live_hash,"content_hash":blake3::hash(&content).to_hex().to_string()});
        scope["identity"] = crate::replay::build_identity()
            .map_err(|error| Check::Unavailable(error.to_string()))?;
        Ok(crate::writer::ReplaySequence {
            operation: s.operation,
            actor: request.producer.clone(),
            scope,
            root: s.root.0,
            compare: false,
            batches: crate::replay::prepared::Batches::ready(batches),
            ingress: Some(request.clone()),
            check: std::sync::Arc::new(|| Ok(())),
        })
    }
}

fn frozen_refusal(mut batch: Batch, hash: &str) -> Batch {
    if let BatchKind::Ingress(frame) = &mut batch.kind {
        frame.content_hash = Some(hash.into());
    }
    batch
}
