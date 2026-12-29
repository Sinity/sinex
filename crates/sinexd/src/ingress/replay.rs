//! Complete outside replacements use the same writer transaction as local replay.
use super::*;
use crate::{Error, Result};
use sinex_model::{ArchiveRequest, KindDeclaration, KindRef, MaterialId, ReplayScope};
use sinex_protocol::{
    ProducerReplay, ReplayMaterial, ReplayScopePage, ReplayScopeQuery, ReplayScopeRefusal,
    ReplaySelection,
};
use sinex_store::{
    producer_reads::{ReplayCustody, replay_custody},
    replay::ProducerPartGroup,
};
use sqlx::Connection;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone)]
pub(crate) struct CheckedReplay {
    pub body: sinex_model::FrameBody,
    pub host: Option<String>,
    pub family: String,
    pub write_kind_prefixes: Vec<String>,
    pub producer: String,
    pub frame: String,
    pub sequence: ProducerReplay,
}

fn unavailable(error: impl std::fmt::Display) -> Check {
    Check::Unavailable(error.to_string())
}

fn resolve(
    group: &ProducerPartGroup,
    custody: &BTreeMap<Uuid, ReplayCustody>,
) -> Result<Vec<ReplayMaterial>, Check> {
    if let Some(issue) = group.issue {
        return Err(Check::Refused(issue.to_string()));
    }
    group
        .parts
        .iter()
        .map(|&id| match custody.get(&id) {
            Some(ReplayCustody::Held { blob, length, .. }) => Ok(ReplayMaterial {
                id: MaterialId(id),
                blob: blob.clone(),
                length: *length,
            }),
            Some(ReplayCustody::Archived) => Err(Check::Refused(format!(
                "material {id} is archived; restore it before replay"
            ))),
            Some(ReplayCustody::Tombstoned) => {
                Err(Check::Refused(format!("material {id} is tombstoned")))
            }
            Some(ReplayCustody::UnknownFamily) => Err(Check::Refused(
                "historical material from an unknown family requires an explicit mapping".into(),
            )),
            Some(ReplayCustody::Missing) | None => Err(unavailable(format!(
                "material {id} has no committed extent"
            ))),
        })
        .collect()
}

pub(crate) async fn select_page(
    conn: &mut PgConnection,
    producer: &str,
    family: &str,
    query: &ReplayScopeQuery,
) -> Result<ReplayScopePage, Check> {
    const PAGE_SIZE: usize = 64;
    let mut tx = conn.begin().await.map_err(unavailable)?;
    sinex_store::query::read_one_snapshot(&mut tx)
        .await
        .map_err(unavailable)?;
    let selected = query.materials.iter().map(|id| id.0).collect::<Vec<_>>();
    let mut groups = sinex_store::replay::producer_part_groups(
        &mut tx,
        producer,
        &selected,
        query.after.map(|id| id.0),
        PAGE_SIZE + 1,
    )
    .await
    .map_err(unavailable)?;
    let mut page = ReplayScopePage::default();
    if groups.len() > PAGE_SIZE {
        groups.truncate(PAGE_SIZE);
        page.next = Some(MaterialId(groups[PAGE_SIZE - 1].root));
    }
    let ids = groups
        .iter()
        .flat_map(|group| group.parts.iter().copied())
        .collect::<Vec<_>>();
    let custody = replay_custody(&mut tx, &ids, producer, family)
        .await
        .map_err(unavailable)?;
    for group in groups {
        let root = MaterialId(group.root);
        match resolve(&group, &custody) {
            Ok(materials) => {
                let (rows, expected_live_hash) =
                    live_hash(&mut tx, family, &group.parts, query).await?;
                page.sequences.push(ReplaySelection {
                    root,
                    materials,
                    rows,
                    expected_live_hash,
                });
            }
            Err(error) if selected.len() == 1 => return Err(error),
            Err(error) => page.refusals.push(ReplayScopeRefusal {
                target: root,
                reason: error.to_string(),
            }),
        }
    }
    tx.commit().await.map_err(unavailable)?;
    Ok(page)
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
        if frame.outcome.body.conflicts_with(&request.body) {
            return Err(Check::Refused("frame_body_conflict".into()));
        }
        if let Some(reason) = &frame.refusal {
            return Err(Check::Refused(format!("recorded_frame_refused: {reason}")));
        }
    }
    Ok(frames.first().map(|_| sinex_store::Outcome::default()))
}

pub(crate) struct AuthorizedScope {
    declarations: BTreeMap<KindRef, KindDeclaration>,
    custody: BTreeMap<Uuid, ReplayCustody>,
}

pub(crate) async fn check_scope(
    conn: &mut PgConnection,
    request: &CheckedReplay,
) -> Result<AuthorizedScope, Check> {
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
    let groups = sinex_store::replay::producer_part_groups(
        conn,
        &request.producer,
        &[sequence.root.0],
        None,
        1,
    )
    .await
    .map_err(unavailable)?;
    let [group] = groups.as_slice() else {
        return Err(incomplete());
    };
    if let Some(issue) = group.issue {
        return Err(Check::Refused(issue.to_string()));
    }
    if group.root != sequence.root.0
        || !group
            .parts
            .iter()
            .copied()
            .eq(query.materials.iter().map(|id| id.0))
    {
        return Err(incomplete());
    }
    let custody = replay_custody(conn, &group.parts, &request.producer, &request.family)
        .await
        .map_err(unavailable)?;
    if resolve(group, &custody)? != sequence.materials {
        return Err(incomplete());
    }
    if !sinex_store::admission::producer_replay_materials(
        conn,
        &request.producer,
        &request.family,
        &sequence.source,
        &group.parts,
    )
    .await
    .map_err(unavailable)?
    {
        return Err(Check::Configuration(
            "replay cannot relabel a material source or invent a historical material source".into(),
        ));
    }
    let (_, expected_live_hash) = live_hash(conn, &request.family, &group.parts, &query).await?;
    if expected_live_hash != sequence.expected_live_hash {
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
    Ok(AuthorizedScope {
        declarations,
        custody,
    })
}

pub(crate) async fn check(conn: &mut PgConnection, request: &CheckedReplay) -> Result<(), Check> {
    let AuthorizedScope {
        declarations,
        custody,
    } = check_scope(conn, request).await?;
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
                // A validator can quote private fields from the replacement payload.
                let Ok(normalized) = (validator.normalize)(&event.payload) else {
                    return Err(Error::bad_request("invalid bundled replacement").into());
                };
                normalized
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
            let Some(ReplayCustody::Held { kind_prefixes, .. }) = custody.get(&location.material.0)
            else {
                return Err(Check::Refused(
                    "replacement location is outside the sequence".into(),
                ));
            };
            // Authorization at ingress checked today's credential. A wider
            // credential cannot add kinds to previously accepted material.
            if let Some(prefixes) = kind_prefixes
                && !write_access::matches(prefixes, &event.kind.name)
            {
                return Err(Check::Configuration(format!(
                    "material write grant excludes {}",
                    event.kind.name
                )));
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
        &request.body,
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
        body: sinex_model::FrameBody,
    ) -> Result<Acknowledgment> {
        self.built_in_declaration(producer, &sequence.source)
            .await?;
        let write = write_access::write(&self.grants, producer)?;
        let request = CheckedReplay {
            body,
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
                    | WriteError::SegmentAhead(_)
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
                                &request.body,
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
                        frozen_refusal(refusal(run, producer, frame, kind, reason), &request.body),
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
            self.authorize_events(&request.producer, &batch.events)?;
            let records = self
                .events(
                    &request.producer,
                    Some(&request.sequence.source),
                    &batch.events,
                    &batch.failures,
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
                kind: BatchKind::ProducerReplay(Box::new(sinex_model::ProducerReplayReadings {
                    source: request.sequence.source.clone(),
                    host: request.host.clone(),
                    family: request.family.clone(),
                    assign_orders,
                    producer: request.producer.clone(),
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
                    offsets: None..None,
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
        let content = serde_json::to_vec(s)
            .map_err(|error| Check::Refused(format!("invalid replay scope: {error}")))?;
        let mut scope = serde_json::json!({"root":s.root,"materials":s.materials,"event_types":s.event_types,"from":s.from,"until":s.until,
            "declarations":s.declarations,"parser_build":s.parser_build,"parser_version":s.parser_version,
            "expected_live_hash":s.expected_live_hash,"content_hash":blake3::hash(&content).to_hex().to_string()});
        scope["identity"] = crate::replay::build_identity()
            .map_err(|error| Check::Unavailable(error.to_string()))?;
        Ok(crate::writer::ReplaySequence {
            operation: s.operation,
            actor: request.producer.clone(),
            root: s.root.0,
            mode: crate::writer::ReplayMode::Producer {
                ingress: Box::new(request.clone()),
                scope,
            },
            batches: crate::replay::prepared::Batches::ready(batches),
            check: std::sync::Arc::new(|| Ok(())),
        })
    }
}

fn frozen_refusal(mut batch: Batch, body: &sinex_model::FrameBody) -> Batch {
    if let BatchKind::Ingress(frame) = &mut batch.kind {
        frame.body = body.clone();
    }
    batch
}
