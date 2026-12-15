//! Derived batches and dirty keys: replacing a key's output set, advancing a
//! per-event position, and marking the keys an admitted or archived event
//! changes.
use super::*;
use crate::Error;
use crate::held_keys::HoldChange;
use sinex_model::RecordOutcome;

/// What a derived batch covers (`BatchKind::Derived::scope`).
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DerivedScope {
    /// A keyed derivation's complete outputs for several keys, one batch
    /// record per key in the same order. Outputs a key produced before and no
    /// longer produces are archived; each dirty mark clears unless the key
    /// was dirtied again since.
    Keys {
        /// The input snapshot, shared across every piece of a split batch.
        position: i64,
        keys: Vec<ComputedKey>,
        /// How far archiving and tombstoning had gone when the inputs were read.
        read: ReadMark,
        /// The most previous outputs this batch may archive. A batch that
        /// would archive more is refused with [`Error::ArchiveFirst`] naming
        /// them, and the caller archives them in earlier transactions
        /// ([`DerivedScope::Archive`]). `None` archives any number.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        replaces_at_most: Option<usize>,
    },
    /// A per-event derivation's outputs for committed events up to `position`.
    Position {
        /// Successfully computed inputs, including those with no output.
        inputs: Vec<Uuid>,
        position: i64,
        /// The last input covered at `position`; `None` covers all of it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<Uuid>,
        read: ReadMark,
    },
    /// A deterministic refusal of complete keys or inputs. Previous outputs
    /// stay live; an optional per-event position covers these diagnosed inputs.
    Refused {
        inputs: Vec<RefusedWork>,
        position: Option<i64>,
        /// The last input covered at `position`, as for `Position`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<Uuid>,
        read: ReadMark,
    },
    /// Recompute these keys (a version change, `sinexctl recompute`). Carries
    /// no events; the keys are marked dirty like admission marks them.
    Recompute {
        keys: Vec<Value>,
        /// The pending whole-history recompute this batch completes: the
        /// batch carrying the last of its keys ends the operation.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        settles: Option<Uuid>,
    },
    /// Atomically select a compared producer and schedule its outputs. A
    /// selection that recomputes history leaves the previous outputs live and
    /// its switch operation unfinished, with every key of the derivation
    /// waiting while the writer that selected it runs: the
    /// caller archives the outputs in [`DerivedScope::Archive`] batches and
    /// ends the switch with [`DerivedScope::Switched`].
    Select {
        selection: crate::derivations::selection::Selection,
        keys: Vec<Value>,
    },
    /// Archive these live outputs of the derivation with their chains, in a
    /// transaction of their own: the part of a large replacement or of a
    /// version switch that one transaction is not to hold the writer for.
    /// Carries no events. Outputs that are no longer live are passed over.
    Archive {
        outputs: Vec<Uuid>,
        /// The keys whose replacement this is part of, each with the dirty
        /// mark its computation saw. They stay dirty with that mark, so the
        /// batch that completes the replacement clears it and an interrupted
        /// replacement is computed again.
        replacing: Vec<(Value, i64)>,
        /// The unfinished switch operation the outputs are archived under;
        /// the keys this batch dirties wait for its end.
        switch: Option<Uuid>,
    },
    /// End a switch whose previous outputs are archived: its operation gets
    /// its result, the keys it held are released and a per-event derivation
    /// starts reading its inputs again from the beginning.
    Switched { operation: Uuid },
    /// Stored inputs of keys, from history the runner paged through: each
    /// pair is a key and an event its key function names it for. Carries no
    /// events and marks nothing dirty.
    Inputs { inputs: Vec<(Value, Uuid)> },
    /// End the registration of a derivation the build no longer has, after
    /// its outputs were archived: its registration, progress, pending work,
    /// diagnoses and stored inputs go. Output memberships stay with the
    /// archived outputs they describe. Carries no events.
    Forget,
}

/// One native work identity, distinct even when a keyed value is a UUID.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefusedInput {
    Key(Value),
    Input(Uuid),
}

/// An input failure at the exact snapshot that computed it. Newer dirt wins.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RefusedWork {
    pub input: RefusedInput,
    pub input_seq: i64,
    /// A public cause/field pointer or SQLSTATE, never payload values.
    pub reason: String,
}

mod refusals;

/// How far archiving and tombstoning had gone when a derivation read its
/// inputs: if neither has moved since, every input it read is still live and
/// admission need not look.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ReadMark {
    /// The newest visibility change (`audit.archive_changes`).
    pub changes: i64,
    /// How many readings had been tombstoned.
    pub tombstoned: i64,
}

impl ReadMark {
    /// Where archiving and tombstoning stand now.
    pub async fn now(conn: &mut PgConnection) -> Result<Self> {
        let (changes, tombstoned): (i64, i64) = sqlx::query_as(
            "SELECT (SELECT coalesce(max(change_seq),0) FROM audit.archive_changes),
             (SELECT value FROM core.counters WHERE name='tombstoned')",
        )
        .fetch_one(conn)
        .await?;
        Ok(Self {
            changes,
            tombstoned,
        })
    }

    /// Whether every reading selected under this mark is still live.
    pub async fn holds(&self, conn: &mut PgConnection, readings: &[Uuid]) -> Result<bool> {
        Ok(not_live(conn, readings).await?.is_empty())
    }
}

/// The readings among `ids` that are no longer live.
async fn not_live(
    conn: &mut PgConnection,
    ids: &[Uuid],
) -> Result<std::collections::HashSet<Uuid>> {
    if ids.is_empty() {
        return Ok(Default::default());
    }
    Ok(sqlx::query_scalar!(
        r#"SELECT p.id AS "id!" FROM unnest($1::uuid[]) AS p(id)
           WHERE NOT EXISTS (SELECT 1 FROM core.live_equivalence l WHERE l.event_id = p.id)
             AND NOT EXISTS (SELECT 1 FROM core.live_locations l WHERE l.event_id = p.id)"#,
        ids,
    )
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .collect())
}

/// One key of a [`DerivedScope::Keys`] batch.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ComputedKey {
    pub key: Value,
    /// The dirty mark the computation saw; a later mark survives.
    pub dirty_seq: i64,
    pub wait: Option<sinex_model::derivation::Wait>,
    /// The spans its computation read; they replace the key's previous
    /// reads. An outside producer's replacement records none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reads: Vec<sinex_model::derivation::Read>,
}

impl DerivedScope {
    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).expect("scopes serialize")
    }
}

/// The same keyed admission serves producer replacements and internal derivations.
pub(super) fn batch_scope(batch: &Batch) -> Result<Option<(&str, DerivedScope)>> {
    Ok(match &batch.kind {
        BatchKind::Derived { derivation, scope } => Some((
            derivation.as_str(),
            serde_json::from_value(scope.clone())
                .map_err(|error| Error::Invalid(format!("derived batch scope: {error}")))?,
        )),
        BatchKind::Ingress(frame) => frame.replace.as_ref().map(|r| {
            (
                r.derivation.as_str(),
                DerivedScope::Keys {
                    position: r.position,
                    keys: vec![ComputedKey {
                        key: r.key.clone(),
                        dirty_seq: r.position,
                        wait: None,
                        reads: Vec::new(),
                    }],
                    read: ReadMark::default(),
                    replaces_at_most: Some(crate::ARCHIVED_PER_TRANSACTION),
                },
            )
        }),
        _ => None,
    })
}

/// Apply a derived batch: replace each key's output set, clear its dirty
/// mark, record whether it waits; or advance a per-event position. Set-based
/// over the batch's keys, so a batch of many keys costs a few statements.
pub(super) async fn apply_derived(
    conn: &mut PgConnection,
    derivation: &str,
    scope: DerivedScope,
    batch: &Batch,
    resolved: &[Option<Uuid>],
    (admitted_reading_order, head): (Option<i64>, i64),
    keys: &dyn DirtyKeys,
) -> Result<Applied> {
    let mut hold_change = None;
    let mut archived_at = None;
    let dirty: Result<usize> = match scope {
        DerivedScope::Refused {
            inputs,
            position,
            after,
            read,
        } => {
            if batch.event_count() != 0 {
                return Err(Error::Invalid("refused work cannot admit outputs".into()));
            }
            refusals::record(conn, derivation, &inputs, batch.run, read).await?;
            if let Some(position) = position {
                refusals::position(conn, derivation, position, after, admitted_reading_order)
                    .await?;
            }
            Ok(0)
        }
        DerivedScope::Select {
            selection,
            keys: marked,
        } => {
            if batch.event_count() != 0 {
                return Err(Error::Invalid("a selection carries no events".into()));
            }
            crate::derivations::selection::validate(conn, derivation, &selection).await?;
            let recomputes = selection.history == sinex_model::DerivationHistory::Recompute;
            if recomputes {
                refusals::clear_all(conn, derivation).await?;
                // The switch marks every key, which is what a pending
                // whole-history recompute owes.
                sqlx::query!(
                    "UPDATE core.operations SET result = 'ok',
                       end_seq = (SELECT value FROM core.counters WHERE name = 'commit_seq')
                     WHERE kind = 'derivation_recompute' AND result IS NULL
                       AND scope->>'derivation' = $1",
                    derivation,
                )
                .execute(&mut *conn)
                .await?;
            }
            let seq = super::archive::position(conn).await?;
            sqlx::query("INSERT INTO registry.derivations (name,version,kind,inputs,outputs) VALUES ($1,$2,$3,$4,$5) ON CONFLICT (name) DO UPDATE SET version=EXCLUDED.version,kind=EXCLUDED.kind,inputs=EXCLUDED.inputs,outputs=EXCLUDED.outputs")
                .bind(derivation).bind(selection.version).bind(&selection.kind).bind(&selection.inputs).bind(&selection.outputs)
                .execute(&mut *conn).await?;
            // A switch that recomputes history ends once the previous outputs
            // are archived; one that keeps history is complete here.
            sqlx::query(
                "INSERT INTO core.operations (id,kind,actor,scope,start_seq,end_seq,result)
                 VALUES ($1,'producer_switch',$2,$3,$4,
                   CASE WHEN $5 THEN NULL ELSE $4 END, CASE WHEN $5 THEN NULL ELSE 'ok' END)",
            )
            .bind(selection.operation)
            .bind(&selection.actor)
            .bind(serde_json::json!({"derivation": derivation, "comparison": selection.comparison, "version": selection.version, "build": selection.build, "history": selection.history, "settings": selection.settings}))
            .bind(seq)
            .bind(recomputes)
            .execute(&mut *conn)
            .await?;
            let name = derivation.to_owned();
            let dirty = mark_dirty(
                conn,
                marked.into_iter().map(|key| (name.clone(), key)).collect(),
                seq,
            )
            .await?;
            Ok(dirty)
        }
        DerivedScope::Archive {
            outputs,
            replacing,
            switch,
        } => {
            if batch.event_count() != 0 {
                return Err(Error::Invalid(
                    "an archive of outputs carries no events".into(),
                ));
            }
            if let Some(operation) = switch {
                crate::derivations::selection::unfinished(conn, derivation, operation).await?;
            }
            let (replaced_keys, seen): (Vec<Value>, Vec<i64>) = replacing.into_iter().unzip();
            let live = if switch.is_some() {
                // A version switch retires readings made by this producer;
                // the caller already selected them at the switch position.
                sqlx::query_scalar!(
                    r#"SELECT p.id AS "id!" FROM unnest($1::uuid[]) AS p(id)
                       WHERE EXISTS (SELECT 1 FROM core.live_equivalence l
                                     WHERE l.event_id = p.id AND l.source = $2)
                          OR EXISTS (SELECT 1 FROM derivation.outputs o
                                     WHERE o.event_id = p.id AND o.derivation = $2
                                       AND o.selected IS NOT FALSE)"#,
                    &outputs,
                    derivation,
                )
                .fetch_all(&mut *conn)
                .await?
            } else {
                // A live sibling key may have selected one of these
                // readings since the budget refusal. Only retire orphaned
                // readings, and leave the replaced keys dirty until commit.
                crate::key_outputs::leave_outputs(
                    conn,
                    derivation,
                    &replaced_keys,
                    (&[], &[]),
                    Some(&outputs),
                )
                .await?
            };
            let seq = super::archive::position(conn).await?;
            sqlx::query!(
                r#"INSERT INTO derivation.dirty (derivation, key, first_dirty_seq, last_dirty_seq)
                   SELECT $1, k, s, s FROM unnest($2::jsonb[], $3::bigint[]) AS r(k, s)
                   ON CONFLICT (derivation, key) DO NOTHING"#,
                derivation,
                &replaced_keys,
                &seen,
            )
            .execute(&mut *conn)
            .await?;
            let computed = replaced_keys.into_iter().collect();
            let reason = if switch.is_some() {
                sinex_model::ArchiveReason::VersionChange
            } else {
                sinex_model::ArchiveReason::Recomputed
            };
            let dirty = archive_chains(
                conn,
                &live,
                &[],
                seq,
                keys,
                Some((derivation, &computed)),
                (reason, switch),
            )
            .await?;
            if let Some(operation) = switch {
                hold_change = Some(HoldChange::Hold {
                    operation,
                    position: seq,
                });
            }
            Ok(dirty)
        }
        DerivedScope::Switched { operation } => {
            if batch.event_count() != 0 {
                return Err(Error::Invalid(
                    "the end of a switch carries no events".into(),
                ));
            }
            let kind =
                crate::derivations::selection::unfinished(conn, derivation, operation).await?;
            if kind == "per_event" {
                crate::derivations::reset_position(conn, derivation).await?;
            }
            sqlx::query!(
                "UPDATE core.operations SET result = 'ok',
                   end_seq = (SELECT value FROM core.counters WHERE name = 'commit_seq')
                 WHERE id = $1",
                operation,
            )
            .execute(&mut *conn)
            .await?;
            hold_change = Some(HoldChange::Release { operation });
            Ok(0)
        }
        DerivedScope::Forget => {
            if batch.event_count() != 0 {
                return Err(Error::Invalid("forgetting carries no events".into()));
            }
            crate::registry::forget_derivation(conn, derivation).await?;
            Ok(0)
        }
        DerivedScope::Inputs { inputs } => {
            if batch.event_count() != 0 {
                return Err(Error::Invalid("stored inputs carry no events".into()));
            }
            let name = derivation.to_owned();
            store_inputs(
                conn,
                inputs
                    .into_iter()
                    .map(|(key, event)| (name.clone(), key, event))
                    .collect(),
            )
            .await?;
            Ok(0)
        }
        DerivedScope::Recompute {
            keys: marked,
            settles,
        } => {
            refusals::clear_keys(conn, derivation, &marked).await?;
            if let Some(operation) = settles {
                crate::derivations::settle_recompute(conn, derivation, operation).await?;
            }
            let seq =
                sqlx::query_scalar!("SELECT value FROM core.counters WHERE name = 'commit_seq'")
                    .fetch_one(&mut *conn)
                    .await?;
            let name = derivation.to_string();
            mark_dirty(
                conn,
                marked.into_iter().map(|k| (name.clone(), k)).collect(),
                seq,
            )
            .await
        }
        DerivedScope::Position {
            inputs,
            position,
            after,
            ..
        } => {
            refusals::clear_inputs(conn, derivation, &inputs).await?;
            let produced: Vec<Uuid> = resolved.iter().flatten().copied().collect();
            let gone = sqlx::query_scalar!(
                r#"WITH children AS MATERIALIZED (
                     SELECT DISTINCT edge.child FROM unnest($2::uuid[]) input(id)
                     CROSS JOIN LATERAL core.event_children_of(input.id) edge
                   )
                   SELECT e.id FROM core.events e
                   WHERE e.source = $1
                     AND e.id >= (SELECT child FROM children ORDER BY child LIMIT 1)
                     AND e.id <= (SELECT child FROM children ORDER BY child DESC LIMIT 1)
                     AND e.id = ANY(ARRAY(SELECT child FROM children))
                     AND NOT (e.id = ANY($3))
                     AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)"#,
                derivation,
                &inputs,
                &produced,
            )
            .fetch_all(&mut *conn)
            .await?;
            let dirty = if gone.is_empty() {
                0
            } else {
                let seq = super::archive::position(conn).await?;
                archive_chains(
                    conn,
                    &gone,
                    &[],
                    seq,
                    keys,
                    None,
                    (sinex_model::ArchiveReason::Recomputed, None),
                )
                .await?
            };
            refusals::position(conn, derivation, position, after, admitted_reading_order).await?;
            Ok(dirty)
        }
        DerivedScope::Keys {
            position,
            keys: scoped,
            replaces_at_most,
            ..
        } => {
            if scoped.len() != batch.records.len() {
                return Err(Error::Invalid(format!(
                    "derived batch: {} keys for {} records",
                    scoped.len(),
                    batch.records.len()
                )));
            }
            // Each record's events, by their place in the batch, belong to
            // its key; the live reading each ended as is that key's output.
            let (mut out_keys, mut out_ids) = (Vec::new(), Vec::new());
            let mut at = 0usize;
            for (record, scope) in batch.records.iter().zip(&scoped) {
                let n = match record {
                    RecordOutcome::Events { events, .. } => events.len(),
                    RecordOutcome::Failure { .. } => 0,
                };
                for live in resolved.get(at..at + n).unwrap_or(&[]).iter().flatten() {
                    out_keys.push(scope.key.clone());
                    out_ids.push(*live);
                }
                at += n;
            }
            let all_keys: Vec<Value> = scoped.iter().map(|s| s.key.clone()).collect();
            refusals::clear_keys(conn, derivation, &all_keys).await?;
            // The whole output-set replacement rolls back if archiving the
            // unowned readings would exceed the batch budget.
            crate::key_outputs::join_outputs(conn, derivation, &out_keys, &out_ids).await?;
            let gone = crate::key_outputs::leave_outputs(
                conn,
                derivation,
                &all_keys,
                (&out_keys, &out_ids),
                None,
            )
            .await?;
            if replaces_at_most.is_some_and(|most| gone.len() > most) {
                return Err(Error::ArchiveFirst(gone));
            }
            let mut dirty = 0;
            if !gone.is_empty() {
                let seq = super::archive::position(conn).await?;
                archived_at = Some(seq);
                let computed = all_keys.iter().cloned().collect();
                dirty += archive_chains(
                    conn,
                    &gone,
                    &[],
                    seq,
                    keys,
                    Some((derivation, &computed)),
                    (sinex_model::ArchiveReason::Recomputed, None),
                )
                .await?;
            }
            let read: Vec<_> = scoped
                .iter()
                .map(|scope| (&scope.key, scope.reads.as_slice()))
                .collect();
            crate::reads::replace(conn, derivation, &read).await?;
            // An input arriving after the snapshot was matched against the
            // old reads. Check it against the new ones before retiring marks.
            if position < head {
                dirty += crate::reads::mark_concurrent_changes(
                    conn, keys, derivation, &read, position, head,
                )
                .await?;
            }
            let seqs: Vec<i64> = scoped.iter().map(|s| s.dirty_seq).collect();
            sqlx::query!(
                r#"DELETE FROM derivation.dirty d USING unnest($2::jsonb[], $3::bigint[]) AS s(k, seq)
                   WHERE d.derivation = $1 AND d.key = s.k AND d.last_dirty_seq <= s.seq"#,
                derivation,
                &all_keys,
                &seqs,
            )
            .execute(&mut *conn)
            .await?;
            let mut waiting = Vec::new();
            let mut refresh = Vec::new();
            let mut done = Vec::new();
            for scope in scoped {
                if let Some(wait) = scope.wait {
                    waiting.push(scope.key);
                    // Rounding down would wake a nanosecond deadline while
                    // the result is still provisional, repeatedly at one clock.
                    refresh.push(wait.refresh_at.and_then(crate::derivations::ceiling));
                } else {
                    done.push(scope.key);
                }
            }
            sqlx::query!(
                r#"INSERT INTO derivation.waiting (derivation, key, refresh_at)
                   SELECT $1, k, t FROM unnest($2::jsonb[], $3::timestamptz[]) AS w(k,t)
                   ON CONFLICT (derivation, key) DO UPDATE SET refresh_at=EXCLUDED.refresh_at"#,
                derivation,
                &waiting,
                &refresh as &[Option<time::OffsetDateTime>],
            )
            .execute(&mut *conn)
            .await?;
            sqlx::query!(
                "DELETE FROM derivation.waiting WHERE derivation = $1 AND key = ANY($2)",
                derivation,
                &done,
            )
            .execute(&mut *conn)
            .await?;
            Ok(dirty)
        }
    };
    Ok(Applied {
        dirty: dirty?,
        hold_change,
        archived_at,
    })
}

pub(super) struct Applied {
    pub dirty: usize,
    pub hold_change: Option<HoldChange>,
    pub archived_at: Option<i64>,
}

/// A derived batch without the outputs that cite an input which stopped
/// being live after the derivation read it: a replay or a newer reading
/// archived or tombstoned it while the outputs were computed.
/// Such outputs are never admitted. A key with one is left out whole, its
/// previous outputs untouched and the key marked dirty, so it is computed
/// again from the inputs live now; a per-event output is dropped alone, and
/// the input's replacement, committed later, gets its own. Returns `None`
/// when nothing is dropped, else the batch kept and the outputs dropped.
pub(super) async fn without_superseded_inputs(
    conn: &mut PgConnection,
    batch: &Batch,
) -> Result<Option<(Batch, usize)>> {
    let BatchKind::Derived { derivation, scope } = &batch.kind else {
        return Ok(None);
    };
    let scope: DerivedScope = serde_json::from_value(scope.clone())
        .map_err(|e| Error::Invalid(format!("derived batch scope: {e}")))?;
    let read = match &scope {
        DerivedScope::Keys { read, .. } | DerivedScope::Position { read, .. } => *read,
        DerivedScope::Recompute { .. }
        | DerivedScope::Select { .. }
        | DerivedScope::Archive { .. }
        | DerivedScope::Switched { .. }
        | DerivedScope::Inputs { .. }
        | DerivedScope::Forget
        | DerivedScope::Refused { .. } => return Ok(None),
    };
    // Nothing archived or tombstoned since the inputs were read: all still live.
    let now = ReadMark::now(conn).await?;
    if now.changes <= read.changes && now.tombstoned <= read.tombstoned {
        return Ok(None);
    }
    let mut parents: Vec<Uuid> = batch
        .events()
        .filter_map(|e| match &e.origin {
            Origin::Derived { parents } => Some(parents.iter().map(|p| p.0)),
            Origin::Record { .. } => None,
        })
        .flatten()
        .collect();
    if parents.is_empty() {
        return Ok(None);
    }
    parents.sort_unstable();
    parents.dedup();
    let superseded = not_live(conn, &parents).await?;
    if superseded.is_empty() {
        return Ok(None);
    }
    let cites_superseded = |e: &Event| match &e.origin {
        Origin::Derived { parents } => parents.iter().any(|p| superseded.contains(&p.0)),
        Origin::Record { .. } => false,
    };
    let mut kept = batch.clone();
    let mut dropped = 0usize;
    match scope {
        DerivedScope::Keys {
            position,
            keys: scoped,
            read,
            replaces_at_most,
        } => {
            if scoped.len() != batch.records.len() {
                return Err(Error::Invalid(format!(
                    "derived batch: {} keys for {} records",
                    scoped.len(),
                    batch.records.len()
                )));
            }
            let mut records = Vec::new();
            let mut kept_keys = Vec::new();
            let mut again = Vec::new();
            let name = derivation.to_owned();
            for (record, key) in batch.records.iter().zip(scoped) {
                let events = match record {
                    RecordOutcome::Events { events, .. } => events.as_slice(),
                    RecordOutcome::Failure { .. } => &[],
                };
                if events.iter().any(cites_superseded) {
                    dropped += events.len();
                    again.push((name.clone(), key.key));
                } else {
                    records.push(record.clone());
                    kept_keys.push(key);
                }
            }
            let seq =
                sqlx::query_scalar!("SELECT value FROM core.counters WHERE name = 'commit_seq'")
                    .fetch_one(&mut *conn)
                    .await?;
            mark_dirty(conn, again, seq).await?;
            kept.records = records;
            kept.kind = BatchKind::Derived {
                derivation: derivation.clone(),
                scope: DerivedScope::Keys {
                    position,
                    keys: kept_keys,
                    read,
                    replaces_at_most,
                }
                .to_value(),
            };
        }
        DerivedScope::Position {
            inputs,
            position,
            after,
            read,
        } => {
            kept.kind = BatchKind::Derived {
                derivation: derivation.clone(),
                scope: DerivedScope::Position {
                    inputs: inputs
                        .into_iter()
                        .filter(|id| !superseded.contains(id))
                        .collect(),
                    position,
                    after,
                    read,
                }
                .to_value(),
            };
            for record in &mut kept.records {
                if let RecordOutcome::Events { events, .. } = record {
                    let before = events.len();
                    events.retain(|e| !cites_superseded(e));
                    dropped += before - events.len();
                }
            }
        }
        DerivedScope::Recompute { .. }
        | DerivedScope::Select { .. }
        | DerivedScope::Archive { .. }
        | DerivedScope::Switched { .. }
        | DerivedScope::Inputs { .. }
        | DerivedScope::Forget
        | DerivedScope::Refused { .. } => return Ok(None),
    }
    Ok(Some((kept, dropped)))
}

pub(crate) async fn mark_dirty(
    conn: &mut PgConnection,
    dirty: Vec<(String, Value)>,
    seq: i64,
) -> Result<usize> {
    if dirty.is_empty() {
        return Ok(0);
    }
    let n = dirty.len();
    // Many events affect the same day or hour. Deduplicate before encoding
    // the SQL parameters, while keeping the number of offered marks in the outcome.
    let mut unique = std::collections::HashSet::new();
    for key in dirty {
        unique.insert(key);
    }
    let (names, keys): (Vec<String>, Vec<Value>) =
        unique.into_iter().map(|(n, k)| (n.to_owned(), k)).unzip();
    sqlx::query!(
        r#"INSERT INTO derivation.dirty (derivation, key, first_dirty_seq, last_dirty_seq)
           SELECT DISTINCT d, k, $3::bigint, $3::bigint FROM unnest($1::text[], $2::jsonb[]) AS u(d, k)
           ON CONFLICT (derivation, key) DO UPDATE SET last_dirty_seq = greatest(derivation.dirty.last_dirty_seq, EXCLUDED.last_dirty_seq)"#,
        &names,
        &keys,
        seq,
    )
    .execute(&mut *conn)
    .await?;
    Ok(n)
}

/// Keep, for keys whose shape declares it, the events their key function
/// names them for. The runner reads such a key by these IDs, filtered to live
/// readings, so a row outlives its event's archival and its restore finds it.
pub(crate) async fn store_inputs(
    conn: &mut PgConnection,
    inputs: Vec<(String, Value, Uuid)>,
) -> Result<()> {
    if inputs.is_empty() {
        return Ok(());
    }
    let mut names = Vec::with_capacity(inputs.len());
    let mut keys = Vec::with_capacity(inputs.len());
    let mut events = Vec::with_capacity(inputs.len());
    for (name, key, event) in inputs {
        names.push(name);
        keys.push(key);
        events.push(event);
    }
    sqlx::query!(
        r#"INSERT INTO derivation.inputs (derivation, key_hash, event_id)
           SELECT d, md5(k::text)::uuid, e FROM unnest($1::text[], $2::jsonb[], $3::uuid[]) AS i(d, k, e)
           ON CONFLICT DO NOTHING"#,
        &names,
        &keys,
        &events,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The keys a group of changed inputs dirties: those their key functions
/// name, and those whose recorded reads they touch. Each group is matched
/// while its payloads are in memory; only the keys are kept.
#[derive(Default)]
pub(super) struct DirtyInputs {
    direct: Vec<(String, Value)>,
    stored: Vec<(String, Value, Uuid)>,
}

impl DirtyInputs {
    pub(super) async fn add(
        &mut self,
        conn: &mut PgConnection,
        inputs: &[KeyInput<'_>],
        keys: &dyn DirtyKeys,
    ) -> Result<()> {
        let mut read = Vec::with_capacity(inputs.len());
        for input in inputs {
            if !keys.reads_type(input.event_type) {
                continue;
            }
            for (derivation, key) in keys.keys(input) {
                if keys.stores_inputs(&derivation, &key) {
                    self.stored
                        .push((derivation.clone(), key.clone(), input.id));
                }
                self.direct.push((derivation, key));
            }
            read.push(input.clone());
        }
        let preceding = crate::live_intervals::preceding_reports(conn, &read).await?;
        let preceding: Vec<_> = preceding
            .iter()
            .map(|(id, event_type, ts_orig, payload)| KeyInput {
                id: *id,
                event_type,
                ts_orig: *ts_orig,
                payload,
            })
            .collect();
        for input in &preceding {
            self.direct.extend(keys.keys(input));
        }
        read.extend(preceding);
        self.direct
            .extend(crate::reads::touched(conn, &read).await?);
        Ok(())
    }

    pub(super) async fn mark(self, conn: &mut PgConnection, seq: i64) -> Result<usize> {
        store_inputs(conn, self.stored).await?;
        mark_dirty(conn, self.direct, seq).await
    }
}

pub(super) async fn mark_inputs_dirty(
    conn: &mut PgConnection,
    inputs: &[KeyInput<'_>],
    seq: i64,
    keys: &dyn DirtyKeys,
) -> Result<usize> {
    let mut dirty = DirtyInputs::default();
    dirty.add(conn, inputs, keys).await?;
    dirty.mark(conn, seq).await
}

/// Keys a batch is computing now, with their derivation: their own outputs
/// leaving the live set does not dirty them again.
pub(crate) type ComputedKeys<'a> = Option<(&'a str, &'a std::collections::HashSet<Value>)>;

/// Take the chains under `roots` out of the live set at `seq`: every live
/// reading among the roots and their descendants is archived, keyed
/// aggregates included, and every key that read one is marked dirty, so it
/// recomputes from the inputs that remain and no stored descendant keeps an
/// archived parent. A root that a newer reading replaced has already left
/// the live tables; `replaced` names such roots with their event types.
pub(crate) async fn archive_chains(
    conn: &mut PgConnection,
    roots: &[Uuid],
    replaced: &[(Uuid, &str)],
    seq: i64,
    keys: &dyn DirtyKeys,
    computed: ComputedKeys<'_>,
    (reason, operation): (sinex_model::ArchiveReason, Option<Uuid>),
) -> Result<usize> {
    let chain = super::archive::live_chain(conn, roots).await?;
    let mut selected: Vec<(Uuid, &str)> = replaced.to_vec();
    selected.extend(chain.iter().map(|(id, kind)| (*id, kind.as_str())));
    let marked = mark_selected_dirty(conn, &selected, seq, keys, computed).await?;
    let leaving: Vec<Uuid> = chain.iter().map(|(id, _)| *id).collect();
    super::archive::archive_at(conn, &leaving, seq, reason, None, operation).await?;
    remove_live(conn, &leaving).await?;
    Ok(marked)
}

/// The keys a batch computes whole, with its derivation.
pub(super) fn computed_keys(
    batch: &Batch,
) -> Result<Option<(&str, std::collections::HashSet<Value>)>> {
    Ok(match batch_scope(batch)? {
        Some((derivation, DerivedScope::Keys { keys, .. })) => Some((
            derivation,
            keys.into_iter().map(|scope| scope.key).collect(),
        )),
        _ => None,
    })
}

/// How many selected events one payload read covers. A compressed batch
/// holds a thousand rows, so a group this size reads about as many rows as
/// it returns when its events were stored together.
pub(crate) const KEY_INPUTS_PER_READ: usize = 4096;

/// Mark the keys that read the `selected` events, each named with its event
/// type, and the keys they are outputs of. The types say which events any
/// derivation reads; only those payloads are read, once each, in ID order: a
/// group's inclusive ID bounds and its types skip the chunks and compressed
/// batches that hold none of it. Keys that already have these outputs become
/// dirty even when no current derivation reads their kind.
pub(crate) async fn mark_selected_dirty(
    conn: &mut PgConnection,
    selected: &[(Uuid, &str)],
    seq: i64,
    keys: &dyn DirtyKeys,
    computed: ComputedKeys<'_>,
) -> Result<usize> {
    if selected.is_empty() {
        return Ok(0);
    }
    let mut read: Vec<(Uuid, &str)> = selected
        .iter()
        .filter(|(_, kind)| keys.reads_type(kind))
        .copied()
        .collect();
    read.sort_unstable();
    read.dedup();
    let mut dirty = DirtyInputs::default();
    for group in read.chunks(KEY_INPUTS_PER_READ) {
        let ids: Vec<Uuid> = group.iter().map(|(id, _)| *id).collect();
        let mut kinds: Vec<String> = group.iter().map(|(_, kind)| (*kind).to_owned()).collect();
        kinds.sort_unstable();
        kinds.dedup();
        // Planned afresh with its arrays, like the other reads by event ID,
        // so chunks and batches are pruned by this group's values.
        let rows = sqlx::query_as::<_, (Uuid, String, Option<time::OffsetDateTime>, Value)>(
            "SELECT e.id, e.event_type, e.ts_orig, e.payload FROM core.events e
             WHERE e.id = ANY($1) AND e.id >= $2 AND e.id <= $3 AND e.event_type = ANY($4)",
        )
        .bind(&ids)
        .bind(ids[0])
        .bind(ids[ids.len() - 1])
        .bind(&kinds)
        .persistent(false)
        .fetch_all(&mut *conn)
        .await?;
        let inputs: Vec<_> = rows
            .iter()
            .map(|(id, event_type, ts_orig, payload)| KeyInput {
                id: *id,
                event_type,
                ts_orig: *ts_orig,
                payload,
            })
            .collect();
        dirty.add(conn, &inputs, keys).await?;
    }
    let mut marked = dirty.mark(conn, seq).await?;
    // A key may come from a request or a semantic join rather than from the
    // output's fields. Being the key of an existing output also makes it dirty.
    let ids: Vec<Uuid> = selected.iter().map(|(id, _)| *id).collect();
    let output_keys = sqlx::query!(
        "SELECT DISTINCT derivation, key FROM derivation.outputs
         WHERE event_id = ANY($1) AND selected IS NOT FALSE",
        &ids,
    )
    .fetch_all(&mut *conn)
    .await?;
    marked += mark_dirty(
        conn,
        output_keys
            .into_iter()
            .filter(|row| {
                !computed
                    .is_some_and(|(name, keys)| name == row.derivation && keys.contains(&row.key))
            })
            .map(|row| (row.derivation, row.key))
            .collect(),
        seq,
    )
    .await?;
    Ok(marked)
}

#[cfg(test)]
mod tests;
