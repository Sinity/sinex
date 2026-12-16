//! Decoder for Polylogue's atomic version-4 work snapshot. The full typed
//! producer record stays in the sole parent; this decoder names only fields
//! consumed by work attribution.
use super::*;
use serde::Deserialize;

const REDUCER_VERSION: u32 = 2;

#[derive(Deserialize)]
struct Envelope {
    session: String,
    reducer_version: u32,
    source_position: i64,
    complete: bool,
    #[serde(default)]
    native_unavailable: Vec<Value>,
    record: Product,
}
#[derive(Deserialize)]
struct Product {
    product: String,
    snapshot: Snapshot,
}
#[derive(Deserialize)]
struct Snapshot {
    reducer_version: u32,
    position: i64,
    session_id: String,
    session: Option<Session>,
    retired: bool,
    unavailable: Vec<String>,
    sources: Vec<Source>,
    native: Vec<Value>,
    messages: Vec<Message>,
    calls: Vec<Call>,
    turns: Vec<Turn>,
}
#[derive(Deserialize)]
struct Source {
    selected: bool,
    projection: Option<BlockSelection>,
}
/// The blocks of a source the snapshot selected (Polylogue's `projection`).
#[derive(Deserialize)]
struct BlockSelection {
    block_count: u64,
    block_ordinals: Vec<u64>,
}
#[derive(Deserialize)]
struct Session {
    id: String,
}
#[derive(Deserialize)]
struct Message {
    message: String,
    role: String,
    written_by: String,
    prompt_kind: Option<String>,
    at: Option<Timestamp>,
    #[serde(default)]
    at_evidence: WorkTimeQuality,
}
#[derive(Deserialize)]
struct Call {
    entry_id: String,
    call: String,
    physical_session: String,
    native_call_id: Option<String>,
    original_block: Option<u64>,
    #[serde(default)]
    unavailable: Vec<String>,
    outcome_reason: Option<String>,
    session: String,
    action: String,
    path: Option<String>,
    at: Option<Timestamp>,
    #[serde(default)]
    at_evidence: WorkTimeQuality,
    result_at: Option<Timestamp>,
    #[serde(default)]
    result_at_evidence: WorkTimeQuality,
    outcome: Option<Outcome>,
    revision: Option<String>,
    check_name: Option<String>,
    check_passed: Option<bool>,
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Outcome {
    Ok,
    Error {
        #[serde(rename = "reason")]
        _reason: Option<Value>,
    },
    NoResult,
    Unknown {
        #[serde(rename = "reason")]
        _reason: String,
    },
}
#[derive(Deserialize)]
struct Turn {
    turn: String,
    session: String,
    start: Option<Timestamp>,
    #[serde(default)]
    start_evidence: WorkTimeQuality,
    end: Option<Timestamp>,
    #[serde(default)]
    end_evidence: WorkTimeQuality,
    errors: u64,
    #[serde(default)]
    unavailable: Vec<String>,
}

struct Entry {
    kind: &'static str,
    id: String,
    at: Option<Timestamp>,
    at_quality: WorkTimeQuality,
    end: Option<Timestamp>,
    end_quality: Option<WorkTimeQuality>,
    agency: Agency,
    action: String,
    path: Option<String>,
    failed: Option<bool>,
    details: Option<Value>,
    revision: Option<String>,
    check_name: Option<String>,
    check_passed: Option<bool>,
}
#[allow(clippy::too_many_arguments)]
fn coverage(
    parent: &Event,
    session: &str,
    reducer: Option<u32>,
    state: WorkCoverageState,
    eligible: Option<u64>,
    timed: Option<u64>,
    untimed: Option<u64>,
    reasons: BTreeMap<String, u64>,
) -> Result<Event, sinex_model::BuildError> {
    derived(
        &WorkCoverage {
            session: session.into(),
            snapshot: cite(parent),
            reducer_version: reducer,
            state,
            eligible_entries: eligible,
            timed_entries: timed,
            untimed_entries: untimed,
            reasons,
        },
        WorkActs::NAME,
        [parent],
    )
}
fn unavailable(parent: &Event, session: &str, reducer: Option<u32>, reason: &str) -> Computed {
    Computed::from_outputs(
        vec![coverage(
            parent,
            session,
            reducer,
            WorkCoverageState::Unavailable,
            None,
            None,
            None,
            [(reason.into(), 1)].into(),
        )],
        None,
    )
}

pub(super) fn compute(session: &str, inputs: &[Event], env: &Env) -> Computed {
    if session.is_empty() {
        return Computed::default();
    }
    let mut snapshots: Vec<_> = inputs
        .iter()
        .filter(|event| {
            event.event_type == "polylogue.work_snapshot" && event.payload["session"] == session
        })
        .collect();
    snapshots.sort_by_cached_key(|event| stable(event));
    let Some(first) = snapshots.first().copied() else {
        return Computed::default();
    };
    // Older reducers remain raw and citable. The highest explicit reducer
    // controls the session, including an unsupported replacement or one that
    // marks the session removed (Polylogue's `retired` flag).

    let Some(highest) = snapshots
        .iter()
        .map(|event| event.payload["reducer_version"].as_u64())
        .collect::<Option<Vec<_>>>()
        .and_then(|versions| versions.into_iter().max())
    else {
        return unavailable(first, session, None, "invalid_snapshot_reducer");
    };
    snapshots.retain(|event| event.payload["reducer_version"].as_u64() == Some(highest));
    let parent = snapshots[0];
    if highest != u64::from(REDUCER_VERSION)
        || snapshots.iter().any(|event| event.kind_version != 4)
    {
        return unavailable(
            parent,
            session,
            u32::try_from(highest).ok(),
            "unsupported_reducer_or_kind_version",
        );
    }
    if snapshots.len() != 1 {
        return unavailable(
            parent,
            session,
            Some(REDUCER_VERSION),
            "conflicting_live_snapshots",
        );
    }
    if env.outside_classes.get(&parent.kind_ref())
        != Some(&sinex_model::event_types::RecallClass::Act)
    {
        return unavailable(
            parent,
            session,
            Some(REDUCER_VERSION),
            "input_not_declared_as_act",
        );
    }
    let envelope: Envelope = match serde_json::from_value(parent.payload.clone()) {
        Ok(envelope) => envelope,
        Err(_) => return unavailable(parent, session, Some(REDUCER_VERSION), "invalid_snapshot"),
    };
    let snapshot = envelope.record.snapshot;
    if envelope.source_position < 0
        || !envelope.complete
        || envelope.record.product != "work_snapshot"
        || envelope.session != session
        || snapshot.session_id != session
        || snapshot
            .session
            .as_ref()
            .is_some_and(|metadata| metadata.id != session)
        || snapshot.reducer_version != envelope.reducer_version
        || snapshot.position != envelope.source_position
    {
        return unavailable(
            parent,
            session,
            Some(envelope.reducer_version),
            "incomplete_or_inconsistent_snapshot",
        );
    }
    let metadata = &parent.payload;
    if snapshot.retired {
        if snapshot.session.is_some()
            || !snapshot.messages.is_empty()
            || !snapshot.calls.is_empty()
            || !snapshot.turns.is_empty()
            || !snapshot.sources.is_empty()
            || !snapshot.native.is_empty()
            || [
                "repo",
                "branch",
                "kind",
                "mode",
                "machine",
                "git_identity",
                "terminal",
                "boot_id",
            ]
            .iter()
            .any(|field| metadata.get(*field).is_some_and(|value| !value.is_null()))
            || metadata["objectives"]
                .as_array()
                .is_some_and(|values| !values.is_empty())
        {
            return unavailable(
                parent,
                session,
                Some(REDUCER_VERSION),
                "invalid_retired_snapshot",
            );
        }
        return Computed::from_outputs(
            vec![coverage(
                parent,
                session,
                Some(REDUCER_VERSION),
                WorkCoverageState::Complete,
                Some(0),
                Some(0),
                Some(0),
                [("retired".into(), 1)].into(),
            )],
            None,
        );
    }
    let sparse = snapshot
        .sources
        .iter()
        .filter(|source| {
            source.selected
                && source.projection.as_ref().is_some_and(|blocks| {
                    blocks.block_ordinals.len() as u64 != blocks.block_count
                        || blocks
                            .block_ordinals
                            .iter()
                            .any(|ordinal| *ordinal >= blocks.block_count)
                        || blocks.block_ordinals.iter().collect::<BTreeSet<_>>().len()
                            != blocks.block_ordinals.len()
                })
        })
        .count();
    let mut entries = Vec::new();
    let mut uncertain_outcomes = 0u64;
    let mut call_unavailable = 0u64;
    let mut turn_unavailable = 0u64;
    for message in snapshot.messages {
        if message.role == "user"
            && message.written_by == "human"
            && message.prompt_kind.as_deref() == Some("prose")
            && metadata["kind"] == "main"
            && metadata.get("mode").is_none_or(Value::is_null)
        {
            entries.push(Entry {
                kind: "message",
                id: message.message,
                at: message.at,
                at_quality: message.at_evidence,
                end: None,
                end_quality: None,
                agency: Agency::Operator,
                action: "prompt".into(),
                path: None,
                failed: None,
                details: None,
                revision: None,
                check_name: None,
                check_passed: None,
            });
        }
    }
    for call in snapshot.calls {
        if call.session != session {
            return unavailable(
                parent,
                session,
                Some(REDUCER_VERSION),
                "entry_session_mismatch",
            );
        }
        uncertain_outcomes += u64::from(!matches!(
            &call.outcome,
            Some(Outcome::Ok | Outcome::Error { .. })
        ));
        call_unavailable += u64::from(!call.unavailable.is_empty());
        let failed = if call.check_passed == Some(false)
            || matches!(&call.outcome, Some(Outcome::Error { .. }))
        {
            Some(true)
        } else if matches!(&call.outcome, Some(Outcome::Ok)) {
            Some(false)
        } else {
            None
        };
        let details = Some(
            json!({"call":call.call,"physical_session":call.physical_session,"native_call_id":call.native_call_id,"original_block":call.original_block,"outcome_reason":call.outcome_reason,"unavailable":call.unavailable}),
        );
        entries.push(Entry {
            kind: "call",
            id: call.entry_id,
            at: call.at,
            at_quality: call.at_evidence,
            end: call.result_at,
            end_quality: Some(call.result_at_evidence),
            agency: Agency::Delegated,
            action: call.action,
            path: call.path,
            failed,
            details,
            revision: call.revision,
            check_name: call.check_name,
            check_passed: call.check_passed,
        });
    }
    for turn in snapshot.turns {
        if turn.session != session {
            return unavailable(
                parent,
                session,
                Some(REDUCER_VERSION),
                "entry_session_mismatch",
            );
        }
        turn_unavailable += u64::from(!turn.unavailable.is_empty());
        let failed = if turn.errors > 0 {
            Some(true)
        } else if turn.unavailable.is_empty() {
            Some(false)
        } else {
            None
        };
        entries.push(Entry {
            kind: "turn",
            id: turn.turn,
            at: turn.start,
            at_quality: turn.start_evidence,
            end: turn.end,
            end_quality: Some(turn.end_evidence),
            agency: Agency::Delegated,
            action: "turn".into(),
            path: None,
            failed,
            details: None,
            revision: None,
            check_name: None,
            check_passed: None,
        });
    }
    let mut identities = BTreeSet::new();
    if entries
        .iter()
        .any(|entry| entry.id.is_empty() || !identities.insert((entry.kind, entry.id.clone())))
    {
        return unavailable(
            parent,
            session,
            Some(REDUCER_VERSION),
            "duplicate_or_empty_entry_identity",
        );
    }
    let eligible = entries.len() as u64;
    let objective = objective(metadata);
    let episode = objective.as_ref().map(|objective| {
        json!([objective.kind, objective.repository, objective.reference]).to_string()
    });
    let mut outputs = Vec::new();
    let mut reasons = BTreeMap::<String, u64>::new();
    let mut untimed = 0;
    if !envelope.native_unavailable.is_empty() {
        reasons.insert(
            "native_metadata_unavailable".into(),
            envelope.native_unavailable.len() as u64,
        );
    }
    if !snapshot.unavailable.is_empty() {
        reasons.insert(
            "snapshot_source_unavailable".into(),
            snapshot.unavailable.len() as u64,
        );
    }
    if sparse > 0 {
        reasons.insert("sparse_selected_source".into(), sparse as u64);
    }
    if uncertain_outcomes > 0 {
        reasons.insert("tool_outcome_unknown".into(), uncertain_outcomes);
    }
    if call_unavailable > 0 {
        reasons.insert("tool_entry_unavailable".into(), call_unavailable);
    }
    if turn_unavailable > 0 {
        reasons.insert("turn_entry_unavailable".into(), turn_unavailable);
    }
    if snapshot.session.is_none() {
        reasons.insert("session_metadata_unavailable".into(), 1);
    }
    let git_identity = session_fact(metadata, "git_identity", &mut reasons);
    let terminal = session_fact(metadata, "terminal", &mut reasons);
    entries.sort_by(|left, right| {
        (left.at, left.kind, &left.id).cmp(&(right.at, right.kind, &right.id))
    });
    for entry in entries {
        let Some(at) = entry.at_quality.instant(entry.at) else {
            untimed += 1;
            let reason = if entry.at.is_none() {
                "entry_time_unknown"
            } else if entry.at_quality.quality == sinex_model::TimeQuality::Unknown {
                "entry_time_quality_unknown"
            } else {
                "entry_time_not_instant"
            };
            *reasons.entry(reason.into()).or_default() += 1;
            continue;
        };
        let ended_at = entry
            .end_quality
            .as_ref()
            .and_then(|quality| quality.instant(entry.end))
            .filter(|end| *end >= at);
        if entry.agency == Agency::Delegated && ended_at.is_none() {
            *reasons.entry("entry_duration_unknown".into()).or_default() += 1;
        }
        let identity = json!([session, entry.kind, entry.id]).to_string();
        let mut citation = cite(parent);
        citation.record = format!(
            "{}#{}",
            citation.record,
            json!({"identity":identity,"entry":entry.details})
        );
        outputs.push(derived(
            &WorkAct {
                act: identity,
                session: session.into(),
                episode: episode.clone(),
                objective: objective.clone(),
                label: objective
                    .as_ref()
                    .map(|objective| objective.reference.clone()),
                label_source: cite(parent),
                machine: metadata["machine"].as_str().map(str::to_owned),
                at,
                at_evidence: entry.at_quality,
                ended_at,
                ended_at_evidence: entry.end_quality,
                evidence: citation,
                agency: entry.agency,
                action: entry.action,
                path: entry.path,
                failed: entry.failed,
                revision: entry.revision,
                check_name: entry.check_name,
                check_passed: entry.check_passed,
                cwd: metadata
                    .get("cwd")
                    .or_else(|| metadata.pointer("/record/snapshot/session/cwd"))
                    .and_then(Value::as_array)
                    .and_then(|paths| paths.first())
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                git_identity: git_identity.clone(),
                terminal: terminal.clone(),
            },
            WorkActs::NAME,
            [parent],
        ));
    }
    let timed = outputs.len() as u64;
    let state = if reasons.is_empty() {
        WorkCoverageState::Complete
    } else {
        WorkCoverageState::Partial
    };
    outputs.push(coverage(
        parent,
        session,
        Some(REDUCER_VERSION),
        state,
        Some(eligible),
        Some(timed),
        Some(untimed),
        reasons,
    ));
    Computed::from_outputs(outputs, None)
}

/// A session fact the producer sent, or `None` when it sent none. A fact in
/// a shape this reading cannot use is left off the acts and counted as
/// `<field>_unreadable`, so the coverage is not Complete without it.
fn session_fact<T: serde::de::DeserializeOwned>(
    metadata: &Value,
    field: &str,
    reasons: &mut BTreeMap<String, u64>,
) -> Option<T> {
    let value = metadata.get(field).filter(|value| !value.is_null())?;
    serde_json::from_value(value.clone())
        .inspect_err(|_| {
            reasons.insert(format!("{field}_unreadable"), 1);
        })
        .ok()
}
