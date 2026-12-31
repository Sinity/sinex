use super::cues::{Cue, Piece, absence_overlaps, absence_scope, pieces};
use super::*;
use sinex_model::event_types::ActivityWindow;

pub struct ActivityWindows;

// Planning and computation share the same splitting, ordering and gap rules.
fn groups<'a>(pieces: &[Piece<'a>], absent: &[&Piece<'a>]) -> Vec<Vec<Piece<'a>>> {
    let mut result = Vec::new();
    let mut by_scope: BTreeMap<&str, Vec<Piece<'_>>> = BTreeMap::new();
    for piece in pieces
        .iter()
        .filter(|piece| matches!(piece.cue, Cue::Operator | Cue::Physical))
    {
        // Absence boundaries divide supporting input. Conflicts stay
        // visible in elementary spans rather than extending an envelope.
        let mut remaining = vec![(piece.start, piece.end)];
        for absent in absent
            .iter()
            .filter(|absent| absence_scope(absent, &piece.scope))
        {
            remaining = remaining
                .into_iter()
                .flat_map(|(start, end)| {
                    if absent.end < start || absent.start > end {
                        return vec![(start, end)];
                    }
                    let mut out = Vec::new();
                    if start < absent.start {
                        out.push((start, end.min(absent.start)));
                    }
                    if end > absent.end {
                        out.push((start.max(absent.end), end));
                    }
                    out
                })
                .collect();
        }
        for (start, end) in remaining {
            by_scope.entry(&piece.scope).or_default().push(Piece {
                start,
                end,
                ..piece.clone()
            });
        }
    }
    for (scope, mut active) in by_scope {
        active.sort_by_cached_key(|piece| (piece.start, piece.end, stable(piece.event)));
        let mut groups: Vec<Vec<Piece<'_>>> = Vec::new();
        let mut latest = i128::MIN;
        for piece in active {
            let absent_between = absent
                .iter()
                .any(|p| absence_scope(p, scope) && absence_overlaps(p, latest, piece.start));
            if groups.is_empty() || piece.start - latest >= GAP_NS || absent_between {
                latest = piece.end;
                groups.push(vec![piece]);
            } else {
                latest = latest.max(piece.end);
                groups.last_mut().unwrap().push(piece);
            }
        }
        result.extend(groups);
    }
    result
}

impl Keyed for ActivityWindows {
    type Key = HourKey;
    const NAME: &'static str = "activity.windows";
    const VERSION: u32 = 4;
    const USES_TIME_SETTINGS: bool = true;
    const INPUTS: &'static [&'static str] = INPUTS;
    const OUTPUTS: &'static [&'static str] = &["activity.window"];
    fn keys_for(&self, input: &KeyView<'_>, env: &Env) -> Vec<Self::Key> {
        // Other changes reach existing keys through their recorded reads.
        match input.event_type {
            "key.pressed" | "pointer.button" | "pointer.moved" | "pointer.scrolled"
            | "operator_log.entry" | "work.act" => hours(input, env, &WINDOW_SUPPORT),
            _ => Vec::new(),
        }
    }
    fn inputs(&self, key: &Self::Key, env: &Env) -> Option<InputQuery> {
        inputs(key, env, &WINDOW_SUPPORT)
    }
    const CONTEXT: Option<crate::Context<Self::Key>> = Some(|key, inputs, env| {
        let Some((from, until)) = partition(key, env) else {
            return Vec::new();
        };
        let pieces = pieces(inputs, until + GAP_NS);
        let absent: Vec<_> = pieces
            .iter()
            .filter(|piece| piece.cue == Cue::Absent)
            .collect();
        let ranges = union_ranges(
            groups(&pieces, &absent)
                .iter()
                .filter_map(|group| {
                    let start = group[0].start;
                    let end = group.iter().map(|p| p.end).max()?;
                    // Context includes a point exactly at the clipped end.
                    (start < until && end >= from).then_some((start.max(from), end.min(until) + 1))
                })
                .collect(),
        );
        if ranges.is_empty() {
            return Vec::new();
        }
        // A fused command elsewhere in the padded read can suppress a
        // member inside the window. Keep this dependency even across gaps.
        let mut queries =
            vec![super::inputs(key, env, &[crate::Kind::all("command.fused")]).unwrap()];
        let context: Vec<_> = kinds(INPUTS)
            .into_iter()
            .filter(|kind| kind.event_type != "command.fused" && !WINDOW_SUPPORT.contains(kind))
            .collect();
        queries.extend(
            ranges.into_iter().map(|(start, end)| {
                InputQuery::of(context.clone(), timestamp(start), timestamp(end))
            }),
        );
        queries
    });
    fn key_state(&self, key: &Self::Key, env: &Env) -> KeyState {
        key_state(key, env)
    }

    fn compute(&self, key: &Self::Key, inputs: &[Event], env: &Env) -> Computed {
        let Some((from, until)) = partition(key, env) else {
            return Computed::default();
        };
        let pieces = pieces(inputs, until + GAP_NS);
        let absent: Vec<_> = pieces
            .iter()
            .filter(|piece| piece.cue == Cue::Absent)
            .collect();
        // A command record a fused command joins counts through the fused one.
        let joined = crate::fusion::commands().joined(inputs);
        let mut outputs = Vec::new();
        let mut wait = None;
        for group in groups(&pieces, &absent) {
            let scope = group[0].scope.as_str();
            let start = group[0].start;
            let end = group.iter().map(|p| p.end).max().unwrap();
            if start >= until || end < from {
                continue;
            }
            let clipped_start = start.max(from);
            let clipped_end = end.min(until);
            let next_absence = absent
                .iter()
                .filter(|p| absence_scope(p, scope) && p.cue == Cue::Absent && p.start >= end)
                .min_by_key(|p| p.start);
            let reason = if let Some(absence) = next_absence.filter(|p| p.start - end < GAP_NS) {
                absence.reason
            } else if env.now.unix_ns() - end >= GAP_NS {
                Some("gap")
            } else {
                None
            };
            let continues_after =
                end > until || (end == until && group.iter().any(|piece| piece.start == until));
            let provisional = reason.is_none() && !continues_after;
            if provisional {
                let pending = wait.get_or_insert_with(crate::Wait::default);
                if let Ok(deadline) = Timestamp::from_unix_ns(clipped_end + GAP_NS) {
                    pending.schedule(deadline);
                }
            }
            let context: Vec<_> = inputs
                .iter()
                .filter(|event| {
                    !joined.contains(&event.id)
                        && super::scope(&event.payload, &event.event_type) == scope
                        && event.ts_orig.at.is_some_and(|at| {
                            clipped_start <= at.unix_ns() && at.unix_ns() <= clipped_end
                        })
                })
                .collect();
            let mut apps: Vec<_> = context
                .iter()
                .filter_map(|event| FOCUS.read(event)?.get("app")?.as_str().map(str::to_owned))
                .collect();
            apps.sort();
            apps.dedup();
            let mut parents: Vec<&Event> = group
                .iter()
                .map(|piece| piece.event)
                .chain(context.iter().copied())
                .collect();
            // Absence also determines which first record owns a group.
            parents.extend(
                absent
                    .iter()
                    .filter(|piece| absence_scope(piece, scope))
                    .map(|piece| piece.event),
            );
            if let Some(absence) = next_absence.filter(|p| p.start - end < GAP_NS) {
                parents.push(absence.event);
            }
            let window = ActivityWindow {
                window_id: json!([
                    scope,
                    stable(group[0].event),
                    timestamp(from),
                    timestamp(clipped_start)
                ])
                .to_string(),
                scope: scope.into(),
                day: env
                    .time_settings
                    .day(timestamp(clipped_start))
                    .unwrap()
                    .to_string(),
                partition_start: timestamp(from),
                partition_end: timestamp(until),
                started_at: timestamp(clipped_start),
                ended_at: timestamp(clipped_end),
                counts: counts(context.iter().copied(), from, until),
                apps,
                close_reason: if end > until
                    || (end == until && group.iter().any(|piece| piece.start == until))
                {
                    None
                } else {
                    reason.map(str::to_owned)
                },
                continuation_before: start < from,
                continuation_after: end > until
                    || (end == until && group.iter().any(|piece| piece.start == until)),
                provisional,
                operator_present_s: union_seconds(
                    group
                        .iter()
                        .map(|p| (p.start.max(from), p.end.min(until)))
                        .collect(),
                ),
                operator_intervals: union_ranges(
                    group
                        .iter()
                        .map(|p| (p.start.max(from), p.end.min(until)))
                        .filter(|(start, end)| start < end || (*start < until && *start >= from))
                        .collect(),
                )
                .into_iter()
                .map(|(start, end)| (timestamp(start), timestamp(end)))
                .collect(),
            };
            outputs.push(derived(&window, Self::NAME, parents));
        }
        Computed::from_outputs(outputs, wait)
    }
}
