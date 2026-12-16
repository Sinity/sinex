use super::*;
use std::borrow::Cow;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Cue {
    Operator,
    Physical,
    PresenceReport,
    Absent,
    Focus,
    Playback,
    Delegated,
    Coverage,
    NoInput,
}

#[derive(Clone)]
pub(super) struct Piece<'a> {
    pub start: i128,
    pub end: i128,
    pub scope: String,
    pub cue: Cue,
    pub event: &'a Event,
    /// The stored payload, or a focus, play or rest record in its family's
    /// common payload.
    pub payload: Cow<'a, Value>,
    pub reason: Option<&'static str>,
}

fn physical(event: &Event) -> bool {
    event
        .payload
        .pointer("/extra/layer")
        .and_then(Value::as_str)
        == Some("evdev")
        && event
            .payload
            .pointer("/extra/virtual")
            .and_then(Value::as_bool)
            == Some(false)
}

/// A player's report lasts until the same player's next report, at most
/// its length, as the store keeps it; one that is still ongoing reaches
/// `horizon`, the end of the read window.
pub(super) fn pieces(inputs: &[Event], horizon: i128) -> Vec<Piece<'_>> {
    let mut pieces = Vec::new();
    let report_ends = sinex_model::clock::report_ends(inputs);
    for event in inputs {
        let Some(at) = event.ts_orig.at else {
            continue;
        };
        let payload = &event.payload;
        let kind = event.event_type.as_str();
        let family = [
            (&FOCUS, Cue::Focus, None),
            (&PLAYS, Cue::Playback, None),
            (&REST, Cue::Absent, Some("sleep")),
        ]
        .into_iter()
        .find(|(family, ..)| family.admits(kind, payload));
        if let Some((family, cue, reason)) = family {
            let Some(common) = family.read(event) else {
                continue;
            };
            let end = match report_ends.get(&event.id) {
                Some(Some(end)) => end.max(&at).unix_ns(),
                Some(None) => horizon.max(at.unix_ns()),
                // An end not recorded yet leaves the record's instant.
                None => serde_json::from_value::<Timestamp>(common["ended_at"].clone())
                    .map_or(at, |end| end.max(at))
                    .unix_ns(),
            };
            pieces.push(Piece {
                start: at.unix_ns(),
                end,
                scope: scope(payload, kind),
                cue,
                event,
                payload: Cow::Owned(common),
                reason,
            });
            continue;
        }
        let Some((start, end)) = geometry(kind, payload, at) else {
            continue;
        };
        let (cue, reason) = match kind {
            "key.pressed" | "pointer.button" | "pointer.moved" | "pointer.scrolled"
                if physical(event) =>
            {
                (Cue::Physical, None)
            }
            "presence.span" | "presence.interval" => (Cue::PresenceReport, None),
            "state.interval" => match (payload["state_kind"].as_str(), payload["label"].as_str()) {
                (Some("desktop.lock"), Some("locked")) => (Cue::Absent, Some("lock")),
                (Some("desktop.display"), Some("off")) => (Cue::Absent, Some("display_off")),
                (Some("machine.suspend"), Some("suspended")) => (Cue::Absent, Some("suspend")),
                _ => continue,
            },
            "journal.entry"
                if payload["identifier"] == "systemd-sleep"
                    && payload["message"].as_str().is_some_and(|message| {
                        message.starts_with("Performing sleep operation")
                    }) =>
            {
                (Cue::Absent, Some("suspend"))
            }
            "operator_log.entry" if event.source == "operator.raw-log" => (Cue::Operator, None),
            "input.coverage" => (Cue::Coverage, None),
            "work.act" if payload["agency"] == "operator" => (Cue::Operator, Some("recorded_act")),
            "work.act" if payload["agency"] == "delegated" => (Cue::Delegated, None),
            _ => continue,
        };
        pieces.push(Piece {
            start,
            end,
            scope: scope(payload, kind),
            cue,
            event,
            payload: Cow::Borrowed(payload),
            reason,
        });
    }
    // Readings of one record share its stable identity; their reading ID
    // orders them so bouts pair the same readings in every arrival order.
    pieces.sort_by_cached_key(|piece| {
        (
            piece.scope.clone(),
            piece.start,
            stable(piece.event),
            piece.event.id,
        )
    });
    // Only observed physical events bound a bout. Virtual input and focus
    // never bridge its gaps or extend it beyond the last observed input.
    let physical: Vec<_> = pieces
        .iter()
        .filter(|piece| piece.cue == Cue::Physical)
        .cloned()
        .collect();
    for pair in physical.windows(2) {
        let (first, next) = (&pair[0], &pair[1]);
        let same_window = first
            .event
            .payload
            .get("window")
            .and_then(Value::as_str)
            .zip(next.event.payload.get("window").and_then(Value::as_str))
            .is_some_and(|(first, next)| !first.is_empty() && first == next);
        let interrupted = pieces.iter().any(|piece| {
            piece.scope == first.scope
                && piece.cue == Cue::Focus
                && piece.start > first.start
                && piece.start < next.start
        });
        let quiet = next.start - first.start > BOUT_NS
            && next.start - first.start <= GAP_NS
            && same_window
            && !interrupted;
        if first.scope == next.scope && (next.start - first.start <= BOUT_NS || quiet) {
            pieces.push(Piece {
                end: next.start,
                cue: Cue::Operator,
                reason: quiet.then_some("reading_gap"),
                ..first.clone()
            });
            pieces.push(Piece {
                start: first.start,
                end: next.start,
                cue: Cue::Operator,
                reason: quiet.then_some("reading_gap"),
                ..next.clone()
            });
        }
    }
    // Silence is absence only inside a recorded physical capture interval.
    // A missing capture interval leaves it unknown.
    let coverage: Vec<_> = pieces
        .iter()
        .filter(|piece| piece.cue == Cue::Coverage)
        .cloned()
        .collect();
    for interval in coverage {
        let mut last = interval.start;
        for input in physical.iter().filter(|piece| {
            piece.scope == interval.scope
                && piece.start >= interval.start
                && piece.start <= interval.end
        }) {
            let end = input.start;
            let start = last + 180 * SECOND;
            if start < end {
                pieces.push(Piece {
                    start,
                    end,
                    cue: Cue::NoInput,
                    reason: Some("no_input"),
                    ..interval.clone()
                });
            }
            last = end;
        }
        if last + 180 * SECOND < interval.end {
            pieces.push(Piece {
                start: last + 180 * SECOND,
                cue: Cue::NoInput,
                reason: Some("no_input"),
                ..interval
            });
        }
    }
    pieces
}

/// Whether this piece is an absence overlapping `from..=until`.
pub(super) fn absence_overlaps(piece: &Piece<'_>, from: i128, until: i128) -> bool {
    piece.cue == Cue::Absent && piece.start <= until && piece.end >= from
}

/// Sleep describes the person across devices. Suspend describes every seat
/// on its captured host; a lock with no captured seat does not cover another.
pub(super) fn absence_scope(piece: &Piece<'_>, other: &str) -> bool {
    if piece.scope == other || piece.reason == Some("sleep") {
        return true;
    }
    if piece.reason != Some("suspend") {
        return false;
    }
    fn host(scope: &str) -> Option<String> {
        let value: Value = serde_json::from_str(scope).ok()?;
        (value[0] == "host")
            .then(|| value[1].as_str().map(str::to_owned))
            .flatten()
    }
    host(&piece.scope)
        .zip(host(other))
        .is_some_and(|(one, other)| one == other)
}
