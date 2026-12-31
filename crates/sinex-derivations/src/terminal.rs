//! Replay a recording in cast order, even when timestamps are equal or absent.
//! A display name can be shared by many independent recordings.
use crate::derived_event::derived;
use crate::{Computed, Env, InputQuery, KeyView, Keyed};
use sinex_model::event_types::machine::{TerminalOutput, TerminalScreen, TerminalSession};
use sinex_model::{BuildError, Event, EventPayload};

mod screen;

pub struct Screens;

impl Keyed for Screens {
    type Key = String;
    const NAME: &'static str = "terminal.screen";
    const VERSION: u32 = 2;
    const INPUTS: &'static [&'static str] =
        &[TerminalSession::EVENT_TYPE, TerminalOutput::EVENT_TYPE];
    const OUTPUTS: &'static [&'static str] = &[TerminalScreen::EVENT_TYPE];

    fn keys_for(&self, input: &KeyView<'_>, _: &Env) -> Vec<Self::Key> {
        input.payload["recording"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .into_iter()
            .collect()
    }

    const STORE_ALL_INPUTS: bool = true;

    fn inputs(&self, _: &Self::Key, _: &Env) -> Option<InputQuery> {
        None
    }

    fn compute(&self, key: &Self::Key, inputs: &[Event], _: &Env) -> Computed {
        match replay(key, inputs) {
            Ok(outputs) => Computed {
                outputs,
                ..Computed::default()
            },
            Err(error) => Computed {
                error: Some(error),
                ..Computed::default()
            },
        }
    }
}

fn replay(recording: &str, inputs: &[Event]) -> Result<Vec<Event>, BuildError> {
    let mut header = None;
    let mut frames = Vec::new();
    let mut session = None;
    for event in inputs {
        let invalid = |reason: &str| BuildError::Payload(event.event_type.clone(), reason.into());
        let name = event.payload["session"]
            .as_str()
            .ok_or_else(|| invalid("missing session"))?;
        if event.payload["recording"].as_str() != Some(recording)
            || session.replace(name).is_some_and(|old| old != name)
        {
            return Err(invalid("inconsistent recording identity"));
        }
        if event.event_type == TerminalSession::EVENT_TYPE {
            if header.is_some() {
                return Err(invalid("multiple recording headers"));
            }
            let geometry = event
                .payload_as::<TerminalSession>()
                .ok_or_else(|| invalid("invalid header"))?;
            header = Some((event, geometry));
        } else {
            let sequence = event.payload["sequence"]
                .as_u64()
                .filter(|&n| n > 0)
                .ok_or_else(|| invalid("invalid sequence"))?;
            frames.push((sequence, event));
        }
    }
    frames.sort_unstable_by_key(|&(sequence, _)| sequence);
    let invalid =
        |reason: &str| BuildError::Payload(TerminalOutput::EVENT_TYPE.into(), reason.into());
    if frames.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(invalid("duplicate sequence"));
    }

    // A live tail can begin without a header. Use conventional terminal
    // dimensions for unknown geometry, without manufacturing a header reading.
    let dimension = |value: Option<i64>, fallback| match value {
        None => Ok(fallback),
        Some(size) if size > 0 => usize::try_from(size).map_err(|error| {
            BuildError::Payload(
                TerminalSession::EVENT_TYPE.into(),
                format!("terminal size: {error}"),
            )
        }),
        Some(size) => Err(BuildError::Payload(
            TerminalSession::EVENT_TYPE.into(),
            format!("invalid terminal size {size}"),
        )),
    };
    let mut screen = screen::Screen::new(
        dimension(header.as_ref().and_then(|(_, h)| h.cols), 80)?,
        dimension(header.as_ref().and_then(|(_, h)| h.rows), 24)?,
    );
    let mut outputs = Vec::new();
    let mut strictest: Option<usize> = None;
    for (index, &(sequence, event)) in frames.iter().enumerate() {
        // A missing frame may have changed the entire screen or parser.
        // Later admission dirties the same key and resumes this prefix.
        if sequence != index as u64 + 1 {
            break;
        }
        let frame = event
            .payload_as::<TerminalOutput>()
            .ok_or_else(|| invalid("invalid frame"))?;
        let data = if matches!(frame.code.as_str(), "o" | "r") {
            if strictest.is_none_or(|i| frames[i].1.class < event.class) {
                strictest = Some(index);
            }
            serde_json::from_str::<String>(&frame.data_json).map_err(|error| {
                invalid(&format!("expected terminal string at {sequence}: {error}"))
            })?
        } else {
            String::new()
        };
        let start = outputs.len();
        for batch in screen
            .presentations(index, &frame.code, &data, frame.elapsed_ns)
            .map_err(|error| invalid(&format!("record {sequence}: {error}")))?
        {
            // Share the boundaries until the individual event needs its
            // exact parents. Never union glyph evidence across sibling rows.
            let shared = batch.open.into_iter().chain([index]);
            let witness = strictest.filter(|&i| {
                shared
                    .clone()
                    .all(|p| frames[p].1.class < frames[i].1.class)
            });
            for mut row in batch.rows {
                if let Some(i) = witness
                    && row
                        .parents
                        .iter()
                        .all(|&p| frames[p].1.class < frames[i].1.class)
                {
                    let at = row.parents.partition_point(|&p| p < i);
                    row.parents.insert(at, i);
                }
                // Keep recording order without appending and sorting a new
                // parent list. derived() already deduplicates event IDs.
                let at = batch
                    .open
                    .map_or(0, |open| row.parents.partition_point(|&p| p < open));
                let (before, after) = row.parents.split_at(at);
                let contributors = before
                    .iter()
                    .copied()
                    .chain(batch.open)
                    .chain(after.iter().copied())
                    .chain([index]);
                let parents = header
                    .iter()
                    .map(|(event, _)| *event)
                    .chain(contributors.map(|i| frames[i].1));
                let change = outputs.len() - start;
                outputs.push(derived(
                    &TerminalScreen {
                        recording: recording.to_owned(),
                        session: frame.session.clone(),
                        sequence,
                        change: change as u64,
                        observed_at: frame.started_at,
                        text: row.text,
                    },
                    Screens::NAME,
                    parents,
                )?);
            }
        }
    }
    Ok(outputs)
}

#[cfg(test)]
mod tests;
