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
    const VERSION: u32 = 1;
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

    fn stores_inputs(&self, _: &Self::Key) -> bool {
        true
    }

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
    for (index, &(sequence, event)) in frames.iter().enumerate() {
        // A missing frame may have changed the entire screen or parser.
        // Later admission dirties the same key and resumes this prefix.
        if sequence != index as u64 + 1 {
            break;
        }
        let frame = event
            .payload_as::<TerminalOutput>()
            .ok_or_else(|| invalid("invalid frame"))?;
        if !matches!(frame.code.as_str(), "o" | "r") {
            continue;
        }
        let data = serde_json::from_str::<String>(&frame.data_json).map_err(|error| {
            invalid(&format!("expected terminal string at {sequence}: {error}"))
        })?;
        for (change, row) in screen
            .push(index, &frame.code, &data)
            .map_err(|error| invalid(&format!("record {sequence}: {error}")))?
            .into_iter()
            .enumerate()
        {
            let parents = header
                .iter()
                .map(|(event, _)| *event)
                .chain(row.parents.into_iter().map(|i| frames[i].1));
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
    Ok(outputs)
}

#[cfg(test)]
mod tests;
