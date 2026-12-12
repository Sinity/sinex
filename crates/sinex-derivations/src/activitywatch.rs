//! Rebuild a window span from the current readings of its native rows.
use crate::derived_event::derived;
use crate::{Computed, Env, InputQuery, InputRange, KeyView, Keyed, Kind};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sinex_model::derivation::{AffectedRange, OutputRange};
use sinex_model::event_types::desktop::{WindowRow, WindowSpan};
use sinex_model::{Event, RecordState, Timestamp};

pub const PRODUCER: &str = "activitywatch.windows";
const ROW: &str = "window.row";
const SPAN: &str = "window.span";
// The watcher polls every two to three seconds. Adjacent readings of the
// same corrected title can describe one focus even with a polling gap.
const GAP_US: i64 = 3_000_000;
const GAP_NS: i128 = GAP_US as i128 * 1_000;

#[derive(Serialize, Deserialize)]
pub struct WindowKey {
    generation: String,
    bucket: String,
    at: Timestamp,
    subject: String,
}

impl WindowKey {
    fn from_view(input: &KeyView<'_>) -> Option<Self> {
        if input.event_type != ROW {
            return None;
        }
        Some(Self {
            generation: input
                .payload
                .get("database_generation")?
                .as_str()?
                .to_owned(),
            bucket: input.payload.get("bucket")?.as_str()?.to_owned(),
            at: serde_json::from_value(input.payload.get("started_at")?.clone()).ok()?,
            subject: input.payload.get("subject")?.as_str()?.to_owned(),
        })
    }

    fn stream(&self) -> Kind {
        Kind {
            event_type: ROW.to_owned(),
            equal: vec![
                ("database_generation".into(), json!(self.generation)),
                ("bucket".into(), json!(self.bucket)),
            ],
        }
    }

    fn affected(&self, input: &KeyView<'_>) -> (Timestamp, Timestamp) {
        let end = serde_json::from_value::<Timestamp>(input.payload["ended_at"].clone())
            .unwrap_or(self.at)
            .max(self.at);
        (
            Timestamp::from_unix_ns(self.at.unix_ns() - GAP_NS - 1_000).unwrap_or(self.at),
            Timestamp::from_unix_ns(end.unix_ns() + GAP_NS + 1_000).unwrap_or(end),
        )
    }
}

pub struct Windows;

impl Keyed for Windows {
    type Key = WindowKey;
    const NAME: &'static str = PRODUCER;
    const VERSION: u32 = 1;
    const INPUTS: &'static [&'static str] = &[ROW];
    const OUTPUTS: &'static [&'static str] = &[SPAN];
    const OUTPUT_RANGES: &'static [OutputRange] = &[OutputRange {
        output_type: SPAN,
        start_field: "started_at",
        end_field: "ended_at",
        open_field: None,
        fence_field: None,
    }];

    fn keys_for(&self, input: &KeyView<'_>, _: &Env) -> Vec<Self::Key> {
        WindowKey::from_view(input).into_iter().collect()
    }

    fn nearby_inputs(&self, input: &KeyView<'_>, _: &Env) -> Option<InputQuery> {
        let key = WindowKey::from_view(input)?;
        let (start, end) = key.affected(input);
        let stream = key.stream();
        Some(InputQuery::new(
            vec![stream.clone()],
            InputRange::IntervalEnvelope {
                kind: stream,
                subject: None,
                start,
                end,
                gap_us: 0,
            },
        ))
    }

    fn affected_ranges(&self, input: &KeyView<'_>, _: &Env) -> Vec<AffectedRange> {
        let Some(key) = WindowKey::from_view(input) else {
            return vec![];
        };
        let (start, end) = key.affected(input);
        vec![AffectedRange {
            key_field: None,
            output_type: SPAN,
            start,
            end,
        }]
    }

    fn inputs(&self, key: &Self::Key, _: &Env) -> Option<InputQuery> {
        let stream = key.stream();
        // A different window between two rows breaks their span. Fetch those
        // intervening rows inside the bounds reached by the anchor's subject.
        Some(InputQuery::new(
            vec![stream.clone()],
            InputRange::IntervalEnvelope {
                kind: stream,
                subject: Some(key.subject.clone()),
                start: key.at,
                end: key.at,
                gap_us: GAP_US + 1,
            },
        ))
    }

    fn compute(&self, key: &Self::Key, inputs: &[Event], _: &Env) -> Computed {
        let mut rows: Vec<_> = inputs
            .iter()
            .filter(|event| event.record_state == RecordState::Present)
            .filter_map(|event| Some((event, event.payload_as::<WindowRow>()?)))
            .collect();
        rows.sort_by_key(|(_, row)| (row.started_at, row.row));
        let mut remaining = rows.as_slice();
        let mut outputs = Vec::new();
        while let Some(((_, row), tail)) = remaining.split_first() {
            let mut end = row.ended_at.max(row.started_at);
            let mut count = 1;
            for (_, candidate) in tail {
                if candidate.app != row.app
                    || candidate.title != row.title
                    || candidate.started_at.unix_ns() - end.unix_ns() > GAP_NS
                {
                    break;
                }
                end = end.max(candidate.ended_at);
                count += 1;
            }
            let (group, rest) = remaining.split_at(count);
            remaining = rest;
            if row.started_at != key.at || row.subject != key.subject {
                continue;
            }
            outputs.push(derived(
                &WindowSpan {
                    database_generation: Some(row.database_generation.clone()),
                    host: row.host.clone(),
                    scope: row.scope.clone(),
                    bucket: row.bucket.clone(),
                    span_id: row.row,
                    started_at: row.started_at,
                    ended_at: end,
                    app: row.app.clone(),
                    title: row.title.clone(),
                    merged: u32::try_from(count).unwrap_or(u32::MAX),
                },
                Self::NAME,
                group.iter().map(|(parent, _)| *parent),
            ));
        }
        Computed::from_outputs(outputs, false)
    }
}
