//! Presence uses the same elementary segmentation as activity, so the two
//! cannot disagree about physical input or recorded absence boundaries. An
//! interval is one stretch of a single presence state: contiguous activity
//! spans of one scope with the same state, method and profile form one
//! interval that cites them all. A stretch with no presence evidence at all
//! (unknown state, unknown method, no reported claim) is not written, since
//! no interval there says the same.
use crate::derived_event::derived;
use crate::keys::HourKey;
use crate::{Computed, Env, InputQuery, KeyState, KeyView, Keyed};

use sinex_model::Event;
use sinex_model::event_types::{ActivitySpan, desktop::PresenceInterval};

pub struct Presence;

impl Keyed for Presence {
    type Key = HourKey;
    const NAME: &'static str = "presence.intervals";
    const VERSION: u32 = 3;
    const USES_TIME_SETTINGS: bool = true;
    const INPUTS: &'static [&'static str] = &["activity.span"];
    const OUTPUTS: &'static [&'static str] = &["presence.interval"];
    fn keys_for(&self, input: &KeyView<'_>, _: &Env) -> Vec<Self::Key> {
        input
            .payload
            .get("partition_start")
            .and_then(|hour| serde_json::from_value(hour.clone()).ok())
            .map(|hour| vec![HourKey { hour }])
            .unwrap_or_default()
    }
    fn inputs(&self, key: &Self::Key, env: &Env) -> Option<InputQuery> {
        let start = key.hour;
        if env.time_settings.hour_start(start).ok()? != start {
            return None;
        }
        Some(InputQuery::window(
            Self::INPUTS,
            start,
            env.time_settings.hour_end(start).ok()?,
        ))
    }
    fn key_state(&self, key: &Self::Key, env: &Env) -> KeyState {
        match self.inputs(key, env).map(|query| query.range) {
            Some(crate::InputRange::Window { end, .. }) if env.now < end => KeyState::Open,
            _ => KeyState::Closed,
        }
    }
    fn compute(&self, _: &Self::Key, inputs: &[Event], _: &Env) -> Computed {
        let mut spans: Vec<_> = inputs
            .iter()
            .filter_map(|event| Some((event, event.payload_as::<ActivitySpan>()?)))
            .collect();
        spans.sort_by(|(_, a), (_, b)| (&a.scope, a.started_at).cmp(&(&b.scope, b.started_at)));
        let mut stretches: Vec<Stretch<'_>> = Vec::new();
        for (event, span) in spans {
            match stretches.last_mut() {
                Some(stretch) if stretch.continues(&span) => stretch.extend(event, span),
                _ => stretches.push(Stretch::start(event, span)),
            }
        }
        Computed::from_outputs(
            stretches
                .into_iter()
                .filter(Stretch::has_evidence)
                .map(|stretch| derived(&stretch.interval, Self::NAME, stretch.spans))
                .collect::<Vec<_>>(),
            false,
        )
    }
}

/// Contiguous spans of one presence state, and the interval they make.
struct Stretch<'a> {
    interval: PresenceInterval,
    spans: Vec<&'a Event>,
}

impl<'a> Stretch<'a> {
    fn start(event: &'a Event, span: ActivitySpan) -> Self {
        let mut stretch = Self {
            interval: PresenceInterval {
                scope: span.scope.clone(),
                day: span.day.clone(),
                started_at: span.started_at,
                ended_at: span.ended_at,
                state: span.presence.clone(),
                method: span.presence_method.clone(),
                support: Vec::new(),
                claims: Vec::new(),
                contradictions: Vec::new(),
                profile: span.profile.clone(),
            },
            spans: Vec::new(),
        };
        stretch.extend(event, span);
        stretch
    }

    fn continues(&self, span: &ActivitySpan) -> bool {
        let interval = &self.interval;
        interval.scope == span.scope
            && interval.day == span.day
            && interval.ended_at == span.started_at
            && interval.state == span.presence
            && interval.method == span.presence_method
            && interval.profile == span.profile
    }

    fn extend(&mut self, event: &'a Event, span: ActivitySpan) {
        let interval = &mut self.interval;
        interval.ended_at = interval.ended_at.max(span.ended_at);
        for report in &span.presence_claims {
            let contradicts = (span.presence == "present" && report == "afk")
                || (span.presence == "absent" && report == "not-afk");
            if contradicts && !interval.contradictions.contains(report) {
                interval.contradictions.push(report.clone());
            }
        }
        for claim in span.presence_claims {
            if !interval.claims.contains(&claim) {
                interval.claims.push(claim);
            }
        }
        for reading in span.agency_evidence {
            if !interval
                .support
                .iter()
                .any(|known| known.event == reading.event)
            {
                interval.support.push(reading);
            }
        }
        self.spans.push(event);
    }

    fn has_evidence(&self) -> bool {
        let interval = &self.interval;
        interval.state != "unknown" || interval.method != "unknown" || !interval.claims.is_empty()
    }
}

#[cfg(test)]
mod tests;
