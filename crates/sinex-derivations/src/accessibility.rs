//! A window observation has its own clock and identity. It cannot stand in for
//! a captured frame merely because both were recorded at about the same time.
use crate::derived_event::derived;
use crate::{ComputationError, Env, Input, PerEvent};
use serde_json::Value;
use sinex_model::event_types::machine::LakeObservation;
use sinex_model::event_types::session::AccessibilityText;
use sinex_model::{Class, Event, EventPayload, RecordState};

pub struct Accessibility;

impl PerEvent for Accessibility {
    const NAME: &'static str = "accessibility.text";
    const VERSION: u32 = 1;
    const INPUTS: &'static [&'static str] = &[LakeObservation::EVENT_TYPE];
    const OUTPUTS: &'static [&'static str] = &[AccessibilityText::EVENT_TYPE];

    fn derive(&self, input: Input<'_>, _: &Env) -> Result<Vec<Event>, ComputationError> {
        let source = input.event;
        if source.record_state == RecordState::Removed
            || source.payload["lane"] != "a11y"
            || source.payload["payload"]["kind"] != "subtree"
        {
            return Ok(Vec::new());
        }
        let observation = source
            .payload_as::<LakeObservation>()
            .ok_or("invalid accessibility observation")?;
        let window = observation.payload;
        let mut nodes = vec![&window["tree"]];
        let mut text = Vec::new();
        let mut truncated = false;
        while let Some(node) = nodes.pop() {
            let fields = node.as_object().ok_or("invalid accessibility node")?;
            truncated |= !node["truncated"].is_null();
            if let Some(value) = fields.get("text") {
                text.push(value.as_str().ok_or("invalid accessibility text")?);
            }
            if let Some(children) = fields.get("children") {
                nodes.extend(
                    children
                        .as_array()
                        .ok_or("invalid accessibility children")?
                        .iter()
                        .rev(),
                );
            }
        }
        let payload = AccessibilityText {
            observation: source.id.to_string(),
            observed_at: observation.observed_at,
            host: observation.host,
            app: window["app"].as_str().map(str::to_owned),
            window: window["window"].as_str().map(str::to_owned),
            text_nodes: text.len() as u64,
            text: text.join("\n"),
            truncated,
        };
        let mut output = derived(&payload, Self::NAME, [source])?;
        output.class = output.class.max(Class::Guarded);
        Ok(vec![output])
    }
}

#[cfg(test)]
mod tests;
