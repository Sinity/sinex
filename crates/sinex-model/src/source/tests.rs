use super::SourceState;
use crate::DbCheck;

#[devkit::test]
fn wire_round_trips_every_state() {
    for name in SourceState::VALUES {
        let state: SourceState = serde_json::from_value(serde_json::json!(name)).unwrap();
        assert_eq!(SourceState::from_db(name), Some(state));
        assert_eq!(serde_json::to_value(state).unwrap(), *name);
    }
}

#[devkit::test]
fn render_puts_attention_first() {
    use SourceState::*;
    let mut states = [Quiet, Capturing, Excluded, Waiting, Stalled, Unavailable];
    states.sort();
    assert_eq!(
        states,
        [Stalled, Waiting, Unavailable, Capturing, Quiet, Excluded]
    );
}
