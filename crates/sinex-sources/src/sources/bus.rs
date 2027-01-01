//! Bus recordings retain the wire messages. Desktop readings select packets by reference.
use sinex_model::{Class, InputRef};
use sinex_source_core::InputFormat;
use sinex_source_core::discovery::{CaptureStream, CapturedBy, DiscoverySpec};
use sinex_source_core::drivers::{pcapng, segments::Segments};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};

mod bootstrap;
mod monitor;
pub mod parser;
mod writer;

pub const SPEC: SourceSpec = SourceSpec {
    name: "machine.dbus",
    intake: Intake::Input(Shape::LiveStream),
    expect: Expectation::continuous_days(2),
    purpose: "local service activity and desktop interactions",
    parser: "dbus",
    parser_version: 1,
    event_types: &["bus.message", "bus.bootstrap", "capture.gap"],
    framer: sinex_source_core::Framer::incremental(pcapng::frame),
    ..SourceSpec::of_class(Class::Guarded)
};

pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec {
        default_exclusion: Some("Recording all session bus traffic requires an explicit selection"),
        captured_by: CapturedBy::Session,
        capabilities: &["session_bus"],
        streams: &[CaptureStream {
            spool: "dbus",
            options: &[],
            capabilities: &[],
        }],
        ..DiscoverySpec::DEFAULT
    },
    plan: Some(|i, s, _| Ok(sinex_source_core::binding::single(&SPEC, i, s))),
    reader: Some(|_, b| {
        Ok(sinex_source_core::binding::polled(Segments::new(
            b.input.clone(),
            InputRef {
                kind: "dbus".into(),
                locator: b.name.clone(),
                host: b.settings.host.clone(),
            },
        )))
    }),
    capture: Some(monitor::capture),
    ..crate::sources::declare(
        "dbus",
        || vec![&SPEC],
        |_b| Ok(SPEC.boxed(parser::BusParser)),
    )
};
