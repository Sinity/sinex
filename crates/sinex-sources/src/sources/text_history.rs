//! Explicit plain history. Every nonempty complete line is an untimed command.
use sinex_model::{Class, event_types::CommandImported};
use sinex_source_core::InputFormat;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{RecordContext, RecordError, RecordResult, Stateless, StatelessParser};

pub const SPEC: SourceSpec = SourceSpec {
    name: "terminal.text-history",
    intake: Intake::Input(Shape::AppendFile),
    expect: Expectation::Export,
    purpose: "explicit untimed command history",
    parser: "text-history",
    event_types: &["command.imported"],
    parser_version: 2,
    framer: sinex_source_core::Framer::LINES.dropped_records_expire(),
    ..SourceSpec::of_class(Class::Guarded)
};

pub struct TextHistoryParser {
    pub host: String,
}

impl StatelessParser for TextHistoryParser {
    type Record<'a> = &'a [u8];
    type Payload = CommandImported;
    /// A line of spaces is a command here; only the parser can tell it from
    /// an empty line.
    const READS_BLANK_RECORDS: bool = true;

    fn parse(
        &self,
        record: &&[u8],
        _: &RecordContext<'_>,
    ) -> Result<Vec<CommandImported>, RecordError> {
        let text = std::str::from_utf8(record).record("text history is not UTF-8")?;
        let text = text
            .strip_suffix('\n')
            .record("unfinished text history line")?;
        let text = text.strip_suffix('\r').unwrap_or(text);
        if text.is_empty() {
            return Ok(vec![]);
        }
        Ok(vec![CommandImported {
            command: text.into(),
            hostname: self.host.clone(),
            started_at: None,
            header_elapsed: None,
            paths: vec![],
            n: 0,
        }])
    }
}

pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec::system(&[Location::new("input", "text-history")]),
    plan: Some(|i, s, _| Ok(sinex_source_core::binding::single(&SPEC, i, s))),
    reader: Some(|_, b| Ok(SPEC.framer.append_reader(b))),
    ..crate::sources::declare(
        "text-history",
        || vec![&SPEC],
        |b| {
            Ok(SPEC.boxed({
                Stateless(TextHistoryParser {
                    host: b.settings.host.clone(),
                })
            }))
        },
    )
};

#[cfg(test)]
mod tests;
