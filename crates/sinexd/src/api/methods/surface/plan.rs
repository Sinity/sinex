//! What a `rows` request asks for, decided from the request alone, before any
//! connection, writer turn or accepted request exists.
use super::*;
use sinex_protocol::rows::{Read, ReadView, Rows, Step};

#[derive(Debug)]
pub(super) struct Plan {
    /// The request, with the timeline step a bare time selection implies.
    pub request: Rows,
    /// The reference the selection names, when it is one.
    pub reference: Option<query::Reference>,
    /// The listing a time selection stands for.
    pub time_query: Option<String>,
    /// Some step stores something.
    pub writes: bool,
    /// Some step moves records between lifecycle states or previews it.
    pub lifecycle: bool,
    /// Some step stores a record the caller wrote.
    pub authors: bool,
    /// The selected population itself is answered or read.
    pub reads: bool,
    /// The query whose answer must stay the same for the whole line, because
    /// a step moves what it selected or a read follows a write. A reference
    /// and an operation (`op:`) name their subjects themselves.
    pub fixed_question: Option<String>,
}

impl Plan {
    pub(super) fn of(mut request: Rows) -> Result<Self> {
        request.validate()?;
        let reference = match request
            .selection
            .as_deref()
            .filter(|_| !matches!(request.steps.as_slice(), [Step::Recall(_)]))
        {
            Some(text) if text.starts_with("sinex:") || uuid::Uuid::try_parse(text).is_ok() => {
                Some(query::parse_reference(text).map_err(|error| error.failure(text))?)
            }
            _ => None,
        };
        let time_query = request
            .selection
            .as_deref()
            .filter(|text| {
                matches!(reference, Some(query::Reference::Window { .. }))
                    || sinex_model::query_definition::time_selection(text)
            })
            .map(|text| format!("recall {text} | sort by when | fields id,source,event_type,when"));
        if time_query.is_some() && request.steps.is_empty() {
            request.steps.push(Step::Read(Read {
                view: ReadView::Timeline,
                ..Default::default()
            }));
        }
        let any = |wanted: fn(&Step) -> bool| request.steps.iter().any(wanted);
        let writes = any(|step| match step {
            Step::Read(_) | Step::Recall(_) => false,
            Step::Archive(options) | Step::Restore(options) | Step::Undo(options) => {
                !options.dry_run
            }
            Step::Save(_) | Step::Note(_) => true,
        });
        let lifecycle =
            any(|step| matches!(step, Step::Archive(_) | Step::Restore(_) | Step::Undo(_)));
        let authors = any(|step| matches!(step, Step::Save(_) | Step::Note(_)));
        let reads = request.steps.is_empty() || any(|step| matches!(step, Step::Read(_)));
        let fixed_question = request
            .selection
            .clone()
            .filter(|_| lifecycle || (reads && writes))
            .filter(|text| reference.is_none() && !text.starts_with("op:"));
        Ok(Self {
            request,
            reference,
            time_query,
            writes,
            lifecycle,
            authors,
            reads,
            fixed_question,
        })
    }
}

#[cfg(test)]
mod tests;
