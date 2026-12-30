//! What a `rows` request asks for, decided from the request alone, before any
//! connection, writer turn or accepted request exists.
use super::*;
use sinex_protocol::rows::{Read, ReadView, Rows, Step};

#[derive(Debug)]
pub(super) struct Plan {
    /// The request, with the timeline step a bare time selection implies.
    pub request: Rows,
    pub subject: Subject,
    /// A time selection implies a timeline, even when it fixes a question.
    pub time_query: Option<String>,
    /// Some step stores something.
    pub writes: bool,
    /// Some step moves records between lifecycle states or previews it.
    pub lifecycle: bool,
    /// Some step stores a record the caller wrote.
    pub authors: bool,
    /// The selected population itself is answered or read.
    pub reads: bool,
}

/// How the line identifies its population. A prior operation supplies the
/// question for a continuation, even though its write steps are absent.
#[derive(Debug)]
pub(super) enum Subject {
    /// An explicit empty list still names a population.
    Named(Vec<query::Reference>),
    /// A step moves what it selected or reads alongside a write.
    Fixed,
    Continued(OperationId),
    /// A plain query, an operation ID, or a step with no selection.
    Direct,
}

impl Subject {
    pub(super) fn named(&self) -> Option<&[query::Reference]> {
        match self {
            Self::Named(names) => Some(names),
            _ => None,
        }
    }
}

impl Plan {
    /// Named reads resolve and render in one snapshot. Writes must instead
    /// be able to commit between steps, with reads pinned to their position.
    pub(super) fn snapshot(&self) -> bool {
        matches!(self.subject, Subject::Named(_)) && !self.lifecycle && !self.writes
    }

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
        let can_fix = reference.is_none()
            && request
                .selection
                .as_deref()
                .is_some_and(|text| !text.starts_with("op:"));
        let named = match &request.references {
            Some(references) => Some(
                references
                    .iter()
                    .map(|text| query::parse_reference(text).map_err(|error| error.failure(text)))
                    .collect::<std::result::Result<Vec<_>, _>>()?,
            ),
            None => reference
                .filter(|r| !matches!(r, query::Reference::Window { .. }))
                .map(|r| vec![r]),
        };
        if request.windows.is_some() && named.is_some() {
            return Err(Error::bad_request("windows needs a table query"));
        }
        let subject = if let Some(operation) = request.accepted {
            Subject::Continued(operation)
        } else if let Some(named) = named {
            Subject::Named(named)
        } else if can_fix && (lifecycle || (reads && writes)) {
            Subject::Fixed
        } else {
            Subject::Direct
        };
        Ok(Self {
            request,
            subject,
            time_query,
            writes,
            lifecycle,
            authors,
            reads,
        })
    }
}

#[cfg(test)]
mod tests;
