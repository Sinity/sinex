//! Product commands carry query relations through the shared grammar.
//! The authored text is kept as written; a template is the executable definition.
use super::*;
use query_language::ast as syntax;

pub(crate) use sinex_model::query_definition::{Direction, Operation, Subject, Template};

pub fn bind(template: &Template, ctx: &Context) -> Result<Plan, QueryError> {
    bind_mode(template, ctx, false)
}

pub fn validate(template: &Template, ctx: &Context) -> Result<Plan, QueryError> {
    bind_mode(template, ctx, true)
}

fn bind_mode(template: &Template, ctx: &Context, validating: bool) -> Result<Plan, QueryError> {
    let bind = |relation: &syntax::Query| super::plan::bind_syntax(relation, ctx, None, validating);
    let source = match &template.operation {
        None => return bind(&template.relation),
        Some(Operation::Walk {
            direction,
            reference,
        }) => {
            if !template.relation.transforms.is_empty()
                || !template.relation.attach.is_empty()
                || !matches!(&template.relation.source, syntax::Source::Unit { unit, condition: None, .. } if unit == "events")
            {
                return Err(QueryError::new(
                    "provenance walks do not support query transforms",
                ));
            }
            Source::Walk {
                walk: match direction {
                    Direction::Trace => Walk::Trace,
                    Direction::Parents => Walk::Parents,
                    Direction::Descendants => Walk::Descendants,
                },
                reference: parse_reference(reference)?,
            }
        }
        Some(Operation::Recall {
            subject: Subject::Last { selector },
        }) => {
            let selector = bind(selector)?;
            if selector.source.alias().map(|alias| alias.name) != Some("shell-sessions")
                || !selector.stages.is_empty()
            {
                return Err(QueryError::new(
                    "latest selects a shell-sessions relation without transforms",
                ));
            }
            Source::RecallLast {
                filter: selector.filter,
            }
        }
        Some(Operation::Recall {
            subject: Subject::Mark { number, radius },
        }) => {
            let number = scalar(number)?.parse::<u64>().map_err(|e| {
                QueryError::new(format!("mark number must be a positive integer: {e}"))
            })?;
            if number == 0 {
                return Err(QueryError::new("mark number starts at one"));
            }
            Source::RecallMark {
                number,
                window: seconds(radius.as_ref())?,
            }
        }
        Some(Operation::Recall {
            subject: Subject::Time { value, radius },
        }) => {
            let (from, to) = if let Some(value) = value
                && scalar(value)?.starts_with("sinex:window/")
            {
                match parse_reference(scalar(value)?)? {
                    Reference::Window { from, to } => (from, to),
                    _ => unreachable!(),
                }
            } else if let Some(value) = value
                && let Some((from, until)) = scalar(value)?.split_once("..")
            {
                if radius.is_some() {
                    return Err(QueryError::new("a window already has two bounds"));
                }
                let clock = ctx.clock()?;
                let start = |text: &str| {
                    query_language::time::resolve(text.trim(), &clock).map(|t| t.value.start())
                };
                let bounds = (start(from)?, start(until)?);
                if bounds.0 >= bounds.1 {
                    return Err(QueryError::new("window start must precede its end"));
                }
                bounds
            } else {
                let resolved = value
                    .as_ref()
                    .map(|value| {
                        query_language::time::resolve(scalar(value)?, &ctx.clock()?)
                            .map_err(QueryError::from)
                    })
                    .transpose()?;
                if radius.is_none()
                    && let Some(range) = resolved.as_ref().and_then(|value| value.value.range())
                {
                    (range.start, range.end)
                } else {
                    let centre = resolved.map_or(ctx.now, |value| value.value.start());
                    let radius = jiff::SignedDuration::from_secs_f64(seconds(radius.as_ref())?);
                    (
                        centre
                            .checked_sub(radius)
                            .map_err(|e| QueryError::new(e.to_string()))?,
                        centre
                            .checked_add(radius)
                            .map_err(|e| QueryError::new(e.to_string()))?,
                    )
                }
            };
            Source::Recall { from, to }
        }
    };
    super::plan::bind_syntax(&template.relation, ctx, Some(source), validating)
}

/// Spans locate authored text, and do not identify a question.
pub fn identity(template: &Template) -> Result<serde_json::Value, QueryError> {
    let mut value = serde_json::to_value(template).map_err(|e| QueryError::new(e.to_string()))?;
    fn strip(value: &mut serde_json::Value) {
        query_language::depth::deeper(|| match value {
            serde_json::Value::Object(fields) => {
                fields.remove("span");
                for value in fields.values_mut() {
                    strip(value);
                }
            }
            serde_json::Value::Array(values) => {
                for value in values {
                    strip(value);
                }
            }
            _ => {}
        });
    }
    strip(&mut value);
    Ok(value)
}

fn scalar(value: &syntax::Value) -> Result<&str, QueryError> {
    match value {
        syntax::Value::Scalar { text, .. } => Ok(text),
        _ => Err(QueryError::new("command argument needs a bound scalar")),
    }
}
fn seconds(value: Option<&syntax::Value>) -> Result<f64, QueryError> {
    let Some(value) = value else {
        return Ok(900.0);
    };
    let duration = query_language::time::duration(scalar(value)?)
        .ok_or_else(|| QueryError::new("recall radius needs a positive duration"))?;
    let seconds = duration.as_secs_f64();
    if seconds <= 0.0 || !seconds.is_finite() {
        return Err(QueryError::new("recall radius needs a positive duration"));
    }
    Ok(seconds)
}

pub fn is_command(text: &str) -> bool {
    text.split_whitespace().next().is_some_and(|word| {
        ["recall", "trace", "parents", "descendants"]
            .iter()
            .any(|command| word.eq_ignore_ascii_case(command))
    })
}

/// Time and session subjects take precedence over words. Only a ranked
/// event search without transforms has the original evidence for a topic.
pub fn topic_selection(text: &str, ctx: &Context) -> bool {
    let (subject, _) = split_subject(text);
    let first = subject.split_whitespace().next().unwrap_or_default();
    if subject.is_empty()
        || first.eq_ignore_ascii_case("mark")
        || first.eq_ignore_ascii_case("latest")
        || subject.starts_with("sinex:")
        || subject.contains('±')
        || subject.contains("..")
        || sinex_model::query_definition::time_selection(subject.trim())
    {
        return false;
    }
    super::bind(text, ctx).is_ok_and(|plan| {
        plan.ranked
            && plan.stages.is_empty()
            && matches!(
                plan.source,
                Source::Table {
                    table: Table::Events,
                    alias: None
                }
            )
    })
}

/// The command owns its subject. The shared parser owns the entire relation.
pub fn parse(text: &str, ctx: &Context) -> Result<Template, QueryError> {
    let text = text.trim();
    let (command, arguments) = text.split_once(char::is_whitespace).unwrap_or((text, ""));
    if !is_command(text) {
        return Ok(Template::query(super::syntax::parse(text, ctx)?));
    }
    let recall = command.eq_ignore_ascii_case("recall");
    let (subject, tail) = split_subject(arguments.trim());
    let source = if recall && subject.trim().eq_ignore_ascii_case("latest") {
        "shell-sessions"
    } else {
        "events"
    };
    let parse_tail = || {
        super::syntax::parse(&format!("{source} {tail}"), ctx).map_err(|mut error| {
            // Diagnostics must refer to the command the caller actually
            // wrote. A walk cannot accept a relation filter at all.
            let prefix = &text[..text.len() - tail.len()];
            error.at = error
                .at
                .and_then(|at| at.checked_sub(source.len() + 1))
                .map(|at| prefix.len() + at);
            if let Some(help) = &mut error.help {
                help.suggestion = help
                    .suggestion
                    .as_deref()
                    .filter(|_| recall)
                    .and_then(|query| query.strip_prefix(source)?.strip_prefix(' '))
                    .map(|fixed| format!("{prefix}{fixed}"));
            }
            error
        })
    };
    if !recall {
        let direction = if command.eq_ignore_ascii_case("trace") {
            Direction::Trace
        } else if command.eq_ignore_ascii_case("parents") {
            Direction::Parents
        } else {
            Direction::Descendants
        };
        let reference = subject.trim();
        parse_reference(reference)?;
        return Ok(Template {
            relation: parse_tail()?,
            operation: Some(Operation::Walk {
                direction,
                reference: reference.into(),
            }),
        });
    }
    let mut relation = parse_tail()?;
    let (subject, radius) = subject
        .split_once('±')
        .map_or((subject.trim(), None), |(subject, radius)| {
            (subject.trim(), Some(argument(radius.trim())))
        });
    let subject = if subject.eq_ignore_ascii_case("latest") {
        let mut selector = super::syntax::parse("shell-sessions", ctx)?;
        if let (
            syntax::Source::Unit { condition, .. },
            syntax::Source::Unit {
                condition: selected,
                ..
            },
        ) = (&mut relation.source, &mut selector.source)
        {
            *selected = condition.take();
        }
        relation.source = super::syntax::parse("events", ctx)?.source;
        Subject::Last {
            selector: Box::new(selector),
        }
    } else if subject.eq_ignore_ascii_case("mark")
        || subject.to_ascii_lowercase().starts_with("mark ")
    {
        let number = subject.split_whitespace().nth(1).unwrap_or("1");
        Subject::Mark {
            number: argument(number),
            radius,
        }
    } else {
        Subject::Time {
            value: (!subject.is_empty()).then(|| argument(subject)),
            radius,
        }
    };
    Ok(Template {
        relation,
        operation: Some(Operation::Recall { subject }),
    })
}

fn argument(text: &str) -> syntax::Value {
    text.strip_prefix('$').map_or_else(
        || syntax::Value::scalar(text),
        |name| syntax::Value::Parameter { name: name.into() },
    )
}

// Command subjects have no quoted query expressions. Once a relation delimiter
// starts, its bytes pass untouched to the shared parser, including quoted values.
fn split_subject(text: &str) -> (&str, &str) {
    for (index, character) in text.char_indices() {
        if character == '|' {
            return (&text[..index], &text[index..]);
        }
        if (index == 0 || text[..index].ends_with(char::is_whitespace))
            && !character.is_whitespace()
        {
            let tail = &text[index..];
            let word = tail.split_whitespace().next().unwrap_or("");
            if [
                "where", "sort", "limit", "offset", "fields", "group", "count", "fill", "distinct",
                "as",
            ]
            .iter()
            .any(|keyword| word.eq_ignore_ascii_case(keyword))
            {
                return (&text[..index], tail);
            }
        }
    }
    (text, "")
}

#[cfg(test)]
mod tests;
