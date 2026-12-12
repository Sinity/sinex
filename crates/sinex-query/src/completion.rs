//! Payload fields come from the same Rust schemas that admission registers.
use super::*;
use crate::refinement::pattern_kinds;
use std::collections::BTreeSet;

/// A field name offered by every query surface, with its schema type.
#[derive(Clone, Debug, serde::Serialize, PartialEq, Eq)]
pub struct Completion {
    pub name: String,
    pub field_type: String,
}

pub fn complete(text: &str) -> Vec<Completion> {
    let first = text.split_whitespace().next().unwrap_or("");
    let alias = Alias::from_name(first);
    let table = Table::from_name(first).unwrap_or(Table::Events);
    let mut kinds: Option<BTreeSet<String>> =
        alias.map(|a| a.kinds.iter().map(|s| (*s).into()).collect());
    let ctx = Context::utc(jiff::Timestamp::UNIX_EPOCH);
    let shared_catalog = super::syntax::catalog(&ctx);
    let offered = query_language::complete::complete(text, text.len(), shared_catalog);
    let field_names: BTreeSet<String> = offered
        .iter()
        .filter(|c| c.kind == query_language::complete::CompletionKind::Field)
        .map(|c| c.value.clone())
        .collect();
    // Complete one known-value atom to inspect the already parsed kind filter.
    // The shared completer owns the unfinished-token replacement span.
    if let Some(candidate) = offered
        .iter()
        .find(|c| c.kind == query_language::complete::CompletionKind::Field)
    {
        let probe = format!(
            "{}{}:known{}",
            &text[..candidate.replace.start],
            candidate.value,
            &text[candidate.replace.end..]
        );
        if let Ok(parsed) = super::syntax::parse(&probe, &ctx) {
            fn mentioned(c: &query_language::ast::Condition, out: &mut BTreeSet<String>) {
                use query_language::ast::{ConditionKind as C, Expression as O, Value as V};
                match &c.kind {
                    C::And { conditions } | C::Or { conditions } => {
                        for c in conditions {
                            mentioned(c, out);
                        }
                    }
                    C::Compare {
                        left: O::Function { name, arguments },
                        op: Op::Eq,
                        right:
                            O::Value {
                                value: V::Scalar { text, .. },
                            },
                    } if name == "glob" && text == "true" => {
                        if let [
                            O::Field { name },
                            O::Value {
                                value: V::Scalar { text: pattern, .. },
                            },
                        ] = arguments.as_slice()
                        {
                            if name == "event_type" {
                                out.extend(pattern_kinds(pattern, None));
                            }
                        }
                    }
                    C::Compare {
                        left: O::Field { name },
                        op: Op::Eq,
                        right: O::Value { value },
                    }
                    | C::Match { field: name, value }
                        if name == "event_type" =>
                    {
                        if let Some(values) = crate::refinement::selected_value(value, None) {
                            out.extend(values);
                        }
                    }
                    _ => {}
                }
            }
            let mut selected = BTreeSet::new();
            if let query_language::ast::Source::Unit {
                condition: Some(c), ..
            } = parsed.source
            {
                mentioned(&c, &mut selected);
            }
            if !selected.is_empty() {
                kinds = Some(kinds.map_or(selected.clone(), |alias| {
                    alias.intersection(&selected).cloned().collect()
                }));
            }
        }
    }
    let mut choices = std::collections::BTreeMap::new();
    for field in table
        .fields()
        .iter()
        .chain(alias.into_iter().flat_map(|a| a.fields))
    {
        choices.insert(
            field.name.to_owned(),
            format!("{:?}", field.ty).to_lowercase(),
        );
    }
    if table.is_events() {
        for field in QueryCatalog::bundled()
            .fields
            .values()
            .flat_map(|path| &path.alternatives)
            .filter(|f| kinds.as_ref().is_none_or(|ks| ks.contains(&f.event_type)))
        {
            let name = format!("payload.{}", field.path.join("."));
            let field_type = format!("{:?}", field.ty).to_lowercase();
            choices
                .entry(name)
                .and_modify(|prior| {
                    if prior != &field_type {
                        if [prior.as_str(), field_type.as_str()]
                            .iter()
                            .all(|t| matches!(*t, "integer" | "number"))
                        {
                            *prior = "number".into();
                        } else {
                            *prior = "ambiguous".into();
                        }
                    }
                })
                .or_insert(field_type);
        }
    }
    choices
        .into_iter()
        .filter(|(name, _)| field_names.contains(name))
        .map(|(name, field_type)| Completion { name, field_type })
        .collect()
}
