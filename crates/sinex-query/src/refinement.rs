//! Physical payload types from the declaration snapshot and the selected event kinds.
use super::*;
use query_language::ast::{self as syntax, Condition, ConditionKind, Expression};
use query_language::catalog::FieldKind;
use query_language::scope::{FieldInfo, Origin, TypeRule};
use serde_json::Value as Json;
use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::sync::OnceLock;

#[derive(Clone, Debug)]
pub(super) struct PayloadField {
    pub(super) event_type: String,
    pub(super) path: Vec<String>,
    pub(super) ty: FieldType,
    pub(super) values: Option<Vec<String>>,
}

fn payload_fields(catalog: &QueryCatalog) -> Vec<PayloadField> {
    catalog
        .kinds
        .iter()
        .flat_map(|kind| {
            kind.fields
                .iter()
                .flat_map(|fields| fields.values())
                .map(move |field| PayloadField {
                    event_type: kind.kind.name.clone(),
                    path: field.path.clone(),
                    ty: match &field.ty {
                        catalog::DataType::Text => FieldType::Text,
                        catalog::DataType::Integer => FieldType::Integer,
                        catalog::DataType::Number => FieldType::Number,
                        catalog::DataType::Bool => FieldType::Bool,
                        catalog::DataType::Time => FieldType::Time,
                        catalog::DataType::Array(item) if **item == catalog::DataType::Text => {
                            FieldType::TextList
                        }
                        _ => FieldType::Json,
                    },
                    values: (!field.values.is_empty() && field.values.iter().all(Json::is_string))
                        .then(|| {
                            field
                                .values
                                .iter()
                                .filter_map(Json::as_str)
                                .map(str::to_owned)
                                .collect()
                        }),
                })
        })
        .collect()
}

pub(super) fn bundled_fields() -> &'static [PayloadField] {
    static FIELDS: OnceLock<Vec<PayloadField>> = OnceLock::new();
    FIELDS.get_or_init(|| payload_fields(QueryCatalog::bundled()))
}

pub(super) fn pattern_kinds(pattern: &str, ctx: Option<&Context>) -> BTreeSet<String> {
    let names = match ctx.and_then(|ctx| ctx.catalog.as_ref()) {
        Some(catalog) => catalog
            .declarations
            .iter()
            .map(|(kind, _)| kind.name.clone())
            .collect::<BTreeSet<_>>(),
        None => sinex_model::event_types::ALL
            .iter()
            .map(|kind| kind.event_type.to_owned())
            .collect(),
    };
    names
        .into_iter()
        .filter(|name| query_language::glob::matches(name, pattern))
        .collect()
}

pub(super) type Kinds = Option<BTreeSet<String>>;

pub(super) fn selected_value(value: &syntax::Value, parameter: Option<&str>) -> Kinds {
    match value {
        syntax::Value::Scalar { text, .. } => Some(BTreeSet::from([text.clone()])),
        syntax::Value::Parameter { .. } => Some(BTreeSet::from([parameter?.into()])),
        syntax::Value::Set { values } => {
            let mut kinds = BTreeSet::new();
            for value in values {
                kinds.extend(selected_value(value, parameter)?);
            }
            Some(kinds)
        }
        _ => None,
    }
}

pub(super) fn intersect(left: &mut Kinds, right: &BTreeSet<String>) {
    if let Some(left) = left {
        left.retain(|kind| right.contains(kind));
    } else {
        *left = Some(right.clone());
    }
}

/// A single bottom-up pass computes the guaranteed kind constraints of each
/// predicate. Under OR each branch still gets to refine its own payload paths.
#[derive(Default)]
pub(super) struct Conditions {
    kinds: HashMap<*const Condition, BTreeSet<String>>,
    pub(super) parameter: bool,
}

impl Conditions {
    pub(super) fn constraint(&self, condition: &Condition) -> Option<&BTreeSet<String>> {
        self.kinds.get(&(condition as *const Condition))
    }

    pub(super) fn gather(&mut self, condition: &Condition, ctx: &Context, parameter: Option<&str>) {
        use ConditionKind as C;
        use Expression as E;
        use syntax::Value as V;
        fn has_parameter(value: &V) -> bool {
            match value {
                V::Set { values } => values.iter().any(has_parameter),
                V::Parameter { .. } => true,
                _ => false,
            }
        }
        query_language::depth::deeper(|| {
            let selected = match &condition.kind {
                C::And { conditions } | C::Or { conditions } => {
                    for child in conditions {
                        self.gather(child, ctx, parameter);
                    }
                    if matches!(condition.kind, C::And { .. }) {
                        let mut selected = None;
                        for child in conditions {
                            if let Some(kinds) = self.constraint(child) {
                                intersect(&mut selected, kinds);
                            }
                        }
                        selected
                    } else {
                        conditions
                            .iter()
                            .try_fold(BTreeSet::new(), |mut kinds, child| {
                                kinds.extend(self.constraint(child)?.iter().cloned());
                                Some(kinds)
                            })
                    }
                }
                C::Not { condition } => {
                    self.gather(condition, ctx, parameter);
                    None
                }
                C::Match { field, value }
                | C::Compare {
                    left: E::Field { name: field },
                    op: Op::Eq,
                    right: E::Value { value },
                } if field == "event_type" => {
                    self.parameter |= has_parameter(value);
                    selected_value(value, parameter)
                }
                C::Compare {
                    left: E::Function { name, arguments },
                    op: Op::Eq,
                    right:
                        E::Value {
                            value: V::Scalar { text, .. },
                        },
                } if name == "glob" && text == "true" => match arguments.as_slice() {
                    [
                        E::Field { name },
                        E::Value {
                            value: V::Scalar { text: pattern, .. },
                        },
                    ] if name == "event_type" => Some(pattern_kinds(pattern, Some(ctx))),
                    _ => None,
                },
                _ => None,
            };
            if let Some(kinds) = selected {
                self.kinds.insert(condition, kinds);
            }
        })
    }
}

pub(super) struct Payloads<'a> {
    catalog: Option<&'a QueryCatalog>,
    fields: HashMap<String, Vec<Cow<'a, PayloadField>>>,
}

impl<'a> Payloads<'a> {
    pub(super) fn new(ctx: &'a Context) -> Self {
        let fields = match &ctx.catalog {
            Some(catalog) => payload_fields(catalog)
                .into_iter()
                .map(Cow::Owned)
                .collect(),
            None => bundled_fields()
                .iter()
                .map(Cow::Borrowed)
                .collect::<Vec<_>>(),
        };
        let mut by_name: HashMap<String, Vec<_>> = HashMap::new();
        for field in fields {
            by_name
                .entry(super::catalog::path_name(&field.path))
                .or_default()
                .push(field);
        }
        Self {
            catalog: ctx.catalog.as_ref(),
            fields: by_name,
        }
    }

    pub(super) fn field(&self, name: &str, kinds: &Kinds) -> Result<FieldRef, QueryError> {
        let definitions = self.selected(name, kinds);
        let path = self
            .fields
            .get(name)
            .and_then(|fields| fields.first())
            .map_or_else(
                || name.split('.').map(str::to_owned).collect(),
                |field| field.path.clone(),
            );
        let dynamic = || {
            Ok(FieldRef::Payload {
                path: path.clone(),
                ty: FieldType::Json,
            })
        };
        if self.catalog.is_some_and(|catalog| {
            catalog.kinds.iter().any(|kind| {
                kind.fields.is_none()
                    && kinds
                        .as_ref()
                        .is_none_or(|names| names.contains(&kind.kind.name))
            })
        }) {
            return dynamic();
        }
        let mut types = definitions.map(|field| field.ty);
        let Some(mut ty) = types.next() else {
            return if self.catalog.is_some_and(|catalog| catalog.schemaless) {
                dynamic()
            } else {
                Err(QueryError::new(format!(
                    "payload.{name} is not declared by the selected event schemas"
                )))
            };
        };
        for other in types {
            if matches!(
                (ty, other),
                (FieldType::Number, FieldType::Integer) | (FieldType::Integer, FieldType::Number)
            ) {
                ty = FieldType::Number;
            } else if ty != other {
                return if self.catalog.is_some() {
                    dynamic()
                } else {
                    Err(QueryError::new(format!(
                        "payload.{name} has different types; select an event_type"
                    )))
                };
            }
        }
        Ok(FieldRef::Payload { path, ty })
    }

    pub(super) fn selected<'b>(
        &'b self,
        name: &str,
        kinds: &'b Kinds,
    ) -> impl Iterator<Item = &'b PayloadField> {
        self.fields
            .get(name)
            .into_iter()
            .flatten()
            .map(Cow::as_ref)
            .filter(|field| {
                kinds
                    .as_ref()
                    .is_none_or(|ks| ks.contains(&field.event_type))
            })
    }
}

pub(super) fn physical_kind(kind: &FieldKind) -> FieldType {
    use FieldKind as K;
    match kind {
        K::Integer => FieldType::Integer,
        K::Number | K::Money | K::Duration => FieldType::Number,
        K::Bool => FieldType::Bool,
        K::Time => FieldType::Time,
        K::Reference => FieldType::Id,
        K::Json => FieldType::Json,
        K::List(item) => match &**item {
            K::Reference => FieldType::IdList,
            K::Text | K::Exact | K::Substring | K::Words | K::Subtree => FieldType::TextList,
            _ => FieldType::Json,
        },
        _ => FieldType::Text,
    }
}

pub(super) fn calendar_lineage(info: &FieldInfo) -> Option<TimeFn> {
    query_language::depth::deeper(|| match &info.origin {
        Origin::Group { input, .. } | Origin::Matched { input } => calendar_lineage(input),
        Origin::Function {
            arguments,
            rule: TypeRule::Input(index),
            ..
        }
        | Origin::Aggregate {
            inputs: arguments,
            rule: TypeRule::Input(index),
            ..
        } => arguments.get(*index).and_then(calendar_lineage),
        Origin::Function {
            name,
            rule: TypeRule::Fixed,
            ..
        } => TimeFn::from_name(name),
        _ => None,
    })
}
