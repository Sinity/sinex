//! Owned field descriptions from one immutable declaration snapshot.
use super::refinement::PayloadField;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use sinex_model::{KindDeclaration, KindRef, kinds::Definition};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, LazyLock};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataType {
    Text,
    Integer,
    Number,
    Bool,
    Time,
    Array(Box<DataType>),
    Json,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FieldDescription {
    pub path: Vec<String>,
    pub ty: DataType,
    pub nullable: bool,
    pub values: Vec<Json>,
}

/// A raw declaration can be inspected without constructing a query language.
pub fn declaration_fields(declaration: &KindDeclaration) -> BTreeMap<String, FieldDescription> {
    declaration
        .payload_schema
        .as_ref()
        .map(|schema| describe(schema, schema, vec![], false, &mut BTreeSet::new()))
        .unwrap_or_default()
}

/// Each path has one aggregate description and the alternatives that kind
/// predicates can select. An extension only changes paths it contributes to.
#[derive(Clone, Debug)]
pub(super) struct PathFields {
    pub description: FieldDescription,
    pub alternatives: Vec<PayloadField>,
}

impl PathFields {
    /// Whether every kind that declares the path holds text there, so a
    /// pattern can test it whichever kinds a query selects.
    fn is_text(&self) -> bool {
        self.alternatives
            .iter()
            .all(|field| field.ty == super::FieldType::Text)
    }
}

/// The grammar and physical payload types belong to one immutable snapshot.
#[derive(Clone, Debug)]
pub struct QueryCatalog(Arc<CatalogData>);

#[derive(Debug)]
pub struct CatalogData {
    pub declarations: Vec<(KindRef, String)>,
    pub(super) fields: BTreeMap<String, Arc<PathFields>>,
    pub(super) schemaless: BTreeSet<String>,
    pub(super) syntax: Arc<query_language::catalog::Catalog>,
}

impl std::ops::Deref for QueryCatalog {
    type Target = CatalogData;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl QueryCatalog {
    pub fn bundled() -> &'static Self {
        static CATALOG: LazyLock<QueryCatalog> = LazyLock::new(|| {
            QueryCatalog::build(
                None,
                sinex_model::event_types::definitions()
                    .values()
                    .map(|(d, hash)| (*d, hash.clone())),
            )
        });
        &CATALOG
    }

    pub fn new(declarations: impl IntoIterator<Item = KindDeclaration>) -> Self {
        Self::from_definitions(declarations.into_iter().map(Definition::new).collect())
    }

    /// Only a verified superset can extend the executable vocabulary. A
    /// partial or different registry defines its own independent vocabulary.
    pub fn from_definitions(mut definitions: Vec<Definition>) -> Self {
        definitions.sort_unstable_by(|a, b| a.body().kind.cmp(&b.body().kind));
        let compiled = sinex_model::event_types::definitions();
        let matches = |d: &Definition| {
            compiled
                .get(&d.body().kind)
                .is_some_and(|(_, hash)| hash == d.hash())
        };
        let contains_bundle = definitions
            .iter()
            .filter(|d| matches(d))
            .map(|d| &d.body().kind)
            .eq(compiled.keys().copied());
        let base = if contains_bundle {
            let bundled = Self::bundled();
            if definitions.len() == compiled.len() {
                return bundled.clone();
            }
            definitions.retain(|d| !matches(d));
            Some(bundled)
        } else {
            None
        };
        Self::build(
            base,
            definitions.iter().map(|d| (d.body(), d.hash().to_owned())),
        )
    }

    fn build<'a>(
        base: Option<&Self>,
        definitions: impl IntoIterator<Item = (&'a KindDeclaration, String)>,
    ) -> Self {
        let mut declarations = base
            .map(|base| base.declarations.clone())
            .unwrap_or_default();
        let mut fields = base.map(|base| base.fields.clone()).unwrap_or_default();
        let mut schemaless = base.map(|base| base.schemaless.clone()).unwrap_or_default();
        for (d, hash) in definitions {
            declarations.push((d.kind.clone(), hash));
            if d.payload_schema.is_none() {
                schemaless.insert(d.kind.name.clone());
            }
            for (name, field) in declaration_fields(d) {
                let payload = PayloadField::new(&d.kind.name, &field);
                match fields.get_mut(&name) {
                    None => {
                        fields.insert(
                            name,
                            Arc::new(PathFields {
                                description: field,
                                alternatives: vec![payload],
                            }),
                        );
                    }
                    Some(previous) => {
                        let previous = Arc::make_mut(previous);
                        previous.alternatives.push(payload);
                        merge(&mut previous.description, field);
                    }
                }
            }
        }
        declarations.sort();
        for path in fields.values_mut() {
            if !schemaless.is_empty() {
                let field = &mut Arc::make_mut(path).description;
                field.ty = DataType::Json;
                field.nullable = true;
                field.values.clear();
            } else if !path.description.nullable && path.alternatives.len() < declarations.len() {
                Arc::make_mut(path).description.nullable = true;
            }
        }
        // A superset changes the grammar only if it adds field names or gives
        // a known path another type.
        let grammar = |fields: &BTreeMap<String, Arc<PathFields>>| {
            fields
                .iter()
                .map(|(name, field)| (name.clone(), field.is_text()))
                .collect::<Vec<_>>()
        };
        let payload = grammar(&fields);
        let syntax = match base {
            Some(base) if payload == grammar(&base.fields) => base.syntax.clone(),
            _ => Arc::new(super::syntax::vocabulary(&payload)),
        };
        Self(Arc::new(CatalogData {
            declarations,
            fields,
            schemaless,
            syntax,
        }))
    }

    pub fn field(&self, path: &[String]) -> Option<&FieldDescription> {
        self.fields
            .get(&path_name(path))
            .map(|field| &field.description)
    }
}

fn combined_type(a: &DataType, b: &DataType) -> DataType {
    match (a, b) {
        (a, b) if a == b => a.clone(),
        (DataType::Integer, DataType::Number) | (DataType::Number, DataType::Integer) => {
            DataType::Number
        }
        (DataType::Array(a), DataType::Array(b)) => DataType::Array(Box::new(combined_type(a, b))),
        _ => DataType::Json,
    }
}

fn merge(a: &mut FieldDescription, b: FieldDescription) {
    if a.ty != b.ty {
        a.ty = combined_type(&a.ty, &b.ty);
        a.values.clear();
    } else if a.values.is_empty() || b.values.is_empty() {
        a.values.clear();
    } else {
        for value in b.values {
            if !a.values.contains(&value) {
                a.values.push(value);
            }
        }
    }
    a.nullable |= b.nullable;
}

fn datatype(schema: &Json, root: &Json, active: &mut BTreeSet<String>) -> DataType {
    if let Some(reference) = schema["$ref"].as_str() {
        if !active.insert(reference.into()) {
            return DataType::Json;
        }
        let ty = reference
            .strip_prefix('#')
            .and_then(|r| root.pointer(r))
            .map(|s| datatype(s, root, active))
            .unwrap_or(DataType::Json);
        active.remove(reference);
        return ty;
    }
    if let Some(branches) = schema
        .get("anyOf")
        .or_else(|| schema.get("oneOf"))
        .and_then(Json::as_array)
    {
        let types: Vec<_> = branches
            .iter()
            .filter(|s| s["type"] != "null")
            .map(|s| datatype(s, root, active))
            .collect();
        return types
            .into_iter()
            .reduce(|a, b| combined_type(&a, &b))
            .unwrap_or(DataType::Json);
    }
    let ty = if let Some(ty) = schema["type"].as_str() {
        Some(ty)
    } else {
        let types: Vec<_> = schema["type"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Json::as_str)
            .filter(|s| *s != "null")
            .collect();
        if types.len() > 1 {
            return DataType::Json;
        }
        types.first().copied()
    };
    match ty {
        Some("string") if schema["format"] == "date-time" => DataType::Time,
        Some("string") => DataType::Text,
        Some("integer") => DataType::Integer,
        Some("number") => DataType::Number,
        Some("boolean") => DataType::Bool,
        Some("array") => DataType::Array(Box::new(datatype(&schema["items"], root, active))),
        None if schema["enum"]
            .as_array()
            .is_some_and(|a| !a.is_empty() && a.iter().all(Json::is_string)) =>
        {
            DataType::Text
        }
        None if schema["enum"]
            .as_array()
            .is_some_and(|a| !a.is_empty() && a.iter().all(Json::is_boolean)) =>
        {
            DataType::Bool
        }
        _ => DataType::Json,
    }
}

fn describe(
    schema: &Json,
    root: &Json,
    path: Vec<String>,
    nullable: bool,
    active: &mut BTreeSet<String>,
) -> BTreeMap<String, FieldDescription> {
    if let Some(reference) = schema.get("$ref").and_then(Json::as_str) {
        if !active.insert(reference.into()) {
            return leaf(path, DataType::Json, true, vec![]);
        }
        let mut described = reference
            .strip_prefix('#')
            .and_then(|r| root.pointer(r))
            .map(|s| describe(s, root, path.clone(), nullable, active))
            .unwrap_or_else(|| leaf(path.clone(), DataType::Json, true, vec![]));
        active.remove(reference);
        add_properties(&mut described, schema, root, &path, nullable, active);
        return described;
    }
    if let Some(branches) = schema
        .get("anyOf")
        .or_else(|| schema.get("oneOf"))
        .or_else(|| schema.get("allOf"))
        .and_then(Json::as_array)
    {
        let nullable = nullable || branches.iter().any(|s| s["type"] == "null");
        let mut out: BTreeMap<String, FieldDescription> = BTreeMap::new();
        let mut counts: BTreeMap<String, usize> = BTreeMap::new();
        let branch_count = branches.iter().filter(|s| s["type"] != "null").count();
        for branch in branches.iter().filter(|s| s["type"] != "null") {
            for (name, field) in describe(branch, root, path.clone(), nullable, active) {
                *counts.entry(name.clone()).or_default() += 1;
                if let Some(previous) = out.get_mut(&name) {
                    merge(previous, field);
                } else {
                    out.insert(name, field);
                }
            }
        }
        if schema.get("allOf").is_none() {
            for (name, field) in &mut out {
                field.nullable |= counts[name] < branch_count;
            }
        }
        add_properties(&mut out, schema, root, &path, nullable, active);
        return out;
    }
    let nullable = nullable
        || schema["type"]
            .as_array()
            .is_some_and(|t| t.iter().any(|v| v == "null"));
    let values = schema["enum"].as_array().cloned().unwrap_or_default();
    let mut out = leaf(
        path.clone(),
        datatype(schema, root, &mut BTreeSet::new()),
        nullable,
        values,
    );
    add_properties(&mut out, schema, root, &path, nullable, active);
    out
}

fn add_properties(
    out: &mut BTreeMap<String, FieldDescription>,
    schema: &Json,
    root: &Json,
    path: &[String],
    nullable: bool,
    active: &mut BTreeSet<String>,
) {
    if let Some(properties) = schema["properties"].as_object() {
        for (name, property) in properties {
            let mut child = path.to_vec();
            child.push(name.clone());
            let required = schema["required"]
                .as_array()
                .is_some_and(|r| r.contains(&Json::String(name.clone())));
            for (name, field) in describe(property, root, child, nullable || !required, active) {
                if let Some(previous) = out.get_mut(&name) {
                    merge(previous, field);
                } else {
                    out.insert(name, field);
                }
            }
        }
    }
}

pub(super) fn path_name(path: &[String]) -> String {
    path.iter()
        .map(|p| p.replace('\\', "\\\\").replace('.', "\\."))
        .collect::<Vec<_>>()
        .join(".")
}

fn leaf(
    path: Vec<String>,
    ty: DataType,
    nullable: bool,
    values: Vec<Json>,
) -> BTreeMap<String, FieldDescription> {
    if path.is_empty() {
        BTreeMap::new()
    } else {
        BTreeMap::from([(
            path_name(&path),
            FieldDescription {
                path,
                ty,
                nullable,
                values,
            },
        )])
    }
}

#[cfg(test)]
mod tests;
