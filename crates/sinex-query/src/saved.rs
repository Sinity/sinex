//! Saved definitions expand typed query relations before semantic binding.
use super::*;
use query_language::{ast as syntax, depth::deeper};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll, Waker};

pub(crate) use sinex_model::query_definition::{Parameter, ParameterType, SavedQuery};

pub fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
}

pub fn parameter(text: &str) -> Result<Parameter, QueryError> {
    let (name, ty) = text.split_once(':').ok_or_else(|| {
        QueryError::new(
            "parameter declaration: name:text (or integer, number, bool, time, duration)",
        )
    })?;
    if !valid_name(name) {
        return Err(QueryError::new(
            "parameter name uses letters, numbers, _ or -",
        ));
    }
    let field_type = match ty {
        "text" => ParameterType::Text,
        "integer" => ParameterType::Integer,
        "number" => ParameterType::Number,
        "bool" => ParameterType::Bool,
        "time" => ParameterType::Time,
        "duration" => ParameterType::Duration,
        _ => {
            return Err(QueryError::new(
                "parameter type: text, integer, number, bool, time, duration",
            ));
        }
    };
    Ok(Parameter {
        name: name.into(),
        field_type,
    })
}

fn check_value(value: &syntax::Value, ty: ParameterType) -> Result<(), QueryError> {
    if matches!(value, syntax::Value::Parameter { .. }) {
        return Ok(());
    }
    let raw = value
        .text()
        .ok_or_else(|| QueryError::new("parameter needs one scalar value"))?;
    let valid = match ty {
        ParameterType::Text => true,
        ParameterType::Integer => query_language::number::is_integer(raw),
        ParameterType::Number => query_language::number::is_decimal(raw),
        ParameterType::Bool => matches!(raw, "true" | "false"),
        ParameterType::Time => raw.parse::<jiff::Timestamp>().is_ok(),
        ParameterType::Duration => time::duration(raw).is_some(),
    };
    if valid {
        Ok(())
    } else {
        Err(QueryError::new(format!("parameter must be {ty:?}")))
    }
}
fn sample(p: &Parameter) -> syntax::Value {
    match p.field_type {
        ParameterType::Text => syntax::Value::Parameter {
            name: p.name.clone(),
        },
        ParameterType::Integer | ParameterType::Number => syntax::Value::scalar("1"),
        ParameterType::Bool => syntax::Value::scalar("true"),
        ParameterType::Time => syntax::Value::scalar("2000-01-01T00:00:00Z"),
        ParameterType::Duration => syntax::Value::scalar("1h"),
    }
}
pub fn from_text(
    name: String,
    query: String,
    parameters: Vec<Parameter>,
    ctx: &Context,
) -> Result<SavedQuery, QueryError> {
    let template = template::parse(&query, ctx)?;
    Ok(SavedQuery {
        name,
        query,
        template,
        parameters,
    })
}

pub fn validate(saved: &SavedQuery, ctx: &Context) -> Result<(), QueryError> {
    validate_with(saved, ctx, &BTreeMap::new())
}
pub fn validate_with(
    saved: &SavedQuery,
    ctx: &Context,
    definitions: &BTreeMap<String, SavedQuery>,
) -> Result<(), QueryError> {
    ready(validate_definition(saved, ctx, &mut Available(definitions)))
}

pub async fn validate_definition<D: Definitions>(
    saved: &SavedQuery,
    ctx: &Context,
    definitions: &mut D,
) -> Result<(), D::Error> {
    let input = validation_ast(saved)?;
    let expanded = Expansion::new(definitions, true).resolve(input).await?;
    expanded
        .bind_mode(ctx, true)
        .map(|_| ())
        .map_err(Into::into)
}

pub fn validate_parameters(saved: &SavedQuery) -> Result<(), QueryError> {
    validation_ast(saved).map(|_| ())
}
fn validation_ast(saved: &SavedQuery) -> Result<template::Template, QueryError> {
    if !valid_name(&saved.name) {
        return Err(QueryError::new(
            "saved query name uses letters, numbers, _ or -",
        ));
    }
    let mut args = BTreeMap::new();
    for p in &saved.parameters {
        if !valid_name(&p.name) || args.insert(p.name.clone(), sample(p)).is_some() {
            return Err(QueryError::new(
                "parameter names must be valid and distinct",
            ));
        }
    }
    substitute(saved, &args, true)
}
fn substitute(
    saved: &SavedQuery,
    args: &BTreeMap<String, syntax::Value>,
    validating: bool,
) -> Result<template::Template, QueryError> {
    for name in args.keys() {
        if !saved.parameters.iter().any(|p| p.name == *name) {
            return Err(QueryError::new(format!(
                "query:{} has no parameter {name}",
                saved.name
            )));
        }
    }
    let mut arguments = BTreeMap::new();
    for p in &saved.parameters {
        let value = args.get(&p.name).ok_or_else(|| {
            QueryError::new(format!("query:{} needs parameter {}", saved.name, p.name))
        })?;
        check_value(value, p.field_type)?;
        let mut value = value.clone();
        if let syntax::Value::Scalar { quoted, .. } = &mut value {
            *quoted = p.field_type == ParameterType::Text;
        }
        arguments.insert(p.name.clone(), value);
    }
    let mut wire =
        serde_json::to_value(&saved.template).map_err(|e| QueryError::new(e.to_string()))?;
    let mut used = BTreeSet::new();
    replace_parameters(&mut wire, &arguments, &mut used, validating, false)?;
    for p in &saved.parameters {
        if !used.contains(&p.name) {
            return Err(QueryError::new(format!("parameter {} is unused", p.name)));
        }
    }
    serde_json::from_value(wire).map_err(|e| QueryError::new(e.to_string()))
}
fn replace_parameters(
    value: &mut serde_json::Value,
    args: &BTreeMap<String, syntax::Value>,
    used: &mut BTreeSet<String>,
    validating: bool,
    upper: bool,
) -> Result<(), QueryError> {
    if value.get("kind").and_then(serde_json::Value::as_str) == Some("parameter") {
        let name = value["name"]
            .as_str()
            .ok_or_else(|| QueryError::new("invalid scalar parameter"))?
            .to_owned();
        let replacement = args
            .get(&name)
            .ok_or_else(|| QueryError::new(format!("undeclared parameter {name}")))?;
        used.insert(name);
        let mut replacement = replacement.clone();
        if validating
            && upper
            && matches!(&replacement,syntax::Value::Scalar{text,..} if text=="2000-01-01T00:00:00Z")
        {
            replacement = syntax::Value::scalar("2000-01-02T00:00:00Z");
        }
        *value = serde_json::to_value(replacement).map_err(|e| QueryError::new(e.to_string()))?;
        return Ok(());
    }
    match value {
        serde_json::Value::Array(values) => {
            for v in values {
                replace_parameters(v, args, used, validating, upper)?;
            }
        }
        serde_json::Value::Object(fields) => {
            let upper = upper
                || matches!(
                    fields.get("op").and_then(serde_json::Value::as_str),
                    Some("lt" | "le")
                );
            let overlap = fields.get("kind").and_then(serde_json::Value::as_str)
                == Some("extension")
                && fields.get("name").and_then(serde_json::Value::as_str) == Some("overlaps");
            for (name, v) in fields {
                if overlap && name == "arguments" {
                    if let serde_json::Value::Array(arguments) = v {
                        for (index, argument) in arguments.iter_mut().enumerate() {
                            replace_parameters(
                                argument,
                                args,
                                used,
                                validating,
                                upper || index == 1,
                            )?;
                        }
                    }
                } else {
                    replace_parameters(v, args, used, validating, upper || name == "to")?;
                }
            }
        }
        _ => {}
    }
    Ok(())
}
/// Recognizes a named argument to the recall command.
pub fn is_invocation(text: &str, ctx: &Context) -> bool {
    matches!(
        super::syntax::parse(text, ctx).map(|relation| relation.source),
        Ok(syntax::Source::Saved { .. })
    )
}

pub struct NamedDefinition {
    pub author: String,
    pub definition: SavedQuery,
}

/// A caller's view of the names available for expansion.
pub trait Definitions: Send {
    type Error: From<QueryError>;

    fn lookup(
        &mut self,
        name: &str,
    ) -> impl Future<Output = Result<NamedDefinition, Self::Error>> + Send;
}

pub struct Resolved {
    pub template: template::Template,
    pub definitions: BTreeMap<String, SavedQuery>,
}

impl Resolved {
    pub fn bind(&self, ctx: &Context) -> Result<Plan, QueryError> {
        self.bind_mode(ctx, false)
    }

    fn bind_mode(&self, ctx: &Context, validating: bool) -> Result<Plan, QueryError> {
        let plan = if validating {
            template::validate(&self.template, ctx)
        } else {
            template::bind(&self.template, ctx)
        };
        plan.map_err(|mut error| {
            // Definition spans belong to the stored text.
            if !self.definitions.is_empty() {
                error.at = None;
            }
            error
        })
    }
}

pub async fn resolve<D: Definitions>(
    input: template::Template,
    definitions: &mut D,
) -> Result<Resolved, D::Error> {
    Expansion::new(definitions, false).resolve(input).await
}

pub fn bind_saved(
    text: &str,
    ctx: &Context,
    saved: &BTreeMap<String, SavedQuery>,
) -> Result<Plan, QueryError> {
    ready(resolve(template::parse(text, ctx)?, &mut Available(saved)))?.bind(ctx)
}

struct Available<'a>(&'a BTreeMap<String, SavedQuery>);

impl Definitions for Available<'_> {
    type Error = QueryError;

    async fn lookup(&mut self, name: &str) -> Result<NamedDefinition, QueryError> {
        let definition = self
            .0
            .get(name)
            .ok_or_else(|| QueryError::new(format!("no saved query named {name}")))?;
        Ok(NamedDefinition {
            author: name.split_once('@').map_or("", |(_, author)| author).into(),
            definition: definition.clone(),
        })
    }
}

fn ready<T>(future: impl Future<Output = T>) -> T {
    // The in-memory definition reader never suspends.
    match std::pin::pin!(future).poll(&mut TaskContext::from_waker(Waker::noop())) {
        Poll::Ready(result) => result,
        Poll::Pending => unreachable!("in-memory saved definitions are ready"),
    }
}

type VisitFuture<'a, E> = Pin<Box<dyn Future<Output = Result<(), E>> + Send + 'a>>;

struct Visit<'a, E>(Option<VisitFuture<'a, E>>);

impl<'a, E> Visit<'a, E> {
    fn new(visit: impl Future<Output = Result<(), E>> + Send + 'a) -> Self {
        Self(Some(Box::pin(visit)))
    }
}

// Parsed conditions can be deeply nested. Grow the stack during traversal
// and when cancelling a traversal suspended at a lookup.
impl<E> Future for Visit<'_, E> {
    type Output = Result<(), E>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        deeper(|| self.0.as_mut().expect("active visit").as_mut().poll(cx))
    }
}

impl<E> Drop for Visit<'_, E> {
    fn drop(&mut self) {
        deeper(|| drop(self.0.take()));
    }
}

struct Expansion<'a, D> {
    available: &'a mut D,
    active: BTreeSet<(String, String)>,
    used: BTreeMap<String, NamedDefinition>,
    validating: bool,
}

impl<'a, D: Definitions> Expansion<'a, D> {
    fn new(available: &'a mut D, validating: bool) -> Self {
        Self {
            available,
            active: BTreeSet::new(),
            used: BTreeMap::new(),
            validating,
        }
    }

    async fn resolve(mut self, mut input: template::Template) -> Result<Resolved, D::Error> {
        self.template(&mut input).await?;
        Ok(Resolved {
            template: input,
            definitions: self
                .used
                .into_iter()
                .map(|(name, entry)| (name, entry.definition))
                .collect(),
        })
    }

    async fn template(&mut self, input: &mut template::Template) -> Result<(), D::Error> {
        if let Some(template::Operation::Recall {
            subject: template::Subject::Last { selector },
        }) = &mut input.operation
        {
            self.relation(selector, None).await?;
        }
        self.relation(&mut input.relation, Some(&mut input.operation))
            .await
    }

    fn relation<'q>(
        &'q mut self,
        query: &'q mut syntax::Query,
        operation: Option<&'q mut Option<template::Operation>>,
    ) -> Visit<'q, D::Error> {
        Visit::new(async move {
            use syntax::{Source, TransformKind, Window};

            let expanded = match &query.source {
                Source::Saved {
                    name, arguments, ..
                } => Some(self.definition(name, arguments).await?),
                Source::Unit { .. } | Source::Result { .. } => None,
            };
            let condition = match &mut query.source {
                Source::Unit { condition, .. }
                | Source::Result { condition, .. }
                | Source::Saved { condition, .. } => condition,
            };
            // Visit invocation clauses once the definition has left the stack.
            if let Some(condition) = condition {
                self.condition(condition).await?;
            }
            for attachment in &mut query.attach {
                for window in &mut attachment.windows {
                    if let Window::Where(condition) = window {
                        self.condition(condition).await?;
                    }
                }
            }
            for transform in &mut query.transforms {
                match &mut transform.kind {
                    TransformKind::Where { condition } => self.condition(condition).await?,
                    TransformKind::Scope { condition, .. } => {
                        if let Some(condition) = condition {
                            self.condition(condition).await?;
                        }
                    }
                    TransformKind::Combine { query, .. }
                    | TransformKind::Join { query, .. }
                    | TransformKind::Diff { query } => self.relation(query, None).await?,
                    TransformKind::Extension { arguments, .. } => self.arguments(arguments).await?,
                    TransformKind::Sort { .. }
                    | TransformKind::Group { .. }
                    | TransformKind::Aggregate { .. }
                    | TransformKind::Limit { .. }
                    | TransformKind::Offset { .. }
                    | TransformKind::First { .. }
                    | TransformKind::Distinct
                    | TransformKind::Matches
                    | TransformKind::Fill
                    | TransformKind::Fields { .. }
                    | TransformKind::AsOf { .. } => {}
                }
            }
            if let Some(mut expanded) = expanded {
                if let Some(nested) = expanded.operation {
                    let Some(operation) = operation else {
                        return Err(QueryError::new(
                            "product commands cannot be nested as query relations",
                        )
                        .into());
                    };
                    *operation = Some(nested);
                }
                if let Some(condition) = condition.take() {
                    expanded.relation.transforms.push(syntax::Transform {
                        span: condition.span,
                        kind: TransformKind::Where { condition },
                    });
                }
                expanded.relation.transforms.append(&mut query.transforms);
                expanded.relation.attach.append(&mut query.attach);
                *query = expanded.relation;
            }
            Ok(())
        })
    }

    async fn definition(
        &mut self,
        name: &str,
        arguments: &[syntax::Argument],
    ) -> Result<template::Template, D::Error> {
        if !self.used.contains_key(name) {
            self.used
                .insert(name.into(), self.available.lookup(name).await?);
        }
        let entry = &self.used[name];
        let key = (entry.definition.name.clone(), entry.author.clone());
        if !self.active.insert(key.clone()) {
            return Err(QueryError::new(format!("saved query cycle at {name}")).into());
        }
        let mut args = BTreeMap::new();
        for argument in arguments {
            if args
                .insert(argument.parameter.clone(), argument.value.clone())
                .is_some()
            {
                return Err(QueryError::new(format!(
                    "parameter {} was given twice",
                    argument.parameter
                ))
                .into());
            }
        }
        let mut expanded = substitute(&entry.definition, &args, self.validating)?;
        self.template(&mut expanded).await?;
        self.active.remove(&key);
        Ok(expanded)
    }

    fn condition<'q>(&'q mut self, condition: &'q mut syntax::Condition) -> Visit<'q, D::Error> {
        Visit::new(async move {
            use syntax::ConditionKind::*;
            match &mut condition.kind {
                And { conditions }
                | Or { conditions }
                | Sequence {
                    steps: conditions, ..
                } => {
                    for condition in conditions {
                        self.condition(condition).await?;
                    }
                }
                Not { condition } => self.condition(condition).await?,
                Exists { condition, .. } | Count { condition, .. } => {
                    if let Some(condition) = condition {
                        self.condition(condition).await?;
                    }
                }
                In { query, .. } | Order { query, .. } => self.relation(query, None).await?,
                Extension { arguments, .. } => self.arguments(arguments).await?,
                Match { .. }
                | Compare { .. }
                | Since { .. }
                | Until { .. }
                | Between { .. }
                | TimeRange { .. }
                | Text { .. }
                | Reference { .. }
                | Rank { .. }
                | Saved { .. } => {}
            }
            Ok(())
        })
    }

    fn arguments<'q>(
        &'q mut self,
        arguments: &'q mut [syntax::ExtensionArgument],
    ) -> Visit<'q, D::Error> {
        Visit::new(async move {
            use syntax::ExtensionArgument::*;
            for argument in arguments {
                match argument {
                    Condition(condition) => self.condition(condition).await?,
                    Query(query) => self.relation(query, None).await?,
                    Optional(arguments) | List(arguments) => self.arguments(arguments).await?,
                    Value(_) | Name(_) | Field(_) | Unit(_) | Keyword(_) | Expression(_) => {}
                }
            }
            Ok(())
        })
    }
}
