//! PostgreSQL plans contain resolved times, typed extraction and physical
//! relation operations. The shared checked tree owns query semantics.
use super::tables::{Alias, Field, Table};
use jiff::Timestamp;
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq)]
pub struct Plan {
    pub source: Source,
    pub filter: Option<Expr>,
    pub stages: Vec<Stage>,
    /// Whether the query contains words, so rows are ranked by relevance
    /// unless a `sort` says otherwise.
    pub ranked: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Source {
    Table {
        table: Table,
        alias: Option<&'static Alias>,
    },
    /// A provenance walk from one reference.
    Walk { walk: Walk, reference: Reference },
    /// Everything recorded in a window, across every source.
    Recall { from: Timestamp, to: Timestamp },
    /// The latest recorded shell session matching a session-field filter.
    RecallLast { filter: Option<Expr> },
    /// The Nth newest visible operator moment mark.
    RecallMark { number: u64, window: f64 },
}

impl Source {
    /// The table whose fields the rows carry. Walks and recall return events.
    pub fn table(&self) -> Table {
        match self {
            Source::Table { table, .. } => *table,
            Source::Walk { .. }
            | Source::Recall { .. }
            | Source::RecallLast { .. }
            | Source::RecallMark { .. } => Table::Events,
        }
    }

    pub fn alias(&self) -> Option<&'static Alias> {
        match self {
            Source::Table { alias, .. } => *alias,
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Walk {
    /// From the event down through its parents to material bytes.
    Trace,
    /// Everything derived from it, recursively.
    Descendants,
    /// One level up.
    Parents,
}

/// A citation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reference {
    /// `sinex:ev/<id>` or a bare event ID: one reading, live or archived.
    Event(Uuid),
    /// The live spanning output containing this absolute instant.
    At { at: Timestamp, event_type: String },
    /// A half-open absolute time window.
    Window { from: Timestamp, to: Timestamp },
    /// `sinex:record/<material>/<offset>[/<event type>[/<output>]]`: the live
    /// reading of the record starting at that byte offset.
    Record {
        material: Uuid,
        offset: i64,
        event_type: Option<String>,
        output: Option<u64>,
    },
    /// `sinex:key/<source>/<event type>/<equivalence key>`.
    Key {
        source: String,
        event_type: String,
        key: String,
    },
}

/// A PostgreSQL predicate. Conjunctions and disjunctions retain the shared
/// tree's flat siblings so long filters do not build chains of SQL fragments.
pub enum Expr {
    Order(Box<Join>),
    Truth {
        value: query_language::semantics::Truth,
        operand: Operand,
    },
    /// A supplied vector reference ranks the filtered relation; it is not a predicate.
    Similar {
        reference: Uuid,
    },
    And(Vec<Expr>),
    Or(Vec<Expr>),
    Not(Box<Expr>),
    Compare {
        lhs: Operand,
        op: Op,
        rhs: Value,
    },
    Exists(Operand),
    /// Full-text words or a phrase.
    Words(Words),
    /// Natural word matching restricted to one projected text field.
    FieldWords {
        operand: Operand,
        words: Words,
    },
    /// A half-open time range on a time operand: `[from, to)`.
    Within {
        lhs: Operand,
        from: Timestamp,
        to: Timestamp,
    },
    /// Spanning states that held at an instant or during a half-open window.
    Overlaps {
        from: Timestamp,
        to: Option<Timestamp>,
    },
}

impl Drop for Expr {
    fn drop(&mut self) {
        let leaf = || Expr::Similar {
            reference: Uuid::nil(),
        };
        match self {
            Expr::And(items) | Expr::Or(items) => {
                let items = std::mem::take(items);
                query_language::depth::deeper(move || drop(items));
            }
            Expr::Not(inner) => {
                let inner = std::mem::replace(&mut **inner, leaf());
                query_language::depth::deeper(move || drop(inner));
            }
            _ => {}
        }
    }
}

impl Clone for Expr {
    fn clone(&self) -> Self {
        query_language::depth::deeper(|| match self {
            Expr::Order(join) => Expr::Order(join.clone()),
            Expr::Truth { value, operand } => Expr::Truth {
                value: *value,
                operand: operand.clone(),
            },
            Expr::Similar { reference } => Expr::Similar {
                reference: *reference,
            },
            Expr::And(items) => Expr::And(items.clone()),
            Expr::Or(items) => Expr::Or(items.clone()),
            Expr::Not(inner) => Expr::Not(inner.clone()),
            Expr::Compare { lhs, op, rhs } => Expr::Compare {
                lhs: lhs.clone(),
                op: *op,
                rhs: rhs.clone(),
            },
            Expr::Exists(operand) => Expr::Exists(operand.clone()),
            Expr::Words(words) => Expr::Words(words.clone()),
            Expr::FieldWords { operand, words } => Expr::FieldWords {
                operand: operand.clone(),
                words: words.clone(),
            },
            Expr::Within { lhs, from, to } => Expr::Within {
                lhs: lhs.clone(),
                from: *from,
                to: *to,
            },
            Expr::Overlaps { from, to } => Expr::Overlaps {
                from: *from,
                to: *to,
            },
        })
    }
}

impl PartialEq for Expr {
    fn eq(&self, other: &Self) -> bool {
        query_language::depth::deeper(|| match (self, other) {
            (Expr::Order(a), Expr::Order(b)) => a == b,
            (
                Expr::Truth { value, operand },
                Expr::Truth {
                    value: other_value,
                    operand: other_operand,
                },
            ) => value == other_value && operand == other_operand,
            (Expr::Similar { reference }, Expr::Similar { reference: other }) => reference == other,
            (Expr::And(a), Expr::And(b)) | (Expr::Or(a), Expr::Or(b)) => a == b,
            (Expr::Not(a), Expr::Not(b)) => a == b,
            (
                Expr::Compare { lhs, op, rhs },
                Expr::Compare {
                    lhs: other_lhs,
                    op: other_op,
                    rhs: other_rhs,
                },
            ) => lhs == other_lhs && op == other_op && rhs == other_rhs,
            (Expr::Exists(a), Expr::Exists(b)) => a == b,
            (Expr::Words(a), Expr::Words(b)) => a == b,
            (
                Expr::FieldWords { operand, words },
                Expr::FieldWords {
                    operand: other_operand,
                    words: other_words,
                },
            ) => operand == other_operand && words == other_words,
            (
                Expr::Within { lhs, from, to },
                Expr::Within {
                    lhs: other_lhs,
                    from: other_from,
                    to: other_to,
                },
            ) => lhs == other_lhs && from == other_from && to == other_to,
            (
                Expr::Overlaps { from, to },
                Expr::Overlaps {
                    from: other_from,
                    to: other_to,
                },
            ) => from == other_from && to == other_to,
            _ => false,
        })
    }
}

impl std::fmt::Debug for Expr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        query_language::depth::deeper(|| match self {
            Expr::Order(join) => f.debug_tuple("Order").field(join).finish(),
            Expr::Truth { value, operand } => f
                .debug_struct("Truth")
                .field("value", value)
                .field("operand", operand)
                .finish(),
            Expr::Similar { reference } => f
                .debug_struct("Similar")
                .field("reference", reference)
                .finish(),
            Expr::And(items) => f.debug_tuple("And").field(items).finish(),
            Expr::Or(items) => f.debug_tuple("Or").field(items).finish(),
            Expr::Not(inner) => f.debug_tuple("Not").field(inner).finish(),
            Expr::Compare { lhs, op, rhs } => f
                .debug_struct("Compare")
                .field("lhs", lhs)
                .field("op", op)
                .field("rhs", rhs)
                .finish(),
            Expr::Exists(operand) => f.debug_tuple("Exists").field(operand).finish(),
            Expr::Words(words) => f.debug_tuple("Words").field(words).finish(),
            Expr::FieldWords { operand, words } => f
                .debug_struct("FieldWords")
                .field("operand", operand)
                .field("words", words)
                .finish(),
            Expr::Within { lhs, from, to } => f
                .debug_struct("Within")
                .field("lhs", lhs)
                .field("from", from)
                .field("to", to)
                .finish(),
            Expr::Overlaps { from, to } => f
                .debug_struct("Overlaps")
                .field("from", from)
                .field("to", to)
                .finish(),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Words {
    /// Normalized words: case-folded, NFC.
    pub words: Vec<String>,
    pub mode: query_language::ast::TextMode,
}
impl Words {
    pub fn prefix(&self) -> bool {
        self.mode == query_language::ast::TextMode::Prefix
    }
    pub fn phrase(&self) -> bool {
        self.mode == query_language::ast::TextMode::Phrase
    }
    pub fn approximate(&self) -> bool {
        self.mode == query_language::ast::TextMode::Approximate
    }
}

/// A value a condition compares. Arithmetic and the functions nest one level
/// each, so copying, comparing, printing and dropping go one level at a time
/// through [`query_language::depth::deeper`].
pub enum Operand {
    Field(FieldRef),
    TimeFn(TimeFn, FieldRef),
    Literal {
        value: Value,
        kind: query_language::catalog::FieldKind,
    },
    Arithmetic {
        operator: query_language::ast::Arithmetic,
        left: Box<Operand>,
        right: Box<Operand>,
        kind: query_language::catalog::FieldKind,
    },
    Length(Box<Operand>),
    Absolute(Box<Operand>),
    Text(Box<Operand>),
    Glob {
        left: Box<Operand>,
        right: Box<Operand>,
    },
    CaseEqual {
        left: Box<Operand>,
        right: Box<Operand>,
        value: Box<Operand>,
    },
    Named {
        operand: Box<Operand>,
        name: String,
    },
}

impl Drop for Operand {
    fn drop(&mut self) {
        let leaf = || Operand::Literal {
            value: Value::Unknown,
            kind: query_language::catalog::FieldKind::Text,
        };
        let mut children = Vec::new();
        match self {
            Operand::Arithmetic { left, right, .. } | Operand::Glob { left, right } => {
                children.push(std::mem::replace(&mut **left, leaf()));
                children.push(std::mem::replace(&mut **right, leaf()));
            }
            Operand::CaseEqual { left, right, value } => {
                children.push(std::mem::replace(&mut **left, leaf()));
                children.push(std::mem::replace(&mut **right, leaf()));
                children.push(std::mem::replace(&mut **value, leaf()));
            }
            Operand::Length(inner)
            | Operand::Absolute(inner)
            | Operand::Text(inner)
            | Operand::Named { operand: inner, .. } => {
                children.push(std::mem::replace(&mut **inner, leaf()));
            }
            _ => return,
        }
        query_language::depth::deeper(move || drop(children));
    }
}

impl Clone for Operand {
    fn clone(&self) -> Self {
        query_language::depth::deeper(|| match self {
            Operand::Field(field) => Operand::Field(field.clone()),
            Operand::TimeFn(function, field) => Operand::TimeFn(*function, field.clone()),
            Operand::Literal { value, kind } => Operand::Literal {
                value: value.clone(),
                kind: kind.clone(),
            },
            Operand::Arithmetic {
                operator,
                left,
                right,
                kind,
            } => Operand::Arithmetic {
                operator: *operator,
                left: left.clone(),
                right: right.clone(),
                kind: kind.clone(),
            },
            Operand::Length(inner) => Operand::Length(inner.clone()),
            Operand::Absolute(inner) => Operand::Absolute(inner.clone()),
            Operand::Text(inner) => Operand::Text(inner.clone()),
            Operand::Glob { left, right } => Operand::Glob {
                left: left.clone(),
                right: right.clone(),
            },
            Operand::CaseEqual { left, right, value } => Operand::CaseEqual {
                left: left.clone(),
                right: right.clone(),
                value: value.clone(),
            },
            Operand::Named { operand, name } => Operand::Named {
                operand: operand.clone(),
                name: name.clone(),
            },
        })
    }
}

impl PartialEq for Operand {
    fn eq(&self, other: &Self) -> bool {
        query_language::depth::deeper(|| match (self, other) {
            (Operand::Field(a), Operand::Field(b)) => a == b,
            (Operand::TimeFn(f, a), Operand::TimeFn(g, b)) => f == g && a == b,
            (
                Operand::Literal { value, kind },
                Operand::Literal {
                    value: other_value,
                    kind: other_kind,
                },
            ) => value == other_value && kind == other_kind,
            (
                Operand::Arithmetic {
                    operator,
                    left,
                    right,
                    kind,
                },
                Operand::Arithmetic {
                    operator: other_operator,
                    left: other_left,
                    right: other_right,
                    kind: other_kind,
                },
            ) => {
                operator == other_operator
                    && kind == other_kind
                    && left == other_left
                    && right == other_right
            }
            (Operand::Length(a), Operand::Length(b))
            | (Operand::Absolute(a), Operand::Absolute(b))
            | (Operand::Text(a), Operand::Text(b)) => a == b,
            (
                Operand::Glob { left, right },
                Operand::Glob {
                    left: other_left,
                    right: other_right,
                },
            ) => left == other_left && right == other_right,
            (
                Operand::CaseEqual { left, right, value },
                Operand::CaseEqual {
                    left: other_left,
                    right: other_right,
                    value: other_value,
                },
            ) => left == other_left && right == other_right && value == other_value,
            (
                Operand::Named { operand, name },
                Operand::Named {
                    operand: other_operand,
                    name: other_name,
                },
            ) => name == other_name && operand == other_operand,
            _ => false,
        })
    }
}

impl std::fmt::Debug for Operand {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        query_language::depth::deeper(|| match self {
            Operand::Field(field) => f.debug_tuple("Field").field(field).finish(),
            Operand::TimeFn(function, field) => f
                .debug_tuple("TimeFn")
                .field(function)
                .field(field)
                .finish(),
            Operand::Literal { value, kind } => f
                .debug_struct("Literal")
                .field("value", value)
                .field("kind", kind)
                .finish(),
            Operand::Arithmetic {
                operator,
                left,
                right,
                kind,
            } => f
                .debug_struct("Arithmetic")
                .field("operator", operator)
                .field("left", left)
                .field("right", right)
                .field("kind", kind)
                .finish(),
            Operand::Length(inner) => f.debug_tuple("Length").field(inner).finish(),
            Operand::Absolute(inner) => f.debug_tuple("Absolute").field(inner).finish(),
            Operand::Text(inner) => f.debug_tuple("Text").field(inner).finish(),
            Operand::Glob { left, right } => f
                .debug_struct("Glob")
                .field("left", left)
                .field("right", right)
                .finish(),
            Operand::CaseEqual { left, right, value } => f
                .debug_struct("CaseEqual")
                .field("left", left)
                .field("right", right)
                .field("value", value)
                .finish(),
            Operand::Named { operand, name } => f
                .debug_struct("Named")
                .field("operand", operand)
                .field("name", name)
                .finish(),
        })
    }
}

impl Operand {
    /// Visit the fields needed to evaluate this physical operand.
    pub fn visit_fields(&self, visit: &mut impl FnMut(&FieldRef)) {
        query_language::depth::deeper(|| match self {
            Self::Field(field) | Self::TimeFn(_, field) => visit(field),
            Self::Arithmetic { left, right, .. } | Self::Glob { left, right } => {
                left.visit_fields(visit);
                right.visit_fields(visit);
            }
            Self::CaseEqual { left, right, value } => {
                left.visit_fields(visit);
                right.visit_fields(visit);
                value.visit_fields(visit);
            }
            Self::Text(value)
            | Self::Absolute(value)
            | Self::Length(value)
            | Self::Named { operand: value, .. }
            | Self::Literal {
                value: Value::Operand(value),
                ..
            } => value.visit_fields(visit),
            Self::Literal { .. } => {}
        })
    }
    pub fn name(&self) -> String {
        let mut out = String::new();
        self.write_name(&mut out);
        out
    }

    fn write_name(&self, out: &mut String) {
        use std::fmt::Write;
        query_language::depth::deeper(|| match self {
            Operand::Field(f) => out.push_str(&f.name()),
            Operand::TimeFn(func, f) => {
                write!(out, "{}({})", func.name(), f.name()).expect("writing to a String");
            }
            Operand::Literal { value, .. } => {
                write!(out, "{value:?}").expect("writing to a String");
            }
            Operand::Arithmetic {
                operator,
                left,
                right,
                ..
            } => {
                out.push('(');
                left.write_name(out);
                out.push(' ');
                out.push_str(operator.symbol());
                out.push(' ');
                right.write_name(out);
                out.push(')');
            }
            Operand::Length(value) | Operand::Absolute(value) | Operand::Text(value) => {
                out.push_str(match self {
                    Operand::Length(_) => "len(",
                    Operand::Absolute(_) => "abs(",
                    _ => "text(",
                });
                value.write_name(out);
                out.push(')');
            }
            Operand::Glob { left, right } | Operand::CaseEqual { left, right, .. } => {
                out.push_str(if matches!(self, Operand::Glob { .. }) {
                    "glob("
                } else {
                    "case_eq("
                });
                left.write_name(out);
                out.push_str(", ");
                right.write_name(out);
                if let Operand::CaseEqual { value, .. } = self {
                    out.push_str(", ");
                    value.write_name(out);
                }
                out.push(')');
            }
            Operand::Named { name, .. } => out.push_str(name),
        });
    }

    /// The shared semantic kind, before physical payload narrowing.
    pub fn kind(&self) -> query_language::catalog::FieldKind {
        use query_language::catalog::FieldKind as K;
        let mut operand = self;
        loop {
            return match operand {
                Self::Field(FieldRef::BuiltIn(field)) => {
                    super::syntax::field_kind(field.field_type())
                }
                Self::Field(FieldRef::Field(field)) => field.kind(),
                Self::Field(FieldRef::Payload { ty, .. }) => super::syntax::field_kind(*ty),
                Self::Field(FieldRef::Output(column)) => column.kind.clone(),
                Self::TimeFn(TimeFn::Hour | TimeFn::Year, _) | Self::Length(_) => K::Integer,
                Self::TimeFn(TimeFn::Day | TimeFn::Week | TimeFn::Month, _) => K::Time,
                Self::TimeFn(_, _) => K::Text,
                Self::Literal { kind, .. } | Self::Arithmetic { kind, .. } => kind.clone(),
                Self::CaseEqual { value, .. }
                | Self::Absolute(value)
                | Self::Named { operand: value, .. } => {
                    operand = value;
                    continue;
                }
                Self::Text(_) => K::Text,
                Self::Glob { .. } => K::Bool,
            };
        }
    }
    pub fn field_type(&self) -> Result<super::FieldType, super::QueryError> {
        super::plan::operand_type(self)
    }
    pub fn unnamed(&self) -> &Self {
        let mut value = self;
        while let Self::Named { operand, .. } = value {
            value = operand;
        }
        value
    }
    /// The column name a grouped stage gives this key.
    pub fn column(&self) -> String {
        let mut out = String::new();
        self.write_column(&mut out);
        out
    }

    fn write_column(&self, out: &mut String) {
        query_language::depth::deeper(|| match self {
            Operand::Field(f) => out.push_str(&f.name()),
            Operand::TimeFn(func, _) => out.push_str(func.name()),
            Operand::Literal { .. } => out.push_str("value"),
            Operand::Arithmetic {
                operator,
                left,
                right,
                ..
            } => {
                left.write_column(out);
                out.push('_');
                out.push_str(operator.word());
                out.push('_');
                right.write_column(out);
            }
            Operand::Length(_) => out.push_str("len"),
            Operand::Absolute(_) => out.push_str("abs"),
            Operand::Text(_) => out.push_str("text"),
            Operand::CaseEqual { .. } => out.push_str("case_eq"),
            Operand::Glob { .. } => out.push_str("glob"),
            Operand::Named { name, .. } => out.push_str(name),
        });
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum FieldRef {
    BuiltIn(BuiltInField),
    Field(&'static Field),
    /// A path into the payload, with the SQL extraction type for this use.
    Payload {
        path: Vec<String>,
        ty: super::FieldType,
    },
    /// A materialized SQL output of a projection, group, or match.
    Output(OutputColumn),
}

/// Product-owned values generated from the source relation's reading context.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BuiltInField {
    Identity,
    Snippet,
    SpanStart,
    SpanEnd,
}
impl BuiltInField {
    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "id" => Self::Identity,
            "snippet" => Self::Snippet,
            "start" => Self::SpanStart,
            "end" => Self::SpanEnd,
            _ => return None,
        })
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::Identity => "id",
            Self::Snippet => "snippet",
            Self::SpanStart => "start",
            Self::SpanEnd => "end",
        }
    }
    pub fn field_type(self) -> super::FieldType {
        match self {
            Self::Identity | Self::Snippet => super::FieldType::Text,
            _ => super::FieldType::Time,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct OutputColumn {
    name: String,
    physical: super::FieldType,
    kind: query_language::catalog::FieldKind,
    calendar: Option<TimeFn>,
    search_text: bool,
}
impl OutputColumn {
    pub(super) fn from_info(info: &query_language::scope::FieldInfo, ty: super::FieldType) -> Self {
        use query_language::scope::{FieldInfo, Origin};
        fn original_text(info: &FieldInfo) -> bool {
            query_language::depth::deeper(|| match &info.origin {
                Origin::Catalog { field, .. } => field == "text",
                Origin::Group { input, .. } => original_text(input),
                _ => false,
            })
        }
        Self {
            name: info.field.name.clone(),
            physical: ty,
            kind: info.field.kind.clone(),
            calendar: super::refinement::calendar_lineage(info),
            search_text: original_text(info),
        }
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn field_type(&self) -> super::FieldType {
        self.physical
    }
    /// Calendar label lineage kept through projection and grouping.
    pub fn time_function(&self) -> Option<TimeFn> {
        self.calendar
    }
    pub(super) fn renamed(mut self, name: String) -> Self {
        self.name = name;
        self.search_text = false;
        self
    }
    pub(super) fn with_kind(mut self, kind: query_language::catalog::FieldKind) -> Self {
        self.kind = kind;
        self
    }
    pub(super) fn generated_with_kind(
        name: impl Into<String>,
        ty: super::FieldType,
        kind: query_language::catalog::FieldKind,
    ) -> Self {
        Self {
            name: name.into(),
            physical: ty,
            kind,
            calendar: None,
            search_text: false,
        }
    }
    pub fn generated(name: impl Into<String>, ty: super::FieldType) -> Self {
        Self::generated_with_kind(name, ty, super::syntax::field_kind(ty))
    }
}

impl FieldRef {
    pub fn name(&self) -> String {
        match self {
            FieldRef::BuiltIn(field) => field.name().into(),
            FieldRef::Field(f) => f.name.to_string(),
            FieldRef::Payload { path, .. } => {
                format!("payload.{}", super::catalog::path_name(path))
            }
            FieldRef::Output(column) => column.name().to_owned(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeFn {
    Day,
    Hour,
    Week,
    Weekday,
    Month,
    MonthDay,
    Year,
}

impl TimeFn {
    pub const ALL: [TimeFn; 7] = [
        TimeFn::Day,
        TimeFn::Hour,
        TimeFn::Week,
        TimeFn::Weekday,
        TimeFn::Month,
        TimeFn::MonthDay,
        TimeFn::Year,
    ];

    pub fn name(self) -> &'static str {
        match self {
            TimeFn::Day => "day",
            TimeFn::Hour => "hour",
            TimeFn::Week => "week",
            TimeFn::Weekday => "weekday",
            TimeFn::Month => "month",
            TimeFn::MonthDay => "month_day",
            TimeFn::Year => "year",
        }
    }

    pub fn from_name(name: &str) -> Option<TimeFn> {
        TimeFn::ALL.into_iter().find(|f| f.name() == name)
    }
}

pub use query_language::ast::Op;
pub trait OrderingOp {
    fn ordering(self) -> bool;
}
impl OrderingOp for Op {
    fn ordering(self) -> bool {
        matches!(self, Self::Lt | Self::Le | Self::Gt | Self::Ge)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Unknown,
    Text(String),
    /// A text parameter checked for its type while saving a definition.
    PlaceholderText(String),
    Integer(i64),
    Number(f64),
    Bool(bool),
    Time(Timestamp),
    TimeRange {
        from: Timestamp,
        to: Timestamp,
    },
    Id(Uuid),
    /// Any of: `field = [a, b]`.
    List(Vec<Value>),
    /// A value evaluated on the current row rather than a supplied literal.
    Operand(Box<Operand>),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ChildWindow {
    First(u64),
    Last(u64),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Stage {
    /// Direct provenance children, in time and identity order. The window
    /// limits the children of each parent independently.
    Attach {
        name: String,
        child: Box<Plan>,
        window: Option<ChildWindow>,
    },
    /// A filter on the rows of the stage before it (after a grouping, on the
    /// groups).
    Where(Expr),
    /// Read the chosen row of an already accepted order predicate. An absent
    /// match leaves the outer subject in place with unknown matched fields.
    Match(Join),
    Join(Join),
    AsOf(AsOf),
    Group(Group),
    /// Select original rows by their order within each key group.
    GroupFirst {
        keys: Vec<Operand>,
        count: u64,
    },
    Sort(Vec<SortKey>),
    Limit(u64),
    Fields(Vec<Operand>),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Join {
    pub on: JoinOn,
    /// Empty selects the language's nearest matching row; explicit keys select first.
    pub pick: Vec<SortKey>,
    pub inner: Box<Plan>,
    /// Every visible column of the bound inner relation, with physical lineage.
    pub columns: Vec<Operand>,
    /// Matched fields read by the containing relation.
    pub required: Vec<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum JoinOn {
    /// Current pair and semijoin predicates share the declared time fields.
    Order {
        relation: JoinKind,
        within_secs: Option<String>,
        at: TimePoint,
    },
    Key {
        left: FieldRef,
        right: FieldRef,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinKind {
    Near,
    Before,
    After,
    During,
    Containing,
}

impl JoinKind {
    pub fn name(self) -> &'static str {
        match self {
            JoinKind::Near => "near",
            JoinKind::Before => "before",
            JoinKind::After => "after",
            JoinKind::During => "during",
            JoinKind::Containing => "containing",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimePoint {
    When,
    Start,
    End,
    MatchWhen,
    MatchStart,
    MatchEnd,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum AsOf {
    Time(Timestamp),
    Seq(i64),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Group {
    pub keys: Vec<Operand>,
    pub aggregates: Vec<Aggregate>,
    pub fill: Option<Fill>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Fill {
    pub from: Timestamp,
    pub to: Timestamp,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Aggregate {
    pub function: AggFn,
    pub argument: Option<Operand>,
    pub name: Option<String>,
}

impl Aggregate {
    /// The column the aggregate becomes: `count`, `sum_duration`.
    pub fn column(&self) -> String {
        if let Some(name) = &self.name {
            return name.clone();
        }
        match &self.argument {
            None => self.function.name().to_string(),
            Some(f) => format!("{}_{}", self.function.name(), f.column()),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggFn {
    Count,
    Sum,
    Min,
    Max,
    Avg,
    CountDistinct,
}

impl AggFn {
    pub const ALL: [AggFn; 6] = [
        AggFn::Count,
        AggFn::Sum,
        AggFn::Min,
        AggFn::Max,
        AggFn::Avg,
        AggFn::CountDistinct,
    ];

    pub fn name(self) -> &'static str {
        match self {
            AggFn::Count => "count",
            AggFn::Sum => "sum",
            AggFn::Min => "min",
            AggFn::Max => "max",
            AggFn::Avg => "avg",
            AggFn::CountDistinct => "count_distinct",
        }
    }

    pub fn from_name(name: &str) -> Option<AggFn> {
        AggFn::ALL.into_iter().find(|f| f.name() == name)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct SortKey {
    pub key: SortBy,
    pub descending: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SortBy {
    Operand(Operand),
    /// Full-text relevance.
    Rank,
}

impl Plan {
    /// Units follow the bound expressions through renames and aggregation.
    pub fn units(&self, columns: &[String]) -> std::collections::BTreeMap<String, String> {
        use query_language::catalog::FieldKind;
        let duration = |value: &Operand| value.kind() == FieldKind::Duration;
        let mut names = self
            .source
            .table()
            .fields()
            .iter()
            .chain(self.source.alias().into_iter().flat_map(|a| a.fields))
            .filter(|f| f.kind() == FieldKind::Duration)
            .map(|f| f.name.to_owned())
            .collect::<std::collections::BTreeSet<_>>();
        for stage in &self.stages {
            match stage {
                Stage::Fields(values) => {
                    names = values
                        .iter()
                        .filter(|v| duration(v))
                        .map(Operand::column)
                        .collect()
                }
                Stage::Group(group) => {
                    names = group
                        .keys
                        .iter()
                        .filter(|v| duration(v))
                        .map(Operand::column)
                        .collect();
                    names.extend(
                        group
                            .aggregates
                            .iter()
                            .filter(|agg| {
                                !matches!(agg.function, AggFn::Count | AggFn::CountDistinct)
                                    && agg.argument.as_ref().is_some_and(duration)
                            })
                            .map(Aggregate::column),
                    );
                }
                Stage::Join(join) | Stage::Match(join) => {
                    names.extend(
                        join.columns
                            .iter()
                            .filter(|v| duration(v))
                            .map(|v| format!("match.{}", v.column())),
                    );
                    if matches!(join.on, JoinOn::Order { .. }) {
                        names.insert("match.distance".into());
                    }
                }
                _ => {}
            }
        }
        columns
            .iter()
            .filter(|name| names.contains(*name))
            .map(|name| (name.clone(), "seconds".into()))
            .collect()
    }

    /// Every source in binding order, without parsing a user question or
    /// consulting event payload declarations.
    pub fn sources() -> Self {
        Self {
            source: Source::Table {
                table: Table::Sources,
                alias: None,
            },
            filter: None,
            stages: vec![Stage::Sort(vec![SortKey {
                key: SortBy::Operand(Operand::Field(FieldRef::Field(
                    Table::Sources.field("binding").expect("source identity"),
                ))),
                descending: false,
            }])],
            ranked: false,
        }
    }

    pub fn finite_time_bounds(&self, field: &FieldRef) -> Option<(Timestamp, Timestamp)> {
        super::fill::finite_time_bounds(self, field)
    }
    pub fn similar_reference(&self) -> Result<Option<Uuid>, super::QueryError> {
        fn visit(
            e: &Expr,
            allowed: bool,
            found: &mut Option<Uuid>,
        ) -> Result<(), super::QueryError> {
            query_language::depth::deeper(|| {
                match e {
                    Expr::Similar { reference } => {
                        if !allowed {
                            return Err(super::QueryError::new(
                                "similar is a ranking directive and cannot appear under OR or NOT",
                            ));
                        }
                        if found.is_some_and(|old| old != *reference) {
                            return Err(super::QueryError::new(
                                "a query must choose one supplied similarity vector",
                            ));
                        }
                        *found = Some(*reference);
                    }
                    Expr::And(items) | Expr::Or(items) => {
                        let allowed = allowed && matches!(e, Expr::And(_));
                        for item in items {
                            visit(item, allowed, found)?;
                        }
                    }
                    Expr::Not(e) => visit(e, false, found)?,
                    _ => {}
                }
                Ok(())
            })
        }
        let mut found = None;
        if let Some(e) = &self.filter {
            visit(e, true, &mut found)?;
        }
        for stage in &self.stages {
            if let Stage::Where(e) = stage {
                visit(e, true, &mut found)?;
            }
        }
        if found.is_some() && self.stages.iter().any(|s| matches!(s, Stage::Group(_))) {
            return Err(super::QueryError::new(
                "similar ranks event rows before grouping",
            ));
        }
        Ok(found)
    }
}
impl Expr {
    /// Search terms in this relation, excluding negated predicates and inner queries.
    pub fn positive_words(&self) -> Vec<&Words> {
        let mut words = Vec::new();
        let mut pending = vec![self];
        while let Some(e) = pending.pop() {
            match e {
                Self::Words(value) => words.push(value),
                Self::FieldWords {
                    operand,
                    words: value,
                } if match operand {
                    Operand::Field(FieldRef::Field(field)) => field.name == "text",
                    Operand::Field(FieldRef::Output(column)) => column.search_text,
                    _ => false,
                } =>
                {
                    words.push(value)
                }
                Self::And(items) | Self::Or(items) => pending.extend(items.iter().rev()),
                _ => {}
            }
        }
        words
    }

    /// Only one order under positive AND conditions exposes its chosen row.
    /// Every predicate operand still reads the relation entering that filter.
    pub fn exposed_order(&self) -> Option<&Join> {
        let mut found = None;
        let mut pending = vec![self];
        while let Some(e) = pending.pop() {
            match e {
                Self::Order(join) if found.is_none() => found = Some(join.as_ref()),
                Self::Order(_) => return None,
                Self::And(items) => pending.extend(items),
                _ => {}
            }
        }
        found
    }

    pub(super) fn exposed_order_mut(&mut self) -> Option<&mut Join> {
        let mut found = None;
        let mut pending = vec![self];
        while let Some(e) = pending.pop() {
            match e {
                Self::Order(join) if found.is_none() => found = Some(join.as_mut()),
                Self::Order(_) => return None,
                Self::And(items) => pending.extend(items),
                _ => {}
            }
        }
        found
    }
}
