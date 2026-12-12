//! Physical columns and operand types.
use super::*;

/// Propagate the result of type-preserving functions during construction.
/// The execution tree keeps its ordinary operands for SQL and readback.
pub(super) struct CheckedOperand {
    pub(super) operand: Operand,
    inherited: Option<(FieldType, FieldKind)>,
}

impl From<Operand> for CheckedOperand {
    fn from(operand: Operand) -> Self {
        Self {
            operand,
            inherited: None,
        }
    }
}

impl CheckedOperand {
    pub(super) fn kind(&self) -> FieldKind {
        self.inherited
            .as_ref()
            .map_or_else(|| self.operand.kind(), |(_, kind)| kind.clone())
    }

    pub(super) fn field_type(&self) -> Result<FieldType, QueryError> {
        self.inherited
            .as_ref()
            .map_or_else(|| self.operand.field_type(), |(ty, _)| Ok(*ty))
    }
}

impl Planner<'_> {
    fn field(&self, info: &FieldInfo, rows: &Rows<'_>, at: usize) -> Result<FieldRef, QueryError> {
        let name = &info.field.name;
        if let Origin::Catalog { unit, field } = &info.origin
            && name == field
        {
            let alias = Alias::from_name(unit);
            let table = Table::from_name(unit)
                .or(alias.map(|_| Table::Events))
                .ok_or_else(|| {
                    QueryError::at(at, format!("unsupported bound row domain {unit}"))
                })?;
            if table.is_events()
                && let Some(path) = field.strip_prefix("payload.")
            {
                return self.payloads.field(path, rows.kinds);
            }
            return alias
                .and_then(|alias| alias.field(field))
                .or_else(|| table.field(field))
                .map(FieldRef::Field)
                .or_else(|| BuiltInField::from_name(field).map(FieldRef::BuiltIn))
                .ok_or_else(|| {
                    QueryError::at(
                        at,
                        format!("bound catalog field {unit}.{field} has no SQL column"),
                    )
                });
        }
        if matches!(info.origin, Origin::Generated) {
            return Ok(FieldRef::Output(OutputColumn::from_info(
                info,
                physical_kind(&info.field.kind),
            )));
        }
        Err(QueryError::at(
            at,
            format!("bound output {name} has no SQL column"),
        ))
    }

    pub(super) fn resolve(
        &self,
        name: &str,
        rows: &Rows<'_>,
        at: usize,
    ) -> Result<FieldRef, QueryError> {
        // Match choices have common-checked candidate metadata in addition to
        // the inner relation's outputs. Both are already materialized slots.
        if let Some(slot) = rows.slots.get(name) {
            return slot.clone().map(FieldRef::Output);
        }
        let info = rows
            .scope
            .field(name)
            .ok_or_else(|| QueryError::at(at, format!("{name} is absent from its bound scope")))?;
        self.field(info, rows, at)
    }

    pub(super) fn scalar<'a>(
        &self,
        value: &'a syntax::Value,
        at: usize,
    ) -> Result<&'a str, QueryError> {
        value
            .text()
            .ok_or_else(|| QueryError::at(at, "expected one scalar value"))
    }

    pub(super) fn resolved_time(
        &self,
        value: &syntax::Value,
        at: usize,
    ) -> Result<query_language::time::Time, QueryError> {
        Ok(query_language::time::resolve(self.scalar(value, at)?, &self.clock)?.value)
    }

    pub(super) fn instant(
        &self,
        value: &syntax::Value,
        at: usize,
    ) -> Result<Timestamp, QueryError> {
        Ok(self.resolved_time(value, at)?.start())
    }

    pub(super) fn seconds(&self, value: &syntax::Value, at: usize) -> Result<String, QueryError> {
        time::duration_decimal(self.scalar(value, at)?)
            .filter(|seconds| !seconds.starts_with('-'))
            .ok_or_else(|| QueryError::at(at, "expected a non-negative duration"))
    }

    fn literal(&self, value: &syntax::Value, at: usize) -> Result<Operand, QueryError> {
        use FieldKind as K;
        let (value, kind) = match value {
            syntax::Value::Unknown => (Value::Unknown, K::Json),
            syntax::Value::Scalar {
                text,
                quoted: false,
            } if query_language::number::is_decimal(text) => (Value::Text(text.clone()), K::Number),
            syntax::Value::Scalar {
                text,
                quoted: false,
            } if matches!(text.as_str(), "true" | "false") => {
                (Value::Bool(text == "true"), K::Bool)
            }
            syntax::Value::Scalar {
                text,
                quoted: false,
            } if time::duration_decimal(text).is_some() => (
                Value::Text(time::duration_decimal(text).expect("valid duration")),
                K::Duration,
            ),
            syntax::Value::Scalar { text, .. } => (Value::Text(text.clone()), K::Text),
            syntax::Value::Parameter { name } if self.validating => {
                (Value::PlaceholderText(name.clone()), K::Text)
            }
            _ => return Err(QueryError::at(at, "an expression needs one scalar value")),
        };
        Ok(Operand::Literal { value, kind })
    }

    pub(super) fn operand(
        &self,
        syntax: &syntax::Expression,
        rows: &Rows<'_>,
        at: usize,
    ) -> Result<Operand, QueryError> {
        self.checked_operand(syntax, rows, at)
            .map(|checked| checked.operand)
    }

    pub(super) fn checked_operand(
        &self,
        syntax: &syntax::Expression,
        rows: &Rows<'_>,
        at: usize,
    ) -> Result<CheckedOperand, QueryError> {
        use syntax::Expression as E;
        query_language::depth::deeper(|| match syntax {
            E::Field { name } => Ok(Operand::Field(self.resolve(name, rows, at)?).into()),
            E::Value { value } => self.literal(value, at).map(Into::into),
            E::Arithmetic {
                operator,
                left,
                right,
            } => {
                let left = self.checked_operand(left, rows, at)?;
                let right = self.checked_operand(right, rows, at)?;
                // Shared arithmetic dimensions apply after the physical schema
                // replaces a catalog JSON kind with a concrete scalar.
                let kind =
                    query_language::scope::arithmetic_kind(*operator, &left.kind(), &right.kind())
                        .ok_or_else(|| {
                            QueryError::at(
                                at,
                                "arithmetic operands have incompatible physical dimensions",
                            )
                        })?;
                Ok(Operand::Arithmetic {
                    operator: *operator,
                    left: Box::new(left.operand),
                    right: Box::new(right.operand),
                    kind,
                }
                .into())
            }
            E::Function { name, arguments } => self.function(name, arguments, rows, at),
        })
    }

    fn function(
        &self,
        name: &str,
        arguments: &[syntax::Expression],
        rows: &Rows<'_>,
        at: usize,
    ) -> Result<CheckedOperand, QueryError> {
        use FieldType as F;
        let mut args = arguments
            .iter()
            .map(|arg| self.checked_operand(arg, rows, at));
        let mut next = || {
            args.next()
                .ok_or_else(|| QueryError::at(at, "missing function argument"))?
        };
        let operand = match name {
            "text" => {
                let arg = next()?;
                if !matches!(
                    arg.field_type()?,
                    F::Text | F::Path | F::Id | F::Enum(_) | F::Json
                ) {
                    return Err(QueryError::at(at, "text requires text or an identifier"));
                }
                Operand::Text(Box::new(arg.operand))
            }
            "abs" => {
                let arg = next()?;
                let ty = match &arg.operand {
                    Operand::Literal {
                        value: Value::Unknown,
                        ..
                    } => F::Number,
                    _ => arg.field_type()?,
                };
                if !matches!(ty, F::Integer | F::Number) {
                    return Err(QueryError::at(
                        at,
                        "abs requires a number, money or duration",
                    ));
                }
                return Ok(CheckedOperand {
                    inherited: Some((ty, arg.kind())),
                    operand: Operand::Absolute(Box::new(arg.operand)),
                });
            }
            "len" => {
                let arg = next()?;
                if !matches!(
                    arg.field_type()?,
                    F::Text
                        | F::TextList
                        | F::Path
                        | F::PathList
                        | F::IdList
                        | F::Enum(_)
                        | F::Json
                ) {
                    return Err(QueryError::at(at, "len requires text or a list"));
                }
                Operand::Length(Box::new(arg.operand))
            }
            "glob" => {
                let left = next()?;
                let right = next()?;
                for value in [&left, &right] {
                    if !matches!(
                        value.field_type()?,
                        F::Text | F::Path | F::Id | F::Enum(_) | F::Json
                    ) {
                        return Err(QueryError::at(at, "glob requires text values"));
                    }
                }
                Operand::Glob {
                    left: Box::new(left.operand),
                    right: Box::new(right.operand),
                }
            }
            "case_eq" => {
                let [left, right, value] = arguments else {
                    return Err(QueryError::at(at, "case_eq needs three arguments"));
                };
                let left = self.checked_operand(left, rows, at)?;
                let right = match right {
                    syntax::Expression::Value { value } => {
                        let kind = left.kind();
                        let value = self.value(&left, Op::Eq, value, at, None, rows.kinds)?;
                        let value = match value {
                            Value::TimeRange { from, .. } => Value::Time(from),
                            Value::List(_) => {
                                return Err(QueryError::at(
                                    at,
                                    "case_eq takes one scalar to compare",
                                ));
                            }
                            value => value,
                        };
                        Operand::Literal { value, kind }
                    }
                    expression => self.operand(expression, rows, at)?,
                };
                let value = self.checked_operand(value, rows, at)?;
                return Ok(CheckedOperand {
                    inherited: Some((value.field_type()?, value.kind())),
                    operand: Operand::CaseEqual {
                        left: Box::new(left.operand),
                        right: Box::new(right),
                        value: Box::new(value.operand),
                    },
                });
            }
            _ => {
                let func = TimeFn::from_name(name)
                    .ok_or_else(|| QueryError::not_built(at, format!("{name}() is not built")))?;
                // Operand is a physical SQL field reference for calendar preparation.
                let argument = next()?;
                let Operand::Field(field) = &argument.operand else {
                    return Err(QueryError::at(at, "time functions take one time field"));
                };
                let mut field = field.clone();
                self.time_input(&mut field, at)?;
                Operand::TimeFn(func, field)
            }
        };
        Ok(operand.into())
    }

    pub(super) fn time_input(&self, field: &mut FieldRef, at: usize) -> Result<(), QueryError> {
        if let FieldRef::Payload { ty, .. } = field
            && *ty == FieldType::Json
        {
            *ty = FieldType::Time;
        }
        let is_bucket = matches!(field, FieldRef::Output(column)
            if matches!(column.time_function(), Some(TimeFn::Day | TimeFn::Week | TimeFn::Month)));
        let ty = types::output_type(field)?;
        if ty == FieldType::Time
            || is_bucket
            || (self.ctx.catalog.is_some() && ty == FieldType::Json)
        {
            Ok(())
        } else {
            Err(QueryError::at(at, "time functions require a time field"))
        }
    }
}
