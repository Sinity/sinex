//! Physical columns and operand types.
use super::*;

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
        use syntax::Expression as E;
        query_language::depth::deeper(|| match syntax {
            E::Field { name } => Ok(Operand::Field(self.resolve(name, rows, at)?)),
            E::Value { value } => self.literal(value, at),
            E::Arithmetic {
                operator,
                left,
                right,
            } => {
                let left = Box::new(self.operand(left, rows, at)?);
                let right = Box::new(self.operand(right, rows, at)?);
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
                    left,
                    right,
                    kind,
                })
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
    ) -> Result<Operand, QueryError> {
        use FieldType as F;
        let mut args = arguments.iter().map(|arg| self.operand(arg, rows, at));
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
                Operand::Text(Box::new(arg))
            }
            "abs" => {
                let arg = next()?;
                if !matches!(
                    &arg,
                    Operand::Literal {
                        value: Value::Unknown,
                        ..
                    }
                ) && !matches!(arg.field_type()?, F::Integer | F::Number)
                {
                    return Err(QueryError::at(
                        at,
                        "abs requires a number, money or duration",
                    ));
                }
                Operand::Absolute(Box::new(arg))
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
                Operand::Length(Box::new(arg))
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
                    left: Box::new(left),
                    right: Box::new(right),
                }
            }
            "case_eq" => {
                let left = next()?;
                let right = match arguments.get(1) {
                    Some(syntax::Expression::Value { value }) => {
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
                    _ => next()?,
                };
                if matches!(arguments.get(1), Some(syntax::Expression::Value { .. })) {
                    // The literal above was encoded against the first argument.
                    args.next();
                }
                let value = args
                    .next()
                    .ok_or_else(|| QueryError::at(at, "missing function argument"))??;
                Operand::CaseEqual {
                    left: Box::new(left),
                    right: Box::new(right),
                    value: Box::new(value),
                }
            }
            _ => {
                let func = TimeFn::from_name(name)
                    .ok_or_else(|| QueryError::not_built(at, format!("{name}() is not built")))?;
                // Operand is a physical SQL field reference for calendar preparation.
                let argument = next()?;
                let Operand::Field(field) = &argument else {
                    return Err(QueryError::at(at, "time functions take one time field"));
                };
                let mut field = field.clone();
                self.time_input(&mut field, at)?;
                Operand::TimeFn(func, field)
            }
        };
        Ok(operand)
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
