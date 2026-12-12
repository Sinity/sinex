//! SQL operand types, including calendar labels and set-valued columns.
use super::*;
pub(super) fn output_type(field: &FieldRef) -> Result<FieldType, QueryError> {
    match field {
        FieldRef::BuiltIn(field) => Ok(field.field_type()),
        FieldRef::Field(field) => Ok(field.ty),
        FieldRef::Payload { ty, .. } => Ok(*ty),
        FieldRef::Output(column) => Ok(column.field_type()),
    }
}

pub(crate) fn operand_type(mut value: &Operand) -> Result<FieldType, QueryError> {
    loop {
        return Ok(match value {
            Operand::Field(field) => output_type(field)?,
            Operand::TimeFn(TimeFn::Hour | TimeFn::Year, _) | Operand::Length(_) => {
                FieldType::Integer
            }
            Operand::TimeFn(_, _) => FieldType::Text,
            Operand::Literal { kind, .. } | Operand::Arithmetic { kind, .. } => physical_kind(kind),
            Operand::Absolute(value)
                if matches!(
                    &**value,
                    Operand::Literal {
                        value: Value::Unknown,
                        ..
                    }
                ) =>
            {
                FieldType::Number
            }
            Operand::CaseEqual { value: input, .. }
            | Operand::Absolute(input)
            | Operand::Named { operand: input, .. } => {
                value = input;
                continue;
            }
            Operand::Glob { .. } => FieldType::Bool,
            Operand::Text(_) => FieldType::Text,
        });
    }
}
