//! Parse types independently of the data so even empty arrays have a
//! checked element type and a known alignment.
use super::{DecodeError, SIGNATURE};

pub(super) enum Type {
    Basic(u8),
    Struct(Vec<Type>),
    Array(Box<Type>),
    Dict(Box<Type>, Box<Type>),
}

impl Type {
    pub(super) fn alignment(&self) -> usize {
        match self {
            Self::Basic(b'y' | b'g' | b'v') => 1,
            Self::Basic(b'n' | b'q') => 2,
            Self::Basic(b'x' | b't' | b'd') | Self::Struct(_) => 8,
            _ => 4,
        }
    }
}

pub(super) fn parse(signature: &str) -> Result<Vec<Type>, DecodeError> {
    let mut bytes = signature.as_bytes().iter().copied().peekable();
    let mut types = Vec::new();
    while bytes.peek().is_some() {
        types.push(one(&mut bytes, 0, 0)?);
    }
    Ok(types)
}

pub(super) fn single(signature: &str) -> Result<Type, DecodeError> {
    let mut bytes = signature.as_bytes().iter().copied().peekable();
    let ty = one(&mut bytes, 0, 0)?;
    if bytes.next().is_some() {
        return Err(SIGNATURE);
    }
    Ok(ty)
}

fn one(
    bytes: &mut std::iter::Peekable<impl Iterator<Item = u8>>,
    arrays: u8,
    structs: u8,
) -> Result<Type, DecodeError> {
    match bytes.next().ok_or(SIGNATURE)? {
        b'a' if arrays < 32 => {
            if bytes.next_if_eq(&b'{').is_some() {
                if structs == 32 {
                    return Err(SIGNATURE);
                }
                let key = one(bytes, arrays + 1, structs + 1)?;
                if !matches!(key, Type::Basic(code) if code != b'v') {
                    return Err(SIGNATURE);
                }
                let val = one(bytes, arrays + 1, structs + 1)?;
                if bytes.next() != Some(b'}') {
                    return Err(SIGNATURE);
                }
                Ok(Type::Dict(Box::new(key), Box::new(val)))
            } else {
                Ok(Type::Array(Box::new(one(bytes, arrays + 1, structs)?)))
            }
        }
        b'(' if structs < 32 => {
            let mut fields = Vec::new();
            loop {
                fields.push(one(bytes, arrays, structs + 1)?);
                if bytes.next_if_eq(&b')').is_some() {
                    return Ok(Type::Struct(fields));
                }
            }
        }
        code if b"ybnqiuxtdhsogv".contains(&code) => Ok(Type::Basic(code)),
        _ => Err(SIGNATURE),
    }
}
