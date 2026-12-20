//! A D-Bus packet as stored in LINKTYPE_DBUS. Offsets are relative to the
//! original packet, even inside an array. No descriptor is reconstructed.
//! See <https://dbus.freedesktop.org/doc/dbus-specification.html#message-protocol>.
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

mod signature;
use signature::Type;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Header {
    pub message_type: u8,
    pub endianness: char,
    pub protocol_version: u8,
    pub flags: u8,
    pub serial: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_serial: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interface: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_name: Option<String>,
    pub unix_fds: u32,
}

#[derive(Debug)]
pub struct Message {
    pub header: Header,
    /// Transient arguments for typed readings only. Variants are transparent,
    /// string-key dictionaries are objects, and structs are arrays.
    pub args: Result<Vec<Value>, DecodeError>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DecodeError {
    #[error("{0}")]
    Wire(&'static str),
    #[error("invalid UTF-8: {0}")]
    Utf8(#[from] std::str::Utf8Error),
}

impl DecodeError {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Wire(kind) => kind,
            Self::Utf8(_) => "invalid_utf8",
        }
    }
}

const TRUNCATED: DecodeError = DecodeError::Wire("truncated");
const HEADER: DecodeError = DecodeError::Wire("invalid_header");
const SIGNATURE: DecodeError = DecodeError::Wire("invalid_signature");
const LENGTH: DecodeError = DecodeError::Wire("invalid_length");

/// Inspect a packet's routing fields without expanding its body.
pub fn decode_header(packet: &[u8]) -> Result<Header, DecodeError> {
    envelope(packet).map(|(header, _, _)| header)
}

/// A body error does not discard the message's routing and correlation facts.
pub fn decode(packet: &[u8]) -> Result<Message, DecodeError> {
    decode_selected(packet, |_| true)
}

/// Validate every argument, but keep the arguments only for messages selected
/// by the caller. A valid unselected body yields an empty vector. This lets
/// stream parsers read ownership changes without expanding unrelated arrays.
pub fn decode_selected(
    packet: &[u8],
    select: impl FnOnce(&Header) -> bool,
) -> Result<Message, DecodeError> {
    let (header, mut body, length) = envelope(packet)?;
    body.keep = select(&header);
    let args = (|| {
        if body.remaining() != length {
            return Err(LENGTH);
        }
        let types = signature::parse(header.signature.as_deref().unwrap_or(""))?;
        let mut args = Vec::new();
        for ty in &types {
            let value = body.value(ty, 0)?;
            if body.keep {
                args.push(value);
            }
        }
        if body.remaining() != 0 {
            return Err(LENGTH);
        }
        Ok(args)
    })();
    Ok(Message { header, args })
}

fn envelope(packet: &[u8]) -> Result<(Header, Reader<'_>, usize), DecodeError> {
    let little = match packet.first() {
        Some(b'l') => true,
        Some(b'B') => false,
        Some(_) => return Err(DecodeError::Wire("invalid_endianness")),
        None => return Err(TRUNCATED),
    };
    let mut wire = Reader {
        bytes: packet,
        pos: 0,
        little,
        fds: None,
        keep: false,
    };
    let [order, message_type, flags, protocol_version] = wire.fixed::<4>()?;
    let length = wire.u32()? as usize;
    let serial = wire.u32()?;
    if protocol_version != 1 || serial == 0 || message_type == 0 {
        return Err(HEADER);
    }
    let mut header = Header {
        endianness: order.into(),
        protocol_version,
        message_type,
        flags,
        serial,
        reply_serial: None,
        sender: None,
        destination: None,
        path: None,
        interface: None,
        member: None,
        signature: None,
        error_name: None,
        unix_fds: 0,
    };
    let mut fields = wire.array(8)?;
    let mut seen = [false; 256];
    while fields.remaining() != 0 {
        fields.align(8)?;
        let code = fields.byte()?;
        if code == 0 || std::mem::replace(&mut seen[usize::from(code)], true) {
            return Err(HEADER);
        }
        let ty = fields.text(true)?;
        match (code, ty) {
            (1, "o") => header.path = Some(fields.path()?.into()),
            (2, "s") => header.interface = Some(fields.text(false)?.into()),
            (3, "s") => header.member = Some(fields.text(false)?.into()),
            (4, "s") => header.error_name = Some(fields.text(false)?.into()),
            (5, "u") => header.reply_serial = Some(fields.u32()?),
            (6, "s") => header.destination = Some(fields.text(false)?.into()),
            (7, "s") => header.sender = Some(fields.text(false)?.into()),
            (8, "g") => header.signature = Some(fields.text(true)?.into()),
            (9, "u") => header.unix_fds = fields.u32()?,
            (1..=9, _) => return Err(HEADER),
            _ => {
                // Future fields occupy exactly one typed variant.
                fields.value(&signature::single(ty)?, 0)?;
            }
        }
    }
    let required = match message_type {
        1 => header.path.is_some() && header.member.is_some(),
        2 => header.reply_serial.is_some(),
        3 => header.reply_serial.is_some() && header.error_name.is_some(),
        4 => header.path.is_some() && header.member.is_some() && header.interface.is_some(),
        _ => true,
    };
    if !required || header.reply_serial == Some(0) {
        return Err(HEADER);
    }
    wire.align(8)?;
    wire.fds = Some(header.unix_fds);
    Ok((header, wire, length))
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
    little: bool,
    fds: Option<u32>,
    keep: bool,
}

impl<'a> Reader<'a> {
    fn remaining(&self) -> usize {
        self.bytes.len() - self.pos
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], DecodeError> {
        let end = self.pos.checked_add(len).ok_or(LENGTH)?;
        let bytes = self.bytes.get(self.pos..end).ok_or(TRUNCATED)?;
        self.pos = end;
        Ok(bytes)
    }

    fn align(&mut self, alignment: usize) -> Result<(), DecodeError> {
        let pad = self.pos.wrapping_neg() & (alignment - 1);
        if self.take(pad)?.iter().any(|b| *b != 0) {
            return Err(DecodeError::Wire("invalid_padding"));
        }
        Ok(())
    }

    fn fixed<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        self.align(N)?;
        let mut value = [0; N];
        value.copy_from_slice(self.take(N)?);
        Ok(value)
    }

    fn byte(&mut self) -> Result<u8, DecodeError> {
        Ok(self.fixed::<1>()?[0])
    }

    fn u32(&mut self) -> Result<u32, DecodeError> {
        let data = self.fixed()?;
        Ok(if self.little {
            u32::from_le_bytes(data)
        } else {
            u32::from_be_bytes(data)
        })
    }

    fn text(&mut self, short: bool) -> Result<&'a str, DecodeError> {
        let len = if short {
            self.byte()? as usize
        } else {
            self.u32()? as usize
        };
        let data = self.take(len)?;
        if self.byte()? != 0 || data.contains(&0) {
            return Err(DecodeError::Wire("invalid_string"));
        }
        Ok(std::str::from_utf8(data)?)
    }

    fn path(&mut self) -> Result<&'a str, DecodeError> {
        let path = self.text(false)?;
        if path == "/"
            || path.strip_prefix('/').is_some_and(|tail| {
                tail.split('/').all(|s| {
                    !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                })
            })
        {
            Ok(path)
        } else {
            Err(DecodeError::Wire("invalid_object_path"))
        }
    }

    fn array(&mut self, alignment: usize) -> Result<Self, DecodeError> {
        let length = self.u32()? as usize;
        self.align(alignment)?;
        let pos = self.pos;
        self.take(length)?;
        Ok(Self {
            bytes: &self.bytes[..self.pos],
            pos,
            ..*self
        })
    }

    fn value(&mut self, ty: &Type, depth: usize) -> Result<Value, DecodeError> {
        // Variant signatures can introduce new containers at runtime.
        if depth > 64 {
            return Err(DecodeError::Wire("nesting_depth"));
        }
        Ok(match ty {
            Type::Basic(b'y') => self.byte()?.into(),
            Type::Basic(b'b') => match self.u32()? {
                0 => false.into(),
                1 => true.into(),
                _ => return Err(DecodeError::Wire("invalid_boolean")),
            },
            Type::Basic(b'n' | b'q') => {
                let bytes = self.fixed()?;
                let n = if self.little {
                    u16::from_le_bytes(bytes)
                } else {
                    u16::from_be_bytes(bytes)
                };
                if matches!(ty, Type::Basic(b'n')) {
                    (n as i16).into()
                } else {
                    n.into()
                }
            }
            Type::Basic(b'i') => (self.u32()? as i32).into(),
            Type::Basic(b'u') => self.u32()?.into(),
            Type::Basic(b'h') => {
                let index = self.u32()?;
                if self.fds.is_some_and(|count| index >= count) {
                    return Err(DecodeError::Wire("invalid_fd_index"));
                }
                index.into()
            }
            Type::Basic(b'x' | b't' | b'd') => {
                let bytes = self.fixed()?;
                let n = if self.little {
                    u64::from_le_bytes(bytes)
                } else {
                    u64::from_be_bytes(bytes)
                };
                match ty {
                    Type::Basic(b'x') => (n as i64).into(),
                    Type::Basic(b'd') => serde_json::Number::from_f64(f64::from_bits(n))
                        .ok_or(DecodeError::Wire("non_finite_double"))?
                        .into(),
                    _ => n.into(),
                }
            }
            Type::Basic(b'o') => self.path()?.into(),
            Type::Basic(b's') => self.text(false)?.into(),
            Type::Basic(b'g') => {
                let sig = self.text(true)?;
                signature::parse(sig)?;
                sig.into()
            }
            Type::Basic(b'v') => {
                let inner = signature::single(self.text(true)?)?;
                self.value(&inner, depth + 1)?
            }
            Type::Basic(_) => return Err(SIGNATURE),
            Type::Struct(fields) => {
                self.align(8)?;
                Value::Array(
                    fields
                        .iter()
                        .map(|field| self.value(field, depth + 1))
                        .collect::<Result<_, _>>()?,
                )
            }
            Type::Array(inner) => {
                let mut array = self.array(inner.alignment())?;
                if !self.keep
                    && matches!(
                        **inner,
                        Type::Basic(b'y' | b'n' | b'q' | b'i' | b'u' | b'x' | b't')
                    )
                {
                    // Every bit pattern is valid for these fixed-width types.
                    if !array.remaining().is_multiple_of(inner.alignment()) {
                        return Err(LENGTH);
                    }
                    return Ok(Value::Null);
                }
                let mut values = Vec::new();
                while array.remaining() != 0 {
                    let value = array.value(inner, depth + 1)?;
                    if self.keep {
                        values.push(value);
                    }
                }
                Value::Array(values)
            }
            Type::Dict(key, val) => {
                let mut array = self.array(8)?;
                let mut entries = serde_json::Map::new();
                while array.remaining() != 0 {
                    array.align(8)?;
                    let key = match array.value(key, depth + 2)? {
                        Value::String(s) => s,
                        other => other.to_string(),
                    };
                    let value = array.value(val, depth + 2)?;
                    let retained = if self.keep { value } else { Value::Null };
                    if entries.insert(key, retained).is_some() {
                        return Err(DecodeError::Wire("duplicate_dict_key"));
                    }
                }
                if self.keep {
                    Value::Object(entries)
                } else {
                    Value::Null
                }
            }
        })
    }
}

#[cfg(test)]
mod tests;
