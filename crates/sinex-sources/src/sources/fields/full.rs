use super::*;
use sinex_model::json::JsonExt;
use sinex_source_core::RecordResult;

pub(crate) fn text(row: &Map<String, Value>, name: &str) -> Result<String, RecordError> {
    row.str(name)
        .map(str::to_owned)
        .record_with(|| format!("{name} is not text: {:?}", row.get(name)))
}

pub(crate) fn int(row: &Map<String, Value>, name: &str) -> Result<i64, RecordError> {
    row.i64(name)
        .record_with(|| format!("{name} is not an integer: {:?}", row.get(name)))
}

pub(crate) fn optional_bool(row: &Map<String, Value>, name: &str) -> Option<bool> {
    row.bool(name)
}

pub(crate) fn from_unix_us(us: i64) -> Result<Timestamp, RecordError> {
    Timestamp::from_unix_ns(i128::from(us) * 1000)
        .record_with(|| format!("time {us} µs out of range"))
}

/// Microseconds since 1601-01-01 (Chromium and Windows FILETIME/10).
pub(crate) fn from_webkit_us(us: i64) -> Result<Timestamp, RecordError> {
    from_unix_us(us - WEBKIT_EPOCH_OFFSET_US)
}

/// Microseconds between 1601-01-01 and 1970-01-01.
pub(crate) const WEBKIT_EPOCH_OFFSET_US: i64 = 11_644_473_600_000_000;

pub(crate) fn from_unix_ms(ms: i64) -> Result<Timestamp, RecordError> {
    Timestamp::from_unix_ns(i128::from(ms) * 1_000_000)
        .record_with(|| format!("time {ms} ms out of range"))
}

/// The cells of one framed CSV row; a byte-order mark on the first is dropped.
pub(crate) fn csv_cells(record: &[u8]) -> Result<Vec<String>, RecordError> {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .from_reader(record);
    let row = reader
        .records()
        .next()
        .record("empty CSV record")?
        .record("CSV")?;
    let mut cells: Vec<String> = row.iter().map(str::to_owned).collect();
    if let Some(first) = cells.first_mut() {
        *first = first.trim_start_matches('\u{feff}').to_owned();
    }
    Ok(cells)
}

/// A JSON record borrowed until the drain computes its revision. Read through
/// the usual field decoders and copy only the unclaimed fields into `extra`.
pub(crate) struct BorrowedRow<'a> {
    row: &'a Map<String, Value>,
    read: Vec<&'static str>,
}

impl<'a> BorrowedRow<'a> {
    pub(crate) fn new(row: &'a Map<String, Value>) -> Self {
        Self {
            row,
            read: Vec::new(),
        }
    }

    pub(crate) fn read<T>(
        &mut self,
        name: &'static str,
        get: impl FnOnce(&'a Map<String, Value>, &'static str) -> T,
    ) -> T {
        self.omit(name);
        get(self.row, name)
    }

    /// Keep a field in the original record only.
    pub(crate) fn omit(&mut self, name: &'static str) {
        self.read.push(name);
    }

    pub(crate) fn rest(self) -> Map<String, Value> {
        extra(self.row, &self.read)
    }
}

pub(crate) struct FieldReader(Map<String, Value>);

impl FieldReader {
    pub(crate) fn new(object: Map<String, Value>) -> Self {
        Self(object)
    }

    /// Consume even null and empty values, keeping the other fields in
    /// export order. Some providers distinguish a literal null from absence.
    pub(crate) fn raw(&mut self, name: &str) -> Option<Value> {
        self.0.shift_remove(name)
    }

    /// Like fields::text, require a string but allow it to be empty.
    pub(crate) fn literal_text(&mut self, name: &str) -> Result<String, RecordError> {
        match self.raw(name) {
            Some(Value::String(s)) => Ok(s),
            other => Err(RecordError::new(format!("{name} is not text: {other:?}"))),
        }
    }

    /// Like fields::optional_text, ignore non-string values.
    pub(crate) fn optional_text(&mut self, name: &str) -> Option<String> {
        match self.raw(name) {
            Some(Value::String(s)) if !s.is_empty() => Some(s),
            _ => None,
        }
    }

    pub(crate) fn optional_bool(&mut self, name: &str) -> Option<bool> {
        self.raw(name).and_then(|v| v.as_bool())
    }

    fn take(&mut self, name: &str) -> Option<Value> {
        match self.0.remove(name) {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) if s.is_empty() => None,
            Some(v) => Some(v),
        }
    }

    pub(crate) fn text(&mut self, name: &str) -> Result<Option<String>, RecordError> {
        match self.take(name) {
            None => Ok(None),
            Some(Value::String(s)) => Ok(Some(s)),
            Some(other) => Err(RecordError::new(format!("{name} is not text: {other}"))),
        }
    }

    pub(crate) fn required_text(&mut self, name: &str) -> Result<String, RecordError> {
        self.text(name)?
            .record_with(|| format!("{name} is missing"))
    }

    pub(crate) fn int(&mut self, name: &str) -> Result<Option<i64>, RecordError> {
        match self.take(name) {
            None => Ok(None),
            Some(Value::Number(n)) if n.as_i64().is_some() => Ok(n.as_i64()),
            Some(Value::String(s)) if s.trim().parse::<i64>().is_ok() => Ok(s.trim().parse().ok()),
            Some(other) => Err(RecordError::new(format!(
                "{name} is not an integer: {other}"
            ))),
        }
    }

    pub(crate) fn unsigned(&mut self, name: &str) -> Result<Option<u64>, RecordError> {
        match self.int(name)? {
            None => Ok(None),
            Some(n) => u64::try_from(n)
                .map(Some)
                .record_with(|| format!("{name} is negative: {n}")),
        }
    }

    /// Seconds since the Unix epoch, whole or fractional, as a JSON number or
    /// text. The written decimal is read exactly, so nanosecond digits survive.
    pub(crate) fn unix_time(&mut self, name: &str) -> Result<Option<Timestamp>, RecordError> {
        match self.take(name) {
            None => Ok(None),
            Some(Value::Number(n)) => unix_seconds(&n.to_string(), name).map(Some),
            Some(Value::String(s)) => unix_seconds(s.trim(), name).map(Some),
            Some(other) => Err(RecordError::new(format!("{name} is not a time: {other}"))),
        }
    }

    /// An RFC 3339 time; a comma before the fraction (`date -Ins`) is read as a
    /// point.
    pub(crate) fn time(&mut self, name: &str) -> Result<Option<Timestamp>, RecordError> {
        self.text(name)?
            .map(|raw| rfc3339(&raw.replacen(',', ".", 1)))
            .transpose()
    }

    pub(crate) fn boolean(&mut self, name: &str) -> Result<Option<bool>, RecordError> {
        match self.take(name) {
            None => Ok(None),
            Some(Value::Bool(b)) => Ok(Some(b)),
            Some(other) => Err(RecordError::new(format!(
                "{name} is not true or false: {other}"
            ))),
        }
    }

    /// A list of strings; a missing list is empty.
    pub(crate) fn texts(&mut self, name: &str) -> Result<Vec<String>, RecordError> {
        match self.take(name) {
            None => Ok(Vec::new()),
            Some(Value::Array(items)) => items
                .into_iter()
                .map(|item| match item {
                    Value::String(s) => Ok(s),
                    other => Err(RecordError::new(format!(
                        "{name} holds a value that is not text: {other}"
                    ))),
                })
                .collect(),
            Some(other) => Err(RecordError::new(format!("{name} is not a list: {other}"))),
        }
    }

    /// Any JSON value, kept as written.
    pub(crate) fn value(&mut self, name: &str) -> Option<Value> {
        self.take(name)
    }

    /// An object, for a nested record read the same way.
    pub(crate) fn object(&mut self, name: &str) -> Result<Option<FieldReader>, RecordError> {
        match self.take(name) {
            None => Ok(None),
            Some(Value::Object(object)) => Ok(Some(FieldReader(object))),
            Some(other) => Err(RecordError::new(format!(
                "{name} is not an object: {other}"
            ))),
        }
    }

    /// The fields no read took.
    pub(crate) fn rest(self) -> Map<String, Value> {
        self.0
    }
}

/// Decimal seconds since the Unix epoch (`1731000000.123456789`, `1.7e9`),
/// rounded to the nanosecond. A JSON number Sinex parsed as a float is read
/// from its shortest spelling, which keeps the digits the source wrote.
pub(crate) fn unix_seconds(text: &str, name: &str) -> Result<Timestamp, RecordError> {
    let nanos = query_language::time::decimal_seconds(text)
        .record_with(|| format!("{name} {text} is out of range"))?;
    Timestamp::from_unix_ns(nanos).record_with(|| format!("{name} {text} is out of range"))
}

#[cfg(test)]
mod tests;
