//! Printing results for a terminal: answers as aligned tables with local
//! times, records and traces. `--json` prints the
//! result as it came.
use serde_json::Value;
use std::fmt::Write;
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

pub(crate) fn emit(text: &str) {
    sinex_commands::emit("sinexctl", text);
}

/// Widest a cell is shown; longer values end in `…`. Presentation only: the
/// row is whole in `--json`.
const CELL: usize = 60;

pub(crate) struct Local {
    zone: jiff::tz::TimeZone,
    zone_name: String,
}

impl Local {
    pub(crate) fn new(zone_name: Option<&str>) -> Self {
        let (zone, zone_name) = zone_name
            .and_then(|name| {
                jiff::tz::TimeZone::get(name)
                    .ok()
                    .map(|zone| (zone, name.to_owned()))
            })
            .unwrap_or_else(|| (jiff::tz::TimeZone::UTC, "UTC".to_owned()));
        Self { zone, zone_name }
    }

    /// An instant in the answer's zone, with its UTC offset; other text unchanged.
    fn time(&self, s: &str) -> Option<String> {
        if s.len() < 20 || !s.as_bytes()[..4].iter().all(u8::is_ascii_digit) {
            return None;
        }
        let ts: jiff::Timestamp = s.parse().ok()?;
        Some(
            ts.to_zoned(self.zone.clone())
                .strftime("%Y-%m-%d %H:%M:%S%:z")
                .to_string(),
        )
    }
}

fn cell(local: &Local, v: &Value) -> String {
    let text = match v {
        Value::Null => "—".to_string(),
        Value::String(s) => local.time(s).unwrap_or_else(|| s.clone()),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        other => other.to_string(),
    };
    let mut flat: String = text
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let mut width = 0;
    let mut cut = None;
    for (offset, cluster) in flat.grapheme_indices(true) {
        width += cluster.width();
        if width >= CELL && cut.is_none() {
            cut = Some(offset);
        }
        if width > CELL {
            flat.truncate(cut.expect("crossed the display limit"));
            flat.push('…');
            break;
        }
    }
    flat
}

/// Rows as an aligned table.
pub(crate) fn table(columns: &[String], rows: &[Value], local: &Local) -> String {
    let cells: Vec<Vec<String>> = rows
        .iter()
        .map(|r| columns.iter().map(|c| cell(local, &r[c])).collect())
        .collect();
    let widths: Vec<usize> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            cells
                .iter()
                .map(|r| r[i].width())
                .chain([c.width()])
                .max()
                .unwrap_or(0)
        })
        .collect();
    let mut out = String::new();
    let line = |out: &mut String, items: &[String]| {
        let mut padding = 0;
        for (s, width) in items.iter().zip(&widths) {
            out.extend(std::iter::repeat_n(' ', padding));
            out.push_str(s);
            padding = width - s.width() + 2;
        }
        out.push('\n');
    };
    line(&mut out, columns);
    for r in &cells {
        line(&mut out, r);
    }
    out
}

/// Only replace an envelope when a single read accounts for its result.
pub(crate) fn selection(
    rows: &sinex_protocol::rows::RowsReply,
) -> Result<Option<String>, serde_json::Error> {
    if rows.steps.is_empty() {
        if let Some(page) = &rows.population {
            return Ok(Some(answer(
                &serde_json::to_value(page)?,
                &Local::new(Some(&page.resolved.zone)),
            )));
        }
    } else if let Some(pack) = rows.recall_text() {
        return Ok(Some(pack.to_owned()));
    } else if let Some(records) = sinex_commands::records_text(rows) {
        return Ok(Some(records));
    }
    rows.trace_text()
}

/// The reading, rows and counts. The envelope supplies ready continuations.
pub(crate) fn answer(result: &Value, local: &Local) -> String {
    let mut out = String::new();
    if let Some(r) = result["read_as"].as_str() {
        writeln!(out, "# {r}").expect("writing to a String");
    }
    let rows = result["rows"].as_array().map_or(&[][..], Vec::as_slice);
    let columns: Vec<String> = match result["columns"].as_array() {
        Some(c) if !c.is_empty() => c
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect(),
        _ => rows
            .first()
            .and_then(Value::as_object)
            .map(|o| o.keys().cloned().collect())
            .unwrap_or_default(),
    };
    if !rows.is_empty() {
        out.push_str(&table(&columns, rows, local));
    }
    let shown = rows.len();
    if let Some(total) = result["total"].as_u64() {
        let suffix = if result["total_exact"] == false {
            "+"
        } else {
            ""
        };
        write!(out, "{shown} of {total}{suffix} rows")
    } else {
        let noun = if shown == 1 { "row" } else { "rows" };
        write!(out, "{shown} {noun} shown")
    }
    .expect("writing to a String");
    writeln!(out, "; times in {}", local.zone_name).expect("writing to a String");
    coverage(&mut out, &result["coverage"]);
    out
}

/// The coverage facet as lines: each source with something captured, known
/// empty or a recorded gap on its own line, every source with nothing known
/// in one.
fn coverage(out: &mut String, facet: &Value) {
    let Some(sources) = facet["sources"].as_array() else {
        return;
    };
    let mut unknown = Vec::new();
    for source in sources {
        let name = source["source"].as_str().unwrap_or_default();
        let hours = |field: &str| source[field].as_u64().unwrap_or(0);
        let gaps = source["gaps"].as_array().cloned().unwrap_or_default();
        if hours("captured_hours") == 0 && hours("empty_hours") == 0 && gaps.is_empty() {
            unknown.push(name);
            continue;
        }
        write!(
            out,
            "coverage {name}: {} of {} UTC hours captured, {} empty, {} gap, {} unknown",
            hours("captured_hours"),
            hours("hours"),
            hours("empty_hours"),
            hours("gap_hours"),
            hours("unknown_hours"),
        )
        .expect("writing to a String");
        for gap in &gaps {
            let bound = |field: &str| gap[field].as_str().unwrap_or("unknown").to_owned();
            write!(
                out,
                "; gap {}..{} {}",
                bound("from"),
                bound("to"),
                gap["reason"].as_str().unwrap_or_default()
            )
            .expect("writing to a String");
        }
        out.push('\n');
    }
    if !unknown.is_empty() {
        writeln!(out, "coverage unknown: {}", unknown.join(", ")).expect("writing to a String");
    }
    if facet["lower_bound"] == true {
        out.push_str(
            "counts over this span are lower bounds: not every source is known live throughout\n",
        );
    }
}

#[cfg(test)]
mod tests;
