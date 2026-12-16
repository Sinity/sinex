//! Apply only confirmed editor operations from a selected ordinary field.
//! A snapshot establishes the initial text. A paste needs the actual inserted
//! value and its citation, not the last clipboard offer from another window.
use sinex_model::Timestamp;
use std::ops::Range;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Field {
    Ordinary,
    Sensitive,
    Unknown,
}

pub enum Edit<'a, C> {
    Snapshot(&'a str),
    /// Confirmed UTF-8 byte range in the current document. An empty range moves the caret.
    Select(Range<usize>),
    /// Committed replacement of the selected text. The empty string deletes it.
    Insert(&'a str),
    Paste(Option<(&'a str, C)>),
    /// Missing coverage, uncertain focus on the selected editor, composition,
    /// or a movement whose result is unknown.
    Uncertain,
}

pub struct EditRecord<'a, C> {
    pub at: Timestamp,
    pub editor: &'a str,
    pub field: Field,
    pub citation: C,
    pub edit: Edit<'a, C>,
}

/// One contiguous reconstruction with the evidence needed to reconstruct it.
/// If interrupted, the text is the last established version before the
/// cited ambiguity. It cannot be presented as the final draft.
#[derive(Debug, PartialEq, Eq)]
pub struct Draft<C> {
    text: String,
    pub coverage: Range<Timestamp>,
    pub evidence: Vec<C>,
    pub uncertain: Option<C>,
}

impl<C> Draft<C> {
    pub fn text(&self) -> &str {
        &self.text
    }
}

/// Edit records are in record order. The caller supplies an explicit selected
/// editor identity and reports any gaps as uncertain operations. A snapshot
/// alone establishes no caret position.
pub fn recover<C: Clone>(
    editor: &str,
    window: Range<Timestamp>,
    edits: &[EditRecord<'_, C>],
) -> Option<Draft<C>> {
    if editor.trim().is_empty() {
        return None;
    }
    let mut edits = edits
        .iter()
        .filter(|row| row.editor == editor && window.contains(&row.at));
    let (first, text) = edits.find_map(|row| match (&row.field, &row.edit) {
        (Field::Ordinary, Edit::Snapshot(text)) => Some((row, *text)),
        _ => None,
    })?;
    let mut current = Draft {
        text: text.into(),
        evidence: vec![first.citation.clone()],
        coverage: first.at..window.end,
        uncertain: None,
    };
    let mut selection = None;
    for row in edits {
        if row.field != Field::Ordinary {
            current.uncertain = Some(row.citation.clone());
            current.coverage.end = row.at;
            break;
        }
        match &row.edit {
            Edit::Snapshot(text) if current.text == *text => {
                current.evidence.push(row.citation.clone());
                selection = None;
            }
            Edit::Select(range) if current.text.get(range.clone()).is_some() => {
                selection = Some(range.clone());
                current.evidence.push(row.citation.clone());
            }
            Edit::Insert(text) | Edit::Paste(Some((text, _))) if selection.is_some() => {
                let range = selection.take().expect("selected range");
                let cursor = range.start + text.len();
                current.text.replace_range(range, text);
                selection = Some(cursor..cursor);
                current.evidence.push(row.citation.clone());
                if let Edit::Paste(Some((_, source))) = &row.edit {
                    current.evidence.push(source.clone());
                }
            }
            _ => {
                current.uncertain = Some(row.citation.clone());
                current.coverage.end = row.at;
                break;
            }
        }
    }
    Some(current)
}

#[cfg(test)]
mod tests;
