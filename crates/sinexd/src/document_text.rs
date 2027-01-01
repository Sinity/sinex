//! Document text (`document.text`): a per-event derivation over library copies
//! and captured documents that reads each stored document's bytes and writes
//! its text, so documents are found by the same search as everything else. A
//! library copy names its bytes in the content store; a captured document's
//! bytes are its member of the directory capture that cites it. A PDF is read with the
//! local PDF reader (`pdftotext`, from Poppler) and gives one event per page;
//! text, Markdown, HTML, Word (`.docx`) and OpenDocument (`.odt`) files are
//! read here, a Word or OpenDocument file in pieces rather than decompressed
//! whole into memory. The format comes from the bytes and, for text, the
//! file's extension. Document readings without text carry a reason.
//!
//! It lives here rather than in `sinex-derivations` because it runs a local
//! tool. Without the PDF reader, PDFs are counted as failed inputs and read
//! again when a version with the reader runs.
use crate::{Error, Result};
use sinex_derivations::{Env, Input, PerEvent, Reads};
use sinex_model::event_types::documents::DocumentCaptured;
use sinex_model::event_types::library::{
    DocumentNoText, DocumentText as DocumentTextPayload, FileCopy, NoTextReason,
};
use sinex_model::{Event, EventPayload, Origin, ReadingOrder, Timestamp};
use std::process::Command;

mod extract;

/// The PDF reader's version line, or why there is none.
pub(crate) fn pdf_reader() -> Result<String> {
    let out = Command::new("pdftotext")
        .arg("-v")
        .output()
        .map_err(|e| Error::from(e).within("pdftotext is not available"))?;
    if !out.status.success() {
        return Err(Error::internal(format!(
            "pdftotext -v exited with {}",
            out.status
        )));
    }
    let text =
        String::from_utf8_lossy(&out.stdout).to_string() + &String::from_utf8_lossy(&out.stderr);
    Ok(text.lines().next().unwrap_or("pdftotext").trim().to_owned())
}

/// How long the PDF reader may take on a document of `len` bytes: a minute,
/// plus ten seconds per MiB. A reader still running after that is stuck on
/// this document, and the document counts as a failed input.
pub(crate) fn pdf_time(len: usize) -> std::time::Duration {
    std::time::Duration::from_secs(60 + 10 * (len as u64).div_ceil(1024 * 1024))
}

/// The text of each page of a PDF.
fn pdf_pages(bytes: &[u8]) -> Result<Vec<String>> {
    pdf_pages_within(bytes, pdf_time(bytes.len()), "pdftotext")
}

fn pdf_pages_within(bytes: &[u8], limit: std::time::Duration, reader: &str) -> Result<Vec<String>> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("document.pdf");
    let text_file = dir.path().join("document.txt");
    std::fs::write(&file, bytes)?;
    // At idle priority, like every reader of stored bytes. The text goes to
    // a file, so waiting never depends on draining a pipe.
    let mut child = Command::new("nice")
        .args(["-n", "19", reader, "-enc", "UTF-8"])
        .arg(&file)
        .arg(&text_file)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map_err(|e| Error::from(e).within("pdftotext"))?;
    let deadline = std::time::Instant::now() + limit;
    let status = loop {
        if let Some(status) = child
            .try_wait()
            .map_err(|e| Error::from(e).within("pdftotext"))?
        {
            break status;
        }
        if std::time::Instant::now() >= deadline {
            if let Err(error) = child.kill() {
                eprintln!("sinexd: stopping pdftotext failed: {error}");
            }
            child
                .wait()
                .map_err(|error| Error::from(error).within("reaping pdftotext"))?;
            return Err(Error::internal(format!(
                "pdftotext did not finish a {} byte PDF within {} s",
                bytes.len(),
                limit.as_secs()
            )));
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    if !status.success() {
        return Err(Error::internal(format!("pdftotext exited with {status}")));
    }
    let mut text = String::from_utf8(std::fs::read(&text_file)?).map_err(|error| {
        Error::internal(format!(
            "pdftotext returned text that is not UTF-8: {error}"
        ))
    })?;
    text.retain(|c| c != '\0');
    // Pages end with a form feed, the last one too.
    let mut pages: Vec<String> = text.split('\u{c}').map(|p| p.trim().to_owned()).collect();
    if pages.last().is_some_and(String::is_empty) {
        pages.pop();
    }
    Ok(pages)
}

pub(crate) struct DocumentText {
    /// The PDF reader's version line, when one is installed.
    pub pdf_reader: Option<String>,
}

/// What the derivation needs of an input, whichever kind it is.
struct Document {
    content: String,
    path: String,
    media_type: String,
    modified_at: Option<Timestamp>,
    /// Where its bytes are, or nothing when they were not stored.
    reads: Reads,
}

fn document(event: &Event) -> Option<Document> {
    if let Some(copy) = event.payload_as::<FileCopy>() {
        if copy.vanished_at.is_some() {
            return None;
        }
        let stored = copy.stored;
        return Some(Document {
            reads: if stored {
                Reads::Blob("content")
            } else {
                Reads::Nothing
            },
            content: copy.content,
            path: copy.path,
            media_type: copy.media_type,
            modified_at: copy.modified_at,
        });
    }
    let captured = event.payload_as::<DocumentCaptured>()?;
    // A located file's bytes stay at its path, and a removal has none.
    if captured.removed_at.is_some() {
        return None;
    }
    let stored = !captured.located;
    Some(Document {
        reads: if stored {
            Reads::Member
        } else {
            Reads::Nothing
        },
        content: captured.content?,
        path: std::path::Path::new(&captured.root)
            .join(&captured.path)
            .to_string_lossy()
            .into_owned(),
        media_type: captured.media_type?,
        modified_at: captured.modified_at,
    })
}

impl PerEvent for DocumentText {
    const NAME: &'static str = "document.text";
    /// Bump when the reading of a format changes.
    const VERSION: u32 = 8;
    const INPUTS: &'static [&'static str] = &[FileCopy::EVENT_TYPE, DocumentCaptured::EVENT_TYPE];
    const OUTPUTS: &'static [&'static str] =
        &[DocumentTextPayload::EVENT_TYPE, DocumentNoText::EVENT_TYPE];
    const READS: Reads = Reads::Blob("content");

    fn version(&self) -> u32 {
        let definition = format!(
            "{}:{}:{}",
            Self::NAME,
            Self::VERSION,
            self.pdf_reader.as_deref().unwrap_or("unavailable")
        );
        let hash = blake3::hash(definition.as_bytes());
        (u32::from_le_bytes(hash.as_bytes()[..4].try_into().expect("four bytes")) >> 2) + 1
    }

    fn reads_for(&self, event: &Event) -> Reads {
        match document(event) {
            Some(document) if extract::reads_bytes(&document.media_type, &document.path) => {
                document.reads
            }
            _ => Reads::Nothing,
        }
    }

    fn derive(
        &self,
        input: Input<'_>,
        _: &Env,
    ) -> std::result::Result<Vec<Event>, sinex_derivations::ComputationError> {
        self.read_events(input).map_err(Into::into)
    }
}

impl DocumentText {
    fn read_events(&self, input: Input<'_>) -> Result<Vec<Event>> {
        let source_event = input.event;
        let Some(document) = document(source_event) else {
            return Ok(Vec::new());
        };
        let record = serde_json::to_string(&(
            &source_event.source,
            &source_event.event_type,
            sinex_model::record::identity(source_event),
        ))
        .expect("record identity serializes");
        let no_text = |reason| {
            let payload = DocumentNoText {
                record: record.clone(),
                reason,
                modified_at: document.modified_at,
            };
            Ok(vec![Self::output(source_event, &payload)?])
        };
        let media = sinex_sources::sources::library::media_type_for_path(
            &document.media_type,
            &document.path,
        );
        if sinex_sources::sources::library::is_structured(media) {
            return no_text(NoTextReason::StructuredData);
        }
        if !extract::reads_bytes(media, &document.path) {
            return Ok(Vec::new());
        }
        if document.reads == Reads::Nothing {
            return no_text(NoTextReason::Located);
        }
        let bytes = input
            .bytes
            .ok_or_else(|| Error::internal("the stored document's bytes were not read"))?;
        let Some(format) = extract::format(media, &document.path, bytes)? else {
            return no_text(NoTextReason::UnsupportedArchive);
        };
        let (reader, parts): (String, Vec<(u64, Option<String>, String)>) = match format {
            extract::Format::Pdf => {
                let reader = self.pdf_reader.clone().ok_or_else(|| {
                    Error::not_configured("a PDF needs pdftotext, which is not installed")
                })?;
                let pages = pdf_pages(bytes)?;
                (
                    reader,
                    pages
                        .into_iter()
                        .enumerate()
                        .map(|(i, text)| {
                            (
                                u64::try_from(i + 1).expect("page count fits u64"),
                                None,
                                text,
                            )
                        })
                        .collect(),
                )
            }
            other => {
                let (title, text) = extract::text(other, bytes)?;
                ("sinexd".to_owned(), vec![(0, title, text)])
            }
        };
        if parts.iter().all(|(_, _, text)| text.is_empty()) {
            return no_text(if format == extract::Format::Pdf {
                NoTextReason::NoExtractablePdfText
            } else {
                NoTextReason::Empty
            });
        }
        parts
            .into_iter()
            .filter(|(_, _, text)| !text.is_empty())
            .map(|(part, title, text)| {
                let payload = DocumentTextPayload {
                    record: record.clone(),
                    content: document.content.clone(),
                    path: document.path.clone(),
                    format: format.name().to_owned(),
                    part,
                    title,
                    text,
                    reader: reader.clone(),
                    modified_at: document.modified_at,
                };
                Self::output(source_event, &payload)
            })
            .collect()
    }

    fn output<P: EventPayload>(source_event: &Event, payload: &P) -> Result<Event> {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&serde_json::to_vec(payload).expect("payloads serialize"));
        hasher.update(source_event.id.0.as_bytes());
        Event::build(
            payload,
            Self::NAME,
            Origin::Derived {
                parents: vec![source_event.id],
            },
            // The runner sets the reading order from the version and
            // the input's commit position.
            ReadingOrder(0),
            *hasher.finalize().as_bytes(),
            // A document's text is as private as the document.
            source_event.class,
        )
        .map_err(Error::from)
    }
}

#[cfg(test)]
pub(crate) mod tests;
