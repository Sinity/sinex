//! Outlook mail exports: `.pst` stores and the CSV exports Outlook writes in
//! the system's ANSI code page (Windows-1250 on a Polish system).
//!
//! No maintained Rust reader understands PST, so a store is staged first:
//! `readpst` (libpst) converts each folder to an mbox file, and those files are
//! read like any mbox export, as the source `communication.outlook`. Sinex
//! stores the original PST and converter version before admitting converted
//! material, whose manifest cites that acquisition. Folder readers share a private
//! conversion directory until the last reader closes; bindings identify the
//! original PST and folder. The
//! original file is unchanged.
//!
//! The CSV export carries no message ID and no date, only the people, subject,
//! body and a few Outlook fields. Each row is identified by its record
//! location; the same message in the PST is a separate record, and with no
//! Message-ID mail fusion never joins the two. The header is the first row of
//! each file or archive member and nothing else: a later row whose first
//! cell is the header's label is a message with that subject. The header is
//! carried with the member it belongs to, across the member's parts.
use crate::sources::{fields, mail};
use sinex_model::Class;
use sinex_model::event_types::communication::MailMessage;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::export_archive::{ExportArchive, Framing, PART_BYTES, frame_mbox};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Framer, Parser, RecordError, Stateless, binding};
use std::path::PathBuf;

pub const PST: SourceSpec = SourceSpec {
    name: "communication.outlook",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "mail recall and correspondence history",
    parser: "rfc5322-mail",
    parser_version: 4,
    event_types: &["mail.message"],
    framer: Framer::export(frame_mbox, Framing::Mbox),
    ..SourceSpec::of_class(Class::Guarded)
};

pub const CSV: SourceSpec = SourceSpec {
    name: "communication.outlook-csv",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "mail recall and correspondence history",
    parser: "outlook-csv",
    parser_version: 5,
    event_types: &["mail.message"],
    framer: Framer::export(frame_csv, Framing::Csv),
    ..SourceSpec::of_class(Class::Guarded)
};

mod staging;

pub fn pst_driver(mbox: PathBuf, host: String) -> ExportArchive {
    mail::mbox_driver(mbox, host)
}

pub struct CsvParser;

/// The column the reader needs every export to have: the subject.
const SUBJECT: &str = "Temat";

/// The header of the member being read: the cells of its first row.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Header {
    /// The file or archive member the header belongs to.
    member: Option<String>,
    cells: Vec<String>,
}

impl Parser for CsvParser {
    type Record<'a> = &'a [u8];
    type Carry = Header;
    type Payload = MailMessage;

    fn parse(
        &self,
        record: &&[u8],
        header: &Header,
        context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<(Vec<MailMessage>, Header), RecordError> {
        let (decoded, _, _) = encoding_rs::WINDOWS_1250.decode(record);
        let cells = fields::csv_cells(decoded.as_bytes())?;
        let member = context.path().map(str::to_owned);
        if header.member != member || header.cells.is_empty() {
            // The first row of a member is its header, whatever follows.
            if !cells.iter().any(|cell| cell == SUBJECT) {
                return Err(RecordError::new(format!(
                    "the first row is not an Outlook header: it has no {SUBJECT} column"
                )));
            }
            return Ok((vec![], Header { member, cells }));
        }
        let header_cells = &header.cells;
        let column = |name: &str| {
            header_cells
                .iter()
                .position(|h| h == name)
                .and_then(|i| cells.get(i))
                .map(|c| c.trim())
                .filter(|c| !c.is_empty())
        };
        let people = |kind: &str| -> Vec<String> {
            let names = column(&format!("{kind}: (imię/nazwisko)"));
            let addresses = column(&format!("{kind}: (adres)"));
            let names: Vec<&str> = names.map(|n| n.split(';').collect()).unwrap_or_default();
            let addresses: Vec<&str> = addresses
                .map(|a| a.split(';').collect())
                .unwrap_or_default();
            (0..names.len().max(addresses.len()))
                .map(|i| {
                    let n = names.get(i).map(|s| s.trim()).unwrap_or("");
                    let a = addresses.get(i).map(|s| s.trim()).unwrap_or("");
                    match (n.is_empty(), a.is_empty()) {
                        (false, false) if n != a => format!("{n} <{a}>"),
                        (_, false) => a.to_owned(),
                        _ => n.to_owned(),
                    }
                })
                .filter(|p| !p.is_empty())
                .collect()
        };
        let cc = people("DW");
        let bcc = people("UDW");
        let labels = column("Kategorie")
            .map(|c| c.split(';').map(|l| l.trim().to_owned()).collect())
            .unwrap_or_default();
        Ok((
            vec![MailMessage {
                account: None,
                message_id: None,
                native_id: None,
                date: None,
                from: people("Od"),
                to: people("Do"),
                cc,
                bcc,
                subject: column("Temat").map(str::to_owned),
                in_reply_to: None,
                references: vec![],
                labels,
                thread_id: None,
                flags: vec![],
                text: column("Treść").map(str::to_owned),
                html_only: false,
                attachments: vec![],
                size: record.len() as u64,
            }],
            header.clone(),
        ))
    }
}

pub fn frame_csv(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    Framing::Csv.frame(bytes, true)
}

pub fn csv_driver(path: PathBuf, host: String) -> ExportArchive {
    ExportArchive {
        path,
        host,
        select: |m| m.to_ascii_lowercase().ends_with(".csv"),
        framing: Framing::Csv,
        part_bytes: PART_BYTES,
    }
}

super::input_format! {
    /// `stage --parser outlook PATH`: each `.pst` under PATH, converted with `readpst`
    /// to one mbox per folder, each folder its own stable binding of the PST.
    pub FORMAT = "outlook" {
    specs: [PST],
    parser: |_b| Stateless(mail::MailParser),
    discovery: DiscoverySpec::system(&[Location::new("input", "outlook")]),
    plan: |i, s| staging::plan(i, s),
    reader: |b| staging::reader(b),
} }

super::input_format! {
    /// `stage --parser outlook-csv PATH`: each Outlook CSV export under PATH.
    pub CSV_FORMAT = "outlook-csv" {
    specs: [CSV],
    parser: |_b| CsvParser,
    discovery: DiscoverySpec::system(&[Location::new("input", "outlook-csv")]),
    plan: |input, settings| {
        Ok(binding::per_file(&CSV, input, settings, true, |p| {
            p.extension().is_some_and(|e| e.eq_ignore_ascii_case("csv"))
        }))
    },
    reader: shared(csv_driver),
} }

#[cfg(test)]
mod tests;
