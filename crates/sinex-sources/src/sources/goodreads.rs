//! Goodreads library export (`library_export.csv`), on `ExportArchive`. Each
//! book gives `book.status` with action `shelved` (`Date Added`) and, when read,
//! `read` (`Date Read`); both are days, read as the start of that day in the
//! binding's zone. ISBNs come wrapped as `="…"`, and an
//! unrated book has rating 0.
use crate::sources::fields;
use sinex_model::Class;
use sinex_model::event_types::media::BookStatus;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::export_archive::{ExportArchive, Framing, PART_BYTES};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Framer, Parser, RecordError, RecordResult};
use std::path::PathBuf;

pub const SPEC: SourceSpec = SourceSpec {
    name: "reading.goodreads",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "books shelved and read, for long-horizon interest",
    parser: "goodreads-library",
    parser_version: 2,
    event_types: &["book.status"],
    framer: Framer::export(frame, Framing::Csv),
    ..SourceSpec::of_class(Class::Guarded)
};

pub struct GoodreadsParser {
    /// The zone the export's days are civil days in.
    pub zone: jiff::tz::TimeZone,
}

impl Parser for GoodreadsParser {
    type Record<'a> = &'a [u8];
    /// The header row, read first.
    type Carry = Vec<String>;
    type Payload = BookStatus;

    fn parse(
        &self,
        record: &&[u8],
        header: &Vec<String>,
        _context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<(Vec<BookStatus>, Vec<String>), RecordError> {
        let cells = fields::csv_cells(record)?;
        if header.is_empty() {
            return Ok((vec![], cells));
        }
        let get = |name: &str| -> Option<String> {
            header
                .iter()
                .position(|h| h == name)
                .and_then(|i| cells.get(i))
                .map(|c| unwrap_formula(c))
                .filter(|c| !c.is_empty())
        };
        let int = |name: &str| get(name).and_then(|v| v.parse::<i64>().ok());
        let book_id = get("Book Id").record("row without a Book Id")?;
        let title = get("Title").record("row without a Title")?;
        let added = get("Date Added")
            .map(|d| fields::day(&d, &self.zone))
            .transpose()?
            .flatten();
        let read = get("Date Read")
            .map(|d| fields::day(&d, &self.zone))
            .transpose()?
            .flatten();
        let event = |action: &str, time: Option<sinex_model::TsOrig>| BookStatus {
            service: "goodreads".into(),
            book_id: book_id.clone(),
            action: action.into(),
            at: time.and_then(|v| v.at),
            title: title.clone(),
            author: get("Author"),
            additional_authors: get("Additional Authors"),
            isbn: get("ISBN"),
            isbn13: get("ISBN13"),
            my_rating: int("My Rating").filter(|r| *r > 0),
            average_rating: get("Average Rating").and_then(|v| v.parse().ok()),
            publisher: get("Publisher"),
            binding: get("Binding"),
            pages: int("Number of Pages"),
            year_published: int("Year Published"),
            original_year: int("Original Publication Year"),
            shelves: get("Bookshelves")
                .map(|s| {
                    s.split(',')
                        .map(|x| x.trim().to_owned())
                        .filter(|x| !x.is_empty())
                        .collect()
                })
                .unwrap_or_default(),
            exclusive_shelf: get("Exclusive Shelf"),
            review: get("My Review"),
            private_notes: get("Private Notes"),
            read_count: int("Read Count"),
            owned_copies: int("Owned Copies"),
        };
        let mut out = vec![event("shelved", added)];
        if read.is_some() {
            out.push(event("read", read));
        }
        Ok((out, header.clone()))
    }
}

/// `="9781466855472"` as Goodreads writes ISBNs, or the cell unchanged.
fn unwrap_formula(cell: &str) -> String {
    cell.strip_prefix("=\"")
        .and_then(|c| c.strip_suffix('"'))
        .unwrap_or(cell)
        .trim()
        .to_owned()
}

pub fn frame(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    Framing::Csv.frame(bytes, true)
}

pub fn driver(path: PathBuf, host: String) -> ExportArchive {
    ExportArchive {
        path,
        host,
        select: |m| m.ends_with(".csv"),
        framing: Framing::Csv,
        part_bytes: PART_BYTES,
    }
}

super::input_format! {
    /// `stage --parser goodreads PATH`: each Goodreads export in PATH.
    pub FORMAT = "goodreads" {
    specs: [SPEC],
    parser: |b| GoodreadsParser { zone: b.settings.zone()? },
    discovery: DiscoverySpec::system(&[Location::new("input", "goodreads")]),
    plan: |input, settings| {
        sinex_source_core::binding::per_file(
            &SPEC,
            input,
            &settings.clone().with_zone()?,
            false,
            sinex_source_core::binding::any,
        )
    },
    reader: shared(driver),
} }

#[cfg(test)]
mod tests;
