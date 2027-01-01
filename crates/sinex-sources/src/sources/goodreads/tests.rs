use super::*;

fn parser() -> GoodreadsParser {
    GoodreadsParser {
        zone: jiff::tz::TimeZone::get("Europe/Berlin").unwrap(),
    }
}

const HEADER: &[u8] = b"Book Id,Title,Author,ISBN,ISBN13,My Rating,Average Rating,Date Read,Date Added,Bookshelves,Exclusive Shelf\n";

#[devkit::test]
fn a_shelf_date_starts_at_midnight_in_the_binding_zone() {
    let (none, header) = parser()
        .parse(&HEADER, &vec![], &sinex_source_core::RecordContext::none())
        .unwrap();
    assert!(none.is_empty());
    let row = b"184,\"Example (Note, #2.9)\",A. B.,\"=\"\"1466855479\"\"\",\"=\"\"\"\"\",0,3.96,,2017/08/12,to-read,to-read\n";
    let (out, _) = parser()
        .parse(
            &&row[..],
            &header,
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    assert_eq!(
        out[0].at,
        Some(fields::rfc3339("2017-08-11T22:00:00Z").unwrap()),
        "the day starts at local midnight in the binding's zone"
    );
}
