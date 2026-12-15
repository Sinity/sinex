use super::*;

#[devkit::test]
fn delimited_records_start_at_each_delimiter_and_hold_back_the_last() {
    let bytes = b"<head>css</head><c>one</c><c>two</c><c>thr";
    let (records, covered) = Framing::Delimited(b"<c>").frame(bytes, false);
    assert_eq!(records, vec![(16, 26), (26, 36)]);
    assert_eq!(covered, 36, "the last cell may be cut, so it waits");
    let (records, covered) = Framing::Delimited(b"<c>").frame(bytes, true);
    assert_eq!(records.len(), 3);
    assert_eq!(covered, bytes.len());
    let (records, covered) = Framing::Delimited(b"<c>").frame(b"<head>no cells", false);
    assert!(records.is_empty());
    assert_eq!(
        covered, 11,
        "a delimiter could still start in the last bytes"
    );
}

#[devkit::test]
fn json_array_inside_an_object() {
    let doc = br#"{"Browser History": [ {"a": 1}, {"b": [2, 3]} ], "x": 0}"#;
    let (r, _) = Framing::JsonArray("/Browser History").frame(doc, true);
    let items: Vec<&[u8]> = r.iter().map(|(s, e)| &doc[*s..*e]).collect();
    assert_eq!(items, vec![&br#"{"a": 1}"#[..], br#"{"b": [2, 3]}"#]);
}

#[devkit::test]
fn csv_keeps_quoted_newlines_in_one_row_and_holds_back_a_cut_row() {
    let data = b"id,note\n1,\"two\nlines\"\n2,x\n3,cut";
    let (r, consumed) = Framing::Csv.frame(data, false);
    assert_eq!(r.len(), 3, "header, row 1, row 2; row 3 may be cut");
    assert_eq!(&data[r[1].0..r[1].1], b"1,\"two\nlines\"\n");
    assert_eq!(consumed, r[2].1);
    assert_eq!(Framing::Csv.frame(data, true).0.len(), 4);
}

#[devkit::test]
fn mbox_splits_at_from_lines_only() {
    let data = b"From a@b Mon Jan  1 00:00:00 2024\nSubject: one\n\n>From quoted\nbody\n\nFrom c@d Tue Jan  2 00:00:00 2024\nSubject: two\n\nx\n";
    let (r, consumed) = Framing::Mbox.frame(data, false);
    assert_eq!(r.len(), 1);
    assert_eq!(consumed, r[0].1);
    let (r, _) = Framing::Mbox.frame(data, true);
    assert_eq!(r.len(), 2);
    assert!(data[r[1].0..].starts_with(b"From c@d"));
}

#[devkit::test]
fn mbox_body_lines_starting_with_from_stay_in_their_message() {
    let data = b"From a@b Mon Jan  1 00:00:00 2024\r\nSubject: one\r\n\r\nFrom here on, we meet weekly.\r\n\r\nFrom the team\r\nlines\r\nFrom x Mon Jan  1 00:00:00 2024\r\n\r\nFrom \"Some One\" Tue Jan  2 09:30:00 2024\r\nSubject: two\r\n\r\nx\r\n";
    let (r, consumed) = Framing::Mbox.frame(data, true);
    assert_eq!(r.len(), 2, "{r:?}");
    assert_eq!(consumed, data.len());
    assert!(data[r[1].0..].starts_with(b"From \"Some One\""));
    // A separator line not yet ended is undecided until more bytes arrive.
    let cut = &data[..r[1].0 + 12];
    assert_eq!(Framing::Mbox.frame(cut, false), (vec![], 0));
}

#[devkit::test]
fn mbox_keeps_a_preamble_and_a_member_without_separators_as_records() {
    let data = b"stray text\n\nFrom a@b Mon Jan  1 00:00:00 2024\nSubject: one\n\nx\n";
    for eof in [false, true] {
        let (r, consumed) = Framing::Mbox.frame(data, eof);
        assert_eq!(r[0], (0, 12), "the preamble is a record of its own");
        assert_eq!(consumed, if eof { data.len() } else { 12 });
    }
    let plain = b"Subject: no separator\n\nbody\n";
    assert_eq!(
        Framing::Mbox.frame(plain, false),
        (vec![], 0),
        "may still grow"
    );
    assert_eq!(
        Framing::Mbox.frame(plain, true),
        (vec![(0, plain.len())], plain.len())
    );
    assert_eq!(Framing::Mbox.frame(b"", true), (vec![], 0));
}
