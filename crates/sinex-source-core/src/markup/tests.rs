use super::{MarkupText, text as markup_text};

const SPLIT_MARKUP: &str = "<w:document><w:p title='a > b'><w:t>Zażółć &amp; gęślą</w:t></w:p>\
    <!-- hidden <w:p> --><w:p><w:t>jaźń &#0000000000000000000065; &#x1F34B;</w:t><w:br/></w:p>\
    <style>skip &amp; this</style>tail &unknown; & bare</w:document>";

proptest::proptest! {
    #[test]
    fn markup_read_in_pieces_matches_markup_read_whole(cuts in proptest::collection::vec(0usize..200, 0..12)) {
        let blocks = ["w:p", "w:br"];
        let dropped = ["style"];
        let whole = markup_text(SPLIT_MARKUP, &blocks, &dropped);
        let mut reader = MarkupText::new(&blocks, &dropped);
        let mut cuts: Vec<usize> = cuts
            .into_iter()
            .map(|c| c.min(SPLIT_MARKUP.len()))
            .filter(|c| SPLIT_MARKUP.is_char_boundary(*c))
            .collect();
        cuts.sort_unstable();
        let mut from = 0;
        for cut in cuts {
            reader.feed(&SPLIT_MARKUP[from..cut]);
            from = cut;
        }
        reader.feed(&SPLIT_MARKUP[from..]);
        proptest::prop_assert_eq!(reader.finish(), whole);
    }
}

#[devkit::test]
fn markup_read_in_pieces_reads_references_tags_and_comments() {
    assert_eq!(
        markup_text(SPLIT_MARKUP, &["w:p", "w:br"], &["style"]),
        "Zażółć & gęślą\njaźń A \u{1F34B}\ntail &unknown; & bare"
    );
}

#[devkit::test]
fn markup_text_drops_literal_and_decoded_nul_across_pieces() {
    let markup = "<p>A\0B&#0;C&#x00;D</p>";
    assert_eq!(markup_text(markup, &["p"], &[]), "ABCD");
    for split in 0..=markup.len() {
        let mut reader = MarkupText::new(&["p"], &[]);
        reader.feed(&markup[..split]);
        reader.feed(&markup[split..]);
        assert_eq!(reader.finish(), "ABCD");
    }
    assert_eq!(super::decode("A\0B&#0;C&#x00;D"), "ABCD");
    assert_eq!(
        super::element_text("<title>A\0B&#0;C</title>", "title").as_deref(),
        Some("ABC")
    );
}

#[devkit::test]
fn named_references_expand_once_in_titles_and_streamed_markup() {
    let source = "Caf&eacute; &mdash; &NotEqualTilde; &CounterClockwiseContourIntegral; &amp;lt;";
    let expected = "Café — \u{2242}\u{338} ∳ &lt;";
    assert_eq!(super::decode(source), expected);
    let html = format!(
        "<head><title>{source}</title></head><p>{source}</p>\
         <script>&mdash;</script><style>&eacute;</style><p>&fjlig;</p>"
    );
    assert_eq!(
        super::element_text(&html, "title").as_deref(),
        Some(expected)
    );
    let body = format!("{expected}\nfj");
    assert_eq!(super::html_text(&html), body);
    for split in 0..=html.len() {
        let mut reader = MarkupText::new(&["p"], &["head", "script", "style"]);
        reader.feed(&html[..split]);
        reader.feed(&html[split..]);
        assert_eq!(reader.finish(), body, "split at byte {split}");
    }
}

#[devkit::test]
fn references_require_an_exact_name_and_semicolon() {
    let input = "&notit; &mdash &unknown;&Eacute; &amp &bogus&mdash; &#xD800; &#1114112; &eacute";
    let expected = "&notit; &mdash &unknown;É &amp &bogus— &#xD800; &#1114112; &eacute";
    assert_eq!(super::decode(input), expected);
    assert_eq!(super::html_text(input), expected);

    let spaces = "a&nbsp;&emsp;&ensp;&thinsp;b";
    assert_eq!(super::decode(spaces), "a    b");
    assert_eq!(super::html_text(spaces), "a b");
}

#[devkit::test]
fn streamed_references_keep_unbounded_padding_only_when_literal() {
    let zeroes = "0".repeat(4096);
    let source =
        format!("&#{zeroes}65;&#X{zeroes}1F34B; &#x{zeroes}D800; &{zeroes};&amp; &#{zeroes}");
    let expected = format!("A🍋 &#x{zeroes}D800; &{zeroes};& &#{zeroes}");
    assert_eq!(super::decode(&source), expected);
    let mut reader = MarkupText::new(&[], &[]);
    for piece in source.as_bytes().chunks(17) {
        reader.feed(std::str::from_utf8(piece).unwrap());
    }
    assert_eq!(reader.finish(), expected);
}
