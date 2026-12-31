use super::*;

fn texts(changes: Vec<Change>) -> Vec<String> {
    changes.into_iter().map(|change| change.text).collect()
}

#[test]
fn only_surviving_cells_and_the_change_record_contribute() {
    let mut screen = Screen::new(80, 24);
    screen.push(1, "o", "old").unwrap();
    screen.push(2, "o", "\rnew").unwrap();
    screen.push(3, "i", "ignored").unwrap();
    let changes = screen.push(4, "o", " text").unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].text, "new text");
    assert_eq!(changes[0].parents, [2, 4]);
    let changes = screen.push(5, "o", "\x1b[4G\x1b[K").unwrap();
    assert_eq!(changes[0].text, "new");
    assert_eq!(changes[0].parents, [2, 5]);
}

#[test]
fn flush_scrollback_once_even_when_output_exceeds_the_viewport() {
    let mut screen = Screen::new(4, 2);
    assert_eq!(
        texts(screen.push(0, "o", "abcdEF\r\ng\r\nh").unwrap()),
        ["abcdEF", "g", "h"]
    );
    assert_eq!(texts(screen.push(1, "o", "\r\ni").unwrap()), ["i"]);
}

#[test]
fn alternate_screen_can_begin_and_end_inside_one_record() {
    let mut screen = Screen::new(80, 24);
    let changes = screen
        .push(1, "o", "shell\x1b[?1049hmenu\x1b[?1049l$")
        .unwrap();
    assert_eq!(texts(changes), ["shell", "menu", "shell$"]);
    assert!(
        screen
            .push(2, "o", "\x1b[H\x1b[2J\x1b[31mshell$")
            .unwrap()
            .is_empty()
    );
}

#[test]
fn control_strings_remain_hidden_across_non_output_and_record_boundaries() {
    let mut screen = Screen::new(80, 24);
    for start in ["\x1b]1337;File=", "\x1bPq", "\x1b_G", "\x1b^"] {
        assert!(screen.push(0, "o", start).unwrap().is_empty());
        assert!(screen.push(1, "i", "input").unwrap().is_empty());
        assert!(screen.push(2, "o", "hidden\x1b").unwrap().is_empty());
        assert!(screen.push(3, "o", "\\").unwrap().is_empty());
    }
    assert_eq!(texts(screen.push(4, "o", "visible").unwrap()), ["visible"]);
}

#[test]
fn resize_changes_wrap_and_wide_and_combining_cells_keep_their_width() {
    let mut screen = Screen::new(usize::MAX, usize::MAX);
    screen.push(0, "r", "3x1").unwrap();
    assert_eq!(
        texts(screen.push(1, "o", "界e\u{301}x").unwrap()),
        ["界e\u{301}x"]
    );
    screen.push(2, "r", "8x2").unwrap();
    assert_eq!(
        texts(screen.push(3, "o", "yz\x08Z").unwrap()),
        ["界e\u{301}xyZ"]
    );
}

#[test]
fn eight_bit_strings_and_character_edits() {
    let mut screen = Screen::new(20, 1);
    assert!(screen.push(0, "o", "\u{9d}0;hidden").unwrap().is_empty());
    assert_eq!(
        texts(screen.push(1, "o", "\u{9c}ABCDE\x1b[2G\x1b[2P").unwrap()),
        ["ADE"]
    );
    assert_eq!(texts(screen.push(2, "o", "\x1b[@B").unwrap()), ["ABDE"]);
}

#[test]
fn erasing_trailing_padding_removes_its_source_from_later_changes() {
    let mut screen = Screen::new(20, 1);
    screen.push(0, "o", "ab").unwrap();
    screen.push(1, "o", " ").unwrap();
    let changes = screen.push(2, "o", "\rA").unwrap();
    assert_eq!(changes[0].parents, [0, 2]);
}

#[test]
fn invalid_geometry_does_not_change_the_active_display() {
    let mut screen = Screen::new(4, 2);
    for size in ["0x2", "4x0", "2x", "missing"] {
        assert!(screen.push(1, "r", size).is_err());
    }
    assert_eq!(texts(screen.push(2, "o", "abcde").unwrap()), ["abcde"]);
}

const BEGIN: &str = "\x1b[?2026h";
const END: &str = "\x1b[?2026l";

#[test]
fn synchronized_presentation_is_independent_of_cast_boundaries() {
    let output = format!("{BEGIN}compiling\r\x1b[2Kfinished{END}");
    for split in 0..=output.len() {
        let mut screen = Screen::new(80, 2);
        let mut changes = screen.push(0, "o", &output[..split]).unwrap();
        changes.extend(screen.push(1, "o", &output[split..]).unwrap());
        assert_eq!(texts(changes), ["finished"], "at {split}");
    }
    let mut screen = Screen::new(80, 2);
    let output = format!("before{BEGIN}\r\x1b[Kone{END}{BEGIN}\rtwo{END}!");
    assert_eq!(
        texts(screen.push(0, "o", &output).unwrap()),
        ["before", "one", "two", "two!"]
    );
}

#[test]
fn a_clear_only_breaks_identity_when_presented() {
    let mut screen = Screen::new(80, 1);
    assert_eq!(texts(screen.push(0, "o", "same").unwrap()), ["same"]);
    for chunk in [BEGIN, "\r\x1b[K", "same", END, BEGIN, "\r\x1b[K", END] {
        assert!(screen.push(1, "o", chunk).unwrap().is_empty());
    }
    assert_eq!(texts(screen.push(2, "o", "same").unwrap()), ["same"]);
}

#[test]
fn pending_buffers_scroll_resize_and_reset() {
    let mut screen = Screen::new(80, 1);
    for chunk in [BEGIN, "gone\r\nmain", "\x1b[?1049hmenu", "\x1b[?1049l"] {
        assert!(screen.push(0, "o", chunk).unwrap().is_empty());
    }
    assert_eq!(texts(screen.push(1, "o", END).unwrap()), ["gone", "main"]);
    screen.push(2, "o", BEGIN).unwrap();
    screen.push(3, "o", "\rresize").unwrap();
    assert_eq!(texts(screen.push(4, "r", "3x1").unwrap()), ["res"]);
    screen.push(5, "o", BEGIN).unwrap();
    assert_eq!(texts(screen.push(6, "o", "\rabc\x1bcn").unwrap()), ["n"]);
    screen.push(7, "o", BEGIN).unwrap();
    assert_eq!(texts(screen.push(8, "o", "o\x1b[!p").unwrap()), ["no"]);
}

#[test]
fn only_recorded_time_can_expire_an_unfinished_update() {
    let mut screen = Screen::new(80, 1);
    for (i, data, at) in [
        (0, BEGIN, Some(0)),
        (1, "slow", None),
        (2, BEGIN, Some(1_500_000_000)),
        (3, "!", Some(2_000_000_000)),
    ] {
        assert!(screen.push_at(i, "o", data, at).unwrap().is_empty());
    }
    let rows = screen
        .push_at(4, "o", "\r\x1b[Knext", Some(2_000_000_001))
        .unwrap();
    assert_eq!(rows[0].parents, [0, 1, 3, 4]);
    assert_eq!(texts(rows), ["slow!", "next"]);
    assert!(screen.push(5, "o", BEGIN).unwrap().is_empty());
    assert!(
        screen
            .push_at(6, "o", "pending", Some(i64::MAX))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn pending_scrollback_is_presented_before_the_viewport() {
    let mut screen = Screen::new(30, 2);
    for (i, s) in [BEGIN, "first", "\r\nsecond", "\r\nthird"]
        .into_iter()
        .enumerate()
    {
        assert!(screen.push(i, "o", s).unwrap().is_empty());
    }
    let changes = screen.push(4, "o", END).unwrap();
    assert_eq!(changes[0].parents, [0, 1, 3, 4]);
    assert_eq!(texts(changes), ["first", "second", "third"]);
    assert!(screen.push(5, "o", "\r\n").unwrap().is_empty());
    let mut screen = Screen::new(3, 1);
    screen.push_at(0, "o", BEGIN, Some(0)).unwrap();
    screen.push_at(1, "o", "abcabcxyz", Some(1)).unwrap();
    let changes = screen.push_at(2, "m", "", Some(2_000_000_001)).unwrap();
    assert_eq!(texts(changes), ["abcabcxyz"]);
}

#[test]
fn history_requires_primary_indexing_at_the_top_margin() {
    for (data, want) in [
        ("hidden\x1b[M", vec![]),
        ("hidden\x1b[T", vec!["hidden"]),
        ("\x1b[2;3r\x1b[2;1Hhidden\r\nb\r\nc", vec!["b", "c"]),
        ("\x1b[?1049hhidden\r\nb\r\nc\r\nd\x1b[?1049l", vec![]),
        ("gone\x1b[S\x1b[3J", vec![]),
        ("gone\x1b[S\x1bc", vec![]),
        ("one\x1b[S", vec!["one"]),
        ("\x1b[1;2rone\r\ntwo\r\nthree", vec!["one", "two", "three"]),
    ] {
        let mut screen = Screen::new(30, 3);
        let rows = screen.push(0, "o", &format!("{BEGIN}{data}{END}")).unwrap();
        assert_eq!(texts(rows), want, "{data:?}");
    }
}

#[test]
fn only_consumed_soft_wraps_join_searchable_runs() {
    for h in [1, 2, 3] {
        let mut screen = Screen::new(5, h);
        assert_eq!(
            texts(screen.push(1, "o", "helloworld").unwrap()),
            ["helloworld"]
        );
        let mut screen = Screen::new(5, h);
        assert_eq!(
            texts(screen.push(1, "o", "hello\r\nworld").unwrap()),
            ["hello", "world"]
        );
        let mut screen = Screen::new(5, h);
        assert_eq!(texts(screen.push(1, "o", "hello").unwrap()), ["hello"]);
        let rows = screen.push(2, "o", "world").unwrap();
        assert_eq!(rows[0].parents, [1, 2]);
        assert_eq!(texts(rows), ["helloworld"]);
        assert!(screen.push(3, "o", "\r\n").unwrap().is_empty());
    }
}

#[test]
fn shared_boundaries_do_not_union_sibling_cells() {
    let mut screen = Screen::new(5, 3);
    for (i, data) in [BEGIN, "hello", "world", "\r\nnext"]
        .into_iter()
        .enumerate()
    {
        assert!(screen.presentations(i, "o", data, None).unwrap().is_empty());
    }
    let batches = screen.presentations(4, "o", END, None).unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].open, Some(0));
    let rows = &batches[0].rows;
    assert_eq!(rows[0].parents, [1, 2]);
    assert_eq!(rows[1].parents, [3]);
    assert_eq!(rows[0].text, "helloworld");
}

#[test]
fn rewriting_the_margin_breaks_the_old_wrap() {
    for (edit, expected) in [
        ("\x1b[Hstart", vec!["start", "world"]),
        ("\x1b[H\x1b[3G\x1b[K", vec!["he", "world"]),
        ("\x1b[H\r\nworld", vec![]),
        ("\x1b[2;1H\x1b[K", vec!["hello"]),
    ] {
        let mut screen = Screen::new(5, 3);
        screen.push(0, "o", "helloworld\r\nthird").unwrap();
        assert_eq!(
            texts(screen.push(1, "o", edit).unwrap()),
            expected,
            "{edit:?}"
        );
    }
}

#[test]
fn cleared_continuation_still_separates_history_from_the_next_line() {
    for movement in ["\r\n", "\x1b[S"] {
        let mut screen = Screen::new(5, 1);
        assert_eq!(
            texts(screen.push(0, "o", "helloworld").unwrap()),
            ["helloworld"]
        );
        assert_eq!(texts(screen.push(1, "o", "\r\x1b[K").unwrap()), ["hello"]);
        let next = screen.push(2, "o", &format!("{movement}fresh")).unwrap();
        assert_eq!(next[0].parents, [2]);
        assert_eq!(texts(next), ["fresh"]);
    }
}

#[test]
fn erase_saved_lines_clears_the_active_display_and_only_its_history() {
    for (suffix, expected) in [
        ("\x1b[3J", vec![]),
        ("\x1b[2J", vec!["hello"]),
        ("\x1b[3Jz", vec!["z"]),
        (
            "\x1b[?1049hhi\x1b[3J\x1b[?1049l",
            vec!["helloworld", "last"],
        ),
    ] {
        let mut screen = Screen::new(5, 2);
        let rows = screen
            .push(0, "o", &format!("{BEGIN}helloworld\r\nlast{suffix}{END}"))
            .unwrap();
        assert_eq!(texts(rows), expected, "{suffix:?}");
    }
}
