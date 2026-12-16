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
        ["abcd", "EF", "g", "h"]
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
        ["界e\u{301}", "x"]
    );
    screen.push(2, "r", "8x2").unwrap();
    assert_eq!(texts(screen.push(3, "o", "yz\x08Z").unwrap()), ["xyZ"]);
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
    assert_eq!(texts(screen.push(2, "o", "abcde").unwrap()), ["abcd", "e"]);
}
