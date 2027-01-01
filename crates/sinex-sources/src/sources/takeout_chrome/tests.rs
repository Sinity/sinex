use super::*;

#[devkit::test]
fn selects_both_member_names() {
    assert!(select("Takeout/Chrome/BrowserHistory.json"));
    assert!(select("Takeout/Chrome/History.json"));
    assert!(!select("Takeout/Chrome/Bookmarks.html"));
}
