use super::*;
use serde_json::json;

#[devkit::test]
fn acknowledgments_clear_completed_segments_and_partial_bytes() {
    let mut backlog = Backlog::default();
    backlog.captured_line(0, 10);
    backlog.captured_line(0, 3);
    backlog.captured_line(1, 20);
    backlog.captured_line(1, 30);
    let first = json!({"segment":0,"inner":{"offset":10}});
    backlog.acknowledged(&first);
    assert_eq!(backlog.bytes, 53);
    let next = json!({"segment":1,"inner":{"offset":20}});
    // A failed publish leaves every byte counted while capture continues.
    backlog.captured_line(1, 40);
    assert_eq!(backlog.bytes, 93);
    backlog.acknowledged(&next);
    assert_eq!(backlog.bytes, 70);
    let end = json!({"segment":1,"inner":{"offset":90}});
    backlog.acknowledged(&end);
    assert_eq!(backlog.bytes, 0);
}
