use super::*;
#[test]
fn registrations_keep_history_and_reject_a_reused_version() {
    let old = "kind example 1 aaa\n";
    assert_eq!(
        registrations(old, "kind example 2 bbb\n").unwrap(),
        "kind example 1 aaa\nkind example 2 bbb\n"
    );
    assert!(registrations(old, "kind example 1 ccc\n").is_err());
    assert!(registrations(old, "").is_err());
}
