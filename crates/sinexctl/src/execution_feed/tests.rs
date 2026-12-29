use super::lost_delivery;

#[devkit::test]
fn retention_can_evict_the_verified_boundary_but_no_later_delivery() {
    assert!(!lost_delivery(Some(12), 12));
    assert!(!lost_delivery(Some(12), 13));
    assert!(lost_delivery(Some(12), 14));
    assert!(!lost_delivery(None, 1));
    assert!(lost_delivery(None, 2));
}
