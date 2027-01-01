use super::*;

#[devkit::test]
fn multiline_device_row_boundaries_and_archive_scope() {
    let csv = b"Device Type,Device Last Location,Gaia ID\nPhone,\"one\ntwo\",001\n";
    let (rows, used) = SPEC.framer.frame(csv);
    assert_eq!(used, csv.len());
    assert_eq!(rows.len(), 2);
    assert!(select("Takeout/Access Log Activity/Devices - A list.csv"));
    assert!(select("Takeout/Access Log Activity/Activities.csv"));
    assert!(!select("Takeout/Other/Activities.csv"));
    assert!(!select("Takeout/Access Log Activity/other.csv"));
}
