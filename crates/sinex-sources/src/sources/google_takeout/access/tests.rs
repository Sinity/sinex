use super::*;

fn parse(bytes: &[u8], header: &Header) -> Result<(Vec<AccessEvent>, Header), RecordError> {
    AccessParser.parse(&bytes, header, &RecordContext::none())
}

#[devkit::test]
fn reordered_header_missing_fields_and_equal_seconds() {
    let (events, header)=parse(b"\xef\xbb\xbfProduct Name,Gaia ID,Activity Timestamp,User Agent String,Is Non-routable IP Address,Activity City\r\n",&Header::default()).unwrap();
    assert!(events.is_empty());
    let row = b"Search,000123,2020-02-29 01:02:03 UTC,\"app, os\",No,\r\n";
    for _ in 0..2 {
        let (out, _) = parse(row, &header).unwrap();
        let [AccessEvent::Access(a)] = out.as_slice() else {
            panic!("expected one access")
        };
        assert_eq!(a.gaia_id, "000123");
        assert_eq!(a.at, fields::rfc3339("2020-02-29T01:02:03Z").unwrap());
        assert_eq!(a.non_routable, Some(false));
        assert_eq!(a.user_agent.as_deref(), Some("app, os"));
        assert_eq!(a.city, None);
        assert_eq!(a.ip, None);
    }
    assert!(parse(b"x,y,invalid,,,", &header).is_err());
    assert!(parse(b"x,y,2020-02-29 01:02:03 UTC,,maybe,", &header).is_err());
    assert!(parse(b"x,y", &header).is_err());
    assert!(parse(b"Gaia ID,Gaia ID,Device Type", &Header::default()).is_err());
}

#[devkit::test]
fn multiline_device_and_archive_scope() {
    let csv = b"Device Type,Device Last Location,Gaia ID\nPhone,\"one\ntwo\",001\n";
    let (rows, used) = SPEC.framer.frame(csv);
    assert_eq!(used, csv.len());
    assert_eq!(rows.len(), 2);
    let mut h = Header::default();
    let mut seen = vec![];
    for (lo, hi) in rows {
        let (mut out, next) = parse(&csv[lo..hi], &h).unwrap();
        seen.append(&mut out);
        h = next;
    }
    let [AccessEvent::Device(d)] = seen.as_slice() else {
        panic!("expected a device")
    };
    assert_eq!(d.last_location.as_deref(), Some("one\ntwo"));
    let select = driver(PathBuf::new(), String::new()).select;
    assert!(select("Takeout/Access Log Activity/Devices - A list.csv"));
    assert!(select("Takeout/Access Log Activity/Activities.csv"));
    assert!(!select("Takeout/Other/Activities.csv"));
    assert!(!select("Takeout/Access Log Activity/other.csv"));
}
