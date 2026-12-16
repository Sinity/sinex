use super::*;

#[test]
fn a_shared_filesystem_counts_available_bytes_and_combined_consumption_once() {
    let mut history = History::default();
    let mut observe = |minute: i64, free| {
        history.observe(
            Timestamp::from_unix_secs(minute * 60).unwrap(),
            [
                ("store".into(), Ok((7, free))),
                ("broker".into(), Ok((7, free))),
                ("database".into(), Ok((8, 6000))),
                ("offline".into(), Err("permission denied".into())),
            ],
        )
    };
    let first = observe(0, 5000);
    assert_eq!(first.len(), 3);
    assert!(first.iter().all(|v| v.seconds_left.is_none()));
    observe(1, 4900);
    let last = observe(2, 4700);
    let shared = last.iter().find(|v| v.filesystem == Some(7)).unwrap();
    assert_eq!(shared.components.len(), 2);
    assert_eq!(shared.available_bytes, Some(4700));
    assert_eq!(shared.consumed_bytes, Some(300));
    assert_eq!(shared.seconds_left, Some(1880));
    assert_eq!(
        last.iter()
            .find(|v| v.filesystem == Some(8))
            .unwrap()
            .consumed_bytes,
        Some(0)
    );
    assert!(
        last.iter()
            .any(|v| v.reason.as_deref() == Some("permission denied"))
    );
    let after_gap = observe(12, 50);
    assert!(after_gap.iter().all(|v| v.seconds_left.is_none()));
}

#[test]
fn strict_thresholds_use_unrounded_time_to_exhaustion() {
    for (days, expected) in [
        (14, None),
        (13, Some("passive")),
        (3, Some("passive")),
        (2, Some("interrupt")),
    ] {
        let mut history = History::default();
        let mut last = Vec::new();
        for second in [0, 60, 120] {
            let available = days * 86400 + 120 - second;
            last = history.observe(
                Timestamp::from_unix_secs(second as i64).unwrap(),
                [("store".into(), Ok((7, available)))],
            );
        }
        assert_eq!(last[0].warning(), expected);
    }
}
