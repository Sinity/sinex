use super::*;

const HEADER: &[u8] = b"Id,Tz,From,To,Sched,Hours,Rating,Comment,Framerate,Snore,Noise,Cycles,DeepSleep,LenAdjust,Geo,\"Event\",\"Event\"\n";

#[devkit::test]
fn a_local_time_with_parts_beyond_a_byte_is_refused() {
    assert!(naive("261. 1. 2024 10:00").is_err());
    assert!(naive("5. 257. 2024 10:00").is_err());
    assert!(naive("5. 1. 2024 10:00:x").is_err());
    assert_eq!(
        naive("5. 1. 2024 10:00").unwrap().unix_ns(),
        1_704_448_800_000_000_000
    );
}

#[devkit::test]
fn malformed_seconds_are_refused_not_read_as_zero() {
    assert!(naive("2. 3. 2025 14:05").is_ok());
    assert!(naive("2. 3. 2025 14:05:30").is_ok());
    assert!(naive("2. 3. 2025 14:05:xx").is_err());
    assert!(naive("2. 3. 2025 14:05:30:10").is_err());
}

fn session(row: &[u8]) -> HealthRecord {
    let ctx = sinex_source_core::RecordContext::none();
    let (_, header) = SleepParser.parse(&HEADER, &Carry::default(), &ctx).unwrap();
    SleepParser.parse(&row, &header, &ctx).unwrap().0.remove(0)
}

/// Warsaw's clocks went back at 03:00 on 2025-10-26 and forward at 02:00 on
/// 2025-03-30: `To` is read at its own offset, not the start's.
#[devkit::test]
fn a_night_across_a_clock_change_ends_at_its_own_offset() {
    // 00:30 CEST (22:30 UTC) to 07:30 CET (06:30 UTC): eight hours.
    let autumn = session(b"\"1761431400000\",\"Europe/Warsaw\",\"26. 10. 2025 0:30\",\"26. 10. 2025 7:30\",\"\",\"8.0\",\"0.0\",\"\",\"10008\",\"-1\",\"-1\",\"-1\",\"-1\",\"0\",\"\"\n");
    assert_eq!(autumn.offset_minutes, Some(120));
    assert_eq!(
        autumn.end.unwrap().unix_ns() - autumn.start.unwrap().unix_ns(),
        8 * 3600 * 1_000_000_000
    );
    // 00:00 CET (23:00 UTC) to 07:00 CEST (05:00 UTC): six hours.
    let spring = session(b"\"1743289200000\",\"Europe/Warsaw\",\"30. 3. 2025 0:00\",\"30. 3. 2025 7:00\",\"\",\"6.0\",\"0.0\",\"\",\"10008\",\"-1\",\"-1\",\"-1\",\"-1\",\"0\",\"\"\n");
    assert_eq!(
        spring.end.unwrap().unix_ns() - spring.start.unwrap().unix_ns(),
        6 * 3600 * 1_000_000_000
    );
    // A Tz that is no zone, or one that disagrees with the start, leaves the
    // start's offset.
    for tz in ["GMT+01:00", "America/New_York"] {
        let row = format!(
            "\"1761431400000\",\"{tz}\",\"26. 10. 2025 0:30\",\"26. 10. 2025 7:30\",\"\",\"8.0\",\"0.0\",\"\",\"10008\",\"-1\",\"-1\",\"-1\",\"-1\",\"0\",\"\"\n"
        );
        let r = session(row.as_bytes());
        assert_eq!(
            r.end.unwrap().unix_ns() - r.start.unwrap().unix_ns(),
            7 * 3600 * 1_000_000_000,
            "{tz}"
        );
    }
}
