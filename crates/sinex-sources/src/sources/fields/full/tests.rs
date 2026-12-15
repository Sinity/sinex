use super::*;
use serde_json::json;

fn read(value: Value) -> Result<Option<Timestamp>, RecordError> {
    let Value::Object(object) = json!({ "ts": value }) else {
        unreachable!()
    };
    FieldReader::new(object).unix_time("ts")
}

#[devkit::test]
fn unix_time_keeps_nanoseconds_from_text() {
    let at = read(json!("1731000000.123456789")).unwrap().unwrap();
    assert_eq!(at.unix_ns(), 1_731_000_000_123_456_789);
    let at = read(json!(" 1731000000 ")).unwrap().unwrap();
    assert_eq!(at.unix_ns(), 1_731_000_000_000_000_000);
    // A JSON number is read from the digits it was written with, not from
    // whole microseconds of a float.
    let at = read(json!(1731000000.123456)).unwrap().unwrap();
    assert_eq!(at.unix_ns(), 1_731_000_000_123_456_000);
    let at = read(json!(1.7e9)).unwrap().unwrap();
    assert_eq!(at.unix_ns(), 1_700_000_000_000_000_000);
    assert_eq!(read(Value::Null).unwrap(), None);
    for refused in [json!("soon"), json!("1e300"), json!(true)] {
        assert!(read(refused.clone()).is_err(), "{refused}");
    }
}

#[devkit::test]
fn a_day_or_month_beyond_a_byte_is_refused() {
    assert!(day("2024-01-261", &jiff::tz::TimeZone::UTC).is_err());
    assert!(day("2024-257-05", &jiff::tz::TimeZone::UTC).is_err());
    assert_eq!(
        day("2024/01/05", &jiff::tz::TimeZone::UTC)
            .unwrap()
            .unwrap()
            .unix_ns(),
        1_704_412_800_000_000_000
    );
}

#[devkit::test]
fn a_civil_day_starts_at_local_midnight_and_a_repeated_time_stays_unknown() {
    let zone = jiff::tz::TimeZone::get("America/New_York").unwrap();
    assert_eq!(
        day("2030/03/10", &zone).unwrap(),
        rfc3339("2030-03-10T05:00:00Z").ok()
    );
    assert_eq!(day(" ", &zone).unwrap(), None);
    assert!(day("2030-02-30", &zone).is_err());
    // 01:30 happened twice on 2030-11-03 in New York.
    let civil = |s: &str| s.parse::<jiff::civil::DateTime>().unwrap();
    assert_eq!(
        local_instant(&zone, civil("2030-11-03T01:30:00")).unwrap(),
        None
    );
    assert_eq!(
        local_instant(&zone, civil("2030-11-03T02:30:00")).unwrap(),
        rfc3339("2030-11-03T07:30:00Z").ok()
    );
}
