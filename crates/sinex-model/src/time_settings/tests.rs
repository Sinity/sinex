use super::*;

fn ts(unix: i64) -> Timestamp {
    Timestamp::from_unix_secs(unix).unwrap()
}

fn midnight_settings() -> TimeSettings {
    TimeSettings::new("Europe/Warsaw", 0, 0).unwrap()
}

#[devkit::test]
fn spring_forward_day_is_23_hours() {
    let c = midnight_settings();
    // 2024-03-31 noon local.
    let day = c.day(ts(1_711_879_200)).unwrap();
    let len = c.day_end(day).unwrap().unix_ns() - c.day_start(day).unwrap().unix_ns();
    assert_eq!(len, 23 * 3_600_000_000_000);
}

#[devkit::test]
fn fall_back_day_is_25_hours() {
    let c = midnight_settings();
    let day = c.day(ts(1_730_026_800)).unwrap();
    // Local midnight 2024-10-27 00:00 CEST is 2024-10-26 22:00 UTC.
    assert_eq!(c.day_start(day).unwrap(), ts(1_729_980_000));
    let len = c.day_end(day).unwrap().unix_ns() - c.day_start(day).unwrap().unix_ns();
    assert_eq!(len, 25 * 3_600_000_000_000);
}

#[devkit::test]
fn repeated_hour_at_fall_back_is_two_buckets() {
    let c = midnight_settings();
    // 2024-10-27: 02:30 CEST is 00:30 UTC; 02:30 CET is 01:30 UTC.
    let first = c.hour_start(ts(1_729_989_000)).unwrap();
    let second = c.hour_start(ts(1_729_992_600)).unwrap();
    assert_eq!(first, ts(1_729_987_200), "02:00 CEST is 00:00 UTC");
    assert_eq!(second, ts(1_729_990_800), "02:00 CET is 01:00 UTC");
    assert_eq!(c.hour_end(first).unwrap(), second);
}

#[devkit::test]
fn late_evening_stays_in_its_local_day() {
    let c = midnight_settings();
    // 2024-06-15 23:30 CEST.
    assert_eq!(
        c.day(ts(1_718_487_000)).unwrap(),
        jiff::civil::date(2024, 6, 15)
    );
    assert_eq!(c.hour_start(ts(1_718_455_040)).unwrap(), ts(1_718_452_800));
}

#[devkit::test]
fn logical_day_starts_at_four() {
    let c = TimeSettings::new("Europe/Warsaw", 4, 0).expect("fixture day setting");
    // 2024-06-15 03:59 CEST belongs to the 14th; 04:00 to the 15th.
    assert_eq!(
        c.day(ts(1_718_416_740)).unwrap(),
        jiff::civil::date(2024, 6, 14)
    );
    assert_eq!(
        c.day(ts(1_718_416_800)).unwrap(),
        jiff::civil::date(2024, 6, 15)
    );
    assert_eq!(
        c.day_start(jiff::civil::date(2024, 6, 15)).unwrap(),
        ts(1_718_416_800)
    );
}

#[devkit::test]
fn unknown_zone_is_an_error_not_utc() {
    assert!(matches!(
        TimeSettings::new("Not/A_Zone", 4, 0),
        Err(TimeSettingsError::UnknownZone(_))
    ));
    assert!(matches!(
        TimeSettings::new("UTC", 24, 0),
        Err(TimeSettingsError::BadDayStart(24, 0))
    ));
}

#[test]
fn parsed_settings_keep_the_exact_day_start_and_zone() {
    let settings = TimeSettings::from_parts(
        jiff::tz::TimeZone::get("UTC").unwrap(),
        jiff::civil::Time::constant(6, 30, 15, 0),
    )
    .unwrap();
    let before = Timestamp::from_unix_secs(1_718_433_014).unwrap();
    let after = Timestamp::from_unix_secs(1_718_433_015).unwrap();
    assert_ne!(settings.day(before).unwrap(), settings.day(after).unwrap());
    assert_eq!(
        settings.day_start(settings.day(after).unwrap()).unwrap(),
        after
    );
}

#[devkit::test]
fn logical_day_boundaries_and_membership_match_shared_gap_and_fold_cases() {
    let zone = TimeZone::get("Europe/Warsaw").unwrap();
    let shared =
        query_language::time::DaySetting::new(zone.clone(), Time::constant(2, 30, 0, 0)).unwrap();
    let settings = TimeSettings::from_parts(zone, Time::constant(2, 30, 0, 0)).unwrap();
    for date in ["2026-03-29", "2026-10-25"] {
        let date: Date = date.parse().unwrap();
        let bounds = shared.day(date).unwrap();
        assert_eq!(
            settings.day_start(date).unwrap().unix_ns(),
            bounds.start.as_nanosecond()
        );
        assert_eq!(
            settings.day_end(date).unwrap().unix_ns(),
            bounds.end.as_nanosecond()
        );
    }
    for instant in [
        "2026-03-29T00:59:59Z",
        "2026-03-29T01:00:00Z",
        "2026-10-25T00:15:00Z",
        "2026-10-25T00:30:00Z",
        "2026-10-25T01:15:00Z",
    ] {
        let instant: jiff::Timestamp = instant.parse().unwrap();
        assert_eq!(
            settings
                .day(Timestamp::from_unix_ns(instant.as_nanosecond()).unwrap())
                .unwrap(),
            shared.logical_day(instant).unwrap()
        );
    }
    let gap: Date = "2026-03-29".parse().unwrap();
    assert_eq!(
        settings.day_start(gap).unwrap().unix_ns(),
        "2026-03-29T01:00:00Z"
            .parse::<jiff::Timestamp>()
            .unwrap()
            .as_nanosecond()
    );
    let repeated: jiff::Timestamp = "2026-10-25T01:15:00Z".parse().unwrap();
    assert_eq!(
        settings
            .day(Timestamp::from_unix_ns(repeated.as_nanosecond()).unwrap())
            .unwrap(),
        "2026-10-25".parse::<Date>().unwrap()
    );
}

#[devkit::test]
fn hour_keys_follow_a_day_start_in_the_warsaw_gap_or_fold() {
    let settings = TimeSettings::new("Europe/Warsaw", 2, 30).unwrap();
    let at = |s: &str| {
        Timestamp::from_unix_ns(s.parse::<jiff::Timestamp>().unwrap().as_nanosecond()).unwrap()
    };
    for (date, first, cut, last) in [
        ("2026-03-29", "00:00", "01:00", "02:00"),
        ("2026-10-25", "00:00", "00:30", "01:00"),
    ] {
        let instant = |clock| at(&format!("{date}T{clock}:00Z"));
        let cut = instant(cut);
        let before = Timestamp::from_unix_ns(cut.unix_ns() - 1).unwrap();
        assert_eq!(settings.hour_start(before).unwrap(), instant(first));
        assert_eq!(settings.hour_end(instant(first)).unwrap(), cut);
        assert_eq!(settings.hour_start(cut).unwrap(), cut);
        assert_eq!(settings.hour_end(cut).unwrap(), instant(last));
        assert_eq!(
            settings.day(before).unwrap().tomorrow().unwrap(),
            settings.day(cut).unwrap()
        );
    }
    let second = at("2026-10-25T01:00:00Z");
    assert_eq!(
        settings.hour_start(at("2026-10-25T01:30:00Z")).unwrap(),
        second
    );
    assert_eq!(
        settings.hour_end(second).unwrap(),
        at("2026-10-25T02:00:00Z")
    );
}

#[devkit::test]
fn logical_day_setting_requires_an_explicit_named_zone() {
    let settings = TimeSettings::from_parts(
        TimeZone::fixed(jiff::tz::offset(2)),
        Time::constant(4, 0, 0, 0),
    );
    assert!(matches!(settings, Err(TimeSettingsError::UnknownZone(_))));
}

#[devkit::test]
fn a_half_hour_change_partitions_both_occurrences_by_offset() {
    let settings = TimeSettings::new("Australia/Lord_Howe", 4, 30).unwrap();
    let instant = |s: &str| {
        Timestamp::from_unix_ns(s.parse::<jiff::Timestamp>().unwrap().as_nanosecond()).unwrap()
    };
    for (date, boundaries, day_cut, changed_clock, offset) in [
        (
            "2026-04-04",
            [
                "14:00", "15:00", "15:30", "16:30", "17:30", "18:00", "18:30",
            ],
            "18:00",
            1,
            37_800,
        ),
        (
            "2026-10-03",
            [
                "14:30", "15:30", "16:00", "17:00", "17:30", "18:00", "19:00",
            ],
            "17:30",
            2,
            39_600,
        ),
    ] {
        let local = format!("{date}T{}:00Z", boundaries[1])
            .parse::<jiff::Timestamp>()
            .unwrap()
            .to_zoned(settings.0.zone().clone());
        assert_eq!(
            (local.hour(), local.minute(), local.offset().seconds()),
            (changed_clock, 30, offset)
        );
        let before = date.parse::<Date>().unwrap();
        for pair in boundaries.windows(2) {
            let start = instant(&format!("{date}T{}:00Z", pair[0]));
            let end = instant(&format!("{date}T{}:00Z", pair[1]));
            let last = Timestamp::from_unix_ns(end.unix_ns() - 1).unwrap();
            let expected = if pair[0] < day_cut {
                before
            } else {
                before.tomorrow().unwrap()
            };
            assert_eq!(settings.day(start).unwrap(), expected);
            assert_eq!(settings.day(last).unwrap(), expected);
            assert_eq!(settings.hour_start(start).unwrap(), start);
            assert_eq!(settings.hour_start(last).unwrap(), start);
            assert_eq!(settings.hour_end(start).unwrap(), end);
        }
    }
}

#[devkit::test]
fn whole_hour_days_keep_the_same_periods_across_warsaw_clock_changes() {
    let c = TimeSettings::new("Europe/Warsaw", 4, 0).unwrap();
    // In this interval Warsaw always moves in whole hours, at an hour
    // boundary. The former local floor therefore equals the UTC floor.
    let first = jiff::Timestamp::from_second(1_356_998_400).unwrap();
    let zone = c.0.zone();
    assert_eq!(zone.to_offset(first).seconds() % 3600, 0);
    for change in zone
        .following(first)
        .take_while(|t| t.timestamp().as_second() < 1_798_761_600)
    {
        let at = change.timestamp().as_second();
        assert_eq!(at % 3600, 0);
        assert_eq!(change.offset().seconds() % 3600, 0);
        for start in [at - 3600, at, at + 3600] {
            assert_eq!(c.hour_start(ts(start + 1800)).unwrap(), ts(start));
            assert_eq!(c.hour_end(ts(start)).unwrap(), ts(start + 3600));
        }
    }
}
