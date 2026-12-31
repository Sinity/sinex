use super::*;

const HOUR: i64 = 3600;
const GIB: u64 = 1 << 30;

fn at(seconds: i64) -> Timestamp {
    Timestamp::from_unix_secs(seconds).unwrap()
}

fn disk(history: &mut History, seconds: i64, free: u64) -> Volume {
    history
        .observe(at(seconds), [("store".into(), Ok((7, free)))])
        .remove(0)
}

#[test]
fn a_shared_filesystem_counts_available_bytes_and_combined_consumption_once() {
    let mut history = History::default();
    let mut observe = |hour: i64| {
        let free = 10_000 - 100 * hour as u64;
        history.observe(
            at(hour * HOUR),
            [
                ("store".into(), Ok((7, free))),
                ("broker".into(), Ok((7, free))),
                ("database".into(), Ok((8, 6000))),
                ("offline".into(), Err("permission denied".into())),
            ],
        )
    };
    // Five hours do not establish a trend.
    for hour in 0..=5 {
        let early = observe(hour);
        assert_eq!(early.len(), 3);
        assert!(early.iter().all(|v| v.seconds_left.is_none()));
        assert!(early.iter().all(|v| v.consumed_bytes.is_none()));
    }
    observe(6);
    observe(7);
    let last = observe(8);
    let shared = last.iter().find(|v| v.filesystem == Some(7)).unwrap();
    assert_eq!(shared.components, ["store", "broker"]);
    assert_eq!(shared.available_bytes, Some(9200));
    assert_eq!(shared.consumed_bytes, Some(800));
    assert!(shared.seconds_left.unwrap().abs_diff(92 * 3600) <= 1);
    let flat = last.iter().find(|v| v.filesystem == Some(8)).unwrap();
    assert_eq!((flat.consumed_bytes, flat.seconds_left), (Some(0), None));
    assert_eq!(flat.reason.as_deref(), Some("no observed growth"));
    assert!(
        last.iter()
            .any(|v| v.reason.as_deref() == Some("permission denied"))
    );
}

#[test]
fn thresholds_lie_between_a_minute_more_and_a_minute_less() {
    for (days, seconds, expected) in [
        (14, 60, None),
        (14, -60, Some("passive")),
        (3, 60, Some("passive")),
        (3, -60, Some("interrupt")),
    ] {
        let mut history = History::default();
        let end = days * 86400 + seconds;
        let mut last = None;
        // One byte a second, down to `end` bytes.
        for hour in 0..=8 {
            let free = end + (8 - hour) * HOUR;
            last = Some(disk(&mut history, hour * HOUR, free as u64));
        }
        assert_eq!(last.unwrap().warning(), expected, "{days} days {seconds} s");
    }
}

#[test]
fn space_taken_and_given_back_is_not_growth_but_a_steady_fill_is() {
    // A sample every ten minutes. After a quiet day, builds twice a day take
    // a fifth of the free space for an hour.
    let mut history = History::default();
    let quiet: i64 = 54 * 6;
    for sample in 0..quiet {
        let hour = sample / 6;
        let free = if [26, 38, 50].contains(&hour) {
            80
        } else {
            100
        } * GIB;
        let volume = disk(&mut history, sample * 600, free);
        assert_eq!(volume.warning(), None, "hour {hour}: {volume:?}");
    }
    // The same disk filling at 10 GiB an hour warns while there is room.
    let mut warned = Vec::new();
    for sample in 0..60 {
        let free = 100 * GIB - sample * 10 * GIB / 6;
        let volume = disk(&mut history, (quiet + sample as i64) * 600, free);
        if volume.warning() == Some("interrupt") {
            warned.push(free / GIB);
        }
    }
    assert!(
        warned[0] >= 25,
        "first interrupted with {} GiB left",
        warned[0]
    );
}

#[test]
fn a_rapid_fill_after_three_quiet_days_warns_with_six_hours_still_free() {
    let mut history = History::default();
    for hour in 0..=72 {
        disk(&mut history, hour * HOUR, 114 * GIB);
    }
    // At 10 GiB/hour, after five hours 64 GiB will last only 6.4 more.
    // The full three-day trend alone would still predict over two weeks.
    for hour in 1..5 {
        disk(
            &mut history,
            (72 + hour) * HOUR,
            (114 - 10 * hour as u64) * GIB,
        );
    }
    let fill = disk(&mut history, 77 * HOUR, 64 * GIB);
    assert_eq!(fill.warning(), Some("interrupt"));
    assert_eq!(fill.first_sample, Some(at(53 * HOUR)));
    let reading = fill.reading().unwrap();
    assert_eq!(reading.measures["window_seconds"], 86400.);
    assert_eq!(
        reading.measures["seconds_left"],
        fill.seconds_left.unwrap() as f64
    );
}

#[test]
fn a_quiet_last_day_does_not_hide_a_longer_decline() {
    let mut history = History::default();
    for hour in 0..72 {
        let free = 25 + 2 * (48 - hour).max(0);
        disk(&mut history, hour * HOUR, free as u64 * GIB);
    }
    let paused = disk(&mut history, 72 * HOUR, 25 * GIB);
    // The full window lost 96 GiB in 72 hours. Its two period means
    // imply a slightly faster rate, capped by that measured loss.
    assert_eq!(paused.first_sample, Some(at(0)));
    assert_eq!(paused.warning(), Some("interrupt"));
    assert_eq!(
        paused.runway(),
        "disk: 18 h 45 min until the filesystem of store is full"
    );
    let full = disk(&mut history, 73 * HOUR, 0);
    assert_eq!(full.runway(), "disk: the filesystem of store is full");
}

#[test]
fn a_restart_continues_from_the_stored_samples() {
    let mut running = History::default();
    let samples: Vec<(u64, Timestamp, u64)> = (0..12)
        .map(|hour| (7, at(hour * HOUR), 5000 - 100 * hour as u64))
        .collect();
    for (_, time, free) in &samples {
        running.observe(*time, [("store".into(), Ok((7, *free)))]);
    }
    let mut restarted = History::default();
    restarted.resume(samples);
    let (kept, resumed) = (
        disk(&mut running, 14 * HOUR, 3600),
        disk(&mut restarted, 14 * HOUR, 3600),
    );
    assert!(resumed.seconds_left.is_some());
    assert_eq!(kept.seconds_left, resumed.seconds_left);
    // Samples of a clock that was ahead are dropped, not counted.
    let earlier = disk(&mut restarted, HOUR, 4900);
    assert_eq!(earlier.reason.as_deref(), Some("insufficient history"));
}

#[test]
fn a_missing_sample_preserves_the_three_day_window_and_its_low() {
    let mut history = History::default();
    for hour in 0..=71 {
        let free = if hour == 0 { 900 } else { 2000 };
        disk(&mut history, hour * HOUR, free);
    }
    let failed = history.observe(
        at(72 * HOUR - 60),
        [("store".into(), Err("unavailable".into()))],
    );
    assert_eq!(failed[0].reason.as_deref(), Some("unavailable"));
    let end = disk(&mut history, 72 * HOUR, 2000);
    assert_eq!(end.first_sample, Some(at(0)));
    assert_eq!(end.lowest_available_bytes, Some(900));
    assert_eq!(end.consumed_bytes, Some(0));
    assert_eq!(
        end.reading().unwrap().measures["lowest_available_bytes"],
        900.
    );
    let next = disk(&mut history, 73 * HOUR, 2000);
    assert_eq!(next.first_sample, Some(at(HOUR)));
    assert_eq!(next.lowest_available_bytes, Some(2000));
    let stale = next.current(at(73 * HOUR + 181).unix_ns());
    assert_eq!(stale.reason.as_deref(), Some("stale observation"));
    assert!(stale.available_bytes.is_none() && stale.seconds_left.is_none());
}

#[test]
fn released_scratch_space_cannot_predict_a_full_disk() {
    let mut history = History::default();
    for hour in 0..12 {
        disk(
            &mut history,
            hour * HOUR,
            if hour < 7 { 100 } else { 5 } * GIB,
        );
    }
    let recovered = disk(&mut history, 12 * HOUR, 100 * GIB);
    assert_eq!(recovered.net_growth_bytes, Some(0));
    assert_eq!(recovered.lowest_available_bytes, Some(5 * GIB));
    assert_eq!(recovered.window_seconds, Some(12 * 3600));
    assert_eq!(recovered.seconds_left, None);
    assert_eq!(recovered.warning(), None);
    let retained = disk(&mut history, 13 * HOUR, 99 * GIB);
    assert_eq!(retained.lowest_available_bytes, Some(5 * GIB));
    assert_eq!(retained.consumed_bytes, Some(GIB));
    assert_eq!(retained.seconds_left, Some(99 * 13 * 3600));
    assert_eq!(retained.warning(), None);
}
