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
