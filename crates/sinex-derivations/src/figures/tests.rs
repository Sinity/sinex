use super::*;
use crate::fusion::tests::{atuin, fuse_events, zsh};
use sinex_model::event_types::CommandExecuted;
use sinex_model::event_types::machine::JournalEntry;
use sinex_model::{Class, MaterialId, Origin, ReadingOrder, RecordLocation};

const T: i64 = 1_718_438_400; // 2024-06-15 10:00 CEST

fn at(secs: i64) -> Timestamp {
    Timestamp::from_unix_secs(T + secs).unwrap()
}

/// A command Atuin recorded and no other shell saw.
fn command(secs: i64, cwd: &str, exit: Option<i64>) -> Event {
    crate::fusion::tests::captured(
        &CommandExecuted {
            native_id: format!("r{secs}"),
            command: "c".into(),
            cwd: cwd.into(),
            session: "s".into(),
            hostname: "box:u".into(),
            started_at: at(secs),
            duration_ns: None,
            exit_code: exit,
            deleted_at: None,
            author: None,
            intent: None,
            shell: None,
            extra: Default::default(),
        },
        "terminal.atuin-history",
        Class::Open,
    )
}

/// A focus interval the compositor recorded.
fn focus(app: &str, from: i64, to: Option<i64>) -> Event {
    crate::observed::tests::hyprland(app, "", (T + from) as f64, to.map(|to| (T + to) as f64))
}

fn journal(secs: i64, priority: u8) -> Event {
    journal_from(secs, priority, false)
}

fn journal_from(secs: i64, priority: u8, from_sinex: bool) -> Event {
    Event::build(
        &JournalEntry {
            cursor: format!("c{secs}"),
            logged_at: Some(at(secs)),
            boot_id: None,
            hostname: None,
            message: Some("m".into()),
            priority: Some(priority),
            unit: Some("a.service".into()),
            user_unit: None,
            identifier: None,
            pid: None,
            uid: None,
            command: None,
            transport: None,
            from_sinex,
            fields: Default::default(),
        },
        "machine.journald",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        [0; 32],
        Class::Open,
    )
    .unwrap()
}

fn key(metric: &str) -> MetricDayKey {
    MetricDayKey {
        metric: metric.into(),
        day: "2024-06-15".parse().unwrap(),
    }
}

fn env(now: i64) -> Env {
    Env::at(
        Timestamp::from_unix_secs(T + now).unwrap(),
        sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 4, 0)
            .expect("fixture day setting"),
    )
}

/// The hourly figures of `metric` from `inputs`, as the runner reads them.
fn hourly(metric: &str, inputs: &[Event], now: i64) -> Vec<MetricFigure> {
    let env = env(now);
    let q = HourlyMetrics.inputs(&key(metric), &env).unwrap();
    let window: Vec<Event> = inputs
        .iter()
        .filter(|e| q.admits(e).unwrap())
        .cloned()
        .collect();
    HourlyMetrics
        .compute(&key(metric), &window, &env)
        .outputs
        .iter()
        .map(|e| e.payload_as::<MetricFigure>().unwrap())
        .collect()
}

fn total_at(figures: &[MetricFigure], secs: i64) -> &MetricFigure {
    figures
        .iter()
        .find(|f| f.period_start == at(secs) && f.dimension.is_empty())
        .unwrap()
}

#[devkit::test]
fn the_hourly_inputs_are_every_type_a_metric_counts() {
    let mut declared: Vec<&str> = HourlyMetrics::INPUTS.to_vec();
    let mut counted: Vec<String> = METRICS
        .iter()
        .flat_map(|m| m.records.kinds())
        .map(|k| k.event_type)
        .collect();
    declared.sort_unstable();
    counted.sort_unstable();
    counted.dedup();
    assert_eq!(declared, counted);
    for t in declared {
        assert!(sinex_model::event_types::find(t).is_some(), "{t}");
    }
}

#[devkit::test]
fn an_hour_counts_its_commands_and_breaks_them_down() {
    let inputs = [
        command(10, "/a", Some(0)),
        command(20, "/a", Some(1)),
        command(30, "/b", None),
        command(3700, "/c", Some(0)),
    ];
    let commands = hourly("shell.commands", &inputs, 100_000);
    let first = total_at(&commands, 0);
    assert_eq!(first.value, Some(3.0));
    assert_eq!(first.rows, 3);
    assert_eq!(first.period_end, at(3600));
    let a = commands
        .iter()
        .find(|f| f.dimension == "cwd" && f.dimension_value == "/a")
        .unwrap();
    assert_eq!(a.value, Some(2.0));
    assert_eq!(total_at(&commands, 3600).value, Some(1.0));

    let failed = hourly("shell.failed_ratio", &inputs, 100_000);
    let first = total_at(&failed, 0);
    assert_eq!(first.value, Some(0.5), "the unknown exit is left out");
    assert_eq!((first.numerator, first.denominator), (Some(1.0), Some(2.0)));
}

#[devkit::test]
fn a_ratio_of_nothing_known_has_no_value() {
    let failed = hourly("shell.failed_ratio", &[command(10, "/a", None)], 100_000);
    assert_eq!(total_at(&failed, 0).value, None);
}

#[devkit::test]
fn a_day_key_emits_only_its_busy_hours() {
    let out = hourly(
        "shell.commands",
        &[command(10, "/a", Some(0)), command(7200, "/a", Some(0))],
        100_000,
    );
    let totals: Vec<&MetricFigure> = out.iter().filter(|f| f.dimension.is_empty()).collect();
    assert_eq!(totals.len(), 2, "hours with nothing counted have no figure");
    assert!(
        totals
            .iter()
            .all(|f| f.grain == "hour" && f.day == "2024-06-15")
    );
}

#[devkit::test]
fn seconds_are_clipped_to_each_hour_and_overlaps_count_once() {
    let out = hourly(
        "focus.seconds",
        &[
            // From the day before the hour to ten minutes into it.
            focus("vim", -1200, Some(600)),
            focus("web", 600, Some(3000)),
            focus("web", 2900, Some(3100)),
        ],
        100_000,
    );
    assert_eq!(total_at(&out, 0).value, Some(3100.0));
    let web = out
        .iter()
        .find(|f| f.period_start == at(0) && f.dimension_value == "web")
        .unwrap();
    assert_eq!(web.value, Some(2500.0));
    assert_eq!(total_at(&out, -3600).value, Some(1200.0));
}

#[devkit::test]
fn an_open_focus_counts_up_to_now() {
    let out = hourly("focus.seconds", &[focus("vim", 0, None)], 900);
    assert_eq!(total_at(&out, 0).value, Some(900.0));
}

#[devkit::test]
fn a_play_of_unknown_length_counts_no_seconds() {
    let mut play = crate::observed::tests::mpris("Song", "Artist", T as f64, None, 0.0);
    play.payload["length_us"] = Value::Null;
    let seconds = hourly("music.listen_seconds", std::slice::from_ref(&play), 900);
    assert!(seconds.is_empty(), "{seconds:?}");
    let plays = hourly("music.plays", &[play], 900);
    assert_eq!(total_at(&plays, 0).value, Some(1.0));
}

#[devkit::test]
fn a_command_two_shells_saw_counts_once_and_one_shell_alone_counts_once() {
    let base = T as f64;
    let shells = [
        atuin("both", base + 10.0, 0),
        zsh("both", base + 10.4),
        zsh("zsh only", base + 100.0),
    ];
    let mut inputs = fuse_events(crate::fusion::commands(), &shells);
    assert_eq!(inputs.len(), 1, "the pair fuses, the lone record does not");
    inputs.extend(shells);
    let commands = hourly("shell.commands", &inputs, 100_000);
    let total = total_at(&commands, 0);
    assert_eq!(total.value, Some(2.0));
    assert_eq!(total.rows, 2);
}

#[devkit::test]
fn a_command_fused_across_a_day_start_counts_on_the_fused_record_day_only() {
    // The day starts at 04:00 local, 6 h before T. Atuin's record starts
    // half a second after it and zsh's half a second before it.
    let start = (T - 6 * 3600) as f64;
    let shells = [atuin("edge", start + 0.5, 0), zsh("edge", start - 0.5)];
    let mut inputs = fuse_events(crate::fusion::commands(), &shells);
    assert_eq!(inputs.len(), 1);
    inputs.extend(shells);
    let fused = &inputs[0];
    let view = KeyView {
        event_type: &fused.event_type,
        ts_orig: fused.ts_orig.at,
        payload: &fused.payload,
    };
    let keys = HourlyMetrics.keys_for(&view, &env(100_000));
    assert!(keys.contains(&MetricDayKey {
        metric: "shell.commands".into(),
        day: "2024-06-14".parse().unwrap()
    }));
    assert!(keys.contains(&key("shell.commands")));
    let today = hourly("shell.commands", &inputs, 100_000);
    let counted: f64 = today
        .iter()
        .filter(|f| f.dimension.is_empty())
        .filter_map(|f| f.value)
        .sum();
    assert_eq!(counted, 1.0);
    let env = env(100_000);
    let yesterday = MetricDayKey {
        metric: "shell.commands".into(),
        day: "2024-06-14".parse().unwrap(),
    };
    let q = HourlyMetrics.inputs(&yesterday, &env).unwrap();
    let window: Vec<Event> = inputs
        .iter()
        .filter(|e| q.admits(e).unwrap())
        .cloned()
        .collect();
    assert!(
        HourlyMetrics
            .compute(&yesterday, &window, &env)
            .outputs
            .is_empty(),
        "zsh's record is a member of today's fused command"
    );
}

#[devkit::test]
fn counts_of_a_family_without_fusion_are_per_source() {
    let inputs = [
        focus("kitty", 10, Some(100)),
        crate::observed::tests::activitywatch("kitty", "", (T + 10) as f64, (T + 100) as f64),
    ];
    let switches = hourly("focus.switches", &inputs, 100_000);
    assert_eq!(total_at(&switches, 0).value, Some(2.0));
    let per_source: Vec<_> = switches
        .iter()
        .filter(|f| f.dimension == "source")
        .map(|f| (f.dimension_value.as_str(), f.value))
        .collect();
    assert_eq!(
        per_source,
        [
            ("desktop.activitywatch", Some(1.0)),
            ("state.intervals", Some(1.0))
        ]
    );
    let seconds = hourly("focus.seconds", &inputs, 100_000);
    assert_eq!(total_at(&seconds, 0).value, Some(90.0), "time is the union");
}

#[devkit::test]
fn an_old_open_interval_stops_counting_at_its_day_end() {
    // Opened at 10:00 two years ago and never ended: it covers that day
    // until 04:00 the next morning, not every day until today.
    let now = 2 * 365 * 86_400;
    let e = focus("vim", 0, None);
    let view = KeyView {
        event_type: &e.event_type,
        ts_orig: e.ts_orig.at,
        payload: &e.payload,
    };
    assert_eq!(
        HourlyMetrics.keys_for(&view, &env(now)),
        vec![key("focus.seconds"), key("focus.switches")]
    );
    let out = hourly("focus.seconds", &[e], now);
    let seconds: f64 = out
        .iter()
        .filter(|f| f.dimension.is_empty())
        .filter_map(|f| f.value)
        .sum();
    assert_eq!(seconds, 18.0 * 3600.0);
}

#[devkit::test]
fn a_long_interval_dirties_every_day_it_covers() {
    let e = focus("vim", 0, Some(2 * 86_400));
    let view = KeyView {
        event_type: &e.event_type,
        ts_orig: e.ts_orig.at,
        payload: &e.payload,
    };
    let keys = HourlyMetrics.keys_for(&view, &env(3 * 86_400));
    let seconds: Vec<&MetricDayKey> = keys
        .iter()
        .filter(|k| k.metric == "focus.seconds")
        .collect();
    assert_eq!(seconds.len(), 3);
    let switches = keys.iter().filter(|k| k.metric == "focus.switches");
    assert_eq!(switches.count(), 1, "a switch is counted on its day only");
}

#[devkit::test]
fn seconds_read_every_interval_running_into_the_day() {
    let q = HourlyMetrics
        .inputs(&key("focus.seconds"), &env(0))
        .unwrap();
    let overlapping: Vec<_> = q.intervals.iter().map(|k| k.event_type).collect();
    assert_eq!(overlapping, ["state.interval", "window.span"]);
    assert!(
        q.before.is_empty(),
        "the latest earlier interval is not enough"
    );
    let q = HourlyMetrics
        .inputs(&key("shell.commands"), &env(0))
        .unwrap();
    assert!(q.intervals.is_empty() && q.before.is_empty());
}

#[devkit::test]
fn a_day_is_the_logical_day() {
    let out = hourly(
        "shell.commands",
        &[
            command(0, "/a", Some(0)),
            command(-7 * 3600, "/early", Some(0)),
        ],
        100_000,
    );
    let total: f64 = out
        .iter()
        .filter(|f| f.dimension.is_empty())
        .filter_map(|f| f.value)
        .sum();
    assert_eq!(total, 1.0, "03:00 belongs to the 14th");
}

#[devkit::test]
fn only_error_entries_count_as_journal_errors() {
    let out = hourly(
        "machine.journal_errors",
        &[
            journal(10, 3),
            journal(20, 4),
            journal(30, 0),
            journal_from(40, 3, true),
        ],
        100_000,
    );
    assert_eq!(total_at(&out, 0).value, Some(2.0));
    assert!(
        out.iter()
            .any(|f| f.dimension == "unit" && f.dimension_value == "a.service")
    );
}

#[devkit::test]
fn a_day_adds_up_its_hours() {
    let env = env(100_000);
    let inputs = [
        command(10, "/a", Some(1)),
        command(3700, "/a", Some(0)),
        command(7300, "/b", Some(0)),
    ];
    let mut out = Vec::new();
    for metric in ["shell.commands", "shell.failed_ratio"] {
        let hours: Vec<Event> = HourlyMetrics.compute(&key(metric), &inputs, &env).outputs;
        let q = DailyMetrics.inputs(&key(metric), &env).unwrap();
        assert!(hours.iter().all(|h| q.admits(h).unwrap()));
        let view = KeyView {
            event_type: &hours[0].event_type,
            ts_orig: hours[0].ts_orig.at,
            payload: &hours[0].payload,
        };
        assert_eq!(DailyMetrics.keys_for(&view, &env), vec![key(metric)]);
        out.extend(
            DailyMetrics
                .compute(&key(metric), &hours, &env)
                .outputs
                .into_iter()
                .map(|e| e.payload_as::<MetricFigure>().unwrap()),
        );
    }
    let total = |metric: &str| {
        out.iter()
            .find(|f| f.metric == metric && f.dimension.is_empty())
            .unwrap()
    };
    assert_eq!(total("shell.commands").value, Some(3.0));
    assert_eq!(total("shell.commands").grain, "day");
    assert_eq!(total("shell.commands").period_start, at(-6 * 3600));
    assert_eq!(total("shell.failed_ratio").value, Some(1.0 / 3.0));
    let a = out
        .iter()
        .find(|f| f.metric == "shell.commands" && f.dimension_value == "/a")
        .unwrap();
    assert_eq!(a.value, Some(2.0));
}

fn presence(from: i64, to: i64) -> Event {
    use sinex_model::event_types::desktop::PresenceInterval;
    let parent = zsh("p", T as f64);
    derived(
        &PresenceInterval {
            scope: "box".into(),
            day: "2024-06-15".into(),
            started_at: at(from),
            ended_at: at(to),
            state: "present".into(),
            method: "physical".into(),
            support: vec![],
            claims: vec![],
            contradictions: vec![],
            profile: "presence/v1".into(),
        },
        "presence.intervals",
        [&parent],
    )
    .unwrap()
}

#[devkit::test]
fn a_presence_interval_crossing_the_day_cut_contributes_ten_minutes_to_each_day() {
    let env = Env::at(
        at(86400),
        sinex_model::time_settings::TimeSettings::new("UTC", 4, 30).unwrap(),
    );
    // at(0) is 08:00 UTC. The interval is 04:20–04:40.
    let input = presence(-13200, -12000);
    let keys = HourlyMetrics.keys_for(
        &KeyView {
            event_type: &input.event_type,
            ts_orig: input.ts_orig.at,
            payload: &input.payload,
        },
        &env,
    );
    assert_eq!(keys.len(), 2);
    for (key, (start, end)) in keys.iter().zip([(-14400, -12600), (-12600, -10800)]) {
        let hours = HourlyMetrics
            .compute(key, std::slice::from_ref(&input), &env)
            .outputs;
        assert_eq!(hours.len(), 1);
        let hour = hours[0].payload_as::<MetricFigure>().unwrap();
        assert_eq!((hour.period_start, hour.period_end), (at(start), at(end)));
        assert_eq!(hour.value, Some(600.0));
        let days = DailyMetrics.compute(key, &hours, &env).outputs;
        assert_eq!(
            days[0].payload_as::<MetricFigure>().unwrap().value,
            Some(600.0)
        );
    }
}

#[devkit::test]
fn activity_seconds_use_supported_presence_and_keep_afk_claims_as_inputs_only() {
    use sinex_model::event_types::desktop::PresenceSpan;
    let present = presence(10, 30);
    let report = Event::build(
        &PresenceSpan {
            scope: None,
            host: None,
            database_generation: "fixture-generation".into(),
            bucket: "afk_box".into(),
            row: 1,
            started_at: at(0),
            ended_at: at(3600),
            status: Some("not-afk".into()),
        },
        "desktop.activitywatch",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(0),
        [0; 32],
        Class::Open,
    )
    .unwrap();
    let out = hourly("activity.active_seconds", &[present, report], 100_000);
    assert_eq!(total_at(&out, 0).value, Some(20.0));
}

#[devkit::test]
fn a_day_with_an_unknown_hour_has_an_unknown_sum() {
    let env = env(100_000);
    let inputs = [command(10, "/a", Some(1)), command(3700, "/a", Some(0))];
    for (metric, unknown) in [
        ("shell.commands", "value"),
        ("shell.failed_ratio", "value"),
        ("shell.failed_ratio", "numerator"),
        ("shell.failed_ratio", "denominator"),
    ] {
        let key = key(metric);
        let mut hours = HourlyMetrics.compute(&key, &inputs, &env).outputs;
        for hour in &mut hours {
            if hour.payload_as::<MetricFigure>().unwrap().period_start == at(3600) {
                hour.payload[unknown] = Value::Null;
            }
        }
        let day = DailyMetrics.compute(&key, &hours, &env);
        assert_eq!(
            day.outputs.len(),
            if metric == "shell.commands" { 3 } else { 1 }
        );
        for output in day.outputs {
            let figure = output.payload_as::<MetricFigure>().unwrap();
            assert_eq!(figure.value, None, "{metric}: {unknown}");
            match unknown {
                "numerator" => assert_eq!(figure.numerator, None),
                "denominator" => assert_eq!(figure.denominator, None),
                _ => {}
            }
            assert_eq!(figure.rows, 2);
        }
    }
}

// Keys recompute their entire output set, so a late hour does not reopen a bucket.
#[devkit::test]
fn late_hour_does_not_reopen_finished_day() {
    let env = env(100_000);
    let key = key("shell.commands");
    let first = [command(3700, "/a", Some(0))];
    let mut hours = HourlyMetrics.compute(&key, &first, &env).outputs;
    assert_eq!(DailyMetrics.key_state(&key, &env), KeyState::Closed);
    let before = DailyMetrics.compute(&key, &hours, &env);
    assert_eq!(before.outputs.len(), 3);

    let earlier = [command(10, "/b", Some(0))];
    let late = HourlyMetrics.compute(&key, &earlier, &env).outputs;
    assert!(!late.is_empty());
    let input = &late[0];
    assert_eq!(
        DailyMetrics.keys_for(
            &KeyView {
                event_type: &input.event_type,
                ts_orig: input.ts_orig.at,
                payload: &input.payload
            },
            &env,
        ),
        vec![key.clone()],
    );
    hours.extend(late);
    let after = DailyMetrics.compute(&key, &hours, &env);
    assert_eq!(DailyMetrics.key_state(&key, &env), KeyState::Closed);
    let figures: Vec<_> = after
        .outputs
        .iter()
        .map(|event| event.payload_as::<MetricFigure>().unwrap())
        .collect();
    let dimensions: std::collections::BTreeSet<_> = figures
        .iter()
        .map(|figure| (&figure.dimension, &figure.dimension_value))
        .collect();
    assert_eq!(figures.len(), 4);
    assert_eq!(dimensions.len(), figures.len());
    let total = figures
        .iter()
        .find(|figure| figure.dimension.is_empty())
        .unwrap();
    assert_eq!(total.value, Some(2.0));
    assert_eq!(total.rows, 2);
    for cwd in ["/a", "/b"] {
        assert_eq!(
            figures
                .iter()
                .find(|figure| figure.dimension_value == cwd)
                .unwrap()
                .value,
            Some(1.0)
        );
    }
}

#[devkit::test]
fn short_dst_day_completes() {
    let settings = sinex_model::time_settings::TimeSettings::new("Europe/Warsaw", 0, 0).unwrap();
    let day = "2024-03-31".parse().unwrap();
    let start = settings.day_start(day).unwrap();
    let end = settings.day_end(day).unwrap();
    assert_eq!(end.unix_ns() - start.unix_ns(), 23 * 3600 * 1_000_000_000);
    let env = Env::at(end, settings);
    let key = MetricDayKey {
        metric: "focus.seconds".into(),
        day,
    };
    let focus = crate::observed::tests::hyprland(
        "editor",
        "",
        start.unix_ns() as f64 / 1e9,
        Some(end.unix_ns() as f64 / 1e9),
    );
    let hours = HourlyMetrics.compute(&key, &[focus], &env).outputs;
    let totals: Vec<_> = hours
        .iter()
        .filter_map(|event| {
            let figure = event.payload_as::<MetricFigure>()?;
            figure.dimension.is_empty().then_some(figure)
        })
        .collect();
    assert_eq!(totals.len(), 23);
    assert!(totals.iter().all(|figure| figure.value == Some(3600.0)));
    assert_eq!(HourlyMetrics.key_state(&key, &env), KeyState::Closed);
    assert_eq!(DailyMetrics.key_state(&key, &env), KeyState::Closed);
    let daily = DailyMetrics.compute(&key, &hours, &env);
    let total = daily
        .outputs
        .iter()
        .filter_map(|event| event.payload_as::<MetricFigure>())
        .find(|figure| figure.dimension.is_empty())
        .unwrap();
    assert_eq!(total.value, Some(23.0 * 3600.0));
    assert_eq!((total.period_start, total.period_end), (start, end));
}

#[devkit::test]
fn a_command_at_the_cut_is_only_context_in_the_previous_days_fusion_margin() {
    let env = Env::at(
        at(86400),
        sinex_model::time_settings::TimeSettings::new("UTC", 4, 30).unwrap(),
    );
    let event = command(-12600, "/", Some(0));
    for (date, count) in [("2024-06-14", 0), ("2024-06-15", 1)] {
        let key = MetricDayKey {
            metric: "shell.commands".into(),
            day: date.parse().unwrap(),
        };
        assert_eq!(
            HourlyMetrics.inputs(&key, &env).unwrap().admits(&event),
            Some(true)
        );
        let hours = HourlyMetrics
            .compute(&key, std::slice::from_ref(&event), &env)
            .outputs;
        let days = DailyMetrics.compute(&key, &hours, &env).outputs;
        for outputs in [&hours, &days] {
            let totals = outputs
                .iter()
                .filter_map(|row| row.payload_as::<MetricFigure>())
                .filter(|f| f.dimension.is_empty())
                .collect::<Vec<_>>();
            assert_eq!(totals.len(), count);
            if let Some(total) = totals.first() {
                assert_eq!((total.day.as_str(), total.value), (date, Some(1.0)));
            }
        }
    }
}
