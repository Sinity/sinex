use super::*;
use sinex_model::Timestamp;
use sinex_source_core::RecordContext;

fn parse(path: &str, body: &[u8], boot_ns: i64) -> ResourceCounter {
    let sample = Sample {
        boot_id: "boot".into(),
        boot_ns,
        ticks_per_second: 100,
        path: path.into(),
        inode: Some(31),
        data: Ok(STANDARD.encode(body)),
    };
    let raw = serde_json::to_vec(&sample).unwrap();
    let record = live_stream::Captured {
        received: Timestamp::from_unix_secs(55).unwrap(),
        bytes: raw,
    };
    let mut rows = Resources {
        host: "host".into(),
    }
    .parse(&record, &RecordContext::none())
    .unwrap();
    assert_eq!(rows.len(), 1);
    rows.pop().unwrap()
}

#[test]
fn pid_reuse_even_within_one_second_keeps_start_ticks_and_raw_cpu() {
    let read = |start, user, ns| {
        let stat = format!(
            "82 (unusual ) name) R 1 2 3 4 5 6 7 8 9 10 {user} 8 0 0 0 0 1 0 {start} 900 8\n"
        );
        parse("proc/82/stat", stat.as_bytes(), ns)
    };
    let first = read(1201, 300, 15500000000);
    let second = read(1202, 1, 15500000001);
    assert_eq!(first.values["start_ticks"], 1201);
    assert_eq!(second.values["start_ticks"], 1202);
    assert_eq!(first.values["user_ticks"], 300);
    assert_eq!(second.values["user_ticks"], 1);
    assert_ne!(first.boot_ns, second.boot_ns);
    assert_eq!(first, read(1201, 300, 15500000000));
}

#[test]
fn counter_decrease_is_preserved_and_an_unavailable_sensor_has_no_value() {
    let before = parse("sys/fs/cgroup/group/cpu.stat", b"usage_usec 918\n", 1);
    let after = parse("sys/fs/cgroup/group/cpu.stat", b"usage_usec 2\n", 2);
    assert_eq!(before.values["usage_usec"], 918);
    assert_eq!(after.values["usage_usec"], 2);
    assert_eq!(after.inode, Some(31));
    let missing = Sample {
        boot_id: "boot".into(),
        boot_ns: 3,
        ticks_per_second: 100,
        path: "sys/class/thermal/thermal_zone0/temp".into(),
        inode: None,
        data: Err("not found".into()),
    };
    let values = missing.values().unwrap();
    assert_eq!(values["unavailable"], "not found");
    assert!(!values.contains_key("millidegrees_celsius"));
}

#[test]
fn restart_keeps_raw_records_and_reports_a_known_interruption() {
    let root = tempfile::tempdir().unwrap();
    let spool = root.path().join("spool");
    let collector = || Collector {
        root: root.path(),
        boot_id: "boot".into(),
        writer: SpoolWriter::open(sinex_model::Timestamp::now, &spool, Rotation::default())
            .unwrap(),
        count: 0,
    };
    for dir in [
        "proc",
        "sys/fs/cgroup",
        "sys/block/disk",
        "sys/class/thermal",
    ] {
        fs::create_dir_all(root.path().join(dir)).unwrap();
    }
    fs::write(root.path().join("proc/stat"), "cpu 1 2 3 4\n").unwrap();
    fs::write(
        root.path().join("sys/fs/cgroup/cpu.stat"),
        "usage_usec 21\n",
    )
    .unwrap();
    fs::write(
        root.path().join("sys/block/disk/stat"),
        "1 0 2 3 4 0 5 6 7 8 9\n",
    )
    .unwrap();
    collector().collect().unwrap();
    let (_, binding) = crate::live::binding("linux-resources", &spool, "host", json!({})).unwrap();
    let failure = crate::live::capture_once(
        crate::live::CaptureMode::Standalone,
        false,
        |_, _, _| Err("fixture read failure".into()),
        &binding,
        &sinex_source_core::discovery::DiscoveryContext::default(),
        &sinex_source_core::capture::CaptureStop::new(sinex_model::Timestamp::now, None),
    )
    .unwrap_err();
    assert_eq!(failure, "fixture read failure");
    collector().collect().unwrap();
    let mut rows = Vec::new();
    let mut gaps = 0;
    let segments = live_stream::segments(&spool).unwrap();
    for index in segments {
        let path = spool.join(format!("{index:012}.ndjson"));
        if path.exists() {
            let gap = live_stream::spooled_gap(&fs::read(path).unwrap(), SPEC.name)
                .unwrap()
                .unwrap();
            assert_eq!(gap.reason, "capture_failed");
            gaps += 1;
        }
        for record in live_stream::segment_records(&spool, index).unwrap() {
            let record = record.unwrap();
            let parser = Resources {
                host: "host".into(),
            };
            let output = parser.parse(&record, &RecordContext::none()).unwrap();
            assert_eq!(
                output,
                parser.parse(&record, &RecordContext::none()).unwrap()
            );
            rows.extend(output);
        }
    }
    assert_eq!(gaps, 1);
    assert_eq!(rows.len(), 6);
    assert_eq!(rows[0].values["cpu_ticks"], json!([1, 2, 3, 4]));
    assert_eq!(rows[2].values["sectors_written"], 5);
    assert_ne!(rows[0].boot_ns, rows[3].boot_ns);
}

#[test]
fn unavailable_subtrees_and_non_unicode_group_names_leave_other_scopes_readable() {
    use std::os::unix::ffi::OsStrExt;
    let root = tempfile::tempdir().unwrap();
    let spool = root.path().join("spool");
    let group = root
        .path()
        .join("sys/fs/cgroup")
        .join(std::ffi::OsStr::from_bytes(b"x\xff"));
    fs::create_dir_all(&group).unwrap();
    fs::write(group.join("cpu.stat"), "usage_usec 23\n").unwrap();
    fs::create_dir_all(root.path().join("sys/class/thermal/thermal_zone1")).unwrap();
    fs::write(
        root.path().join("sys/class/thermal/thermal_zone1/temp"),
        "55000\n",
    )
    .unwrap();
    let mut collector = Collector {
        root: root.path(),
        boot_id: "b".into(),
        writer: SpoolWriter::open(sinex_model::Timestamp::now, &spool, Rotation::default())
            .unwrap(),
        count: 0,
    };
    collector.collect().unwrap();
    let index = live_stream::segments(&spool).unwrap()[0];
    let data = live_stream::segment_records(&spool, index).unwrap();
    let parser = Resources {
        host: "host".into(),
    };
    let rows = data
        .map(|record| {
            parser
                .parse(&record.unwrap(), &RecordContext::none())
                .unwrap()
                .remove(0)
        })
        .collect::<Vec<_>>();
    assert!(
        rows.iter()
            .any(|row| row.path.ends_with("x%FF/cpu.stat") && row.values["usage_usec"] == 23)
    );
    assert!(
        rows.iter()
            .any(|row| row.path.ends_with("sys/block") && row.values.contains_key("unavailable"))
    );
    assert_eq!(rows.last().unwrap().values["millidegrees_celsius"], 55000);
}
