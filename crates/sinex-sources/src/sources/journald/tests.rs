use super::*;
use serde_json::json;
use sinex_source_core::test_support::NOW;

fn rec(entry: Value) -> live_stream::Captured {
    live_stream::Captured {
        received: Timestamp::now(),
        bytes: serde_json::to_vec(&entry).unwrap(),
    }
}

fn read(entry: Value) -> Vec<JournalReading> {
    JournaldParser
        .parse(&rec(entry), &sinex_source_core::RecordContext::none())
        .unwrap()
}

/// The journal entry every record yields first.
fn entry(out: &[JournalReading]) -> &JournalEntry {
    match &out[0] {
        JournalReading::Entry(entry) => entry,
        other => panic!("first reading is not the entry: {other:?}"),
    }
}

#[devkit::test]
fn known_fields_are_typed_and_the_rest_kept() {
    let out = read(json!({
                "__CURSOR": "s=1;i=2",
                "__REALTIME_TIMESTAMP": "1700000000123456",
                "MESSAGE": "Started foo.",
                "PRIORITY": "6",
                "_SYSTEMD_UNIT": "init.scope",
                "_PID": "1",
                "_UID": "0",
                "_COMM": "systemd",
                "_TRANSPORT": "journal",
                "CODE_FILE": "src/core/job.c",
    }));
    assert_eq!(out.len(), 1, "a plain entry is only an entry");
    let e = entry(&out);
    assert_eq!(e.cursor, "s=1;i=2");
    assert_eq!(e.logged_at.unwrap().unix_ns(), 1_700_000_000_123_456_000);
    assert_eq!(e.message.as_deref(), Some("Started foo."));
    assert_eq!(e.priority, Some(6));
    assert_eq!((e.pid, e.uid), (Some(1), Some(0)));
    assert_eq!(e.fields.get("CODE_FILE"), Some(&json!("src/core/job.c")));
    assert!(!e.fields.contains_key("MESSAGE"));
}

#[devkit::test]
fn byte_array_messages_decode_when_utf8_and_stay_raw_otherwise() {
    // "\x1b[1mhi" (colour codes make journalctl print bytes).
    let out = read(json!({"__CURSOR": "c", "MESSAGE": [27, 91, 49, 109, 104, 105]}));
    assert_eq!(entry(&out).message.as_deref(), Some("\u{1b}[1mhi"));
    let out = read(json!({"__CURSOR": "c", "MESSAGE": [255, 0]}));
    assert_eq!(entry(&out).message, None);
    assert_eq!(entry(&out).fields.get("MESSAGE"), Some(&json!([255, 0])));
}

#[devkit::test]
fn a_missing_or_malformed_time_stays_unknown() {
    let out = read(json!({"__CURSOR": "c", "__REALTIME_TIMESTAMP": "soon"}));
    assert_eq!(entry(&out).logged_at, None);
    assert_eq!(
        sinex_model::EventPayload::evaluate(entry(&out), sinex_model::Class::Open)
            .unwrap()
            .ts_orig
            .accuracy
            .quality,
        sinex_model::TimeQuality::Unknown
    );
}

#[devkit::test]
fn an_entry_without_a_cursor_is_a_failure_not_a_guess() {
    assert!(
        JournaldParser
            .parse(
                &rec(json!({"MESSAGE": "x"})),
                &sinex_source_core::RecordContext::none()
            )
            .is_err()
    );
}

#[devkit::test]
fn capture_resumes_after_the_last_spooled_cursor() {
    let spool = tempfile::tempdir().unwrap();
    let mut w = SpoolWriter::open(NOW, spool.path(), Rotation::default()).unwrap();
    for i in 0..3 {
        let record = format!("__CURSOR=c{i}\nMESSAGE={}\n\n", "x".repeat(70_000));
        w.append(Timestamp::now(), record.as_bytes()).unwrap();
    }
    w.sync().unwrap();
    assert_eq!(
        last_spooled_cursor(spool.path()).unwrap().as_deref(),
        Some("c2")
    );
}

#[devkit::test]
fn legacy_journal_cursor_skips_an_unfinished_record() {
    let dir = tempfile::tempdir().unwrap();
    let record = json!({"received_ns":"1000","line":json!({"__CURSOR":"old","MESSAGE":"x".repeat(70_000)}).to_string()});
    std::fs::write(
        dir.path().join("000000000001.ndjson"),
        format!("{record}\n{{"),
    )
    .unwrap();
    assert_eq!(resume_cursor(dir.path()).unwrap().as_deref(), Some("old"));
}

fn drain_payloads(
    source: &dyn sinex_source_core::Source,
    material: &sinex_source_core::drivers::NewMaterial,
) -> Vec<Value> {
    use sinex_model::RecordOutcome;
    let mut payloads = Vec::new();
    for batch in source
        .drain(sinex_source_core::DrainInput {
            source: source.spec().name,
            class: Class::Guarded,
            material: material.id,
            bytes: material.record_bytes(),
            records: &material.records,
            carry: Value::Null,
            reading_order: &|_| sinex_model::ReadingOrder(0),
            limits: Default::default(),
            manifest: &material.manifest,
        })
        .unwrap()
    {
        for outcome in batch.outcomes {
            match outcome {
                RecordOutcome::Events { events, .. } => {
                    payloads.extend(events.into_iter().map(|e| e.payload))
                }
                RecordOutcome::Failure { reason, .. } => panic!("{reason}"),
            }
        }
    }
    payloads
}

#[devkit::test]
fn journal_export_entries_keep_binary_and_repeated_fields() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path();
    // Includes a false entry boundary and a non-UTF-8 byte in the second MESSAGE.
    let first = b"__CURSOR=first\nMESSAGE=first line\nMESSAGE\n\x04\0\0\0\0\0\0\0\n\n\xff\0\nMESSAGE=last line\nPRIORITY=6\nPRIORITY=2\nCUSTOM\n\x02\0\0\0\0\0\0\0\0\x01\n\n";
    let second = b"__CURSOR=second\nMESSAGE=next\n\n";
    let data = [first.as_slice(), second.as_slice()].concat();
    let mut writer = SpoolWriter::open(NOW, spool, Rotation::default()).unwrap();
    let (mut send, receive) = std::os::unix::net::UnixStream::pair().unwrap();
    std::io::Write::write_all(&mut send, &data).unwrap();
    drop(send);
    assert_eq!(
        spool_entries(
            BufReader::with_capacity(2, receive),
            &mut writer,
            spool,
            Duration::from_secs(60)
        )
        .unwrap(),
        2
    );
    let segments = live_stream::segments(spool).unwrap();
    assert_eq!(segments.len(), 1);
    let captured: Vec<_> = live_stream::segment_records(spool, segments[0])
        .unwrap()
        .map(|record| record.unwrap().bytes)
        .collect();
    assert_eq!(captured, [first.as_slice(), second.as_slice()]);
    use sinex_source_core::Reader;
    let (format, binding) = crate::live::binding("journald", spool, "host", Value::Null).unwrap();
    let source = (format.source)(&binding).unwrap();
    let material = driver(spool.to_owned(), "host".into(), None)
        .poll(NOW, &Value::Null)
        .unwrap()
        .material
        .unwrap();
    assert_eq!(
        sinex_source_core::test_support::body(&material),
        data.as_slice()
    );
    assert_eq!(
        material.records,
        [(0, first.len()), (first.len(), data.len())]
    );
    let entries = drain_payloads(source.as_ref(), &material);
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0]["message"], "first line");
    assert_eq!(entries[0]["priority"], 6);
    let fields = &entries[0]["fields"];
    assert_eq!(
        fields["MESSAGE"],
        json!(["first line", [10, 10, 255, 0], "last line"])
    );
    assert_eq!(fields["PRIORITY"], json!(["6", "2"]));
    assert_eq!(fields["CUSTOM"], json!([0, 1]));
    assert_eq!(entries[1]["cursor"], "second");
    assert_eq!(resume_cursor(spool).unwrap().as_deref(), Some("second"));
    assert_eq!(
        std::fs::read_to_string(spool.join(RESUME_FILE)).unwrap(),
        "second"
    );
}

#[devkit::test]
fn journal_export_keeps_multiline_text_and_nonprintable_bytes_distinct() {
    let raw = b"__CURSOR=c\nFIELD\n\x05\0\0\0\0\0\0\0a\t\n\xc5\x82\nFIELD\n\x01\0\0\0\0\0\0\0\r\nFIELD\n\x02\0\0\0\0\0\0\0\xc2\x80\nFIELD\n\x03\0\0\0\0\0\0\0\xef\xb7\x90\n\n";
    let fields = export_fields(raw).unwrap();
    assert_eq!(
        fields["FIELD"],
        json!(["a\t\nł", [13], [194, 128], [239, 183, 144]])
    );
}

#[devkit::test]
fn a_truncated_binary_journal_entry_never_advances_its_cursor() {
    let record = b"__CURSOR=incomplete\nMESSAGE\n\xff\xff\xff\xff\xff\xff\xff\xffpartial";
    assert!(export_fields(record).is_err());
    assert!(entry_cursor(record).is_err());
}

#[cfg(feature = "full")]
#[devkit::test]
fn live_and_staged_journal_entries_project_the_same_values() {
    let raw = b"__CURSOR=c\n_COMM=systemd\nMESSAGE_ID=39f53479d3a045ac8e11786248231fbf\nUNIT=x.service\nMESSAGE=one\nMESSAGE\n\x02\0\0\0\0\0\0\0\xff\0\n\n";
    let json = json!({"__CURSOR":"c","_COMM":"systemd","MESSAGE_ID":"39f53479d3a045ac8e11786248231fbf","UNIT":"x.service","MESSAGE":["one",[255,0]]});
    let staged = JournalExportParser
        .parse(
            &serde_json::to_vec(&json).unwrap().as_slice(),
            &sinex_source_core::RecordContext::none(),
        )
        .unwrap();
    assert_eq!(entry(&staged).fields["MESSAGE"], json!(["one", [255, 0]]));
    assert_eq!(entry(&staged).message.as_deref(), Some("one"));
    assert!(matches!(&staged[1], JournalReading::UnitStarted(event) if event.unit == "x.service"));
    assert_eq!(staged, read_entry(export_fields(raw).unwrap()).unwrap());
    assert_eq!(staged, read(json));
}

/// An entry systemd's manager writes about a unit.
fn manager_entry(message_id: &str, extra: Value) -> Value {
    let mut entry = json!({
        "__CURSOR": "s=1;i=9",
        "__REALTIME_TIMESTAMP": "1700000000000000",
        "MESSAGE_ID": message_id,
        "_COMM": "systemd",
        "_PID": "1",
        "_UID": "0",
        "_SYSTEMD_UNIT": "init.scope",
    });
    entry
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    entry
}

#[devkit::test]
fn a_finished_start_job_is_a_started_unit() {
    let out = read(manager_entry(
        "39f53479d3a045ac8e11786248231fbf",
        json!({"UNIT": "backup.service", "INVOCATION_ID": "inv1", "JOB_TYPE": "start", "JOB_RESULT": "done"}),
    ));
    assert_eq!(out.len(), 2);
    let JournalReading::UnitStarted(started) = &out[1] else {
        panic!("{:?}", out[1]);
    };
    assert_eq!(started.unit, "backup.service");
    assert_eq!(started.manager, "system");
    assert_eq!(started.uid, Some(0));
    assert_eq!(started.invocation_id.as_deref(), Some("inv1"));
    assert_eq!(started.job.as_deref(), Some("start"));
    assert_eq!(started.cursor, "s=1;i=9");
    assert_eq!(started.logged_at, entry(&out).logged_at);
}

#[devkit::test]
fn a_user_manager_names_its_unit_and_invocation_with_the_user_fields() {
    let out = read(manager_entry(
        "9d1aaa27d60140bd96365438aad20286",
        json!({"USER_UNIT": "app.service", "USER_INVOCATION_ID": "inv2", "JOB_RESULT": "done",
               "_PID": "2000", "_UID": "1000", "_SYSTEMD_UNIT": "user@1000.service"}),
    ));
    let JournalReading::UnitStopped(stopped) = &out[1] else {
        panic!("{:?}", out[1]);
    };
    assert_eq!(
        (stopped.unit.as_str(), stopped.manager.as_str()),
        ("app.service", "user")
    );
    assert_eq!(stopped.uid, Some(1000));
    assert_eq!(stopped.invocation_id.as_deref(), Some("inv2"));
    assert_eq!(
        (stopped.outcome.as_str(), stopped.result.as_deref()),
        ("stopped", Some("done"))
    );
}

#[devkit::test]
fn every_way_a_unit_ends_is_a_stopped_unit_with_its_outcome() {
    for (id, extra, outcome, result) in [
        (
            "7ad2d189f7e94e70a38c781354912448",
            json!({}),
            "succeeded",
            None,
        ),
        (
            "d9b373ed55a64feb8242e02dbe79a49c",
            json!({"UNIT_RESULT": "exit-code"}),
            "failed",
            Some("exit-code"),
        ),
        (
            "be02cf6855d2428ba40df7e9d022f03d",
            json!({"JOB_RESULT": "dependency"}),
            "start_failed",
            Some("dependency"),
        ),
        (
            "ae8f7b866b0347b9af31fe1c80b127c0",
            json!({"CPU_USAGE_NSEC": "2500000000", "MEMORY_PEAK": "1048576"}),
            "ended",
            None,
        ),
    ] {
        let mut fields = json!({"UNIT": "x.service"});
        fields
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let out = read(manager_entry(id, fields));
        let JournalReading::UnitStopped(stopped) = &out[1] else {
            panic!("{id}: {:?}", out.get(1));
        };
        assert_eq!(stopped.outcome, outcome, "{id}");
        assert_eq!(stopped.result.as_deref(), result, "{id}");
    }
}

/// A user's manager writes no "unit succeeded" entry at a stored level, so
/// the record of what a scope consumed is the only end its run has.
#[devkit::test]
fn a_user_scope_ends_at_the_record_of_what_its_run_consumed() {
    let out = read(manager_entry(
        "ae8f7b866b0347b9af31fe1c80b127c0",
        json!({"USER_UNIT": "run-p10-i20.scope", "USER_INVOCATION_ID": "inv3",
               "CPU_USAGE_NSEC": "2500000000", "MEMORY_PEAK": "1048576",
               "IO_METRIC_WRITE_BYTES": "4096",
               "_PID": "2000", "_UID": "1000", "_SYSTEMD_UNIT": "user@1000.service"}),
    ));
    assert_eq!(out.len(), 2);
    let JournalReading::UnitStopped(stopped) = &out[1] else {
        panic!("{:?}", out[1]);
    };
    assert_eq!(
        (stopped.unit.as_str(), stopped.manager.as_str()),
        ("run-p10-i20.scope", "user")
    );
    assert_eq!(stopped.uid, Some(1000));
    assert_eq!(stopped.invocation_id.as_deref(), Some("inv3"));
    assert_eq!(
        (stopped.outcome.as_str(), stopped.result.as_deref()),
        ("ended", None)
    );
    assert_eq!(stopped.cursor, "s=1;i=9");
    assert_eq!(stopped.logged_at, entry(&out).logged_at);
    // The figures stay on the entry itself.
    assert_eq!(
        entry(&out).fields.get("CPU_USAGE_NSEC"),
        Some(&json!("2500000000"))
    );
}

/// The same record from a program other than the manager is only an entry.
#[devkit::test]
fn a_consumption_record_another_program_wrote_ends_no_unit() {
    let mut forged = manager_entry(
        "ae8f7b866b0347b9af31fe1c80b127c0",
        json!({"USER_UNIT": "run-p10-i20.scope", "USER_INVOCATION_ID": "inv3"}),
    );
    forged["_COMM"] = json!("logger");
    assert_eq!(read(forged).len(), 1);
}

#[devkit::test]
fn a_finished_reload_is_a_reloaded_unit() {
    let out = read(manager_entry(
        "7b05ebc668384222baa8881179cfda54",
        json!({"UNIT": "dbus.service", "JOB_RESULT": "done"}),
    ));
    assert!(
        matches!(&out[1], JournalReading::UnitReloaded(r) if r.unit == "dbus.service" && r.result.as_deref() == Some("done"))
    );
}

#[devkit::test]
fn a_state_message_from_another_program_is_only_an_entry() {
    // Any program may log with systemd's message IDs; `_COMM` is journald's.
    let out = read(manager_entry(
        "39f53479d3a045ac8e11786248231fbf",
        json!({"UNIT": "backup.service", "_COMM": "python3"}),
    ));
    assert_eq!(out.len(), 1);
    // A manager entry about no unit is only an entry too.
    let out = read(manager_entry("39f53479d3a045ac8e11786248231fbf", json!({})));
    assert_eq!(out.len(), 1);
}

#[devkit::test]
fn startup_finished_dates_the_boot_from_its_phases() {
    let out = read(manager_entry(
        "b07a249cd024414a82dd00cd181378ff",
        json!({"_BOOT_ID": "b1", "KERNEL_USEC": "3000000", "INITRD_USEC": "2000000",
               "USERSPACE_USEC": "5000000"}),
    ));
    let JournalReading::BootStarted(boot) = &out[1] else {
        panic!("{:?}", out[1]);
    };
    assert_eq!(boot.boot_id, "b1");
    assert_eq!(
        boot.finished_at.unwrap().unix_ns(),
        1_700_000_000_000_000_000
    );
    assert_eq!(
        boot.started_at.unwrap().unix_ns(),
        1_699_999_990_000_000_000
    );
    // No initrd: its phase counts as none. No userspace figure: unknown.
    let out = read(manager_entry(
        "b07a249cd024414a82dd00cd181378ff",
        json!({"_BOOT_ID": "b1", "KERNEL_USEC": "3000000", "USERSPACE_USEC": "5000000"}),
    ));
    let JournalReading::BootStarted(boot) = &out[1] else {
        panic!()
    };
    assert_eq!(
        boot.started_at.unwrap().unix_ns(),
        1_699_999_992_000_000_000
    );
    let out = read(manager_entry(
        "b07a249cd024414a82dd00cd181378ff",
        json!({"_BOOT_ID": "b1", "KERNEL_USEC": "3000000"}),
    ));
    let JournalReading::BootStarted(boot) = &out[1] else {
        panic!()
    };
    assert_eq!(boot.started_at, None);
    assert_eq!(
        sinex_model::EventPayload::evaluate(boot, sinex_model::Class::Open)
            .unwrap()
            .ts_orig
            .accuracy
            .quality,
        sinex_model::TimeQuality::Unknown
    );
}

#[devkit::test]
fn sleep_and_shutdown_are_read_from_their_programs() {
    let sleep = |id: &str| {
        read(manager_entry(
            id,
            json!({"_COMM": "systemd-sleep", "_PID": "900", "SLEEP": "suspend"}),
        ))
    };
    assert!(
        matches!(&sleep("6bbd95ee977941e497c48be27c254128")[1], JournalReading::SleepStarted(s) if s.state.as_deref() == Some("suspend"))
    );
    assert!(
        matches!(&sleep("8811e6df2a8e40f58a94cea26f8ebf14")[1], JournalReading::SleepEnded(s) if s.state.as_deref() == Some("suspend"))
    );
    let out = read(manager_entry(
        "98268866d1d54a499c4e98921d93bc40",
        json!({"_COMM": "systemd-logind", "_PID": "800", "SHUTDOWN": "reboot"}),
    ));
    assert!(
        matches!(&out[1], JournalReading::ShutdownStarted(s) if s.kind.as_deref() == Some("reboot"))
    );
}

#[devkit::test]
fn entries_sinex_wrote_are_marked_as_its_own() {
    for (unit_field, unit, own) in [
        ("_SYSTEMD_UNIT", "sinexd.service", true),
        ("_SYSTEMD_UNIT", "sinex-capture-journald.service", true),
        ("_SYSTEMD_USER_UNIT", "sinex-session.service", true),
        ("_SYSTEMD_UNIT", "postgresql.service", false),
        ("_SYSTEMD_UNIT", "sinexplorer.scope", false),
    ] {
        let mut fields = json!({"__CURSOR": "c"});
        fields[unit_field] = json!(unit);
        let out = read(fields);
        assert_eq!(entry(&out).from_sinex, own, "{unit}");
    }
    // systemd's entries about Sinex's units are the machine's, not Sinex's.
    let out = read(manager_entry(
        "39f53479d3a045ac8e11786248231fbf",
        json!({"UNIT": "sinexd.service"}),
    ));
    assert!(!entry(&out).from_sinex);
}

fn temporary_spool() -> std::path::PathBuf {
    std::env::temp_dir().join(format!("sinex-jd-{}", uuid::Uuid::now_v7()))
}

#[devkit::test]
fn capture_resumes_from_the_resume_file_once_the_segments_are_gone() {
    let spool = temporary_spool();
    std::fs::create_dir(&spool).unwrap();
    std::fs::write(spool.join("resume-cursor"), b"s=before;i=9").unwrap();
    assert_eq!(
        resume_cursor(&spool).unwrap().as_deref(),
        Some("s=before;i=9")
    );
    let lines: Vec<u8> = (0..3)
        .flat_map(|i| format!("__CURSOR=c{i}\n\n").into_bytes())
        .collect();
    let mut writer = SpoolWriter::open(NOW, &spool, Rotation::default()).unwrap();
    let count = spool_entries(&lines[..], &mut writer, &spool, Duration::from_secs(3600)).unwrap();
    assert_eq!(count, 3);
    assert_eq!(
        std::fs::read_to_string(spool.join(RESUME_FILE)).unwrap(),
        "c2"
    );
    drop(writer);
    // The reader stored and removed the segment; a restart opened an empty one.
    for index in live_stream::segments(&spool).unwrap() {
        std::fs::remove_file(spool.join(format!("{index:012}.stream"))).unwrap();
    }
    SpoolWriter::open(NOW, &spool, Rotation::default()).unwrap();
    assert_eq!(resume_cursor(&spool).unwrap().as_deref(), Some("c2"));
    // A segment holding a newer entry wins over the resume file.
    let mut writer = SpoolWriter::open(NOW, &spool, Rotation::default()).unwrap();
    writer.append(Timestamp::now(), b"__CURSOR=c3\n\n").unwrap();
    writer.sync().unwrap();
    assert_eq!(resume_cursor(&spool).unwrap().as_deref(), Some("c3"));
    std::fs::remove_dir_all(&spool).unwrap();
}

#[devkit::test]
fn a_spool_with_nothing_resumes_from_the_start() {
    let spool = temporary_spool();
    assert_eq!(resume_cursor(&spool).unwrap(), None);
    SpoolWriter::open(NOW, &spool, Rotation::default()).unwrap();
    assert_eq!(resume_cursor(&spool).unwrap(), None);
    std::fs::remove_dir_all(&spool).unwrap();
}

#[cfg(feature = "full")]
#[devkit::test]
fn raw_journal_exports_keep_live_readings_and_unknown_vendor_fields() {
    let vendor = manager_entry(
        "39f53479d3a045ac8e11786248231fbf",
        json!({"UNIT": "example.service", "MESSAGE": [255, 0], "VENDOR_FIELD": ["first", "second"]}),
    );
    let bytes = vendor.to_string().into_bytes();
    let exported = JournalExportParser
        .parse(&bytes.as_slice(), &sinex_source_core::RecordContext::none())
        .unwrap();
    assert_eq!(exported, read(vendor));
    assert_eq!(entry(&exported).cursor, "s=1;i=9");
    assert_eq!(
        entry(&exported).logged_at.unwrap().unix_ns(),
        1_700_000_000_000_000_000
    );
    assert_eq!(entry(&exported).fields["MESSAGE"], json!([255, 0]));
    assert_eq!(
        entry(&exported).fields["VENDOR_FIELD"],
        json!(["first", "second"])
    );
    assert!(matches!(&exported[1], JournalReading::UnitStarted(x) if x.unit == "example.service"));
    assert!(
        JournalExportParser
            .parse(
                &b"{\"MESSAGE\":\"missing cursor\"}".as_slice(),
                &sinex_source_core::RecordContext::none()
            )
            .is_err()
    );
}

#[cfg(feature = "full")]
#[devkit::test]
fn registered_journal_export_reads_exact_bytes_and_final_unterminated_record() {
    use sinex_source_core::MaterialSink;
    #[derive(Default)]
    struct Sink(std::sync::Mutex<std::collections::BTreeMap<String, Vec<u8>>>);
    impl MaterialSink for Sink {
        fn put_file(&self, path: &Path) -> Result<String, String> {
            self.put(&std::fs::read(path).map_err(|e| e.to_string())?)
        }
        fn put(&self, bytes: &[u8]) -> Result<String, String> {
            let hash = format!("blake3:{}", blake3::hash(bytes).to_hex());
            self.0.lock().unwrap().insert(hash.clone(), bytes.to_vec());
            Ok(hash)
        }
    }
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("journal.ndjson");
    let bytes = b"{\"__CURSOR\":\"first\",\"MESSAGE\":\"one\"}\n{\"__CURSOR\":\"last\",\"MESSAGE\":\"two\"}";
    std::fs::write(&path, bytes).unwrap();
    let format = crate::sources::formats()
        .iter()
        .find(|f| f.name == "journal-json")
        .unwrap();
    let bindings = format
        .plan(
            root.path(),
            &sinex_source_core::binding::Settings::new("example-host"),
        )
        .unwrap();
    assert_eq!(bindings.len(), 1);
    assert_eq!(bindings[0].input, path);
    let source = (format.source)(&bindings[0]).unwrap();
    let sinex_source_core::Reading::Shared(reader) =
        (format.reader.unwrap())(NOW, &bindings[0]).unwrap()
    else {
        panic!("journal export is a shared file reader")
    };
    let sink = Sink::default();
    let blob = sink.put(bytes).unwrap();
    let mut payloads = Vec::new();
    sinex_source_core::shared_pass::read(
        sinex_source_core::shared_pass::Input::Sequential(Box::new(std::io::Cursor::new(
            bytes.to_vec(),
        ))),
        blob.clone(),
        bytes.len() as u64,
        Default::default(),
        None,
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        vec![reader.route(Value::Null, Class::Guarded)],
        &sink,
        &mut |_, acquired| {
            if let Some(material) = acquired?.material {
                payloads.extend(drain_payloads(source.as_ref(), &material));
            }
            Ok(true)
        },
    )
    .unwrap();
    assert_eq!(payloads.len(), 2);
    assert_eq!(payloads[0]["cursor"], "first");
    assert_eq!(payloads[1]["cursor"], "last");
    assert_eq!(payloads[1]["message"], "two");
    assert_eq!(sink.0.lock().unwrap()[&blob].as_slice(), bytes.as_slice());
    assert_eq!(std::fs::read(path).unwrap().as_slice(), bytes.as_slice());
}

#[devkit::test]
fn journal_capture_options_are_validated_when_planning_the_binding() {
    for options in [
        json!(null),
        json!({}),
        json!({"since": "-1d", "follow": true}),
        json!({"until": "2026-01-02"}),
        json!({
            "directory": "/archives/journal",
            "since": "2026-01-01 00:00:00 UTC",
            "until": "2026-01-02 00:00:00 UTC",
            "follow": false
        }),
    ] {
        crate::live::binding("journald", Path::new("/spool/journal"), "host", options).unwrap();
    }
    for (options, message) in [
        (json!({"untill": "2026-01-02"}), "unknown field"),
        (
            json!({"until": "2026-01-02", "follow": true}),
            "follow=false",
        ),
        (json!({"follow": "false"}), "boolean"),
        (json!({"since": 123}), "string"),
        (json!({"since": " "}), "must not be empty"),
        (json!({"until": ""}), "must not be empty"),
        (json!({"directory": "relative/journal"}), "absolute path"),
        (json!({"directory": false}), "string"),
    ] {
        let error = match crate::live::binding(
            "journald",
            Path::new("/spool/journal"),
            "host",
            options.clone(),
        ) {
            Ok(_) => panic!("accepted invalid journal options: {options}"),
            Err(error) => error,
        };
        assert!(error.contains(message), "{options}: {error}");
    }
}
