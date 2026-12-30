use super::*;

#[devkit::test]
fn missing_or_invalid_source_times_never_become_zero() {
    assert_eq!(
        source_wall_seconds(&json!({"sources": {"a": {"wall_s": 2.0}, "b": {"wall_s": 3.0}}})),
        Some(5.0)
    );
    for value in [
        json!({}),
        json!({"sources": {}}),
        json!({"sources": {"a": {}}}),
        json!({"sources": {"a": {"wall_s": 2.0}, "b": {}}}),
        json!({"sources": {"a": {"wall_s": -1.0}}}),
    ] {
        assert_eq!(source_wall_seconds(&value), None);
    }
}

#[devkit::test]
fn failed_or_absent_work_never_counts_as_a_completed_benchmark() {
    let completed = json!({"notes": {"ok": true}, "shell": {"ok": true}});
    let inputs = completed.as_object().unwrap();
    assert!(benchmark_complete(inputs, true));
    assert!(!benchmark_complete(inputs, false));
    for incomplete in [
        json!({}),
        json!({"notes": {"ok": true}, "shell": {"ok": false, "error": "child failed"}}),
        json!({"notes": {"wall_s": 2.0}}),
        json!({"notes": {"ok": "true"}}),
    ] {
        assert!(!benchmark_complete(incomplete.as_object().unwrap(), true));
    }
}

#[devkit::test]
fn statements_use_offered_batches_even_when_a_statement_runs_more_than_once() {
    let statements = json!([{"calls": 12, "total_exec_time": 600.0, "mean_exec_time": 50.0}]);
    let normalized = measurements::normalize_statements(&statements, Some(3));
    assert_eq!(normalized[0]["exec_ms_per_offered_batch"], 200.0);
    assert_eq!(normalized[0]["mean_exec_time"], 50.0);
    for batches in [None, Some(0)] {
        assert!(measurements::normalize_statements(&statements, batches)[0]["exec_ms_per_offered_batch"].is_null());
    }
}

#[devkit::test]
fn mixed_source_counts_keep_integers_and_missing_times_stay_unknown() {
    let result = json!({"sources": {
        "a": {"accounting": {"new": 18, "revised": 2, "readings": 30}, "batches": 2, "admission_s": 1.0},
        "b": {"accounting": {"new": 37, "revised": 3, "readings": 50}, "batches": 3, "admission_s": 2.0}
    }});
    let totals = measurements::source_totals(&result);
    assert_eq!(totals["admitted"].as_u64(), Some(60));
    assert_eq!(totals["batches"].as_u64(), Some(5));
    assert_eq!(totals["events_offered"].as_u64(), Some(80));
    assert_eq!(totals["admission_s"], 3.0);
    assert!(totals["wall_s"].is_null());
    assert!(measurements::source_totals(&json!({})).is_null());
}

#[devkit::test]
fn benchmark_settings_share_module_defaults_and_preserve_disk_durability() {
    let configuration = measurements::postgres_configuration(true, &[]).unwrap();
    for setting in [
        "shared_buffers = '4GB'",
        "work_mem = '64MB'",
        "checkpoint_timeout = '30min'",
        "fsync = 'on'",
        "full_page_writes = 'on'",
        "synchronous_commit = 'on'",
        "shared_preload_libraries = 'timescaledb,pg_stat_statements'",
        "track_io_timing = 'on'",
    ] {
        assert!(configuration.contains(setting), "{setting}");
    }
    for setting in [
        "fsync=off",
        "full_page_writes=off",
        "synchronous_commit=off",
        "work_mem=64MB\nfsync=off",
    ] {
        assert!(
            measurements::postgres_configuration(true, &[setting.into()]).is_err(),
            "{setting}"
        );
    }
    assert!(
        measurements::postgres_configuration(false, &[])
            .unwrap()
            .contains("fsync = 'off'")
    );
    assert!(
        measurements::postgres_configuration(true, &["work_mem=128MB".into()])
            .unwrap()
            .contains("work_mem = '128MB'")
    );
}

#[devkit::test]
fn wal_reset_never_looks_like_a_negative_or_valid_delta() {
    let before = json!({"wal": {"stats_reset": "a", "wal_bytes": 100}});
    assert_eq!(
        measurements::wal_delta(
            &before,
            &json!({"wal": {"stats_reset": "a", "wal_bytes": 160}}),
            "wal_bytes"
        ),
        Some(60)
    );
    assert_eq!(
        measurements::wal_delta(
            &before,
            &json!({"wal": {"stats_reset": "b", "wal_bytes": 160}}),
            "wal_bytes"
        ),
        None
    );
    assert_eq!(
        measurements::wal_delta(
            &before,
            &json!({"wal": {"stats_reset": "a", "wal_bytes": 80}}),
            "wal_bytes"
        ),
        None
    );
}

#[devkit::test]
fn stage_percentiles_compare_equal_batch_sizes_and_count_suppressed_batches() {
    let batches = json!([
        {"events": 10000, "admitted": 10000, "timings_ms": {"copy": 10.0}},
        {"events": 10000, "admitted": 0, "timings_ms": {"copy": 30.0}},
        {"events": 10000, "admitted": 10000, "timings_ms": {"copy": 20.0}},
        {"events": 287, "admitted": 287, "timings_ms": {"copy": 2.0}}
    ]);
    let summary = measurements::summarize_batches(batches.as_array().unwrap());
    assert_eq!(summary["totals"]["batches"], 4);
    assert_eq!(summary["totals"]["events_offered"], 30287);
    assert_eq!(summary["totals"]["admitted"], 20287);
    assert_eq!(summary["totals"]["copy_s"], 0.062);
    assert!(summary["totals"]["parse_s"].is_null());
    let groups = &summary["by_batch_size"];
    assert_eq!(groups[0]["events_per_batch"], 287);
    assert_eq!(groups[1]["events_per_batch"], 10000);
    assert_eq!(groups[1]["stages"]["copy"]["p50_ms"], 20.0);
    assert_eq!(groups[1]["stages"]["copy"]["p95_ms"], 30.0);
    assert!(measurements::summarize_batches(&[])["totals"]["batches"].is_null());
}

#[devkit::test]
fn live_p99_pairs_queue_and_service_across_batch_sizes() {
    let mut batches =
        vec![json!({"live_capture":true, "events":1, "timings_ms":{"queue":1,"service":2}}); 98];
    batches.extend([
        json!({"live_capture":true, "events":0, "timings_ms":{"queue":1,"service":50}}),
        json!({"live_capture":true, "events":12, "timings_ms":{"queue":60,"service":2}}),
        json!({"live_capture":false, "events":1, "timings_ms":{"queue":800,"service":900}}),
    ]);
    assert_eq!(
        measurements::summarize_batches(&batches)["live_capture"],
        json!({"batches":100, "submission_to_commit_p99_ms":51.0})
    );
    batches[0]["timings_ms"]["queue"] = Value::Null;
    assert!(
        measurements::summarize_batches(&batches)["live_capture"]["submission_to_commit_p99_ms"]
            .is_null()
    );
    assert!(measurements::summarize_batches(&[])["live_capture"].is_null());
}

#[devkit::test]
fn socket_paths_remain_one_connection_parameter() {
    assert_eq!(
        measurements::socket_url(Path::new("/realm/bench one/pg&user=other")),
        "postgresql:///sinex?host=/realm/bench%20one/pg%26user%3Dother&user=sinex"
    );
}

#[devkit::test]
fn disposable_postgres_releases_data_and_keeps_logs() {
    let root = env::temp_dir().join(format!("bc-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    let settings = ["shared_buffers=16MB".into()];
    // Deeper than a Unix socket path may be, as a run's directory can be.
    let deep = "measurement-".repeat(10);
    let measured = (|| -> Result<(), String> {
        let _cluster = Cluster::start(&root.join(&deep), true, &settings)?;
        Err("measurement failed".into())
    })();
    assert_eq!(measured.unwrap_err(), "measurement failed");
    let started = Cluster::start(
        &root.join("startup"),
        true,
        &["unknown_benchmark_setting=invalid".into()],
    );
    assert!(started.is_err());
    let mut completed = Cluster::start(&root.join("completed"), true, &settings).unwrap();
    completed.stop().unwrap();
    for name in [deep.as_str(), "startup", "completed"] {
        let directory = root.join(name);
        assert!(!directory.join("data").exists(), "{name} kept its database");
        assert!(directory.join("log").is_file(), "{name} lost its log");
    }
    fs::remove_dir_all(root).unwrap();
}

#[devkit::test]
fn stored_bytes_count_chunks_as_events_and_skip_indexes_already_in_tables() {
    let relation = |schema: &str, name: &str, relkind: &str, total: u64| json!({"schema": schema, "name": name, "relkind": relkind, "bytes": 0, "total_bytes": total});
    let before = json!({"relations": [
        relation("core", "events", "r", 0),
        relation("core", "live_locations", "r", 1000),
    ]});
    let after = json!({"relations": [
        relation("core", "events", "r", 0),
        relation("_timescaledb_internal", "_hyper_1_1_chunk", "r", 3000),
        relation("_timescaledb_internal", "_hyper_1_2_chunk", "r", 1000),
        relation("core", "live_locations", "r", 2000),
        relation("core", "live_locations_pkey", "i", 500),
    ]});
    let stored = measurements::stored_bytes(&before, &after, 10);
    assert_eq!(stored["bytes"], 5000);
    assert_eq!(stored["per_event"], 500.0);
    assert_eq!(stored["tables"]["core.events"]["bytes"], 4000);
    assert_eq!(stored["tables"]["core.live_locations"]["per_event"], 100.0);
}

#[devkit::test]
fn synthetic_consumers_only_follow_the_generated_inputs() {
    let catalog: Value = serde_json::from_str(include_str!("../../../nix/catalog.json")).unwrap();
    let mut inputs = std::collections::BTreeMap::new();
    for (format, name) in [
        ("zsh", "terminal.zsh-history"),
        ("journald", "machine.journald"),
        ("sinnix-lake", "network.netflow"),
        ("integration-socket", "session.integrations"),
        ("asciinema", "terminal.asciinema"),
    ] {
        let path = PathBuf::from(format!("/fixture/{format}"));
        inputs.insert(format, vec![path.clone()]);
        let settings = measurements::consumer_sources(&catalog, &inputs).unwrap();
        assert_eq!(settings["discovery"]["inputs"][format], json!([path]));
        assert_eq!(settings["sources"][name]["class"], "open");
        assert_eq!(settings["sources"].as_object().unwrap().len(), inputs.len());
        assert!(settings["exclude"].get(name).is_none());
        assert!(settings["exclude"].get("machine.udev").is_some());
    }
    // Cases re-open an already populated store to measure only its readers.
    let replay = measurements::consumer_sources(&catalog, &Default::default()).unwrap();
    assert_eq!(replay["sources"], json!({}));
    assert_eq!(
        replay["exclude"].as_object().unwrap().len(),
        catalog["sources"].as_array().unwrap().len()
    );
}

#[devkit::test]
fn coverage_consumes_a_commit_but_cannot_replace_an_input() {
    let counts = json!({"events": 2, "coverage": 1, "event_positions": 3,
        "last_commit": 3, "source_counts": 3, "run_events": 3, "failures": 0});
    assert!(measurements::complete_population(&counts, 2).unwrap());
    assert!(!measurements::complete_population(&counts, 3).unwrap());
    for counter in [
        "event_positions",
        "last_commit",
        "source_counts",
        "run_events",
    ] {
        let mut missing = counts.clone();
        missing[counter] = json!(2);
        assert!(
            !measurements::complete_population(&missing, 2).unwrap(),
            "{counter}"
        );
    }
}

/// A variable lookup over `set`.
fn variables<'a>(
    set: &'a [(&'a str, &'a str)],
) -> impl Fn(&str) -> Option<std::ffi::OsString> + 'a {
    |name| {
        set.iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.into())
    }
}

#[devkit::test]
fn the_root_is_the_option_then_the_variable_then_the_data_directory() {
    let all = [
        ("SINEX_BENCH_HOME", "/variable"),
        ("XDG_DATA_HOME", "/data"),
        ("HOME", "/home/fixture"),
    ];
    let sources = |option: Option<&str>, set: &[(&str, &str)]| {
        Root::choose(option.map(PathBuf::from), variables(set)).map(|root| root.sources())
    };
    for (option, set, expected) in [
        (Some("/option"), &all[..], "/option/sources.tsv"),
        (None, &all[..], "/variable/sources.tsv"),
        (None, &all[1..], "/data/sinex/bench/sources.tsv"),
        (
            None,
            &all[2..],
            "/home/fixture/.local/share/sinex/bench/sources.tsv",
        ),
    ] {
        assert_eq!(sources(option, set).unwrap(), Path::new(expected));
    }
    let empty = [("SINEX_BENCH_HOME", ""), ("XDG_DATA_HOME", "/data")];
    assert_eq!(
        sources(None, &empty).unwrap(),
        Path::new("/data/sinex/bench/sources.tsv")
    );
    assert!(sources(None, &[("SINEX_BENCH_HOME", "relative")]).is_err());
    assert!(sources(None, &[]).is_err());
}

#[devkit::test]
fn every_path_of_a_benchmark_lies_under_its_root() {
    let root = Root::choose(Some("/chosen".into()), variables(&[])).unwrap();
    for (path, expected) in [
        (root.sources(), "/chosen/sources.tsv"),
        (root.manifest(), "/chosen/sinex-sample.json"),
        (root.sample(), "/chosen/sample"),
        (root.results(), "/chosen/out"),
        (root.lock(), "/chosen/sample.lock"),
    ] {
        assert_eq!(path, Path::new(expected));
    }
}

#[devkit::test]
fn the_requested_mix_controls_each_source_and_detects_a_substitution() {
    assert!(Mix::from_weights(100, &[0; 4]).is_err());
    assert!(Mix::from_weights(100, &[1; 3]).is_err());
    for unit in [1, 10, 100, 100_000, 300_000, 1_000_000] {
        let mix = Mix::from_weights(10 * unit, &[1, 2, 3, 4]).unwrap();
        assert_eq!(
            mix,
            Mix {
                commands: unit,
                journals: unit * 2,
                flows: unit * 3,
                terminal: 0,
                editor: unit * 4
            }
        );
        let mut kinds = json!({"command.imported":unit,"journal.entry":unit*2+10,"lake.observed":unit*3,"editor.reported":unit*4});
        assert!(mix.matches(&kinds, 10));
        kinds["lake.observed"] = json!(unit * 3 - 1);
        kinds["editor.reported"] = json!(unit * 4 + 1);
        assert!(!mix.matches(&kinds, 10));
        if unit <= 100 {
            let dir = tempfile::tempdir().unwrap();
            let generated = mix.generate(dir.path()).unwrap();
            for (format, count) in [("journald", unit * 2), ("integration-socket", unit * 4)] {
                let input = generated
                    .iter()
                    .find(|input| input.format == format)
                    .unwrap();
                assert_eq!(fs::read_dir(&input.path).unwrap().count(), 1);
                let path = input.path.join(inputs::SPOOL);
                let mut digest = blake3::Hasher::new();
                measurements::hash_input(&mut digest, input).unwrap();
                let mut expected = blake3::Hasher::new();
                measurements::hash_file(&mut expected, format, &path).unwrap();
                assert_eq!(digest.finalize(), expected.finalize());
                let data = fs::read(path).unwrap();
                let mut rest = data.as_slice();
                for i in 0..count {
                    let (header, bytes) = rest.split_at(56);
                    let len = u64::from_le_bytes(header[..8].try_into().unwrap());
                    let (entry, next) = bytes.split_at(len as usize);
                    let us = 1_600_000_000_000_000 + i * 1_000_000;
                    assert_eq!(header[8..16], (us * 1000).to_le_bytes());
                    assert_eq!(header[48..], (!len).to_le_bytes());
                    assert_eq!(
                        &header[16..48],
                        blake3::hash(&[&header[..16], entry].concat()).as_bytes()
                    );
                    if format == "journald" {
                        assert!(entry.starts_with(b"__CURSOR=measurement:"));
                        assert!(entry.ends_with(b"\n\n"));
                        assert!(
                            std::str::from_utf8(entry)
                                .unwrap()
                                .contains(&format!("\n__REALTIME_TIMESTAMP={us}\n"))
                        );
                    } else {
                        assert!(entry.ends_with(b"\n"));
                        assert!(!entry[..entry.len() - 1].contains(&b'\n'));
                        let event: Value = serde_json::from_slice(entry).unwrap();
                        assert_eq!(event["event"], "BufEnter");
                        assert_eq!(event["path"], format!("source/{i}.rs"));
                    }
                    rest = next;
                }
                assert!(rest.is_empty());
            }
            for (file, expected) in [
                ("zsh_history".to_owned(), unit),
                (format!("lake/{}", inputs::FLOWS), unit * 3),
            ] {
                assert_eq!(
                    fs::read_to_string(dir.path().join(file))
                        .unwrap()
                        .lines()
                        .count() as u64,
                    expected
                );
            }
        }
    }
}

#[devkit::test]
fn a_cast_includes_one_header_in_the_requested_population() {
    for size in [1, 2, 101] {
        let mix = Mix::from_weights(size, &[0, 0, 0, 0, 1]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let generated = mix.generate(dir.path()).unwrap();
        let [input] = generated.as_slice() else {
            panic!("expected one cast")
        };
        assert_eq!(input.format, "asciinema");
        let file = input.path.join("20251009/bench/session.cast");
        let text = fs::read_to_string(&file).unwrap();
        let rows: Vec<Value> = text
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(rows.len() as u64, size);
        assert_eq!(rows[0]["version"], 3);
        assert!(
            rows[1..]
                .iter()
                .all(|r| r[0] == 0.01 && r[1] == "o" && r[2].is_string())
        );
        assert!(mix.matches(&json!({"terminal.session":1,"terminal.output":size-1}), 0));
        assert!(!mix.matches(&json!({"terminal.output":size}), 0));
        let mut digest = blake3::Hasher::new();
        measurements::hash_input(&mut digest, input).unwrap();
        let mut expected = blake3::Hasher::new();
        measurements::hash_file(&mut expected, "asciinema", &file).unwrap();
        assert_eq!(digest.finalize(), expected.finalize());
    }
}

#[devkit::test]
fn the_payload_check_detects_length_drift_with_unchanged_counts() {
    // The header replaces the first (shortest) write. At each supported
    // scale the remaining ranks repeat in complete hundreds.
    for n in [1_000_000, 3_000_000, 10_000_000] {
        let mix = Mix::from_weights(n, &[0, 0, 0, 0, 1]).unwrap();
        let cycles = n / 100;
        let mut rows =
            vec![json!({"event_type":"terminal.session","events":1,"bytes_power_of_two":8})];
        for (lower, count) in [
            (10, 10 * cycles - 1),
            (20, 42 * cycles),
            (83, 23 * cycles),
            (95, 15 * cycles),
            (211, 9 * cycles),
            (579, cycles),
        ] {
            rows.push(json!({"event_type":"terminal.output","events":count,
                "bytes_power_of_two":if lower == 579 {10} else {8}, "value_from":lower}));
        }
        let mut profile = Value::Array(rows);
        assert!(mix.size_errors(&profile, 0).is_empty());
        profile[6]["value_from"] = json!(20);
        assert!(!mix.size_errors(&profile, 0).is_empty());
    }
    // A whole journal cycle plus the two exceptional entries and another
    // pair in prefill. Both streams start with an empty and a long message.
    let mix = Mix::from_weights(102, &[0, 1, 0, 0]).unwrap();
    let mut profile = Value::Array(
        [(0, 2), (1, 92), (256, 6), (512, 2), (32776, 2)]
            .into_iter()
            .map(|(lower, n)| {
                json!({"event_type":"journal.entry","events":n,
            "bytes_power_of_two":if lower == 32776 {15} else {9}, "value_from":lower})
            })
            .collect(),
    );
    assert!(mix.size_errors(&profile, 2).is_empty());
    profile[1]["events"] = json!(93);
    profile[2]["events"] = json!(5);
    assert!(!mix.size_errors(&profile, 2).is_empty());
}

#[devkit::test]
fn journal_text_tracks_the_short_body_and_long_tail_at_each_scale() {
    for end in [102, 1_000_000, 3_000_000, 10_000_000] {
        let mut lengths = (end - 100..end)
            .map(|i| {
                let text = inputs::journal_message(i);
                assert!(text.starts_with(&format!("synthetic café record {i} ")));
                text.len()
            })
            .collect::<Vec<_>>();
        lengths.sort_unstable();
        assert_eq!(
            [9, 49, 74, 89, 98].map(|i| lengths[i]),
            [32, 80, 149, 190, 550]
        );
        assert!((10_900..11_100).contains(&lengths.iter().sum::<usize>()));
    }
}

#[devkit::test]
fn wal_syncs_follow_each_backend_and_context_through_the_window() {
    use measurements::wal_syncs;
    let before = json!({"io":[
        {"object":"wal","backend_type":"client backend","context":"init","fsyncs":2,"stats_reset":"a"},
        {"object":"wal","backend_type":"client backend","context":"normal","fsyncs":10,"stats_reset":"a"},
        {"object":"wal","backend_type":"walwriter","context":"normal","fsyncs":3,"stats_reset":"b"},
        {"object":"relation","fsyncs":400}
    ]});
    let mut after = before.clone();
    after["io"][0]["fsyncs"] = json!(4);
    after["io"][1]["fsyncs"] = json!(20);
    after["io"][2]["fsyncs"] = json!(5);
    after["io"][3]["fsyncs"] = json!(700);
    after["io"].as_array_mut().unwrap().reverse();
    assert_eq!(wal_syncs(&before, &after), Some(14));
    assert_eq!(wal_syncs(&before, &before), Some(0));
    for (field, value) in [
        ("stats_reset", json!("c")),
        ("fsyncs", json!(2)),
        ("fsyncs", Value::Null),
        ("context", json!("init")),
    ] {
        let mut bad = after.clone();
        bad["io"][1][field] = value;
        assert_eq!(wal_syncs(&before, &bad), None);
    }
    after["io"].as_array_mut().unwrap().pop();
    assert_eq!(wal_syncs(&before, &after), None);
    assert_eq!(wal_syncs(&after, &before), None);
    let absent = json!({"io":[]});
    assert_eq!(wal_syncs(&absent, &absent), None);
}
