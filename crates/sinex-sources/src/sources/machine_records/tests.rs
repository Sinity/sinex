use super::*;
use crate::sources::fields;
use serde_json::json;
use sinex_model::{EventPayload, MaterialId, ReadingOrder, RecordOutcome};
use sinex_source_core::drivers::dir_snapshot::DirState;
use sinex_source_core::{DrainInput, Limits, drain};

fn reader(value: Value) -> FieldReader {
    FieldReader::new(value.as_object().unwrap().clone())
}

fn at(rfc3339: &str) -> sinex_model::Timestamp {
    fields::rfc3339(rfc3339).unwrap()
}

#[devkit::test]
fn a_reactivated_generation_is_its_own_record() {
    let line = |activated_at: &str, revision: &str| {
        json!({"generation": "453", "activated_at": activated_at,
            "store_path": "/nix/store/aaaa-nixos-system-host-1", "sinnix_revision": revision,
            "nixos_label": "26.11.1.abc", "host": "host-a"})
    };
    let first = generation(reader(line("2026-07-05T23:41:04+00:00", "f6de85-dirty"))).unwrap();
    let again = generation(reader(line("2026-07-06T08:31:47+00:00", "a30b46"))).unwrap();
    assert_eq!(
        GenerationActivated::declaration()
            .key_rule
            .as_ref()
            .unwrap(),
        &sinex_model::kinds::KeyRule::Fields {
            fields: ["host", "generation", "activated_at"]
                .map(String::from)
                .to_vec()
        }
    );
    let key = |g: &GenerationActivated| {
        sinex_model::EquivalenceKey::of(
            GenerationActivated::EVENT_TYPE,
            &["host", "generation", "activated_at"],
            &serde_json::to_value(g).unwrap(),
        )
    };
    assert_ne!(key(&first[0]), key(&again[0]), "a re-activation is new");
    let reread = generation(reader(line("2026-07-05T23:41:04+00:00", "f6de85-dirty"))).unwrap();
    assert_eq!(key(&first[0]), key(&reread[0]), "a re-read is a repeat");
}

fn drain_payloads(
    parser: &Stateless<ExperimentParser>,
    acquired: &sinex_source_core::drivers::Acquired,
) -> Vec<(String, Value)> {
    let m = acquired.material.as_ref().unwrap();
    drain(
        parser,
        DrainInput {
            source: "machine.experiments",
            class: Class::Open,
            material: MaterialId(uuid::Uuid::nil()),
            bytes: m.record_bytes(),
            records: &m.records,
            carry: Value::Null,
            reading_order: &|_| ReadingOrder(0),
            limits: Limits::default(),
            manifest: &m.manifest,
        },
    )
    .unwrap()
    .into_iter()
    .flat_map(|c| c.outcomes)
    .flat_map(|o| match o {
        RecordOutcome::Events { events, .. } => events
            .into_iter()
            .map(|e| (e.event_type.to_owned(), e.payload))
            .collect::<Vec<_>>(),
        RecordOutcome::Failure { reason, .. } => panic!("{reason}"),
    })
    .collect()
}

#[devkit::test]
fn experiment_runs_start_and_finish() {
    let owned = tempfile::tempdir().unwrap();
    let root = owned.path().to_path_buf();
    let run = root.join("20260512T142820Z-smoke");
    let nested = root.join("bench-1/runs/bench-1-cold-1");
    std::fs::create_dir_all(&run).unwrap();
    std::fs::create_dir_all(&nested).unwrap();
    let started = json!({"run_id": "smoke-1", "host": "host-a", "command": ["true"],
        "cwd": "/work", "git": {"dirty": true}, "notes": [], "pre_state": {"kernel": "6"},
        "started_at": "2026-05-12T14:28:20+00:00", "workload": "smoke",
        "schema": "machine-experiment-run-v1"});
    std::fs::write(run.join("started.json"), started.to_string()).unwrap();
    let mut manifest = started.clone();
    manifest["ended_at"] = json!("2026-05-12T14:28:21+00:00");
    manifest["exit_status"] = json!(0);
    manifest["post_state"] = json!({"kernel": "6"});
    std::fs::write(run.join("manifest.json"), manifest.to_string()).unwrap();
    std::fs::write(
        nested.join("manifest.json"),
        json!({"run_id": "bench-1-cold-1", "host": "host-a", "command": ["nix", "build"],
            "started_at": "2026-06-29T19:40:00,963299500+00:00",
            "ended_at": "2026-06-29T19:41:32,963299500+00:00", "exit_status": 0,
            "execution_outcome": {"status": "success"}})
        .to_string(),
    )
    .unwrap();
    std::fs::write(nested.join("manifest.template.json"), "{}").unwrap();
    std::fs::write(root.join("bench-1/plan.json"), "{}").unwrap();

    let d = EXPERIMENT_DIR.at(root.clone(), "host-a".into());
    let mut state = DirState::default();
    let acquired = d
        .poll(sinex_model::Timestamp::now, &Value::Null, &mut state)
        .unwrap();
    let events = drain_payloads(&Stateless(ExperimentParser), &acquired);
    let mut types: Vec<&str> = events.iter().map(|(t, _)| t.as_str()).collect();
    types.sort_unstable();
    assert_eq!(
        types,
        ["experiment.run", "experiment.run", "experiment.started"],
        "templates and plans are not runs"
    );
    let bench = events
        .iter()
        .find(|(_, p)| p["run_id"] == "bench-1-cold-1")
        .unwrap();
    assert_eq!(
        serde_json::from_value::<sinex_model::Timestamp>(bench.1["ended_at"].clone()).unwrap(),
        at("2026-06-29T19:41:32.9632995Z"),
        "a comma before the fraction"
    );
    assert_eq!(bench.1["extra"]["execution_outcome"]["status"], "success");
    let smoke = events
        .iter()
        .find(|(t, p)| t == "experiment.run" && p["run_id"] == "smoke-1")
        .unwrap();
    assert_eq!(smoke.1["exit_status"], 0);
    assert_eq!(smoke.1["post_state"]["kernel"], "6");

    let m = acquired.material.as_ref().unwrap();
    let cursor = (m.cursor_at)(m.records.last().unwrap().1).unwrap();
    std::fs::remove_file(run.join("started.json")).unwrap();
    let after = d
        .poll(sinex_model::Timestamp::now, &cursor, &mut state)
        .unwrap();
    assert!(
        drain_payloads(&Stateless(ExperimentParser), &after).is_empty(),
        "a removed file says nothing about its run"
    );
}

#[devkit::test]
fn a_backfilled_run_has_no_end() {
    let run = experiment(
        reader(
            json!({"run_id": "launch-1", "host": "host-a", "command": ["capture"],
            "started_at": "2026-03-12T17:28:50+01:00", "ended_at": null, "exit_status": null,
            "git": {}, "notes": ["backfilled"]}),
        ),
        false,
    )
    .unwrap();
    let Experiment::Run(run) = run else {
        panic!("a manifest is a run");
    };
    assert_eq!((run.ended_at, run.exit_status), (None, None));
    assert_eq!(run.started_at, Some(at("2026-03-12T16:28:50Z")));
    assert!(experiment(reader(json!({"host": "h"})), true).is_err());
}

#[devkit::test]
fn the_machine_root_plans_one_binding_per_file_present() {
    let owned = tempfile::tempdir().unwrap();
    let root = owned.path();
    for name in [
        "generations.jsonl",
        "config-drift.jsonl",
        "borg_status.jsonl.nested",
    ] {
        std::fs::write(root.join(name), "").unwrap();
    }
    std::fs::create_dir(root.join("experiment")).unwrap();
    let settings = sinex_source_core::Settings::new("host-a");
    let mut sources: Vec<String> = FORMAT
        .plan(root, &settings)
        .unwrap()
        .into_iter()
        .map(|b| b.source)
        .collect();
    sources.sort();
    assert_eq!(
        sources,
        [
            "machine.config-drift",
            "machine.experiments",
            "machine.generations"
        ]
    );
    let one = FORMAT
        .plan(&root.join("generations.jsonl"), &settings)
        .unwrap();
    assert_eq!(one.len(), 1);
    assert_eq!(one[0].parser, "machine-generations");
    for b in FORMAT.plan(root, &settings).unwrap() {
        assert_eq!((FORMAT.source)(&b).unwrap().spec().name, b.source);
        assert!((FORMAT.reader.unwrap())(sinex_model::Timestamp::now, &b).is_ok());
    }
}

#[devkit::test]
fn a_refused_machine_record_is_not_an_absent_lane() {
    let root = tempfile::tempdir().unwrap();
    let mut settings = Settings::new("fixture-host");
    settings.inputs = sinex_source_core::input::InputAccess::within(vec![root.path().to_owned()]);
    assert!(FORMAT.plan(root.path(), &settings).unwrap().is_empty());
    std::os::unix::fs::symlink("other", root.path().join("generations.jsonl")).unwrap();
    assert!(
        FORMAT
            .plan(root.path(), &settings)
            .unwrap_err()
            .contains("generations.jsonl")
    );
}
