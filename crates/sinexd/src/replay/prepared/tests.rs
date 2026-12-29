use super::*;
use sinex_model::{
    Class, Event, MaterialId, OperationId, Origin, ReadingOrder, RecordLocation, ReplayScope,
    TsOrig, event_types::telemetry::HardwareState,
};

#[test]
fn preparation_preserves_valid_deep_payloads_and_unknown_source_time() {
    let directory = tempfile::tempdir().unwrap();
    let operation = OperationId::new();
    let material = MaterialId::new();
    let location = RecordLocation {
        material,
        record_offset: 0,
    };
    let state = serde_json::from_str(&format!("{}0{}", "[".repeat(125), "]".repeat(125))).unwrap();
    let event = Event::build(
        &HardwareState {
            row_id: 1,
            captured_at: None,
            host: Some("synthetic".into()),
            boot_id: None,
            state,
            values: Default::default(),
        },
        "synthetic",
        Origin::Record {
            location,
            output_index: 0,
        },
        ReadingOrder(1),
        [7; 32],
        Class::Open,
    )
    .unwrap();
    assert_eq!(event.ts_orig, TsOrig::unknown());
    let payload = serde_json::to_vec(&event.payload).unwrap();
    assert!(serde_json::from_slice::<serde_json::Value>(&payload).is_ok());
    let records = vec![RecordOutcome::Events {
        location: Some(location),
        events: vec![event.clone()],
    }];
    let batch = ReadBatch {
        source: None,
        host: None,
        records,
        removals: Vec::new(),
    };
    let encoded = serde_json::to_vec(&batch).unwrap();
    assert!(
        serde_json::from_slice::<ReadBatch>(&encoded).is_err(),
        "the default preparation decoder rejects this otherwise valid payload"
    );
    let mut preparation = Builder::new(scratch(directory.path()).unwrap(), Default::default());
    let scope = ReplayScope {
        materials: vec![material],
        ..ReplayScope::default()
    };
    preparation.push(batch, location, 1).unwrap();
    let mut prepared = preparation
        .finish(operation, scope, Vec::new())
        .unwrap()
        .next(1)
        .unwrap()
        .unwrap();
    prepared.next().unwrap().unwrap();
    let recovered = prepared.next().unwrap().unwrap();
    let RecordOutcome::Events { events, .. } = &recovered.records[0] else {
        panic!("preparation changed an event into a failure")
    };
    assert_eq!(events, &[event]);
    assert!(prepared.next().is_none());
}

#[test]
fn moved_key_repeated_offer_and_withdrawal_form_one_indivisible_range() {
    let directory = tempfile::tempdir().unwrap();
    let material = MaterialId::new();
    let at = |record_offset| RecordLocation {
        material,
        record_offset,
    };
    let mut builder = Builder::new(scratch(directory.path()).unwrap(), Default::default());
    let mut moved = None;
    // The first offer used to be at 20. The second is offered again at
    // 30 and withdrawn at 40. Only the record at 50 is independent.
    for (offset, row) in [(0, 1), (10, 2), (20, 3), (30, 2), (40, 4), (50, 5)] {
        let location = at(offset);
        let event = Event::build(
            &HardwareState {
                row_id: row,
                captured_at: None,
                host: Some("example".into()),
                boot_id: None,
                state: serde_json::json!({}),
                values: Default::default(),
            },
            "example",
            Origin::Record {
                location,
                output_index: 0,
            },
            ReadingOrder(1),
            [1; 32],
            Class::Open,
        )
        .unwrap();
        if offset == 0 {
            moved = event.equivalence_key.clone();
        }
        builder
            .push(
                ReadBatch {
                    source: None,
                    host: None,
                    records: vec![RecordOutcome::Events {
                        location: Some(location),
                        events: vec![event],
                    }],
                    removals: if offset == 40 {
                        vec![at(30)]
                    } else {
                        Vec::new()
                    },
                },
                location,
                10,
            )
            .unwrap();
    }
    let mut plan = builder
        .finish(
            OperationId::new(),
            ReplayScope {
                materials: vec![material],
                ..ReplayScope::default()
            },
            Vec::new(),
        )
        .unwrap();
    plan.cuts
        .old_key(at(20), "example", "hardware.state", &moved.unwrap().0);
    let first = plan.next(1).unwrap().unwrap();
    assert_eq!(first.range(), None..Some(at(50)));
    assert_eq!(first.bytes(), 50);
    assert_eq!(first.counts(), (5, 0));
    let last = plan.next(1).unwrap().unwrap();
    assert_eq!(last.range(), Some(at(50))..None);
    assert_eq!(last.counts(), (1, 0));
    assert!(plan.next(1).unwrap().is_none());
}

#[test]
fn a_large_selection_sends_only_each_ranges_materials_to_admission() {
    let directory = tempfile::tempdir().unwrap();
    let mut builder = Builder::new(scratch(directory.path()).unwrap(), Default::default());
    let materials: Vec<_> = (0..4096).map(|_| MaterialId::new()).collect();
    for &material in &materials {
        builder
            .push(
                ReadBatch {
                    source: None,
                    host: None,
                    records: vec![],
                    removals: vec![],
                },
                RecordLocation {
                    material,
                    record_offset: 0,
                },
                1,
            )
            .unwrap();
    }
    let mut plan = builder
        .finish(
            OperationId::new(),
            ReplayScope {
                materials: materials.clone(),
                ..Default::default()
            },
            vec![],
        )
        .unwrap();
    for expected in materials.chunks(37) {
        let mut batches = plan.next(37).unwrap().unwrap();
        let archive = batches.next().unwrap().unwrap();
        let [ArchiveRequest::Replay { scope, .. }] = archive.archive.as_slice() else {
            panic!("expected range archive")
        };
        assert_eq!(scope.materials, expected);
    }
    assert!(plan.next(1).unwrap().is_none());
}
