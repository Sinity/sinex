//! Source admission, including real registration, stage ranking and committed reads.
use super::*;
use sinex_model::event_types::imported_text::TranscriptCue;
use sinex_model::{EventPayload, SourceDeclaration, SourceRef};
use sinex_query::Reference;

const SOURCE: &str = "synthetic.observations";

async fn source_writer(db: &devkit::pg::TestDatabase) -> crate::AdmissionContext {
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    crate::source_declarations::register(
        &mut writer,
        &[SourceDeclaration {
            source: SourceRef {
                name: SOURCE.into(),
                version: 1,
            },
            family: "sinex".into(),
            kinds: vec![
                CommandExecuted::declaration().clone(),
                TranscriptCue::declaration().clone(),
            ],
        }],
    )
    .await
    .unwrap();
    writer
}

fn source_batch(material: MaterialId, events: Vec<Event>) -> Batch {
    let mut offered = registering(material, events);
    let BatchKind::Source(progress) = &mut offered.kind else {
        unreachable!()
    };
    progress.source = Some(SourceRef {
        name: SOURCE.into(),
        version: 1,
    });
    progress.binding = SOURCE.into();
    offered
}

fn cue(material: MaterialId, output_index: u64, content: u8, order: i64) -> Event {
    Event::build(
        &TranscriptCue {
            text: format!("cue-{content}"),
            ..Default::default()
        },
        SOURCE,
        Origin::Record {
            location: RecordLocation {
                material,
                record_offset: 3,
            },
            output_index,
        },
        ReadingOrder(order),
        [content; 32],
        Class::Open,
    )
    .unwrap()
}

async fn delayed_change(db: devkit::pg::TestDatabase, first: Event, again: Event, late: Event) {
    let mut writer = source_writer(&db).await;
    let (loc, output) = first.location().unwrap();
    let record = Reference::Record {
        material: loc.material.0,
        offset: loc.record_offset as i64,
        event_type: Some(first.event_type.clone()),
        output: Some(output),
    };
    let subject = match &first.equivalence_key {
        Some(key) => Reference::Key {
            source: first.source.clone(),
            event_type: first.event_type.clone(),
            key: key.0.clone(),
        },
        None => record.clone(),
    };
    let offer = |e: Event| source_batch(e.location().unwrap().0.material, vec![e]);
    let admitted = admit_one(&mut writer, &offer(first.clone())).await;
    assert_eq!(admitted.admitted_ids, [first.id]);
    let repeat = admit_one(&mut writer, &offer(again.clone())).await;
    assert_eq!((repeat.repeats, repeat.commit_seq), (1, None));
    writer.close().await.unwrap();

    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let delayed = admit_one(&mut writer, &offer(late.clone())).await;
    assert_eq!(
        (delayed.older, delayed.replaced, delayed.commit_seq),
        (1, 0, None)
    );
    writer.close().await.unwrap();

    let mut reader = PgConnection::connect(&db.url(None)).await.unwrap();
    for reference in [&record, &subject] {
        let shown = crate::query::show(&mut reader, reference).await.unwrap();
        assert_eq!(shown["id"], first.id.to_string());
        assert_eq!(shown["reading_order"], 10);
        assert_eq!(shown["state"], "live");
    }
    let rows = crate::confirmed::rows(&mut reader, &[first.id.0, again.id.0, late.id.0])
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!((rows[0].id, rows[0].reading_order), (first.id.0, 10));
    assert_eq!(
        crate::query::current_seq(&mut reader).await.unwrap(),
        admitted.commit_seq.unwrap().1
    );
}

#[devkit::test]
async fn keyed_confirmation_across_materials_rejects_late_change_after_reopen(
    db: devkit::pg::TestDatabase,
) {
    delayed_change(
        db,
        keyed(SOURCE, 1, 1, 10),
        keyed(SOURCE, 1, 1, 30),
        keyed(SOURCE, 1, 2, 20),
    )
    .await;
}

#[devkit::test]
async fn location_confirmation_rejects_late_change_after_reopen(db: devkit::pg::TestDatabase) {
    let m = MaterialId::new();
    delayed_change(db, cue(m, 7, 1, 10), cue(m, 7, 1, 30), cue(m, 7, 2, 20)).await;
}

fn command_at(m: MaterialId, content: u8, order: i64) -> Event {
    let mut command = keyed(SOURCE, 1, content, order);
    command.origin = Origin::Record {
        location: RecordLocation {
            material: m,
            record_offset: 0,
        },
        output_index: 0,
    };
    command
}

fn pair(m: MaterialId, content: u8, order: i64) -> Vec<Event> {
    vec![command_at(m, content, order), cue(m, 7, content, order)]
}

#[devkit::test]
async fn staged_winners_and_transaction_boundaries_preserve_confirmations(
    db: devkit::pg::TestDatabase,
) {
    let mut writer = source_writer(&db).await;
    let m = MaterialId::new();
    let offer = |content, order| source_batch(m, pair(m, content, order));
    let first = admit_one(&mut writer, &offer(1, 10)).await;
    assert_eq!(first.admitted, 2);

    // Several stages in a single transaction see the changes of earlier
    // stages, including repeats. A rollback discards those confirmations.
    let mut tx = writer.begin().await.unwrap();
    let repeated = tx.admit(&offer(1, 50), &NoDerivations).await.unwrap();
    assert_eq!((repeated.repeats, repeated.admitted), (2, 0));
    assert_eq!(
        tx.admit(&offer(2, 40), &NoDerivations).await.unwrap().older,
        2
    );
    tx.rollback().await.unwrap();

    // A delayed change competing in the same COPY loses to the confirmation,
    // whichever arrives first. An older identical offer cannot lower it.
    let mut staged = pair(m, 1, 30);
    staged.extend(pair(m, 2, 20));
    staged.swap(1, 3);
    let mut tx = writer.begin().await.unwrap();
    let grouped = tx
        .admit(&source_batch(m, staged), &NoDerivations)
        .await
        .unwrap();
    assert_eq!(
        (grouped.superseded, grouped.repeats, grouped.admitted),
        (2, 2, 0)
    );
    assert_eq!(
        tx.admit(&offer(1, 11), &NoDerivations)
            .await
            .unwrap()
            .repeats,
        2
    );
    assert_eq!(
        tx.admit(&offer(2, 20), &NoDerivations).await.unwrap().older,
        2
    );
    tx.commit().await.unwrap();
    let changed = admit_one(&mut writer, &offer(2, 40)).await;
    assert_eq!((changed.replaced, changed.admitted), (2, 2));

    // The newer reading starts its own confirmation history.
    assert_eq!(admit_one(&mut writer, &offer(1, 30)).await.older, 2);
    assert_eq!(admit_one(&mut writer, &offer(1, 41)).await.replaced, 2);
}

#[devkit::test]
async fn confirmation_ties_use_hash_and_leave_other_outputs_and_sources_independent(
    db: devkit::pg::TestDatabase,
) {
    let mut writer = source_writer(&db).await;
    let m = MaterialId::new();
    let first = source_batch(m, vec![cue(m, 0, 2, 10), cue(m, 1, 2, 10)]);
    assert_eq!(admit_one(&mut writer, &first).await.admitted, 2);
    admit_one(&mut writer, &source_batch(m, vec![cue(m, 0, 2, 30)])).await;
    let change = source_batch(m, vec![cue(m, 0, 1, 30), cue(m, 1, 1, 20)]);
    let out = admit_one(&mut writer, &change).await;
    assert_eq!((out.older, out.replaced), (1, 1));
    let larger = source_batch(m, vec![cue(m, 0, 3, 30)]);
    assert_eq!(admit_one(&mut writer, &larger).await.replaced, 1);

    let sources = batch(vec![keyed("left", 1, 1, 10), keyed("right", 1, 1, 10)]);
    assert_eq!(admit_one(&mut writer, &sources).await.admitted, 2);
    admit_one(&mut writer, &batch(vec![keyed("left", 1, 1, 30)])).await;
    let later = batch(vec![keyed("left", 1, 2, 20), keyed("right", 1, 2, 20)]);
    let out = admit_one(&mut writer, &later).await;
    assert_eq!((out.older, out.replaced), (1, 1));
    assert_eq!(live(&mut writer, "left").await["k1"], "cmd-1");
    assert_eq!(live(&mut writer, "right").await["k1"], "cmd-2");
}

#[devkit::test]
async fn one_physical_output_cannot_mix_source_orders(db: devkit::pg::TestDatabase) {
    let mut writer = source_writer(&db).await;
    let m = MaterialId::new();
    let first = cue(m, 0, 1, 10);
    let mut other = cue(m, 0, 1, 30);
    other.source = "other".into();
    for staged in [true, false] {
        let offer = if staged {
            registering(m, vec![first.clone(), other.clone()])
        } else {
            admit_one(&mut writer, &registering(m, vec![first.clone()])).await;
            registering(m, vec![other.clone()])
        };
        let mut tx = writer.begin().await.unwrap();
        let err = tx.admit(&offer, &NoDerivations).await.unwrap_err();
        assert!(matches!(err, crate::Error::Invalid(_)), "{err:?}");
        tx.rollback().await.unwrap();
    }
    let allowed = registering(m, vec![cue(m, 0, 2, 20)]);
    assert_eq!(admit_one(&mut writer, &allowed).await.replaced, 1);
}

#[devkit::test]
async fn source_withdrawal_follows_confirmation_but_restore_starts_at_the_reading(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::lifecycle::Act;
    let mut writer = source_writer(&db).await;
    let m = MaterialId::new();
    let first = pair(m, 1, 10);
    admit_one(&mut writer, &source_batch(m, first.clone())).await;
    admit_one(&mut writer, &source_batch(m, pair(m, 1, 30))).await;
    let mut drop_records = source_batch(m, vec![]);
    drop_records.archive.push(ArchiveRequest::RemovedAtSource {
        locations: first.iter().map(|e| e.location().unwrap().0).collect(),
    });
    let gone = admit_one(&mut writer, &drop_records).await;
    assert_eq!((gone.removed_at_source, gone.replaced), (2, 2));
    let ids: Vec<_> = gone.admitted_ids.iter().map(|e| e.0).collect();
    let rows = crate::confirmed::rows(&mut writer, &ids).await.unwrap();
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert_eq!(
            (row.record_state.as_str(), row.reading_order),
            ("removed", 31)
        );
    }
    assert_eq!(
        admit_one(&mut writer, &source_batch(m, pair(m, 2, 20)))
            .await
            .older,
        2
    );
    for (act, events) in [
        (Act::Archive, gone.admitted_ids),
        (Act::Restore, first.iter().map(|e| e.id).collect()),
    ] {
        let ended =
            crate::lifecycle::tests::move_events(&mut writer, act, events, &NoDerivations).await;
        assert!(
            matches!(ended, crate::lifecycle::Ended::Ok { .. }),
            "{ended:?}"
        );
    }
    assert_eq!(
        admit_one(&mut writer, &source_batch(m, pair(m, 2, 20)))
            .await
            .replaced,
        2
    );
}

#[devkit::test]
async fn suppress_repeat_does_not_confirm_different_content(db: devkit::pg::TestDatabase) {
    let mut writer = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let m = MaterialId::new();
    let offer = |value, order| {
        let mut reading = sampled(m, 0, value);
        reading.reading_order = ReadingOrder(order);
        registering(m, vec![reading])
    };
    let first = offer(90, 10);
    admit_one(&mut writer, &first).await;
    assert_eq!(admit_one(&mut writer, &offer(90, 30)).await.repeats, 1);
    assert_eq!(admit_one(&mut writer, &offer(80, 40)).await.repeats, 1);
    let mut dropped = registering(m, vec![]);
    dropped.archive.push(ArchiveRequest::RemovedAtSource {
        locations: vec![RecordLocation {
            material: m,
            record_offset: 0,
        }],
    });
    let gone = admit_one(&mut writer, &dropped).await;
    let rows = crate::confirmed::rows(&mut writer, &[gone.admitted_ids[0].0])
        .await
        .unwrap();
    assert_eq!(rows[0].reading_order, 31);
    assert_eq!(rows[0].payload["percent"], 90.0);
}

#[devkit::test]
async fn scoped_replay_compares_against_surviving_confirmations_and_refreshes_selected_ids(
    db: devkit::pg::TestDatabase,
) {
    let mut writer = source_writer(&db).await;
    let origin = MaterialId::new();
    let original = pair(origin, 1, 10);
    admit_one(&mut writer, &source_batch(origin, original.clone())).await;
    let other = MaterialId::new();
    let cross = vec![command_at(other, 1, 30)];
    assert_eq!(
        admit_one(&mut writer, &source_batch(other, cross))
            .await
            .repeats,
        1
    );
    let replay = |material, events| {
        let operation = OperationId::new();
        Batch {
            kind: BatchKind::Replay {
                operation,
                source: Some(SourceRef {
                    name: SOURCE.into(),
                    version: 1,
                }),
                host: None,
            },
            archive: vec![ArchiveRequest::Replay {
                offsets: None..None,
                failed_records: vec![],
                scope: sinex_model::ReplayScope {
                    materials: vec![material],
                    ..Default::default()
                },
                operation,
            }],
            ..batch(events)
        }
    };
    let late = command_at(other, 2, 20);
    let out = admit_one(&mut writer, &replay(other, vec![late])).await;
    assert_eq!((out.replay_archived, out.older), (0, 1));
    let fresh = pair(origin, 1, 10);
    let out = admit_one(&mut writer, &replay(origin, fresh.clone())).await;
    assert_eq!((out.replay_archived, out.admitted), (2, 2));
    for (old, new) in original.iter().zip(fresh) {
        let shown = crate::query::show(&mut writer, &Reference::Event(old.id.0))
            .await
            .unwrap();
        assert_eq!(shown["state"], "archived");
        assert!(out.admitted_ids.contains(&new.id));
    }
    assert_eq!(
        admit_one(&mut writer, &source_batch(origin, pair(origin, 2, 20)))
            .await
            .replaced,
        2
    );
}
