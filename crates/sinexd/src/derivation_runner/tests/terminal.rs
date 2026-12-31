use super::*;
use sinex_derivations::terminal::Screens;
use sinex_model::event_types::machine::TerminalScreen;
use sinex_model::{Manifest, Payloads};
use sinex_source_core::{Parser, RecordContext};
use sinex_sources::sources::asciinema::{CAST, CastParser};
use sinex_store::{commit_log, query, read_models};

fn cast() -> Vec<Event> {
    let manifest = Manifest::from_json(json!({"path":"/fixtures/shell/session.cast"}));
    let context = RecordContext {
        location: None,
        manifest: &manifest,
        member: None,
    };
    let material = MaterialId::new();
    let mut record_offset = 0;
    let mut carry = Default::default();
    [
        json!({"version":3,"timestamp":T,"term":{"cols":40,"rows":10}}),
        json!([0, "o", "king"]),
        json!([0, "i", "unseeninput"]),
        json!([0, "o", "fisher"]),
        json!([0, "o", "\x1b_Ga=T;graphicspayload\x1b"]),
        json!([0, "o", "\\\x1b[?1049hpopup\x1b[?1049l\x1b[2J\x1b[H"]),
        json!([0, "r", "4x2"]),
        json!([0, "o", "abcdEF\r\ng\r\nh"]),
    ]
    .into_iter()
    .map(|line| {
        let text = line.to_string();
        let bytes = text.as_bytes();
        let (payloads, next) = CastParser.parse(&bytes, &carry, &context).unwrap();
        carry = next;
        let [payload] = payloads.as_slice() else {
            panic!("expected one cast reading")
        };
        let origin = Origin::Record {
            location: RecordLocation {
                material,
                record_offset,
            },
            output_index: 0,
        };
        record_offset += bytes.len() as u64 + 1;
        payload
            .build(
                CAST.name,
                origin,
                ReadingOrder(0),
                *blake3::hash(bytes).as_bytes(),
                Class::Guarded,
            )
            .unwrap()
    })
    .collect()
}

async fn rows(world: &World) -> Vec<TerminalScreen> {
    let mut rows = world.live::<TerminalScreen>().await;
    rows.sort_by_key(|row| (row.sequence, row.change));
    rows
}

#[devkit::test]
async fn search_replayed_cast_and_trace_the_visible_word(db: devkit::pg::TestDatabase) {
    let world = World::with_keys(db, vec![Box::new(Screens)]).await;
    let mut events = cast();
    let mut expected = [events[0].id, events[1].id, events[3].id];
    let tail = events.split_off(3);
    world.admit(events).await;
    let mut runner = world.driver_with(vec![Box::new(Screens)], vec![]).await;
    runner.catch_up().await.unwrap();
    assert_eq!(rows(&world).await[0].text, "king");
    world.admit(tail).await;
    runner.catch_up().await.unwrap();
    let incremental = rows(&world).await;
    assert_eq!(
        incremental
            .iter()
            .map(|row| row.text.as_str())
            .collect::<Vec<_>>(),
        ["king", "kingfisher", "popup", "abcdEF", "g", "h"]
    );
    assert_eq!(
        runner
            .recompute_all(Screens::NAME, None)
            .await
            .unwrap()
            .keys_marked,
        1
    );
    runner.catch_up().await.unwrap();
    assert_eq!(rows(&world).await, incremental);

    let mut conn = PgConnection::connect(&world.url).await.unwrap();
    let page =
        commit_log::after_in_one_snapshot(&mut conn, 0, 100, sinex_store::PAGE_BYTES, |_, _| true)
            .await
            .unwrap();
    let mut tx = read_models::begin_page(&mut conn).await.unwrap();
    read_models::apply_search_text(&mut tx, &page.events)
        .await
        .unwrap();
    commit_log::set_consumer_position(&mut tx, read_models::SEARCH_TEXT, page.up_to.unwrap())
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let context = sinex_query::Context::utc("2024-06-16T00:00:00Z".parse().unwrap());
    let mut search = async |grants: &str, text: &str| {
        query::set_grants(&mut conn, grants).await.unwrap();
        query::run(
            &mut conn,
            &format!("events where {text} | fields id"),
            None,
            &context,
            &query::Page::default(),
        )
        .await
        .unwrap()
        .rows
    };
    assert!(search("", "kingfisher").await.is_empty());
    assert!(search("", "abcdef").await.is_empty());
    assert_eq!(search("guarded", "abcdef").await.len(), 1);
    assert!(search("guarded", "abcdefg").await.is_empty());
    let hits = search("guarded", "kingfisher").await;
    let [hit] = hits.as_slice() else {
        panic!("unexpected hits: {hits:?}")
    };
    let reference =
        sinex_query::Reference::Event(serde_json::from_value(hit["id"].clone()).unwrap());
    let event = query::read_live_event(&mut conn, &reference)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        event.payload_as::<TerminalScreen>().unwrap(),
        incremental[1]
    );
    let Origin::Derived { mut parents } = event.origin else {
        panic!("expected screen provenance")
    };
    parents.sort_unstable();
    expected.sort_unstable();
    assert_eq!(parents, expected);
}

/// A parser checkpoint restarts the cast clock and sequence, never the
/// terminal. The screen still consumes the complete, ordered live prefix.
#[devkit::test]
async fn replay_across_materials_preserves_history_and_an_archived_gap(
    db: devkit::pg::TestDatabase,
) {
    use sinex_sources::sources::asciinema::{Carry, cast_records};
    let world = World::with_keys(db, vec![Box::new(Screens)]).await;
    let mut carry = Carry::default();
    let mut events = vec![];
    let mut file_offset = 0;
    let mut pages = vec![];
    for lines in [
        vec![
            json!({"version":3,"timestamp":T,"term":{"cols":30,"rows":2}}),
            json!([0, "o", "\x1b[?2026h"]),
            json!([0.01, "o", "first"]),
        ],
        vec![
            json!([0.01, "o", "\r\nsecond"]),
            json!([0.01, "o", "\r\nthird"]),
        ],
        vec![json!([0.01, "o", "\x1b[?2026l"])],
    ] {
        let material = MaterialId::new();
        let manifest = Manifest::from_json(
            json!({"path":"/fixtures/shell/session.cast","file_offset":file_offset}),
        );
        let context = RecordContext {
            location: None,
            manifest: &manifest,
            member: None,
        };
        let checkpoint = serde_json::to_vec(&carry).unwrap();
        let mut bytes = Vec::new();
        let mut ids = Vec::new();
        for line in lines {
            let text = line.to_string();
            let raw = text.as_bytes();
            let (payloads, next) = CastParser.parse(&raw, &carry, &context).unwrap();
            carry = next;
            let location = RecordLocation {
                material,
                record_offset: bytes.len() as u64,
            };
            let event = payloads[0]
                .build(
                    CAST.name,
                    Origin::Record {
                        location,
                        output_index: 0,
                    },
                    ReadingOrder(file_offset),
                    *blake3::hash(raw).as_bytes(),
                    Class::Guarded,
                )
                .unwrap();
            ids.push(event.id);
            events.push(event);
            bytes.extend_from_slice(raw);
            bytes.push(b'\n');
        }
        pages.push((material, manifest, checkpoint, bytes, ids, file_offset));
        file_offset += pages.last().unwrap().3.len() as i64;
    }
    let mut restored = Vec::new();
    for (material, manifest, checkpoint, bytes, ids, order) in pages.into_iter().rev() {
        let context = RecordContext {
            location: None,
            manifest: &manifest,
            member: None,
        };
        let mut state: Carry = serde_json::from_slice(&checkpoint).unwrap();
        let (records, consumed) = cast_records(&bytes);
        assert_eq!(consumed, bytes.len());
        assert_eq!(records.len(), ids.len());
        for ((start, end), id) in records.into_iter().zip(ids) {
            let raw = &bytes[start..end];
            let (payloads, next) = CastParser.parse(&raw, &state, &context).unwrap();
            state = next;
            let location = RecordLocation {
                material,
                record_offset: start as u64,
            };
            let mut event = payloads[0]
                .build(
                    CAST.name,
                    Origin::Record {
                        location,
                        output_index: 0,
                    },
                    ReadingOrder(order),
                    *blake3::hash(raw).as_bytes(),
                    Class::Guarded,
                )
                .unwrap();
            event.id = id;
            assert_eq!(event, *events.iter().find(|e| e.id == id).unwrap());
            restored.push(event);
        }
    }
    let missing = events[3].id;
    let key = events[0].payload["recording"].as_str().unwrap().to_owned();
    let env = Env::at(at(0), TimeSettings::new("UTC", 4, 0).unwrap());
    let expected = Keyed::compute(&Screens, &key, &events, &env);
    assert!(expected.error.is_none());
    world.admit(restored).await;
    let mut runner = world.driver_with(vec![Box::new(Screens)], vec![]).await;
    runner.catch_up().await.unwrap();
    let original = rows(&world).await;
    assert_eq!(
        original,
        expected
            .outputs
            .iter()
            .map(|e| e.payload_as::<TerminalScreen>().unwrap())
            .collect::<Vec<_>>()
    );
    assert_eq!(
        original
            .iter()
            .map(|row| row.text.as_str())
            .collect::<Vec<_>>(),
        ["first", "second", "third"]
    );
    world.moved(Act::Archive, vec![missing]).await;
    runner.catch_up().await.unwrap();
    assert!(rows(&world).await.is_empty());
    world.moved(Act::Restore, vec![missing]).await;
    runner.catch_up().await.unwrap();
    assert_eq!(rows(&world).await, original);
}
