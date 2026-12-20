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
        ["king", "kingfisher", "popup", "abcd", "EF", "g", "h"]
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
    let mut search = async |grants: &str| {
        query::set_grants(&mut conn, grants).await.unwrap();
        query::run(
            &mut conn,
            "events where kingfisher | fields id",
            None,
            &context,
            &query::Page::default(),
        )
        .await
        .unwrap()
        .rows
    };
    assert!(search("").await.is_empty());
    let hits = search("guarded").await;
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
