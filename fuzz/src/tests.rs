use super::*;
#[test]
fn synthetic_regressions_exercise_valid_and_invalid_inputs() {
    for bytes in [
        b"{}".as_slice(),
        b"{invalid",
        b"{\"path\":\"tabs\\tand\\nlines\",\"members\":[]}",
        b"\xff\x00",
    ] {
        manifest_roundtrip(bytes);
        producer_roundtrip(bytes);
        query(bytes);
    }
    for text in [
        "events",
        "events where source = 'synthetic'",
        "sinex:ev/00000000-0000-0000-0000-000000000000",
        "events where (",
        "events | count",
    ] {
        query(text.as_bytes());
    }
}

/// The checked-in seeds of one fuzz target, in name order. A target without
/// seeds is a fixture that lost its reader.
fn seeds(target: &str) -> Vec<(String, Vec<u8>)> {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("seeds")
        .join(target);
    let mut seeds: Vec<(String, Vec<u8>)> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            (name, std::fs::read(path).unwrap())
        })
        .collect();
    assert!(!seeds.is_empty(), "{target} has no seeds");
    seeds.sort();
    seeds
}

#[test]
fn copy_delimiters_unicode_and_seeds_roundtrip_through_the_copy_reader() {
    use sqlx::Connection;
    let database = devkit::pg::test_database().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let mut connection = sqlx::PgConnection::connect(&database.url(None))
            .await
            .unwrap();
        sqlx::Executor::execute(&mut connection, "CREATE TEMP TABLE copy_input (value text)")
            .await
            .unwrap();
        let mut texts: Vec<String> = [
            "",
            "nul\0byte",
            "tab\tline\nreturn\rslash\\",
            "\\N",
            "zażółć\t🍋",
        ]
        .map(String::from)
        .into();
        for (name, bytes) in seeds("copy_escape") {
            texts.push(String::from_utf8(bytes).unwrap_or_else(|_| panic!("{name} is UTF-8")));
        }
        for text in texts {
            copy_escape_in(&mut connection, &text).await;
        }
    });
}

/// Decode `bytes` as a current producer frame, failing when it does not
/// decode, and check its round trip.
fn valid_frame(name: &str, bytes: &[u8]) -> sinex_protocol::nats::Ingress {
    let frame = serde_json::from_slice(bytes)
        .unwrap_or_else(|error| panic!("{name} is no longer a producer frame: {error}"));
    producer_roundtrip(bytes);
    frame
}

#[test]
fn producer_seeds_decode_as_current_frames_in_every_class() {
    use sinex_model::DbCheck;
    use sinex_protocol::nats::Ingress;
    let seeds = seeds("producer_roundtrip");
    let names: Vec<&str> = seeds.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, ["chunk.json", "events.json"]);
    let mut chunk = valid_frame("chunk.json", &seeds[0].1);
    let Ingress::Chunk { data, .. } = &mut chunk else {
        panic!("expected chunk metadata")
    };
    data.extend_from_slice(b"abc");
    let (headers, body) = sinex_transport::producer::encode("fixture", &chunk).unwrap();
    let Ingress::Chunk {
        descriptor,
        offset,
        total,
        data,
        ..
    } = sinex_transport::chunks::ingress(Some(&headers), &body).unwrap()
    else {
        panic!("chunk.json is not a chunk frame");
    };
    assert_eq!(
        (descriptor, offset, total, data),
        (vec![1, 0, 3], 0, 3, b"abc".to_vec())
    );
    for class in sinex_model::Class::VALUES {
        let mut frame: serde_json::Value = serde_json::from_slice(&seeds[1].1).unwrap();
        frame["events"][0]["class"] = serde_json::json!(class);
        let Ingress::Events { events, .. } =
            valid_frame("events.json", &serde_json::to_vec(&frame).unwrap())
        else {
            panic!("events.json is not an events frame");
        };
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind.name, "note.document");
        assert_eq!(serde_json::to_value(events[0].class).unwrap(), *class);
    }
}

#[test]
fn manifest_and_query_seeds_replay_through_their_properties() {
    for (name, bytes) in seeds("manifest_roundtrip") {
        serde_json::from_slice::<sinex_model::Manifest>(&bytes)
            .unwrap_or_else(|error| panic!("{name} is no longer a manifest: {error}"));
        manifest_roundtrip(&bytes);
    }
    for (_, bytes) in seeds("query") {
        query(&bytes);
    }
}

#[test]
fn manifest_details_keep_overflowing_integer_roundtrip() {
    let input = include_bytes!("../seeds/manifest_roundtrip/overflowing-integer.json");
    let manifest: sinex_model::Manifest = serde_json::from_slice(input).unwrap();
    assert!(manifest.details["me$i"][0]["end"].is_f64());
    manifest_roundtrip(input);
}

/// Words of the query language, so generated queries reach past the first
/// token far more often than random text does.
const QUERY_WORDS: &[&str] = &[
    "events",
    "commands",
    "where",
    "not",
    "and",
    "or",
    "(",
    ")",
    "source",
    "event_type",
    "text",
    "=",
    "!=",
    ">",
    "<",
    "'synthetic'",
    "\"phrase\"",
    "since:7d",
    "|",
    "count",
    "by",
    "sort",
    "limit",
    "10",
    "group",
    "fields",
    "as",
    "of",
    "-",
    "!",
    "near:",
    "sinex:ev/",
    "2026-11-09",
    "1d",
    "len(",
    "exists",
    "in",
];

// Each run tries new inputs: queries assembled from the language's words and
// the seed queries with bytes changed, inserted or removed. A pull request
// runs the default number of cases; the nightly run raises PROPTEST_CASES.
proptest::proptest! {
    #[test]
    fn generated_queries_keep_the_query_properties(
        words in proptest::collection::vec(proptest::sample::select(QUERY_WORDS), 0..40),
    ) {
        query(words.join(" ").as_bytes());
    }

    #[test]
    fn changed_seed_queries_keep_the_query_properties(
        seed in proptest::prelude::any::<proptest::sample::Index>(),
        edits in proptest::collection::vec((proptest::prelude::any::<proptest::sample::Index>(), proptest::num::u8::ANY, 0u8..3), 1..16),
    ) {
        static SEEDS: std::sync::LazyLock<Vec<Vec<u8>>> = std::sync::LazyLock::new(|| seeds("query").into_iter().map(|(_, bytes)| bytes).collect());
        let mut bytes = SEEDS[seed.index(SEEDS.len())].clone();
        for (at, byte, kind) in edits {
            let position = at.index(bytes.len() + 1);
            match kind {
                0 if position < bytes.len() => bytes[position] = byte,
                1 => bytes.insert(position, byte),
                _ if position < bytes.len() => {
                    bytes.remove(position);
                }
                _ => bytes.push(byte),
            }
        }
        query(&bytes);
    }

    #[test]
    fn arbitrary_text_keeps_the_query_properties(text in "\\PC{0,200}") {
        query(text.as_bytes());
    }
}
