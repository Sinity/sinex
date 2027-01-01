use super::*;
use crate::writer;
use serde_json::json;
use sinex_model::{InputRef, MaterialId, RecordLocation};
use sinex_protocol::Confirmed;
use sinex_transport::frame_bytes;
use sqlx::Connection;
use std::sync::Arc;

/// A daemon slice for tests: NATS, a database, the writer, the ingress task
/// and a content store.
fn encoded_fixture(bytes: &[u8]) -> (hashed_blobs::EncodedBlob, Vec<u8>) {
    use std::io::Read;
    let directory = tempfile::tempdir().unwrap();
    let prepared = hashed_blobs::Preparation::new(directory.path())
        .unwrap()
        .plain_checked(bytes, 3, || Ok::<_, hashed_blobs::Error>(()))
        .unwrap();
    let descriptor = prepared.descriptor();
    let mut encoded = Vec::new();
    prepared.into_file().read_to_end(&mut encoded).unwrap();
    (descriptor, encoded)
}
struct TestReply {
    payload: Vec<u8>,
}
async fn rpc(
    client: &async_nats::Client,
    subject: String,
    payload: Vec<u8>,
) -> Result<TestReply, sinex_transport::replies::ReplyError> {
    let producer = subject.rsplit_once('.').expect("producer subject").1;
    let value: Value = sinex_transport::replies::request_bytes(
        client,
        subject.clone(),
        producer,
        payload,
        Duration::from_secs(20),
    )
    .await?;
    Ok(TestReply {
        payload: serde_json::to_vec(&value).expect("reply JSON"),
    })
}

fn test_source(producer: &str) -> sinex_model::SourceRef {
    sinex_model::SourceRef {
        name: producer.into(),
        version: 1,
    }
}

fn imported_kind() -> sinex_model::KindDeclaration {
    use sinex_model::EventPayload;
    sinex_model::event_types::CommandImported::declaration().clone()
}

fn test_write(
    producer: &str,
    kinds: Vec<sinex_model::KindDeclaration>,
) -> crate::ingress::write_access::WriteGrant {
    let mut prefixes = kinds
        .iter()
        .map(|kind| kind.kind.name.split('.').next().unwrap().to_owned())
        .collect::<Vec<_>>();
    prefixes.extend([producer.to_owned(), "not".into()]);
    prefixes.sort();
    prefixes.dedup();
    crate::ingress::write_access::WriteGrant {
        family: producer.into(),
        host: Some("test-host".into()),
        source_prefixes: vec![producer.into()],
        source_declarations: vec![sinex_model::SourceDeclaration {
            source: test_source(producer),
            family: producer.into(),
            kinds,
        }],
        canonical_kinds: vec![],
        forward_signals: false,
        kind_prefixes: prefixes,
        classes: vec![sinex_model::Class::Open, sinex_model::Class::Guarded],
        canonical_prefixes: vec![],
    }
}

/// What admission counted for an admitted frame.
fn counts(ack: &Acknowledgment) -> sinex_model::AdmissionCounts {
    match &ack.result {
        sinex_protocol::FrameResult::Admitted { counts, .. } => *counts,
        other => panic!("not an admitted frame: {other:?}"),
    }
}

/// The material an admitted material frame registered.
fn material(ack: &Acknowledgment) -> Option<sinex_model::MaterialId> {
    match &ack.result {
        sinex_protocol::FrameResult::Admitted { material, .. } => *material,
        other => panic!("not an admitted frame: {other:?}"),
    }
}

/// The kinds a kind registration frame registered.
fn kinds(ack: &Acknowledgment) -> serde_json::Value {
    match &ack.result {
        sinex_protocol::FrameResult::KindsRegistered { kinds } => serde_json::json!(kinds),
        other => panic!("not a kind registration: {other:?}"),
    }
}

struct Harness {
    api: crate::api::Api,
    requests: Requests,
    writer: WriterHandle,
    reads: sqlx::PgPool,
    nats: devkit::nats::TestNats,
    subjects: Subjects,
    client: async_nats::Client,
    url: String,
    blobs: Blobs,
    store_dir: std::path::PathBuf,
    stop: watch::Sender<bool>,
    /// A second broker connection, open before the ingress reports ready.
    observer: async_nats::Client,
    _db: devkit::pg::TestDatabase,
}

/// A request without a deadline: these tests are about the answer, which a
/// busy machine may take longer to give.
fn request(operation: &str, arguments: impl serde::Serialize) -> command_surface::RunnableRequest {
    let mut request = command_surface::RunnableRequest::new(
        operation,
        serde_json::to_value(arguments).unwrap(),
        sinex_model::OperationId::new().to_string(),
    );
    request.deadline = command_surface::Deadline::None;
    request
}

impl Harness {
    async fn socket<T: serde::de::DeserializeOwned>(
        &self,
        token: &str,
        path: &str,
        operation: &str,
        arguments: impl serde::Serialize,
    ) -> command_surface::Answer<T> {
        use http_body_util::BodyExt;
        use tower::ServiceExt;
        let socket = crate::api::router(
            self.api.clone(),
            self.requests.operations.clone(),
            crate::api::Tokens::new(
                Some("reader".into()),
                Some("agent".into()),
                Some("operator".into()),
            ),
            watch::channel(0).1,
            watch::channel(()).1,
        );
        let request = request(operation, arguments);
        let reply = socket
            .oneshot(
                axum::http::Request::post(path)
                    .header("authorization", format!("Bearer {token}"))
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(
                        serde_json::to_vec(&request).unwrap(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();

        let bytes = reply.into_body().collect().await.unwrap().to_bytes();
        serde_json::from_slice(&bytes).unwrap()
    }

    async fn operation<T: serde::de::DeserializeOwned + Send + 'static>(
        &self,
        producer: &str,
        operation: &str,
        arguments: impl serde::Serialize,
    ) -> command_surface::Answer<T> {
        let request = request(operation, arguments);
        sinex_transport::replies::request_json(
            &self.client,
            self.subjects.request(producer),
            producer,
            &request,
            Duration::from_secs(20),
        )
        .await
        .unwrap()
    }

    async fn start(db: devkit::pg::TestDatabase) -> Self {
        Self::start_with_grants(db, Default::default()).await
    }
    async fn start_with_source(
        db: devkit::pg::TestDatabase,
        producer: &str,
        kinds: Vec<sinex_model::KindDeclaration>,
    ) -> Self {
        Self::start_with_grants(
            db,
            std::collections::BTreeMap::from([(
                producer.into(),
                crate::ingress::fetch::Grants {
                    write: Some(test_write(producer, kinds)),
                    ..Default::default()
                },
            )]),
        )
        .await
    }
    async fn start_with_material_reader(db: devkit::pg::TestDatabase) -> Self {
        Self::start_with_grants(
            db,
            std::collections::BTreeMap::from([(
                "replica".into(),
                crate::ingress::fetch::Grants {
                    kind_prefixes: vec!["command".into()],
                    classes: vec![sinex_model::Class::Open, sinex_model::Class::Guarded],
                    ..Default::default()
                },
            )]),
        )
        .await
    }

    async fn start_with_grants(
        db: devkit::pg::TestDatabase,
        grants: crate::ingress::fetch::ProducerGrants,
    ) -> Self {
        Self::launch(db, grants, devkit::nats::test_nats().unwrap(), None).await
    }

    /// Start on `nats`, the daemon side using `daemon` when it needs its own
    /// connection.
    async fn launch(
        db: devkit::pg::TestDatabase,
        mut grants: crate::ingress::fetch::ProducerGrants,
        nats: devkit::nats::TestNats,
        daemon: Option<async_nats::Client>,
    ) -> Self {
        let configured_sources: std::collections::BTreeSet<_> = grants
            .values()
            .filter_map(|grant| grant.write.as_ref())
            .flat_map(|write| {
                write
                    .source_declarations
                    .iter()
                    .map(|declaration| declaration.source.clone())
            })
            .collect();
        for producer in [
            "kitty",
            "phone",
            "polylogue",
            "example",
            "session",
            "node",
            "other-node",
            "unknown-node",
        ] {
            // Explicit immutable artifacts own their source identity; a generic
            // fixture producer must not invent a second definition of it.
            if configured_sources.contains(&test_source(producer)) {
                continue;
            }
            grants
                .entry(producer.into())
                .or_default()
                .write
                .get_or_insert_with(|| test_write(producer, vec![imported_kind()]));
        }
        let grants = Arc::new(grants);
        let subjects = Subjects::new(nats.prefix());
        let client = async_nats::connect(nats.url()).await.unwrap();
        let url = db.url(None);
        let connection = <sqlx::PgConnection as sqlx::Connection>::connect(&url)
            .await
            .unwrap();
        let mut catalog_conn = PgConnection::connect(&url).await.unwrap();
        crate::publisher::ensure_stream(
            &mut catalog_conn,
            &crate::publisher::context(client.clone()),
            &subjects,
        )
        .await
        .unwrap();
        // The catalog and every grant's declarations in one registration.
        let mut declarations = crate::catalog::source_declarations();
        for write in grants.values().filter_map(|grant| grant.write.as_ref()) {
            declarations.extend(write.source_declarations.iter().cloned());
        }
        sinex_store::source_declarations::register(&mut catalog_conn, &declarations)
            .await
            .unwrap();
        let store_dir = std::env::temp_dir().join(format!("sinex-ingress-{}", Uuid::now_v7()));
        let blobs = Blobs::open(&store_dir).unwrap();
        let (handle, queues) = writer::channels();
        tokio::spawn(writer::run(
            url.clone(),
            writer::claim(connection).await.unwrap(),
            queues,
            Arc::new(sinex_store::NoDerivations),
            Some(blobs.clone()),
        ));
        // One connection for requests, so a test can hold it to make a
        // request wait.
        let reads = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap();
        let (stop, stopped) = watch::channel(false);
        let api = crate::api::Api {
            changes: None,
            backup_copy: Default::default(),
            backup_producers: None,
            derivations: crate::derivation_runner::Catalog::new(&Default::default()).unwrap(),
            source_config: Default::default(),
            source_status: Default::default(),
            sampler: Default::default(),
            running_stages: Default::default(),
            sql_cursors: Default::default(),
            stop: stopped.clone(),
            library_roots: Vec::new(),
            library_cache: store_dir.join("library-cache"),
            reads: reads.clone(),
            writer: Some(handle.clone()),
            blobs: blobs.clone(),
            zone: jiff::tz::TimeZone::get("UTC").unwrap(),
            day_start: jiff::civil::Time::constant(4, 0, 0, 0),
            agent_grants: vec![],
            unlock: Default::default(),
            host: "test-host".into(),
        };
        let requests = Requests {
            operations: Arc::new(crate::api::operation_table(api.clone())),
            client: client.clone(),
            consumer_admin: std::sync::Arc::new(tokio::sync::Mutex::new(())),
            read_grants: grants.clone(),
            subjects: subjects.clone(),
            reads: reads.clone(),
            blobs: blobs.clone(),
        };
        let mut ingest = Ingest::new(
            subjects.clone(),
            handle.clone(),
            PgConnection::connect(&url).await.unwrap(),
            blobs.clone(),
            "test-host".into(),
            grants,
        )
        .unwrap();
        ingest.daemon_derivations = crate::derivation_runner::Catalog::new(&Default::default())
            .unwrap()
            .names();
        let observed_requests = requests.clone();
        let observer = async_nats::connect(nats.url()).await.unwrap();
        let (ready, responders_ready) = tokio::sync::oneshot::channel();
        let task_client = daemon.unwrap_or_else(|| client.clone());
        tokio::spawn(async move {
            run(task_client, ingest, requests, stopped, ready)
                .await
                .unwrap()
        });
        responders_ready
            .await
            .expect("producer request subscriptions become ready");
        let harness = Self {
            api,
            requests: observed_requests,
            writer: handle,
            reads,
            nats,
            subjects,
            client,
            url,
            blobs,
            store_dir,
            stop,
            observer,
            _db: db,
        };
        // The ingress stream exists once the task has started.
        harness.wait_for_stream().await;
        harness
    }

    async fn wait_for_stream(&self) {
        let js = jetstream::new(self.client.clone());
        for _ in 0..500 {
            if js.get_stream(self.subjects.ingress_stream()).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("ingress stream was not created");
    }

    /// Send a frame as `producer` and wait for its acknowledgment, after
    /// writing the fixture bytes it names to its spool directory, as a
    /// producer on this host does.
    async fn send(&self, producer: &str, frame: &Ingress) -> Acknowledgment {
        let mut spooled = Vec::new();
        match frame {
            Ingress::Material { material, .. } => {
                spooled.push(material.blob.clone());
                spooled.extend(material.chunks.iter().map(|chunk| chunk.blob.clone()));
            }
            Ingress::LargeFrame { blob, .. } => {
                spooled.push(blob.clone());
                if let Ok(bytes) = std::fs::read(self.fixture_path(blob))
                    && let Ok(Ingress::Material { material, .. }) = serde_json::from_slice(&bytes)
                {
                    spooled.push(material.blob.clone());
                }
            }
            _ => {}
        }
        for blob in spooled {
            let Ok(bytes) = std::fs::read(self.fixture_path(&blob)) else {
                continue;
            };
            if let Err(reason) = frame_bytes::write(
                &self.store_dir,
                producer,
                frame.frame(),
                &blob,
                bytes.len() as u64,
                bytes.as_slice(),
            ) {
                return Acknowledgment {
                    number: 0,
                    frame: frame.frame().into(),
                    body: Default::default(),
                    result: sinex_protocol::FrameResult::Refused {
                        kind: FrameRefusal::Bytes,
                        reason: reason.to_string(),
                    },
                };
            }
        }
        let (mut headers, body) = sinex_transport::producer::encode(producer, frame).unwrap();
        // Redelivery tests intentionally bypass broker deduplication.
        headers.insert("Nats-Msg-Id", uuid::Uuid::now_v7().to_string().as_str());
        self.send_message(producer, headers, body).await
    }

    /// Send `frame` as a large frame: its JSON written to the frame's
    /// directory, the message naming it.
    async fn send_large(&self, producer: &str, frame: &Ingress) -> Acknowledgment {
        let bytes = serde_json::to_vec(frame).unwrap();
        let blob = self.fixture_blob(&bytes);
        self.send(
            producer,
            &Ingress::LargeFrame {
                frame: frame.frame().into(),
                blob,
                length: bytes.len() as u64,
            },
        )
        .await
    }

    fn remove_fixture(&self, blob: &str) {
        // The whole-blob fixture may never have been written for a chunked frame.
        if let Err(error) = std::fs::remove_file(self.fixture_path(blob)) {
            assert_eq!(error.kind(), std::io::ErrorKind::NotFound, "{error}");
        }
    }

    fn fixture_path(&self, blob: &str) -> std::path::PathBuf {
        self.store_dir
            .join("fixtures")
            .join(blake3::hash(blob.as_bytes()).to_hex().as_str())
    }
    fn fixture_blob(&self, bytes: &[u8]) -> String {
        let blob = format!("blake3:{}", blake3::hash(bytes).to_hex());
        let path = self.fixture_path(&blob);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
        blob
    }

    async fn send_raw(&self, producer: &str, body: Vec<u8>) -> Acknowledgment {
        self.send_message(producer, async_nats::HeaderMap::new(), body)
            .await
    }

    async fn send_message(
        &self,
        producer: &str,
        headers: async_nats::HeaderMap,
        body: Vec<u8>,
    ) -> Acknowledgment {
        let expected = sinex_transport::chunks::ingress(Some(&headers), &body)
            .ok()
            .map(|frame| frame.frame().to_owned())
            .filter(|name| !name.is_empty() && !name.contains('\0'))
            .unwrap_or_else(|| format!("malformed/{}", blake3::hash(&body).to_hex()));
        let expected_hash = blake3::hash(expected.as_bytes()).to_hex().to_string();
        let mut acks = self
            .client
            .subscribe(self.subjects.ack(producer))
            .await
            .unwrap();
        self.client.flush().await.unwrap();
        jetstream::new(self.client.clone())
            .publish_with_headers(self.subjects.ingress(producer), headers, body.into())
            .await
            .unwrap()
            .await
            .unwrap();
        let hint = loop {
            let message = tokio::time::timeout(Duration::from_secs(20), acks.next())
                .await
                .expect("ack hint")
                .unwrap();
            let hint: sinex_protocol::AckHint = serde_json::from_slice(&message.payload).unwrap();
            if hint.frame_hash == expected_hash {
                break hint;
            }
        };
        let page: sinex_protocol::RecordedPage = sinex_transport::replies::request_json(
            &self.client,
            self.subjects.recorded(producer),
            producer,
            &RecordedQuery {
                numbers: vec![hint.number],
                ..Default::default()
            },
            Duration::from_secs(20),
        )
        .await
        .unwrap();
        page.acknowledgments
            .into_iter()
            .find(|ack| ack.number == hint.number)
            .expect("complete recorded ack")
    }

    async fn recorded(&self, producer: &str, frames: &[&str]) -> Vec<Acknowledgment> {
        let mut after = 0;
        let mut all = Vec::new();
        loop {
            let page: sinex_protocol::RecordedPage = sinex_transport::replies::request_json(
                &self.client,
                self.subjects.recorded(producer),
                producer,
                &RecordedQuery {
                    frames: frames.iter().map(|frame| (*frame).into()).collect(),
                    after,
                    ..Default::default()
                },
                Duration::from_secs(20),
            )
            .await
            .unwrap();
            all.extend(page.acknowledgments);
            match page.next {
                Some(next) => after = next,
                None => return all,
            }
        }
    }

    async fn materials(&self, producer: &str, after: i64, limit: u32) -> Vec<ProducerMaterial> {
        let page: sinex_protocol::MaterialsPage = sinex_transport::replies::request_json(
            &self.client,
            self.subjects.materials(producer),
            producer,
            &Materials { after, limit },
            Duration::from_secs(20),
        )
        .await
        .unwrap();
        page.materials
    }

    fn material_frame(&self, frame: &str, bytes: &[u8]) -> (MaterialId, Ingress) {
        self.material_for("kitty", frame, bytes)
    }
    fn material_for(&self, producer: &str, frame: &str, bytes: &[u8]) -> (MaterialId, Ingress) {
        let blob = self.fixture_blob(bytes);
        let id = MaterialId::new();
        (
            id,
            Ingress::Material {
                frame: frame.into(),
                material: Box::new(MaterialFrame {
                    source: test_source(producer),
                    id,
                    input: InputRef {
                        kind: "file".into(),
                        locator: "/home/op/.zsh_history".into(),
                        host: "laptop".into(),
                    },
                    blob,
                    length: bytes.len() as u64,
                    chunks: Vec::new(),
                    parser: sinex_sources::sources::zsh::SPEC.parser.into(),
                    parser_version: sinex_sources::sources::zsh::SPEC.parser_version,
                    part_index: 0,
                    previous_part: None,
                    manifest: sinex_model::Manifest::from_json(json!({"media_type": "text/plain"})),
                }),
            },
        )
    }

    /// The record failures a refused frame's row records.
    async fn recorded_failures(&self, frame: &str) -> i64 {
        self.count(&format!(
            "SELECT (outcome->>'failures')::bigint FROM core.ingress_frames WHERE frame = '{frame}'"
        ))
        .await
    }

    async fn count(&self, sql: &str) -> i64 {
        let mut conn = PgConnection::connect(&self.url).await.unwrap();
        sqlx::query_scalar(sql).fetch_one(&mut conn).await.unwrap()
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.stop.send_replace(true);
        if let Err(error) = std::fs::remove_dir_all(&self.store_dir) {
            eprintln!("failed to remove test directory: {error}");
        }
    }
}

fn imported(material: MaterialId, record_offset: u64, command: &str) -> ProducerEvent {
    ProducerEvent {
        kind: sinex_model::KindRef {
            name: "command.imported".into(),
            version: 2,
        },
        payload: json!({
            "command": command,
            "hostname": "laptop",
            "started_at": "2026-10-18T12:00:00Z",
            "header_elapsed": 0,
            // Distinct per place, so the tests' records stay distinct.
            "n": record_offset
        }),
        location: Some(RecordLocation {
            material,
            record_offset,
        }),
        output_index: 0,
        parents: vec![],
        reading_order: Some(0),
        class: sinex_model::Class::Open,
    }
}

/// A bundled kind's reading sent by a producer gets the key its in-process
/// build gets, from the kind's one key rule: a timed command by its fields,
/// an untimed one by its location.
#[devkit::test]
async fn producer_and_in_process_readings_of_a_bundled_kind_share_a_key(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::EventPayload;
    let h = Harness::start(db).await;
    let bytes = b": 1760788800:0;ls\nls\n";
    let (material, frame) = h.material_frame("m1", bytes);
    assert_eq!(h.send("kitty", &frame).await.refusal(), None);
    let timed = json!({"command":"ls","hostname":"h","started_at":"2026-10-27T14:00:00+02:00","paths":[],"n":1});
    let untimed = json!({"command":"ls","hostname":"h","paths":[],"n":1});
    let reading = |payload: &serde_json::Value, record_offset| ProducerEvent {
        payload: payload.clone(),
        ..imported(material, record_offset, "ls")
    };
    let ack = h
        .send(
            "kitty",
            &Ingress::Events {
                source: Some(test_source("kitty")),
                frame: "e1".into(),
                events: vec![reading(&timed, 0), reading(&untimed, 18)],
                failures: vec![],
            },
        )
        .await;
    assert_eq!(ack.refusal(), None, "{ack:?}");
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    // The producer revision covers the offered payload before typed
    // normalization, including its original offset and field order.
    let revision: Vec<u8> = sqlx::query_scalar(
        "SELECT record_hash FROM core.live_equivalence
         WHERE source = 'kitty' AND event_type = 'command.imported'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    let offered = b"command.imported\0{\"command\":\"ls\",\"hostname\":\"h\",\"started_at\":\"2026-10-27T14:00:00+02:00\",\"paths\":[],\"n\":1}";
    assert_eq!(revision.as_slice(), blake3::hash(offered).as_bytes());
    let stored: Vec<String> = sqlx::query_scalar(
        "SELECT core.decode_equivalence_key(equivalence_key) FROM core.live_equivalence
         WHERE source = 'kitty' AND event_type = 'command.imported'",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    let in_process = |payload: &serde_json::Value| {
        serde_json::from_value::<sinex_model::event_types::CommandImported>(payload.clone())
            .unwrap()
            .evaluate(sinex_model::Class::Open)
            .unwrap()
            .equivalence_key
            .map(|key| key.0)
    };
    assert_eq!(
        stored,
        [in_process(&timed).expect("a timed command is keyed")]
    );
    assert_eq!(
        stored,
        ["3b78f8fcc99a5e3e0478a51a545a57fd0dc9bcdb4037cf586ecc54461159a560"]
    );
    assert_eq!(in_process(&untimed), None);
    assert_eq!(
        h.count("SELECT count(*) FROM core.events WHERE source = 'kitty'")
            .await,
        2
    );
}

/// A synthetic Claude Code session as Polylogue sends it: the session file as
/// a material of its real input, then the session, its message and tool call
/// and the turn, keyed by Polylogue's IDs and located at their records. The
/// same reading sent again is a repeat; a newer parser's reading replaces the
/// message; the session answers Sinex's own query language; and the
/// materials request lists the file, as Polylogue reads it to rebuild.
#[devkit::test]
async fn polylogue_session_reads_like_other_events(db: devkit::pg::TestDatabase) {
    let declarations: Vec<_> = [
        ("session", "session", "started", false),
        ("message", "message", "at", true),
        ("tool_call", "call", "at", true),
        ("turn", "turn", "start", false),
    ]
    .into_iter()
    .map(|(name, key, time, guarded)| {
        let mut d = sinex_model::KindDeclaration::schemaless(
            sinex_model::KindRef {
                name: format!("polylogue.{name}"),
                version: 2,
            },
            "polylogue".into(), Some(sinex_model::event_types::RecallClass::Act));
        if name == "session" {
            // The public query resolves payload paths from this source's
            // registered schema, independently of its payload values.
            d.payload_schema = Some(json!({
                "type":"object",
                "properties":{"session":{"type":"string"},"origin":{"type":"string"},"started":{"type":"string","format":"date-time"}},
                "required":["session","origin","started"],
                "additionalProperties":true
            }));
        }
        d.key_rule = Some(sinex_model::kinds::KeyRule::Fields {
            fields: vec![key.into()],
        });
        d.time_rule = Some(sinex_model::kinds::TimeRule::FirstPresent {
            fields: vec![time.into()],
            quality: sinex_model::TimeQuality::Intrinsic,
        });
        d.replace_rule = Some(sinex_model::ReplaceRule::ReplaceWhenNewer);
        if guarded {
            d.field_hints = vec![sinex_model::kinds::FieldHint {
                field: "/text".into(),
                class: sinex_model::Class::Guarded,
            }];
        }
        d
    })
    .collect();
    let h = Harness::start_with_source(db, "polylogue", declarations.clone()).await;
    assert_eq!(
        h.send(
            "polylogue",
            &Ingress::RegisterKinds {
                frame: "kinds".into(),
                declarations: declarations.clone()
            }
        )
        .await
        .refusal(),
        None
    );
    let file = concat!(
        r#"{"type":"user","uuid":"u1","sessionId":"s1","cwd":"/home/op/morrow","message":{"content":"run the tests"}}"#,
        "\n",
        r#"{"type":"assistant","uuid":"a1","sessionId":"s1","message":{"content":[{"type":"tool_use","id":"t1","name":"Bash","input":{"command":"cargo test"}}]}}"#,
        "\n"
    );
    let blob = h.fixture_blob(file.as_bytes());
    let material = MaterialId::new();
    let frame = Ingress::Material {
        frame: "input:s1".into(),
        material: Box::new(MaterialFrame {
            source: test_source("polylogue"),
            id: material,
            input: InputRef {
                kind: "claude-code".into(),
                locator: "/home/op/.claude/projects/-home-op-morrow/s1.jsonl".into(),
                host: "laptop".into(),
            },
            blob,
            length: file.len() as u64,
            chunks: Vec::new(),
            parser: "polylogue-claude-code".into(),
            parser_version: 40,
            part_index: 0,
            previous_part: None,
            manifest: sinex_model::Manifest::from_json(json!({"media_type": "application/jsonl"})),
        }),
    };
    assert_eq!(h.send("polylogue", &frame).await.refusal(), None);
    let second = file.find('\n').unwrap() as u64 + 1;
    let at = |record_offset: u64| {
        Some(RecordLocation {
            material,
            record_offset,
        })
    };
    let event = |event_type: &str, payload: serde_json::Value, record_offset: u64, order: i64| {
        ProducerEvent {
            kind: sinex_model::KindRef {
                name: event_type.into(),
                version: 2,
            },
            payload,
            location: at(record_offset),
            output_index: 0,
            parents: vec![],
            reading_order: Some(order),
            class: sinex_model::Class::Open,
        }
    };
    let session = json!({
        "session": "claude-code:s1", "origin": "claude-code", "kind": "main", "title": null,
        "cwd": ["/home/op/morrow"], "repo": null, "branch": null, "tool_version": null,
        "mode": null, "machine": null,
        "started": "2026-10-03T09:00:00Z", "last_activity": "2026-10-03T09:00:05Z", "links": []
    });
    let message = |text: &str| {
        json!({
            "message": "claude-code:u1", "session": "claude-code:s1", "parent": null, "role": "user",
            "written_by": "human", "prompt_kind": "prose", "at": "2026-10-03T09:00:00Z",
            "model": null, "text": text, "usage": {"input": null, "cached_input": null,
            "cache_write": null, "output": null, "reasoning": null}, "cost_nusd": null,
            "stop_reason": null, "duration_ms": null, "attachments": [], "copies": []
        })
    };
    let call = json!({
        "call": "tool:claude-code:s1#t1", "session": "claude-code:s1", "message": "claude-code:a1",
        "tool": "Bash", "action": "shell", "command": "cargo test", "path": null,
        "outcome": "unknown", "outcome_reason": "no_result", "exit_code": null,
        "at": "2026-10-03T09:00:05Z", "result": null
    });
    let turn = json!({
        "turn": "claude-code:u1", "session": "claude-code:s1", "start": "2026-10-03T09:00:00Z",
        "end": "2026-10-03T09:00:05Z", "prompts": ["claude-code:u1"], "answer": "claude-code:a1",
        "slash_command": false, "tool_calls": 1, "errors": 0, "input_tokens": null,
        "output_tokens": null, "cost_nusd": null, "abandoned": false
    });
    let events = |text: &str, order: i64, name: &str| Ingress::Events {
        source: Some(test_source("polylogue")),
        frame: name.into(),
        events: vec![
            event("polylogue.session", session.clone(), 0, order),
            event("polylogue.message", message(text), 0, order),
            event("polylogue.tool_call", call.clone(), second, order),
            event("polylogue.turn", turn.clone(), 0, order),
        ],
        failures: vec![],
    };
    let ack = h
        .send("polylogue", &events("run the tests", 1, "events:1"))
        .await;
    assert_eq!(ack.refusal(), None, "{ack:?}");
    assert_eq!(counts(&ack).admitted, 4);
    // The same reading again, under a new frame: repeats.
    let again = h
        .send("polylogue", &events("run the tests", 1, "events:2"))
        .await;
    assert_eq!(counts(&again).repeats, 4, "{again:?}");
    // A newer parser reads the prompt differently: only the message changes,
    // and it replaces the live reading.
    let newer = h
        .send("polylogue", &events("run the tests, please", 2, "events:3"))
        .await;
    assert_eq!(counts(&newer).admitted, 1, "{newer:?}");
    assert_eq!(counts(&newer).repeats, 3, "{newer:?}");
    assert_eq!(
        h.count(
            "SELECT count(*) FROM core.events e WHERE e.event_type = 'polylogue.message' \
             AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)"
        )
        .await,
        1
    );
    // Field hints are metadata; admission preserves the supplied event class.
    assert_eq!(
        h.count("SELECT count(*) FROM core.events WHERE event_type = 'polylogue.message' AND class = 'open'")
            .await,
        2
    );

    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    let text = "events where event_type = polylogue.session AND payload.origin = claude-code";
    let mut ctx = sinex_query::Context::new(
        jiff::Timestamp::now(),
        jiff::tz::TimeZone::get("UTC").unwrap(),
        jiff::civil::Time::constant(4, 0, 0, 0),
    );
    ctx.catalog = Some(sinex_query::QueryCatalog::new(declarations));
    let answer = sinex_store::query::run(
        &mut conn,
        text,
        None,
        &ctx,
        &sinex_store::query::Page {
            total: false,
            size: Some(10),
            cursor: None,
        },
    )
    .await
    .unwrap();
    let rows = serde_json::to_value(answer).unwrap()["rows"].clone();
    assert_eq!(rows.as_array().unwrap().len(), 1, "{rows}");

    let page = h.materials("polylogue", 0, 10).await;
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].frame, "input:s1");
    assert_eq!(page[0].material.id, material);
    assert_eq!(page[0].material.input.kind, "claude-code");
    assert!(
        h.materials("polylogue", page[0].number, 10)
            .await
            .is_empty()
    );
    assert!(h.materials("kitty", 0, 10).await.is_empty());
}

#[devkit::test]
async fn producers_are_limited_to_their_own_subjects() {
    let subjects = Subjects::new("sx");
    // The server holds only the passwords' hashes.
    let hash = |password: &str| crate::admin::password_hash(password).unwrap();
    let daemon_hash = hash("dpw");
    let kitty_hash = hash("kpw");
    let phone_hash = hash("ppw");
    let config = subjects.authorization(
        ("daemon", &daemon_hash),
        &[("kitty", &kitty_hash), ("phone", &phone_hash)],
        &[("kitty", "kitty-scope".into())],
        &["kitty"],
    );
    // Random hash text may contain short substrings. Compare password values.
    let passwords: Vec<String> = config
        .split("password:")
        .skip(1)
        .map(|value| {
            serde_json::Deserializer::from_str(value.trim_start())
                .into_iter::<String>()
                .next()
                .unwrap()
                .unwrap()
        })
        .collect();
    assert_eq!(passwords, [daemon_hash, kitty_hash, phone_hash]);
    let api_subjects = [
        "$JS.API.CONSUMER.CREATE.SX_CONFIRMED.other",
        "$JS.API.CONSUMER.DELETE.SX_CONFIRMED.sinex-kitty-scope",
        "$JS.API.CONSUMER.MSG.NEXT.SX_CONFIRMED.sinex-phone",
        "$JS.API.CONSUMER.MSG.NEXT.SX_CONFIRMED.sinex-kitty-old-scope",
        "$JS.API.STREAM.MSG.GET.SX_CONFIRMED",
        "$JS.API.CONSUMER.MSG.NEXT.SX_CONFIRMED.sinex-kitty-scope",
    ];
    let (publish, _) = subjects.producer_permissions("kitty", Some("kitty-scope"), true);
    assert!(publish.iter().any(|subject| subject == api_subjects[5]));
    for denied in &api_subjects[..5] {
        assert!(!publish.iter().any(|subject| subject == denied));
    }
    let server = devkit::nats::Server::start_with(&devkit::nats::Options { config }).unwrap();
    let address = server.url().trim_start_matches("nats://").to_owned();
    let daemon_events = Arc::new(acl_diagnostics::Events::default());
    let kitty_events = Arc::new(acl_diagnostics::Events::default());
    let connect = |user: &str, password: &str| {
        let events = if user == "kitty" {
            &kitty_events
        } else {
            &daemon_events
        }
        .clone();
        async_nats::ConnectOptions::with_user_and_password(user.into(), password.into())
            .custom_inbox_prefix(subjects.inbox_prefix(user))
            .event_callback(move |event| {
                events.record(event);
                std::future::ready(())
            })
            .connect(address.clone())
    };
    assert!(connect("daemon", "wrong").await.is_err());
    let daemon = connect("daemon", "dpw").await.unwrap();
    let mut kitty = None;
    // Record the NATS category without disclosing credentials or message bodies.
    let initial = tokio::time::timeout(Duration::from_secs(5), async {
        let mut seen = daemon
            .subscribe("sx.ingress.*")
            .await
            .map_err(|error| format!("subscribe: {:?}", error.kind()))?;
        daemon
            .flush()
            .await
            .map_err(|error| format!("flush: {:?}", error.kind()))?;
        acl_diagnostics::ready(&daemon).await?;
        kitty = Some(
            connect("kitty", "kpw")
                .await
                .map_err(|error| format!("connect: {:?}", error.kind()))?,
        );
        let kitty = kitty.as_ref().unwrap();
        kitty
            .publish("sx.ingress.phone", "forged".into())
            .await
            .map_err(|error| format!("publish: {:?}", error.kind()))?;
        kitty
            .publish("sx.ingress.kitty", "mine".into())
            .await
            .map_err(|error| format!("publish: {:?}", error.kind()))?;
        kitty
            .flush()
            .await
            .map_err(|error| format!("flush: {:?}", error.kind()))?;
        let first = seen.next().await.ok_or("subscriber_closed")?;
        Ok::<_, String>((seen, first))
    })
    .await;
    acl_diagnostics::report(
        "ingress",
        &initial,
        &server,
        [Some(&daemon), kitty.as_ref()],
        [&daemon_events, &kitty_events],
        &api_subjects,
    );
    let (mut seen, first) = initial
        .expect("ingress exchange within five seconds")
        .expect("ingress setup and delivery");
    let kitty = kitty.unwrap();
    assert_eq!(first.subject.as_str(), "sx.ingress.kitty");
    assert_eq!(&first.payload[..], b"mine");
    assert!(
        tokio::time::timeout(Duration::from_millis(300), seen.next())
            .await
            .is_err(),
        "the forged message on another producer's subject was not delivered"
    );
    let mut reader_requests = daemon.subscribe("sx.*.phone").await.unwrap();
    acl_diagnostics::ready(&daemon).await.unwrap();
    let reader = connect("phone", "ppw").await.unwrap();
    for subject in [subjects.ingress("phone"), subjects.request("phone")] {
        reader.publish(subject, "{}".into()).await.unwrap();
    }
    reader.flush().await.unwrap();
    let allowed = tokio::time::timeout(Duration::from_secs(5), reader_requests.next())
        .await
        .expect("the read subject remains available")
        .unwrap();
    assert_eq!(allowed.subject.as_str(), subjects.request("phone"));

    let api_exchange = tokio::time::timeout(Duration::from_secs(5), async {
        let mut api = daemon
            .subscribe("$JS.API.>")
            .await
            .map_err(|error| format!("subscribe: {:?}", error.kind()))?;
        daemon
            .flush()
            .await
            .map_err(|error| format!("flush: {:?}", error.kind()))?;
        acl_diagnostics::ready(&daemon).await?;
        for subject in api_subjects {
            kitty
                .publish(subject, "{}".into())
                .await
                .map_err(|error| format!("publish: {:?}", error.kind()))?;
        }
        kitty
            .flush()
            .await
            .map_err(|error| format!("flush: {:?}", error.kind()))?;
        let allowed = api.next().await.ok_or("subscriber_closed")?;
        Ok::<_, String>((api, allowed))
    })
    .await;
    acl_diagnostics::report(
        "api",
        &api_exchange,
        &server,
        [Some(&daemon), Some(&kitty)],
        [&daemon_events, &kitty_events],
        &api_subjects,
    );
    let (mut api, allowed) = api_exchange
        .expect("API exchange within five seconds")
        .expect("API setup and delivery");
    assert_eq!(
        allowed.subject.as_str(),
        "$JS.API.CONSUMER.MSG.NEXT.SX_CONFIRMED.sinex-kitty-scope"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(300), api.next())
            .await
            .is_err(),
        "other-consumer, admin and raw-message API requests must not reach the daemon"
    );
    let mut phone_flow = daemon
        .subscribe("_INBOX.phone.synthetic.flow")
        .await
        .unwrap();
    daemon.flush().await.unwrap();
    kitty
        .publish(
            "_INBOX.phone.synthetic.flow",
            serde_json::to_vec(&sinex_protocol::replies::FlowAck::Accepted {
                stream: "forged".into(),
                sequence: 0,
            })
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    kitty.flush().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(300), phone_flow.next())
            .await
            .is_err(),
        "one credential cannot acknowledge another principal's flow"
    );
    let mut phone_inbox = kitty.subscribe("_INBOX.phone.>").await.unwrap();
    kitty.flush().await.unwrap();
    daemon
        .publish("_INBOX.phone.synthetic", "private response".into())
        .await
        .unwrap();
    daemon.flush().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(300), phone_inbox.next())
            .await
            .map_or(true, |message| message.is_none()),
        "producer must not eavesdrop another identity's RPC reply inbox"
    );
    let mut raw_confirmed = kitty.subscribe("sx.confirmed.>").await.unwrap();
    kitty.flush().await.unwrap();
    daemon
        .publish(
            "sx.confirmed.event.open.other.kind",
            "private inline payload".into(),
        )
        .await
        .unwrap();
    daemon.flush().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(300), raw_confirmed.next())
            .await
            .map_or(true, |message| message.is_none()),
        "producer cannot bypass its scoped consumer with a raw stream subscription"
    );
    // Nor can a producer read another producer's acknowledgments.
    assert!(kitty.subscribe("sx.ack.phone").await.is_ok());
    let mut probe = kitty.subscribe("sx.ack.phone").await.unwrap();
    daemon
        .publish("sx.ack.phone", "secret".into())
        .await
        .unwrap();
    daemon.flush().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(300), probe.next())
            .await
            .map_or(true, |m| m.is_none()),
        "subscription to another producer's acknowledgments delivers nothing"
    );
}

#[devkit::test]
async fn bytes_sent_in_chunks_register_a_material_and_failures_are_recorded(
    db: devkit::pg::TestDatabase,
) {
    let h = Harness::start(db).await;
    // A producer on another host: its bytes are not in this content store.
    let bytes: Vec<u8> = b": 1760788800:0;ls\n: 1760788801:0;pwd\n".repeat(50);
    let blob = format!("blake3:{}", blake3::hash(&bytes).to_hex());
    let total = bytes.len() as u64;
    let id = MaterialId::new();
    let mut frame = h.material_for("node", "m-up", b"unused").1;
    if let Ingress::Material { material, .. } = &mut frame {
        material.id = id;
        material.blob = blob.clone();
        material.length = total;
    }
    let (descriptor, encoded) = encoded_fixture(&bytes);
    let middle = encoded.len() / 2;
    let chunk = |attempt: &str, offset: usize, end: usize| Ingress::Chunk {
        descriptor: descriptor.encode(),
        for_frame: "m-up".into(),
        frame: format!("{blob}/{attempt}/{offset}"),
        blob: blob.clone(),
        offset: offset as u64,
        total: descriptor.stored_len,
        data: encoded[offset..end].to_vec(),
    };
    // Out of order is refused and recorded; in order is accepted.
    let ack = h.send("node", &chunk("a", middle, encoded.len())).await;
    assert!(ack.refusal().unwrap().1.contains("ordered prefix"));
    for (offset, end) in [(0, middle), (middle, encoded.len())] {
        let ack = h.send("node", &chunk("b", offset, end)).await;
        assert_eq!(ack.refusal(), None, "{ack:?}");
    }
    assert!(
        !h.blobs
            .contains(&mut h.reads.acquire().await.unwrap(), &blob)
            .await
            .unwrap(),
        "chunks wait in the spool until their material frame"
    );

    let ack = h.send("node", &frame).await;
    assert_eq!(ack.refusal(), None, "{ack:?}");
    assert!(
        h.blobs
            .contains(&mut h.reads.acquire().await.unwrap(), &blob)
            .await
            .unwrap()
    );
    assert!(
        !frame_bytes::directory(&h.store_dir, "node", "m-up").exists(),
        "a recorded frame's spool is removed"
    );

    let ack = h
        .send(
            "node",
            &Ingress::Events {
                source: Some(test_source("node")),
                frame: "e-up".into(),
                events: vec![imported(id, 0, "ls")],
                failures: vec![ProducerFailure {
                    location: RecordLocation {
                        material: id,
                        record_offset: 18,
                    },
                    reason: "unreadable".into(),
                }],
            },
        )
        .await;
    assert_eq!(ack.refusal(), None, "{ack:?}");
    assert_eq!(ack.admitted().len(), 1);
    assert_eq!(
        h.count("SELECT count(*) FROM raw.failures WHERE reason = 'unreadable'")
            .await,
        1
    );
}

#[devkit::test]
async fn oversized_frame_retries_must_match_the_declared_length(db: devkit::pg::TestDatabase) {
    use sinex_transport::producer::{SubmitError, submit_frame};

    let h = Harness::start(db).await;
    let (material, frame) = h.material_frame("m1", b"ls\n");
    let first = h.send("kitty", &frame).await;
    let inner = Ingress::Events {
        source: Some(test_source("kitty")),
        frame: "oversized".into(),
        events: vec![imported(material, 0, "ls")],
        failures: vec![],
    };
    let body = serde_json::to_vec(&inner).unwrap();
    let length = body.len() as u64;
    let blob = format!("blake3:{}", blake3::hash(&body).to_hex());
    let envelope = |length| Ingress::LargeFrame {
        frame: inner.frame().into(),
        blob: blob.clone(),
        length,
    };
    frame_bytes::write(
        &h.store_dir,
        "kitty",
        inner.frame(),
        &blob,
        length,
        body.as_slice(),
    )
    .unwrap();
    let mut acks = h.client.subscribe(h.subjects.ack("kitty")).await.unwrap();
    h.client.flush().await.unwrap();
    let submit = async |frame: &Ingress, acks: &mut async_nats::Subscriber| {
        submit_frame(
            &h.client,
            &h.subjects,
            "kitty",
            acks,
            frame,
            Duration::from_secs(20),
        )
        .await
    };
    let admitted = submit(&envelope(length), &mut acks).await.unwrap();
    assert_eq!(admitted.admitted().len(), 1);
    assert_eq!(admitted.body.hash.as_deref(), Some(blob.as_str()));
    assert_eq!(admitted.body.length, Some(length));
    assert!(!frame_bytes::directory(&h.store_dir, "kitty", inner.frame()).exists());
    for wrong in [length - 1, length + 1, 0, u64::MAX] {
        let result = submit(&envelope(wrong), &mut acks).await;
        assert!(
            matches!(&result, Err(SubmitError::AckConflict { ack, .. }) if **ack == admitted),
            "length {wrong} should conflict with the original receipt, got {result:?}",
        );
    }
    assert_eq!(
        submit(&envelope(length), &mut acks).await.unwrap(),
        admitted
    );
    assert_eq!(h.send("kitty", &inner).await, admitted);
    let (_, next) = h.material_frame("next", b"pwd\n");
    assert_eq!(admitted.number, first.number + 1);
    assert_eq!(h.send("kitty", &next).await.number, admitted.number + 1);
}

#[devkit::test]
async fn an_indirect_frame_is_handled_as_the_frame_it_names(db: devkit::pg::TestDatabase) {
    let h = Harness::start(db).await;
    let (material, frame) = h.material_frame("m1", b"ls\n");
    h.send("kitty", &frame).await;
    let inner = Ingress::Events {
        source: Some(test_source("kitty")),
        frame: "e-big".into(),
        events: vec![imported(material, 0, "ls")],
        failures: vec![],
    };
    let body = serde_json::to_vec(&inner).unwrap();
    let blob = h.fixture_blob(&body);
    let outer = Ingress::LargeFrame {
        frame: "e-big".into(),
        blob: blob.clone(),
        length: body.len() as u64,
    };
    let ack = h.send("kitty", &outer).await;
    assert_eq!(ack.refusal(), None, "{ack:?}");
    assert_eq!(ack.frame, "e-big");
    assert_eq!(ack.admitted().len(), 1);
    // A large frame cannot stand for another large frame.
    let nested_body = serde_json::to_vec(&outer).unwrap();
    let nested = h.fixture_blob(&nested_body);
    let ack = h
        .send(
            "kitty",
            &Ingress::LargeFrame {
                frame: "e-nested".into(),
                blob: nested,
                length: nested_body.len() as u64,
            },
        )
        .await;
    assert!(
        ack.refusal()
            .unwrap()
            .1
            .contains("material or events frame")
    );
}

impl Harness {
    async fn lifecycle(
        &self,
        producer: &str,
        request: &sinex_protocol::Lifecycle,
    ) -> command_surface::Answer<Value> {
        self.operation(producer, "lifecycle", request).await
    }

    /// Archive and then tombstone whole materials as the operator does.
    async fn tombstone_materials(&self, materials: &[MaterialId]) {
        use sinex_model::lifecycle::{Act, Scope};
        let mut conn = PgConnection::connect(&self.url).await.unwrap();
        for act in [Act::Archive, Act::Tombstone] {
            let scope = Scope::Materials {
                materials: materials.to_vec(),
            };
            let answer =
                crate::lifecycle::run(&mut conn, &self.writer, act, "operator", scope, false)
                    .await
                    .unwrap();
            assert!(
                matches!(answer, crate::lifecycle::Answer::Done(_)),
                "{answer:?}"
            );
        }
    }

    async fn stored(&self, material: MaterialId) -> Vec<u8> {
        let mut conn = PgConnection::connect(&self.url).await.unwrap();
        let blob: String = sqlx::query_scalar("SELECT blob FROM raw.materials WHERE id = $1")
            .bind(material.0)
            .fetch_one(&mut conn)
            .await
            .unwrap();
        self.blobs
            .read(&self.blobs.locate(&mut conn, &blob).await.unwrap())
            .unwrap()
    }
}

/// A producer takes its material out of the live set with a lifecycle
/// request, as a CLI caller would: archiving the material archives the
/// readings read from it, records the producer as actor and keeps the
/// bytes; another producer's material is untouched. Tombstoning is
/// reserved to the operator, so a producer may only compare it.
#[devkit::test]
async fn a_producer_archives_through_a_lifecycle_request(db: devkit::pg::TestDatabase) {
    use sinex_model::lifecycle::{Act, Scope};
    use sinex_protocol::Lifecycle;
    let h = Harness::start_with_material_reader(db).await;
    let (mine, mine_frame) = h.material_frame("m1", b": 1760788800:0;ls\n");
    assert_eq!(h.send("kitty", &mine_frame).await.refusal(), None);
    let (other, frame) = h.material_for("phone", "m2", b": 1760788801:0;pwd\n");
    assert_eq!(h.send("phone", &frame).await.refusal(), None);
    for (producer, material) in [("kitty", mine), ("phone", other)] {
        let events = Ingress::Events {
            source: Some(test_source(producer)),
            frame: format!("e-{producer}"),
            events: vec![imported(material, 0, "ls")],
            failures: vec![],
        };
        assert_eq!(h.send(producer, &events).await.refusal(), None);
    }
    let live = |source: &str| {
        format!(
            "SELECT count(*) FROM core.events e WHERE source = '{source}' \
             AND NOT EXISTS (SELECT 1 FROM audit.archived a WHERE a.event_id = e.id)"
        )
    };
    let materials = Scope::Materials {
        materials: vec![mine],
    };

    let operations = "SELECT count(*) FROM core.operations";
    let before = h.count(operations).await;
    for compare in [false, true] {
        let refused = h
            .lifecycle(
                "replica",
                &Lifecycle {
                    act: Act::Archive,
                    scope: materials.clone(),
                    compare,
                },
            )
            .await;
        assert!(
            refused
                .failure()
                .is_some_and(|failure| failure.kind == command_surface::FailureKind::Refused),
            "{refused:?}"
        );
    }
    assert_eq!(h.count(operations).await, before);
    assert_eq!(h.count(&live("kitty")).await, 1);

    let tombstone = h
        .lifecycle(
            "kitty",
            &Lifecycle {
                act: Act::Tombstone,
                scope: materials.clone(),
                compare: false,
            },
        )
        .await;
    assert!(
        tombstone.failure().is_some_and(|failure| failure.kind
            == command_surface::FailureKind::Refused
            && failure.message.contains("reserved to the operator")),
        "{tombstone:?}"
    );

    // A producer moves only what it produced, compared or not.
    for compare in [true, false] {
        let foreign = h
            .lifecycle(
                "kitty",
                &Lifecycle {
                    act: Act::Archive,
                    scope: Scope::Materials {
                        materials: vec![other],
                    },
                    compare,
                },
            )
            .await;
        assert!(
            foreign.failure().is_some_and(|failure| failure.kind
                == command_surface::FailureKind::Refused
                && failure.message.contains("produced")),
            "{foreign:?}"
        );
    }
    assert_eq!(h.count(&live("phone")).await, 1);

    // Nor a reading outside the classes its credential grants.
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    // Event rows are immutable; a fixture reclassifies one past that guard.
    sqlx::query("SET session_replication_role = replica")
        .execute(&mut conn)
        .await
        .unwrap();
    let reading: uuid::Uuid =
        sqlx::query_scalar("SELECT id FROM core.events WHERE source = 'kitty'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    sqlx::query("UPDATE core.events SET class = 'sealed' WHERE id = $1")
        .bind(reading)
        .execute(&mut conn)
        .await
        .unwrap();
    let sealed = h
        .lifecycle(
            "kitty",
            &Lifecycle {
                act: Act::Archive,
                scope: Scope::Events {
                    events: vec![sinex_model::EventId(reading)],
                    query: None,
                },
                compare: false,
            },
        )
        .await;
    assert!(
        sealed.failure().is_some_and(|failure| failure.kind
            == command_surface::FailureKind::Refused
            && failure.message.contains("grants")),
        "{sealed:?}"
    );
    assert_eq!(h.count(&live("kitty")).await, 1);
    sqlx::query("UPDATE core.events SET class = 'open' WHERE id = $1")
        .bind(reading)
        .execute(&mut conn)
        .await
        .unwrap();

    assert_eq!(h.count(operations).await, before);
    let archive = Lifecycle {
        act: Act::Archive,
        scope: materials,
        compare: false,
    };
    let request = request("lifecycle", &archive);
    let send = async || {
        sinex_transport::replies::request_json::<command_surface::Answer<Value>>(
            &h.client,
            h.subjects.request("kitty"),
            "kitty",
            &request,
            Duration::from_secs(20),
        )
        .await
        .unwrap()
    };
    let first = send().await;
    let result = first.value().unwrap_or_else(|| panic!("{first:?}"));
    let after_first = h.count(operations).await;
    let retry = send().await;
    assert_eq!(retry.value(), Some(result));
    assert_eq!(h.count(operations).await, after_first);
    let other_archive = Lifecycle {
        scope: Scope::Materials {
            materials: vec![other],
        },
        ..archive
    };
    let public = h
        .socket::<Value>("agent", "/v1/lifecycle", "lifecycle", &other_archive)
        .await;
    let public_result = public.value().unwrap_or_else(|| panic!("{public:?}"));
    assert_eq!(public_result["actor"], "agent");
    assert_eq!(public_result["cascade"], result["cascade"]);
    let restore = Lifecycle {
        act: Act::Restore,
        ..other_archive
    };
    let restored = h
        .socket::<Value>("agent", "/v1/lifecycle", "lifecycle", restore)
        .await;
    assert!(restored.value().is_some(), "{restored:?}");
    assert_eq!(result["actor"], "producer:kitty", "{result}");
    assert_eq!(result["cascade"]["materials"], 1, "{result}");
    assert_eq!(h.count(&live("kitty")).await, 0);
    assert_eq!(
        h.count("SELECT count(*) FROM core.events WHERE source = 'kitty'")
            .await,
        1,
        "the archived reading is kept"
    );
    assert_eq!(
        h.count(&format!(
            "SELECT count(*) FROM raw.material_state WHERE id = '{}' AND status = 'archived'",
            mine.0
        ))
        .await,
        1
    );
    assert_eq!(h.stored(mine).await, b": 1760788800:0;ls\n");
    assert_eq!(
        h.stored(other).await,
        b": 1760788801:0;pwd\n",
        "another producer's material is untouched"
    );
    assert_eq!(h.count(&live("phone")).await, 1);
}

/// A slow producer request (here one waiting for a database connection)
/// leaves the frame consumer reading: frames are acknowledged meanwhile, and
/// the request is answered once it can run.
#[devkit::test]
async fn frames_flow_while_a_request_waits(db: devkit::pg::TestDatabase) {
    let h = Harness::start(db).await;
    let read_permit = h.reads.acquire().await.unwrap();
    let client = h.client.clone();
    let subject = h.subjects.recorded("kitty");
    let request = tokio::spawn(async move {
        let body = serde_json::to_vec(&RecordedQuery {
            frames: vec!["m1".into()],
            ..Default::default()
        })
        .unwrap();
        rpc(&client, subject, body).await.unwrap()
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !request.is_finished(),
        "the request waits for its connection"
    );

    let (_, frame) = h.material_frame("m1", b"ls\n");
    let mut hints = h.client.subscribe(h.subjects.ack("kitty")).await.unwrap();
    h.client.flush().await.unwrap();
    let sending = h.send("kitty", &frame);
    tokio::pin!(sending);
    let hint = tokio::select! {
        hint = tokio::time::timeout(Duration::from_secs(10), hints.next()) => hint.unwrap().unwrap(),
        ack = &mut sending => panic!("full ack resolved while its read connection was held: {ack:?}"),
    };
    let hint: sinex_protocol::AckHint = serde_json::from_slice(&hint.payload).unwrap();
    assert_eq!(hint.frame_hash, blake3::hash(b"m1").to_hex().to_string());
    assert!(!request.is_finished());

    drop(read_permit);
    assert_eq!(sending.await.refusal(), None);
    let reply = tokio::time::timeout(Duration::from_secs(10), request)
        .await
        .unwrap()
        .unwrap();
    let page: sinex_protocol::RecordedPage = serde_json::from_slice(&reply.payload).unwrap();
    let acks = page.acknowledgments;
    assert_eq!(acks.len(), 1);
    assert_eq!(acks[0].frame, "m1");
}

mod broken_link;
mod nothing_lost;

mod kinds;

#[devkit::test]
async fn storage_faults_stay_unavailable_and_invalid_bytes_are_refused(
    db: devkit::pg::TestDatabase,
) {
    let root = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(root.path()).unwrap();
    let (writer, _queues) = writer::channels();
    let write = test_write("node", vec![imported_kind()]);
    let mut catalog = PgConnection::connect(&db.url(None)).await.unwrap();
    sinex_store::source_declarations::register(&mut catalog, &write.source_declarations)
        .await
        .unwrap();
    let mut ingest = Ingest::new(
        Subjects::sinex(),
        writer,
        PgConnection::connect(&db.url(None)).await.unwrap(),
        blobs,
        "synthetic".into(),
        Arc::new(std::collections::BTreeMap::from([(
            "node".into(),
            fetch::Grants {
                write: Some(write),
                ..Default::default()
            },
        )])),
    )
    .unwrap();
    let bytes = b"synthetic";
    let blob = format!("blake3:{}", blake3::hash(bytes).to_hex());
    let material = MaterialFrame {
        source: test_source("node"),
        id: MaterialId::new(),
        input: InputRef {
            kind: "file".into(),
            locator: "synthetic".into(),
            host: "synthetic".into(),
        },
        blob: blob.clone(),
        length: bytes.len() as u64,
        chunks: Vec::new(),
        parser: "synthetic".into(),
        parser_version: 1,
        part_index: 0,
        previous_part: None,
        manifest: Default::default(),
    };
    assert!(matches!(
        ingest.store_material("node", "missing", &material).await,
        Err(Check::Unavailable(_))
    ));
    let large = Ingress::LargeFrame {
        frame: "missing".into(),
        blob: blob.clone(),
        length: bytes.len() as u64,
    };
    assert!(matches!(
        ingest.unwrap_large_frame("node", large).await,
        Err(Check::Unavailable(_))
    ));
    frame_bytes::write(
        root.path(),
        "node",
        "wrong-hash",
        &blob,
        bytes.len() as u64,
        bytes.as_slice(),
    )
    .unwrap();
    let path = frame_bytes::directory(root.path(), "node", "wrong-hash").join(&blob[7..]);
    std::fs::write(path, b"different").unwrap();
    assert!(matches!(
        ingest.store_material("node", "wrong-hash", &material).await,
        Err(Check::Bytes(_))
    ));
    // A content store fault must not be recorded as a permanent refusal.
    std::fs::remove_dir_all(root.path().join("incoming")).unwrap();
    std::fs::write(root.path().join("incoming"), b"blocked directory").unwrap();
    let (descriptor, encoded) = encoded_fixture(bytes);
    let mut chunk = Ingress::Chunk {
        descriptor: descriptor.encode(),
        frame: "chunk".into(),
        for_frame: "material".into(),
        blob,
        offset: 0,
        total: descriptor.stored_len,
        data: encoded,
    };
    assert!(matches!(
        ingest.receive_chunk("node", &chunk).await,
        Err(Check::Unavailable(_))
    ));
    if let Ingress::Chunk { data, .. } = &mut chunk {
        data.clear();
    }
    assert!(matches!(
        ingest.receive_chunk("node", &chunk).await,
        Err(Check::Bytes(_))
    ));
}

#[devkit::test]
async fn a_recorded_refusal_keeps_the_frame_bytes_on_redelivery(db: devkit::pg::TestDatabase) {
    let h = Harness::start(db).await;
    let bytes = b"not JSON";
    let blob = format!("blake3:{}", blake3::hash(bytes).to_hex());
    frame_bytes::write(
        &h.store_dir,
        "node",
        "invalid",
        &blob,
        bytes.len() as u64,
        bytes.as_slice(),
    )
    .unwrap();
    let frame = Ingress::LargeFrame {
        frame: "invalid".into(),
        blob: blob.clone(),
        length: bytes.len() as u64,
    };
    for _ in 0..2 {
        let ack = h
            .send_raw("node", serde_json::to_vec(&frame).unwrap())
            .await;
        assert!(ack.refusal().is_some());
        assert!(
            frame_bytes::reader(&h.store_dir, "node", "invalid", &blob, bytes.len() as u64).is_ok()
        );
    }
    assert_eq!(h.recorded("node", &["invalid"]).await.len(), 1);
}

#[devkit::test]
async fn a_refused_event_between_good_frames_is_queryable_and_requires_producer_replay(
    db: devkit::pg::TestDatabase,
) {
    let h = Harness::start(db).await;
    let lines = [
        ": 1760788800:0;first\n",
        ": 1760788801:0;second\n",
        ": 1760788802:0;third\n",
    ];
    let bytes = lines.concat();
    let (material, frame) = h.material_for("session", "material", bytes.as_bytes());
    assert!(h.send("session", &frame).await.refusal().is_none());
    let mut offset = 0;
    for (index, command) in ["first", "second", "third"].iter().enumerate() {
        let mut event = imported(material, offset, command);
        if index == 1 {
            event.kind.name = "not.declared".into();
        }
        let frame = Ingress::Events {
            source: Some(test_source("session")),
            frame: format!("events-{index}"),
            events: vec![event],
            failures: vec![],
        };
        let ack = h.send("session", &frame).await;
        if index == 1 {
            assert_eq!(
                ack.refusal().map(|(kind, _)| kind),
                Some(FrameRefusal::Content)
            );
            assert_eq!(h.recorded_failures(&ack.frame).await, 1);
            assert_eq!(h.send("session", &frame).await, ack);
        } else {
            assert_eq!(ack.admitted().len(), 1);
        }
        offset += lines[index].len() as u64;
    }
    assert_eq!(h.count("SELECT count(*) FROM raw.failures").await, 1);
    assert_eq!(
        sinex_store::diagnostics::positions(&mut PgConnection::connect(&h.url).await.unwrap())
            .await
            .unwrap()
            .failures_24h,
        1
    );
    assert_eq!(h.stored(material).await, bytes.as_bytes());
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    let context = sinex_query::Context::new(
        jiff::Timestamp::now(),
        jiff::tz::TimeZone::get("UTC").unwrap(),
        jiff::civil::Time::constant(4, 0, 0, 0),
    );
    sinex_store::query::set_grants(&mut conn, "guarded")
        .await
        .unwrap();
    let answer = sinex_store::query::run(
        &mut conn,
        "failures",
        None,
        &context,
        &sinex_store::query::Page {
            total: false,
            size: None,
            cursor: None,
        },
    )
    .await
    .unwrap();
    let rows = serde_json::to_value(answer).unwrap()["rows"].clone();
    assert_eq!(rows.as_array().unwrap().len(), 1);
    assert!(rows.to_string().contains("not.declared"));
    // The failure belongs to the source its material's frame named.
    assert_eq!(rows[0]["source"], "session");
    let counted = sinex_store::query::run(
        &mut conn,
        "sources where source = session | fields record_failures,failed_24h",
        None,
        &context,
        &sinex_store::query::Page {
            total: false,
            size: None,
            cursor: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::to_value(counted).unwrap()["rows"],
        json!([{"record_failures": 1, "failed_24h": 1}])
    );
    let before: Vec<Value> =
        sqlx::query_scalar("SELECT to_jsonb(e) FROM core.events e ORDER BY id")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    // A material sent as a source the daemon does not declare needs its
    // producer to replay it, even when a built-in parser has the same name.
    let report = crate::replay::run(
        &mut conn,
        &h.blobs,
        &h.writer,
        crate::replay::Options {
            scope: crate::replay::Scope {
                materials: vec![material.0],
                ..Default::default()
            },
            compare: false,
            resume: None,
            actor: "synthetic".into(),
            unlock: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(report.admitted, 0, "{report:?}");
    assert_eq!(report.archived, 0);
    assert_eq!(report.events_read, 0);
    assert_eq!(report.failures, 0);
    assert_eq!(
        report.refused,
        [
            json!({"material": material.0, "parser": sinex_sources::sources::zsh::SPEC.parser, "parser_version": sinex_sources::sources::zsh::SPEC.parser_version, "reason": "producer_required", "detail": "producer_required"})
        ]
    );
    let persisted: Vec<Value> = sqlx::query_scalar(
        "SELECT refusal FROM core.replay_refusals WHERE operation_id=$1 ORDER BY material_id",
    )
    .bind(report.operation.0)
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(persisted, report.refused);
    let after: Vec<Value> = sqlx::query_scalar("SELECT to_jsonb(e) FROM core.events e ORDER BY id")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(after, before);
    assert_eq!(h.count("SELECT count(*) FROM raw.failures").await, 1);
    assert_eq!(h.stored(material).await, bytes.as_bytes());
}

#[devkit::test]
async fn content_failures_use_the_offered_material_and_missing_locations_are_malformed(
    db: devkit::pg::TestDatabase,
) {
    let h = Harness::start(db).await;
    let (first, frame) = h.material_for("session", "a/material/first", b": 1760788800:0;first\n");
    assert!(h.send("session", &frame).await.refusal().is_none());
    let (second, frame) =
        h.material_for("session", "b/material/second", b": 1760788801:0;second\n");
    assert!(h.send("session", &frame).await.refusal().is_none());
    let mut nul_type = imported(first, 0, "synthetic");
    nul_type.kind.name = "not.\0declared".into();
    let mut no_location = imported(first, 0, "synthetic");
    no_location.location = None;
    let mut wrong_location = imported(second, 0, "synthetic");
    wrong_location.kind.name = "not.declared".into();
    for (name, event, expected) in [
        ("nul", imported(first, 0, "a\0b"), FrameRefusal::Content),
        ("nul-type", nul_type, FrameRefusal::Content),
        (
            "unknown-material",
            imported(MaterialId::new(), 0, "synthetic"),
            FrameRefusal::Malformed,
        ),
        ("wrong-material", wrong_location, FrameRefusal::Content),
        ("no-location", no_location, FrameRefusal::Malformed),
    ] {
        let ack = h
            .send(
                "session",
                &Ingress::Events {
                    source: Some(test_source("session")),
                    frame: format!("a/events/{first}/{name}"),
                    events: vec![event],
                    failures: vec![],
                },
            )
            .await;
        assert_eq!(
            ack.refusal().map(|(kind, _)| kind),
            Some(expected),
            "{ack:?}"
        );
        if name == "nul-type" {
            assert_eq!(
                h.count(&format!(
                    r#"SELECT count(*) FROM core.ingress_frames WHERE frame = '{}' AND outcome->'event_types' = '["not.\\0declared"]'::jsonb"#,
                    ack.frame
                ))
                .await,
                1
            );
            let mut repeated = imported(first, 0, "synthetic");
            repeated.kind.name = "not.\0declared".into();
            let retry = Ingress::Events {
                source: Some(test_source("session")),
                frame: format!("a/events/{first}/{name}"),
                events: vec![repeated],
                failures: vec![],
            };
            assert_eq!(
                h.send("session", &retry).await,
                ack,
                "a malformed-content retry gets the recorded ack"
            );
        }
        assert_eq!(
            h.recorded_failures(&ack.frame).await,
            if expected == FrameRefusal::Content {
                1
            } else {
                0
            },
            "{ack:?}"
        );
    }
    assert_eq!(h.count("SELECT count(*) FROM raw.failures").await, 3);
    assert_eq!(
        h.count(&format!(
            "SELECT count(*) FROM raw.failures WHERE material_id = '{first}'"
        ))
        .await,
        2
    );
    assert_eq!(
        h.count(&format!(
            "SELECT count(*) FROM raw.failures WHERE material_id = '{second}'"
        ))
        .await,
        1
    );
    assert_eq!(h.count("SELECT count(*) FROM core.events").await, 0);
    let accepted = h
        .send(
            "session",
            &Ingress::Events {
                source: Some(test_source("session")),
                frame: "valid-after-malformed-content".into(),
                events: vec![imported(second, 0, "valid registered content")],
                failures: vec![],
            },
        )
        .await;
    assert_eq!(accepted.refusal(), None, "{accepted:?}");
    assert_eq!(accepted.admitted().len(), 1);
    assert_eq!(h.count("SELECT count(*) FROM raw.failures").await, 3);
}

#[devkit::test]
async fn privacy_changes_refuse_the_next_frame_before_its_bytes_are_stored(
    db: devkit::pg::TestDatabase,
) {
    let h = Harness::start(db).await;
    let hello = ProducerHello::default();
    let connected = sinex_source_core::drivers::producer::Producer::connect(
        h.nats.url(),
        None,
        h.subjects.clone(),
        "session",
        &hello,
    )
    .await
    .unwrap();
    let (_, frame) = h.material_for("session", "first", b"first\n");
    assert!(h.send("session", &frame).await.refusal().is_none());
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    sinex_store::privacy::set_source_class(
        &mut conn,
        "session",
        sinex_model::Class::Guarded,
        "test",
    )
    .await
    .unwrap();
    let (_, frame) = h.material_for("session", "changed", b"changed\n");
    let ack = h.send("session", &frame).await;
    assert_eq!(
        ack.refusal().map(|(kind, _)| kind),
        Some(FrameRefusal::Configuration)
    );
    let Ingress::Material { material, .. } = &frame else {
        panic!("material")
    };
    assert!(
        !h.blobs
            .contains(&mut h.reads.acquire().await.unwrap(), &material.blob)
            .await
            .unwrap()
    );
    drop(connected);
    let connected = sinex_source_core::drivers::producer::Producer::connect(
        h.nats.url(),
        None,
        h.subjects.clone(),
        "session",
        &hello,
    )
    .await
    .unwrap();
    let (_, frame) = h.material_for("session", "checked", b"checked\n");
    assert!(h.send("session", &frame).await.refusal().is_none());
    sinex_store::privacy::set_source_class(
        &mut conn,
        "session",
        sinex_model::Class::Sealed,
        "test",
    )
    .await
    .unwrap();
    let (_, frame) = h.material_for("session", "sealed", b"sealed\n");
    let ack = h.send("session", &frame).await;
    assert_eq!(
        ack.refusal().map(|(kind, _)| kind),
        Some(FrameRefusal::Configuration)
    );
    let Ingress::Material { material, .. } = &frame else {
        panic!("material")
    };
    assert!(
        !h.blobs
            .contains(&mut h.reads.acquire().await.unwrap(), &material.blob)
            .await
            .unwrap()
    );
    assert_eq!(h.count("SELECT count(*) FROM raw.materials").await, 2);
    drop(connected);
    assert!(matches!(
        sinex_source_core::drivers::producer::Producer::connect(
            h.nats.url(),
            None,
            h.subjects.clone(),
            "session",
            &hello
        )
        .await,
        Err(sinex_source_core::drivers::producer::Error::Configuration(
            _
        ))
    ));
}

#[devkit::test]
async fn producer_configuration_is_refused_at_connect_before_any_frame(
    db: devkit::pg::TestDatabase,
) {
    let h = Harness::start(db).await;
    let mut hello = ProducerHello::default();
    hello.version -= 1;
    let previous_version = hello.clone();
    hello.version += 2;
    let unknown_version = hello.clone();
    hello = ProducerHello::default();
    hello.class = sinex_model::Class::Sealed;
    let sealed = hello.clone();
    hello = ProducerHello::default();
    hello.event_types = vec![sinex_protocol::HelloKind {
        kind: sinex_model::KindRef {
            name: "not.declared".into(),
            version: 1,
        },
        recall_class: sinex_model::event_types::RecallClass::Act,
    }];
    for declaration in [previous_version, unknown_version, sealed, hello] {
        let connected = sinex_source_core::drivers::producer::Producer::connect(
            h.nats.url(),
            None,
            h.subjects.clone(),
            "session",
            &declaration,
        )
        .await;
        assert!(matches!(
            connected,
            Err(sinex_source_core::drivers::producer::Error::Configuration(
                _
            ))
        ));
    }
    assert_eq!(h.count("SELECT count(*) FROM core.ingress_frames").await, 0);
    assert_eq!(h.count("SELECT count(*) FROM raw.materials").await, 0);
}

#[devkit::test]
async fn a_headerless_upload_cannot_acknowledge_the_named_chunk(db: devkit::pg::TestDatabase) {
    let h = Harness::start(db).await;
    // A message may already have been in the stream when the server upgraded.
    let old = br#"{"kind":"chunk","descriptor":[1,0,3],"frame":"part","for_frame":"example","blob":"digest","offset":0,"total":3,"data":"YWJj"}"#;
    let ack = h.send_raw("session", old.to_vec()).await;
    assert_eq!(
        ack.refusal().map(|(kind, _)| kind),
        Some(FrameRefusal::Malformed)
    );
    assert_eq!(
        ack.frame,
        format!("malformed/{}", blake3::hash(old).to_hex())
    );
    assert!(h.recorded("session", &["part", "example"]).await.is_empty());
    assert_eq!(h.count("SELECT count(*) FROM raw.materials").await, 0);
}

#[devkit::test]
async fn malformed_frames_with_invalid_names_are_recorded_once(db: devkit::pg::TestDatabase) {
    let h = Harness::start(db).await;
    for bytes in [
        b"{not json".as_slice(),
        br#"{"kind":"events","frame":"","events":[]}"#.as_slice(),
        br#"{"kind":"events","frame":"nul\u0000name","events":[]}"#.as_slice(),
    ] {
        let ack = h.send_raw("session", bytes.to_vec()).await;
        assert_eq!(
            ack.refusal().map(|(kind, _)| kind),
            Some(FrameRefusal::Malformed)
        );
        assert_eq!(h.send_raw("session", bytes.to_vec()).await, ack);
        assert_eq!(h.recorded("session", &[&ack.frame]).await, vec![ack]);
    }
    assert_eq!(h.count("SELECT count(*) FROM core.ingress_frames").await, 3);
}

#[devkit::test]
async fn malformed_large_frames_are_errors_and_byte_refusals_remove_transfer_bytes(
    db: devkit::pg::TestDatabase,
) {
    let h = Harness::start(db).await;
    for (name, inner) in [
        (
            "no-inner-name",
            json!({"kind":"events","frame":"","events":[]}),
        ),
        (
            "nul-inner-name",
            json!({"kind":"events","frame":"nul\0name","events":[]}),
        ),
        (
            "wrong-inner-kind",
            json!({"kind":"chunk","frame":"chunk","for_frame":"m","blob":"invalid","offset":0,"total":0,"data":""}),
        ),
    ] {
        let bytes = serde_json::to_vec(&inner).unwrap();
        let blob = h.fixture_blob(&bytes);
        let ack = h
            .send(
                "session",
                &Ingress::LargeFrame {
                    frame: name.into(),
                    blob,
                    length: bytes.len() as u64,
                },
            )
            .await;
        assert_eq!(
            ack.refusal().map(|(kind, _)| kind),
            Some(FrameRefusal::Malformed)
        );
    }
    let (_, material) = h.material_for("session", "damaged", b"synthetic");
    let Ingress::Material { material: m, .. } = &material else {
        unreachable!()
    };
    frame_bytes::write(
        &h.store_dir,
        "session",
        "damaged",
        &m.blob,
        m.length,
        b"synthetic".as_slice(),
    )
    .unwrap();
    let dir = frame_bytes::directory(&h.store_dir, "session", "damaged");
    std::fs::write(dir.join(&m.blob[7..]), b"different").unwrap();
    let ack = h
        .send_raw("session", serde_json::to_vec(&material).unwrap())
        .await;
    assert_eq!(
        ack.refusal().map(|(kind, _)| kind),
        Some(FrameRefusal::Bytes)
    );
    assert!(!dir.exists());
    assert_eq!(h.recorded("session", &["damaged"]).await, vec![ack]);
}

#[devkit::test]
async fn daemon_status_counts_refusals_by_producer_source_and_event_type(
    db: devkit::pg::TestDatabase,
) {
    let h = Harness::start(db).await;
    let (material, frame) = h.material_for(
        "node",
        "a:/spool/capture@host/material/first",
        b": 1760788800:0;synthetic\n",
    );
    h.send("node", &frame).await;
    let mut event = imported(material, 0, "synthetic");
    event.kind.name = "not.declared".into();
    let content = Ingress::Events {
        source: Some(test_source("node")),
        frame: format!("a:/spool/capture@host/events/{material}/content"),
        events: vec![event.clone(), event],
        failures: vec![],
    };
    for _ in 0..2 {
        assert_eq!(
            h.send("node", &content)
                .await
                .refusal()
                .map(|(kind, _)| kind),
            Some(FrameRefusal::Content)
        );
    }
    let bad_bytes = Ingress::Chunk {
        descriptor: vec![],
        frame: "bad-bytes".into(),
        for_frame: "b/material/bytes".into(),
        blob: "not-a-blob".into(),
        offset: 0,
        total: 1,
        data: vec![0xff],
    };
    assert_eq!(
        h.send("node", &bad_bytes)
            .await
            .refusal()
            .map(|(kind, _)| kind),
        Some(FrameRefusal::Bytes)
    );
    let malformed = Ingress::Events {
        source: Some(test_source("other-node")),
        frame: "c/events/invalid".into(),
        events: vec![ProducerEvent {
            location: None,
            ..imported(material, 0, "synthetic")
        }],
        failures: vec![],
    };
    let acknowledgement = h.send("other-node", &malformed).await;
    let (kind, reason) = acknowledgement.refusal().unwrap();
    assert_eq!(kind, FrameRefusal::Malformed);
    assert!(reason.contains("needs a record location"));
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    sinex_store::privacy::set_source_class(&mut conn, "node", sinex_model::Class::Sealed, "test")
        .await
        .unwrap();
    let (_, frame) = h.material_for("node", "d/material/sealed", b"unregistered\n");
    assert_eq!(
        h.send("node", &frame).await.refusal().map(|(kind, _)| kind),
        Some(FrameRefusal::Configuration)
    );
    assert_eq!(
        h.send_raw("unknown-node", b"not a frame".to_vec())
            .await
            .refusal()
            .map(|(kind, _)| kind),
        Some(FrameRefusal::Malformed)
    );
    let api = &h.api;
    let status = || async {
        let caller = command_surface::Caller::authenticated(
            "reader",
            api.caller(sinex_protocol::Access::Read).await,
        )
        .with_access(command_surface::Access::Read);
        let request = request("status", json!({}));
        let answer = h
            .requests
            .operations
            .call_as(
                request,
                command_surface::Via::Cli,
                caller,
                command_surface::CancellationToken::new(),
            )
            .await;
        let Some(status) = answer.value() else {
            panic!("status refused: {answer:?}")
        };
        status.clone()
    };
    let result = status().await;
    assert_eq!(
        result["ingress_refusals_24h"],
        json!([
            {"producer":"node","source":"node","event_type":"not.declared","refusal_kind":"content","frames":1},
            {"producer":"node","source":"node","event_type":null,"refusal_kind":"configuration","frames":1},
            {"producer":"node","source":null,"event_type":null,"refusal_kind":"bytes","frames":1},
            {"producer":"other-node","source":"other-node","event_type":"command.imported","refusal_kind":"malformed","frames":1},
            {"producer":"unknown-node","source":null,"event_type":null,"refusal_kind":"malformed","frames":1},
        ])
    );
    assert_eq!(result["producer_errors"][0]["producer"], "other-node");
    let number: i64 = sqlx::query_scalar(
        "SELECT number FROM core.ingress_frames WHERE producer='other-node' AND frame='c/events/invalid'"
    ).fetch_one(&mut conn).await.unwrap();
    assert_eq!(result["producer_errors"][0]["number"], number);
    // Neither the producer-supplied frame name nor a parser error quoting
    // input belongs in the status answer or its summary.
    let public = result.to_string();
    assert!(!public.contains("c/events/invalid") && !public.contains("needs a record location"));
    assert_eq!(result["producer_errors"].as_array().unwrap().len(), 2);
    sqlx::query("UPDATE core.ingress_frames SET received_at = now() - interval '48 hours' WHERE producer = 'unknown-node'").execute(&mut conn).await.unwrap();
    let result = status().await;
    assert_eq!(result["ingress_refusals_24h"].as_array().unwrap().len(), 4);
    assert_eq!(result["producer_errors"].as_array().unwrap().len(), 2);
}

#[devkit::test]
async fn a_configuration_refusal_removes_the_partial_chunk_transfer(db: devkit::pg::TestDatabase) {
    let h = Harness::start(db).await;
    let bytes = b"synthetic bytes";
    let blob = format!("blake3:{}", blake3::hash(bytes).to_hex());
    let (descriptor, encoded) = encoded_fixture(bytes);
    let chunk = |name: &str, offset, data: &[u8]| Ingress::Chunk {
        descriptor: descriptor.encode(),
        frame: name.into(),
        for_frame: "pending-material".into(),
        blob: blob.clone(),
        offset,
        total: descriptor.stored_len,
        data: data.to_vec(),
    };
    assert!(
        h.send("node", &chunk("prefix", 0, &encoded[..3]))
            .await
            .refusal()
            .is_none()
    );
    let directory = frame_bytes::directory(&h.store_dir, "node", "pending-material");
    assert!(directory.exists());
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    sinex_store::privacy::set_source_class(&mut conn, "node", sinex_model::Class::Sealed, "test")
        .await
        .unwrap();
    let ack = h.send("node", &chunk("remaining", 3, &encoded[3..])).await;
    assert_eq!(
        ack.refusal().map(|(kind, _)| kind),
        Some(FrameRefusal::Configuration)
    );
    assert!(!directory.exists());
    assert_eq!(h.count("SELECT count(*) FROM raw.materials").await, 0);
}

mod fetch_reads;
mod public_context;

mod consumer_reads;

mod families;

mod replies;

mod snapshot;

mod recorded_continuations;

mod acl_diagnostics;
mod owner_sync;

/// A file rewritten whole and captured again after a change in one place:
/// the producer offers its bytes as content-defined chunks, sending only the
/// chunks Sinex does not hold. Sinex stores just those and serves the
/// complete logical bytes through the ordinary material read.
#[devkit::test]
async fn a_rewrite_sent_as_chunks_stores_only_the_changed_chunks(db: devkit::pg::TestDatabase) {
    let h = Harness::start_with_material_reader(db).await;
    let mut x = 5u64;
    let first: Vec<u8> = (0..(1 << 20))
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            b'a' + (x % 26) as u8
        })
        .collect();
    let mut second = first.clone();
    second[700 << 10] = b'!';
    let chunker = hashed_blobs::Chunker::plain(hashed_blobs::ChunkSizes::default());
    let chunks_of =
        |bytes: &[u8]| -> Vec<Vec<u8>> { chunker.chunks(bytes).map(Result::unwrap).collect() };
    let mut sent = std::collections::BTreeSet::new();
    let mut frame_for = |frame: &str, bytes: &[u8]| {
        let chunks = chunks_of(bytes);
        let (_, mut material) = h.material_frame(frame, b"");
        let Ingress::Material {
            material: inner, ..
        } = &mut material
        else {
            unreachable!()
        };
        inner.blob = format!("blake3:{}", blake3::hash(bytes).to_hex());
        inner.length = bytes.len() as u64;
        inner.chunks = chunks
            .iter()
            .map(|chunk| sinex_protocol::MaterialChunk {
                blob: format!("blake3:{}", blake3::hash(chunk).to_hex()),
                length: chunk.len() as u64,
            })
            .collect();
        // Only chunks not sent before are placed in the frame directory.
        let mut new = 0;
        for chunk in &chunks {
            if sent.insert(chunk.clone()) {
                h.fixture_blob(chunk);
                new += 1;
            } else {
                h.remove_fixture(&format!("blake3:{}", blake3::hash(chunk).to_hex()));
            }
        }
        h.remove_fixture(&inner.blob);
        (material, chunks.len(), new)
    };
    let (frame, total, new) = frame_for("rewrite-1", &first);
    assert_eq!(total, new);
    let ack = h.send("kitty", &frame).await;
    assert_eq!(ack.refusal(), None, "{ack:?}");
    let stored = h.count("SELECT count(*) FROM core.blob_extents").await;

    let (frame, _, new) = frame_for("rewrite-2", &second);
    assert!(matches!(new, 1 | 2), "{new} of {total} chunks changed");
    let ack = h.send("kitty", &frame).await;
    assert_eq!(ack.refusal(), None, "{ack:?}");
    assert_eq!(
        h.count("SELECT count(*) FROM core.blob_extents").await,
        stored + new as i64
    );
    let id = material(&ack).unwrap();
    let reading = h
        .send(
            "kitty",
            &Ingress::Events {
                source: Some(test_source("kitty")),
                frame: "chunked-reading".into(),
                events: vec![imported(id, 0, "classified chunked material")],
                failures: vec![],
            },
        )
        .await;
    assert_eq!(reading.admitted().len(), 1, "{reading:?}");
    let fetched = h
        .operation::<sinex_protocol::reads::MaterialPage>(
            "replica",
            "material_bytes",
            sinex_protocol::FetchMaterial::new(id),
        )
        .await;
    let page = fetched
        .value()
        .unwrap_or_else(|| panic!("chunked material must be readable: {fetched:?}"));
    let material = page.descriptor.as_ref().expect("producer metadata");
    let next_offset = page.next_offset;
    let bytes = &page.bytes;
    assert_eq!(material.id, id);
    assert_eq!(next_offset, None);
    assert_eq!(bytes.as_slice(), second);
    assert_eq!(
        h.blobs
            .read(
                &h.blobs
                    .locate(
                        &mut h.reads.acquire().await.unwrap(),
                        &format!("blake3:{}", blake3::hash(&first).to_hex())
                    )
                    .await
                    .unwrap()
            )
            .unwrap(),
        first
    );
}

/// A chunk list that does not hash to the material's name stores nothing.
#[devkit::test]
async fn chunks_that_are_not_the_material_are_refused(db: devkit::pg::TestDatabase) {
    let h = Harness::start(db).await;
    let bytes = vec![b'z'; 100 << 10];
    let (_, mut frame) = h.material_frame("chunked-wrong", &bytes);
    let Ingress::Material { material, .. } = &mut frame else {
        unreachable!()
    };
    h.remove_fixture(&material.blob);
    let wrong = h.fixture_blob(b"other bytes");
    material.chunks = vec![sinex_protocol::MaterialChunk {
        blob: wrong,
        length: 11,
    }];
    let ack = h.send("kitty", &frame).await;
    assert!(
        matches!(
            &ack.result,
            sinex_protocol::FrameResult::Refused {
                kind: FrameRefusal::Bytes,
                ..
            }
        ),
        "{ack:?}"
    );
    assert_eq!(h.count("SELECT count(*) FROM core.blob_chunks").await, 0);
}

#[devkit::test]
async fn append_integrity_failure_keeps_ingress_unacknowledged_and_spooled(
    db: devkit::pg::TestDatabase,
) {
    use std::os::unix::fs::FileExt;
    let root = tempfile::tempdir().unwrap();
    let scratch = tempfile::tempdir().unwrap();
    let blobs = Blobs::open(root.path()).unwrap();
    let original = b"producer original retained until admission";
    let prepared = hashed_blobs::Preparation::new(scratch.path())
        .unwrap()
        .plain_checked(original.as_slice(), 3, || Ok::<_, hashed_blobs::Error>(()))
        .unwrap();
    let descriptor = prepared.descriptor();
    let file = prepared.into_file();
    let corruptor = file.try_clone().unwrap();
    let blob = blobs
        .put_prepared(hashed_blobs::Prepared::from_own_encoding(file, descriptor).unwrap())
        .unwrap();
    let mut first = [0];
    corruptor.read_exact_at(&mut first, 0).unwrap();
    corruptor.write_all_at(&[first[0] ^ 1], 0).unwrap();
    let url = db.url(None);
    let write = test_write("node", vec![imported_kind()]);
    let mut catalog = PgConnection::connect(&url).await.unwrap();
    sinex_store::source_declarations::register(&mut catalog, &write.source_declarations)
        .await
        .unwrap();
    let (writer, queues) = writer::channels();
    let task = tokio::spawn(writer::run(
        url.clone(),
        writer::claim(PgConnection::connect(&url).await.unwrap())
            .await
            .unwrap(),
        queues,
        Arc::new(sinex_store::NoDerivations),
        Some(blobs.clone()),
    ));
    let mut ingest = Ingest::new(
        Subjects::sinex(),
        writer.clone(),
        PgConnection::connect(&url).await.unwrap(),
        blobs,
        "synthetic".into(),
        Arc::new(std::collections::BTreeMap::from([(
            "node".into(),
            fetch::Grants {
                write: Some(write),
                ..Default::default()
            },
        )])),
    )
    .unwrap();
    let frame_name = "damaged-append";
    frame_bytes::write(
        root.path(),
        "node",
        frame_name,
        &blob,
        original.len() as u64,
        original.as_slice(),
    )
    .unwrap();
    let frame = Ingress::Material {
        frame: frame_name.into(),
        material: Box::new(MaterialFrame {
            source: test_source("node"),
            id: MaterialId::new(),
            input: InputRef {
                kind: "file".into(),
                locator: "synthetic".into(),
                host: "synthetic".into(),
            },
            blob: blob.clone(),
            length: original.len() as u64,
            chunks: vec![],
            parser: "synthetic".into(),
            parser_version: 1,
            part_index: 0,
            previous_part: None,
            manifest: Default::default(),
        }),
    };
    let staged = frame_bytes::directory(root.path(), "node", frame_name).join(&blob[7..]);
    let original_encoding = std::fs::read(&staged).unwrap();
    let result = ingest
        .handle("node", None, &serde_json::to_vec(&frame).unwrap())
        .await;
    assert!(
        matches!(result, Err(Error::Write(WriteError::StorageRefused(ref reason)))
        if reason.contains("prepared encoding changed before append"))
    );
    let recorded = commit_log::frames(&mut catalog, "node", &[frame_name.to_owned()])
        .await
        .unwrap();
    assert!(
        recorded.is_empty(),
        "storage failure cannot record an acknowledged content refusal"
    );
    assert_eq!(std::fs::read(&staged).unwrap(), original_encoding);
    let retained = frame_bytes::prepared(
        root.path(),
        "node",
        frame_name,
        &blob,
        original.len() as u64,
    )
    .unwrap();
    let mut reader = retained
        .reader(
            None,
            hashed_blobs::ReadLimits {
                frame_bytes: hashed_blobs::DEFAULT_FRAME,
                index_bytes: 65536,
            },
        )
        .unwrap();
    let mut decoded = Vec::new();
    std::io::Read::read_to_end(&mut reader, &mut decoded).unwrap();
    assert_eq!(decoded, original);
    drop(ingest);
    drop(writer);
    task.await.unwrap().unwrap();
}

/// Readiness means the broker has processed every producer request
/// subscription: a request sent on another connection as soon as the
/// ingress reports ready finds its responder.
#[devkit::test]
async fn a_request_right_after_ready_finds_its_responder(db: devkit::pg::TestDatabase) {
    let h = Harness::start(db).await;
    let reply = rpc(
        &h.observer,
        h.subjects.request("kitty"),
        serde_json::to_vec(&request("public_context", json!({}))).unwrap(),
    )
    .await;
    assert!(reply.is_ok(), "{:?}", reply.err());
}

/// Drain native bytes through the real session publisher and broker. Neither
/// the publisher store nor the spool is available when the daemon replays.
#[devkit::test(multi_thread)]
async fn session_spool_upload_survives_restart_and_daemon_replay(db: devkit::pg::TestDatabase) {
    use crate::replay;
    use sinex_source_core::drivers::{
        live_stream::{Rotation, SpoolWriter},
        producer::Store,
    };
    use sinex_sources::{live, sources::hyprland::SPEC};
    let grants = serde_json::from_value(json!({
        "session": {"kind_prefixes": [], "classes": [], "write": {
            "family": "sinex", "host": "test-host",
            "source_prefixes": [SPEC.name],
            "kind_prefixes": SPEC.event_types, "classes": ["guarded"]
        }}
    }))
    .unwrap();
    write_access::validate(&grants).unwrap();
    let h = Harness::start_with_grants(db, grants).await;
    let connection = live::Connection {
        url: h.nats.url().into(),
        password_file: None,
        subjects: h.subjects.clone(),
        producer: "session".into(),
        upload: true,
        ack_wait: Duration::from_secs(10),
        retry: live::Backoff::PUBLISHING,
    };
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    let (format, binding) = live::binding("hyprland", &spool, "test-host", Value::Null).unwrap();
    let mut capture = SpoolWriter::open(
        &spool,
        Rotation {
            max_bytes: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let lines = ["workspacev2>>1,first\n", "workspacev2>>2,second\n"];
    let epoch = 1_700_000_000;
    for (i, line) in lines.iter().enumerate() {
        capture
            .append(
                sinex_model::Timestamp::from_unix_secs(epoch + i as i64).unwrap(),
                line.as_bytes(),
            )
            .unwrap();
    }
    capture.sync().unwrap();
    drop(capture);
    for _ in 0..2 {
        let store = Store::open(&dir.path().join("store")).unwrap();
        live::drain(
            &connection,
            &store,
            &dir.path().join("positions"),
            &Default::default(),
            vec![(format, binding.clone())],
        )
        .await
        .unwrap();
    }
    dir.close().unwrap();

    async fn live(h: &Harness) -> Vec<(Uuid, Uuid, i64, i64, Value)> {
        sqlx::query_as("SELECT e.id,e.material_id,e.record_offset,extract(epoch FROM e.ts_orig)::bigint,e.payload
            FROM core.live_locations l JOIN core.events e ON e.id=l.event_id
            WHERE e.event_type='workspace.switched' AND e.class='guarded' ORDER BY e.ts_orig")
            .fetch_all(&h.reads).await.unwrap()
    }
    let before = live(&h).await;
    assert_eq!(before.len(), 2);
    assert_ne!(before[0].1, before[1].1);
    for (i, (_, material, offset, time, payload)) in before.iter().enumerate() {
        assert_eq!(h.stored(MaterialId(*material)).await, lines[i].as_bytes());
        assert_eq!((*offset, *time), (0, epoch + i as i64));
        assert_eq!(payload["workspace_id"], i + 1);
        assert_eq!(payload["host"], "test-host");
    }
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    let report = replay::run(
        &mut conn,
        &h.blobs,
        &h.writer,
        replay::Options {
            scope: replay::Scope {
                materials: before.iter().map(|r| r.1).collect(),
                ..Default::default()
            },
            compare: false,
            resume: None,
            actor: "operator".into(),
            unlock: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        (report.materials, report.admitted, report.failures),
        (2, 2, 0),
        "{report}"
    );
    let after = live(&h).await;
    assert_eq!(after.len(), before.len());
    for (mut old, new) in before.into_iter().zip(after) {
        assert_ne!(old.0, new.0);
        old.0 = new.0;
        assert_eq!(old, new);
    }
}
