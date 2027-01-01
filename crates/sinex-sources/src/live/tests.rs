use super::*;
use sinex_source_core::test_support::NOW;

#[devkit::test]
fn options_keep_numbers_and_flags_and_collect_lists() {
    let o = options(&[
        "every=60".into(),
        "kind=false".into(),
        "follow=true".into(),
        "roots=/a".into(),
        "roots=/b".into(),
        "excluded_roots=/a/build".into(),
    ])
    .unwrap();
    assert_eq!(
        o,
        serde_json::json!({"every": 60, "kind": false, "follow": true, "roots": ["/a", "/b"], "excluded_roots": ["/a/build"]})
    );
    assert_eq!(options(&[]).unwrap(), Value::Null);
    assert!(options(&["novalue".into()]).is_err());
}

#[devkit::test]
fn live_bindings_come_from_the_kinds_that_capture() {
    let (kind, b) = binding(
        "clipboard",
        Path::new("/spool/primary"),
        "h",
        serde_json::json!({"selection": "primary"}),
    )
    .unwrap();
    assert_eq!(kind.name, "clipboard");
    assert!(b.name.contains("#primary@h"), "{}", b.name);
    // An export is not a live source.
    assert!(binding("spotify", Path::new("/x"), "h", Value::Null).is_err());
}

use futures::StreamExt;
use sinex_protocol::{Acknowledgment, Ingress, Subjects};
use sinex_source_core::drivers::live_stream::{Rotation, SpoolWriter, segment_records};
use std::collections::HashMap;
use std::sync::Mutex;

/// Publishing retries on the production schedule's shape, scaled down so a
/// test observes recovery without waiting out seconds of backoff.
const TEST_RETRY: Backoff = Backoff {
    first: Duration::from_millis(10),
    ceiling: Duration::from_millis(200),
};

static SYNTHETIC: InputFormat = InputFormat {
    capture: Some(|binding, _context, stop| {
        let mut writer = SpoolWriter::open(NOW, &binding.input, Rotation::default())
            .map_err(|e| e.to_string())?;
        let mut count = 0;
        while !stop.stopped() && !binding.input.join("finished").exists() {
            count += 1;
            writer
                .append(
                    sinex_model::Timestamp::now(),
                    format!("workspacev2>>{count},synthetic\n").as_bytes(),
                )
                .map_err(|e| e.to_string())?;
            writer.sync().map_err(|e| e.to_string())?;
            stop.wait(Duration::from_millis(100));
        }
        if !stop.stopped() {
            std::fs::write(binding.input.join("paused"), b"").map_err(|e| e.to_string())?;
            while !stop.wait(Duration::from_millis(100)) {}
        }
        Ok(count)
    }),
    ..sources::hyprland::FORMAT
};

fn captured_records(spool: &Path) -> Vec<Vec<u8>> {
    segment_records(spool, 0)
        .unwrap()
        .map(|record| record.unwrap().bytes)
        .collect()
}

type ReceivedFrames = Arc<Mutex<HashMap<String, Ingress>>>;
type ReceivedOrder = Arc<Mutex<Vec<Ingress>>>;

const REPLIES_AT_ONCE: usize = 4;
const REPLY_IDLE: Duration = Duration::from_secs(10);

#[derive(serde::Serialize)]
#[serde(untagged)]
enum ReplyBody {
    Welcome(sinex_protocol::ProducerWelcome),
    Recorded(sinex_protocol::RecordedPage),
}
struct AckCheck {
    open: tokio::sync::watch::Receiver<bool>,
    waiting: Arc<std::sync::atomic::AtomicBool>,
}
struct ReplyWork {
    inbox: String,
    body: ReplyBody,
}
struct WaitingReply {
    inbox: String,
    stream: String,
    sequence: u64,
    observed_at: Instant,
}
struct StoppedReply {
    waiting: WaitingReply,
    stopped_at: Instant,
}
struct ExpectedInterruption {
    stopped: tokio::sync::oneshot::Receiver<StoppedReply>,
    observed: tokio::sync::oneshot::Sender<StoppedReply>,
}
enum ReplyControl {
    Hold {
        inbox: String,
        interruption: ExpectedInterruption,
        ready: tokio::sync::oneshot::Sender<()>,
    },
    Resume {
        ready: tokio::sync::oneshot::Sender<()>,
    },
}

async fn fake_ingress(
    url: &str,
    subjects: &Subjects,
    available: tokio::sync::watch::Receiver<bool>,
    timeout: Arc<tokio::sync::Notify>,
) -> (ReceivedFrames, ReceivedOrder, tokio::task::JoinHandle<()>) {
    fake_ingress_with_configuration(url, subjects, available, timeout, None).await
}

async fn fake_ingress_with_configuration(
    url: &str,
    subjects: &Subjects,
    available: tokio::sync::watch::Receiver<bool>,
    timeout: Arc<tokio::sync::Notify>,
    connections: Option<Arc<std::sync::atomic::AtomicUsize>>,
) -> (ReceivedFrames, ReceivedOrder, tokio::task::JoinHandle<()>) {
    fake_ingress_controlled(url, subjects, available, timeout, connections, None, None).await
}

async fn fake_ingress_controlled(
    url: &str,
    subjects: &Subjects,
    mut available: tokio::sync::watch::Receiver<bool>,
    timeout: Arc<tokio::sync::Notify>,
    connections: Option<Arc<std::sync::atomic::AtomicUsize>>,
    mut controls: Option<tokio::sync::mpsc::Receiver<ReplyControl>>,
    mut ack_check: Option<AckCheck>,
) -> (ReceivedFrames, ReceivedOrder, tokio::task::JoinHandle<()>) {
    let client = async_nats::connect(url).await.unwrap();
    let mut declarations = client
        .subscribe(subjects.connect("synthetic"))
        .await
        .unwrap();
    jetstream_stream(&client, subjects).await;
    let stream = async_nats::jetstream::new(client.clone())
        .get_stream(subjects.ingress_stream())
        .await
        .unwrap();
    let consumer = stream
        .get_or_create_consumer(
            "synthetic",
            async_nats::jetstream::consumer::pull::Config {
                durable_name: Some("synthetic".into()),
                ack_wait: Duration::from_secs(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let mut incoming = consumer.messages().await.unwrap();
    let mut queries = client
        .subscribe(subjects.recorded("synthetic"))
        .await
        .unwrap();
    client.flush().await.unwrap();
    let received = Arc::new(Mutex::new(HashMap::<String, Ingress>::new()));
    let frames = received.clone();
    let order = Arc::new(Mutex::new(Vec::new()));
    let received_order = order.clone();
    let ack_subject = subjects.ack("synthetic");
    let task = tokio::spawn(async move {
        let mut pending = Vec::new();
        let mut configuration_refused = false;
        let mut recorded = HashMap::<String, Acknowledgment>::new();
        let mut replies = tokio::task::JoinSet::new();
        let mut queued = std::collections::VecDeque::<ReplyWork>::new();
        let mut held_inbox: Option<String> = None;
        let mut interruption: Option<ExpectedInterruption> = None;
        let mut hold_ready: Option<tokio::sync::oneshot::Sender<()>> = None;
        loop {
            // The held reply lets unrelated replies drain while acknowledgments keep arriving.
            while replies.len() < REPLIES_AT_ONCE {
                let Some(index) = queued
                    .iter()
                    .position(|work| held_inbox.as_ref().is_none_or(|inbox| inbox == &work.inbox))
                else {
                    break;
                };
                let work = queued.remove(index).unwrap();
                let expected = if held_inbox.as_ref() == Some(&work.inbox) {
                    Some(interruption.take().expect("one controlled reply"))
                } else {
                    None
                };
                let publisher = client.clone();
                replies.spawn(async move {
                    let is_recorded = matches!(&work.body, ReplyBody::Recorded(_));
                    let result = sinex_transport::replies::respond_json(
                        &publisher,
                        work.inbox.clone(),
                        async move { Some(work.body) },
                        REPLY_IDLE,
                    )
                    .await;
                    let finished_at = Instant::now();
                    if let Some(expected) = expected {
                        // Only an observed final frame and a broker stop can explain
                        // this attempt's expected idle result.
                        let stop = expected
                            .stopped
                            .await
                            .expect("the controlled reply must cross an observed broker stop");
                        assert_eq!(stop.waiting.inbox, work.inbox);
                        assert!(stop.waiting.sequence > 0 && !stop.waiting.stream.is_empty());
                        assert!(
                            stop.waiting.observed_at <= stop.stopped_at
                                && stop.stopped_at <= finished_at,
                            "the reply must still be outstanding when this broker stops"
                        );
                        assert!(
                            matches!(&result, Err(sinex_transport::replies::ReplyError::Idle)),
                            "controlled outstanding final ACK: {result:?}"
                        );
                        expected
                            .observed
                            .send(stop)
                            .ok()
                            .expect("interruption observer is alive");
                        (false, Ok(()))
                    } else {
                        (is_recorded, result)
                    }
                });
            }
            if replies.is_empty()
                && let Some(ready) = hold_ready.take()
            {
                ready.send(()).expect("reply hold controller is alive");
            }
            tokio::select! {
                Some(result) = replies.join_next() => {
                    let (recorded, result) = result.expect("fake daemon reply task panicked");
                    result.expect("unexpected fake daemon reply failure");
                    if recorded { timeout.notify_one(); }
                }
                Some(message) = declarations.next() => {
                    if message.reply.is_none() {
                        serde_json::from_slice::<sinex_protocol::nats::CaptureStatus>(&message.payload).unwrap();
                        continue;
                    }
                    if let Some(count) = &connections {
                        count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                    queued.push_back(ReplyWork { inbox: message.reply.unwrap().to_string(), body: ReplyBody::Welcome(sinex_protocol::ProducerWelcome::Welcome {
                    family: None,
                    canonical_publisher: false,
                }) });
                }
                Some(message) = incoming.next() => {
                    if let Ok(message) = message {
                        let frame = sinex_transport::chunks::ingress(message.headers.as_ref(), &message.payload).unwrap();
                        pending.push((frame, message));
                    }
                }
                Some(message) = queries.next() => {
                    let query: sinex_protocol::RecordedQuery = serde_json::from_slice(&message.payload).unwrap();
                    let acknowledgments=recorded.values().filter(|ack|(query.frames.contains(&ack.frame)||query.numbers.contains(&ack.number))&&ack.number>query.after).cloned().collect();
                    queued.push_back(ReplyWork { inbox: message.reply.unwrap().to_string(), body: ReplyBody::Recorded(sinex_protocol::RecordedPage { acknowledgments, next: None, ..Default::default() }) });
                }
                command = async { controls.as_mut().expect("enabled control branch").recv().await }, if controls.is_some() => {
                    match command.expect("reply control lifetime covers the fake daemon") {
                        ReplyControl::Hold { inbox, interruption: expected, ready } => {
                            assert!(held_inbox.is_none());
                            held_inbox = Some(inbox);
                            interruption = Some(expected);
                            hold_ready = Some(ready);
                        }
                        ReplyControl::Resume { ready } => {
                            assert!(held_inbox.take().is_some() && interruption.is_none());
                            client.flush().await.unwrap();
                            ready.send(()).expect("restart controller is alive");
                        }
                    }
                }
                changed = async { ack_check.as_mut().expect("enabled acknowledgment check").open.changed().await }, if ack_check.is_some() => {
                    if changed.is_err() { break; }
                }
                changed = available.changed() => {
                    if changed.is_err() { break; }
                }
                else => break,
            }
            // Ingress messages stay queued while the receiver is unavailable.
            let receiving = *available.borrow();
            if receiving {
                let mut ready = Vec::new();
                let mut held = Vec::new();
                for pair in pending.drain(..) {
                    if matches!(&pair.0, Ingress::Events { .. })
                        && let Some(check) = &ack_check
                        && !*check.open.borrow()
                    {
                        check
                            .waiting
                            .store(true, std::sync::atomic::Ordering::Release);
                        held.push(pair);
                    } else {
                        ready.push(pair);
                    }
                }
                pending = held;
                for (frame, message) in ready {
                    let id = frame.frame().to_string();
                    let next_number = recorded.len() as i64 + 1;
                    let ack = recorded
                        .entry(id.clone())
                        .or_insert_with(|| {
                            let (material, admitted) = match &frame {
                                Ingress::Material { material, .. } => (Some(material.id), vec![]),
                                Ingress::Events { events, .. } => (
                                    None,
                                    events.iter().map(|_| sinex_model::EventId::new()).collect(),
                                ),
                                _ => (None, vec![]),
                            };
                            let commit_seq = if admitted.is_empty() { None } else { Some(1) };
                            if connections.is_some()
                                && !configuration_refused
                                && !matches!(frame, Ingress::Chunk { .. })
                            {
                                configuration_refused = true;
                                return Acknowledgment {
                                    number: next_number,
                                    frame: id.clone(),
                                    body: Ingress::body_identity(
                                        Some(&frame),
                                        &serde_json::to_vec(&frame).unwrap(),
                                    ),
                                    result: sinex_protocol::FrameResult::Refused {
                                        kind: sinex_model::FrameRefusal::Configuration,
                                        reason: "privacy configuration changed; reconnect".into(),
                                    },
                                };
                            }
                            Acknowledgment {
                                number: next_number,
                                frame: id.clone(),
                                body: Ingress::body_identity(
                                    Some(&frame),
                                    &serde_json::to_vec(&frame).unwrap(),
                                ),
                                result: sinex_protocol::FrameResult::Admitted {
                                    material,
                                    counts: sinex_model::AdmissionCounts {
                                        admitted: admitted.len(),
                                        ..Default::default()
                                    },
                                    admitted,
                                    commit_seq,
                                },
                            }
                        })
                        .clone();
                    if let std::collections::hash_map::Entry::Vacant(entry) =
                        frames.lock().unwrap().entry(id)
                    {
                        received_order.lock().unwrap().push(frame.clone());
                        entry.insert(frame);
                    }
                    message.ack().await.unwrap();
                    client
                        .publish(
                            ack_subject.clone(),
                            serde_json::to_vec(&sinex_protocol::AckHint {
                                number: ack.number,
                                frame_hash: blake3::hash(ack.frame.as_bytes()).to_hex().to_string(),
                            })
                            .unwrap()
                            .into(),
                        )
                        .await
                        .unwrap();
                }
            }
        }
    });
    (received, order, task)
}

struct Running(tokio::task::JoinHandle<Result<(), String>>);

impl Drop for Running {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn wait_for(running: &mut Running, mut ready: impl FnMut() -> bool) {
    let observed = async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(90), observed) => result.expect("live capture did not make progress"),
        result = &mut running.0 => panic!("live publishing stopped unexpectedly: {result:?}"),
    }
}

async fn daemon_alive<T>(
    daemon: &mut tokio::task::JoinHandle<()>,
    future: impl std::future::Future<Output = T>,
) -> T {
    tokio::select! {
        result = future => result,
        result = daemon => panic!("fake daemon stopped unexpectedly: {result:?}"),
    }
}

async fn wait_for_daemon(
    running: &mut Running,
    daemon: &mut tokio::task::JoinHandle<()>,
    ready: impl FnMut() -> bool,
) {
    daemon_alive(daemon, wait_for(running, ready)).await;
}

/// Receive a real framed page, acknowledging every data unit but its final marker.
async fn hold_final_ack(
    client: &async_nats::Client,
    subjects: &Subjects,
    inbox: String,
    frames: Vec<String>,
) -> (WaitingReply, async_nats::Subscriber) {
    use sinex_protocol::replies::{FlowAck, ReplyFrame};
    let flow = format!("{inbox}.flow");
    let mut messages = client.subscribe(inbox.clone()).await.unwrap();
    client.flush().await.unwrap();
    client
        .publish_with_reply(
            subjects.recorded("synthetic"),
            inbox.clone(),
            serde_json::to_vec(&sinex_protocol::RecordedQuery {
                frames,
                ..Default::default()
            })
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    client.flush().await.unwrap();
    let mut next = 0;
    let mut identity = None;
    loop {
        let message = tokio::time::timeout(REPLY_IDLE, messages.next())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(message.reply.as_deref(), Some(flow.as_str()));
        match sinex_transport::chunks::reply(message.headers.as_ref(), &message.payload).unwrap() {
            ReplyFrame::Data {
                stream, sequence, ..
            } => {
                assert_eq!(sequence, next);
                assert!(identity.as_ref().is_none_or(|found| found == &stream));
                identity = Some(stream.clone());
                client
                    .publish(
                        flow.clone(),
                        serde_json::to_vec(&FlowAck::Accepted { stream, sequence })
                            .unwrap()
                            .into(),
                    )
                    .await
                    .unwrap();
                client.flush().await.unwrap();
                next += 1;
            }
            ReplyFrame::End {
                stream, sequence, ..
            } => {
                assert_eq!(sequence, next);
                assert_eq!(identity.as_ref(), Some(&stream));
                return (
                    WaitingReply {
                        inbox,
                        stream,
                        sequence,
                        observed_at: Instant::now(),
                    },
                    messages,
                );
            }
            ReplyFrame::Abort { code, .. } => panic!("controlled recorded reply aborted: {code}"),
            ReplyFrame::Waiting { .. } => panic!("unexpected wait marker"),
        }
    }
}

async fn jetstream_stream(client: &async_nats::Client, subjects: &Subjects) {
    async_nats::jetstream::new(client.clone())
        .get_or_create_stream(async_nats::jetstream::stream::Config {
            name: subjects.ingress_stream(),
            subjects: vec![subjects.ingress_all()],
            ..Default::default()
        })
        .await
        .unwrap();
}

#[devkit::test(multi_thread)]
async fn stopped_drain_recovers_a_lost_live_ack_only_after_sealing_the_spool() {
    use sinex_source_core::drivers::live_stream;

    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let (available, availability) = tokio::sync::watch::channel(false);
    let (_, order, ingress) =
        fake_ingress(nats.url(), &subjects, availability, Arc::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    let positions = dir.path().join("positions");
    let (format, binding) = binding("hyprland", &spool, "synthetic", Value::Null).unwrap();
    let store = Store::open(&dir.path().join("store")).unwrap();
    let connection = Connection {
        clock: NOW,
        url: nats.url().into(),
        password_file: None,
        subjects,
        producer: "synthetic".into(),
        upload: false,
        ack_wait: Duration::from_millis(300),
        retry: TEST_RETRY,
    };
    let context = DiscoveryContext::default();
    let mut writer = SpoolWriter::open(
        NOW,
        &spool,
        Rotation {
            max_bytes: 1,
            ..Default::default()
        },
    )
    .unwrap();
    for count in 1..=2 {
        writer
            .append(
                sinex_model::Timestamp::now(),
                format!("workspacev2>>{count},synthetic\n").as_bytes(),
            )
            .unwrap();
    }
    writer.sync().unwrap();
    let source = sources::source_in_format(format, &binding).unwrap();
    let hello = declaration([source.as_ref()], &context).unwrap();
    let mut producer = connection.connect(&hello, &store).await.unwrap();
    let mut reader = SpoolReader::open(connection.clock, format, &binding, &positions).unwrap();
    let error = reader
        .publish(
            &mut producer,
            &store,
            &positions,
            source.as_ref(),
            &binding,
            Mode::Live,
        )
        .await
        .unwrap_err();
    let Error::NoAck(frame) = error else {
        panic!("expected lost acknowledgment, got {error}")
    };
    drop(producer);
    drop(reader);

    // Ingress commits after the live client is gone. A racing drain must not
    // resolve even a recorded frame while the writer still owns this spool.
    available.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while order.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(order.lock().unwrap()[0].frame(), frame);
    let stopped = || {
        drain(
            &connection,
            &store,
            &positions,
            &context,
            vec![(format, binding.clone())],
        )
    };
    assert!(
        stopped()
            .await
            .unwrap_err()
            .contains("another writer or drain")
    );
    let pending = || Producer::unacknowledged_position(&binding.name, &positions).unwrap();
    assert!(pending().is_some());
    assert!(
        Position::load(&positions, &binding.name)
            .unwrap()
            .cursor
            .is_null()
    );
    assert!(spool.join("000000000000.stream").exists());

    drop(writer);
    stopped().await.unwrap();
    assert!(pending().is_none());
    let mut saved = Position::load(&positions, &binding.name).unwrap();
    live_stream::verify_drained(&spool, &saved.cursor).unwrap();
    // An idle poll must neither reset parser state nor replace a durable
    // checkpoint. Holding the inode open prevents number reuse.
    saved.carry = serde_json::json!({"state":"retained".repeat(8192)});
    saved.save(&positions, &binding.name).unwrap();
    let path = std::fs::read_dir(&positions)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let held = std::fs::File::open(&path).unwrap();
    stopped().await.unwrap();
    let idle = Position::load(&positions, &binding.name).unwrap();
    assert_eq!(idle.cursor, saved.cursor);
    assert_eq!(idle.carry, saved.carry);
    use std::os::unix::fs::MetadataExt;
    assert_eq!(
        held.metadata().unwrap().ino(),
        path.metadata().unwrap().ino()
    );
    assert!(matches!(
        order.lock().unwrap().as_slice(),
        [
            Ingress::Material { .. },
            Ingress::Events { .. },
            Ingress::Material { .. },
            Ingress::Events { .. }
        ]
    ));
    ingress.abort();
}

#[devkit::test(multi_thread)]
async fn acknowledgment_timeout_keeps_capture_writing_and_recovery_drains_without_duplicates() {
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let (available, availability) = tokio::sync::watch::channel(false);
    let timeout = Arc::new(tokio::sync::Notify::new());
    let (received, _, ingress) =
        fake_ingress(nats.url(), &subjects, availability, timeout.clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    let positions = dir.path().join("positions");
    let (_, binding) = binding("hyprland", &spool, "synthetic", Value::Null).unwrap();
    let store = Store::open(&dir.path().join("store")).unwrap();
    let connection = Connection {
        clock: NOW,
        url: nats.url().into(),
        password_file: None,
        subjects,
        producer: "synthetic".into(),
        upload: false,
        // The fake ingress never answers until it is made available; a short
        // wait reaches the timeout without the production 30 seconds.
        ack_wait: Duration::from_millis(200),
        retry: TEST_RETRY,
    };
    let task_positions = positions.clone();

    let mut running = Running(tokio::spawn(async move {
        run_bindings(
            connection,
            &store,
            &task_positions,
            vec![(&SYNTHETIC, binding)],
            Duration::from_millis(20),
            None,
        )
        .await
    }));
    let segment = spool.join("000000000000.stream");
    wait_for(&mut running, || {
        std::fs::metadata(&segment).is_ok_and(|file| file.len() > 0)
    })
    .await;
    tokio::select! {
        _ = timeout.notified() => {},
        result = &mut running.0 => panic!("publishing stopped before the acknowledgment timeout: {result:?}"),
    }
    for _ in 0..2 {
        let before = std::fs::metadata(&segment).unwrap().len();
        wait_for(&mut running, || {
            std::fs::metadata(&segment).unwrap().len() > before
        })
        .await;
    }
    std::fs::write(spool.join("finished"), b"").unwrap();
    wait_for(&mut running, || spool.join("paused").exists()).await;
    let captured = captured_records(&spool).len();
    let captured_bytes = std::fs::metadata(&segment).unwrap().len();
    let report = positions.parent().unwrap().join("health.json");
    wait_for(&mut running, || {
        std::fs::read(&report)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .is_some_and(|health| {
                health["spools"][0]["unpublished"]["bytes"] == captured_bytes
                    && health["spools"][0]["unpublished"]["frames"]
                        .as_u64()
                        .is_some_and(|frames| frames > 0)
            })
    })
    .await;
    available.send(true).unwrap();
    wait_for(&mut running, || {
        let health: Value = serde_json::from_slice(&std::fs::read(&report).unwrap()).unwrap();
        health["spools"][0]["unpublished"]["bytes"] == 0
            && health["spools"][0]["unpublished"]["frames"] == 0
    })
    .await;
    running.0.abort();
    assert!((&mut running.0).await.unwrap_err().is_cancelled());
    let frames = received.lock().unwrap();
    let events: Vec<_> = frames
        .values()
        .filter_map(|frame| match frame {
            Ingress::Events { events, .. } => Some(events),
            _ => None,
        })
        .flatten()
        .collect();
    assert_eq!(events.len(), captured);
    let workspaces: std::collections::HashSet<_> = events
        .iter()
        .map(|event| event.payload.to_string())
        .collect();
    assert_eq!(workspaces.len(), captured);
    ingress.abort();
}

#[devkit::test(multi_thread)]
async fn a_failed_writer_and_unavailable_connection_do_not_stop_its_peer() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("nats://{}", listener.local_addr().unwrap());
    drop(listener);
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    let broken = dir.path().join("broken");
    let (_, other) = binding("hyprland", &broken, "other", Value::Null).unwrap();
    let (_, binding) = binding("hyprland", &spool, "synthetic", Value::Null).unwrap();
    let store = Store::open(&dir.path().join("store")).unwrap();
    run_bindings(
        Connection {
            clock: NOW,
            url,
            password_file: None,
            subjects: Subjects::sinex(),
            producer: "synthetic".into(),
            upload: false,
            ack_wait: sinex_source_core::drivers::producer::ACK_WAIT,
            retry: TEST_RETRY,
        },
        &store,
        &dir.path().join("positions"),
        vec![(&BROKEN_SPOOL, other), (&SYNTHETIC, binding)],
        Duration::from_millis(20),
        Some(Instant::now() + Duration::from_secs(2)),
    )
    .await
    .unwrap();
    assert!(broken.is_file());
    assert!(captured_records(&spool).len() >= 5);
}

#[devkit::test]
fn retry_delay_doubles_to_thirty_seconds_and_resets_after_recovery() {
    let mut retry = Retry::new(Backoff::PUBLISHING);
    for seconds in [1, 2, 4, 8, 16, 30, 30] {
        retry.failed("synthetic", "unavailable", &"synthetic failure");
        assert_eq!(retry.delay, Duration::from_secs(seconds));
        assert!(!retry.ready());
    }
    retry.recovered("synthetic");
    assert!(retry.ready());
    retry.failed("synthetic", "unavailable", &"synthetic failure");
    assert_eq!(retry.delay, Duration::from_secs(1));
}

static INTERRUPTED: InputFormat = InputFormat {
    capture: Some(|binding, context, stop| {
        let marker = binding.input.join("first-attempt");
        if !marker.exists() {
            std::fs::write(marker, b"").map_err(|e| e.to_string())?;
            return Err("synthetic source disconnected".into());
        }
        (SYNTHETIC.capture.unwrap())(binding, context, stop)
    }),
    ..sources::hyprland::FORMAT
};

#[devkit::test(multi_thread)]
async fn a_source_failure_restarts_capture_while_the_bus_is_unavailable() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    let (_, binding) = binding("hyprland", &spool, "synthetic", Value::Null).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("nats://{}", listener.local_addr().unwrap());
    drop(listener);
    let store = Store::open(&dir.path().join("store")).unwrap();
    run_bindings(
        Connection {
            clock: NOW,
            url,
            password_file: None,
            subjects: Subjects::sinex(),
            producer: "synthetic".into(),
            upload: false,
            ack_wait: sinex_source_core::drivers::producer::ACK_WAIT,
            retry: TEST_RETRY,
        },
        &store,
        &dir.path().join("positions"),
        vec![(&INTERRUPTED, binding)],
        Duration::from_millis(20),
        Some(Instant::now() + Duration::from_secs(3)),
    )
    .await
    .unwrap();
    use sinex_source_core::drivers::live_stream::segments;
    let captured = segments(&spool)
        .unwrap()
        .into_iter()
        .flat_map(|index| segment_records(&spool, index).unwrap())
        .map(|record| record.unwrap())
        .collect::<Vec<_>>();
    assert!(captured.len() >= 5);
    assert_eq!(spooled_gaps(&spool).len(), 1);
}

static BROKEN_SPOOL: InputFormat = InputFormat {
    capture: Some(|binding, _, _| {
        std::fs::remove_dir(&binding.input).map_err(|e| e.to_string())?;
        std::fs::write(&binding.input, b"not a spool directory").map_err(|e| e.to_string())?;
        Err("synthetic local storage failure".into())
    }),
    ..sources::hyprland::FORMAT
};

#[devkit::test(multi_thread)]
async fn a_dedicated_producer_reports_its_only_writer_failing() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    let (_, binding) = binding("hyprland", &spool, "synthetic", Value::Null).unwrap();
    let store = Store::open(&dir.path().join("store")).unwrap();
    let result = run_bindings(
        Connection {
            clock: NOW,
            url: "nats://127.0.0.1:1".into(),
            password_file: None,
            subjects: Subjects::sinex(),
            producer: "synthetic".into(),
            upload: false,
            ack_wait: sinex_source_core::drivers::producer::ACK_WAIT,
            retry: TEST_RETRY,
        },
        &store,
        &dir.path().join("positions"),
        vec![(&BROKEN_SPOOL, binding)],
        Duration::from_millis(20),
        Some(Instant::now() + Duration::from_secs(3)),
    )
    .await;
    assert!(result.unwrap_err().contains("spool"));
}

static PAUSED: InputFormat = InputFormat {
    capture: Some(|_, _, stop| {
        while !stop.wait(Duration::from_millis(100)) {}
        Ok(0)
    }),
    ..sources::hyprland::FORMAT
};

#[devkit::test(multi_thread)]
async fn a_missing_segment_pauses_only_its_publisher_and_keeps_capturing() {
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let (_available, availability) = tokio::sync::watch::channel(true);
    let (_, order, ingress) =
        fake_ingress(nats.url(), &subjects, availability, Arc::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("broken");
    std::fs::create_dir(&spool).unwrap();
    std::fs::write(spool.join("000000000001.ndjson"), b"").unwrap();
    let (_, broken) = binding("hyprland", &spool, "broken", Value::Null).unwrap();
    let (_, healthy) = binding(
        "hyprland",
        &dir.path().join("healthy"),
        "healthy",
        Value::Null,
    )
    .unwrap();
    let positions = dir.path().join("positions");
    let name = broken.name.clone();
    let cursor =
        serde_json::to_value(sinex_source_core::drivers::live_stream::Cursor::default()).unwrap();
    Position {
        cursor: cursor.clone(),
        ..Default::default()
    }
    .save(&positions, &name)
    .unwrap();
    let store = Store::open(&dir.path().join("store")).unwrap();
    let state = positions.clone();
    let mut running = Running(tokio::spawn(async move {
        run_bindings(
            Connection {
                clock: NOW,
                url: nats.url().into(),
                password_file: None,
                subjects,
                producer: "synthetic".into(),
                upload: false,
                ack_wait: sinex_source_core::drivers::producer::ACK_WAIT,
                retry: TEST_RETRY,
            },
            &store,
            &state,
            vec![(&SYNTHETIC, broken), (&SYNTHETIC, healthy)],
            Duration::from_millis(20),
            None,
        )
        .await
    }));
    let report = dir.path().join("health.json");
    wait_for(&mut running, || {
        std::fs::read(&report)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .is_some_and(|health| {
                let row = &health["spools"][0];
                row["binding"] == name
                    && row["error"].as_str().is_some_and(|reason| {
                        reason.contains("spool segment 0 is missing")
                            && reason.contains(spool.to_str().unwrap())
                    })
            })
    })
    .await;
    // The failed binding still captures and its peer still publishes.
    let before = order.lock().unwrap().len();
    let captured = segment_records(&spool, 2).map_or(0, Iterator::count);
    wait_for(&mut running, || {
        segment_records(&spool, 2).is_ok_and(|records| records.count() > captured)
            && order.lock().unwrap().iter().skip(before).any(|frame| {
                matches!(frame, Ingress::Material { material, .. } if material.input.host == "healthy")
            })
    })
    .await;
    assert_eq!(Position::load(&positions, &name).unwrap().cursor, cursor);
    assert!(spool.join("000000000001.ndjson").exists());
    // Restore the missing prefix while both captures keep running. The
    // publisher must drain the backlog and retire its own error notice.
    std::fs::write(spool.join("000000000000.ndjson"), b"").unwrap();
    wait_for(&mut running, || {
        order.lock().unwrap().iter().any(|frame| {
            matches!(frame, Ingress::Material { material, .. } if material.input.host == "broken")
        }) && std::fs::read(&report)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .is_some_and(|health| {
                let row = &health["spools"][0];
                row["binding"] == name && row["error"].is_null()
            })
    })
    .await;
    assert_eq!(
        Position::load(&positions, &name).unwrap().cursor["segment"],
        2
    );
    running.0.abort();
    assert!((&mut running.0).await.unwrap_err().is_cancelled());
    ingress.abort();
}

#[devkit::test(multi_thread)]
async fn backlogged_bindings_publish_materials_in_alternating_order() {
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let (available, availability) = tokio::sync::watch::channel(true);
    let (_, order, ingress) =
        fake_ingress(nats.url(), &subjects, availability, Arc::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let mut bindings = Vec::new();
    for name in ["first", "second"] {
        let spool = dir.path().join(name);
        let mut writer = SpoolWriter::open(
            NOW,
            &spool,
            Rotation {
                max_bytes: 1,
                ..Default::default()
            },
        )
        .unwrap();
        for count in 0..4 {
            writer
                .append(
                    sinex_model::Timestamp::now(),
                    format!("workspacev2>>{count},synthetic\n").as_bytes(),
                )
                .unwrap();
        }
        writer.sync().unwrap();
        let (_, binding) = binding("hyprland", &spool, name, Value::Null).unwrap();
        bindings.push((&PAUSED, binding));
    }
    let store = Store::open(&dir.path().join("store")).unwrap();
    let positions = dir.path().join("positions");

    let mut running = Running(tokio::spawn(async move {
        run_bindings(
            Connection {
                clock: NOW,
                url: nats.url().into(),
                password_file: None,
                subjects,
                producer: "synthetic".into(),
                upload: false,
                ack_wait: sinex_source_core::drivers::producer::ACK_WAIT,
                retry: TEST_RETRY,
            },
            &store,
            &positions,
            bindings,
            Duration::from_secs(60),
            None,
        )
        .await
    }));
    wait_for(&mut running, || {
        order
            .lock()
            .unwrap()
            .iter()
            .filter(|frame| matches!(frame, Ingress::Material { .. }))
            .count()
            == 8
    })
    .await;
    let hosts: Vec<_> = order
        .lock()
        .unwrap()
        .iter()
        .filter_map(|frame| match frame {
            Ingress::Material { material, .. } => Some(material.input.host.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        hosts,
        [
            "first", "second", "first", "second", "first", "second", "first", "second"
        ]
    );
    drop(available);
    ingress.abort();
}

struct RestartingNats {
    port: u16,
    dir: tempfile::TempDir,
    child: Option<std::process::Child>,
}

impl RestartingNats {
    fn new() -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        Self {
            port,
            dir: tempfile::tempdir().unwrap(),
            child: None,
        }
    }

    fn url(&self) -> String {
        format!("nats://127.0.0.1:{}", self.port)
    }

    async fn start(&mut self) {
        let log = std::fs::File::create(self.dir.path().join("nats.log")).unwrap();
        self.child = Some(
            std::process::Command::new("nats-server")
                .args([
                    "-a",
                    "127.0.0.1",
                    "-p",
                    &self.port.to_string(),
                    "-js",
                    "-sd",
                ])
                .arg(self.dir.path().join("jetstream"))
                .stdout(log.try_clone().unwrap())
                .stderr(log)
                .spawn()
                .unwrap(),
        );
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if async_nats::connect(self.url()).await.is_ok() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("NATS did not start");
    }

    fn stop_with_reply_pending(&mut self, waiting: WaitingReply) -> StoppedReply {
        assert!(
            self.child.is_some(),
            "this reply is bound to the running broker"
        );
        self.stop();
        StoppedReply {
            waiting,
            stopped_at: Instant::now(),
        }
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            child.kill().unwrap();
            child.wait().unwrap();
        }
    }
}

impl Drop for RestartingNats {
    fn drop(&mut self) {
        self.stop();
    }
}

async fn capture_recovers_when_nats_returns(initially_unavailable: bool) {
    let mut nats = RestartingNats::new();
    let subjects = Subjects::new("reconnect");
    let (available, availability) = tokio::sync::watch::channel(true);
    let (reply_controls, commands) = tokio::sync::mpsc::channel(2);
    let mut commands = Some(commands);
    let mut responder = None;
    if !initially_unavailable {
        nats.start().await;
        responder = Some(
            fake_ingress_controlled(
                &nats.url(),
                &subjects,
                availability.clone(),
                Arc::default(),
                None,
                commands.take(),
                None,
            )
            .await,
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("spool");
    let (_, binding) = binding("hyprland", &spool, "synthetic", Value::Null).unwrap();
    let store = Store::open(&dir.path().join("store")).unwrap();
    let positions = dir.path().join("positions");
    let connection = Connection {
        clock: NOW,
        url: nats.url(),
        password_file: None,
        subjects: subjects.clone(),
        producer: "synthetic".into(),
        upload: false,
        ack_wait: sinex_source_core::drivers::producer::ACK_WAIT,
        retry: TEST_RETRY,
    };

    let mut running = Running(tokio::spawn(async move {
        run_bindings(
            connection,
            &store,
            &positions,
            vec![(&SYNTHETIC, binding)],
            Duration::from_millis(20),
            None,
        )
        .await
    }));
    let segment = spool.join("000000000000.stream");
    let mut saved_acks = Vec::new();
    let mut interrupted = None;
    let mut held_recipient = None;
    if let Some((frames, _, daemon)) = &mut responder {
        wait_for_daemon(&mut running, daemon, || {
            frames
                .lock()
                .unwrap()
                .values()
                .any(|frame| matches!(frame, Ingress::Events { .. }))
        })
        .await;
        let names = frames.lock().unwrap().keys().cloned().collect::<Vec<_>>();
        let reader = async_nats::connect(nats.url()).await.unwrap();
        saved_acks = daemon_alive(
            daemon,
            sinex_transport::producer::recorded(
                &reader,
                &subjects,
                "synthetic",
                &names,
                &[],
                REPLY_IDLE,
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            saved_acks.len(),
            names.len(),
            "the daemon recorded every pre-stop frame before the stop"
        );
        let inbox = format!("_INBOX.synthetic.{}", uuid::Uuid::now_v7().simple());
        let (stopped, stop_report) = tokio::sync::oneshot::channel();
        let (observed, interruption) = tokio::sync::oneshot::channel();
        let (ready, quiescent) = tokio::sync::oneshot::channel();
        reply_controls
            .send(ReplyControl::Hold {
                inbox: inbox.clone(),
                interruption: ExpectedInterruption {
                    stopped: stop_report,
                    observed,
                },
                ready,
            })
            .await
            .unwrap();
        daemon_alive(daemon, quiescent).await.unwrap();
        let (waiting, recipient) = daemon_alive(
            daemon,
            hold_final_ack(&reader, &subjects, inbox.clone(), names),
        )
        .await;
        let stop = nats.stop_with_reply_pending(waiting);
        stopped
            .send(stop)
            .ok()
            .expect("the interrupted attempt is still waiting");
        interrupted = Some((inbox, interruption));
        held_recipient = Some((reader, recipient));
    }
    wait_for(&mut running, || segment.exists()).await;
    let before = std::fs::metadata(&segment).unwrap().len();
    let offline_growth = || std::fs::metadata(&segment).unwrap().len() > before + 500;
    if let Some((_, _, daemon)) = &mut responder {
        wait_for_daemon(&mut running, daemon, offline_growth).await;
    } else {
        wait_for(&mut running, offline_growth).await;
    }
    std::fs::write(spool.join("finished"), b"").unwrap();
    if let Some((_, _, daemon)) = &mut responder {
        wait_for_daemon(&mut running, daemon, || spool.join("paused").exists()).await;
    } else {
        wait_for(&mut running, || spool.join("paused").exists()).await;
    }
    let captured: std::collections::HashSet<_> = captured_records(&spool).into_iter().collect();
    let report = dir.path().join("health.json");
    let backlogged = || {
        std::fs::read(&report)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .is_some_and(|health| {
                health["spools"][0]["unpublished"]["bytes"]
                    .as_u64()
                    .is_some_and(|bytes| bytes > 0)
            })
    };
    if let Some((_, _, daemon)) = &mut responder {
        wait_for_daemon(&mut running, daemon, backlogged).await;
    } else {
        wait_for(&mut running, backlogged).await;
    }
    nats.start().await;
    let (received, _, mut ingress) = match responder {
        Some(responder) => responder,
        None => {
            fake_ingress_controlled(
                &nats.url(),
                &subjects,
                availability,
                Arc::default(),
                None,
                commands.take(),
                None,
            )
            .await
        }
    };
    if let Some((inbox, observed)) = interrupted {
        let (ready, resumed) = tokio::sync::oneshot::channel();
        reply_controls
            .send(ReplyControl::Resume { ready })
            .await
            .unwrap();
        daemon_alive(&mut ingress, resumed).await.unwrap();
        let fresh = async_nats::connect(nats.url()).await.unwrap();
        let names = saved_acks
            .iter()
            .map(|ack| ack.frame.clone())
            .collect::<Vec<_>>();
        let mut recovered = daemon_alive(
            &mut ingress,
            sinex_transport::producer::recorded(
                &fresh,
                &subjects,
                "synthetic",
                &names,
                &[],
                REPLY_IDLE,
            ),
        )
        .await
        .unwrap();
        recovered.sort_by(|a, b| a.frame.cmp(&b.frame));
        saved_acks.sort_by(|a, b| a.frame.cmp(&b.frame));
        assert_eq!(
            serde_json::to_value(recovered).unwrap(),
            serde_json::to_value(saved_acks).unwrap(),
            "a fresh post-restart request reaches the same acknowledgments"
        );
        let stop = daemon_alive(&mut ingress, observed).await.unwrap();
        assert_eq!(stop.waiting.inbox, inbox);
    }
    wait_for_daemon(&mut running, &mut ingress, || {
        std::fs::read(&report)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .is_some_and(|health| {
                health["spools"][0]["unpublished"]["bytes"] == 0
                    && health["spools"][0]["unpublished"]["frames"] == 0
            })
    })
    .await;
    {
        // Check every captured event across both server lifetimes.
        let frames = received.lock().unwrap();
        let events: Vec<_> = frames
            .values()
            .filter_map(|frame| match frame {
                Ingress::Events { events, .. } => Some(events),
                _ => None,
            })
            .flatten()
            .collect();
        let payloads: std::collections::HashSet<_> = events
            .iter()
            .map(|event| event.payload.to_string())
            .collect();
        assert_eq!(payloads.len(), events.len());
        assert_eq!(events.len(), captured.len());
        assert!(!events.is_empty());
        assert!(
            !ingress.is_finished(),
            "the daemon survived its interrupted reply"
        );
    }
    ingress.abort();
    assert!(ingress.await.unwrap_err().is_cancelled());
    drop(held_recipient);
    drop(available);
}

#[devkit::test(multi_thread)]
async fn capture_keeps_writing_when_nats_drops_and_drains_after_restart() {
    capture_recovers_when_nats_returns(false).await;
}

#[devkit::test(multi_thread)]
async fn capture_drains_after_the_first_connection_fails_and_nats_starts() {
    capture_recovers_when_nats_returns(true).await;
}

tokio::task_local! {
    pub(super) static INTERRUPT_BACKUP: Arc<std::sync::atomic::AtomicBool>;
}

#[devkit::test(multi_thread)]
async fn a_refused_declaration_and_interrupted_backup_setup_keep_spooling_and_recover() {
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let client = async_nats::connect(nats.url()).await.unwrap();
    let mut declarations = client
        .subscribe(subjects.connect("synthetic"))
        .await
        .unwrap();
    client.flush().await.unwrap();
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let received = count.clone();
    let mut responder = tokio::spawn(async move {
        while let Some(message) = declarations.next().await {
            received.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            sinex_transport::replies::respond_json(
                &client,
                message.reply.unwrap().to_string(),
                async move {
                    Some(sinex_protocol::ProducerWelcome::Refused {
                        reason: "producer bytes cannot be stored sealed".into(),
                    })
                },
                Duration::from_secs(10),
            )
            .await
            .unwrap();
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let positions = dir.path().join("positions");
    let spool = dir.path().join("spool");
    let (_, binding) = super::binding("hyprland", &spool, "synthetic", Value::Null).unwrap();
    let store = Store::open(&dir.path().join("store")).unwrap();
    let task_positions = positions.clone();
    let url = nats.url().to_owned();
    let interrupted = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let attempt = interrupted.clone();
    let name = binding.name.clone();
    let mut running = Running(tokio::spawn(INTERRUPT_BACKUP.scope(attempt, async move {
        run_bindings(
            Connection {
                clock: NOW,
                url,
                password_file: None,
                subjects,
                producer: "synthetic".into(),
                upload: false,
                ack_wait: sinex_source_core::drivers::producer::ACK_WAIT,
                retry: TEST_RETRY,
            },
            &store,
            &task_positions,
            vec![(&SYNTHETIC, binding)],
            Duration::from_millis(50),
            None,
        )
        .await
    })));
    let report = dir.path().join("health.json");
    wait_for_daemon(&mut running, &mut responder, || {
        std::fs::read(&report)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .is_some_and(|health| {
                health["spools"][0]["state"] == "error: producer bytes cannot be stored sealed"
            })
            && segment_records(&spool, 0)
                .is_ok_and(|records| records.take(10).filter_map(Result::ok).count() == 10)
    })
    .await;
    std::fs::write(spool.join("finished"), b"").unwrap();
    wait_for_daemon(&mut running, &mut responder, || {
        spool.join("paused").exists()
    })
    .await;
    let segment = spool.join("000000000000.stream");
    let captured = captured_records(&spool).len() as u64;
    let bytes = std::fs::metadata(&segment).unwrap().len();
    assert!(captured >= 10);
    wait_for_daemon(&mut running, &mut responder, || {
        let health: Value = serde_json::from_slice(&std::fs::read(&report).unwrap()).unwrap();
        health["spools"][0]["unpublished"]["bytes"] == bytes
    })
    .await;
    assert!(count.load(std::sync::atomic::Ordering::SeqCst) > 1);
    let health: Value = serde_json::from_slice(&std::fs::read(&report).unwrap()).unwrap();
    assert_eq!(
        health["spools"][0]["state"],
        "error: producer bytes cannot be stored sealed"
    );
    assert_eq!(health["spools"][0]["unpublished"]["bytes"], bytes);
    responder.abort();
    assert!(responder.await.unwrap_err().is_cancelled());

    // Only the daemon changes. The first accepted declaration loses its
    // backup subscription during setup. The very same writer must drain.
    let (_available, receiving) = tokio::sync::watch::channel(true);
    let (_, order, mut ingress) = fake_ingress(
        nats.url(),
        &Subjects::new(nats.prefix()),
        receiving,
        Arc::new(tokio::sync::Notify::new()),
    )
    .await;
    wait_for_daemon(&mut running, &mut ingress, || {
        let cursor = Position::load(&positions, &name).unwrap().cursor;
        sinex_source_core::drivers::spool_health::line_offset(&cursor) == bytes
            && std::fs::read(&report)
                .ok()
                .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
                .is_some_and(|health| {
                    health["spools"][0]["state"] == "capturing"
                        && health["spools"][0]["unpublished"]["bytes"] == 0
                        && health["spools"][0]["unpublished"]["frames"] == 0
                })
    })
    .await;
    assert!(!interrupted.load(std::sync::atomic::Ordering::SeqCst));
    {
        let frames = order.lock().unwrap();
        let payloads: Vec<_> = frames
            .iter()
            .filter_map(|frame| match frame {
                Ingress::Events { events, .. } => Some(events),
                _ => None,
            })
            .flatten()
            .map(|event| event.payload.to_string())
            .collect();
        assert_eq!(payloads.len() as u64, captured);
        assert_eq!(
            payloads
                .into_iter()
                .collect::<std::collections::HashSet<_>>()
                .len() as u64,
            captured
        );
    }
    running.0.abort();
    assert!((&mut running.0).await.unwrap_err().is_cancelled());
    ingress.abort();
    assert!(ingress.await.unwrap_err().is_cancelled());
}

#[devkit::test(multi_thread)]
async fn a_configuration_refusal_reconnects_and_recovers_the_saved_batch() {
    let nats = devkit::nats::test_nats().unwrap();
    let subjects = Subjects::new(nats.prefix());
    let connections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (_available, receiving) = tokio::sync::watch::channel(true);
    let (release_events, open) = tokio::sync::watch::channel(false);
    let waiting = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (_, order, mut ingress) = fake_ingress_controlled(
        nats.url(),
        &subjects,
        receiving,
        Arc::new(tokio::sync::Notify::new()),
        Some(connections.clone()),
        None,
        Some(AckCheck {
            open,
            waiting: waiting.clone(),
        }),
    )
    .await;
    let dir = tempfile::tempdir().unwrap();
    let positions = dir.path().join("positions");
    let spool = dir.path().join("spool");
    let (_, binding) = super::binding("hyprland", &spool, "synthetic", Value::Null).unwrap();
    let store = Store::open(&dir.path().join("store")).unwrap();
    let task_positions = positions.clone();
    let url = nats.url().to_owned();
    let task_binding = binding.clone();
    let mut running = Running(tokio::spawn(async move {
        run_bindings(
            Connection {
                clock: NOW,
                url,
                password_file: None,
                subjects,
                producer: "synthetic".into(),
                upload: false,
                ack_wait: sinex_source_core::drivers::producer::ACK_WAIT,
                retry: TEST_RETRY,
            },
            &store,
            &task_positions,
            vec![(&SYNTHETIC, task_binding)],
            Duration::from_millis(50),
            None,
        )
        .await
    }));
    wait_for_daemon(&mut running, &mut ingress, || {
        waiting.load(std::sync::atomic::Ordering::Acquire)
    })
    .await;
    assert_eq!(connections.load(std::sync::atomic::Ordering::SeqCst), 2);
    // A poll can see the empty segment between creation and the first
    // append. It may remember that segment, but no bytes or material.
    let cursor = Position::load(&positions, &binding.name).unwrap().cursor;
    assert!(cursor.is_null() || cursor["segment"] == 0, "{cursor}");
    assert!(cursor["last_material"].is_null(), "{cursor}");
    let offset = || {
        let cursor = Position::load(&positions, &binding.name).unwrap().cursor;
        sinex_source_core::drivers::spool_health::line_offset(&cursor)
    };
    assert_eq!(offset(), 0, "{cursor}");
    assert!(
        !order
            .lock()
            .unwrap()
            .iter()
            .any(|frame| matches!(frame, Ingress::Events { .. }))
    );
    release_events.send(true).unwrap();
    wait_for_daemon(&mut running, &mut ingress, || offset() > 0).await;
    std::fs::write(spool.join("finished"), b"").unwrap();
    wait_for_daemon(&mut running, &mut ingress, || spool.join("paused").exists()).await;
    let segment = spool.join("000000000000.stream");
    let captured = captured_records(&spool).len();
    let captured_bytes = std::fs::metadata(&segment).unwrap().len();
    assert!(captured > 0);
    // A zero health sample can predate capture. First require the saved
    // reading cursor to cover the end of the paused source segment.
    wait_for_daemon(&mut running, &mut ingress, || {
        let cursor = Position::load(&positions, &binding.name).unwrap().cursor;
        cursor["segment"].as_u64() == Some(0)
            && cursor.pointer("/inner/offset").and_then(Value::as_u64) == Some(captured_bytes)
    })
    .await;
    let report = dir.path().join("health.json");
    wait_for_daemon(&mut running, &mut ingress, || {
        std::fs::read(&report)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .is_some_and(|health| {
                health["spools"][0]["unpublished"]["bytes"] == 0
                    && health["spools"][0]["unpublished"]["frames"] == 0
            })
    })
    .await;
    assert_eq!(connections.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(offset(), captured_bytes);
    {
        let frames = order.lock().unwrap();
        assert!(frames.iter().any(|frame| frame.frame().contains("/retry/")));
        assert!(
            frames
                .iter()
                .any(|frame| matches!(frame, Ingress::Events { events, .. } if !events.is_empty()))
        );
        let events: Vec<_> = frames
            .iter()
            .filter_map(|frame| match frame {
                Ingress::Events { events, .. } => Some(events),
                _ => None,
            })
            .flatten()
            .collect();
        assert_eq!(events.len(), captured);
        assert_eq!(
            events
                .iter()
                .map(|event| event.payload.to_string())
                .collect::<std::collections::HashSet<_>>()
                .len(),
            captured
        );
    }
    running.0.abort();
    assert!((&mut running.0).await.unwrap_err().is_cancelled());
    ingress.abort();
    assert!(ingress.await.unwrap_err().is_cancelled());
}

async fn run_bindings(
    connection: Connection,
    store: &Store,
    positions: &Path,
    bindings: Vec<(&'static InputFormat, Binding)>,
    every: Duration,
    until: Option<Instant>,
) -> Result<(), String> {
    run(
        connection,
        store,
        positions,
        &DiscoveryContext::default(),
        false,
        move || {
            Ok(CapturePlan {
                bindings: bindings.clone(),
                ..Default::default()
            })
        },
        every,
        until,
    )
    .await
}

#[devkit::test]
fn a_failed_spool_directory_names_the_binding_and_path() {
    let root = tempfile::tempdir().unwrap();
    let spool = root.path().join("existing-file");
    std::fs::write(&spool, b"synthetic blocker").unwrap();
    let (format, binding) = binding("file-watch", &spool, "fixture", Value::Null).unwrap();
    let name = binding.name.clone();
    let (failed, _failures) = tokio::sync::mpsc::unbounded_channel();
    let error = start(
        NOW,
        format,
        binding,
        &root.path().join("positions"),
        failed,
        &DiscoveryContext::default(),
        TEST_RETRY,
    )
    .err()
    .expect("a file cannot be a spool directory");
    assert!(error.contains(&name), "{error}");
    assert!(error.contains(spool.to_str().unwrap()), "{error}");
    assert_eq!(std::fs::read(spool).unwrap(), b"synthetic blocker");
}

#[devkit::test]
fn discovery_retries_only_the_binding_that_failed_to_start() {
    let root = tempfile::tempdir().unwrap();
    let spool = root.path().join("blocked");
    std::fs::write(&spool, b"synthetic blocker").unwrap();
    let (_, blocked) = binding("hyprland", &spool, "blocked", Value::Null).unwrap();
    let (_, healthy) = binding(
        "hyprland",
        &root.path().join("healthy"),
        "healthy",
        Value::Null,
    )
    .unwrap();
    let (failed, _failures) = tokio::sync::mpsc::unbounded_channel();
    let mut captures = Captures::default();
    let discover = |captures: &mut Captures| {
        extend(
            NOW,
            captures,
            CapturePlan {
                bindings: vec![(&PAUSED, blocked.clone()), (&PAUSED, healthy.clone())],
                ..Default::default()
            },
            &root.path().join("positions"),
            &failed,
            &DiscoveryContext::default(),
            TEST_RETRY,
        )
        .unwrap()
    };
    assert!(discover(&mut captures));
    assert_eq!(captures.lives.len(), 1);
    let original = captures.lives[0].capture.stop.clone();
    let planned = captures.monitored();
    assert_eq!(planned.len(), 2);
    assert_eq!(planned[1].0.name, blocked.name);
    assert!(planned[1].1.lock().unwrap().error.is_some());
    assert!(!discover(&mut captures));
    std::fs::remove_file(&spool).unwrap();
    assert!(discover(&mut captures));
    assert!(captures.inactive.is_empty());
    assert_eq!(captures.lives.len(), 2);
    assert!(!original.stopped());
    drop(captures);
    assert!(original.stopped());
}

#[devkit::test]
fn redeclaration_uses_the_reconfigured_sources_and_privacy_class() {
    let root = tempfile::tempdir().unwrap();
    let context = DiscoveryContext {
        environment: [("SINEX_EXECUTION_CAPTURE".into(), "1".into())].into(),
        ..Default::default()
    };
    let (session, mut integration) = binding(
        "integration-socket",
        &root.path().join("integrations"),
        "fixture",
        serde_json::json!({"socket": root.path().join("scoped.sock")}),
    )
    .unwrap();
    integration.settings.class = Some(sinex_model::Class::Guarded);
    let (other, synthetic) = binding(
        "hyprland",
        &root.path().join("hyprland"),
        "fixture",
        Value::Null,
    )
    .unwrap();
    let positions = root.path().join("positions");
    let (failed, _failures) = tokio::sync::mpsc::unbounded_channel();
    let mut captures = Captures::default();
    assert!(
        extend(
            NOW,
            &mut captures,
            CapturePlan {
                bindings: vec![(session, integration.clone()), (other, synthetic.clone())],
                ..Default::default()
            },
            &positions,
            &failed,
            &context,
            TEST_RETRY,
        )
        .unwrap()
    );
    let hello = |lives: &[Live]| {
        declaration(lives.iter().map(|live| live.source.as_ref()), &context).unwrap()
    };
    assert!(
        hello(&captures.lives)
            .event_types
            .iter()
            .any(|kind| kind.kind.name == "window.focused"
                && kind.recall_class == sinex_model::event_types::RecallClass::State)
    );
    integration.settings.class = Some(sinex_model::Class::Sealed);
    assert!(
        extend(
            NOW,
            &mut captures,
            CapturePlan {
                bindings: vec![(session, integration)],
                exclude: [synthetic.source].into(),
                ..Default::default()
            },
            &positions,
            &failed,
            &context,
            TEST_RETRY,
        )
        .unwrap()
    );
    let updated = hello(&captures.lives);
    assert_eq!(updated.class, sinex_model::Class::Sealed);
    assert_eq!(
        updated
            .event_types
            .iter()
            .map(|entry| entry.kind.name.as_str())
            .collect::<Vec<_>>(),
        ["capture.gap", "command.reported", "terminal.reported"]
    );
}

/// A stream the plan cannot run is marked unable to run from the first plan
/// that says so; the mark follows it into a plan that starts its capture
/// and is dropped when the stream is no longer planned at all.
#[devkit::test]
fn streams_a_plan_cannot_run_are_marked_until_they_run_or_leave_the_plan() {
    use crate::discovery::UnavailableStream;
    use sinex_source_core::drivers::live_stream;
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("hyprland");
    let unavailable = |reason: &str| CapturePlan {
        unavailable: [(
            "desktop.hyprland (hyprland)".to_owned(),
            UnavailableStream {
                report: sinex_protocol::nats::UnavailableStream {
                    format: "hyprland".into(),
                    stream: "hyprland".into(),
                    missing: vec!["hyprland".into()],
                },
                spool: spool.clone(),
                reason: reason.to_owned(),
            },
        )]
        .into(),
        ..Default::default()
    };
    let mut previous = Default::default();
    note_unavailable(
        NOW,
        &unavailable("capture requires hyprland"),
        &mut previous,
    );
    let marked = live_stream::unable();
    assert_eq!(marked.len(), 1);
    assert_eq!(marked[0].0, spool);
    assert_eq!(marked[0].1.reason, "capture requires hyprland");
    let since = marked[0].1.since;
    note_unavailable(
        NOW,
        &unavailable("capture requires hyprland"),
        &mut previous,
    );
    assert_eq!(
        live_stream::unable()[0].1.since,
        since,
        "the first time stays"
    );

    // The stream is planned: the mark waits for its capture's first record.
    let planned = CapturePlan {
        bindings: vec![super::binding("hyprland", &spool, "synthetic", Value::Null).unwrap()],
        ..Default::default()
    };
    note_unavailable(NOW, &planned, &mut previous);
    let marked = live_stream::unable();
    assert_eq!(marked[0].1.since, since);
    assert_eq!(
        marked[0].1.reason,
        "capture requires hyprland; its capture has started and delivered no record yet"
    );
    assert!(previous.is_empty());

    // Unavailable again, then gone from the plan (excluded): nothing to report.
    note_unavailable(
        NOW,
        &unavailable("capture requires hyprland"),
        &mut previous,
    );
    note_unavailable(NOW, &CapturePlan::default(), &mut previous);
    assert_eq!(live_stream::unable(), []);
}

#[devkit::test]
fn a_refused_capture_leaves_the_writers_watch_mark_in_place() {
    use sinex_source_core::drivers::live_stream::{Rotation, SpoolWriter};
    use std::os::unix::fs::MetadataExt;
    let spool = tempfile::tempdir().unwrap();
    let (_, input) = binding("journald", spool.path(), "host", Value::Null).unwrap();
    let mut writer = SpoolWriter::open_unwatched(NOW, spool.path(), Rotation::default()).unwrap();
    writer.watching().unwrap();
    let mark = spool.path().join("unable.json");
    let inode = mark.metadata().unwrap().ino();
    let error = capture_once(
        CaptureMode::Supervised,
        false,
        |input, _, _| {
            SpoolWriter::open(NOW, &input.input, Rotation::default())
                .map(|_| 0)
                .map_err(|e| e.to_string())
        },
        &input,
        &DiscoveryContext::default(),
        &CaptureStop::new(NOW, None),
    )
    .unwrap_err();
    assert!(error.contains("another writer or drain"), "{error}");
    assert_eq!(mark.metadata().unwrap().ino(), inode);
}

#[devkit::test]
fn consecutive_finite_captures_do_not_report_an_outage() {
    use sinex_source_core::drivers::live_stream::{Rotation, SpoolWriter, segments};
    let spool = tempfile::tempdir().unwrap();
    let (_, input) = binding(
        "journald",
        spool.path(),
        "host",
        serde_json::json!({"follow":false}),
    )
    .unwrap();
    for _ in 0..2 {
        let count = capture_once(
            CaptureMode::Standalone,
            true,
            |input, _, _| {
                let mut writer = SpoolWriter::open(NOW, &input.input, Rotation::default())
                    .map_err(|e| e.to_string())?;
                writer
                    .append(sinex_model::Timestamp::now(), b"finite")
                    .and_then(|()| writer.sync())
                    .map_err(|e| e.to_string())?;
                Ok(1)
            },
            &input,
            &DiscoveryContext::default(),
            &CaptureStop::new(NOW, None),
        )
        .unwrap();
        assert_eq!(count, 1);
    }
    let indices = segments(spool.path()).unwrap();
    assert_eq!(indices.len(), 2);
    for index in indices {
        let mut records = segment_records(spool.path(), index).unwrap();
        assert_eq!(records.next().unwrap().unwrap().bytes, b"finite");
        assert!(records.next().is_none());
    }
}

/// The gaps in `spool`, as start, end and reason.
fn spooled_gaps(
    spool: &std::path::Path,
) -> Vec<(sinex_model::Timestamp, sinex_model::Timestamp, String)> {
    use sinex_source_core::drivers::live_stream::{segments, spooled_gap};
    segments(spool)
        .unwrap()
        .into_iter()
        .map(|index| spool.join(format!("{index:012}.ndjson")))
        .filter(|path| path.try_exists().unwrap())
        .flat_map(|path| {
            let text = std::fs::read(path).unwrap();
            text.split(|b| *b == b'\n')
                .filter_map(|line| spooled_gap(line, "example.stream"))
                .map(|gap| {
                    let gap = gap.unwrap();
                    (gap.start.unwrap(), gap.end.unwrap(), gap.reason)
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

/// File watch between a clean stop and the moment it watches again: a file
/// written then is in no record, and the gap covers it although nothing
/// happens afterwards.
#[devkit::test]
fn a_file_change_while_file_watch_was_stopped_lies_in_its_gap() {
    use sinex_model::Timestamp;
    let dir = tempfile::tempdir().unwrap();
    let (watched, spool) = (dir.path().join("watched"), dir.path().join("spool"));
    std::fs::create_dir_all(&watched).unwrap();
    std::fs::create_dir_all(&spool).unwrap();
    let (format, binding) = binding(
        "file-watch",
        &spool,
        "host",
        serde_json::json!({"roots": [watched]}),
    )
    .unwrap();
    assert!(!format.catches_up);
    let watch_once = |during: &dyn Fn()| {
        let stop = Arc::new(CaptureStop::new(NOW, None));
        let (task_stop, task_binding) = (stop.clone(), binding.clone());
        let capture = std::thread::spawn(move || {
            capture_once(
                CaptureMode::Supervised,
                format.catches_up,
                format.capture.unwrap(),
                &task_binding,
                &DiscoveryContext::default(),
                &task_stop,
            )
        });
        let mark = spool.join("unable.json");
        let limit = Instant::now() + Duration::from_secs(20);
        while !std::fs::read_to_string(&mark).is_ok_and(|text| text.contains("interrupted")) {
            assert!(Instant::now() < limit, "file watch did not start");
            std::thread::sleep(Duration::from_millis(5));
        }
        during();
        let before = Timestamp::now();
        stop.stop();
        let after = Timestamp::now();
        capture.join().unwrap().unwrap();
        (before, after)
    };
    let (before_stop, after_stop) = watch_once(&|| ());
    assert_eq!(spooled_gaps(&spool), []);
    std::fs::write(watched.join("missed"), b"x").unwrap();
    let missed = Timestamp::now();
    watch_once(&|| ());
    let gaps = spooled_gaps(&spool);
    assert_eq!(gaps.len(), 1);
    let (start, end, reason) = &gaps[0];
    assert!(before_stop <= *start && *start <= after_stop);
    assert!(missed <= *end);
    assert_eq!(reason, "not_running");
}

/// Only a capture that reads on from where it stopped may leave no gap.
#[devkit::test]
fn the_journal_alone_catches_up_after_a_stop() {
    let catching_up: Vec<_> = sources::formats()
        .iter()
        .filter(|format| format.capture.is_some() && format.catches_up)
        .map(|format| format.name)
        .collect();
    assert_eq!(catching_up, ["journald"]);
}
