//! One lost broker command or one failed transaction at a time, while the
//! daemon stays up: each frame still ends with one outcome.
use super::*;
use sinex_transport::producer::submit_frame;
use std::net::SocketAddr;
use std::sync::Mutex;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

/// The next command whose subject starts with `subject` ends its connection.
#[derive(Clone, Debug)]
struct Cut {
    subject: String,
    /// Whether the broker still receives the command, so only what follows it
    /// is lost.
    delivered: bool,
}

/// A NATS connection that a test can end at a chosen command.
struct Link {
    address: SocketAddr,
    armed: Arc<Mutex<Option<Cut>>>,
    /// Ends every open connection.
    reset: watch::Sender<()>,
}

impl Link {
    async fn to(url: &str) -> Self {
        let broker = url.strip_prefix("nats://").unwrap_or(url).to_owned();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let link = Self {
            address: listener.local_addr().unwrap(),
            armed: Arc::default(),
            reset: watch::channel(()).0,
        };
        let (armed, reset) = (link.armed.clone(), link.reset.clone());
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let broker = TcpStream::connect(&broker).await.unwrap();
                let armed = armed.clone();
                let mut reset = reset.subscribe();
                tokio::spawn(async move {
                    let (from_client, mut to_client) = client.into_split();
                    let (mut from_broker, to_broker) = broker.into_split();
                    // Whichever ends first drops both sockets.
                    tokio::select! {
                        _ = tokio::io::copy(&mut from_broker, &mut to_client) => {}
                        _ = commands(BufReader::new(from_client), to_broker, &armed) => {}
                        _ = reset.changed() => {}
                    }
                });
            }
        });
        link
    }

    async fn client(&self) -> async_nats::Client {
        // A server the broker names would be reached around this link.
        async_nats::ConnectOptions::new()
            .ignore_discovered_servers()
            .connect(format!("nats://{}", self.address))
            .await
            .unwrap()
    }

    fn cut_at(&self, subject: &str, delivered: bool) {
        *self.armed.lock().unwrap() = Some(Cut {
            subject: subject.into(),
            delivered,
        });
    }
}

/// Forward the client's commands until the armed one.
async fn commands(
    mut from: impl AsyncBufReadExt + Unpin,
    mut to: impl AsyncWriteExt + Unpin,
    armed: &Mutex<Option<Cut>>,
) -> std::io::Result<()> {
    loop {
        let mut command = Vec::new();
        if from.read_until(b'\n', &mut command).await? == 0 {
            return Ok(());
        }
        let line = String::from_utf8_lossy(&command).into_owned();
        let words: Vec<&str> = line.split_whitespace().collect();
        let mut cut = None;
        if let ["PUB" | "HPUB", subject, .., size] = words.as_slice() {
            let start = command.len();
            command.resize(start + size.parse::<usize>().unwrap() + 2, 0);
            from.read_exact(&mut command[start..]).await?;
            cut = armed
                .lock()
                .unwrap()
                .take_if(|cut| subject.starts_with(&cut.subject));
        }
        if cut.as_ref().is_none_or(|cut| cut.delivered) {
            to.write_all(&command).await?;
        }
        if cut.is_some() {
            return Ok(());
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    /// The producer's publish of a frame.
    Publish { delivered: bool },
    /// The daemon's hint that a frame was recorded.
    Hint,
    /// The daemon's acknowledgment to the broker.
    Acknowledge { delivered: bool },
    /// The daemon's request for more frames, after another lost connection.
    Fetch,
    /// The transaction that admits a frame.
    Transaction,
}

struct Producer {
    link: Link,
    client: async_nats::Client,
    acks: async_nats::Subscriber,
}

impl Producer {
    /// Send `frame` until its recorded outcome is known, as a producer does.
    async fn send(&mut self, h: &Harness, frame: &Ingress) -> Acknowledgment {
        let mut last = None;
        for _ in 0..20 {
            match submit_frame(
                &self.client,
                &h.subjects,
                "kitty",
                &mut self.acks,
                frame,
                Duration::from_secs(5),
            )
            .await
            {
                Ok(ack) => return ack,
                Err(error) => last = Some(error),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{} has no outcome: {last:?}", frame.frame());
    }
}

/// Wait until the broker holds no frame and awaits no acknowledgment.
async fn settled(h: &Harness) {
    let js = jetstream::new(h.client.clone());
    let mut stream = js.get_stream(h.subjects.ingress_stream()).await.unwrap();
    let mut consumer: consumer::PullConsumer = stream.get_consumer(DURABLE).await.unwrap();
    for _ in 0..600 {
        let messages = stream.info().await.unwrap().state.messages;
        let unacknowledged = consumer.info().await.unwrap().num_ack_pending;
        if (messages, unacknowledged) == (0, 0) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("a frame stayed on the ingress stream");
}

#[devkit::test]
async fn one_lost_command_or_failed_transaction_leaves_each_frame_one_outcome(
    db: devkit::pg::TestDatabase,
) {
    let nats = devkit::nats::test_nats().unwrap();
    let daemon = Link::to(nats.url()).await;
    let h = Harness::launch(db, Default::default(), nats, Some(daemon.client().await)).await;
    let link = Link::to(h.nats.url()).await;
    let client = link.client().await;
    let acks = client.subscribe(h.subjects.ack("kitty")).await.unwrap();
    client.flush().await.unwrap();
    let mut producer = Producer { link, client, acks };

    // A lost acknowledgment is delivered again after this wait; the
    // configured minute would only make the test slower.
    let js = jetstream::new(h.client.clone());
    let stream = js.get_stream(h.subjects.ingress_stream()).await.unwrap();
    let consumer: consumer::PullConsumer = stream.get_consumer(DURABLE).await.unwrap();
    stream
        .update_consumer(consumer::pull::Config {
            durable_name: Some(DURABLE.into()),
            ack_policy: consumer::AckPolicy::Explicit,
            ack_wait: Duration::from_secs(1),
            max_deliver: consumer.cached_info().config.max_deliver,
            ..Default::default()
        })
        .await
        .unwrap();
    // The counter survives the rollback it causes, so one attempt fails.
    let mut conn = PgConnection::connect(&h.url).await.unwrap();
    sqlx::raw_sql(
        "CREATE SEQUENCE test_frame_attempt;
         SELECT nextval('test_frame_attempt');
         CREATE FUNCTION test_frame_write() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF nextval('test_frame_attempt') = 1 THEN
                 RAISE EXCEPTION 'synthetic conflict' USING ERRCODE = '40001';
             END IF;
             RETURN NEW;
         END $$;
         CREATE TRIGGER test_frame_write BEFORE INSERT ON core.ingress_frames
         FOR EACH ROW EXECUTE FUNCTION test_frame_write();",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    let faults = [
        Fault::Publish { delivered: false },
        Fault::Publish { delivered: true },
        Fault::Hint,
        Fault::Acknowledge { delivered: false },
        Fault::Acknowledge { delivered: true },
        Fault::Fetch,
        Fault::Transaction,
    ];
    for (case, fault) in faults.into_iter().enumerate() {
        let bytes = format!(": {}:0;case {case}\n", 1_760_788_800 + case);
        let (material, first) = h.material_frame(&format!("material-{case}"), bytes.as_bytes());
        let Ingress::Material {
            material: described,
            ..
        } = &first
        else {
            unreachable!()
        };
        frame_bytes::write(
            &h.store_dir,
            "kitty",
            first.frame(),
            &described.blob,
            bytes.len() as u64,
            bytes.as_bytes(),
        )
        .unwrap();
        let second = Ingress::Events {
            source: Some(test_source("kitty")),
            frame: format!("events-{case}"),
            events: vec![
                imported(material, 0, &format!("case {case}")),
                imported(material, 1, &format!("case {case} again")),
            ],
            failures: vec![],
        };
        for frame in [&first, &second] {
            let (ack, ingress) = (h.subjects.ack("kitty"), h.subjects.ingress("kitty"));
            match fault {
                Fault::Publish { delivered } => producer.link.cut_at(&ingress, delivered),
                Fault::Hint => daemon.cut_at(&ack, false),
                Fault::Acknowledge { delivered } => daemon.cut_at("$JS.ACK.", delivered),
                Fault::Fetch => {
                    daemon.cut_at("$JS.API.CONSUMER.MSG.NEXT.", false);
                    daemon.reset.send_replace(());
                }
                Fault::Transaction => {
                    sqlx::query("SELECT setval('test_frame_attempt', 1, false)")
                        .execute(&mut conn)
                        .await
                        .unwrap();
                }
            }
            let ack = producer.send(&h, frame).await;
            assert_eq!(ack.refusal(), None, "{fault:?}: {ack:?}");
            settled(&h).await;
            let unused = [&producer.link, &daemon]
                .into_iter()
                .any(|link| link.armed.lock().unwrap().is_some());
            assert!(!unused, "{fault:?} never happened to {}", frame.frame());
            assert_eq!(producer.send(&h, frame).await, ack, "{fault:?}");
        }
        if fault == Fault::Transaction {
            let attempts = h.count("SELECT last_value FROM test_frame_attempt").await;
            assert_eq!(attempts, 2, "the failed transaction ran once more");
        }
        for (what, sql) in [
            (
                "frames",
                format!(
                    "SELECT count(*) FROM core.ingress_frames
                     WHERE frame IN ('material-{case}', 'events-{case}')"
                ),
            ),
            (
                "events",
                format!(
                    "SELECT count(*) FROM core.events
                     WHERE payload->>'command' IN ('case {case}', 'case {case} again')"
                ),
            ),
        ] {
            assert_eq!(h.count(&sql).await, 2, "{what} after {fault:?}");
        }
        let stored = h
            .blobs
            .locate(&mut h.reads.acquire().await.unwrap(), &described.blob)
            .await
            .unwrap();
        assert_eq!(
            h.blobs.read(&stored).unwrap(),
            bytes.as_bytes(),
            "{fault:?}"
        );
    }
    // Nothing else was admitted on the way.
    assert_eq!(h.count("SELECT count(*) FROM core.events").await, 14);
    assert_eq!(h.count("SELECT count(*) FROM raw.materials").await, 7);
}
