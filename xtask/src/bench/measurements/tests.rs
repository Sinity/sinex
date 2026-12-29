use super::*;

#[devkit::test]
fn nats_is_reaped_when_a_measurement_returns_an_error() {
    let mut child_id = None;
    let measured = (|| -> Result<(), String> {
        let child = Daemon::spawn(
            Command::new("nats-server")
                .args(["-a", "127.0.0.1", "-p", &free_port()?.to_string()])
                .stdout(Stdio::null())
                .stderr(Stdio::null()),
        )
        .map_err(|e| e.to_string())?;
        child_id = Some(child.id());

        Err("measurement failed".into())
    })();
    assert_eq!(measured.unwrap_err(), "measurement failed");
    assert!(!Path::new(&format!("/proc/{}", child_id.unwrap())).exists());
}

#[devkit::test]
fn readiness_waits_for_the_termination_handler() {
    use std::io::{BufRead, Write as _};

    let mut child = Daemon::spawn(Command::new("python3")
        .args([
            "-c",
            "import signal, sys\nsignal.signal(signal.SIGTERM, signal.SIG_DFL)\nprint('starting', flush=True)\nsys.stdin.readline()\nsignal.signal(signal.SIGTERM, lambda *_: sys.exit(0))\nprint('ready', flush=True)\nsignal.pause()\n",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        )
        .unwrap();
    let mut output = std::io::BufReader::new(child.stdout.take().unwrap());
    let status = PathBuf::from(format!("/proc/{}/status", child.id()));
    let mut line = String::new();
    output.read_line(&mut line).unwrap();
    assert_eq!(line, "starting\n");
    assert!(!handles_termination(&fs::read_to_string(&status).unwrap()));
    child
        .stdin
        .as_mut()
        .unwrap()
        .write_all(b"continue\n")
        .unwrap();
    line.clear();
    output.read_line(&mut line).unwrap();
    assert_eq!(line, "ready\n");
    assert!(handles_termination(&fs::read_to_string(&status).unwrap()));
    assert!(
        child
            .stop(Instant::now() + Duration::from_secs(10))
            .unwrap()
            .success()
    );
}

#[devkit::test]
fn query_probes_include_trigram_and_words_only_results() {
    let root = env::temp_dir().join(format!("qp-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    let mut cluster =
        Cluster::start(&root.join("pg"), true, &["shared_buffers=16MB".into()]).unwrap();
    cluster
        .psql(
            "CREATE ROLE sinex_reader; CREATE SCHEMA core;
             CREATE TABLE core.search_text(
               event_id uuid PRIMARY KEY, text text NOT NULL, trigram boolean NOT NULL,
               tsv tsvector GENERATED ALWAYS AS (to_tsvector('simple', text)) STORED
             );
             INSERT INTO core.search_text(event_id,text,trigram) VALUES
               ('00000000-0000-0000-0000-000000000001','echo synthetic 12345',true),
               ('00000000-0000-0000-0000-000000000002','synthetic café record 12345 ',false);
             CREATE VIEW core.visible_search_text AS SELECT * FROM core.search_text;
             GRANT USAGE ON SCHEMA core TO sinex_reader;
             GRANT SELECT ON core.visible_search_text TO sinex_reader;",
        )
        .unwrap();
    let result = query_probes(&cluster, &root).unwrap();
    let observations = result["observations"].as_array().unwrap();
    assert_eq!(observations.len(), 4);
    for observation in observations {
        let expected = if observation["kind"] == "journal" && observation["shape"] == "regex" {
            0
        } else {
            1
        };
        assert_eq!(observation["matches"], json!({"count": expected}));
        assert_eq!(observation["samples"].as_array().unwrap().len(), 3);
    }
    cluster.stop().unwrap();
    fs::remove_dir_all(root).unwrap();
}

#[devkit::test]
fn publisher_completion_waits_for_archive_notices() {
    let root = env::temp_dir().join(format!("pa-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    let mut cluster =
        Cluster::start(&root.join("pg"), true, &["shared_buffers=16MB".into()]).unwrap();
    cluster
        .psql(
            "CREATE SCHEMA core; CREATE SCHEMA audit;
             CREATE TABLE core.source_counts(source text PRIMARY KEY,events bigint NOT NULL);
             CREATE TABLE core.counters(name text PRIMARY KEY,value bigint NOT NULL);
             CREATE TABLE core.consumer_positions(consumer text PRIMARY KEY,commit_seq bigint NOT NULL);
             INSERT INTO core.source_counts VALUES('zsh',8),('source.observation',1);
             INSERT INTO core.counters VALUES('commit_seq',11);
             INSERT INTO core.consumer_positions VALUES('read.search_text',11),('publisher/SYNTHETIC/1',9);",
        )
        .unwrap();
    let positions = consumer_positions(&cluster).unwrap();
    assert_eq!(positions["admitted"], 8);
    assert_eq!(positions["coverage"], 1);
    assert_eq!(positions["search"], positions["final_commit"]);
    assert_eq!(positions["publisher"], 9);
    assert_eq!(caught_up(&positions), (true, false));
    cluster
        .psql("UPDATE core.consumer_positions SET commit_seq=11 WHERE consumer LIKE 'publisher/%'")
        .unwrap();
    assert_eq!(
        caught_up(&consumer_positions(&cluster).unwrap()),
        (true, true)
    );
    cluster.psql("UPDATE core.counters SET value=12; UPDATE core.consumer_positions SET commit_seq=12 WHERE consumer LIKE 'publisher/%'").unwrap();
    assert_eq!(
        caught_up(&consumer_positions(&cluster).unwrap()),
        (false, true)
    );
    cluster
        .psql("DELETE FROM core.consumer_positions WHERE consumer LIKE 'publisher/%'")
        .unwrap();
    assert_eq!(
        caught_up(&consumer_positions(&cluster).unwrap()),
        (false, false)
    );
    cluster.stop().unwrap();
    fs::remove_dir_all(root).unwrap();
}

#[devkit::test]
fn nats_readiness_requires_its_client_listener() {
    use std::io::BufRead as _;

    let monitoring = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let monitoring_port = monitoring.local_addr().unwrap().port();
    let server = std::thread::spawn(move || {
        for _ in 0..2 {
            let (mut stream, _) = monitoring.accept().unwrap();
            let mut request = std::io::BufReader::new(stream.try_clone().unwrap());
            loop {
                let mut line = String::new();
                request.read_line(&mut line).unwrap();
                if line == "\r\n" {
                    break;
                }
            }
            std::io::Write::write_all(
                &mut stream,
                b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\n{}",
            )
            .unwrap();
        }
    });
    assert!(!nats_ready(0, monitoring_port));
    let clients = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    assert!(nats_ready(
        clients.local_addr().unwrap().port(),
        monitoring_port
    ));
    server.join().unwrap();
}

#[devkit::test]
fn equal_piece_counts_cannot_hide_a_lost_piece_and_a_spurious_hit() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = Cluster::start(
        &dir.path().join("pg"),
        true,
        &["shared_buffers=16MB".into()],
    )
    .unwrap();
    cluster
        .psql(
            "CREATE SCHEMA core;
        CREATE TABLE core.events(id integer, event_type text, payload jsonb);
        INSERT INTO core.events VALUES
          (1,'journal.entry',jsonb_build_object('message','')),
          (2,'journal.entry',jsonb_build_object('message',repeat('payload ',4097))),
          (3,'command.imported','{}'),(4,'source.coverage','{}');
        CREATE TABLE core.search_text(event_id integer,part integer);
        INSERT INTO core.search_text VALUES (2,0),(2,1),(3,0);",
        )
        .unwrap();
    let expected = search_population(&cluster).unwrap();
    assert_eq!(expected["ids"], 2);
    assert_eq!(expected["pieces"], 3);
    cluster
        .psql("UPDATE core.search_text SET event_id=1,part=0 WHERE part=1")
        .unwrap();
    let error = search_population(&cluster).unwrap_err();
    assert!(
        error.contains("\"missing\":1") && error.contains("\"extra\":1"),
        "{error}"
    );
    cluster.stop().unwrap();
}

#[devkit::test]
fn digest_follows_input_bytes_at_each_size_across_temporary_roots() {
    let digest = |n, alter| {
        let dir = tempfile::tempdir().unwrap();
        let inputs = Mix::from_weights(n, &[1, 2, 3, 4])
            .unwrap()
            .generate(dir.path())
            .unwrap();
        if alter {
            fs::write(&inputs[0].path, "other command\n").unwrap();
        }
        let mut hash = blake3::Hasher::new();
        for input in inputs {
            hash_input(&mut hash, &input).unwrap();
        }
        hash.finalize()
    };
    for n in [10, 100, 1000] {
        assert_eq!(digest(n, false), digest(n, false));
        assert_ne!(digest(n, false), digest(n, true));
    }
}

#[devkit::test]
fn query_oracle_counts_timed_commands_and_journal_entries_separately() {
    let mut probes = json!({"observations": [
        {"matches":{"count":0}}, {"matches":{"count":2}},
        {"matches":{"count":55}}, {"matches":{"count":0}}
    ]});
    // 120..129, 340..349, 1200..1234. Command 1234 is untimed.
    verify_probes(&probes, 1235, 1235, 1235, true).unwrap();
    probes["observations"][1]["matches"]["count"] = json!(1);
    assert!(verify_probes(&probes, 1235, 1235, 1235, true).is_err());
}

#[devkit::test]
fn an_evicted_prefix_is_neither_a_stalled_publisher_nor_an_extra_ack() {
    let mut report = json!({"account_details":[{"stream_detail":[
        {"name":"OTHER","state":{"messages":25,"last_seq":25}},
        {"name":"BENCH_CONFIRMED","state":{"messages":2,"first_seq":9,"last_seq":10}}
    ]}]});
    assert_eq!(confirmed_stream(&report), Some((10, 2)));
    report["account_details"][0]["stream_detail"][1]["state"]["last_seq"] = Value::Null;
    assert_eq!(confirmed_stream(&report), None);
}
