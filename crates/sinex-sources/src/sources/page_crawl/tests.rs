use super::*;

#[devkit::test]
fn urls_split_into_scheme_host_and_path() {
    assert_eq!(
        split("https://user@en.wikipedia.org:443/wiki/X?a=1#frag"),
        Some((
            "https".into(),
            "en.wikipedia.org:443".into(),
            "/wiki/X?a=1".into()
        ))
    );
    assert_eq!(
        split("https://docs.rs"),
        Some(("https".into(), "docs.rs".into(), "/".into()))
    );
    assert_eq!(split("chrome://settings"), None);
}

#[devkit::test]
fn robots_longest_match_wins_and_other_agents_are_ignored() {
    let r = Robots::parse(
        "User-agent: Googlebot\nDisallow: /\n\nUser-agent: *\nDisallow: /private\nAllow: /private/ok\n",
    );
    assert!(r.permits("/wiki"));
    assert!(!r.permits("/private/x"));
    assert!(r.permits("/private/ok/y"));
    assert!(Robots::parse("").permits("/anything"));
}

#[devkit::test]
fn titles_are_read_from_html() {
    assert_eq!(
        title(b"<html><head><TITLE>\n A &amp; B </title></head>"),
        Some("A & B".into())
    );
    assert_eq!(title(b"no title"), None);
}

#[devkit::test]
fn a_new_crawl_starts_its_url_list_again_and_keeps_the_material_sequence() {
    use sinex_source_core::Reader;
    let material = MaterialId::new();
    let previous = Cursor {
        next: 99,
        material: Some(material),
        part_index: 10,
    };
    let mut reader = Crawl::new(
        vec!["file:///first".into(), "file:///second".into()],
        Duration::ZERO,
        "synthetic".into(),
    );
    let acquired = reader
        .poll(
            sinex_model::Timestamp::now,
            &serde_json::to_value(previous).unwrap(),
        )
        .unwrap();
    assert!(acquired.material.is_none());
    let next: Cursor = serde_json::from_value(acquired.cursor_without_material).unwrap();
    assert_eq!(next.next, 2);
    assert_eq!(next.material, Some(material));
    assert_eq!(next.part_index, 10);
}

#[devkit::test]
fn page_title_decodes_numeric_references() {
    assert_eq!(
        title(b"<title>A&#x2019;s &#8212; B</title>"),
        Some("A’s — B".into())
    );
}

/// Serve each connection one response with the next status, counting requests.
fn robots_server(statuses: Vec<u16>) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let host = listener.local_addr().unwrap().to_string();
    let count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let served = count.clone();
    std::thread::spawn(move || {
        for (stream, status) in listener.incoming().zip(statuses) {
            let mut stream = stream.unwrap();
            let mut buffer = [0; 4096];
            assert!(stream.read(&mut buffer).unwrap() > 0);
            served.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let body = "User-agent: *\nDisallow: /private\n";
            write!(
                stream,
                "HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    (host, count)
}

fn crawl() -> Crawl {
    Crawl::new(Vec::new(), Duration::ZERO, "synthetic".into())
}

#[devkit::test]
fn an_unavailable_robots_file_disallows_everything_until_it_is_read() {
    let (host, count) = robots_server(vec![503, 200]);
    let crawl = crawl();
    assert!(crawl.robots("http", &host).is_err());
    // The failure is not remembered: the next look fetches again.
    let rules = crawl.robots("http", &host).unwrap();
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert!(rules.permits("/public"));
    assert!(!rules.permits("/private/x"));
    // A read file is remembered.
    assert!(crawl.robots("http", &host).unwrap().permits("/public"));
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[devkit::test]
fn a_missing_robots_file_permits_everything() {
    let (host, _) = robots_server(vec![404]);
    assert!(crawl().robots("http", &host).unwrap().permits("/private/x"));
}

#[devkit::test]
fn an_unreachable_host_disallows_everything() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let host = listener.local_addr().unwrap().to_string();
    drop(listener);
    assert!(crawl().robots("http", &host).is_err());
}

/// A fixture site: robots.txt disallows `/private`; each `/page` request
/// takes the next scripted response. Records each request's path and time.
#[allow(clippy::type_complexity)]
fn site(responses: Vec<&'static str>) -> (String, std::sync::Arc<Mutex<Vec<(String, Instant)>>>) {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let log = std::sync::Arc::new(Mutex::new(Vec::new()));
    let seen = log.clone();
    std::thread::spawn(move || {
        let mut responses = responses.into_iter();
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut buffer = [0; 4096];
            let n = stream.read(&mut buffer).unwrap_or(0);
            let request = String::from_utf8_lossy(&buffer[..n]).into_owned();
            let path = request.split(' ').nth(1).unwrap_or("").to_owned();
            seen.lock().unwrap().push((path.clone(), Instant::now()));
            let response = if path == "/robots.txt" {
                "HTTP/1.1 200 OK\r\ncontent-length: 33\r\nconnection: close\r\n\r\nUser-agent: *\nDisallow: /private\n"
            } else {
                responses.next().unwrap_or(OK)
            };
            stream.write_all(response.as_bytes()).unwrap();
        }
    });
    (address, log)
}

const OK: &str = "HTTP/1.1 200 OK\r\ncontent-type: text/html\r\ncontent-length: 24\r\nconnection: close\r\n\r\n<title>Synthetic</title>";

/// Poll until the reader has nothing more, parsing each attempt.
fn attempts(reader: &mut Crawl) -> Vec<(PageFetched, usize)> {
    use sinex_source_core::Reader;
    let mut cursor = Value::Null;
    let mut out = Vec::new();
    loop {
        let acquired = reader.poll(sinex_model::Timestamp::now, &cursor).unwrap();
        let Some(material) = acquired.material else {
            return out;
        };
        let manifest = material.manifest.clone();
        let context = RecordContext {
            location: None,
            manifest: &manifest,
            member: None,
        };
        let mut page = PageParser
            .parse(&material.bytes.as_slice(), &context)
            .unwrap();
        out.push((page.remove(0), material.bytes.len()));
        cursor = (material.cursor_at)(material.bytes.len()).unwrap();
    }
}

#[devkit::test]
fn any_visited_host_is_fetched_politely() {
    let (address, log) = site(vec![OK, OK]);
    let mut reader = Crawl::new(
        vec![
            format!("http://{address}/one"),
            format!("http://{address}/private/two"),
            format!("http://{address}/three"),
        ],
        Duration::from_millis(300),
        "synthetic".into(),
    );
    let pages = attempts(&mut reader);
    let outcomes: Vec<_> = pages.iter().map(|(p, _)| p.outcome.as_str()).collect();
    assert_eq!(outcomes, ["complete", "blocked", "complete"]);
    assert_eq!(pages[0].0.title.as_deref(), Some("Synthetic"));
    let log = log.lock().unwrap();
    let paths: Vec<_> = log.iter().map(|(p, _)| p.as_str()).collect();
    assert_eq!(
        paths,
        ["/robots.txt", "/one", "/three"],
        "the blocked page is never requested"
    );
    for pair in log.windows(2) {
        assert!(
            pair[1].1 - pair[0].1 >= Duration::from_millis(250),
            "{pair:?}"
        );
    }
}

#[devkit::test]
fn a_rate_limited_host_is_delayed_and_its_work_completes() {
    let limited =
        "HTTP/1.1 429 Too Many\r\nretry-after: 1\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
    let (address, log) = site(vec![limited, OK]);
    let url = format!("http://{address}/page");
    let mut reader = Crawl::new(vec![url], Duration::ZERO, "synthetic".into());
    let pages = attempts(&mut reader);
    let outcomes: Vec<_> = pages.iter().map(|(p, _)| p.outcome.as_str()).collect();
    assert_eq!(outcomes, ["retry", "complete"], "{:?}", pages[0].0.error);
    assert_eq!(pages[0].0.status, 429);
    let log = log.lock().unwrap();
    assert!(
        log[2].1 - log[1].1 >= Duration::from_millis(900),
        "Retry-After is honoured"
    );
}

#[devkit::test]
fn an_incomplete_body_is_kept_as_partial_and_retried() {
    // The server promises 100 bytes and closes after 10.
    let cut = "HTTP/1.1 200 OK\r\ncontent-type: text/html\r\ncontent-length: 100\r\nconnection: close\r\n\r\n<title>Syn";
    let (address, _) = site(vec![cut, OK]);
    let mut reader = Crawl::new(
        vec![format!("http://{address}/page")],
        Duration::ZERO,
        "synthetic".into(),
    );
    let pages = attempts(&mut reader);
    assert_eq!(pages[0].0.outcome, "incomplete");
    assert_eq!(pages[0].0.status, 200);
    assert_eq!(pages[0].1, 10, "the partial body is retained");
    assert!(pages[0].0.error.is_some());
    assert!(pages[0].0.title.is_none());
    assert_eq!(pages[1].0.outcome, "complete");
    assert_eq!(pages[1].1, 24);
}

#[devkit::test]
fn an_unreadable_robots_file_is_unavailable_not_blocked() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    drop(listener);
    let mut reader = Crawl::new(
        vec![format!("http://{address}/page")],
        Duration::ZERO,
        "synthetic".into(),
    );
    let pages = attempts(&mut reader);
    assert_eq!(pages.len(), 1);
    assert_eq!(pages[0].0.outcome, "unavailable");
    assert!(!settled(&pages[0].0.outcome));
}
