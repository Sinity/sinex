use super::*;

#[devkit::test]
fn allow_list_matches_hosts_and_subdomains_only() {
    let allow = vec!["wikipedia.org".to_owned()];
    assert!(allowed("en.wikipedia.org", &allow));
    assert!(allowed("wikipedia.org", &allow));
    assert!(!allowed("notwikipedia.org", &allow));
    assert!(!allowed("example.com", &allow));
}

#[devkit::test]
fn urls_split_into_scheme_host_and_path() {
    assert_eq!(
        split("https://user@en.wikipedia.org:443/wiki/X?a=1#frag"),
        Some((
            "https".into(),
            "en.wikipedia.org".into(),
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
        vec!["allowed.test".into()],
        Duration::ZERO,
        "synthetic".into(),
    );
    let acquired = reader
        .poll(&serde_json::to_value(previous).unwrap())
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
            let _ = stream.read(&mut buffer);
            served.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let body = "User-agent: *\nDisallow: /private\n";
            let _ = write!(
                stream,
                "HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    (host, count)
}

fn crawl() -> Crawl {
    Crawl::new(Vec::new(), Vec::new(), Duration::ZERO, "synthetic".into())
}

#[devkit::test]
fn an_unavailable_robots_file_disallows_everything_until_it_is_read() {
    let (host, count) = robots_server(vec![503, 200]);
    let crawl = crawl();
    assert!(!crawl.robots("http", &host).permits("/public"));
    // The failure is not remembered: the next look fetches again.
    let rules = crawl.robots("http", &host);
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert!(rules.permits("/public"));
    assert!(!rules.permits("/private/x"));
    // A read file is remembered.
    assert!(crawl.robots("http", &host).permits("/public"));
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[devkit::test]
fn a_missing_robots_file_permits_everything() {
    let (host, _) = robots_server(vec![404]);
    assert!(crawl().robots("http", &host).permits("/private/x"));
}

#[devkit::test]
fn an_unreachable_host_disallows_everything() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let host = listener.local_addr().unwrap().to_string();
    drop(listener);
    assert!(!crawl().robots("http", &host).permits("/public"));
}
