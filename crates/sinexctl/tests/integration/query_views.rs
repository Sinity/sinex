//! Query views page through the public CLI and HTTP request protocol.
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::Command;

pub(super) fn request(stream: &mut TcpStream) -> (String, Value) {
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .unwrap();
    let mut bytes = Vec::new();
    let (end, length) = loop {
        let mut chunk = [0; 4096];
        let count = stream.read(&mut chunk).unwrap();
        assert_ne!(count, 0, "request ended before its headers");
        bytes.extend_from_slice(&chunk[..count]);
        if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            let headers = String::from_utf8_lossy(&bytes[..end]).to_ascii_lowercase();
            let length = headers
                .lines()
                .find_map(|line| line.strip_prefix("content-length:").map(str::trim))
                .unwrap()
                .parse::<usize>()
                .unwrap();
            break (end + 4, length);
        }
    };
    while bytes.len() < end + length {
        let mut chunk = [0; 4096];
        let count = stream.read(&mut chunk).unwrap();
        assert_ne!(count, 0, "request ended before its body");
        bytes.extend_from_slice(&chunk[..count]);
    }
    let path = String::from_utf8_lossy(&bytes[..end])
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .to_owned();
    (
        path,
        serde_json::from_slice(&bytes[end..end + length]).unwrap(),
    )
}

/// Answer one request with `result` and return what `sinexctl` printed.
fn answered(args: &[&str], result: Value) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        request(&mut stream);
        let body = json!({"outcome":"ok","value":result}).to_string();
        write!(stream,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
    });
    let output = Command::new(env!("CARGO_BIN_EXE_sinexctl"))
        .args(["--endpoint", &endpoint, "--token-file", "/dev/null"])
        .args(args)
        .output()
        .unwrap();
    server.join().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[devkit::test]
fn rendered_answers_print_their_text_once_unless_json_is_asked() {
    let brief = json!({"text":"# Brief for 2026-09-14\n- synthetic finding\n","context_pack":"sinex:ev/synthetic","presentation":{
        "context":{"title":"Brief for 2026-09-14","evaluated_at":"2026-09-14T08:00:00Z","as_of":7,"day_setting":"04:00 UTC"},
        "sections":[{"title":"Data quality","findings":[]}],
        "markdown":"# Brief for 2026-09-14\n- synthetic finding\n"}});
    assert_eq!(
        answered(&["brief"], brief.clone()),
        "# Brief for 2026-09-14\n- synthetic finding\n"
    );
    let printed: Value =
        serde_json::from_str(&answered(&["--json", "brief"], brief.clone())).unwrap();
    assert_eq!(printed["value"], brief);
    assert_eq!(
        answered(
            &["analysis-why", "git.commits", "2026-09-14"],
            json!({"text":"git.commits on 2026-09-14: recorded"})
        ),
        "git.commits on 2026-09-14: recorded\n"
    );
}

#[devkit::test]
fn answer_times_share_one_labelled_zone() {
    let result = json!({
        "read_as":"events since 2026-09-14 10:00:00+02:00",
        "columns":["when"], "rows":[{"when":"2026-09-14T08:00:00Z"}], "total":1,
        "resolved":{"zone":"Europe/Warsaw"}, "page":{"size":50,"cursor":null}
    });
    let text = answered(&["comparisons"], result.clone());
    assert!(
        text.starts_with("# events since 2026-09-14 10:00:00+02:00\n"),
        "{text}"
    );
    assert_eq!(
        text.matches("2026-09-14 10:00:00+02:00").count(),
        2,
        "{text}"
    );
    assert!(
        text.ends_with("1 of 1 rows; times in Europe/Warsaw\n"),
        "{text}"
    );
    let printed: Value =
        serde_json::from_str(&answered(&["--json", "comparisons"], result.clone())).unwrap();
    assert_eq!(printed["value"], result);
}

#[devkit::test]
fn a_comparison_page_with_an_unknown_total_reports_only_rows_shown() {
    let text = answered(
        &["comparisons"],
        json!({
            "rows":[{"id":7}], "total":null, "page":{"cursor":"7"}
        }),
    );
    assert!(text.contains("1 row shown"), "{text}");
    assert!(!text.contains("1 of 1"), "{text}");
}

#[devkit::test]
fn lists_continue_their_own_command() {
    for args in [
        vec!["comparisons", "--page-size", "1"],
        vec!["backup", "list", "--page-size", "1"],
        vec!["watch", "list", "--page-size", "1"],
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let mut requests = Vec::new();
            for page in 0..2 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut next = request(&mut stream).1;
                requests.push(next.clone());
                let field = if next["operation"] == "backup" {
                    "holds"
                } else {
                    "rows"
                };
                let mut body = json!({"outcome":"ok","value":{
                    "columns":["id"], (field):[{"id":page + 1}], "total":1,
                    "page":{"size":1,"cursor":null}
                }});
                if page == 0 {
                    next["cursor"] = "next".into();
                    body["value"]["page"]["cursor"] = "next".into();
                    body["next"] = json!([{"label":"next page","request":next}]);
                }
                let body = body.to_string();
                write!(stream,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
            }
            requests
        });
        let output = Command::new(env!("CARGO_BIN_EXE_sinexctl"))
            .args([
                "--endpoint",
                &endpoint,
                "--token-file",
                "/dev/null",
                "--all",
                "--json",
            ])
            .args(&args)
            .output()
            .unwrap();
        let requests = server.join().unwrap();
        assert!(output.status.success(), "{output:?}");
        let answer: Value = serde_json::from_slice(&output.stdout).unwrap();
        let field = if args[0] == "backup" { "holds" } else { "rows" };
        assert_eq!(answer["value"][field], json!([{"id":1},{"id":2}]));
        assert_eq!(answer["value"]["total"], 2);
        assert_eq!(requests[1]["operation"], args[0]);
        assert_eq!(requests[1]["cursor"], "next");
        assert_eq!(requests[1]["arguments"]["page_size"], 1);
    }
}

/// Only a command written on this machine can request a local file read.
/// A ready request already contains the wire arguments.
#[devkit::test]
fn ready_requests_do_not_open_local_files() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("synthetic-input");
    std::fs::write(&path, "synthetic contents").unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let mut arguments = vec![];
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().unwrap();
            let (route, call) = request(&mut stream);
            assert_eq!(route, "/v1/unlock");
            arguments.push(call["arguments"]["identity"].clone());
            let body = json!({"outcome":"ok","value":{}}).to_string();
            write!(stream,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
        }
        arguments
    });
    let wire = json!({"operation":"unlock","request_id":"synthetic","arguments":{"identity":path}})
        .to_string();
    for args in [
        ["unlock", path.to_str().unwrap()],
        ["--request", wire.as_str()],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_sinexctl"))
            .args([
                "--endpoint",
                &endpoint,
                "--token-file",
                "/dev/null",
                "--json",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
    }
    assert_eq!(
        server.join().unwrap(),
        [json!("synthetic contents"), json!(path)]
    );
}
