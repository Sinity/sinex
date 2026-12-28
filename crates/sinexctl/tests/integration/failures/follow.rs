//! A successful HTTP response can still end in a failed subscription.
use command_surface::{Failure, FailureKind};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;

fn follow(response: Vec<u8>, exit: i32) -> Vec<Value> {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut lines = BufReader::new(&stream).lines();
        let request = lines.next().unwrap().unwrap();
        assert!(request.starts_with("GET /v1/follow?"), "{request}");
        while !lines.next().unwrap().unwrap().is_empty() {}
        stream.write_all(&response).unwrap();
    });
    let output = super::sinexctl(
        &endpoint,
        &[
            "--json",
            "events",
            "read",
            "--follow",
            "--after",
            "0",
            "--until-idle",
        ],
    );
    assert_eq!(output.status.code(), Some(exit), "{output:?}");
    server.join().unwrap();
    // Rows occupy one line each, while the final failure can span several.
    serde_json::Deserializer::from_slice(&output.stdout)
        .into_iter::<Value>()
        .collect::<Result<_, _>>()
        .unwrap()
}

// HTTP chunks keep the split deterministic even if TCP coalesces the writes.
fn stream(chunks: &[&[u8]]) -> Vec<u8> {
    let mut response =
        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n"
            .to_vec();
    for chunk in chunks {
        write!(response, "{:x}\r\n", chunk.len()).unwrap();
        response.extend_from_slice(chunk);
        response.extend_from_slice(b"\r\n");
    }
    response.extend_from_slice(b"0\r\n\r\n");
    response
}

const ROW: &[u8] = b"id: 1\ndata: {\"text\":\"first\"}\n\n";
const IDLE: &[u8] = b"event: idle\nid: 1\ndata: 1\n\n";

fn row(position: i64, text: &str) -> Value {
    json!({"change":"event", "position":position, "row":{"text":text}})
}

#[devkit::test]
fn timeout_preserves_rows_and_retryable_failure() {
    let mut failure = Failure::new(FailureKind::Timeout, "read deadline passed")
        .with_code(command_surface::DEADLINE_EXCEEDED);
    failure.retryable = true;
    let error = format!("event: error\ndata: {}\n\n", json!(failure));
    let response = stream(&[
        ROW,
        b"id: 2\ndata: {\"text\":\"second\"}\n\n",
        error.as_bytes(),
    ]);
    assert_eq!(
        follow(response, 7),
        [row(1, "first"), row(2, "second"), json!({"error":failure})]
    );
}

#[devkit::test]
fn idle_completes_the_read() {
    assert_eq!(follow(stream(&[ROW, IDLE]), 0), [row(1, "first")]);
}

#[devkit::test]
fn utf8_split_across_http_chunks_is_preserved() {
    let response = stream(&[b"id: 1\ndata: {\"text\":\"caf\xc3", b"\xa9\"}\n\n", IDLE]);
    assert_eq!(follow(response, 0), [row(1, "café")]);
}

#[devkit::test]
fn eof_without_idle_reports_cancellation() {
    let output = follow(stream(&[ROW]), 7);
    assert_eq!(output.len(), 2);
    assert_eq!(output[0], row(1, "first"));
    assert_eq!(output[1]["error"]["kind"], "cancelled");
}

#[devkit::test]
fn initial_refusal_keeps_the_daemon_failure() {
    let failure = Failure::new(FailureKind::Refused, "read access required");
    let (status, body) = super::failed(&failure);
    let response = format!(
        "HTTP/1.1 {status} Forbidden\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    assert_eq!(follow(response.into_bytes(), 3), [json!({"error":failure})]);
}
