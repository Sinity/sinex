//! An MCP server the daemon refuses by protocol (one an agent session
//! started before an activation) relaunches as the installed `sinexctl`
//! inside its client's session, in the default text format.
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Stdio};

type Request = (Vec<(String, String)>, Value);

/// One HTTP request: its headers, lowercased, and its JSON body.
fn request(stream: &mut TcpStream) -> Request {
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(20)))
        .unwrap();
    let mut reader = BufReader::new(stream);
    let mut headers = Vec::new();
    let mut length = 0;
    loop {
        let mut line = String::new();
        assert_ne!(
            reader.read_line(&mut line).unwrap(),
            0,
            "request ended early"
        );
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            let (name, value) = (name.to_ascii_lowercase(), value.trim().to_owned());
            if name == "content-length" {
                length = value.parse().unwrap();
            }
            headers.push((name, value));
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    (headers, serde_json::from_slice(&body).unwrap())
}

/// A daemon stand-in answering each connection with the next of `answers`.
fn daemon(answers: Vec<(u16, Value)>) -> (String, std::thread::JoinHandle<Vec<Request>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let mut requests = Vec::new();
        for (status, body) in answers {
            let (mut stream, _) = listener.accept().unwrap();
            requests.push(request(&mut stream));
            let body = body.to_string();
            write!(
                stream,
                "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
        requests
    });
    (endpoint, server)
}

/// The daemon's refusal of another protocol, as `/v1/rows` answers it.
fn refusal() -> (u16, Value) {
    let failure = command_surface::Failure::new(
        command_surface::FailureKind::NotRunning,
        "this client (build old) speaks another protocol than the daemon (build new)",
    )
    .with_code("daemon_protocol_mismatch");
    (
        503,
        serde_json::to_value(command_surface::Answer::<Value>::error(failure)).unwrap(),
    )
}

fn rows() -> (u16, Value) {
    (
        200,
        json!({"outcome": "ok", "value": {
            "population": {
                "table": "events", "query": "events", "read_as": "events",
                "rows": [{"id": "synthetic-row"}], "columns": ["id"], "total": 1,
                "resolved": {"now": "2026-09-15T00:00:00Z", "zone": "UTC", "day_start": "00:00", "commit_seq": 1},
                "page": {"size": 1, "cursor": null},
            },
            "references": [], "steps": [],
        }}),
    )
}

/// `sinexctl mcp` against `endpoint`, with the installed program (this
/// build) on its `PATH`.
struct Server {
    child: std::process::Child,
    input: std::process::ChildStdin,
    output: BufReader<std::process::ChildStdout>,
    _installed: tempfile::TempDir,
}

impl Server {
    fn start(endpoint: &str) -> Self {
        let installed = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(
            env!("CARGO_BIN_EXE_sinexctl"),
            installed.path().join("sinexctl"),
        )
        .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_sinexctl"))
            .args(["--endpoint", endpoint, "--token-file", "/dev/null", "mcp"])
            .env("PATH", installed.path())
            .env_remove("SINEX_MCP_COMMAND")
            .env_remove("SINEX_MCP_HANDOVER")
            .env_remove("SINEX_MCP_RELAUNCHED")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let input = child.stdin.take().unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        Self {
            child,
            input,
            output,
            _installed: installed,
        }
    }

    fn send(&mut self, message: Value) {
        writeln!(self.input, "{message}").unwrap();
        self.input.flush().unwrap();
    }

    /// Every message up to and including the reply to `id`.
    fn until(&mut self, id: u64) -> Vec<Value> {
        let mut messages = Vec::new();
        loop {
            let mut line = String::new();
            assert_ne!(
                self.output.read_line(&mut line).unwrap(),
                0,
                "MCP server closed"
            );
            let message: Value = serde_json::from_str(&line).unwrap();
            let done = message["id"] == id;
            messages.push(message);
            if done {
                return messages;
            }
        }
    }

    /// Initializes the session and reads rows in the default text format.
    fn read_rows(&mut self) -> Vec<Value> {
        self.send(
            json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "relaunch-test", "version": "0"},
            }}),
        );
        self.until(1);
        self.send(json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
        self.send(json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {
            "name": "sinex_read",
            "arguments": {"arguments": {"selection": "events", "page_size": 1}, "deadline": null},
        }}));
        self.until(2)
    }

    fn relaunched(&self) -> bool {
        std::fs::read(format!("/proc/{}/environ", self.child.id()))
            .unwrap()
            .split(|byte| *byte == 0)
            .any(|variable| variable.starts_with(b"SINEX_MCP_RELAUNCHED="))
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // Drop must still reap a fixture that exited before kill.
        if let Err(e) = self.child.kill() {
            eprintln!("could not stop relaunch fixture: {e}");
        }
        if let Err(e) = self.child.wait() {
            eprintln!("could not reap relaunch fixture: {e}");
        }
    }
}

#[devkit::test]
fn a_server_refused_by_protocol_relaunches_and_answers_once_in_text() {
    let (endpoint, daemon) = daemon(vec![refusal(), rows()]);
    let mut server = Server::start(&endpoint);
    let pid = server.child.id();
    let messages = server.read_rows();
    let replies: Vec<_> = messages.iter().filter(|m| m["id"] == 2).collect();
    assert_eq!(replies.len(), 1, "{messages:#?}");
    let result = &replies[0]["result"];
    assert_eq!(result["isError"], false, "{result}");
    assert!(result.get("structuredContent").is_none(), "{result}");
    let text = result["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("synthetic-row"), "{text}");
    assert!(
        messages
            .iter()
            .any(|m| m["method"] == "notifications/tools/list_changed"),
        "{messages:#?}"
    );
    // The same process, now the installed program.
    assert_eq!(server.child.id(), pid);
    assert!(server.relaunched());
    let requests = daemon.join().unwrap();
    assert_eq!(requests.len(), 2);
    // The handed-over request is the client's, unchanged.
    assert_eq!(requests[0].1, requests[1].1);
}

#[devkit::test]
fn a_relaunched_server_still_refused_says_the_daemon_is_not_installed() {
    let (endpoint, daemon) = daemon(vec![refusal(), refusal()]);
    let mut server = Server::start(&endpoint);
    let messages = server.read_rows();
    let reply = messages.iter().find(|m| m["id"] == 2).unwrap();
    assert_eq!(reply["result"]["isError"], true, "{reply}");
    let text = reply["result"]["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("daemon_not_installed"), "{text}");
    assert!(text.contains("build old"), "{text}");
    assert!(server.relaunched());
    assert_eq!(daemon.join().unwrap().len(), 2);
}

#[devkit::test]
fn sinexctl_names_its_protocol_in_each_request() {
    let (endpoint, daemon) = daemon(vec![rows()]);
    let mut server = Server::start(&endpoint);
    server.read_rows();
    let requests = daemon.join().unwrap();
    let header = |name: &str| {
        requests[0]
            .0
            .iter()
            .find(|(header, _)| header == name)
            .map(|(_, value)| value.clone())
    };
    assert_eq!(
        header(sinex_commands::PROTOCOL_HEADER).as_deref(),
        Some(sinex_commands::protocol_identity())
    );
    assert!(header(sinex_commands::BUILD_HEADER).is_some());
}
