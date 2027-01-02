//! One read contract for every client, through the real CLI, a real MCP
//! client and the real daemon (whose HTTP routes both use) on a staged
//! synthetic history:
//!
//! - a line is one typed request; the daemon resolves its selection once,
//!   so every client gets the same rows, count and grants for it;
//! - a retry with the same request identity returns the committed result and
//!   writes nothing again. Unnamed additions and state changes differ on retry;
//! - a ready continuation repeats only the read, and the printed CLI form
//!   runs verbatim with the original connection, deadline and arguments.
use crate::support::daemon::{Daemon, OPERATOR, READ, client_binary};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::Duration;

/// 2026-09-14T08:00:00Z, the first synthetic command.
const FIRST: i64 = 1_789_372_800;
/// The staged commands' window. Derivations add readings asynchronously,
/// so each recall names the staged kind.
const WINDOW: &str =
    "sinex:window/2026-09-14T07:59:00Z/2026-09-14T08:10:00Z where event_type = command.imported";
const RELATIVE: &str = "last 36500d where event_type = command.imported";

struct World {
    daemon: Daemon,
    cli: PathBuf,
}

impl World {
    async fn start() -> Self {
        let cli = client_binary("sinexctl");
        let mut daemon = Daemon::new(&["sinex.telemetry"]);
        daemon.start().await;
        let world = Self { daemon, cli };
        world.stage(
            "history",
            &[
                (0, "synthetic one"),
                (60, "synthetic two"),
                (120, "synthetic three"),
            ],
        );
        world
    }

    fn socket(&self) -> PathBuf {
        self.daemon.socket()
    }

    fn token(&self, token: &str) -> PathBuf {
        let name = if token == READ { "read" } else { "operator" };
        self.daemon.root().join(format!("tokens/{name}.token"))
    }

    /// Stage zsh history lines, each `seconds` after [`FIRST`].
    fn stage(&self, name: &str, lines: &[(i64, &str)]) {
        let history = self.daemon.root().join(name);
        let text: String = lines
            .iter()
            .map(|(seconds, command)| format!(": {}:0;{command}\n", FIRST + seconds))
            .collect();
        std::fs::write(&history, text).unwrap();
        let staged = self.daemon.call(
            OPERATOR,
            "stage",
            json!({"path":[history],"parser":["zsh"],"follow":true}),
        );
        assert_eq!(staged["result"], "ok", "{staged}");
    }

    fn library_items(&self) -> [String; 2] {
        use sinex_model::event_types::library::{item_id, item_key};
        let root = self.daemon.root().join("media");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("note.txt"), "synthetic note").unwrap();
        std::fs::write(root.join("other.txt"), "another item").unwrap();
        let added = self
            .daemon
            .call(OPERATOR, "library_add", json!({"path":root}));
        ["note.txt", "other.txt"]
            .map(|name| item_id(&item_key("fixture", added["root"].as_str().unwrap(), name)))
    }

    fn cli(&self, token: &str) -> Command {
        let mut command = Command::new(&self.cli);
        command
            .arg("--endpoint")
            .arg(format!("unix:{}", self.socket().display()))
            .arg("--token-file")
            .arg(self.token(token));
        command
    }

    /// The typed JSON answer of one CLI line run without a deadline.
    fn line(&self, token: &str, args: &[&str]) -> Value {
        let output = self
            .cli(token)
            .args(["--json", "--deadline", "none"])
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.code().is_some_and(|code| code <= 1),
            "{args:?}: {output:?}: {}",
            self.daemon.log()
        );
        serde_json::from_slice(&output.stdout)
            .unwrap_or_else(|error| panic!("{args:?}: {error}: {output:?}"))
    }

    /// The structured answers of `sinex_*` tool calls made by one
    /// `sinexctl mcp` server, in order.
    fn mcp(&self, token: &str, calls: &[(&str, Value)]) -> Vec<Value> {
        self.mcp_session(token, |_, call| {
            calls
                .iter()
                .map(|(tool, args)| answer(tool, &call(tool, args)))
                .collect()
        })
    }

    /// Discover first, then let the client choose calls from the listing and the replies.
    fn mcp_session<T>(
        &self,
        token: &str,
        session: impl FnOnce(&[Value], &mut dyn FnMut(&str, &Value) -> Value) -> T,
    ) -> T {
        let mut child = devkit::daemon::Daemon::spawn(
            self.cli(token)
                // Exercise the advertised calls verbatim, independent of runner latency.
                .args(["--deadline", "none", "mcp"])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null()),
        )
        .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut send = |message: Value| {
            writeln!(stdin, "{message}").unwrap();
            stdin.flush().unwrap();
        };
        let mut receive = |id: u64| loop {
            let mut line = String::new();
            assert_ne!(stdout.read_line(&mut line).unwrap(), 0, "MCP server closed");
            let message: Value = serde_json::from_str(&line).unwrap();
            if message["id"] == id {
                break message;
            }
        };
        send(
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
            "protocolVersion":"2025-06-18","capabilities":{},
            "clientInfo":{"name":"moved-reads","version":"0"}}}),
        );
        receive(1);
        send(json!({"jsonrpc":"2.0","method":"notifications/initialized"}));
        send(json!({"jsonrpc":"2.0","id":0,"method":"tools/list"}));
        let listed = receive(0);
        let result = &listed["result"];
        let tools = result["tools"].as_array().unwrap();
        let bytes = |value: &Value| serde_json::to_vec(value).unwrap().len();
        for tool in tools {
            eprintln!(
                "tools/list {} is {} bytes",
                tool["name"].as_str().unwrap(),
                bytes(tool)
            );
        }
        eprintln!("tools/list is {} bytes", bytes(result));
        let mut id = 1;
        session(tools, &mut |tool, arguments| {
            id += 1;
            send(
                json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{
                "name":tool,"arguments":arguments}}),
            );
            receive(id)
        })
    }
}

/// A tool result as the typed answer a CLI line prints: a model reads a
/// success as the value's JSON followed by notes and `next:` requests, so
/// the value and each ready request are read back from that text.
fn answer(tool: &str, reply: &Value) -> Value {
    let result = &reply["result"];
    if let Some(answer) = result.get("structuredContent") {
        assert_eq!(
            result["isError"],
            answer["outcome"] == "error",
            "{tool}: {reply}"
        );
        return answer.clone();
    }
    assert_eq!(result["isError"], false, "{tool}: {reply}");
    let text = result["content"][0]["text"].as_str().unwrap();
    let value = serde_json::Deserializer::from_str(text)
        .into_iter::<Value>()
        .next()
        .unwrap_or_else(|| panic!("{tool}: {reply}"))
        .unwrap();
    let next: Vec<_> = text
        .lines()
        .filter(|line| line.starts_with("next: "))
        .map(|line| {
            let request: Value = serde_json::from_str(&line[line.find('{').unwrap()..]).unwrap();
            json!({"request": request})
        })
        .collect();
    json!({"outcome": "ok", "value": value, "next": next})
}

fn rows(answer: &Value) -> &Value {
    &answer["value"]["population"]["rows"]
}

#[devkit::test]
async fn field_typo_keeps_the_correction_in_both_clients() {
    let world = World::start().await;
    let input = "events where event_typ = command.executed | limit 1";
    let corrected = "events where event_type = command.executed | limit 1";
    let cli = world.cli(READ).arg(input).output().unwrap();
    assert_eq!(cli.status.code(), Some(2));
    assert!(cli.stdout.is_empty());
    let diagnostic = String::from_utf8(cli.stderr).unwrap();
    assert!(
        diagnostic.contains(corrected) && diagnostic.contains("^^^^^^^^^"),
        "{diagnostic}"
    );
    world.mcp_session(READ, |_, call| {
        let reply = call(
            "sinex_read",
            &json!({"format":"json","arguments":{"selection":input}}),
        );
        let result = &reply["result"];
        let text = result["content"][0]["text"].as_str().unwrap();
        eprintln!("MCP field typo: {} bytes", text.len());
        assert!(text.len() < 1024);
        let error = &result["structuredContent"]["error"];
        assert_eq!(error["kind"], "unknown_field");
        assert_eq!(error["candidates"][0], "event_type");
        assert_eq!(error["position"], json!({"offset":13,"length":9}));
        assert_eq!(error["suggestion"]["query"], corrected);
        let valid = call(
            "sinex_read",
            &json!({"format":"json","arguments":{"selection":corrected}}),
        );
        assert_eq!(valid["result"]["isError"], false, "{valid}");
    });
}

#[devkit::test]
async fn every_moved_read_command_has_a_line() {
    let world = World::start().await;
    let saved = world.line(OPERATOR, &["events", "save", "synthetic-events"]);
    assert_eq!(saved["outcome"], "ok", "{saved}");

    let recall = |selection: &str| json!({"format":"json","arguments":{"selection":selection,"page_size":2,"steps":[{"verb":"recall"}]},"deadline":null});
    let read = |reference: &str| json!({"format":"json","arguments":{"selection":reference,"steps":[{"verb":"read"}]},"deadline":null});
    let operation = |name: &str, arguments: Value| json!({"operation":name,"arguments":arguments,"deadline":null});
    // `recall` around a window and `context` as a relative window.
    let window = world.line(READ, &["--page-size", "2", WINDOW, "recall"]);
    let relative = world.line(READ, &["--page-size", "2", RELATIVE, "recall"]);
    let first = rows(&window)[0]["id"].as_str().unwrap().to_owned();
    let reference = format!("sinex:ev/{first}");
    let shown = world.line(READ, &[&reference, "read"]);
    let kinds = world.line(READ, &["help", "kinds", "--page-size", "2"]);
    let fields = world.line(
        READ,
        &["help", "fields", "command.executed", "--page-size", "2"],
    );
    let listed = world.line(READ, &["help", "saved"]);
    let completed = world.line(
        READ,
        &[
            "dev",
            "complete",
            "events where event_type = command.executed AND payload.dur",
        ],
    );
    let coverage = world.line(
        READ,
        &[
            "status",
            "coverage",
            "2026-09-14",
            "2026-09-14",
            "--source",
            "quiet.one",
            "--source",
            "quiet.two",
        ],
    );
    let discovered = world.line(READ, &["status", "discover", "--last-plan"]);
    let answers = world.mcp(
        READ,
        &[
            ("sinex_read", recall(WINDOW)),
            ("sinex_read", recall(RELATIVE)),
            ("sinex_read", read(&reference)),
            ("sinex_read", operation("kinds", json!({"page_size":2}))),
            (
                "sinex_read",
                operation("fields", json!({"kind":"command.executed","page_size":2})),
            ),
            ("sinex_read", operation("saved", json!({}))),
            (
                "sinex_read",
                operation(
                    "complete",
                    json!({"query":"events where event_type = command.executed AND payload.dur"}),
                ),
            ),
            (
                "sinex_read",
                operation("discover", json!({"last_plan":true})),
            ),
            ("sinex_read", operation("coverage", json!({"first":"2026-09-14","last":"2026-09-14","source":["quiet.one","quiet.two"]}))),
        ],
    );

    // Recall lines: the same population page, count and continuation.
    for (cli, mcp) in [(&window, &answers[0]), (&relative, &answers[1])] {
        assert_eq!(cli["outcome"], "ok", "{cli}");
        assert_eq!(rows(cli), rows(mcp), "{cli}\n{mcp}");
        assert_eq!(cli["value"]["population"]["total"], 3, "{cli}");
        assert_eq!(rows(cli).as_array().unwrap().len(), 2);
        assert_eq!(
            cli["next"][0]["request"]["arguments"],
            mcp["next"][0]["request"]["arguments"]
        );
        assert!(cli["value"]["steps"][0]["outcome"]["reply"]["reply"]["text"].is_string());
        assert!(mcp["value"]["steps"][0]["outcome"]["reply"]["reply"]["text"].is_string());
    }
    // `show` is a read of the reference.
    let event = &shown["value"]["steps"][0]["outcome"]["reply"]["reply"][0];
    assert_eq!(event["id"], first, "{shown}");
    assert_eq!(
        event["payload"]["command"],
        rows(&window)[0]["payload"]["command"],
        "{shown}"
    );
    assert_eq!(shown["value"]["steps"], answers[2]["value"]["steps"]);
    // Declared reads: the same value and the same next request.
    for (cli, mcp) in [
        (&kinds, &answers[3]),
        (&fields, &answers[4]),
        (&listed, &answers[5]),
        (&completed, &answers[6]),
        (&discovered, &answers[7]),
        (&coverage, &answers[8]),
    ] {
        assert_eq!(cli["outcome"], "ok", "{cli}");
        assert_eq!(cli["value"], mcp["value"], "{cli}\n{mcp}");
        assert_eq!(
            cli["next"][0]["request"]["arguments"],
            mcp["next"][0]["request"]["arguments"]
        );
    }
    assert_eq!(kinds["value"]["kinds"].as_array().unwrap().len(), 2);
    assert!(kinds["next"][0]["request"]["cursor"].is_string(), "{kinds}");
    assert_eq!(
        fields["value"]["fields"][0]["kind"]["name"],
        "command.executed"
    );
    // The operator's definition is withheld from a read credential.
    assert_eq!(listed["value"]["queries"], json!([]), "{listed}");
    let own = world.line(OPERATOR, &["help", "saved"]);
    assert_eq!(
        own["value"]["queries"][0]["name"], "synthetic-events",
        "{own}"
    );
    assert_eq!(
        completed["value"]["fields"][0]["name"],
        "payload.duration_ns"
    );
    assert!(discovered["value"].get("inputs").is_some(), "{discovered}");

    let facet = &coverage["value"]["coverage"];
    assert_eq!(facet["lower_bound"], true);
    let sources = facet["sources"].as_array().unwrap();
    assert_eq!(sources.len(), 2);
    for (source, name) in sources.iter().zip(["quiet.one", "quiet.two"]) {
        assert_eq!(source["source"], name);
        assert_eq!(source["unknown_hours"], 24);
        assert_eq!(source["empty_hours"], 0);
        assert_eq!(source["covered_fraction"], 0.0);
    }
    let gaps = coverage["value"]["gaps"].as_array().unwrap();
    assert_eq!(gaps.len(), 2);
    for (gap, name) in gaps.iter().zip(["quiet.one", "quiet.two"]) {
        assert_eq!(gap["source"], name);
        assert_eq!(gap["state"], "unknown");
    }

    // `follow` is `read --follow`: a later matching row arrives once.
    let mut follow = devkit::daemon::Daemon::spawn(
        world
            .cli(READ)
            .args([
                "--json",
                "--deadline",
                "none",
                "events where event_type = command.imported",
                "read",
                "--follow",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped()),
    )
    .unwrap();
    let (sender, received) = std::sync::mpsc::channel();
    let stdout = BufReader::new(follow.stdout.take().unwrap());
    std::thread::spawn(move || {
        for line in stdout.lines() {
            if sender.send(line.unwrap()).is_err() {
                break;
            }
        }
    });
    let stderr = BufReader::new(follow.stderr.take().unwrap());
    let (ready, started) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in stderr.lines() {
            // Continue draining stderr after the readiness probe returns to
            // avoid blocking the client on a full pipe.
            ready.send(line.unwrap()).ok();
        }
    });
    // The notice says the stream holds its starting position.
    let notice = started.recv_timeout(Duration::from_secs(30)).unwrap();
    assert!(notice.starts_with("# "), "{notice}");
    world.stage("later", &[(180, "synthetic later")]);
    let row: Value =
        serde_json::from_str(&received.recv_timeout(Duration::from_secs(30)).unwrap()).unwrap();
    // Shell history is guarded, so a read credential sees the row without its
    // command; the later command is the one recorded at its own instant.
    assert_eq!(row["change"], "event", "{row}");
    assert!(
        row["position"]
            .as_i64()
            .is_some_and(|position| position > 0),
        "{row}"
    );
    assert!(row["row"]["payload"].get("command").is_none(), "{row}");
    let when: jiff::Timestamp = row["row"]["when"].as_str().unwrap().parse().unwrap();
    assert_eq!(when.as_second(), FIRST + 180, "{row}");
}

/// Pick a call by operation, step or selection from the examples a client
/// sees at startup. Substitute only the values in our synthetic history.
fn example(description: &str, key: &str) -> Value {
    description
        .lines()
        .filter(|line| line.starts_with('{'))
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|call| {
            call["operation"] == key
                || call["arguments"]["steps"][0]["verb"] == key
                || call["arguments"]["selection"] == key
        })
        .unwrap_or_else(|| panic!("missing {key} example: {description}"))
}

#[devkit::test]
async fn compact_descriptions_support_first_calls_and_one_help_read() {
    let world = World::start().await;
    // Either side of the logical day boundary, one of these is yesterday.
    let now = jiff::Timestamp::now().as_second() - FIRST;
    world.stage(
        "terms",
        &[
            (now - 36 * 3600, "rate limit one"),
            (now - 12 * 3600, "rate limit two"),
        ],
    );
    world.mcp_session(OPERATOR, |tools, call| {
        let mut names: Vec<_> = tools.iter().map(|tool| tool["name"].as_str().unwrap()).collect();
        names.sort_unstable();
        assert_eq!(names, ["sinex_act", "sinex_read", "sinex_write"]);
        let description = |name: &str| {
            tools.iter().find(|tool| tool["name"] == name).unwrap()["description"].as_str().unwrap()
        };
        let read = description("sinex_read");
        let write = description("sinex_write");
        for signature in ["status()", "kinds()", "fields()", "sql(sql)", "library_collection()"] {
            assert!(read.split_ascii_whitespace().any(|s| s == signature), "{signature}: {read}");
        }
        assert!(!read.contains("library_curate"));
        assert!(write.contains("library_curate(writes)"), "{write}");
        let acts = "tag untag reject set note rate collect uncollect move judge \
                    define_scale define_property define_tag relate dismiss withdraw undo";
        for act in acts.split_ascii_whitespace() {
            assert!(write.split(|c: char| !c.is_ascii_alphanumeric() && c != '_').any(|word| word == act), "{act}: {write}");
        }

        // A recall's default rendering is the pack itself.
        let pack = call("sinex_read", &example(read, "recall"));
        assert_eq!(pack["result"]["isError"], false, "{pack}");
        assert!(pack["result"]["content"][0]["text"].as_str().unwrap().contains("rate limit"), "{pack}");

        // All of these calls precede the first help read. Use the advertised
        // signatures directly where the call needs no nested syntax.
        let ask = |call: &mut dyn FnMut(&str, &Value) -> Value, tool: &str, request: Value| {
            let result = answer(tool, &call(tool, &request));
            assert_eq!(result["outcome"], "ok", "{request}: {result}");
            result["value"].clone()
        };
        // A status example defaults to the human report. Ask for the
        // machine answer explicitly before comparing the two projections.
        let mut brief_request = example(read, "status");
        let page = call("sinex_read", &brief_request);
        assert_eq!(page["result"]["isError"], false, "{page}");
        let text = page["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("verdict: "), "{text}");
        assert!(text.lines().all(|line| line.chars().count() <= 80), "{text}");
        assert!(text.split_whitespace().collect::<Vec<_>>().join(" ").contains(sinex_protocol::DATA_NOTICE), "{text}");
        brief_request["format"] = json!("json");
        let full = ask(call, "sinex_read", json!({"operation":"status","arguments":{},"format":"json"}));
        let brief = ask(call, "sinex_read", brief_request);
        assert!(full["consumers"].is_array());
        assert!(brief["verdict"]["state"].is_string() && brief.get("consumers").is_none());
        let window = example(read, "events where event_type = command.imported AND when in last 7d");
        let page = ask(call, "sinex_read", window);
        let topic = ask(call, "sinex_read", example(read, "rate limit"));
        let hits = topic["population"]["rows"].as_array().unwrap();
        let id = page["population"]["rows"].as_array().unwrap().iter()
            .find(|row| hits.iter().any(|hit| hit["id"] == row["id"]))
            .expect("the time window and text search should find the same command")["id"]
            .as_str().unwrap();
        let reference = format!("sinex:ev/{id}");
        let event = call("sinex_read", &example(&read.replace("sinex:ev/ID", &reference), "read"));
        assert_eq!(event["result"]["isError"], false, "{event}");
        let text = event["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text.contains(&reference) && text.contains("command.imported"), "{text}");
        let kinds = ask(call, "sinex_read", json!({"operation":"kinds","arguments":{}}));
        assert!(kinds["kinds"][0]["declaration"].is_object());
        let fields = ask(call, "sinex_read", example(read, "fields"));
        assert_eq!(fields["fields"][0]["kind"]["name"], "command.imported");
        let sql = ask(call, "sinex_read", json!({"operation":"sql","arguments":{"sql":"SELECT 1 AS number"}}));
        assert_eq!(sql["rows"], json!([{"number":1}]));

        let [item, _] = world.library_items();
        let tag = example(&write.replace("item-id", &item), "library_curate");
        let receipt = ask(call, "sinex_write", tag.clone());
        assert_eq!(receipt["written"].as_array().unwrap().len(), 1);
        let shown = world.daemon.call(OPERATOR, "library_item", json!({"item":item}));
        assert_eq!(shown["tags"][0]["tag"], tag["arguments"]["writes"][0]["tag"]);
        assert_eq!(shown["tags"][0]["state"], "applies", "{shown}");
        let saved = ask(call, "sinex_write", example(write, "save"));
        assert!(saved["steps"][0]["outcome"]["reply"]["reply"]["event"].is_string());
        let archived = ask(call, "sinex_write", example(&write.replace("sinex:ev/ID", &reference), "archive"));
        let receipt = &archived["steps"][0]["outcome"]["reply"]["reply"];
        assert_eq!(receipt["cascade"]["archived"]["command.imported"], 1);
        let operation = receipt["operation"].as_str().unwrap();
        let undone = ask(call, "sinex_write", example(&write.replace("op:ID", &format!("op:{operation}")), "undo"));
        assert_eq!(undone["steps"][0]["outcome"]["reply"]["reply"]["cascade"]["restored"]["command.imported"], 1);

        // Follow the correction verbatim, without a second discovery request.
        let refused = call("sinex_write", &json!({"operation":"library_curate","arguments":{},"format":"json"}));
        let failure = answer("sinex_write", &refused);
        assert_eq!(failure["outcome"], "error", "{failure}");
        let hint = failure["error"]["hint"].as_str().unwrap();
        let help: Value = serde_json::from_str(hint.rsplit_once("sinex_read ").unwrap().1).unwrap();
        assert_eq!(help, json!({"operation":"help","arguments":{"operation":"library_curate"}}));
        let reply = call("sinex_read", &help);
        assert_eq!(reply["result"]["isError"], false, "{reply}");
        let guide = reply["result"]["content"][0]["text"].as_str().unwrap();
        assert_eq!(example(guide, "library_curate")["arguments"]["writes"][0]["act"], "tag");
    });
}

/// Compare the application data. The two calls can have distinct request
/// identities, clocks and commit positions while background derivations run.
#[devkit::test]
async fn command_families_share_answers_and_refusals_across_cli_and_mcp() {
    let world = World::start().await;
    let commands = [
        ("sinex_read", "analysis-catalog", json!({}), "metrics"),
        ("sinex_read", "forecast-report", json!({}), "report"),
        ("sinex_read", "library-collection", json!({}), "collections"),
        ("sinex_read", "comparisons", json!({}), "rows"),
        ("sinex_read", "stage-list", json!({}), "stages"),
        (
            "sinex_write",
            "watch list",
            json!({"action":"list"}),
            "rows",
        ),
        (
            "sinex_write",
            "privacy-rules --history",
            json!({"history":true}),
            "rules",
        ),
    ];
    let mut calls: Vec<_> = commands.iter().map(|(tool, line, arguments, _)| {
        let operation = line.split_whitespace().next().unwrap().replace('-', "_");
        (*tool, json!({"operation":operation,"arguments":arguments,"format":"json","deadline":null}))
    }).collect();
    let page = world.line(OPERATOR, &["events where event_type = command.imported"]);
    let reference = format!("sinex:ev/{}", rows(&page)[0]["id"].as_str().unwrap());
    calls.push(("sinex_write", json!({"operation":"same","arguments":{"a":reference,"b":reference},"format":"json","deadline":null})));
    let answers = world.mcp(OPERATOR, &calls);
    for ((_, args, _, field), mcp) in commands.iter().zip(&answers) {
        let line = world.line(OPERATOR, &args.split_whitespace().collect::<Vec<_>>());
        assert_eq!(line["outcome"], "ok", "{args:?}: {line}");
        assert_eq!(mcp["outcome"], "ok", "{args:?}: {mcp}");
        assert!(!line["value"][*field].is_null(), "{args:?}: {line}");
        assert_eq!(line["value"][*field], mcp["value"][*field], "{args:?}");
    }
    let refused = world
        .cli(OPERATOR)
        .args(["--json", "same", &reference, &reference])
        .output()
        .unwrap();
    assert!(!refused.status.success());
    let line: Value = serde_json::from_slice(&refused.stdout).unwrap();
    let mcp = &answers[commands.len()];
    assert_eq!(line["outcome"], "error", "{line}");
    assert_eq!(mcp["outcome"], "error", "{mcp}");
    assert!(
        line["error"]["message"]
            .as_str()
            .unwrap()
            .contains("two different records"),
        "{line}"
    );
    assert_eq!(line["error"]["kind"], mcp["error"]["kind"]);
    assert_eq!(line["error"]["message"], mcp["error"]["message"]);
}

#[devkit::test]
async fn authenticated_save_shares_a_receipt_between_native_and_mcp_clients() {
    let world = World::start().await;
    let request = json!({"operation":"rows","request_id":"shared-save","arguments":{"selection":"events","steps":[{"verb":"save","name":"shared"}]},"deadline":null});
    let native = world.daemon.line(OPERATOR, request.clone());
    let mcp = world.mcp(OPERATOR, &[("sinex_write", request.clone())]);
    assert_eq!(native["outcome"], "ok", "{native}");
    assert_eq!(mcp[0]["outcome"], "ok", "{}", mcp[0]);
    let receipt = &native["value"]["steps"][0]["outcome"]["reply"]["reply"];
    assert!(receipt["material"].is_string(), "{native}");
    assert_eq!(
        receipt,
        &mcp[0]["value"]["steps"][0]["outcome"]["reply"]["reply"]
    );
    let mut spoofed = request;
    spoofed["request_id"] = json!("spoofed-save");
    spoofed["arguments"]["steps"][0]["by"] = json!("someone-else");
    let refused = world.daemon.line(OPERATOR, spoofed);
    assert_eq!(refused["outcome"], "error", "{refused}");
    let saved = world.line(OPERATOR, &["events where event_type = query.saved", "read"]);
    assert_eq!(saved["value"]["population"]["total"], 1, "{saved}");
    assert_eq!(rows(&saved)[0]["id"], receipt["event"]);
    assert_eq!(rows(&saved)[0]["payload"]["by"], "operator", "{saved}");
}

#[devkit::test]
async fn mcp_retry_without_request_id_writes_once() {
    let world = World::start().await;
    let save = json!({"arguments":{"selection":"events","steps":[{"verb":"save","name":"synthetic-retry"}]},"deadline":null});
    // Two servers, as a client that lost the first reply and retried.
    let first = world.mcp(OPERATOR, &[("sinex_write", save.clone())]);
    let retried = world.mcp(OPERATOR, &[("sinex_write", save.clone())]);
    assert_eq!(first[0]["outcome"], "ok", "{}", first[0]);
    let receipt = &first[0]["value"]["steps"][0]["outcome"];
    assert_eq!(receipt["status"], "done", "{}", first[0]);
    assert_eq!(&retried[0]["value"]["steps"][0]["outcome"], receipt);
    let saved = world.line(READ, &["events where event_type = query.saved", "read"]);
    assert_eq!(saved["value"]["population"]["total"], 1, "{saved}");

    // A changed definition and then the original definition are two
    // real edits. Reusing the first receipt here would lose the second.
    let mut edit = save.clone();
    edit["arguments"]["selection"] = json!("events where event_type = command.imported");
    let answers = world.mcp(OPERATOR, &[("sinex_write", edit), ("sinex_write", save)]);
    for answer in &answers {
        let outcome = &answer["value"]["steps"][0]["outcome"];
        assert_eq!(outcome["status"], "done", "{answer}");
        assert_ne!(
            outcome["reply"]["reply"]["event"],
            receipt["reply"]["reply"]["event"]
        );
    }
    let current = world.line(OPERATOR, &["events where event_type = query.saved", "read"]);
    assert_eq!(current["value"]["population"]["total"], 1, "{current}");
    assert_eq!(
        rows(&current)[0]["id"],
        answers[1]["value"]["steps"][0]["outcome"]["reply"]["reply"]["event"]
    );
}

#[devkit::test]
async fn implicit_mcp_note_keeps_its_receipt_across_reconnect() {
    let world = World::start().await;
    let note = json!({"arguments":{"steps":[{"verb":"note","text":"synthetic observation"}]},"format":"json","deadline":null});
    let first = world.mcp(OPERATOR, &[("sinex_act", note.clone())]);
    let again = world.mcp(OPERATOR, &[("sinex_act", note)]);
    assert_eq!(
        first[0]["value"]["steps"][0]["outcome"]["status"], "done",
        "{}",
        first[0]
    );
    assert_eq!(again[0]["value"]["repeat"], true);
    assert_eq!(first[0]["value"]["steps"], again[0]["value"]["steps"]);
    let notes = world.line(
        OPERATOR,
        &["events where event_type = operator.mark", "read"],
    );
    assert_eq!(notes["value"]["population"]["total"], 1, "{notes}");
}

/// Run a printed `next:` line exactly as shown, with this build's client.
fn run_printed(cli: &Path, printed: &str) -> Output {
    let tail = printed
        .split_once(": sinexctl ")
        .unwrap_or_else(|| panic!("{printed}"))
        .1;
    Command::new("sh")
        .args([
            "-c",
            &format!(
                "{} {tail}",
                command_surface::quote_argument(&cli.display().to_string())
            ),
        ])
        .output()
        .unwrap()
}

#[devkit::test]
async fn displayed_next_page_command_reaches_the_next_page() {
    let world = World::start().await;
    for (args, rows_of) in [
        (
            vec!["--deadline", "60000", "--page-size", "1", WINDOW, "recall"],
            &["value", "population", "rows"][..],
        ),
        (
            vec![
                "help",
                "fields",
                "command.executed",
                "--page-size",
                "1",
                "--deadline",
                "60000",
            ],
            &["value", "fields"][..],
        ),
    ] {
        let output = world.cli(READ).args(&args).output().unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        let text = String::from_utf8(output.stdout).unwrap();
        let printed = text
            .lines()
            .find(|line| line.starts_with("next: "))
            .unwrap_or_else(|| panic!("{args:?}: {text}"));
        let first_json = world.cli(READ).arg("--json").args(&args).output().unwrap();
        assert!(first_json.status.success(), "{first_json:?}");
        let first: Value = serde_json::from_slice(&first_json.stdout).unwrap();
        // The printed line names this connection, and its request the
        // original arguments, deadline and the returned cursor.
        assert!(
            printed.contains(&world.socket().display().to_string()),
            "{printed}"
        );
        assert!(
            printed.contains(&world.token(READ).display().to_string()),
            "{printed}"
        );
        let quoted = printed.rsplit_once(" --request ").unwrap().1;
        let decoded = Command::new("sh")
            .args(["-c", &format!("printf '%s' {quoted}")])
            .output()
            .unwrap();
        assert!(decoded.status.success());
        let mut request: Value = serde_json::from_slice(&decoded.stdout).unwrap();
        assert_eq!(request["deadline"], 60000, "{request}");
        assert!(request["cursor"].is_string(), "{request}");
        if args.contains(&"recall") {
            assert_eq!(request["arguments"]["selection"], WINDOW);
            assert_eq!(request["arguments"]["page_size"], 1);
        } else {
            assert_eq!(
                request["arguments"],
                json!({"kind":"command.executed","page_size":1})
            );
        }
        let next = run_printed(&world.cli, printed);
        assert!(next.status.success(), "{printed}: {next:?}");
        if args.contains(&"recall") {
            assert!(text.starts_with("# Recorded context"), "{text}");
            assert!(
                String::from_utf8_lossy(&next.stdout).starts_with("# Recorded context"),
                "{next:?}"
            );
        }
        request["format"] = json!("json");
        let second_json = world
            .cli(READ)
            .arg("--request")
            .arg(request.to_string())
            .output()
            .unwrap();
        assert!(second_json.status.success(), "{second_json:?}");
        let second: Value = serde_json::from_slice(&second_json.stdout).unwrap();
        let pick = |answer: &Value| {
            rows_of
                .iter()
                .fold(answer.clone(), |value, key| value[*key].clone())
        };
        assert_eq!(pick(&second).as_array().unwrap().len(), 1, "{second}");
        assert_ne!(pick(&second), pick(&first), "{second}");
    }
}

#[devkit::test]
async fn windows_continue_over_the_public_reader() {
    let world = World::start().await;
    let interval = json!({"from":"2026-09-14T08:00:00Z","until":"2026-09-14T08:01:00Z"});
    let windows = json!([interval, interval]);
    let request = json!({"arguments":{
        "selection":"events where event_type = command.imported | fields id",
        "windows":windows,"page_size":1
    },"deadline":null});
    let first = &world.mcp(READ, &[("sinex_read", request)])[0];
    assert_eq!(rows(first)[0]["window_index"], 0, "{first}");
    let next = &first["next"][0]["request"];
    assert_eq!(next["arguments"]["windows"], windows);
    let last = &world.mcp(READ, &[("sinex_read", next.clone())])[0];
    assert_eq!(rows(last)[0]["window_index"], 1, "{last}");
    assert_eq!(rows(first)[0]["id"], rows(last)[0]["id"]);
    assert_eq!(last["next"], json!([]));
}

#[devkit::test]
async fn citation_output_uses_selected_identities_even_after_projection() {
    let world = World::start().await;
    let query = "events where event_type = command.imported | sort by when";
    let expected = world.line(READ, &[query]);
    let output = world
        .cli(READ)
        .args([
            &format!("{query} | fields text as id"),
            "read",
            "--format",
            "citation",
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let citations: Vec<_> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(citations.len(), 3);
    assert_eq!(json!(citations), expected["value"]["references"]);
}

#[devkit::test]
fn schema_output_needs_no_daemon() {
    let cli = client_binary("sinexctl");
    let output = Command::new(cli)
        .args([
            "--endpoint",
            "unix:/missing/socket",
            "events",
            "read",
            "--format=schema",
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let schema: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        schema["$defs"]["RowsReply"]["properties"]["references"]["items"]["type"],
        "string"
    );
}

#[devkit::test]
async fn time_listing_is_timeline_by_lane() {
    let world = World::start().await;
    let day = "2026-09-14";
    let listing = world.line(READ, &[day]);
    let reply = &listing["value"]["steps"][0]["outcome"]["reply"];
    assert_eq!(reply["kind"], "timeline", "{listing}");
    let mut citations = Vec::new();
    for lane in reply["reply"].as_array().unwrap() {
        assert!(lane["source"].is_string());
        let points = lane["points"].as_array().unwrap();
        assert!(points.iter().all(|point| point.get("payload").is_none()));
        citations.extend(
            points
                .iter()
                .filter(|point| point["event_type"] == "command.imported")
                .map(|point| point["citation"].clone()),
        );
    }
    assert_eq!(citations.len(), 3);
    let restricted = world.line(READ, &[day, "read"]);
    let visible = restricted["value"]["steps"][0]["outcome"]["reply"]["reply"]
        .as_array()
        .unwrap();
    let guarded: Vec<_> = visible
        .iter()
        .filter(|row| row["event_type"] == "command.imported")
        .collect();
    assert_eq!(guarded.len(), 3);
    for row in guarded {
        assert_eq!(row["payload"], json!({"withheld":"guarded"}));
    }
    let full = world.line(OPERATOR, &[day, "read"]);
    let records = full["value"]["steps"][0]["outcome"]["reply"]["reply"]
        .as_array()
        .unwrap();
    let commands: Vec<_> = records
        .iter()
        .filter(|row| row["event_type"] == "command.imported")
        .map(|row| row["payload"]["command"].clone())
        .collect();
    assert_eq!(
        commands,
        ["synthetic one", "synthetic two", "synthetic three"]
    );
}

#[devkit::test]
async fn raw_material_output_preserves_the_selected_file() {
    let world = World::start().await;
    let page = world.line(
        OPERATOR,
        &["events where event_type = command.imported | fields material"],
    );
    let id = rows(&page)[0]["material"].as_str().unwrap();
    let reference = format!("sinex:material/{id}");
    let output = world
        .cli(OPERATOR)
        .args([&reference, "read", "--view", "raw"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        output.stdout,
        std::fs::read(world.daemon.root().join("history")).unwrap()
    );
}

#[devkit::test]
async fn recall_budget_changes_only_the_presentation() {
    let world = World::start().await;
    let limited = world.line(OPERATOR, &[WINDOW, "recall", "--budget", "0"]);
    let full = world.line(OPERATOR, &[WINDOW, "recall", "--budget", "none"]);
    assert_eq!(rows(&limited), rows(&full));
    let pack = |answer: &Value| {
        answer["value"]["steps"][0]["outcome"]["reply"]["reply"]["text"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    assert_eq!(pack(&limited), "");
    assert!(pack(&full).contains("[e:"), "{full}");
}

#[devkit::test]
async fn topic_recall_keeps_search_order_and_grants() {
    let world = World::start().await;
    for token in [READ, OPERATOR] {
        let search = world.line(token, &["synthetic", "read"]);
        let topic = world.line(token, &["synthetic", "recall"]);
        let ids = |answer: &Value| {
            rows(answer)
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["id"].clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&search), ids(&topic), "{topic}");
        let text = topic["value"]["steps"][0]["outcome"]["reply"]["reply"]["text"]
            .as_str()
            .unwrap();
        if token == OPERATOR {
            assert!(!ids(&topic).is_empty(), "{topic}");
            assert!(text.contains("## Did"), "{text}");
            assert!(text.contains("synthetic one"), "{text}");
        } else {
            assert!(!text.contains("synthetic one"), "{text}");
        }
    }
}

/// Identical acts can be new decisions. Only a caller-supplied identity
/// makes a later call a retry after the item has changed.
#[devkit::test]
async fn mcp_curation_repeats_a_receipt_only_for_an_explicit_request_id() {
    let world = World::start().await;
    let [item, other] = world.library_items();
    let curate = |act: &str| {
        json!({
            "operation": "library_curate", "format": "json", "deadline": null,
            "arguments": {"writes":[{"act":act, "target":{"item":item}, "tag":"blue"}]}
        })
    };
    let tag = curate("tag");
    let mut named = curate("untag");
    named["request_id"] = json!("remove-blue");
    let answers = world.mcp(
        OPERATOR,
        &[
            ("sinex_write", tag.clone()),
            ("sinex_write", curate("untag")),
            ("sinex_write", tag.clone()),
            ("sinex_write", named.clone()),
            ("sinex_write", tag),
        ],
    );
    for answer in &answers {
        assert_eq!(answer["outcome"], "ok", "{answer}");
        assert_ne!(answer["value"]["repeat"], true, "{answer}");
        assert_eq!(answer["value"]["written"].as_array().unwrap().len(), 1);
    }
    assert_ne!(
        answers[0]["value"]["request"],
        answers[2]["value"]["request"]
    );
    assert_eq!(answers[3]["value"]["request"], "remove-blue");

    // A reconnect must retrieve the old removal without undoing the new tag.
    let retried = world.mcp(OPERATOR, &[("sinex_write", named)]);
    let receipt = &retried[0]["value"];
    assert_eq!(receipt["repeat"], true, "{}", retried[0]);
    assert_eq!(receipt["written"], answers[3]["value"]["written"]);
    let shown = world
        .daemon
        .call(OPERATOR, "library_item", json!({"item":item}));
    assert_eq!(shown["tags"][0]["tag"], "blue", "{shown}");
    assert_eq!(shown["tags"][0]["state"], "applies", "{shown}");
    let records = world
        .daemon
        .rows(OPERATOR, "events where event_type = library.curation");
    assert_eq!(records["rows"].as_array().unwrap().len(), 5, "{records}");

    // Simulate losing a reply by submitting the same unnamed act twice.
    let answers = world.mcp(
        OPERATOR,
        &[
            ("sinex_write", curate("untag")),
            ("sinex_write", curate("untag")),
            ("sinex_write", curate("reject")),
            ("sinex_write", curate("reject")),
            ("sinex_write", curate("tag")),
            ("sinex_write", curate("tag")),
        ],
    );
    for pair in answers.as_chunks::<2>().0 {
        let first = &pair[0]["value"];
        let again = &pair[1]["value"];
        assert!(!first["written"].as_array().unwrap().is_empty(), "{pair:?}");
        assert_ne!(again["request"], first["request"]);
        assert_eq!(again["written"], json!([]), "{pair:?}");
    }

    let batch = |act: &str| {
        json!({
            "operation":"library_curate", "format":"json", "deadline":null,
            "arguments":{"writes":[
                {"act":act,"target":{"item":item},"tag":"green"},
                {"act":act,"target":{"item":other},"tag":"green"}
            ]}
        })
    };
    let answers = world.mcp(
        OPERATOR,
        &[
            ("sinex_write", batch("tag")),
            ("sinex_write", batch("untag")),
            ("sinex_write", batch("tag")),
            ("sinex_write", batch("tag")),
        ],
    );
    for (answer, count) in answers.iter().zip([2, 2, 2, 0]) {
        assert_eq!(answer["outcome"], "ok", "{answer}");
        assert_ne!(answer["value"]["repeat"], true, "{answer}");
        assert_eq!(answer["value"]["written"].as_array().unwrap().len(), count);
    }
    for id in [item, other] {
        let shown = world
            .daemon
            .call(OPERATOR, "library_item", json!({"item":id}));
        assert!(
            shown["tags"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tag| tag["tag"] == "green" && tag["state"] == "applies"),
            "{shown}"
        );
    }
}

#[devkit::test]
async fn whole_sql_streams_pages_and_distinguishes_a_late_error() {
    let world = World::start().await;
    let statement = "SELECT n FROM generate_series(1,7) n";
    let args = ["dev", "sql", "--page-size", "2", "--", statement];
    let result = world.line(READ, &args);
    assert_eq!(result["count"], 7);
    assert_eq!(
        result["rows"],
        json!([{"n":1},{"n":2},{"n":3},{"n":4},{"n":5},{"n":6},{"n":7}])
    );
    let text = world.cli(READ).args(args).output().unwrap();
    assert!(text.status.success(), "{text:?}");
    let out = String::from_utf8(text.stdout).unwrap();
    assert_eq!(
        out.lines()
            .filter_map(|s| s.parse::<usize>().ok())
            .collect::<Vec<_>>(),
        (1..=7).collect::<Vec<_>>()
    );
    assert!(out.ends_with("7 rows; times in UTC\n"));
    let failed = world
        .cli(READ)
        .args([
            "--json",
            "dev",
            "sql",
            "--page-size",
            "2",
            "--",
            "SELECT 10 / (3-n) AS q FROM generate_series(1,4) n",
        ])
        .output()
        .unwrap();
    assert!(!failed.status.success());
    let partial: Value = serde_json::from_slice(&failed.stdout).unwrap();
    assert_eq!(partial["rows"], json!([{"q":5},{"q":10}]));
    assert!(partial["error"]["kind"].is_string());
    assert!(partial.get("count").is_none());
}
