use super::*;
use sinex_source_core::test_support::NOW;

fn request(token: &str) -> Request<'_> {
    Request {
        token,
        clock: Timestamp::now,
    }
}
use sinex_source_core::Reader;
use std::io::{BufRead, BufReader, Read, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// One request a test server saw: method, path and query, body.
#[derive(Clone, Debug)]
struct Asked {
    path: String,
    body: String,
    authorization: String,
}

type Answer = (u16, Vec<(&'static str, String)>, String);

/// A local HTTP server answering each request with `answer`, recording what
/// it was asked.
fn serve(answer: impl Fn(&Asked) -> Answer + Send + 'static) -> (String, Arc<Mutex<Vec<Asked>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let asked = Arc::new(Mutex::new(Vec::new()));
    let seen = asked.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut first = String::new();
            reader.read_line(&mut first).unwrap();
            let path = first.split_whitespace().nth(1).unwrap_or("").to_owned();
            let mut length = 0;
            let mut authorization = String::new();
            loop {
                let mut header = String::new();
                reader.read_line(&mut header).unwrap();
                let header = header.trim_end();
                if header.is_empty() {
                    break;
                }
                let (name, value) = header.split_once(':').unwrap();
                match name.to_ascii_lowercase().as_str() {
                    "content-length" => length = value.trim().parse().unwrap(),
                    "authorization" => authorization = value.trim().to_owned(),
                    _ => {}
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let request = Asked {
                path,
                body: String::from_utf8(body).unwrap(),
                authorization,
            };
            seen.lock().unwrap().push(request.clone());
            let (status, headers, body) = answer(&request);
            let mut response = format!(
                "HTTP/1.1 {status} Answer\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
                body.len()
            );
            for (name, value) in headers {
                response.push_str(&format!("{name}: {value}\r\n"));
            }
            response.push_str("\r\n");
            response.push_str(&body);
            stream.write_all(response.as_bytes()).unwrap();
        }
    });
    (url, asked)
}

fn ok(body: Value) -> Answer {
    (200, Vec::new(), body.to_string())
}

fn check_run(status: &str, conclusion: Value) -> Value {
    json!({"__typename": "CheckRun", "databaseId": 21, "name": "test", "status": status,
           "conclusion": conclusion, "startedAt": "2026-01-01T10:01:00Z", "completedAt": null,
           "detailsUrl": "https://example.org/run/21",
           "checkSuite": {"app": {"slug": "github-actions"}, "workflowRun": {"databaseId": 100}}})
}

fn status_context() -> Value {
    json!({"__typename": "StatusContext", "context": "stacked-review-threads",
           "state": "SUCCESS", "description": "", "targetUrl": null,
           "createdAt": "2026-01-01T10:02:00Z"})
}

fn review(id: u64, state: &str) -> Value {
    json!({"databaseId": id, "author": {"login": "bob"}, "state": state, "body": "fine",
           "submittedAt": "2026-01-01T12:00:00Z", "url": "https://example.org/review",
           "commit": {"oid": "h1"}})
}

fn head(contexts: Vec<Value>) -> Value {
    json!({"nodes": [{"commit": {"oid": "h1", "statusCheckRollup": {"id": "RO_1",
        "contexts": {"pageInfo": {"hasNextPage": false, "endCursor": null}, "nodes": contexts}}}}]})
}

fn pull_request(reviews_left: bool, contexts: Vec<Value>) -> Value {
    json!({"id": "PR_7", "number": 7, "title": "Add the thing", "body": "", "state": "OPEN",
           "isDraft": false, "url": "https://github.com/o/r/pull/7",
           "createdAt": "2026-01-01T10:00:00Z", "updatedAt": "2026-01-02T00:00:00Z",
           "closedAt": null, "mergedAt": null, "author": {"login": "alice"}, "mergeCommit": null,
           "headRefName": "lane-x", "headRefOid": "h1", "baseRefName": "master",
           "baseRefOid": "b1", "labels": {"pageInfo": {"hasNextPage": false, "endCursor": null}, "nodes": [{"name": "bug"}]},
           "reviews": {"pageInfo": {"hasNextPage": reviews_left, "endCursor": "r1"},
                       "nodes": [review(11, "COMMENTED")]},
           "commits": head(contexts)})
}

fn run(id: u64, status: &str, created: &str) -> Value {
    json!({"id": id, "run_attempt": 1, "run_number": id - 90, "name": "CI",
           "display_title": "Add the thing", "event": "pull_request", "status": status,
           "conclusion": if status == "completed" { json!("success") } else { Value::Null },
           "head_branch": "lane-x", "head_sha": "h1", "actor": {"login": "alice"},
           "created_at": created, "run_started_at": created, "updated_at": created,
           "html_url": format!("https://github.com/o/r/actions/runs/{id}"),
           "repository": {"full_name": "o/r"}, "head_repository": {"full_name": "o/r"}})
}

fn issue(number: u64) -> Value {
    json!({"number": number, "title": "Broken", "body": "it breaks", "state": "closed",
           "state_reason": "completed", "user": {"login": "carol"},
           "labels": [{"name": "bug"}], "assignees": [{"login": "alice"}], "comments": 2,
           "created_at": "2026-01-01T08:00:00Z", "updated_at": "2026-01-01T09:00:00Z",
           "closed_at": "2026-01-01T09:00:00Z", "html_url": "https://github.com/o/r/issues/3"})
}

fn records(a: &sinex_source_core::drivers::Acquired) -> Vec<Map<String, Value>> {
    let Some(m) = a.material.as_ref() else {
        return Vec::new();
    };
    m.records
        .iter()
        .map(|(s, e)| serde_json::from_slice(&m.bytes[*s..*e]).unwrap())
        .collect()
}

fn cursor(a: &sinex_source_core::drivers::Acquired) -> Value {
    match a.material.as_ref() {
        Some(m) => (m.cursor_at)(m.bytes.len()).unwrap(),
        None => a.cursor_without_material.clone(),
    }
}

fn kinds(records: &[Map<String, Value>]) -> Vec<&str> {
    records
        .iter()
        .map(|r| r["record"].as_str().unwrap())
        .collect()
}

fn parse(record: &Map<String, Value>) -> Vec<GithubRecord> {
    GithubParser
        .parse(record, &sinex_source_core::RecordContext::none())
        .unwrap()
}

fn github(url: &str) -> Github {
    let token = std::env::temp_dir().join(format!("sinex-github-{}", uuid::Uuid::now_v7()));
    std::fs::write(&token, "t0ken\n").unwrap();
    let mut github = Github::new(
        PathBuf::from("/nowhere"),
        "h".into(),
        token,
        Some("o/r".into()),
    );
    github.api = url.to_owned();
    github.interval = Duration::ZERO;
    github
}

#[devkit::test]
fn local_lookup_distinguishes_a_missing_remote_from_a_failed_request() {
    let dir = tempfile::tempdir().unwrap();
    let mut source = Github::new(
        dir.path().into(),
        "fixture".into(),
        dir.path().join("unused"),
        None,
    );
    let reason = |source: &Github| {
        let error = source.repository().unwrap_err().at_stage("GitHub poll");
        assert!(!error.to_string().contains("example.invalid"));
        let DriverError::ReadAt {
            stage: "GitHub repository lookup",
            cause: Some(reason),
            ..
        } = error
        else {
            panic!("lost local lookup reason");
        };
        reason
    };
    assert_eq!(reason(&source), "cannot open local repository");
    drop(gix::init(dir.path()).unwrap());
    assert!(reason(&source).starts_with("missing remote URL"));
    std::fs::write(dir.path().join(".git/config"),
        "[remote \"origin\"]\nurl = https://example.invalid/a/b\n[remote \"upstream\"]\nurl = git@github.com:Owner/project.git\n").unwrap();
    assert!(reason(&source).starts_with("unrecognized GitHub URL"));
    source.remote = "upstream".into();
    assert_eq!(source.repository().unwrap(), "Owner/project");
    source.repository = Some("explicit/repo".into());
    assert_eq!(source.repository().unwrap(), "explicit/repo");
}

#[devkit::test]
fn remote_urls_name_their_repository() {
    for url in [
        "git@github.com:Owner/name.git",
        "https://github.com/Owner/name",
        "https://github.com/Owner/name.git/",
        "ssh://git@github.com/Owner/name.git",
    ] {
        assert_eq!(repository_of(url).as_deref(), Some("Owner/name"), "{url}");
    }
    assert_eq!(repository_of("https://gitlab.com/o/n"), None);
    assert_eq!(repository_of("https://github.com/o"), None);
}

#[devkit::test]
fn the_next_page_comes_from_the_link_header() {
    let link = r#"<https://api.github.com/x?page=2>; rel="next", <https://api.github.com/x?page=5>; rel="last""#;
    assert_eq!(
        next_link(link).as_deref(),
        Some("https://api.github.com/x?page=2")
    );
    assert_eq!(next_link(r#"<https://a/x?page=1>; rel="prev""#), None);
}

#[devkit::test]
fn an_item_updated_in_the_last_read_second_is_still_read() {
    let at = fields::rfc3339("2026-01-02T00:00:00Z").unwrap();
    let mut since = Since::default();
    since.advance(7, at);
    assert!(!since.is_new(7, at));
    assert!(
        since.is_new(8, at),
        "another item updated in the same second"
    );
    since.advance(8, at);
    assert!(!since.is_new(8, at));
    let later = fields::rfc3339("2026-01-02T00:00:01Z").unwrap();
    assert!(since.is_new(7, later));
    since.advance(7, later);
    assert_eq!(since.read_at, BTreeSet::from([7]));
}

#[devkit::test]
fn a_pull_request_with_its_reviews_and_checks() {
    let record = record(
        "pull_request",
        "o/r",
        json!({"item": pull_request(false, vec![check_run("COMPLETED", json!("FAILURE")), status_context()])}),
    );
    let out = parse(&record);
    assert_eq!(out.len(), 4);
    let GithubRecord::PullRequest(pr) = &out[0] else {
        panic!("a pull request first")
    };
    assert_eq!(pr.repository, "o/r");
    assert_eq!(pr.number, 7);
    assert_eq!(pr.state, "open");
    assert_eq!(pr.body, None, "an empty body is no body");
    assert_eq!(pr.labels, ["bug"]);
    assert_eq!(pr.head_ref, "lane-x");
    assert_eq!(pr.merge_commit, None);
    let GithubRecord::Review(review) = &out[1] else {
        panic!("a review")
    };
    assert_eq!((review.pull_request, review.review_id), (7, 11));
    assert_eq!(review.state, "commented");
    let GithubRecord::Check(run) = &out[2] else {
        panic!("a check run")
    };
    assert_eq!(run.reported_as, "check_run");
    assert_eq!(run.commit, "h1");
    assert_eq!(run.conclusion.as_deref(), Some("failure"));
    assert_eq!(run.workflow_run, Some(100));
    assert_eq!(run.app.as_deref(), Some("github-actions"));
    let GithubRecord::Check(status) = &out[3] else {
        panic!("a status")
    };
    assert_eq!(status.reported_as, "status");
    assert_eq!(status.name, "stacked-review-threads");
    assert_eq!(status.check_run, None);
    assert_eq!(status.conclusion.as_deref(), Some("success"));
    assert_eq!(status.description, None);
}

#[devkit::test]
fn runs_issues_and_open_checks_parse() {
    let out = parse(&record(
        "workflow_run",
        "o/r",
        json!({"item": run(100, "in_progress", "2026-01-02T00:00:00Z")}),
    ));
    let [GithubRecord::WorkflowRun(r)] = out.as_slice() else {
        panic!("one run")
    };
    assert_eq!((r.run_id, r.attempt, r.run_number), (100, 1, 10));
    assert_eq!(r.status.as_deref(), Some("in_progress"));
    assert_eq!(r.conclusion, None);
    assert_eq!(r.head_commit, "h1");
    let out = parse(&record("issue", "o/r", json!({"item": issue(3)})));
    let [GithubRecord::Issue(i)] = out.as_slice() else {
        panic!("one issue")
    };
    assert_eq!(i.number, 3);
    assert_eq!(i.state_reason.as_deref(), Some("completed"));
    assert_eq!(i.assignees, ["alice"]);
    assert_eq!(i.comments, Some(2));
    let out = parse(&record(
        "checks",
        "o/r",
        json!({"pull_request": 7, "commit": "h1", "contexts": [status_context()]}),
    ));
    assert!(matches!(out.as_slice(), [GithubRecord::Check(c)] if c.commit == "h1"));
    assert!(
        GithubParser
            .parse(
                &record("comment", "o/r", json!({})),
                &sinex_source_core::RecordContext::none()
            )
            .is_err()
    );
}

#[devkit::test]
fn asks_follow_what_changed() {
    let phase = Arc::new(AtomicUsize::new(0));
    let at = phase.clone();
    let (url, asked) = serve(move |request| {
        let phase = at.load(Ordering::SeqCst);
        if request.path == "/graphql" {
            let body = &request.body;
            return if body.contains("states: OPEN") {
                let contexts = if phase == 0 {
                    vec![check_run("IN_PROGRESS", Value::Null), status_context()]
                } else {
                    vec![check_run("COMPLETED", json!("SUCCESS")), status_context()]
                };
                let mut node = json!({"id": "PR_7", "number": 7, "commits": head(contexts)});
                node["commits"]["nodes"][0]["commit"]["oid"] = json!("h1");
                ok(json!({"data": {"repository": {"pullRequests": {
                    "pageInfo": {"hasNextPage": false, "endCursor": null}, "nodes": [node]}}}}))
            } else if body.contains("reviews(first: 100, after: $after)") {
                ok(json!({"data": {"node": {"reviews": {
                    "pageInfo": {"hasNextPage": false, "endCursor": null},
                    "nodes": [review(12, "APPROVED")]}}}}))
            } else {
                let node = pull_request(
                    true,
                    vec![check_run("IN_PROGRESS", Value::Null), status_context()],
                );
                ok(json!({"data": {"repository": {"pullRequests": {
                    "pageInfo": {"hasNextPage": false, "endCursor": null}, "nodes": [node]}}}}))
            };
        }
        if request.path.starts_with("/repos/o/r/issues") {
            let mut pull = issue(7);
            pull["pull_request"] = json!({"url": "x"});
            return ok(json!([issue(3), pull]));
        }
        if request.path.starts_with("/repos/o/r/actions/runs") {
            let newest = if phase == 0 {
                "in_progress"
            } else {
                "completed"
            };
            let mut newest = run(100, newest, "2026-01-02T00:00:00Z");
            if phase > 0 {
                newest["updated_at"] = json!("2026-01-02T00:10:00Z");
            }
            return ok(json!({"workflow_runs": [
                newest, run(99, "completed", "2026-01-01T00:00:00Z")]}));
        }
        (404, Vec::new(), json!({"message": "Not Found"}).to_string())
    });
    let mut d = ApiCursor { api: github(&url) };

    let first = d.poll(NOW, &Value::Null).unwrap();
    let read = records(&first);
    assert_eq!(
        kinds(&read),
        ["pull_request", "issue", "workflow_run", "workflow_run"]
    );
    let reviews = read[0]["item"]["reviews"]["nodes"].as_array().unwrap();
    assert_eq!(reviews.len(), 2, "the reviews are paged to the end");
    assert!(read[0]["item"]["reviews"].get("pageInfo").is_none());
    assert_eq!(
        read[1]["item"]["number"],
        json!(3),
        "pull requests come from GraphQL"
    );
    assert!(read[2]["item"].get("repository").is_none());
    assert!(
        asked
            .lock()
            .unwrap()
            .iter()
            .all(|a| a.authorization == "Bearer t0ken")
    );

    phase.store(1, Ordering::SeqCst);
    let second = d.poll(NOW, &cursor(&first)).unwrap();
    let read = records(&second);
    assert_eq!(kinds(&read), ["checks", "workflow_run"], "{read:?}");
    assert_eq!(read[0]["contexts"][0]["status"], json!("COMPLETED"));
    assert_eq!(read[1]["item"]["id"], json!(100));
    let issues = asked
        .lock()
        .unwrap()
        .iter()
        .filter(|a| a.path.starts_with("/repos/o/r/issues"))
        .map(|a| a.path.clone())
        .collect::<Vec<_>>();
    assert!(
        issues[1].ends_with("&since=2026-01-01T08:59:59Z"),
        "{issues:?}"
    );

    let third = d.poll(NOW, &cursor(&second)).unwrap();
    assert!(
        records(&third).is_empty(),
        "nothing changed: {:?}",
        records(&third)
    );
}

#[devkit::test]
fn rest_only_pull_requests_advance_after_complete_pages_and_keep_timestamp_ties() {
    let second_page = Arc::new(std::sync::OnceLock::<String>::new());
    let link = second_page.clone();
    let attempts = AtomicUsize::new(0);
    let (url, asked) = serve(move |request| {
        if request.path == "/graphql" {
            return ok(json!({"data":{"repository":{"pullRequests":{
                "pageInfo":{"hasNextPage":false}, "nodes":[]
            }}}}));
        }
        if request.path.starts_with("/repos/o/r/actions/runs") {
            return ok(json!({"workflow_runs":[]}));
        }
        let mut pr = issue(7);
        pr["pull_request"] = json!({});
        if request.path == "/issues-page-two" {
            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                return (
                    500,
                    Vec::new(),
                    json!({"message":"private response"}).to_string(),
                );
            }
            return ok(json!([pr]));
        }
        if let Some((_, since)) = request.path.split_once("&since=") {
            // Once the PR-only poll has finished, issues at its exact update
            // time become visible. REST returns strictly newer rows.
            let mut newer = pr.clone();
            newer["updated_at"] = json!("2026-01-01T10:00:00Z");
            let visible = [pr, issue(3), issue(3), issue(4), newer]
                .into_iter()
                .filter(|item| item["updated_at"].as_str().unwrap() > since)
                .collect();
            return ok(Value::Array(visible));
        }
        pr["number"] = json!(6);
        pr["updated_at"] = json!("2026-01-01T08:30:00Z");
        (
            200,
            vec![("link", format!("<{}>; rel=\"next\"", link.get().unwrap()))],
            json!([pr]).to_string(),
        )
    });
    second_page.set(format!("{url}/issues-page-two")).unwrap();
    let mut reader = ApiCursor { api: github(&url) };
    assert!(matches!(
        reader.poll(NOW, &Value::Null),
        Err(DriverError::ReadAt {
            stage: "GitHub issue listing",
            ..
        })
    ));
    let first = reader.poll(NOW, &Value::Null).unwrap();
    assert!(first.material.is_none());
    let before = cursor(&first);
    assert_eq!(before["api"]["issues"]["read_at"], json!([7]));
    assert!(before["api"]["pull_requests"]["at"].is_null());
    let second = reader.poll(NOW, &before).unwrap();
    assert_eq!(kinds(&records(&second)), ["issue", "issue"]);
    let material = second.material.as_ref().unwrap();
    assert_eq!(
        (material.cursor_at)(material.records[0].1).unwrap()["api"],
        before["api"]
    );
    let after = cursor(&second);
    assert_eq!(after["api"]["issues"]["at"], json!("2026-01-01T10:00:00Z"));
    assert!(reader.poll(NOW, &after).unwrap().material.is_none());
    let requests = asked.lock().unwrap();
    let starts: Vec<_> = requests
        .iter()
        .filter(|r| r.path.starts_with("/repos/o/r/issues"))
        .map(|r| r.path.as_str())
        .collect();
    assert_eq!(starts.len(), 4);
    assert!(!starts[0].contains("&since="));
    assert_eq!(starts[0], starts[1]);
    assert!(starts[2].ends_with("&since=2026-01-01T08:59:59Z"));
    assert!(starts[3].ends_with("&since=2026-01-01T09:59:59Z"));
    assert_eq!(
        requests
            .iter()
            .filter(|r| r.path == "/issues-page-two")
            .count(),
        2
    );
}

#[devkit::test]
fn the_interval_holds_asks() {
    let (url, asked) = serve(|_| (500, Vec::new(), String::new()));
    let mut github = github(&url);
    github.interval = Duration::from_secs(3600);
    let mut d = ApiCursor { api: github };
    let position = Position {
        asked_at: Some(Timestamp::now()),
        ..Position::default()
    };
    let polled = d
        .poll(
            NOW,
            &json!({"api": position, "material": null, "part_index": 0}),
        )
        .unwrap();
    assert!(polled.material.is_none());
    assert!(
        asked.lock().unwrap().is_empty(),
        "asked within the interval"
    );
    assert!(!d.looked(), "a held poll looked at nothing");
}

#[devkit::test]
fn a_rate_limit_holds_asks_until_its_reset() {
    let reset = Timestamp::now().unix_ns() / 1_000_000_000 + 3600;
    let (url, asked) = serve(move |_| {
        (
            403,
            vec![
                ("x-ratelimit-remaining", "0".into()),
                ("x-ratelimit-reset", reset.to_string()),
            ],
            json!({"message": "API rate limit exceeded"}).to_string(),
        )
    });
    let mut d = ApiCursor { api: github(&url) };
    let refused = d.poll(NOW, &Value::Null).err().expect("refused");
    assert!(refused.to_string().contains("rate limit"), "{refused}");
    assert!(matches!(
        refused,
        DriverError::ReadAt {
            stage: "GitHub pull request listing",
            cause: Some("rate limit"),
            ..
        }
    ));
    assert_eq!(asked.lock().unwrap().len(), 1);
    assert!(d.looked(), "the refused request was a look");
    assert!(d.poll(NOW, &Value::Null).unwrap().material.is_none());
    assert_eq!(asked.lock().unwrap().len(), 1, "held until the reset");
    assert!(!d.looked(), "the held poll was not");
}

#[devkit::test]
fn labels_are_read_past_the_first_page() {
    let (url, asked) = serve(|_| {
        ok(json!({"data": {"node": {"labels": {
            "pageInfo": {"hasNextPage": false, "endCursor": null},
            "nodes": [{"name": "last-label"}],
        }}}}))
    });
    let github = github(&url);
    let mut node = pull_request(false, Vec::new());
    node["labels"] = json!({"pageInfo": {"hasNextPage": true, "endCursor": "labels-100"},
        "nodes": (0..100).map(|i| json!({"name": format!("label-{i}")})).collect::<Vec<_>>()});
    page_to_end(
        &github,
        request("synthetic-token"),
        &mut node,
        "/labels",
        "/id",
        MORE_LABELS,
        "labels",
    )
    .unwrap();
    let labels = node["labels"]["nodes"].as_array().unwrap();
    assert_eq!(labels.len(), 101);
    assert_eq!(labels[100]["name"], "last-label");
    assert!(asked.lock().unwrap()[0].body.contains("labels-100"));
}

#[devkit::test]
fn malformed_lists_and_page_information_are_errors() {
    let (url, _) = serve(|_| ok(json!({"data": {"repository": {"pullRequests": {}}}})));
    let github = github(&url);
    assert!(
        github
            .pull_requests(request("synthetic"), "o", "r", &Since::default())
            .is_err()
    );
    assert!(github.open_checks(request("synthetic"), "o", "r").is_err());
    assert!(
        github
            .issues(
                request("synthetic"),
                format!("{url}/issues"),
                &Since::default()
            )
            .is_err()
    );
    assert!(github.runs(request("synthetic"), "o/r", None).is_err());
    let mut seen = BTreeSet::new();
    assert!(
        next_cursor(
            &json!({"pageInfo": {"hasNextPage": true, "endCursor": null}}),
            &mut seen
        )
        .is_err()
    );
    let page = json!({"pageInfo": {"hasNextPage": true, "endCursor": "same"}});
    assert_eq!(
        next_cursor(&page, &mut seen).unwrap().as_deref(),
        Some("same")
    );
    assert!(next_cursor(&page, &mut seen).is_err());
}

#[devkit::test]
fn pagination_never_sends_the_token_to_another_api() {
    let (url, asked) = serve(|_| ok(json!([])));
    let github = github("https://api.github.com");
    assert!(
        github
            .issues(
                request("synthetic-secret"),
                format!("{url}/issues"),
                &Since::default()
            )
            .is_err()
    );
    assert!(asked.lock().unwrap().is_empty());
}

#[devkit::test]
fn a_retry_deadline_outside_the_clock_range_is_an_error() {
    let (url, _) = serve(|_| {
        (
            429,
            vec![("retry-after", u64::MAX.to_string())],
            json!({"message":"wait"}).to_string(),
        )
    });
    let error = github(&url)
        .fetch(NOW, &Value::Null)
        .err()
        .expect("unrepresentable deadline");
    assert!(error.to_string().contains("deadline"), "{error}");
    let (url, _) = serve(|_| {
        (
            500,
            Vec::new(),
            json!({"message":"unavailable"}).to_string(),
        )
    });
    let mut reader = github(&url);
    reader.interval = Duration::from_secs(u64::MAX);
    let error = reader
        .fetch(NOW, &Value::Null)
        .err()
        .expect("unrepresentable interval");
    assert!(error.to_string().contains("deadline"), "{error}");
}

#[devkit::test]
fn discovery_reports_awaiting_credentials_without_planning_a_reader() {
    use sinex_source_core::discovery::{Availability, DiscoveryContext, SourceConfig};
    let directory = tempfile::tempdir().unwrap();
    let token = directory.path().join("token");
    let mut context = DiscoveryContext {
        host: "h".into(),
        ..Default::default()
    };
    context
        .inputs
        .insert("github".into(), vec![directory.path().to_owned()]);
    context.sources.insert(
        SPEC.name.into(),
        SourceConfig {
            options: json!({"token_file": token}),
            ..Default::default()
        },
    );
    for content in [None, Some(""), Some("synthetic-token")] {
        if let Some(content) = content {
            std::fs::write(&token, content).unwrap();
        }
        let inputs = discover(&FORMAT, &context);
        let input = inputs
            .iter()
            .find(|input| input.input.as_deref() == Some(directory.path()))
            .unwrap();
        if content == Some("synthetic-token") {
            assert_eq!(input.availability, Availability::Capturing);
            assert_eq!(input.bindings.len(), 1);
        } else {
            assert_eq!(
                input.availability,
                Availability::Unavailable(sinex_source_core::discovery::Cause::AwaitingCredentials)
            );
            assert!(
                input
                    .reason
                    .as_deref()
                    .unwrap()
                    .contains("awaiting credentials")
            );
            assert!(input.bindings.is_empty());
        }
    }
}

#[devkit::test]
fn missing_comments_is_unknown() {
    let mut item = issue(3);
    item.as_object_mut().unwrap().remove("comments");
    let output = parse(&record("issue", "o/r", json!({"item": item})));
    let [GithubRecord::Issue(issue)] = output.as_slice() else {
        panic!("expected an issue");
    };
    assert_eq!(issue.comments, None);
}

/// A workflow run that is run again keeps its ID and creation time and gets
/// a new attempt. It is read although newer runs have finished since, both
/// attempts are records of their own, and a poll that finds nothing changed
/// records nothing. A run too old for GitHub to run again is not walked.
#[devkit::test]
fn a_new_attempt_of_an_older_finished_run_is_read() {
    let phase = Arc::new(AtomicUsize::new(0));
    let at = phase.clone();
    let (url, _asked) = serve(move |request| {
        if request.path == "/graphql" {
            return ok(json!({"data": {"repository": {"pullRequests": {
                "pageInfo": {"hasNextPage": false, "endCursor": null}, "nodes": []}}}}));
        }
        if request.path.starts_with("/repos/o/r/issues") {
            return ok(json!([]));
        }
        if request.path.starts_with("/repos/o/r/actions/runs") {
            let mut older = run(99, "completed", "2026-03-01T00:00:00Z");
            let mut ancient = run(98, "completed", "2026-01-01T00:00:00Z");
            if at.load(Ordering::SeqCst) > 0 {
                older["run_attempt"] = json!(2);
                older["conclusion"] = json!("failure");
                older["run_started_at"] = json!("2026-03-03T00:00:00Z");
                older["updated_at"] = json!("2026-03-03T00:05:00Z");
                // Changed on the provider, but past the time it can be run again.
                ancient["updated_at"] = json!("2026-03-03T00:05:00Z");
            }
            return ok(json!({"workflow_runs": [
                run(100, "completed", "2026-03-02T00:00:00Z"), older, ancient]}));
        }
        (404, Vec::new(), json!({"message": "Not Found"}).to_string())
    });
    let mut d = ApiCursor { api: github(&url) };
    let first = d.poll(NOW, &Value::Null).unwrap();
    let read = records(&first);
    assert_eq!(kinds(&read), ["workflow_run"; 3]);
    let first_attempt = parse(&read[1]).remove(0);

    phase.store(1, Ordering::SeqCst);
    let second = d.poll(NOW, &cursor(&first)).unwrap();
    let read = records(&second);
    assert_eq!(kinds(&read), ["workflow_run"], "{read:?}");
    let second_attempt = parse(&read[0]).remove(0);
    let (GithubRecord::WorkflowRun(one), GithubRecord::WorkflowRun(two)) =
        (&first_attempt, &second_attempt)
    else {
        panic!("{first_attempt:?} {second_attempt:?}")
    };
    assert_eq!((one.run_id, one.attempt), (99, 1));
    assert_eq!((two.run_id, two.attempt), (99, 2));
    assert_eq!(one.created_at, two.created_at);
    assert_eq!(
        (one.conclusion.as_deref(), two.conclusion.as_deref()),
        (Some("success"), Some("failure"))
    );

    let third = d.poll(NOW, &cursor(&second)).unwrap();
    assert!(records(&third).is_empty(), "{:?}", records(&third));
}

#[devkit::test]
fn graphql_error_types_cannot_supply_status_text() {
    for (kind, expected) in [
        ("NOT_FOUND", "GraphQL not found"),
        ("private detail", "GraphQL error"),
    ] {
        let (url, _asked) =
            serve(move |_| ok(json!({"errors":[{"type":kind,"message":"private response"}]})));
        let mut reader = ApiCursor { api: github(&url) };
        let Err(DriverError::ReadAt {
            stage,
            cause,
            detail,
        }) = reader.poll(NOW, &Value::Null)
        else {
            panic!("expected a classified provider refusal")
        };
        assert_eq!(stage, "GitHub pull request listing");
        assert_eq!(cause, Some(expected));
        assert!(detail.contains("private response"));
    }
}
