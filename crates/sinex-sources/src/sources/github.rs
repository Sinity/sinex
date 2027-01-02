//! A GitHub repository's pull requests (with their reviews and the checks on
//! their newest commit), workflow runs and issues, on `ApiCursor`.
//!
//! The binding's input is the local repository; the GitHub repository is the
//! one its `origin` remote names (option `remote`, or `repository` as
//! `owner/name`). The API token is read from the file the `token_file` option
//! names, at each ask; nothing is written back to GitHub. The API is asked at
//! most once per `interval_seconds` (600 by default), and after a refusal not
//! again until GitHub's rate-limit reset, or the interval, has passed.
//!
//! Pull requests come from GraphQL, newest update first, down to the newest
//! update the previous ask read; their reviews and checks are paged to the
//! end. Checks can finish without the pull request changing, so the open pull
//! requests' checks are asked for at every ask and recorded when they differ
//! from the last recorded ones. The REST issue list advances by update time
//! across both issues and pull requests. Only issues emit records from it.
//! Workflow runs come newest first, down to the oldest run that was
//! unfinished at the previous ask; a run is recorded when its attempt, status
//! or update time changes. A re-run of a run older than that is seen through
//! its pull request's checks.
use crate::sources::fields;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sinex_model::Class;
use sinex_model::event_types::code::{
    GithubCheck, GithubIssue, GithubPullRequest, GithubRecord, GithubReview, GithubWorkflowRun,
};
use sinex_model::{InputRef, Timestamp, json::JsonExt};
use sinex_source_core::InputFormat;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::DriverError;
use sinex_source_core::drivers::api_cursor::{Api, ApiCursor, Page};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{RecordError, RecordResult, Stateless, StatelessParser, binding};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub const SPEC: SourceSpec = SourceSpec {
    name: "code.github",
    intake: Intake::Input(Shape::ApiCursor),
    expect: Expectation::cadence_hours(6),
    purpose: "the outcome of work: pull requests, reviews, checks and CI runs beside the commits",
    parser: "github",
    event_types: &[
        "github.pull_request",
        "github.review",
        "github.check",
        "github.workflow_run",
        "github.issue",
    ],
    framer: sinex_source_core::Framer::LINES,
    parser_version: 2,
    ..SourceSpec::of_class(Class::Open)
};

pub struct GithubParser;

impl StatelessParser for GithubParser {
    type Record<'a> = Map<String, Value>;
    type Payload = GithubRecord;

    fn parse(
        &self,
        record: &Map<String, Value>,
        _context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<Vec<GithubRecord>, RecordError> {
        let repository = fields::text(record, "repository")?;
        let object = |name: &str| {
            record
                .object(name)
                .record_with(|| format!("no `{name}` object"))
        };
        let out = match record.str("record") {
            Some("pull_request") => pull_request(&repository, object("item")?)?,
            Some("checks") => {
                let commit = fields::text(record, "commit")?;
                let contexts = record.array("contexts").record("no `contexts`")?;
                checks(&repository, &commit, contexts)?
            }
            Some("workflow_run") => vec![workflow_run(&repository, object("item")?)?],
            Some("issue") => vec![issue(&repository, object("item")?)?],
            other => return Err(RecordError::new(format!("unknown record {other:?}"))),
        };
        Ok(out)
    }
}

/// The value at `path` (`author/login`, `commits/nodes/0`), when present
/// and not null.
fn at<'v>(item: &'v Map<String, Value>, path: &str) -> Option<&'v Value> {
    let mut parts = path.split('/');
    let mut value = item.get(parts.next()?)?;
    for part in parts {
        value = match value {
            Value::Object(object) => object.get(part)?,
            Value::Array(list) => list.get(part.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    (!value.is_null()).then_some(value)
}

fn text_at(item: &Map<String, Value>, path: &str) -> Option<String> {
    at(item, path).and_then(Value::as_str).map(str::to_owned)
}

fn required_text(item: &Map<String, Value>, path: &str) -> Result<String, RecordError> {
    text_at(item, path).record_with(|| format!("no `{path}`"))
}

/// Text that is absent when empty (GitHub writes an empty body as `""`).
fn content_at(item: &Map<String, Value>, path: &str) -> Option<String> {
    text_at(item, path).filter(|t| !t.is_empty())
}

/// A state word, lowercased so GraphQL's `MERGED` and REST's `completed`
/// read alike.
fn word_at(item: &Map<String, Value>, path: &str) -> Option<String> {
    text_at(item, path).map(|w| w.to_ascii_lowercase())
}

fn number_at(item: &Map<String, Value>, path: &str) -> Result<u64, RecordError> {
    at(item, path)
        .and_then(Value::as_u64)
        .record_with(|| format!("no number `{path}`"))
}

fn time_at(item: &Map<String, Value>, path: &str) -> Result<Option<Timestamp>, RecordError> {
    text_at(item, path).map(|t| fields::rfc3339(&t)).transpose()
}

fn required_time(item: &Map<String, Value>, path: &str) -> Result<Timestamp, RecordError> {
    time_at(item, path)?.record_with(|| format!("no time `{path}`"))
}

fn nodes<'v>(item: &'v Map<String, Value>, path: &str) -> &'v [Value] {
    at(item, path)
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

fn as_object(value: &Value) -> Result<&Map<String, Value>, RecordError> {
    value.as_object().record("an item is not an object")
}

fn pull_request(
    repository: &str,
    item: &Map<String, Value>,
) -> Result<Vec<GithubRecord>, RecordError> {
    let number = number_at(item, "number")?;
    let mut out = vec![GithubRecord::PullRequest(GithubPullRequest {
        repository: repository.to_owned(),
        number,
        title: required_text(item, "title")?,
        body: content_at(item, "body"),
        state: word_at(item, "state").record("no `state`")?,
        draft: at(item, "isDraft").and_then(Value::as_bool) == Some(true),
        author: text_at(item, "author/login"),
        labels: nodes(item, "labels/nodes")
            .iter()
            .filter_map(|l| l.str("name").map(str::to_owned))
            .collect(),
        created_at: required_time(item, "createdAt")?,
        updated_at: required_time(item, "updatedAt")?,
        closed_at: time_at(item, "closedAt")?,
        merged_at: time_at(item, "mergedAt")?,
        merge_commit: text_at(item, "mergeCommit/oid"),
        head_ref: required_text(item, "headRefName")?,
        head_commit: required_text(item, "headRefOid")?,
        base_ref: required_text(item, "baseRefName")?,
        base_commit: required_text(item, "baseRefOid")?,
        url: required_text(item, "url")?,
    })];
    for review in nodes(item, "reviews/nodes") {
        let review = as_object(review)?;
        out.push(GithubRecord::Review(GithubReview {
            repository: repository.to_owned(),
            pull_request: number,
            review_id: number_at(review, "databaseId")?,
            author: text_at(review, "author/login"),
            state: word_at(review, "state").record("no review `state`")?,
            body: content_at(review, "body"),
            commit: text_at(review, "commit/oid"),
            submitted_at: time_at(review, "submittedAt")?,
            url: text_at(review, "url"),
        }));
    }
    if let Some(head) = nodes(item, "commits/nodes").first() {
        let head = as_object(head)?;
        if let Some(commit) = text_at(head, "commit/oid") {
            let contexts = nodes(head, "commit/statusCheckRollup/contexts/nodes");
            out.extend(checks(repository, &commit, contexts)?);
        }
    }
    Ok(out)
}

fn checks(
    repository: &str,
    commit: &str,
    contexts: &[Value],
) -> Result<Vec<GithubRecord>, RecordError> {
    contexts
        .iter()
        .map(|context| {
            let context = as_object(context)?;
            let check = match text_at(context, "__typename").as_deref() {
                Some("CheckRun") => GithubCheck {
                    repository: repository.to_owned(),
                    commit: commit.to_owned(),
                    reported_as: "check_run".into(),
                    name: required_text(context, "name")?,
                    check_run: Some(number_at(context, "databaseId")?),
                    status: word_at(context, "status").record("no check `status`")?,
                    conclusion: word_at(context, "conclusion"),
                    app: text_at(context, "checkSuite/app/slug"),
                    workflow_run: at(context, "checkSuite/workflowRun/databaseId")
                        .and_then(Value::as_u64),
                    description: None,
                    started_at: time_at(context, "startedAt")?,
                    completed_at: time_at(context, "completedAt")?,
                    url: text_at(context, "detailsUrl"),
                },
                Some("StatusContext") => {
                    let state = word_at(context, "state").record("no status `state`")?;
                    GithubCheck {
                        repository: repository.to_owned(),
                        commit: commit.to_owned(),
                        reported_as: "status".into(),
                        name: required_text(context, "context")?,
                        check_run: None,
                        conclusion: (state != "pending" && state != "expected")
                            .then(|| state.clone()),
                        status: state,
                        app: None,
                        workflow_run: None,
                        description: content_at(context, "description"),
                        started_at: time_at(context, "createdAt")?,
                        completed_at: None,
                        url: text_at(context, "targetUrl"),
                    }
                }
                other => {
                    return Err(RecordError::new(format!("unknown check kind {other:?}")));
                }
            };
            Ok(GithubRecord::Check(check))
        })
        .collect()
}

fn workflow_run(repository: &str, item: &Map<String, Value>) -> Result<GithubRecord, RecordError> {
    Ok(GithubRecord::WorkflowRun(GithubWorkflowRun {
        repository: repository.to_owned(),
        run_id: number_at(item, "id")?,
        attempt: at(item, "run_attempt").and_then(Value::as_u64).unwrap_or(1),
        run_number: number_at(item, "run_number")?,
        workflow: text_at(item, "name"),
        title: text_at(item, "display_title"),
        event: required_text(item, "event")?,
        status: word_at(item, "status"),
        conclusion: word_at(item, "conclusion"),
        head_branch: text_at(item, "head_branch"),
        head_commit: required_text(item, "head_sha")?,
        actor: text_at(item, "actor/login"),
        created_at: required_time(item, "created_at")?,
        started_at: time_at(item, "run_started_at")?,
        updated_at: required_time(item, "updated_at")?,
        url: required_text(item, "html_url")?,
    }))
}

fn issue(repository: &str, item: &Map<String, Value>) -> Result<GithubRecord, RecordError> {
    let logins = |pointer: &str| -> Vec<String> {
        nodes(item, pointer)
            .iter()
            .filter_map(|v| v.str("login").map(str::to_owned))
            .collect()
    };
    Ok(GithubRecord::Issue(GithubIssue {
        repository: repository.to_owned(),
        number: number_at(item, "number")?,
        title: required_text(item, "title")?,
        body: content_at(item, "body"),
        state: word_at(item, "state").record("no `state`")?,
        state_reason: word_at(item, "state_reason"),
        author: text_at(item, "user/login"),
        labels: nodes(item, "labels")
            .iter()
            .filter_map(|l| l.str("name").map(str::to_owned))
            .collect(),
        assignees: logins("assignees"),
        comments: item.u64("comments"),
        created_at: required_time(item, "created_at")?,
        updated_at: required_time(item, "updated_at")?,
        closed_at: time_at(item, "closed_at")?,
        url: required_text(item, "html_url")?,
    }))
}

/// How far a list ordered by update time was read: the newest update read,
/// and the items read at exactly that time. REST `since` is exclusive, so
/// read the newest whole second again and suppress only known identities.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Since {
    pub at: Option<Timestamp>,
    pub read_at: BTreeSet<u64>,
}

impl Since {
    fn is_new(&self, number: u64, updated: Timestamp) -> bool {
        match self.at {
            None => true,
            Some(at) => updated > at || updated == at && !self.read_at.contains(&number),
        }
    }

    fn advance(&mut self, number: u64, updated: Timestamp) {
        match self.at {
            Some(at) if updated < at => {}
            Some(at) if updated == at => {
                self.read_at.insert(number);
            }
            _ => {
                self.at = Some(updated);
                self.read_at = BTreeSet::from([number]);
            }
        }
    }
}

/// The workflow runs still being followed, each with its last recorded
/// state (attempt, status, conclusion, update time): those created since
/// `floor` (the oldest unfinished run, or the newest) less the time GitHub
/// allows a run to be run again.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Runs {
    pub floor: Option<Timestamp>,
    pub states: BTreeMap<u64, String>,
}

/// The cursor: when the API was last asked and how far each list was read.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Position {
    pub asked_at: Option<Timestamp>,
    pub pull_requests: Since,
    pub issues: Since,
    pub runs: Runs,
    /// The hash of each open pull request's checks as last recorded.
    pub open_checks: BTreeMap<u64, String>,
}

pub struct Github {
    /// The local repository the binding names.
    pub path: PathBuf,
    pub host: String,
    /// `owner/name`, or `None` to take it from `remote`.
    pub repository: Option<String>,
    pub remote: String,
    pub token_file: PathBuf,
    pub api: String,
    pub interval: Duration,
    agent: ureq::Agent,
    /// No ask before this instant (after a refusal or failure).
    wait_until: Mutex<Option<Instant>>,
    /// Whether the last fetch held off and asked nothing.
    held: std::sync::atomic::AtomicBool,
}

/// How long after a workflow run was created GitHub lets it be run again
/// ([re-running workflows and jobs](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/re-run-workflows-and-jobs)).
/// A new attempt keeps the run's ID and creation time, so runs this far
/// below the newest are still looked at.
const RERUN_WINDOW: Duration = Duration::from_secs(30 * 86_400);

impl Github {
    pub fn new(
        path: PathBuf,
        host: String,
        token_file: PathBuf,
        repository: Option<String>,
    ) -> Self {
        Self {
            path,
            host,
            repository,
            remote: "origin".into(),
            token_file,
            api: "https://api.github.com".into(),
            interval: Duration::from_secs(600),
            agent: ureq::Agent::config_builder()
                .user_agent("sinex")
                .timeout_global(Some(Duration::from_secs(120)))
                .http_status_as_error(false)
                .build()
                .into(),
            wait_until: Mutex::new(None),
            held: std::sync::atomic::AtomicBool::new(false),
        }
    }
}

/// `owner/name` from a GitHub remote URL (`git@github.com:owner/name.git`,
/// `https://github.com/owner/name`, `ssh://git@github.com/owner/name.git`).
pub fn repository_of(url: &str) -> Option<String> {
    let rest = [
        "git@github.com:",
        "ssh://git@github.com/",
        "https://github.com/",
        "http://github.com/",
        "git://github.com/",
    ]
    .iter()
    .find_map(|prefix| url.strip_prefix(prefix))?;
    let rest = rest.trim_end_matches('/');
    let rest = rest.strip_suffix(".git").unwrap_or(rest);
    let (owner, name) = rest.split_once('/')?;
    (!owner.is_empty() && !name.is_empty() && !name.contains('/'))
        .then(|| format!("{owner}/{name}"))
}

/// The `rel="next"` URL of a `Link` header.
fn next_link(link: &str) -> Option<String> {
    link.split(',').find_map(|part| {
        let (url, rel) = part.split_once(';')?;
        rel.contains("rel=\"next\"").then(|| {
            url.trim()
                .trim_start_matches('<')
                .trim_end_matches('>')
                .to_owned()
        })
    })
}

fn time(raw: &str) -> Result<Timestamp, DriverError> {
    fields::rfc3339(raw).map_err(|e| DriverError::Read(format!("GitHub time {raw:?}: {}", e.0)))
}

fn item_time(item: &Value, name: &str) -> Result<Timestamp, DriverError> {
    time(
        item.str(name)
            .ok_or_else(|| DriverError::Read(format!("GitHub item without `{name}`")))?,
    )
}

fn item_number(item: &Value, name: &str) -> Result<u64, DriverError> {
    item.u64(name)
        .ok_or_else(|| DriverError::Read(format!("GitHub item without `{name}`")))
}

fn array<'a>(value: &'a Value, name: &str) -> Result<&'a Vec<Value>, DriverError> {
    value
        .as_array()
        .ok_or_else(|| DriverError::Read(format!("GitHub {name} is not an array")))
}

fn next_cursor(
    connection: &Value,
    seen: &mut std::collections::BTreeSet<String>,
) -> Result<Option<String>, DriverError> {
    let has_next = connection
        .pointer("/pageInfo/hasNextPage")
        .and_then(Value::as_bool)
        .ok_or_else(|| DriverError::Read("GitHub connection has no page information".into()))?;
    if !has_next {
        return Ok(None);
    }
    let cursor = connection
        .pointer("/pageInfo/endCursor")
        .and_then(Value::as_str)
        .filter(|cursor| !cursor.is_empty())
        .ok_or_else(|| DriverError::Read("GitHub next page has no cursor".into()))?;
    if !seen.insert(cursor.to_owned()) {
        return Err(DriverError::Read("GitHub repeated a page cursor".into()));
    }
    Ok(Some(cursor.to_owned()))
}

const CONTEXT: &str = "fragment Context on StatusCheckRollupContext {
  __typename
  ... on CheckRun { databaseId name status conclusion startedAt completedAt detailsUrl
    checkSuite { app { slug } workflowRun { databaseId } } }
  ... on StatusContext { context state description targetUrl createdAt }
}";
const REVIEW: &str = "fragment Review on PullRequestReview {
  databaseId author { login } state body submittedAt url commit { oid }
}";
const HEAD: &str = "fragment Head on PullRequest {
  id number
  commits(last: 1) { nodes { commit { oid statusCheckRollup { id
    contexts(first: 100) { pageInfo { hasNextPage endCursor } nodes { ...Context } } } } } }
}";
const PULL_REQUEST: &str = "fragment PullRequest on PullRequest {
  ...Head
  title body state isDraft url createdAt updatedAt closedAt mergedAt
  author { login } mergeCommit { oid }
  headRefName headRefOid baseRefName baseRefOid
  labels(first: 100) { pageInfo { hasNextPage endCursor } nodes { name } }
  reviews(first: 100) { pageInfo { hasNextPage endCursor } nodes { ...Review } }
}";
const PULL_REQUESTS: &str = "query($owner: String!, $name: String!, $after: String) {
  repository(owner: $owner, name: $name) {
    pullRequests(first: 50, after: $after, orderBy: {field: UPDATED_AT, direction: DESC}) {
      pageInfo { hasNextPage endCursor } nodes { ...PullRequest } } } }";
const OPEN_CHECKS: &str = "query($owner: String!, $name: String!, $after: String) {
  repository(owner: $owner, name: $name) {
    pullRequests(first: 50, after: $after, states: OPEN) {
      pageInfo { hasNextPage endCursor } nodes { ...Head } } } }";
const MORE_REVIEWS: &str = "query($id: ID!, $after: String) {
  node(id: $id) { ... on PullRequest {
    reviews(first: 100, after: $after) { pageInfo { hasNextPage endCursor } nodes { ...Review } } } } }";
const MORE_LABELS: &str = "query($id: ID!, $after: String) {
  node(id: $id) { ... on PullRequest {
    labels(first: 100, after: $after) { pageInfo { hasNextPage endCursor } nodes { name } } } } }";
const MORE_CONTEXTS: &str = "query($id: ID!, $after: String) {
  node(id: $id) { ... on StatusCheckRollup {
    contexts(first: 100, after: $after) { pageInfo { hasNextPage endCursor } nodes { ...Context } } } } }";

/// Every page uses the credentials and acquisition clock of this poll.
#[derive(Clone, Copy)]
struct Request<'a> {
    token: &'a str,
    clock: sinex_source_core::Clock,
}

/// Append the rest of the connection at `pointer` in `node` (`reviews`, the
/// head commit's check contexts), asking `query` for each further page, and
/// drop its page information.
fn page_to_end(
    github: &Github,
    request: Request<'_>,
    node: &mut Value,
    pointer: &str,
    id_pointer: &str,
    query: &str,
    connection: &str,
) -> Result<(), DriverError> {
    let mut seen = std::collections::BTreeSet::new();
    loop {
        let Some(current) = node.pointer(pointer).filter(|value| !value.is_null()) else {
            if pointer == CONTEXTS {
                return Ok(());
            }
            return Err(DriverError::Read(format!("GitHub node without {pointer}")));
        };
        array(&current["nodes"], connection)?;
        let Some(after) = next_cursor(current, &mut seen)? else {
            break;
        };
        let id = node
            .pointer(id_pointer)
            .and_then(Value::as_str)
            .ok_or_else(|| DriverError::Read(format!("GitHub node without {id_pointer}")))?
            .to_owned();
        let answer = github.graphql(request, query, json!({"id": id, "after": after}))?;
        let more = answer
            .pointer(&format!("/node/{connection}"))
            .ok_or_else(|| DriverError::Read(format!("GitHub answer without {connection}")))?;
        let new = array(&more["nodes"], connection)?;
        let target = node
            .pointer_mut(pointer)
            .and_then(Value::as_object_mut)
            .ok_or_else(|| DriverError::Read(format!("GitHub node without {pointer}")))?;
        let have = target
            .get_mut("nodes")
            .and_then(Value::as_array_mut)
            .ok_or_else(|| DriverError::Read(format!("GitHub {connection} has no nodes")))?;
        have.extend(new.iter().cloned());
        target.insert("pageInfo".into(), more["pageInfo"].clone());
    }

    if let Some(target) = node.pointer_mut(pointer).and_then(Value::as_object_mut) {
        target.remove("pageInfo");
    }
    Ok(())
}

const CONTEXTS: &str = "/commits/nodes/0/commit/statusCheckRollup/contexts";
const ROLLUP_ID: &str = "/commits/nodes/0/commit/statusCheckRollup/id";

impl Github {
    fn token(&self) -> Result<String, DriverError> {
        let token = std::fs::read_to_string(&self.token_file)
            .map_err(|e| DriverError::file(&self.token_file, e))?;
        Ok(token.trim().to_owned())
    }

    fn repository(&self) -> Result<String, DriverError> {
        if let Some(name) = &self.repository {
            return Ok(name.clone());
        }
        // A discovered local checkout need not have a GitHub remote.
        // Keep this distinct from a failed request. Never echo the URL.
        let lookup = |cause, detail| DriverError::ReadAt {
            stage: "GitHub repository lookup",
            cause: Some(cause),
            detail,
        };
        let repo = gix::open(&self.path)
            .map_err(|error| lookup("cannot open local repository", error.to_string()))?;
        let key = format!("remote.{}.url", self.remote);
        let config = repo.config_snapshot();
        let url = config.string(key.as_str()).ok_or_else(|| {
            lookup(
                "missing remote URL, check remote or set repository",
                format!("{}: missing {key}", self.path.display()),
            )
        })?;
        repository_of(&url.to_string()).ok_or_else(|| {
            lookup(
                "unrecognized GitHub URL, check remote or set repository",
                format!("{key} does not name a GitHub repository"),
            )
        })
    }

    /// Read an answer; a refusal holds further asks until GitHub's reset.
    fn answer(
        &self,
        clock: sinex_source_core::Clock,
        what: &str,
        response: Result<ureq::http::Response<ureq::Body>, ureq::Error>,
    ) -> Result<(Value, Option<String>), DriverError> {
        let mut response = response
            .map_err(|e| DriverError::Read(format!("GitHub {what}: {e}")).at_stage("transport"))?;
        let header = |name: &str| {
            response
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        let next = header("link").and_then(|l| next_link(&l));
        let remaining = header("x-ratelimit-remaining");
        let reset = header("x-ratelimit-reset").and_then(|r| r.parse::<i64>().ok());
        let retry_after = header("retry-after").and_then(|r| r.parse::<u64>().ok());
        let status = response.status().as_u16();
        let body = response
            .body_mut()
            .with_config()
            .limit(u64::MAX)
            .read_to_string()
            .map_err(|e| DriverError::Read(format!("GitHub {what}: {e}")))?;
        if !(200..300).contains(&status) {
            let wait = if let Some(seconds) = retry_after {
                Some(Duration::from_secs(seconds))
            } else if remaining.as_deref() == Some("0") {
                reset.map(|reset| {
                    let now = clock().unix_ns() / 1_000_000_000;
                    Duration::from_secs(u64::try_from(i128::from(reset) - now).unwrap_or(0))
                })
            } else {
                None
            };
            if let Some(wait) = wait {
                let deadline = Instant::now()
                    .checked_add(wait.max(self.interval))
                    .ok_or_else(|| {
                        DriverError::Read(
                            "GitHub retry deadline is outside the monotonic clock's range".into(),
                        )
                    })?;
                *self.wait_until.lock().expect("lock") = Some(deadline);
            }
            let message = serde_json::from_str::<Value>(&body)
                .ok()
                .and_then(|v| v.str("message").map(str::to_owned))
                .unwrap_or(body);
            let category = match status {
                429 => "rate limit",
                403 if remaining.as_deref() == Some("0") => "rate limit",
                401 => "HTTP 401",
                403 => "HTTP 403",
                404 => "HTTP 404",
                500..=599 => "HTTP 5xx",
                _ => "HTTP refusal",
            };
            return Err(
                DriverError::Read(format!("GitHub {what}: HTTP {status}: {message}"))
                    .at_stage(category),
            );
        }
        let value = serde_json::from_str(&body)
            .map_err(|e| DriverError::Read(format!("GitHub {what}: {e}")))?;
        Ok((value, next))
    }

    fn get(&self, request: Request<'_>, url: &str) -> Result<(Value, Option<String>), DriverError> {
        if !url.starts_with(&format!("{}/", self.api.trim_end_matches('/'))) {
            return Err(DriverError::Read(
                "GitHub next page is outside the configured API".into(),
            ));
        }
        let response = self
            .agent
            .get(url)
            .header("Authorization", &format!("Bearer {}", request.token))
            .header("Accept", "application/vnd.github+json")
            .call();
        self.answer(request.clock, url, response)
    }

    /// One GraphQL query; the fragments it uses are added to it.
    fn graphql(
        &self,
        request: Request<'_>,
        query: &str,
        variables: Value,
    ) -> Result<Value, DriverError> {
        let mut document = query.to_owned();
        for (name, fragment) in [
            ("...PullRequest", PULL_REQUEST),
            ("...Head", HEAD),
            ("...Review", REVIEW),
            ("...Context", CONTEXT),
        ] {
            if document.contains(name) {
                document.push('\n');
                document.push_str(fragment);
            }
        }
        let body = json!({"query": document, "variables": variables}).to_string();
        let response = self
            .agent
            .post(&format!("{}/graphql", self.api))
            .header("Authorization", &format!("Bearer {}", request.token))
            .header("Content-Type", "application/json")
            .send(&body);
        let (answer, _) = self.answer(request.clock, "GraphQL", response)?;
        if let Some(errors) = answer.array("errors")
            && !errors.is_empty()
        {
            let category = match errors[0].str("type") {
                Some("RATE_LIMITED") => "rate limit",
                Some("NOT_FOUND") => "GraphQL not found",
                Some("FORBIDDEN") => "GraphQL forbidden",
                _ => "GraphQL error",
            };
            return Err(DriverError::Read(format!(
                "GitHub GraphQL: {}",
                Value::Array(errors.clone())
            ))
            .at_stage(category));
        }
        answer
            .get("data")
            .cloned()
            .ok_or_else(|| DriverError::Read("GitHub GraphQL answer without data".into()))
    }

    /// Pull requests updated since `since`, newest first, each complete.
    fn pull_requests(
        &self,
        request: Request<'_>,
        owner: &str,
        name: &str,
        since: &Since,
    ) -> Result<Vec<Value>, DriverError> {
        let mut out = Vec::new();
        let mut after = Value::Null;
        let mut seen = std::collections::BTreeSet::new();
        'pages: loop {
            let data = self.graphql(
                request,
                PULL_REQUESTS,
                json!({"owner": owner, "name": name, "after": after}),
            )?;
            let connection = data
                .pointer("/repository/pullRequests")
                .ok_or_else(|| {
                    DriverError::Read(format!("GitHub has no repository {owner}/{name}"))
                })?
                .clone();
            for mut node in array(&connection["nodes"], "pull requests")?
                .iter()
                .cloned()
            {
                let number = item_number(&node, "number")?;
                let updated = item_time(&node, "updatedAt")?;
                if since.at.is_some_and(|at| updated < at) {
                    break 'pages;
                }
                if !since.is_new(number, updated) {
                    continue;
                }
                page_to_end(
                    self,
                    request,
                    &mut node,
                    "/reviews",
                    "/id",
                    MORE_REVIEWS,
                    "reviews",
                )?;
                page_to_end(
                    self,
                    request,
                    &mut node,
                    "/labels",
                    "/id",
                    MORE_LABELS,
                    "labels",
                )?;
                page_to_end(
                    self,
                    request,
                    &mut node,
                    CONTEXTS,
                    ROLLUP_ID,
                    MORE_CONTEXTS,
                    "contexts",
                )?;
                out.push(node);
            }
            let Some(cursor) = next_cursor(&connection, &mut seen)? else {
                break;
            };
            after = json!(cursor);
        }
        Ok(out)
    }

    /// Every open pull request with its head commit's checks, complete.
    fn open_checks(
        &self,
        request: Request<'_>,
        owner: &str,
        name: &str,
    ) -> Result<Vec<Value>, DriverError> {
        let mut out = Vec::new();
        let mut after = Value::Null;
        let mut seen = std::collections::BTreeSet::new();
        loop {
            let data = self.graphql(
                request,
                OPEN_CHECKS,
                json!({"owner": owner, "name": name, "after": after}),
            )?;
            let connection = data
                .pointer("/repository/pullRequests")
                .ok_or_else(|| {
                    DriverError::Read(format!("GitHub has no repository {owner}/{name}"))
                })?
                .clone();
            for mut node in array(&connection["nodes"], "pull requests")?
                .iter()
                .cloned()
            {
                page_to_end(
                    self,
                    request,
                    &mut node,
                    CONTEXTS,
                    ROLLUP_ID,
                    MORE_CONTEXTS,
                    "contexts",
                )?;
                out.push(node);
            }
            let Some(cursor) = next_cursor(&connection, &mut seen)? else {
                return Ok(out);
            };
            after = json!(cursor);
        }
    }

    /// The REST issues endpoint includes pull requests. They count toward
    /// traversal even though GraphQL owns their records. Keep the candidate
    /// cursor local until every page has been read and validated.
    fn issues(
        &self,
        request: Request<'_>,
        url: String,
        previous: &Since,
    ) -> Result<(Since, Vec<Value>), DriverError> {
        let mut traversed = previous.clone();
        let mut issues = Vec::new();
        let mut emitted = BTreeSet::new();
        let mut next = Some(url);
        let mut seen = BTreeSet::new();
        while let Some(url) = next {
            if !seen.insert(url.clone()) {
                return Err(DriverError::Read("GitHub repeated a page URL".into()));
            }
            let (page, link) = self.get(request, &url)?;
            for item in array(&page, "REST list")? {
                let number = item_number(item, "number")?;
                let updated = item_time(item, "updated_at")?;
                traversed.advance(number, updated);
                if item.get("pull_request").is_none()
                    && previous.is_new(number, updated)
                    && emitted.insert((number, updated))
                {
                    issues.push(item.clone());
                }
            }
            next = link;
        }
        Ok((traversed, issues))
    }

    /// Workflow runs, newest first, down to the first page reaching below
    /// `floor`.
    fn runs(
        &self,
        request: Request<'_>,
        repository: &str,
        floor: Option<Timestamp>,
    ) -> Result<Vec<Value>, DriverError> {
        let mut out = Vec::new();
        let mut next = Some(format!(
            "{}/repos/{repository}/actions/runs?per_page=100",
            self.api
        ));
        let mut seen = std::collections::BTreeSet::new();
        while let Some(url) = next {
            if !seen.insert(url.clone()) {
                return Err(DriverError::Read("GitHub repeated a page URL".into()));
            }
            let (page, link) = self.get(request, &url)?;
            let runs = array(&page["workflow_runs"], "workflow runs")?
                .iter()
                .cloned();
            let mut below = false;
            for run in runs {
                if floor.is_some_and(|floor| item_time(&run, "created_at").is_ok_and(|c| c < floor))
                {
                    below = true;
                    continue;
                }
                out.push(run);
            }
            next = if below { None } else { link };
        }
        Ok(out)
    }
}

/// The hash of a pull request's head commit and its checks.
fn checks_hash(node: &Value) -> String {
    let commit = node.pointer("/commits/nodes/0/commit/oid");
    let contexts = node.pointer(&format!("{CONTEXTS}/nodes"));
    blake3::hash(json!([commit, contexts]).to_string().as_bytes())
        .to_hex()
        .to_string()
}

fn record(kind: &str, repository: &str, fields: Value) -> Map<String, Value> {
    let mut record = Map::new();
    record.insert("record".into(), json!(kind));
    record.insert("repository".into(), json!(repository));
    if let Value::Object(fields) = fields {
        record.extend(fields);
    }
    record
}

impl Api for Github {
    fn remote(&self) -> bool {
        true
    }

    fn input(&self) -> InputRef {
        InputRef {
            kind: "github".into(),
            locator: self.path.display().to_string(),
            host: self.host.clone(),
        }
    }

    fn fetch(&self, clock: sinex_source_core::Clock, cursor: &Value) -> Result<Page, DriverError> {
        let mut position: Position = if cursor.is_null() {
            Position::default()
        } else {
            serde_json::from_value(cursor.clone())
                .map_err(|e| DriverError::Cursor(e.to_string()))?
        };
        let now = clock();
        let held = self
            .wait_until
            .lock()
            .expect("lock")
            .is_some_and(|until| Instant::now() < until);
        let recent = position.asked_at.is_some_and(|asked| {
            now.unix_ns().saturating_sub(asked.unix_ns())
                < i128::try_from(self.interval.as_nanos()).unwrap_or(i128::MAX)
        });
        self.held
            .store(held || recent, std::sync::atomic::Ordering::Release);
        if held || recent {
            return Ok(Page {
                records: Vec::new(),
                next: cursor.clone(),
            });
        }
        let result = self.ask(clock, &mut position, now);
        if result.is_err() {
            let mut wait = self.wait_until.lock().expect("lock");
            if wait.is_none_or(|until| until <= Instant::now()) {
                let deadline = Instant::now().checked_add(self.interval).ok_or_else(|| {
                    DriverError::Read(
                        "GitHub interval deadline is outside the monotonic clock's range".into(),
                    )
                })?;
                *wait = Some(deadline);
            }
        }
        let records = result.map_err(|error| error.at_stage("GitHub poll"))?;
        Ok(Page {
            records,
            next: json!(position),
        })
    }

    fn held(&self) -> bool {
        self.held.load(std::sync::atomic::Ordering::Acquire)
    }
}

/// Keep the request and its fixed failure category together. Neither
/// the endpoint nor provider-supplied error text is safe for status.
fn request_error(error: DriverError, stage: &'static str) -> DriverError {
    match error {
        DriverError::ReadAt {
            stage: cause,
            detail,
            cause: None,
        } => DriverError::ReadAt {
            stage,
            cause: Some(cause),
            detail,
        },
        other => other.at_stage(stage),
    }
}

impl Github {
    fn ask(
        &self,
        clock: sinex_source_core::Clock,
        position: &mut Position,
        now: Timestamp,
    ) -> Result<Vec<Map<String, Value>>, DriverError> {
        let request = Request {
            token: &self.token()?,
            clock,
        };
        let repository = self.repository()?;
        let (owner, name) = repository.split_once('/').ok_or_else(|| {
            DriverError::Read(format!(
                "GitHub repository {repository:?} is not owner/name"
            ))
        })?;
        let mut records = Vec::new();

        let pull_requests = self
            .pull_requests(request, owner, name, &position.pull_requests)
            .map_err(|error| request_error(error, "GitHub pull request listing"))?;
        let mut checked = BTreeMap::new();
        for node in &pull_requests {
            let number = item_number(node, "number")?;
            position
                .pull_requests
                .advance(number, item_time(node, "updatedAt")?);
            checked.insert(number, checks_hash(node));
            records.push(record("pull_request", &repository, json!({"item": node})));
        }
        let mut open_checks = BTreeMap::new();
        for node in self
            .open_checks(request, owner, name)
            .map_err(|error| request_error(error, "GitHub open checks"))?
        {
            let number = item_number(&node, "number")?;
            let hash = checks_hash(&node);
            let recorded = checked.get(&number).or(position.open_checks.get(&number));
            if recorded != Some(&hash)
                && let Some(commit) = node.pointer("/commits/nodes/0/commit/oid")
            {
                let contexts = node
                    .pointer(&format!("{CONTEXTS}/nodes"))
                    .cloned()
                    .unwrap_or(json!([]));
                records.push(record(
                    "checks",
                    &repository,
                    json!({"pull_request": number, "commit": commit, "contexts": contexts}),
                ));
            }
            open_checks.insert(number, hash);
        }
        position.open_checks = open_checks;

        let mut url = format!(
            "{}/repos/{repository}/issues?state=all&sort=updated&direction=asc&per_page=100",
            self.api
        );
        // An issue can first appear in the same second as a pull request
        // from the previous ask. If subtraction underflows, omit the bound.
        if let Some(at) = position
            .issues
            .at
            .and_then(|at| Timestamp::from_unix_ns(at.unix_ns().checked_sub(1_000_000_000)?).ok())
        {
            // RFC 3339 in UTC (`...Z`): nothing in it needs escaping.
            let at =
                serde_json::to_value(at).map_err(|error| DriverError::Read(error.to_string()))?;
            url.push_str(&format!("&since={}", at.as_str().unwrap_or_default()));
        }
        let (traversed, issues) = self
            .issues(request, url, &position.issues)
            .map_err(|error| request_error(error, "GitHub issue listing"))?;
        position.issues = traversed;
        for item in issues {
            records.push(record("issue", &repository, json!({"item": item})));
        }

        // A run below the floor is finished, and can still get a new attempt
        // for as long as GitHub lets it be run again.
        let walk_floor = position.runs.floor.and_then(|floor| {
            let window = i128::try_from(RERUN_WINDOW.as_nanos()).ok()?;
            Timestamp::from_unix_ns(floor.unix_ns().checked_sub(window)?).ok()
        });
        let runs = self
            .runs(request, &repository, walk_floor)
            .map_err(|error| request_error(error, "GitHub workflow listing"))?;
        let mut states = BTreeMap::new();
        let mut unfinished: Option<Timestamp> = None;
        let mut newest = position.runs.floor;
        for mut run in runs {
            let id = item_number(&run, "id")?;
            let created = item_time(&run, "created_at")?;
            let state = format!(
                "{}:{}:{}:{}",
                run["run_attempt"], run["status"], run["conclusion"], run["updated_at"]
            );
            if run["status"] != json!("completed") {
                unfinished = Some(unfinished.map_or(created, |u| u.min(created)));
            }
            newest = Some(newest.map_or(created, |n| n.max(created)));
            if position.runs.states.get(&id) != Some(&state) {
                // The repository, described in full in every run, is the binding's.
                if let Some(run) = run.as_object_mut() {
                    run.remove("repository");
                    run.remove("head_repository");
                }
                records.push(record("workflow_run", &repository, json!({"item": run})));
            }
            states.insert(id, state);
        }
        let floor = unfinished.or(newest);
        // Every run the next walk can reach keeps its state, so an unchanged
        // run is not recorded again.
        position.runs = Runs { floor, states };
        position.asked_at = Some(now);
        Ok(records)
    }
}

/// The reader of a binding: the token file is required.
fn reader(binding: &sinex_source_core::binding::Binding) -> Result<ApiCursor<Github>, String> {
    let settings = &binding.settings;
    let token_file = settings
        .option("token_file")
        .ok_or("code.github needs the `token_file` option")?;
    let mut github = Github::new(
        binding.input.clone(),
        settings.host.clone(),
        PathBuf::from(token_file),
        settings.option("repository").map(str::to_owned),
    );
    if let Some(remote) = settings.option("remote") {
        github.remote = remote.to_owned();
    }
    if let Some(api) = settings.option("api") {
        github.api = api.trim_end_matches('/').to_owned();
    }
    if let Some(seconds) = settings.number("interval_seconds") {
        github.interval = Duration::from_secs(seconds);
    }
    Ok(ApiCursor { api: github })
}

/// `stage --parser github PATH`: the GitHub repository of the local repository at
/// PATH.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec {
        locations: &[Location::new("projects", "")],
        credentials: &["token_file"],
        ..DiscoverySpec::DEFAULT
    },
    discover,
    plan: Some(|input, settings, _| {
        settings.inputs.require_local()?;
        Ok(sinex_source_core::binding::single(&SPEC, input, settings))
    }),
    reader: Some(|_, b| Ok(binding::polled(reader(b)?))),
    ..crate::sources::declare(
        "github",
        || vec![&SPEC],
        |_b| Ok(SPEC.boxed(Stateless(GithubParser))),
    )
};

fn discover(
    format: &sinex_source_core::InputFormat,
    context: &sinex_source_core::discovery::DiscoveryContext,
) -> Vec<sinex_source_core::discovery::DiscoveredInput> {
    use sinex_source_core::discovery::{Availability, Cause};
    let mut inputs = crate::discovery::discover_format(format, context);
    for input in &mut inputs {
        if input.availability != Availability::Capturing {
            continue;
        }
        let credential = input
            .settings
            .option("token_file")
            .ok_or_else(|| "GitHub awaiting credentials: no token_file configured".to_owned())
            .and_then(|path| {
                std::fs::read_to_string(path)
                    .map_err(|error| format!("GitHub awaiting credentials: {path}: {error}"))
                    .and_then(|token| {
                        if token.trim().is_empty() {
                            Err(format!(
                                "GitHub awaiting credentials: {path}: empty token file"
                            ))
                        } else {
                            Ok(())
                        }
                    })
            });
        if let Err(reason) = credential {
            input.availability = Availability::Unavailable(Cause::AwaitingCredentials);
            input.reason = Some(reason);
            input.bindings.clear();
        }
    }
    inputs
}

#[cfg(test)]
mod tests;
