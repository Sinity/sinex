//! The forward crawl: pages from browser history fetched again so their content
//! is kept. Every visited and saved HTTP(S) URL is eligible; no host list
//! defines scope. It is polite: each host's `robots.txt` is honoured for this
//! user agent, one request at a time with a pause between requests to the same
//! host, and a server's `Retry-After` on 429 or 503 delays that host's work.
//!
//! Each attempt is one stored material, the response body as received, with
//! the request and response facts in its manifest; the parser turns it into
//! `page.fetched` with its outcome. A failed, rate-limited or incomplete fetch
//! is a fact too and stays eligible for retry; a URL robots.txt disallows is
//! recorded as blocked without a request, apart from an unavailable one.
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sinex_model::event_types::session::PageFetched;
use sinex_model::{
    Class, InputRef, MaterialId, ObservationFacts, RevisionChange, Timestamp, json::JsonExt,
};
use sinex_source_core::discovery::DiscoverySpec;
use sinex_source_core::drivers::{Acquired, DriverError, NewMaterial};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{RecordContext, RecordError, RecordResult, Stateless, StatelessParser};
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub const SPEC: SourceSpec = SourceSpec {
    name: "browser.page-crawl",
    intake: Intake::Input(Shape::ApiCursor),
    expect: Expectation::OnDemand,
    purpose: "page content for recall and search over what was read",
    parser: "page-fetch",
    event_types: &["page.fetched"],
    framer: sinex_source_core::Framer::export(
        sinex_source_core::drivers::media::whole,
        sinex_source_core::drivers::export_archive::Framing::Whole,
    ),
    parser_version: 3,
    ..SourceSpec::of_class(Class::Guarded)
};

pub const USER_AGENT: &str = "sinex-crawl/0.1 (personal archive of the operator's own browsing)";

/// Retries of one URL within one crawl after the server asked to come back;
/// later work waits for the next crawl, where the URL is still eligible.
const RETRIES_PER_CRAWL: u32 = 3;
/// The longest `Retry-After` a crawl waits for; a longer one leaves the URL
/// to the next crawl.
const LONGEST_WAIT: Duration = Duration::from_secs(600);

/// Whether a reading's outcome ends the URL's eligibility for the crawl.
pub fn settled(outcome: &str) -> bool {
    matches!(outcome, "complete" | "blocked")
}

/// The scheme and host (with any port) of an `http(s)` URL, and its path
/// with query.
pub fn split(url: &str) -> Option<(String, String, String)> {
    let (scheme, rest) = url.split_once("://")?;
    if scheme != "http" && scheme != "https" {
        return None;
    }
    let (user_host_port, path) = match rest.find(['/', '?', '#']) {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, "/"),
    };
    // The host with its port, if any: robots.txt and the pause belong to the
    // origin that serves the page.
    let host = user_host_port.rsplit('@').next()?.to_owned();
    if host.is_empty() {
        return None;
    }
    let path = path.split('#').next().unwrap_or("/");
    Some((
        scheme.to_owned(),
        host,
        if path.is_empty() {
            "/".into()
        } else {
            path.to_owned()
        },
    ))
}

/// `robots.txt` rules for any agent (`*`) and for `sinex-crawl`: path
/// prefixes allowed and disallowed, the longest match winning.
#[derive(Clone, Debug, Default, PartialEq)]
struct Robots {
    rules: Vec<(bool, String)>,
}

impl Robots {
    pub(crate) fn parse(text: &str) -> Self {
        let mut rules = Vec::new();
        let (mut ours, mut in_group, mut seen_rule) = (false, false, false);
        for line in text.lines() {
            let line = line.split('#').next().unwrap_or("").trim();
            let Some((k, v)) = line.split_once(':') else {
                continue;
            };
            let (k, v) = (k.trim().to_ascii_lowercase(), v.trim());
            match k.as_str() {
                "user-agent" => {
                    if seen_rule || !in_group {
                        ours = false;
                    }
                    in_group = true;
                    seen_rule = false;
                    let v = v.to_ascii_lowercase();
                    ours |= v == "*" || v.starts_with("sinex-crawl");
                }
                "allow" | "disallow" => {
                    seen_rule = true;
                    if ours && !v.is_empty() {
                        rules.push((k == "allow", v.to_owned()));
                    }
                }
                _ => {}
            }
        }
        Self { rules }
    }

    pub(crate) fn permits(&self, path: &str) -> bool {
        self.rules
            .iter()
            .filter(|(_, prefix)| path.starts_with(prefix.as_str()))
            .max_by_key(|(allow, prefix)| (prefix.len(), *allow))
            .is_none_or(|(allow, _)| *allow)
    }
}

pub struct Crawl {
    pub urls: Vec<String>,
    initial_material: Option<Option<MaterialId>>,
    /// Retries already queued per URL in this crawl.
    retries: BTreeMap<String, u32>,
    /// Pause between two requests to the same host.
    pub pause: Duration,
    pub host: String,
    robots: Mutex<BTreeMap<String, Robots>>,
    last: Mutex<BTreeMap<String, Instant>>,
    /// A host's work waits until then, after it asked for a pause.
    backoff: Mutex<BTreeMap<String, Instant>>,
    agent: ureq::Agent,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Cursor {
    /// The next URL in the list to consider.
    pub next: usize,
    pub material: Option<MaterialId>,
    pub part_index: u32,
}

impl Crawl {
    pub fn new(urls: Vec<String>, pause: Duration, host: String) -> Self {
        let agent = ureq::Agent::config_builder()
            .user_agent(USER_AGENT)
            .timeout_global(Some(Duration::from_secs(60)))
            .http_status_as_error(false)
            .build()
            .into();
        Self {
            urls,
            initial_material: None,
            retries: BTreeMap::new(),
            pause,
            host,
            robots: Mutex::new(BTreeMap::new()),
            last: Mutex::new(BTreeMap::new()),
            backoff: Mutex::new(BTreeMap::new()),
            agent,
        }
    }

    fn input(&self) -> InputRef {
        InputRef {
            kind: "api".into(),
            locator: "crawl:browser-history".into(),
            host: self.host.clone(),
        }
    }

    fn wait_turn(&self, host: &str) {
        let pause = self
            .last
            .lock()
            .expect("lock")
            .get(host)
            .map(|t| self.pause.saturating_sub(t.elapsed()))
            .unwrap_or_default();
        let backoff = self
            .backoff
            .lock()
            .expect("lock")
            .get(host)
            .map(|until| until.saturating_duration_since(Instant::now()))
            .unwrap_or_default();
        let wait = pause.max(backoff);
        std::thread::sleep(wait);
        self.last
            .lock()
            .expect("lock")
            .insert(host.to_owned(), Instant::now());
    }

    /// The host's rules, or why they could not be read: an unreadable file
    /// leaves the host's URLs unavailable rather than blocked.
    fn robots(&self, scheme: &str, host: &str) -> Result<Robots, String> {
        if let Some(r) = self.robots.lock().expect("lock").get(host) {
            return Ok(r.clone());
        }
        self.wait_turn(host);
        // RFC 9309: a file that is unavailable (4xx, or redirects that do not
        // end) sets no rules; one that is unreachable (5xx, a failed
        // connection or body) disallows everything, so nothing on the host
        // is fetched and its URLs are unavailable. That failure is not
        // remembered, so a later URL on the host asks again.
        let robots = match self
            .agent
            .get(&format!("{scheme}://{host}/robots.txt"))
            .call()
        {
            Ok(mut r) if r.status().is_success() => match r.body_mut().read_to_string() {
                Ok(text) => Robots::parse(&text),
                Err(error) => return Err(format!("robots.txt body: {error}")),
            },
            Ok(r) if !r.status().is_server_error() => Robots::default(),
            Ok(r) => return Err(format!("robots.txt answered {}", r.status())),
            Err(error) => return Err(format!("robots.txt: {error}")),
        };
        self.robots
            .lock()
            .expect("lock")
            .insert(host.to_owned(), robots.clone());
        Ok(robots)
    }

    /// One request for `url`: status, final URL, content type, the body as
    /// far as it arrived, the error and the outcome.
    fn fetch(&mut self, url: &str, host: &str) -> Attempt {
        let mut attempt = Attempt {
            status: 0,
            final_url: url.to_owned(),
            content_type: None,
            body: Vec::new(),
            error: None,
            outcome: "unavailable",
        };
        let mut response = match self.agent.get(url).call() {
            Ok(response) => response,
            Err(error) => {
                attempt.error = Some(error.to_string());
                return attempt;
            }
        };
        use std::io::Read;
        use ureq::ResponseExt;
        attempt.final_url = response.get_uri().to_string();
        attempt.content_type = response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        attempt.status = response.status().as_u16();
        let retry_after = response
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(Duration::from_secs);
        // Read into a buffer that keeps what arrived when the body fails.
        let read = response
            .body_mut()
            .with_config()
            .limit(u64::MAX)
            .reader()
            .read_to_end(&mut attempt.body);
        let asked_to_retry = attempt.status == 429 || response.status().is_server_error();
        attempt.outcome = match read {
            Err(error) => {
                attempt.error = Some(error.to_string());
                "incomplete"
            }
            Ok(_) if asked_to_retry => "retry",
            Ok(_) => "complete",
        };
        if asked_to_retry || attempt.outcome == "incomplete" {
            let wait = retry_after.unwrap_or(self.pause);
            let tries = self.retries.entry(url.to_owned()).or_default();
            if wait <= LONGEST_WAIT && *tries < RETRIES_PER_CRAWL {
                *tries += 1;
                self.backoff
                    .lock()
                    .expect("lock")
                    .insert(host.to_owned(), Instant::now() + wait);
                self.urls.push(url.to_owned());
            }
        }
        attempt
    }
}

struct Attempt {
    status: u16,
    final_url: String,
    content_type: Option<String>,
    body: Vec<u8>,
    error: Option<String>,
    outcome: &'static str,
}

impl sinex_source_core::Reader for Crawl {
    /// Fetch the next permitted URL after the cursor and store it.
    fn poll(&mut self, cursor: &Value) -> Result<Acquired, DriverError> {
        let previous: Cursor = if cursor.is_null() {
            Cursor::default()
        } else {
            serde_json::from_value(cursor.clone())
                .map_err(|e| DriverError::Cursor(e.to_string()))?
        };
        let initial = *self.initial_material.get_or_insert(previous.material);
        let mut index = if previous.material == initial {
            0
        } else {
            previous.next
        };
        while let Some(url) = self.urls.get(index).cloned() {
            index += 1;
            let Some((scheme, host, path)) = split(&url) else {
                continue;
            };
            let fetched_at;
            let attempt = match self.robots(&scheme, &host) {
                Ok(robots) if !robots.permits(&path) => {
                    fetched_at = Timestamp::now();
                    Attempt {
                        status: 0,
                        final_url: url.clone(),
                        content_type: None,
                        body: Vec::new(),
                        error: None,
                        outcome: "blocked",
                    }
                }
                Ok(_) => {
                    self.wait_turn(&host);
                    fetched_at = Timestamp::now();
                    self.fetch(&url, &host)
                }
                Err(error) => {
                    fetched_at = Timestamp::now();
                    Attempt {
                        status: 0,
                        final_url: url.clone(),
                        content_type: None,
                        body: Vec::new(),
                        error: Some(error),
                        outcome: "unavailable",
                    }
                }
            };
            let Attempt {
                status,
                final_url,
                content_type,
                body,
                error,
                outcome,
            } = attempt;
            let manifest = sinex_model::Manifest::from_json(json!({
                "url": url, "final_url": final_url, "status": status, "content_type": content_type,
                "error": error, "outcome": outcome, "fetched_at_ns": fetched_at.unix_ns().to_string(),
                "read_at_ns": i64::try_from(fetched_at.unix_ns()).unwrap_or(i64::MAX),
                "media_type": content_type.clone().unwrap_or_else(|| "application/octet-stream".into()),
            }));
            let id = MaterialId::new();
            let part_index = if previous.material.is_some() {
                previous.part_index + 1
            } else {
                0
            };
            let next = Cursor {
                next: index,
                material: Some(id),
                part_index,
            };
            let size = body.len() as u64;
            return Ok(Acquired {
                memory: None,
                input: self.input(),
                observation: ObservationFacts {
                    observed_at: Some(fetched_at),
                    size: Some(size),
                    changed: true,
                    ..Default::default()
                },
                revision: RevisionChange::Snapshot,
                material: Some(NewMaterial {
                    id,
                    records: vec![(0, body.len())],
                    bytes: body,
                    stored: None,
                    part_index,
                    previous_part: previous.material,
                    reading_order: sinex_source_core::drivers::reading_order(&manifest),
                    manifest,
                    cursor_at: Box::new({
                        let cursor =
                            move |_| serde_json::to_value(&next).expect("cursor serializes");
                        move |end| Ok(cursor(end))
                    }),
                    aligned: false,
                    removed: Vec::new(),

                    owned_files: Vec::new(),
                }),
                cursor_without_material: Value::Null,
            });
        }
        Ok(Acquired {
            memory: None,
            input: self.input(),
            observation: ObservationFacts {
                observed_at: Some(Timestamp::now()),
                changed: false,
                ..Default::default()
            },
            revision: RevisionChange::Same,
            material: None,
            cursor_without_material: serde_json::to_value(Cursor {
                next: index,
                ..previous
            })
            .expect("cursor serializes"),
        })
    }
}

/// The text of the first `<title>` in an HTML body.
pub fn title(body: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(body);
    let lower = text.to_ascii_lowercase();
    let start = lower.find("<title")?;
    let open_end = start + lower[start..].find('>')? + 1;
    let close = open_end + lower[open_end..].find("</title")?;
    let t = text[open_end..close]
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let t = sinex_source_core::markup::decode(&t);
    (!t.is_empty()).then_some(t)
}

pub struct PageParser;

impl StatelessParser for PageParser {
    type Record<'a> = &'a [u8];
    type Payload = PageFetched;

    /// Each fetch is its own response observation, even when two responses
    /// carry equal bytes (a 429 and the later 200 can): the attempt's URL,
    /// status, outcome and time distinguish it, so admission does not take
    /// the later attempt for a repeat of the earlier one.
    fn contextualize_hash(
        &self,
        hash: blake3::Hash,
        context: &sinex_source_core::RecordContext<'_>,
    ) -> blake3::Hash {
        let mut hasher = blake3::Hasher::new();
        hasher.update(hash.as_bytes());
        for field in ["url", "status", "outcome", "error", "fetched_at_ns"] {
            hasher.update(context.manifest.detail(field).to_string().as_bytes());
            hasher.update(&[0]);
        }
        hasher.finalize()
    }

    fn parse(
        &self,
        body: &&[u8],
        context: &RecordContext<'_>,
    ) -> Result<Vec<PageFetched>, RecordError> {
        let m = &context.manifest.details;
        let s = |k: &str| m.str(k).map(str::to_owned);
        let fetched_at = s("fetched_at_ns")
            .and_then(|n| n.parse::<i128>().ok())
            .and_then(|n| Timestamp::from_unix_ns(n).ok())
            .record("fetch has no time")?;
        let content_type = s("content_type");
        let html = content_type.as_deref().is_some_and(|c| c.contains("html"));
        let url = s("url").record("fetch has no URL")?;
        let status = m
            .u64("status")
            .and_then(|n| u16::try_from(n).ok())
            .unwrap_or(0);
        let error = s("error");
        // Materials stored before outcomes were recorded say only status and
        // error; the outcome follows from them the same way.
        let outcome = s("outcome").unwrap_or_else(|| {
            match (status, &error) {
                (0, _) => "unavailable",
                (_, Some(_)) => "incomplete",
                (429 | 500..=599, None) => "retry",
                _ => "complete",
            }
            .into()
        });
        Ok(vec![PageFetched {
            final_url: s("final_url").unwrap_or_else(|| url.clone()),
            url,
            fetched_at,
            status,
            content_type,
            bytes: body.len() as u64,
            title: if html && outcome == "complete" {
                title(body)
            } else {
                None
            },
            outcome,
            error,
        }])
    }
}

input_format! {
    /// Crawl materials are replayed with the parser; URLs reach the command's reader in memory.
    pub FORMAT = "page-crawl" {
    specs: [SPEC],
    parser: |_b| Stateless(PageParser),
    discovery: DiscoverySpec::system(&[]),
    plan: none,
    reader: none,
} }

#[cfg(test)]
mod tests;
