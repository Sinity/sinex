//! Live mail over IMAP: new messages in a mailbox, fetched by UID after the
//! cursor, waiting with IDLE between polls when the server supports it. Gmail
//! and other providers that refuse password logins take an OAuth access token
//! (SASL `XOAUTH2`).
//!
//! Each poll stores one batch of messages as one material: the messages'
//! exact bytes back to back, each one a record, listed in the manifest so a
//! replay finds the same records. The cursor is the mailbox's UIDVALIDITY and
//! the next UID; a changed UIDVALIDITY means the server renumbered the
//! mailbox. Accepted mailboxes start over under the new numbering. A waiting
//! history cannot be distinguished from new messages after a renumbering.
//!
//! The reader remembers where each message it read is stored, by UID. Each
//! poll asks the server which of those UIDs it still holds (`UID SEARCH`);
//! a message expunged since is recorded as removed at the source, and its
//! UID is listed in the manifest (`expunged`) of the poll's material, which
//! then may hold no message at all. The reader saves what it remembers with
//! the cursor on the cadence of [`sinex_source_core::drivers::memory_due`] and rebuilds
//! it after a restart from that and the materials after it.
//!
//! What it remembers belongs to one numbering of the mailbox (one
//! UIDVALIDITY). When the server renumbers, the poll that sees it records a
//! gap (a `capture.gap` with reason `provider`: what changed in between is
//! not known), forgets every UID of the old numbering and reads the mailbox
//! from the start; stored mail keeps its readings. A saved memory names the
//! numbering it was made under and is used only for that one. A removal is
//! taken from a `UID SEARCH` answer of the same numbering that lists the
//! UIDs present; a missing or malformed answer fails the poll and removes
//! nothing.
//!
//! A message is fetched with its flags, which are stored beside its bytes in
//! the material's manifest and read into the message. Each poll asks for the
//! flags of the messages already read (`UID FETCH 1:n (UID FLAGS)`) and
//! compares them with what it last saw: a message whose flags changed is
//! fetched again, at most a batch of them per poll, and read as a newer
//! reading of the same message. A message read before flags were kept takes
//! the flags the server gives without being read again. `\Recent` belongs to
//! a session, not to the message, and is left out.
//!
//! Credentials come from files (`password_file`, `token_file`), never from
//! the configuration itself, and never appear in errors.
//!
//! The client is a small synchronous IMAP4rev1 client (RFC 3501): the
//! commands live mail needs (LOGIN or AUTHENTICATE XOAUTH2, SELECT, UID
//! FETCH, IDLE, LOGOUT) over TLS (rustls) or, for tests, plain TCP.
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sinex_model::Class;
use sinex_model::{InputRef, MaterialId, ObservationFacts, RevisionChange, Timestamp};
use sinex_source_core::InputFormat;
use sinex_source_core::Stateless;
use sinex_source_core::binding;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::{Acquired, DriverError, NewMaterial};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use std::collections::{BTreeMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

pub const SPEC: SourceSpec = SourceSpec {
    name: "communication.imap",
    intake: Intake::Input(Shape::ApiCursor),
    expect: Expectation::cadence_hours(1),
    purpose: "mail recall and correspondence history",
    parser: "rfc5322-mail",
    parser_version: 6,
    event_types: &["mail.message", "capture.gap"],
    framer: sinex_source_core::Framer::export(
        sinex_source_core::drivers::export_archive::Framing::Whole,
    ),
    ..SourceSpec::of_class(Class::Guarded)
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ImapConfig {
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    pub username: String,
    /// A file holding the password (`LOGIN`).
    #[serde(default)]
    pub password_file: Option<PathBuf>,
    /// A file holding an OAuth access token (`AUTHENTICATE XOAUTH2`); used
    /// instead of the password when set.
    #[serde(default)]
    pub token_file: Option<PathBuf>,
    #[serde(default = "default_mailbox")]
    pub mailbox: String,
    /// Implicit TLS (port 993). Stateless TCP only for tests on loopback.
    #[serde(default = "yes")]
    pub tls: bool,
    /// Messages per material.
    #[serde(default = "default_batch")]
    pub batch: u32,
    /// How long IDLE waits for news before a poll returns empty.
    #[serde(default = "default_idle")]
    pub idle_seconds: u64,
}

fn default_port() -> u16 {
    993
}
fn default_mailbox() -> String {
    "INBOX".into()
}
fn yes() -> bool {
    true
}
fn default_batch() -> u32 {
    200
}
fn default_idle() -> u64 {
    0
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Cursor {
    pub uid_validity: Option<u32>,
    pub uid_next: u32,
    /// First UID after the waiting history, in this numbering only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub follow_from_uid: Option<u32>,
    pub material: Option<MaterialId>,
    pub part_index: u32,
    /// How many bytes of `material` were admitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub through: Option<usize>,
    /// The part at whose end the reader last saved what it remembers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_part: Option<u32>,
    /// Messages read or expunged since that part.
    #[serde(default)]
    pub changed_since_memory: u64,
}

/// Where each message the reader read is stored, by UID.
pub type Known = BTreeMap<u32, sinex_model::RecordLocation>;

/// A digest of each read message's flags as last seen, by UID. A message read
/// before flags were kept has none until the server is next asked.
pub type Flags = BTreeMap<u32, u64>;

/// What one poll produced, what the reader remembers once its material is
/// admitted (`None` when it produced none), and the flags it has now seen.
pub struct Polled {
    pub acquired: Acquired,
    pub known: Option<Known>,
    pub flags: Flags,
}

/// The flags a `FETCH` response line gives, sorted; `None` when it names
/// none. `\Recent` is a property of the session and is left out.
fn flags_in(text: &str) -> Option<Vec<String>> {
    let rest = &text[text.find("FLAGS (")? + "FLAGS (".len()..];
    let mut flags: Vec<String> = rest[..rest.find(')')?]
        .split_whitespace()
        .filter(|flag| !flag.eq_ignore_ascii_case("\\Recent"))
        .map(str::to_owned)
        .collect();
    flags.sort();
    flags.dedup();
    Some(flags)
}

/// The digest of a message's flags; never zero, which a saved memory uses
/// for a message whose flags are not known.
fn flags_digest<S: AsRef<str>>(flags: &[S]) -> u64 {
    let mut hasher = blake3::Hasher::new();
    for flag in flags {
        hasher.update(flag.as_ref().as_bytes());
        hasher.update(b"\0");
    }
    u64::from_le_bytes(
        hasher.finalize().as_bytes()[..8]
            .try_into()
            .expect("eight bytes"),
    )
    .max(1)
}

/// A message as fetched: its UID, its flags when the server gave them, and
/// its bytes.
type Fetched = (u32, Option<Vec<String>>, Vec<u8>);

/// The messages a `UID FETCH ... (UID FLAGS BODY.PEEK[])` answer holds.
fn fetched(lines: Vec<Line>, wanted: impl Fn(u32) -> bool) -> Vec<Fetched> {
    let mut messages = Vec::new();
    for line in lines {
        let flags = flags_in(&line.text);
        if let (Some(uid), Some(body)) = (
            number_after(&line.text, "UID"),
            line.literals.into_iter().next(),
        ) && wanted(uid)
        {
            messages.push((uid, flags, body));
        }
    }
    messages.sort_by_key(|(uid, ..)| *uid);
    messages
}

trait Stream: Read + Write + Send {}
impl<T: Read + Write + Send> Stream for T {}

struct Connection {
    reader: BufReader<Box<dyn Stream>>,
    tag: u32,
}

fn io(context: &str, e: impl std::fmt::Display) -> DriverError {
    DriverError::Read(format!("IMAP {context}: {e}"))
}

/// One untagged or tagged response line, with any literals it carries.
struct Line {
    text: String,
    literals: Vec<Vec<u8>>,
}

impl Connection {
    fn open(cfg: &ImapConfig) -> Result<Self, DriverError> {
        let timeout = cfg
            .idle_seconds
            .max(60)
            .checked_add(30)
            .ok_or_else(|| io("idle timeout", "outside the clock's range"))?;
        let tcp =
            TcpStream::connect((cfg.host.as_str(), cfg.port)).map_err(|e| io("connect", e))?;
        tcp.set_read_timeout(Some(Duration::from_secs(timeout)))
            .map_err(|e| io("connect", e))?;
        let stream: Box<dyn Stream> = if cfg.tls {
            let roots = rustls::RootCertStore {
                roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
            };
            let config = rustls::ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            let name = rustls::pki_types::ServerName::try_from(cfg.host.clone())
                .map_err(|e| io("server name", e))?;
            let conn =
                rustls::ClientConnection::new(Arc::new(config), name).map_err(|e| io("TLS", e))?;
            Box::new(rustls::StreamOwned::new(conn, tcp))
        } else {
            Box::new(tcp)
        };
        let mut c = Self {
            reader: BufReader::new(stream),
            tag: 0,
        };
        let greeting = c.read_line()?;
        if !greeting.text.starts_with("* OK") && !greeting.text.starts_with("* PREAUTH") {
            return Err(io("greeting", &greeting.text));
        }
        Ok(c)
    }

    /// Read one response line, following `{n}` literals into the next bytes.
    fn read_line(&mut self) -> Result<Line, DriverError> {
        let mut text = String::new();
        let mut literals = Vec::new();
        loop {
            let mut raw = Vec::new();
            let n = self
                .reader
                .read_until(b'\n', &mut raw)
                .map_err(|e| io("read", e))?;
            if n == 0 {
                return Err(io("read", "connection closed"));
            }
            let chunk = String::from_utf8_lossy(&raw)
                .trim_end_matches(['\r', '\n'])
                .to_owned();
            let literal = chunk
                .strip_suffix('}')
                .and_then(|s| s.rsplit_once('{'))
                .and_then(|(_, n)| n.parse::<usize>().ok());
            text.push_str(&chunk);
            match literal {
                Some(len) => {
                    // The length is the server's claim: read what arrives.
                    let mut bytes = Vec::new();
                    (&mut self.reader)
                        .take(len as u64)
                        .read_to_end(&mut bytes)
                        .map_err(|e| io("read literal", e))?;
                    if bytes.len() != len {
                        return Err(io(
                            "read literal",
                            format!("connection closed after {} of {len} bytes", bytes.len()),
                        ));
                    }
                    literals.push(bytes);
                }
                None => return Ok(Line { text, literals }),
            }
        }
    }

    fn send(&mut self, command: &str) -> Result<String, DriverError> {
        self.tag += 1;
        let tag = format!("a{}", self.tag);
        let w = self.reader.get_mut();
        w.write_all(format!("{tag} {command}\r\n").as_bytes())
            .map_err(|e| io("write", e))?;
        w.flush().map_err(|e| io("write", e))?;
        Ok(tag)
    }

    /// Run a command; return its untagged responses, failing on NO/BAD.
    /// `what` names the command in errors (never its arguments: they can hold
    /// credentials).
    fn run(&mut self, command: &str, what: &str) -> Result<Vec<Line>, DriverError> {
        let tag = self.send(command)?;
        let mut out = Vec::new();
        loop {
            let line = self.read_line()?;
            if let Some(rest) = line.text.strip_prefix(&format!("{tag} ")) {
                return if rest.starts_with("OK") {
                    Ok(out)
                } else {
                    Err(io(what, rest))
                };
            }
            out.push(line);
        }
    }
}

fn quote(s: &str) -> String {
    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
}

fn number_after(text: &str, key: &str) -> Option<u32> {
    let i = text.find(key)? + key.len();
    text[i..]
        .trim_start()
        .split(|c: char| !c.is_ascii_digit())
        .next()?
        .parse()
        .ok()
}

pub struct ImapMail {
    pub config: ImapConfig,
    pub host: String,
}

impl ImapMail {
    fn input(&self) -> InputRef {
        InputRef {
            kind: "imap".into(),
            locator: format!(
                "imap://{}@{}/{}",
                self.config.username, self.config.host, self.config.mailbox
            ),
            host: self.host.clone(),
        }
    }

    fn login(&self, c: &mut Connection) -> Result<(), DriverError> {
        let read = |p: &PathBuf| {
            std::fs::read_to_string(p)
                .map(|s| s.trim().to_owned())
                .map_err(|e| io("credentials", format!("{}: {e}", p.display())))
        };
        if let Some(token_file) = &self.config.token_file {
            let token = read(token_file)?;
            let response = base64::engine::general_purpose::STANDARD.encode(format!(
                "user={}\x01auth=Bearer {token}\x01\x01",
                self.config.username
            ));
            c.run(&format!("AUTHENTICATE XOAUTH2 {response}"), "authenticate")?;
        } else {
            let password = self
                .config
                .password_file
                .as_ref()
                .ok_or_else(|| io("credentials", "neither password_file nor token_file is set"))
                .and_then(read)?;
            c.run(
                &format!(
                    "LOGIN {} {}",
                    quote(&self.config.username),
                    quote(&password)
                ),
                "login",
            )?;
        }
        Ok(())
    }

    fn select(&self) -> Result<(Connection, Vec<Line>), DriverError> {
        let mut c = Connection::open(&self.config)?;
        self.login(&mut c)?;
        let selected = c.run(&format!("SELECT {}", quote(&self.config.mailbox)), "select")?;
        Ok((c, selected))
    }

    /// Fetch the next batch of messages after the cursor, and find which of
    /// the `known` messages were expunged; when nothing changed, wait with
    /// IDLE for `idle_seconds` (when set) and look once more.
    pub fn poll(
        &self,
        clock: sinex_source_core::Clock,
        cursor: &Value,
        known: &Known,
        flags: &Flags,
    ) -> Result<Polled, DriverError> {
        let mut flags = flags.clone();
        let previous: Cursor = if cursor.is_null() {
            Cursor::default()
        } else {
            serde_json::from_value(cursor.clone())
                .map_err(|e| DriverError::Cursor(e.to_string()))?
        };
        let (mut c, mut selected) = self.select()?;
        let server_next = selected
            .iter()
            .find_map(|l| number_after(&l.text, "UIDNEXT"));
        let selected_validity = selected
            .iter()
            .find_map(|l| number_after(&l.text, "UIDVALIDITY"));
        if server_next.is_some_and(|n| n <= previous.uid_next.max(1))
            && (previous.uid_validity.is_none() || previous.uid_validity == selected_validity)
            && self.config.idle_seconds > 0
        {
            let tag = c.send("IDLE")?;
            if !c.read_line()?.text.starts_with('+') {
                return Err(io("idle", "expected a continuation"));
            }
            let deadline = std::time::Instant::now()
                .checked_add(Duration::from_secs(self.config.idle_seconds))
                .ok_or_else(|| io("idle deadline", "outside the monotonic clock's range"))?;
            while std::time::Instant::now() < deadline {
                match c.read_line() {
                    Ok(l)
                        if l.text.contains("EXISTS")
                            || l.text.contains("EXPUNGE")
                            || l.text.contains("FETCH") =>
                    {
                        break;
                    }
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
            let w = c.reader.get_mut();
            w.write_all(b"DONE\r\n")
                .and_then(|()| w.flush())
                .map_err(|e| io("end IDLE", e))?;
            // Drain untagged updates through the IDLE completion before SELECT.
            while !c.read_line()?.text.starts_with(&tag) {}
            selected = c.run(&format!("SELECT {}", quote(&self.config.mailbox)), "select")?;
        }
        let uid_validity = selected
            .iter()
            .find_map(|l| number_after(&l.text, "UIDVALIDITY"));
        let server_next = selected
            .iter()
            .find_map(|l| number_after(&l.text, "UIDNEXT"));
        // A renumbered mailbox: start over, and its old UIDs say nothing.
        let renumbered = previous.uid_validity.is_some() && previous.uid_validity != uid_validity;
        if uid_validity.is_none() {
            // Without it nothing says which numbering the UIDs belong to.
            // A disconnect during logout must not hide the missing UIDVALIDITY.
            c.run("LOGOUT", "logout").ok();
            return Err(io("select", "the server gave no UIDVALIDITY"));
        }
        if renumbered && previous.follow_from_uid.is_some() {
            c.run("LOGOUT", "logout").ok();
            return Err(io(
                "select",
                "UIDVALIDITY changed while mailbox history waits",
            ));
        }
        // Read messages whose flags are no longer the ones last seen.
        let mut changed: Vec<u32> = Vec::new();
        let expunged: Vec<u32> = match known.keys().next_back() {
            Some(highest) if !renumbered => {
                let first = previous.follow_from_uid.unwrap_or(1);
                let present = search(&mut c, first, *highest)?;
                for line in c.run(&format!("UID FETCH {first}:{highest} (UID FLAGS)"), "flags")? {
                    let (Some(uid), Some(now)) =
                        (number_after(&line.text, "UID"), flags_in(&line.text))
                    else {
                        continue;
                    };
                    if !known.contains_key(&uid) || !present.contains(&uid) {
                        continue;
                    }
                    let now = flags_digest(&now);
                    match flags.get(&uid) {
                        Some(seen) if *seen != now => changed.push(uid),
                        Some(_) => {}
                        // Read before flags were kept: these are its flags.
                        None => {
                            flags.insert(uid, now);
                        }
                    }
                }
                known
                    .keys()
                    .filter(|uid| !present.contains(uid))
                    .copied()
                    .collect()
            }
            _ => Vec::new(),
        };
        if renumbered {
            flags.clear();
        }
        changed.sort_unstable();
        changed.dedup();
        // The rest stay as last seen and come with the next poll.
        changed.truncate(self.config.batch.max(1) as usize);
        let start = first_uid(&previous, uid_validity);
        let window_end = start.saturating_add(self.config.batch.max(1) - 1);
        let known_next = server_next.filter(|n| *n > start);
        let end = known_next.map_or(window_end, |n| window_end.min(n - 1));
        let messages = fetched(
            c.run(
                &format!("UID FETCH {start}:{end} (UID FLAGS BODY.PEEK[])"),
                "fetch",
            )?,
            |uid| uid >= start && uid <= end,
        );
        // Each message whose flags changed, again with the flags it has now.
        let again = if changed.is_empty() {
            Vec::new()
        } else {
            let set = changed
                .iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(",");
            fetched(
                c.run(&format!("UID FETCH {set} (UID FLAGS BODY.PEEK[])"), "fetch")?,
                |uid| changed.binary_search(&uid).is_ok(),
            )
        };
        // Only an advertised assigned range permits skipping absent UIDs.
        // Without it, future messages could still receive those identifiers.
        let examined_next = known_next.map_or(start, |_| end.saturating_add(1));
        // The completed read is valid even if the server closes before BYE.
        c.run("LOGOUT", "logout").ok();
        let now = clock();
        if messages.is_empty() && again.is_empty() && expunged.is_empty() && !renumbered {
            let next = Cursor {
                uid_validity,
                uid_next: examined_next,
                ..previous
            };
            let acquired = Acquired {
                memory: None,
                input: self.input(),
                observation: ObservationFacts {
                    observed_at: Some(now),
                    changed: false,
                    ..Default::default()
                },
                revision: RevisionChange::Same,
                material: None,
                cursor_without_material: serde_json::to_value(next).expect("cursor serializes"),
            };
            return Ok(Polled {
                acquired,
                known: None,
                flags,
            });
        }
        let last_uid = messages.last().map(|(uid, ..)| *uid);
        let mut bytes = Vec::new();
        let mut records = Vec::new();
        let mut uids = Vec::new();
        // Each record's flags, beside its UID; `None` where the server gave
        // none.
        let mut record_flags: Vec<Option<Vec<String>>> = Vec::new();
        if renumbered {
            // The first record of the new numbering's first material: what
            // the server said, read as a gap. It has no UID.
            bytes.extend_from_slice(
                json!({"mailbox": self.config.mailbox,
                    "uid_validity_before": previous.uid_validity, "uid_validity": uid_validity})
                .to_string()
                .as_bytes(),
            );
            records.push((0, bytes.len()));
            uids.push(NO_UID);
            record_flags.push(None);
        }
        // New messages, then the ones read again for their flags.
        for (uid, message_flags, body) in messages.iter().chain(&again) {
            let start = bytes.len();
            bytes.extend_from_slice(body);
            records.push((start, bytes.len()));
            uids.push(*uid);
            record_flags.push(message_flags.clone());
        }
        let members: Vec<_> = uids
            .iter()
            .zip(&records)
            .zip(&record_flags)
            .map(|((uid, (start, end)), message_flags)| {
                if *uid == NO_UID {
                    return json!({"path": RESET, "stream_offset": start, "length": end - start});
                }
                let mut member = json!({
                    "path": uid.to_string(), "stream_offset": start, "length": end - start,
                    "native_id": uid_validity.map(|validity| json!([
                        "imap", self.input().locator, validity, uid
                    ]).to_string()),
                });
                if let Some(message_flags) = message_flags {
                    member["flags"] = json!(message_flags);
                }
                member
            })
            .collect();
        let manifest = sinex_model::Manifest::from_json(json!({
            "account": self.config.username,
            "media_type": "message/rfc822", "members": members,
            "mailbox": self.config.mailbox, "uid_validity": uid_validity, "uids": uids,
            "flags": record_flags,
            "expunged": expunged,
            "records": records, "read_at_ns": i64::try_from(now.unix_ns()).unwrap_or(i64::MAX),
        }));
        let id = MaterialId::new();
        let removed = expunged
            .iter()
            .filter_map(|uid| known.get(uid))
            .copied()
            .collect();
        let mut remembered = if renumbered {
            Known::new()
        } else {
            known.clone()
        };
        for uid in &expunged {
            remembered.remove(uid);
            flags.remove(uid);
        }
        for ((uid, (record_start, _)), message_flags) in
            uids.iter().zip(&records).zip(&record_flags)
        {
            if *uid == NO_UID {
                continue;
            }
            if let Some(message_flags) = message_flags {
                flags.insert(*uid, flags_digest(message_flags));
            }
            remembered.insert(
                *uid,
                sinex_model::RecordLocation {
                    material: id,
                    record_offset: *record_start as u64,
                },
            );
        }
        let part_index = if previous.material.is_some() {
            previous
                .part_index
                .checked_add(1)
                .ok_or_else(|| DriverError::Cursor("IMAP part index overflow".into()))?
        } else {
            0
        };
        let changed = previous
            .changed_since_memory
            .saturating_add((uids.len() + expunged.len()) as u64);
        let save = sinex_source_core::drivers::memory_due(
            part_index,
            previous.memory_part,
            changed,
            remembered.len() as u64,
        );
        let next = Cursor {
            uid_validity,
            follow_from_uid: previous.follow_from_uid,
            uid_next: last_uid.map_or(examined_next, |last| {
                examined_next.max(last.saturating_add(1))
            }),
            material: Some(id),
            part_index,
            through: Some(bytes.len()),
            memory_part: if save {
                Some(part_index)
            } else {
                previous.memory_part
            },
            changed_since_memory: if save { 0 } else { changed },
        };
        let length = bytes.len();
        let size = length as u64;
        let cursor_records = records.clone();
        let memory = save.then(|| memory_of(&remembered, &flags, uid_validity));
        let acquired = Acquired {
            memory: memory.map(|bytes| sinex_model::ReaderMemory {
                material: id,
                bytes,
            }),
            input: self.input(),
            observation: ObservationFacts {
                observed_at: Some(now),
                size: Some(size),
                changed: true,
                ..Default::default()
            },
            revision: RevisionChange::Snapshot,
            material: Some(NewMaterial {
                id,
                bytes,
                stored: None,
                records,
                part_index,
                previous_part: previous.material,
                reading_order: sinex_source_core::drivers::reading_order(&manifest),
                manifest,
                cursor_at: std::sync::Arc::new(move |end| {
                    at(&next, start, &cursor_records, end)
                        .map(|cursor| serde_json::to_value(cursor).expect("cursor serializes"))
                }),
                aligned: false,
                removed,
                owned_files: Vec::new(),
            }),
            cursor_without_material: Value::Null,
        };
        Ok(Polled {
            acquired,
            known: Some(remembered),
            flags,
        })
    }
}

/// The UIDs up to `highest` the selected mailbox holds. The answer decides
/// which stored messages are gone, so it has to be there and whole: without a
/// `SEARCH` response, or with one that holds anything but UIDs, nothing is
/// known and the poll fails.
fn search(c: &mut Connection, first: u32, highest: u32) -> Result<HashSet<u32>, DriverError> {
    let mut present = HashSet::new();
    let mut answered = false;
    for line in c.run(&format!("UID SEARCH UID {first}:{highest}"), "search")? {
        if let Some(rest) = line.text.strip_prefix("* SEARCH") {
            answered = true;
            for uid in rest.split_whitespace() {
                present.insert(uid.parse::<u32>().map_err(|e| {
                    io(
                        "search",
                        format!("the answer holds something that is not a UID: {e}"),
                    )
                })?);
            }
        }
    }
    if !answered {
        return Err(io("search", "the server gave no SEARCH answer"));
    }
    Ok(present)
}

/// The UID slot of a record that is no message (the gap of a renumbering).
/// Message UIDs start at one.
const NO_UID: u32 = 0;
/// The member path of the record a renumbering leaves.
const RESET: &str = "uidvalidity-reset";

sinex_model::payload_enum! {
    #[derive(Clone, Debug, PartialEq)]
    pub enum ImapRecord {
        Mail(sinex_model::event_types::communication::MailMessage),
        Gap(sinex_model::event_types::capture::Gap),
    }
}

/// The mail parser, and the gap a renumbered mailbox leaves.
pub struct ImapParser;

impl sinex_source_core::StatelessParser for ImapParser {
    type Record<'a> = &'a [u8];
    type Payload = ImapRecord;

    /// IMAP flags describe this observation alongside the RFC message.
    /// Their canonical order is saved in the material. Distinguish an
    /// explicit empty set from older observations that recorded no flags.
    fn contextualize_hash(
        &self,
        hash: blake3::Hash,
        context: &sinex_source_core::RecordContext<'_>,
    ) -> blake3::Hash {
        let Some(flags) = context
            .member
            .and_then(|m| m.details.get("flags"))
            .and_then(Value::as_array)
        else {
            return hash;
        };
        let mut revision = blake3::Hasher::new();
        revision.update(b"imap flags\0");
        revision.update(hash.as_bytes());
        revision.update(&serde_json::to_vec(flags).expect("IMAP flags serialize"));
        revision.finalize()
    }

    fn parse(
        &self,
        record: &&[u8],
        context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<Vec<ImapRecord>, sinex_source_core::RecordError> {
        use sinex_source_core::RecordResult;
        if context.member.is_some_and(|member| member.path == RESET) {
            serde_json::from_slice::<Value>(record).record("renumbering record is not JSON")?;
            let read_at = context
                .manifest
                .read_at_ns
                .and_then(|ns| Timestamp::from_unix_ns(i128::from(ns)).ok());
            return Ok(vec![ImapRecord::Gap(
                sinex_model::event_types::capture::Gap {
                    stream: format!(
                        "{}:{}",
                        SPEC.name,
                        context
                            .manifest
                            .detail("mailbox")
                            .as_str()
                            .unwrap_or_default()
                    ),
                    // What happened between the last read of the old numbering
                    // and this read is not known.
                    start: None,
                    end: read_at,
                    reason: "provider".into(),
                    sequence: None,
                },
            )]);
        }
        Ok(sinex_source_core::StatelessParser::parse(
            &super::mail::MailParser::default(),
            record,
            context,
        )?
        .into_iter()
        .map(ImapRecord::Mail)
        .collect())
    }
}

/// What a saved memory that names its numbering begins with, followed by the
/// UIDVALIDITY (four bytes, little-endian). Its entries hold no flags.
const MEMORY_OF_NUMBERING: &[u8] = b"imap uids of numbering\0";
/// The same for a memory whose entries end with the digest of the message's
/// flags (eight bytes, little-endian; zero when not known).
const MEMORY_WITH_FLAGS: &[u8] = b"imap uids and flags of numbering\0";

/// One entry of a saved memory: a UID, where its message is stored, and the
/// digest of its flags when the memory holds one.
type Remembered = (u32, sinex_model::RecordLocation, Option<u64>);

/// What the reader remembers, to save: the numbering it belongs to, then for
/// each UID in order, the UID (four bytes, little-endian), its material's ID
/// (sixteen), the record's record offset (eight) and the digest of its flags
/// (eight). Without a numbering only the first three, as before memories
/// named theirs.
fn memory_of(known: &Known, flags: &Flags, uid_validity: Option<u32>) -> Arc<[u8]> {
    let mut bytes = Vec::with_capacity(MEMORY_WITH_FLAGS.len() + 4 + known.len() * 36);
    if let Some(validity) = uid_validity {
        bytes.extend_from_slice(MEMORY_WITH_FLAGS);
        bytes.extend_from_slice(&validity.to_le_bytes());
    }
    for (uid, location) in known {
        bytes.extend_from_slice(&uid.to_le_bytes());
        bytes.extend_from_slice(location.material.0.as_bytes());
        bytes.extend_from_slice(&location.record_offset.to_le_bytes());
        if uid_validity.is_some() {
            bytes.extend_from_slice(&flags.get(uid).copied().unwrap_or(0).to_le_bytes());
        }
    }
    bytes.into()
}

/// A saved memory: the numbering it names (`None` for one saved before
/// memories named theirs) and its entries.
fn read_memory(memory: &[u8]) -> Result<(Option<u32>, Vec<Remembered>), DriverError> {
    let (named, with_flags) = match memory.strip_prefix(MEMORY_WITH_FLAGS) {
        Some(named) => (Some(named), true),
        None => (memory.strip_prefix(MEMORY_OF_NUMBERING), false),
    };
    let (validity, mut rest) = match named {
        Some(named) if named.len() >= 4 => (
            Some(u32::from_le_bytes(
                named[..4].try_into().expect("four bytes"),
            )),
            &named[4..],
        ),
        Some(_) => return Err(invalid("the saved IMAP memory is damaged")),
        None => (None, memory),
    };
    let width = if with_flags { 36 } else { 28 };
    let mut out = Vec::new();
    while !rest.is_empty() {
        if rest.len() < width {
            return Err(invalid("the saved IMAP memory is damaged"));
        }
        let (entry, after) = rest.split_at(width);
        rest = after;
        let uid = u32::from_le_bytes(entry[..4].try_into().expect("four bytes"));
        let material = MaterialId(uuid::Uuid::from_bytes(
            entry[4..20].try_into().expect("sixteen bytes"),
        ));
        let record_offset = u64::from_le_bytes(entry[20..28].try_into().expect("eight bytes"));
        let flags = with_flags
            .then(|| u64::from_le_bytes(entry[28..].try_into().expect("eight bytes")))
            .filter(|digest| *digest != 0);
        out.push((
            uid,
            sinex_model::RecordLocation {
                material,
                record_offset,
            },
            flags,
        ));
    }
    Ok((validity, out))
}

/// `stage --parser imap CONFIG.json`: live mail from the account CONFIG describes,
/// the messages new since the last read.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec {
        locations: &[Location::new("input", "imap")],
        credentials: &["token_file or password_file"],
        ..DiscoverySpec::DEFAULT
    },
    discover,
    plan: Some(|input, settings, _| {
        settings.inputs.require_local()?;
        let config = config(input)?;
        let mut b = binding::Binding::of(&SPEC, input, settings.clone());
        b.name = format!(
            "{}:{}@{}/{}@{}",
            SPEC.name, config.username, config.host, config.mailbox, settings.host
        );
        Ok(vec![b])
    }),
    reader: Some(|_, b| {
        b.settings.inputs.require_local()?;
        Ok(binding::Reading::Polled(Box::new(ImapReader::new(
            ImapMail {
                config: config(&b.input)?,
                host: b.settings.host.clone(),
            },
        ))))
    }),
    ..crate::sources::declare(
        "imap",
        || vec![&SPEC],
        |_b| Ok(SPEC.boxed(Stateless(ImapParser))),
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
        let checked = input
            .input
            .as_deref()
            .ok_or_else(|| "missing account configuration".to_string())
            .and_then(config)
            .and_then(|account| {
                let credential = account
                    .token_file
                    .or(account.password_file)
                    .ok_or_else(|| "IMAP account has no token_file or password_file".to_string())?;
                std::fs::File::open(&credential)
                    .map(|_| ())
                    .map_err(|error| format!("IMAP credential {}: {error}", credential.display()))
            });
        if let Err(error) = checked {
            input.availability = Availability::Unavailable(Cause::AwaitingCredentials);
            input.reason = Some(error);
            input.bindings.clear();
        }
    }
    inputs
}

fn config(path: &std::path::Path) -> Result<ImapConfig, String> {
    serde_json::from_slice(&std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?)
        .map_err(|e| format!("{}: {e}", path.display()))
}

pub(super) struct ImapReader {
    pub(super) mail: ImapMail,
    held: Option<(sinex_source_core::drivers::held::HeldMaterial, Known)>,
    /// Where each message read is stored, as of the admitted cursor.
    pub(super) known: Known,
    /// The flags last seen on each of them.
    pub(super) flags: Flags,
    /// UIDs a restart already decided from a newer material.
    decided: HashSet<u32>,
    /// The numbering the committed cursor names, once a restart has seen it.
    restoring: Option<Option<u32>>,
    /// A saved memory offered during a restart, with the numbering it was
    /// made under (`None` when that is not known).
    saved: Option<(Option<u32>, Vec<Remembered>)>,
}

impl ImapReader {
    pub(super) fn new(mail: ImapMail) -> Self {
        Self {
            mail,
            held: None,
            known: Known::new(),
            flags: Flags::new(),
            decided: HashSet::new(),
            restoring: None,
            saved: None,
        }
    }

    /// Take the saved memory into what is remembered when it was made under
    /// the numbering `validity`, the committed cursor's. A memory of another
    /// numbering, or of an unknown one, says nothing about the UIDs now.
    fn use_saved(&mut self, validity: Option<u32>) {
        let Some((made_under, entries)) = self.saved.take() else {
            return;
        };
        if made_under.is_some() && made_under == validity {
            for (uid, location, flags) in entries {
                if self.decided.insert(uid) {
                    self.known.insert(uid, location);
                    if let Some(flags) = flags {
                        self.flags.insert(uid, flags);
                    }
                }
            }
        }
    }
}

impl sinex_source_core::binding::Reader for ImapReader {
    fn remote(&self) -> bool {
        true
    }

    fn provider_history(&self) -> bool {
        true
    }

    fn follow_from(
        &mut self,
        _clock: sinex_source_core::Clock,
    ) -> Result<Option<Value>, DriverError> {
        let (mut c, selected) = self.mail.select()?;
        c.run("LOGOUT", "logout").ok();
        let position = |name| {
            selected
                .iter()
                .find_map(|line| number_after(&line.text, name))
                .filter(|value| *value > 0)
                .ok_or_else(|| io("select", format!("the server gave no usable {name}")))
        };
        let uid_next = position("UIDNEXT")?;
        let cursor = Cursor {
            uid_validity: Some(position("UIDVALIDITY")?),
            uid_next,
            follow_from_uid: Some(uid_next),
            ..Default::default()
        };
        Ok(Some(
            serde_json::to_value(cursor).expect("cursor serializes"),
        ))
    }

    fn history_from(&self, cursor: &Value) -> Option<MaterialId> {
        serde_json::from_value::<Cursor>(cursor.clone())
            .ok()
            .and_then(|c| c.material)
    }

    fn restore(
        &mut self,
        cursor: &Value,
        material: sinex_source_core::binding::StoredMaterial,
    ) -> Result<bool, DriverError> {
        let cursor: Cursor =
            serde_json::from_value(cursor.clone()).map_err(|e| invalid(&e.to_string()))?;
        let reference = &material.reference;
        let manifest = &reference.manifest;
        self.restoring = Some(cursor.uid_validity);
        // An older numbering of the mailbox says nothing about its UIDs now.
        if manifest.detail("uid_validity").as_u64() != cursor.uid_validity.map(u64::from) {
            return Ok(false);
        }
        let admitted = material.admitted_through()?;
        let uids = |key: &str| -> Result<Vec<u32>, DriverError> {
            serde_json::from_value(manifest.detail(key).clone()).map_err(|e| {
                invalid(&format!(
                    "an IMAP material lists invalid UIDs ({:?})",
                    e.classify()
                ))
            })
        };
        for uid in uids("expunged")? {
            self.decided.insert(uid);
        }
        let records = manifest.records.clone().unwrap_or_default();
        // Beside each UID, the flags it was read with (absent in a material
        // stored before flags were kept).
        let record_flags: Vec<Option<Vec<String>>> = match manifest.detail("flags") {
            Value::Null => Vec::new(),
            flags => serde_json::from_value(flags.clone()).map_err(|e| {
                invalid(&format!(
                    "an IMAP material lists invalid flags ({:?})",
                    e.classify()
                ))
            })?,
        };
        for (at, (uid, (start, end))) in uids("uids")?.into_iter().zip(records).enumerate() {
            if uid != NO_UID && end as u64 <= admitted && self.decided.insert(uid) {
                if let Some(Some(flags)) = record_flags.get(at) {
                    self.flags.insert(uid, flags_digest(flags));
                }
                self.known.insert(
                    uid,
                    sinex_model::RecordLocation {
                        material: reference.id,
                        record_offset: start as u64,
                    },
                );
            }
        }
        Ok(true)
    }

    fn restore_memory(
        &mut self,
        memory: &[u8],
        memory_part: Option<&sinex_model::MaterialRef>,
        _admitted: Option<u64>,
    ) -> Result<bool, DriverError> {
        let (named, entries) = read_memory(memory)?;
        // A memory saved before memories named their numbering has that of
        // the material it was saved with.
        let made_under = named.or_else(|| {
            memory_part
                .and_then(|part| part.manifest.detail("uid_validity").as_u64())
                .and_then(|validity| u32::try_from(validity).ok())
        });
        self.saved = Some((made_under, entries));
        Ok(false)
    }

    fn restored(&mut self) -> Result<(), DriverError> {
        // The cursor's numbering is known when a material was restored;
        // otherwise the first poll brings it.
        if let Some(validity) = self.restoring.take() {
            self.use_saved(validity);
        }
        self.decided = HashSet::new();
        Ok(())
    }

    fn committed(&mut self, cursor: &Value) -> Result<usize, DriverError> {
        if self
            .held
            .as_ref()
            .is_some_and(|(held, _)| held.admitted(cursor))
        {
            let (_, known) = self.held.take().expect("checked");
            self.known = known;
        }
        Ok(0)
    }

    fn poll(
        &mut self,
        clock: sinex_source_core::Clock,
        cursor: &Value,
    ) -> Result<Acquired, DriverError> {
        self.committed(cursor)?;
        if let Some((held, _)) = &self.held {
            return held.acquired(cursor);
        }
        if self.saved.is_some() {
            let validity = serde_json::from_value::<Cursor>(cursor.clone())
                .ok()
                .and_then(|cursor| cursor.uid_validity);
            self.use_saved(validity);
            self.decided = HashSet::new();
        }
        let polled = self.mail.poll(clock, cursor, &self.known, &self.flags)?;
        self.flags = polled.flags;
        let Some(known) = polled.known else {
            return Ok(polled.acquired);
        };
        let held = sinex_source_core::drivers::held::HeldMaterial::hold(polled.acquired, cursor)?;
        let acquired = held.acquired(cursor)?;
        self.held = Some((held, known));
        Ok(acquired)
    }
}

/// Where a read after `previous` starts: its next UID, or the start when the
/// mailbox was renumbered.
pub(super) fn first_uid(previous: &Cursor, validity: Option<u32>) -> u32 {
    if previous.uid_validity.is_some() && previous.uid_validity != validity {
        1
    } else {
        previous.uid_next.max(1)
    }
}

/// The cursor `through` bytes into an answer whose final cursor is `end`. One
/// that stops inside the answer resumes at the answer's first UID.
pub(super) fn at(
    end: &Cursor,
    first_uid: u32,
    records: &[(usize, usize)],
    through: usize,
) -> Result<Cursor, DriverError> {
    let length = end
        .through
        .ok_or_else(|| invalid("the IMAP final byte end is missing"))?;
    if through > length || through != 0 && !records.iter().any(|r| r.1 == through) {
        return Err(invalid("the IMAP cursor is not at a message boundary"));
    }
    let mut next = end.clone();
    next.through = Some(through);
    if through < length {
        next.uid_next = first_uid;
    }
    Ok(next)
}

fn invalid(reason: &str) -> DriverError {
    DriverError::Cursor(reason.into())
}

#[cfg(test)]
mod tests;
