//! Privacy rules run in admission, once. A rule names a source, optionally an
//! event type and a payload field by JSON Pointer, one matcher and one action.
//! Rules are insert-only rows: a change inserts a new version and a removal
//! inserts its end, so the rule set in force at any moment can be read back,
//! and every admitted run records the rule-set position it was admitted under.
//! Reads never apply a rule again; a new rule reaches old data by replay.
//!
//! Each source also has a minimum class: the class its declaration gives, raised
//! by the operator's per-source setting. No event is admitted below its
//! source's minimum class, and a derived event is never below the highest class of its
//! parents.
use crate::{Error, Result};
use regex::Regex;
use serde_json::Value;
use sinex_model::{Class, EquivalenceKey, Event};
use sqlx::{Connection, PgConnection};
use std::collections::HashMap;
use uuid::Uuid;

#[derive(Clone, Debug)]
pub struct Rule {
    pub id: Uuid,
    /// Stable across versions of the same rule.
    pub name: String,
    pub source: String,
    pub event_type: Option<String>,
    /// JSON Pointer into the payload (`/command`); `None` means every string
    /// in the payload, or, with `Matcher::All`, the event as a whole.
    pub field: Option<String>,
    pub matcher: Matcher,
    pub class: Class,
    pub action: Action,
}

#[derive(Clone, Debug)]
pub enum Matcher {
    /// The whole value (or, without a field, the whole event).
    All,
    Pattern(Regex),
    /// Whole words, compared without case.
    Terms(Vec<String>),
    /// Digit runs of 13 to 19 digits (spaces and dashes allowed) passing the
    /// Luhn check: card numbers.
    Luhn,
    /// IBANs passing their mod-97 check.
    Iban,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// Raise the class only.
    Classify,
    /// Replace matched spans with `[masked]`.
    Mask,
    /// Replace the value with a keyed hash, so equal values still join.
    Hash,
    /// Remove the field (with a field) or mask (without one).
    DropField,
}

pub const MASK: &str = "[masked]";
const HASH_PREFIX: &str = "hash:";

/// A value that could have been masked or hashed by an admission rule.
pub fn is_transformed_text(value: &str) -> bool {
    value.contains(MASK)
        || value
            .strip_prefix(HASH_PREFIX)
            .is_some_and(|hash| blake3::Hash::from_hex(hash).is_ok())
}

/// The rules in force for some sources, with their position in the rule
/// history.
#[derive(Clone, Debug, Default)]
pub struct RuleSet {
    /// The newest rule row's sequence number when the set was read (0 when
    /// there are none); recorded on every admitted run.
    pub seq: i64,
    pub rules: Vec<Rule>,
    /// Per-source minimum classes set by the operator.
    pub minimum_classes: HashMap<String, Class>,
    hash_key: [u8; 32],
}

/// What applying the rules did to one event.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Applied {
    pub matched: usize,
    pub changed: bool,
}

impl Action {
    /// Whether the action changes a payload rather than only raising its class.
    pub fn transforms(self) -> bool {
        self != Self::Classify
    }
}

pub fn class_name(c: Class) -> &'static str {
    match c {
        Class::Open => "open",
        Class::Guarded => "guarded",
        Class::Sealed => "sealed",
    }
}

pub fn parse_class(s: &str) -> Result<Class> {
    match s {
        "open" => Ok(Class::Open),
        "guarded" => Ok(Class::Guarded),
        "sealed" => Ok(Class::Sealed),
        other => Err(Error::Invalid(format!("unknown class {other}"))),
    }
}

impl Action {
    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "classify" => Ok(Self::Classify),
            "mask" => Ok(Self::Mask),
            "hash" => Ok(Self::Hash),
            "drop_field" => Ok(Self::DropField),
            other => Err(Error::Invalid(format!("unknown privacy action {other}"))),
        }
    }
}

impl Matcher {
    /// Build from the stored kind and its argument.
    pub fn parse(kind: &str, arg: Option<&str>) -> Result<Self> {
        let need = || {
            arg.filter(|a| !a.is_empty())
                .ok_or_else(|| Error::Invalid(format!("matcher {kind} needs an argument")))
        };
        match kind {
            "all" => Ok(Self::All),
            "pattern" => Regex::new(need()?)
                .map(Self::Pattern)
                .map_err(|e| Error::Invalid(format!("pattern: {e}"))),
            "terms" => Ok(Self::Terms(
                need()?
                    .split(['\n', ','])
                    .map(|t| t.trim().to_lowercase())
                    .filter(|t| !t.is_empty())
                    .collect(),
            )),
            "luhn" => Ok(Self::Luhn),
            "iban" => Ok(Self::Iban),
            other => Err(Error::Invalid(format!("unknown matcher {other}"))),
        }
    }

    /// Byte ranges of `text` the matcher finds.
    pub fn spans(&self, text: &str) -> Vec<(usize, usize)> {
        match self {
            Self::All => vec![(0, text.len())],
            Self::Pattern(re) => re.find_iter(text).map(|m| (m.start(), m.end())).collect(),
            Self::Terms(terms) => {
                let lower = text.to_lowercase();
                // Lowercasing can change byte lengths; fall back to whole-value
                // matching when it does, so a span never lands mid-character.
                if lower.len() != text.len() {
                    return if terms.iter().any(|t| lower.contains(t.as_str())) {
                        vec![(0, text.len())]
                    } else {
                        vec![]
                    };
                }
                let mut out = Vec::new();
                for t in terms {
                    let mut from = 0;
                    while let Some(i) = lower[from..].find(t.as_str()) {
                        let (s, e) = (from + i, from + i + t.len());
                        let word = |b: Option<u8>| b.is_some_and(|b| b.is_ascii_alphanumeric());
                        if !word(
                            lower
                                .as_bytes()
                                .get(s.wrapping_sub(1))
                                .copied()
                                .filter(|_| s > 0),
                        ) && !word(lower.as_bytes().get(e).copied())
                        {
                            out.push((s, e));
                        }
                        from = e;
                    }
                }
                out.sort_unstable();
                out
            }
            Self::Luhn => digit_runs(text, 13, 19)
                .into_iter()
                .filter(|&(s, e)| luhn(&text[s..e]))
                .collect(),
            Self::Iban => iban_spans(text),
        }
    }
}

/// Runs of digits (with single spaces or dashes between groups) whose digit
/// count is within `min..=max`.
fn digit_runs(text: &str, min: usize, max: usize) -> Vec<(usize, usize)> {
    let b = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        if !b[i].is_ascii_digit() {
            i += 1;
            continue;
        }
        let start = i;
        let mut end = i;
        let mut digits = 0;
        while i < b.len() {
            if b[i].is_ascii_digit() {
                digits += 1;
                i += 1;
                end = i;
            } else if (b[i] == b' ' || b[i] == b'-') && b.get(i + 1).is_some_and(u8::is_ascii_digit)
            {
                i += 1;
            } else {
                break;
            }
        }
        if (min..=max).contains(&digits) {
            out.push((start, end));
        }
        i = end.max(i);
    }
    out
}

fn luhn(s: &str) -> bool {
    let digits: Vec<u32> = s.chars().filter_map(|c| c.to_digit(10)).collect();
    let sum: u32 = digits
        .iter()
        .rev()
        .enumerate()
        .map(|(i, &d)| {
            if i % 2 == 1 {
                if d * 2 > 9 { d * 2 - 9 } else { d * 2 }
            } else {
                d
            }
        })
        .sum();
    sum.is_multiple_of(10)
}

fn iban_spans(text: &str) -> Vec<(usize, usize)> {
    static IBAN: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    let re = IBAN.get_or_init(|| {
        Regex::new(r"\b[A-Z]{2}[0-9]{2}(?: ?[A-Z0-9]{4}){2,7}(?: ?[A-Z0-9]{1,3})?\b").unwrap()
    });
    re.find_iter(text)
        .filter(|m| iban_valid(m.as_str()))
        .map(|m| (m.start(), m.end()))
        .collect()
}

fn iban_valid(s: &str) -> bool {
    let compact: String = s.chars().filter(|c| !c.is_whitespace()).collect();
    if !(15..=34).contains(&compact.len()) {
        return false;
    }
    let (head, tail) = compact.split_at(4);
    let mut rem: u64 = 0;
    for c in tail.chars().chain(head.chars()) {
        let v = match c.to_digit(36) {
            Some(v) => v as u64,
            None => return false,
        };
        rem = if v >= 10 {
            (rem * 100 + v) % 97
        } else {
            (rem * 10 + v) % 97
        };
    }
    rem == 1
}

impl RuleSet {
    /// A rule set held in memory (tests, and proposed rules being audited).
    pub fn new(
        rules: Vec<Rule>,
        minimum_classes: HashMap<String, Class>,
        hash_key: [u8; 32],
    ) -> Self {
        Self {
            seq: 0,
            rules,
            minimum_classes,
            hash_key,
        }
    }

    /// Apply storage policy to a reading, never to its original material.
    /// Sealing happens before admission. Rules cannot inspect ciphertext
    /// and raising a plaintext reading to sealed must fail closed.
    pub(crate) fn protect_for_storage(&self, event: &mut Event) -> Result<Applied> {
        if sinex_sealing::is_sealed(&event.payload) {
            event.class = Class::Sealed;
            return Ok(Applied::default());
        }
        if let Some(&minimum) = self.minimum_classes.get(&event.source) {
            event.class = event.class.max(minimum);
        }
        if event.class != Class::Sealed {
            let applied = self.transform_reading(event);
            if event.class != Class::Sealed {
                return Ok(applied);
            }
        }
        Err(Error::Unsealed(format!(
            "{} event from {}",
            event.event_type, event.source
        )))
    }

    /// Each rule sees the preceding rule's result. Hash the original
    /// equivalence key only once, even if several fields changed.
    fn transform_reading(&self, event: &mut Event) -> Applied {
        let mut applied = Applied::default();
        for rule in &self.rules {
            if rule.source == event.source
                && rule
                    .event_type
                    .as_ref()
                    .is_none_or(|t| t == &event.event_type)
                && self.apply_rule(rule, &mut event.payload)
            {
                applied.matched += 1;
                event.class = event.class.max(rule.class);
                applied.changed |= rule.action.transforms();
            }
        }
        if applied.changed
            && let Some(key) = &mut event.equivalence_key
        {
            *key = EquivalenceKey(keyed(&self.hash_key, &key.0));
        }
        applied
    }

    /// Whether `rule` matched; applies its action.
    fn apply_rule(&self, rule: &Rule, payload: &mut Value) -> bool {
        let Some(pointer) = &rule.field else {
            return (matches!(rule.matcher, Matcher::All) && rule.action == Action::Classify)
                || self.rewrite(rule, payload);
        };
        let Some(target) = payload.pointer_mut(pointer) else {
            return false;
        };
        if rule.action == Action::DropField && Self::matches_value(rule, target) {
            remove_pointer(payload, pointer);
            return true;
        }
        self.rewrite(rule, target)
    }

    fn matches_value(rule: &Rule, value: &Value) -> bool {
        match value {
            Value::String(s) => !rule.matcher.spans(s).is_empty(),
            Value::Array(items) => items.iter().any(|v| Self::matches_value(rule, v)),
            Value::Object(map) => map.values().any(|v| Self::matches_value(rule, v)),
            Value::Null => false,
            other => {
                matches!(rule.matcher, Matcher::All)
                    || !rule.matcher.spans(&other.to_string()).is_empty()
            }
        }
    }

    /// Rewrite every string under `value` the rule matches. Returns whether any
    /// matched.
    fn rewrite(&self, rule: &Rule, value: &mut Value) -> bool {
        match value {
            Value::String(s) => {
                let spans = rule.matcher.spans(s);
                if spans.is_empty() {
                    return false;
                }
                match rule.action {
                    Action::Classify => {}
                    Action::Hash => *s = keyed(&self.hash_key, s),
                    Action::Mask | Action::DropField => *s = mask_spans(s, &spans),
                }
                true
            }
            Value::Array(items) => {
                let mut any = false;
                for v in items {
                    any |= self.rewrite(rule, v);
                }
                any
            }
            Value::Object(map) => {
                let mut any = false;
                for v in map.values_mut() {
                    any |= self.rewrite(rule, v);
                }
                any
            }
            Value::Number(_) | Value::Bool(_) => {
                let text = value.to_string();
                if rule.matcher.spans(&text).is_empty() {
                    return false;
                }
                match rule.action {
                    Action::Classify => {}
                    Action::Hash => *value = Value::String(keyed(&self.hash_key, &text)),
                    Action::Mask | Action::DropField => *value = Value::String(MASK.into()),
                }
                true
            }
            Value::Null => false,
        }
    }
}

fn mask_spans(s: &str, spans: &[(usize, usize)]) -> String {
    let mut out = String::with_capacity(s.len());
    let mut at = 0;
    for &(start, end) in spans {
        if start < at {
            at = at.max(end);
            continue;
        }
        out.push_str(&s[at..start]);
        out.push_str(MASK);
        at = end;
    }
    out.push_str(&s[at.min(s.len())..]);
    out
}

fn remove_pointer(payload: &mut Value, pointer: &str) {
    let Some((parent, last)) = pointer.rsplit_once('/') else {
        return;
    };
    let last = last.replace("~1", "/").replace("~0", "~");
    match payload.pointer_mut(parent) {
        Some(Value::Object(map)) => {
            map.remove(&last);
        }
        Some(Value::Array(items)) => {
            if let Ok(i) = last.parse::<usize>()
                && i < items.len()
            {
                items[i] = Value::Null;
            }
        }
        _ => {}
    }
}

/// The key that makes hashed values join without revealing them. Created once
/// per database, never rotated (a new key would split every hashed join).
pub(crate) async fn hash_key(conn: &mut PgConnection) -> Result<[u8; 32]> {
    let fresh: [u8; 32] = {
        let mut k = [0u8; 32];
        getrandom::fill(&mut k).map_err(|e| Error::Invalid(format!("random key: {e}")))?;
        k
    };
    sqlx::query!(
        "INSERT INTO privacy.settings (id, hash_key) VALUES (true, $1) ON CONFLICT (id) DO NOTHING",
        &fresh[..]
    )
    .execute(&mut *conn)
    .await?;
    Ok(StorageKeys::read(conn).await?.0)
}

fn keyed(hash_key: &[u8; 32], value: &str) -> String {
    format!(
        "{HASH_PREFIX}{}",
        blake3::keyed_hash(hash_key, value.as_bytes()).to_hex()
    )
}

/// Possible identities at admission, independent of which rules are active
/// then. Preparation must not apply rules or acquire the writer's connection.
#[derive(Default)]
pub struct StorageKeys([u8; 32]);

impl StorageKeys {
    pub fn candidates<'a>(
        &self,
        event: &'a Event,
    ) -> impl Iterator<Item = std::borrow::Cow<'a, str>> {
        use std::borrow::Cow;
        let key = event.equivalence_key.as_ref().map(|k| k.0.as_str());
        // Sealing has already keyed the offer. Admission skips rules for ciphertext.
        let transformed = key
            .filter(|_| !sinex_sealing::is_sealed(&event.payload))
            .map(|k| Cow::Owned(keyed(&self.0, k)));
        key.map(Cow::Borrowed).into_iter().chain(transformed)
    }

    /// The writer initialized this database's immutable key before serving replay.
    pub async fn read(conn: &mut PgConnection) -> Result<Self> {
        let stored = sqlx::query_scalar!("SELECT hash_key FROM privacy.settings WHERE id")
            .fetch_one(&mut *conn)
            .await?;
        stored.try_into().map(Self).map_err(|bytes: Vec<u8>| {
            Error::Invalid(format!(
                "privacy.settings.hash_key is not 32 bytes (got {} bytes)",
                bytes.len()
            ))
        })
    }
}

/// The rules and minimum classes in force for `sources`.
pub async fn load<'a>(
    conn: &mut PgConnection,
    sources: impl Iterator<Item = &'a str>,
) -> Result<RuleSet> {
    let mut sources: Vec<String> = sources.map(str::to_owned).collect();
    sources.sort();
    sources.dedup();
    let seq = sqlx::query_scalar!(r#"SELECT coalesce(max(seq), 0) AS "seq!" FROM privacy.rules"#)
        .fetch_one(&mut *conn)
        .await?;
    let rules = active_rules(conn, &sources).await?;
    let minimum_classes = sqlx::query!(
        r#"SELECT DISTINCT ON (source) source, class FROM privacy.source_classes
           WHERE source = ANY($1) ORDER BY source, seq DESC"#,
        &sources
    )
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .map(|r| Ok((r.source, parse_class(&r.class)?)))
    .collect::<Result<HashMap<_, _>>>()?;
    Ok(RuleSet {
        seq,
        rules,
        minimum_classes,
        hash_key: hash_key(conn).await?,
    })
}

/// The rules in force for `sources`. This read neither creates the hash key nor
/// needs a writable transaction.
pub(crate) async fn active_rules(conn: &mut PgConnection, sources: &[String]) -> Result<Vec<Rule>> {
    let rows = sqlx::query!(
        r#"SELECT * FROM (
             SELECT DISTINCT ON (name) id, name, source, event_type, field, matcher, matcher_arg,
                    class, action, ended
             FROM privacy.rules ORDER BY name, seq DESC
           ) latest WHERE source = ANY($1)"#,
        sources
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut rules = Vec::new();
    for r in rows.into_iter().filter(|r| !r.ended) {
        rules.push(Rule {
            id: r.id,
            name: r.name,
            source: r.source,
            event_type: r.event_type,
            field: r.field,
            matcher: Matcher::parse(&r.matcher, r.matcher_arg.as_deref())?,
            class: parse_class(&r.class)?,
            action: Action::parse(&r.action)?,
        });
    }
    Ok(rules)
}

/// Compiled rules belong to one validated writer session. The complete set
/// covers sources first seen after the cache was filled.
pub(crate) struct Cache {
    hash_key: [u8; 32],
    version: Option<CacheVersion>,
    rules: RuleSet,
}

#[derive(PartialEq, Eq)]
struct CacheVersion {
    rules: i64,
    minimum_classes: i64,
    rule_count: i64,
    minimum_class_count: i64,
}

impl Cache {
    pub(crate) fn new(hash_key: [u8; 32]) -> Self {
        Self {
            hash_key,
            version: None,
            rules: RuleSet::default(),
        }
    }

    pub(crate) fn invalidate(&mut self) {
        self.version = None;
    }

    pub(crate) async fn load(&mut self, conn: &mut PgConnection) -> Result<&RuleSet> {
        let version = sqlx::query!(
            r#"SELECT r.seq AS "rules!", f.seq AS "minimum_classes!",
                      r.total AS "rule_count!", f.total AS "minimum_class_count!"
               FROM (SELECT coalesce(max(seq), 0) seq, count(*) total FROM privacy.rules) r
               CROSS JOIN (SELECT coalesce(max(seq), 0) seq, count(*) total FROM privacy.source_classes) f"#
        )
        .fetch_one(&mut *conn)
        .await?;
        // A lower sequence can commit after a higher one. Counts detect that
        // additional visible row even when neither maximum changed.
        if self.version
            == Some(CacheVersion {
                rules: version.rules,
                minimum_classes: version.minimum_classes,
                rule_count: version.rule_count,
                minimum_class_count: version.minimum_class_count,
            })
        {
            return Ok(&self.rules);
        }
        // One statement's snapshot supplies both the versions and contents.
        // A change committed later is loaded at the next batch boundary.
        let snapshot = sqlx::query!(
            r#"SELECT r.seq AS "rules_seq!", f.seq AS "minimum_classes_seq!",
                      r.total AS "rule_count!", f.total AS "minimum_class_count!",
                      (SELECT coalesce(jsonb_agg(to_jsonb(r) ORDER BY r.name), '[]'::jsonb) FROM
                        (SELECT DISTINCT ON (name) id, name, source, event_type, field,
                          matcher, matcher_arg, class, action, ended
                         FROM privacy.rules ORDER BY name, seq DESC) r) AS "rules!",
                      (SELECT coalesce(jsonb_object_agg(source, class), '{}'::jsonb) FROM
                        (SELECT DISTINCT ON (source) source, class FROM privacy.source_classes
                         ORDER BY source, seq DESC) classes) AS "minimum_classes!"
               FROM (SELECT coalesce(max(seq), 0) seq, count(*) total FROM privacy.rules) r
               CROSS JOIN (SELECT coalesce(max(seq), 0) seq, count(*) total FROM privacy.source_classes) f"#
        )
        .fetch_one(&mut *conn)
        .await?;
        #[derive(serde::Deserialize)]
        struct StoredRule {
            id: Uuid,
            name: String,
            source: String,
            event_type: Option<String>,
            field: Option<String>,
            matcher: String,
            matcher_arg: Option<String>,
            class: String,
            action: String,
            ended: bool,
        }
        let stored: Vec<StoredRule> = serde_json::from_value(snapshot.rules)
            .map_err(|e| Error::Invalid(format!("privacy rules: {e}")))?;
        let rules = stored
            .into_iter()
            .filter(|r| !r.ended)
            .map(|r| {
                Ok(Rule {
                    id: r.id,
                    name: r.name,
                    source: r.source,
                    event_type: r.event_type,
                    field: r.field,
                    matcher: Matcher::parse(&r.matcher, r.matcher_arg.as_deref())?,
                    class: parse_class(&r.class)?,
                    action: Action::parse(&r.action)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let minimum_classes: HashMap<String, String> =
            serde_json::from_value(snapshot.minimum_classes)
                .map_err(|e| Error::Invalid(format!("privacy source classes: {e}")))?;
        let minimum_classes = minimum_classes
            .into_iter()
            .map(|(source, class)| Ok((source, parse_class(&class)?)))
            .collect::<Result<HashMap<_, _>>>()?;
        self.rules = RuleSet {
            seq: snapshot.rules_seq,
            rules,
            minimum_classes,
            hash_key: self.hash_key,
        };
        self.version = Some(CacheVersion {
            rules: snapshot.rules_seq,
            minimum_classes: snapshot.minimum_classes_seq,
            rule_count: snapshot.rule_count,
            minimum_class_count: snapshot.minimum_class_count,
        });
        Ok(&self.rules)
    }
}

/// A new rule, or a new version of the rule named `name`.
#[derive(Clone, Debug)]
pub struct NewRule {
    pub name: String,
    pub source: String,
    pub event_type: Option<String>,
    pub field: Option<String>,
    pub matcher: String,
    pub matcher_arg: Option<String>,
    pub class: Class,
    pub action: Action,
    pub author: String,
}

fn action_name(a: Action) -> &'static str {
    match a {
        Action::Classify => "classify",
        Action::Mask => "mask",
        Action::Hash => "hash",
        Action::DropField => "drop_field",
    }
}

// Serialize policy decisions for the same rule name or class floor. Other
// sources and rules can proceed independently, including across API sessions.
const RULE_LOCK: i32 = i32::from_be_bytes(*b"sxPR");
const CLASS_LOCK: i32 = i32::from_be_bytes(*b"sxPC");

async fn lock_policy(conn: &mut PgConnection, domain: i32, identity: &str) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
        .bind(domain)
        .bind(identity)
        .execute(conn)
        .await?;
    Ok(())
}

/// Insert a rule version. A replacement can weaken protection and is
/// therefore reserved for the operator.
pub async fn add_rule(conn: &mut PgConnection, rule: &NewRule) -> Result<i64> {
    Matcher::parse(&rule.matcher, rule.matcher_arg.as_deref())?;
    if let Some(f) = &rule.field
        && !f.starts_with('/')
    {
        return Err(Error::Invalid(format!(
            "field {f:?} is not a JSON Pointer (it starts with /)"
        )));
    }
    let mut tx = conn.begin().await?;
    lock_policy(&mut tx, RULE_LOCK, &rule.name).await?;
    if rule.author != "operator"
        && sqlx::query_scalar!(
            r#"SELECT EXISTS(SELECT 1 FROM privacy.rules WHERE name = $1) AS "present!""#,
            rule.name,
        )
        .fetch_one(&mut *tx)
        .await?
    {
        return Err(Error::PrivacyChangeRefused(
            "only the operator may replace an existing privacy rule".into(),
        ));
    }
    let seq = sqlx::query_scalar!(
        r#"INSERT INTO privacy.rules (id, name, source, event_type, field, matcher, matcher_arg,
                                      class, action, author)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) RETURNING seq"#,
        Uuid::now_v7(),
        rule.name,
        rule.source,
        rule.event_type,
        rule.field,
        rule.matcher,
        rule.matcher_arg,
        class_name(rule.class),
        action_name(rule.action),
        rule.author,
    )
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(seq)
}

/// End the rule named `name` by inserting its end. Ending a rule weakens
/// protection, so callers allow it to the operator only.
pub async fn end_rule(conn: &mut PgConnection, name: &str, author: &str) -> Result<i64> {
    let mut tx = conn.begin().await?;
    lock_policy(&mut tx, RULE_LOCK, name).await?;
    let last = sqlx::query!(
        r#"SELECT source, event_type, field, matcher, matcher_arg, class, action, ended
           FROM privacy.rules WHERE name = $1 ORDER BY seq DESC LIMIT 1"#,
        name
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| Error::NotFound(format!("no privacy rule named {name}")))?;
    if last.ended {
        return Err(Error::Invalid(format!("privacy rule {name} already ended")));
    }
    let seq = sqlx::query_scalar!(
        r#"INSERT INTO privacy.rules (id, name, source, event_type, field, matcher, matcher_arg,
                                      class, action, author, ended)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, true) RETURNING seq"#,
        Uuid::now_v7(),
        name,
        last.source,
        last.event_type,
        last.field,
        last.matcher,
        last.matcher_arg,
        last.class,
        last.action,
        author,
    )
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(seq)
}

/// Set a source's minimum class (a new row; the newest wins).
pub async fn set_source_class(
    conn: &mut PgConnection,
    source: &str,
    class: Class,
    author: &str,
) -> Result<i64> {
    let mut tx = conn.begin().await?;
    lock_policy(&mut tx, CLASS_LOCK, source).await?;
    if author != "operator" {
        let previous = sqlx::query_scalar!(
            "SELECT class FROM privacy.source_classes WHERE source = $1 ORDER BY seq DESC LIMIT 1",
            source,
        )
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(previous) = previous
            && class < parse_class(&previous)?
        {
            return Err(Error::PrivacyChangeRefused(format!(
                "{source}'s minimum class is {previous}; only the operator may lower it"
            )));
        }
    }
    let seq = sqlx::query_scalar!(
        "INSERT INTO privacy.source_classes (source, class, author) VALUES ($1, $2, $3) RETURNING seq",
        source,
        class_name(class),
        author
    )
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(seq)
}

/// One row of the rule history, as `privacy rules` lists it.
#[derive(Clone, Debug, serde::Serialize)]
pub struct RuleRow {
    pub seq: i64,
    pub name: String,
    pub source: String,
    pub event_type: Option<String>,
    pub field: Option<String>,
    pub matcher: String,
    pub matcher_arg: Option<String>,
    pub class: String,
    pub action: String,
    pub author: String,
    pub written_at: String,
    pub ended: bool,
}

/// Rules in force (the newest version of each, not ended), or with `history`
/// every row ever written.
pub async fn list_rules(conn: &mut PgConnection, history: bool) -> Result<Vec<RuleRow>> {
    let rows = sqlx::query!(
        r#"SELECT seq, name, source, event_type, field, matcher, matcher_arg, class, action,
                  author, written_at, ended,
                  seq = max(seq) OVER (PARTITION BY name) AS "newest!"
           FROM privacy.rules ORDER BY seq"#
    )
    .fetch_all(&mut *conn)
    .await?;
    Ok(rows
        .into_iter()
        .filter(|r| history || (r.newest && !r.ended))
        .map(|r| RuleRow {
            seq: r.seq,
            name: r.name,
            source: r.source,
            event_type: r.event_type,
            field: r.field,
            matcher: r.matcher,
            matcher_arg: r.matcher_arg,
            class: r.class,
            action: r.action,
            author: r.author,
            written_at: r
                .written_at
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap_or_default(),
            ended: r.ended,
        })
        .collect())
}

/// Events whose class is below what their source's minimum class or the rules in force
/// now give them (admitted before a rule or minimum class changed): the class
/// verification. A replay brings them up.
#[derive(Clone, Debug, Default, serde::Serialize)]
pub struct Verification {
    pub checked: u64,
    pub below_minimum: u64,
    pub by_source: Vec<(String, u64)>,
}

pub async fn verify_classes(conn: &mut PgConnection) -> Result<Verification> {
    let rows = sqlx::query!(
        r#"WITH minimum_classes AS (
             SELECT DISTINCT ON (source) source, class FROM privacy.source_classes
             ORDER BY source, seq DESC),
           rank(c, r) AS (VALUES ('open', 0), ('guarded', 1), ('sealed', 2))
           SELECT e.source AS "source!", count(*) AS "n!"
           FROM core.events e
           JOIN (SELECT event_id FROM core.live_locations
                 UNION SELECT event_id FROM core.live_equivalence) lk ON lk.event_id = e.id
           JOIN minimum_classes f ON f.source = e.source
           JOIN rank re ON re.c = e.class JOIN rank rf ON rf.c = f.class
           WHERE re.r < rf.r
           GROUP BY e.source ORDER BY e.source"#
    )
    .fetch_all(&mut *conn)
    .await?;
    let checked = sqlx::query_scalar!(
        r#"SELECT count(*) AS "n!" FROM (SELECT event_id FROM core.live_locations
                                         UNION SELECT event_id FROM core.live_equivalence) l"#
    )
    .fetch_one(&mut *conn)
    .await?;
    let by_source: Vec<(String, u64)> = rows.into_iter().map(|r| (r.source, r.n as u64)).collect();
    Ok(Verification {
        checked: checked as u64,
        below_minimum: by_source.iter().map(|(_, n)| n).sum(),
        by_source,
    })
}

#[cfg(test)]
mod tests;
