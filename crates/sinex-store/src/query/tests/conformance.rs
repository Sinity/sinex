//! Shared compiler cases through the ordinary paged PostgreSQL reader.
//!
//! Every shared case is classified: it runs and must reproduce the shared
//! expected rows, or it must be refused as not built. A case added to the shared crate fails here until it is
//! classified, so this runner stays the before/after oracle for compiler
//! changes.
use super::*;
use query_language::ast::{ConditionKind, Source, TransformKind};
use query_language::compiler_cases::{self, Case, Vocabulary};
use query_language::conformance::{Answer, Dataset, Row, Scalar};
use std::collections::{BTreeSet, HashMap};

fn vocabulary() -> Vocabulary {
    Vocabulary {
        outer: "commands".into(),
        children: "shell-sessions".into(),
        number: "exit_code".into(),
        child_number: "commands".into(),
        end: "duration".into(),
        category: "session".into(),
        text: "command".into(),
    }
}

/// How the reader's rows are identified against the shared expected rows.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Shape {
    /// One row per event; its `id` maps to a fixture row.
    Events,
    /// One row per group, identified by its key values as the shared
    /// reference evaluator names it.
    Groups(&'static [&'static str]),
    /// One row per matched pair, identified as `outer:inner`.
    Pairs,
}

#[derive(Debug, PartialEq)]
enum Disposition {
    Run(Shape),
    Refused,
    /// In neither set: fails the run.
    Unclassified,
}

/// Shared aggregate columns the Sinex reader does not produce: the shared
/// grouping reports each group's size as `count`, and each field aggregate
/// how many inputs had an unknown argument. Sinex counts only on an explicit
/// `| count` and skips unknown arguments without reporting them. When Sinex
/// produces one of these columns, it is compared like any other.
const NOT_PRODUCED: &[(&str, &str)] = &[
    ("ql.group.relation", "count"),
    ("ql.group.relation", "unknown_exit_code"),
    ("ql.group.first-after-aggregate", "count"),
    ("ql.group.first-after-aggregate", "unknown_exit_code"),
];

fn has_condition(case: &Case, kind: impl Fn(&ConditionKind) -> bool) -> bool {
    matches!(&case.query.source, Source::Unit { condition: Some(condition), .. }
        if kind(&condition.kind)
            || matches!(&condition.kind, ConditionKind::Not { condition } if kind(&condition.kind)))
}

fn has_transform(case: &Case, kind: impl Fn(&TransformKind) -> bool) -> bool {
    case.query.transforms.iter().any(|t| kind(&t.kind))
}

fn disposition(case: &Case) -> Disposition {
    use Disposition::*;
    match case.name.as_str() {
        "ql.filter.composition"
        | "ql.match.natural"
        | "ql.match.contains"
        | "ql.expr.unknown"
        | "ql.page-not-answer"
        | "ql.prefix.literal"
        | "ql.prefix.expression"
        | "ql.prefix.unknown"
        | "ql.prefix.path"
        | "ql.prefix.projected-path"
        | "ql.prefix.path-as-text"
        | "ql.order.unknown-last"
        | "ql.group.first"
        | "ql.fields.shadow"
        | "ql.filter.text-literal" => Run(Shape::Events),
        "ql.filter.three-valued"
            if has_condition(case, |kind| matches!(kind, ConditionKind::Exists { .. })) =>
        {
            Refused
        }
        "ql.filter.three-valued" => Run(Shape::Events),
        "ql.group.relation" | "ql.group.first-after-aggregate" => Run(Shape::Groups(&["session"])),
        // A paired coarse row is left out of the fixture with its pair; the
        // precise pairs still run.
        "ql.order.join-grain" => Run(Shape::Pairs),
        "ql.order.semijoin" => Run(Shape::Events),
        // The query is an ordinary order condition, so Sinex runs it. A
        // coarse fixture row has no Sinex representation and is left out with
        // its expected rows; the precise rows are still compared.
        "ql.order.coarse" => Run(Shape::Events),
        "ql.rank.membership"
            if has_transform(case, |kind| matches!(kind, TransformKind::Combine { .. })) =>
        {
            Refused
        }
        "ql.rank.membership" => Run(Shape::Events),
        "ql.filter.count-known"
        | "ql.filter.membership"
        | "ql.aggregate.nearest-rank"
        | "ql.aggregate.share"
        | "ql.covered"
        | "ql.diff.changed"
        | "ql.diff.watch"
        | "ql.rank.unranked-kept"
        | "ql.match-order"
        | "ql.order.steps" => Refused,
        _ => Unclassified,
    }
}

/// Admit the fixture: outer rows as shell commands and timed child rows as
/// shell sessions derived from the first command. Returns event id to fixture
/// row id. A Sinex command always has a start, so an untimed outer row and a
/// coarse row have no representation and are left out.
async fn admit_fixture(
    conn: &mut crate::AdmissionContext,
    fixture: &Dataset,
    v: &Vocabulary,
) -> HashMap<String, String> {
    let mut identities = HashMap::new();
    // Only an order-relation fixture times its outer rows; its children
    // become shell sessions. Other fixtures' children are scoped by parent,
    // which these refused cases need, so they are not admitted.
    let timed = fixture[&v.outer].iter().any(|row| row.time.is_some());
    let mut rows = fixture[&v.outer].clone();
    rows.retain(|row| !timed || row.time.is_some_and(|time| !time.coarse));
    // Admission order is not answer order.
    rows.reverse();
    let events: Vec<Event> = rows
        .iter()
        .map(|row| {
            let number = |field| match row.value(field) {
                Scalar::Number(n) => Some(n as i64),
                Scalar::Unknown => None,
                other => panic!("unexpected number fixture {other:?}"),
            };
            let text = |field| match row.value(field) {
                Scalar::Text(text) => text,
                Scalar::Unknown => String::new(),
                other => panic!("unexpected text fixture {other:?}"),
            };
            let started_at = match row.time {
                Some(time) => Timestamp::from_unix_secs(BASE + time.start).unwrap(),
                // Stable time breaks numeric ties independently of fixture order.
                None => Timestamp::from_unix_secs(BASE - i64::from(row.id.as_bytes()[0])).unwrap(),
            };
            let event = Event::build(
                &CommandExecuted {
                    native_id: row.id.clone(),
                    command: text(&v.text),
                    cwd: match row.value("cwd") {
                        Scalar::Text(path) => path,
                        Scalar::Unknown => "/fixture".into(),
                        other => panic!("unexpected path fixture {other:?}"),
                    },
                    session: text(&v.category),
                    hostname: "fixture".into(),
                    started_at,
                    duration_ns: number(&v.end).map(|seconds| seconds * 1_000_000_000),
                    exit_code: number(&v.number),
                    deleted_at: None,
                    author: None,
                    intent: None,
                    shell: None,
                    extra: Default::default(),
                },
                "terminal.atuin",
                Origin::Record {
                    location: RecordLocation {
                        material: MaterialId::new(),
                        record_offset: 0,
                    },
                    output_index: 0,
                },
                ReadingOrder(1),
                *blake3::hash(row.id.as_bytes()).as_bytes(),
                Class::Open,
            )
            .unwrap();
            identities.insert(event.id.to_string(), row.id.clone());
            event
        })
        .collect();
    let parent = events[0].id;
    admit(conn, events, true).await;
    let children: Vec<Event> = fixture
        .get(&v.children)
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let time = row.time.filter(|time| timed && !time.coarse)?;
            let at = Timestamp::from_unix_secs(BASE + time.start).unwrap();
            let event = Event::build(
                &sinex_model::event_types::ShellSession {
                    host: "fixture".into(),
                    session: None,
                    started_at: at,
                    ended_at: Timestamp::from_unix_secs(BASE + time.end).unwrap(),
                    end_is_lower_bound: false,
                    day: "2026-09-14".into(),
                    commands: match row.value(&v.child_number) {
                        Scalar::Number(n) => n as u32,
                        _ => 0,
                    },
                    failed: 0,
                    cwds: vec![],
                },
                "fixture.sessions",
                Origin::Derived {
                    parents: vec![parent],
                },
                ReadingOrder(1),
                *blake3::hash(row.id.as_bytes()).as_bytes(),
                Class::Open,
            )
            .unwrap();
            identities.insert(event.id.to_string(), row.id.clone());
            Some(event)
        })
        .collect();
    if !children.is_empty() {
        admit(conn, children, false).await;
    }
    identities
}

async fn admit(conn: &mut crate::AdmissionContext, events: Vec<Event>, recorded: bool) {
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "fixture".into(),
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events,
        }],
        archive: vec![],
    };
    let mut tx = conn.begin().await.unwrap();
    if recorded {
        tx.admit_fixture(&batch, &NoDerivations).await.unwrap();
    } else {
        tx.admit(&batch, &NoDerivations).await.unwrap();
    }
    tx.commit().await.unwrap();
}

/// The expected answer restricted to what the admitted fixture represents.
fn representable(expected: &Answer, identities: &HashMap<String, String>) -> Answer {
    let admitted: BTreeSet<&String> = identities.values().collect();
    let rows: Vec<Row> = expected
        .rows
        .iter()
        .filter(|row| {
            (row.id.starts_with("group:")
                || row
                    .id
                    .split(':')
                    .next()
                    .is_some_and(|id| admitted.contains(&id.to_owned())))
                && row.matches.iter().all(|id| admitted.contains(id))
        })
        .cloned()
        .collect();
    Answer {
        total: expected.total - (expected.rows.len() - rows.len()),
        rows,
    }
}

fn identity(row: &Json, shape: Shape, identities: &HashMap<String, String>) -> Option<String> {
    let event = |field: &str| identities.get(row.get(field)?.as_str()?).cloned();
    match shape {
        Shape::Events => event("id"),
        Shape::Pairs => Some(format!("{}:{}", event("id")?, event("match.id")?)),
        Shape::Groups(keys) => {
            let values: Vec<Scalar> = keys
                .iter()
                .map(|key| match &row[*key] {
                    Json::String(text) => Scalar::Text(text.clone()),
                    Json::Number(n) => Scalar::Number(n.as_f64().unwrap()),
                    _ => Scalar::Unknown,
                })
                .collect();
            Some(format!("group:{values:?}"))
        }
    }
}

fn same_value(
    actual: Option<&Json>,
    expected: &Scalar,
    identities: &HashMap<String, String>,
) -> bool {
    match expected {
        Scalar::Unknown => actual.is_some_and(Json::is_null),
        Scalar::Number(value) => actual.and_then(Json::as_f64) == Some(*value),
        // An event reference names the fixture row it was admitted for.
        Scalar::Text(value) => actual
            .and_then(Json::as_str)
            .is_some_and(|text| text == value || identities.get(text) == Some(value)),
        other => panic!("unexpected expectation {other:?}"),
    }
}

/// Follow every page of `text` and compare rows, order, values and totals.
async fn compare(
    conn: &mut PgConnection,
    case: &str,
    text: &str,
    expected: &Answer,
    shape: Shape,
    identities: &HashMap<String, String>,
    size: u64,
) -> Result<(), String> {
    let mut actual = Vec::new();
    let mut page = Page {
        total: true,
        size: Some(size),
        cursor: None,
    };
    let mut seen = BTreeSet::new();
    loop {
        let answer = run(conn, text, None, &ctx(), &page)
            .await
            .map_err(|error| format!("refused: {error:?}"))?;
        if answer.rows.len() > size as usize {
            return Err(format!("page of {} exceeds {size}", answer.rows.len()));
        }
        if answer.total != expected.total as i64 {
            return Err(format!(
                "total {} expected {}",
                answer.total, expected.total
            ));
        }
        actual.extend(answer.rows);
        page.cursor = answer.page.cursor;
        let Some(cursor) = page.cursor.as_ref() else {
            break;
        };
        if !seen.insert(cursor.clone()) {
            return Err("repeated continuation".into());
        }
    }
    let ids: Vec<_> = actual
        .iter()
        .map(|row| identity(row, shape, identities))
        .collect();
    let wanted: Vec<_> = expected
        .rows
        .iter()
        .map(|row| Some(row.id.clone()))
        .collect();
    if ids != wanted {
        return Err(format!("rows {ids:?} expected {wanted:?}"));
    }
    for (row, expected) in actual.iter().zip(&expected.rows) {
        for (field, value) in &expected.fields {
            if row.get(field).is_none() && NOT_PRODUCED.contains(&(case, field.as_str())) {
                continue;
            }
            if !same_value(row.get(field), value, identities) {
                return Err(format!(
                    "{}: {field} = {:?}, expected {value:?}",
                    expected.id,
                    row.get(field)
                ));
            }
        }
    }
    Ok(())
}

#[devkit::test]
async fn shared_compiler_cases(db: devkit::pg::TestDatabase) {
    let v = vocabulary();
    let context = ctx();
    let catalog = sinex_query::syntax::catalog(&context);
    let mut cases = compiler_cases::cases(&v);
    cases.extend(compiler_cases::prefix_cases(&v));
    cases.extend(compiler_cases::path_prefix_cases(&v, "cwd"));
    cases.extend(compiler_cases::literal_cases(&v));
    let unclassified: Vec<_> = cases
        .iter()
        .filter(|case| disposition(case) == Disposition::Unclassified)
        .map(|case| case.name.as_str())
        .collect();
    assert!(unclassified.is_empty(), "unclassified: {unclassified:?}");
    // Cases sharing a fixture share a database.
    let mut fixtures: Vec<(&Dataset, Vec<(&Case, Shape)>)> = Vec::new();
    for case in &cases {
        let Disposition::Run(shape) = disposition(case) else {
            continue;
        };
        match fixtures
            .iter_mut()
            .find(|(fixture, _)| **fixture == case.fixture)
        {
            Some((_, runs)) => runs.push((case, shape)),
            None => fixtures.push((&case.fixture, vec![(case, shape)])),
        }
    }
    let mut databases = vec![db];
    let mut violations = Vec::new();
    for (index, (fixture, runs)) in fixtures.iter().enumerate() {
        if index >= databases.len() {
            databases.push(devkit::pg::test_database().unwrap());
        }
        let mut conn = crate::AdmissionContext::connect(&databases[index].url(None))
            .await
            .unwrap();
        let identities = admit_fixture(&mut conn, fixture, &v).await;
        // A fixture without the numeric sort key orders ties by text.
        let tie = fixture[&v.outer]
            .iter()
            .all(|row| row.value(&v.number) == Scalar::Unknown)
            && !fixture.contains_key(&v.children);
        for (case, shape) in runs {
            let mut text = query_language::format::format_query(&case.query, catalog).unwrap();
            if tie {
                text.push_str(", command");
            }
            let expected = representable(&case.expected, &identities);
            for size in [1, 2, 20] {
                if let Err(detail) = compare(
                    &mut conn,
                    &case.name,
                    &text,
                    &expected,
                    *shape,
                    &identities,
                    size,
                )
                .await
                {
                    violations.push(format!("{} (page {size}) {text}: {detail}", case.name));
                }
            }
        }
        if index == 0 {
            // The comparison detects a deliberately wrong expected row.
            let (case, shape) = runs[0];
            let text = query_language::format::format_query(&case.query, catalog).unwrap();
            let mut changed = case.expected.clone();
            changed.rows[0].id = "changed".into();
            assert!(
                compare(
                    &mut conn,
                    &case.name,
                    &text,
                    &changed,
                    shape,
                    &identities,
                    1
                )
                .await
                .is_err()
            );
        }
    }
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

/// What no product may accept, refused with the same kind of error.
#[test]
fn shared_refusals_keep_their_kind() {
    use query_language::Error as LanguageError;
    let failures =
        compiler_cases::check_refusals(&compiler_cases::refusals(&vocabulary()), |text| {
            bind(text, &ctx()).map(drop).map_err(|error| {
                let kind = match error.kind {
                    sinex_query::QueryErrorKind::Language(kind) => kind,
                    sinex_query::QueryErrorKind::NotBuilt => panic!("{text}: {error}"),
                };
                LanguageError::new(kind, error.message, error.at.unwrap_or_default())
            })
        });
    assert!(failures.is_empty(), "{failures:#?}");
}

#[devkit::test]
async fn shared_refusal_cases(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let mut v = vocabulary();
    // Covered requires two values of the same semantic kind. Exercise the
    // execution refusal instead of the earlier incompatible-kind refusal.
    v.end = v.number.clone();
    let context = ctx();
    let catalog = sinex_query::syntax::catalog(&context);
    let mut violations = Vec::new();
    for case in compiler_cases::cases(&v)
        .into_iter()
        .filter(|case| disposition(case) == Disposition::Refused)
    {
        // The shared checker refuses a construct whose operands Sinex's
        // catalog cannot bind (a sequence's child steps, for one) before the
        // query reaches Sinex; that is still a typed refusal.
        let text = match query_language::format::format_query(&case.query, catalog) {
            Ok(text) => text,
            Err(error) => {
                eprintln!("{}: refused by the shared checker: {error}", case.name);
                continue;
            }
        };
        match run(&mut conn, &text, None, &ctx(), &Page::default()).await {
            Err(Error::Query(error)) if error.kind == sinex_query::QueryErrorKind::NotBuilt => {}
            other => violations.push(format!("{}: {text}: {other:?}", case.name)),
        }
    }
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

#[test]
fn an_unlisted_shared_case_is_unclassified() {
    let mut case = compiler_cases::cases(&vocabulary()).remove(0);
    case.name = "ql.not-yet-listed".into();
    assert_eq!(disposition(&case), Disposition::Unclassified);
}
