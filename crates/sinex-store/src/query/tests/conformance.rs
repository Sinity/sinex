//! Shared literal expectations through the ordinary paged PostgreSQL reader.
use super::*;
use query_language::ast::{ConditionKind, Source};
use query_language::compiler_cases::{self, Case, Vocabulary};
use query_language::conformance::{Row, Scalar};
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

fn can_run(case: &Case) -> bool {
    match case.name.as_str() {
        "ql.filter.three-valued" => !matches!(
            &case.query.source,
            Source::Unit { condition: Some(condition), .. }
                if matches!(&condition.kind, ConditionKind::Not { condition }
                    if matches!(&condition.kind, ConditionKind::Exists { .. }))
        ),
        "ql.filter.composition" | "ql.match.natural" | "ql.expr.unknown" | "ql.page-not-answer" => {
            true
        }
        _ => false,
    }
}

async fn admit_fixture(
    conn: &mut crate::AdmissionContext,
    rows: &[Row],
    v: &Vocabulary,
) -> HashMap<String, String> {
    let mut identities = HashMap::new();
    let events = rows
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
            // Stable time breaks numeric ties independently of fixture order.
            let started_at =
                Timestamp::from_unix_secs(BASE - i64::from(row.id.as_bytes()[0])).unwrap();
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
    let mut tx = conn.begin().await.unwrap();
    tx.admit_fixture(
        &Batch {
            run: RunId::new(),
            kind: BatchKind::Api {
                actor: "fixture".into(),
            },
            records: vec![RecordOutcome::Events {
                location: None,
                events,
            }],
            archive: vec![],
        },
        &NoDerivations,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    identities
}

async fn answer_matches(
    conn: &mut PgConnection,
    text: &str,
    expected: &query_language::conformance::Answer,
    identities: &HashMap<String, String>,
    size: u64,
) -> bool {
    let mut actual = Vec::new();
    let mut page = Page {
        size: Some(size),
        cursor: None,
    };
    let mut seen = BTreeSet::new();
    loop {
        let answer = ask_page(conn, text, page.clone()).await;
        assert!(answer.rows.len() <= size as usize, "{text}");
        if answer.total != expected.total as i64 {
            return false;
        }
        actual.extend(answer.rows);
        page.cursor = answer.page.cursor;
        let Some(cursor) = page.cursor.as_ref() else {
            break;
        };
        assert!(
            seen.insert(cursor.clone()),
            "repeated continuation for {text}"
        );
    }
    actual.len() == expected.rows.len()
        && actual.iter().zip(&expected.rows).all(|(row, expected)| {
            identities.get(row["id"].as_str().unwrap()) == Some(&expected.id)
                && expected
                    .fields
                    .iter()
                    .all(|(field, expected)| match expected {
                        Scalar::Unknown => row.get(field).is_some_and(Json::is_null),
                        Scalar::Number(value) => row[field].as_f64() == Some(*value),
                        Scalar::Text(value) => row[field].as_str() == Some(value),
                        other => panic!("unexpected expectation {other:?}"),
                    })
        })
}

async fn check_cases<'a>(
    conn: &mut PgConnection,
    cases: impl IntoIterator<Item = &'a Case>,
    catalog: &query_language::catalog::Catalog,
    identities: &HashMap<String, String>,
    sort_tie: Option<&str>,
) {
    for case in cases {
        let mut text = query_language::format::format_query(&case.query, catalog).unwrap();
        if let Some(field) = sort_tie {
            text.push_str(", ");
            text.push_str(field);
        }
        for size in [1, 2, 20] {
            assert!(
                answer_matches(conn, &text, &case.expected, identities, size).await,
                "{} disagreed with the shared expected rows: {text}",
                case.name
            );
        }
    }
}

#[devkit::test]
async fn shared_scalar_compiler_cases(db: devkit::pg::TestDatabase) {
    let v = vocabulary();
    let cases: Vec<_> = compiler_cases::cases(&v)
        .into_iter()
        .filter(can_run)
        .collect();
    let normal_fixture = &cases[0].fixture[&v.outer];
    let context = ctx();
    let catalog = sinex_query::syntax::catalog(&context);
    let text_db = devkit::pg::test_database().unwrap();
    for (database, normal) in [(db, true), (text_db, false)] {
        let mut conn = crate::AdmissionContext::connect(&database.url(None))
            .await
            .unwrap();
        let cases: Vec<_> = cases
            .iter()
            .filter(|case| (&case.fixture[&v.outer] == normal_fixture) == normal)
            .collect();
        let mut rows = cases[0].fixture[&v.outer].clone();
        rows.reverse();
        let identities = admit_fixture(&mut conn, &rows, &v).await;
        // The legacy title fixture has no numeric sort key.
        check_cases(
            &mut conn,
            cases,
            catalog,
            &identities,
            (!normal).then_some("command"),
        )
        .await;
        if normal {
            let case = &compiler_cases::cases(&v)[0];
            let text = query_language::format::format_query(&case.query, catalog).unwrap();
            let mut changed = case.expected.clone();
            changed.rows[0].id = "changed".into();
            assert!(!answer_matches(&mut conn, &text, &changed, &identities, 1).await);
        }
    }
}

#[devkit::test]
async fn shared_text_prefix_compiler_cases(db: devkit::pg::TestDatabase) {
    let cases = compiler_cases::prefix_cases(&vocabulary());
    check_prefix_fixture(db, &cases).await;
}

#[devkit::test]
async fn shared_path_prefix_compiler_cases(db: devkit::pg::TestDatabase) {
    let cases = compiler_cases::path_prefix_cases(&vocabulary(), "cwd");
    check_prefix_fixture(db, &cases).await;
}

async fn check_prefix_fixture(db: devkit::pg::TestDatabase, cases: &[Case]) {
    let v = vocabulary();
    let mut rows = cases[0].fixture[&v.outer].clone();
    rows.reverse();
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let identities = admit_fixture(&mut conn, &rows, &v).await;
    let context = ctx();
    let catalog = sinex_query::syntax::catalog(&context);
    check_cases(&mut conn, cases, catalog, &identities, None).await;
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
    for case in compiler_cases::cases(&v).into_iter().filter(|case| {
        matches!(
            case.name.as_str(),
            "ql.filter.count-known"
                | "ql.filter.membership"
                | "ql.aggregate.nearest-rank"
                | "ql.covered"
                | "ql.diff.watch"
                | "ql.rank.unranked-kept"
        )
    }) {
        let text = query_language::format::format_query(&case.query, catalog).unwrap();
        let error = run(&mut conn, &text, None, &ctx(), &Page::default())
            .await
            .unwrap_err();
        assert!(
            matches!(&error, Error::Query(error) if error.kind == sinex_query::QueryErrorKind::NotBuilt),
            "{}: {text}: {error:?}",
            case.name
        );
    }
}
