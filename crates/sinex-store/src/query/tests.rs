//! Queries against a real database: each test admits a few commands (an
//! observation and the fused command derived from it) and reads them back.
use super::*;
use crate::NoDerivations;
use crate::read_models::tests::catch_up_search_text;
use serde_json::json;
use sinex_model::event_types::{CommandExecuted, CommandFused};
use sinex_model::{
    Batch, BatchKind, Class, Event, EventId, MaterialId, OperationId, Origin, ReadingOrder,
    RecordLocation, RecordOutcome, RunId, Timestamp,
};
use sinex_query::{Context, bind};
use sqlx::Connection;
use uuid::Uuid;

const BASE: i64 = 1_789_372_800; // 2026-09-14T08:00:00Z

/// Admit, for each `(command, cwd)`, an observation and its fused command a
/// minute apart from the previous pair. Exit codes alternate 0 and 1; the
/// third command has none. Returns `(fused, observation)` IDs.
pub(crate) async fn admit_commands(
    conn: &mut crate::AdmissionContext,
    commands: &[(&str, &str)],
) -> Vec<(Uuid, Uuid)> {
    admit_commands_with_duration(conn, commands, 2_000_000_000).await
}

async fn admit_commands_with_duration(
    conn: &mut crate::AdmissionContext,
    commands: &[(&str, &str)],
    duration_ns: i64,
) -> Vec<(Uuid, Uuid)> {
    admit_commands_at(conn, commands, duration_ns, |index| {
        Timestamp::from_unix_secs(BASE + 60 * index as i64).unwrap()
    })
    .await
}

pub(crate) async fn admit_commands_at(
    conn: &mut crate::AdmissionContext,
    commands: &[(&str, &str)],
    duration_ns: i64,
    started_at: impl Fn(usize) -> Timestamp,
) -> Vec<(Uuid, Uuid)> {
    let mut events = Vec::new();
    let mut ids = Vec::new();
    // Source record coordinates remain distinct across fixture acquisitions.
    let acquisition = Uuid::now_v7();
    for (i, (command, cwd)) in commands.iter().enumerate() {
        let started_at = started_at(i);
        let exit_code = if i == 2 { None } else { Some((i % 2) as i64) };
        let observed = Event::build(
            &CommandExecuted {
                native_id: format!("{acquisition}-n{i}"),
                command: command.to_string(),
                cwd: cwd.to_string(),
                session: "s".into(),
                hostname: "kestrel".into(),
                started_at,
                duration_ns: Some(duration_ns),
                exit_code,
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
            *blake3::hash(command.as_bytes()).as_bytes(),
            Class::Open,
        )
        .unwrap();
        let fused = Event::build(
            &CommandFused {
                record: format!("command.executed:{}", observed.id),
                command: command.to_string(),
                host: "kestrel".into(),
                started_at,
                cwd: Some(cwd.to_string()),
                session: Some("s".into()),
                duration_ns: Some(duration_ns),
                exit_code,
                execution: None,
                members: vec![sinex_model::event_types::fused::Member {
                    record: format!("fixture:{}", "terminal.atuin"),
                    source: "terminal.atuin".into(),
                    event_type: "command.executed".into(),
                    joined: sinex_model::event_types::fused::Joined::Lead,
                }],
                basis: sinex_model::event_types::fused::Basis::Rule,
                ambiguous: 1,
                competitors: vec![],
                rule_version: 1,
            },
            "derive.shell-fusion",
            Origin::Derived {
                parents: vec![observed.id],
            },
            ReadingOrder(1),
            *blake3::hash(format!("f{command}").as_bytes()).as_bytes(),
            Class::Open,
        )
        .unwrap();
        ids.push((fused.id.0, observed.id.0));
        events.push(observed);
        events.push(fused);
    }
    // Derived inputs are committed readings, including in fixtures.
    for derived in [false, true] {
        let selected: Vec<_> = events
            .iter()
            .filter(|event| matches!(&event.origin, Origin::Derived { .. }) == derived)
            .cloned()
            .collect();
        if selected.is_empty() {
            continue;
        }
        let batch = Batch {
            run: RunId::new(),
            kind: BatchKind::Api {
                actor: "test".into(),
            },
            records: vec![RecordOutcome::Events {
                location: None,
                events: selected,
            }],
            archive: vec![],
        };
        let mut tx = conn.begin().await.unwrap();
        tx.admit_fixture(&batch, &NoDerivations).await.unwrap();
        tx.commit().await.unwrap();
    }
    ids
}

fn ctx() -> Context {
    Context::utc("2026-09-15T00:00:00Z".parse().unwrap())
}

impl Page {
    /// A first page that counts the whole answer, as callers showing a total ask.
    pub(crate) fn first(size: u64) -> Self {
        Self {
            total: true,
            size: Some(size),
            cursor: None,
        }
    }

    pub(crate) fn after(first: &QueryPage) -> Self {
        Self {
            total: false,
            size: None,
            cursor: Some(first.page.cursor.clone().expect("another page")),
        }
    }
}

async fn ask(conn: &mut PgConnection, text: &str) -> QueryPage {
    ask_page(conn, text, Page::default()).await
}

async fn ask_page(conn: &mut PgConnection, text: &str, page: Page) -> QueryPage {
    let ctx = ctx();
    let result = if sinex_query::template::is_command(text) {
        let operation = sinex_query::template::parse(text, &ctx).unwrap();
        run_operation(conn, text, &operation, &ctx, &page).await
    } else {
        run(conn, text, None, &ctx, &page).await
    };
    result.unwrap_or_else(|e| panic!("{text}: {e}"))
}

fn column(a: &QueryPage, name: &str) -> Vec<serde_json::Value> {
    a.rows.iter().map(|r| r[name].clone()).collect()
}

#[devkit::test]
async fn written_period_until_and_fractional_instant_select_boundary_rows(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    admit_commands(&mut conn, &[("at-start", "/"), ("at-next-minute", "/")]).await;
    for (query, expected) in [
        (
            "commands where until:2026-09-14T08:00Z | sort by when",
            vec![json!("at-start")],
        ),
        (
            "commands where until:2026-09-14T08:00:00Z | sort by when",
            vec![json!("at-start")],
        ),
        (
            "commands where until:2026-09-14T08:00:00.000Z | sort by when",
            vec![],
        ),
        (
            "commands where when < 2026-09-14T08:00Z | sort by when",
            vec![],
        ),
        (
            "commands where until:2026-09-14T08:01:00.000Z | sort by when",
            vec![json!("at-start")],
        ),
    ] {
        let answer = ask(&mut conn, query).await;
        assert_eq!(column(&answer, "command"), expected, "{query}");
    }
}

#[devkit::test]
async fn a_written_minute_selects_exactly_its_events(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let offsets = [-1_000, 0, 500_000_000, 59_999_000_000, 60_000_000_000];
    admit_commands_at(
        &mut conn,
        &[
            ("before", "/"),
            ("start", "/"),
            ("inside-second", "/"),
            ("inside-minute", "/"),
            ("after", "/"),
        ],
        0,
        |index| Timestamp::from_unix_ns(i128::from(BASE) * 1_000_000_000 + offsets[index]).unwrap(),
    )
    .await;
    for (filter, expected) in [
        (
            "when = 2026-09-14T08:00Z",
            &["start", "inside-second", "inside-minute"][..],
        ),
        (
            "when:2026-09-14T08:00Z",
            &["start", "inside-second", "inside-minute"],
        ),
        ("when = 2026-09-14T08:00:00Z", &["start", "inside-second"]),
        ("when:2026-09-14T08:00:00Z", &["start", "inside-second"]),
        ("when = 2026-09-14T08:00:00.500Z", &["inside-second"]),
        ("when != 2026-09-14T08:00Z", &["before", "after"]),
        (
            "until:2026-09-14T08:00Z",
            &["before", "start", "inside-second", "inside-minute"],
        ),
    ] {
        let answer = ask(
            &mut conn,
            &format!("commands where {filter} | sort by when | fields command"),
        )
        .await;
        assert_eq!(answer.total as usize, expected.len(), "{filter}");
        assert_eq!(
            column(&answer, "command"),
            expected.iter().map(|name| json!(name)).collect::<Vec<_>>(),
            "{filter}"
        );
    }
}

/// Count executions on this connection, including both unrestricted and
/// version-selected registry reads. An extra directory scan counts too.
async fn declaration_reads(conn: &mut PgConnection) -> i64 {
    sqlx::query_scalar(
        "SELECT coalesce(sum(generic_plans + custom_plans), 0)::bigint
         FROM pg_prepared_statements WHERE statement LIKE $1",
    )
    .bind("SELECT %FROM registry.event_types%")
    .fetch_one(conn)
    .await
    .unwrap()
}

#[devkit::test]
async fn one_declaration_read_per_page(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = world(&mut conn).await;
    for text in [
        "events",
        "recall 2026-09-14T08:02:00Z ±90s",
        &format!("trace sinex:ev/{}", ids[0].0),
    ] {
        let before = declaration_reads(&mut conn).await;
        let first = ask_page(&mut conn, text, Page::first(1)).await;
        assert_eq!(declaration_reads(&mut conn).await - before, 1, "{text}");
        let next = ask_page(&mut conn, text, Page::after(&first)).await;
        assert_eq!(declaration_reads(&mut conn).await - before, 2, "{text}");
        assert_eq!(next.rows.len() as i64, first.total - 1);
    }
}

#[devkit::test]
async fn complete_first_pages_do_not_execute_a_total_query(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    admit_commands(&mut conn, &[("one", "/"), ("two", "/"), ("three", "/")]).await;

    async fn counts(conn: &mut PgConnection) -> i64 {
        sqlx::query_scalar::<_, i64>(
            "SELECT coalesce(sum(generic_plans + custom_plans), 0)::bigint
             FROM pg_prepared_statements WHERE statement LIKE 'SELECT count(*) FROM (%'",
        )
        .fetch_one(conn)
        .await
        .unwrap()
    }

    for (text, expected) in [
        ("commands where exit_code < 0", 0),
        ("commands where exit_code:known", 2),
    ] {
        let before = counts(&mut conn).await;
        let answer = ask_page(
            &mut conn,
            text,
            Page {
                total: false,
                size: Some(2),
                cursor: None,
            },
        )
        .await;
        assert_eq!(answer.total, expected);
        assert_eq!(answer.rows.len() as i64, expected);
        assert!(answer.page.cursor.is_none());
        assert_eq!(counts(&mut conn).await - before, 0, "{text}");
    }

    // A first page that does not hold the answer counts it only when asked.
    let before = counts(&mut conn).await;
    let bound = ask_page(
        &mut conn,
        "commands",
        Page {
            total: false,
            size: Some(2),
            cursor: None,
        },
    )
    .await;
    assert_eq!((bound.total, bound.total_exact), (3, false));
    assert_eq!(counts(&mut conn).await - before, 0);
    let before = counts(&mut conn).await;
    let first = ask_page(
        &mut conn,
        "commands",
        Page {
            total: true,
            size: Some(2),
            cursor: None,
        },
    )
    .await;
    assert_eq!((first.total, first.total_exact), (3, true));
    assert_eq!(first.rows.len(), 2);
    assert_eq!(counts(&mut conn).await - before, 1);
    let before = counts(&mut conn).await;
    let last = ask_page(
        &mut conn,
        "commands",
        Page {
            total: false,
            size: Some(2),
            cursor: Some(first.page.cursor.unwrap()),
        },
    )
    .await;
    assert_eq!(last.total, 3);
    assert_eq!(last.rows.len(), 1);
    assert!(last.page.cursor.is_none());
    assert_eq!(counts(&mut conn).await - before, 0);
}

async fn world(conn: &mut crate::AdmissionContext) -> Vec<(Uuid, Uuid)> {
    let ids = admit_commands(
        conn,
        &[
            ("cargo test --workspace", "/src/tide"),
            ("git push origin master", "/src/tide/tools"),
            ("cargo build", "/src/tidepool"),
            ("ls -la", "/home/iris"),
            ("cargo test -p store", "/src/tide"),
        ],
    )
    .await;
    catch_up_search_text(conn).await.unwrap();
    ids
}

#[devkit::test]
async fn aliases_filter_on_promoted_fields_with_unknown_kept_unknown(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let a = ask(&mut conn, "commands").await;
    assert_eq!(a.total, 5);
    // `!= 0` never returns the command whose exit code is unknown.
    let a = ask(&mut conn, "commands where exit_code != 0").await;
    assert_eq!(
        column(&a, "command"),
        [json!("git push origin master"), json!("ls -la")]
    );
    let a = ask(&mut conn, "commands where NOT exit_code:known").await;
    assert_eq!(column(&a, "command"), [json!("cargo build")]);
}

#[devkit::test]
async fn path_prefix_matches_whole_components(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let a = ask(&mut conn, "commands where cwd ^ /src/tide").await;
    assert_eq!(a.total, 3, "{:?}", column(&a, "cwd"));
    assert!(!column(&a, "cwd").contains(&json!("/src/tidepool")));
    let a = ask(&mut conn, "commands where cwd ^ /src/tide/").await;
    assert_eq!(a.total, 3);
}

#[devkit::test]
async fn two_conditions_on_one_field_are_both_required(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let a = ask(
        &mut conn,
        "events where source = terminal.atuin AND source = derive.shell-fusion",
    )
    .await;
    assert_eq!(a.total, 0);
    let a = ask(
        &mut conn,
        "events where source = (terminal.atuin | derive.shell-fusion)",
    )
    .await;
    assert_eq!(a.total, 10);
    let a = ask(
        &mut conn,
        "events where glob(source, \"terminal.*\") = true",
    )
    .await;
    assert_eq!(a.total, 5);
}

#[devkit::test]
async fn delayed_search_page_keeps_only_surviving_commands(db: devkit::pg::TestDatabase) {
    use crate::lifecycle::{self, Ended};
    use sinex_model::lifecycle::{Act, Scope};

    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = admit_commands(&mut conn, &[("orchid", "/"), ("marigold", "/")]).await;
    let page = crate::commit_log::tests::after(&mut conn, 0, 10, i64::MAX)
        .await
        .unwrap();
    catch_up_search_text(&mut conn).await.unwrap();
    assert_eq!(
        column(&ask(&mut conn, "commands where orchid").await, "command"),
        [json!("orchid")]
    );

    for act in [Act::Archive, Act::Tombstone] {
        let operation = lifecycle::begin(
            &mut conn,
            act,
            "agent:test",
            Scope::Events {
                events: vec![EventId(ids[0].1)],
                query: None,
            },
        )
        .await
        .unwrap();
        let result = lifecycle::drive_on(&mut conn, &operation, 16, &NoDerivations)
            .await
            .unwrap();
        assert!(matches!(result, Ended::Ok { .. }), "{result:?}");
    }
    catch_up_search_text(&mut conn).await.unwrap();

    let mut tx = conn.begin().await.unwrap();
    crate::read_models::apply_search_text(&mut tx, &page.events)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    // Search joins event rows; inspect its stored identities too, because an
    // orphaned text row would otherwise be hidden rather than erased.
    let indexed: Vec<Uuid> =
        sqlx::query_scalar("SELECT event_id FROM core.search_text ORDER BY event_id")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    let mut surviving = vec![ids[1].0, ids[1].1];
    surviving.sort();
    assert_eq!(indexed, surviving);
    assert_eq!(ask(&mut conn, "commands where orchid").await.total, 0);
    assert_eq!(
        column(&ask(&mut conn, "commands where marigold").await, "command"),
        [json!("marigold")]
    );
}

#[devkit::test]
async fn words_search_ranks_and_marks_snippets(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    // Each command is an observation and a fused command: both match.
    let a = ask(&mut conn, "cargo test").await;
    assert_eq!(a.total, 4, "{:?}", a.rows);
    assert!(a.read_as.contains("most relevant first"));
    assert!(a.rows[0]["snippet"].as_str().unwrap().contains("[cargo]"));
    let a = ask(&mut conn, r#"commands where "test --workspace""#).await;
    assert_eq!(column(&a, "command"), [json!("cargo test --workspace")]);
    let a = ask(&mut conn, "commands where tide* AND NOT cargo").await;
    assert_eq!(column(&a, "command"), [json!("git push origin master")]);
    // Words are case-folded.
    let a = ask(&mut conn, "commands where CARGO").await;
    assert_eq!(a.total, 3);
}

#[devkit::test]
async fn pages_read_one_answer_at_one_commit_position(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let first = ask_page(
        &mut conn,
        "commands | sort by when desc",
        Page {
            total: true,
            size: Some(2),
            cursor: None,
        },
    )
    .await;
    assert_eq!(first.total, 5);
    assert_eq!(first.rows.len(), 2);
    // More commands arrive between pages; the answer does not change.
    admit_commands(&mut conn, &[("echo later", "/")]).await;
    let mut seen: Vec<_> = column(&first, "command");
    let mut cursor = first.page.cursor.clone();
    while let Some(c) = cursor {
        let next = ask_page(
            &mut conn,
            "commands | sort by when desc",
            Page {
                total: true,
                size: Some(2),
                cursor: Some(c),
            },
        )
        .await;
        assert_eq!(next.total, 5);
        seen.extend(column(&next, "command"));
        cursor = next.page.cursor;
    }
    assert_eq!(seen.len(), 5);
    assert_eq!(seen[0], json!("cargo test -p store"));
    assert!(!seen.contains(&json!("echo later")));
    // A new query sees it.
    assert_eq!(ask(&mut conn, "commands").await.total, 6);
}

#[devkit::test]
async fn limit_is_part_of_the_answer(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let a = ask(&mut conn, "commands | sort by when | limit 2").await;
    assert_eq!(a.total, 2);
    assert_eq!(
        column(&a, "command"),
        [
            json!("cargo test --workspace"),
            json!("git push origin master")
        ]
    );
}

#[devkit::test]
async fn grouping_makes_rows_of_groups(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let a = ask(
        &mut conn,
        "commands | group by cwd | count | sort by count desc | limit 1",
    )
    .await;
    assert_eq!(a.rows, [json!({"cwd": "/src/tide", "count": 2})]);
    let a = ask(
        &mut conn,
        "commands | group by cwd | count | where count > 1",
    )
    .await;
    assert_eq!(a.total, 1);
    let a = ask(&mut conn, "commands | count").await;
    assert_eq!(a.rows, [json!({"count": 5})]);
    let a = ask(
        &mut conn,
        "commands | group by day(when) | agg sum(duration)",
    )
    .await;
    assert_eq!(a.rows.len(), 1);
    assert_eq!(a.rows[0]["day"], json!("2026-09-14"));
    assert_eq!(a.rows[0]["sum_duration"].as_f64(), Some(10.0));
    assert_eq!(a.units["sum_duration"], "seconds");
    let renamed = ask(
        &mut conn,
        "commands | fields duration as elapsed, exit_code as duration",
    )
    .await;
    assert_eq!(
        serde_json::to_value(&renamed.units).unwrap(),
        json!({"elapsed":"seconds"})
    );
    let a = ask(
        &mut conn,
        "events | group by source | count | sort by source",
    )
    .await;
    assert_eq!(
        a.rows,
        [
            json!({"source": "derive.shell-fusion", "count": 5}),
            json!({"source": "terminal.atuin", "count": 5})
        ]
    );
}

#[devkit::test]
async fn as_of_reads_what_was_live_at_a_commit_position(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = world(&mut conn).await;
    let before = current_seq(&mut conn).await.unwrap();
    let words = "events where cargo AND test | fields id";
    let original = ask(&mut conn, words).await;
    assert_eq!(original.total, 4);
    // The command is archived at its source record; its fused record follows
    // as part of the chain (docs/lifecycle.md: "It moves the scope's live
    // readings and their whole live chains"). Archiving only the fused record
    // would leave its member to be read as the command (docs/derivations.md:
    // "A consumer of a fused family reads the fused records plus the family's
    // unmatched source records").
    crate::lifecycle::tests::move_events(
        &mut conn,
        sinex_model::lifecycle::Act::Archive,
        vec![EventId(ids[0].1)],
        &NoDerivations,
    )
    .await;
    // Archiving records the position it happened at; move past it.
    admit_commands(&mut conn, &[("echo after", "/")]).await;
    assert_eq!(
        ask(&mut conn, "commands where command ~ workspace")
            .await
            .total,
        0
    );
    let old = ask(
        &mut conn,
        &format!(
            "commands where command ~ workspace | as of seq {}",
            before - 1
        ),
    )
    .await;
    assert_eq!(old.total, 1);
    assert_eq!(old.resolved.commit_seq, before - 1);
    let live = ask(&mut conn, words).await;
    assert_eq!(live.total, 2);
    let at = ask(&mut conn, &format!("{words} | as of seq {}", before - 1)).await;
    // The last fused message was not yet committed one position earlier.
    assert_eq!(at.total, 3);
    assert!(!at.rows.contains(&json!({"id": ids[4].0})));
    let at_head = ask(&mut conn, &format!("{words} | as of seq {before}")).await;
    assert_eq!(at_head.rows, original.rows);
    let archive = ask(&mut conn, "archive where reason = archive").await;
    assert_eq!(archive.total, 2, "the source record and its fused record");
}

#[devkit::test]
async fn current_recall_skips_transition_lookups_and_a_continuation_keeps_its_position(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::lifecycle::Act;

    async fn transition_lookups(conn: &mut PgConnection) -> i64 {
        sqlx::query("SELECT pg_stat_force_next_flush()")
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query_scalar("SELECT coalesce(pg_stat_get_function_calls('audit.is_archived_at(uuid,bigint)'::regprocedure), 0)")
            .fetch_one(conn).await.unwrap()
    }
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = world(&mut conn).await;
    sqlx::query("SET track_functions = 'all'")
        .execute(&mut *conn)
        .await
        .unwrap();
    let question = "recall 2026-09-14T08:02:00Z ±90s";
    let before = transition_lookups(&mut conn).await;
    let initial = ask(&mut conn, question).await;
    assert_eq!(initial.total, 6);
    let first = ask_page(
        &mut conn,
        question,
        Page {
            total: false,
            size: Some(1),
            cursor: None,
        },
    )
    .await;
    assert_eq!(transition_lookups(&mut conn).await, before);

    let target = EventId(ids[1].1);
    crate::lifecycle::tests::move_events(&mut conn, Act::Archive, vec![target], &NoDerivations)
        .await;
    let after_archive = current_seq(&mut conn).await.unwrap();
    let before = transition_lookups(&mut conn).await;
    let current = ask(&mut conn, question).await;
    assert_eq!(current.total, 4);
    assert_eq!(transition_lookups(&mut conn).await, before);
    let continued = ask_page(
        &mut conn,
        question,
        Page {
            total: false,
            size: Some(1),
            cursor: first.page.cursor,
        },
    )
    .await;
    assert_eq!(continued.resolved.commit_seq, initial.resolved.commit_seq);
    assert_eq!(continued.total, initial.total);
    assert_eq!(continued.rows, initial.rows[1..2]);
    assert_eq!(continued.recall, initial.recall);
    assert!(transition_lookups(&mut conn).await > before);

    crate::lifecycle::tests::move_events(&mut conn, Act::Restore, vec![target], &NoDerivations)
        .await;
    assert_eq!(ask(&mut conn, question).await.rows, initial.rows);
    let archived = ask(
        &mut conn,
        &format!("{question} | as of seq {after_archive}"),
    )
    .await;
    assert_eq!(archived.rows, current.rows);
}

#[devkit::test]
async fn near_conditions_pick_the_nearest_match_once(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    // Observations within 90 s of a failing command (08:01, 08:03): all five
    // observations, a minute apart, each once.
    let a = ask(
        &mut conn,
        "events where source = terminal.atuin AND near (commands where exit_code = 1) within 90s | fields id, match.id, match.distance",
    )
    .await;
    assert_eq!(a.total, 5, "{:?}", a.rows);
    for row in &a.rows {
        assert!(row["match.id"].is_string());
        assert!(row["match.distance"].as_f64().unwrap().abs() <= 90.0);
    }
    let a = ask(
        &mut conn,
        "events where source = terminal.atuin AND near (commands where exit_code = 7) within 1h",
    )
    .await;
    assert_eq!(a.total, 0, "an empty inner query never widens to a scan");
    let a = ask(
        &mut conn,
        "events where source = terminal.atuin AND near (commands where exit_code = 1) within 90s | fields when, match.distance | sort by match.distance desc",
    )
    .await;
    assert_eq!(a.columns, ["when", "match.distance"]);
    let offsets: Vec<f64> = a
        .rows
        .iter()
        .map(|r| r["match.distance"].as_f64().unwrap())
        .collect();
    let mut sorted = offsets.clone();
    sorted.sort_by(|x, y| y.partial_cmp(x).unwrap());
    assert_eq!(offsets, sorted);
}

#[devkit::test]
async fn near_pair_joins_return_every_matching_pair(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = world(&mut conn).await;
    let answer = ask(&mut conn, "events where source = terminal.atuin | join near (commands where exit_code = 1) within 90s | fields id, match.id").await;
    let pairs = answer
        .rows
        .iter()
        .map(|row| {
            (
                row["id"].as_str().unwrap().parse::<Uuid>().unwrap(),
                row["match.id"].as_str().unwrap().parse::<Uuid>().unwrap(),
            )
        })
        .collect::<std::collections::BTreeSet<_>>();
    let expected = [(0, 1), (1, 1), (2, 1), (2, 3), (3, 3), (4, 3)]
        .into_iter()
        .map(|(outer, inner)| (ids[outer].1, ids[inner].0))
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(pairs, expected);
    assert_eq!(answer.total, 6);
    assert_eq!(answer.rows.len(), 6);
}

#[devkit::test]
async fn walks_follow_provenance(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = world(&mut conn).await;
    let (fused, observed) = ids[0];
    let a = ask(&mut conn, &format!("trace {fused}")).await;
    assert_eq!(a.total, 2);
    assert_eq!(a.rows[0]["origin"], json!("derived"));
    assert_eq!(a.rows[1]["id"], json!(observed.to_string()));
    assert_eq!(a.rows[1]["origin"], json!("material"));
    let a = ask(&mut conn, &format!("parents sinex:ev/{fused}")).await;
    assert_eq!(column(&a, "id"), [json!(observed.to_string())]);
    let a = ask(&mut conn, &format!("descendants {observed}")).await;
    assert_eq!(column(&a, "id"), [json!(fused.to_string())]);
    let shown = show(&mut conn, &sinex_query::Reference::Event(fused))
        .await
        .unwrap();
    assert_eq!(shown["state"], json!("live"));
    assert_eq!(shown["event_type"], json!("command.fused"));
}

#[devkit::test]
async fn recall_reports_every_source_and_says_no_data(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    // A registered source that never recorded anything is not configured
    // here, not silent, so it is never listed as having no data.
    sqlx::query("INSERT INTO registry.sources(name,shapes,version,event_types,purpose,expectation) VALUES ('export.never-staged',ARRAY['export-archive'],1,ARRAY['synthetic.record'],'synthetic query test','export')")
        .execute(&mut *conn)
        .await
        .unwrap();
    let a = ask(&mut conn, "recall 2026-09-14T08:02:00Z ±90s").await;
    // Commands at 08:01, 08:02 and 08:03, each observed and fused.
    assert_eq!(a.total, 6, "{:?}", a.rows);
    let summary = a.recall.unwrap();
    assert_eq!(summary["by_source"].as_array().unwrap().len(), 2);
    let a = ask(&mut conn, "recall 2026-09-13T08:00:00Z ±1m").await;
    assert_eq!(a.total, 0);
    assert_eq!(
        a.recall.unwrap()["no_data"],
        json!(["derive.shell-fusion", "terminal.atuin"])
    );
}

#[devkit::test]
async fn sources_lists_every_source_with_events(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let a = ask(&mut conn, "sources | sort by binding").await;
    assert_eq!(
        column(&a, "binding"),
        [json!("derive.shell-fusion"), json!("terminal.atuin")]
    );
    assert_eq!(a.rows[0]["events"], json!(5));
}

#[devkit::test]
async fn time_functions_bucket_in_the_zone_with_logical_days(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let a = ask(&mut conn, "commands where hour(when) = 8").await;
    assert_eq!(a.total, 5);
    let a = ask(
        &mut conn,
        "commands where weekday(when) = mon AND day(when) = 2026-09-14",
    )
    .await;
    assert_eq!(a.total, 5);
    let a = ask(&mut conn, "commands where when in 2026-09-14").await;
    assert_eq!(a.total, 5);
    // At 00:00 with days from 04:00, the logical day is still the 14th.
    let a = ask(&mut conn, "commands where when in today").await;
    assert_eq!(a.total, 5);
    let a = ask(&mut conn, "commands where when in yesterday").await;
    assert_eq!(a.total, 0);
}

#[devkit::test]
async fn payload_paths_compare_by_the_literal_type(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let a = ask(&mut conn, "events where payload.exit_code >= 1").await;
    assert_eq!(a.total, 4);
    let a = ask(&mut conn, "events where payload.hostname = kestrel").await;
    assert_eq!(a.total, 5);
    let a = ask(
        &mut conn,
        "events where event_type = command.fused | fields id, payload.cwd",
    )
    .await;
    assert_eq!(a.columns, ["id", "payload.cwd"]);
    assert_eq!(a.rows[0]["payload.cwd"], json!("/src/tide"));
}

#[devkit::test]
async fn read_only_sql_reads_and_cannot_write(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let rows = read_all_sql(
        &mut conn,
        "SELECT event_type, count(*) AS n FROM core.visible_events GROUP BY 1 ORDER BY 1;",
    )
    .await
    .unwrap();
    assert_eq!(rows[0], json!({"event_type": "command.executed", "n": 5}));
    let e = read_all_sql(&mut conn, "DELETE FROM core.events RETURNING id")
        .await
        .unwrap_err();
    assert!(!e.to_string().is_empty());
    assert_eq!(
        read_all_sql(&mut conn, "SELECT count(*) AS n FROM core.visible_events")
            .await
            .unwrap()[0],
        json!({"n": 10})
    );
}

mod cursor;
mod event_labels;
mod retained_matches;

/// Admit derived events built from `payloads`, each with one fused command as
/// its parent.
async fn admit_derived<P: sinex_model::EventPayload>(
    conn: &mut crate::AdmissionContext,
    payloads: &[P],
) {
    let parent = EventId(admit_commands(conn, &[("ls", "/")]).await[0].0);
    let events = payloads
        .iter()
        .enumerate()
        .map(|(i, p)| {
            Event::build(
                p,
                "derive.test",
                Origin::Derived {
                    parents: vec![parent],
                },
                ReadingOrder(1),
                *blake3::hash(format!("d{i}").as_bytes()).as_bytes(),
                Class::Open,
            )
            .unwrap()
        })
        .collect();
    let batch = Batch {
        run: RunId::new(),
        kind: BatchKind::Api {
            actor: "test".into(),
        },
        records: vec![RecordOutcome::Events {
            location: None,
            events,
        }],
        archive: vec![],
    };
    let mut tx = conn.begin().await.unwrap();
    tx.admit(&batch, &NoDerivations).await.unwrap();
    tx.commit().await.unwrap();
}

#[devkit::test]
async fn derived_aliases_read_what_the_derivations_write(db: devkit::pg::TestDatabase) {
    use sinex_model::event_types::{MetricFigure, StateInterval};
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let at = |s: i64| Timestamp::from_unix_secs(BASE + s).unwrap();
    let interval = |state: &str, id: &str, ended: Option<i64>| StateInterval {
        fenced_at: None,
        interval_id: id.into(),
        state_kind: state.into(),
        subject_id: Some(id.into()),
        label: Some(format!("{id} window")),
        started_at: at(0),
        started_at_evidence: None,
        ended_at_evidence: None,
        ended_at: ended.map(at),
        start_event_type: "window.focused".into(),
        end_event_type: ended.map(|_| "window.focused".into()),
        attributes: [("class", id), ("title", "vim")]
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect(),
    };
    admit_derived(
        &mut conn,
        &[
            interval("desktop.focus", "kitty", Some(90)),
            interval("desktop.focus", "b", None),
        ],
    )
    .await;
    let figure = |grain: &str, dimension: &str, value: f64| MetricFigure {
        metric: "shell.commands".into(),
        grain: grain.into(),
        period_start: at(0),
        period_end: at(3600),
        day: "2026-09-14".into(),
        dimension: dimension.into(),
        dimension_value: if dimension.is_empty() { "" } else { "/src" }.into(),
        value: Some(value),
        numerator: None,
        denominator: None,
        rows: value as u64,
    };
    admit_derived(
        &mut conn,
        &[
            figure("hour", "", 3.0),
            figure("day", "", 3.0),
            figure("day", "cwd", 2.0),
        ],
    )
    .await;

    let now = ask(&mut conn, "now").await;
    assert_eq!(now.total, 1);
    assert_eq!(column(&now, "subject"), vec![json!("b window")]);
    let closed = ask(
        &mut conn,
        "intervals where open = false | fields duration, state",
    )
    .await;
    assert_eq!(closed.total, 1);
    assert_eq!(column(&closed, "state"), vec![json!("desktop.focus")]);
    let days = ask(
        &mut conn,
        "figures where grain = day AND dimension != cwd | fields day, value",
    )
    .await;
    assert_eq!(days.total, 1);
    assert_eq!(column(&days, "value")[0].as_f64(), Some(3.0));
    let focus = ask(
        &mut conn,
        "focus where app = kitty | fields duration, title",
    )
    .await;
    assert_eq!(column(&focus, "duration")[0].as_f64(), Some(90.0));
    assert_eq!(column(&focus, "title"), vec![json!("vim")]);
    // Other state intervals are not focus.
    admit_derived(&mut conn, &[interval("desktop.lock", "locked", Some(30))]).await;
    assert_eq!(ask(&mut conn, "focus").await.total, 2);
    assert_eq!(ask(&mut conn, "intervals").await.total, 3);
}

/// A command two shells saw is its fused record; a command one shell saw is
/// that shell's record. The `commands` alias shows each once.
#[devkit::test]
async fn commands_show_each_occurrence_once(db: devkit::pg::TestDatabase) {
    use sinex_model::event_types::CommandImported;
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let at = |s: i64| Timestamp::from_unix_secs(BASE + s).unwrap();
    let location = |record_offset| Origin::Record {
        location: RecordLocation {
            material: MaterialId::new(),
            record_offset,
        },
        output_index: 0,
    };
    let zsh = |command: &str, secs: i64, record_offset: u64| {
        Event::build(
            &CommandImported {
                command: command.into(),
                hostname: "kestrel".into(),
                started_at: Some(at(secs)),
                header_elapsed: Some(0),
                paths: vec![],
                n: 0,
            },
            "terminal.zsh",
            location(record_offset),
            ReadingOrder(1),
            *blake3::hash(command.as_bytes()).as_bytes(),
            Class::Open,
        )
        .unwrap()
    };
    let atuin = Event::build(
        &CommandExecuted {
            native_id: "both".into(),
            command: "make".into(),
            cwd: "/src".into(),
            session: "s".into(),
            hostname: "kestrel".into(),
            started_at: at(0),
            duration_ns: Some(2_000_000_000),
            exit_code: Some(0),
            deleted_at: None,
            author: None,
            intent: None,
            shell: None,
            extra: Default::default(),
        },
        "terminal.atuin",
        location(0),
        ReadingOrder(1),
        [1; 32],
        Class::Open,
    )
    .unwrap();
    let joined = zsh("make", 0, 1);
    let alone = zsh("ls", 60, 2);
    let fused = Event::build(
        &CommandFused {
            record: "command.executed:both".into(),
            command: "make".into(),
            host: "kestrel".into(),
            started_at: at(0),
            cwd: Some("/src".into()),
            session: Some("s".into()),
            duration_ns: Some(2_000_000_000),
            exit_code: Some(0),
            execution: None,
            members: vec![
                sinex_model::event_types::fused::Member {
                    record: format!("fixture:{}", "terminal.atuin"),
                    source: "terminal.atuin".into(),
                    event_type: "command.executed".into(),
                    joined: sinex_model::event_types::fused::Joined::Lead,
                },
                sinex_model::event_types::fused::Member {
                    record: format!("fixture:{}", "terminal.zsh"),
                    source: "terminal.zsh".into(),
                    event_type: "command.executed".into(),
                    joined: sinex_model::event_types::fused::Joined::Lead,
                },
            ],
            basis: sinex_model::event_types::fused::Basis::Rule,
            ambiguous: 1,
            competitors: vec![],
            rule_version: 1,
        },
        "command.fusion",
        Origin::Derived {
            parents: vec![atuin.id, joined.id],
        },
        ReadingOrder(1),
        [2; 32],
        Class::Open,
    )
    .unwrap();
    for events in [vec![atuin, joined, alone], vec![fused]] {
        let batch = Batch {
            run: RunId::new(),
            kind: BatchKind::Api {
                actor: "test".into(),
            },
            records: vec![RecordOutcome::Events {
                location: None,
                events,
            }],
            archive: vec![],
        };
        let mut tx = conn.begin().await.unwrap();
        tx.admit_fixture(&batch, &NoDerivations).await.unwrap();
        tx.commit().await.unwrap();
    }
    let commands = ask(
        &mut conn,
        "commands | sort by when | fields command, observed_by, end",
    )
    .await;
    assert_eq!(commands.total, 2);
    assert_eq!(
        column(&commands, "command"),
        vec![json!("make"), json!("ls")]
    );
    assert_eq!(
        column(&commands, "observed_by"),
        vec![json!("terminal.atuin,terminal.zsh"), json!("terminal.zsh")]
    );
    // A history file records no duration: its command is an instant.
    let ends = column(&commands, "end");
    assert!(!ends[1].is_null(), "{ends:?}");
}

#[cfg(test)]
mod search;

mod ranking;

mod gaps;

mod conformance;

mod kinds;

mod signals;

mod calendar;

mod follow;

mod fields;

mod temporal_selectors;

#[devkit::test]
async fn sql_hour_matches_the_daemon_zone_across_both_transitions(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ctx = Context::new(
        "2026-11-01T00:00:00Z".parse().unwrap(),
        jiff::tz::TimeZone::get("Europe/Warsaw").unwrap(),
        jiff::civil::Time::constant(4, 0, 0, 0),
    );
    let times = [
        "2026-03-29T00:59:59Z",
        "2026-03-29T01:00:00Z",
        "2026-03-29T01:30:00Z",
        "2026-10-25T00:30:00Z",
        "2026-10-25T00:59:59Z",
        "2026-10-25T01:00:00Z",
        "2026-10-25T01:30:00Z",
        "2026-10-25T02:00:00Z",
        "1969-12-31T20:00:00Z",
    ];
    let mut expected = Vec::new();
    for (i, time) in times.iter().enumerate() {
        let name = format!("sql-hour-fixture-{i:02}");
        calendar::point(&mut conn, &name, time).await;
        let instant = time.parse::<jiff::Timestamp>().unwrap();
        expected.push(json!({"producer":name,"hour":instant.to_zoned(ctx.zone.clone()).hour()}));
    }
    let answer = run(&mut conn,
        "runs where producer ^ sql-hour-fixture | sort by producer | fields producer, hour(started)",
        None, &ctx, &Page::default()).await.unwrap();
    assert_eq!(answer.rows, expected);
}

mod source_states;

#[devkit::test]
async fn selected_event_identity_survives_a_renamed_projection(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = admit_commands(&mut conn, &[("echo projection", "/src/tide")]).await;
    let expected: std::collections::BTreeSet<_> = ids
        .into_iter()
        .flat_map(|(fused, observed)| [fused, observed])
        .collect();
    let context = Context::utc("2026-09-15T00:00:00Z".parse().unwrap());
    let selected = read_page(
        &mut conn,
        "events | fields text as id",
        &context,
        &Page::default(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(selected.answer.columns, ["id"]);
    assert_eq!(selected.event_ids.len(), selected.answer.rows.len());
    assert_eq!(
        selected
            .event_ids
            .into_iter()
            .flatten()
            .collect::<std::collections::BTreeSet<_>>(),
        expected
    );
    assert!(
        selected
            .answer
            .rows
            .iter()
            .all(|row| !expected.iter().any(|id| row["id"] == id.to_string()))
    );
}

/// A recall at the head reads the intervals that reach its window from
/// their recorded reach; a continuation at the older position reads them
/// from their payload spans. Both must select the same crossing rows.
#[devkit::test]
async fn recall_selects_intervals_crossing_into_the_window_at_head_and_at_an_older_position(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    // Five commands start a minute apart and each lasts an hour, so all of
    // them, observed and fused, cross a window half an hour later in which
    // none starts.
    admit_commands_with_duration(
        &mut conn,
        &[
            ("cargo test --workspace", "/src/tide"),
            ("git push origin master", "/src/tide/tools"),
            ("cargo build", "/src/tidepool"),
            ("ls -la", "/home/iris"),
            ("cargo test -p store", "/src/tide"),
        ],
        3_600_000_000_000,
    )
    .await;
    // Half an hour after the first command starts.
    let question = "recall 2026-09-14T08:30:00Z ±60s";
    let current = ask(&mut conn, question).await;
    assert_eq!(current.total, 10, "{:?}", current.recall);
    let first = ask_page(
        &mut conn,
        question,
        Page {
            total: false,
            size: Some(1),
            cursor: None,
        },
    )
    .await;
    assert_eq!(first.total, 10);
    // A later command moves the head past the first page's position.
    admit_commands(&mut conn, &[("true", "/src/tide")]).await;
    let continued = ask_page(
        &mut conn,
        question,
        Page {
            total: false,
            size: Some(1),
            cursor: first.page.cursor,
        },
    )
    .await;
    assert_eq!(continued.resolved.commit_seq, first.resolved.commit_seq);
    assert_ne!(
        continued.resolved.commit_seq,
        current_seq(&mut conn).await.unwrap()
    );
    assert_eq!(continued.total, 10);
    assert_eq!(continued.rows, current.rows[1..2]);
    assert_eq!(continued.recall, current.recall);
}

/// Grants are session settings: a pooled connection released by one caller
/// must not carry them into the next caller's reads.
#[devkit::test]
async fn a_released_read_connection_forgets_its_grants(db: devkit::pg::TestDatabase) {
    let pool = super::read_pool()
        .max_connections(1)
        .connect(&db.url(None))
        .await
        .unwrap();
    let mut first = pool.acquire().await.unwrap();
    super::set_grants(&mut first, "guarded").await.unwrap();
    drop(first);
    let mut next = pool.acquire().await.unwrap();
    let visible: bool = sqlx::query_scalar("SELECT core.class_visible('guarded')")
        .fetch_one(&mut *next)
        .await
        .unwrap();
    assert!(!visible, "the next caller inherited the guarded grant");
}

/// A zero wait for the writer lock is a try: PostgreSQL reads a zero
/// `lock_timeout` as no timeout at all, which would block forever.
#[devkit::test]
async fn a_zero_writer_lock_wait_does_not_block(db: devkit::pg::TestDatabase) {
    let mut holder = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    assert!(crate::writer_lock::try_claim(&mut holder).await.unwrap());
    let mut other = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let claimed = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        crate::writer_lock::claim_waiting(&mut other, std::time::Duration::ZERO),
    )
    .await
    .expect("a zero wait returned")
    .unwrap();
    assert!(!claimed);
}

/// Read at an already accepted position without rewriting a query's text or
/// adding a relation stage to provenance walks. Continuations keep that position.
pub(super) async fn read_at(
    conn: &mut PgConnection,
    text: &str,
    ctx: &Context,
    page: &Page,
    position: i64,
) -> Result<QueryPage> {
    run_inner(
        conn,
        ReadInput::Text(text),
        None,
        ctx,
        page,
        false,
        Some(position),
        None,
        None,
    )
    .await
    .map(|selected| selected.answer)
}

/// Every row of a read-only statement, through the paged reader.
async fn read_all_sql(conn: &mut PgConnection, statement: &str) -> Result<Vec<Json>> {
    read_sql::begin(conn, statement).await?;
    let mut all = Vec::new();
    loop {
        match read_sql::fetch(conn, read_sql::DEFAULT_ROWS).await {
            Ok(page) => {
                all.extend(page.rows);
                if page.done {
                    read_sql::end(conn).await?;
                    return Ok(all);
                }
            }
            Err(e) => {
                read_sql::end(conn).await?;
                return Err(e);
            }
        }
    }
}

#[devkit::test]
async fn explain_binds_a_short_logical_day_without_opening_events(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    sqlx::query("ALTER VIEW core.visible_events RENAME TO unavailable_events")
        .execute(&mut *conn)
        .await
        .unwrap();
    let ctx = Context::new(
        "2026-03-29T12:00:00Z".parse().unwrap(),
        jiff::tz::TimeZone::get("Europe/Warsaw").unwrap(),
        jiff::civil::Time::constant(4, 0, 0, 0),
    );
    let plan = explain(
        &mut conn,
        "events where when in yesterday | fields id",
        &ctx,
        false,
        None,
    )
    .await
    .unwrap();
    assert_eq!(plan.zone, "Europe/Warsaw");
    assert_eq!(plan.day_start, "04:00:00");
    assert_eq!(plan.from.as_deref(), Some("2026-03-28T03:00:00Z"));
    assert_eq!(plan.until.as_deref(), Some("2026-03-29T02:00:00Z"));
    assert_eq!(plan.fields, ["id"]);
    assert!(plan.statement.unwrap().contains("visible_events"));
}

#[devkit::test]
async fn windows_parameter_joins_outer_rows(db: devkit::pg::TestDatabase) {
    use sinex_model::query_reply::QueryWindow;
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    admit_commands(&mut conn, &[("first", "/"), ("second", "/")]).await;
    let at = |delta| Timestamp::from_unix_secs(BASE + delta).unwrap();
    let windows = [
        QueryWindow {
            from: at(0),
            until: at(60),
        },
        QueryWindow {
            from: at(-1),
            until: at(61),
        },
    ];
    let query = "commands | sort by when | fields command";
    let mut page = Page::first(1);
    let mut rows = Vec::new();
    for expected in 0..3 {
        let answer = read_page(&mut conn, query, &ctx(), &page, Some(&windows))
            .await
            .unwrap()
            .answer;
        assert_eq!(answer.total, 3);
        rows.extend(answer.rows);
        page.cursor = answer.page.cursor;
        assert_eq!(page.cursor.is_some(), expected < 2);
        if expected == 0 {
            assert!(
                read_page(&mut conn, query, &ctx(), &page, Some(&windows[..1]))
                    .await
                    .is_err()
            );
        }
    }
    assert_eq!(
        rows,
        [
            json!({"window_index":0,"command":"first"}),
            json!({"window_index":1,"command":"first"}),
            json!({"window_index":1,"command":"second"}),
        ]
    );
    assert!(
        read_page(&mut conn, query, &ctx(), &page, Some(&[]))
            .await
            .unwrap()
            .answer
            .rows
            .is_empty()
    );
}

#[devkit::test]
async fn early_event_limit_preserves_ties_and_falls_back_on_short_or_stale_hints(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    admit_commands_at(
        &mut conn,
        &[("a", "/"), ("b", "/"), ("later", "/")],
        0,
        |i| Timestamp::from_unix_secs(BASE + if i == 2 { 3 * 86400 } else { 0 }).unwrap(),
    )
    .await;
    let all = ask(&mut conn, "events").await;
    assert_eq!(all.rows.len(), 6);
    for n in [2, 4, 5, 7] {
        let page = ask(&mut conn, &format!("events | limit {n}")).await;
        assert_eq!(page.rows, all.rows[..n.min(6)]);
        assert!(page.total_exact && page.page.cursor.is_none());
        assert_eq!(page.total, n.min(6) as i64);
    }
    sqlx::query("UPDATE core.source_counts SET first_event = first_event - interval '100 days'")
        .execute(&mut *conn)
        .await
        .unwrap();
    let page = ask(&mut conn, "events | limit 2").await;
    assert_eq!(page.rows, all.rows[..2]);
}
