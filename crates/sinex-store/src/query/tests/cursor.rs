use super::*;

async fn ask_at(
    conn: &mut PgConnection,
    text: &str,
    ctx: &Context,
    page: Page,
) -> Result<QueryPage> {
    run(conn, text, None, ctx, &page).await
}

#[devkit::test]
async fn continuation_keeps_relative_time_at_the_original_logical_day(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let before = Context::utc("2026-09-14T12:00:00Z".parse().unwrap());
    let after = Context::utc("2026-09-15T12:00:00Z".parse().unwrap());
    let text = "commands where when in today | sort by when";
    let first = ask_at(
        &mut conn,
        text,
        &before,
        Page {
            total: true,
            size: Some(2),
            cursor: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(first.total, 5);
    let later = ask_at(
        &mut conn,
        text,
        &after,
        Page {
            total: true,
            size: Some(3),
            cursor: first.page.cursor,
        },
    )
    .await
    .unwrap();
    assert_eq!(later.resolved.now, first.resolved.now);
    assert_eq!(later.total, 5);
    assert_eq!(later.rows.len(), 3);
    assert!(later.page.cursor.is_none());
    let fresh = ask_at(&mut conn, text, &after, Page::default())
        .await
        .unwrap();
    assert_eq!(fresh.total, 0);
}

#[devkit::test]
async fn continuation_refuses_changed_time_settings_and_a_different_bound_ast(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let ctx = ctx();
    let text = "commands | sort by when";
    let first = ask_at(
        &mut conn,
        text,
        &ctx,
        Page {
            total: false,
            size: Some(1),
            cursor: None,
        },
    )
    .await
    .unwrap();
    let page = Page {
        total: false,
        size: Some(1),
        cursor: first.page.cursor,
    };
    for changed in [
        Context::new(
            ctx.now,
            jiff::tz::TimeZone::get("Europe/Warsaw").unwrap(),
            ctx.day_start,
        ),
        Context::new(
            ctx.now,
            jiff::tz::TimeZone::fixed(jiff::tz::offset(2)),
            ctx.day_start,
        ),
        Context::new(
            ctx.now,
            ctx.zone.clone(),
            jiff::civil::Time::constant(6, 0, 0, 0),
        ),
        Context::new(
            ctx.now,
            ctx.zone.clone(),
            jiff::civil::Time::constant(4, 0, 1, 0),
        ),
    ] {
        let error = ask_at(&mut conn, text, &changed, page.clone())
            .await
            .unwrap_err();
        let failure = command_surface::Failure::from(error);
        assert_eq!(failure.kind, command_surface::FailureKind::StaleCursor);
        assert!(
            failure.message.contains("start the query again"),
            "{}",
            failure.message,
        );
    }
    let changed = sinex_query::template::parse(&format!("{text} | limit 1"), &ctx).unwrap();
    assert!(
        run(&mut conn, text, Some(&changed), &ctx, &page)
            .await
            .unwrap_err()
            .to_string()
            .contains("different question")
    );
}

async fn runs(conn: &mut PgConnection) -> Vec<RunId> {
    let mut ids = Vec::new();
    for name in ["cursor-a", "cursor-b"] {
        ids.push(
            crate::runs::start(
                conn,
                &crate::runs::Manifest {
                    name,
                    kind: "source",
                    version: "1",
                    build: "synthetic",
                    emits: &[],
                },
                "synthetic",
            )
            .await
            .unwrap(),
        );
    }
    ids
}

#[devkit::test]
async fn duplicate_selected_rows_cannot_cancel_the_view_change_check(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = runs(&mut conn).await;
    let text = "runs | sort by started | fields status";
    let first = ask_at(
        &mut conn,
        text,
        &ctx(),
        Page {
            total: false,
            size: Some(1),
            cursor: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(first.rows[0]["status"], "running");
    let mut tx = conn.begin().await.unwrap();
    for id in ids {
        crate::runs::end(&mut tx, id).await.unwrap();
    }
    tx.commit().await.unwrap();
    let next = ask_at(
        &mut conn,
        text,
        &ctx(),
        Page {
            total: false,
            size: Some(1),
            cursor: first.page.cursor,
        },
    )
    .await;
    assert!(matches!(next, Err(Error::StaleCursor)));
}

#[devkit::test]
async fn walk_pages_use_the_same_question_and_visible_result_checks(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = world(&mut conn).await;
    let text = format!("trace sinex:ev/{}", ids[0].0);
    let first = ask_at(
        &mut conn,
        &text,
        &ctx(),
        Page {
            total: false,
            size: Some(1),
            cursor: None,
        },
    )
    .await
    .unwrap();
    let next = trace_pages(
        &mut conn,
        TraceRoots::Exact(&[ids[0].0]),
        &ctx(),
        &Page {
            total: false,
            size: Some(1),
            cursor: first.page.cursor.clone(),
        },
        first.resolved.commit_seq,
        Default::default(),
    )
    .await
    .unwrap()
    .remove(0);
    assert_eq!(first.total, next.total);
    assert_ne!(first.rows, next.rows);
    assert!(next.page.cursor.is_none());
    let other = format!("trace {}", ids[1].0);
    assert!(
        ask_at(
            &mut conn,
            &other,
            &ctx(),
            Page {
                total: false,
                size: Some(1),
                cursor: first.page.cursor
            }
        )
        .await
        .unwrap_err()
        .to_string()
        .contains("different query")
    );
}

#[devkit::test]
async fn cursor_authentication_and_page_sizes_are_checked_before_integer_conversion(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let first = ask_at(
        &mut conn,
        "commands",
        &ctx(),
        Page {
            total: false,
            size: Some(1),
            cursor: None,
        },
    )
    .await
    .unwrap();
    let raw = first.page.cursor.unwrap();
    for index in [0, raw.len() / 2, raw.len() - 1] {
        let mut bytes = raw.as_bytes().to_vec();
        bytes[index] = if bytes[index] == b'0' { b'1' } else { b'0' };
        let token = String::from_utf8(bytes).unwrap();
        assert!(
            ask_at(
                &mut conn,
                "commands",
                &ctx(),
                Page {
                    total: false,
                    size: Some(1),
                    cursor: Some(token)
                }
            )
            .await
            .is_err()
        );
    }
    assert!(
        ask_at(
            &mut conn,
            "commands",
            &ctx(),
            Page {
                total: false,
                size: Some(u64::MAX),
                cursor: None
            }
        )
        .await
        .is_err()
    );
}

#[devkit::test]
async fn page_count_and_rows_keep_one_snapshot_across_concurrent_run_completion(
    db: devkit::pg::TestDatabase,
) {
    use std::time::{Duration, Instant};
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let run = runs(&mut conn).await[0];
    // Align this synthetic run with the fixed event fixture without changing runtime clocks.
    sqlx::query("UPDATE core.runs SET started_at = '2026-09-14T08:00:00Z' WHERE id=$1")
        .bind(run.0)
        .execute(&mut conn)
        .await
        .unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    sqlx::raw_sql(
        "CREATE FUNCTION public.cursor_wait(v jsonb) RETURNS jsonb LANGUAGE plpgsql VOLATILE AS $$
         BEGIN PERFORM pg_advisory_xact_lock(982451653); RETURN v; END $$;
         ALTER VIEW core.visible_events RENAME TO cursor_original_events;
         CREATE VIEW core.visible_events AS SELECT id,event_type,source,run_id,material_id,record_offset,output_index,
         ts_orig,ts_quality,ts_coided,ts_persisted,commit_seq,public.cursor_wait(payload) AS payload,
         equivalence_key,reading_order,record_hash,record_state,class,kind_version,validation FROM core.cursor_original_events;"
    ).execute(&mut conn).await.unwrap();
    let mut writer = PgConnection::connect(&db.url(None)).await.unwrap();
    let mut block = writer.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(982451653)")
        .execute(&mut *block)
        .await
        .unwrap();
    let read = tokio::spawn(async move {
        ask_at(
            &mut conn,
            "events where near (runs where status = running) within 1h | sort by when",
            &ctx(),
            Page {
                total: false,
                size: Some(100),
                cursor: None,
            },
        )
        .await
        .unwrap()
    });
    let mut watch = PgConnection::connect(&db.url(None)).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid=$1 AND wait_event='advisory')",
        )
        .bind(pid)
        .fetch_one(&mut watch)
        .await
        .unwrap();
        if waiting {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "query did not reach the paused payload read"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    crate::runs::end(&mut block, run).await.unwrap();
    block.commit().await.unwrap();
    let answer = read.await.unwrap();
    assert_eq!(answer.total, 10);
    assert_eq!(
        answer.rows.len(),
        10,
        "count and rows observed different committed views"
    );
    let after = ask_at(
        &mut watch,
        "events where near (runs where status = running) within 1h | sort by when",
        &ctx(),
        Page::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        after.total, 0,
        "run completion really committed during the page read"
    );
}

#[devkit::test]
async fn provenance_walks_refuse_stages_the_reader_does_not_execute(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = world(&mut conn).await;
    let text = format!("trace {} | limit 1", ids[0].0);
    let error = ask_at(&mut conn, &text, &ctx(), Page::default())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("provenance walks do not support")
    );
}

/// Mutable metadata changes invalidate its captured epoch even when the changed
/// row was not on the first page. A fresh question observes the new status.
#[devkit::test]
async fn a_metadata_change_invalidates_the_cursor_and_a_fresh_question_observes_it(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = runs(&mut conn).await;
    let text = "runs | sort by started | fields id,status";
    let first = ask_at(
        &mut conn,
        text,
        &ctx(),
        Page {
            total: false,
            size: Some(1),
            cursor: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(first.total, 2);
    assert_eq!(first.rows[0]["id"], json!(ids[0].0.to_string()));
    let mut tx = conn.begin().await.unwrap();
    crate::runs::end(&mut tx, ids[1]).await.unwrap();
    tx.commit().await.unwrap();
    let error = ask_at(
        &mut conn,
        text,
        &ctx(),
        Page {
            total: false,
            size: Some(1),
            cursor: first.page.cursor,
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(error, Error::StaleCursor), "{error}");
    let next = ask_at(&mut conn, text, &ctx(), Page::default())
        .await
        .unwrap();
    assert_eq!(next.total, 2);
    assert_eq!(next.rows[0]["id"], json!(ids[0].0.to_string()));
    assert_eq!(next.rows[1]["id"], json!(ids[1].0.to_string()));
    assert_ne!(next.rows[1]["status"], json!("running"));
    assert!(next.page.cursor.is_none());
}

/// Only rows that change advance the metadata epoch: a run's event count
/// moves with a commit position, and rewriting the unchanged source registry
/// changes nothing a query reads.
#[devkit::test]
async fn the_metadata_epoch_advances_only_for_changed_rows(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    async fn epoch(conn: &mut PgConnection) -> i64 {
        sqlx::query_scalar("SELECT value FROM core.counters WHERE name='query_metadata'")
            .fetch_one(conn)
            .await
            .unwrap()
    }
    let ids = runs(&mut conn).await;
    let before = epoch(&mut conn).await;
    sqlx::query("UPDATE core.runs SET events = events + 1 WHERE id = $1")
        .bind(ids[0].0)
        .execute(&mut *conn)
        .await
        .unwrap();
    let mut tx = conn.begin().await.unwrap();
    let sources: Vec<String> = sqlx::query_scalar("SELECT name FROM registry.sources")
        .fetch_all(&mut *tx)
        .await
        .unwrap();
    let exclusions = sources
        .iter()
        .take(1)
        .map(|name| (name.clone(), "synthetic exclusion".to_string()))
        .collect::<std::collections::BTreeMap<_, _>>();
    crate::registry::write_exclusions(&mut tx, &exclusions)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let excluded = epoch(&mut conn).await;
    assert_eq!(excluded - before, i64::from(!sources.is_empty()));
    crate::registry::write_exclusions(&mut conn, &exclusions)
        .await
        .unwrap();
    assert_eq!(epoch(&mut conn).await, excluded);
}

#[devkit::test]
async fn cursor_secret_is_not_public_sql_and_open_paging_needs_no_unlock(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    assert!(
        super::read_all_sql(&mut conn, "SELECT secret FROM core.query_cursor_key")
            .await
            .is_err()
    );
    let first = ask_at(
        &mut conn,
        "commands | sort by exit_code desc | fields command",
        &ctx(),
        Page {
            total: true,
            size: Some(2),
            cursor: None,
        },
    )
    .await
    .unwrap();
    let next = ask_at(
        &mut conn,
        "commands | sort by exit_code desc | fields command",
        &ctx(),
        Page {
            total: true,
            size: Some(3),
            cursor: first.page.cursor,
        },
    )
    .await
    .unwrap();
    assert_eq!(first.rows.len() + next.rows.len(), 5);
    assert_eq!(first.total, next.total);
}
#[devkit::test]
async fn equivalent_questions_keep_one_keyset(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let a = "commands where exit_code >= 0 AND cwd:known | sort by when | fields command";
    let b = "commands where cwd:known AND exit_code >= 0 | sort by when | fields command";
    let first = ask_at(
        &mut conn,
        a,
        &ctx(),
        Page {
            total: true,
            size: Some(1),
            cursor: None,
        },
    )
    .await
    .unwrap();
    let next = ask_at(
        &mut conn,
        b,
        &ctx(),
        Page {
            total: true,
            size: Some(50),
            cursor: first.page.cursor,
        },
    )
    .await
    .unwrap();
    assert_eq!(first.total, next.total);
    assert_eq!(first.rows.len() + next.rows.len(), first.total as usize);
}

#[devkit::test]
async fn sql_matches_shared_unknown_and_wildcard_predicates(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    for (text, total) in [
        ("commands where exit_code:unknown", 1),
        ("commands where exit_code:*", 5),
        ("commands where exit_code = unknown", 0),
        ("commands where NOT exit_code = unknown", 0),
        ("commands where exit_code = (unknown | 0)", 2),
        ("commands where exit_code != (unknown | 0)", 0),
    ] {
        let answer = ask_at(&mut conn, text, &ctx(), Page::default())
            .await
            .unwrap();
        assert_eq!(answer.total, total, "{text}");
    }
}

async fn first_row(conn: &mut PgConnection, text: &str, total: i64) -> Page {
    let first = ask_page(conn, text, Page::first(1)).await;
    assert_eq!(first.total, total, "{text}");
    assert_eq!(first.rows.len(), 1);
    Page::after(&first)
}

#[devkit::test]
async fn continuation_tracks_search_only_where_read(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = admit_commands(
        &mut conn,
        &[
            ("needle one", "/"),
            ("needle two", "/"),
            ("needle three", "/"),
        ],
    )
    .await;
    // The three observations precede the three fused commands in the log.
    let mut tx = conn.begin().await.unwrap();
    let prefix = crate::commit_log::tests::after(&mut tx, 0, 5, i64::MAX)
        .await
        .unwrap();
    crate::read_models::apply_search_text(&mut tx, &prefix.events)
        .await
        .unwrap();
    crate::commit_log::set_consumer_position(
        &mut tx,
        crate::read_models::SEARCH_TEXT,
        prefix.up_to.unwrap(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let search = "commands where needle | sort by when | fields id";
    let nested = "commands | join (commands where needle) on id = id | sort by when | fields id";
    let projected = "commands | sort by when | fields id, text";
    let plain = "commands | sort by when | fields id, command as text";
    let mut pages = Vec::new();
    let hidden = "commands | join (commands) on id = id | fields id, match.text";
    let disjunction =
        r#"commands where needle OR command = "needle three" | sort by when | fields id"#;
    let negation = "commands where NOT absent | fields id";
    for (text, total) in [
        (search, 2),
        (nested, 2),
        (projected, 3),
        (hidden, 3),
        (disjunction, 3),
        (negation, 3),
    ] {
        pages.push((text, first_row(&mut conn, text, total).await));
    }
    let discarded = "commands | sort by when | fields id, text | fields id";
    let overwritten = first_row(&mut conn, discarded, 3).await;
    let inner =
        "commands | join (commands | fields id, text) on id = id | sort by when | fields id";
    let inner_page = first_row(&mut conn, inner, 3).await;
    let counted = ask(
        &mut conn,
        "commands | sort by when | limit 2 | fields text | count",
    )
    .await;
    assert!(!counted.read_as.contains("showing"));
    assert_eq!(counted.rows, [json!({"count": 2})]);
    let unaffected = first_row(&mut conn, plain, 3).await;
    let before = ask(&mut conn, search).await;
    assert_eq!(column(&before, "id"), [json!(ids[0].0), json!(ids[1].0)]);
    let all = ids.iter().map(|(id, _)| json!(id)).collect::<Vec<_>>();
    assert_eq!(column(&ask(&mut conn, disjunction).await, "id"), all);
    assert!(ask(&mut conn, projected).await.rows[2]["text"].is_null());
    let head = current_seq(&mut conn).await.unwrap();
    assert_eq!(catch_up_search_text(&mut conn).await.unwrap(), head);
    assert_eq!(column(&ask(&mut conn, search).await, "id"), all);
    assert!(
        ask(&mut conn, projected).await.rows[2]["text"]
            .as_str()
            .unwrap()
            .contains("needle")
    );
    for (text, page) in [(discarded, overwritten), (inner, inner_page)] {
        let reduced = ask_page(&mut conn, text, page).await;
        assert_eq!(column(&reduced, "id"), [json!(ids[1].0), json!(ids[2].0)]);
    }
    let rest = ask_page(&mut conn, plain, unaffected).await;
    assert_eq!(rest.total, 3);
    assert_eq!(column(&rest, "id"), [json!(ids[1].0), json!(ids[2].0)]);
    for (text, page) in pages {
        let next = ask_at(&mut conn, text, &ctx(), page).await;
        assert!(
            matches!(next, Err(Error::StaleCursor)),
            "{text} continued with {:?}",
            next.map(|page| (page.total, page.rows))
        );
    }
}

#[devkit::test]
async fn continuation_tracks_runs_in_pairs_and_predicates(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = admit_commands(&mut conn, &[("first", "/"), ("second", "/")]).await;
    let run = runs(&mut conn).await[0];
    sqlx::query("UPDATE core.runs SET started_at = '2026-09-14T07:00Z' WHERE id = $1")
        .bind(run.0)
        .execute(&mut *conn)
        .await
        .unwrap();
    let pair =
        "commands | join during (runs where status = running AND producer = cursor-a) | fields id";
    let predicate =
        "commands where during (runs where status = running AND producer = cursor-a) | fields id";
    let plain = "commands | sort by when | fields id";
    let negated = "commands | where NOT (near (runs where status = finished AND producer = cursor-a) within 2h OR command = missing) | fields id";
    let pair_page = first_row(&mut conn, pair, 2).await;
    let predicate_page = first_row(&mut conn, predicate, 2).await;
    let negated_page = first_row(&mut conn, negated, 2).await;
    let unaffected = first_row(&mut conn, plain, 2).await;
    let head = current_seq(&mut conn).await.unwrap();
    crate::runs::end(&mut conn, run).await.unwrap();
    assert_eq!(current_seq(&mut conn).await.unwrap(), head);
    let next = ask_page(&mut conn, plain, unaffected).await;
    assert_eq!(next.rows, [json!({"id":ids[1].0})]);
    assert_eq!(next.total, 2);
    for (text, page) in [
        (pair, pair_page),
        (predicate, predicate_page),
        (negated, negated_page),
    ] {
        assert_eq!(ask(&mut conn, text).await.total, 0);
        let next = ask_at(&mut conn, text, &ctx(), page).await;
        assert!(
            matches!(next, Err(Error::StaleCursor)),
            "{text} continued with {:?}",
            next.map(|page| (page.total, page.rows))
        );
    }
}

#[devkit::test]
async fn continuation_distinguishes_later_text_from_a_rebuilt_index(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = admit_commands(&mut conn, &[("needle one", "/"), ("needle two", "/")]).await;
    let cut = catch_up_search_text(&mut conn).await.unwrap();
    let text = "commands where needle | sort by when | fields id";
    let page = first_row(&mut conn, text, 2).await;
    admit_commands(&mut conn, &[("needle later", "/")]).await;
    let head = catch_up_search_text(&mut conn).await.unwrap();
    assert!(head > cut);
    let next = ask_page(&mut conn, text, page.clone()).await;
    assert_eq!(next.resolved.commit_seq, cut);
    assert_eq!(next.total, 2);
    assert_eq!(next.rows, [json!({"id":ids[1].0})]);

    // A restore omits all text and rewinds the position; the index is
    // rebuilt from the beginning under a new generation.
    sqlx::query("DELETE FROM core.search_text")
        .execute(&mut *conn)
        .await
        .unwrap();
    crate::read_models::rewind_search(&mut conn).await.unwrap();
    assert_eq!(catch_up_search_text(&mut conn).await.unwrap(), head);
    assert!(matches!(
        ask_at(&mut conn, text, &ctx(), page).await,
        Err(Error::StaleCursor)
    ));
}

#[devkit::test]
async fn continuation_of_retained_runs_checks_displayed_status(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = runs(&mut conn).await;
    let text = "runs where status = running | sort by producer | fields id,status";
    let question = accept(&mut conn, "runs", text).await;
    let first = question
        .read(&mut conn, &Page::first(1))
        .await
        .unwrap()
        .answer;
    assert_eq!(first.rows, [json!({"id":ids[0].0,"status":"running"})]);
    let next = Page::after(&first);
    // A new run and an update to an unselected field change the global
    // metadata epoch without changing either accepted row.
    runs(&mut conn).await;
    sqlx::query("UPDATE core.runs SET host='moved' WHERE id=$1")
        .bind(ids[1].0)
        .execute(&mut *conn)
        .await
        .unwrap();
    let unchanged = question.read(&mut conn, &next).await.unwrap().answer;
    assert_eq!(unchanged.rows, [json!({"id":ids[1].0,"status":"running"})]);
    crate::runs::end(&mut conn, ids[1]).await.unwrap();
    assert!(matches!(
        question.read(&mut conn, &next).await,
        Err(Error::StaleCursor)
    ));
    let retry = question
        .read(&mut conn, &Page::default())
        .await
        .unwrap()
        .answer;
    assert_eq!(retry.total, 2);
    assert_eq!(retry.rows[1], json!({"id":ids[1].0,"status":"finished"}));
}

pub(super) async fn accept(conn: &mut PgConnection, id: &str, text: &str) -> Question {
    let accepted = crate::requests::begin(
        conn,
        &crate::requests::Request {
            caller: "operator",
            id,
            actor: "operator",
            arguments: &json!({"operation":"rows","arguments":{"selection":text}}),
        },
    )
    .await
    .unwrap();
    crate::requests::accept_question(conn, accepted.operation, text, &ctx(), false)
        .await
        .unwrap()
}

#[devkit::test]
async fn continuation_cannot_switch_retained_populations_at_the_same_cut(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let text = "operations | fields id";
    accept(&mut conn, "first", text).await;
    let left = accept(&mut conn, "second", text).await;
    let right = accept(&mut conn, "third", text).await;
    assert_eq!(left.position, right.position);
    let first = left.read(&mut conn, &Page::first(1)).await.unwrap().answer;
    assert_eq!(first.total, 2);
    assert_eq!(
        right
            .read(&mut conn, &Page::default())
            .await
            .unwrap()
            .answer
            .total,
        3
    );
    let next = Page::after(&first);
    assert!(
        matches!(right.read(&mut conn, &next).await, Err(Error::Invalid(message)) if message.contains("different question"))
    );
    assert_eq!(
        left.read(&mut conn, &next).await.unwrap().answer.rows.len(),
        1
    );
}

#[devkit::test]
async fn retained_groups_keep_order_and_membership_but_read_current_aggregates(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let first = runs(&mut conn).await;
    let second = runs(&mut conn).await;
    let third = runs(&mut conn).await;
    crate::runs::end(&mut conn, third[1]).await.unwrap();
    let text = "runs where status = running | group by producer | count \
                | where count >= 2 | sort by count desc | limit 2";
    let question = accept(&mut conn, "groups", text).await;
    assert!(question.retains_unit_subjects());
    let expected = [
        json!({"producer":"cursor-a","count":3}),
        json!({"producer":"cursor-b","count":2}),
    ];
    let direct = ask(&mut conn, text).await;
    assert_eq!(direct.rows, expected);
    let page = question.read(&mut conn, &Page::first(1)).await.unwrap();
    assert_eq!(page.answer.read_as, direct.read_as);
    assert_eq!(page.event_ids, [None]);
    assert_eq!(page.answer.total, 2);
    assert_eq!(page.answer.rows, expected[..1]);
    let next = question
        .read(&mut conn, &Page::after(&page.answer))
        .await
        .unwrap();
    assert_eq!(next.answer.total, 2);
    assert_eq!(next.answer.rows, expected[1..]);
    assert!(next.answer.page.cursor.is_none());

    // Both accepted groups survive even when their projected counts become equal.
    let tied = accept(
        &mut conn,
        "ties",
        "runs where status = running | group by producer | count \
         | group by count | first 1 | fields count",
    )
    .await;
    crate::runs::end(&mut conn, first[0]).await.unwrap();
    assert!(matches!(
        question.read(&mut conn, &Page::after(&page.answer)).await,
        Err(Error::StaleCursor)
    ));
    let ties = tied.read(&mut conn, &Page::default()).await.unwrap();
    assert_eq!(ties.answer.rows, [json!({"count":2}), json!({"count":2})]);

    // A fresh query now excludes a and admits c. A retry keeps a before b.
    crate::runs::end(&mut conn, second[0]).await.unwrap();
    for _ in 0..3 {
        calendar::point(&mut conn, "cursor-c", "2026-09-14T00:00:00Z").await;
    }
    assert_eq!(
        column(&ask(&mut conn, text).await, "producer"),
        ["cursor-c", "cursor-b"]
    );
    let retry = accept(&mut conn, "groups", text).await;
    let answer = retry
        .read(&mut conn, &Page::default())
        .await
        .unwrap()
        .answer;
    assert_eq!(
        answer.rows,
        [
            json!({"producer":"cursor-a","count":1}),
            expected[1].clone()
        ]
    );

    // The accepted key no longer exists in the filtered relation.
    crate::runs::end(&mut conn, third[0]).await.unwrap();
    assert!(matches!(
        retry.read(&mut conn, &Page::first(1)).await,
        Err(Error::NotFound(_))
    ));
}

#[devkit::test]
async fn retained_aggregates_apply_all_stages_up_to_the_last_reduction(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    runs(&mut conn).await;
    let ids = runs(&mut conn).await;
    crate::runs::end(&mut conn, ids[1]).await.unwrap();
    for (text, count) in [
        ("runs where status = finished | count", 1),
        ("runs | where status = running | count", 3),
        (
            "runs | sort by status desc | limit 1 | where status = running | count",
            1,
        ),
        ("runs | group by producer | first 1 | count", 2),
        (
            "runs | group by status | count | where count > 1 | count",
            1,
        ),
        ("runs where producer = missing | count", 0),
    ] {
        let question = accept(&mut conn, text, text).await;
        let page = question
            .read(&mut conn, &Page::default())
            .await
            .unwrap()
            .answer;
        assert_eq!(page.total, 1, "{text}");
        assert_eq!(page.rows, [json!({"count":count})], "{text}");
    }
    let empty = accept(
        &mut conn,
        "empty",
        "runs where producer = missing | group by status | count",
    )
    .await;
    let page = empty.read(&mut conn, &Page::first(1)).await.unwrap().answer;
    assert_eq!(page.total, 0);
    assert!(page.rows.is_empty());
    assert!(page.page.cursor.is_none());
}

#[devkit::test]
async fn retained_pages_read_one_registry_snapshot_and_seal_compact_cursors(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let ids = runs(&mut conn).await;
    let text = "runs | sort by producer | fields id,status";
    let before = declaration_reads(&mut conn).await;
    let question = accept(&mut conn, "runs", text).await;
    assert_eq!(declaration_reads(&mut conn).await - before, 1);
    let first = question
        .read(&mut conn, &Page::first(1))
        .await
        .unwrap()
        .answer;
    assert_eq!(declaration_reads(&mut conn).await - before, 2);
    assert_eq!(first.rows, [json!({"id":ids[0].0,"status":"running"})]);
    // Even just the binary definition hashes would exceed this wire size.
    assert!(first.page.cursor.as_ref().unwrap().len() < 32 * sinex_model::event_types::ALL.len());
    let next = question
        .read(&mut conn, &Page::after(&first))
        .await
        .unwrap()
        .answer;
    assert_eq!(declaration_reads(&mut conn).await - before, 3);
    assert_eq!(next.rows, [json!({"id":ids[1].0,"status":"running"})]);
}

/// A first page that does not hold the whole answer counts it only on
/// request: otherwise it reports a lower bound (its rows plus the one that
/// showed there is more), which grows with the pages read and is exact on the
/// last. A total asked for on the first page stays exact on every page.
#[devkit::test]
async fn an_exact_total_is_counted_only_on_request(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    world(&mut conn).await;
    let ctx = ctx();
    let text = "commands | sort by when";
    let all = ask_at(&mut conn, text, &ctx, Page::default())
        .await
        .unwrap();
    let answer = all.rows.len() as i64;
    assert!(
        answer >= 4,
        "the fixture answers with several pages: {answer}"
    );
    assert!(all.total_exact);
    assert_eq!(all.total, answer);

    // Without the flag: a lower bound that tightens, exact on the last page.
    let mut page = Page {
        total: false,
        size: Some(1),
        cursor: None,
    };
    let mut seen = 0;
    loop {
        let read = ask_at(&mut conn, text, &ctx, page).await.unwrap();
        seen += read.rows.len() as i64;
        match &read.page.cursor {
            Some(cursor) => {
                assert!(!read.total_exact, "page ending at {seen}");
                assert_eq!(read.total, seen + 1);
                page = Page {
                    total: false,
                    size: Some(1),
                    cursor: Some(cursor.clone()),
                };
            }
            None => {
                assert!(read.total_exact);
                assert_eq!(read.total, answer);
                break;
            }
        }
    }
    assert_eq!(seen, answer);

    // With the flag: the exact total on the first page and every continuation.
    let first = ask_at(
        &mut conn,
        text,
        &ctx,
        Page {
            total: true,
            size: Some(1),
            cursor: None,
        },
    )
    .await
    .unwrap();
    assert!(first.total_exact);
    assert_eq!(first.total, answer);
    let next = ask_at(&mut conn, text, &ctx, Page::after(&first))
        .await
        .unwrap();
    assert!(next.total_exact);
    assert_eq!(next.total, answer);
}
