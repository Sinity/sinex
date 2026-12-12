use super::*;
use cursor::accept;

async fn page(conn: &mut PgConnection, question: &Question, page: Page) -> QueryPage {
    question.read(conn, &page).await.unwrap().answer
}

#[devkit::test]
async fn retained_match_status_tracks_the_selected_run(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    calendar::point(&mut conn, "solo", "2026-09-14T08:00:00Z").await;
    let id: Uuid = sqlx::query_scalar("SELECT id FROM core.runs")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    let text = "runs where near (runs) within 1h | fields id, match.status";
    let expected = [json!({"id":id,"match.status":"running"})];
    assert_eq!(ask(&mut conn, text).await.rows, expected);
    let question = accept(&mut conn, "explicit", text).await;
    assert_eq!(
        page(&mut conn, &question, Page::default()).await.rows,
        expected
    );
    crate::runs::end(&mut conn, RunId(id)).await.unwrap();
    let retry = accept(&mut conn, "explicit", text).await;
    assert_eq!(
        page(&mut conn, &retry, Page::default()).await.rows,
        [json!({"id":id,"match.status":"finished"})]
    );
}

#[devkit::test]
async fn retained_match_keeps_implicit_columns(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    calendar::point(&mut conn, "solo", "2026-09-14T08:00:00Z").await;
    let text = "runs where near (runs where status = running) within 1h";
    let direct = ask(&mut conn, text).await;
    assert_eq!(column(&direct, "match.status"), ["running"]);
    let question = accept(&mut conn, "implicit", text).await;
    let retained = page(&mut conn, &question, Page::default()).await;
    assert_eq!(retained.columns, direct.columns);
    assert_eq!(retained.rows, direct.rows);
    let id = serde_json::from_value(direct.rows[0]["id"].clone()).unwrap();
    crate::runs::end(&mut conn, RunId(id)).await.unwrap();
    let unmatched = page(&mut conn, &question, Page::default()).await;
    assert_eq!(unmatched.columns, direct.columns);
    assert_eq!(unmatched.total, 1);
    assert_eq!(unmatched.rows[0]["status"], "finished");
    assert_eq!(unmatched.rows[0].get("match.status"), Some(&Json::Null));
}

#[devkit::test]
async fn retained_match_can_change_or_disappear_without_reselecting_subjects(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    for (name, at) in [
        ("a", "08:00"),
        ("b", "08:08"),
        ("early", "08:01"),
        ("late", "08:04"),
    ] {
        calendar::point(&mut conn, name, &format!("2026-09-14T{at}:00Z")).await;
    }
    let text = "runs | where status = running AND producer != early AND producer != late AND near
        (runs where (producer = early OR producer = late) AND status = running | fields producer as label, started)
        within 5m pick first by day(started), started desc
        | where match.label = late | sort by match.distance | limit 2
        | fields producer, match.label as chosen, match.distance as seconds";
    let expected = [
        json!({"producer":"b","chosen":"late","seconds":-240.0}),
        json!({"producer":"a","chosen":"late","seconds":240.0}),
    ];
    let direct = ask(&mut conn, text).await;
    assert_eq!(direct.rows, expected);
    let question = accept(&mut conn, "picked", text).await;
    let first = page(&mut conn, &question, Page::first(1)).await;
    assert_eq!(first.read_as, direct.read_as);
    assert_eq!(first.total, 2);
    assert_eq!(first.rows, expected[..1]);
    let next = Page::after(&first);
    calendar::point(&mut conn, "c", "2026-09-14T08:03:00Z").await;
    sqlx::query("UPDATE core.runs SET ended_at=now() WHERE name='a'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        question.read(&mut conn, &next).await.unwrap().answer.rows,
        expected[1..]
    );
    sqlx::query("UPDATE core.runs SET ended_at=now() WHERE name='late'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(matches!(
        question.read(&mut conn, &next).await,
        Err(Error::StaleCursor)
    ));
    assert_eq!(ask(&mut conn, text).await.total, 0);
    let retry = accept(&mut conn, "picked", text).await;
    let answer = page(&mut conn, &retry, Page::default()).await;
    assert_eq!(answer.total, 2);
    assert_eq!(
        answer.rows,
        [
            json!({"producer":"b","chosen":null,"seconds":null}),
            json!({"producer":"a","chosen":"early","seconds":60.0}),
        ]
    );
}

#[devkit::test]
async fn retained_match_uses_admitted_contributors_at_the_accepted_cut(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = admit_commands(&mut conn, &[("one", "/a"), ("two", "/b")]).await;
    calendar::point(&mut conn, "subject", "2026-09-14T08:00:00Z").await;
    let text = "runs where producer = subject AND near
        (commands | fields id, command)
        within 5m pick first by command desc
        | fields producer, match.id as chosen, match.command as label";
    let question = accept(&mut conn, "events", text).await;
    let newer = admit_commands(&mut conn, &[("zzz", "/c")]).await;
    assert_eq!(
        column(&ask(&mut conn, text).await, "chosen"),
        [json!(newer[0].0)]
    );
    let read = question.read(&mut conn, &Page::default()).await.unwrap();
    assert_eq!(
        read.answer.rows,
        [json!({"producer":"subject","chosen":ids[1].0,"label":"two"})]
    );
    assert_eq!(read.event_ids, [None]);

    // The public run has no event identity. Its private provenance still
    // includes both matching readings, independent of which one was picked.
    let plan = accepted_subjects(&bind(text, &ctx()).unwrap());
    let compiled = compile_query(&mut conn, &ctx(), question.position, &plan)
        .await
        .unwrap()
        .accepted_population(question.population.unwrap().0, &plan);
    let (sql, values) = compiled.project(r#"SELECT q."_parents""#).render();
    let mut parents = sql::bind_scalar(sqlx::query_scalar::<_, Vec<Uuid>>(&sql), values)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    parents.sort();
    let mut expected = [ids[0].0, ids[1].0];
    expected.sort();
    assert_eq!(parents, expected);
}

#[devkit::test]
async fn discarded_match_text_leaves_the_index_out_of_continuation(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    admit_commands(&mut conn, &[("needle", "/a")]).await;
    for name in ["alpha", "beta"] {
        calendar::point(&mut conn, name, "2026-09-14T08:00:00Z").await;
    }
    let text = "runs where (producer = alpha OR producer = beta) AND near (commands) within 5m
        | sort by producer | fields producer, match.text as evidence";
    let visible = accept(&mut conn, "visible", text).await;
    let pruned = accept(&mut conn, "pruned", &format!("{text} | fields producer")).await;
    let first = page(&mut conn, &visible, Page::first(1)).await;
    assert_eq!(first.rows, [json!({"producer":"alpha","evidence":null})]);
    let reduced = page(&mut conn, &pruned, Page::first(1)).await;
    assert_eq!(reduced.rows, [json!({"producer":"alpha"})]);
    catch_up_search_text(&mut conn).await.unwrap();
    assert!(matches!(
        visible.read(&mut conn, &Page::after(&first)).await,
        Err(Error::StaleCursor)
    ));
    let retry = page(&mut conn, &visible, Page::default()).await;
    assert!(
        retry.rows[0]["evidence"]
            .as_str()
            .unwrap()
            .contains("needle")
    );
    let next = page(&mut conn, &pruned, Page::after(&reduced)).await;
    assert_eq!(next.rows, [json!({"producer":"beta"})]);
}
