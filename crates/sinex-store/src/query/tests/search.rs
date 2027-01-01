use super::*;

#[devkit::test]
async fn every_search_kind_keeps_words_phrases_prefixes_text_and_snippets(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    crate::read_models::tests::admit_search_kinds(&mut conn, Class::Open).await;
    catch_up_search_text(&mut conn).await.unwrap();
    for text in [
        "events where STRASSE",
        "events where CAFÉ",
        "events where cafe\u{301}",
        "events where cargo test",
        "events where \"cargo test\"",
        "events where car*",
    ] {
        let answer = ask(&mut conn, text).await;
        assert_eq!(answer.total, 3, "{text}: {:?}", answer.rows);
    }
    for text in ["events where absent*", "events where \"test cargo\""] {
        assert_eq!(ask(&mut conn, text).await.total, 0, "{text}");
    }
    assert_eq!(ask(&mut conn, "events where NOT absent*").await.total, 4);
    assert_eq!(
        column(
            &ask(&mut conn, "events where NOT car* | fields event_type").await,
            "event_type"
        ),
        [serde_json::json!("lake.observed")]
    );
    let rows = ask(
        &mut conn,
        "cargo | fields event_type,text,snippet | sort by event_type",
    )
    .await;
    assert_eq!(rows.total, 3);
    for row in rows.rows {
        assert!(row["text"].as_str().unwrap().contains("strasse café café"));
        assert!(row["snippet"].as_str().unwrap().contains("[cargo]"));
    }
}

#[devkit::test]
async fn word_phrase_and_prefix_obey_class_grants(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    crate::read_models::tests::admit_search_kinds(&mut conn, Class::Guarded).await;
    catch_up_search_text(&mut conn).await.unwrap();
    for grants in ["", "guarded", ""] {
        set_grants(&mut conn, grants).await.unwrap();
        for text in [
            "events where car*",
            "events where cargo",
            "events where \"cargo test\"",
        ] {
            assert_eq!(
                ask(&mut conn, text).await.total,
                if grants.is_empty() { 0 } else { 3 },
                "{grants}: {text}"
            );
        }
        let answer = ask(&mut conn, "events | fields text").await;
        if grants.is_empty() {
            for row in answer.rows {
                assert!(row["text"].is_null());
            }
        }
    }
    sqlx::query("SET ROLE sinex_reader")
        .execute(&mut conn)
        .await
        .unwrap();
    let visible: i64 = sqlx::query_scalar("SELECT count(*) FROM core.visible_search_text")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(visible, 0);
    let denied = sqlx::query("SELECT text FROM core.search_text")
        .execute(&mut conn)
        .await
        .unwrap_err();
    assert_eq!(
        denied.as_database_error().unwrap().code().as_deref(),
        Some("42501")
    );
}

async fn search_plan(conn: &mut PgConnection, query: &str) -> serde_json::Value {
    let context = ctx();
    let declared = sinex_query::bind(query, &context).unwrap();
    let position = current_seq(&mut *conn).await.unwrap();
    let compiled = compile::Compiler::new(&context, position)
        .compile(&declared)
        .unwrap();
    let (statement, values) = compiled.answer.render();
    let explain = format!("EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) {statement}");
    let plan: serde_json::Value = sql::bind_scalar(sqlx::query_scalar(&explain), values)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    plan
}

fn has_node(node: &serde_json::Value, matches: &impl Fn(&serde_json::Value) -> bool) -> bool {
    matches(node)
        || node["Plans"]
            .as_array()
            .is_some_and(|children| children.iter().any(|child| has_node(child, matches)))
}

async fn search_index(conn: &mut PgConnection, query: &str, index: &str) {
    sqlx::query(
        "WITH events AS (
           INSERT INTO core.events(id,event_type,source,run_id,material_id,record_offset,ts_quality,
             commit_seq,payload,reading_order,record_hash,class)
           SELECT uuidv7(),'command.imported','synthetic-unrelated',uuidv7(),uuidv7(),n,'unknown',
             1,'{}',1,decode(repeat('01',32),'hex'),'open' FROM generate_series(1,5000)n
           RETURNING id
         ) INSERT INTO core.search_text(event_id,text,trigram)
           SELECT id,'unrelated synthetic reading '||id::text,true FROM events",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    // Vacuum makes the index usable at its normal cost after the bulk fixture insert.
    sqlx::query("VACUUM (ANALYZE) core.search_text")
        .execute(&mut *conn)
        .await
        .unwrap();
    let plan = search_plan(conn, query).await;
    assert!(
        has_node(&plan[0]["Plan"], &|node| node["Index Name"] == index),
        "{plan}"
    );
    assert!(
        !has_node(&plan[0]["Plan"], &|node| {
            node["Node Type"] == "Seq Scan" && node["Relation Name"] == "search_text"
        }),
        "{plan}"
    );
    // A rare posting should drive the search. Even when the query
    // explicitly requests the common fixture word, recheck it by event ID.
    assert!(
        !has_node(&plan[0]["Plan"], &|node| {
            node["Index Name"] == "search_text_tsv"
                && node["Actual Loops"] != 0
                && node["Index Cond"]
                    .as_str()
                    .is_some_and(|s| s.contains("unrelated"))
        }),
        "{plan}"
    );
}

#[devkit::test]
async fn prefix_search_uses_the_word_index(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    crate::read_models::tests::admit_search_kinds(&mut conn, Class::Open).await;
    catch_up_search_text(&mut conn).await.unwrap();
    let query = "events where car* | fields id";
    search_index(&mut conn, query, "search_text_tsv").await;
    let mut indexed = column(&ask(&mut conn, query).await, "id");
    indexed.sort_by_key(ToString::to_string);
    let previous: Vec<serde_json::Value> = sqlx::query_scalar(
        "SELECT to_jsonb(event_id) FROM core.visible_search_text
         WHERE text ~ '(^| )car' ORDER BY event_id",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(indexed.len(), 3);
    assert_eq!(indexed, previous);
}

#[devkit::test]
async fn approximate_term_finds_a_misspelled_word(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    crate::read_models::tests::admit_search_kinds(&mut conn, Class::Guarded).await;
    catch_up_search_text(&mut conn).await.unwrap();
    let query = "events where workspase~ | fields event_type | sort by event_type";
    set_grants(&mut conn, "guarded").await.unwrap();
    search_index(&mut conn, query, "search_text_trigram").await;
    assert_eq!(
        column(&ask(&mut conn, query).await, "event_type"),
        [
            serde_json::json!("chat.message"),
            serde_json::json!("command.imported")
        ]
    );
    assert_eq!(ask(&mut conn, "events where workspase").await.total, 0);
    assert_eq!(
        ask(&mut conn, "events where workspase~ OR cargo")
            .await
            .total,
        3
    );
    set_grants(&mut conn, "").await.unwrap();
    assert_eq!(ask(&mut conn, query).await.total, 0);
}

#[devkit::test]
async fn indexed_words_keep_boolean_stage_and_historical_visibility(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = admit_commands(
        &mut conn,
        &[
            ("cargo test", "/one"),
            ("cargo build", "/two"),
            ("echo ready", "/three"),
        ],
    )
    .await;
    catch_up_search_text(&mut conn).await.unwrap();
    for (text, expected) in [
        ("events where cargo AND test", vec![ids[0]]),
        ("events | where cargo AND test", vec![ids[0]]),
        ("events where cargo OR ready", ids.clone()),
        ("events where NOT cargo", vec![ids[2]]),
        ("events | sort by when | limit 1 | where ready", vec![]),
        ("events where \"cargo test\"", vec![ids[0]]),
    ] {
        let answer = ask(&mut conn, text).await;
        let actual: std::collections::BTreeSet<_> = answer
            .rows
            .iter()
            .map(|row| row["id"].as_str().unwrap().parse::<Uuid>().unwrap())
            .collect();
        let expected: std::collections::BTreeSet<_> =
            expected.into_iter().flat_map(|(a, b)| [a, b]).collect();
        assert_eq!(actual, expected, "{text}");
        assert_eq!(answer.total as usize, expected.len(), "{text}");
    }
    let before = current_seq(&mut conn).await.unwrap();
    crate::lifecycle::tests::move_events(
        &mut conn,
        sinex_model::lifecycle::Act::Archive,
        vec![EventId(ids[0].1)],
        &NoDerivations,
    )
    .await;
    assert_eq!(ask(&mut conn, "events where cargo AND test").await.total, 0);
    let old = ask(
        &mut conn,
        &format!("events where cargo AND test | as of seq {before}"),
    )
    .await;
    assert_eq!(old.total, 2);
    crate::lifecycle::tests::move_events(
        &mut conn,
        sinex_model::lifecycle::Act::Restore,
        vec![EventId(ids[0].1)],
        &NoDerivations,
    )
    .await;
    assert_eq!(ask(&mut conn, "events where cargo AND test").await.total, 2);
}

#[devkit::test]
async fn indexed_words_find_matches_among_compressed_unrelated_history(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let selected = admit_commands(&mut conn, &[("specificsearchneedle", "/")]).await;
    catch_up_search_text(&mut conn).await.unwrap();
    sqlx::query("WITH events AS (
        INSERT INTO core.events(id,event_type,source,run_id,material_id,record_offset,ts_quality,commit_seq,payload,reading_order,record_hash,class)
        SELECT ((CASE WHEN n<=4096 THEN '01800000-0000-7000-8000-' ELSE '01810000-0000-7000-8000-' END)||lpad(to_hex(n),12,'0'))::uuid,
          'command.imported','synthetic-search-history',uuidv7(),uuidv7(),n,'unknown',1,'{}',1,decode(repeat('01',32),'hex'),'open'
        FROM generate_series(1,8192)n RETURNING id
      ) INSERT INTO core.search_text(event_id,text) SELECT id,'unrelated synthetic history '||id::text FROM events")
        .execute(&mut conn).await.unwrap();
    sqlx::query("SELECT compress_chunk(chunk) FROM show_chunks('core.events') chunks(chunk)
        WHERE chunk NOT IN (SELECT tableoid::regclass FROM core.events WHERE source IN ('terminal.atuin','derive.shell-fusion'))")
        .execute(&mut conn).await.unwrap();
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT relname FROM pg_class WHERE oid IN (
        SELECT compress_relid FROM _timescaledb_catalog.compression_settings
        WHERE relid IN (SELECT show_chunks('core.events')) AND compress_relid IS NOT NULL)",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(names.len(), 2);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM core.events WHERE source='synthetic-search-history'"
        )
        .fetch_one(&mut conn)
        .await
        .unwrap(),
        8192
    );
    let answer = ask(&mut conn, "specificsearchneedle").await;
    assert_eq!(answer.total, 2);
    assert_eq!(
        answer
            .rows
            .iter()
            .map(|row| row["id"].as_str().unwrap().parse::<Uuid>().unwrap())
            .collect::<std::collections::BTreeSet<_>>(),
        std::collections::BTreeSet::from([selected[0].0, selected[0].1])
    );
}

#[devkit::test]
async fn matching_compressed_search_rows_page_with_grants_and_snippets(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    sqlx::query("WITH inserted AS (
        INSERT INTO core.events(id,event_type,source,run_id,material_id,record_offset,ts_quality,commit_seq,payload,reading_order,record_hash,class)
        SELECT ((CASE WHEN n<=128 THEN '01800000-0000-7000-8000-' ELSE '01810000-0000-7000-8000-' END)||lpad(to_hex(n),12,'0'))::uuid,
          'command.imported',CASE WHEN n BETWEEN 65 AND 124 THEN 'synthetic-sparse' ELSE 'synthetic-search-reuse' END,uuidv7(),uuidv7(),n,'unknown',1,'{}',1,decode(repeat('01',32),'hex'),
          CASE WHEN n<=128 AND n%4=0 THEN 'guarded' ELSE 'open' END
        FROM generate_series(1,8320)n RETURNING id,record_offset
      ) INSERT INTO core.search_text(event_id,text)
        SELECT id,CASE WHEN record_offset<=128 AND record_offset%4=0 THEN 'matchingreuse common words private example'
                       WHEN record_offset<=128 THEN 'matchingreuse common words' ELSE 'unrelated history' END FROM inserted")
        .execute(&mut conn).await.unwrap();
    // Each term occurs in 256 split events, saturating both probes.
    // Only the original 128 events contain both, always in different
    // pieces. First-word-only hits in either direction are unkeyed.
    sqlx::query(
        "INSERT INTO core.search_text(event_id,part,text)
         SELECT id, 1, 'cobalt' FROM core.events WHERE record_offset <= 256
         UNION ALL
         SELECT id, 2, 'saffron' FROM core.events WHERE record_offset <= 128
         UNION ALL
         SELECT id, 1, 'saffron' FROM core.events WHERE record_offset BETWEEN 257 AND 384",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    for term in ["cobalt", "saffron"] {
        let postings: i64 = sqlx::query_scalar(
            "SELECT count(DISTINCT event_id) FROM core.search_text
             WHERE part > 0 AND tsv @@ plainto_tsquery('simple', $1)",
        )
        .bind(term)
        .fetch_one(&mut conn)
        .await
        .unwrap();
        assert_eq!(postings, 256, "{term}");
    }
    // A few dozen hits still need point probes. Both keyed groups
    // (64 and 60) and the four unkeyed hits mix guarded and open rows.
    sqlx::query(
        "INSERT INTO core.live_equivalence
         SELECT source,event_type,core.encode_equivalence_key(id::text),id,reading_order,record_hash
         FROM core.events WHERE record_offset<=124",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query("UPDATE core.counters SET value=greatest(value,1) WHERE name='commit_seq'")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("SELECT compress_chunk(chunk) FROM show_chunks('core.events') chunks(chunk)")
        .execute(&mut conn)
        .await
        .unwrap();
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT relname FROM pg_class WHERE oid IN (
        SELECT compress_relid FROM _timescaledb_catalog.compression_settings
        WHERE relid IN (SELECT show_chunks('core.events')) AND compress_relid IS NOT NULL)",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(names.len(), 2);
    let first = ask_page(
        &mut conn,
        "matchingreuse",
        Page {
            total: true,
            ..Page::default()
        },
    )
    .await;
    assert_eq!(first.total, 96);
    assert_eq!(first.rows.len(), 50);
    assert!(
        first
            .rows
            .iter()
            .all(|r| r["snippet"].as_str().unwrap().contains("[matchingreuse]"))
    );
    let second = ask_page(
        &mut conn,
        "matchingreuse",
        Page {
            total: true,
            size: Some(50),
            cursor: first.page.cursor.clone(),
        },
    )
    .await;
    assert_eq!(second.total, 96);
    assert_eq!(second.rows.len(), 46);
    assert!(second.page.cursor.is_none());
    let ids: std::collections::BTreeSet<_> = first
        .rows
        .iter()
        .chain(&second.rows)
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids.len(), 96);
    let split = [
        "events where cobalt AND saffron | fields id",
        "events where saffron AND cobalt | fields id",
    ];
    // Compare the entire tied population, including the second page.
    for query in [
        "events where matchingreuse AND common | fields id",
        "events where \"matchingreuse common\" | fields id",
        "events where matchingreuse OR common | fields id",
        split[0],
        split[1],
    ] {
        let page = ask_page(
            &mut conn,
            query,
            Page {
                total: true,
                ..Page::default()
            },
        )
        .await;
        assert_eq!(page.total, 96, "{query}");
        let rest = ask_page(
            &mut conn,
            query,
            Page {
                total: true,
                cursor: page.page.cursor.clone(),
                ..Page::default()
            },
        )
        .await;
        assert_eq!(rest.rows.len(), 46, "{query}");
        assert!(
            first
                .rows
                .iter()
                .chain(&second.rows)
                .map(|r| &r["id"])
                .eq(page.rows.iter().chain(&rest.rows).map(|r| &r["id"])),
            "{query}"
        );
    }
    set_grants(&mut conn, "guarded").await.unwrap();
    let guarded = ask_page(
        &mut conn,
        "matchingreuse",
        Page {
            total: true,
            ..Page::default()
        },
    )
    .await;
    assert_eq!(guarded.total, 128);
    for grants in ["guarded", ""] {
        set_grants(&mut conn, grants).await.unwrap();
        let query = "events where matchingreuse AND common | fields id,snippet";
        for text in [
            query,
            r#"events where "matchingreuse common" | fields id"#,
            split[0],
            split[1],
        ] {
            let plan = search_plan(&mut conn, text).await;
            // The intersection precedes any read of a compressed event,
            // regardless of the visibility grant or the first term.
            assert!(
                has_node(&plan[0]["Plan"], &|node| {
                    node["CTE Name"] == "candidates" && node["Actual Rows"].as_f64() == Some(128.0)
                }),
                "{plan}"
            );
            // Only the dense hidden IDs can be dropped before hydration.
            // Sparse and unkeyed hidden IDs must still fail final visibility.
            let survivors = if grants.is_empty() { 112 } else { 128 };
            assert!(
                has_node(&plan[0]["Plan"], &|node| {
                    node["CTE Name"] == "screened"
                        && node["Actual Rows"].as_f64() == Some(f64::from(survivors))
                }),
                "{plan}"
            );
        }
        let page = ask_page(
            &mut conn,
            query,
            Page {
                total: true,
                ..Page::default()
            },
        )
        .await;
        assert_eq!(page.total, if grants.is_empty() { 96 } else { 128 });
        assert!(page.rows.iter().all(|row| {
            let snippet = row["snippet"].as_str().unwrap();
            snippet.contains("[matchingreuse]")
                && snippet.contains("[common]")
                && (!grants.is_empty() || !snippet.contains("private"))
        }));
    }
    // Every matching ID exists in a compressed chunk. None may contribute
    // to the page or its count once the grant is removed.
    for (grants, expected) in [("guarded", 32), ("", 0)] {
        set_grants(&mut conn, grants).await.unwrap();
        for query in [
            "events where private AND example | fields id",
            r#"events where "private example" | fields id"#,
        ] {
            let page = ask(&mut conn, query).await;
            assert_eq!(page.total, expected, "{query}");
            assert_eq!(page.rows.len() as i64, expected, "{query}");
            assert!(page.page.cursor.is_none());
        }
    }
}

#[devkit::test]
async fn mandatory_words_intersect_events_without_changing_the_rank_piece(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = admit_commands(
        &mut conn,
        &[("unrelated", "/one"), ("unrelated other", "/two")],
    )
    .await;
    catch_up_search_text(&mut conn).await.unwrap();
    sqlx::query(
        "INSERT INTO core.search_text(event_id,part,text)
        VALUES ($1,0,'unrelated'),($1,1,'needle'),($1,2,'needle')
        ON CONFLICT(event_id,part) DO UPDATE SET text=excluded.text",
    )
    .bind(ids[0].0)
    .execute(&mut conn)
    .await
    .unwrap();
    let query = "events where unrelated AND needle | fields id";
    search_index(&mut conn, query, "search_text_tsv").await;
    for (text, highlighted) in [
        (
            "events where unrelated AND needle | fields id,snippet",
            "[unrelated]",
        ),
        (
            "events where needle AND unrelated | fields id,snippet",
            "[needle]",
        ),
        (
            "events where unrelated | where needle | fields id,snippet",
            "[unrelated]",
        ),
    ] {
        let answer = ask(&mut conn, text).await;
        assert_eq!(answer.total, 1, "{text}");
        assert_eq!(answer.rows[0]["id"], serde_json::json!(ids[0].0));
        assert!(
            answer.rows[0]["snippet"]
                .as_str()
                .unwrap()
                .contains(highlighted)
        );
    }
}

#[devkit::test]
async fn a_full_word_probe_cannot_hide_a_late_winner(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let ids = admit_commands(&mut conn, &[("early", "/one"), ("late", "/two")]).await;
    catch_up_search_text(&mut conn).await.unwrap();
    sqlx::query(
        "INSERT INTO core.search_text(event_id,part,text)
        SELECT $1,n,CASE WHEN n <= 80 THEN 'amber' ELSE 'violet' END
        FROM generate_series(1,160) n",
    )
    .bind(ids[0].0)
    .execute(&mut conn)
    .await
    .unwrap();
    for query in ["amber AND violet", "violet AND amber", "amber AND absent"] {
        let answer = ask(&mut conn, &format!("events where {query} | fields id")).await;
        assert_eq!(answer.total, if query.ends_with("absent") { 0 } else { 1 });
    }
    sqlx::query(
        "INSERT INTO core.search_text(event_id,part,text)
        VALUES ($1,1,'amber'),($1,2,'violet'),($1,3,'pearl')",
    )
    .bind(ids[1].0)
    .execute(&mut conn)
    .await
    .unwrap();
    // Neither event has the two words together in any piece. Only
    // the forward phrase crosses a real piece boundary in both.
    for (phrase, expected) in [("amber violet", 2), ("violet amber", 0)] {
        let answer = ask(&mut conn, &format!("events where \"{phrase}\" | fields id")).await;
        assert_eq!(answer.total, expected, "{phrase}");
    }
    // A phrase can qualify in one piece while another wins by rank.
    sqlx::query(
        "INSERT INTO core.search_text(event_id,part,text)
         VALUES ($1,4,'amber violet'),($1,5,'winner amber amber amber and violet violet violet')",
    )
    .bind(ids[1].0)
    .execute(&mut conn)
    .await
    .unwrap();
    let answer = ask(
        &mut conn,
        "events where \"amber violet\" | fields id,snippet",
    )
    .await;
    assert!(answer.rows.iter().any(|row| {
        row["id"] == serde_json::json!(ids[1].0)
            && row["snippet"]
                .as_str()
                .is_some_and(|s| s.contains("winner"))
    }));
    for query in ["amber AND violet", "violet AND amber"] {
        let answer = ask(&mut conn, &format!("events where {query} | fields id")).await;
        assert_eq!(answer.total, 2);
        let one = ask(
            &mut conn,
            &format!("events where {query} AND pearl | fields id"),
        )
        .await;
        assert_eq!(column(&one, "id"), [serde_json::json!(ids[1].0)]);
    }
}
