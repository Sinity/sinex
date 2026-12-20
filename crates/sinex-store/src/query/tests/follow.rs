use super::*;

#[devkit::test]
async fn follow_position_waits_for_search_read_model(db: devkit::pg::TestDatabase) {
    let url = db.url(None);
    let mut conn = crate::AdmissionContext::connect(&url).await.unwrap();
    admit_commands(&mut conn, &[("cargo build", "/src/tide")]).await;
    let committed = current_seq(&mut conn).await.unwrap();
    assert!(committed > 0);
    assert_eq!(follow_position(&mut conn, &text_reads()).await.unwrap(), 0);

    let mut indexer = PgConnection::connect(&url).await.unwrap();
    let mut tx = indexer.begin().await.unwrap();
    let page = crate::commit_log::tests::after(&mut tx, 0, 100, i64::MAX)
        .await
        .unwrap();
    crate::read_models::apply_search_text(&mut tx, &page.events)
        .await
        .unwrap();
    crate::commit_log::set_consumer_position(
        &mut tx,
        crate::read_models::SEARCH_TEXT,
        page.up_to.unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(follow_position(&mut conn, &text_reads()).await.unwrap(), 0);
    tx.commit().await.unwrap();
    assert_eq!(
        follow_position(&mut conn, &text_reads()).await.unwrap(),
        committed
    );
}

#[devkit::test]
async fn follow_range_excludes_later_commits_from_every_page(db: devkit::pg::TestDatabase) {
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    admit_commands(&mut conn, &[("cargo before", "/src/tide")]).await;
    let after = current_seq(&mut conn).await.unwrap();
    let within = admit_commands(
        &mut conn,
        &[
            ("cargo first", "/src/tide"),
            ("cargo second", "/src/tide"),
            ("cargo third", "/src/tide"),
        ],
    )
    .await;
    catch_up_search_text(&mut conn).await.unwrap();
    let through = follow_position(&mut conn, &text_reads()).await.unwrap();
    let later = admit_commands(&mut conn, &[("cargo later", "/src/tide")]).await;
    catch_up_search_text(&mut conn).await.unwrap();
    let context = ctx();
    let text = "commands where cargo";
    let mut page = Page {
        total: false,
        size: Some(2),
        cursor: None,
    };
    let mut rows = Vec::new();
    loop {
        let answer = read_follow(
            &mut conn,
            text,
            &context,
            &page,
            FollowRange::events(after, through),
        )
        .await
        .unwrap();
        rows.extend(column(&answer.answer, "id"));
        assert!(answer.positions.iter().all(|&p| p > after && p <= through));
        page.cursor = answer.answer.page.cursor;
        if page.cursor.is_none() {
            break;
        }
    }
    let expected: std::collections::BTreeSet<_> = within
        .iter()
        .map(|(fused, _)| json!(fused).to_string())
        .collect();
    assert_eq!(
        rows.len(),
        expected.len(),
        "range ({after}, {through}], rows={rows:?}, expected={expected:?}"
    );
    assert_eq!(
        rows.into_iter()
            .map(|id| id.to_string())
            .collect::<std::collections::BTreeSet<_>>(),
        expected
    );

    let next = follow_position(&mut conn, &text_reads()).await.unwrap();
    let answer = read_follow(
        &mut conn,
        text,
        &context,
        &Page::default(),
        FollowRange::events(through, next),
    )
    .await
    .unwrap();
    let expected: std::collections::BTreeSet<_> = later
        .iter()
        .map(|(fused, _)| json!(fused).to_string())
        .collect();
    let rows = column(&answer.answer, "id");
    assert_eq!(rows.len(), expected.len());
    assert_eq!(
        rows.into_iter()
            .map(|id| id.to_string())
            .collect::<std::collections::BTreeSet<_>>(),
        expected
    );
}

/// The reads of a query that uses the search read model.
fn text_reads() -> sinex_query::ReadDependencies {
    sinex_query::ReadDependencies {
        search_text: true,
        ..Default::default()
    }
}
