use super::*;

#[devkit::test]
async fn every_source_version_must_match_even_when_the_fingerprint_matches(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let source = SourceDeclaration {
        source: SourceRef {
            name: "example.reader".into(),
            version: 1,
        },
        family: "example".into(),
        kinds: ["example.first", "example.second"]
            .map(|name| KindDeclaration::historical(name.into()))
            .into(),
    };
    let mut reversed = source.clone();
    reversed.kinds.reverse();
    assert_eq!(source.fingerprint(), reversed.fingerprint());
    let mut next = source.clone();
    next.source.version = 2;
    next.kinds.pop();

    // A conflicting duplicate must roll back both newly inserted versions.
    assert!(matches!(
        register(&mut conn, &[next.clone(), source.clone(), reversed.clone()]).await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(load(&mut conn, &source.source).await.unwrap(), None);
    assert_eq!(load(&mut conn, &next.source).await.unwrap(), None);

    register(&mut conn, &[source.clone(), source.clone()])
        .await
        .unwrap();
    assert!(matches!(
        register(&mut conn, &[next.clone(), reversed]).await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(load(&mut conn, &next.source).await.unwrap(), None);
    register(&mut conn, &[source.clone(), next.clone()])
        .await
        .unwrap();
    assert_eq!(load(&mut conn, &source.source).await.unwrap(), Some(source));
    assert_eq!(load(&mut conn, &next.source).await.unwrap(), Some(next));
}

#[devkit::test]
async fn matching_definition_cannot_replace_a_different_saved_fingerprint(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    sqlx::query(
        r#"INSERT INTO registry.source_declarations(name,version,family,fingerprint,definition)
        VALUES ('example.reader',1,'example','different',
        '{"source":{"name":"example.reader","version":1},"family":"example","kinds":[]}')"#,
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let source = SourceDeclaration {
        source: SourceRef {
            name: "example.reader".into(),
            version: 1,
        },
        family: "example".into(),
        kinds: vec![],
    };
    assert!(matches!(
        register(&mut conn, &[source]).await,
        Err(Error::Invalid(_))
    ));
}

#[devkit::test]
async fn source_kinds_must_agree_with_each_other_and_the_registered_version(
    db: devkit::pg::TestDatabase,
) {
    use sinex_model::{EventPayload, event_types::CommandImported};
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let mut first = SourceDeclaration {
        source: SourceRef {
            name: "example.first".into(),
            version: 1,
        },
        family: "example".into(),
        kinds: vec![CommandImported::declaration().clone()],
    };
    first.kinds[0].payload_schema = None;
    assert!(matches!(
        register(&mut conn, std::slice::from_ref(&first)).await,
        Err(Error::Invalid(_))
    ));

    first.kinds[0] = KindDeclaration::historical("example.reading".into());
    let mut second = first.clone();
    second.source.name = "example.second".into();
    second.kinds[0].payload_schema = Some(serde_json::json!({"type":"object"}));
    assert!(matches!(
        register(&mut conn, &[first.clone(), second.clone()]).await,
        Err(Error::Invalid(_))
    ));
    register(&mut conn, &[first]).await.unwrap();
    assert!(matches!(
        register(&mut conn, std::slice::from_ref(&second)).await,
        Err(Error::Invalid(_))
    ));
    second.kinds[0].kind.version += 1;
    register(&mut conn, &[second]).await.unwrap();
}

#[devkit::test]
async fn changed_comments_preserve_the_source_used_to_attest_frames(db: devkit::pg::TestDatabase) {
    use sinex_model::{EventPayload, event_types::CommandImported};
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let first = SourceDeclaration {
        source: SourceRef {
            name: "example.reader".into(),
            version: 1,
        },
        family: "example".into(),
        kinds: vec![CommandImported::declaration().clone()],
    };
    register(&mut conn, std::slice::from_ref(&first))
        .await
        .unwrap();
    let mut edited = first.clone();
    edited.kinds[0].payload_schema.as_mut().unwrap()["description"] =
        serde_json::json!("Updated instructions");
    assert_ne!(first.fingerprint(), edited.fingerprint());
    assert_eq!(first.contract_hash(), edited.contract_hash());
    let mut configured = [edited.clone(), first.clone(), edited.clone()];
    register_configured(&mut conn, &mut configured)
        .await
        .unwrap();
    assert!(configured.iter().all(|source| source == &first));
    edited.kinds[0].payload_schema.as_mut().unwrap()["type"] = serde_json::json!("number");
    assert_ne!(first.contract_hash(), edited.contract_hash());
    assert!(register(&mut conn, &[edited]).await.is_err());
    assert_eq!(load(&mut conn, &first.source).await.unwrap(), Some(first));
}
