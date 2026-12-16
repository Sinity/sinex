use super::*;
use sinex_query::{ALIASES, FieldType};

#[devkit::test]
fn main_times_and_promoted_fields_have_sql() {
    for table in Table::ALL {
        let main = table
            .field(table.main_time())
            .expect("main time is a field");
        assert!(field(main.id).is_some(), "{}", table.name());
    }
    for alias in ALIASES {
        for f in alias.fields {
            assert!(
                alias_field(alias.name, f.name).is_some(),
                "{}.{}",
                alias.name,
                f.name
            );
        }
        if alias.spans {
            assert!(
                span(Table::Events, Some(alias.name)).is_some(),
                "{}",
                alias.name
            );
            assert!(
                alias
                    .fields
                    .iter()
                    .any(|f| f.name == "start" && f.ty == FieldType::Time)
            );
        }
    }
}

#[devkit::test]
async fn unknown_interval_ends_do_not_gain_durations_and_boot_fences_are_not_open(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let duration = super::alias_field("intervals", "duration").unwrap();
    let open = super::alias_field("now", "open").unwrap();
    let sql = format!(
        "WITH e AS (SELECT $1::jsonb AS payload) SELECT ({})::float8, {} FROM e",
        duration.replace("{t}", "e"),
        open.replace("{t}", "e")
    );
    let read =
        |payload: serde_json::Value| sqlx::query_as::<_, (Option<f64>, bool)>(&sql).bind(payload);
    let start = "2026-01-02T03:00:00Z";
    for (payload, expected) in [
        (
            serde_json::json!({"started_at": start, "ended_at": "2026-01-02T03:01:30Z"}),
            (Some(90.0), false),
        ),
        // An unknown end is no duration, and the interval is still open.
        (
            serde_json::json!({"started_at": start, "ended_at": null}),
            (None, true),
        ),
        // A boot fenced by the next one has no known end and is not open.
        (
            serde_json::json!({"started_at": start, "ended_at": null,
                "fenced_at": "2026-01-02T04:00:00Z"}),
            (None, false),
        ),
    ] {
        assert_eq!(
            read(payload.clone()).fetch_one(&mut conn).await.unwrap(),
            expected,
            "{payload}"
        );
    }
}

#[devkit::test]
async fn transformed_interval_end_placeholders_remain_unknown_without_cast_failures(
    db: devkit::pg::TestDatabase,
) {
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let (_, end, _) = span(Table::Events, Some("intervals")).unwrap();
    let sql = format!(
        "WITH e AS (SELECT $1::jsonb AS payload) SELECT {} FROM e",
        end.replace("{t}", "e")
    );
    let hidden: Option<time::OffsetDateTime> = sqlx::query_scalar(&sql)
        .bind(serde_json::json!({"ended_at":"[masked]","fenced_at":"hash:opaque"}))
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert!(hidden.is_none());
    let known: Option<time::OffsetDateTime> = sqlx::query_scalar(&sql)
        .bind(serde_json::json!({"ended_at":"[masked]","fenced_at":"2026-01-02T03:04:05Z"}))
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        known,
        Some(
            sinex_model::Timestamp::from_unix_secs(1767323045)
                .unwrap()
                .0
        )
    );
}

#[devkit::test]
async fn recall_sql_applies_every_catalog_class_and_promotion(db: devkit::pg::TestDatabase) {
    use sinex_model::event_types::ALL;
    use sqlx::Connection;
    let mut conn = sqlx::PgConnection::connect(&db.url(None)).await.unwrap();
    let mut names = Vec::new();
    let mut payloads = Vec::new();
    let mut expected = Vec::new();
    for kind in ALL {
        names.push(kind.event_type);
        payloads.push(serde_json::json!({}));
        expected.push(sinex_model::DbCheck::as_db(&kind.recall_class));
        for rule in kind.incidents {
            for value in rule.values {
                names.push(kind.event_type);
                payloads.push(serde_json::json!({(rule.field): value}));
                expected.push("incident");
            }
        }
    }
    let outside = sinex_model::KindDeclaration::schemaless(
        sinex_model::KindRef {
            name: "example.synthetic".into(),
            version: 1,
        },
        "example".into(),
        Some(sinex_model::event_types::RecallClass::State),
    );
    sinex_schema::kinds::register(&mut conn, "example", &[outside])
        .await
        .unwrap();
    names.push("example.synthetic");
    payloads.push(serde_json::json!({"priority": 0}));
    expected.push("state");
    let sql = format!(
        "SELECT {} FROM unnest($1::text[], $2::jsonb[]) WITH ORDINALITY AS e(event_type,payload,n) ORDER BY n",
        field(FieldId::Event(EventField::RecallClass))
            .unwrap()
            .replace("{t}.kind_version", "1")
            .replace("{t}", "e")
    );
    let actual: Vec<String> = sqlx::query_scalar(&sql)
        .bind(&names)
        .bind(&payloads)
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(actual.len(), expected.len());
    for (i, class) in actual.iter().enumerate() {
        assert_eq!(class, expected[i], "{} {}", names[i], payloads[i]);
    }
}
