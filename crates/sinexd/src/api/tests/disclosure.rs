//! No answer shows text that quotes input without a class to a caller who may
//! not read guarded values. A marked secret goes in through each way an input
//! can fail, and every answer is searched for it. The commands are those of
//! [`super::examples`], which must name every declared one.
use super::*;
use sinex_model::event_types::coverage::{CoverageCompleteness, CoverageState, SourceCoverage};
use sinex_model::stage::WITHHELD;
use sinex_query::Table;

pub(super) const SECRET: &str = "marked-secret-7f3a";
const STAGE: &str = "00000000-0000-7000-8000-0000000000a1";

/// Record the failures: a line its parser refuses, a stage stored with the
/// raw error of a read, an operation on a private query, an input whose read
/// failed, a refused frame, and a guarded reading beside them.
pub(super) async fn plant(w: &World, directory: &std::path::Path) {
    let export = directory.join("issues.jsonl");
    std::fs::write(&export, format!("{{\"id\": \"{SECRET}\n")).unwrap();
    let (_, staged) = domain(
        w,
        Some(OPERATOR),
        "stage",
        json!({"path": [export], "parser": ["beads"], "follow": true}),
    )
    .await;
    assert!(staged["value"]["inventory"].is_object(), "{staged}");
    let mut conn = w.reads.acquire().await.unwrap();
    let quoted: i64 =
        sqlx::query_scalar("SELECT count(*) FROM raw.failures WHERE reason LIKE '%' || $1 || '%'")
            .bind(SECRET)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert!(quoted > 0, "the parser no longer quotes its input");

    let error = format!("not a row: {SECRET}");
    let accounting = json!(sinex_model::Accounting {
        failures: 1,
        first_failure: Some(error.clone()),
        ..Default::default()
    });
    let progress = json!({"files": [{
        "path": "/synthetic/input", "reading": {"as": "parsed", "formats": ["beads"]},
        "members": [{"name": "input", "disposition": "failed",
            "sources": ["work.beads"], "reason": error}],
        "products": {"work.beads": {"state": "failed", "error": error,
            "category": "source read failed", "accounting": accounting}},
    }]});
    for (id, kind, scope, progress, refusals) in [
        (STAGE, "stage", json!({}), progress, json!([error])),
        (
            "00000000-0000-7000-8000-0000000000a2",
            "archive",
            json!({"query": format!("events where payload.title = {SECRET}")}),
            json!({}),
            json!([]),
        ),
    ] {
        sqlx::query(
            "INSERT INTO core.operations (id,kind,actor,scope,start_seq,progress,refusals,counts,result)
             VALUES ($1::uuid,$2,'operator',$3,0,$4,$5,$6,'stopped_early')",
        )
        .bind(id)
        .bind(kind)
        .bind(scope)
        .bind(progress)
        .bind(refusals)
        .bind(json!({"files": 1, "stored_without_parser": 0, "accounting": accounting}))
        .execute(&mut *conn)
        .await
        .unwrap();
    }
    sqlx::query(
        "INSERT INTO core.ingress_frames (producer,frame,outcome,refusal)
         VALUES ('synthetic',$1,$2,$1)",
    )
    .bind(&error)
    .bind(json!({"result": "refused", "kind": "malformed", "reason": error}))
    .execute(&mut *conn)
    .await
    .unwrap();
    drop(conn);

    let missing = SourceCoverage {
        observed_run: None,
        observed_class: Some(Class::Guarded),
        observed_source: "work.beads".into(),
        binding: "synthetic-beads".into(),
        host: "h".into(),
        started_at: Timestamp::now(),
        ended_at: Timestamp::now(),
        state: CoverageState::Missing,
        reason: Some(error),
        completeness: CoverageCompleteness::Unknown,
        bounded_by: "read attempt".into(),
        events: 0,
        failures: 1,
    };
    let coverage = Event::build(
        &missing,
        "source.observation",
        Origin::Record {
            location: RecordLocation {
                material: MaterialId::new(),
                record_offset: 0,
            },
            output_index: 0,
        },
        ReadingOrder(1),
        *blake3::hash(b"synthetic coverage").as_bytes(),
        Class::Guarded,
    )
    .unwrap();
    let mut guarded = command(SECRET, 900);
    guarded.class = Class::Guarded;
    admit_events(w, vec![coverage, guarded]).await;
}

pub(super) fn assert_clean(token: &str, request: &str, body: &Value) {
    assert!(
        !body.to_string().contains(SECRET),
        "{token} reads the secret from {request}: {body}"
    );
}

#[devkit::test]
async fn unclassed_text_stays_with_callers_who_may_read_guarded_values(
    db: devkit::pg::TestDatabase,
) {
    let directory = tempfile::tempdir().unwrap();
    let w = world(db).await;
    plant(&w, directory.path()).await;
    for token in [READ, AGENT] {
        for table in Table::ALL {
            let (_, body) = query(&w, token, table.name(), Some(50), None).await;
            assert_ne!(body["outcome"], "error", "{}: {body}", table.name());
            assert_clean(token, table.name(), &body);
            for field in table.fields() {
                let selection = format!("{} | fields {}", table.name(), field.name);
                let (_, body) = query(&w, token, &selection, Some(50), None).await;
                assert_clean(token, &selection, &body);
            }
        }
        // A filter must not tell what the answer withholds.
        let probe = format!("failures where reason ~ \"{SECRET}\"");
        let (_, body) = query(&w, token, &probe, Some(50), None).await;
        assert_eq!(body["value"]["population"]["rows"], json!([]), "{body}");
        for arguments in [json!({}), json!({"brief": true})] {
            let (_, body) = surface::status_call(&w, Some(token), arguments).await;
            assert_clean(token, "status", &body);
        }
        let (_, shown) = domain(&w, Some(token), "stage_show", json!({"operation": STAGE})).await;
        assert_clean(token, "stage_show", &shown);
        assert_eq!(shown["value"]["failures"], json!([WITHHELD]), "{shown}");
        let file = &shown["value"]["inventory"]["files"][0];
        let product = &file["products"]["work.beads"];
        assert_eq!(product["state"], "failed", "{shown}");
        assert_eq!(product["category"], "source read failed", "{shown}");
        assert_eq!(product["accounting"]["failures"], 1, "{shown}");
        // Enough to report a failed record: what, where, when, and which
        // grant shows the rest.
        let (_, body) = query(
            &w,
            token,
            "failures | fields source, material, offset, when, reason",
            Some(50),
            None,
        )
        .await;
        let rows = body["value"]["population"]["rows"].as_array().unwrap();
        assert!(!rows.is_empty(), "{body}");
        for row in rows {
            assert_eq!(row["source"], "work.beads", "{body}");
            assert!(
                !row["when"].is_null() && !row["material"].is_null(),
                "{body}"
            );
            assert_eq!(
                row["reason"],
                "unreadable record; the guarded grant shows the text"
            );
        }
    }
    // The operator still reads each of them.
    for selection in [
        "failures | fields reason",
        "operations | fields scope",
        "events where event_type = source.coverage | fields payload.reason",
    ] {
        let (_, body) = query(&w, OPERATOR, selection, Some(50), None).await;
        assert!(body.to_string().contains(SECRET), "{selection}: {body}");
    }
    let (_, shown) = domain(
        &w,
        Some(OPERATOR),
        "stage_show",
        json!({"operation": STAGE}),
    )
    .await;
    assert!(shown.to_string().contains(SECRET), "{shown}");
}
