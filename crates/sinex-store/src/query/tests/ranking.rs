//! Word-search ranking against hand-graded judgments. The corpus and grades
//! in `tests/search-judgments.json` were written from the text alone; every
//! query runs through the public query reader and its paging, and each
//! substitute ordering (constant, inverted, identifier) must break at least
//! one judged pair while keeping the same rows.
use super::*;
use std::collections::{BTreeMap, BTreeSet};

#[derive(serde::Deserialize)]
struct Judgments {
    documents: Vec<Document>,
    queries: Vec<Judged>,
}

#[derive(serde::Deserialize)]
struct Document {
    label: String,
    minute: i64,
    text: String,
    #[serde(default)]
    padding: usize,
    #[serde(default)]
    class: Option<String>,
}

#[derive(serde::Deserialize)]
struct Judged {
    query: String,
    #[serde(default)]
    grants: String,
    grades: BTreeMap<String, u8>,
}

impl Judged {
    /// Judged pairs `(better, worse)` that the returned order puts the wrong
    /// way round, plus any row returned without a grade or a graded row missing.
    fn violations(&self, order: &[String]) -> Vec<String> {
        let mut found = Vec::new();
        let returned: BTreeSet<&str> = order.iter().map(String::as_str).collect();
        let graded: BTreeSet<&str> = self.grades.keys().map(String::as_str).collect();
        if returned != graded || returned.len() != order.len() {
            found.push(format!("rows {order:?}, judged {graded:?}"));
        }
        for (i, earlier) in order.iter().enumerate() {
            for later in &order[i + 1..] {
                if let (Some(a), Some(b)) = (self.grades.get(earlier), self.grades.get(later))
                    && a < b
                {
                    found.push(format!("{later} (grade {b}) after {earlier} (grade {a})"));
                }
            }
        }
        found
    }
}

async fn admit_corpus(
    conn: &mut crate::AdmissionContext,
    documents: &[Document],
) -> BTreeMap<Uuid, String> {
    let build = sinex_model::event_types::find("chat.message")
        .unwrap()
        .build;
    let mut labels = BTreeMap::new();
    let mut events = Vec::new();
    for document in documents {
        let text = "pad ".repeat(document.padding) + &document.text;
        let sent_at = Timestamp::from_unix_secs(BASE + 60 * document.minute).unwrap();
        let class = match document.class.as_deref() {
            None => Class::Open,
            Some("guarded") => Class::Guarded,
            Some(other) => panic!("unknown fixture class {other}"),
        };
        let event = build(
            &json!({"buffer": "corpus", "sent_at": sent_at, "kind": "message", "text": text}),
            "test.search",
            Origin::Record {
                location: RecordLocation {
                    material: MaterialId::new(),
                    record_offset: 0,
                },
                output_index: 0,
            },
            ReadingOrder(1),
            *blake3::hash(document.label.as_bytes()).as_bytes(),
            class,
        )
        .unwrap();
        labels.insert(event.id.0, document.label.clone());
        events.push(event);
    }
    let mut tx = conn.begin().await.unwrap();
    tx.admit_fixture(
        &Batch {
            run: RunId::new(),
            kind: BatchKind::Api {
                actor: "test".into(),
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
    labels
}

/// Every row of `text`, two per page, as fixture labels in answer order.
async fn ranked_labels(
    conn: &mut PgConnection,
    labels: &BTreeMap<Uuid, String>,
    text: &str,
) -> Vec<String> {
    let mut page = ask_page(conn, text, Page::first(2)).await;
    let mut order = Vec::new();
    loop {
        order.extend(page.rows.iter().map(|row| {
            let id: Uuid = row["id"].as_str().unwrap().parse().unwrap();
            labels[&id].clone()
        }));
        if page.page.cursor.is_none() {
            break;
        }
        page = ask_page(conn, text, Page::after(&page)).await;
    }
    order
}

#[devkit::test]
async fn word_search_ranking_keeps_hand_judged_pair_order(db: devkit::pg::TestDatabase) {
    let judgments: Judgments =
        serde_json::from_str(include_str!("../../../tests/search-judgments.json")).unwrap();
    let mut conn = crate::AdmissionContext::connect(&db.url(None))
        .await
        .unwrap();
    let labels = admit_corpus(&mut conn, &judgments.documents).await;
    catch_up_search_text(&mut conn).await.unwrap();
    let split = labels
        .iter()
        .find(|(_, l)| *l == "split-subject")
        .unwrap()
        .0;
    let pieces: i64 = sqlx::query_scalar("SELECT count(*) FROM core.search_text WHERE event_id=$1")
        .bind(split)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert!(pieces > 1, "the split fixture is indexed as {pieces} piece");

    let mut control_violations: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for judged in &judgments.queries {
        set_grants(&mut conn, &judged.grants).await.unwrap();
        let ranked = ranked_labels(&mut conn, &labels, &judged.query).await;
        let violations = judged.violations(&ranked);
        assert!(
            violations.is_empty(),
            "{} (grants {:?}): {violations:?}",
            judged.query,
            judged.grants
        );
        // The same selection ordered as if every rank were equal (the answer's
        // own tiebreak by time), by rank reversed, and by identifier.
        for (control, stage) in [
            ("constant", "sort by when"),
            ("inverted", "sort by rank"),
            ("identifier", "sort by id"),
        ] {
            let text = format!("{} | {stage}", judged.query);
            let order = ranked_labels(&mut conn, &labels, &text).await;
            let mut sorted = order.clone();
            sorted.sort();
            let mut expected = ranked.clone();
            expected.sort();
            assert_eq!(sorted, expected, "{text} changed the selected rows");
            control_violations.entry(control).or_default().extend(
                judged
                    .violations(&order)
                    .into_iter()
                    .map(|v| format!("{} (grants {:?}): {v}", judged.query, judged.grants)),
            );
        }
    }
    set_grants(&mut conn, "").await.unwrap();
    for control in ["constant", "inverted", "identifier"] {
        let violations = control_violations.remove(control).unwrap_or_default();
        assert!(
            !violations.is_empty(),
            "the {control} ordering satisfied every judgment"
        );
        eprintln!("{control} ordering violates: {violations:#?}");
    }
}
