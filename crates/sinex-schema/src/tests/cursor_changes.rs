use super::*;
use serde_json::{Value, json};
use sinex_model::cursor_delta;

const BLOB: &str = "blake3:0000000000000000000000000000000000000000000000000000000000000000";

fn uuid(n: u64) -> String {
    format!("01800000-0000-7000-8000-{n:012x}")
}

/// A repository-like cursor that grows and changes a little at each part.
fn cursor(part: u32) -> Value {
    if part == 0 {
        return Value::Null;
    }
    let mut refs = serde_json::Map::new();
    refs.insert("heads/main".into(), json!(format!("{part:040x}")));
    for tag in 0..part / 10 {
        refs.insert(format!("tags/v{tag}"), json!(format!("{tag:040x}")));
    }
    json!({"refs": refs, "tips": (part.saturating_sub(4)..part).collect::<Vec<_>>()})
}

async fn at_version_before(conn: &mut PgConnection) -> i32 {
    let before = version_before(|step| matches!(step, upgrades::Step::CursorChanges));
    sqlx::query("UPDATE sinex_schema.applied SET version = $1, declaration_hash = NULL")
        .bind(before)
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("INSERT INTO core.blobs (hash,size,status) VALUES ($1,0,'present')")
        .bind(BLOB)
        .execute(&mut *conn)
        .await
        .unwrap();
    before
}

async fn input(conn: &mut PgConnection, id: &str) {
    sqlx::query(
        "INSERT INTO raw.inputs (id,binding,kind,locator,host) VALUES ($1::uuid,$1,'api','repo','host')",
    )
    .bind(id)
    .execute(&mut *conn)
    .await
    .unwrap();
}

async fn part(
    conn: &mut PgConnection,
    id: &str,
    input: Option<&str>,
    index: i32,
    previous: Option<&str>,
    manifest: &Value,
) {
    sqlx::query(
        "INSERT INTO raw.materials (id,input_id,part_index,previous_part_id,blob,length,manifest)
         VALUES ($1::uuid,$2::uuid,$3,$4::uuid,$5,0,$6)",
    )
    .bind(id)
    .bind(input)
    .bind(index)
    .bind(previous)
    .bind(BLOB)
    .bind(manifest)
    .execute(&mut *conn)
    .await
    .unwrap();
}

async fn manifest(conn: &mut PgConnection, id: &str) -> Value {
    sqlx::query_scalar("SELECT manifest FROM raw.materials WHERE id = $1::uuid")
        .bind(id)
        .fetch_one(&mut *conn)
        .await
        .unwrap()
}

/// Every stored chain is re-encoded as the writer records it now: whole at
/// the first part, at the first part after a null cursor and at every
/// 256th part, and otherwise as a change that rebuilds the same cursor.
/// Parts that already were changes, unlinked parts and other materials keep
/// their meaning, and other manifest fields are kept.
#[devkit::test]
async fn stored_cursor_chains_become_changes_that_rebuild_every_cursor(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let before = at_version_before(&mut conn).await;
    let chain = uuid(1);
    input(&mut conn, &chain).await;
    let parts = 258u32;
    for index in 0..parts {
        let mut stored = json!({"media_type": "application/x-ndjson", "order_base": index});
        if index == 5 {
            // A part written after the writer began recording changes.
            stored["asked_with_change"] = cursor_delta::diff(&cursor(4), &cursor(5));
            stored["asked_with_blake3"] = json!(cursor_delta::digest(&cursor(5)));
        } else {
            stored["asked_with"] = cursor(index);
        }
        let previous = (index > 0).then(|| uuid(100 + u64::from(index) - 1));
        part(
            &mut conn,
            &uuid(100 + u64::from(index)),
            Some(&chain),
            i32::try_from(index).unwrap(),
            previous.as_deref(),
            &stored,
        )
        .await;
    }
    // A second input whose later part does not name the earlier one.
    let other = uuid(2);
    input(&mut conn, &other).await;
    part(
        &mut conn,
        &uuid(10),
        Some(&other),
        0,
        None,
        &json!({"asked_with": cursor(3)}),
    )
    .await;
    part(
        &mut conn,
        &uuid(11),
        Some(&other),
        1,
        None,
        &json!({"asked_with": cursor(4)}),
    )
    .await;
    let unrelated = json!({"media_type": "text/plain"});
    part(&mut conn, &uuid(20), None, 0, None, &unrelated).await;

    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded {
            from: before,
            to: VERSION
        }
    );

    let mut rebuilt = Value::Null;
    for index in 0..parts {
        let stored = manifest(&mut conn, &uuid(100 + u64::from(index))).await;
        assert_eq!(stored["order_base"], json!(index));
        assert_eq!(stored["media_type"], json!("application/x-ndjson"));
        let whole = matches!(index, 0 | 1 | 256);
        assert_eq!(stored.get("asked_with").is_some(), whole, "part {index}");
        assert_eq!(
            stored.get("asked_with_change").is_none(),
            whole,
            "part {index}"
        );
        rebuilt = if whole {
            stored["asked_with"].clone()
        } else {
            let next = cursor_delta::apply(&rebuilt, &stored["asked_with_change"]).unwrap();
            assert_eq!(
                stored["asked_with_blake3"],
                json!(cursor_delta::digest(&next))
            );
            next
        };
        assert_eq!(rebuilt, cursor(index), "part {index}");
    }
    assert_eq!(
        manifest(&mut conn, &uuid(11)).await,
        json!({"asked_with": cursor(4)})
    );
    assert_eq!(manifest(&mut conn, &uuid(20)).await, unrelated);
}

/// A stored change that does not rebuild its recorded digest fails the
/// step, and the database stays at its old version with its manifests.
#[devkit::test]
async fn a_change_that_does_not_rebuild_its_digest_leaves_the_database_unchanged(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let before = at_version_before(&mut conn).await;
    let chain = uuid(1);
    input(&mut conn, &chain).await;
    let first = json!({"asked_with": cursor(1)});
    let broken = json!({
        "asked_with_change": cursor_delta::diff(&cursor(1), &cursor(2)),
        "asked_with_blake3": cursor_delta::digest(&cursor(3)),
    });
    let third = json!({"asked_with": cursor(3)});
    part(&mut conn, &uuid(100), Some(&chain), 0, None, &first).await;
    part(
        &mut conn,
        &uuid(101),
        Some(&chain),
        1,
        Some(&uuid(100)),
        &broken,
    )
    .await;
    part(
        &mut conn,
        &uuid(102),
        Some(&chain),
        2,
        Some(&uuid(101)),
        &third,
    )
    .await;

    let error = apply(&mut conn).await.unwrap_err();
    assert!(error.to_string().contains("digest"), "{error}");
    let version: i32 = sqlx::query_scalar("SELECT version FROM sinex_schema.applied")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(version, before);
    assert_eq!(manifest(&mut conn, &uuid(101)).await, broken);
    assert_eq!(manifest(&mut conn, &uuid(102)).await, third);
}
