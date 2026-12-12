use super::*;
use serde_json::{Value, json};
use sqlx::types::Uuid;

pub(super) async fn before_parent_blocks(conn: &mut PgConnection) {
    conn.execute(include_str!("../../tests/fixtures/lineage-v68.sql"))
        .await
        .unwrap();
}

const FIRST: Uuid = Uuid::from_u128(0x01800000_0000_7000_8000_0000_00000001);
const SECOND: Uuid = Uuid::from_u128(0x01801000_0000_7000_8000_0000_00000002);
const MATERIAL: Uuid = Uuid::from_u128(0x01800000_0000_7000_8000_0000_00000003);
const SKELETON: Uuid = Uuid::from_u128(0x01800000_0000_7000_8000_0000_00000004);
const ORPHAN: Uuid = Uuid::from_u128(0x01800000_0000_7000_8000_0000_00000005);
const DERIVED: &str = "INSERT INTO core.events (
    id,event_type,source,run_id,ts_quality,commit_seq,payload,reading_order,record_hash)
    VALUES ($1,'test.lineage','fixture',$1,'unknown',1,'{}',1,sha256('fixture'))";
const LOCATED: &str = "INSERT INTO core.events (
    id,event_type,source,run_id,material_id,record_offset,ts_quality,commit_seq,payload,reading_order,record_hash)
    VALUES ($1,'test.lineage','fixture',$1,$1,$2,'unknown',1,'{}',1,sha256('fixture'))";

async fn parent_ids(conn: &mut PgConnection, event: Uuid) -> Option<Vec<Uuid>> {
    sqlx::query_scalar("SELECT core.event_parent_ids($1)")
        .bind(event)
        .fetch_one(conn)
        .await
        .unwrap()
}

async fn store(conn: &mut PgConnection, id: Uuid, parents: &[Uuid]) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT core.store_event_parents($1, $2)")
        .bind(id)
        .bind(parents)
        .execute(conn)
        .await?;
    Ok(())
}

fn large_lists() -> (Vec<Uuid>, Vec<Uuid>) {
    let ordered: Vec<_> = (100..=35_100).rev().map(Uuid::from_u128).collect();
    let mut first = ordered.clone();
    let mut second = ordered;
    first[2] = MATERIAL;
    second.insert(7, SKELETON);
    // The same parent occurs far apart, including at the end of each list.
    first.extend([MATERIAL, MATERIAL]);
    second.extend([MATERIAL, MATERIAL]);
    (first, second)
}

async fn compressed_chunks(conn: &mut PgConnection) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM timescaledb_information.chunks
         WHERE hypertable_schema = 'core' AND hypertable_name = 'events' AND is_compressed",
    )
    .fetch_one(conn)
    .await
    .unwrap()
}

async fn visible_rows(conn: &mut PgConnection) -> Vec<Value> {
    sqlx::query_scalar("SELECT to_jsonb(e) FROM core.visible_events e ORDER BY id")
        .fetch_all(conn)
        .await
        .unwrap()
}

async fn children(conn: &mut PgConnection, parent: Uuid) -> Vec<Uuid> {
    sqlx::query_scalar("SELECT child FROM core.event_children_of($1) ORDER BY child")
        .bind(parent)
        .fetch_all(conn)
        .await
        .unwrap()
}

#[devkit::test]
async fn lineage_upgrade_rolls_back_conflicts_and_round_trips_compressed_history(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    super::compression::policy_job(&mut conn).await;
    let fresh = catalog(&mut conn).await.unwrap();
    before_parent_blocks(&mut conn).await;
    conn.execute(
        "UPDATE sinex_schema.applied SET version = 68, declaration_hash = NULL;
         INSERT INTO core.event_tombstones
           (event_id, source, event_type, operation_id, commit_seq, original_commit_seq, class)
         VALUES ('01800000-0000-7000-8000-000000000004','fixture','test.lineage',uuidv7(),10,1,'open')",
    )
    .await
    .unwrap();
    sqlx::query(LOCATED)
        .bind(MATERIAL)
        .bind(0_i64)
        .execute(&mut conn)
        .await
        .unwrap();
    let (first, second) = large_lists();
    for (id, parents) in [(FIRST, &first), (SECOND, &second)] {
        sqlx::query(
            "INSERT INTO core.events
               (id,event_type,source,run_id,parents,ts_quality,commit_seq,payload,reading_order,record_hash,class)
             VALUES ($1,'test.lineage','fixture',$1,$2,'unknown',2,'{\"private\":42}',2,sha256('fixture'),'guarded')",
        )
        .bind(id)
        .bind(parents)
        .execute(&mut conn)
        .await
        .unwrap();
    }
    conn.execute(
        "INSERT INTO core.event_children SELECT DISTINCT unnest(parents), id FROM core.events
         WHERE parents IS NOT NULL",
    )
    .await
    .unwrap();
    let skeleton_parents = vec![Uuid::from_u128(45), MATERIAL];
    sqlx::query("INSERT INTO core.event_children SELECT unnest($1::uuid[]), $2")
        .bind(&skeleton_parents)
        .bind(SKELETON)
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO audit.archive_changes (event_id,commit_seq,archived,reason)
                 VALUES ($1,3,true,'archive')",
    )
    .bind(FIRST)
    .execute(&mut conn)
    .await
    .unwrap();
    conn.execute(
        "SELECT compress_chunk(chunk) FROM show_chunks('core.events') chunk ORDER BY chunk LIMIT 1",
    )
    .await
    .unwrap();
    assert_eq!(compressed_chunks(&mut conn).await, 1);

    let before = visible_rows(&mut conn).await;
    assert_eq!(before[0]["parents"], json!(first));
    assert_eq!(before[0]["payload"], json!({"withheld":"guarded"}));
    let predecessor = catalog(&mut conn).await.unwrap();
    for (alter, undo, parent, child, message) in [
        (
            "DELETE FROM core.event_children WHERE parent=$1 AND child=$2",
            "INSERT INTO core.event_children VALUES ($1,$2)",
            MATERIAL,
            FIRST,
            "ordered parents and edges disagree",
        ),
        (
            "INSERT INTO core.event_children VALUES ($1,$2)",
            "DELETE FROM core.event_children WHERE parent=$1 AND child=$2",
            MATERIAL,
            ORPHAN,
            "edges have no derived event or skeleton",
        ),
        (
            "INSERT INTO core.event_children VALUES ($1,$2)",
            "DELETE FROM core.event_children WHERE parent=$1 AND child=$2",
            ORPHAN,
            SECOND,
            "ordered parents and edges disagree",
        ),
    ] {
        sqlx::query(alter)
            .bind(parent)
            .bind(child)
            .execute(&mut conn)
            .await
            .unwrap();
        let error = apply(&mut conn).await.unwrap_err().to_string();
        assert!(error.contains(message), "{error}");
        assert_eq!(applied_version(&mut conn).await, Some(68));
        assert_eq!(catalog(&mut conn).await.unwrap(), predecessor);
        assert_eq!(visible_rows(&mut conn).await, before);
        assert_eq!(compressed_chunks(&mut conn).await, 1);
        sqlx::query(undo)
            .bind(parent)
            .bind(child)
            .execute(&mut conn)
            .await
            .unwrap();
    }

    // The old template allowed this invalid staging row. Its new CHECK
    // fails after the migration has dropped the ordered arrays.
    conn.execute(
        "INSERT INTO core.admission_stage
           (ord,id,event_type,source,output_index,ts_quality,payload,replace_rule,reading_order,record_hash,record_state,class)
         VALUES (1,uuidv7(),'test.lineage','fixture',0,'unknown','{}','always',1,sha256('fixture'),'present','open')",
    ).await.unwrap();
    let error = apply(&mut conn).await.unwrap_err().to_string();
    assert!(error.contains("one_origin"), "{error}");
    assert_eq!(applied_version(&mut conn).await, Some(68));
    assert_eq!(catalog(&mut conn).await.unwrap(), predecessor);
    assert_eq!(visible_rows(&mut conn).await, before);
    assert_eq!(compressed_chunks(&mut conn).await, 1);
    conn.execute("DELETE FROM core.admission_stage")
        .await
        .unwrap();

    assert_eq!(
        apply(&mut conn).await.unwrap(),
        Applied::Upgraded { from: 68, to: 69 }
    );
    assert_eq!(catalog(&mut conn).await.unwrap(), fresh);
    assert_eq!(visible_rows(&mut conn).await, before);
    assert_eq!(compressed_chunks(&mut conn).await, 1);
    assert_eq!(parent_ids(&mut conn, FIRST).await, Some(first.clone()));
    assert_eq!(parent_ids(&mut conn, SECOND).await, Some(second));
    assert_eq!(parent_ids(&mut conn, MATERIAL).await, None);
    assert_eq!(
        parent_ids(&mut conn, SKELETON).await,
        Some(skeleton_parents)
    );
    assert_eq!(
        children(&mut conn, MATERIAL).await,
        [FIRST, SKELETON, SECOND]
    );
    let archived: bool = sqlx::query_scalar("SELECT audit.is_archived_at($1, 3)")
        .bind(FIRST)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert!(archived);

    let restored = super::compression::dump_and_restore(&db).await;
    let mut restored = PgConnection::connect(&restored).await.unwrap();
    require_current(&mut restored).await.unwrap();
    assert_eq!(visible_rows(&mut restored).await, before);
    assert_eq!(compressed_chunks(&mut restored).await, 1);
    assert_eq!(
        children(&mut restored, MATERIAL).await,
        [FIRST, SKELETON, SECOND]
    );
    let mut reader = restored.begin().await.unwrap();
    reader.execute("SET LOCAL ROLE sinex_reader").await.unwrap();
    let visible: (Vec<Uuid>, Value) =
        sqlx::query_as("SELECT parents, payload FROM core.visible_events WHERE id = $1")
            .bind(FIRST)
            .fetch_one(&mut *reader)
            .await
            .unwrap();
    assert_eq!(visible, (first, json!({"withheld":"guarded"})));
    let denied = sqlx::query("SELECT core.event_parent_ids($1)")
        .bind(SKELETON)
        .execute(&mut *reader)
        .await
        .unwrap_err();
    assert_eq!(
        denied.as_database_error().unwrap().code().as_deref(),
        Some("42501")
    );
}

#[devkit::test]
async fn lineage_blocks_share_after_an_early_edit_without_losing_repetitions(
    db: devkit::pg::TestDatabase,
) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let (first, second) = large_lists();
    let mut tx = conn.begin().await.unwrap();
    for (event, parents) in [(FIRST, &first), (SECOND, &second)] {
        store(&mut tx, event, parents).await.unwrap();
        sqlx::query(DERIVED)
            .bind(event)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();

    assert_eq!(parent_ids(&mut conn, FIRST).await, Some(first.clone()));
    assert_eq!(parent_ids(&mut conn, SECOND).await, Some(second));
    assert_eq!(children(&mut conn, MATERIAL).await, [FIRST, SECOND]);
    let parents: Vec<Uuid> =
        sqlx::query_scalar("SELECT parent FROM core.event_parents_of($1) ORDER BY parent")
            .bind(FIRST)
            .fetch_all(&mut conn)
            .await
            .unwrap();
    let mut distinct = first.clone();
    distinct.sort_unstable();
    distinct.dedup();
    assert_eq!(parents, distinct);
    let (shared, retained, biggest): (i64, i64, i32) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE copies > 1), count(*), max(cardinality(members))
         FROM (SELECT count(*) AS copies, block FROM core.event_parent_block GROUP BY block) r
         JOIN core.parent_block b ON b.id = r.block",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert!(
        shared * 2 > retained && biggest <= 2048,
        "shared {shared} / {retained}, largest {biggest}"
    );
}

#[devkit::test]
async fn lineage_origin_is_checked_on_admission_and_direct_writes(db: devkit::pg::TestDatabase) {
    let mut conn = PgConnection::connect(&db.url(None)).await.unwrap();
    let guard = |error: sqlx::Error| {
        let db = error.as_database_error().unwrap();
        assert_eq!(db.code().as_deref(), Some("23514"), "{error}");
        assert_eq!(db.constraint(), Some("one_origin"), "{error}");
    };
    guard(
        sqlx::query(DERIVED)
            .bind(FIRST)
            .execute(&mut conn)
            .await
            .unwrap_err(),
    );
    guard(
        sqlx::query(LOCATED)
            .bind(MATERIAL)
            .bind(None::<i64>)
            .execute(&mut conn)
            .await
            .unwrap_err(),
    );
    guard(store(&mut conn, FIRST, &[MATERIAL]).await.unwrap_err());
    let mut tx = conn.begin().await.unwrap();
    store(&mut tx, MATERIAL, &[FIRST]).await.unwrap();
    sqlx::query(LOCATED)
        .bind(MATERIAL)
        .bind(0_i64)
        .execute(&mut *tx)
        .await
        .unwrap();
    guard(tx.commit().await.unwrap_err());

    for ids in [
        "'{}'::uuid[]",
        "NULL::uuid[]",
        "ARRAY[NULL]::uuid[]",
        "ARRAY[$1]",
    ] {
        let error = sqlx::query(&format!("SELECT core.store_event_parents($1, {ids})"))
            .bind(FIRST)
            .execute(&mut conn)
            .await
            .unwrap_err();
        guard(error);
    }
    let mut tx = conn.begin().await.unwrap();
    tx.execute("CREATE TEMP TABLE admission_stage (LIKE core.admission_stage INCLUDING ALL)")
        .await
        .unwrap();
    let error = sqlx::query(
        "INSERT INTO admission_stage
           (ord,id,event_type,source,output_index,ts_quality,payload,replace_rule,reading_order,record_hash,record_state,class)
         VALUES (1,$1,'test.lineage','fixture',0,'unknown','{}','always',1,sha256('fixture'),'present','open')",
    ).bind(FIRST).execute(&mut *tx).await.unwrap_err();
    guard(error);
    tx.rollback().await.unwrap();
    assert_eq!(parent_ids(&mut conn, FIRST).await, None);
    assert_eq!(parent_ids(&mut conn, MATERIAL).await, None);
}
