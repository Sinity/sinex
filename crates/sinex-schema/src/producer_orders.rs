//! Preserve producer order across the loss of a live comparison row.
//!
//! The upgrade raises missing or low counters from archived events in one
//! pass over their identities and orders, 4,096 at a time; live rows already
//! cover theirs, and higher counters and live comparisons are left alone. It
//! cannot recover confirmations discarded before they were recorded or orders
//! lost to earlier tombstones.
use sqlx::{Executor, PgConnection, types::Uuid};

/// The counter survives tombstones. Keep only the digest, with the same
/// domain separators and spelling as existing producer counters.
pub fn producer_order_hash(
    key: Option<&str>,
    location: Option<(Uuid, i64, i64)>,
) -> Option<Vec<u8>> {
    let subject = match key {
        Some(key) => format!("key:{key}"),
        None => {
            let (material, offset, output) = location?;
            format!("record:{material}:{offset}:{output}")
        }
    };
    Some(blake3::hash(subject.as_bytes()).as_bytes().to_vec())
}

pub(crate) async fn upgrade(conn: &mut PgConnection) -> Result<(), crate::Error> {
    // A live head already covers its event, including any later confirmation.
    // Read only archived identities, never payloads or the whole live set
    // into memory. The cursor visits the history once across all fetches.
    conn.execute(
        "DECLARE archived_orders NO SCROLL CURSOR FOR
         SELECT e.source,e.event_type,e.equivalence_key,e.material_id,
                e.record_offset,e.output_index,e.reading_order
         FROM core.events e JOIN audit.archived a ON a.event_id=e.id
         -- A historical derived event with parents alone is not a producer
         -- subject. Do not invent an order key or refuse its upgrade.
         WHERE (e.equivalence_key IS NOT NULL OR e.material_id IS NOT NULL)
           AND EXISTS (SELECT 1 FROM audit.archive_changes WHERE archived)",
    )
    .await?;
    let mut changed = 0;
    loop {
        type Reading = (
            String,
            String,
            Option<String>,
            Option<Uuid>,
            Option<i64>,
            i64,
            i64,
        );
        let rows: Vec<Reading> = sqlx::query_as("FETCH FORWARD 4096 FROM archived_orders")
            .fetch_all(&mut *conn)
            .await?;
        if rows.is_empty() {
            break;
        }
        let mut sources = Vec::new();
        let mut kinds = Vec::new();
        let mut hashes = Vec::new();
        let mut orders = Vec::new();
        for (source, kind, key, material, offset, output, order) in rows {
            let location = material.zip(offset).map(|(m, o)| (m, o, output));
            let hash = producer_order_hash(key.as_deref(), location).ok_or_else(|| {
                crate::Error::Declaration("archived reading has no order key".into())
            })?;
            sources.push(source);
            kinds.push(kind);
            hashes.push(hash);
            orders.push(order);
        }
        changed += sqlx::query(
            "INSERT INTO core.producer_orders AS c (source,event_type,key_hash,reading_order)
             SELECT source,event_type,key_hash,max(reading_order)
             FROM unnest($1::text[],$2::text[],$3::bytea[],$4::bigint[])
                  AS r(source,event_type,key_hash,reading_order)
             GROUP BY source,event_type,key_hash
             ON CONFLICT(source,event_type,key_hash) DO UPDATE SET reading_order=EXCLUDED.reading_order
             WHERE c.reading_order < EXCLUDED.reading_order",
        )
        .bind(sources).bind(kinds).bind(hashes).bind(orders)
        .execute(&mut *conn).await?.rows_affected();
    }
    conn.execute("CLOSE archived_orders").await?;
    eprintln!("sinex schema upgrade: {changed} producer order inserts or increases");
    Ok(())
}
