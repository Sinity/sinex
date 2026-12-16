//! The assignment floor is the greater of the live comparison order and
//! the counter retained across archives. Only assignments need to read it.
//!
//! The counter is keyed by source, kind and a digest of the declared key or
//! physical output. Offers are processed in frame order, suppressed ones
//! included, and each distinct subject's counter is raised once per
//! transaction. Leaving the live set moves the head's order, confirmations
//! included, into the counter before the live row goes; restore compares from
//! the restored event's order and leaves the counter alone.
use super::*;
use sinex_schema::producer_order_hash;
use std::collections::{BTreeMap, BTreeSet, HashSet};

type Key = (String, String, Vec<u8>);

pub(super) async fn assign(
    conn: &mut PgConnection,
    batch: &Batch,
    events: &mut [Event],
) -> Result<()> {
    let orders = match &batch.kind {
        BatchKind::Ingress(frame) => &frame.assign_orders,
        BatchKind::ProducerReplay(replay) => &replay.assign_orders,
        _ => return Ok(()),
    };
    let assigned: HashSet<_> = orders.iter().copied().collect();
    let mut requests = BTreeSet::new();
    let mut offered = Vec::with_capacity(events.len());
    for event in events.iter() {
        let equivalence = event.equivalence_key.as_ref().map(|key| key.0.as_str());
        let location = match event.location() {
            Some((record, output)) if equivalence.is_none() => Some((
                record.material.0,
                i64::try_from(record.record_offset).map_err(|error| {
                    crate::Error::Invalid(format!("record offset exceeds stored range: {error}"))
                })?,
                i64::try_from(output).map_err(|error| {
                    crate::Error::Invalid(format!("record output exceeds stored range: {error}"))
                })?,
            )),
            _ => None,
        };
        let hash = producer_order_hash(equivalence, location).ok_or_else(|| {
            crate::Error::Invalid("producer reading order needs a stable record key".into())
        })?;
        let key = (event.source.clone(), event.event_type.clone(), hash);
        if assigned.contains(&event.id) {
            requests.insert((
                key.0.clone(),
                key.1.clone(),
                key.2.clone(),
                equivalence,
                location.map(|l| l.0),
                location.map(|l| l.1),
                location.map(|l| l.2),
            ));
        }
        offered.push(key);
    }

    let mut high = BTreeMap::new();
    if !requests.is_empty() {
        let (sources, kinds, hashes, keys, materials, offsets, outputs) = requests
            .into_iter()
            .collect::<(Vec<_>, Vec<_>, Vec<_>, Vec<_>, Vec<_>, Vec<_>, Vec<_>)>();
        let rows = sqlx::query_file!(
            "src/admission/orders/floors.sql",
            &sources,
            &kinds,
            &hashes,
            &keys as &[Option<&str>],
            &materials as &[Option<Uuid>],
            &offsets as &[Option<i64>],
            &outputs as &[Option<i64>],
        )
        .fetch_all(&mut *conn)
        .await?;
        for row in rows {
            if let Some(floor) = row.floor {
                high.insert((row.source, row.event_type, row.key_hash), floor);
            }
        }
    }

    // Earlier offers in this frame count even if classification later
    // suppresses them. A later explicit offer cannot renumber an earlier one.
    for (event, key) in events.iter_mut().zip(offered) {
        if assigned.contains(&event.id) {
            event.reading_order = ReadingOrder(
                high.get(&key)
                    .copied()
                    .unwrap_or(-1)
                    .checked_add(1)
                    .ok_or_else(|| {
                        crate::Error::Invalid(
                            "producer reading order exhausted its stored integer range".into(),
                        )
                    })?,
            );
        }
        let order = event.reading_order.0;
        high.entry(key)
            .and_modify(|h| *h = (*h).max(order))
            .or_insert(order);
    }
    retain(conn, high).await
}

pub(super) async fn retain(conn: &mut PgConnection, high: BTreeMap<Key, i64>) -> Result<()> {
    if high.is_empty() {
        return Ok(());
    }
    let (sources, kinds, hashes, orders): (Vec<_>, Vec<_>, Vec<_>, Vec<_>) = high
        .into_iter()
        .map(|((source, kind, hash), order)| (source, kind, hash, order))
        .collect();
    sqlx::query!(
        r#"INSERT INTO core.producer_orders(source,event_type,key_hash,reading_order)
      SELECT * FROM unnest($1::text[],$2::text[],$3::bytea[],$4::bigint[]) WHERE true
      ON CONFLICT(source,event_type,key_hash) DO UPDATE SET reading_order=EXCLUDED.reading_order
      WHERE core.producer_orders.reading_order < EXCLUDED.reading_order"#,
        &sources,
        &kinds,
        &hashes,
        &orders
    )
    .execute(conn)
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests;
