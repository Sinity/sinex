//! The assignment floor is the greater of the live comparison order and
//! the counter retained across archives. Only assignments need to read it.
//!
//! The counter is keyed by source, kind and a digest of the declared key or
//! physical output. The live row already holds the order of every offer that
//! became, replaced or confirmed the live reading, so the counter is written
//! in two cases only: a suppressed offer ordered past the live reading, and a
//! reading leaving the live set, whose order (confirmations included) moves
//! into the counter before its row goes. Restore compares from the restored
//! event's order and leaves the counter alone.
use super::*;
use sinex_schema::producer_order_hash;
use std::collections::{BTreeMap, BTreeSet, HashSet};

type Key = (String, String, Vec<u8>);

/// The declared key, or the material, offset and output of a keyless record.
type Subject<'a> = (Option<&'a str>, Option<(Uuid, i64, i64)>);

fn subject(event: &Event) -> Result<Subject<'_>> {
    if let Some(key) = &event.equivalence_key {
        return Ok((Some(key.0.as_str()), None));
    }
    let (record, output) = event.location().ok_or_else(|| {
        crate::Error::Invalid("producer reading order needs a stable record key".into())
    })?;
    let offset = i64::try_from(record.record_offset).map_err(|error| {
        crate::Error::Invalid(format!("record offset exceeds stored range: {error}"))
    })?;
    let output = i64::try_from(output).map_err(|error| {
        crate::Error::Invalid(format!("record output exceeds stored range: {error}"))
    })?;
    Ok((None, Some((record.material.0, offset, output))))
}

fn key(event: &Event, (declared, location): Subject<'_>) -> Key {
    let hash = producer_order_hash(declared, location).expect("a subject has a key or a location");
    (event.source.clone(), event.event_type.clone(), hash)
}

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
    if assigned.is_empty() {
        // Nothing to compare, but a producer reading still needs a subject.
        return events.iter().try_for_each(|event| subject(event).map(drop));
    }
    let mut requests = BTreeSet::new();
    let mut offered = Vec::with_capacity(events.len());
    for event in events.iter() {
        let subject = subject(event)?;
        let key = key(event, subject);
        if assigned.contains(&event.id) {
            let (equivalence, location) = subject;
            requests.insert((
                key.0.clone(),
                key.1.clone(),
                key.2.clone(),
                equivalence,
                location.map(|l| l.0),
                location.map(|l| l.1),
                location.map(|l| l.2),
                live_position(event),
            ));
        }
        offered.push(key);
    }

    let mut high = BTreeMap::new();
    if !requests.is_empty() {
        let (sources, kinds, hashes, keys, materials, offsets, outputs, positions) =
            requests.into_iter().collect::<(
                Vec<_>,
                Vec<_>,
                Vec<_>,
                Vec<_>,
                Vec<_>,
                Vec<_>,
                Vec<_>,
                Vec<_>,
            )>();
        let rows = sqlx::query_file!(
            "src/admission/orders/floors.sql",
            &sources,
            &kinds,
            &hashes,
            &keys as &[Option<&str>],
            &materials as &[Option<Uuid>],
            &offsets as &[Option<i64>],
            &outputs as &[Option<i64>],
            &positions as &[Option<String>],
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
    Ok(())
}

/// Keep the orders of suppressed offers that passed the live reading: no live
/// row holds them, and a later assignment must still start above them.
pub(super) async fn retain_suppressed(
    conn: &mut PgConnection,
    batch: &Batch,
    events: &[Event],
    ahead: &[i64],
) -> Result<()> {
    if !matches!(
        batch.kind,
        BatchKind::Ingress(_) | BatchKind::ProducerReplay(_)
    ) {
        return Ok(());
    }
    let mut high = BTreeMap::new();
    for ord in ahead {
        let event = &events[usize::try_from(*ord).expect("ord is an index")];
        let order = event.reading_order.0;
        high.entry(key(event, subject(event)?))
            .and_modify(|h| *h = order.max(*h))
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
