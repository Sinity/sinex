//! The spans each key of a keyed derivation read. Admission replaces a key's
//! reads with its outputs; an event admitted, archived or restored marks
//! every key whose reads it touches. Because the runner records what each
//! read actually covered (neighbours and limits included), derivations do
//! not state a second, reverse description of what changes their keys.
use crate::Result;
use crate::admission::{DirtyKeys, KeyInput};
use serde_json::Value;
use sinex_model::Timestamp;
use sinex_model::clock::IntervalKind;
use sinex_model::derivation::{Read, Span};
use sqlx::PgConnection;
use std::collections::HashSet;
use time::OffsetDateTime;

// Unknown selector encodings conservatively invalidate the key.
fn matches_narrowing(fields: &Value, payload: &Value) -> bool {
    match fields {
        Value::Object(fields) => fields
            .iter()
            .all(|(key, value)| payload.get(key) == Some(value)),
        Value::Array(pairs) => pairs.iter().all(|pair| {
            let Some(path) = pair[0].as_array() else {
                return true;
            };
            path.iter().try_fold(payload, |v, key| v.get(key.as_str()?)) == pair.get(1)
        }),
        _ => true,
    }
}

/// The stored bounds are microseconds; widen to the enclosing ones.
fn floor(at: Timestamp) -> OffsetDateTime {
    let fraction = i64::from(at.0.nanosecond() % 1_000);
    at.0 - time::Duration::nanoseconds(fraction)
}

/// Replace the reads of `keys` of `derivation` with the ones given. A key
/// computed again mostly reads the same spans, so only the rows that differ
/// are deleted and inserted.
pub(crate) async fn replace(
    conn: &mut PgConnection,
    derivation: &str,
    keys: &[(&Value, &[Read])],
) -> Result<()> {
    if keys.is_empty() {
        return Ok(());
    }
    let replaced: Vec<Value> = keys.iter().map(|(key, _)| (*key).clone()).collect();
    let mut key = Vec::new();
    let mut event_type = Vec::new();
    let mut narrowing = Vec::new();
    let mut from = Vec::new();
    let mut until = Vec::new();
    let mut unknown = Vec::new();
    let mut overlap = Vec::new();
    for (k, reads) in keys {
        for read in *reads {
            key.push((*k).clone());
            event_type.push(read.kind.event_type.clone());
            narrowing.push(read.kind.narrowing());
            match read.span {
                Span::UnknownTime => {
                    from.push(None);
                    until.push(None);
                    unknown.push(true);
                    overlap.push(false);
                }
                Span::Between {
                    from: f,
                    until: u,
                    overlap: o,
                } => {
                    from.push(f.map(floor));
                    until.push(u.and_then(crate::derivations::ceiling));
                    unknown.push(false);
                    overlap.push(o);
                }
            }
        }
    }
    sqlx::query!(
        r#"WITH wanted AS MATERIALIZED (
             SELECT DISTINCT r.key, r.event_type, r.narrowing,
                    CASE WHEN r.unknown THEN NULL
                         ELSE tstzrange(CASE WHEN r.f > r.u THEN r.u ELSE r.f END,
                                        CASE WHEN r.f > r.u THEN r.f ELSE r.u END, '[]') END AS span,
                    r.overlap
             FROM unnest($3::jsonb[], $4::text[], $5::jsonb[], $6::timestamptz[], $7::timestamptz[],
                         $8::bool[], $9::bool[]) AS r(key, event_type, narrowing, f, u, unknown, overlap)
           ), held AS MATERIALIZED (
             SELECT key, event_type, narrowing, span, overlap
             FROM derivation.reads WHERE derivation = $1 AND key = ANY($2)
           ), dropped AS (
             DELETE FROM derivation.reads r WHERE r.derivation = $1 AND r.key = ANY($2)
             AND NOT EXISTS (SELECT FROM wanted w WHERE w.key = r.key
               AND w.event_type = r.event_type AND w.narrowing = r.narrowing
               AND w.overlap = r.overlap AND w.span IS NOT DISTINCT FROM r.span)
           )
           INSERT INTO derivation.reads (derivation, key, event_type, narrowing, span, overlap)
           SELECT $1, w.key, w.event_type, w.narrowing, w.span, w.overlap
           FROM wanted w WHERE NOT EXISTS (SELECT FROM held h WHERE h.key = w.key
             AND h.event_type = w.event_type AND h.narrowing = w.narrowing
             AND h.overlap = w.overlap AND h.span IS NOT DISTINCT FROM w.span)"#,
        derivation,
        &replaced,
        &key,
        &event_type,
        &narrowing,
        &from as &[Option<OffsetDateTime>],
        &until as &[Option<OffsetDateTime>],
        &unknown,
        &overlap,
    )
    .execute(&mut *conn)
    .await?;
    Ok(())
}

/// The time an event occupies for a read by overlap: to its declared end or
/// bound, unbounded while open. An undeclared kind is an instant.
fn reach(event_type: &str, at: Timestamp, payload: &Value) -> Option<OffsetDateTime> {
    match IntervalKind::of(event_type) {
        Some(kind) => kind
            .reaches_until(at, payload)
            .map(|until| crate::derivations::ceiling(until.max(at)).unwrap_or(at.0)),
        None => Some(at.0),
    }
}

/// The keys whose recorded reads `inputs` touch. Candidates come from the
/// span index; the narrowing fields are checked against the payloads here,
/// which are already in memory.
pub(crate) async fn touched(
    conn: &mut PgConnection,
    inputs: &[KeyInput<'_>],
) -> Result<HashSet<(String, Value)>> {
    let mut out = HashSet::new();
    for group in inputs.chunks(crate::admission::KEY_INPUTS_PER_READ) {
        let mut types = Vec::with_capacity(group.len());
        let mut at = Vec::with_capacity(group.len());
        let mut until = Vec::with_capacity(group.len());
        let mut open = Vec::with_capacity(group.len());
        for input in group {
            types.push(input.event_type.to_owned());
            at.push(input.ts_orig);
            let reach = input
                .ts_orig
                .and_then(|t| reach(input.event_type, Timestamp(t), input.payload));
            open.push(input.ts_orig.is_some() && reach.is_none());
            until.push(reach);
        }
        let rows = sqlx::query!(
            r#"SELECT e.n AS "n!", r.derivation AS "derivation!", r.key AS "key!", r.narrowing AS "narrowing!"
               FROM unnest($1::text[], $2::timestamptz[], $3::timestamptz[], $4::bool[])
                    WITH ORDINALITY AS e(event_type, at, until, open, n)
               JOIN derivation.reads r ON r.event_type = e.event_type
                 AND r.span && tstzrange(e.at, CASE WHEN e.open THEN NULL ELSE e.until END, '[]')
               WHERE e.at IS NOT NULL AND (r.overlap OR r.span @> e.at)
               UNION ALL
               SELECT e.n, r.derivation, r.key, r.narrowing
               FROM unnest($1::text[], $2::timestamptz[]) WITH ORDINALITY AS e(event_type, at, n)
               JOIN derivation.reads r ON r.event_type = e.event_type AND r.span IS NULL
               WHERE e.at IS NULL"#,
            &types,
            &at as &[Option<OffsetDateTime>],
            &until as &[Option<OffsetDateTime>],
            &open,
        )
        .fetch_all(&mut *conn)
        .await?;
        for row in rows {
            let Some(input) = usize::try_from(row.n - 1).ok().and_then(|n| group.get(n)) else {
                continue;
            };
            if matches_narrowing(&row.narrowing, input.payload) {
                out.insert((row.derivation, row.key));
            }
        }
    }
    Ok(out)
}

/// Changes committed between a computation's snapshot and the writer lock
/// were matched against the reads the keys had before. Check them against
/// the reads that replace them: only this batch's keys can gain a mark.
/// Archived inputs whose payload a tombstone already erased, or more
/// changes than one bounded read, leave every key of the batch dirty.
pub(crate) async fn mark_concurrent_changes(
    conn: &mut PgConnection,
    keys: &dyn DirtyKeys,
    derivation: &str,
    computed: &[(&Value, &[Read])],
    position: i64,
    head: i64,
) -> Result<usize> {
    use futures::TryStreamExt;
    let types: Vec<String> = keys
        .input_types(derivation)
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
    if types.is_empty() || computed.iter().all(|(_, reads)| reads.is_empty()) {
        return Ok(0);
    }
    let mut dirty = HashSet::new();
    let mut bytes = 0;
    let mut count = 0;
    let mut changes = sqlx::query!(
        r#"SELECT id AS "id!", event_type AS "event_type!", ts_orig, payload AS "payload?"
           FROM core.events
           WHERE commit_seq > $1 AND commit_seq <= $2 AND event_type = ANY($3)
           UNION ALL
           SELECT e.id, e.event_type, e.ts_orig, e.payload
           FROM audit.archive_changes c
           CROSS JOIN LATERAL (
               SELECT id, event_type, ts_orig, payload FROM core.events
               WHERE id = c.event_id AND event_type = ANY($3) OFFSET 0
           ) e
           WHERE c.commit_seq > $1 AND c.commit_seq <= $2
           UNION ALL
           SELECT t.event_id, t.event_type, t.ts_orig, NULL::jsonb
           FROM core.event_tombstones t
           WHERE t.commit_seq > $1 AND t.commit_seq <= $2 AND t.event_type = ANY($3)
             AND t.original_commit_seq <= $1
             AND EXISTS (SELECT FROM audit.archive_changes c
                         WHERE c.event_id = t.event_id AND c.archived AND c.commit_seq > $1)
           LIMIT $4"#,
        position,
        head,
        &types,
        i64::try_from(crate::admission::KEY_INPUTS_PER_READ + 1).unwrap(),
    )
    .fetch(&mut *conn);
    while let Some(row) = changes.try_next().await? {
        let Some(payload) = row
            .payload
            .filter(|_| count < crate::admission::KEY_INPUTS_PER_READ && bytes < crate::PAGE_BYTES)
        else {
            drop(changes);
            let all = computed
                .iter()
                .map(|(key, _)| (derivation.to_owned(), (*key).clone()))
                .collect();
            return crate::admission::mark_dirty(conn, all, head).await;
        };
        count += 1;
        bytes += crate::payload_bytes(&payload);
        let at = row.ts_orig.map(Timestamp);
        for (key, reads) in computed {
            if reads
                .iter()
                .any(|read| read.touches(&row.event_type, at, &payload))
            {
                dirty.insert((derivation.to_owned(), (*key).clone()));
            }
        }
    }
    drop(changes);
    crate::admission::mark_dirty(conn, dirty.into_iter().collect(), head).await
}

/// The reads of a derivation that the build no longer has go with its
/// registration.
pub(crate) async fn forget(conn: &mut PgConnection, derivation: &str) -> Result<()> {
    sqlx::query!(
        "DELETE FROM derivation.reads WHERE derivation = $1",
        derivation
    )
    .execute(conn)
    .await?;
    Ok(())
}
