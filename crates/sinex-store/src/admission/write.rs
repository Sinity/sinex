//! Writing what admission admitted: events with their commit positions, their
//! source's and run's counts, the live side tables (readings and intervals),
//! archived readings, dirty keys and citations; then failures and the source
//! position.
use super::classify::Classified;
use super::derived::{archive_chains, computed_keys, mark_inputs_dirty};
use super::{DirtyKeys, KeyInput, Outcome};
use crate::Error;
use crate::Result;
use sinex_model::{Batch, Event, EventPayload, SourceProgress};
use sqlx::PgConnection;
use uuid::Uuid;

/// The classifier already selected the exact previous reading. Use its
/// reverse index for both forms of head instead of matching subjects again.
/// The writer holds the snapshot through the following inserts and archive.
pub(super) async fn advance_heads(conn: &mut PgConnection, classified: &Classified) -> Result<()> {
    if classified.replaced.is_empty() && classified.confirmed.is_empty() {
        return Ok(());
    }
    let (ords, ids, next): (Vec<_>, Vec<_>, Vec<_>) = classified
        .changes()
        .map(|(ord, id)| {
            let at = usize::try_from(ord).expect("ord is an index");
            (
                ord,
                id,
                classified.resolved[at].expect("a head change resolves a reading"),
            )
        })
        .collect();
    let updated = sqlx::query_scalar!(
        r#"WITH changes AS MATERIALIZED (
             SELECT r.live_id, r.next_id,
                    s.equivalence_key IS NOT NULL AS keyed, s.reading_order, s.record_hash
             FROM unnest($1::bigint[], $2::uuid[], $3::uuid[]) r(ord, live_id, next_id)
             JOIN admission_stage s USING (ord)
           ), keyed AS (
             UPDATE core.live_equivalence h
             SET event_id = c.next_id, reading_order = c.reading_order, record_hash = c.record_hash
             FROM changes c WHERE c.keyed AND h.event_id = c.live_id RETURNING 1
           ), located AS (
             UPDATE core.live_locations h
             SET event_id = c.next_id, reading_order = c.reading_order, record_hash = c.record_hash
             FROM changes c WHERE NOT c.keyed AND h.event_id = c.live_id RETURNING 1
           )
           SELECT (SELECT count(*) FROM keyed) + (SELECT count(*) FROM located) AS "updated!""#,
        &ords,
        &ids,
        &next
    )
    .fetch_one(conn)
    .await?;
    if usize::try_from(updated).ok() != Some(ords.len()) {
        return Err(Error::Invalid(
            "live readings changed during admission".into(),
        ));
    }
    Ok(())
}

/// Allocate the commit sequence range and write every admitted event; each
/// event's position is on its own row, so the commit log gets no row. The
/// live side tables are written in key order: equivalence keys are hashes, so
/// a batch in arrival order would touch the key index at random.
pub(super) async fn insert_admitted(
    conn: &mut PgConnection,
    batch: &Batch,
    events: &[Event],
    classified: &Classified,
    keys: &dyn DirtyKeys,
    outcome: &mut Outcome,
    provenance: &super::register::Provenance,
) -> Result<Vec<String>> {
    let admit_ords = &classified.admit;
    let replaced = &classified.replaced;
    let n = i64::try_from(admit_ords.len())
        .map_err(|error| Error::Invalid(format!("admitted count beyond i64: {error}")))?;
    let started = std::time::Instant::now();
    let last = sqlx::query_scalar!(
        "UPDATE core.counters SET value = value + $1 WHERE name = 'commit_seq' RETURNING value",
        n
    )
    .fetch_one(&mut *conn)
    .await?;
    outcome.timings.insert("sequence", started.elapsed());
    let first = last - n + 1;
    outcome.commit_seq = Some((first, last));

    sqlx::query!(
        "SELECT core.store_event_parents(s.id, s.parents) FROM admission_stage s
         WHERE s.ord = ANY($1) AND s.material_id IS NULL AND s.parents IS NOT NULL",
        admit_ords,
    )
    .execute(&mut *conn)
    .await?;

    let started = std::time::Instant::now();
    sqlx::query!(
        r#"WITH a AS (
             SELECT s.*, $1::bigint + row_number() OVER (ORDER BY s.ord) - 1 AS seq
             FROM admission_stage s)
           INSERT INTO core.events (id, event_type, source, run_id, material_id, record_offset, output_index,
             ts_orig, ts_quality, ts_precision, ts_until, commit_seq, payload, equivalence_key, reading_order,
             record_hash, record_state, class, kind_version, validation, producer_family, producer_identity, producer_host, producer_frame, source_version, source_fingerprint)
           SELECT id, event_type, source, $2, material_id, record_offset, output_index, ts_orig,
             ts_quality, ts_precision, ts_until, seq, payload, equivalence_key, reading_order, record_hash, record_state,
             class, kind_version, validation, $3, $4, $5, $6, $7, $8
           FROM a"#,
        first,
        batch.run.0,
        provenance.family,
        provenance.identity,
        provenance.host,
        provenance.frame,
        provenance.source_version,
        provenance.source_fingerprint,
    )
    .execute(&mut *conn)
    .await?;
    outcome.timings.insert("events", started.elapsed());

    let mut coverage = false;
    let mut fusion = false;
    for &ord in admit_ords {
        let kind = events[usize::try_from(ord).expect("ord is an event index")]
            .event_type
            .as_str();
        coverage |= kind == sinex_model::event_types::coverage::SourceCoverage::EVENT_TYPE;
        fusion |= crate::status_readings::FUSION_KINDS.contains(&kind);
    }
    if coverage || fusion {
        let started = std::time::Instant::now();
        crate::status_readings::admitted(conn, first, coverage, fusion).await?;
        outcome.timings.insert("status_readings", started.elapsed());
    }

    if admit_ords.iter().any(|&ord| {
        let event = &events[usize::try_from(ord).expect("ord is an event index")];
        sinex_model::clock::IntervalKind::of(&event.event_type).is_some()
    }) {
        let started = std::time::Instant::now();
        crate::live_intervals::admitted(conn).await?;
        outcome.timings.insert("live_intervals", started.elapsed());
    }

    let copy_kind = sinex_schema::COPY_FIELDS_EVENT_TYPE;
    if admit_ords.iter().any(|&ord| {
        events[usize::try_from(ord).expect("ord is an event index")].event_type == copy_kind
    }) {
        sqlx::query!(
            "INSERT INTO core.library_copy_fields (event_id, content_hash, path_hash)
             SELECT id, sha256(convert_to(payload->>'content', 'UTF8')),
                        sha256(convert_to(payload->>'path', 'UTF8'))
             FROM admission_stage WHERE event_type = $1",
            copy_kind,
        )
        .execute(&mut *conn)
        .await?;
    }

    let started = std::time::Instant::now();
    sqlx::query!(
        r#"INSERT INTO core.source_counts AS c (source, events, first_event, last_event, last_seen)
           SELECT source, count(*), min(ts_orig), max(ts_orig), max(uuid_extract_timestamp(id))
           FROM admission_stage GROUP BY source
           ON CONFLICT (source) DO UPDATE SET events = c.events + EXCLUDED.events,
             first_event = least(c.first_event, EXCLUDED.first_event),
             last_event = greatest(c.last_event, EXCLUDED.last_event),
             last_seen = greatest(c.last_seen, EXCLUDED.last_seen)"#,
    )
    .execute(&mut *conn)
    .await?;
    outcome.timings.insert("source_counts", started.elapsed());

    let started = std::time::Instant::now();
    sqlx::query!(
        "UPDATE core.runs SET events = events + $2 WHERE id = $1",
        batch.run.0,
        n,
    )
    .execute(&mut *conn)
    .await?;
    outcome.timings.insert("run_count", started.elapsed());

    // The primary keys refuse a second head for a subject classified as new.
    let replacing: Vec<i64> = replaced.iter().map(|(ord, _)| *ord).collect();
    let started = std::time::Instant::now();
    sqlx::query!(
        r#"INSERT INTO core.live_equivalence (source, event_type, equivalence_key, event_id, reading_order, record_hash)
           SELECT s.source, s.event_type, (core.live_keys(s.event_type, s.equivalence_key, s.payload))[1], s.id, s.reading_order,
                  CASE WHEN s.replace_rule = 'suppress_repeat'
                         AND s.event_type IN ('journal.entry','terminal.output','pointer.moved','pointer.scrolled')
                       THEN NULL ELSE s.record_hash END
           FROM admission_stage s
           WHERE s.equivalence_key IS NOT NULL AND s.ord <> ALL($1)
           ORDER BY 1, 2, 3"#,
        &replacing,
    )
    .execute(&mut *conn)
    .await?;
    outcome
        .timings
        .insert("live_equivalence", started.elapsed());

    let started = std::time::Instant::now();
    sqlx::query!(
        r#"INSERT INTO core.live_locations (material_id, record_offset, event_type, output_index, event_id, reading_order, record_hash)
           SELECT s.material_id, s.record_offset, s.event_type, s.output_index, s.id, s.reading_order, s.record_hash
           FROM admission_stage s
           WHERE s.equivalence_key IS NULL AND s.material_id IS NOT NULL AND s.ord <> ALL($1)
           ORDER BY s.material_id, s.record_offset, s.event_type, s.output_index"#,
        &replacing,
    )
    .execute(&mut *conn)
    .await?;
    outcome.timings.insert("live_locations", started.elapsed());

    let started = std::time::Instant::now();
    if !replaced.is_empty() {
        let (ords, live): (Vec<i64>, Vec<Uuid>) = replaced.iter().copied().unzip();
        let mut replacements = Vec::with_capacity(ords.len());
        for ord in &ords {
            replacements.push(
                events[usize::try_from(*ord).expect("non-negative event output_index")]
                    .id
                    .0,
            );
        }
        super::archive::archive_at(
            conn,
            &live,
            last,
            sinex_model::ArchiveReason::NewerReading,
            Some(&replacements),
            None,
        )
        .await?;
        outcome.replaced = replaced.len();
        // A replaced reading has the type of the reading that replaced it.
        let left: Vec<(Uuid, &str)> = ords
            .iter()
            .zip(&live)
            .map(|(ord, id)| {
                let event = &events[usize::try_from(*ord).expect("ord is an event index")];
                (*id, event.event_type.as_str())
            })
            .collect();
        let computed = computed_keys(batch);
        outcome.dirty_keys += archive_chains(
            conn,
            &live,
            &left,
            last,
            keys,
            computed.as_ref().map(|(name, keys)| (*name, keys)),
            (sinex_model::ArchiveReason::NewerReading, None),
        )
        .await?;
    }

    outcome.timings.insert("archive", started.elapsed());
    let started = std::time::Instant::now();
    outcome.admitted = admit_ords.len();
    let mut dirty = Vec::new();
    for ord in admit_ords {
        let event = &events[usize::try_from(*ord).expect("ord is non-negative")];
        outcome.admitted_ids.push(event.id);
        let input = KeyInput {
            id: event.id.0,
            event_type: &event.event_type,
            ts_orig: event.ts_orig.at.map(|t| t.0),
            payload: &event.payload,
        };
        dirty.push(input);
    }
    outcome.dirty_keys += mark_inputs_dirty(conn, &dirty, last, keys).await?;
    // Publish exactly the names cited here. Suppressed offers never acquire
    // ownership, even if they arrived with newly prepared bytes.
    let cited = record_citations(conn, events, admit_ords).await?;
    outcome.timings.insert("citations", started.elapsed());
    Ok(cited)
}

/// Only locations checked in the admission transaction reach this write.
pub(super) async fn record_failures(
    conn: &mut PgConnection,
    run: sinex_model::RunId,
    failures: &[super::citations::Failure<'_>],
) -> Result<()> {
    if !failures.is_empty() {
        let materials: Vec<Uuid> = failures.iter().map(|f| f.material).collect();
        let record_offsets: Vec<i64> = failures.iter().map(|f| f.offset).collect();
        let reasons: Vec<String> = failures.iter().map(|f| f.reason.to_owned()).collect();
        sqlx::query!(
            r#"INSERT INTO raw.failures (material_id, record_offset, reason, run_id)
               SELECT * , $4::uuid FROM unnest($1::uuid[], $2::bigint[], $3::text[])"#,
            &materials,
            &record_offsets,
            &reasons,
            run.0,
        )
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Save the source's cursor and carried parser state with the events they
/// cover, and the reader's memory when the batch carries it.
pub(super) async fn save_position(
    conn: &mut PgConnection,
    progress: &SourceProgress,
) -> Result<()> {
    let committed =
        sqlx::query_scalar!("SELECT value FROM core.counters WHERE name = 'commit_seq'")
            .fetch_one(&mut *conn)
            .await?;
    // Keep an unchanged external value's TOAST pointer while advancing the
    // checkpoint. Compare the stored spelling: jsonb equates 1 and 1.0,
    // but a typed reader can distinguish them when it resumes.
    sqlx::query!(
        r#"INSERT INTO raw.positions AS p (binding, cursor, carry, committed_seq) VALUES ($1, $2, $3, $4)
           ON CONFLICT (binding) DO UPDATE SET
             cursor = CASE WHEN pg_column_toast_chunk_id(p.cursor) IS NULL THEN EXCLUDED.cursor
                           WHEN p.cursor::text COLLATE "C" = EXCLUDED.cursor::text THEN p.cursor
                           ELSE EXCLUDED.cursor END,
             carry = CASE WHEN pg_column_toast_chunk_id(p.carry) IS NULL THEN EXCLUDED.carry
                          WHEN p.carry::text COLLATE "C" = EXCLUDED.carry::text THEN p.carry
                          ELSE EXCLUDED.carry END,
             committed_seq = EXCLUDED.committed_seq, updated_at = now()"#,
        progress.binding,
        progress.cursor,
        progress.carry,
        committed,
    )
    .execute(&mut *conn)
    .await?;
    if let Some(memory) = &progress.memory {
        sqlx::query!(
            r#"INSERT INTO raw.reader_memory (binding, material_id, memory) VALUES ($1, $2, $3)
               ON CONFLICT (binding) DO UPDATE SET material_id = EXCLUDED.material_id,
                 memory = EXCLUDED.memory, updated_at = now()"#,
            progress.binding,
            memory.material.0,
            &memory.bytes[..],
        )
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

/// Register the stored bytes admitted events own beyond their materials, so
/// a tombstone can find and remove them (`core.event_blobs`).
async fn record_citations(
    conn: &mut PgConnection,
    events: &[Event],
    ords: &[i64],
) -> Result<Vec<String>> {
    let (mut ids, mut blobs, mut sizes) = (Vec::new(), Vec::new(), Vec::new());
    for ord in ords {
        let event = &events[usize::try_from(*ord).expect("ord is non-negative")];
        for c in &event.owned_blobs {
            ids.push(event.id.0);
            blobs.push(c.blob.clone());
            sizes.push(
                i64::try_from(c.size)
                    .map_err(|error| Error::Invalid(format!("blob size beyond i64: {error}")))?,
            );
        }
    }
    if ids.is_empty() {
        return Ok(blobs);
    }
    crate::blobs::register(conn, &blobs, &sizes).await?;
    sqlx::query!(
        r#"INSERT INTO core.event_blobs (event_id, blob)
           SELECT * FROM unnest($1::uuid[], $2::text[]) ON CONFLICT DO NOTHING"#,
        &ids,
        &blobs,
    )
    .execute(&mut *conn)
    .await?;
    Ok(blobs)
}
