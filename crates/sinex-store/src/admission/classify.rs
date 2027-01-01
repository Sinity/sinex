//! Staging a batch's events and classifying each against the live readings
//! for its declared key or physical location.
//!
//! `core.live_equivalence` holds keyed live readings by source, kind and
//! encoded key; `core.live_locations` keyless ones by material, offset, kind
//! and output index. Classification ranks staged metadata without payloads,
//! probes each winner by its complete unique key, compares order and hash once,
//! and checks an existing keyless slot's source on the exact live event.
//! Replacements and confirmations apply by the selected live ID before
//! suppressed offers are discarded.
use super::Outcome;
use crate::{Error, Result, admission_copy};
use sinex_model::Event;
use sqlx::PgConnection;
use uuid::Uuid;

/// What classification decided for a batch's events, by their index (`ord`).
pub(super) struct Classified {
    /// Events to admit.
    pub admit: Vec<i64>,
    /// Admitted events that replace a live reading, with that reading.
    pub replaced: Vec<(i64, Uuid)>,
    /// Later observations retaining the original reading and its provenance.
    pub confirmed: Vec<(i64, Uuid)>,
    /// Suppressed repeats ordered past the live reading, which keeps its order.
    pub ahead: Vec<i64>,
    /// The live reading each event ends as.
    pub resolved: Vec<Option<Uuid>>,
}

impl Classified {
    /// Existing readings whose heads the writer will change. Both moves
    /// require the same ownership check, even when the reading ID stays.
    pub(super) fn changes(&self) -> impl Iterator<Item = (i64, Uuid)> + '_ {
        self.replaced.iter().chain(&self.confirmed).copied()
    }
}

/// Stage and classify the offers. Only keyless records can skip a live
/// lookup when the transaction just registered their material.
pub(super) async fn stage_and_classify(
    conn: &mut PgConnection,
    events: &[Event],
    new_materials: &[Uuid],
    select_outputs: bool,
    outcome: &mut Outcome,
) -> Result<Classified> {
    let started = std::time::Instant::now();
    sqlx::query("TRUNCATE pg_temp.admission_stage")
        .execute(&mut *conn)
        .await?;
    outcome.timings.insert("reset", started.elapsed());
    let numbered: Vec<(i64, &Event)> = events
        .iter()
        .enumerate()
        .map(|(i, e)| {
            i64::try_from(i)
                .map(|ord| (ord, e))
                .map_err(|error| Error::Invalid(format!("batch ordinal beyond i64: {error}")))
        })
        .collect::<Result<_>>()?;
    let started = std::time::Instant::now();
    admission_copy::copy(conn, &numbered).await?;
    outcome.timings.insert("copy", started.elapsed());
    let started = std::time::Instant::now();

    let rows = sqlx::query_file!(
        "src/admission/classification.sql",
        new_materials,
        select_outputs
    )
    .fetch_all(&mut *conn)
    .await?;

    let mut resolved = vec![None; events.len()];
    let mut admit_ords: Vec<i64> = Vec::new();
    let mut replaced: Vec<(i64, Uuid)> = Vec::new();
    let mut confirmed = Vec::new();
    let mut ahead = Vec::new();
    let mut same_readings = Vec::new();
    let mut located = Vec::new();
    for row in rows {
        let at = usize::try_from(row.ord).expect("ord is an index");
        let event = &events[at];
        if let Some(id) = row.live_id
            && event.equivalence_key.is_none()
        {
            located.push((row.ord, id));
        }
        match row.state.as_str() {
            "new" | "newer" => {
                admit_ords.push(row.ord);
                resolved[at] = Some(event.id.0);
                if let Some(id) = row.live_id {
                    replaced.push((row.ord, id));
                }
            }
            "repeat" | "confirm" => {
                outcome.repeats += 1;
                resolved[at] = row.live_id;
                if row.state == "confirm" {
                    confirmed.push((
                        row.ord,
                        row.live_id.expect("confirmation has a live reading"),
                    ));
                } else if row.ahead {
                    ahead.push(row.ord);
                }
            }
            "older" => {
                outcome.older += 1;
                resolved[at] = row.live_id;
            }
            "superseded" => {
                outcome.superseded += 1;
                if let Some(first) = row.same_reading_as {
                    same_readings.push((at, usize::try_from(first).expect("ord is an index")));
                }
            }
            "source_conflict" => return Err(source_conflict()),
            "missing_event" => {
                return Err(Error::Invalid(format!(
                    "live record {} has no matching event",
                    row.live_id.expect("missing live event")
                )));
            }
            other => return Err(Error::Invalid(format!("unknown admission state {other}"))),
        }
    }
    // Only an existing keyless slot needs this separate source check.
    if !located.is_empty() {
        let (ords, ids): (Vec<_>, Vec<_>) = located.into_iter().unzip();
        if sqlx::query_scalar!(
            r#"SELECT EXISTS (
               SELECT 1 FROM unnest($1::bigint[], $2::uuid[]) r(ord, id)
               JOIN admission_stage s USING (ord)
               CROSS JOIN LATERAL (
                   SELECT source FROM core.events WHERE id = r.id OFFSET 0
               ) e WHERE e.source <> s.source
            ) AS "conflict!""#,
            &ords,
            &ids
        )
        .fetch_one(conn)
        .await?
        {
            return Err(source_conflict());
        }
    }
    // Equal contributions from multiple keys can select one reading. Counts
    // continue to describe physical admission. The hash includes provenance.
    for (at, first) in same_readings {
        resolved[at] = resolved[first];
    }
    outcome.timings.insert("classification", started.elapsed());
    Ok(Classified {
        admit: admit_ords,
        replaced,
        confirmed,
        ahead,
        resolved,
    })
}

fn source_conflict() -> Error {
    Error::Invalid("different sources cannot order readings of one record location".into())
}

/// A newer reading keeps the replaced reading's value for the fields its type
/// declares `keep_known` when it leaves them unknown. Private original values
/// and their baseline class are carried before current output rules run.
pub(super) async fn keep_known(
    conn: &mut PgConnection,
    events: &mut [Event],
    replaced: &[(i64, Uuid)],
    declarations: &std::collections::BTreeMap<sinex_model::KindRef, sinex_model::KindDeclaration>,
) -> Result<()> {
    let inputs: Vec<_> = replaced
        .iter()
        .filter_map(|(ord, live)| {
            let event = &events[usize::try_from(*ord).expect("ord is an index")];
            let fields = declarations
                .get(&event.kind_ref())
                .map_or(&[][..], |kind| kind.keep_known.as_slice());
            (!fields.is_empty())
                .then(|| serde_json::json!({"ord": ord, "live_id": live, "fields": fields}))
        })
        .collect();
    if inputs.is_empty() {
        return Ok(());
    }
    let rows = sqlx::query!(
        r#"WITH kept AS (
           SELECT st.ord, e.class, (
             SELECT jsonb_object_agg(f, e.payload->f)
             FROM jsonb_array_elements_text(r.fields) f
             WHERE coalesce(st.payload->f, 'null'::jsonb) = 'null'::jsonb
               AND coalesce(e.payload->f, 'null'::jsonb) <> 'null'::jsonb) AS payload
           FROM jsonb_to_recordset($1::jsonb) AS r(ord bigint, live_id uuid, fields jsonb)
           JOIN admission_stage st ON st.ord = r.ord
           JOIN core.events e ON e.id = r.live_id)
           UPDATE admission_stage st
           SET payload = st.payload || kept.payload,
               class = CASE
                 WHEN st.class = 'sealed' OR kept.class = 'sealed' THEN 'sealed'
                 WHEN st.class = 'guarded' OR kept.class = 'guarded' THEN 'guarded'
                 ELSE st.class END
           FROM kept
           WHERE st.ord = kept.ord AND kept.payload IS NOT NULL
           RETURNING st.ord, st.payload, st.class"#,
        serde_json::Value::Array(inputs),
    )
    .fetch_all(&mut *conn)
    .await?;
    for row in rows {
        let event = &mut events[usize::try_from(row.ord).expect("ord is an index")];
        event.payload = row.payload;
        event.class = crate::privacy::parse_class(&row.class)?;
    }
    Ok(())
}
