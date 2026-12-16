//! Parts read through a cursor once recorded the whole cursor that asked for
//! them (`asked_with`) in every manifest. For a repository that cursor is
//! every ref and tip, and nearly all of `raw.materials`. A part now records
//! its cursor as an exact change from the previous part's
//! (`asked_with_change`) with the digest of the whole cursor
//! (`asked_with_blake3`), and records it whole at an input's first part and
//! at every `FULL_CURSOR_EVERY`-th part (`sinex_model::cursor_delta`). This
//! step re-encodes every stored chain in that form.
//!
//! Each part's cursor is first rebuilt from what is stored, a change being
//! checked against its recorded digest, and the new encoding is checked to
//! rebuild the same digest before the row is written. Any part that does not
//! rebuild fails the step, which leaves the database at its old version.
use serde_json::{Value, json};
use sinex_model::cursor_delta;
use sqlx::PgConnection;

const FULL: &str = "asked_with";
const CHANGE: &str = "asked_with_change";
const DIGEST: &str = "asked_with_blake3";

pub(crate) async fn upgrade(conn: &mut PgConnection) -> Result<(), crate::Error> {
    // Identities only: the manifests are read one at a time, so memory holds
    // two cursors whatever the size of an input's chain.
    let parts: Vec<(String, Option<String>, i32, Option<String>)> = sqlx::query_as(
        "SELECT id::text, input_id::text, part_index, previous_part_id::text
           FROM raw.materials
          WHERE manifest ?| array['asked_with','asked_with_change']
          ORDER BY input_id, part_index, id",
    )
    .fetch_all(&mut *conn)
    .await?;
    let mut previous: Option<(Option<String>, String, Value)> = None;
    let mut rewritten = 0u64;
    for (id, input, part_index, previous_part) in parts {
        let fail = |reason: String| {
            crate::Error::Declaration(format!("cursor of material {id}: {reason}"))
        };
        let (manifest,): (Value,) =
            sqlx::query_as("SELECT manifest FROM raw.materials WHERE id = $1::uuid")
                .bind(&id)
                .fetch_one(&mut *conn)
                .await?;
        // The part before this one in the same input, when it is the part
        // this one records as previous.
        let base = previous
            .take()
            .filter(|(at, base_id, _)| *at == input && Some(base_id) == previous_part.as_ref())
            .map(|(_, _, cursor)| cursor);
        let cursor = rebuild(&manifest, base.as_ref()).map_err(fail)?;
        let part = u32::try_from(part_index)
            .map_err(|e| fail(format!("negative part index {part_index}: {e}")))?;
        let encoded = encode(&manifest, base.as_ref(), part, &cursor).map_err(fail)?;
        if encoded != manifest {
            sqlx::query("UPDATE raw.materials SET manifest = $2 WHERE id = $1::uuid")
                .bind(&id)
                .bind(&encoded)
                .execute(&mut *conn)
                .await?;
            rewritten += 1;
        }
        previous = Some((input, id, cursor));
    }
    eprintln!("sinex schema upgrade: {rewritten} cursor manifests re-encoded as changes");
    Ok(())
}

/// The cursor a part's manifest records, given the previous part's cursor.
fn rebuild(manifest: &Value, base: Option<&Value>) -> Result<Value, String> {
    if let Some(full) = manifest.get(FULL) {
        return Ok(full.clone());
    }
    let change = &manifest[CHANGE];
    let base = base.ok_or("a change without its previous part")?;
    let cursor = cursor_delta::apply(base, change).map_err(|error| error.to_string())?;
    if manifest[DIGEST].as_str() != Some(cursor_delta::digest(&cursor).as_str()) {
        return Err("the rebuilt cursor does not match its recorded digest".into());
    }
    Ok(cursor)
}

/// The manifest with its cursor recorded as the writer records it now. A
/// change is recorded only from a known, non-null previous cursor, as the
/// writer does.
fn encode(
    manifest: &Value,
    base: Option<&Value>,
    part_index: u32,
    cursor: &Value,
) -> Result<Value, String> {
    let mut out = manifest.clone();
    let object = out.as_object_mut().ok_or("manifest is not an object")?;
    object.remove(FULL);
    object.remove(CHANGE);
    object.remove(DIGEST);
    match base.filter(|base| !base.is_null() && cursor_delta::records_change(part_index)) {
        Some(base) => {
            let change = cursor_delta::diff(base, cursor);
            let digest = cursor_delta::digest(cursor);
            let rebuilt = cursor_delta::apply(base, &change).map_err(|error| error.to_string())?;
            if cursor_delta::digest(&rebuilt) != digest {
                return Err("the encoded change does not rebuild the cursor".into());
            }
            object.insert(CHANGE.into(), change);
            object.insert(DIGEST.into(), json!(digest));
        }
        None => {
            object.insert(FULL.into(), cursor.clone());
        }
    }
    Ok(out)
}
