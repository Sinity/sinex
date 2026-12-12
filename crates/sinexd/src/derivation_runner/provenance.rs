//! Producer versions and read positions stamped on analysis outputs.
use super::*;
use crate::Result;
use sinex_model::{EventId, Origin};

pub(super) fn stamps(name: &str) -> bool {
    matches!(name, "analysis.products" | "context.packs")
}

pub(super) async fn stamp(
    conn: &mut PgConnection,
    prior: &[derivations::OutputValue],
    position: i64,
    outputs: &mut [Event],
) -> Result<()> {
    let prior: BTreeMap<_, _> = prior
        .iter()
        .map(|e| {
            (
                (
                    e.event_type.as_str(),
                    e.equivalence_key.as_deref().unwrap_or_default(),
                ),
                e,
            )
        })
        .collect();
    struct Stamp<'a> {
        payload: &'a mut Value,
        hash: Option<&'a mut [u8; 32]>,
        previous: Option<&'a derivations::OutputValue>,
    }

    // Sibling outputs often cite the same ordered list. Borrow it from
    // the output so grouping needs no additional parent vectors.
    let mut groups: BTreeMap<&[EventId], Vec<Stamp<'_>>> = BTreeMap::new();
    for output in outputs {
        let key = (
            output.event_type.as_str(),
            output
                .equivalence_key
                .as_ref()
                .map_or("", |key| key.0.as_str()),
        );
        let previous = prior.get(&key).copied().filter(|previous| {
            output.class == previous.class
                && previous.payload["read_as"].is_i64()
                && same_payload(&output.payload, &previous.payload)
        });
        let (parents, hash) = match &output.origin {
            Origin::Derived { parents } => (parents.as_slice(), Some(&mut output.record_hash)),
            Origin::Record { .. } => (&[][..], None),
        };
        groups.entry(parents).or_default().push(Stamp {
            payload: &mut output.payload,
            hash,
            previous,
        });
    }

    for (parents, mut group) in groups {
        let prior_ids: Vec<_> = group
            .iter()
            .filter_map(|stamp| stamp.previous.map(|e| e.id))
            .collect();
        if !prior_ids.is_empty() {
            let same = derivations::same_parent_membership(conn, &prior_ids, parents).await?;
            for stamp in &mut group {
                stamp.previous = stamp.previous.filter(|e| same.contains(&e.id));
            }
        }
        // A live output's parents and producer attribution are immutable.
        // The same direct membership therefore has the same transitive
        // producer versions, even if citation order or repeats differ.
        let versions = match group
            .iter()
            .filter_map(|stamp| stamp.previous)
            .find_map(|e| e.payload.get("producer_versions").filter(|v| v.is_array()))
        {
            Some(versions) => versions.clone(),
            None => derivations::producer_versions(conn, parents).await?,
        };
        for stamp in group {
            stamp.payload["read_as"] = position.into();
            if let Some(previous) = stamp.previous {
                stamp.payload["read_as"] = previous.payload["read_as"].clone();
                if let Some(evaluated_at) = previous.payload.get("evaluated_at") {
                    stamp.payload["evaluated_at"] = evaluated_at.clone();
                }
            }
            stamp.payload["producer_versions"] = versions.clone();
            if let Some(hash) = stamp.hash {
                *hash = sinex_derivations::derived_event::payload_hash(stamp.payload, parents);
            }
        }
    }
    Ok(())
}

fn same_payload(left: &Value, right: &Value) -> bool {
    let (Some(left), Some(right)) = (left.as_object(), right.as_object()) else {
        return left == right;
    };
    let semantic = |key: &str| !matches!(key, "read_as" | "producer_versions" | "evaluated_at");
    left.iter().filter(|(k, _)| semantic(k)).count()
        == right.iter().filter(|(k, _)| semantic(k)).count()
        && left
            .iter()
            .filter(|(k, _)| semantic(k))
            .all(|(k, v)| right.get(k) == Some(v))
}
