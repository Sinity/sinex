//! Store a converter's original input as material, through the same writer
//! path as every other material.
use super::*;
use crate::{Error, Result};
use sinex_model::{InputRef, MaterialId, ReadingOrder, RevisionChange};

#[allow(clippy::too_many_arguments)]
pub(super) async fn store_original(
    conn: &mut PgConnection,
    blobs: &Blobs,
    writer: &WriterHandle,
    run: RunId,
    binding: &BindingReader,
    class: Class,
    access: Access<'_>,
    acquisition: shared_pass::Acquisition,
    totals: &mut Totals,
) -> Result<MaterialId> {
    let (cursor, carry) = positions::load(conn, &binding.binding.name)
        .await?
        .unwrap_or((Value::Null, Value::Null));
    let id = MaterialId::new();
    let next = cursor.clone();
    let inputs = binding.binding.settings.inputs.clone();
    let path = acquisition.path.clone();
    let expected = acquisition.facts.clone();
    let check = Arc::new(move || {
        let now = inputs.revision(&path)?;
        if drivers::same_file(&expected, &now) {
            Ok(())
        } else {
            Err(Error::conflict(
                "original input changed after conversion; retry an unchanged revision",
            ))
        }
    });
    let file = binding.binding.settings.inputs.open(&acquisition.path)?;
    let acquired = drivers::Acquired {
        memory: None,
        input: InputRef {
            kind: "export".into(),
            locator: acquisition.path.display().to_string(),
            host: binding.binding.settings.host.clone(),
        },
        observation: acquisition.facts,
        revision: RevisionChange::Snapshot,
        material: Some(drivers::NewMaterial {
            id,
            bytes: Vec::new(),
            stored: Some(drivers::StoredBytes::FramedFile(Arc::new(file))),
            records: Vec::new(),
            part_index: 0,
            previous_part: None,
            manifest: acquisition.manifest,
            reading_order: std::sync::Arc::new(|_| ReadingOrder(0)),
            cursor_at: std::sync::Arc::new(move |_| Ok(next.clone())),
            aligned: false,
            removed: Vec::new(),

            owned_files: Vec::new(),
        }),
        cursor_without_material: cursor,
    };
    crate::submit::Submitter {
        host: Some(&binding.binding.settings.host),
        writer,
        source: binding.source.clone(),
        binding: &binding.binding.name,
        run,
        material: crate::material_access::MaterialAccess::new(blobs.clone(), class, access)?,
        check,
        priority: crate::writer::Priority::Bulk,
        atomic: true,
        batch_events: None,
        registered: None,
    }
    .submit(acquired, carry, totals)
    .await?;
    Ok(id)
}
