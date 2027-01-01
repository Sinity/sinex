//! Each authored input enters as one material. Its parser later receives only
//! the retained bytes and manifest, with one event per requested batch.
use super::*;
use sinex_model::{InputRef, ObservationFacts, RevisionChange};
use std::sync::Arc;
#[path = "../../../../sinex-sources/tests/sources/cases.rs"]
mod cases;
use cases::{HOST, cases_root, entries, manifest_of};

#[devkit::test]
async fn golden_materials_keep_record_offsets_output_ordinals_and_failures_on_replay(
    db: devkit::pg::TestDatabase,
) {
    let mut f = fixture(db).await;
    for parser in entries(&cases_root()).unwrap() {
        let name = parser.file_name().into_string().unwrap();
        let binding = sources::binding_for_parser(&name, HOST).unwrap();
        let source = sources::source_for(&binding).unwrap();
        for case in entries(&parser.path()).unwrap() {
            let dir = case.path();
            let key = format!("{name}/{}", case.file_name().to_string_lossy());
            let manifest = manifest_of(&dir);
            let mut bytes = std::fs::read(dir.join("input")).unwrap();
            let mut offsets = BTreeMap::new();
            if drivers::sqlite_rows::generation(&manifest).is_some() {
                // Older parser examples contain the provider columns alone.
                // A captured SQLite line also includes the driver's _rowid.
                // Preserve the supplied bytes and translate the authored offsets
                // only by the length of these prefixes.
                let mut stored = Vec::new();
                let mut original = 0;
                for line in bytes.split_inclusive(|b| *b == b'\n') {
                    offsets.insert(original, stored.len() as i64);
                    let row: Value = serde_json::from_slice(line).unwrap();
                    if row.get("_rowid").is_none() {
                        let id = row.get("rowid").unwrap_or(&row["id"]).as_i64().unwrap();
                        stored.extend_from_slice(format!("{{\"_rowid\":{id},").as_bytes());
                        stored.extend_from_slice(line.strip_prefix(b"{").unwrap());
                    } else {
                        stored.extend_from_slice(line);
                    }
                    original += line.len() as i64;
                }
                bytes = stored;
            }
            let (records, _) = source.spec().framer.frame(&bytes);
            let id = MaterialId::new();
            let acquired = drivers::Acquired {
                memory: None,
                input: InputRef {
                    kind: "file".into(),
                    locator: key.clone(),
                    host: HOST.into(),
                },
                observation: ObservationFacts {
                    changed: true,
                    ..Default::default()
                },
                revision: RevisionChange::Appended,
                material: Some(drivers::NewMaterial {
                    id,
                    records,
                    bytes,
                    stored: None,
                    part_index: 0,
                    previous_part: None,
                    reading_order: drivers::reading_order(&manifest),
                    manifest,
                    cursor_at: Arc::new(|end| Ok(json!({"end":end}))),
                    aligned: false,
                    removed: vec![],
                    owned_files: vec![],
                }),
                cursor_without_material: Value::Null,
            };
            let batches = drivers::batches(
                &*source,
                &key,
                RunId::new(),
                acquired,
                Value::Null,
                &Sink(f.ctx.blobs.clone()),
                Limits::default(),
            )
            .unwrap();
            for batch in batches {
                f.ctx.writer.submit(Priority::Bulk, batch).await.unwrap();
            }
            let expected: Vec<Value> =
                serde_json::from_slice(&std::fs::read(dir.join("expected.json")).unwrap()).unwrap();
            let mut readings = Vec::new();
            let mut failures = Vec::new();
            for row in expected {
                let offset = row["record_offset"].as_i64().unwrap();
                let offset = offsets.get(&offset).copied().unwrap_or(offset);
                if row["failure"].is_string() {
                    failures.push(offset);
                } else {
                    for (ordinal, event) in row["events"].as_array().unwrap().iter().enumerate() {
                        readings.push((
                            offset,
                            ordinal as i64,
                            event["type"].as_str().unwrap().to_owned(),
                            event["payload"].clone(),
                        ));
                    }
                }
            }
            let failed: Vec<i64> = sqlx::query_scalar("SELECT record_offset FROM raw.failures WHERE material_id=$1 ORDER BY record_offset")
                .bind(id.0).fetch_all(&mut f.ctx.read_conn).await.unwrap();
            assert_eq!(failed, failures, "{key}");
            let report = run(
                &mut f.ctx.read_conn,
                &f.ctx.blobs,
                &f.ctx.writer,
                options(
                    Scope {
                        materials: vec![id.0],
                        batch_events: Some(1),
                        ..Default::default()
                    },
                    false,
                ),
            )
            .await
            .unwrap_or_else(|e| panic!("{key}: {e}"));
            assert!(report.refused.is_empty(), "{key}: {:?}", report.refused);
            assert_eq!(
                (report.materials, report.events_read, report.failures),
                (1, readings.len(), failures.len()),
                "{key}"
            );
            let replayed: Vec<(i64, i64, String, Value)> = sqlx::query_as(
                "SELECT record_offset, output_index, event_type, payload FROM core.events
                 WHERE material_id=$1 AND run_id=$2 ORDER BY record_offset, output_index",
            )
            .bind(id.0)
            .bind(report.operation.0)
            .fetch_all(&mut f.ctx.read_conn)
            .await
            .unwrap();
            assert_eq!(replayed, readings, "{key}");

            // Independent examples reuse synthetic identities, notably one
            // journal cursor. Leave no live head to suppress the next case.
            if !readings.is_empty() {
                let answer = crate::lifecycle::run(
                    &mut f.ctx.read_conn,
                    &f.ctx.writer,
                    sinex_model::lifecycle::Act::Archive,
                    "operator",
                    sinex_model::lifecycle::Scope::Materials {
                        materials: vec![id],
                    },
                    false,
                )
                .await
                .unwrap();
                assert!(
                    matches!(answer, crate::lifecycle::Answer::Done(_)),
                    "{key}: {answer:?}"
                );
            }
        }
    }
}
