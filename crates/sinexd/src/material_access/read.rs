//! A public byte page is cleared against every reading of the material.
//! A producer also needs access to the family that accepted the original.
use sinex_model::{Class, DbCheck};
use sinex_protocol::{
    FetchMaterial, FetchRefusal as Refusal, FetchRefusalKind, reads::MaterialPage,
};

fn unavailable(error: impl std::fmt::Display) -> Refusal {
    Refusal {
        kind: FetchRefusalKind::Unavailable,
        reason: error.to_string(),
    }
}

pub(crate) async fn page(
    conn: &mut sqlx::PgConnection,
    blobs: &sinex_store::Blobs,
    request: &FetchMaterial,
    scope: &crate::api::ReadScope,
) -> Result<MaterialPage, Refusal> {
    let source = if let crate::api::ReadScope::Producer(grant) = scope {
        Some(grant.material_source(conn, request.material).await?)
    } else {
        None
    };
    let events = sinex_store::producer_reads::material_classes(conn, request.material.0)
        .await
        .map_err(unavailable)?;
    if events.is_empty() {
        return Err(Refusal {
            kind: FetchRefusalKind::Denied,
            reason: "the material is not cleared for this caller".into(),
        });
    }
    for event in events {
        let class: Class = Class::from_db(&event.class)
            .ok_or_else(|| unavailable(format!("unknown event class {:?}", event.class)))?;
        if !scope.kind(&event.kind) || !scope.class(class) {
            return Err(Refusal {
                kind: FetchRefusalKind::Denied,
                reason: "the material is not cleared for this caller".into(),
            });
        }
        if class == Class::Sealed {
            return Err(Refusal {
                kind: FetchRefusalKind::Locked,
                reason: "sealed material requires an operator unlock".into(),
            });
        }
    }
    sinex_store::material_bytes::authorize_raw(conn, request.material)
        .await
        .map_err(|error| Refusal {
            kind: FetchRefusalKind::Denied,
            reason: error.to_string(),
        })?;
    let material = sinex_store::material_bytes::reference(conn, request.material)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| Refusal {
            kind: FetchRefusalKind::Missing,
            reason: "material is missing".into(),
        })?;
    let located = blobs
        .locate(conn, &material.blob)
        .await
        .map_err(unavailable)?;
    if located.is_sealed() {
        return Err(Refusal {
            kind: FetchRefusalKind::Locked,
            reason: "sealed material requires an operator unlock".into(),
        });
    }
    let end = request.end.unwrap_or(material.length);
    if request.offset > end || end > material.length || request.byte_budget == 0 {
        return Err(Refusal {
            kind: FetchRefusalKind::Invalid,
            reason: "material range must be within its bytes and the page budget positive".into(),
        });
    }
    let length = (end - request.offset).min(request.byte_budget);
    let blobs = blobs.clone();
    let offset = request.offset;
    let bytes = tokio::task::spawn_blocking(move || blobs.read_range(&located, offset, length))
        .await
        .map_err(unavailable)?
        .map_err(unavailable)?;
    let through = offset + bytes.len() as u64;
    if through != offset + length {
        return Err(unavailable("material range is incomplete"));
    }

    let descriptor = if let Some(source) = source {
        let input = sinex_store::producer_reads::material_input(conn, request.material.0)
            .await
            .map_err(unavailable)?
            .ok_or_else(crate::ingress::fetch::missing)?;
        Some(Box::new(sinex_protocol::MaterialFrame {
            source,
            id: material.id,
            input,
            blob: material.blob,
            length: material.length,
            chunks: Vec::new(),
            parser: material.parser,
            parser_version: material.parser_version,
            part_index: material.part_index,
            previous_part: material.previous_part,
            manifest: material.manifest,
        }))
    } else {
        None
    };
    Ok(MaterialPage {
        descriptor,
        material: request.material,
        end,
        offset,
        bytes,
        next_offset: (through < end).then_some(through),
    })
}
