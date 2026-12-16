//! Only this process chooses the destination. A terminal never interprets
//! control sequences from captured bytes.
use super::*;
use sinex_protocol::{FetchMaterial, reads::MaterialPage};
use std::io::{IsTerminal, Write};

pub(super) fn select(
    request: &mut RunnableRequest,
    rows: &Rows,
    follow: bool,
) -> Result<(), Failure> {
    if follow
        || request.cursor.is_some()
        || request.format == Format::Json
        || rows.page_size.is_some()
        || rows.total
        || rows.steps != [Step::Read(Default::default())]
    {
        return Err(bad(
            "raw needs one material read without other steps or listing options",
        ));
    }
    let id = rows
        .selection
        .as_deref()
        .and_then(|s| s.strip_prefix("sinex:material/"))
        .ok_or_else(|| bad("use sinex:material/ID read --view raw"))?;
    let material =
        uuid::Uuid::parse_str(id).map_err(|error| bad(format!("material ID: {error}")))?;
    request.operation = "material_bytes".into();
    request.arguments =
        serde_json::to_value(FetchMaterial::new(material.into())).expect("byte range serializes");
    Ok(())
}

pub(super) async fn write(
    client: &super::super::Client,
    mut request: RunnableRequest,
) -> Result<(), Failure> {
    let mut range: FetchMaterial = serde_json::from_value(request.arguments.clone())
        .map_err(|error| bad(error.to_string()))?;
    let mut out = std::io::stdout();
    let terminal = out.is_terminal();
    let io = |error: std::io::Error| Failure::new(FailureKind::Io, error.to_string());
    eprintln!("{}", sinex_protocol::DATA_NOTICE);
    loop {
        let answer = client
            .surface::<MaterialPage>(&request)
            .await
            .map_err(|error| error.failure("material_bytes"))?;
        if let Some(error) = answer.outcome.failure() {
            return Err(error.clone());
        }
        let page = answer.value().ok_or_else(|| bad("material page missing"))?;
        let through = range
            .offset
            .checked_add(page.bytes.len() as u64)
            .ok_or_else(|| bad("material offset overflow"))?;
        if page.material != range.material
            || page.offset != range.offset
            || range.end.is_some_and(|end| end != page.end)
            || through > page.end
            || page.bytes.len() as u64 > range.byte_budget
            || page.next_offset != (through < page.end).then_some(through)
            || (through < page.end && page.bytes.is_empty())
        {
            return Err(Failure::new(
                FailureKind::Internal,
                "material page does not continue the requested range",
            ));
        }
        if terminal {
            let safe: Vec<_> = page
                .bytes
                .iter()
                .flat_map(|byte| std::ascii::escape_default(*byte))
                .collect();
            out.write_all(&safe).map_err(io)?;
        } else {
            out.write_all(&page.bytes).map_err(io)?;
        }
        let Some(next) = page.next_offset else {
            return out.flush().map_err(io);
        };
        range.offset = next;
        range.end = Some(page.end);
        request.arguments = serde_json::to_value(&range).expect("byte range serializes");
        request.request_id = sinex_model::OperationId::new().to_string();
    }
}
