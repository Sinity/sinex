//! NATS counts both the header block and payload against max_payload.
//! Only data frames use a header. Control frames remain JSON messages.
use async_nats::HeaderMap;
use sinex_protocol::{Ingress, replies::ReplyFrame};

const HEADER: &str = "Sinex-Chunk";

pub(crate) fn size(headers: &HeaderMap) -> usize {
    if headers.is_empty() {
        return 0;
    }
    b"NATS/1.0\r\n\r\n".len()
        + headers
            .iter()
            .map(|(name, values)| {
                let name: &str = name.as_ref();
                values
                    .iter()
                    .map(|v| name.len() + 4 + v.as_str().len())
                    .sum::<usize>()
            })
            .sum::<usize>()
}

pub(crate) fn headers(frame: &impl serde::Serialize) -> Result<HeaderMap, serde_json::Error> {
    let mut headers = HeaderMap::new();
    headers.insert(HEADER, serde_json::to_string(frame)?.as_str());
    Ok(headers)
}

fn decode<T: serde::de::DeserializeOwned>(
    headers: Option<&HeaderMap>,
    body: &[u8],
    data: impl FnOnce(&mut T) -> Option<&mut Vec<u8>>,
) -> Result<T, String> {
    let mut values = headers.into_iter().flat_map(|h| h.get_all(HEADER));
    let header = values.next();
    if values.next().is_some() {
        return Err("multiple chunk headers".into());
    }
    let metadata = header.map_or(body, |value| value.as_str().as_bytes());
    let mut frame = serde_json::from_slice(metadata).map_err(|e| e.to_string())?;
    match (header, data(&mut frame)) {
        (Some(_), Some(bytes)) => bytes.extend_from_slice(body),
        (None, None) => {}
        _ => return Err("chunk header and frame kind disagree".into()),
    }
    Ok(frame)
}

pub fn ingress(headers: Option<&HeaderMap>, body: &[u8]) -> Result<Ingress, String> {
    decode(headers, body, |frame| match frame {
        Ingress::Chunk { data, .. } => Some(data),
        _ => None,
    })
}

pub fn reply(headers: Option<&HeaderMap>, body: &[u8]) -> Result<ReplyFrame, String> {
    decode(headers, body, |frame| match frame {
        ReplyFrame::Data { data, .. } => Some(data),
        _ => None,
    })
}

#[cfg(test)]
mod tests;
