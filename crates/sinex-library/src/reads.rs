//! Reading items, copies, renditions and views from live events. These
//! records are events like any other, so "current" is the live reading of each

//! record's key; nothing is stored beside them. Curation records follow the
//! authored rules instead ([`crate::curation`]). The statements are the store's
//! generic payload reads (`sinex_store::payloads`); this module names the
//! library's event types and fields.
use serde::de::DeserializeOwned;
use sinex_model::EventPayload;
use sinex_model::event_types::library::{FileCopy, Item, Rendition, View};
use sinex_store::Connection as Conn;
use sinex_store::payloads::{self, CopyField, RecordStates};
use sinex_store::privacy;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Store(#[from] sinex_store::Error),
    #[error("stored {0} payload does not decode: {1}")]
    Decode(&'static str, String),
}

pub type Result<T> = std::result::Result<T, Error>;

fn decode<T: DeserializeOwned>(kind: &'static str, rows: Vec<serde_json::Value>) -> Result<Vec<T>> {
    rows.into_iter()
        .map(|v| serde_json::from_value(v).map_err(|e| Error::Decode(kind, e.to_string())))
        .collect()
}

const ITEM: &str = Item::EVENT_TYPE;
const COPY: &str = "library.copy";

/// Live items holding any of the copy `keys` (`host:path`), present
/// (not withdrawn).
pub async fn items_at(conn: &mut Conn, keys: &[String]) -> Result<Vec<Item>> {
    let rows =
        payloads::live_containing(conn, ITEM, &["copies"], keys, RecordStates::Present).await?;
    decode(ITEM, rows)
}

/// Live copies under a root, present or vanished.
pub async fn copies(conn: &mut Conn, host: &str, root: &str) -> Result<Vec<FileCopy>> {
    let rows =
        payloads::live_where(conn, COPY, &["root"], &[root.to_owned()], RecordStates::Any).await?;
    Ok(FileCopy::current(decode::<FileCopy>(COPY, rows)?)
        .into_iter()
        .filter(|a| a.host == host)
        .collect())
}

/// The release applies to this record, never to every copy of its digest.
pub struct CopyReading {
    pub event: sinex_model::EventId,
    pub copy: FileCopy,
    pub release_operation: Option<sinex_model::OperationId>,
}

impl std::borrow::Borrow<FileCopy> for CopyReading {
    fn borrow(&self) -> &FileCopy {
        &self.copy
    }
}

async fn copy_readings(
    conn: &mut Conn,
    field: CopyField,
    values: &[String],
) -> Result<Vec<CopyReading>> {
    payloads::live_copies(conn, field, values)
        .await?
        .into_iter()
        .map(|row| {
            Ok(CopyReading {
                event: row.event.into(),
                copy: serde_json::from_value(row.payload)
                    .map_err(|e| Error::Decode(COPY, e.to_string()))?,
                release_operation: row.release_operation.map(Into::into),
            })
        })
        .collect()
}

async fn readings_at(conn: &mut Conn, keys: &[String]) -> Result<Vec<CopyReading>> {
    let paths: Vec<String> = keys
        .iter()
        .filter_map(|k| k.split_once(':').map(|(_, p)| p.to_owned()))
        .collect();
    let mut rows = copy_readings(conn, CopyField::Path, &paths).await?;
    rows.retain(|row| keys.contains(&format!("{}:{}", row.copy.host, row.copy.path)));
    Ok(rows)
}

/// Current readings at these `host:path` keys, with their custody evidence.
pub async fn copies_at(conn: &mut Conn, keys: &[String]) -> Result<Vec<CopyReading>> {
    Ok(FileCopy::current(readings_at(conn, keys).await?))
}

/// Live copies of these bytes anywhere, present ones first.
pub async fn copies_of(conn: &mut Conn, content: &str) -> Result<Vec<FileCopy>> {
    let keys: Vec<_> = copy_readings(conn, CopyField::Content, &[content.to_owned()])
        .await?
        .into_iter()
        .map(|row| format!("{}:{}", row.copy.host, row.copy.path))
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    Ok(FileCopy::holding(
        readings_at(conn, &keys)
            .await?
            .into_iter()
            .map(|row| row.copy),
        content,
    ))
}

/// The current revision of an item, withdrawn or not.
pub async fn item(conn: &mut Conn, item: &str) -> Result<Option<Item>> {
    let rows = if privacy::is_transformed_text(item) {
        // A rule may rewrite the item ID itself. The returned value then
        // cannot identify the original derivation key.
        payloads::live_where(conn, ITEM, &["item"], &[item.to_owned()], RecordStates::Any).await?
    } else {
        let mut rows =
            payloads::live_derived(conn, Item::DERIVATION, &serde_json::Value::from(item), ITEM)
                .await?;
        rows.retain(|payload| {
            payload.get("item").and_then(serde_json::Value::as_str) == Some(item)
        });
        rows
    };
    Ok(decode(ITEM, rows)?.into_iter().next())
}

/// Live, present items holding these bytes.
pub async fn items_with(conn: &mut Conn, content: &str) -> Result<Vec<Item>> {
    let rows = payloads::live_where(
        conn,
        ITEM,
        &["content"],
        &[content.to_owned()],
        RecordStates::Present,
    )
    .await?;
    decode(ITEM, rows)
}

/// Visible content transitions of an item, oldest first.
pub async fn revisions(conn: &mut Conn, item: &str) -> Result<Vec<Item>> {
    let Some(current) = self::item(conn, item).await? else {
        return Ok(Vec::new());
    };
    let copies: Vec<FileCopy> = about(conn, COPY, &["item"], item).await?;
    Ok(revision_history(current, copies))
}

fn revision_history(current: Item, mut copies: Vec<FileCopy>) -> Vec<Item> {
    copies.sort_by(|a, b| (a.part_index, &a.path).cmp(&(b.part_index, &b.path)));
    let mut previous = None;
    let mut all = Vec::new();
    for copy in copies.into_iter().filter(|copy| copy.vanished_at.is_none()) {
        if previous.as_ref() == Some(&copy.content) {
            continue;
        }
        let revision = Item {
            revision: copy.content.clone(),
            replaces: previous,
            content: copy.content.clone(),
            media_type: copy.media_type,
            at: copy.scanned_at,
            ..current.clone()
        };
        previous = Some(copy.content);
        all.push(revision);
    }
    all
}

async fn about<T: DeserializeOwned>(
    conn: &mut Conn,
    kind: &'static str,
    field: &[&str],
    item: &str,
) -> Result<Vec<T>> {
    let rows =
        payloads::live_where(conn, kind, field, &[item.to_owned()], RecordStates::Any).await?;
    decode(kind, rows)
}

/// Live renditions of an item (any state).
pub async fn renditions(conn: &mut Conn, item: &str) -> Result<Vec<Rendition>> {
    about(conn, "library.rendition", &["item"], item).await
}

/// Views of an item.
pub async fn views(conn: &mut Conn, item: &str) -> Result<Vec<View>> {
    about(conn, "library.view", &["target", "item"], item).await
}

#[cfg(test)]
mod tests;
