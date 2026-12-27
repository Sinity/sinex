//! Authentication and read-context binding shared by every paged Sinex surface.
//!
//! A page reads its registry definitions in the answer's snapshot and checks
//! each body against its stored hash; an exact match with the executable's
//! declarations shares its prepared vocabulary. A sealed cursor carries a
//! digest of the ordered definition hashes and the kind versions added to or
//! omitted from the executable's set; the reader authenticates it before
//! parsing, reopens those versions and checks the digest. For paged
//! selections over mutable metadata the reader seals a digest of the ordered
//! answer, hidden seek keys included, and recomputes it at the original event
//! position when metadata changes. A first page fetches one extra row to
//! detect continuation.
use super::*;
pub use query_language::cursor::OrderPosition as Position;
pub use query_language::cursor::{Direction, compare_positions};
use query_language::depth::{NormalForm, json::Deep};
use query_language::{
    cursor::{Continuation, CursorContext, CursorSeal, OrderPosition, SealedCursor},
    identity::QueryId,
};
use std::collections::BTreeMap;

pub async fn seal_key(conn: &mut PgConnection) -> Result<CursorSeal> {
    let key: Vec<u8> = sqlx::query_scalar("SELECT secret FROM core.query_cursor_key WHERE id")
        .fetch_one(conn)
        .await?;
    Ok(CursorSeal::new(key.try_into().map_err(
        |bytes: Vec<u8>| {
            Error::Invalid(format!(
                "invalid query cursor key (got {} bytes)",
                bytes.len()
            ))
        },
    )?))
}
pub fn identity(surface: &str, question: &Json, grants: &str) -> Result<QueryId> {
    let bytes = serde_json::to_vec(&(surface, Deep(question), grants))
        .map_err(|e| Error::Invalid(e.to_string()))?;
    Ok(QueryId(*blake3::hash(&bytes).as_bytes()))
}
pub(super) fn query_input(
    text: &str,
    ctx: &Context,
) -> Result<(sinex_model::query_definition::Template, NormalForm)> {
    use sinex_model::query_definition::Template;
    if sinex_query::template::is_command(text) {
        let operation = sinex_query::template::parse(text, ctx)?;
        let identity = sinex_query::template::identity(&operation)?;
        return Ok((operation, NormalForm(identity)));
    }
    let catalog = sinex_query::syntax::catalog(ctx);
    let parsed = sinex_query::syntax::parse_in(text, catalog)?;
    let identity = query_language::identity::normal_form(&parsed, catalog)
        .map_err(|e| Error::Invalid(e.to_string()))?;
    Ok((Template::query(parsed), NormalForm(identity)))
}
pub fn open(
    seal: &CursorSeal,
    raw: &str,
    query_id: QueryId,
    ctx: &Context,
) -> Result<Continuation> {
    bind_authenticated(authenticate(seal, raw)?, query_id, ctx)
}

pub fn authenticate(
    seal: &CursorSeal,
    raw: &str,
) -> Result<query_language::cursor::AuthenticatedCursor> {
    seal.authenticate(&SealedCursor::from_wire(raw))
        .map_err(|error| Error::Invalid(error.to_string()))
}

pub fn bind_authenticated(
    authenticated: query_language::cursor::AuthenticatedCursor,
    query_id: QueryId,
    ctx: &Context,
) -> Result<Continuation> {
    authenticated
        .bind(
            query_id,
            |name| {
                if ctx.zone.iana_name() == Some(name) {
                    Ok(ctx.zone.clone())
                } else {
                    Err(query_language::Error::new(
                        query_language::ErrorKind::StaleCursor,
                        "cursor zone changed",
                        0,
                    ))
                }
            },
            |saved| saved.clock.day.start() == ctx.day_start && saved.clock.now <= ctx.now,
        )
        .map_err(|error| match error.kind {
            query_language::ErrorKind::StaleCursor => Error::StaleCursor,
            _ => Error::Invalid(error.to_string()),
        })
}
pub fn encode(
    seal: &CursorSeal,
    query_id: QueryId,
    ctx: &Context,
    positions: BTreeMap<String, String>,
    versions: BTreeMap<String, String>,
    after: OrderPosition,
) -> Result<String> {
    let context = CursorContext {
        query: query_id,
        clock: ctx.clock()?,
        resolved_times: vec![],
        random_seed: 0,
        read_positions: positions,
        versions,
    };
    seal.seal(&Continuation { context, after })
        .map(|cursor| cursor.as_str().to_owned())
        .map_err(|e| Error::Invalid(e.to_string()))
}

#[cfg(test)]
mod tests;
