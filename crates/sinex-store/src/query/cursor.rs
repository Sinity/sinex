//! Query read positions and declaration availability around shared sealed cursors.
use super::*;
use query_language::{
    cursor::{CursorSeal, OrderPosition},
    identity::QueryId,
};
use std::collections::BTreeMap;

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Availability {
    pub tombstoned: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<MetadataPosition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub search_text: Option<crate::read_models::ProjectionPosition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub embeddings: Option<crate::read_models::ProjectionPosition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub graph: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MetadataPosition {
    pub version: MetadataVersion,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retained: Option<String>,
}

/// For an accepted population the displayed values determine continuity.
/// The version only tells us when we need to recompute them.
impl PartialEq for MetadataPosition {
    fn eq(&self, other: &Self) -> bool {
        match (&self.retained, &other.retained) {
            (None, None) => self.version == other.version,
            (left, right) => left == right,
        }
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MetadataVersion {
    pub epoch: i64,
    pub head: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub binding_sources: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coverage_version: Option<i64>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Metadata {
    declarations: Vec<(sinex_model::KindRef, String)>,
    bound: String,
    seq: i64,
    total: i64,
    key_types: Vec<String>,
    availability: Availability,
}
pub(super) struct Cursor {
    pub declarations: Vec<(sinex_model::KindRef, String)>,
    bound: String,
    pub seq: i64,
    pub total: i64,
    pub key_types: Vec<String>,
    pub after: OrderPosition,
    pub availability: Availability,
    pub ctx: Context,
}
fn invalid() -> Error {
    Error::Invalid("invalid or obsolete query cursor; start the query again".into())
}
impl Cursor {
    pub(super) fn decode_authenticated(
        authenticated: query_language::cursor::AuthenticatedCursor,
        query_id: QueryId,
        ctx: &Context,
    ) -> Result<Self> {
        let c = continuation::bind_authenticated(authenticated, query_id, ctx)?;
        let m: Metadata =
            serde_json::from_str(c.context.versions.get("sinex.query").ok_or_else(invalid)?)
                .map_err(|_| invalid())?;
        if m.seq < 0
            || m.total < 0
            || m.bound.len() != 64
            || m.key_types.len() != c.after.values.len()
        {
            return Err(invalid());
        }
        Ok(Self {
            declarations: m.declarations,
            bound: m.bound,
            seq: m.seq,
            total: m.total,
            key_types: m.key_types,
            after: c.after,
            availability: m.availability,
            ctx: Context::new(c.context.clock.now, ctx.zone.clone(), ctx.day_start),
        })
    }
    pub(super) fn check_question(&self, bound: &str) -> Result<()> {
        if self.bound != bound {
            return Err(Error::Invalid(
                "query cursor belongs to a different question or caller context".into(),
            ));
        }
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn encode(
        seal: &CursorSeal,
        query_id: QueryId,
        bound: &str,
        ctx: &Context,
        seq: i64,
        total: i64,
        key_types: Vec<String>,
        after: OrderPosition,
        availability: Availability,
    ) -> Result<String> {
        let m = Metadata {
            declarations: ctx
                .catalog
                .as_ref()
                .map(|c| c.declarations.clone())
                .unwrap_or_default(),
            bound: bound.into(),
            seq,
            total,
            key_types,
            availability,
        };
        continuation::encode(
            seal,
            query_id,
            ctx,
            BTreeMap::from([("events".into(), seq.to_string())]),
            BTreeMap::from([(
                "sinex.query".into(),
                serde_json::to_string(&m).map_err(|_| invalid())?,
            )]),
            after,
        )
    }
}
pub(super) fn question_identity(
    identity: Json,
    programmatic: Option<String>,
    definitions: Option<&Json>,
    ctx: &Context,
    scope: &(String, String),
) -> Result<String> {
    digest(&serde_json::json!([
        // A prior compiler could count different rows under a folded prefix.
        "sinex.query.v3",
        identity,
        programmatic,
        definitions,
        ctx.now.to_string(),
        ctx.zone_name(),
        ctx.day_start.to_string(),
        scope
    ]))
}
pub(super) fn digest(value: &Json) -> Result<String> {
    Ok(
        blake3::hash(&serde_json::to_vec(value).map_err(|_| invalid())?)
            .to_hex()
            .to_string(),
    )
}
