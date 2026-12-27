//! Query read positions and declaration availability around shared sealed cursors.
use super::*;
use query_language::{
    cursor::{CursorSeal, OrderPosition},
    identity::QueryId,
};
use sinex_model::KindRef;
use sinex_query::QueryCatalog;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Availability {
    pub tombstoned: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<MetadataPosition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub search_text: Option<crate::read_models::ReadModelPosition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub embeddings: Option<crate::read_models::ReadModelPosition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub graph: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MetadataPosition {
    pub version: MetadataVersion,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub answer: Option<String>,
}

/// For an accepted question the complete ordered answer determines continuity.
/// The version tells us when to recompute its digest.
impl PartialEq for MetadataPosition {
    fn eq(&self, other: &Self) -> bool {
        match (&self.answer, &other.answer) {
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

/// The seal covers both the membership delta and the identity of the entire
/// set. A different executable must never silently change what a delta means.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Declarations {
    digest: String,
    delta: Vec<KindRef>,
}

impl Declarations {
    fn digest(catalog: &QueryCatalog) -> String {
        // Each fixed-width hash already covers its kind name and version.
        let mut hash = blake3::Hasher::new();
        for (_, definition) in &catalog.declarations {
            hash.update(definition.as_bytes());
        }
        hash.finalize().to_hex().to_string()
    }

    // Symmetric difference expresses additions and omissions. Applying
    // it to the bundle a second time recovers the selected keys.
    fn difference<'a>(keys: impl Iterator<Item = &'a KindRef>) -> Vec<KindRef> {
        let bundled = sinex_model::event_types::definitions()
            .keys()
            .copied()
            .collect::<BTreeSet<_>>();
        bundled
            .symmetric_difference(&keys.collect())
            .map(|kind| (*kind).clone())
            .collect()
    }

    fn new(catalog: &QueryCatalog) -> Self {
        let delta = if catalog.declarations == QueryCatalog::bundled().declarations {
            Vec::new()
        } else {
            Self::difference(catalog.declarations.iter().map(|(kind, _)| kind))
        };
        Self {
            digest: Self::digest(catalog),
            delta,
        }
    }

    pub(super) fn references(&self) -> Vec<KindRef> {
        if self.delta.is_empty() {
            return sinex_model::event_types::definitions()
                .keys()
                .copied()
                .cloned()
                .collect();
        }
        Self::difference(self.delta.iter())
    }

    pub(super) fn check(&self, catalog: &QueryCatalog) -> Result<()> {
        if self.digest != Self::digest(catalog) {
            return Err(Error::StaleCursor);
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Metadata {
    declarations: Declarations,
    bound: String,
    seq: i64,
    total: Total,
    key_types: Vec<String>,
    availability: Availability,
}
// Earlier cursors put raw JSONB values in the boundary, losing SQL NULL and
// potentially numeric precision before they could be compared again; v2
// cursors sealed an exact total for every answer.
const METADATA_KEY: &str = "sinex.query.v3";

/// What a page knows about the size of its answer. An exact total is counted
/// only when the caller asks for it; otherwise it is a lower bound that grows
/// as pages are read and becomes exact on the last page.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Total {
    pub value: i64,
    pub exact: bool,
    /// Rows delivered by this page and the pages before it.
    pub seen: i64,
}

pub(super) struct Cursor {
    bound: String,
    pub seq: i64,
    pub total: Total,
    pub key_types: Vec<String>,
    pub after: OrderPosition,
    pub availability: Availability,
}
fn invalid() -> Error {
    Error::Invalid("invalid or obsolete query cursor; start the query again".into())
}
pub(super) struct Pending {
    authenticated: query_language::cursor::AuthenticatedCursor,
    metadata: Metadata,
}
impl Pending {
    pub(super) fn authenticate(seal: &CursorSeal, raw: &str) -> Result<Self> {
        let authenticated = continuation::authenticate(seal, raw)?;
        let versions = &authenticated.context().versions;
        let metadata = versions.get(METADATA_KEY).ok_or_else(|| {
            if versions.contains_key("sinex.query") || versions.contains_key("sinex.query.v2") {
                Error::StaleCursor
            } else {
                invalid()
            }
        })?;
        // A cursor is opaque. A decoding diagnostic can quote its private metadata.
        let Ok(metadata) = serde_json::from_str(metadata) else {
            return Err(invalid());
        };
        Ok(Self {
            authenticated,
            metadata,
        })
    }

    pub(super) fn declarations(&self) -> &Declarations {
        &self.metadata.declarations
    }

    pub(super) fn bind(self, query_id: QueryId, ctx: &mut Context) -> Result<Cursor> {
        let c = continuation::bind_authenticated(self.authenticated, query_id, ctx)?;
        let m = self.metadata;
        ctx.now = c.context.clock.now;
        if m.seq < 0
            || m.total.value < 0
            || m.total.seen < 0
            || m.total.seen > m.total.value
            || m.bound.len() != 64
            || m.key_types.len() != c.after.values.len()
        {
            return Err(invalid());
        }
        Ok(Cursor {
            bound: m.bound,
            seq: m.seq,
            total: m.total,
            key_types: m.key_types,
            after: c.after,
            availability: m.availability,
        })
    }
}
impl Cursor {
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
        total: Total,
        key_types: Vec<String>,
        after: OrderPosition,
        availability: Availability,
    ) -> Result<String> {
        let m = Metadata {
            declarations: Declarations::new(
                ctx.catalog
                    .as_ref()
                    .expect("page has a declaration snapshot"),
            ),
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
                METADATA_KEY.into(),
                serde_json::to_string(&m).map_err(|error| {
                    Error::Invalid(format!("cannot encode query cursor: {error}"))
                })?,
            )]),
            after,
        )
    }
}
pub(super) fn question_identity(
    identity: query_language::depth::NormalForm,
    programmatic: Option<String>,
    definitions: Option<&Json>,
    ctx: &Context,
    scope: &(String, String),
) -> Result<String> {
    canonical_json::canonical_hash(
        "sinex-query-digest",
        &(
            // A prior compiler could count different rows under a folded prefix.
            "sinex.query.v3",
            identity,
            programmatic,
            definitions.map(query_language::depth::json::Deep),
            ctx.now.to_string(),
            ctx.zone_name(),
            ctx.day_start.to_string(),
            scope,
        ),
    )
    .map(|hash| hash.to_hex().to_string())
    .map_err(|error| Error::Invalid(format!("cannot hash query: {error}")))
}
pub(super) fn digest(value: &Json) -> Result<String> {
    Ok(canonical_json::canonical_hash("sinex-query-digest", value)
        .map_err(|error| Error::Invalid(format!("cannot hash query: {error}")))?
        .to_hex()
        .to_string())
}
