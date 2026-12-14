//! ActivityWatch bindings that still hold window readings of an earlier kind
//! version are only consistent again after a complete binding replay.
use super::{Scope, Stored};
use crate::{Error, Result};
use sinex_model::EventPayload;
use sinex_model::event_types::desktop::WindowSpan;
use sinex_sources::sources::activitywatch::SPEC;
use sqlx::PgConnection;
use std::collections::BTreeSet;
use uuid::Uuid;

pub(crate) async fn has_legacy_windows(conn: &mut PgConnection, binding: &str) -> Result<bool> {
    Ok(sinex_store::bindings::has_live_reading_before_kind(
        conn,
        binding,
        SPEC.name,
        &WindowSpan::declaration().kind,
    )
    .await?)
}

/// Refuse a partial replay of a sequence read by an earlier parser version
/// while the binding still has legacy windows.
pub(super) async fn refuse_partial_legacy(
    conn: &mut PgConnection,
    sequence: &[&Stored],
    selected: &BTreeSet<Uuid>,
    scope: &Scope,
) -> Result<()> {
    let first = sequence[0];
    if first.parser.as_deref() != Some(SPEC.parser)
        || !sequence.iter().any(|stored| {
            stored.parser_version.is_some_and(|version| {
                u32::try_from(version).is_ok_and(|version| version < SPEC.parser_version)
            })
        })
    {
        return Ok(());
    }
    let legacy = match &first.binding {
        Some(binding) => has_legacy_windows(conn, binding).await?,
        None => true,
    };
    if legacy
        && (scope.binding.is_none()
            || scope.event_types.is_some()
            || scope.from.is_some()
            || scope.until.is_some()
            || sequence.iter().any(|stored| !selected.contains(&stored.id)))
    {
        return Err(Error::refused(
            "legacy ActivityWatch windows require a complete binding replay",
        ));
    }
    Ok(())
}
