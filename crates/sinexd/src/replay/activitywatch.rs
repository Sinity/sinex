//! A stored ActivityWatch sequence includes the full-pass deletion lines
//! the SQLite driver excluded from parsing. Replay applies them at their
//! original position, using the same record-location removal as acquisition.
use super::{Scope, Stored};
use crate::{Error, Result};
use serde::Deserialize;
use sinex_model::event_types::desktop::WindowSpan;
use sinex_model::{Event, EventPayload, RecordLocation};
use sinex_source_core::drain::{RecordBytes, RecordRead};
use sinex_sources::sources::activitywatch::SPEC;
use sqlx::PgConnection;
use std::collections::{BTreeSet, HashMap};
use uuid::Uuid;

pub(super) fn material(stored: &Stored) -> bool {
    stored.parser.as_deref() == Some(SPEC.parser)
}

pub(crate) async fn has_legacy_windows(conn: &mut PgConnection, binding: &str) -> Result<bool> {
    Ok(sinex_store::bindings::has_live_reading_before_kind(
        conn,
        binding,
        SPEC.name,
        &WindowSpan::declaration().kind,
    )
    .await?)
}

pub(super) async fn prepare(
    conn: &mut PgConnection,
    sequence: &[&Stored],
    selected: &BTreeSet<Uuid>,
    scope: &Scope,
) -> Result<bool> {
    if !sequence.iter().any(|stored| material(stored)) {
        return Ok(false);
    }
    let first = sequence[0];
    let legacy = if material(first)
        && sequence.iter().any(|stored| {
            stored.parser_version.is_some_and(|version| {
                u32::try_from(version).is_ok_and(|version| version < SPEC.parser_version)
            })
        }) {
        match &first.binding {
            Some(binding) => has_legacy_windows(conn, binding).await?,
            None => true,
        }
    } else {
        false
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
    let generation = first.manifest.detail("database_generation").as_str();
    if first.previous.is_some()
        || first.part_index != 0
        || generation.is_none()
        || sequence.iter().any(|stored| {
            stored.status != "live"
                || !material(stored)
                || stored.manifest.detail("database_generation").as_str() != generation
        })
        || sequence.windows(2).any(|parts| {
            parts[1].previous != Some(parts[0].id) || parts[1].part_index != parts[0].part_index + 1
        })
    {
        return Err(Error::refused(
            "ActivityWatch replay requires a complete retained database generation",
        ));
    }
    Ok(true)
}

#[derive(Default)]
pub(super) struct Rows(HashMap<i64, RecordLocation>);

impl Rows {
    pub(super) fn remember(&mut self, location: RecordLocation, events: &[Event]) {
        if let Some(row) = events
            .iter()
            .find_map(|event| event.payload["row"].as_i64())
        {
            self.0.insert(row, location);
        }
    }

    pub(super) fn remove(&mut self, rowids: Vec<i64>) -> Vec<RecordLocation> {
        rowids
            .into_iter()
            .filter_map(|row| self.0.remove(&row))
            .collect()
    }
}

#[derive(Deserialize)]
struct Marker {
    #[serde(rename = "_full_pass")]
    pass: FullPass,
}

#[derive(Deserialize)]
struct FullPass {
    missing_rowids: Vec<i64>,
}

pub(super) fn removals(
    material: &Stored,
    body: &dyn RecordRead,
    admitted: Option<u64>,
) -> Result<Vec<i64>> {
    let Some(records) = material.manifest.records.as_deref() else {
        return Ok(Vec::new());
    };
    let start = records.last().map_or(0, |&(_, end)| end);
    let end = usize::try_from(body.length())
        .map_err(|_| Error::internal("ActivityWatch part exceeds addressable size"))?;
    if start == end || admitted.is_some_and(|through| through < end as u64) {
        return Ok(Vec::new());
    }
    let bytes = RecordBytes::Reader(body);
    let reader = bytes.reader(start, end)?;
    let marker: Marker = serde_json::from_reader(std::io::BufReader::new(reader))?;
    Ok(marker.pass.missing_rowids)
}
