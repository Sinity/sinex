//! Source declarations the operator installs with Sinex. Transport credentials
//! decide who may use them; a source label in an event payload grants nothing.
use crate::{KindDeclaration, SourceRef};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceDeclaration {
    pub source: SourceRef,
    pub family: String,
    /// Full immutable emitted declarations bind both version and schema.
    pub kinds: Vec<KindDeclaration>,
}

impl SourceDeclaration {
    /// Immutable evidence attached to recorded materials and events.
    pub fn fingerprint(&self) -> String {
        self.clone().sorted_hash()
    }

    /// Compare a proposed source with its installed contract without
    /// replacing the exact declaration that attests older observations.
    pub fn contract_hash(&self) -> String {
        let mut contract = self.clone();
        for (kind, original) in contract.kinds.iter_mut().zip(&self.kinds) {
            kind.strip_prose(original);
        }
        contract.sorted_hash()
    }

    fn sorted_hash(mut self) -> String {
        self.kinds.sort_by(|a, b| a.kind.cmp(&b.kind));
        let canonical =
            canonical_json::canonical_json(&self).expect("source declarations serialize");
        blake3::hash(&canonical).to_hex().to_string()
    }

    pub fn allows(&self, kind: &crate::KindRef, hash: &str) -> bool {
        self.kinds
            .iter()
            .any(|decl| &decl.kind == kind && decl.definition_hash() == hash)
    }
}

/// A snapshot catalog the operator installs: the kind definitions, by hash, a
/// consumer's snapshot reads, independently of any credential's write grant.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotCatalog {
    pub name: String,
    pub version: u32,
    pub kinds: Vec<KindDeclaration>,
}

impl SnapshotCatalog {
    pub fn fingerprint(&self) -> String {
        let mut normalized = self.clone();
        normalized.kinds.sort_by(|a, b| a.kind.cmp(&b.kind));
        let canonical =
            canonical_json::canonical_json(&normalized).expect("snapshot catalogs serialize");
        blake3::hash(&canonical).to_hex().to_string()
    }
}

/// The current assessment of a source, in attention order. Window coverage
/// and discovery availability are separate facts.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, crate::DbCheck,
)]
#[serde(rename_all = "snake_case")]
pub enum SourceState {
    Stalled,
    Waiting,
    Unavailable,
    Capturing,
    Quiet,
    Excluded,
}

#[cfg(test)]
mod tests;

/// When a source should have something, so a quiet source can be told from a
/// dead one. Declared per source as a fact about its provider, never per host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Expectation {
    /// Records arrive as they happen; a source with no new record for longer
    /// than `silent_after` is suspicious.
    Continuous { silent_after: Duration },
    /// Sinex reads the input on a schedule and a read may find nothing new;
    /// a source not read for longer than `every` is suspicious.
    Cadence { every: Duration },
    /// Records arrive in exports the operator takes. An export covers its
    /// period and is never late; only its age is shown.
    Export,
    /// Records exist only when the operator or an agent makes them; silence
    /// means nothing.
    OnDemand,
}

const HOUR: u64 = 3600;
const DAY: u64 = 24 * HOUR;

impl Expectation {
    pub const fn continuous_hours(hours: u64) -> Self {
        Self::Continuous {
            silent_after: Duration::from_secs(hours * HOUR),
        }
    }

    pub const fn continuous_days(days: u64) -> Self {
        Self::Continuous {
            silent_after: Duration::from_secs(days * DAY),
        }
    }

    pub const fn cadence_hours(hours: u64) -> Self {
        Self::Cadence {
            every: Duration::from_secs(hours * HOUR),
        }
    }

    pub const fn cadence_days(days: u64) -> Self {
        Self::Cadence {
            every: Duration::from_secs(days * DAY),
        }
    }

    /// The silence after which a continuous source is suspicious.
    pub fn silent_after(self) -> Option<Duration> {
        match self {
            Expectation::Continuous { silent_after } => Some(silent_after),
            _ => None,
        }
    }

    /// The longest time a source read on a schedule may go unread.
    pub fn every(self) -> Option<Duration> {
        match self {
            Expectation::Cadence { every } => Some(every),
            _ => None,
        }
    }

    /// Every expectation's name.
    pub const NAMES: &'static [&'static str] = &["continuous", "cadence", "export", "on_demand"];

    /// The expectation's name in the catalog, the registry and status.
    pub fn name(self) -> &'static str {
        match self {
            Expectation::Continuous { .. } => "continuous",
            Expectation::Cadence { .. } => "cadence",
            Expectation::Export => "export",
            Expectation::OnDemand => "on_demand",
        }
    }
}

/// A whole number of days, for `expires_after`.
pub const fn days(days: u64) -> Duration {
    Duration::from_secs(days * DAY)
}
