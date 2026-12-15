//! Dirty keys that wait for a running operation.
//!
//! A lifecycle operation moves its readings in several transactions, and a
//! version switch archives a derivation's previous outputs in several. The
//! keys such a transaction dirties are computed once the operation ends, not
//! between its transactions. Which positions wait is known only while the
//! operation runs, so the writer keeps them in memory: a stopped daemon leaves
//! plain dirty rows, and the next start computes them. An abandoned lifecycle
//! operation is not resumed, so a durable hold would block its keys forever.
//!
//! The keys of a derivation whose switch is unfinished wait too. That hold is
//! read from `core.operations` by [`crate::derivations::dirty`], because a
//! switch is resumed after a restart and must stay held until it ends.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

/// The holds of one writer, shared with the derivation runner that reads
/// them. An admission transaction applies its changes around its commit.
#[derive(Clone, Default)]
pub struct HeldKeys(Arc<Mutex<HashMap<Uuid, Held>>>);

#[derive(Default)]
struct Held {
    positions: Vec<i64>,
}

/// What a transaction changes about the holds once it commits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum HoldChange {
    /// The keys dirtied at `position` wait for `operation`.
    Hold { operation: Uuid, position: i64 },
    /// `operation` ended or stopped; what it held is computed.
    Release { operation: Uuid },
}

/// The holds at one moment.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Holds {
    /// Commit positions whose dirty keys wait.
    pub positions: Vec<i64>,
}

impl HeldKeys {
    pub fn now(&self) -> Holds {
        let held = self.0.lock().expect("held keys");
        let mut holds = Holds::default();
        for operation in held.values() {
            holds.positions.extend(&operation.positions);
        }
        holds
    }

    /// Release what `operation` held after its driver stopped without ending
    /// it: its positions' keys are computed now, as after a restart. Run by
    /// the writer after any batch the driver had already queued.
    pub fn release(&self, operation: Uuid) {
        self.0.lock().expect("held keys").remove(&operation);
    }

    /// Before the commit, so the hold is visible no later than the rows.
    pub(crate) fn before_commit(&self, changes: &[HoldChange]) {
        let mut held = self.0.lock().expect("held keys");
        for change in changes {
            if let HoldChange::Hold {
                operation,
                position,
            } = change
            {
                held.entry(*operation)
                    .or_default()
                    .positions
                    .push(*position);
            }
        }
    }

    /// After a commit that failed: its position holds nothing, and the next
    /// transaction is given the same one.
    pub(crate) fn not_committed(&self, changes: &[HoldChange]) {
        let mut held = self.0.lock().expect("held keys");
        for change in changes {
            if let HoldChange::Hold {
                operation,
                position,
            } = change
                && let Some(entry) = held.get_mut(operation)
            {
                entry.positions.retain(|held| held != position);
                if entry.positions.is_empty() {
                    held.remove(operation);
                }
            }
        }
    }

    pub(crate) fn after_commit(&self, changes: &[HoldChange]) {
        let mut held = self.0.lock().expect("held keys");
        for change in changes {
            if let HoldChange::Release { operation } = change {
                held.remove(operation);
            }
        }
    }
}
