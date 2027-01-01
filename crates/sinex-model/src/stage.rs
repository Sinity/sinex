//! A stage's inventory, accounting and report, shared by planning and every output surface.
use crate::{Accounting, MaterialId, OperationId, lifecycle::OperationResult};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::PathBuf};
/// The container a file is, from its first bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Container {
    Stateless,
    Gzip,
    Zip,
    Tar,
    TarGzip,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "as", rename_all = "snake_case")]
pub enum FileReading {
    /// Read by these formats' bindings.
    Parsed { formats: Vec<String> },
    /// Stored as received with no parser. `candidates` names the formats that
    /// recognised it, or would each read a member of it, when more than one
    /// did.
    Unparsed { candidates: Vec<String> },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InventoryMember {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(flatten)]
    pub outcome: Outcome,
}

/// What became of one member. Every member is in exactly one of these.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
// The operations log stores inventories with this tag name.
#[serde(tag = "disposition", rename_all = "snake_case")]
pub enum Outcome {
    /// Read by these sources' bindings.
    Read { sources: Vec<String> },
    /// The binding meant to read it failed; its bytes stay stored.
    Failed {
        sources: Vec<String>,
        reason: String,
    },
    /// Kept in the stored original and read by nothing. `candidates` names
    /// the formats whose sources would each read it, when several would.
    StoredNotInterpreted { candidates: Vec<String> },
}

/// How far one product of one staged file has been read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProductState {
    #[default]
    Queued,
    Read,
    Failed,
}

/// One product (a source) of one staged file, as reading goes.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Product {
    pub state: ProductState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// What kind of error it was, for a reader the text is withheld from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    pub accounting: Accounting,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Report {
    pub operation: OperationId,
    pub result: Option<OperationResult>,
    pub inventory: Inventory,
    pub counts: Option<Counts>,
    #[serde(default)]
    pub sources: BTreeMap<String, SourceTotals>,
    #[serde(default)]
    pub failures: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Inventory {
    pub files: Vec<File>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct File {
    pub path: PathBuf,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub container: Option<Container>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    pub reading: FileReading,
    pub members: Vec<InventoryMember>,
    pub products: BTreeMap<String, Product>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub material: Option<MaterialId>,
}
impl File {
    /// An unparsed file is complete only once its material is committed.
    pub fn finished(&self) -> bool {
        match self.reading {
            FileReading::Unparsed { .. } => self.material.is_some(),
            FileReading::Parsed { .. } => {
                !self.products.is_empty()
                    && self
                        .products
                        .values()
                        .all(|product| product.state == ProductState::Read)
            }
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counts {
    pub files: usize,
    pub stored_without_parser: usize,
    pub accounting: Accounting,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SourceTotals {
    pub polls: usize,
    pub files_stored: u64,
    pub pass_decoded_bytes: u64,
    pub pass_record_bytes: u64,
    pub materials: usize,
    pub material_bytes: usize,
    pub batches: usize,
    pub accounting: Accounting,
    pub dirty_keys: usize,
    pub wall_s: f64,
    pub admission_s: f64,
    pub poll_s: f64,
    pub parse_s: f64,
    pub queue_s: f64,
    pub service_s: f64,
    pub admission_readings_per_s: f64,
    pub readings_per_s: f64,
    pub mb_per_s: f64,
}

/// Saved progress, including accounting committed with each binding's cursor.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SavedProgress {
    #[serde(flatten)]
    pub inventory: Inventory,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub checkpoints: BTreeMap<String, Checkpoint>,
}
impl From<Inventory> for SavedProgress {
    fn from(inventory: Inventory) -> Self {
        Self {
            inventory,
            checkpoints: BTreeMap::new(),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub accounting: Accounting,
}

/// What a caller without the `guarded` grant reads in place of an error.
pub const WITHHELD: &str = "withheld; the guarded grant shows the text";

/// Take the texts about unread input out of a stage: errors, and the first
/// failure each of `totals` keeps. They can quote the input, which has no
/// class to judge them by. States, counts and categories stay.
pub fn withhold_errors<'a>(
    inventory: &'a mut Inventory,
    failures: &'a mut [String],
    totals: impl Iterator<Item = &'a mut Accounting>,
) {
    let hide = |accounting: &mut Accounting| {
        accounting.first_failure = accounting.first_failure.take().map(|_| WITHHELD.into());
    };
    totals.for_each(hide);
    for text in failures {
        *text = WITHHELD.into();
    }
    for file in &mut inventory.files {
        for member in &mut file.members {
            if let Outcome::Failed { reason, .. } = &mut member.outcome {
                *reason = WITHHELD.into();
            }
        }
        for product in file.products.values_mut() {
            hide(&mut product.accounting);
            product.error = product.error.take().map(|_| WITHHELD.into());
        }
    }
}

impl Report {
    pub fn withhold_errors(&mut self) {
        let sources = self
            .sources
            .values_mut()
            .map(|source| &mut source.accounting);
        let counts = self.counts.iter_mut().map(|counts| &mut counts.accounting);
        withhold_errors(
            &mut self.inventory,
            &mut self.failures,
            sources.chain(counts),
        );
    }
}

/// The stage list returned by the daemon.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Reports {
    pub stages: Vec<Report>,
}
