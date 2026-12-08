//! The state a write was planned on: a commit position and the scopes of
//! readings the plan read. Admission refuses the write when any reading in a
//! scope was admitted, archived or restored after that position, so a plan
//! made from a read that has since changed never commits.
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedRead {
    /// A commit position at or before the plan's first read.
    pub position: i64,
    pub scopes: Vec<Scope>,
}

/// Readings of one kind selected by the text at one payload path.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scope {
    pub kind: String,
    pub field: Vec<String>,
    pub values: Vec<String>,
    pub test: Test,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Test {
    /// The text at the path is one of the values.
    Equals,
    /// The array at the path holds any of the values.
    Contains,
}

impl PlannedRead {
    pub fn new(position: i64) -> Self {
        Self {
            position,
            scopes: Vec::new(),
        }
    }

    /// Add readings to the planned read, merging them into a scope of the same kind,
    /// path and test.
    pub fn read(&mut self, kind: &str, field: &[&str], values: &[String], test: Test) {
        if values.is_empty() {
            return;
        }
        let field: Vec<String> = field.iter().map(|part| (*part).to_owned()).collect();
        let scope = match self
            .scopes
            .iter_mut()
            .find(|scope| scope.kind == kind && scope.field == field && scope.test == test)
        {
            Some(scope) => scope,
            None => {
                self.scopes.push(Scope {
                    kind: kind.to_owned(),
                    field,
                    values: Vec::new(),
                    test,
                });
                self.scopes.last_mut().expect("just pushed")
            }
        };
        scope.values.extend(values.iter().cloned());
        scope.values.sort();
        scope.values.dedup();
    }
}
