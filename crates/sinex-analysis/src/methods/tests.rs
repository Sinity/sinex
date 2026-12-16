//! Fixtures shared by the method tests.
use super::*;

pub(crate) fn observed(units: &[f64]) -> Vec<Point> {
    units
        .iter()
        .enumerate()
        .map(|(i, &v)| Point {
            unit: format!("u{i}"),
            cell: Cell::Observed { value: v },
        })
        .collect()
}
