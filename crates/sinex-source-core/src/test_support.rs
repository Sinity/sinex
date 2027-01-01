//! Helpers for reading material produced by drivers in tests.
use crate::drivers::{NewMaterial, StoredBytes};

/// Use real time in fixtures that exercise file freshness or capture intervals.
pub const NOW: crate::Clock = sinex_model::Timestamp::now;

/// The bytes a driver supplied, including framed in-memory material.
pub fn body(material: &NewMaterial) -> &[u8] {
    match &material.stored {
        Some(StoredBytes::FramedMemory(bytes)) => bytes,
        _ => &material.bytes,
    }
}

pub mod notes;
