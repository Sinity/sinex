//! Held material: the newest material a reader produced, kept in memory until
//! its final cursor is admitted, so a failed admission retries the same bytes
//! before the input is read again. Every reader that holds its material uses
//! this; what it remembers once the material is admitted stays its own.
use super::{Acquired, DriverError, NewMaterial, StoredBytes, cursor_material};
use serde_json::Value;
use sinex_model::RevisionChange;
use std::sync::Arc;

pub struct HeldMaterial {
    acquired: Acquired,
    length: usize,
    /// The cursor the material was read after.
    base: Value,
    /// The cursor once all of it is admitted.
    end: Value,
}

impl std::fmt::Debug for HeldMaterial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeldMaterial")
            .field("id", &self.material().id)
            .field("length", &self.length)
            .field("records", &self.material().records.len())
            .finish_non_exhaustive()
    }
}

fn invalid(reason: &str) -> DriverError {
    DriverError::Cursor(reason.into())
}

impl HeldMaterial {
    /// Keep `acquired`'s material, read after the cursor `base`.
    pub fn hold(mut acquired: Acquired, base: &Value) -> Result<Self, DriverError> {
        let m = acquired
            .material
            .as_mut()
            .ok_or_else(|| invalid("only a material can be held"))?;
        // Cloning a retry shares the body, even for an in-memory acquisition.
        let stored = m.stored.get_or_insert_with(|| {
            StoredBytes::FramedMemory(Arc::new(std::mem::take(&mut m.bytes)))
        });
        let length = match stored {
            StoredBytes::FramedMemory(bytes) => bytes.len(),
            StoredBytes::FramedFile(file) => file.metadata()?.len() as usize,
            StoredBytes::Blob { .. } => return Err(invalid("only framed bytes can be held")),
        };
        let end = (m.cursor_at)(length)?;
        Ok(Self {
            acquired,
            length,
            base: base.clone(),
            end,
        })
    }

    fn material(&self) -> &NewMaterial {
        self.acquired.material.as_ref().expect("held material")
    }

    /// Whether `cursor` is the material's final cursor: all of it admitted.
    pub fn admitted(&self, cursor: &Value) -> bool {
        cursor == &self.end
    }

    /// How many bytes of the material `cursor` says are admitted: none at the
    /// cursor it was read after, otherwise the `through` of a cursor this
    /// material produced.
    fn through(&self, cursor: &Value) -> Result<usize, DriverError> {
        if cursor == &self.base {
            return Ok(0);
        }
        let through = match cursor_material(cursor) {
            Some((id, Some(through))) if id == self.material().id => through as usize,
            _ => return Err(invalid("the cursor does not belong to the held material")),
        };
        if through > self.length {
            return Err(invalid("the cursor is past the held material's end"));
        }
        if self
            .material()
            .records
            .iter()
            .any(|&(start, end)| start < through && through < end)
        {
            return Err(invalid("the cursor falls inside a record"));
        }
        if cursor != &(self.material().cursor_at)(through)? {
            return Err(invalid(
                "the cursor differs from the one the held material gives there",
            ));
        }
        Ok(through)
    }

    /// The held material again, from where `cursor` says admission stopped.
    pub fn acquired(&self, cursor: &Value) -> Result<Acquired, DriverError> {
        let through = self.through(cursor)?;
        let mut acquired = self.acquired.clone();
        let m = acquired.material.as_mut().expect("held material");
        m.records.retain(|&(_, end)| end > through);
        if through != 0 {
            // Continue the revision opened by the already admitted first batch.
            acquired.observation.changed = false;
            acquired.revision = RevisionChange::Same;
            m.removed.clear();
            m.owned_files.clear();
        }
        Ok(acquired)
    }
}

#[cfg(test)]
mod tests;
