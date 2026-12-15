//! File-backed inserts write private lanes. Only the statement owner can publish them.
use brew_common::{Error, Memory, Reservation, Result};
use brew_logical_planner::InsertTarget;
use brew_storage::{KeySpec, key_set::Seen, persisted::PersistedStreamWriter};
use brew_vector::{Chunk, Form};
use std::sync::{Arc, Mutex};

#[derive(Debug)]
pub(super) struct Native {
    pub stream: Arc<dyn PersistedStreamWriter>,
    keys: Vec<KeySpec>,
    seen: Mutex<(Vec<Seen>, Reservation)>,
}

impl Native {
    pub(super) fn new(
        stream: Arc<dyn PersistedStreamWriter>,
        keys: Vec<KeySpec>,
        memory: &Memory,
    ) -> Self {
        let seen =
            Mutex::new((keys.iter().map(|_| Seen::default()).collect(), memory.reservation()));
        Self { stream, keys, seen }
    }
    pub(super) fn check(&self, target: &InsertTarget, chunk: &Chunk) -> Result<()> {
        for (at, field) in target.fields.iter().enumerate().filter(|(_, f)| f.not_null) {
            let vector = chunk.column(at)?;
            let null = match vector.form() {
                Form::Dictionary | Form::Rle => (0..vector.len()).any(|row| vector.is_null_at(row)),
                _ => vector.validity().has_nulls(vector.len()),
            };
            if null {
                let row = (0..vector.len()).find(|&row| vector.is_null_at(row)).unwrap_or(0);
                let row = brew_storage::row_of(chunk, row)?;
                return Err(brew_catalog::null_in(&target.name, &field.name, &row));
            }
        }
        // Retain just the keys. Detect the duplicate while its row is still available,
        // so reporting it never requires evaluating an input expression a second time.
        if !self.keys.is_empty() {
            let mut seen = self.seen.lock().map_err(|_| Error::internal("poisoned insert keys"))?;
            let (sets, held) = &mut *seen;
            for (keys, spec) in sets.iter_mut().zip(&self.keys) {
                keys.absorb_stream(
                    chunk,
                    (&target.name.schema, &target.name.table),
                    spec,
                    &target.fields,
                    held,
                )?;
            }
        }
        Ok(())
    }
}
