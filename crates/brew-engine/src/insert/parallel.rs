//! The engine owns publication. Workers can only produce private output.
use super::write::PendingWriter;
use crate::state::key_specs;
use brew_catalog::Key;
use brew_common::{Clustering, Error, Memory, Reservation, Result};
use brew_logical_planner::InsertTarget;
use brew_physical_planner::InsertGlobalState;
use brew_storage::{
    KeySpec,
    engine::{LocalTableWriter, TableWriter, WriteCapabilities, WriteContext, WriteWorkers},
    key_set::Seen,
    persisted::{Constraints, StreamWriteSpec},
};
use brew_vector::{Chunk, Form};
use std::path::Path;
use std::sync::{Arc, Mutex};

fn key_constraints(keys: &[Key]) -> Result<Constraints> {
    let mut stored = Constraints::default();
    for key in keys {
        let columns = key
            .columns
            .iter()
            .map(|&column| u16::try_from(column))
            .collect::<std::result::Result<Vec<u16>, _>>()
            .map_err(|_| Error::internal("a key over a column past what a file can name"))?;
        stored.keys.push((columns, key.primary));
    }
    Ok(stored)
}

/// Keep the abort guard until all producer borrows have ended and commit succeeds.
pub(crate) struct ParallelWrite {
    writer: PendingWriter,
    workers: Arc<dyn WriteWorkers>,
}

impl ParallelWrite {
    pub(super) fn bind(
        target: &InsertTarget,
        writer: Box<dyn TableWriter>,
        checks: Option<(&[Key], &Memory)>,
    ) -> Result<(Self, Arc<InsertGlobalState>)> {
        let writer = PendingWriter::Open(Some(writer));
        let mut workers = writer.workers()?;
        if let Some((keys, memory)) = checks
            && (!keys.is_empty() || target.fields.iter().any(|f| f.not_null))
        {
            workers = Arc::new(CheckedWrite::new(target.clone(), workers, key_specs(keys), memory));
        }
        let global = Arc::new(InsertGlobalState::new(target.clone(), workers.clone()));
        Ok((Self { writer, workers }, global))
    }

    pub(crate) fn load(
        path: &Path,
        target: &InsertTarget,
        clustering: Option<Clustering>,
        keys: &[Key],
        memory: &Memory,
        create_new_file: bool,
    ) -> Result<(Self, Arc<InsertGlobalState>)> {
        let spec = StreamWriteSpec {
            target: path.to_path_buf(),
            table_name: target.name.table.clone(),
            fields: target.fields.to_vec(),
            clustering,
            constraints: key_constraints(keys)?,
            memory_limit: memory.limit(),
            create_new_file,
        };
        let writer = crate::persisted_store().open_stream_writer(spec)?;
        Self::bind(target, writer, Some((keys, memory)))
    }

    pub(crate) fn publish(
        mut self,
        global: &InsertGlobalState,
        ctx: &WriteContext<'_>,
    ) -> Result<()> {
        global.take(&self.workers)?;
        self.writer.publish(ctx)
    }
}

/// An empty table can validate keys as rows arrive. All workers share the
/// same set, including workers assigned disjoint source partitions.
#[derive(Debug)]
struct CheckedWrite {
    target: InsertTarget,
    workers: Arc<dyn WriteWorkers>,
    keys: Vec<KeySpec>,
    seen: Mutex<(Vec<Seen>, Reservation)>,
}

impl CheckedWrite {
    fn new(
        target: InsertTarget,
        workers: Arc<dyn WriteWorkers>,
        keys: Vec<KeySpec>,
        memory: &Memory,
    ) -> Self {
        let seen =
            Mutex::new((keys.iter().map(|_| Seen::default()).collect(), memory.reservation()));
        Self { target, workers, keys, seen }
    }
    fn check(&self, chunk: &Chunk) -> Result<()> {
        let target = &self.target;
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

impl WriteWorkers for CheckedWrite {
    fn capabilities(&self) -> WriteCapabilities {
        self.workers.capabilities()
    }
    fn local(self: Arc<Self>) -> Box<dyn LocalTableWriter> {
        Box::new(CheckedWorker { writer: self.workers.clone().local(), checks: self })
    }
}

#[derive(Debug)]
struct CheckedWorker {
    checks: Arc<CheckedWrite>,
    writer: Box<dyn LocalTableWriter>,
}

impl LocalTableWriter for CheckedWorker {
    fn start_morsel(&mut self, index: u64) -> Result<()> {
        self.writer.start_morsel(index)
    }
    fn push(&mut self, chunk: Chunk) -> Result<()> {
        self.checks.check(&chunk)?;
        self.writer.push(chunk)
    }
    fn finish(self: Box<Self>) -> Result<()> {
        self.writer.finish()
    }
}
