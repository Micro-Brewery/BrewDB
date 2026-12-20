//! A direct HashExchange reader owns one complete logical partition per
//! morsel. Reuse DistinctSink's local insertion and accounting, but publish
//! only packed output. There is no second table or global key lookup.
use super::*;
use crate::operators::common::reserved_vec;
use brew_common::Cancel;
use brew_pipeline::Morsel;

#[derive(Debug)]
pub(in crate::operators::distinct) struct Partitioned {
    distinct: DistinctSink,
    cancel: Cancel,
    finished: Mutex<(Vec<Finished>, Reservation)>,
}

#[derive(Debug)]
struct Finished {
    morsel: Morsel,
    chunks: Vec<Chunk>,
    held: Reservation,
}

pub(in crate::operators::distinct) struct Partition {
    cursor: Morsel,
    local: Keeping,
    rows: usize,
}

impl Partitioned {
    pub(in crate::operators::distinct) fn new(distinct: DistinctSink, cancel: &Cancel) -> Self {
        let finished = Mutex::new((Vec::new(), distinct.memory.reservation()));
        Self { distinct, cancel: cancel.clone(), finished }
    }

    fn finish(&self, partition: Partition) -> Result<()> {
        self.cancel.check()?;
        let Partition { cursor, local, rows } = partition;
        if !cursor.is_drained() {
            return Err(Error::internal("incomplete FinalDistinct partition"));
        }
        let Keeping { seen, table, kept, rows: mut storage, .. } = local;
        let table_bytes = table.bytes();
        drop((seen, table));
        let mut values = reserved_vec::with_capacity(kept.len(), &mut storage)?;
        values.extend(kept.into_iter().map(|(_, row)| row));
        let mut held = self.distinct.memory.reservation();
        let chunks = rows::chunks(&self.distinct.types, &values, &mut held)?;
        eprintln!(
            "task={} partition={} blocks={} rows={rows} kept={} table_bytes={table_bytes}",
            cursor.index(),
            cursor.start(),
            cursor.len(),
            values.len()
        );
        let (finished, headers) = &mut *self.finished.lock().map_err(poisoned)?;
        reserved_vec::push(finished, Finished { morsel: cursor, chunks, held }, headers)
    }
}

impl Sink for Partitioned {
    type Local = Option<Partition>;

    fn local(&self) -> Self::Local {
        None
    }

    fn keeps_morsels(&self) -> bool {
        true
    }

    // Each exchange read corresponds to exactly one block. Do not coalesce
    // sparse chunks, even within a morsel, when checking this contract.
    fn wants_full(&self) -> bool {
        false
    }

    fn at(&self, morsel: &Morsel, local: &mut Self::Local) -> Result<()> {
        self.combine(local.take())?;
        *local = Some(Partition { cursor: *morsel, local: self.distinct.local(), rows: 0 });
        Ok(())
    }

    fn sink(&self, chunk: &Chunk, local: &mut Self::Local) -> Result<Progress> {
        self.cancel.check()?;
        let partition = local
            .as_mut()
            .filter(|p| !p.cursor.is_drained())
            .ok_or_else(|| Error::internal("FinalDistinct block outside partition"))?;
        let progress = self.distinct.sink(chunk, &mut partition.local)?;
        partition.cursor.advance(1);
        partition.rows += chunk.len();
        Ok(progress)
    }

    fn combine(&self, local: Self::Local) -> Result<()> {
        if let Some(partition) = local {
            self.finish(partition)?;
        }
        Ok(())
    }

    fn finalize(&self, _: &Lease<'_>) -> Result<()> {
        self.cancel.check()?;
        let (finished, _) = &mut *self.finished.lock().map_err(poisoned)?;
        // Verify ownership independently of worker completion order. The
        // exchange enumerates nonempty IDs in ascending order with no gaps
        // in task numbers. This does not imply any SQL key ordering.
        finished.sort_unstable_by_key(|p| p.morsel.index());
        let mut previous = None;
        let mut chunks = Vec::new();
        let mut charges = Vec::new();
        for (index, part) in finished.drain(..).enumerate() {
            if part.morsel.index() != index as u64
                || previous.is_some_and(|id| id >= part.morsel.start())
            {
                return Err(Error::internal("invalid FinalDistinct partition ownership"));
            }
            previous = Some(part.morsel.start());
            chunks.extend(part.chunks);
            charges.push(part.held);
        }
        self.distinct.out.charge(charges)?;
        self.distinct.out.fill(chunks)
    }
}
