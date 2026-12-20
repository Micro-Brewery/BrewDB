//! Write all worker runs before making any partition readable. No worker
//! waits for a consumer, which may be on the same single-thread lease.
use super::HashExchange;
use crate::operators::common::{
    hash::{self, Across},
    partition::PartitionedRuns,
    reserved_vec,
};
use brew_common::{Cancel, Error, LogicalType, Memory, Reservation, Result};
use brew_pipeline::{GlobalSourceState, Lease, Morsel, Progress, Sink};
use brew_vector::{Bitmap, Buffer, Chunk, Data, Validity, Vector};
use std::sync::{
    Arc, Mutex, OnceLock,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Debug)]
pub(super) struct Exchange {
    plan: Arc<HashExchange>,
    memory: Memory,
    cancel: Cancel,
    runs: PartitionedRuns<Run>,
    sealed: OnceLock<Readers>,
    next: AtomicUsize,
}

#[derive(Debug)]
struct Run {
    blocks: Vec<Block>,
    rows: usize,
    held: Reservation,
}

#[derive(Debug)]
struct Block {
    // The driver can hold a sparse chunk past read(). Chunk cannot carry
    // a reservation, so keep the charge until this execution is dropped.
    chunk: Option<Chunk>,
    _held: Reservation,
}

impl Block {
    // Own the projected values. A view could pin an entire uncharged input
    // page long after the producer finished. Only the routed rows are copied.
    fn gather(input: &Chunk, rows: &[usize], memory: &Memory) -> Result<Self> {
        let mut held = memory.reservation();
        let mut columns = reserved_vec::with_capacity(input.width(), &mut held)?;
        for column in input.columns() {
            let mut values = reserved_vec::with_capacity(rows.len(), &mut held)?;
            let mask = (rows.len().div_ceil(64) * size_of::<u64>()) as u64;
            held.grow(mask)?;
            let mut valid = Bitmap::all_valid(rows.len());
            for (at, &row) in rows.iter().enumerate() {
                let value = column.signed_at(row);
                valid.set(at, value.is_some());
                values.push(value.unwrap_or_default() as i64);
            }
            let validity = Validity::Mask(valid).normalize(rows.len());
            let actual = validity.footprint() as u64;
            if actual > mask {
                held.grow(actual - mask)?;
            } else {
                held.shrink(mask - actual);
            }
            columns.push(
                Vector::flat(LogicalType::BigInt, Data::Int64(Buffer::from_vec(values)))?
                    .with_validity(validity),
            );
        }
        Ok(Self { chunk: Some(Chunk::with_rows(columns, rows.len())?), _held: held })
    }
}

pub(super) struct Local {
    runs: Vec<Run>,
    indices: Vec<Vec<usize>>,
    touched: Vec<usize>,
    hashes: Vec<u64>,
    scratch: Reservation,
}

impl Exchange {
    pub(super) fn new(plan: Arc<HashExchange>, memory: &Memory, cancel: &Cancel) -> Self {
        Self {
            runs: PartitionedRuns::new(plan.partitions, |run| run.rows, memory),
            plan,
            memory: memory.clone(),
            cancel: cancel.clone(),
            sealed: OnceLock::new(),
            next: AtomicUsize::new(0),
        }
    }

    fn scatter(&self, chunk: &Chunk, local: &mut Local) -> Result<()> {
        self.cancel.check()?;
        if chunk.kept().is_some()
            || chunk.width() != self.plan.output.width()
            || chunk.columns().iter().any(|v| v.logical_type() != &LogicalType::BigInt)
        {
            return Err(Error::internal("unexpected HashExchange batch layout"));
        }
        if chunk.is_empty() {
            return Ok(());
        }
        let count = self.plan.partitions;
        if local.runs.is_empty() {
            local.runs = reserved_vec::with_capacity(count, &mut local.scratch)?;
            local.runs.resize_with(count, || Run {
                blocks: Vec::new(),
                rows: 0,
                held: self.memory.reservation(),
            });
            local.indices = reserved_vec::with_capacity(count, &mut local.scratch)?;
            local.indices.resize_with(count, Vec::new);
        }
        if local.hashes.capacity() < chunk.len() {
            reserved_vec::set_capacity(&mut local.hashes, chunk.len(), &mut local.scratch)?;
        }
        // Hash values (including NULL), never dictionary-local codes. No
        // inference about compatibility with any other partitioning scheme.
        let key = chunk.column(self.plan.slot)?;
        hash::hash(std::slice::from_ref(key), chunk.len(), &mut local.hashes, Across::TwoInputs);
        for (row, &hash) in local.hashes.iter().enumerate() {
            let id = (hash % count as u64) as usize;
            let indices = &mut local.indices[id];
            if indices.is_empty() {
                reserved_vec::push(&mut local.touched, id, &mut local.scratch)?;
            }
            reserved_vec::push(indices, row, &mut local.scratch)?;
        }
        for id in local.touched.drain(..) {
            let rows = &mut local.indices[id];
            let block = Block::gather(chunk, rows, &self.memory)?;
            let run = &mut local.runs[id];
            reserved_vec::push(&mut run.blocks, block, &mut run.held)?;
            run.rows += rows.len();
            rows.clear();
        }
        Ok(())
    }
}

impl Sink for Exchange {
    type Local = Local;

    fn local(&self) -> Local {
        Local {
            runs: Vec::new(),
            indices: Vec::new(),
            touched: Vec::new(),
            hashes: Vec::new(),
            scratch: self.memory.reservation(),
        }
    }

    fn sink(&self, chunk: &Chunk, local: &mut Local) -> Result<Progress> {
        if self.sealed.get().is_some() {
            return Err(Error::internal("HashExchange already sealed"));
        }
        self.scatter(chunk, local).map_err(|error| self.runs.abort(error))?;
        Ok(Progress::More)
    }

    fn abort(&self, error: &Error) {
        self.runs.abort(error.clone());
    }

    fn combine(&self, local: Local) -> Result<()> {
        if local.runs.is_empty() {
            return self.runs.records().map(|_| ());
        }
        self.runs.combine(local.runs)
    }

    fn finalize(&self, _: &Lease<'_>) -> Result<()> {
        let sealed = self.runs.seal()?;
        let mut readers = Readers { partitions: Vec::new(), held: self.memory.reservation() };
        for id in 0..self.plan.partitions {
            self.cancel.check()?;
            let mut partition = sealed.take(id)?;
            if partition.as_ref().is_empty() {
                continue;
            }
            // Coalesce only descriptors. Payloads and charges move together.
            let count = partition.as_ref().iter().map(|run| run.blocks.len()).sum();
            let mut blocks = reserved_vec::with_capacity(count, &mut readers.held)?;
            for mut run in partition.drain() {
                blocks.append(&mut run.blocks);
            }
            let reader = Reader { id, count, blocks: Mutex::new(blocks) };
            reserved_vec::push(&mut readers.partitions, reader, &mut readers.held)?;
        }
        self.sealed.set(readers).map_err(|_| Error::internal("HashExchange already finalized"))
    }
}

#[derive(Debug)]
struct Readers {
    partitions: Vec<Reader>,
    held: Reservation,
}

#[derive(Debug)]
struct Reader {
    id: usize,
    count: usize,
    blocks: Mutex<Vec<Block>>,
}

impl GlobalSourceState for Exchange {
    fn morsels(&self, _: usize, _: usize) -> Option<usize> {
        self.sealed.get().map(|readers| readers.partitions.len())
    }

    fn morsel(&self) -> Option<Morsel> {
        let readers = self.sealed.get()?;
        let index = self.next.fetch_add(1, Ordering::Relaxed);
        let reader = readers.partitions.get(index)?;
        // Index is dense. In this source the cursor is a block offset
        // relative to the logical partition ID carried in start.
        let start = reader.id as u64;
        Some(Morsel::new(index as u64, start, start + reader.count as u64))
    }

    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress> {
        self.cancel.check()?;
        let index = usize::try_from(morsel.index())
            .map_err(|_| Error::internal("invalid HashExchange index"))?;
        let reader = self
            .sealed
            .get()
            .filter(|_| index < self.next.load(Ordering::Relaxed))
            .and_then(|readers| readers.partitions.get(index))
            .ok_or_else(|| Error::internal("unclaimed HashExchange partition"))?;
        let mut blocks =
            reader.blocks.lock().map_err(|_| Error::internal("poisoned HashExchange reader"))?;
        if morsel.start() != reader.id as u64
            || morsel.len() != reader.count as u64
            || morsel.is_drained()
        {
            return Err(Error::internal("invalid HashExchange cursor"));
        }
        let at = (morsel.cursor() - morsel.start()) as usize;
        if at != 0 && blocks[at - 1].chunk.is_some() {
            return Err(Error::internal("skipped HashExchange block"));
        }
        *out = blocks[at]
            .chunk
            .take()
            .ok_or_else(|| Error::internal("HashExchange block already read"))?;
        morsel.advance(1);
        Ok(if morsel.is_drained() { Progress::Done } else { Progress::More })
    }
}
