//! Vectorized sources that emit exact aggregate results.
use brew_common::{Error, LogicalType, Result, Value};
use brew_expr::BoundSchema;
use brew_physical_planner::operators::table_scan::{Handout, position};
use brew_pipeline::{GlobalSourceState, Morsel, Progress};
use brew_storage::persisted::{ColumnarSnapshot, RunProjectionScanner};
use brew_vector::{Chunk, Data, VECTOR_SIZE, Vector};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

/// Rows for a bounded grouped source derived while a query runs.
#[derive(Debug)]
pub(crate) struct Frequencies {
    chunks: Vec<Chunk>,
    handout: Handout,
}

impl Frequencies {
    /// Builds exact aggregate rows supplied by a certified Cask derived-group synopsis.
    pub(crate) fn records(schema: BoundSchema, records: Vec<Vec<Value>>) -> Result<Self> {
        let types = schema.types();
        let mut chunks = Vec::with_capacity(records.len().div_ceil(VECTOR_SIZE));
        for records in records.chunks(VECTOR_SIZE) {
            let mut columns = vec![Vec::with_capacity(records.len()); types.len()];
            for record in records {
                if record.len() != types.len() {
                    return Err(Error::internal("a stored aggregate row has the wrong width"));
                }
                for (values, value) in columns.iter_mut().zip(record) {
                    values.push(value.clone());
                }
            }
            let vectors = columns
                .into_iter()
                .zip(&types)
                .map(|(values, ty)| Vector::from_values(ty.clone(), &values))
                .collect::<Result<Vec<_>>>()?;
            chunks.push(Chunk::with_rows(vectors, records.len())?);
        }
        let handout = Handout::new(chunks.len());
        Ok(Self { chunks, handout })
    }

    /// Builds already evaluated multi-column grouped counts.
    pub(crate) fn grouped(schema: BoundSchema, entries: Vec<(Vec<Value>, u64)>) -> Result<Self> {
        let output_types = schema.types();
        let Some((&LogicalType::BigInt, group_types)) = output_types.split_last() else {
            return Err(Error::internal("a grouped frequency source count is not BIGINT"));
        };
        let mut chunks = Vec::with_capacity(entries.len().div_ceil(VECTOR_SIZE));
        for entries in entries.chunks(VECTOR_SIZE) {
            let mut columns = vec![Vec::with_capacity(entries.len()); group_types.len()];
            let mut counts = Vec::with_capacity(entries.len());
            for (keys, count) in entries {
                if keys.len() != group_types.len() {
                    return Err(Error::internal("a grouped frequency key has the wrong width"));
                }
                for (column, key) in columns.iter_mut().zip(keys) {
                    column.push(key.clone());
                }
                counts.push(
                    i64::try_from(*count)
                        .map_err(|_| Error::internal("a stored frequency exceeds BIGINT"))?,
                );
            }
            let mut output = columns
                .into_iter()
                .zip(group_types)
                .map(|(values, ty)| Vector::from_values(ty.clone(), &values))
                .collect::<Result<Vec<_>>>()?;
            output.push(Vector::flat(LogicalType::BigInt, Data::Int64(counts.into()))?);
            chunks.push(Chunk::with_rows(output, entries.len())?);
        }
        let handout = Handout::new(chunks.len());
        Ok(Self { chunks, handout })
    }
}

impl GlobalSourceState for Frequencies {
    fn morsel(&self) -> Option<Morsel> {
        self.handout.take()
    }

    fn morsels(&self, _threads: usize, _weight: usize) -> Option<usize> {
        Some(self.handout.total())
    }

    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress> {
        let at = position(morsel);
        *out = self
            .chunks
            .get(at)
            .ok_or_else(|| Error::internal("a frequency morsel is out of range"))?
            .clone();
        morsel.advance(1);
        Ok(Progress::Done)
    }
}

/// A grouped distinct aggregate evaluated from a current row-preserving covering projection.
///
/// The source is chosen from bound columns, and the projection is scanned when the pipeline runs.
/// It stores original covered codes, not group counts. The ordinary operators above this source
/// still apply projection, ordering, and limits.
#[derive(Debug)]
pub(crate) struct ProjectionDistinct<'a> {
    reader: &'a dyn ColumnarSnapshot,
    order: usize,
    covered: usize,
    schema: BoundSchema,
    handout: Handout,
    partitions: AtomicUsize,
    scanner: Mutex<Option<Arc<dyn RunProjectionScanner>>>,
    output: Mutex<ProjectionOutput>,
}

#[derive(Debug, Default)]
struct ProjectionOutput {
    parts: Vec<Option<Box<dyn std::any::Any + Send>>>,
    finished: usize,
    chunks: Option<Vec<Chunk>>,
    next: usize,
}

impl<'a> ProjectionDistinct<'a> {
    pub(crate) fn new(
        reader: &'a dyn ColumnarSnapshot,
        order: usize,
        covered: usize,
        schema: BoundSchema,
    ) -> Self {
        Self {
            reader,
            order,
            covered,
            schema,
            handout: Handout::new(8),
            partitions: AtomicUsize::new(1),
            scanner: Mutex::new(None),
            output: Mutex::new(ProjectionOutput::default()),
        }
    }

    fn chunks(&self, rows: Vec<(i32, u64)>) -> Result<Vec<Chunk>> {
        let group_type = self.schema.types()[0].clone();
        let entries = rows
            .into_iter()
            .map(|(group, count)| {
                let value = match group_type {
                    LogicalType::TinyInt => Value::TinyInt(
                        i8::try_from(group)
                            .map_err(|_| Error::internal("a projection group exceeds TINYINT"))?,
                    ),
                    LogicalType::SmallInt => Value::SmallInt(
                        i16::try_from(group)
                            .map_err(|_| Error::internal("a projection group exceeds SMALLINT"))?,
                    ),
                    LogicalType::Integer => Value::Integer(group),
                    _ => return Err(Error::internal("a projection group has an unsupported type")),
                };
                Ok((vec![value], count))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Frequencies::grouped(self.schema.clone(), entries)?.chunks)
    }
}

impl GlobalSourceState for ProjectionDistinct<'_> {
    fn morsel(&self) -> Option<Morsel> {
        self.handout.take().filter(|morsel| {
            usize::try_from(morsel.index()).unwrap_or(usize::MAX)
                < self.partitions.load(Ordering::Relaxed)
        })
    }

    fn morsels(&self, threads: usize, _weight: usize) -> Option<usize> {
        // Smaller projections stay on one worker. Larger ones divide whole pages among the
        // workers already leased by the engine, without a private thread pool.
        let rows = self.reader.row_count();
        // One projection page cannot hold 524,288 covered codes, even at one byte per code.
        // This keeps the requested partition count at or below the stored page count.
        let partitions = threads.clamp(1, 8).min(rows.div_ceil(1 << 19).max(1));
        self.partitions.store(partitions, Ordering::Relaxed);
        Some(partitions)
    }

    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress> {
        let mut held =
            self.output.lock().map_err(|_| Error::internal("projection output lock poisoned"))?;
        if held.chunks.is_none() && self.partitions.load(Ordering::Relaxed) == 1 {
            let rows = self
                .reader
                .grouped_distinct_run_projection(self.order, self.covered, usize::MAX, 1)?
                .ok_or_else(|| Error::internal("a selected covering projection disappeared"))?;
            held.chunks = Some(self.chunks(rows)?);
        }
        if held.chunks.is_none() && held.parts.get(position(morsel)).is_none_or(Option::is_none) {
            drop(held);
            let scanner = {
                let mut slot = self
                    .scanner
                    .lock()
                    .map_err(|_| Error::internal("projection scanner lock poisoned"))?;
                if slot.is_none() {
                    *slot = Some(
                        self.reader.open_run_projection(self.order, self.covered)?.ok_or_else(
                            || Error::internal("a selected covering projection disappeared"),
                        )?,
                    );
                }
                Arc::clone(slot.as_ref().expect("projection scanner initialized"))
            };
            let partitions = self.partitions.load(Ordering::Relaxed).min(scanner.pages());
            let part = position(morsel);
            if part >= partitions {
                *out = Chunk::empty(&self.schema.types());
                morsel.advance(1);
                return Ok(Progress::Done);
            }
            let scanned = scanner.scan_partition(part, partitions)?;
            held = self
                .output
                .lock()
                .map_err(|_| Error::internal("projection output lock poisoned"))?;
            if held.parts.is_empty() {
                held.parts.resize_with(partitions, || None);
            }
            held.parts[part] = Some(scanned);
            held.finished += 1;
            if held.finished < partitions {
                *out = Chunk::empty(&self.schema.types());
                morsel.advance(1);
                return Ok(Progress::Done);
            }
            let parts = held
                .parts
                .iter_mut()
                .map(|part| part.take().expect("all parts finished"))
                .collect::<Vec<_>>();
            let rows = scanner.finish_partitions(parts, usize::MAX)?;
            held.chunks = Some(self.chunks(rows)?);
        }
        let chunks = held.chunks.as_ref().expect("projection output was initialized");
        let total = chunks.len();
        let next = chunks.get(held.next).cloned();
        if let Some(chunk) = next {
            *out = chunk;
            held.next += 1;
            if held.next < total {
                return Ok(Progress::More);
            }
        } else {
            *out = Chunk::empty(&self.schema.types());
        }
        morsel.advance(1);
        Ok(Progress::Done)
    }
}

/// A whole-table aggregate answered from what the file already wrote down.
///
/// One row, worked out before the pipeline starts, so there is nothing to scan and nothing to
/// combine. What can be answered this way is decided in the builder, and this only carries the
/// answer, because the interesting part is which questions a file can settle and not how a single
/// row is handed out.
#[derive(Debug)]
pub(crate) struct Summary {
    row: Chunk,
    handout: Handout,
}

impl Summary {
    /// The one row, with a value per aggregate in the order the aggregates were written.
    pub(crate) fn new(schema: &BoundSchema, values: &[Value]) -> Result<Self> {
        let types = schema.types();
        if types.len() != values.len() {
            return Err(Error::internal("a summary has a different number of values and columns"));
        }
        let columns = types
            .iter()
            .zip(values)
            .map(|(ty, value)| Vector::from_values(ty.clone(), std::slice::from_ref(value)))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self { row: Chunk::with_rows(columns, 1)?, handout: Handout::new(1) })
    }
}

impl GlobalSourceState for Summary {
    fn morsel(&self) -> Option<Morsel> {
        self.handout.take()
    }

    fn morsels(&self, _threads: usize, _weight: usize) -> Option<usize> {
        Some(self.handout.total())
    }

    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress> {
        *out = self.row.clone();
        morsel.advance(1);
        Ok(Progress::Done)
    }
}
