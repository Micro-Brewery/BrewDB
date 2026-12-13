//! Read access to the visible rows of a table, independent of its physical representation.

use crate::gone::Gone;
use crate::persisted::{
    ColumnarSnapshot, FrequencyCodes, FrequencyOccurrences, FrequencyPrefix, GoneRows, HostEntry,
    PairFrequencyCounts,
};
use crate::{MemoryTable, Probe, Range};
use brew_common::bounds::Bound;
use brew_common::stat::Provenance;
use brew_common::{Error, LogicalType, Result, Value};
use brew_vector::encoding::sequence::Sequence;
use brew_vector::{Chunk, Vector};
use std::any::Any;
use std::fmt::Debug;
use std::sync::Arc;

/// Two columns fetched at sparse row ordinals without materializing their string values.
#[derive(Debug)]
pub struct StablePairCodes {
    /// Signed values from the first column, with nulls in place.
    pub first: Vec<Option<i128>>,
    /// Stable dictionary codes from the second column, with nulls in place.
    pub second: Vec<Option<u32>>,
    /// The one table-wide dictionary those codes name.
    pub dictionary: Arc<Vector>,
}

pub type StableCodes = (Vec<Option<u32>>, Arc<Vector>);

/// The rows of a dictionary column that hold one of a set of codes, found by
/// [`RowAccess::coded_rows`].
#[derive(Debug, Default)]
pub struct CodedRows {
    /// The code each of those rows holds.
    pub codes: Vec<u32>,
    /// The signed value of the other column at each row.
    pub others: Vec<Option<i128>>,
    /// The one table-wide dictionary the codes name.
    pub dictionary: Option<Arc<Vector>>,
}

/// Immutable view of visible rows. Implementations may decline an optimization by
/// returning no proof. A caller must then use a normal projected read.
pub trait RowAccess: Any + Debug + Send + Sync {
    /// Retains this snapshot for a pipeline that outlives the table borrow.
    fn share(&self) -> Arc<dyn RowAccess>;
    /// Unmodified snapshot, only when its statistics and ordinals apply to every visible row.
    fn stored(&self) -> Option<&dyn ColumnarSnapshot> {
        None
    }
    /// Retained version of the unmodified snapshot.
    fn stored_arc(&self) -> Option<Arc<dyn ColumnarSnapshot>> {
        None
    }
    /// Exact leading value frequencies, most common first.
    fn top_frequencies(&self, _column: usize, _top: usize) -> Result<Option<Vec<(Value, u64)>>> {
        Ok(None)
    }
    /// Exact leading value frequencies with a bound on every value left out of them.
    fn frequency_prefix(&self, _column: usize) -> Result<Option<FrequencyPrefix>> {
        Ok(None)
    }
    /// Optional host grouping summary for this column.
    fn host_groups(&self, _column: usize, _minimum_count: u64) -> Result<Option<Vec<HostEntry>>> {
        Ok(None)
    }
    /// Every value of one column with its exact row count, when something has all of them.
    fn exact_frequencies(&self, _column: usize) -> Result<Option<Vec<(Value, u64)>>> {
        Ok(None)
    }
    /// Number of distinct non-null values, if available.
    fn distinct_values(&self, _column: usize) -> Result<Option<u64>> {
        Ok(None)
    }
    /// How many rows of one column are null, which both kinds of table already know.
    fn null_count(&self, _column: usize) -> Result<Option<u64>> {
        Ok(None)
    }
    /// Exact string minimum and maximum.
    fn text_extremes(&self, _column: usize) -> Result<Option<(Value, Value)>> {
        Ok(None)
    }
    /// Exact lower and upper bounds for the entire column.
    fn exact_extremes(&self, _column: usize) -> Result<Option<(Bound, Bound)>> {
        Ok(None)
    }
    /// Dictionary encoded row count and total row count.
    fn dictionary_rows(&self, _column: usize) -> Result<Option<(usize, usize)>> {
        Ok(None)
    }
    /// Exact integer sum and count of non-null inputs.
    fn exact_sum(&self, _column: usize) -> Result<Option<(i128, u64)>> {
        Ok(None)
    }
    /// Sparse numeric frequency candidates.
    fn frequency_occurrences(&self, _column: usize) -> Result<Option<FrequencyOccurrences>> {
        Ok(None)
    }
    /// One dictionary column's synopsis as the codes its parts carry.
    fn frequency_codes(&self, _column: usize) -> Result<Option<FrequencyCodes>> {
        Ok(None)
    }
    /// Matching dictionary codes and corresponding signed values.
    fn coded_rows(
        &self,
        _column: usize,
        _other: usize,
        _codes: &[u32],
    ) -> Result<Option<CodedRows>> {
        Ok(None)
    }
    /// Optional heavy hitters for two columns.
    fn top_pair_frequencies(
        &self,
        _first: usize,
        _second: usize,
        _top: usize,
    ) -> Result<Option<PairFrequencyCounts>> {
        Ok(None)
    }
    /// Signed values and stable codes at sorted ordinals.
    fn stable_pair_codes_at(
        &self,
        _first: usize,
        _second: usize,
        _ordinals: &[u64],
    ) -> Result<Option<StablePairCodes>> {
        Ok(None)
    }
    /// Stable codes at sorted ordinals, with their shared dictionary.
    fn stable_codes_at(&self, _column: usize, _ordinals: &[u64]) -> Result<Option<StableCodes>> {
        Ok(None)
    }
    /// Number of rows in one independently readable chunk.
    fn chunk_len(&self, at: usize) -> Result<usize>;
    /// Reads selected rows by table-wide ordinal in the order requested.
    fn rows_at(&self, types: &[LogicalType], columns: &[usize], ordinals: &[u64]) -> Result<Chunk> {
        gather(self, types, columns, ordinals)
    }
    /// Column types in schema order.
    fn types(&self) -> Vec<LogicalType>;
    /// Total row count.
    fn len(&self) -> usize;
    /// Whether there are no rows.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Whether a checkpoint can reuse the entire committed view.
    fn is_stored(&self) -> bool {
        false
    }
    /// Whether `Self::marks` has a record to hand back, without reading anything for it.
    fn markable(&self) -> bool {
        false
    }
    /// Pending row changes that the checkpoint can persist separately.
    fn marks(&self) -> Result<Option<GoneRows>> {
        Ok(None)
    }
    /// Row and chunk offsets of a tail that the checkpoint can append.
    fn grown_from(&self) -> Option<(usize, usize)> {
        None
    }
    /// The rows a `DELETE` took out of the file behind this table, when it has one and some are.
    fn gone(&self) -> Option<&Gone> {
        None
    }
    /// Cached materialization of the entire column, if still valid.
    fn held_whole(&self, _column: usize) -> Option<Arc<Vector>> {
        None
    }
    /// Retain a materialized column for this immutable snapshot.
    fn hold_whole(&self, _column: usize, _whole: &Arc<Vector>) {}
    /// Committed base with any local changes to its rows. This excludes appended chunks.
    fn file(&self) -> Option<(&dyn ColumnarSnapshot, Option<&Gone>)> {
        None
    }
    /// Number of independently readable chunks or parts.
    fn chunk_count(&self) -> usize;
    /// The parts of each stripe, in the same numbering `Self::read` takes.
    fn stripe_parts(&self) -> Vec<std::ops::Range<usize>>;
    /// How many rows one stripe holds, in the numbering `Self::stripe_parts` hands back.
    fn stripe_rows(&self, stripe: usize) -> usize;
    /// Hint for the number of groups to keep resident.
    fn keep_stripes(&self, _stripes: usize) {}
    /// Reads only projected columns.
    fn read(&self, at: usize, columns: &[usize]) -> Result<Chunk>;
    /// Reads only selected positions of one part and the requested columns.
    fn read_selected(&self, at: usize, columns: &[usize], positions: &[u32]) -> Result<Chunk> {
        self.read_rows(at, columns, positions)
    }
    /// Reads the requested columns of one part at the rows `positions` names, which rise.
    fn read_rows(&self, at: usize, columns: &[usize], positions: &[u32]) -> Result<Chunk>;
    /// Positions matching a sequence predicate, when the store can evaluate it.
    fn rows_holding(
        &self,
        _at: usize,
        _column: usize,
        _sequences: &[Sequence],
        _negated: bool,
    ) -> Result<Option<Vec<u32>>> {
        Ok(None)
    }
    /// Positions matching any literal, excluding null values.
    fn rows_equal(
        &self,
        _at: usize,
        _column: usize,
        _literals: &[&[u8]],
    ) -> Result<Option<Vec<u32>>> {
        Ok(None)
    }
    /// Whether statistics prove this chunk cannot match.
    fn skips(&self, _at: usize, _probes: &[Probe]) -> bool {
        false
    }
    /// Whether substring summaries rule out every match in a chunk.
    fn lacks(&self, _at: usize, _needles: &[(usize, Vec<u8>)], _workers: usize) -> bool {
        false
    }
    /// The stored range of one table column over chunk `at`, or `None` where nothing was stored.
    fn range_of(&self, _at: usize, _column: usize) -> Option<Range> {
        None
    }
    /// Whether `rule` rules out chunk `at` from what the stored range of one table column says.
    fn ruled_by(&self, _at: usize, _column: usize, _rule: &dyn Fn(&Range) -> bool) -> bool {
        false
    }
    /// Whether the bounds rule out a whole group of chunks.
    fn stripe_ruled_by(
        &self,
        _stripe: usize,
        _column: usize,
        _rule: &dyn Fn(&Range) -> bool,
    ) -> bool {
        false
    }
    /// Whether statistics prove every row of this chunk matches.
    fn certain(&self, _at: usize, _probes: &[Probe]) -> bool {
        false
    }
    /// Whether the bounds of a whole stripe prove that none of it can match.
    fn stripe_skips(&self, _stripe: usize, _probes: &[Probe]) -> bool {
        false
    }
    /// One whole in-memory chunk, used by checkpointing and tests.
    fn chunk(&self, _at: usize) -> Option<Chunk> {
        None
    }
    /// Provenance of the distinct count for this view.
    fn distinct_provenance(&self) -> Option<Provenance> {
        None
    }
    /// Length of the local append buffer, if present.
    fn appended_rows(&self) -> Option<usize> {
        None
    }
    /// Base snapshot for a checkpoint without an appended tail.
    fn checkpoint_snapshot(&self) -> Option<Arc<dyn ColumnarSnapshot>> {
        None
    }
    /// Bytes retained when the next checkpoint reuses this snapshot.
    fn retained_bytes(&self, _extending: bool) -> u64 {
        0
    }
}

impl RowAccess for MemoryTable {
    fn share(&self) -> Arc<dyn RowAccess> {
        Arc::new(self.clone())
    }
    fn len(&self) -> usize {
        self.len()
    }
    fn types(&self) -> Vec<LogicalType> {
        self.types().to_vec()
    }
    fn chunk_count(&self) -> usize {
        self.chunk_count()
    }
    fn chunk_len(&self, at: usize) -> Result<usize> {
        self.chunk_len(at).ok_or_else(|| Error::internal("row ordinal names a missing chunk"))
    }
    fn read(&self, at: usize, columns: &[usize]) -> Result<Chunk> {
        self.read(at, columns)
    }
    fn read_rows(&self, at: usize, columns: &[usize], positions: &[u32]) -> Result<Chunk> {
        self.read_rows(at, columns, positions)
    }
    fn stripe_parts(&self) -> Vec<std::ops::Range<usize>> {
        self.group_parts()
    }
    fn stripe_rows(&self, stripe: usize) -> usize {
        self.group_rows(stripe)
    }
    fn skips(&self, at: usize, probes: &[Probe]) -> bool {
        self.skips(at, probes)
    }
    fn certain(&self, at: usize, probes: &[Probe]) -> bool {
        self.certain(at, probes)
    }
    fn exact_sum(&self, column: usize) -> Result<Option<(i128, u64)>> {
        self.exact_sum(column)
    }
    fn exact_extremes(&self, column: usize) -> Result<Option<(Bound, Bound)>> {
        self.exact_extremes(column)
    }
    fn distinct_values(&self, column: usize) -> Result<Option<u64>> {
        Ok(self.distinct_values(column))
    }
    fn distinct_provenance(&self) -> Option<Provenance> {
        Some(Provenance::Sketch)
    }
}

/// Fallback gather in ordinal order for stores without a sparse reader.
pub fn gather(
    rows: &(impl RowAccess + ?Sized),
    types: &[LogicalType],
    columns: &[usize],
    ordinals: &[u64],
) -> Result<Chunk> {
    if columns.len() != types.len() {
        return Err(Error::internal("a row fetch has a different number of columns and types"));
    }
    let mut values = vec![Vec::with_capacity(ordinals.len()); columns.len()];
    let mut cached: Option<(usize, Chunk)> = None;
    for &ordinal in ordinals {
        let ordinal = usize::try_from(ordinal)
            .map_err(|_| Error::internal("row ordinal does not fit this platform"))?;
        let mut start = 0_usize;
        let mut found = None;
        for chunk in 0..rows.chunk_count() {
            let len = rows.chunk_len(chunk)?;
            if ordinal < start.saturating_add(len) {
                found = Some((chunk, ordinal - start));
                break;
            }
            start = start.saturating_add(len);
        }
        let (chunk, row) = found.ok_or_else(|| Error::internal("row ordinal is past the table"))?;
        if cached.as_ref().is_none_or(|(held, _)| *held != chunk) {
            cached = Some((chunk, rows.read(chunk, columns)?));
        }
        let Some((_, held)) = &cached else {
            return Err(Error::internal("row chunk was not cached"));
        };
        for (at, values) in values.iter_mut().enumerate() {
            values.push(held.value_at(row, at));
        }
    }
    let vectors = values
        .into_iter()
        .zip(types)
        .map(|(values, ty)| Vector::from_values(ty.clone(), &values))
        .collect::<Result<Vec<_>>>()?;
    Chunk::with_rows(vectors, ordinals.len())
}
