//! Table row storage combining in-memory chunks, persisted native tables, grown tails, and
//! delete/update masks.

use std::borrow::Cow;
use std::sync::Arc;

use brew_common::bounds::{Bound, Frequencies, Zones};
use brew_common::stat::Stat;
use brew_common::{ColumnFacts, Error, LogicalType, Result, Value};
use brew_vector::encoding::sequence::Sequence;
use brew_vector::{Chunk, VECTOR_SIZE, Vector, concat};

use crate::gone::Gone;
use crate::persisted::{
    FrequencyCodes, FrequencyOccurrences, FrequencyPrefix, GoneRows, HostEntry,
    PairFrequencyCounts, PersistedTable,
};
use crate::{MemoryTable, Probe, Range};

/// The share of a file's rows an update can have written over before a checkpoint writes the table
/// again rather than the rows beside it: a quarter. Each read of a patched part lays the new rows
/// over the old, and past that point a table written again reads faster than the work saved.
const PATCHED_SHARE: usize = 4;

/// Rows held while a table is being built or read from a committed native snapshot.
#[derive(Debug, Clone)]
pub enum Rows {
    /// Mutable chunks owned by this process.
    Memory(MemoryTable),
    /// Immutable stripes read by projected column from one file.
    Native(Arc<dyn PersistedTable>),
    /// A committed file with rows appended since, which the next checkpoint folds back into one.
    ///
    /// A table stops being one of the two other kinds the moment somebody inserts into it after it
    /// has been written down, which is every table on the second run of a session. The file is
    /// still the file and the rows that arrived since are a table in memory, so the parts of the
    /// two are laid end to end, the file's first, and everything that reads a part by number reads
    /// whichever of them that number lands in.
    ///
    /// What it gives up is the statistics. A file answers most of them exactly out of what its
    /// writer stored and the rows in memory are not in there, so the ones that cannot be combined
    /// without reading the column say nothing at all rather than saying the file's answer as if it
    /// were the table's. The two that add up, which are the null count and the integer sum, are
    /// added up. [`Rows::is_native`] is false here, so a checkpoint does not carry the table
    /// forward as it is. It keeps the file's stripes and writes the rows since after them, which
    /// [`Rows::grown_from`] says where to start.
    Grown(Arc<dyn PersistedTable>, MemoryTable),
    /// A committed file some of whose rows a `DELETE` took out since, or an `UPDATE` wrote over.
    ///
    /// The file stays the file and [`Gone`] says which of its rows are no longer there, so a
    /// delete costs one bit a row it took rather than reading every row it kept into memory. A part
    /// is read and then has its gone rows dropped, which is all a scan sees. The parts keep the
    /// file's numbering, so a part can come back shorter than the file says, down to no rows.
    ///
    /// Like a grown table it gives up the statistics that would count the gone rows, and keeps the
    /// bounds, because a bound over every row of a part is still a bound over the rows left of it.
    ///
    /// The rows an update wrote are kept in [`Gone`] too, each at the place in its part of the row
    /// it replaces, and a read lays them over the part. The bounds of a column an update wrote no
    /// longer hold for the parts it wrote into, and nothing is said about those, while the bounds
    /// of every other column still do.
    ///
    /// Rows appended since go into the table in memory at the end, the way they do for a grown
    /// table, and are numbered after the file's parts. An insert after a delete or an update then
    /// costs the rows it adds rather than a read of the whole table into memory. While the tail is
    /// empty this is the file and its gone rows and nothing else, and says what it always said.
    /// Once it holds rows, the statistics go quiet the way a grown table's do, and a checkpoint
    /// extends the file with them and marks the gone rows again, see [`Rows::grown_from`].
    Masked(Arc<dyn PersistedTable>, Arc<Gone>, MemoryTable),
}

/// Two columns fetched at sparse native row ordinals without materializing their string values.
#[derive(Debug)]
pub struct StablePairCodes {
    /// Signed values from the first column, with nulls in place.
    pub first: Vec<Option<i128>>,
    /// Stable dictionary codes from the second column, with nulls in place.
    pub second: Vec<Option<u32>>,
    /// The one table-wide dictionary those codes name.
    pub dictionary: Arc<Vector>,
}

type StableCodes = (Vec<Option<u32>>, Arc<Vector>);

/// The rows of a dictionary column that hold one of a set of codes, found by
/// [`Rows::coded_rows`].
#[derive(Debug, Default)]
pub struct CodedRows {
    /// The code each of those rows holds.
    pub codes: Vec<u32>,
    /// The signed value of the other column at each row.
    pub others: Vec<Option<i128>>,
    /// The one table-wide dictionary the codes name.
    pub dictionary: Option<Arc<Vector>>,
}

impl Rows {
    /// The rows to append to, turning a committed file into one that has rows in memory beside it.
    ///
    /// # Errors
    ///
    /// Never in practice. The branch that would report one is the committed file that was replaced
    /// on the line above, which the compiler cannot see is gone.
    pub fn to_append(&mut self) -> Result<&mut MemoryTable> {
        // Rows appended after a delete or an update go after the file and its gone rows, in the
        // table in memory a masked file keeps for them.
        if let Self::Native(reader) = self {
            *self = Self::Grown(reader.clone(), Self::tail_of(reader.as_ref()));
        }
        match self {
            Self::Memory(rows) | Self::Grown(_, rows) | Self::Masked(_, _, rows) => Ok(rows),
            Self::Native(_) => Err(Error::internal("a committed table took no append buffer")),
        }
    }

    /// A file with `gone` rows gone and nothing appended yet.
    #[must_use]
    pub fn masked(reader: Arc<dyn PersistedTable>, gone: Arc<Gone>) -> Self {
        let tail = Self::tail_of(reader.as_ref());
        Self::Masked(reader, gone, tail)
    }

    /// An empty table in memory with the columns of the file `reader` reads.
    pub fn tail_of(reader: &dyn PersistedTable) -> MemoryTable {
        MemoryTable::new(reader.fields().iter().map(|field| field.ty.clone()).collect())
    }

    /// Part `at` of a file read as `part`, holding `columns`, with the rows an update wrote into
    /// it laid over the rows they replace, and every column an update wrote anywhere without the
    /// file's string codes. `slots` names the rows of the part that were read, by the file's
    /// count, when not all of them were.
    fn patched(
        reader: &dyn PersistedTable,
        gone: &Gone,
        at: usize,
        columns: &[usize],
        part: Chunk,
        slots: Option<&[u32]>,
    ) -> Result<Chunk> {
        if !columns.iter().any(|&column| gone.touched(column)) {
            return Ok(part);
        }
        let patch = gone.patch(at);
        let fields = reader.fields();
        let rows = part.len();
        let mut laid = Vec::with_capacity(part.width());
        for (read, &column) in part.into_columns().into_iter().zip(columns) {
            laid.push(match patch {
                Some(patch) if gone.touched(column) => {
                    let field = fields
                        .get(column)
                        .ok_or_else(|| Error::internal("a read names a column past the table"))?;
                    match slots {
                        Some(slots) => patch.over_rows(&field.ty, &read, column, slots)?,
                        None => patch.over(&field.ty, &read, column)?,
                    }
                }
                // A part the update left alone still loses the file's string codes, because the
                // parts it wrote into have none and a group that took codes from one part and
                // strings from the next would hold every key twice.
                None if gone.touched(column) => read.loosened(),
                _ => read,
            });
        }
        Chunk::with_rows(laid, rows)
    }

    /// Whether an update wrote one of the columns `probes` test in a part of stripe `stripe`, which
    /// is when what the file says about the stripe stops being true.
    fn stripe_changed(
        reader: &dyn PersistedTable,
        gone: &Gone,
        stripe: usize,
        columns: impl Iterator<Item = usize> + Clone,
    ) -> bool {
        gone.is_patched()
            && reader
                .stripe_parts()
                .get(stripe)
                .is_some_and(|parts| parts.clone().any(|part| gone.changes(part, columns.clone())))
    }

    /// The rows of part `at` of a file with some rows gone that are still there, or `None` when
    /// all of them are.
    fn live(reader: &dyn PersistedTable, gone: &Gone, at: usize) -> Option<Vec<u32>> {
        gone.live(at, reader.part_rows(at))
    }

    /// The file behind a table whose rows are all in it, for whoever wants a stored section.
    ///
    /// `None` for a table in memory, which has no file, and `None` for a grown one, which has a
    /// file and rows that are not in it. A grown table is the case that matters here: a forward
    /// link covers the rows that were in the file when the checkpoint built it, and a row appended
    /// since has no entry in it at all. Answering with the reader would hand out a link that is
    /// correct about a prefix of the table and silent about the rest, and silence reads as *no
    /// parent*, which is a wrong answer rather than a missing one. Refusing here is what makes the
    /// caller fall back to the shape that reads the column.
    ///
    /// The generation stamp in the file catches the other half of the same problem, which is a
    /// table rewritten since the section was built. Both checks are the section 3.1 rule that a
    /// graph section changes the time and never the answer.
    #[must_use]
    pub fn stored(&self) -> Option<&dyn PersistedTable> {
        match self {
            Self::Native(reader) => Some(reader.as_ref()),
            Self::Memory(_) | Self::Grown(..) | Self::Masked(..) => None,
        }
    }

    /// Returns a cloned handle to the underlying persisted table when this table is backed by one.
    #[must_use]
    pub fn stored_arc(&self) -> Option<Arc<dyn PersistedTable>> {
        match self {
            Self::Native(reader) => Some(Arc::clone(reader)),
            Self::Memory(_) | Self::Grown(..) | Self::Masked(..) => None,
        }
    }

    /// How many stripes the committed file contributes, which the row groups are numbered after.
    ///
    /// The parts have the same split and are counted inline, because the reader is already in hand
    /// at every one of those and this one is asked where it is not.
    fn stripes_in_file(&self) -> usize {
        match self {
            Self::Memory(_) => 0,
            Self::Native(reader) | Self::Grown(reader, _) | Self::Masked(reader, ..) => {
                reader.stripe_parts().len()
            }
        }
    }

    /// Exact leading value frequencies, most common first.
    ///
    /// A file proves a count descending prefix out of its stored synopsis. A table in memory has no
    /// prefix to prove: the list the tally built is every value of the column or it is nothing, so
    /// the leading `top` of it are the leading `top` of the column however short the list is, and a
    /// list of three values is the whole answer to a request for five.
    pub fn top_frequencies(&self, column: usize, top: usize) -> Result<Option<Vec<(Value, u64)>>> {
        match self {
            Self::Memory(rows) => rows.frequencies(column),
            Self::Native(reader) => reader.top_frequencies(column, top),
            // A count descending prefix of the file is not one of the table, because a value the
            // rows in memory hold a hundred of can be anywhere in the file's list or absent from it.
            Self::Grown(_, _) | Self::Masked(..) => Ok(None),
        }
    }

    /// Exact leading value frequencies with a bound on every value left out of them.
    ///
    /// The same list [`top_frequencies`] proves a prefix of, handed over with the bound instead of
    /// the proof, so that a caller holding a predicate can do the proving itself. A filter naming
    /// the column being grouped removes whole values from the list and can never split one or merge
    /// two, so the bound on what the list left out survives the filter unchanged and the proof is
    /// the same comparison against a shorter list. A caller without a predicate wants the method
    /// above, which already makes it.
    ///
    /// A table in memory carries a bound of zero or no list at all, because its tally holds every
    /// value of the column or it holds nothing.
    ///
    /// # Errors
    ///
    /// If the column is outside the schema or a stored value does not fit its declared type.
    ///
    /// [`top_frequencies`]: Self::top_frequencies
    pub fn frequency_prefix(&self, column: usize) -> Result<Option<FrequencyPrefix>> {
        match self {
            Self::Memory(rows) => Ok(rows
                .frequencies(column)?
                .map(|entries| FrequencyPrefix { entries, omitted_max: 0 })),
            Self::Native(reader) => reader.frequency_prefix(column),
            // Neither half holds the other's rows, so neither the list nor the bound is the table's.
            Self::Grown(_, _) | Self::Masked(..) => Ok(None),
        }
    }

    /// Query-specific host aggregates are not used, including in older native files.
    pub fn host_groups(
        &self,
        _column: usize,
        _minimum_count: u64,
    ) -> Result<Option<Vec<HostEntry>>> {
        Ok(None)
    }

    /// Every value of one column with its exact row count, when something has all of them.
    ///
    /// Only ever an answer for a column with few enough distinct values. A file answers when the
    /// synopsis its writer stored never had to drop a value. A table in memory answers when the tally
    /// it built as the rows arrived stayed under its cap, which is `brew_storage::TALLY_VALUES`.
    pub fn exact_frequencies(&self, column: usize) -> Result<Option<Vec<(Value, u64)>>> {
        match self {
            Self::Memory(rows) => rows.frequencies(column),
            Self::Native(reader) => reader.exact_frequencies(column),
            // Exact means every value with its row count, and neither half has the other's rows.
            Self::Grown(_, _) | Self::Masked(..) => Ok(None),
        }
    }

    /// How many distinct non-null values one column holds, when the rows are stored somewhere that
    /// already knows it exactly.
    ///
    /// Exactly, because this is read as an answer and not as a guess: `known_rows` in `brew-exec`
    /// turns it straight into the result of a `COUNT(DISTINCT c)`. A file answers from a dictionary
    /// that holds every distinct value once. A table in memory answers from the sketch it built as
    /// the rows arrived, and only while that sketch is inside the regime where it is holding every
    /// distinct hash there was rather than estimating from the ones it kept.
    ///
    /// `None` means whoever asked has to count the rows the ordinary way. For a memory table that is
    /// a column with at least `brew_vector::encoding::sketch::DEFAULT_K` distinct values in it, and
    /// [`Rows::distincts`] is where the estimate for one of those comes out.
    pub fn distinct_values(&self, column: usize) -> Result<Option<u64>> {
        match self {
            Self::Memory(rows) => Ok(rows.distinct_values(column)),
            Self::Native(reader) => reader.distinct_values(column),
            // Two exact counts do not add up, because a value in both halves is one value and the
            // sum says two, and this answer is read as the result of a `COUNT(DISTINCT c)`.
            Self::Grown(_, _) | Self::Masked(..) => Ok(None),
        }
    }

    /// How many rows of one column are null, which both kinds of table already know.
    ///
    /// An in memory table counts the validity mask of every chunk as it arrives, so this is exact for
    /// a column in any form. See `MemoryTable::null_count`.
    pub fn null_count(&self, column: usize) -> Result<Option<u64>> {
        match self {
            Self::Memory(rows) => Ok(Some(rows.null_count(column)? as u64)),
            Self::Native(reader) => reader.null_count(column).map(Some),
            // The file counted the gone rows too, and which of them were null is a read away.
            Self::Masked(..) => Ok(None),
            // Nulls do add up, because a null row is a row and both halves counted every one of
            // theirs, so this one stays exact rather than going quiet like the rest.
            Self::Grown(reader, rows) => {
                let held = reader.null_count(column)?;
                Ok(Some(held.saturating_add(rows.null_count(column)? as u64)))
            }
        }
    }

    /// The smallest and the largest value of one string column, when the rows are stored somewhere
    /// that already knows.
    ///
    /// A file reads the two ends of the sorted order beside its dictionary. A table in memory reads
    /// the two ends of the values its tally holds, which is an answer while the column is under
    /// `brew_storage::TALLY_VALUES` distinct values. Both are the case the zone maps cannot cover:
    /// a string column's ends are allowed to be wider than its rows, so `exact_extremes` refuses
    /// them and what is left is reading every row.
    pub fn text_extremes(&self, column: usize) -> Result<Option<(Value, Value)>> {
        match self {
            Self::Memory(rows) => rows.text_extremes(column),
            Self::Native(reader) => reader.text_extremes(column),
            // Widening one half's pair with the other's would mean ordering two values, and a
            // value here is not ordered, which is what the kernels are for. Both ends of a string
            // column are a read of the column away, so saying nothing costs the caller that.
            Self::Grown(_, _) | Self::Masked(..) => Ok(None),
        }
    }

    /// The smallest and the largest value of one column, when every chunk or stripe of it wrote ends
    /// it had really looked at.
    pub fn exact_extremes(&self, column: usize) -> Result<Option<(Bound, Bound)>> {
        match self {
            Self::Memory(rows) => rows.exact_extremes(column),
            Self::Native(reader) => reader.exact_extremes(column),
            // The same as the pair above, and this one is asked of every column rather than of the
            // string ones, so it is the one worth folding in when a bound learns how to widen.
            Self::Grown(_, _) | Self::Masked(..) => Ok(None),
        }
    }

    /// How many rows of one column are coded into a dictionary and how many rows there are, for
    /// an in memory table. A file and a table grown past one say nothing, since what their parts
    /// are coded as is only known once they are read.
    pub fn dictionary_rows(&self, column: usize) -> Result<Option<(usize, usize)>> {
        match self {
            Self::Memory(rows) => rows.dictionary_rows(column).map(Some),
            Self::Native(_) | Self::Grown(_, _) | Self::Masked(..) => Ok(None),
        }
    }

    /// The sum of one integer column and the rows that went into it, from the zone maps of an in
    /// memory table or the directory of a file.
    pub fn exact_sum(&self, column: usize) -> Result<Option<(i128, u64)>> {
        match self {
            Self::Memory(rows) => rows.exact_sum(column),
            Self::Native(reader) => reader.exact_sum(column),
            // The file's sum less what the rows it records as gone held, while those are all the
            // rows gone. A delete since then has taken rows nobody counted, and rows appended since
            // are rows nobody counted either.
            Self::Masked(_, _, tail) if !tail.is_empty() => Ok(None),
            Self::Masked(reader, gone, _) => {
                let Some(stored) = reader.gone().filter(|stored| stored.total == gone.total())
                else {
                    return Ok(None);
                };
                // An update wrote values the file did not add up.
                if gone.touched(column) {
                    return Ok(None);
                }
                let (Some((held, counted)), Some(Some((lost, fewer)))) =
                    (reader.exact_sum(column)?, stored.sums.get(column).copied())
                else {
                    return Ok(None);
                };
                Ok(held.checked_sub(lost).zip(counted.checked_sub(fewer)))
            }
            // A sum and a row count both add, so the pair adds, and an answer needs both halves
            // because a sum over some of the rows is not a sum over the table.
            Self::Grown(reader, rows) => {
                match (reader.exact_sum(column)?, rows.exact_sum(column)?) {
                    (Some((held, counted)), Some((added, more))) => Ok(held
                        .checked_add(added)
                        .map(|total| (total, counted.saturating_add(more)))),
                    _ => Ok(None),
                }
            }
        }
    }

    /// Sparse numeric frequency candidate rows from a committed native snapshot.
    ///
    /// A file only, and deliberately. What this reports is the row ordinals a bounded candidate set
    /// covers, so a caller can fetch those rows rather than the column, together with a bound on
    /// the values that did not make the set. A table in memory has neither half to give. It keeps
    /// no ordinals per value, and keeping them would mean a row list per value, which grows with
    /// the rows and is the one thing the cap in `brew_storage::tally` exists to rule out. It also
    /// has no values that did not make the set: its list is every value the column holds or it is
    /// nothing at all, so the bound would always be zero and a caller wanting what this is for
    /// wants [`Rows::exact_frequencies`], which answers it outright.
    pub fn frequency_occurrences(&self, column: usize) -> Result<Option<FrequencyOccurrences>> {
        match self {
            Self::Memory(_) => Ok(None),
            Self::Native(reader) => reader.frequency_occurrences(column),
            // The ordinals a candidate set covers are ordinals of the file, and the table's rows
            // are no longer numbered the way the file numbers them once there are more of them.
            Self::Grown(_, _) | Self::Masked(..) => Ok(None),
        }
    }

    /// One dictionary column's synopsis as the codes its parts carry.
    ///
    /// A file only, for the reason [`Self::frequency_occurrences`] gives: the codes are the file's,
    /// and rows appended since are neither counted in the synopsis nor coded against it.
    pub fn frequency_codes(&self, column: usize) -> Result<Option<FrequencyCodes>> {
        match self {
            Self::Native(reader) => reader.frequency_codes(column),
            Self::Memory(_) | Self::Grown(_, _) | Self::Masked(..) => Ok(None),
        }
    }

    /// The codes of the rows whose dictionary column holds one of `codes`, each with the signed
    /// value of `other` at the same row, and the dictionary the codes index.
    ///
    /// Every part is read, but for its codes and the one other column, which is what a filter on
    /// the column costs without its strings. The parts are split across threads, since a table of
    /// a million rows is a thousand of them. `None` when the table is not a file, a part of the
    /// column is not written against the one dictionary the rest are, or `other` is not signed.
    pub fn coded_rows(
        &self,
        column: usize,
        other: usize,
        codes: &[u32],
    ) -> Result<Option<CodedRows>> {
        let Self::Native(reader) = self else { return Ok(None) };
        let Some(&most) = codes.iter().max() else { return Ok(None) };
        let mut wanted = vec![false; most as usize + 1];
        for &code in codes {
            wanted[code as usize] = true;
        }
        let parts = reader.parts();
        let workers =
            std::thread::available_parallelism().map_or(1, usize::from).min(8).min(parts).max(1);
        let each = parts.div_ceil(workers);
        let columns = [column, other];
        let (wanted, columns) = (&wanted, &columns);
        let found = std::thread::scope(|scope| {
            let handles = (0..workers)
                .map(|worker| {
                    let parts = worker * each..((worker + 1) * each).min(parts);
                    scope.spawn(move || Self::coded_parts(reader.as_ref(), columns, wanted, parts))
                })
                .collect::<Vec<_>>();
            handles
                .into_iter()
                .map(|handle| {
                    handle.join().map_err(|_| Error::internal("a coded row worker panicked"))?
                })
                .collect::<Result<Vec<_>>>()
        })?;
        let mut rows = CodedRows::default();
        let mut dictionary: Option<Arc<Vector>> = None;
        for found in found {
            let Some((held, found)) = found else { return Ok(None) };
            match (&dictionary, held) {
                (Some(dictionary), Some(held)) if !Arc::ptr_eq(dictionary, &held) => {
                    return Ok(None);
                }
                (None, Some(held)) => dictionary = Some(held),
                _ => {}
            }
            rows.codes.extend(found.codes);
            rows.others.extend(found.others);
        }
        Ok(dictionary.map(|dictionary| CodedRows { dictionary: Some(dictionary), ..rows }))
    }

    /// One worker's share of [`Rows::coded_rows`], the parts in `parts` read in order.
    fn coded_parts(
        reader: &dyn PersistedTable,
        columns: &[usize],
        wanted: &[bool],
        parts: std::ops::Range<usize>,
    ) -> Result<Option<(Option<Arc<Vector>>, CodedRows)>> {
        let mut rows = CodedRows::default();
        let mut dictionary: Option<Arc<Vector>> = None;
        for part in parts {
            let held = reader.read_part(part, columns)?;
            let vector = held.column(0)?;
            let Some((part_codes, values)) = vector.stable_dictionary_parts() else {
                return Ok(None);
            };
            match &dictionary {
                Some(held) if !Arc::ptr_eq(held, values) => return Ok(None),
                Some(_) => {}
                None => dictionary = Some(Arc::clone(values)),
            }
            let other = held.column(1)?;
            for (row, &code) in part_codes.iter().enumerate() {
                if !wanted.get(code as usize).copied().unwrap_or(false) || vector.is_null_at(row) {
                    continue;
                }
                rows.codes.push(code);
                if other.is_null_at(row) {
                    rows.others.push(None);
                } else {
                    let Some(value) = other.signed_at(row) else { return Ok(None) };
                    rows.others.push(Some(value));
                }
            }
        }
        Ok(Some((dictionary, rows)))
    }

    /// Query-specific pair leaders are not used, including in older native files.
    pub fn top_pair_frequencies(
        &self,
        _first: usize,
        _second: usize,
        _top: usize,
    ) -> Result<Option<PairFrequencyCounts>> {
        Ok(None)
    }

    /// Reads a signed column and a stable-dictionary column at sorted native row ordinals.
    ///
    /// Unlike [`Self::rows_at`], this may answer more than one vector of positions. It returns raw
    /// values and codes rather than manufacturing an oversized chunk, resolves the part locations
    /// once for the whole request, and lets the two independent columns read in parallel.
    pub fn stable_pair_codes_at(
        &self,
        first: usize,
        second: usize,
        ordinals: &[u64],
    ) -> Result<Option<StablePairCodes>> {
        let Self::Native(reader) = self else { return Ok(None) };
        let (locations, dense) = Self::native_locations(reader.as_ref(), ordinals)?;
        let (first, coded) = std::thread::scope(|scope| {
            let first =
                scope.spawn(|| Self::read_native_signed(reader.as_ref(), first, &locations, dense));
            let coded =
                scope.spawn(|| Self::read_native_codes(reader.as_ref(), second, &locations, dense));
            let first = first
                .join()
                .map_err(|_| Error::internal("a signed sparse-fetch worker panicked"))??;
            let coded = coded
                .join()
                .map_err(|_| Error::internal("a code sparse-fetch worker panicked"))??;
            Ok::<_, Error>((first, coded))
        })?;
        let Some((second, dictionary)) = coded else { return Ok(None) };
        Ok(Some(StablePairCodes { first, second, dictionary }))
    }

    /// Reads one stable-dictionary column at sorted native row ordinals without its string values.
    pub fn stable_codes_at(&self, column: usize, ordinals: &[u64]) -> Result<Option<StableCodes>> {
        let Self::Native(reader) = self else { return Ok(None) };
        let (locations, dense) = Self::native_locations(reader.as_ref(), ordinals)?;
        Self::read_native_codes(reader.as_ref(), column, &locations, dense)
    }

    fn native_locations(
        reader: &dyn PersistedTable,
        ordinals: &[u64],
    ) -> Result<(Vec<(usize, usize)>, bool)> {
        let mut ends = Vec::with_capacity(reader.parts());
        let mut end = 0_usize;
        for part in 0..reader.parts() {
            end = end.saturating_add(reader.part_rows(part));
            ends.push(end);
        }
        let mut locations = Vec::with_capacity(ordinals.len());
        for &ordinal in ordinals {
            let ordinal = usize::try_from(ordinal)
                .map_err(|_| Error::internal("row ordinal does not fit this platform"))?;
            let part = ends.partition_point(|&end| end <= ordinal);
            if part == ends.len() {
                return Err(Error::internal("row ordinal is past the table"));
            }
            let start = part.checked_sub(1).map_or(0, |before| ends[before]);
            locations.push((part, ordinal - start));
        }
        let distinct = locations
            .iter()
            .enumerate()
            .filter(|&(at, location)| at == 0 || locations[at - 1].0 != location.0)
            .count();
        let dense = distinct.saturating_mul(8) >= reader.parts();
        Ok((locations, dense))
    }

    fn read_native_signed(
        reader: &dyn PersistedTable,
        column: usize,
        locations: &[(usize, usize)],
        dense: bool,
    ) -> Result<Vec<Option<i128>>> {
        let mut values = Vec::with_capacity(locations.len());
        let mut from = 0;
        while from < locations.len() {
            let part = locations[from].0;
            let mut upto = from + 1;
            while upto < locations.len() && locations[upto].0 == part {
                upto += 1;
            }
            let held = if dense {
                reader.read_part(part, &[column])?
            } else {
                reader.read_part_sparse(part, &[column])?
            };
            let vector = held.column(0)?;
            for &(_, row) in &locations[from..upto] {
                if vector.is_null_at(row) {
                    values.push(None);
                } else {
                    values.push(Some(vector.signed_at(row).ok_or_else(|| {
                        Error::internal("a signed sparse-fetch value has no signed representation")
                    })?));
                }
            }
            from = upto;
        }
        Ok(values)
    }

    fn read_native_codes(
        reader: &dyn PersistedTable,
        column: usize,
        locations: &[(usize, usize)],
        dense: bool,
    ) -> Result<Option<StableCodes>> {
        let mut codes = Vec::with_capacity(locations.len());
        let mut dictionary = None;
        let mut from = 0;
        while from < locations.len() {
            let part = locations[from].0;
            let mut upto = from + 1;
            while upto < locations.len() && locations[upto].0 == part {
                upto += 1;
            }
            let held = if dense {
                reader.read_part(part, &[column])?
            } else {
                reader.read_part_sparse(part, &[column])?
            };
            let vector = held.column(0)?;
            let Some((part_codes, values)) = vector.stable_dictionary_parts() else {
                return Ok(None);
            };
            if dictionary.as_ref().is_some_and(|held| !Arc::ptr_eq(held, values)) {
                return Ok(None);
            }
            if dictionary.is_none() {
                dictionary = Some(Arc::clone(values));
            }
            for &(_, row) in &locations[from..upto] {
                codes.push((!vector.is_null_at(row)).then(|| part_codes[row]));
            }
            from = upto;
        }
        Ok(dictionary.map(|dictionary| (codes, dictionary)))
    }

    /// Number of rows in one independently readable chunk.
    pub fn chunk_len(&self, at: usize) -> Result<usize> {
        Ok(match self {
            Self::Memory(rows) => rows
                .chunk_len(at)
                .ok_or_else(|| Error::internal("row ordinal names a missing chunk"))?,
            Self::Native(reader) => {
                if at >= reader.parts() {
                    return Err(Error::internal("row ordinal names a missing part"));
                }
                reader.part_rows(at)
            }
            Self::Masked(reader, gone, _) if at < reader.parts() => {
                reader.part_rows(at) - gone.lost(at)
            }
            Self::Grown(reader, _) if at < reader.parts() => reader.part_rows(at),
            Self::Grown(reader, rows) | Self::Masked(reader, _, rows) => rows
                .chunk_len(at - reader.parts())
                .ok_or_else(|| Error::internal("row ordinal names a missing chunk"))?,
        })
    }

    /// Reads selected rows by table-wide ordinal in the order requested.
    pub fn rows_at(
        &self,
        types: &[LogicalType],
        columns: &[usize],
        ordinals: &[u64],
    ) -> Result<Chunk> {
        if columns.len() != types.len() {
            return Err(Error::internal("a row fetch has a different number of columns and types"));
        }
        if let Self::Native(reader) = self {
            return Self::native_rows_at(reader.as_ref(), types, columns, ordinals);
        }
        let mut values = vec![Vec::with_capacity(ordinals.len()); columns.len()];
        let mut cached: Option<(usize, Chunk)> = None;
        for &ordinal in ordinals {
            let ordinal = usize::try_from(ordinal)
                .map_err(|_| Error::internal("row ordinal does not fit this platform"))?;
            let mut start = 0_usize;
            let mut found = None;
            for chunk in 0..self.chunk_count() {
                let len = self.chunk_len(chunk)?;
                if ordinal < start.saturating_add(len) {
                    found = Some((chunk, ordinal - start));
                    break;
                }
                start = start.saturating_add(len);
            }
            let (chunk, row) =
                found.ok_or_else(|| Error::internal("row ordinal is past the table"))?;
            if cached.as_ref().is_none_or(|(held, _)| *held != chunk) {
                cached = Some((chunk, self.read(chunk, columns)?));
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

    /// Reads a native row fetch across all requested parts and columns in one worker fan-out.
    ///
    /// Ordinary scans already parallelize by part in the pipeline above the reader. A late fetch is
    /// deliberately one pipeline instance and commonly asks for all hundred ClickBench columns from
    /// rows in several parts. Keeping the workers alive across those parts avoids a scoped thread
    /// launch and join for every winning part.
    fn native_rows_at(
        reader: &dyn PersistedTable,
        types: &[LogicalType],
        columns: &[usize],
        ordinals: &[u64],
    ) -> Result<Chunk> {
        if columns.is_empty() {
            return Chunk::with_rows(Vec::new(), ordinals.len());
        }
        let mut ends = Vec::with_capacity(reader.parts());
        let mut end = 0_usize;
        for part in 0..reader.parts() {
            end = end.saturating_add(reader.part_rows(part));
            ends.push(end);
        }
        let mut locations = Vec::with_capacity(ordinals.len());
        for &ordinal in ordinals {
            let ordinal = usize::try_from(ordinal)
                .map_err(|_| Error::internal("row ordinal does not fit this platform"))?;
            let part = ends.partition_point(|&end| end <= ordinal);
            if part == ends.len() {
                return Err(Error::internal("row ordinal is past the table"));
            }
            let start = part.checked_sub(1).map_or(0, |before| ends[before]);
            locations.push((part, ordinal - start));
        }
        // A fetch that reaches most of the table is cheaper read a whole stripe page at a time,
        // because the winners in one stripe then cost one read rather than one read a part. A fetch
        // that reaches a handful of rows is not, because a page is sixty four parts wide and it
        // would be reading all of them to use one. An eighth of the parts is where the bytes a page
        // read wastes stop being worth the calls it saves.
        let mut distinct = 0_usize;
        for (at, location) in locations.iter().enumerate() {
            if at == 0 || locations[at - 1].0 != location.0 {
                distinct += 1;
            }
        }
        let dense = distinct.saturating_mul(8) >= reader.parts();
        const MIN_COLUMNS_PER_WORKER: usize = 16;
        const MAX_WORKERS: usize = 8;
        // A wide fetch amortizes a worker over its columns. A narrow fetch over a full vector of
        // scattered rows amortizes it over the parts each column has to read instead, and keeping
        // two such columns on one worker made a certified pair lookup twice as serial as its data.
        let workers = if locations.len() >= VECTOR_SIZE / 2 {
            columns.len().min(MAX_WORKERS)
        } else {
            columns.len().div_ceil(MIN_COLUMNS_PER_WORKER).min(MAX_WORKERS)
        };
        if workers <= 1 {
            let vectors = Self::read_native_columns(reader, columns, types, &locations, dense)?;
            return Chunk::with_rows(vectors, ordinals.len());
        }
        let width = columns.len().div_ceil(workers);
        let locations = &locations;
        let pieces = std::thread::scope(|scope| {
            let handles = columns
                .chunks(width)
                .zip(types.chunks(width))
                .map(|(columns, types)| {
                    scope.spawn(move || {
                        Self::read_native_columns(reader, columns, types, locations, dense)
                    })
                })
                .collect::<Vec<_>>();
            handles
                .into_iter()
                .map(|handle| {
                    handle
                        .join()
                        .map_err(|_| Error::internal("a native row fetch worker panicked"))?
                })
                .collect::<Result<Vec<_>>>()
        })?;
        let mut vectors = Vec::with_capacity(columns.len());
        for piece in pieces {
            vectors.extend(piece);
        }
        Chunk::with_rows(vectors, ordinals.len())
    }

    fn read_native_columns(
        reader: &dyn PersistedTable,
        columns: &[usize],
        types: &[LogicalType],
        locations: &[(usize, usize)],
        dense: bool,
    ) -> Result<Vec<Vector>> {
        let mut pieces = (0..columns.len()).map(|_| Vec::new()).collect::<Vec<Vec<Vector>>>();
        let mut from = 0;
        while from < locations.len() {
            let part = locations[from].0;
            let mut upto = from + 1;
            while upto < locations.len() && locations[upto].0 == part {
                upto += 1;
            }
            let selected = locations[from..upto]
                .iter()
                .map(|&(_, row)| {
                    u32::try_from(row)
                        .map_err(|_| Error::internal("a row within a part exceeds u32"))
                })
                .collect::<Result<Vec<_>>>()?;
            // Rows asked for in order are read at those rows alone, which for a compressed string
            // page is decompressing them and not the rest of the part.
            if selected.windows(2).all(|pair| pair[0] < pair[1]) {
                let held = reader.read_rows(part, columns, &selected, dense)?;
                for (at, pieces) in pieces.iter_mut().enumerate() {
                    pieces.push(held.column(at)?.clone());
                }
                from = upto;
                continue;
            }
            let held = if dense {
                reader.read_part(part, columns)?
            } else {
                reader.read_part_sparse(part, columns)?
            };
            for (at, pieces) in pieces.iter_mut().enumerate() {
                pieces.push(held.column(at)?.gather(&selected)?);
            }
            from = upto;
        }
        pieces
            .into_iter()
            .zip(types)
            .map(|(pieces, ty)| {
                if let Some(vector) = concat(ty, &pieces)? {
                    return Ok(vector);
                }
                let values = pieces
                    .iter()
                    .flat_map(|piece| (0..piece.len()).map(|row| piece.value_at(row)))
                    .collect::<Vec<_>>();
                Vector::from_values(ty.clone(), &values)
            })
            .collect()
    }

    /// Column types.
    #[must_use]
    pub fn types(&self) -> Vec<LogicalType> {
        match self {
            Self::Memory(rows) => rows.types().to_vec(),
            Self::Native(reader) | Self::Grown(reader, _) | Self::Masked(reader, ..) => {
                reader.fields().iter().map(|field| field.ty.clone()).collect()
            }
        }
    }

    /// Total row count.
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Memory(rows) => rows.len(),
            Self::Native(reader) => reader.row_count(),
            Self::Grown(reader, rows) => reader.row_count().saturating_add(rows.len()),
            Self::Masked(reader, gone, rows) => {
                reader.row_count().saturating_sub(gone.total()).saturating_add(rows.len())
            }
        }
    }

    /// Whether there are no rows.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether these rows are all already in a committed native snapshot.
    ///
    /// False for a table that has rows in memory beside the file, which is what makes a checkpoint
    /// write that table again rather than carry the file's generation forward and lose them.
    #[must_use]
    pub fn is_native(&self) -> bool {
        matches!(self, Self::Native(_))
    }

    /// The rows of a committed file, with the rows the file records as gone taken out.
    ///
    /// # Errors
    ///
    /// If what the file records names a part it does not have.
    pub fn of_file(reader: Arc<dyn PersistedTable>) -> Result<Self> {
        let Some(stored) = reader.gone() else { return Ok(Self::Native(reader)) };
        let gone = Gone::stored(reader.parts(), stored)?;
        Ok(Self::masked(reader, Arc::new(gone)))
    }

    /// Whether the file behind these rows already says everything about them, so a checkpoint
    /// carries the table forward as it is. A table some rows were deleted from counts once the file
    /// records those rows as gone.
    #[must_use]
    pub fn is_stored(&self) -> bool {
        match self {
            Self::Native(_) => true,
            // The rows gone only ever grow from what the file recorded, so the same count is the
            // same rows. Rows appended since are not in the file at all.
            Self::Masked(reader, gone, rows) => {
                rows.is_empty()
                    && !gone.is_fresh()
                    && reader.gone().map_or(0, |stored| stored.total) == gone.total()
            }
            Self::Memory(_) | Self::Grown(..) => false,
        }
    }

    /// Whether [`Self::marks`] has a record to hand back, without reading anything for it.
    #[must_use]
    pub fn markable(&self) -> bool {
        matches!(self, Self::Masked(reader, gone, rows)
            if rows.is_empty() && !self.is_stored() && Self::few_gone(reader.as_ref(), gone))
    }

    /// Whether few enough of the file's rows are gone or written over for a checkpoint to write
    /// down which, rather than write the rest of the table again. See [`Self::marks`].
    fn few_gone(reader: &dyn PersistedTable, gone: &Gone) -> bool {
        gone.total() * 2 <= reader.row_count()
            && gone.patched_rows() * PATCHED_SHARE <= reader.row_count()
    }

    /// Whether these are a file's rows with some gone and rows appended since, which a checkpoint
    /// writes by extending the file and marking the gone rows again.
    fn extends_marked(&self) -> bool {
        matches!(self, Self::Masked(reader, gone, rows)
            if !rows.is_empty() && Self::few_gone(reader.as_ref(), gone))
    }

    /// For a table whose file is still the one it was read from and some of whose rows a delete
    /// took out since the file last said, every row gone from it, for a checkpoint to write down
    /// beside the file rather than write the rest of the table again.
    ///
    /// The rows an update wrote over go with it, see `PATCHED_SHARE`.
    ///
    /// A table with rows appended since has a record too, for the checkpoint that extends it, see
    /// [`Self::grown_from`].
    ///
    /// `None` once half the file's rows are gone. The gone rows still take their space in the
    /// file, and past that point writing the rest of the table again is what gives it back, at a
    /// cost no more than the rows that are left.
    ///
    /// The record carries what the gone rows held of each integer column the file keeps a sum
    /// of, so a sum over what is left is still answered without reading the table.
    ///
    /// # Errors
    ///
    /// If a part the new rows went from does not read back.
    pub fn marks(&self) -> Result<Option<GoneRows>> {
        match self {
            Self::Masked(reader, gone, _) if self.markable() || self.extends_marked() => {
                let mut marks = gone.marks();
                marks.sums = reader.gone_sums(&marks, reader.gone())?;
                Ok(Some(marks))
            }
            _ => Ok(None),
        }
    }

    /// For rows appended to a committed native snapshot, how many rows and parts the snapshot
    /// holds. The parts after those are the appended rows, which is all a checkpoint that keeps
    /// the snapshot's stripes has to write.
    ///
    /// The same for a file some rows are gone from, while [`Self::marks`] says which, so the
    /// checkpoint writes the rows appended and the record and not the rest of the table.
    #[must_use]
    pub fn grown_from(&self) -> Option<(usize, usize)> {
        match self {
            Self::Grown(reader, _) => Some((reader.row_count(), reader.parts())),
            Self::Masked(reader, ..) if self.extends_marked() => {
                Some((reader.row_count(), reader.parts()))
            }
            Self::Memory(_) | Self::Native(_) | Self::Masked(..) => None,
        }
    }

    /// The rows a `DELETE` took out of the file behind this table, when it has one and some are.
    #[must_use]
    pub fn gone(&self) -> Option<&Gone> {
        match self {
            Self::Masked(_, gone, _) => Some(gone),
            Self::Memory(_) | Self::Native(_) | Self::Grown(..) => None,
        }
    }

    /// `column` laid end to end by a statement before this one, when the table is one file and the
    /// file's reader still holds it. See [`PersistedTable::hold_whole`].
    #[must_use]
    pub fn held_whole(&self, column: usize) -> Option<Arc<Vector>> {
        self.stored()?.held_whole(column)
    }

    /// Hands `whole` to the file's reader to hold for the statements after this one, when the table
    /// is one file. A table with rows in memory beside its file is not the file's column, so it is
    /// held by nobody.
    pub fn hold_whole(&self, column: usize, whole: &Arc<Vector>) {
        if let Some(reader) = self.stored() {
            reader.hold_whole(column, whole);
        }
    }

    /// The file these rows were read from, whose parts come first, and its rows gone since, when
    /// the rows are of a file.
    pub fn file(&self) -> Option<(&dyn PersistedTable, Option<&Gone>)> {
        match self {
            Self::Native(reader) | Self::Grown(reader, _) => Some((reader.as_ref(), None)),
            Self::Masked(reader, gone, _) => Some((reader.as_ref(), Some(gone))),
            Self::Memory(_) => None,
        }
    }

    /// Number of independently readable chunks or parts.
    #[must_use]
    pub fn chunk_count(&self) -> usize {
        match self {
            Self::Memory(rows) => rows.chunk_count(),
            Self::Native(reader) => reader.parts(),
            Self::Grown(reader, rows) | Self::Masked(reader, _, rows) => {
                reader.parts().saturating_add(rows.chunk_count())
            }
        }
    }

    /// The parts of each stripe, in the same numbering [`Self::read`] takes.
    ///
    /// A scan uses it to hand a whole stripe to one worker instead of handing its parts to whoever
    /// asks first. An in memory table answers its row groups here, because a group and a stripe are
    /// the same thing to a scan: a run of chunks that were written together and can be ruled out
    /// together. It used to answer nothing, and a scan of it was handed a morsel per chunk.
    #[must_use]
    pub fn stripe_parts(&self) -> Vec<std::ops::Range<usize>> {
        match self {
            Self::Memory(rows) => rows.group_parts(),
            Self::Native(reader) => reader.stripe_parts(),
            // The file's stripes and then the row groups of what arrived since, moved up by the
            // parts in front of them so that a range here still names parts [`Self::read`] takes.
            Self::Grown(reader, rows) | Self::Masked(reader, _, rows) => {
                let parts = reader.parts();
                let mut stripes = reader.stripe_parts();
                stripes.extend(
                    rows.group_parts()
                        .into_iter()
                        .map(|group| group.start + parts..group.end + parts),
                );
                stripes
            }
        }
    }

    /// How many rows one stripe holds, in the numbering [`Self::stripe_parts`] hands back.
    ///
    /// The number a scan divides its work by, and it comes off the directory on both sides rather
    /// than out of a walk over [`Self::chunk_len`]. Both sides were already holding it.
    #[must_use]
    pub fn stripe_rows(&self, stripe: usize) -> usize {
        match self {
            Self::Memory(rows) => rows.group_rows(stripe),
            Self::Native(reader) => reader.stripe_rows(stripe),
            Self::Masked(reader, gone, rows) => {
                let held = self.stripes_in_file();
                if stripe >= held {
                    return rows.group_rows(stripe - held);
                }
                let lost = reader
                    .stripe_parts()
                    .get(stripe)
                    .map_or(0, |parts| parts.clone().map(|part| gone.lost(part)).sum());
                reader.stripe_rows(stripe) - lost
            }
            Self::Grown(reader, rows) => {
                let held = self.stripes_in_file();
                if stripe < held {
                    reader.stripe_rows(stripe)
                } else {
                    rows.group_rows(stripe - held)
                }
            }
        }
    }

    /// Asks a native reader to keep `stripes` stripes of every column it reads.
    ///
    /// Nothing for an in memory table, which holds all of its chunks anyway.
    pub fn keep_stripes(&self, stripes: usize) {
        match self {
            Self::Memory(_) => {}
            Self::Native(reader) | Self::Grown(reader, _) | Self::Masked(reader, ..) => {
                reader.keep_stripes(stripes);
            }
        }
    }

    /// Reads only projected columns.
    pub fn read(&self, at: usize, columns: &[usize]) -> Result<Chunk> {
        match self {
            Self::Memory(rows) => rows.read(at, columns),
            Self::Native(reader) => reader.read_part(at, columns),
            Self::Masked(reader, _, rows) if at >= reader.parts() => {
                rows.read(at - reader.parts(), columns)
            }
            Self::Masked(reader, gone, rows) => {
                let read = reader.read_part(at, columns)?;
                let part = Self::patched(reader.as_ref(), gone, at, columns, read, None)?;
                let part = match Self::live(reader.as_ref(), gone, at) {
                    // Gathered rather than selected, so what a checkpoint writes from it is a plain
                    // column and not a window onto the rows it is leaving behind.
                    Some(live) => {
                        let mut columns = Vec::with_capacity(part.width());
                        for column in 0..part.width() {
                            columns.push(part.column(column)?.gather(&live)?);
                        }
                        Chunk::with_rows(columns, live.len())?
                    }
                    None => part,
                };
                // Without the file's codes once rows arrived since, for the reason a grown
                // table's parts are.
                Ok(if rows.is_empty() { part } else { part.loosened() })
            }
            // A part of the file keeps the file's string codes, and they are not the codes of the
            // rows that arrived since, which have none. A caller told the codes were stable would
            // count the file's rows by code and never meet the others.
            Self::Grown(reader, rows) => {
                if at < reader.parts() {
                    reader.read_part(at, columns).map(Chunk::loosened)
                } else {
                    rows.read(at - reader.parts(), columns)
                }
            }
        }
    }

    /// Reads only selected positions of one part and the requested columns.
    ///
    /// A native reader can avoid decoding a whole string page when an earlier predicate left only
    /// a few positions, and it does not keep the stripe's pages, since a caller reading sparsely
    /// reaches only a few parts of a stripe. The other stores use their ordinary part read and
    /// gather the same rows.
    pub fn read_selected(&self, at: usize, columns: &[usize], positions: &[u32]) -> Result<Chunk> {
        self.read_rows_of(at, columns, positions, false)
    }

    /// Reads the requested columns of one part at the rows `positions` names, which rise.
    ///
    /// For a scan that read some columns first and ran its filters over them, and now wants the
    /// rest only for the rows it kept. Unlike [`Self::read_selected`] a native reader keeps the
    /// stripe's pages, because the scan goes on to read the next part of the same stripe.
    pub fn read_rows(&self, at: usize, columns: &[usize], positions: &[u32]) -> Result<Chunk> {
        self.read_rows_of(at, columns, positions, true)
    }

    fn read_rows_of(
        &self,
        at: usize,
        columns: &[usize],
        positions: &[u32],
        whole: bool,
    ) -> Result<Chunk> {
        match self {
            Self::Native(reader) => reader.read_rows(at, columns, positions, whole),
            // A part of the rows appended since is read the way a table in memory reads one.
            Self::Masked(reader, _, rows) if at >= reader.parts() => {
                rows.read_rows(at - reader.parts(), columns, positions)
            }
            // The positions count the rows left, and the file counts every row it wrote.
            // The rows an update wrote are laid over only the rows read.
            Self::Masked(reader, gone, rows) => {
                let held = match Self::live(reader.as_ref(), gone, at) {
                    Some(live) => {
                        let mut held = Vec::with_capacity(positions.len());
                        for &position in positions {
                            held.push(*live.get(position as usize).ok_or_else(|| {
                                Error::internal("a selection keeps a row past its part")
                            })?);
                        }
                        Cow::Owned(held)
                    }
                    None => Cow::Borrowed(positions),
                };
                let part = reader.read_rows(at, columns, &held, whole)?;
                let part = Self::patched(reader.as_ref(), gone, at, columns, part, Some(&held))?;
                Ok(if rows.is_empty() { part } else { part.loosened() })
            }
            Self::Grown(reader, _) if at < reader.parts() => {
                reader.read_rows(at, columns, positions, whole).map(Chunk::loosened)
            }
            // Gathered where the rows are rather than out of the chunk read whole.
            Self::Memory(rows) => rows.read_rows(at, columns, positions),
            Self::Grown(reader, rows) => rows.read_rows(at - reader.parts(), columns, positions),
        }
    }

    /// The rows of one part whose string column `column` holds the pieces of one of `sequences` in
    /// order, or with `negated` the rows whose column holds none of them, nulls in neither, when
    /// the part can say without its strings being read. `None` when it cannot, which is every part
    /// but a compressed text page of a native file.
    ///
    /// # Errors
    ///
    /// As [`Self::read`].
    pub fn rows_holding(
        &self,
        at: usize,
        column: usize,
        sequences: &[Sequence],
        negated: bool,
    ) -> Result<Option<Vec<u32>>> {
        match self {
            Self::Native(reader) => reader.rows_holding(at, column, sequences, negated),
            Self::Grown(reader, _) if at < reader.parts() => {
                reader.rows_holding(at, column, sequences, negated)
            }
            Self::Memory(_) | Self::Grown(_, _) | Self::Masked(..) => Ok(None),
        }
    }

    /// The rows of one part whose string column `column` is one of `literals`, nulls not among
    /// them, when the part can say without its strings being read. `None` when it cannot, as for
    /// [`Self::rows_holding`].
    ///
    /// # Errors
    ///
    /// As [`Self::read`].
    pub fn rows_equal(
        &self,
        at: usize,
        column: usize,
        literals: &[&[u8]],
    ) -> Result<Option<Vec<u32>>> {
        match self {
            Self::Native(reader) => reader.rows_equal(at, column, literals),
            Self::Grown(reader, _) if at < reader.parts() => {
                reader.rows_equal(at, column, literals)
            }
            Self::Memory(_) | Self::Grown(_, _) | Self::Masked(..) => Ok(None),
        }
    }

    /// Whether statistics prove this chunk cannot match.
    #[must_use]
    pub fn skips(&self, at: usize, probes: &[Probe]) -> bool {
        match self {
            Self::Memory(rows) => rows.skips(at, probes),
            Self::Native(reader) => reader.skips(at, probes),
            Self::Masked(reader, _, rows) if at >= reader.parts() => {
                rows.skips(at - reader.parts(), probes)
            }
            Self::Masked(reader, gone, _) => {
                !gone.changes(at, probes.iter().map(|probe| probe.column))
                    && reader.skips(at, probes)
            }
            Self::Grown(reader, rows) => {
                if at < reader.parts() {
                    reader.skips(at, probes)
                } else {
                    rows.skips(at - reader.parts(), probes)
                }
            }
        }
    }

    /// Whether no row of chunk `at` can hold one of the `LIKE` pieces in `needles`, each with the
    /// table column it has to be in. See [`brew_storage::grams`].
    ///
    /// Only rows in memory keep grams, so a part of a file rules nothing out here.
    #[must_use]
    pub fn lacks(&self, at: usize, needles: &[(usize, Vec<u8>)], workers: usize) -> bool {
        match self {
            Self::Memory(rows) => rows.lacks(at, needles, workers),
            Self::Native(_) => false,
            Self::Grown(reader, rows) | Self::Masked(reader, _, rows) => {
                at >= reader.parts() && rows.lacks(at - reader.parts(), needles, workers)
            }
        }
    }

    /// The stored range of one table column over chunk `at`, or `None` where nothing was stored.
    #[must_use]
    pub fn range_of(&self, at: usize, column: usize) -> Option<Range> {
        let memory = |rows: &MemoryTable, at| rows.zone(at)?.column(column).cloned();
        match self {
            Self::Memory(rows) => memory(rows, at),
            Self::Native(reader) => reader.part_range(at, column),
            Self::Masked(reader, _, rows) if at >= reader.parts() => {
                memory(rows, at - reader.parts())
            }
            Self::Masked(reader, gone, _) => {
                (!gone.changes(at, [column])).then(|| reader.part_range(at, column)).flatten()
            }
            Self::Grown(reader, rows) => {
                if at < reader.parts() {
                    reader.part_range(at, column)
                } else {
                    memory(rows, at - reader.parts())
                }
            }
        }
    }

    /// Whether `rule` rules out chunk `at` from what the stored range of one table column says.
    ///
    /// For a test that is not a [`Probe`], which today is a join's build side keys as a set. A chunk
    /// with no range for the column is read, the same as for [`Self::skips`].
    #[must_use]
    pub fn ruled_by(&self, at: usize, column: usize, rule: &dyn Fn(&Range) -> bool) -> bool {
        let memory = |rows: &MemoryTable, at| {
            rows.zone(at).and_then(|zone| zone.column(column)).is_some_and(rule)
        };
        match self {
            Self::Memory(rows) => memory(rows, at),
            Self::Native(reader) => reader.ruled_by(at, column, rule),
            Self::Masked(reader, _, rows) if at >= reader.parts() => {
                memory(rows, at - reader.parts())
            }
            Self::Masked(reader, gone, _) => {
                !gone.changes(at, [column]) && reader.ruled_by(at, column, rule)
            }
            Self::Grown(reader, rows) => {
                if at < reader.parts() {
                    reader.ruled_by(at, column, rule)
                } else {
                    memory(rows, at - reader.parts())
                }
            }
        }
    }

    /// The same about a whole stripe, from the bounds that are already in memory.
    #[must_use]
    pub fn stripe_ruled_by(
        &self,
        stripe: usize,
        column: usize,
        rule: &dyn Fn(&Range) -> bool,
    ) -> bool {
        let memory = |rows: &MemoryTable, stripe| {
            rows.group_zone(stripe).is_some_and(|zone| zone.column(column).is_some_and(rule))
        };
        match self {
            Self::Memory(rows) => memory(rows, stripe),
            Self::Native(reader) => reader.stripe_ruled_by(stripe, column, rule),
            Self::Masked(_, _, rows) if stripe >= self.stripes_in_file() => {
                memory(rows, stripe - self.stripes_in_file())
            }
            Self::Masked(reader, gone, _) => {
                !Self::stripe_changed(reader.as_ref(), gone, stripe, std::iter::once(column))
                    && reader.stripe_ruled_by(stripe, column, rule)
            }
            Self::Grown(reader, rows) => {
                let held = self.stripes_in_file();
                if stripe < held {
                    reader.stripe_ruled_by(stripe, column, rule)
                } else {
                    memory(rows, stripe - held)
                }
            }
        }
    }

    /// Whether statistics prove every row of this chunk matches.
    ///
    /// The other side of [`Self::skips`], and what a scan holding the filter itself asks before it
    /// runs one. A chunk this answers `true` for is handed up as it was read.
    #[must_use]
    pub fn certain(&self, at: usize, probes: &[Probe]) -> bool {
        match self {
            Self::Memory(rows) => rows.certain(at, probes),
            Self::Native(reader) => reader.certain(at, probes),
            Self::Masked(reader, _, rows) if at >= reader.parts() => {
                rows.certain(at - reader.parts(), probes)
            }
            Self::Masked(reader, gone, _) => {
                !gone.changes(at, probes.iter().map(|probe| probe.column))
                    && reader.certain(at, probes)
            }
            Self::Grown(reader, rows) => {
                if at < reader.parts() {
                    reader.certain(at, probes)
                } else {
                    rows.certain(at - reader.parts(), probes)
                }
            }
        }
    }

    /// Whether the bounds of a whole stripe prove that none of it can match.
    ///
    /// This is the half of [`Self::skips`] that reads nothing, which is what makes it the one to ask
    /// when the question is where the work is rather than whether a part holds any. An in memory
    /// table answers it from the zone of the row group, in the same numbering
    /// [`Self::stripe_parts`] hands back.
    #[must_use]
    pub fn stripe_skips(&self, stripe: usize, probes: &[Probe]) -> bool {
        match self {
            Self::Memory(rows) => rows.group_skips(stripe, probes),
            Self::Native(reader) => reader.stripe_skips(stripe, probes),
            Self::Masked(_, _, rows) if stripe >= self.stripes_in_file() => {
                rows.group_skips(stripe - self.stripes_in_file(), probes)
            }
            Self::Masked(reader, gone, _) => {
                !Self::stripe_changed(
                    reader.as_ref(),
                    gone,
                    stripe,
                    probes.iter().map(|probe| probe.column),
                ) && reader.stripe_skips(stripe, probes)
            }
            Self::Grown(reader, rows) => {
                let held = self.stripes_in_file();
                if stripe < held {
                    reader.stripe_skips(stripe, probes)
                } else {
                    rows.group_skips(stripe - held, probes)
                }
            }
        }
    }

    /// The bounds this store keeps per part of itself, for the planner to ask.
    ///
    /// `None` for a table in memory. It has a zone map per chunk and they are as good as the
    /// stripe bounds a file holds, but a chunk is owned by the table rather than shared behind a
    /// reference count, so handing them to a plan means copying them once per statement bound.
    /// The file side has the query that needs this and is where it starts.
    #[must_use]
    pub fn zones(&self) -> Option<Arc<dyn Zones>> {
        match self {
            Self::Memory(_) => None,
            Self::Native(reader) => Some(reader.zones()),
            // The file's stripes are not the table's stripes any more, and a bound that covers some
            // of the rows is not a bound, so the planner is told nothing rather than told half.
            Self::Grown(_, _) | Self::Masked(..) => None,
        }
    }

    /// How many rows hold each value, for the planner to ask about one of them.
    ///
    /// The file half only. A table in memory has the lists too, but reaching them needs the column
    /// names and those are in the catalog entry rather than here, so [`Table::frequencies`] is what
    /// the binder asks and this is half of what it answers with.
    #[must_use]
    pub fn frequencies(&self) -> Option<Arc<dyn Frequencies>> {
        match self {
            Self::Memory(_) => None,
            Self::Native(reader) => Some(reader.frequencies()),
            Self::Grown(_, _) | Self::Masked(..) => None,
        }
    }

    /// How many distinct values each column holds, for the columns the file can say.
    ///
    /// Only the file, because this is the half that reads its own column names out of the stored
    /// schema. A table in memory does not have its names here, so [`Table::distincts`] is where the
    /// two are put together and it is what the binder asks.
    #[must_use]
    pub fn distincts(&self) -> Vec<(String, Stat<u64>)> {
        match self {
            Self::Memory(_) | Self::Grown(_, _) | Self::Masked(..) => Vec::new(),
            // A reader that cannot answer its own directory is a reader that will fail the scan a
            // moment later with the same error, and the planner is not the place to raise it. An
            // empty list reads back as a table nobody counted, which is where this started.
            Self::Native(reader) => reader.distincts(),
        }
    }

    /// What the file knows about its columns, gathered once for as long as it is open.
    ///
    /// `None` for a table in memory or one with rows grown past its file, which answer through
    /// [`Rows::distincts`] and the others instead because what they hold changes.
    #[must_use]
    pub fn facts(&self) -> Option<Arc<ColumnFacts>> {
        match self {
            Self::Memory(_) | Self::Grown(_, _) | Self::Masked(..) => None,
            Self::Native(reader) => Some(reader.facts()),
        }
    }

    /// The columns whose values never go down in row order and hold no null, by name.
    ///
    /// Only a file can say, because only a file keeps a summary of each column's order. A table in
    /// memory, or a file with rows grown past it, answers nothing, which reads back as a table whose
    /// order nobody knows.
    #[must_use]
    pub fn ascending(&self) -> Vec<String> {
        match self {
            Self::Memory(_) | Self::Grown(_, _) => Vec::new(),
            Self::Masked(_, _, rows) if !rows.is_empty() => Vec::new(),
            Self::Native(reader) => reader.ascending(),
            // Rows that never went down still do not once some of them are gone, and a column an
            // update wrote may well have.
            Self::Masked(reader, gone, _) => {
                let fields = reader.fields();
                reader
                    .ascending()
                    .into_iter()
                    .filter(|name| {
                        !fields
                            .iter()
                            .enumerate()
                            .any(|(at, field)| gone.touched(at) && field.name.eq_ignore_ascii_case(name))
                    })
                    .collect()
            }
        }
    }

    /// How many bytes a value of each string column takes on average, by name.
    ///
    /// Only a file can say, for the reason [`Rows::ascending`] gives. A column nobody can answer for
    /// is left out.
    #[must_use]
    pub fn widths(&self) -> Vec<(String, u64)> {
        match self {
            Self::Memory(_) | Self::Grown(_, _) => Vec::new(),
            Self::Masked(_, _, rows) if !rows.is_empty() => Vec::new(),
            Self::Native(reader) | Self::Masked(reader, ..) => reader.widths(),
        }
    }

    /// One whole in-memory chunk, used by checkpointing and tests.
    ///
    /// Owned rather than borrowed, because a chunk of an in memory table is a window cut out of its
    /// row group's pages rather than something the table is holding. The cut is a reference count
    /// bump per column and what a cut has to rewrite, so this is not the copy the signature used to
    /// promise it was not.
    #[must_use]
    pub fn chunk(&self, at: usize) -> Option<Chunk> {
        match self {
            Self::Memory(rows) => rows.chunk(at),
            Self::Native(_) => None,
            Self::Grown(reader, rows) | Self::Masked(reader, _, rows) => {
                at.checked_sub(reader.parts()).and_then(|at| rows.chunk(at))
            }
        }
    }
}



