//! What a sort hands its rows to, whether or not they fitted.
//!
//! A sort that fits keeps its answer as chunks and this is [`crate::operators::Buffered`] with a
//! different name. A sort that does not fit writes sorted runs to files as it goes, and then this
//! is the merge over them, which is the case the module exists for.
//!
//! # Why the merge is here and not in the sort
//!
//! Section 15.6 of `tenx/15-the-partitioned-write.md` is about a measurement. A sink's peak is
//! inside its own `finalize`, where it is holding its input and the answer it is assembling from
//! it at once, and nothing a downstream reader does can lower a peak the query is already past.
//! The drain that was tried first, where the buffer hands a chunk over instead of copying it, moved
//! the smallest limit a clustered SF1 load runs under by nothing at all, and a build that handed
//! the whole charge back the instant the buffer was filled moved it by nothing either.
//!
//! So an operator that wants to bound its memory cannot do it by being careful about what it hands
//! over. It has to never have the answer in hand, which means the merge runs as the rows are asked
//! for rather than before. That is what this is: a [`GlobalSourceState`] that holds one chunk per run and one
//! chunk of output, and reads the next piece of each run only when the one before it has gone.
//!
//! # What a run carries beside its rows
//!
//! One extra column, a fixed forty bytes: the normalized sort key of the row and then where the row
//! arrived, most significant byte first. Comparing two of those as bytes is comparing the rows the
//! way the sort compares them, key first and arrival settling a tie, so the merge needs no key
//! expressions, no evaluation and no types beyond the payload's own.
//!
//! The arrival is in there for the reason it is in the sort at all. It is unique per row and it is
//! the last thing compared, so no two rows are ever equal and the answer does not depend on how
//! many threads ran or, now, on where the spills happened to fall.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use brew_common::{Error, LogicalType, Result};
use brew_pipeline::GlobalSourceState;
use brew_pipeline::{Morsel, Progress};
use brew_vector::{Assembly, Chunk, Data, StringColumn, VECTOR_SIZE, Vector, concat};

use crate::operators::sort::runs::{Reader, Runs};

/// How many bytes of a run's ordering column are the normalized key.
pub(crate) const KEY: usize = crate::operators::sort::normal::WIDTH;

/// How wide a run's ordering column is: the key and then the arrival.
pub(crate) const ORDER: usize = KEY + 16;

/// How many rows a piece of a merge holds before the next key starts a new one.
///
/// A piece is a morsel, and the load under a clustered sort never lets a stripe span two of them,
/// so a piece is at least two full stripes wherever the keys allow it. Past that a bigger piece
/// only means fewer of them to spread over the threads.
const PIECE_ROWS: usize = 1 << 20;

/// One sorted run, and where in it each value of the leading key starts.
#[derive(Debug)]
pub(crate) struct Run {
    pub(crate) file: Runs,
    /// The run's stretches in key order, or `None` for a run whose leading key changes too often
    /// for its stretches to be worth listing.
    pub(crate) stretches: Option<Vec<Stretch>>,
}

/// The rows of one run that share a value of the leading sort key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Stretch {
    /// The normalized bytes of that value, which order the way the values do.
    pub(crate) key: Vec<u8>,
    /// The run's blocks those rows are in, which hold no other rows.
    pub(crate) blocks: Range<usize>,
    pub(crate) rows: usize,
}

/// The rows of a finished sort, however they ended up being held.
///
/// Cloning one gives another handle on the same rows and the same cursor, which is how the sink
/// half and the source half of a sort end up looking at the same thing.
#[derive(Debug, Clone)]
pub(crate) struct SortSource {
    stage: Arc<Mutex<Stage>>,
    handed: Arc<AtomicU64>,
    /// How many rows the sink reading this wants in one morsel, or zero for no wish. See
    /// [`GlobalSourceState::gather`].
    asked: Arc<AtomicUsize>,
}

/// Where a sort's answer is.
#[derive(Debug)]
enum Stage {
    /// Nothing has been handed over yet, which is every moment before the sort finalises.
    Waiting,
    /// It all fitted, so this is the answer.
    Held(Vec<Chunk>),
    /// It did not, so this is the runs it went to, cut into pieces that merge on their own.
    Merging(Arc<Pieces>),
}

/// A merge cut where the leading key changes, so that each piece is a merge of its own over one
/// stretch of every run and the pieces can run at once.
///
/// A run is sorted, so its rows for one value of the leading key are one stretch of it, and a
/// spilled run is cut into blocks at those places. A piece covering a range of values is then a
/// merge over a range of blocks of each run, and the pieces in key order are the whole answer in
/// order. That is what a clustered load needs, since its leading key is the partition and has a
/// few hundred values at most: one merge of every run was one thread encoding the whole table.
#[derive(Debug)]
struct Pieces {
    files: Vec<Arc<Runs>>,
    pieces: Vec<Mutex<Piece>>,
    types: Vec<LogicalType>,
}

/// How far one piece of a merge has got.
#[derive(Debug)]
enum Piece {
    /// Nothing read yet: the blocks of each run the piece covers, by the run's place in
    /// [`Pieces::files`].
    Waiting(Vec<(usize, Range<usize>)>),
    Merging(Merge),
    Spent,
}

impl Default for SortSource {
    fn default() -> Self {
        Self::new()
    }
}

impl SortSource {
    /// A handle nothing has been handed to yet.
    pub(crate) fn new() -> Self {
        Self {
            stage: Arc::new(Mutex::new(Stage::Waiting)),
            handed: Arc::new(AtomicU64::new(0)),
            asked: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Hands over an answer that fitted.
    ///
    /// # Errors
    ///
    /// [`ErrorCode::Internal`](brew_common::ErrorCode::Internal) if a thread panicked while holding
    /// the stage.
    pub(crate) fn hold(&self, chunks: Vec<Chunk>) -> Result<()> {
        *self.stage.lock().map_err(poisoned)? = Stage::Held(chunks);
        Ok(())
    }

    /// Hands over the runs an answer that did not fit went to.
    ///
    /// # Errors
    ///
    /// The same as [`SortSource::hold`], and whatever reading the first chunk of each run reports.
    pub(crate) fn merge(&self, files: Vec<Run>, types: Vec<LogicalType>) -> Result<()> {
        self.merge_in(files, types, PIECE_ROWS)
    }

    /// [`SortSource::merge`] with pieces of `rows` rows.
    fn merge_in(&self, files: Vec<Run>, types: Vec<LogicalType>, rows: usize) -> Result<()> {
        let mut finished = Vec::with_capacity(files.len());
        let mut stretches = Vec::with_capacity(files.len());
        for Run { mut file, stretches: listed } in files {
            file.finish()?;
            finished.push(Arc::new(file));
            stretches.push(listed);
        }
        let pieces = cut(&finished, &stretches, rows)
            .into_iter()
            .map(|blocks| Mutex::new(Piece::Waiting(blocks)))
            .collect();
        *self.stage.lock().map_err(poisoned)? =
            Stage::Merging(Arc::new(Pieces { files: finished, pieces, types }));
        Ok(())
    }
}

/// The pieces a merge of `files` is cut into, each as the blocks of every run it covers, in key
/// order.
///
/// One piece of everything unless every run listed its stretches. Otherwise the values of the
/// leading key are taken in order and a piece closes at the first value that takes it to `rows`
/// rows, so a value is never split between two pieces and a piece holds whole stripes.
fn cut(
    files: &[Arc<Runs>],
    stretches: &[Option<Vec<Stretch>>],
    rows: usize,
) -> Vec<Vec<(usize, Range<usize>)>> {
    let whole = || {
        files
            .iter()
            .enumerate()
            .map(|(at, file)| (at, 0..usize::try_from(file.chunks()).unwrap_or(usize::MAX)))
            .collect::<Vec<_>>()
    };
    let Some(listed) = stretches.iter().map(Option::as_deref).collect::<Option<Vec<_>>>() else {
        return vec![whole()];
    };
    let mut counts: BTreeMap<&[u8], usize> = BTreeMap::new();
    for stretch in listed.iter().flat_map(|stretches| stretches.iter()) {
        *counts.entry(stretch.key.as_slice()).or_default() += stretch.rows;
    }
    // Where each piece after the first starts, as the first value it holds.
    let mut starts: Vec<&[u8]> = Vec::new();
    let mut held = 0;
    for (key, count) in counts {
        if held >= rows {
            starts.push(key);
            held = 0;
        }
        held += count;
    }
    if starts.is_empty() {
        return vec![whole()];
    }
    let mut pieces = vec![Vec::new(); starts.len() + 1];
    for (at, stretches) in listed.iter().enumerate() {
        let mut from = 0;
        for (piece, blocks) in pieces.iter_mut().enumerate() {
            let to = starts.get(piece).map_or(stretches.len(), |start| {
                from + stretches[from..].partition_point(|stretch| stretch.key.as_slice() < *start)
            });
            if from < to {
                blocks.push((at, stretches[from].blocks.start..stretches[to - 1].blocks.end));
            }
            from = to;
        }
    }
    pieces
}

/// How many of a fitted sort's `chunks` go in one morsel, for a sink that asked for `asked` rows in
/// one.
///
/// A load into a Cask file is the sink that asks. It never lets a stripe span two morsels, so a
/// morsel a chunk was a stripe a chunk: a clustered `lineitem` of three million rows went to the
/// file as 367 stripes of one part each. The first stripe is also the one a varchar column's
/// dictionary is decided on, and eight thousand rows of a table sorted on a date held a new
/// `l_comment` in nearly every row, so the column lost its dictionary and every part of it was an
/// FSST page with a symbol table of its own.
fn per_morsel(chunks: &[Chunk], asked: usize) -> usize {
    let rows = chunks.iter().map(Chunk::len).sum::<usize>();
    let each = rows.div_ceil(chunks.len().max(1)).max(1);
    (asked / each).max(1)
}

impl GlobalSourceState for SortSource {
    fn morsel(&self) -> Option<Morsel> {
        let index = self.handed.fetch_add(1, Ordering::Relaxed);
        match &*self.stage.lock().ok()? {
            // One morsel a chunk, the same as any finished operator's buffer, unless the sink asked
            // for more rows than that.
            Stage::Held(chunks) => {
                let per = per_morsel(chunks, self.asked.load(Ordering::Relaxed)) as u64;
                let start = index.checked_mul(per)?;
                let end = start.saturating_add(per).min(chunks.len() as u64);
                (start < end).then(|| Morsel::new(index, start, end))
            }
            // A morsel a piece. A piece is a single pass over its stretch of every run and a second
            // thread taking a morsel of it would be a second pass, which is a different answer and
            // not a faster one.
            Stage::Merging(pieces) => {
                (index < pieces.pieces.len() as u64).then(|| Morsel::new(index, 0, 1))
            }
            Stage::Waiting => (index == 0).then(|| Morsel::new(0, 0, 1)),
        }
    }

    fn morsels(&self, threads: usize, _weight: usize) -> Option<usize> {
        let stage = self.stage.lock().ok()?;
        match &*stage {
            Stage::Held(chunks) => {
                let rows = chunks.iter().map(Chunk::len).sum::<usize>();
                let asked = self.asked.load(Ordering::Relaxed);
                // Four instances at most for whatever reads a sorted answer, unless the sink asked
                // for runs of chunks. That is a load into a Cask file, which encodes every row it
                // takes and is the slowest thing in its pipeline, and at four instances the encode
                // of a clustered load ran on four of six cores on `server2` after the sort was done.
                let most = if asked > 0 { usize::MAX } else { 4 };
                let useful = rows.div_ceil(50_000).clamp(1, most);
                let morsels = chunks.len().div_ceil(per_morsel(chunks, asked));
                Some(morsels.min(threads).min(useful))
            }
            Stage::Waiting => Some(0),
            Stage::Merging(pieces) => Some(pieces.pieces.len()),
        }
    }

    /// Remembered for [`SortSource::morsel`], which hands a fitted sort out a run of chunks at a time
    /// up to this many rows.
    fn gather(&self, rows: usize) {
        self.asked.store(rows, Ordering::Relaxed);
    }

    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress> {
        let stage = self.stage.lock().map_err(poisoned)?;
        match &*stage {
            Stage::Held(chunks) => {
                let index = morsel.cursor() as usize;
                let Some(chunk) = chunks.get(index) else {
                    return Err(Error::internal(format!("{morsel} asks for a chunk nobody built")));
                };
                *out = chunk.clone();
                morsel.advance(1);
                Ok(if morsel.is_drained() { Progress::Done } else { Progress::More })
            }
            Stage::Waiting => Err(Error::internal("a sort was read before it finished")),
            Stage::Merging(pieces) => {
                // Let go of the stage before the merge, which is what lets the pieces run at once.
                let pieces = Arc::clone(pieces);
                drop(stage);
                pieces.read(morsel, out)
            }
        }
    }
}

impl Pieces {
    /// The next chunk of the piece `morsel` is, opening the piece on its first read.
    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress> {
        let Some(piece) = usize::try_from(morsel.index()).ok().and_then(|at| self.pieces.get(at))
        else {
            return Err(Error::internal(format!("{morsel} asks for a piece nobody cut")));
        };
        let mut piece = piece.lock().map_err(poisoned)?;
        if let Piece::Waiting(blocks) = &*piece {
            let mut heads = Vec::with_capacity(blocks.len());
            for (file, blocks) in blocks {
                let Some(file) = self.files.get(*file) else {
                    return Err(Error::internal("a piece of a merge names a run it does not have"));
                };
                heads.push(Head::opening(file.reader(blocks.clone())?)?);
            }
            *piece = Piece::Merging(Merge { heads, types: self.types.clone() });
        }
        let next = match &mut *piece {
            Piece::Merging(merge) => merge.next()?.map(|chunk| (chunk, merge.spent())),
            Piece::Waiting(_) | Piece::Spent => None,
        };
        match next {
            // Done only when the runs are empty, because a morsel that drains on its first chunk
            // would take the rest of the piece with it.
            Some((chunk, false)) => {
                *out = chunk;
                Ok(Progress::More)
            }
            Some((chunk, true)) => {
                *out = chunk;
                *piece = Piece::Spent;
                morsel.advance(1);
                Ok(Progress::Done)
            }
            None => {
                *out = Chunk::empty(&self.types);
                *piece = Piece::Spent;
                morsel.advance(1);
                Ok(Progress::Done)
            }
        }
    }
}

/// A k way merge over sorted runs, one chunk of each resident at a time.
#[derive(Debug)]
struct Merge {
    heads: Vec<Head>,
    types: Vec<LogicalType>,
}

impl Merge {
    /// Whether every run has given up everything it had.
    fn spent(&self) -> bool {
        self.heads.iter().all(|head| head.at >= head.chunk.len())
    }

    /// First remaining row outside `skip`. The run index settles even an exact tie in the
    /// ordering bytes, just as taking the first minimum in run order would.
    fn best(&self, skip: Option<usize>) -> Option<(&[u8], usize)> {
        self.heads
            .iter()
            .enumerate()
            .filter(|(index, _)| Some(*index) != skip)
            .filter_map(|(index, head)| Some((head.order_at(head.at)?, index)))
            .min()
    }

    /// The next chunk of the answer, or `None` once the runs are spent.
    ///
    /// Rows are taken from one run for as long as that run keeps winning, so what comes out of the
    /// loop is a list of ranges rather than a list of rows. That matters for more than tidiness: a
    /// range is a slice of a chunk the run already read, which shares its pages, so the copying is
    /// one pass at the end over whole columns rather than a value at a time.
    fn next(&mut self) -> Result<Option<Chunk>> {
        let mut pieces: Vec<Chunk> = Vec::new();
        let mut rows = 0usize;
        let mut next = None;
        while rows < VECTOR_SIZE {
            let Some(winner) = next.take().or_else(|| self.best(None).map(|(_, index)| index))
            else {
                break;
            };
            let head = &self.heads[winner];
            let from = head.at;
            let mut end = head.chunk.len().min(from + (VECTOR_SIZE - rows));
            // Only the winner moves. The smallest other head bounds the whole slice and
            // wins the next one if it cuts this one short. A refill requires a fresh choice.
            if from + 1 < end
                && let Some(bound) = self.best(Some(winner))
                && let Some(at) = (from + 1..end)
                    .find(|&at| head.order_at(at).is_none_or(|order| (order, winner) > bound))
            {
                end = at;
                next = Some(bound.1);
            }
            let head = &mut self.heads[winner];
            head.at = end;
            rows += end - from;
            pieces.push(head.slice(from, end - from)?);
            if end == head.chunk.len() {
                head.refill()?;
            }
        }
        if rows == 0 {
            return Ok(None);
        }
        Ok(Some(laid(&self.types, &pieces, rows)?))
    }
}

/// The pieces written out as one chunk, each column laid once.
///
/// The winning slices already cover the output in order. Concatenation sizes each flat
/// column once. Growing it slice by slice can leave almost twice the payload charged to the
/// result, depending on where the runs split. Keep assembly for forms such as constant nulls.
fn laid(types: &[LogicalType], pieces: &[Chunk], rows: usize) -> Result<Chunk> {
    let mut columns = Vec::with_capacity(types.len());
    let mut slices = Vec::new();
    for (position, ty) in types.iter().enumerate() {
        // A lone slice can be the tail of a larger block. Concatenating it would keep
        // the whole page alive in the result. Assembly copies just the selected rows.
        if pieces.len() > 1 {
            slices.clear();
            slices.reserve(pieces.len());
            for piece in pieces {
                slices.push(piece.column(position)?);
            }
            if let Some(column) = concat(ty, &slices)? {
                columns.push(column);
                continue;
            }
        }
        let mut assembly = Assembly::new(ty.clone(), rows)?;
        let mut at = 0u32;
        for piece in pieces {
            let column = piece.column(position)?;
            let places: Vec<u32> = (0..column.len() as u32).map(|row| at + row).collect();
            assembly.place(&places, column)?;
            at += column.len() as u32;
        }
        columns.push(assembly.finish()?);
    }
    Chunk::with_rows(columns, rows)
}

/// One sorted run, with the chunk of it the merge is currently looking at.
#[derive(Debug)]
struct Head {
    file: Reader,
    /// The payload of the chunk being read, with the ordering column taken off.
    chunk: Chunk,
    /// The ordering column of the current block, absent once the run is spent.
    order: Option<Vector>,
    at: usize,
}

impl Head {
    /// A run with its first chunk read.
    fn opening(file: Reader) -> Result<Self> {
        let mut head = Self { file, chunk: Chunk::empty(&[]), order: None, at: 0 };
        head.refill()?;
        Ok(head)
    }

    fn order_at(&self, at: usize) -> Option<&[u8]> {
        self.order.as_ref()?.bytes_at(at)
    }

    /// `len` rows of the payload starting at `from`, sharing the pages rather than copying them.
    fn slice(&self, from: usize, len: usize) -> Result<Chunk> {
        let mut columns = Vec::with_capacity(self.chunk.width());
        for column in self.chunk.columns() {
            columns.push(column.slice(from, len)?);
        }
        Chunk::with_rows(columns, len)
    }

    /// Reads the next chunk of this run, leaving it spent when there is none.
    fn refill(&mut self) -> Result<()> {
        // Winning slices own their payload. Release the block and its ordering bytes
        // before decoding another, even if other runs keep the merge alive.
        self.order = None;
        self.chunk = Chunk::empty(&[]);
        self.at = 0;
        loop {
            let Some(chunk) = self.file.next_chunk()? else {
                return Ok(());
            };
            if chunk.is_empty() {
                continue;
            }
            let rows = chunk.len();
            let mut columns = chunk.into_columns();
            let Some(order) = columns.pop() else {
                return Err(Error::internal("a sorted run with no ordering column in it"));
            };
            self.chunk = Chunk::with_rows(columns, rows)?;
            self.order = Some(order);
            return Ok(());
        }
    }
}

/// The bytes a row is ordered by: its normalized key, then where it arrived.
///
/// Most significant byte first for the arrival, because the whole point is that comparing two of
/// these as bytes is comparing the rows, and a little endian number does not compare as bytes.
pub(crate) fn order_of(key: &[u8; KEY], arrival: (u64, u64)) -> [u8; ORDER] {
    let mut out = [0u8; ORDER];
    out[..KEY].copy_from_slice(key);
    out[KEY..KEY + 8].copy_from_slice(&arrival.0.to_be_bytes());
    out[KEY + 8..].copy_from_slice(&arrival.1.to_be_bytes());
    out
}

/// Those bytes as the extra column a run carries.
///
/// A `BLOB` because that is the type whose comparison is the byte comparison, which means nothing
/// downstream of the run file has to know what the bytes mean. Forty of them is past the sixteen a
/// string view holds inline, so they go to the arena, and the column is one allocation for the
/// block rather than one a row.
///
/// # Errors
///
/// If the column cannot be built, which for a `BLOB` of known bytes it cannot.
pub(crate) fn ordering(orders: &[[u8; ORDER]]) -> Result<Vector> {
    let mut strings = StringColumn::with_capacity(orders.len());
    for order in orders {
        strings.push_bytes(order);
    }
    Vector::flat(LogicalType::Blob, Data::Varlen(strings))
}

fn poisoned<T>(_: T) -> Error {
    Error::internal("a thread panicked while holding a sort's finished rows")
}

impl fmt::Display for SortSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.stage.lock() {
            Ok(stage) => match &*stage {
                Stage::Held(chunks) => write!(f, "{} sorted chunks", chunks.len()),
                Stage::Waiting => write!(f, "a sort that has not finished"),
                Stage::Merging(pieces) => {
                    let rows: u64 = pieces.files.iter().map(|file| file.rows()).sum();
                    let bytes: u64 = pieces.files.iter().map(|file| file.bytes()).sum();
                    let chunks: u64 = pieces.files.iter().map(|file| file.chunks()).sum();
                    write!(
                        f,
                        "a merge of {} runs in {} pieces, {rows} rows in {chunks} chunks and \
                         {bytes} bytes",
                        pieces.files.len(),
                        pieces.pieces.len()
                    )
                }
            },
            Err(_) => write!(f, "sorted rows nobody can read"),
        }
    }
}

#[cfg(test)]
mod tests {
    use brew_common::{LogicalType, Value};
    use brew_vector::{Data, Vector};

    use super::{
        Chunk, GlobalSourceState, KEY, ORDER, Progress, Run, Runs, SortSource, Stretch,
        VECTOR_SIZE, order_of, ordering,
    };

    /// A run of the given keys, each one a row whose payload is the key as a `BIGINT`.
    ///
    /// The arrival is the run's number and the row's place in it, which is what a real spill would
    /// have written and is what settles a tie between two runs.
    fn run(number: u64, keys: &[i64]) -> Runs {
        cut_at(number, keys, &[]).0
    }

    /// [`run`] cut into blocks at `starts` as well, with the blocks of each stretch.
    fn cut_at(number: u64, keys: &[i64], starts: &[usize]) -> (Runs, Vec<std::ops::Range<usize>>) {
        let orders: Vec<[u8; ORDER]> = keys
            .iter()
            .enumerate()
            .map(|(at, key)| {
                let mut bytes = [0u8; KEY];
                // Flipped top bit, which is what `normal` writes for a signed key so that the byte
                // order is the numeric order.
                bytes[..8].copy_from_slice(&(*key as u64 ^ (1 << 63)).to_be_bytes());
                order_of(&bytes, (number, at as u64))
            })
            .collect();
        write_run(keys, &orders, starts)
    }

    fn write_run(
        values: &[i64],
        orders: &[[u8; ORDER]],
        starts: &[usize],
    ) -> (Runs, Vec<std::ops::Range<usize>>) {
        let types = vec![LogicalType::BigInt, LogicalType::Blob];
        let mut file = Runs::new("test", types, None).expect("a run file");
        let stretches = file.begin_at(values.len(), starts).expect("the row count");
        let payload = Vector::flat(LogicalType::BigInt, Data::Int64(values.to_vec().into()))
            .expect("bigints are an i64 layout");
        file.column(&payload).expect("the payload column");
        let blocks: Vec<_> = file.blocks().collect();
        for block in blocks {
            file.part(&ordering(&orders[block]).expect("blobs")).expect("the ordering column");
        }
        (file, stretches)
    }

    /// A run cut wherever its key changes, with its stretches listed, which is what a sort that
    /// spilled writes when the key is the leading one.
    fn listed(number: u64, keys: &[i64]) -> Run {
        let starts: Vec<usize> =
            (0..keys.len()).filter(|&row| row == 0 || keys[row] != keys[row - 1]).collect();
        let (file, blocks) = cut_at(number, keys, &starts);
        let stretches = starts
            .iter()
            .zip(blocks.into_iter().skip(1))
            .enumerate()
            .map(|(at, (&start, blocks))| Stretch {
                key: (keys[start] as u64 ^ (1 << 63)).to_be_bytes().to_vec(),
                blocks,
                rows: starts.get(at + 1).copied().unwrap_or(keys.len()) - start,
            })
            .collect();
        Run { file, stretches: Some(stretches) }
    }

    /// Everything that comes out of `sorted`, a morsel at a time, with the morsels in the order
    /// they were handed out.
    fn drained(sorted: &SortSource) -> Vec<Vec<i64>> {
        let mut out = Vec::new();
        while let Some(mut morsel) = sorted.morsel() {
            let mut values = Vec::new();
            loop {
                let mut chunk = Chunk::empty(&[]);
                let progress = sorted.read(&mut morsel, &mut chunk).expect("a chunk");
                for row in 0..chunk.len() {
                    match chunk.value_at(row, 0) {
                        Value::BigInt(value) => values.push(value),
                        other => panic!("a {other} came out of a BIGINT column"),
                    }
                }
                if progress == Progress::Done {
                    break;
                }
            }
            out.push(values);
        }
        out
    }

    /// Everything a merge of these runs gives back, in the order it gives it.
    fn merged(files: Vec<Runs>) -> Vec<i64> {
        let sorted = SortSource::new();
        let files = files.into_iter().map(|file| Run { file, stretches: None }).collect();
        sorted.merge(files, vec![LogicalType::BigInt]).expect("the runs open");
        drained(&sorted).concat()
    }

    #[test]
    fn a_spent_run_releases_its_order_while_the_merge_continues() {
        let open = |mut file: Runs| {
            file.finish().unwrap();
            super::Head::opening(std::sync::Arc::new(file).reader(0..1).unwrap()).unwrap()
        };
        let mut merge = super::Merge {
            heads: vec![open(run(0, &[1])), open(run(1, &vec![2; VECTOR_SIZE]))],
            types: vec![LogicalType::BigInt],
        };
        let first = merge.next().unwrap().unwrap();
        assert_eq!(first.value_at(0, 0), Value::BigInt(1));
        assert!(merge.heads[0].order.is_none());
        assert!(merge.heads[0].chunk.is_empty());
        assert!(merge.heads[1].order.is_some());
        let tail = merge.next().unwrap().unwrap();
        assert_eq!(tail.len(), 1);
        assert_eq!(tail.value_at(0, 0), Value::BigInt(2));
        assert!(merge.spent());
    }

    #[test]
    fn uneven_runs_fit_the_same_result_budget_as_one_full_block() {
        use brew_common::Memory;
        use brew_pipeline::MaterializedResult;

        let keys: Vec<i64> = (0..VECTOR_SIZE as i64).collect();
        let split = VECTOR_SIZE * 3 / 4;
        let mut second = keys[split..].to_vec();
        second.extend([VECTOR_SIZE as i64; 10]);
        let files = vec![run(0, &keys[..split]), run(1, &second)];
        let sorted = SortSource::new();
        let files = files.into_iter().map(|file| Run { file, stretches: None }).collect();
        sorted.merge(files, vec![LogicalType::BigInt]).unwrap();
        let mut chunk = Chunk::empty(&[]);
        let mut morsel = sorted.morsel().unwrap();
        sorted.read(&mut morsel, &mut chunk).unwrap();
        assert_eq!(chunk.len(), keys.len());
        for (row, &key) in keys.iter().enumerate() {
            assert_eq!(chunk.value_at(row, 0), Value::BigInt(key));
        }

        let full = Vector::flat(LogicalType::BigInt, Data::Int64(keys.into())).unwrap();
        let bytes = Chunk::new(vec![full]).unwrap().footprint() as u64;
        let memory = Memory::with_limit(bytes);
        let mut result =
            MaterializedResult::new(vec!["k".into()], vec![LogicalType::BigInt], &memory);
        result.append_flat(chunk).unwrap();
        assert_eq!(memory.used(), bytes);
        drop(result);
        assert_eq!(memory.used(), 0);

        // Only the last ten rows of the second block belong to the next chunk.
        let mut tail = Chunk::empty(&[]);
        sorted.read(&mut morsel, &mut tail).unwrap();
        assert_eq!(tail.len(), 10);
        assert_eq!(tail.footprint(), bytes as usize - (VECTOR_SIZE - 10) * size_of::<i64>());
    }

    /// Runs that list their stretches merge as pieces, each piece a run of whole keys, and the
    /// pieces in the order they are handed out are the whole answer in order.
    #[test]
    fn runs_cut_by_key_merge_as_pieces_in_key_order() {
        let first: Vec<i64> = (0..VECTOR_SIZE as i64 + 30).map(|row| row / 100).collect();
        let second: Vec<i64> = (0..500).map(|row| row / 50 + 3).collect();
        let mut want: Vec<i64> = first.iter().chain(second.iter()).copied().collect();
        want.sort_unstable();
        let sorted = SortSource::new();
        let files = vec![listed(0, &first), listed(1, &second)];
        sorted.merge_in(files, vec![LogicalType::BigInt], 300).expect("the runs open");
        let pieces = sorted.morsels(16, 1).expect("merging");
        assert!(pieces > 3, "{pieces} pieces");
        let answer = drained(&sorted);
        assert_eq!(answer.len(), pieces);
        for pair in answer.windows(2) {
            let (Some(last), Some(next)) = (pair[0].last(), pair[1].first()) else {
                panic!("an empty piece");
            };
            assert!(last < next, "a key split between two pieces");
        }
        assert_eq!(answer.concat(), want);
    }

    /// One run that did not list its stretches is enough to merge everything as one piece, since
    /// nothing says where its keys are.
    #[test]
    fn a_run_without_stretches_merges_as_one_piece() {
        let sorted = SortSource::new();
        let files =
            vec![listed(0, &[1, 1, 2, 3]), Run { file: run(1, &[1, 2, 2, 4]), stretches: None }];
        sorted.merge_in(files, vec![LogicalType::BigInt], 1).expect("the runs open");
        assert_eq!(sorted.morsels(16, 1), Some(1));
        assert_eq!(drained(&sorted).concat(), vec![1, 1, 1, 2, 2, 2, 3, 4]);
    }

    #[test]
    fn two_runs_come_out_in_one_order() {
        let answer = merged(vec![run(0, &[1, 4, 7, 9]), run(1, &[2, 3, 8])]);
        assert_eq!(answer, vec![1, 2, 3, 4, 7, 8, 9]);
    }

    /// The run a tie goes to is the one that arrived first, which is what the arrival in the
    /// ordering bytes is for. Without it the answer here would depend on which run the loop looked
    /// at first, which is the thing a stable sort promises not to do.
    #[test]
    fn a_tie_goes_to_whichever_row_arrived_first() {
        let row = |morsel, at| order_of(&[0; KEY], (morsel, at));
        // Duplicate arrivals are artificial. They exercise the final tie breaker in both
        // directions: the earlier run keeps a tie and the later run must yield one.
        let first = write_run(&[1, 2, 3], &[row(0, 1), row(0, 1), row(1, 0)], &[]).0;
        let second = write_run(&[4, 5, 6], &[row(0, 0), row(0, 1), row(0, 2)], &[]).0;
        let third = write_run(&[7, 8], &[row(0, 1), row(0, 256)], &[1]).0;
        assert_eq!(merged(vec![first, second, third]), [4, 1, 2, 5, 7, 6, 8, 3]);
    }

    /// Runs longer than a block, so the merge has to read the next chunk of each of them partway
    /// through and the two runs run out of blocks at different points.
    #[test]
    fn a_run_of_several_chunks_is_read_through() {
        let rows = VECTOR_SIZE * 2 + 5;
        let long: Vec<i64> = (0..rows as i64).map(|value| value * 2).collect();
        let short: Vec<i64> = (0..rows as i64 - VECTOR_SIZE as i64).map(|v| v * 2 + 1).collect();
        let mut want: Vec<i64> = long.iter().chain(short.iter()).copied().collect();
        want.sort_unstable();
        assert_eq!(merged(vec![run(0, &long), run(1, &short)]), want);
    }

    #[test]
    fn one_run_comes_back_as_itself() {
        assert_eq!(merged(vec![run(0, &[3, 4, 5])]), vec![3, 4, 5]);
    }

    #[test]
    fn empty_runs_contribute_no_rows() {
        assert!(merged(vec![run(0, &[]), run(1, &[])]).is_empty());
        assert_eq!(merged(vec![run(0, &[]), run(1, &[1, 2])]), [1, 2]);
    }

    /// Negative keys sort below positive ones, which is the flipped sign bit doing its job and is
    /// worth a test here because the merge never looks at the payload.
    #[test]
    fn the_key_bytes_order_the_way_the_numbers_do() {
        let answer = merged(vec![run(0, &[-9, -1, 3]), run(1, &[-5, 0, 7])]);
        assert_eq!(answer, vec![-9, -5, -1, 0, 3, 7]);
    }

    #[test]
    fn a_sort_that_fitted_reads_back_the_chunks_it_was_given() {
        let column = Vector::flat(LogicalType::BigInt, Data::Int64(vec![1, 2].into()))
            .expect("bigints are an i64 layout");
        let sorted = SortSource::new();
        sorted.hold(vec![Chunk::new(vec![column]).expect("one column")]).expect("held");
        let mut morsel = sorted.morsel().expect("the one chunk");
        let mut out = Chunk::empty(&[]);
        assert_eq!(sorted.read(&mut morsel, &mut out).expect("readable"), Progress::Done);
        assert_eq!(out.value_at(0, 0), Value::BigInt(1));
        assert!(sorted.morsel().is_none(), "and no second chunk");
    }

    /// A sink that asks for more rows than a chunk gets runs of chunks, in order, and the last run
    /// is whatever is left.
    #[test]
    fn a_sort_that_fitted_hands_out_runs_of_chunks_when_asked() {
        let chunks = (0..5)
            .map(|at| {
                let column = Vector::flat(LogicalType::BigInt, Data::Int64(vec![at, at].into()))
                    .expect("bigints are an i64 layout");
                Chunk::new(vec![column]).expect("one column")
            })
            .collect();
        let sorted = SortSource::new();
        sorted.hold(chunks).expect("held");
        sorted.gather(4);
        assert_eq!(sorted.morsels(16, 1), Some(1), "ten rows are one instance's worth");
        let mut seen = Vec::new();
        while let Some(mut morsel) = sorted.morsel() {
            let mut first = Vec::new();
            loop {
                let mut out = Chunk::empty(&[]);
                let progress = sorted.read(&mut morsel, &mut out).expect("readable");
                first.push(out.value_at(0, 0));
                if progress == Progress::Done {
                    break;
                }
            }
            seen.push(first);
        }
        let bigint = Value::BigInt;
        assert_eq!(
            seen,
            vec![vec![bigint(0), bigint(1)], vec![bigint(2), bigint(3)], vec![bigint(4)]]
        );
    }

    /// A large answer is read by four instances at most, and by as many as there are threads when
    /// the sink asked for runs of chunks.
    #[test]
    fn a_sink_that_asks_for_runs_of_a_large_sort_gets_every_thread() {
        let held = || {
            let sorted = SortSource::new();
            let chunks = (0..200)
                .map(|at| {
                    let column =
                        Vector::flat(LogicalType::BigInt, Data::Int64(vec![at; 2048].into()))
                            .expect("bigints are an i64 layout");
                    Chunk::new(vec![column]).expect("one column")
                })
                .collect();
            sorted.hold(chunks).expect("held");
            sorted
        };
        assert_eq!(held().morsels(16, 1), Some(4), "a query reads it on four");
        let asking = held();
        asking.gather(8192);
        assert_eq!(asking.morsels(16, 1), Some(9), "409,600 rows are nine of 50,000");
        let asking = held();
        asking.gather(8192);
        assert_eq!(asking.morsels(6, 1), Some(6), "and no more than there are threads");
        let small = held();
        small.gather(1 << 20);
        assert_eq!(small.morsels(16, 1), Some(1), "and no more than there are morsels");
    }

    #[test]
    fn a_sort_that_has_not_finished_says_so_rather_than_answering_nothing() {
        let sorted = SortSource::new();
        let mut morsel = brew_pipeline::Morsel::new(0, 0, 1);
        let mut out = Chunk::empty(&[]);
        let why = sorted.read(&mut morsel, &mut out).expect_err("nothing was handed over");
        assert!(why.to_string().contains("read before it finished"), "{why}");
    }
}
