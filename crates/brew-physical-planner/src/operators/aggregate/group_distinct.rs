//! Radix ownership for grouped `COUNT(DISTINCT BIGINT)`.
//!
//! Without TopN, [`WideExchange`] partitions by a 64-bit group code and counts distinct
//! values inside each group partition. The TopN path below partitions first by pair.
//!
//! The TopN group key is four bytes wide whatever the query said it was. A signed integer column
//! already fits, and a string column fits when it arrives with a stable dictionary, because then
//! the code and the string it stands for pick out the same groups and the code is what this can put
//! in a record. That is the whole of why `GROUP BY SearchPhrase` reaches this at all: the dictionary
//! is written once for the column and shared by every chunk of it, so grouping on the code is
//! grouping on the string with none of the payload.
//!
//! Two columns fit in the same four bytes when their codes are laid out side by side the way digits
//! are laid out in a number, so the composite is the first column's code times the width of
//! everything after it plus the rest. Zero is reserved in every column for a null, which is what
//! makes the composite a group key on its own rather than half of one: a record carries a single
//! validity bit, and with more than one column that bit could say a key was null but never which of
//! the keys it was. One column is the case where the bit is enough, and it keeps using it, so
//! nothing about the queries that reached this before has changed.
//!
//! What bounds the composite is that the column widths multiplied together have to fit in four
//! signed bytes. `GROUP BY MobilePhone, MobilePhoneModel` fits because a `SMALLINT` has sixty five
//! thousand values and the model dictionary has under a hundred. Two wide columns do not, and an
//! aggregate whose keys do not fit falls through to the general table the way a string with no
//! dictionary always has.

use std::mem::size_of;
use std::sync::{Arc, Mutex, OnceLock};

use brew_common::{Error, LogicalType, Memory, Reservation, Result, Stage, Value, stage};
use brew_pipeline::Lease;
use brew_vector::{Builder, Chunk, Data, VECTOR_SIZE, Validity, Vector};

use super::buffer;
use crate::operators::aggregate::pairs::{
    self, Counted, Grouped, PARTITIONS, Repeat, Run, in_parallel, scatter,
};
use crate::operators::aggregate::signed::SignedBlock;
use crate::operators::aggregate::sink::signed_value;
use crate::operators::common::key::{mix, spread};
use crate::operators::common::partition::PartitionedRuns;
use crate::operators::common::rows;

const EMPTY: u32 = u32::MAX;

/// One group column, and what its code space is made of.
#[derive(Debug)]
enum Column {
    /// A signed integer column, whose code is the value itself.
    Signed(LogicalType),
    /// A string column, whose code is the position of its value in a stable dictionary.
    Dictionary(Arc<Vector>),
}

impl Column {
    fn kind(&self) -> LogicalType {
        match self {
            Self::Signed(kind) => kind.clone(),
            Self::Dictionary(_) => LogicalType::Varchar,
        }
    }

    /// The lowest code this column can produce, which is what a composite shifts it up by.
    fn low(&self) -> Option<i64> {
        match self {
            Self::Signed(LogicalType::TinyInt) => Some(i64::from(i8::MIN)),
            Self::Signed(LogicalType::SmallInt) => Some(i64::from(i16::MIN)),
            Self::Signed(LogicalType::Integer) => Some(i64::from(i32::MIN)),
            Self::Signed(_) => None,
            Self::Dictionary(_) => Some(0),
        }
    }

    /// How many codes this column has, not counting a null.
    fn width(&self) -> Option<i64> {
        match self {
            Self::Signed(LogicalType::TinyInt) => Some(1 << 8),
            Self::Signed(LogicalType::SmallInt) => Some(1 << 16),
            Self::Signed(LogicalType::Integer) => Some(1 << 32),
            Self::Signed(_) => None,
            Self::Dictionary(dictionary) => i64::try_from(dictionary.len()).ok(),
        }
    }

    /// One code put back into the value it stood for, where the code has had its low taken off.
    fn value(&self, code: i64, held: &mut Reservation) -> Result<Value> {
        match self {
            Self::Signed(kind) => signed_value(kind, code),
            Self::Dictionary(dictionary) => {
                let at = usize::try_from(code)
                    .map_err(|_| Error::internal("a group code is not a dictionary position"))?;
                // The dictionary itself is borrowed. Only the result row owns a copy.
                let bytes = width(dictionary.try_bytes_len_at(at)?.unwrap_or_default());
                held.grow(bytes)?;
                let value = dictionary.try_value_at(at)?;
                let actual = rows::owned(&value);
                if actual > bytes {
                    held.grow(actual - bytes)?;
                } else if actual < bytes {
                    held.shrink(bytes - actual);
                }
                Ok(value)
            }
        }
    }
}

/// Several group columns laid out side by side in one code.
#[derive(Debug)]
struct Composite {
    columns: Vec<Column>,
    /// What each column's code has taken off it, so that its lowest value lands on zero.
    lows: Vec<i64>,
    /// How many codes each column has, counting the zero that stands for a null.
    spans: Vec<i64>,
    /// What each column's code is multiplied by, which is the width of everything after it.
    strides: Vec<i64>,
}

impl Composite {
    /// The layout these columns need, or nothing when four signed bytes cannot hold it.
    fn plan(columns: Vec<Column>) -> Option<Self> {
        let lows = columns.iter().map(Column::low).collect::<Option<Vec<_>>>()?;
        let spans = columns
            .iter()
            .map(|column| column.width()?.checked_add(1))
            .collect::<Option<Vec<_>>>()?;
        let mut strides = vec![1_i64; spans.len()];
        let mut width = 1_i64;
        for at in (0..spans.len()).rev() {
            strides[at] = width;
            width = width.checked_mul(spans[at])?;
        }
        if width > i64::from(i32::MAX) {
            return None;
        }
        Some(Self { columns, lows, spans, strides })
    }

    /// One composite code taken apart into the values its columns held.
    fn append_values(
        &self,
        code: i32,
        out: &mut Vec<Value>,
        scratch: &mut Reservation,
    ) -> Result<()> {
        let code = i64::from(code);
        for (at, column) in self.columns.iter().enumerate() {
            let here = code / self.strides[at] % self.spans[at];
            out.push(match here {
                0 => Value::Null,
                held => column.value(held - 1 + self.lows[at], scratch)?,
            });
        }
        Ok(())
    }
}

/// How a group key is held in the four bytes a record gives it.
#[derive(Debug)]
enum Shape {
    /// One column held as itself, with the record's validity saying whether the key was null.
    Alone(Column),
    /// Several columns composed into one code, with a null taking each column's zero.
    Many(Composite),
}

impl Shape {
    fn plan(keys: &[Key<'_>]) -> Option<Self> {
        let mut columns = Vec::with_capacity(keys.len());
        for key in keys {
            columns.push(match key.codes {
                Codes::Loose => return None,
                Codes::Signed => Column::Signed(key.kind.clone()),
                Codes::Dictionary(_, dictionary) => Column::Dictionary(Arc::clone(dictionary)),
            });
        }
        match columns.len() {
            0 => None,
            1 => columns.pop().map(Self::Alone),
            _ => Composite::plan(columns).map(Self::Many),
        }
    }

    fn columns(&self) -> &[Column] {
        match self {
            Self::Alone(column) => std::slice::from_ref(column),
            Self::Many(composite) => &composite.columns,
        }
    }

    /// One group's code put back into the values its columns held, with `None` the null group.
    fn row(
        &self,
        group: Option<Grouped>,
        count: i64,
        scratch: &mut Reservation,
    ) -> Result<Vec<Value>> {
        let mut row = buffer::with_capacity(self.columns().len() + 1, scratch)?;
        match (self, group) {
            (Self::Alone(_), None) => row.push(Value::Null),
            (Self::Alone(column), Some(group)) => {
                row.push(column.value(i64::from(group.group), scratch)?)
            }
            (Self::Many(composite), Some(group)) => {
                composite.append_values(group.group, &mut row, scratch)?
            }
            (Self::Many(_), None) => {
                return Err(Error::internal("a composite group key came out null"));
            }
        }
        row.push(Value::BigInt(count));
        Ok(row)
    }
}

#[derive(Debug)]
pub(crate) struct Exchange {
    /// The code space the groups are in, held so that the emit can turn a code back into the value
    /// it stands for, and so that a later chunk arriving in a different code space is caught rather
    /// than counted as if the two agreed on what a code means.
    shape: Shape,
    partitions: PartitionedRuns<Run>,
    null_arguments: PartitionedRuns<NullArguments>,
    held: Mutex<Vec<Reservation>>,
}

/// A NULL argument establishes a group but contributes no distinct pair.
/// Keep these keys in group hash order so the counting pass can consume
/// them directly, without reserving a sentinel in the BIGINT domain.
#[derive(Debug)]
struct NullArguments {
    groups: Vec<Grouped>,
    null_key: bool,
    held: Reservation,
}

impl NullArguments {
    fn len(&self) -> usize {
        self.groups.len() + usize::from(self.null_key)
    }

    fn record(&mut self, group: i32, valid: bool) -> Result<()> {
        if !valid {
            self.null_key = true;
        } else if self.groups.last().is_none_or(|last| last.group != group) {
            buffer::push(&mut self.groups, Grouped { group }, &mut self.held)?;
        }
        Ok(())
    }
}

/// What stands in for one group column of one chunk.
enum Codes<'a> {
    /// The column is a signed integer, so the vector is read where it lies.
    Signed,
    /// The column is a string and its stable dictionary code stands in for it.
    Dictionary(&'a [u32], &'a Arc<Vector>),
    /// The column is a string with no stable dictionary, so there is no code to group on.
    Loose,
}

/// One group column of one chunk, as the caller found it.
pub(crate) struct Key<'a> {
    vector: &'a Vector,
    kind: &'a LogicalType,
    codes: Codes<'a>,
}

impl<'a> Key<'a> {
    pub(super) fn new(vector: &'a Vector, kind: &'a LogicalType) -> Self {
        // A NULL dictionary entry would give NULL two representations,
        // one in the codes and one in the column's own validity.
        let codes = if kind == &LogicalType::Varchar {
            match vector.stable_dictionary_parts() {
                Some((codes, dictionary)) if dictionary.none_null() => {
                    Codes::Dictionary(codes, dictionary)
                }
                _ => Codes::Loose,
            }
        } else {
            Codes::Signed
        };
        Self { vector, kind, codes }
    }
}

fn validate_input(keys: &[Key<'_>], user: &Vector, rows: usize) -> Result<()> {
    pairs::validate_column(user, &LogicalType::BigInt, rows)?;
    for key in keys {
        if !matches!(
            key.kind,
            LogicalType::TinyInt
                | LogicalType::SmallInt
                | LogicalType::Integer
                | LogicalType::Varchar
        ) {
            return Err(Error::internal("unsupported grouped DISTINCT key type"));
        }
        pairs::validate_column(key.vector, key.kind, rows)?;
        if let Codes::Dictionary(codes, dictionary) = key.codes {
            // Validate before fixing the dictionary identity in the exchange.
            // Only the outer validity can exempt an arbitrary code. Looking
            // through an invalid code can itself report a NULL.
            let prefix = codes
                .get(..rows)
                .ok_or_else(|| Error::internal("a stable dictionary code column is too short"))?;
            if prefix.iter().enumerate().any(|(row, &code)| {
                code as usize >= dictionary.len() && key.vector.validity().is_valid(row)
            }) {
                return Err(Error::internal("a stable dictionary code is out of range"));
            }
        }
    }
    Ok(())
}

/// One chunk's group column, read as a flat run before any row is looked at.
enum ColumnReader<'a> {
    Signed(&'a [i64]),
    Dictionary(&'a [u32]),
}

impl ColumnReader<'_> {
    /// The column's code at one row.
    ///
    /// A dictionary code is in range because [`Exchange::buffer`] checks the whole run against the
    /// dictionary before reading any of it, and a signed value is in range because the shape only
    /// admits the widths that fit.
    #[inline]
    fn at(&self, row: usize) -> i64 {
        match self {
            Self::Signed(values) => values[row],
            Self::Dictionary(codes) => i64::from(codes[row]),
        }
    }
}

/// One chunk's whole group key.
enum GroupReader<'a> {
    /// The one column, read where it lies.
    Alone(ColumnReader<'a>),
    /// The composite of every column, built a column at a time before any row is scattered.
    ///
    /// Built up front rather than row by row because a composite has to check that each column's
    /// code is inside the range the layout gave it, and a column at a time that check is one
    /// predictable compare in a loop over a single vector. Row by row it would be a loop over the
    /// columns per row with a branch on each column's layout inside it.
    Many(&'a [i32]),
}

impl GroupReader<'_> {
    /// The group key at one row, narrowed to the four bytes a record holds.
    #[inline]
    fn at(&self, row: usize) -> i32 {
        match self {
            Self::Alone(column) => column.at(row) as i32,
            Self::Many(codes) => codes[row],
        }
    }
}

/// Lays one column's codes into the composite every row is being built in.
///
/// The range check is what keeps a column out of its neighbour's digits. A value that is wider than
/// the type it was read under would multiply up past its own stride and land on some other pair of
/// keys, which is a wrong answer rather than a failure, so it is caught here instead.
fn lay(
    codes: &mut [i32],
    reader: &ColumnReader<'_>,
    nulls: Option<&Vector>,
    at: usize,
    composite: &Composite,
) -> Result<()> {
    let (low, span, stride) = (composite.lows[at], composite.spans[at], composite.strides[at]);
    for (row, slot) in codes.iter_mut().enumerate() {
        let here = match nulls {
            Some(nulls) if nulls.is_null_at(row) => 0,
            _ => reader.at(row) - low + 1,
        };
        if !(0..span).contains(&here) {
            return Err(Error::internal("a group key is wider than the type it was read under"));
        }
        *slot += (here * stride) as i32;
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) struct Local {
    used: bool,
    partitions: Vec<Run>,
    null_arguments: Vec<NullArguments>,
    memory: Memory,
    // Scratch is reused across chunks and released at combine. The runs
    // have their own reservations so they can outlive this worker.
    keys: Vec<SignedBlock>,
    user: SignedBlock,
    codes: Vec<i32>,
    scratch: Reservation,
}

impl Local {
    pub(crate) fn new(memory: &Memory) -> Self {
        Self {
            used: false,
            partitions: Vec::new(),
            null_arguments: Vec::new(),
            memory: memory.clone(),
            keys: Vec::new(),
            user: SignedBlock::default(),
            codes: Vec::new(),
            scratch: memory.reservation(),
        }
    }

    pub(crate) fn used(&self) -> bool {
        self.used
    }
}

impl Exchange {
    pub(super) fn abort(&self, error: &Error) {
        let first = self.partitions.abort(error.clone());
        self.null_arguments.abort(first);
    }

    /// Buffers one chunk when its group representation can remain fixed width.
    ///
    /// Whether it can is decided by the first chunk and never asked again, which is what the
    /// `Option` inside the slot records. A string key with no stable dictionary leaves `None` there
    /// and every instance then falls through to the general table together, rather than some of the
    /// rows being counted here and the rest being counted there.
    pub(crate) fn buffer(
        slot: &OnceLock<Option<Self>>,
        keys: &[Key<'_>],
        user: &Vector,
        rows: usize,
        local: &mut Local,
    ) -> Result<bool> {
        if rows == 0 {
            return Ok(true);
        }
        if !(1..=2).contains(&keys.len()) {
            return Err(Error::internal(
                "a grouped distinct exchange received the wrong key width",
            ));
        }
        validate_input(keys, user, rows)?;
        let state =
            slot.get_or_init(|| Shape::plan(keys).map(|shape| Self::new(shape, &local.memory)));
        let Some(state) = state else { return Ok(false) };
        state.scatter_blocks(keys, user, rows, local)?;
        Ok(true)
    }

    fn scatter_blocks(
        &self,
        keys: &[Key<'_>],
        user: &Vector,
        rows: usize,
        local: &mut Local,
    ) -> Result<()> {
        local.user.read_reserved(rows, user, &mut local.scratch)?;
        let nulled = local.user.nulled();
        let held_user = local.user.cut(rows)?;
        let reader =
            self.reader(keys, rows, &mut local.keys, &mut local.codes, &mut local.scratch)?;
        // With one column the record's validity carries the null, so the loop below has to know
        // where to look for it. With several the null is already inside the code.
        let group_nulls = match &self.shape {
            Shape::Alone(_) => nulls_of(keys[0].vector),
            Shape::Many(_) => None,
        };
        let pairs = Run::partitions(&mut local.partitions, &local.memory, &mut local.scratch)?;
        let mut repeat = Repeat::default();
        if !nulled {
            match group_nulls {
                None => {
                    for (row, &user) in held_user.iter().enumerate() {
                        let group = reader.at(row);
                        if repeat.fresh(group, true, user) {
                            scatter(pairs, group, true, user)?;
                        }
                    }
                }
                Some(nulls) => {
                    for (row, &user) in held_user.iter().enumerate() {
                        let valid = !nulls.is_null_at(row);
                        let group = if valid { reader.at(row) } else { 0 };
                        if repeat.fresh(group, valid, user) {
                            scatter(pairs, group, valid, user)?;
                        }
                    }
                }
            }
        } else {
            if local.null_arguments.is_empty() {
                local.null_arguments = buffer::with_capacity(PARTITIONS, &mut local.scratch)?;
                local.null_arguments.resize_with(PARTITIONS, || NullArguments {
                    groups: Vec::new(),
                    null_key: false,
                    held: local.memory.reservation(),
                });
            }
            for (row, &held) in held_user.iter().enumerate() {
                let valid = group_nulls.is_none_or(|nulls| !nulls.is_null_at(row));
                let group = if valid { reader.at(row) } else { 0 };
                if user.is_null_at(row) {
                    let at = pairs::group_partition(pairs::group_hash(group, valid));
                    local.null_arguments[at].record(group, valid)?;
                } else if repeat.fresh(group, valid, held) {
                    scatter(pairs, group, valid, held)?;
                }
            }
        }
        local.used = true;
        Ok(())
    }

    /// One chunk's keys read the way the shape says they are held.
    fn reader<'a>(
        &self,
        keys: &[Key<'a>],
        rows: usize,
        blocks: &'a mut Vec<SignedBlock>,
        codes: &'a mut Vec<i32>,
        scratch: &mut Reservation,
    ) -> Result<GroupReader<'a>> {
        if keys.len() != self.shape.columns().len() {
            return Err(Error::internal(
                "a grouped distinct exchange received the wrong key width",
            ));
        }
        if blocks.is_empty() {
            *blocks = buffer::with_capacity(keys.len(), scratch)?;
            blocks.resize_with(keys.len(), SignedBlock::default);
        }
        for ((key, column), block) in keys.iter().zip(self.shape.columns()).zip(blocks.iter_mut()) {
            if matches!(column, Column::Signed(_)) {
                block.read_reserved(rows, key.vector, scratch)?;
            }
        }
        match &self.shape {
            Shape::Alone(column) => {
                Ok(GroupReader::Alone(column_reader(&keys[0], column, rows, &blocks[0])?))
            }
            Shape::Many(composite) => {
                codes.clear();
                if codes.capacity() < rows {
                    buffer::set_capacity(codes, rows, scratch)?;
                }
                codes.resize(rows, 0);
                for (at, key) in keys.iter().enumerate() {
                    let reader = column_reader(key, &composite.columns[at], rows, &blocks[at])?;
                    lay(codes, &reader, nulls_of(key.vector), at, composite)?;
                }
                Ok(GroupReader::Many(codes))
            }
        }
    }

    fn new(shape: Shape, memory: &Memory) -> Self {
        Self {
            shape,
            partitions: PartitionedRuns::new(PARTITIONS, Run::len, memory),
            null_arguments: PartitionedRuns::new(PARTITIONS, NullArguments::len, memory),
            held: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn combine(&self, local: Local) -> Result<()> {
        self.partitions
            .combine(local.partitions)
            .and_then(|()| {
                if !local.null_arguments.is_empty() {
                    self.null_arguments.combine(local.null_arguments)?;
                }
                Ok(())
            })
            .inspect_err(|error| self.abort(error))
    }

    /// Throws duplicate pairs away a partition at a time and then counts groups a split at a time.
    ///
    /// The two passes are partitioned on different things and that is the point of there being two
    /// of them. Throwing duplicates away is the expensive pass, because its table holds a row per
    /// distinct pair and every probe into it is a cache miss, so the rows are partitioned on the
    /// pair and every partition gets an equal share of them whatever the grouping column looks
    /// like. Counting is the cheap pass, because its table holds a row per group and a query with
    /// few enough groups to be lopsided has a table small enough to sit in cache, so it is
    /// partitioned on the group, which puts every group in one split and lets each split take its
    /// own top rows with nobody to agree with afterwards.
    ///
    /// Partitioning on the group throughout is what this used to do, and it gave the whole of a
    /// group's deduplicating to one thread. On the million row ClickBench file one region holds
    /// eighteen percent of the distinct pairs, so one of sixteen partitions did three times the
    /// average share and the other fifteen waited for it.
    pub(crate) fn finish(
        &self,
        threads: &Lease<'_>,
        bound: usize,
        memory: &Memory,
    ) -> Result<Vec<Chunk>> {
        let partitions = self.partitions.seal().inspect_err(|error| self.abort(error))?;
        let null_arguments = (self.null_arguments.records()? != 0)
            .then(|| self.null_arguments.seal())
            .transpose()?;
        // The same rule a plain aggregate finishes on, for the same reason and rather more so. A row
        // costs more on this path: it probes a table that holds a slot per distinct pair, which is
        // most of the way to a slot per row, so the probe misses cache where a plain aggregate's
        // probe into a table of groups usually does not. That is what makes the second half of
        // [`pairs::finish_degree`] matter here, since a pass that is waiting on memory is the one a
        // thread past the machine's memory level parallelism does nothing for.
        let tasks = pairs::PairTasks::new(partitions, threads);
        let degree = tasks.degree;
        // A single worker needs only one group split. Otherwise retain the
        // full spread of the pair pass so skewed groups can be counted in parallel.
        let splits = if degree > 1 { tasks.count } else { 1 };
        let counted = tasks.deduplicate(threads, splits, memory)?;
        let pieces = counting_pieces(&sizes_of(&counted, splits), counted.len(), degree);
        let tallied = in_parallel(threads, pieces.len(), degree, "counted the groups of", |at| {
            let piece = &pieces[at];
            // A skewed split can have several pieces. Only its last piece
            // opens missing groups, after counting all of its own pairs.
            let zeros = match &null_arguments {
                Some(runs) if piece.parts.end == counted.len() => {
                    Some(runs.take_range(pairs::partition_range(piece.split, splits)?)?)
                }
                _ => None,
            };
            count_groups(
                &counted,
                piece,
                zeros.as_ref().map_or(&[], AsRef::as_ref),
                &self.shape,
                bound,
                memory,
            )
        })?;
        drop(null_arguments);
        // The distinct pairs are read for the last time by the pass above, so the room they took
        // goes back here rather than at the end of the query. Handing the four thousand vectors to
        // the leased threads to free instead was tried and is not worth it: on the million row
        // ClickBench file `COUNT(DISTINCT UserID) GROUP BY RegionID` frees them in 0.100 ms on this
        // thread and in 0.114 ms on sixteen, because the allocator sends a block freed by a thread
        // that did not allocate it down a slower path and because a pass this short is most of one
        // scatter and join.
        drop(counted);
        let mut chunks = Vec::new();
        let mut held = self.held.lock().map_err(poisoned)?;
        for Output { chunks: mut part, held: charge } in
            gathered(tallied, &self.shape, bound, memory)?
        {
            chunks.append(&mut part);
            held.push(charge);
        }
        Ok(chunks)
    }
}

/// One chunk's column read the way the shape says that column is held.
fn column_reader<'a>(
    key: &Key<'a>,
    column: &Column,
    rows: usize,
    block: &'a SignedBlock,
) -> Result<ColumnReader<'a>> {
    match (column, &key.codes) {
        (Column::Signed(kind), Codes::Signed) if kind == key.kind => {
            Ok(ColumnReader::Signed(block.cut(rows)?))
        }
        (Column::Dictionary(held), Codes::Dictionary(codes, dictionary))
            if Arc::ptr_eq(held, dictionary) =>
        {
            // The width is checked against `i32::MAX` and not just against the run because a
            // record holds four signed bytes. A code above that would narrow to a negative
            // number and land on some other code's group.
            let width = dictionary.len();
            if i32::try_from(width).is_err() {
                return Err(Error::internal(
                    "a stable dictionary has more codes than a group record holds",
                ));
            }
            Ok(ColumnReader::Dictionary(codes))
        }
        _ => Err(Error::internal("a grouped distinct exchange received two group code spaces")),
    }
}

/// A column's validity when the chunk has a null in it, and nothing when it has none.
fn nulls_of(vector: &Vector) -> Option<&Vector> {
    (!vector.none_null()).then_some(vector)
}

struct Output {
    chunks: Vec<Chunk>,
    held: Reservation,
}

/// Adds up the groups a split has in the pair partitions this piece was given.
///
/// Every pair of a group lands in the same split, because the split is picked by the group hash, so
/// a piece holding a whole split has nothing to agree with anybody about and the top rows it picks
/// are final. A piece holding part of one hands its counts back instead. See [`counting_pieces`].
///
/// The table is sized by the groups it finds rather than by the pairs it is handed, which is the
/// difference between a probe that stays in the first level of cache and one that does not. The two
/// numbers are far apart on the query this path exists for: a split of `COUNT(DISTINCT UserID)
/// GROUP BY RegionID` over a million rows is fourteen thousand pairs and ten groups, so a table
/// sized by the pairs is a hundred and thirty kilobytes with ten things in it, spread so thinly that
/// almost every one of those fourteen thousand probes lands on a line nothing else touches. Sized by
/// the groups it is two hundred and fifty six bytes and every probe is a hit.
///
/// So it starts at [`SPLIT_SEED`] slots and doubles while it is less than half empty, up to the size
/// the input could need, which is the size this used to start at. The doubling is a rehash of the
/// groups found so far and nothing else, because the counts stay where they are and the buckets hold
/// an index into them rather than a key, so the whole cost of growing is bounded by the group count
/// and the group count is what was too small to be worth the big table in the first place.
fn count_groups(
    counted: &[Option<Counted>],
    piece: &Piece,
    null_arguments: &[NullArguments],
    shape: &Shape,
    bound: usize,
    memory: &Memory,
) -> Result<Tallied> {
    let split = piece.split;
    let parts = &counted[piece.parts.clone()];
    let reserving = stage::Timing::start(Stage::Reserve);
    let input = parts
        .iter()
        .flatten()
        .map(|part| part.splits[split].len() + part.tallied[split].len())
        .sum::<usize>();
    let input = input.saturating_add(null_arguments.iter().map(NullArguments::len).sum());
    let mut table = Counts::new(input, 0, memory)?;
    reserving.stop(0);

    let timing = stage::Timing::start(Stage::Count);
    let mut nulls = 0_i64;
    for part in parts.iter().flatten() {
        for pair in &part.splits[split] {
            table.add(*pair, 1)?;
        }
        // A tallied group stands for as many pairs as its partition counted.
        for (pair, by) in &part.tallied[split] {
            table.add(*pair, i64::from(*by))?;
        }
        // Preserve the NULL group even if the first task in this piece was empty.
        if part.nulls > 0 && pairs::null_split(part.splits.len()) == split {
            nulls += i64::from(part.nulls);
        }
    }
    if nulls > 0 {
        table.add_null(nulls)?;
    }
    for run in null_arguments {
        for group in &run.groups {
            table.add(*group, 0)?;
        }
        if run.null_key {
            table.add_null(0)?;
        }
    }
    drop(table.buckets);
    drop(table.working);
    timing.stop(0);

    // Only a piece covering every pair partition can select final rows.
    // The last piece also owns the NULL arguments, even when it is partial.
    if parts.len() != counted.len() {
        // Move the reservation with the vectors. Only the buckets were temporary.
        return Ok(Tallied::Part(Partial {
            split,
            groups: table.groups,
            counts: table.counts,
            null: table.null,
            _held: table.held,
        }));
    }
    emit(&table.groups, &table.counts, table.null, shape, bound, memory).map(Tallied::Whole)
}

/// The table [`count_groups`] counts a split's groups into.
struct Counts {
    buckets: Vec<u32>,
    working: Reservation,
    /// The size the input could need, past which the table is not grown.
    ceiling: usize,
    groups: Vec<Grouped>,
    counts: Vec<i64>,
    /// The slot of the null group. Its count sits beside the others, and no bucket holds it, since
    /// it is never looked for by its key.
    null: Option<usize>,
    held: Reservation,
}

impl Counts {
    /// When adding up partial results each input is already a group.
    fn new(input: usize, initial_groups: usize, memory: &Memory) -> Result<Self> {
        let slots = |rows: usize| {
            rows.saturating_mul(2)
                .max(SPLIT_SEED)
                .checked_next_power_of_two()
                .ok_or_else(|| Error::out_of_memory("a grouped distinct radix split is too large"))
        };
        let mut working = memory.reservation();
        let mut held = memory.reservation();
        let capacity = slots(initial_groups)?;
        let mut buckets = buffer::with_capacity(capacity, &mut working)?;
        buckets.resize(capacity, EMPTY);
        Ok(Self {
            buckets,
            working,
            ceiling: slots(input)?,
            groups: buffer::with_capacity(initial_groups, &mut held)?,
            counts: buffer::with_capacity(initial_groups, &mut held)?,
            null: None,
            held,
        })
    }

    /// Adds `by` pairs to the null group, opening it if this is the first of them.
    fn add_null(&mut self, by: i64) -> Result<()> {
        match self.null {
            Some(slot) => added(&mut self.counts[slot], by),
            None => {
                self.null = Some(self.groups.len());
                buffer::push(&mut self.groups, Grouped { group: 0 }, &mut self.held)?;
                buffer::push(&mut self.counts, by, &mut self.held)?;
                Ok(())
            }
        }
    }

    /// Adds `by` pairs to `pair`'s group, opening it if this is the first of them.
    ///
    /// Always inlined, because it is the whole of the counting loop and it is called from two
    /// places. As a closure it was left out of line, which cost four percent of the instructions
    /// of `COUNT(DISTINCT UserID) GROUP BY SearchPhrase`.
    #[inline(always)]
    fn add(&mut self, pair: Grouped, by: i64) -> Result<()> {
        let capacity = self.buckets.len();
        let mask = capacity - 1;
        let mut at = pair.hash() as usize & mask;
        loop {
            let slot = self.buckets[at];
            if slot == EMPTY {
                self.buckets[at] = u32::try_from(self.groups.len()).map_err(|_| {
                    Error::out_of_memory("a grouped distinct radix split is too large")
                })?;
                buffer::push(&mut self.groups, pair, &mut self.held)?;
                buffer::push(&mut self.counts, by, &mut self.held)?;
                if self.groups.len().saturating_mul(2) > capacity && capacity < self.ceiling {
                    let old = buffer::bytes(&self.buckets);
                    self.buckets =
                        rehashed(capacity * 2, &self.groups, self.null, &mut self.working)?;
                    self.working.shrink(old);
                }
                return Ok(());
            }
            let slot = slot as usize;
            // One index into each vector rather than three and two. The comparison used to name
            // `groups[slot]` once a field and the count named `counts[slot]` on both sides of its
            // own assignment, and each of those is a bounds check and a load that the one before
            // it already paid for. See [`Grouped`].
            if self.groups[slot] == pair {
                return added(&mut self.counts[slot], by);
            }
            at = (at + 1) & mask;
        }
    }
}

/// The best `bound` groups of a finished tally, as the rows they stand for.
fn emit(
    groups: &[Grouped],
    counts: &[i64],
    null: Option<usize>,
    shape: &Shape,
    bound: usize,
    memory: &Memory,
) -> Result<Output> {
    let timing = stage::Timing::start(Stage::Emit);
    let mut scratch = memory.reservation();
    let mut output = buffer::with_capacity(bound.min(groups.len()), &mut scratch)?;
    {
        // Selection slots expire before the result chunks are packed.
        let mut slots = memory.reservation();
        let mut best = buffer::with_capacity(bound.min(groups.len()), &mut slots)?;
        super::sink::select_largest(&mut best, groups.len(), bound, |slot| counts[slot]);
        best.sort_unstable();
        for slot in best {
            let group = (null != Some(slot)).then_some(groups[slot]);
            output.push(shape.row(group, counts[slot], &mut scratch)?);
        }
    }
    let mut held = memory.reservation();
    let mut chunks = Vec::with_capacity(output.len().div_ceil(VECTOR_SIZE));
    for batch in output.chunks(VECTOR_SIZE) {
        chunks.push(pack(shape, batch, &mut held)?);
    }
    timing.stop(0);
    Ok(Output { chunks, held })
}

/// Borrow each decoded value directly. Collecting a column of cloned Values
/// would keep three copies of a long string live while building the vector.
fn pack(shape: &Shape, batch: &[Vec<Value>], held: &mut Reservation) -> Result<Chunk> {
    let before = held.bytes();
    held.grow(width(size_of::<Chunk>()))?;
    let mut columns = buffer::with_capacity(shape.columns().len() + 1, held)?;
    let kinds = shape.columns().iter().map(Column::kind).chain([LogicalType::BigInt]);
    for (at, kind) in kinds.enumerate() {
        let start = held.bytes();
        let mut builder = Builder::new(kind, 0);
        let mut nullable = false;
        for row in batch {
            nullable |= row[at].is_null();
            builder.push_reserved(&row[at], held)?;
        }
        // finish moves the flat payload but builds validity while the
        // builder still holds its own null bits. All-null masks normalize away.
        if nullable {
            held.grow(width(batch.len().div_ceil(64) * size_of::<u64>()))?;
        }
        let column = builder.finish()?;
        drop(builder);
        let reserved = held.bytes() - start;
        let payload = width(column.footprint() - size_of::<Vector>());
        if reserved > payload {
            held.shrink(reserved - payload);
        } else if reserved < payload {
            held.grow(payload - reserved)?;
        }
        columns.push(column);
    }
    let chunk = Chunk::with_rows(columns, batch.len())?;
    debug_assert_eq!(held.bytes() - before, width(chunk.footprint()));
    Ok(chunk)
}

/// What one piece of the counting pass made.
enum Tallied {
    /// The piece held a whole split, so its counts are final and it took its own top rows.
    Whole(Output),
    /// The piece held part of a split, so its counts still have to meet the rest of that split.
    Part(Partial),
}

/// One piece's counts for part of a split, on their way to meeting the other pieces of it.
struct Partial {
    split: usize,
    groups: Vec<Grouped>,
    counts: Vec<i64>,
    null: Option<usize>,
    _held: Reservation,
}

/// One piece of the counting pass, which is a split and which of the pair partitions to read of it.
///
/// See [`counting_pieces`] for why a split is ever read in more than one piece.
struct Piece {
    split: usize,
    parts: std::ops::Range<usize>,
}

/// How many pairs each split was handed, which is what decides how the counting pass is cut up.
fn sizes_of(counted: &[Option<Counted>], splits: usize) -> Vec<usize> {
    let mut sizes = vec![0_usize; splits];
    for part in counted.iter().flatten() {
        for (split, held) in part.splits.iter().enumerate().take(splits) {
            sizes[split] += held.len() + part.tallied[split].len();
        }
    }
    sizes
}

/// The counting pass cut into pieces, with a split that is too big for one thread cut further.
///
/// A split is all the pairs of some set of groups, and which groups land together is the group hash,
/// so a split is as lopsided as the grouping column is. On the million row ClickBench file
/// `COUNT(DISTINCT UserID) GROUP BY RegionID` puts eighteen percent of the distinct pairs in one
/// region, and that region is one group, so no number of splits divides it. Measured there, the
/// counting pass had 2.42 ms of work to do, finished in 0.403 ms, and the thread that drew the big
/// region took 0.376 ms of that against the 0.151 ms sixteen threads would have taken between them.
///
/// So a split whose share is more than one thread's worth is read in several pieces instead, each
/// taking a range of the pair partitions the deduplication left. Those pieces cannot pick top rows,
/// because none of them has all of any group's pairs, so they hand their counts back to be added up.
/// That is cheap precisely when it happens: a split is only ever oversized because a few groups in it
/// are huge, and it is the group count and not the pair count that the adding up walks.
///
/// A split that fits stays exactly as it was, one piece reading every partition and picking its own
/// top rows, so an even grouping column pays nothing for this and nothing about its output moves.
/// On that query five of the sixty seven pieces are cut ones and the pass finishes in 0.32 ms.
fn counting_pieces(sizes: &[usize], parts: usize, degree: usize) -> Vec<Piece> {
    let total = sizes.iter().sum::<usize>();
    let fair = total.div_ceil(degree.max(1)).max(1);
    let mut pieces = Vec::with_capacity(sizes.len());
    for (split, &size) in sizes.iter().enumerate() {
        let ways = size.div_ceil(fair).min(parts).max(1);
        let per = parts.div_ceil(ways);
        let mut from = 0;
        while from < parts {
            let to = (from + per).min(parts);
            pieces.push(Piece { split, parts: from..to });
            from = to;
        }
    }
    pieces
}

/// Every piece's counts turned into output, adding up the pieces that only had part of a split.
///
/// The pieces arrive in split order and a split's pieces are next to each other, so a run of parts
/// is gathered as it is reached and the splits that were read whole pass straight through. The
/// output is in the same order it would have been in had nothing been cut up.
fn gathered(
    tallied: Vec<Tallied>,
    shape: &Shape,
    bound: usize,
    memory: &Memory,
) -> Result<Vec<Output>> {
    let mut out = Vec::with_capacity(tallied.len());
    let mut run: Vec<Partial> = Vec::new();
    for piece in tallied {
        match piece {
            Tallied::Whole(output) => out.push(output),
            Tallied::Part(part) => {
                if run.first().is_some_and(|first| first.split != part.split) {
                    out.push(added_up(std::mem::take(&mut run), shape, bound, memory)?);
                }
                run.push(part);
            }
        }
    }
    if !run.is_empty() {
        out.push(added_up(run, shape, bound, memory)?);
    }
    Ok(out)
}

/// One split's pieces added together and then asked for its top rows.
///
/// The table is sized by the groups the pieces found, which is the whole reason cutting a split up
/// is affordable. A split is cut up because one of its groups holds a great many pairs, and a group
/// is one entry here however many pairs it had.
fn added_up(parts: Vec<Partial>, shape: &Shape, bound: usize, memory: &Memory) -> Result<Output> {
    let input = parts.iter().map(|part| part.groups.len()).sum::<usize>();
    let mut table = Counts::new(input, input, memory)?;
    for part in parts {
        for (slot, (pair, &by)) in part.groups.iter().zip(&part.counts).enumerate() {
            if part.null == Some(slot) {
                table.add_null(by)?;
            } else {
                table.add(*pair, by)?;
            }
        }
        // Each partial and its reservation drop together after the last read.
    }
    drop(table.buckets);
    drop(table.working);
    emit(&table.groups, &table.counts, table.null, shape, bound, memory)
}

/// The slots a split's group table starts with, which is one cache line of them and then some.
///
/// Small enough that the table a query with a handful of groups builds fits in the first level of
/// cache beside everything else the fold is touching, and large enough that a query with a handful
/// of groups never has to grow it at all. See [`count_groups`].
const SPLIT_SEED: usize = 64;

/// A fresh table of `capacity` slots holding every group in `groups` at its index but the null one.
///
/// Only the groups are rehashed. The counts are indexed by the same number the buckets hold, so
/// nothing about them moves when the table grows.
fn rehashed(
    capacity: usize,
    groups: &[Grouped],
    null: Option<usize>,
    working: &mut Reservation,
) -> Result<Vec<u32>> {
    let mask = capacity - 1;
    let mut buckets = buffer::with_capacity(capacity, working)?;
    buckets.resize(capacity, EMPTY);
    for (slot, group) in groups.iter().enumerate() {
        if null == Some(slot) {
            continue;
        }
        let slot = u32::try_from(slot)
            .map_err(|_| Error::out_of_memory("a grouped distinct radix split is too large"))?;
        let mut at = group.hash() as usize & mask;
        while buckets[at] != EMPTY {
            at = (at + 1) & mask;
        }
        buckets[at] = slot;
    }
    Ok(buckets)
}

/// Adds `by` pairs to a group's count.
#[inline]
fn added(count: &mut i64, by: i64) -> Result<()> {
    *count = count
        .checked_add(by)
        .ok_or_else(|| Error::out_of_range("COUNT(DISTINCT BIGINT) overflowed"))?;
    Ok(())
}

fn width(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn poisoned<T>(_: T) -> Error {
    Error::internal("a grouped distinct radix lock was poisoned")
}

/// Radix-partitioned grouped `COUNT(DISTINCT BIGINT)` using a lossless 64-bit composite group key
/// for 1..=3 integer/dictionary columns without requiring a `TopN` parent.
///
/// Partitions `(group_key: u64, value: i64)` pairs by `group_key` across 64 radix buckets, then
/// sorts and deduplicates each bucket in L2 cache on worker threads with zero per-group heap
/// allocations, emitting columnar dictionary/flat chunks directly.
#[derive(Debug)]
struct WideComposite {
    columns: Vec<Column>,
    lows: Vec<i64>,
    spans: Vec<u64>,
    strides: Vec<u64>,
    total_span: u64,
}

impl WideComposite {
    fn plan(keys: &[Key<'_>]) -> Option<Self> {
        let mut columns = Vec::with_capacity(keys.len());
        for key in keys {
            columns.push(match key.codes {
                Codes::Loose => return None,
                Codes::Signed => Column::Signed(key.kind.clone()),
                Codes::Dictionary(_, dictionary) => Column::Dictionary(Arc::clone(dictionary)),
            });
        }
        let lows = columns.iter().map(Column::low).collect::<Option<Vec<_>>>()?;
        let mut spans = Vec::with_capacity(columns.len());
        for col in &columns {
            let w = col.width()?;
            let s = u64::try_from(w).ok()?.checked_add(1)?;
            spans.push(s);
        }
        let mut strides = vec![1_u64; spans.len()];
        let mut total: u128 = 1;
        for at in (0..spans.len()).rev() {
            strides[at] = u64::try_from(total).ok()?;
            total = total.checked_mul(u128::from(spans[at]))?;
        }
        if total > u128::from(u64::MAX) {
            return None;
        }
        Some(Self { columns, lows, spans, strides, total_span: total as u64 })
    }

    fn emit_chunk(&self, groups: &[(u64, i64)], held: &mut Reservation) -> Result<Chunk> {
        let rows = groups.len();
        let mut cols = buffer::with_capacity(self.columns.len() + 1, held)?;
        for (at, column) in self.columns.iter().enumerate() {
            let stride = self.strides[at];
            let span = self.spans[at];
            let low = self.lows[at];
            let start = held.bytes();
            let mut valid = buffer::with_capacity(rows, held)?;
            // Decode straight into the final width. Zero denotes a NULL in
            // this column, including for a dictionary with a valid code 0.
            let values = groups.iter().map(|&(code, _)| {
                let here = (code / stride) % span;
                valid.push(here != 0);
                if here == 0 { 0 } else { (here - 1) as i64 + low }
            });
            let mut vector = match column {
                Column::Dictionary(dict) => {
                    let mut codes = buffer::with_capacity(rows, held)?;
                    codes.extend(values.map(|v| v as u32));
                    Vector::stable_dictionary(codes, Arc::clone(dict))?
                }
                Column::Signed(kind) => {
                    let data = match kind {
                        LogicalType::TinyInt => {
                            let mut vals = buffer::with_capacity(rows, held)?;
                            vals.extend(values.map(|v| v as i8));
                            Data::Int8(vals.into())
                        }
                        LogicalType::SmallInt => {
                            let mut vals = buffer::with_capacity(rows, held)?;
                            vals.extend(values.map(|v| v as i16));
                            Data::Int16(vals.into())
                        }
                        LogicalType::Integer => {
                            let mut vals = buffer::with_capacity(rows, held)?;
                            vals.extend(values.map(|v| v as i32));
                            Data::Int32(vals.into())
                        }
                        _ => return Err(Error::internal("unsupported wide distinct key type")),
                    };
                    Vector::flat(kind.clone(), data)?
                }
            };
            if valid.contains(&false) {
                held.grow(width(rows.div_ceil(64) * size_of::<u64>()))?;
                vector = vector.with_validity(Validity::from_run(&valid));
            }
            drop(valid);
            // Release staging and normalized masks, and include the same
            // share of a stable dictionary as the finished chunk.
            let reserved = held.bytes() - start;
            let payload = width(vector.footprint() - size_of::<Vector>());
            if reserved > payload {
                held.shrink(reserved - payload);
            } else if reserved < payload {
                held.grow(payload - reserved)?;
            }
            cols.push(vector);
        }
        let mut counts = buffer::with_capacity(rows, held)?;
        counts.extend(groups.iter().map(|&(_, count)| count));
        cols.push(Vector::flat(LogicalType::BigInt, Data::Int64(counts.into()))?);
        Chunk::with_rows(cols, rows)
    }
}

#[derive(Debug)]
struct WideRun {
    pairs: Vec<(u64, i64)>,
    null_groups: Vec<u64>,
    held: Reservation,
}

impl WideRun {
    fn pair_bytes(capacity: usize) -> Result<u64> {
        capacity
            .checked_mul(size_of::<(u64, i64)>())
            .map(|bytes| bytes as u64)
            .ok_or_else(|| Error::out_of_memory("wide distinct run too large"))
    }

    fn with_capacity(capacity: usize, batch: &mut Reservation) -> Result<Self> {
        let requested = Self::pair_bytes(capacity)?;
        let mut held = batch.split(requested)?;
        let mut pairs = Vec::new();
        pairs
            .try_reserve_exact(capacity)
            .map_err(|_| Error::out_of_memory("could not allocate wide distinct run"))?;
        let extra = buffer::bytes(&pairs) - requested;
        if extra != 0 {
            held.grow(extra)?;
        }
        Ok(Self { pairs, null_groups: Vec::new(), held })
    }

    fn len(&self) -> usize {
        self.pairs.len() + self.null_groups.len()
    }

    // Keep the fallible allocation and budget update off the common scatter path.
    #[inline]
    fn push_pair(&mut self, group: u64, user: i64) -> Result<()> {
        if self.pairs.len() == self.pairs.capacity() {
            return buffer::push(&mut self.pairs, (group, user), &mut self.held);
        }
        self.pairs.push((group, user));
        Ok(())
    }

    fn push_null(&mut self, group: u64) -> Result<()> {
        buffer::push(&mut self.null_groups, group, &mut self.held)
    }
}

#[derive(Debug)]
pub(crate) struct WideLocal {
    partitions: Vec<WideRun>,
    memory: Memory,
    blocks: Vec<SignedBlock>,
    user: SignedBlock,
    codes: Vec<u64>,
    scratch: Reservation,
}

impl WideLocal {
    pub(crate) fn new(memory: &Memory) -> Self {
        Self {
            partitions: Vec::new(),
            memory: memory.clone(),
            scratch: memory.reservation(),
            blocks: Vec::new(),
            user: SignedBlock::default(),
            codes: Vec::new(),
        }
    }

    pub(crate) fn used(&self) -> bool {
        !self.partitions.is_empty()
    }
}

#[derive(Debug)]
pub(crate) struct WideExchange {
    composite: WideComposite,
    partitions: PartitionedRuns<WideRun>,
}

impl WideExchange {
    fn new(composite: WideComposite, memory: &Memory) -> Self {
        Self { composite, partitions: PartitionedRuns::new(PARTITIONS, WideRun::len, memory) }
    }

    pub(crate) fn buffer(
        slot: &OnceLock<Option<Self>>,
        keys: &[Key<'_>],
        user: &Vector,
        rows: usize,
        local: &mut WideLocal,
    ) -> Result<bool> {
        if rows == 0 {
            return Ok(true);
        }
        if !(1..=3).contains(&keys.len()) {
            return Err(Error::internal(
                "a wide grouped distinct exchange received the wrong key width",
            ));
        }
        validate_input(keys, user, rows)?;
        let state = slot.get_or_init(|| {
            WideComposite::plan(keys).map(|composite| Self::new(composite, &local.memory))
        });
        let Some(state) = state else { return Ok(false) };
        state
            .scatter_chunk(keys, user, rows, local)
            .map_err(|error| state.partitions.abort(error))?;
        Ok(true)
    }

    fn scatter_chunk(
        &self,
        keys: &[Key<'_>],
        user: &Vector,
        rows: usize,
        local: &mut WideLocal,
    ) -> Result<()> {
        let WideLocal { memory, partitions, blocks, user: user_block, codes, scratch } = local;
        if keys.len() != self.composite.columns.len() {
            return Err(Error::internal("wide distinct exchange received wrong key width"));
        }
        user_block.read_reserved(rows, user, scratch)?;
        let user_nulled = user_block.nulled();
        let user_vals = user_block.cut(rows)?;

        if blocks.is_empty() {
            *blocks = buffer::with_capacity(keys.len(), scratch)?;
            blocks.resize_with(keys.len(), SignedBlock::default);
        }
        for ((key, col), block) in keys.iter().zip(&self.composite.columns).zip(blocks.iter_mut()) {
            if matches!(col, Column::Signed(_)) {
                block.read_reserved(rows, key.vector, scratch)?;
            }
        }
        let mut readers = Vec::with_capacity(keys.len());
        for ((key, col), block) in keys.iter().zip(&self.composite.columns).zip(blocks.iter()) {
            readers.push(column_reader(key, col, rows, block)?);
        }

        codes.clear();
        if codes.capacity() < rows {
            buffer::set_capacity(codes, rows, scratch)?;
        }
        codes.resize(rows, 0);
        for (at, (reader, key)) in readers.iter().zip(keys).enumerate() {
            let low = i128::from(self.composite.lows[at]);
            let span = u128::from(self.composite.spans[at]);
            let stride = self.composite.strides[at];
            let nulls = nulls_of(key.vector);
            match (reader, nulls) {
                (ColumnReader::Dictionary(dict_codes), None) => {
                    for (slot, &c) in codes.iter_mut().zip(&dict_codes[..rows]) {
                        *slot += (u64::from(c) + 1) * stride;
                    }
                }
                (ColumnReader::Signed(vals), None) => {
                    for (slot, &v) in codes.iter_mut().zip(&vals[..rows]) {
                        let here = (i128::from(v) - low + 1) as u128;
                        if here >= span {
                            return Err(Error::internal("wide distinct key out of range"));
                        }
                        *slot += (here as u64) * stride;
                    }
                }
                (reader, Some(null_vec)) => {
                    for (row, slot) in codes.iter_mut().enumerate() {
                        if null_vec.is_null_at(row) {
                            continue;
                        }
                        let here = (i128::from(reader.at(row)) - low + 1) as u128;
                        if here >= span {
                            return Err(Error::internal("wide distinct key out of range"));
                        }
                        *slot += (here as u64) * stride;
                    }
                }
            }
        }

        // The local array and decode buffers die at combine. Each nonempty
        // run carries both payloads and their charge through the last read.
        let dense_width = self.dense_part_width();
        let shift = u64::BITS - PARTITIONS.ilog2();
        let partition = |g| (spread(mix(0, g)) >> shift) as usize;
        if partitions.is_empty() {
            *partitions = buffer::with_capacity(PARTITIONS, scratch)?;
            if dense_width.is_none() && !user_nulled && rows > 4 {
                // Skip intermediate doublings without paying for empty partitions.
                // Reserve once per worker, then give each run its own charge.
                let mut capacities = [0usize; PARTITIONS];
                for &g in codes.iter() {
                    capacities[partition(g)] += 1;
                }
                let mut bytes = 0u64;
                for count in &mut capacities {
                    if *count != 0 {
                        *count = count.next_power_of_two().max(4);
                        bytes = bytes
                            .checked_add(WideRun::pair_bytes(*count)?)
                            .ok_or_else(|| Error::out_of_memory("wide distinct batch too large"))?;
                    }
                }
                let mut batch = memory.reserve(bytes)?;
                for capacity in capacities {
                    // Only a complete directory may mark the local as used.
                    let run = WideRun::with_capacity(capacity, &mut batch)
                        .inspect_err(|_| partitions.clear())?;
                    partitions.push(run);
                }
            } else {
                partitions.resize_with(PARTITIONS, || WideRun {
                    pairs: Vec::new(),
                    null_groups: Vec::new(),
                    held: memory.reservation(),
                });
            }
        }
        if let Some(part_w) = dense_width {
            if !user_nulled {
                for (&g, &u) in codes.iter().zip(user_vals) {
                    let p = ((g / part_w) as usize).min(PARTITIONS - 1);
                    partitions[p].push_pair(g, u)?;
                }
            } else {
                for (row, (&g, &u)) in codes.iter().zip(user_vals).enumerate() {
                    let p = ((g / part_w) as usize).min(PARTITIONS - 1);
                    if user.is_null_at(row) {
                        partitions[p].push_null(g)?;
                    } else {
                        partitions[p].push_pair(g, u)?;
                    }
                }
            }
        } else if !user_nulled {
            for (&g, &u) in codes.iter().zip(user_vals) {
                let p = partition(g);
                partitions[p].push_pair(g, u)?;
            }
        } else {
            for (row, (&g, &u)) in codes.iter().zip(user_vals).enumerate() {
                let p = partition(g);
                if user.is_null_at(row) {
                    partitions[p].push_null(g)?;
                } else {
                    partitions[p].push_pair(g, u)?;
                }
            }
        }
        Ok(())
    }

    /// When the total composite key space fits in `<= 4M` codes, partition by contiguous key
    /// ranges so each partition owns a tiny dense local group range and can count-bucket instead
    /// of sorting 128-bit `(group, value)` pairs.
    fn dense_part_width(&self) -> Option<u64> {
        const DENSE_MAX: u64 = 1 << 22;
        if self.composite.total_span > 0 && self.composite.total_span <= DENSE_MAX {
            Some(self.composite.total_span.div_ceil(PARTITIONS as u64).max(1))
        } else {
            None
        }
    }

    pub(super) fn abort(&self, error: &Error) {
        self.partitions.abort(error.clone());
    }

    pub(super) fn combine(&self, local: WideLocal) -> Result<()> {
        self.partitions.combine(local.partitions)
    }

    pub(super) fn finish(
        &self,
        threads: &Lease<'_>,
        memory: &Memory,
    ) -> Result<(Vec<Chunk>, Vec<Reservation>)> {
        let timing = stage::Timing::start(Stage::Fold);
        let dense_width = self.dense_part_width();
        let partitions = self.partitions.seal()?;
        let parts = in_parallel(threads, PARTITIONS, threads.degree(), "wide distinct", |at| {
            let mut runs = partitions.take(at)?;
            if runs.as_ref().is_empty() {
                return Ok(None);
            }
            let total_pairs: usize = runs.as_ref().iter().map(|r| r.pairs.len()).sum();
            let total_nulls: usize = runs.as_ref().iter().map(|r| r.null_groups.len()).sum();
            let mut group_charge = memory.reservation();
            let mut groups: Vec<(u64, i64)> = Vec::new();
            if let Some(part_w) = dense_width {
                let base = (at as u64) * part_w;
                let end = (base + part_w).min(self.composite.total_span);
                let local_span = (end.saturating_sub(base)) as usize;
                if total_pairs > u32::MAX as usize {
                    return Err(Error::out_of_memory(
                        "too many pairs in a dense distinct partition",
                    ));
                }
                let mut working = memory.reservation();
                let mut counts = buffer::with_capacity::<u32>(local_span + 1, &mut working)?;
                counts.resize(local_span + 1, 0);
                for run in runs.as_ref() {
                    for &(g, _) in &run.pairs {
                        counts[(g - base) as usize + 1] += 1;
                    }
                }
                for i in 1..=local_span {
                    counts[i] += counts[i - 1];
                }
                let mut cursor = buffer::with_capacity(local_span, &mut working)?;
                cursor.extend_from_slice(&counts[..local_span]);
                let mut values = buffer::with_capacity(total_pairs, &mut working)?;
                values.resize(total_pairs, 0i64);
                let mut has_null = Vec::new();
                if total_nulls > 0 {
                    has_null = buffer::with_capacity(local_span, &mut working)?;
                    has_null.resize(local_span, false);
                }
                for run in runs.drain() {
                    for &(g, u) in &run.pairs {
                        let lg = (g - base) as usize;
                        let pos = cursor[lg] as usize;
                        cursor[lg] = (pos + 1) as u32;
                        values[pos] = u;
                    }
                    if !has_null.is_empty() {
                        for &g in &run.null_groups {
                            has_null[(g - base) as usize] = true;
                        }
                    }
                }
                drop(runs);
                for lg in 0..local_span {
                    let s = counts[lg] as usize;
                    let e = counts[lg + 1] as usize;
                    if s == e {
                        if !has_null.is_empty() && has_null[lg] {
                            buffer::push(&mut groups, (base + lg as u64, 0), &mut group_charge)?;
                        }
                        continue;
                    }
                    let slice = &mut values[s..e];
                    let count = match slice.len() {
                        1 => 1i64,
                        2 => 1 + i64::from(slice[0] != slice[1]),
                        _ => {
                            slice.sort_unstable();
                            let mut c = 1i64;
                            let mut prev = slice[0];
                            for &v in &slice[1..] {
                                if v != prev {
                                    c += 1;
                                    prev = v;
                                }
                            }
                            c
                        }
                    };
                    buffer::push(&mut groups, (base + lg as u64, count), &mut group_charge)?;
                }
            } else {
                let mut working = memory.reservation();
                let mut pairs = buffer::with_capacity(total_pairs, &mut working)?;
                let mut nulls = buffer::with_capacity(total_nulls, &mut working)?;
                for mut run in runs.drain() {
                    pairs.append(&mut run.pairs);
                    nulls.append(&mut run.null_groups);
                }
                drop(runs);
                pairs.sort_unstable();
                let mut i = 0;
                while i < pairs.len() {
                    let g = pairs[i].0;
                    let mut count = 1i64;
                    let mut prev_u = pairs[i].1;
                    i += 1;
                    while i < pairs.len() && pairs[i].0 == g {
                        let u = pairs[i].1;
                        if u != prev_u {
                            count += 1;
                            prev_u = u;
                        }
                        i += 1;
                    }
                    buffer::push(&mut groups, (g, count), &mut group_charge)?;
                }
                if !nulls.is_empty() {
                    nulls.sort_unstable();
                    nulls.dedup();
                    // Appended zero counts may be smaller than the last
                    // counted key. Only the original prefix is sorted.
                    let counted = groups.len();
                    for g in nulls {
                        if groups[..counted].binary_search_by_key(&g, |&(key, _)| key).is_err() {
                            buffer::push(&mut groups, (g, 0), &mut group_charge)?;
                        }
                    }
                }
            }
            let mut held = memory.reservation();
            let mut chunks = buffer::with_capacity(groups.len().div_ceil(VECTOR_SIZE), &mut held)?;
            for batch in groups.chunks(VECTOR_SIZE) {
                chunks.push(self.composite.emit_chunk(batch, &mut held)?);
            }
            Ok(Some(Output { chunks, held }))
        })
        .map_err(|error| self.partitions.abort(error))?;
        drop(partitions);
        timing.stop(0);
        let mut chunks = Vec::new();
        let mut charges = Vec::new();
        for part in parts.into_iter().flatten() {
            chunks.extend(part.chunks);
            charges.push(part.held);
        }
        Ok((chunks, charges))
    }
}

#[cfg(test)]
mod tests {
    use std::mem::size_of;
    use std::sync::Arc;

    use brew_common::{LogicalType, Memory, Value};
    use brew_vector::Vector;

    use crate::operators::aggregate::pairs::{Record, Run, distinct_pairs};
    use crate::operators::common::partition::Partition;

    use super::{Column, Composite, Shape, count_groups, counting_pieces, gathered, sizes_of};

    #[test]
    fn emitting_dictionary_groups_budgets_the_owned_row_through_chunk_packing() {
        let shape = Shape::Alone(Column::Dictionary(words()));
        let groups = [super::Grouped { group: 1 }];
        let emit = |memory: &Memory| super::emit(&groups, &[7], None, &shape, 1, memory);
        let memory = Memory::unlimited();
        let output = emit(&memory).unwrap();
        let bytes = output.chunks[0].footprint() as u64;
        let staging = (size_of::<Vec<Value>>() + 2 * size_of::<Value>() + "one".len()) as u64;
        assert_eq!(memory.peak(), bytes + staging);
        assert_eq!(memory.used(), bytes);
        drop(output);
        assert_eq!(memory.used(), 0);

        let denied = Memory::with_limit(bytes + staging - 1);
        assert!(matches!(emit(&denied), Err(e) if e.code() == brew_common::ErrorCode::OutOfMemory));
        assert_eq!(denied.used(), 0);
    }

    #[test]
    fn long_dictionary_key_packs_without_cloning_a_column() {
        let text = Value::Varchar("g".repeat(8192));
        let dict = Vector::from_values(LogicalType::Varchar, std::slice::from_ref(&text)).unwrap();
        let shape = Shape::Alone(Column::Dictionary(Arc::new(dict)));
        let groups = [super::Grouped { group: 0 }];
        let emit = |memory: &Memory| super::emit(&groups, &[9], None, &shape, 1, memory);
        let memory = Memory::with_limit(24000);
        let output = emit(&memory).unwrap();
        let chunk = &output.chunks[0];
        assert_eq!(chunk.value_at(0, 0), text);
        let staging = size_of::<Vec<Value>>() + 2 * size_of::<Value>() + 8192;
        let peak = (staging + chunk.footprint()) as u64;
        assert_eq!(memory.peak(), peak);
        assert_eq!(memory.used(), chunk.footprint() as u64);
        drop(output);
        assert_eq!(memory.used(), 0);
        for limit in [peak - 1, peak] {
            let memory = Memory::with_limit(limit);
            let result = emit(&memory);
            if limit < peak {
                assert!(
                    matches!(result, Err(e) if e.code() == brew_common::ErrorCode::OutOfMemory)
                );
            } else {
                drop(result.unwrap());
            }
            assert_eq!(memory.used(), 0);
        }
    }

    #[test]
    fn distinct_pack_releases_builder_null_bits_after_each_column() {
        let memory = Memory::unlimited();
        let batch =
            vec![vec![Value::Null, Value::BigInt(3)], vec![Value::Integer(7), Value::BigInt(4)]];
        let mut held = memory.reservation();
        let chunk = super::pack(&signed(), &batch, &mut held).unwrap();
        assert_eq!(chunk.value_at(0, 0), Value::Null);
        assert_eq!(chunk.value_at(1, 0), Value::Integer(7));
        assert_eq!(memory.used(), chunk.footprint() as u64);
        drop(chunk);
        drop(held);
        assert_eq!(memory.used(), 0);
        // With only NULLs the transient output bitmap is normalized away.
        // The builder's sixteen u64 null words cost as much as the eventual
        // sixteen i64 count slots. Only the extra bitmap raises the peak.
        memory.forget_peak();
        let mut held = memory.reservation();
        let chunk = super::pack(&signed(), &batch[..1], &mut held).unwrap();
        let peak = chunk.footprint() as u64 + 8;
        assert_eq!(memory.peak(), peak);
        assert_eq!(memory.used(), chunk.footprint() as u64);
        drop(chunk);
        drop(held);
        assert_eq!(memory.used(), 0);
        let denied = Memory::with_limit(peak - 1);
        let result = super::pack(&signed(), &batch[..1], &mut denied.reservation());
        assert!(matches!(result, Err(e) if e.code() == brew_common::ErrorCode::OutOfMemory));
        assert_eq!(denied.used(), 0);
    }

    #[test]
    fn partial_counts_move_without_charging_the_same_vectors_twice() {
        let memory = Memory::with_limit(304);
        let input = Memory::unlimited();
        let mut run = Run::new(&input);
        run.push(Record { group: 1, user: 2 }, true).unwrap();
        let counted = distinct_pairs(vec![run], 1, &input).unwrap();
        let piece = super::Piece { split: 0, parts: 1..2 };
        let part =
            count_groups(&[None, Some(counted)], &piece, &[], &signed(), 1, &memory).unwrap();
        // 64 buckets, four i32 keys and four i64 counts.
        assert_eq!(memory.peak(), 304);
        assert_eq!(memory.used(), 48);
        drop(part);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn rehash_charges_both_tables_only_during_replacement() {
        // Opening group 65 reserves 128 keys and counts plus the old
        // 128 buckets and their 256 replacements.
        let peak = 128 * 12 + (128 + 256) * 4;
        for limit in [peak - 1, peak] {
            let memory = Memory::with_limit(limit);
            let mut table = super::Counts::new(65, 0, &memory).unwrap();
            let result = (0..65).try_for_each(|group| table.add(super::Grouped { group }, 1));
            if limit < peak {
                assert_eq!(result.unwrap_err().code(), brew_common::ErrorCode::OutOfMemory);
                assert_eq!(table.buckets.len(), 128);
            } else {
                result.unwrap();
                assert_eq!(memory.peak(), peak);
                assert_eq!(memory.used(), 128 * 12 + 256 * 4);
            }
            drop(table);
            assert_eq!(memory.used(), 0);
        }
    }

    #[test]
    fn invalid_prefixes_do_not_choose_a_shape_or_publish_partial_pairs() {
        use super::{Exchange, Key, Local};
        let memory = Memory::unlimited();
        let slot = std::sync::OnceLock::new();
        let mut local = Local::new(&memory);
        let groups = Vector::constant(LogicalType::Integer, Value::Integer(3), 3);
        let short = Vector::constant(LogicalType::Integer, Value::Integer(4), 1);
        let users = Vector::sequence(0, 1, 3);
        let key = || Key::new(&groups, &LogicalType::Integer);
        assert!(Exchange::buffer(&slot, &[], &users, 0, &mut local).unwrap());
        assert!(Exchange::buffer(&slot, &[], &users, 1, &mut local).is_err());
        assert!(Exchange::buffer(&slot, &[key(), key(), key()], &users, 1, &mut local).is_err());
        let bad = Vector::constant(LogicalType::Integer, Value::BigInt(i64::MAX), 2);
        for column in [&short, &users, &bad] {
            let keys = [Key::new(column, &LogicalType::Integer)];
            assert!(Exchange::buffer(&slot, &keys, &users, 2, &mut local).is_err());
        }
        for column in [&groups, &Vector::sequence(0, 1, 1)] {
            assert!(Exchange::buffer(&slot, &[key()], column, 2, &mut local).is_err());
        }
        assert!(slot.get().is_none());
        assert!(!local.used());
        assert_eq!(memory.used(), 0);
        assert!(Exchange::buffer(&slot, &[key()], &users, 2, &mut local).unwrap());
        let changed = Vector::constant(LogicalType::TinyInt, Value::TinyInt(1), 2);
        let keys = [Key::new(&changed, &LogicalType::TinyInt)];
        assert!(Exchange::buffer(&slot, &keys, &users, 2, &mut local).is_err());
        assert!(Exchange::buffer(&slot, &[key()], &users, 2, &mut local).unwrap());
        let exchange = slot.into_inner().unwrap().unwrap();
        exchange.combine(local).unwrap();
        assert_eq!(exchange.partitions.records().unwrap(), 4);
        let chunks = exchange.finish(&brew_pipeline::Lease::alone(), 2, &memory).unwrap();
        assert_eq!(chunks[0].value_at(0, 1), Value::BigInt(2));
        drop(chunks);
        drop(exchange);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn dictionary_keys_check_codes_and_distinguish_null_from_zero() {
        use super::{Exchange, Key, Local};
        let memory = Memory::unlimited();
        let dict = words();
        let bad =
            Vector::stable_dictionary_validated(vec![0, u32::MAX], dict.clone(), None).unwrap();
        let good = Vector::stable_dictionary(vec![0, 0], dict).unwrap();
        let changed = Vector::stable_dictionary(vec![0, 0], words()).unwrap();
        let users = Vector::sequence(1, 1, 2);
        let mut local = Local::new(&memory);
        let slot = std::sync::OnceLock::new();
        let invalid = [Key::new(&bad, &LogicalType::Varchar)];
        assert!(Exchange::buffer(&slot, &invalid, &users, 2, &mut local).is_err());
        assert!(slot.get().is_none());
        assert_eq!(memory.used(), 0);
        for (column, ok) in [(&good, true), (&bad, false), (&changed, false)] {
            let keys = [Key::new(column, &LogicalType::Varchar)];
            assert_eq!(Exchange::buffer(&slot, &keys, &users, 2, &mut local).is_ok(), ok);
        }
        assert_eq!(local.partitions.iter().map(Run::len).sum::<usize>(), 2);
        drop(local);
        drop(slot);
        assert_eq!(memory.used(), 0);

        let inner =
            Vector::from_values(LogicalType::Integer, &[Value::Integer(0), Value::Null]).unwrap();
        let groups = Vector::dictionary(vec![1, 0], inner).unwrap();
        let slot = std::sync::OnceLock::new();
        let mut local = Local::new(&memory);
        let keys = [Key::new(&groups, &LogicalType::Integer)];
        assert!(Exchange::buffer(&slot, &keys, &users, 2, &mut local).unwrap());
        let exchange = slot.into_inner().unwrap().unwrap();
        exchange.combine(local).unwrap();
        let chunks = exchange.finish(&brew_pipeline::Lease::alone(), 2, &memory).unwrap();
        assert_eq!(chunks[0].len(), 2);
        let keys = [chunks[0].value_at(0, 0), chunks[0].value_at(1, 0)];
        assert!(keys.contains(&Value::Null) && keys.contains(&Value::Integer(0)));
    }

    #[test]
    fn null_arguments_keep_groups_even_without_any_pair() {
        let pool = brew_pipeline::Pool::new(4);
        let keys = Vector::from_values(
            LogicalType::Integer,
            &[Value::Null, Value::Integer(0), Value::Integer(-1), Value::Integer(0)],
        )
        .unwrap();
        let key =
            super::Key { vector: &keys, kind: &LogicalType::Integer, codes: super::Codes::Signed };
        let nulls = Vector::constant(LogicalType::BigInt, Value::Null, 4);
        for degree in [1, 4] {
            let threads = pool.lease_all(degree);
            for with_pairs in [false, true] {
                let memory = Memory::unlimited();
                let exchange = super::Exchange::new(signed(), &memory);
                for worker in 0..4 {
                    let mut local = super::Local::new(&memory);
                    exchange
                        .scatter_blocks(std::slice::from_ref(&key), &nulls, 4, &mut local)
                        .unwrap();
                    if with_pairs {
                        let rows = super::pairs::ROWS_PER_PARTITION;
                        let zeros = Vector::constant(LogicalType::Integer, Value::Integer(0), rows);
                        let users = Vector::sequence((worker * rows) as i64, 1, rows);
                        let group = super::Key {
                            vector: &zeros,
                            kind: key.kind,
                            codes: super::Codes::Signed,
                        };
                        exchange.scatter_blocks(&[group], &users, rows, &mut local).unwrap();
                    }
                    exchange.combine(local).unwrap();
                }
                let mut output = Vec::new();
                for chunk in exchange.finish(&threads, 3, &memory).unwrap() {
                    for row in 0..chunk.len() {
                        output.push((chunk.value_at(row, 0), chunk.value_at(row, 1)));
                    }
                }
                let count = if with_pairs { 4 * super::pairs::ROWS_PER_PARTITION } else { 0 };
                assert_eq!(output.len(), 3);
                assert!(output.contains(&(Value::Null, Value::BigInt(0))));
                assert!(output.contains(&(Value::Integer(-1), Value::BigInt(0))));
                assert!(output.contains(&(Value::Integer(0), Value::BigInt(count as i64))));
                drop(exchange);
                assert_eq!(memory.used(), 0);
            }
        }
    }

    #[test]
    fn rejected_null_argument_publication_aborts_both_directories() {
        let memory = brew_common::memory::MemoryControl::new(None, None);
        let exchange = super::Exchange::new(signed(), &memory);
        let groups = Vector::constant(LogicalType::Integer, Value::Integer(3), 1);
        let key = super::Key {
            vector: &groups,
            kind: &LogicalType::Integer,
            codes: super::Codes::Signed,
        };
        let batch = |value| {
            let mut local = super::Local::new(&memory);
            let user = Vector::constant(LogicalType::BigInt, value, 1);
            exchange.scatter_blocks(std::slice::from_ref(&key), &user, 1, &mut local).unwrap();
            local
        };
        exchange.combine(batch(Value::BigInt(1))).unwrap();
        let zeros = batch(Value::Null);
        let late = batch(Value::BigInt(2));
        // The pair directory already exists. The first NULL argument
        // needs its own slots, and no additional bytes are available.
        memory.set_limit(Some(memory.used()));
        let error = exchange.combine(zeros).unwrap_err();
        assert_eq!(error.code(), brew_common::ErrorCode::OutOfMemory);
        assert_eq!(exchange.combine(late).unwrap_err(), error);
        assert_eq!(exchange.partitions.records().unwrap_err(), error);
        assert_eq!(exchange.null_arguments.records().unwrap_err(), error);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn parallel_finish_returns_runs_and_workspace_on_success_or_budget_failure() {
        let pool = brew_pipeline::Pool::new(4);
        let rows = brew_vector::VECTOR_SIZE;
        let groups = Vector::constant(LogicalType::Integer, Value::Integer(3), rows);
        let key = super::Key {
            vector: &groups,
            kind: &LogicalType::Integer,
            codes: super::Codes::Signed,
        };
        for degree in [1, 4] {
            let threads = pool.lease_all(degree);
            assert_eq!(threads.degree(), degree);
            for (deny_merge, deny_probe) in [(false, false), (true, false), (false, true)] {
                let parent = Memory::unlimited();
                let _other = parent.reserve(173).unwrap();
                let memory = brew_common::memory::MemoryControl::new(None, Some(&parent));
                let exchange = super::Exchange::new(signed(), &memory);
                for worker in 0..4 {
                    let mut local = super::Local::new(&memory);
                    for offset in [0, 1] {
                        let users = Vector::sequence(((worker + offset) * rows) as i64, 1, rows);
                        exchange
                            .scatter_blocks(std::slice::from_ref(&key), &users, rows, &mut local)
                            .unwrap();
                    }
                    let nulls = Vector::constant(LogicalType::BigInt, Value::Null, rows);
                    exchange
                        .scatter_blocks(std::slice::from_ref(&key), &nulls, rows, &mut local)
                        .unwrap();
                    exchange.combine(local).unwrap();
                }
                assert_eq!(exchange.partitions.records().unwrap(), rows * 8);
                let runs = memory.used();
                memory.forget_peak();
                if deny_merge {
                    // Leave no room for the merged run descriptors.
                    memory.set_limit(Some(runs));
                }
                // The directory charges claims to its original budget. A
                // separate limit here rejects the first table after claim.
                let workspace = memory.child(deny_probe.then_some(0));
                let result = exchange.finish(&threads, 1, &workspace);
                if deny_merge || deny_probe {
                    assert_eq!(result.unwrap_err().code(), brew_common::ErrorCode::OutOfMemory);
                    assert_eq!(workspace.peak(), 0);
                    assert_eq!(memory.used(), 0);
                    assert!(exchange.held.lock().unwrap().is_empty());
                } else {
                    let chunks = result.unwrap();
                    assert_eq!(chunks.len(), 1);
                    assert_eq!(chunks[0].value_at(0, 0), Value::Integer(3));
                    assert_eq!(chunks[0].value_at(0, 1), Value::BigInt((rows * 5) as i64));
                    assert!(memory.peak() > runs);
                    assert_eq!(memory.used(), chunks[0].footprint() as u64);
                }
                drop(exchange);
                assert_eq!(memory.used(), 0);
                assert_eq!(parent.used(), 173);
            }
        }
    }

    #[test]
    fn composite_scratch_reuses_capacity_and_drops_at_combine() {
        let memory = Memory::unlimited();
        let mut local = super::Local::new(&memory);
        let slot = std::sync::OnceLock::new();
        for rows in [8, 128, 8] {
            let column = Vector::constant(LogicalType::TinyInt, Value::TinyInt(5), rows);
            let key = || super::Key {
                vector: &column,
                kind: &LogicalType::TinyInt,
                codes: super::Codes::Signed,
            };
            let users = Vector::constant(LogicalType::BigInt, Value::BigInt(7), rows);
            assert!(
                super::Exchange::buffer(&slot, &[key(), key()], &users, rows, &mut local).unwrap()
            );
            let bytes = super::buffer::bytes(&local.partitions)
                + super::buffer::bytes(&local.keys)
                + local.codes.capacity() as u64 * (3 * 8 + 4);
            assert_eq!(local.scratch.bytes(), bytes);
            assert_eq!(memory.used(), bytes + 4 * size_of::<Record>() as u64);
        }
        let exchange = slot.into_inner().unwrap().unwrap();
        exchange.combine(local).unwrap();
        assert_eq!(
            memory.used(),
            (4 * size_of::<Record>()
                + size_of::<Run>()
                + super::PARTITIONS * size_of::<Option<Partition<Run>>>()) as u64
        );
        drop(exchange);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn rejected_scratch_growth_releases_earlier_columns_without_publishing() {
        let memory = Memory::with_limit(64);
        let slot = std::sync::OnceLock::new();
        let groups = Vector::constant(LogicalType::Integer, Value::Integer(1), 8);
        let users = Vector::constant(LogicalType::BigInt, Value::BigInt(1), 8);
        let key = super::Key {
            vector: &groups,
            kind: &LogicalType::Integer,
            codes: super::Codes::Signed,
        };
        let mut local = super::Local::new(&memory);
        let error = super::Exchange::buffer(&slot, &[key], &users, 8, &mut local).unwrap_err();
        assert_eq!(error.code(), brew_common::ErrorCode::OutOfMemory);
        assert!(local.partitions.is_empty());
        assert!(!local.used());
        assert_eq!(memory.peak(), 64);
        drop(local);
        assert_eq!(memory.used(), 0);
        assert_eq!(slot.get().unwrap().as_ref().unwrap().partitions.records().unwrap(), 0);
    }

    #[test]
    fn distinct_pair_conversion_holds_input_through_probe_then_only_splits() {
        let parent = Memory::unlimited();
        let _other = parent.reserve(173).unwrap();
        let input = size_of::<Run>() + 4 * size_of::<Record>();
        let probe = 64 * 4 + size_of::<usize>();
        let tally = 256 * 4 + 4 * 12;
        let directory = size_of::<Vec<super::Grouped>>();
        let peak = (input + probe + tally + directory) as u64;
        for limit in [peak - 1, peak] {
            let memory = brew_common::memory::MemoryControl::new(None, Some(&parent));
            let parts = super::PartitionedRuns::new(1, Run::len, &memory);
            let mut run = Run::new(&memory);
            run.push(Record { group: 3, user: 11 }, true).unwrap();
            parts.combine(vec![run]).unwrap();
            let partition = parts.seal().unwrap().take(0).unwrap();
            assert_eq!(memory.used(), input as u64);
            memory.forget_peak();
            memory.set_limit(Some(limit));
            let result = distinct_pairs(partition, 1, &memory);
            if limit < peak {
                assert_eq!(result.unwrap_err().code(), brew_common::ErrorCode::OutOfMemory);
            } else {
                let counted = result.unwrap();
                assert_eq!(memory.peak(), peak);
                assert_eq!(counted.tallied[0], [(super::Grouped { group: 3 }, 1)]);
                assert_eq!(memory.used(), (directory + 2 * size_of::<usize>() + 8) as u64);
            }
            assert_eq!(parent.used(), 173);
        }
    }

    #[test]
    fn merged_distinct_descriptors_stay_reserved_until_the_last_probe() {
        let parent = Memory::unlimited();
        let _other = parent.reserve(173).unwrap();
        let memory = brew_common::memory::MemoryControl::new(None, Some(&parent));
        let make_runs = || {
            // Build only the payload against this deliberately tight limit.
            let mut local: Vec<_> = (0..super::PARTITIONS).map(|_| Run::new(&memory)).collect();
            // Leave an empty prefix and gaps before the last bucket.
            for i in (7..super::PARTITIONS).step_by(8) {
                local[i].push(Record { group: 3, user: i as i64 }, true).unwrap();
            }
            local
        };
        let payload = 8 * 4 * size_of::<Record>() as u64;
        let directory = (super::PARTITIONS * size_of::<Option<Partition<Run>>>()) as u64;
        let descriptors = 8 * size_of::<Run>() as u64;
        let before = payload + directory + descriptors;

        let rejected = super::Exchange::new(signed(), &memory);
        memory.set_limit(Some(payload));
        let error = rejected.partitions.combine(make_runs()).unwrap_err();
        assert_eq!(error.code(), brew_common::ErrorCode::OutOfMemory);
        assert_eq!(memory.used(), 0);
        assert_eq!(parent.used(), 173);

        let exchange = super::Exchange::new(signed(), &memory);
        memory.set_limit(Some(before));
        exchange.partitions.combine(make_runs()).unwrap();
        assert_eq!(memory.used(), before);
        let sealed = exchange.partitions.seal().unwrap();
        assert_eq!(memory.peak(), before);
        memory.set_limit(Some(before + descriptors - 1));
        let error = sealed.take_range(0..super::PARTITIONS).unwrap_err();
        assert_eq!(error.code(), brew_common::ErrorCode::OutOfMemory);
        memory.set_limit(Some(before + descriptors));
        let claimed = sealed.take_range(0..super::PARTITIONS).unwrap();
        assert_eq!(memory.peak(), before + descriptors);
        assert_eq!(memory.used(), before);
        drop(sealed);
        assert_eq!(memory.used(), payload + descriptors);
        memory.set_limit(None);
        let result = distinct_pairs(claimed, 1, &memory).unwrap();
        assert_eq!(
            rows_of(&[Some(result)], 1, &signed()),
            [vec![Value::Integer(3), Value::BigInt(8)]]
        );
        assert_eq!(memory.used(), 0);
        assert_eq!(parent.used(), 173);
    }

    #[test]
    fn wide_distinct_routes_both_payloads_by_composite_group() {
        use super::{Key, WideExchange, WideLocal};
        // INTEGER uses the high six bits of the unmodified 64-bit group
        // hash. TINYINT has 257 codes including NULL, five per range.
        let memory = Memory::unlimited();
        for (kind, groups, owners) in [
            (
                LogicalType::Integer,
                [
                    Value::Null,
                    Value::Integer(i32::MIN),
                    Value::Integer(0),
                    Value::Integer(7),
                    Value::Integer(i32::MAX),
                ],
                [0, 13, 14, 43, 9],
            ),
            (
                LogicalType::TinyInt,
                [
                    Value::Null,
                    Value::TinyInt(i8::MIN),
                    Value::TinyInt(-125),
                    Value::TinyInt(-124),
                    Value::TinyInt(i8::MAX),
                ],
                [0, 0, 0, 1, 51],
            ),
        ] {
            let column = Vector::from_values(kind.clone(), &groups).unwrap();
            let keys = [Key::new(&column, &kind)];
            let slot = std::sync::OnceLock::new();
            let mut local = WideLocal::new(&memory);
            for users in
                [Vector::sequence(0, 1, 5), Vector::constant(LogicalType::BigInt, Value::Null, 5)]
            {
                assert!(WideExchange::buffer(&slot, &keys, &users, 5, &mut local).unwrap());
            }
            for (row, owner) in owners.into_iter().enumerate() {
                let run = &local.partitions[owner];
                let index = owners[..row].iter().filter(|&&p| p == owner).count();
                assert_eq!(run.pairs[index], (run.null_groups[index], row as i64));
            }
        }
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn wide_distinct_sizes_the_first_hot_run_then_charges_both_buffers_on_growth() {
        use super::{Key, WideExchange, WideLocal};
        let limit = 1 << 20;
        let memory = Memory::with_limit(limit);
        let mut local = WideLocal::new(&memory);
        let slot = std::sync::OnceLock::new();
        let key = Vector::constant(LogicalType::Integer, Value::Integer(7), 17);
        let keys = [Key::new(&key, &LogicalType::Integer)];
        let users = Vector::sequence(0, 1, 17);
        let append =
            |local: &mut WideLocal, rows| WideExchange::buffer(&slot, &keys, &users, rows, local);
        assert!(append(&mut local, 17).unwrap());
        let pair_bytes = size_of::<(u64, i64)>() as u64;
        let payload = 32 * pair_bytes;
        let hot = local.partitions.iter().find(|run| run.len() != 0).unwrap();
        assert_eq!(hot.held.bytes(), payload);
        let used = memory.used();
        assert_eq!(used, local.scratch.bytes() + payload);
        assert_eq!(memory.peak(), used);

        // A full budget still permits the remaining slots to be written.
        let mut pressure = memory.reserve(limit - used).unwrap();
        assert!(append(&mut local, 15).unwrap());
        pressure.shrink(64 * pair_bytes - 1);
        let error = append(&mut local, 1).unwrap_err();
        assert_eq!(error.code(), brew_common::ErrorCode::OutOfMemory);
        drop(pressure);
        assert_eq!(memory.used(), used);
        assert_eq!(local.partitions.iter().map(super::WideRun::len).sum::<usize>(), 32);
        let exchange = slot.into_inner().unwrap().unwrap();
        assert_eq!(exchange.combine(local).unwrap_err(), error);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn wide_distinct_first_batch_failure_discards_reserved_and_published_runs() {
        use super::{Key, WideExchange, WideLocal};
        let limit = 1 << 20;
        let memory = Memory::with_limit(limit);
        let slot = std::sync::OnceLock::new();
        // Two distinct partitions, four pairs each.
        let groups = Vector::from_values(
            LogicalType::Integer,
            &[0, 1, 0, 1, 0, 1, 0, 1].map(Value::Integer),
        )
        .unwrap();
        let keys = [Key::new(&groups, &LogicalType::Integer)];
        let users = Vector::sequence(0, 1, 8);
        let buffer = |local: &mut WideLocal| WideExchange::buffer(&slot, &keys, &users, 8, local);
        let mut done = WideLocal::new(&memory);
        assert!(buffer(&mut done).unwrap());
        let batch = memory.used();
        let exchange = slot.get().unwrap().as_ref().unwrap();
        exchange.combine(done).unwrap();
        assert_eq!(exchange.partitions.records().unwrap(), 8);

        // Both partitions must fit before allocating the first pair buffer.
        let pressure = memory.reserve(limit - memory.used() - (batch - 1)).unwrap();
        let mut local = WideLocal::new(&memory);
        let error = buffer(&mut local).unwrap_err();
        assert_eq!(error.code(), brew_common::ErrorCode::OutOfMemory);
        drop(pressure);
        assert!(local.partitions.is_empty());
        assert_eq!(memory.used(), local.scratch.bytes());
        assert_eq!(exchange.combine(local).unwrap_err(), error);
        assert_eq!(exchange.finish(&brew_pipeline::Lease::alone(), &memory).unwrap_err(), error);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn wide_distinct_failed_allocation_refunds_only_the_failed_split() {
        use super::WideRun;
        let memory = Memory::unlimited();
        let pair = size_of::<(u64, i64)>();
        // The byte count fits usize but exceeds Vec's isize limit.
        let too_many = isize::MAX as usize / pair + 1;
        let mut batch = memory.reserve(((too_many + 8) * pair) as u64).unwrap();
        let first = WideRun::with_capacity(4, &mut batch).unwrap();
        let error = WideRun::with_capacity(too_many, &mut batch).unwrap_err();
        assert_eq!(error.code(), brew_common::ErrorCode::OutOfMemory);
        assert_eq!(memory.used(), (8 * pair) as u64);
        drop(batch);
        assert_eq!(memory.used(), (4 * pair) as u64);
        drop(first);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn wide_distinct_claim_moves_payload_and_releases_each_run_after_use() {
        use super::{Key, PARTITIONS, WideExchange, WideLocal, WideRun};
        let memory = Memory::unlimited();
        let groups = Vector::from_values(
            LogicalType::TinyInt,
            &[Value::Null, Value::TinyInt(-128), Value::TinyInt(127)],
        )
        .unwrap();
        let users =
            Vector::from_values(LogicalType::BigInt, &[Value::BigInt(8), Value::Null, Value::Null])
                .unwrap();
        let keys = [Key::new(&groups, &LogicalType::TinyInt)];
        let slot = std::sync::OnceLock::new();
        let mut addresses = Vec::new();
        for _ in 0..2 {
            let mut local = WideLocal::new(&memory);
            assert!(WideExchange::buffer(&slot, &keys, &users, 3, &mut local).unwrap());
            let first = &local.partitions[0];
            assert_eq!(first.pairs, [(0, 8)]);
            assert_eq!(first.null_groups, [1]);
            addresses.push((first.pairs.as_ptr(), first.null_groups.as_ptr()));
            slot.get().unwrap().as_ref().unwrap().combine(local).unwrap();
        }
        let exchange = slot.into_inner().unwrap().unwrap();
        let sealed = exchange.partitions.seal().unwrap();
        assert_eq!(sealed.records(), 6);
        let directory = PARTITIONS * size_of::<Option<Partition<WideRun>>>();
        let descriptor = size_of::<WideRun>();
        let payload = 4 * (size_of::<(u64, i64)>() + size_of::<u64>());
        let unread = 4 * size_of::<u64>();
        let combined = directory + 2 * (2 * descriptor + payload + unread);
        assert_eq!(memory.used(), combined as u64);
        let start = std::sync::Barrier::new(2);
        let mut claimed = std::thread::scope(|scope| {
            let peer = scope.spawn(|| {
                start.wait();
                sealed.take(0)
            });
            start.wait();
            let mine = sealed.take(0);
            let other = peer.join().unwrap();
            assert_ne!(mine.is_ok(), other.is_ok());
            mine.or(other).unwrap()
        });
        assert_eq!(memory.used(), combined as u64);
        drop(sealed);
        assert_eq!(memory.used(), (2 * (payload + descriptor)) as u64);
        for (run, pointers) in claimed.drain().zip(addresses) {
            assert_eq!((run.pairs.as_ptr(), run.null_groups.as_ptr()), pointers);
            assert_eq!(run.held.bytes(), payload as u64);
        }
        assert_eq!(memory.used(), (2 * descriptor) as u64);
        drop(claimed);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn wide_distinct_last_output_failure_releases_earlier_dictionary_chunks() {
        use super::{Key, WideExchange, WideLocal};
        let groups = Vector::stable_dictionary(vec![0, 0, 2, 2], words())
            .unwrap()
            .with_validity(brew_vector::Validity::from_run(&[false, true, true, true]));
        let keys = [Key::new(&groups, &LogicalType::Varchar)];
        let users = Vector::sequence(1, 1, 4);
        let threads = brew_pipeline::Lease::alone();
        let memory = Memory::unlimited();
        let mut limit = None;
        for deny in [false, true] {
            let mut local = WideLocal::new(&memory);
            let slot = std::sync::OnceLock::new();
            assert!(WideExchange::buffer(&slot, &keys, &users, 4, &mut local).unwrap());
            let exchange = slot.into_inner().unwrap().unwrap();
            exchange.combine(local).unwrap();
            // Three dense partitions, one row each. Only the third output
            // reaches the peak, with the previous chunks still live.
            let workspace = memory.child(limit);
            let result = exchange.finish(&threads, &workspace);
            if deny {
                let error = result.unwrap_err();
                assert_eq!(error.code(), brew_common::ErrorCode::OutOfMemory);
                assert_eq!(exchange.finish(&threads, &memory).unwrap_err(), error);
            } else {
                let (chunks, charges) = result.unwrap();
                assert_eq!(charges.len(), 3);
                assert_eq!(chunks.len(), 3);
                for (chunk, (key, count)) in chunks.iter().zip([
                    (Value::Null, 1),
                    (Value::Varchar("zero".into()), 1),
                    (Value::Varchar("two".into()), 2),
                ]) {
                    assert_eq!(chunk.value_at(0, 0), key);
                    assert_eq!(chunk.value_at(0, 1), Value::BigInt(count));
                }
                limit = Some(workspace.peak() - 1);
            }
            assert_eq!(memory.used(), 0);
        }
    }

    #[test]
    fn wide_distinct_budget_failure_is_terminal_at_growth_publication_or_fold() {
        use super::{Key, WideExchange, WideLocal};
        let groups = Vector::stable_dictionary(vec![0, 0, 2, 2], words()).unwrap();
        let keys = [Key::new(&groups, &LogicalType::Varchar)];
        let users = Vector::sequence(1, 1, 4);
        let threads = brew_pipeline::Lease::alone();
        let parent = Memory::unlimited();
        let _other = parent.reserve(173).unwrap();
        for phase in ["grow", "combine", "finish"] {
            let limit = 1 << 20;
            let memory = parent.child(Some(limit));
            let slot = std::sync::OnceLock::new();
            let buffer =
                |local: &mut WideLocal| WideExchange::buffer(&slot, &keys, &users, 4, local);
            let mut done = WideLocal::new(&memory);
            assert!(buffer(&mut done).unwrap());
            let exchange = slot.get().unwrap().as_ref().unwrap();
            exchange.combine(done).unwrap();
            let mut local = WideLocal::new(&memory);
            assert!(buffer(&mut local).unwrap());
            assert!(buffer(&mut local).unwrap());
            let exhaust = || memory.reserve(limit - memory.used()).unwrap();
            let first = match phase {
                "grow" => {
                    let _pressure = exhaust();
                    let error = buffer(&mut local).unwrap_err();
                    assert_eq!(local.partitions.iter().map(super::WideRun::len).sum::<usize>(), 8);
                    assert_eq!(exchange.combine(local).unwrap_err(), error);
                    error
                }
                "combine" => {
                    let _pressure = exhaust();
                    exchange.combine(local).unwrap_err()
                }
                _ => {
                    exchange.combine(local).unwrap();
                    let _pressure = exhaust();
                    exchange.finish(&threads, &memory).unwrap_err()
                }
            };
            assert_eq!(first.code(), brew_common::ErrorCode::OutOfMemory);
            assert_eq!(memory.used(), 0);
            assert_eq!(exchange.finish(&threads, &memory).unwrap_err(), first);
            assert_eq!(parent.used(), 173);
        }
    }

    #[test]
    fn distinct_runs_retain_their_charge_until_the_claimed_partition_drops() {
        let memory = Memory::unlimited();
        let exchange = super::Exchange::new(signed(), &memory);
        let groups = Vector::constant(LogicalType::Integer, Value::Integer(3), 4);
        let users = Vector::constant(LogicalType::BigInt, Value::BigInt(9), 4);
        let key = super::Key {
            vector: &groups,
            kind: &LogicalType::Integer,
            codes: super::Codes::Signed,
        };
        for _ in 0..2 {
            let mut local = super::Local::new(&memory);
            exchange.scatter_blocks(std::slice::from_ref(&key), &users, 4, &mut local).unwrap();
            exchange.combine(local).unwrap();
        }
        assert_eq!(exchange.partitions.records().unwrap(), 2);
        let bytes = memory.used();
        assert!(bytes > 0);
        let partitions = exchange.partitions.seal().unwrap();
        let runs = partitions.take_range(0..super::PARTITIONS).unwrap();
        assert_eq!(runs.as_ref().len(), 2);
        assert_eq!(memory.used(), bytes);
        drop(partitions);
        assert_eq!(memory.used(), 2 * (4 * size_of::<Record>() + size_of::<Run>()) as u64);
        drop(runs);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn one_partition_deduplicates_pairs_and_counts_groups_across_the_runs_it_was_handed() {
        let row = |group, user| Record { user, group };
        // Three instances, and the pair (3, 10) arrives in two of them, which is the case the
        // deduplication has to see across a run boundary rather than only within one run.
        let mut first = Run::new(&Memory::unlimited());
        first.push(row(3, 10), true).unwrap();
        first.push(row(3, 10), true).unwrap();
        let mut second = Run::new(&Memory::unlimited());
        second.push(row(3, 11), true).unwrap();
        second.push(row(3, 10), true).unwrap();
        let mut third = Run::new(&Memory::unlimited());
        third.push(row(4, 10), true).unwrap();
        third.push(row(0, 10), false).unwrap();
        let partition = vec![first, Run::new(&Memory::unlimited()), second, third];
        let rows = finished(partition, &signed());
        assert_eq!(
            rows,
            [
                vec![Value::Integer(3), Value::BigInt(2)],
                vec![Value::Integer(4), Value::BigInt(1)],
                vec![Value::Null, Value::BigInt(1)],
            ]
        );
        assert_eq!(size_of::<Record>(), 12);
    }

    #[test]
    fn a_group_held_as_a_dictionary_code_comes_out_as_the_string_the_code_stands_for() {
        let row = |group, user| Record { user, group };
        let mut run = Run::new(&Memory::unlimited());
        run.push(row(2, 10), true).unwrap();
        run.push(row(2, 11), true).unwrap();
        run.push(row(2, 10), true).unwrap();
        run.push(row(1, 10), true).unwrap();
        run.push(row(0, 10), false).unwrap();
        let partition = vec![run];
        let rows = finished(partition, &Shape::Alone(Column::Dictionary(words())));
        // Code 0 is "zero" in the dictionary and the group whose key was null still answers NULL,
        // because what makes a group null is the key's validity and not what its code points at.
        assert_eq!(
            rows,
            [
                vec![Value::Null, Value::BigInt(1)],
                vec![Value::Varchar("one".to_string()), Value::BigInt(1)],
                vec![Value::Varchar("two".to_string()), Value::BigInt(2)],
            ]
        );
    }

    #[test]
    fn two_columns_composed_into_one_code_come_back_out_as_the_pair_they_were() {
        let shape = two_columns();
        // A `SMALLINT` beside a three word dictionary, so a column of four codes sits under a column
        // of sixty five thousand and seven. The codes below are what `GroupReader` would have built.
        let code = |phone: i64, word: i64| {
            let Shape::Many(composite) = &shape else { panic!("a composite") };
            ((phone - i64::from(i16::MIN) + 1) * composite.strides[0] + word + 1) as i32
        };
        let row = |group, user| Record { user, group };
        let mut run = Run::new(&Memory::unlimited());
        run.push(row(code(7, 2), 10), true).unwrap();
        run.push(row(code(7, 2), 11), true).unwrap();
        run.push(row(code(7, 2), 10), true).unwrap();
        run.push(row(code(7, 1), 10), true).unwrap();
        run.push(row(code(-3, 1), 10), true).unwrap();
        let partition = vec![run];
        assert_eq!(
            finished(partition, &shape),
            [
                vec![Value::SmallInt(-3), Value::Varchar("one".into()), Value::BigInt(1)],
                vec![Value::SmallInt(7), Value::Varchar("one".into()), Value::BigInt(1)],
                vec![Value::SmallInt(7), Value::Varchar("two".into()), Value::BigInt(2)],
            ]
        );
    }

    #[test]
    fn a_null_in_one_column_of_a_composite_is_a_group_of_its_own_per_other_column() {
        let shape = two_columns();
        // A null phone beside two different words, which is the case a single validity bit cannot
        // tell apart and the reserved zero can. A null phone is the zero of the top column, so all
        // that is left of the composite is the word's own code.
        let code = |word: i64| (word + 1) as i32;
        let (first, second) = (code(1), code(2));
        let row = |group, user| Record { user, group };
        let mut run = Run::new(&Memory::unlimited());
        run.push(row(first, 10), true).unwrap();
        run.push(row(second, 10), true).unwrap();
        run.push(row(second, 11), true).unwrap();
        let partition = vec![run];
        assert_eq!(
            finished(partition, &shape),
            [
                vec![Value::Null, Value::Varchar("one".into()), Value::BigInt(1)],
                vec![Value::Null, Value::Varchar("two".into()), Value::BigInt(2)],
            ]
        );
    }

    #[test]
    fn two_wide_columns_do_not_fit_in_a_group_code() {
        // Four billion values under three, which is over what four signed bytes hold.
        assert!(
            Composite::plan(vec![
                Column::Signed(LogicalType::Integer),
                Column::Dictionary(words()),
            ])
            .is_none()
        );
        // A `BIGINT` has no width this can put a bound on at all.
        assert!(
            Composite::plan(
                vec![Column::Signed(LogicalType::BigInt), Column::Dictionary(words()),]
            )
            .is_none()
        );
    }

    #[test]
    fn a_group_whose_pairs_landed_in_different_partitions_comes_out_with_one_count() {
        // What the two passes are for. The same group is counted separately by two pair partitions
        // and the merge has to add the two parts up rather than report a group twice, which is what
        // partitioning on the pair costs and what the second pass buys back.
        //
        // At one split as well as at several, because a query small enough to finish on one thread
        // asks for one split and that is the arithmetic in `split_of` that has no bits left to shift.
        let row = |group, user| Record { user, group };
        for splits in [1, SPLITS] {
            let mut first = Run::new(&Memory::unlimited());
            first.push(row(3, 10), true).unwrap();
            first.push(row(3, 11), true).unwrap();
            let mut second = Run::new(&Memory::unlimited());
            second.push(row(3, 12), true).unwrap();
            second.push(row(4, 12), true).unwrap();
            let left = vec![first];
            let right = vec![second];
            let memory = Memory::unlimited();
            let counted = vec![
                Some(distinct_pairs(left, splits, &memory).expect("a pair partition")),
                Some(distinct_pairs(right, splits, &memory).expect("a pair partition")),
            ];
            assert_eq!(
                rows_of(&counted, splits, &signed()),
                [
                    vec![Value::Integer(3), Value::BigInt(3)],
                    vec![Value::Integer(4), Value::BigInt(1)],
                ]
            );
        }
    }

    #[test]
    fn a_split_read_in_pieces_counts_the_same_as_a_split_read_whole() {
        // A split is cut up when it holds more pairs than one thread's fair share, and then no piece
        // of it has all of any group and the counts have to be added up afterwards. Asking for a
        // thread per pair makes every split too big for one, so every split here takes that path.
        //
        // The null group is a count in each partition rather than a pair, and at one split it is
        // in a split that gets cut, so its two halves have to meet the same way the others do.
        let row = |group, user| Record { user, group };
        for splits in [1, SPLITS] {
            let mut first = Run::new(&Memory::unlimited());
            first.push(row(3, 10), true).unwrap();
            first.push(row(3, 11), true).unwrap();
            first.push(row(4, 12), true).unwrap();
            first.push(row(0, 10), false).unwrap();
            let mut second = Run::new(&Memory::unlimited());
            second.push(row(3, 12), true).unwrap();
            second.push(row(3, 14), true).unwrap();
            second.push(row(4, 13), true).unwrap();
            second.push(row(0, 15), false).unwrap();
            second.push(row(0, 15), false).unwrap();
            let left = vec![first];
            let right = vec![second];
            let memory = Memory::unlimited();
            let counted = vec![
                None,
                Some(distinct_pairs(left, splits, &memory).expect("a pair partition")),
                None,
                Some(distinct_pairs(right, splits, &memory).expect("a pair partition")),
            ];
            let whole = rows_of(&counted, splits, &signed());
            assert_eq!(
                whole,
                [
                    vec![Value::Integer(3), Value::BigInt(4)],
                    vec![Value::Integer(4), Value::BigInt(2)],
                    vec![Value::Null, Value::BigInt(2)],
                ]
            );
            assert_eq!(rows_at(&counted, splits, &signed(), 64), whole);
        }
    }

    /// How many splits the tests count over, picked to be neither one nor the sixteen a big query gets.
    const SPLITS: usize = 4;

    fn signed() -> Shape {
        Shape::Alone(Column::Signed(LogicalType::Integer))
    }

    fn words() -> Arc<Vector> {
        let words = ["zero", "one", "two"].map(|word| Value::Varchar(word.to_string()));
        Arc::new(Vector::from_values(LogicalType::Varchar, &words).expect("a dictionary"))
    }

    fn two_columns() -> Shape {
        Shape::Many(
            Composite::plan(vec![
                Column::Signed(LogicalType::SmallInt),
                Column::Dictionary(words()),
            ])
            .expect("a composite"),
        )
    }

    /// One partition finished and flattened into rows, sorted so the partition order does not show.
    fn finished(partition: Vec<Run>, shape: &Shape) -> Vec<Vec<Value>> {
        let counted = vec![Some(
            distinct_pairs(partition, SPLITS, &Memory::unlimited()).expect("a pair partition"),
        )];
        rows_of(&counted, SPLITS, shape)
    }

    /// Every split merged and flattened into rows, sorted so the split order does not show.
    fn rows_of(
        counted: &[Option<super::Counted>],
        splits: usize,
        shape: &Shape,
    ) -> Vec<Vec<Value>> {
        rows_at(counted, splits, shape, 1)
    }

    /// The same, finishing on `degree` threads, which is what decides whether a split gets cut up.
    fn rows_at(
        counted: &[Option<super::Counted>],
        splits: usize,
        shape: &Shape,
        degree: usize,
    ) -> Vec<Vec<Value>> {
        let memory = Memory::unlimited();
        let pieces = counting_pieces(&sizes_of(counted, splits), counted.len(), degree);
        let tallied = pieces
            .iter()
            .map(|piece| {
                count_groups(counted, piece, &[], shape, 10, &memory)
                    .expect("a grouped distinct split")
            })
            .collect();
        let mut rows: Vec<Vec<Value>> = Vec::new();
        for output in gathered(tallied, shape, 10, &memory).expect("the counted splits") {
            for chunk in output.chunks {
                for row in 0..chunk.len() {
                    rows.push(
                        (0..chunk.width()).map(|column| chunk.value_at(row, column)).collect(),
                    );
                }
            }
        }
        rows.sort_by_key(|row| format!("{row:?}"));
        rows
    }
}
