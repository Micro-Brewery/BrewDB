//! WindowSink functions.
//!
//! A pipeline breaker, and one that breaks harder than a sort does. A sort needs every row before
//! it can emit the first one because the last row of the input can be the first row of the output.
//! A window needs every row before it can answer the first one because the value at row one can
//! depend on row a million, and unlike a sort it cannot even start until the rows are in order.
//!
//! So this reads everything, sorts by the partition keys and then the order keys, and walks each
//! partition once. An aggregate over a frame that starts at the partition's start keeps one
//! accumulator for the partition and feeds it the rows each frame gains, so a running total is
//! linear. Every other frame gets a fresh accumulator per row, which is quadratic in the size of a
//! partition for a frame that grows with it.
//!
//! # Where the rows are ordered
//!
//! The partition keys sort ascending with nulls last and the order keys sort the way the query
//! wrote them. Ascending with nulls last is not a claim about semantics, since nothing can observe
//! the order of two partitions relative to each other. It is what makes partitions contiguous so
//! that one pass can find them, and any total order over the keys would do.
//!
//! Rows that tie on every key are separated by where they arrived, which is what the sort already
//! does and for the same reason. A window over tied rows has to pick some order, and picking the
//! one a single thread would have produced is the only choice that does not change with the number
//! of threads that ran.
//!
//! # Peers, and why `RANGE` is not `ROWS`
//!
//! Two rows are peers when they agree on every order key. This matters more than it sounds like,
//! because the default frame is `RANGE UNBOUNDED PRECEDING TO CURRENT ROW` and under `RANGE` the
//! current row means the whole peer group of the current row rather than the row itself. A running
//! total over rows that tie therefore gives every tied row the same total, which is what the
//! standard says and what DuckDB answers, while a `ROWS` frame over the same query gives each of
//! them a different one. A window with no `ORDER BY` has one peer group per partition, which is
//! why `sum(i) OVER ()` is a total over the partition rather than a running one.

use std::cmp::Ordering;
use std::sync::Mutex;

use brew_common::{
    ALLOCATION, Cancel, Error, FrameOffsets, FunctionRules, LogicalType, Memory, Reservation,
    Result, Session, SqlState, TieOrder, Value,
};
use brew_expr::function::{BoundFunction, WindowPosition};
use brew_functions::aggregate::Accumulator;
use brew_functions::resolve;
use brew_functions::window::{
    kind::{Kind, Looks, Picks, Ranking},
    ordered::{FramePosition, Placement, ShiftTarget},
};
use brew_logical_planner::{
    Plan, SortKey, WindowBound, WindowExclude, WindowExpr, WindowFrame, WindowUnit,
};
use brew_pipeline::Sink;
use brew_pipeline::{Lease, Progress};
use brew_vector::{Builder, Chunk, VECTOR_SIZE, Vector};

use crate::operators::Buffered;
use crate::operators::common::order::{Arrival, Place, compare};
use crate::operators::common::ties::{self, Leading};
use crate::operators::common::{reserved_vec, rows};
use brew_expr::{BoundSchema, ExpressionExecutor, ExpressionState};

/// What a call reads to answer, which is five entirely different things.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reads {
    /// The rows the frame covers, through an accumulator. Every aggregate.
    Frame,
    /// Where the row sits in its partition. The ranking windows, which have no arguments to read
    /// and no frame to read them over, and which answer the same whatever frame was written.
    Position(Ranking),
    /// One row of the frame, found by counting through it. `first_value`, `last_value` and
    /// `nth_value`.
    Picked(Picks),
    /// One row of the partition, a distance from this one. `lag` and `lead`, which read the
    /// partition and not the frame.
    Shifted(Looks),
    /// The values on either side of a gap, read along the sort key. `fill`, which is answered for
    /// the whole partition at once rather than a row at a time.
    Filled,
}

impl Reads {
    /// The function owner classifies dedicated calls; aggregates use the existing frame path.
    fn of(name: &str) -> Self {
        match Kind::of(name) {
            Some(Kind::Position(ranking)) => Self::Position(ranking),
            Some(Kind::Picked(pick)) => Self::Picked(pick),
            Some(Kind::Shifted(look)) => Self::Shifted(look),
            Some(Kind::Filled) => Self::Filled,
            None => Self::Frame,
        }
    }
}

/// One window call, resolved against the input.
#[derive(Debug)]
struct Call {
    /// Retain the selected registration while prepared execution outlives its registry view.
    _function: Option<BoundFunction>,
    /// The resolved function name, which the accumulator is built from.
    name: String,
    /// Whether it reads the frame or the row's position.
    reads: Reads,
    /// What the call returns, which is also the type of the column it produces.
    returns: LogicalType,
    /// Where this call's arguments start among the gathered values.
    args_at: usize,
    /// How many arguments it has.
    args: usize,
    /// Where its `FILTER` predicate landed, when it has one.
    filter_at: Option<usize>,
    /// Where the keys of the `ORDER BY` written inside its brackets start among the gathered
    /// values. They sit in a run, in the order they were written, the way the arguments do.
    order_at: usize,
    /// Those keys, which is empty for almost every call.
    ///
    /// Only the direction and the null placement are read off them. The expressions were gathered
    /// like the arguments were, so the values are already on the row by the time this is used, and
    /// the expressions in here are the plan's own and are not looked at again.
    order: Vec<SortKey>,
    /// Whether those keys are the first keys of the `OVER` order, written the same way.
    ///
    /// The pin takes a shorter road for a ranking window, `lag` or `lead` whose keys the window is
    /// already sorted by, and that road does not always reach the place the long one does. Which
    /// one is taken is decided by this and by nothing in the rows, so it is worked out once.
    leads: bool,
    /// Whether duplicate argument tuples are collapsed before aggregating.
    distinct: bool,
    /// Whether an argument that is null is passed over.
    ignore_nulls: bool,
}

/// One row on its way through a window, with everything the pass over it will need already read.
///
/// The gathered values are one flat vector rather than one per purpose, because they are evaluated
/// by a single prepared array in one pass over the chunk and cutting them apart per row would
/// allocate four vectors where one does.
///
/// The input row itself is not copied out. It stays in the chunk it came in, and the row carries
/// which chunk and where in it, so a column the window only passes through costs what the chunk
/// already spent on it rather than a [`Value`] per row.
type Windowed = (Vec<Value>, Source, Arrival);

/// Which gathered chunk a row came in, and its position there.
#[derive(Debug, Clone, Copy)]
struct Source {
    chunk: u32,
    row: u32,
}

/// The rows of a frame in the order one call reads them.
///
/// Two shapes rather than one vector, so that the call that wrote no order of its own walks the
/// range it was given and allocates nothing, which is nearly every call there is.
enum Visiting {
    /// The frame as the partition lays it out.
    Straight(std::ops::Range<usize>),
    /// The same rows, in the order the call's own keys put them.
    Sorted(std::vec::IntoIter<usize>),
}

impl Iterator for Visiting {
    type Item = usize;

    fn next(&mut self) -> Option<usize> {
        match self {
            Self::Straight(frame) => frame.next(),
            Self::Sorted(sorted) => sorted.next(),
        }
    }
}

impl DoubleEndedIterator for Visiting {
    fn next_back(&mut self) -> Option<usize> {
        match self {
            Self::Straight(frame) => frame.next_back(),
            Self::Sorted(sorted) => sorted.next_back(),
        }
    }
}

/// What order one call reads the rows of its frame in.
///
/// An `ORDER BY` written inside a call's brackets is not the window's own ordering. The one in the
/// `OVER` lays the partition out and decides which rows are in the frame at all, and this one
/// decides what order the call sees them in once they are, which is why
/// `first_value(v ORDER BY v DESC)` is the largest `v` in the frame rather than the first row of
/// it. So the frame is the same rows either way and only the walk over them changes.
///
/// Rows that tie on every key stay in the order the frame had them, which is what a stable sort
/// gives and is the only order there is anything to say about.
///
/// `EXCLUDE` and `FILTER` are not applied here. They drop rows rather than move them, and dropping
/// before the sort leaves the same rows in the same order as dropping after it, so the walk that
/// follows goes on doing it.
fn reading(call: &Call, rows: &[Windowed], frame: std::ops::Range<usize>) -> Result<Visiting> {
    if call.order.is_empty() {
        return Ok(Visiting::Straight(frame));
    }
    let at = call.order_at;
    let keys = call.order.len();
    let mut held: Vec<usize> = frame.collect();
    let mut failure: Option<Error> = None;
    held.sort_by(|&left, &right| {
        let left = &rows[left].0[at..at + keys];
        let right = &rows[right].0[at..at + keys];
        compare(&call.order, left, right, &mut failure)
    });
    match failure {
        Some(error) => Err(error),
        None => Ok(Visiting::Sorted(held.into_iter())),
    }
}

/// Where a frame's two ends were gathered, for the ends that were written as a distance.
#[derive(Debug, Clone, Copy)]
struct Offsets {
    start: Option<usize>,
    end: Option<usize>,
}

/// How to move the current row's order key by a distance, for a `RANGE` end.
///
/// A `RANGE` distance is not a count of rows, it is a distance in the values the query ordered by,
/// so the end of the frame is the place where the key reaches `key + offset` or `key - offset`.
/// DuckDB works that out by binding the addition as an ordinary call, which is why asking for
/// `ORDER BY a_varchar RANGE BETWEEN 1 PRECEDING` says there is no `-(VARCHAR, INTEGER_LITERAL)`.
/// The same resolution happens here, once when the operator is built rather than per row.
#[derive(Debug, Clone)]
struct Moved {
    /// `+` or `-`, which is the direction the sort key runs as much as the word that was written.
    name: &'static str,
    /// What the key is cast to before the call, which is what the overload takes.
    key: LogicalType,
    /// What the distance is cast to before the call.
    offset: LogicalType,
    /// What the call gives back, which is compared against the other rows' keys.
    returns: LogicalType,
}

/// Both ends of a `RANGE` frame that was written with a distance.
#[derive(Debug, Clone, Default)]
struct Ranged {
    start: Option<Moved>,
    end: Option<Moved>,
}

/// A window operator: one partitioning, one order, one frame, and the calls that share them.
#[derive(Debug)]
pub(crate) struct WindowSink {
    /// Everything evaluated against the input, in one array: the partition keys, the order keys,
    /// each call's arguments and filter, and then the frame's offsets.
    values: ExpressionExecutor,
    /// How many partition keys there are, which is also where the order keys start.
    partitions: usize,
    /// The order keys, which decide who is a peer of whom.
    order: Vec<SortKey>,
    /// What the gathered rows are sorted by: the partition keys ascending, then the order keys.
    sorting: Vec<SortKey>,
    /// What order the rows that tie are left in, from the session.
    ties: TieOrder,
    /// Whose rules the functions follow, from the session. PostgreSQL refuses an `nth_value`
    /// count that is not positive, where the pin answers it with a null.
    functions: FunctionRules,
    /// How PostgreSQL holds the first key of `sorting`, when it compares as an integer.
    leading: Option<Leading>,
    calls: Vec<Call>,
    frame: WindowFrame,
    offsets: Offsets,
    ranged: Ranged,
    /// How a `RANGE` distance is measured, from the session. PostgreSQL asks the `in_range`
    /// function of the key's type, and `ranged` is then empty and not read.
    measured: FrameOffsets,
    /// The input's types followed by one per call, which are the output's.
    types: Vec<LogicalType>,
    memory: Memory,
    cancel: Cancel,
    input: Mutex<Result<WindowInput>>,
    out: Buffered,
}

/// Keep the input chunk charges separate. Only the chunks survive the
/// conversion from sorted rows to source positions.
#[derive(Debug, Default)]
struct WindowInput {
    rows: Vec<Windowed>,
    chunks: Vec<Chunk>,
    row_charges: Vec<Reservation>,
    chunk_charges: Vec<Reservation>,
}

/// What one instance of a window gathers before it combines.
#[derive(Debug)]
pub(crate) struct Gathered {
    rows: Vec<Windowed>,
    chunks: Vec<Chunk>,
    scratch: ExpressionState,
    row_charge: Reservation,
    chunk_charge: Reservation,
    place: Place,
}

impl WindowSink {
    /// Applies the session semantics to the prepared expressions.
    #[must_use]
    pub(crate) fn in_session(mut self, session: &Session) -> Self {
        self.values = self.values.in_session(session);
        self.ties = session.semantics().tie_order();
        self.functions = session.semantics().function_rules();
        self
    }

    /// `measured` comes from the session and is known here because the pin resolves the arithmetic
    /// of a `RANGE` distance when the operator is built, which PostgreSQL does not do at all.
    ///
    /// # Errors
    ///
    /// If a key or an argument does not resolve against the input's schema, if an expression the
    /// plan lists is not a window call, or if the frame is one this cannot answer yet. All three
    /// are failures of the plan or gaps in this operator rather than failures of the data, which is
    /// why they are found here, once, rather than on some chunk in the middle of a scan.
    pub(crate) fn new(
        plan: &Plan,
        input: &BoundSchema,
        written: &crate::Window,
        memory: &Memory,
        cancel: &Cancel,
        measured: FrameOffsets,
    ) -> Result<(Self, Buffered)> {
        let (scalars, expressions, frame) = written.effective_expressions()?;
        let (partition, rest) = scalars.split_at(written.partition.len as usize);
        let keys = &rest[..written.order.len as usize];
        let order: Vec<_> =
            crate::operators::common::order::sort_keys(plan, written.order, keys)?.collect();
        let mut gathered = partition.to_vec();
        // The partition keys sort ascending with nulls last, which nothing can observe, and the
        // order keys sort the way the query wrote them, which everything can.
        let mut sorting: Vec<SortKey> = gathered
            .iter()
            .map(|&expr| SortKey { expr, descending: false, nulls_first: false })
            .collect();
        sorting.extend(order.iter().copied());
        gathered.extend(order.iter().map(|key| key.expr));

        let mut calls = Vec::new();
        for &expr in expressions {
            let Some(&WindowExpr { name, args, distinct, filter, ignore_nulls, order: inner }) =
                plan.expr_as::<WindowExpr>(expr)
            else {
                return Err(Error::internal("a window node listing an expression that is not one"));
            };
            let arguments = plan.expr_list(args).to_vec();
            let args_at = gathered.len();
            gathered.extend(arguments.iter().copied());
            let filter_at = filter.map(|predicate| {
                gathered.push(predicate);
                gathered.len() - 1
            });
            // The keys written inside the brackets are gathered off the row like the arguments are,
            // because that is what they are: they are read per row and sorting the frame by them is
            // a matter of looking at values that are already there.
            let inner = plan.sort_key_list(inner).to_vec();
            let order_at = gathered.len();
            gathered.extend(inner.iter().map(|key| key.expr));
            let leads = !inner.is_empty()
                && inner.len() <= order.len()
                && inner.iter().zip(&order).all(|(inside, over)| {
                    inside.descending == over.descending
                        && inside.nulls_first == over.nulls_first
                        && plan.same_expr(inside.expr, over.expr)
                });
            let written = plan.string(name);
            let reads = Reads::of(written);
            let mut function = plan.function(name).cloned();
            if reads != Reads::Frame {
                if function.is_none() {
                    let signature = brew_expr::function::Signature {
                        arguments: arguments
                            .iter()
                            .map(|&arg| plan.expr_type(arg).clone())
                            .collect(),
                        returns: plan.expr_type(expr).clone(),
                    };
                    function = brew_functions::window::builtin_functions()?
                        .bind_window(written, &signature)?;
                }
                let selected = function
                    .as_ref()
                    .ok_or_else(|| Error::internal("window has no selected implementation"))?;
                if selected.window()?.builtin_lowering().and_then(Kind::of) != Kind::of(written) {
                    return Err(Error::not_implemented(
                        "window implementation requires executor admission",
                    ));
                }
            }
            calls.push(Call {
                _function: function,
                reads,
                name: written.to_string(),
                returns: plan.expr_type(expr).clone(),
                args_at,
                args: arguments.len(),
                filter_at,
                order_at,
                order: inner,
                leads,
                distinct,
                ignore_nulls,
            });
        }
        let offsets = Offsets {
            start: super::distance(frame.start).map(|expr| {
                gathered.push(expr);
                gathered.len() - 1
            }),
            end: super::distance(frame.end).map(|expr| {
                gathered.push(expr);
                gathered.len() - 1
            }),
        };

        let mut types = input.types();
        types.extend(calls.iter().map(|call| call.returns.clone()));

        // Worked out here rather than per row, because the types are the plan's and do not change
        // between rows. A `RANGE` end with no distance is the peer group and needs none of this.
        let ranged = if frame.unit == WindowUnit::Range && measured == FrameOffsets::Pin {
            let key = order.first().map(|key| plan.expr_type(key.expr).clone());
            Ranged {
                start: moved(plan, key.as_ref(), frame.start, &order)?,
                end: moved(plan, key.as_ref(), frame.end, &order)?,
            }
        } else {
            Ranged::default()
        };

        let leading = sorting.first().and_then(|&key| Leading::of(plan.expr_type(key.expr), key));
        let out = Buffered::new();
        let window = Self {
            values: ExpressionExecutor::new(plan, &gathered, input)?,
            partitions: partition.len(),
            order,
            sorting,
            ties: TieOrder::Pin,
            functions: FunctionRules::Pin,
            leading,
            calls,
            frame,
            offsets,
            ranged,
            measured,
            types,
            memory: memory.clone(),
            cancel: cancel.clone(),
            input: Mutex::new(Ok(WindowInput::default())),
            out: out.clone(),
        };
        Ok((window, out))
    }

    /// Whether two rows belong to the same partition.
    fn same_partition(&self, left: &Windowed, right: &Windowed) -> Result<bool> {
        for at in 0..self.partitions {
            if brew_functions::common::order_with_nulls(&left.0[at], &right.0[at], false)?
                != Ordering::Equal
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Whether two rows are peers, which means they agree on every order key.
    ///
    /// Not quite the same question as whether they sort equal, even though it has the same answer.
    /// A direction cannot make two values agree or disagree, so it is not consulted here.
    fn peers(&self, left: &Windowed, right: &Windowed) -> Result<bool> {
        for at in 0..self.order.len() {
            let at = self.partitions + at;
            if brew_functions::common::order_with_nulls(&left.0[at], &right.0[at], false)?
                != Ordering::Equal
            {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// Whether a distance runs the wrong way, which `RANGE` refuses and `ROWS` and `GROUPS` accept.
///
/// `ROWS BETWEEN -1 PRECEDING` is an empty frame upstream and `RANGE BETWEEN -1 PRECEDING` is an
/// error, which is not an inconsistency: a row count that runs backwards still names a row, and a
/// distance in values that runs backwards names a frame whose start is past its end in the order
/// the query asked for. A distance this cannot read as a number is not negative, because the only
/// distances that are not numbers are intervals and an interval's sign is not one comparison.
fn negative(offset: &Value) -> bool {
    offset.as_i64().is_some_and(|written| written < 0)
}

/// How one end of a `RANGE` frame moves the order key, or `None` when it does not move it at all.
///
/// The word that was written is only half of the direction. `1 PRECEDING` means a smaller key under
/// `ORDER BY x` and a larger one under `ORDER BY x DESC`, because preceding means earlier in the
/// order the query asked for and not smaller. So the sort direction decides the sign and the word
/// decides whether the direction is followed or reversed.
fn moved(
    plan: &Plan,
    key: Option<&LogicalType>,
    bound: WindowBound,
    order: &[SortKey],
) -> Result<Option<Moved>> {
    let (offset, back) = match bound {
        WindowBound::Preceding(offset) => (offset, true),
        WindowBound::Following(offset) => (offset, false),
        _ => return Ok(None),
    };
    // The binder refuses a `RANGE` distance with anything other than one order key, so a distance
    // that gets here without one is the binder and this disagreeing rather than a query's mistake.
    let (Some(key), Some(sort)) = (key, order.first()) else {
        return Err(Error::internal("a RANGE distance with no single order key"));
    };
    let name = if back == sort.descending { "+" } else { "-" };
    let offset = plan.expr_type(offset).clone();
    let resolved = resolve(name, &[key.clone(), offset])?;
    let [key, offset] = resolved.arguments.as_slice() else {
        return Err(Error::internal("an arithmetic overload that does not take two arguments"));
    };
    Ok(Some(Moved {
        name: resolved.name,
        key: key.clone(),
        offset: offset.clone(),
        returns: resolved.returns,
    }))
}

/// Keep the first worker's reservation with the combined row allocation.
fn reserve_rows(
    rows: &mut Vec<Windowed>,
    additional: usize,
    charge: &mut Reservation,
) -> Result<()> {
    let end = rows.len() + additional;
    if end > rows.capacity() {
        let capacity = end.max(rows.capacity().saturating_mul(2));
        reserved_vec::set_capacity(rows, capacity, charge)?;
    }
    Ok(())
}

impl Sink for WindowSink {
    type Local = Gathered;

    fn local(&self) -> Gathered {
        Gathered {
            rows: Vec::new(),
            chunks: Vec::new(),
            scratch: self.values.scratch(),
            row_charge: self.memory.reservation(),
            chunk_charge: self.memory.reservation(),
            place: Place::default(),
        }
    }

    fn at(&self, morsel: &brew_pipeline::Morsel, local: &mut Gathered) -> Result<()> {
        local.place.start(morsel.index());
        Ok(())
    }

    fn keeps_morsels(&self) -> bool {
        true
    }

    fn sink(&self, chunk: &Chunk, local: &mut Gathered) -> Result<Progress> {
        let mut gathered = Vec::new();
        self.values.evaluate(chunk, &mut local.scratch, &mut gathered)?;
        if chunk.is_empty() {
            return Ok(Progress::More);
        }
        let from = u32::try_from(local.chunks.len())
            .map_err(|_| Error::internal("a window gathering more chunks than a u32 counts"))?;
        reserve_rows(&mut local.rows, chunk.len(), &mut local.row_charge)?;
        // Windowed already includes the Vec header. Charge just its backing
        // allocation and the payloads owned by the gathered values.
        let slots = (gathered.len() * size_of::<Value>()) as u64;
        if slots != 0 {
            local.row_charge.grow((slots + ALLOCATION) * chunk.len() as u64)?;
        }
        let mut payload = 0;
        for row in 0..chunk.len() {
            let mut held = Vec::with_capacity(gathered.len());
            for column in &gathered {
                let value = column.try_value_at(row)?;
                payload += rows::owned(&value);
                held.push(value);
            }
            payload += reserved_vec::bytes(&held) - slots;
            let at = u32::try_from(row)
                .map_err(|_| Error::internal("a chunk longer than a u32 counts"))?;
            local.rows.push((held, Source { chunk: from, row: at }, local.place.of(row)));
        }
        if payload != 0 {
            local.row_charge.grow(payload)?;
        }
        let kept = chunk.clone();
        local.chunk_charge.grow(kept.footprint() as u64)?;
        local.chunks.push(kept);
        local.place.past(chunk.len());
        Ok(Progress::More)
    }

    fn combine(&self, mut local: Gathered) -> Result<()> {
        let mut state = self.input.lock().map_err(poisoned)?;
        let input = state.as_mut().map_err(|error| error.clone())?;
        if local.rows.is_empty() {
            return Ok(());
        }
        if input.rows.is_empty() {
            input.rows = local.rows;
            input.chunks = local.chunks;
        } else {
            let past = u32::try_from(input.chunks.len())
                .map_err(|_| Error::internal("a window gathering more chunks than a u32 counts"))?;
            reserve_rows(&mut input.rows, local.rows.len(), &mut input.row_charges[0])?;
            let slots = reserved_vec::bytes(&local.rows);
            input.rows.extend(local.rows.into_iter().map(|(held, source, arrival)| {
                (held, Source { chunk: source.chunk + past, row: source.row }, arrival)
            }));
            local.row_charge.shrink(slots);
            input.chunks.extend(local.chunks);
        }
        input.row_charges.push(local.row_charge);
        input.chunk_charges.push(local.chunk_charge);
        Ok(())
    }

    fn abort(&self, error: &Error) {
        if let Ok(mut input) = self.input.lock()
            && input.is_ok()
        {
            *input = Err(error.clone());
        }
    }

    fn finalize(&self, _threads: &Lease<'_>) -> Result<()> {
        let WindowInput { rows: mut gathered, chunks, mut row_charges, chunk_charges } = {
            let mut input = self.input.lock().map_err(poisoned)?;
            std::mem::take(input.as_mut().map_err(|error| error.clone())?)
        };
        self.cancel.check()?;
        if gathered.is_empty() {
            return self.out.fill(Vec::new());
        }
        let keys = self.sorting.len();
        let mut failure: Option<Error> = None;
        gathered.sort_by(|left, right| {
            let ordering = compare(&self.sorting, &left.0[..keys], &right.0[..keys], &mut failure);
            match ordering {
                Ordering::Equal => left.2.cmp(&right.2),
                ordering => ordering,
            }
        });
        if let Some(error) = failure {
            return Err(error);
        }
        if self.ties == TieOrder::Postgres && keys > 0 {
            gathered = self.tied(gathered, &mut row_charges[0])?;
        }

        self.cancel.check()?;
        let mut scratch = self.memory.reservation();
        let mut answers = Answers {
            columns: reserved_vec::with_capacity(self.calls.len(), &mut scratch)?,
            batches: reserved_vec::with_capacity(
                gathered.len().div_ceil(VECTOR_SIZE),
                &mut scratch,
            )?,
            held: self.memory.reservation(),
        };
        let mut start = 0;
        while start < gathered.len() {
            let mut end = start + 1;
            while end < gathered.len() && self.same_partition(&gathered[start], &gathered[end])? {
                if end.is_multiple_of(VECTOR_SIZE) {
                    self.cancel.check()?;
                }
                end += 1;
            }
            self.over(&gathered[start..end], &mut answers)?;
            start = end;
        }
        if !answers.columns.is_empty() {
            answers.flush(self.types.len())?;
        }

        let Answers { columns, batches, mut held } = answers;
        let slots = reserved_vec::bytes(&columns);
        drop(columns);
        scratch.shrink(slots);
        // A compact permutation lets us free keys and arguments before
        // copying any input columns. Keep the original chunks until then.
        let mut sources = reserved_vec::with_capacity(gathered.len(), &mut scratch)?;
        sources.extend(gathered.iter().map(|row| row.1));
        drop(gathered);
        drop(row_charges);
        let built = self.built(&chunks, &sources, batches, &mut held)?;
        drop(chunks);
        drop(chunk_charges);
        self.cancel.check()?;
        self.out.fill_charged(built, vec![held])
    }
}

/// One output column under construction. Flat payloads move from Builder
/// into the vector. Only the builder's null bits and nested values expire.
struct WindowColumn {
    builder: Builder,
    nullable: bool,
    charged: u64,
}

impl WindowColumn {
    fn new(ty: LogicalType) -> Self {
        Self { builder: Builder::new(ty, 0), nullable: false, charged: 0 }
    }

    fn push(&mut self, value: &Value, held: &mut Reservation) -> Result<()> {
        let before = held.bytes();
        self.builder.push_reserved(value, held)?;
        self.charged += held.bytes() - before;
        self.nullable |= value.is_null();
        Ok(())
    }

    /// The enclosing vector of columns already paid for the Vector header.
    fn finish(mut self, held: &mut Reservation) -> Result<Vector> {
        if self.nullable {
            let mask = (self.builder.len().div_ceil(64) * size_of::<u64>()) as u64;
            held.grow(mask)?;
            self.charged += mask;
        }
        let vector = self.builder.finish()?;
        drop(self.builder);
        let payload = (vector.footprint() - size_of::<Vector>()) as u64;
        if self.charged > payload {
            held.shrink(self.charged - payload);
        } else if self.charged < payload {
            held.grow(payload - self.charged)?;
        }
        Ok(vector)
    }
}

/// Batch boundaries and SQL partitions are independent. Only the unfinished
/// batch needs builders. Completed vectors will move into the output chunks.
struct Answers {
    columns: Vec<WindowColumn>,
    batches: Vec<Vec<Vector>>,
    held: Reservation,
}

impl Answers {
    fn flush(&mut self, width: usize) -> Result<()> {
        let mut batch = reserved_vec::with_capacity(width, &mut self.held)?;
        for column in self.columns.drain(..) {
            batch.push(column.finish(&mut self.held)?);
        }
        self.batches.push(batch);
        Ok(())
    }
}

impl WindowSink {
    /// The sorted rows with the rows that tie put where PostgreSQL's sort puts them. See
    /// [`crate::operators::common::ties`].
    ///
    /// # Errors
    ///
    /// If two keys cannot be compared.
    fn tied(&self, gathered: Vec<Windowed>, held: &mut Reservation) -> Result<Vec<Windowed>> {
        let keys = self.sorting.len();
        let mut failure = None;
        let groups = ties::groups(&gathered, |left, right| {
            compare(&self.sorting, &left.0[..keys], &right.0[..keys], &mut failure)
                == Ordering::Equal
        });
        if let Some(error) = failure {
            return Err(error);
        }
        let arrivals: Vec<Arrival> = gathered.iter().map(|row| row.2).collect();
        let first = match self.leading {
            Some(leading) if gathered.len() >= ties::RADIX => {
                Some(leading.datums(gathered.iter().map(|row| &row.0[0])))
            }
            _ => None,
        };
        let Some(arranged) = ties::arrangement(&groups, &arrivals, first.as_ref()) else {
            return Ok(gathered);
        };
        let old = reserved_vec::bytes(&gathered);
        let mut sorted = reserved_vec::with_capacity(gathered.len(), held)?;
        let mut rows: Vec<Option<Windowed>> = gathered.into_iter().map(Some).collect();
        for at in arranged {
            let row = rows
                .get_mut(at)
                .and_then(Option::take)
                .ok_or_else(|| Error::internal("a window row arranged twice"))?;
            sorted.push(row);
        }
        drop(rows);
        held.shrink(old);
        Ok(sorted)
    }

    /// Fill the remaining slots of each batch with the original columns.
    /// Rotate only vector headers to put the input before the answers.
    fn built(
        &self,
        chunks: &[Chunk],
        sources: &[Source],
        batches: Vec<Vec<Vector>>,
        held: &mut Reservation,
    ) -> Result<Vec<Chunk>> {
        let width = self.types.len() - self.calls.len();
        if batches.len() != sources.len().div_ceil(VECTOR_SIZE) {
            return Err(Error::internal("window answers do not match input batches"));
        }
        let mut built = reserved_vec::with_capacity(batches.len(), held)?;
        for (batch, mut columns) in sources.chunks(VECTOR_SIZE).zip(batches) {
            self.cancel.check()?;
            for column in 0..width {
                let mut builder = WindowColumn::new(self.types[column].clone());
                for source in batch {
                    let value =
                        chunks[source.chunk as usize].try_value_at(source.row as usize, column)?;
                    builder.push(&value, held)?;
                }
                columns.push(builder.finish(held)?);
            }
            columns.rotate_right(width);
            built.push(Chunk::with_rows(columns, batch.len())?);
        }
        debug_assert_eq!(
            held.bytes(),
            built.iter().map(|chunk| chunk.footprint() as u64).sum::<u64>()
        );
        Ok(built)
    }

    /// Answers every row of one partition, appending each call's answers to its own column of
    /// `answers`.
    fn over(&self, rows: &[Windowed], answers: &mut Answers) -> Result<()> {
        let mut scratch = self.memory.reservation();
        let peers = self.peer_groups(rows, &mut scratch)?;
        // `fill` is answered for the whole partition in one go rather than a row at a time, because
        // every gap in it is read from the nearest value on either side and looking for those per
        // row would walk the partition again for each one.
        let filled: Vec<Option<Vec<Value>>> = self
            .calls
            .iter()
            .map(|call| {
                if call.reads != Reads::Filled {
                    return Ok(None);
                }
                let slots = (rows.len() * size_of::<Value>()) as u64;
                scratch.grow(slots)?;
                let values = self.filling(call, rows)?;
                let extra = reserved_vec::bytes(&values) - slots
                    + values.iter().map(rows::owned).sum::<u64>();
                if extra != 0 {
                    scratch.grow(extra)?;
                }
                Ok(Some(values))
            })
            .collect::<Result<_>>()?;
        // An aggregate over a frame that starts at the partition's start and leaves nothing out
        // grows from one row to the next, so it keeps one accumulator for the partition and feeds
        // it only the rows the frame gained. That is what makes a running total linear instead of
        // summing the frame again for every row.
        let mut running: Vec<Option<(Accumulator, usize)>> = self
            .calls
            .iter()
            .map(|call| {
                self.runs(call)
                    .then(|| Accumulator::new(&call.name, &call.returns).map(|fresh| (fresh, 0)))
                    .transpose()
            })
            .collect::<Result<_>>()?;
        for at in 0..rows.len() {
            if answers.columns.is_empty() {
                self.cancel.check()?;
                answers
                    .columns
                    .extend(self.calls.iter().map(|call| WindowColumn::new(call.returns.clone())));
            }
            let frame = self.frame_of(rows, &peers, at)?;
            for (which, call) in self.calls.iter().enumerate() {
                let column = &mut answers.columns[which];
                if let Some(filled) = &filled[which] {
                    column.push(&filled[at], &mut answers.held)?;
                    continue;
                }
                let value = match &mut running[which] {
                    Some((accumulator, fed)) if frame.start == 0 && frame.end >= *fed => {
                        for gained in *fed..frame.end {
                            feed(call, rows, gained, accumulator)?;
                        }
                        *fed = frame.end;
                        accumulator.finish()?
                    }
                    _ => self.answer(call, rows, &peers, at, frame.clone())?,
                };
                column.push(&value, &mut answers.held)?;
            }
            if answers.columns[0].builder.len() == VECTOR_SIZE {
                answers.flush(self.types.len())?;
            }
        }
        Ok(())
    }

    /// Whether a call can keep one accumulator for its whole partition, which is an aggregate over
    /// a frame that starts at the partition's start, reads its rows in the partition's order, counts
    /// each one and cuts none out.
    fn runs(&self, call: &Call) -> bool {
        call.reads == Reads::Frame
            && self.frame.start == WindowBound::UnboundedPreceding
            && self.frame.exclude == WindowExclude::NoOthers
            && call.order.is_empty()
            && !call.distinct
    }

    /// Which peer group each row of the partition belongs to, numbered from zero.
    ///
    /// Worked out once for the partition rather than per row, because every `RANGE` bound and every
    /// `GROUPS` bound asks the same question of it and asking per row would walk the partition
    /// again for each one.
    fn peer_groups(&self, rows: &[Windowed], scratch: &mut Reservation) -> Result<Vec<usize>> {
        let mut groups = reserved_vec::with_capacity(rows.len(), scratch)?;
        let mut group = 0;
        for at in 0..rows.len() {
            if at.is_multiple_of(VECTOR_SIZE) {
                self.cancel.check()?;
            }
            if at > 0 && !self.peers(&rows[at - 1], &rows[at])? {
                group += 1;
            }
            groups.push(group);
        }
        Ok(groups)
    }

    /// The frame around `at`, as the half-open range of rows it covers.
    ///
    /// Half-open rather than inclusive so that an empty frame is an empty range rather than a pair
    /// that has to be read as one. An empty frame is ordinary: `ROWS BETWEEN 3 PRECEDING AND 2
    /// PRECEDING` covers nothing on the first row of a partition, and a `sum` over nothing is null
    /// rather than zero.
    fn frame_of(
        &self,
        rows: &[Windowed],
        peers: &[usize],
        at: usize,
    ) -> Result<std::ops::Range<usize>> {
        let last = rows.len();
        let from = match self.frame.start {
            WindowBound::UnboundedPreceding => 0,
            // Under `RANGE` and `GROUPS` the current row means its whole peer group, so the frame
            // starts at the first peer rather than at the row.
            WindowBound::CurrentRow => match self.frame.unit {
                WindowUnit::Rows => at,
                _ => first_of(peers, peers[at]),
            },
            WindowBound::Preceding(_) | WindowBound::Following(_)
                if self.frame.unit == WindowUnit::Range =>
            {
                self.reached(rows, peers, at, self.offsets.start, &self.ranged.start, false)?
            }
            WindowBound::Preceding(_) => {
                self.away(rows, peers, at, self.offsets.start, true, false)?
            }
            WindowBound::Following(_) => {
                self.away(rows, peers, at, self.offsets.start, false, false)?
            }
            WindowBound::UnboundedFollowing => {
                return Err(Error::internal("a frame starting after every row"));
            }
        };
        let to = match self.frame.end {
            WindowBound::UnboundedFollowing => last,
            WindowBound::CurrentRow => match self.frame.unit {
                WindowUnit::Rows => at + 1,
                _ => last_of(peers, peers[at]) + 1,
            },
            WindowBound::Preceding(_) | WindowBound::Following(_)
                if self.frame.unit == WindowUnit::Range =>
            {
                self.reached(rows, peers, at, self.offsets.end, &self.ranged.end, true)?
            }
            WindowBound::Preceding(_) => {
                self.away(rows, peers, at, self.offsets.end, true, true)?
            }
            WindowBound::Following(_) => {
                self.away(rows, peers, at, self.offsets.end, false, true)?
            }
            WindowBound::UnboundedPreceding => {
                return Err(Error::internal("a frame ending before every row"));
            }
        };
        Ok(from..to.min(last).max(from))
    }

    /// One end of a `RANGE` frame, as a row number.
    ///
    /// The distance is in the values and not in the rows, so this asks where the key would have to
    /// be and then finds that place. The rows of a partition are already sorted by the one order
    /// key a `RANGE` distance is allowed to have, so finding it is a binary search rather than a
    /// walk, which is what keeps a frame that moves with the row off the quadratic path.
    ///
    /// A row whose key is null is its own case and not an arithmetic failure. Nulls are all peers
    /// of each other and there is no distance from a null to anything, so the frame around one is
    /// the peer group, which is what `CURRENT ROW` would have given.
    fn reached(
        &self,
        rows: &[Windowed],
        peers: &[usize],
        at: usize,
        column: Option<usize>,
        moved: &Option<Moved>,
        after: bool,
    ) -> Result<usize> {
        let sort = *self
            .sorting
            .get(self.partitions)
            .ok_or_else(|| Error::internal("a RANGE distance with no order key to measure from"))?;
        if self.measured == FrameOffsets::Postgres {
            return self.in_range(rows, peers, at, column, sort, after);
        }
        let key = &rows[at].0[self.partitions];
        if key.is_null() {
            return Ok(if after {
                last_of(peers, peers[at]) + 1
            } else {
                first_of(peers, peers[at])
            });
        }
        let moved =
            moved.as_ref().ok_or_else(|| Error::internal("a RANGE distance with no arithmetic"))?;
        let column =
            column.ok_or_else(|| Error::internal("a frame distance the window did not gather"))?;
        let offset = &rows[at].0[column];
        if offset.is_null() {
            return Err(Error::binder("Window RANGE expressions cannot be NULL"));
        }
        if negative(offset) {
            let written = if after { self.frame.end } else { self.frame.start };
            let end = match written {
                WindowBound::Preceding(_) => "PRECEDING",
                _ => "FOLLOWING",
            };
            return Err(Error::out_of_range(format!("Invalid RANGE {end} value")));
        }
        let args = [
            brew_functions::common::cast_value(key, &moved.key, false)?,
            brew_functions::common::cast_value(offset, &moved.offset, false)?,
        ];
        // A clock only holds a day, so a distance can ask for a place outside one, and then the
        // answer the arithmetic gives is not the place the frame wants. The reference binary holds
        // a frame bound at the end of the range instead of letting it come round at midnight, so a
        // start that reaches back past the beginning of the day covers from the first row of the
        // partition and an end that reaches past the last moment of it covers to the last row.
        //
        // The bound is held by answering with one end of the partition rather than by naming the
        // first or the last moment of a day, because the rows are already sorted by this key and
        // the two come to the same row. Which end it is follows from the way the bound was written
        // and not from the way it was worked out: a bound written PRECEDING that ran off is at the
        // beginning of the partition under either order, since the direction the arithmetic runs in
        // was taken from that order to begin with.
        let written = if after { self.frame.end } else { self.frame.start };
        let back = matches!(written, WindowBound::Preceding(_));
        if brew_functions::scalar::date_time::came_round(&args[0], &args[1], moved.name == "-") {
            return Ok(if back { 0 } else { rows.len() });
        }
        let wanted =
            brew_functions::scalar::dispatch::call_values(moved.name, &args, &moved.returns, None)?;
        // The arithmetic can answer in a wider type than the key it was handed, and a date key with
        // an interval distance is that case: `DATE + INTERVAL` is a timestamp in both engines, so
        // the place being looked for is a timestamp while every key in the partition is a date. The
        // keys are read in the answer's type rather than the answer being read in theirs, because
        // casting the place back to a date would throw away the part of the distance smaller than a
        // day and `RANGE BETWEEN INTERVAL '36' HOUR PRECEDING` would land on the wrong row.
        let widened = moved.key != moved.returns;
        // Half open on both ends: the start is the first row that is not before the place, and the
        // end is the first row that is past it, so a frame covering nothing comes out empty rather
        // than inverted.
        let mut low = 0;
        let mut high = rows.len();
        while low < high {
            let middle = low + (high - low) / 2;
            let here = &rows[middle].0[self.partitions];
            let cast;
            let held = if widened {
                cast = brew_functions::common::cast_value(here, &moved.returns, false)?;
                &cast
            } else {
                here
            };
            let ordering = crate::operators::common::order::rank(held, &wanted, sort)?;
            let before =
                if after { ordering != Ordering::Greater } else { ordering == Ordering::Less };
            if before {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        Ok(low)
    }

    /// One end of a `RANGE` frame as PostgreSQL finds it, which is by asking the `in_range` function
    /// of the key's type about each row rather than by working out the place and looking for it.
    ///
    /// The difference shows at the edges of the type. `x + 10` on the largest `int4` overflows,
    /// and `in_range` answers that every row is before that place instead. A NaN sorts after every
    /// number and is past any finite place, and an infinite distance from an infinite key of the
    /// same side covers every row. The start is the first row that `in_range` puts at or past the
    /// place and the end is the first row after the last one it puts at or before it. The rows are
    /// sorted by the key, so both are binary searches. The function is asked once about the current
    /// row against itself before that, so a negative distance is refused even in a partition where
    /// the search does not have to ask.
    ///
    /// The nulls sort together at one end and are not measured. A row with a null key has its peer
    /// group as the frame, and for any other row the nulls are before the frame when they sort
    /// first and after it when they sort last.
    fn in_range(
        &self,
        rows: &[Windowed],
        peers: &[usize],
        at: usize,
        column: Option<usize>,
        sort: SortKey,
        after: bool,
    ) -> Result<usize> {
        let column =
            column.ok_or_else(|| Error::internal("a frame distance the window did not gather"))?;
        let offset = &rows[at].0[column];
        if offset.is_null() {
            let end = if after { "ending" } else { "starting" };
            return Err(Error::invalid_input(format!("frame {end} offset must not be null"))
                .state(SqlState::NULL_VALUE_NOT_ALLOWED));
        }
        let key = &rows[at].0[self.partitions];
        if key.is_null() {
            return Ok(if after {
                last_of(peers, peers[at]) + 1
            } else {
                first_of(peers, peers[at])
            });
        }
        let written = if after { self.frame.end } else { self.frame.start };
        let mut sub = matches!(written, WindowBound::Preceding(_));
        let mut less = after;
        if sort.descending {
            sub = !sub;
            less = !less;
        }
        brew_functions::window::pg_range::in_range(key, key, offset, sub, less)?;
        let mut failed = None;
        let mut inside = |row: &Windowed| {
            let here = &row.0[self.partitions];
            if failed.is_some() {
                return false;
            }
            match brew_functions::window::pg_range::in_range(here, key, offset, sub, less) {
                Ok(inside) => inside,
                Err(error) => {
                    failed = Some(error);
                    false
                }
            }
        };
        let found = if after {
            rows.partition_point(|row| {
                if row.0[self.partitions].is_null() { sort.nulls_first } else { inside(row) }
            })
        } else {
            rows.partition_point(|row| {
                if row.0[self.partitions].is_null() { sort.nulls_first } else { !inside(row) }
            })
        };
        match failed {
            Some(error) => Err(error),
            None => Ok(found),
        }
    }

    /// One end of a frame that was written as a distance, as a row number.
    ///
    /// `back` says which way the distance runs and `after` says whether the answer is the end of
    /// the range rather than its start, which is what decides whether the row the distance lands on
    /// is in the frame or one past it. The column is passed in rather than looked up from the
    /// expression, because the two ends of `ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING` can be the
    /// same expression and looking it up would find whichever end was gathered first.
    fn away(
        &self,
        rows: &[Windowed],
        peers: &[usize],
        at: usize,
        column: Option<usize>,
        back: bool,
        after: bool,
    ) -> Result<usize> {
        let offset = self.distance_at(rows, at, column, back, after)?;
        // A distance written as `1 PRECEDING` runs backwards and one written as `-1 PRECEDING` runs
        // forwards again, which upstream accepts rather than refusing. The frame it leaves usually
        // covers nothing, since a start after the end is an empty frame, and that is an answer of
        // null and not an error.
        let signed = if back { offset.saturating_neg() } else { offset };
        let landed = |from: usize| -> Option<usize> {
            let from = i64::try_from(from).unwrap_or(i64::MAX);
            usize::try_from(from.saturating_add(signed)).ok()
        };
        Ok(match self.frame.unit {
            WindowUnit::Rows => {
                // Everything that far back is before the partition. As a start that clamps to the
                // first row and as an end it leaves the frame covering nothing, which is what the
                // caller's `max` over the start turns a zero into.
                let Some(landed) = landed(at) else { return Ok(0) };
                if after { landed.saturating_add(1) } else { landed }
            }
            // A `GROUPS` distance counts peer groups, so it lands on a group and the frame takes
            // that whole group rather than one row of it.
            _ => {
                let Some(group) = landed(peers[at]) else { return Ok(0) };
                if after {
                    peers.partition_point(|&held| held <= group)
                } else {
                    peers.partition_point(|&held| held < group)
                }
            }
        })
    }

    /// The distance one end of the frame was written with, read off the row it is measured from.
    ///
    /// Read per row and not once, because DuckDB accepts a column there. `ROWS BETWEEN j PRECEDING
    /// AND CURRENT ROW` gives every row a frame of its own size.
    fn distance_at(
        &self,
        rows: &[Windowed],
        at: usize,
        column: Option<usize>,
        back: bool,
        after: bool,
    ) -> Result<i64> {
        let column =
            column.ok_or_else(|| Error::internal("a frame distance the window did not gather"))?;
        let value = &rows[at].0[column];
        // PostgreSQL names the end of the frame rather than the word, and refuses a count that runs
        // backwards where the pin reads it as a frame that covers nothing.
        if self.measured == FrameOffsets::Postgres {
            let end = if after { "ending" } else { "starting" };
            if value.is_null() {
                return Err(Error::invalid_input(format!("frame {end} offset must not be null"))
                    .state(SqlState::NULL_VALUE_NOT_ALLOWED));
            }
            if negative(value) {
                return Err(Error::invalid_input(format!(
                    "frame {end} offset must not be negative"
                ))
                .state(SqlState::INVALID_PRECEDING_OR_FOLLOWING_SIZE));
            }
        }
        let named = || {
            let unit = match self.frame.unit {
                WindowUnit::Rows => "ROWS",
                WindowUnit::Range => "RANGE",
                WindowUnit::Groups => "GROUPS",
            };
            let end = if back { "PRECEDING" } else { "FOLLOWING" };
            format!("Window {unit} {end} expression")
        };
        if value.is_null() {
            return Err(Error::invalid_input(format!("{} cannot be NULL", named())));
        }
        value.as_i64().ok_or_else(|| Error::invalid_input(format!("{} must be a number", named())))
    }

    /// One call's value over the rows the frame covers.
    fn answer(
        &self,
        call: &Call,
        rows: &[Windowed],
        peers: &[usize],
        at: usize,
        frame: std::ops::Range<usize>,
    ) -> Result<Value> {
        match call.reads {
            Reads::Position(ranking) if !call.order.is_empty() => {
                return self.ranked_in_frame(ranking, call, rows, peers, at, frame);
            }
            Reads::Position(ranking) => return ranked(ranking, call, rows, peers, at),
            Reads::Picked(pick) => return self.picked(pick, call, rows, peers, at, frame),
            Reads::Shifted(look) if !call.order.is_empty() => {
                return shifted_in_frame(look, call, rows, at, frame);
            }
            Reads::Shifted(look) => return shifted(look, call, rows, at),
            // `over` answers this one for the whole partition before it asks about any row, so
            // getting here means the two of them disagree about which calls those are.
            Reads::Filled => return Err(Error::internal("fill is answered a partition at a time")),
            Reads::Frame => {}
        }
        let mut accumulator = Accumulator::new(&call.name, &call.returns)?;
        let mut seen: Vec<&[Value]> = Vec::new();
        for row in reading(call, rows, frame)? {
            if self.excluded(peers, at, row) {
                continue;
            }
            if call.distinct {
                let Some(args) = counted(call, rows, row) else { continue };
                if seen.contains(&args) {
                    continue;
                }
                seen.push(args);
                accumulator.update(args)?;
                continue;
            }
            feed(call, rows, row, &mut accumulator)?;
        }
        accumulator.finish()
    }

    /// The row of the frame that `first_value`, `last_value` or `nth_value` answers with.
    ///
    /// These three read the frame, which is what separates them from `lag` and `lead`, and they
    /// obey `EXCLUDE` for the same reason. They count rows rather than values, so an argument that
    /// is null still takes up a place, unless `IGNORE NULLS` was written, which is what that clause
    /// means here: the nulls are passed over and the counting goes on around them.
    ///
    /// A count that does not reach a row is null and not an error. `nth_value(i, 10)` over a frame
    /// of five rows is null upstream, and so are `nth_value(i, 0)`, `nth_value(i, -1)` and
    /// `nth_value(i, NULL)`, which is three different reasons for the same answer. PostgreSQL
    /// answers a null count with a null too, and refuses a count that is not positive.
    fn picked(
        &self,
        pick: Picks,
        call: &Call,
        rows: &[Windowed],
        peers: &[usize],
        at: usize,
        frame: std::ops::Range<usize>,
    ) -> Result<Value> {
        let count = (pick == Picks::Nth).then(|| &rows[at].0[call.args_at + 1]);
        brew_functions::window::value::picked(
            pick,
            count,
            self.functions,
            call.ignore_nulls,
            || reading(call, rows, frame),
            |row| self.excluded(peers, at, row),
            |row| &rows[row].0[call.args_at],
        )
    }

    /// One `fill` call's whole column for one partition.
    ///
    /// A row that already has a value keeps it. A gap is read off the straight line through the
    /// nearest value before it and the nearest value after it, measured along the sort key rather
    /// than by counting rows, so an uneven key spaces the answers unevenly too. A gap that has
    /// nothing before it borrows the first two values in the partition and a gap that has nothing
    /// after it borrows the last two, which is what makes the ends extend the line rather than
    /// repeat the end value. With one value in the whole partition there is no line and that value
    /// is carried everywhere, and with none the column stays as it was.
    ///
    /// Only the stretch of rows whose sort key is usable takes part. A null key sorts to one end of
    /// the partition and an infinite one to the other, so that stretch is a single run in the
    /// middle, and a row outside it keeps whatever it already had.
    ///
    /// A `fill(v ORDER BY k)` reads the line along `k` instead, with the rows of the partition put
    /// in the order of `k` for it, and answers each row where it sits in the partition.
    fn filling(&self, call: &Call, rows: &[Windowed]) -> Result<Vec<Value>> {
        let sorted = if call.order.is_empty() { self.partitions } else { call.order_at };
        let walk: Vec<usize> = reading(call, rows, 0..rows.len())?.collect();
        brew_functions::window::fill::fill(
            rows.len(),
            &walk,
            &call.returns,
            |row| &rows[row].0[call.args_at],
            |row| brew_functions::window::fill::placement(&rows[row].0[sorted]),
        )
    }

    /// Whether `row` is left out of the frame around `at` by the frame's exclusion.
    fn excluded(&self, peers: &[usize], at: usize, row: usize) -> bool {
        match self.frame.exclude {
            WindowExclude::NoOthers => false,
            WindowExclude::CurrentRow => row == at,
            WindowExclude::Group => peers[row] == peers[at],
            // Ties keeps the current row and drops every other member of its group, which is the
            // one exclusion that does not cut a contiguous piece out of the frame.
            WindowExclude::Ties => peers[row] == peers[at] && row != at,
        }
    }
}

/// The arguments one row hands an aggregate, or nothing when its `FILTER` or `IGNORE NULLS` passes
/// it over.
fn counted<'a>(call: &Call, rows: &'a [Windowed], row: usize) -> Option<&'a [Value]> {
    if let Some(filter) = call.filter_at
        && rows[row].0[filter].as_bool() != Some(true)
    {
        return None;
    }
    let args = &rows[row].0[call.args_at..call.args_at + call.args];
    if call.ignore_nulls && args.iter().any(Value::is_null) {
        return None;
    }
    Some(args)
}

/// Hands one row to an aggregate unless its `FILTER` or `IGNORE NULLS` passes it over.
fn feed(call: &Call, rows: &[Windowed], row: usize, accumulator: &mut Accumulator) -> Result<()> {
    match counted(call, rows, row) {
        Some(args) => accumulator.update(args),
        None => Ok(()),
    }
}

/// One ranking window's value for one row.
///
/// The frame is not consulted and that is the rule rather than a shortcut here. Upstream answers
/// `rank() OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)` with the same column as
/// `rank() OVER (ORDER BY i)`, because a rank is about the partition and a frame is about a row's
/// neighbourhood, and the standard says a window that names one of these ignores the other.
fn ranked(
    ranking: Ranking,
    call: &Call,
    rows: &[Windowed],
    peers: &[usize],
    at: usize,
) -> Result<Value> {
    let position = WindowPosition {
        row_number: at + 1,
        rank: first_of(peers, peers[at]) + 1,
        dense_rank: peers[at] + 1,
        peer_end: last_of(peers, peers[at]) + 1,
        length: rows.len(),
    };
    let argument = match ranking {
        Ranking::Ntile => Some(&rows[at].0[call.args_at]),
        _ => None,
    };
    brew_functions::window::ranking::ranked(ranking, position, argument)
}

fn placed(
    call: &Call,
    rows: &[Windowed],
    at: usize,
    frame: std::ops::Range<usize>,
) -> Result<Placement> {
    let keys = call.order_at..call.order_at + call.order.len();
    let own = &rows[at].0[keys.clone()];
    let mut placed = Placement { below: 0, earlier: 0, tied: 0 };
    let mut failure = None;
    for row in frame {
        match compare(&call.order, &rows[row].0[keys.clone()], own, &mut failure) {
            Ordering::Less => placed.below += 1,
            Ordering::Equal => {
                placed.tied += 1;
                if row < at {
                    placed.earlier += 1;
                }
            }
            Ordering::Greater => {}
        }
    }
    match failure {
        Some(error) => Err(error),
        None => Ok(placed),
    }
}

impl WindowSink {
    /// One ranking window's value for one row when it was written with keys of its own.
    ///
    /// The keys turn the ranking from a question about the partition into one about the frame, so
    /// `rank(ORDER BY v)` is one more than the rows of this row's frame with a smaller `v`, and the
    /// frame is read here where it is ignored without them. The current row need not be one of the
    /// rows counted.
    ///
    /// The pin answers some of these without ranking anything, when the window is already sorted by
    /// the keys: by the place of the row in the frame for `row_number` and `ntile` when the keys
    /// lead the `OVER` order, and by the start of its peer group for the other three when they are
    /// the whole of it. That is the same answer as ranking whenever the row is inside its frame and
    /// not always when it is outside, and it is the one the pin gives, so it is the one given here.
    /// The pin with its optimizer off ranks instead, which is historical DuckDB report #46.
    fn ranked_in_frame(
        &self,
        ranking: Ranking,
        call: &Call,
        rows: &[Windowed],
        peers: &[usize],
        at: usize,
        frame: std::ops::Range<usize>,
    ) -> Result<Value> {
        let begin = frame.start.min(rows.len());
        let end = frame.end.clamp(begin, rows.len());
        let position = FramePosition { start: begin, end, row: at, prefix: call.leads };
        let argument = match ranking {
            Ranking::Ntile => Some(&rows[at].0[call.args_at]),
            _ => None,
        };
        brew_functions::window::ordered::ranked(
            ranking,
            position,
            call.leads && call.order.len() == self.order.len(),
            || first_of(peers, peers[at]),
            || last_of(peers, peers[at]) + 1,
            || placed(call, rows, at, begin..end),
            argument,
        )
    }
}

/// The value `lag` or `lead` answers with, which is another row of the partition.
///
/// The frame is not consulted and neither is `EXCLUDE`, which is the thing to know about these two
/// and is measured rather than assumed: `lag(i) OVER (ORDER BY i ROWS BETWEEN CURRENT ROW AND
/// CURRENT ROW)` answers the same column as `lag(i) OVER (ORDER BY i)` on the pin, and so does the
/// same call with `EXCLUDE CURRENT ROW` written on it. They are about where a row sits in its
/// partition, the way the ranking windows are, and a frame is about a row's neighbourhood.
///
/// Three arguments, of which two are optional. The count defaults to one, is read off the current
/// row so a column can supply it, and answers null when it is null. A negative count turns each of
/// these into the other rather than being refused, and a count of zero is the row itself. The
/// default is the third argument, also read off the current row, and it was cast to the column's
/// type when the call was bound.
fn shifted(look: Looks, call: &Call, rows: &[Windowed], at: usize) -> Result<Value> {
    let held = &rows[at].0[call.args_at..call.args_at + call.args];
    let Some(count) = brew_functions::window::value::offset(&call.name, held.get(1))? else {
        return Ok(Value::Null);
    };
    let landed = brew_functions::window::value::shifted_row(
        look,
        at,
        count,
        rows.len(),
        call.ignore_nulls,
        |row| rows[row].0[call.args_at].is_null(),
    );
    Ok(match landed {
        Some(row) => rows[row].0[call.args_at].clone(),
        None => held.get(2).cloned().unwrap_or(Value::Null),
    })
}

/// The value `lag` or `lead` answers with when it was written with keys of its own.
///
/// The keys make these two read the frame rather than the partition. The rows of the frame are put
/// in the order the keys give, the current row is given the number it would have among them, and
/// the answer is the row that many places on from it, so `lead(v ORDER BY v)` is the next larger
/// `v` in the frame. A place that is not in the frame answers the default.
///
/// When the keys lead the `OVER` order the pin does not sort anything and steps through the window
/// as it is instead. A step back stops at the start of the frame and a step forward at its end, but
/// each starts from the current row, and when the frame ends before the row a step forward answers
/// the row the frame ended at. That is not what the sorted reading gives for a row outside its
/// frame, and it is reproduced as the pin has it because it is the answer the pin gives. The pin
/// with its optimizer off sorts instead, which is historical DuckDB report #46.
fn shifted_in_frame(
    look: Looks,
    call: &Call,
    rows: &[Windowed],
    at: usize,
    frame: std::ops::Range<usize>,
) -> Result<Value> {
    let held = &rows[at].0[call.args_at..call.args_at + call.args];
    let Some(offset) = brew_functions::window::value::offset(&call.name, held.get(1))? else {
        return Ok(Value::Null);
    };
    let begin = frame.start.min(rows.len());
    let end = frame.end.clamp(begin, rows.len());
    let position = FramePosition { start: begin, end, row: at, prefix: call.leads };
    let landed = match brew_functions::window::ordered::shifted(look, offset, position, || {
        placed(call, rows, at, begin..end)
    })? {
        ShiftTarget::PartitionRow(row) => Some(row),
        ShiftTarget::OrderedFrameRow(target) => reading(call, rows, begin..end)?.nth(target),
        ShiftTarget::Outside => None,
    };
    Ok(match landed {
        Some(row) => rows[row].0[call.args_at].clone(),
        None => held.get(2).cloned().unwrap_or(Value::Null),
    })
}

/// The first row of the peer group numbered `group`.
///
/// Group numbers only ever go up along the partition, so this is a binary search. A walk would do
/// it for every row of the partition and make the default `RANGE` frame quadratic.
fn first_of(peers: &[usize], group: usize) -> usize {
    peers.partition_point(|&held| held < group)
}

/// The last row of the peer group numbered `group`, found the same way as [`first_of`].
fn last_of(peers: &[usize], group: usize) -> usize {
    peers.partition_point(|&held| held <= group).saturating_sub(1)
}

fn poisoned<T>(_: std::sync::PoisonError<T>) -> Error {
    Error::internal("a window lock a panicking thread left behind")
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_common::{ErrorCode, memory::MemoryControl};
    use brew_pipeline::GlobalSourceState;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    fn window(memory: &Memory) -> Result<(WindowSink, Buffered)> {
        let plan = Plan::parse(concat!(
            "Window #1 partition=[#0.0::INTEGER] order=[#0.1::INTEGER ASC NULLS LAST] ",
            "frame=RANGE UNBOUNDED PRECEDING TO CURRENT ROW EXCLUDE NO OTHERS ",
            "expressions=[first_value(#0.2::VARCHAR)::VARCHAR, rank()::BIGINT]\n",
            "  TableScan memory.main.t AS t #0 [p::INTEGER, k::INTEGER, v::VARCHAR]"
        ))?;
        let physical = crate::plan_physical(&plan, plan.root())?;
        let written = physical.root().node.downcast_ref::<crate::Window>().unwrap();
        let input = physical.operators()[written.input].output();
        WindowSink::new(&plan, input, written, memory, &Cancel::new(), FrameOffsets::Pin)
    }

    fn gather(sink: &WindowSink, len: usize) -> Result<()> {
        let mut local = sink.local();
        let mut text = vec![Value::Null; len];
        text[0] = Value::Varchar("x".repeat(257));
        let chunk = Chunk::new(vec![
            Vector::constant(LogicalType::Integer, Value::Integer(1), len),
            Vector::constant(LogicalType::Integer, Value::Integer(0), len),
            Vector::from_values(LogicalType::Varchar, &text)?,
        ])?;
        sink.sink(&chunk, &mut local)?;
        sink.combine(local)
    }

    #[test]
    fn output_moves_its_charge_once_and_never_publishes_a_partial_batch() -> Result<()> {
        let parent = Memory::unlimited();
        let other = parent.reserve(19)?;
        let memory = MemoryControl::new(None, Some(&parent));
        for limited in [true, false, false] {
            let (sink, out) = window(&memory)?;
            gather(&sink, VECTOR_SIZE)?;
            gather(&sink, VECTOR_SIZE)?;
            let input = memory.used();
            {
                let state = sink.input.lock().unwrap();
                let data = state.as_ref().unwrap();
                let rows = reserved_vec::bytes(&data.rows)
                    + data.rows.iter().map(|row| rows::heap(&row.0)).sum::<u64>();
                let chunks = data.chunks.iter().map(|c| c.footprint() as u64).sum::<u64>();
                assert_eq!(input, rows + chunks);
            }
            if limited {
                // One batch fits. Repeating the first text in the second batch
                // must fail while the input is still needed.
                memory.set_limit(Some(input + 3 * 1024 * 1024));
                let error = sink.finalize(&Lease::alone()).unwrap_err();
                assert_eq!(error.code(), ErrorCode::OutOfMemory);
                assert!(memory.peak() >= input + (257 * VECTOR_SIZE) as u64);
                assert!(out.is_empty()?);
                assert_eq!(memory.used(), 0);
                memory.set_limit(None);
            } else {
                sink.finalize(&Lease::alone())?;
                let (chunks, charges) = out.take()?;
                assert_eq!(chunks.len(), 2);
                assert_eq!(chunks[1].value_at(VECTOR_SIZE - 1, 2), Value::Null);
                assert_eq!(chunks[1].value_at(VECTOR_SIZE - 1, 3), Value::Varchar("x".repeat(257)));
                assert_eq!(chunks[1].value_at(VECTOR_SIZE - 1, 4), Value::BigInt(1));
                let bytes = chunks.iter().map(|c| c.footprint() as u64).sum::<u64>();
                assert_eq!(memory.used(), bytes);
                assert_eq!(charges.iter().map(Reservation::bytes).sum::<u64>(), bytes);
                drop((chunks, charges));
                assert_eq!(memory.used(), 0);
            }
            drop((sink, out));
            assert_eq!(parent.used(), other.bytes());
        }
        Ok(())
    }

    #[test]
    fn the_shared_cursor_keeps_the_output_charge_until_the_last_handle_drops() -> Result<()> {
        let memory = Memory::unlimited();
        let (mut sink, out) = window(&memory)?;
        sink.ties = TieOrder::Postgres;
        gather(&sink, 33)?;
        sink.finalize(&Lease::alone())?;
        drop(sink);
        let mut chunk = Chunk::empty(&[]);
        out.read(&mut out.morsel().unwrap(), &mut chunk)?;
        assert!(out.morsel().is_none());
        assert_eq!(chunk.len(), 33);
        let bytes = chunk.footprint() as u64;
        assert_eq!(memory.used(), bytes);
        drop(chunk);
        assert_eq!(memory.used(), bytes);
        drop(out);
        assert_eq!(memory.used(), 0);
        Ok(())
    }

    #[test]
    fn abort_releases_combined_input_and_rejects_late_workers() -> Result<()> {
        let memory = Memory::unlimited();
        let (sink, out) = window(&memory)?;
        gather(&sink, 4)?;
        let error = Error::interrupt("cancelled");
        sink.abort(&error);
        sink.abort(&Error::internal("later"));
        assert_eq!(memory.used(), 0);
        assert_eq!(gather(&sink, 2).unwrap_err(), error);
        assert_eq!(sink.finalize(&Lease::alone()).unwrap_err(), error);
        assert_eq!(memory.used(), 0);
        assert!(out.is_empty()?);
        Ok(())
    }

    /// Interrupt the second read of the input text, after the answers
    /// are packed and while the original columns are being rebuilt.
    #[derive(Debug)]
    struct InterruptOnReplay {
        cancel: Cancel,
        read: AtomicBool,
    }

    impl brew_vector::TextSource for InterruptOnReplay {
        fn len(&self) -> usize {
            1
        }
        fn footprint(&self) -> usize {
            1
        }
        fn bytes_at(&self, _: usize) -> Result<Option<&[u8]>> {
            if self.read.swap(true, Ordering::Relaxed) {
                self.cancel.cancel();
            }
            Ok(Some(b"x"))
        }
    }

    #[test]
    fn cancellation_during_replay_drops_inputs_and_unpublished_output() -> Result<()> {
        let memory = Memory::unlimited();
        let (sink, out) = window(&memory)?;
        let source =
            InterruptOnReplay { cancel: sink.cancel.clone(), read: AtomicBool::new(false) };
        let chunk = Chunk::new(vec![
            Vector::constant(LogicalType::Integer, Value::Integer(1), 1),
            Vector::constant(LogicalType::Integer, Value::Integer(0), 1),
            Vector::external_text(LogicalType::Varchar, Arc::new(source))?,
        ])?;
        let mut local = sink.local();
        sink.sink(&chunk, &mut local)?;
        sink.combine(local)?;
        assert!(!sink.cancel.is_cancelled());
        assert_eq!(sink.finalize(&Lease::alone()).unwrap_err().code(), ErrorCode::Interrupt);
        assert_eq!(memory.used(), 0);
        assert!(out.is_empty()?);
        Ok(())
    }

    #[test]
    fn nested_answers_reconcile_owned_values_and_validity_on_finish() -> Result<()> {
        let memory = Memory::unlimited();
        let mut held = memory.reservation();
        let mut column = WindowColumn::new(LogicalType::list(LogicalType::Varchar));
        let value = Value::List {
            element: LogicalType::Varchar,
            values: vec![Value::Varchar("y".repeat(300)), Value::Null],
        };
        column.push(&value, &mut held)?;
        column.push(&Value::Null, &mut held)?;
        assert!(held.bytes() >= value.footprint() as u64);
        let vector = column.finish(&mut held)?;
        assert_eq!(vector.value_at(0), value);
        assert_eq!(vector.value_at(1), Value::Null);
        assert_eq!(held.bytes(), (vector.footprint() - size_of::<Vector>()) as u64);
        Ok(())
    }

    #[test]
    fn empty_window_publishes_an_empty_result() -> Result<()> {
        let (sink, out) = window(&Memory::unlimited())?;
        sink.finalize(&Lease::alone())?;
        assert!(out.take()?.0.is_empty());
        assert!(out.take().is_err());
        Ok(())
    }
}
