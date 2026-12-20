//! Turning what the compiled code left behind into chunks, and the stages between pipelines.
//!
//! Everything compiled code writes is a value at the width of its physical type, and a string is a
//! `str16`. [`vector`] builds a column out of those, one cell per row, which is the one place the
//! driver knows how a physical type is laid out. The group rows of a hash aggregate are read the
//! same way: each key is a cell with a null byte after it, and each accumulator is finished into a
//! cell by the rule its [`AccOp`] names.

use std::borrow::Cow;
use std::cmp::{Ordering, Reverse};

use super::output::{Destination, StageOutput};
use crate::codegen::{AccOp, Grouping, qir_type};
use crate::ir::eval::pow10;
use crate::plan::{Column, Key, Kind};
use crate::rt::join::JoinLayout;
use crate::rt::table::{Distinct, GroupTable};
use crate::rt::{Rt, text};
use brew_common::memory::reserved_vec;
use brew_common::{Error, LogicalType, PhysicalType, Reservation, Result, Value};
use brew_functions::common::compare::order;
use brew_physical_planner::{ScanDriver, TableReference};
use brew_pipeline::Execution;
use brew_vector::{Buffer, Chunk, Data, Live, StringColumn, VECTOR_SIZE, Validity, Vector};

/// One value as compiled code wrote it, zero padded to sixteen bytes, or `None` for a null.
pub(crate) type Cell = Option<[u8; 16]>;

/// A column of type `ty` from its cells.
///
/// A string cell is a `str16`, and the bytes it points at are copied, so the vector owns them.
pub(crate) fn vector(ty: &LogicalType, cells: &[Cell]) -> Result<Vector> {
    macro_rules! fixed {
        ($variant:ident, $t:ty) => {{
            const W: usize = std::mem::size_of::<$t>();
            let v: Vec<$t> = cells
                .iter()
                .map(|c| {
                    c.map_or(<$t>::default(), |b| {
                        <$t>::from_le_bytes(b[..W].try_into().unwrap_or_default())
                    })
                })
                .collect();
            Data::$variant(Buffer::from(v))
        }};
    }
    let data = match ty.physical() {
        PhysicalType::Bool => Data::Bool(Buffer::from(
            cells.iter().map(|c| c.is_some_and(|b| b[0] != 0)).collect::<Vec<_>>(),
        )),
        PhysicalType::Int8 => fixed!(Int8, i8),
        PhysicalType::Int16 => fixed!(Int16, i16),
        PhysicalType::Int32 => fixed!(Int32, i32),
        PhysicalType::Int64 => fixed!(Int64, i64),
        PhysicalType::Int128 => fixed!(Int128, i128),
        PhysicalType::UInt8 => fixed!(UInt8, u8),
        PhysicalType::UInt16 => fixed!(UInt16, u16),
        PhysicalType::UInt32 => fixed!(UInt32, u32),
        PhysicalType::UInt64 => fixed!(UInt64, u64),
        PhysicalType::UInt128 => fixed!(UInt128, u128),
        PhysicalType::Float32 => fixed!(Float32, f32),
        PhysicalType::Float64 => fixed!(Float64, f64),
        PhysicalType::Varlen => {
            let mut s = StringColumn::with_capacity(cells.len());
            for c in cells {
                match c {
                    Some(b) => {
                        let header = u128::from_le_bytes(*b);
                        // SAFETY: every string compiled code writes is inline, points into a
                        // column the driver holds until the call returns, or points into the
                        // runtime's heap, which lives as long as the query. The caller reads the
                        // cells before either goes away.
                        s.push_bytes(unsafe { text::bytes(&header) });
                    }
                    None => {
                        s.push_bytes(&[]);
                    }
                }
            }
            Data::Varlen(s)
        }
        _ => return Err(Error::internal(format!("the driver has no column of type {ty}"))),
    };
    let valid: Vec<bool> = cells.iter().map(Option::is_some).collect();
    Ok(Vector::flat(ty.clone(), data)?.with_validity(Validity::from_run(&valid)))
}

/// A chunk of literal rows.
pub(crate) fn values(rows: &[Vec<Value>], columns: &[Column]) -> Result<Chunk> {
    let mut vectors = Vec::with_capacity(columns.len());
    for (i, c) in columns.iter().enumerate() {
        let column: Vec<Value> = rows.iter().map(|r| r[i].clone()).collect();
        vectors.push(Vector::from_values(c.ty.clone(), &column)?);
    }
    Chunk::with_rows(vectors, rows.len())
}

/// The payload of the join table records `rows` as chunks of `columns`, the rows a semi or anti
/// join whose left side builds keeps.
pub(super) fn kept(
    rows: &[&[u8]],
    layout: &JoinLayout,
    columns: &[Column],
    destination: Destination<'_, '_>,
) -> Result<Vec<Chunk>> {
    let mut out = destination.buffer(rows.len().div_ceil(VECTOR_SIZE))?;
    for rows in rows.chunks(VECTOR_SIZE) {
        let mut vectors = Vec::with_capacity(columns.len());
        for (f, c) in layout.payload.iter().zip(columns) {
            let (at, width) = (f.offset as usize, f.width as usize);
            let cells: Vec<Cell> = rows
                .iter()
                .map(|r| (r[f.null() as usize] != 0).then(|| cell(&r[at..at + width])))
                .collect();
            vectors.push(vector(&c.ty, &cells)?);
        }
        if destination.emit(&mut out, Chunk::with_rows(vectors, rows.len())?)? {
            break;
        }
    }
    Ok(out)
}

/// The distinct sets of a hash aggregate, by handle.
pub(crate) fn sets<'r>(rt: &'r Rt, g: &Grouping) -> Result<Vec<(u64, &'r Distinct)>> {
    g.accs
        .iter()
        .filter_map(|acc| match acc.op {
            AccOp::Distinct(h, _) => Some(
                rt.distinct(h)
                    .map(|d| (h, d))
                    .ok_or_else(|| Error::internal("a distinct set is gone")),
            ),
            _ => None,
        })
        .collect()
}

/// The groups `gids` of a hash aggregate's table as one chunk, the keys and then the finished
/// accumulators. `sets` are its distinct sets by handle.
pub(crate) fn group_rows(
    table: &GroupTable,
    sets: &[(u64, &Distinct)],
    g: &Grouping,
    columns: &[Column],
    gids: &[usize],
) -> Result<Chunk> {
    let mut vectors = Vec::with_capacity(columns.len());
    for (k, ty) in &g.keys {
        let at = 8 + k.offset as usize;
        if !k.text
            && let Some(v) =
                fixed(ty, table, gids, at, k.width as usize, Some((8 + k.null() as usize, false)))?
        {
            vectors.push(v);
            continue;
        }
        let cells: Vec<Cell> = gids
            .iter()
            .map(|&gid| {
                let row = table.row(gid);
                let at = 8 + k.offset as usize;
                (row[8 + k.null() as usize] == 0).then(|| cell(&row[at..at + k.width as usize]))
            })
            .collect();
        vectors.push(vector(ty, &cells)?);
    }
    for acc in &g.accs {
        let at = (g.acc_offset + acc.offset) as usize;
        // An accumulator that is already its answer is read as the keys are.
        let raw = match acc.op {
            AccOp::CountStar | AccOp::Count => Some((8, None)),
            AccOp::SumInt => Some((16, Some(16))),
            AccOp::SumFloat => Some((8, Some(8))),
            AccOp::Min | AccOp::Max | AccOp::AnyValue => qir_type(&acc.arg)
                .ok()
                .map(|t| t.bytes() as usize)
                .filter(|_| acc.arg == acc.ty)
                .map(|w| (w, Some(w))),
            _ => None,
        };
        if let Some((w, set)) = raw
            && let Some(v) = fixed(&acc.ty, table, gids, at, w, set.map(|s| (at + s, true)))?
        {
            vectors.push(v);
            continue;
        }
        let mut cells = Vec::with_capacity(gids.len());
        for &gid in gids {
            let at = (g.acc_offset + acc.offset) as usize;
            let a = &table.row(gid)[at..];
            cells.push(finish(sets, (acc.op, &acc.ty), &acc.arg, a, gid)?);
        }
        vectors.push(vector(&acc.ty, &cells)?);
    }
    Chunk::with_rows(vectors, gids.len())
}

/// A column of type `ty` read straight from the `width` bytes at `at` of each group's row, when
/// the physical type is a number of that width. A value is null when the byte at `flag.0` is
/// nonzero, or zero when `flag.1` says the byte marks a value that is set, and never without one.
fn fixed(
    ty: &LogicalType,
    table: &GroupTable,
    gids: &[usize],
    at: usize,
    width: usize,
    flag: Option<(usize, bool)>,
) -> Result<Option<Vector>> {
    macro_rules! read {
        ($variant:ident, $t:ty) => {{
            const W: usize = std::mem::size_of::<$t>();
            if W != width {
                return Ok(None);
            }
            let mut values: Vec<$t> = Vec::with_capacity(gids.len());
            let mut valid = Vec::with_capacity(if flag.is_some() { gids.len() } else { 0 });
            for &gid in gids {
                let row = table.row(gid);
                let ok = flag.is_none_or(|(f, set)| (row[f] != 0) == set);
                valid.push(ok);
                let v = <$t>::from_le_bytes(row[at..at + W].try_into().unwrap_or_default());
                values.push(if ok { v } else { <$t>::default() });
            }
            (Data::$variant(Buffer::from(values)), valid)
        }};
    }
    let (data, valid) = match ty.physical() {
        PhysicalType::Int8 => read!(Int8, i8),
        PhysicalType::Int16 => read!(Int16, i16),
        PhysicalType::Int32 => read!(Int32, i32),
        PhysicalType::Int64 => read!(Int64, i64),
        PhysicalType::Int128 => read!(Int128, i128),
        PhysicalType::UInt8 => read!(UInt8, u8),
        PhysicalType::UInt16 => read!(UInt16, u16),
        PhysicalType::UInt32 => read!(UInt32, u32),
        PhysicalType::UInt64 => read!(UInt64, u64),
        PhysicalType::UInt128 => read!(UInt128, u128),
        PhysicalType::Float32 => read!(Float32, f32),
        PhysicalType::Float64 => read!(Float64, f64),
        _ => return Ok(None),
    };
    let validity = if flag.is_some() { Validity::from_run(&valid) } else { Validity::AllValid };
    Ok(Some(Vector::flat(ty.clone(), data)?.with_validity(validity)))
}

/// Where the first of a top N's keys is in a group row, and whether it is descending, when that
/// key is a count, which is read straight out of the row.
pub(crate) fn counted(g: &Grouping, keys: &[Key]) -> Option<(usize, bool)> {
    let first = keys.first()?;
    let Kind::Column(c) = first.expr.kind else { return None };
    let acc = g.accs.get(c.checked_sub(g.keys.len())?)?;
    matches!(acc.op, AccOp::CountStar | AccOp::Count)
        .then_some(((g.acc_offset + acc.offset) as usize, first.descending))
}

/// The groups from `from` to `to` that can be in the first `count`, when the first key is the
/// count [`counted`] found at `at`, or `None` when there is nothing to cut. The groups left out are
/// never made into values at all.
///
/// With one key, exactly `count` groups are kept and a tie at the edge goes either way, which any
/// order the sort could have picked does too. With `more` keys they break the ties, so every group
/// with a count as good as the last one kept stays in for the sort to decide.
pub(crate) fn counted_top(
    table: &GroupTable,
    (at, descending): (usize, bool),
    more: bool,
    count: u64,
    from: usize,
    to: usize,
) -> Option<Vec<usize>> {
    let n = usize::try_from(count).ok().filter(|&n| n > 0 && n < to - from)?;
    // Smaller is better, so a descending count is ranked by its complement.
    let rank = |gid: usize| {
        let v = i64::from_le_bytes(table.row(gid)[at..at + 8].try_into().unwrap_or_default());
        if descending { !v } else { v }
    };
    // The groups are gathered until there are twice as many as are kept, then cut to the best
    // `n` and the ties with the last of them, which is the edge a group has to reach from then
    // on. Most groups of a big table are passed over after one read of their count.
    let mut ranked: Vec<(i64, u32)> = Vec::with_capacity((2 * n).min(to - from));
    let mut edge = None;
    let mut room = 2 * n;
    let cut = |ranked: &mut Vec<(i64, u32)>| {
        ranked.select_nth_unstable(n - 1);
        let edge = ranked[n - 1].0;
        if more {
            ranked.retain(|&(r, _)| r <= edge);
        } else {
            ranked.truncate(n);
        }
        edge
    };
    for gid in from..to {
        let r = rank(gid);
        if let Some(e) = edge
            && (r > e || (r == e && !more))
        {
            continue;
        }
        ranked.push((r, gid as u32));
        if ranked.len() == room {
            edge = Some(cut(&mut ranked));
            room = (2 * ranked.len()).max(2 * n);
        }
    }
    if ranked.len() > n {
        cut(&mut ranked);
    }
    let mut gids: Vec<usize> = ranked.iter().map(|&(_, gid)| gid as usize).collect();
    gids.sort_unstable();
    Some(gids)
}

/// The groups of one table that can be in the first `n` by a descending count, gathered while the
/// table folds, when each group's row is in the cache anyway, so that [`counted_top`] does not
/// have to read every row again after.
///
/// A count only grows as rows fold into its group, and each time it does the group is offered
/// again. So a group offered below the edge of the best `n` offered so far is out for good unless
/// it is offered again. A group can be offered more than once, and only its last offer counts, so
/// the offers are cut to one a group before an edge is taken from them.
pub(crate) struct Rising {
    at: usize,
    more: bool,
    n: usize,
    offers: Vec<(i64, u32)>,
    edge: Option<i64>,
    room: usize,
}

impl Rising {
    /// For the count [`counted`] found at `at`, or `None` for an ascending one, where a group that
    /// grows can fall out, and for no rows at all.
    pub(crate) fn new((at, descending): (usize, bool), more: bool, count: u64) -> Option<Rising> {
        let n = usize::try_from(count).ok().filter(|&n| n > 0 && descending)?;
        Some(Rising { at, more, n, offers: Vec::new(), edge: None, room: 2 * n })
    }

    /// Offers group `gid`, whose row is `row`.
    pub(crate) fn offer(&mut self, gid: usize, row: &[u8]) {
        let c = i64::from_le_bytes(row[self.at..self.at + 8].try_into().unwrap_or_default());
        if let Some(e) = self.edge
            && (c < e || (c == e && !self.more))
        {
            return;
        }
        self.offers.push((c, gid as u32));
        if self.offers.len() >= self.room {
            self.offers.sort_unstable_by_key(|&(c, gid)| (gid, Reverse(c)));
            self.offers.dedup_by_key(|o| o.1);
            if let Some(edge) = self.cut() {
                self.edge = Some(edge);
            }
            self.room = 2 * self.offers.len().max(self.n);
        }
    }

    /// Keeps the best `n` offers, and the ties with the last of them when there are `more` keys,
    /// and gives the count of that last one, when there are more than `n` offers.
    fn cut(&mut self) -> Option<i64> {
        if self.offers.len() <= self.n {
            return None;
        }
        self.offers.select_nth_unstable_by_key(self.n - 1, |&(c, _)| Reverse(c));
        let edge = self.offers[self.n - 1].0;
        if self.more {
            self.offers.retain(|&(c, _)| c >= edge);
        } else {
            self.offers.truncate(self.n);
        }
        Some(edge)
    }

    /// The groups of `table`, which is done folding, that [`counted_top`] would give.
    pub(crate) fn finish(mut self, table: &GroupTable) -> Option<Vec<usize>> {
        if self.n >= table.len() {
            return None;
        }
        self.offers.sort_unstable_by_key(|&(_, gid)| gid);
        self.offers.dedup_by_key(|o| o.1);
        // A group's last offer may have been turned away, so its count is read again.
        let at = self.at;
        for o in &mut self.offers {
            let row = table.row(o.1 as usize);
            o.0 = i64::from_le_bytes(row[at..at + 8].try_into().unwrap_or_default());
        }
        self.cut();
        let mut gids: Vec<usize> = self.offers.iter().map(|&(_, gid)| gid as usize).collect();
        gids.sort_unstable();
        Some(gids)
    }
}

/// The sum a split accumulator holds: its `i128` total and the `i64` part not yet in it.
fn split(a: &[u8]) -> i128 {
    let total = i128::from_le_bytes(a[..16].try_into().unwrap_or_default());
    let part = i64::from_le_bytes(a[16..24].try_into().unwrap_or_default());
    total.wrapping_add(i128::from(part))
}

/// A whole sum as a cell of `ty`, which is `HUGEINT` unless the plan summed into a `BIGINT`, as a
/// split aggregate does with its counts. A total that does not fit is the vectorized engine's error.
fn whole(total: i128, ty: &LogicalType) -> Result<Cell> {
    if *ty != LogicalType::BigInt {
        return Ok(Some(cell(&total.to_le_bytes())));
    }
    let total = i64::try_from(total)
        .map_err(|_| Error::out_of_range(format!("a sum of {total} does not fit in {ty}")))?;
    Ok(Some(cell(&total.to_le_bytes())))
}

/// What the total of an average over `arg` is divided by, `n` values having gone into it.
///
/// The vectorized engine's `divide_mean`: the count times ten to the scale, both as doubles, which for
/// an integer is the count, since multiplying by one is exact.
fn divisor(arg: &LogicalType, n: i64) -> f64 {
    let scale = match *arg {
        LogicalType::Decimal { scale, .. } => scale,
        _ => 0,
    };
    n as f64 * pow10(u32::from(scale)) as f64
}

/// The value of one accumulator, `a` being its bytes in the group row.
fn finish(
    sets: &[(u64, &Distinct)],
    (op, ty): (AccOp, &LogicalType),
    arg: &LogicalType,
    a: &[u8],
    gid: usize,
) -> Result<Cell> {
    let i64_at = |at: usize| i64::from_le_bytes(a[at..at + 8].try_into().unwrap_or_default());
    let f64_at = |at: usize| f64::from_le_bytes(a[at..at + 8].try_into().unwrap_or_default());
    let i128_at = |at: usize| i128::from_le_bytes(a[at..at + 16].try_into().unwrap_or_default());
    Ok(match op {
        AccOp::CountStar | AccOp::Count => Some(cell(&a[..8])),
        AccOp::SumInt => (a[16] != 0).then(|| cell(&a[..16])),
        AccOp::SumSplit if a[24] != 0 => whole(split(a), ty)?,
        AccOp::SumSplit => None,
        AccOp::AvgSplit => {
            let n = i64_at(24);
            (n != 0).then(|| cell(&(split(a) as f64 / divisor(arg, n)).to_le_bytes()))
        }
        AccOp::SumNarrow if a[8] != 0 => whole(i128::from(i64_at(0)), ty)?,
        AccOp::SumNarrow => None,
        AccOp::SumFloat => (a[8] != 0).then(|| cell(&a[..8])),
        AccOp::AvgInt => {
            let n = i64_at(16);
            // The vectorized engine's answer: the exact total, then one division in doubles.
            (n != 0).then(|| cell(&(i128_at(0) as f64 / divisor(arg, n)).to_le_bytes()))
        }
        AccOp::AvgNarrow => {
            let n = i64_at(8);
            (n != 0).then(|| cell(&(i64_at(0) as f64 / divisor(arg, n)).to_le_bytes()))
        }
        AccOp::AvgFloat => {
            let n = i64_at(8);
            (n != 0).then(|| cell(&(f64_at(0) / n as f64).to_le_bytes()))
        }
        AccOp::Min | AccOp::Max | AccOp::AnyValue => {
            let w = qir_type(arg).map_err(|r| Error::internal(r.to_string()))?.bytes() as usize;
            (a[w] != 0).then(|| cell(&a[..w]))
        }
        AccOp::MinStr | AccOp::MaxStr => (a[16] != 0).then(|| cell(&a[..16])),
        AccOp::Distinct(h, _) => {
            let d = sets
                .iter()
                .find_map(|&(at, d)| (at == h).then_some(d))
                .ok_or_else(|| Error::internal("a distinct set is gone"))?;
            let n = i64::try_from(d.count(gid)).unwrap_or(i64::MAX);
            Some(cell(&n.to_le_bytes()))
        }
    })
}

/// Up to sixteen bytes of a value, zero padded.
pub(crate) fn cell(b: &[u8]) -> [u8; 16] {
    let mut c = [0u8; 16];
    c[..b.len()].copy_from_slice(b);
    c
}

/// The rows of `chunks` in the order of `keys`, then `offset` of them skipped and `count` kept.
///
/// Only the key columns are read for comparisons. Sorting row positions for a top ten over ten
/// million groups (ClickBench q33) holds one value per group and not a whole row. With a `count`
/// the positions past it are cut with a selection before the sort. Equal keys keep the order they
/// came in, which is what the stable sort this replaced gave, so the answer did not change.
pub(super) fn sort(
    execution: Execution<'_>,
    chunks: &[Chunk],
    keys: &[Key],
    count: Option<u64>,
    offset: u64,
    destination: Destination<'_, '_>,
) -> Result<Vec<Chunk>> {
    let Some(types) = chunks.first().map(Chunk::types) else {
        return Ok(Vec::new());
    };
    let keys: Vec<(usize, bool, bool)> = keys
        .iter()
        .map(|k| match k.expr.kind {
            Kind::Column(c) => Ok((c, k.descending, k.nulls_first)),
            _ => Err(Error::internal("a sort key the check let through")),
        })
        .collect::<Result<_>>()?;
    // Row positions and the selected indices survive through delivery. The copied
    // keys and validity are needed only while comparing rows.
    let rows = chunks.iter().try_fold(0usize, |n, chunk| {
        n.checked_add(chunk.len())
            .filter(|&n| u32::try_from(n).is_ok())
            .ok_or_else(|| Error::out_of_memory("too many rows for compiled sort indices"))
    })?;
    let mut indices = execution.budget.memory.reservation();
    // A local TopN cuts a single chunk. Its indices already address that
    // chunk directly, so only a multi-chunk sort needs a position map.
    let mut place = if chunks.len() > 1 { Some(reserved_vec(rows, &mut indices)?) } else { None };
    let mut flat: Vec<Vec<Cow<'_, Vector>>> = vec![Vec::new(); keys.len()];
    for (at, chunk) in chunks.iter().enumerate() {
        execution.cancel.check()?;
        for (column, &(c, _, _)) in flat.iter_mut().zip(&keys) {
            let vector = chunk.column(c)?;
            column.push(if vector.data().is_some() {
                Cow::Borrowed(vector)
            } else {
                // flatten: sorting reads each key as a slice, which encoded vectors lack.
                Cow::Owned(vector.flatten()?)
            });
        }
        if let Some(place) = &mut place {
            place.extend((0..chunk.len()).map(|i| (at as u32, i as u32)));
        }
    }
    let mut workspace = execution.budget.memory.reservation();
    let mut columns = Vec::with_capacity(keys.len());
    for (v, &(c, _, _)) in flat.iter().zip(&keys) {
        execution.cancel.check()?;
        columns.push(Sorted::of(&types[c], v, rows, count.is_some(), &mut workspace)?);
    }
    let mut failed = None;
    let compare = |l: &u32, r: &u32| {
        let (l, r) = (*l as usize, *r as usize);
        for (column, &(_, descending, nulls_first)) in columns.iter().zip(&keys) {
            let o = match (column.valid(l), column.valid(r)) {
                (false, false) => Ordering::Equal,
                (false, true) => {
                    if nulls_first {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    }
                }
                (true, false) => {
                    if nulls_first {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    }
                }
                (true, true) => match column.order(l, r) {
                    Ok(o) if descending => o.reverse(),
                    Ok(o) => o,
                    Err(e) => {
                        failed.get_or_insert(e);
                        Ordering::Equal
                    }
                },
            };
            if o != Ordering::Equal {
                return o;
            }
        }
        l.cmp(&r)
    };
    let skip = usize::try_from(offset).unwrap_or(usize::MAX);
    let take = count.map_or(usize::MAX, |n| usize::try_from(n).unwrap_or(usize::MAX));
    let wanted = skip.saturating_add(take);
    // Full sorts and multi-batch TopN gather signed keys into one slice.
    // Resolve its layout and nullability once, keeping ties in input order.
    let kept = if let [Sorted::Copied { keys: Keys::Signed(values), .. }] = columns.as_slice()
        && flat[0].iter().all(|v| matches!(v.validity(), Validity::AllValid))
    {
        let descending = keys[0].1;
        sort_indices(rows, wanted, &mut indices, |&l, &r| {
            let order = values[l as usize].cmp(&values[r as usize]);
            (if descending { order.reverse() } else { order }).then_with(|| l.cmp(&r))
        })?
    } else {
        sort_indices(rows, wanted, &mut indices, compare)?
    };
    if let Some(e) = failed {
        return Err(e);
    }
    drop(columns);
    drop(flat);
    drop(workspace);
    execution.cancel.check()?;
    let mut out = Vec::new();
    for part in kept.get(skip..).unwrap_or_default().chunks(VECTOR_SIZE) {
        execution.cancel.check()?;
        let mut vectors = Vec::with_capacity(types.len());
        for (c, ty) in types.iter().enumerate() {
            let column: Vec<Value> = part
                .iter()
                .map(|&n| {
                    let (at, i) = place.as_ref().map_or((0, n), |place| place[n as usize]);
                    chunks[at as usize].value_at(i as usize, c)
                })
                .collect();
            vectors.push(Vector::from_values(ty.clone(), &column)?);
        }
        if destination.emit(&mut out, Chunk::with_rows(vectors, part.len())?)? {
            break;
        }
    }
    Ok(out)
}

/// Select and order row positions with the same comparator throughout.
fn sort_indices(
    rows: usize,
    wanted: usize,
    indices: &mut Reservation,
    mut compare: impl FnMut(&u32, &u32) -> Ordering,
) -> Result<Vec<u32>> {
    let mut kept: Vec<u32>;
    if wanted == 0 {
        kept = Vec::new();
    } else if wanted.saturating_mul(8) < rows {
        // A few rows out of many: the best ones so far are kept, and a row that is not better than
        // the worst of those is passed over after one comparison, which is most of them.
        let room = wanted.saturating_mul(4).max(1024).min(rows);
        kept = reserved_vec(room, indices)?;
        let mut worst = None;
        for n in 0..rows as u32 {
            if let Some(w) = worst
                && compare(&n, &w) != Ordering::Less
            {
                continue;
            }
            kept.push(n);
            if kept.len() == room {
                kept.select_nth_unstable_by(wanted - 1, &mut compare);
                kept.truncate(wanted);
                worst = Some(kept[wanted - 1]);
            }
        }
        if kept.len() > wanted {
            kept.select_nth_unstable_by(wanted - 1, &mut compare);
            kept.truncate(wanted);
        }
    } else {
        kept = reserved_vec(rows, indices)?;
        kept.extend(0..rows as u32);
        if wanted < kept.len() {
            kept.select_nth_unstable_by(wanted - 1, &mut compare);
            kept.truncate(wanted);
        }
    }
    kept.sort_unstable_by(&mut compare);
    Ok(kept)
}

/// One sort key over every row being sorted. A single-batch TopN can
/// compare flat values in place. Other sorts gather a contiguous key.
///
/// A key whose physical value orders the way its logical one does is kept as numbers or bytes and
/// compared as those, and anything else is kept as values and compared by [`order`]. A top ten over
/// ten million groups (ClickBench q16) spent most of its time making and dropping a value for each.
enum Sorted<'a> {
    Flat { valid: Live<'a>, data: &'a Data },
    Copied { valid: Vec<bool>, keys: Keys<'a> },
}

enum Keys<'a> {
    Signed(Vec<i128>),
    Unsigned(Vec<u128>),
    Float(Vec<f64>),
    Bytes(Vec<&'a [u8]>),
    Values(Vec<Value>),
}

impl<'a> Sorted<'a> {
    fn of(
        ty: &LogicalType,
        vectors: &'a [Cow<'_, Vector>],
        rows: usize,
        top_n: bool,
        held: &mut Reservation,
    ) -> Result<Self> {
        let native = matches!(
            ty,
            LogicalType::Boolean
                | LogicalType::TinyInt
                | LogicalType::SmallInt
                | LogicalType::Integer
                | LogicalType::BigInt
                | LogicalType::HugeInt
                | LogicalType::UTinyInt
                | LogicalType::USmallInt
                | LogicalType::UInteger
                | LogicalType::UBigInt
                | LogicalType::UHugeInt
                | LogicalType::Float
                | LogicalType::Double
                | LogicalType::Date
                | LogicalType::Time
                | LogicalType::Timestamp
                | LogicalType::TimestampS
                | LogicalType::TimestampMs
                | LogicalType::TimestampNs
                | LogicalType::TimeNs
                | LogicalType::TimestampTzNs
                | LogicalType::TimestampTz
                | LogicalType::Decimal { .. }
                | LogicalType::Varchar
                | LogicalType::Blob
        );
        // A single batch already has the same row indices as the permutation.
        // Borrow its mask and physical keys until selection and ordering finish.
        if top_n
            && native
            && let [Cow::Borrowed(v)] = vectors
            && let Some(data) = v.data()
            && data.len() == rows
            && !matches!(data, Data::Empty | Data::Interval(_))
        {
            return Ok(Self::Flat { valid: v.validity().live(), data });
        }
        let mut valid = reserved_vec(rows, held)?;
        valid.extend(vectors.iter().flat_map(|v| (0..v.len()).map(|i| v.validity().is_valid(i))));
        if native {
            let before = held.bytes();
            if let Some(keys) = Self::native(vectors, rows, held)? {
                return Ok(Self::Copied { valid, keys });
            }
            // A later vector may have invalidated the fast path and dropped its buffer.
            held.shrink(held.bytes() - before);
        }
        // Only the slots are fixed width. A Value may own additional heap data.
        let mut values = reserved_vec(rows, held)?;
        values.extend(vectors.iter().flat_map(|v| (0..v.len()).map(|i| v.value_at(i))));
        Ok(Self::Copied { valid, keys: Keys::Values(values) })
    }

    /// The keys as numbers or bytes, or `None` if a vector is not flat or not a type read here.
    fn native(
        vectors: &'a [Cow<'_, Vector>],
        rows: usize,
        held: &mut Reservation,
    ) -> Result<Option<Keys<'a>>> {
        macro_rules! all {
            ($keys:ident, $t:ty, $($variant:ident),+) => {{
                let mut out: Vec<$t> = reserved_vec(rows, held)?;
                for v in vectors {
                    match v.data() {
                        $(Some(Data::$variant(b)) if b.len() == v.len() => out.extend(b.iter().map(|&x| x as $t)),)+
                        _ => return Ok(None),
                    }
                }
                Keys::$keys(out)
            }};
        }
        let Some(data) = vectors.first().and_then(|v| v.data()) else { return Ok(None) };
        Ok(Some(match data {
            Data::Bool(_) => {
                let mut out = reserved_vec(rows, held)?;
                for v in vectors {
                    let Some(Data::Bool(b)) = v.data() else { return Ok(None) };
                    if b.len() != v.len() {
                        return Ok(None);
                    }
                    out.extend(b.iter().map(|&x| u128::from(x)));
                }
                Keys::Unsigned(out)
            }
            Data::Int8(_) | Data::Int16(_) | Data::Int32(_) | Data::Int64(_) | Data::Int128(_) => {
                all!(Signed, i128, Int8, Int16, Int32, Int64, Int128)
            }
            Data::UInt8(_)
            | Data::UInt16(_)
            | Data::UInt32(_)
            | Data::UInt64(_)
            | Data::UInt128(_) => all!(Unsigned, u128, UInt8, UInt16, UInt32, UInt64, UInt128),
            Data::Float32(_) | Data::Float64(_) => all!(Float, f64, Float32, Float64),
            Data::Varlen(_) => {
                let mut out = reserved_vec(rows, held)?;
                for v in vectors {
                    let Some(Data::Varlen(s)) = v.data() else { return Ok(None) };
                    if s.len() != v.len() {
                        return Ok(None);
                    }
                    out.extend((0..v.len()).map(|i| s.bytes(i).unwrap_or_default()));
                }
                Keys::Bytes(out)
            }
            _ => return Ok(None),
        }))
    }

    fn valid(&self, row: usize) -> bool {
        match self {
            Self::Flat { valid, .. } => valid.at(row),
            Self::Copied { valid, .. } => valid[row],
        }
    }

    /// The order of rows `l` and `r`, both of them not null.
    fn order(&self, l: usize, r: usize) -> Result<Ordering> {
        Ok(match self {
            Self::Flat { data, .. } => flat_order(data, l, r)?,
            Self::Copied { keys, .. } => match keys {
                Keys::Signed(k) => k[l].cmp(&k[r]),
                Keys::Unsigned(k) => k[l].cmp(&k[r]),
                Keys::Float(k) => float_order(k[l], k[r]),
                Keys::Bytes(k) => k[l].cmp(k[r]),
                Keys::Values(k) => order(&k[l], &k[r])?,
            },
        })
    }
}

/// Compare two non-null rows without widening or copying the column.
fn flat_order(data: &Data, l: usize, r: usize) -> Result<Ordering> {
    macro_rules! compare {
        ($(($variant:ident, $native:ty, $zero:expr)),+ $(,)?) => {
            match data {
                $(Data::$variant(v) => v[l].cmp(&v[r]),)+
                Data::Float32(v) => float_order(f64::from(v[l]), f64::from(v[r])),
                Data::Float64(v) => float_order(v[l], v[r]),
                Data::Varlen(v) => {
                    v.bytes(l).unwrap_or_default().cmp(v.bytes(r).unwrap_or_default())
                }
                _ => return Err(Error::internal("unsupported flat sort key")),
            }
        };
    }
    Ok(brew_vector::for_each_layout!(ordered, compare))
}

/// DuckDB's float order, the one [`order`] uses: NaN is above everything and zero has one place.
fn float_order(l: f64, r: f64) -> Ordering {
    if l == r {
        return Ordering::Equal;
    }
    match (l.is_nan(), r.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => l.partial_cmp(&r).unwrap_or(Ordering::Equal),
    }
}

/// The table rows named by column `ordinal` of `input`, read back in the order they are named.
///
/// Late-materialization table fetch over rows the compiled engine produced: the ordinals are read
/// in file order, each once, and then put back into the order the stage before gave them.
pub(super) fn fetch(
    input: StageOutput,
    table_ref: &TableReference,
    columns: &[Column],
    ordinal: usize,
    host: &dyn ScanDriver,
    destination: Destination<'_, '_>,
) -> Result<Vec<Chunk>> {
    let specs: Vec<(&str, LogicalType)> =
        columns.iter().map(|c| (c.name.as_str(), c.ty.clone())).collect();
    let mut out = destination.buffer(input.chunks.len())?;
    input.consume(|chunk| {
        if chunk.is_empty() {
            return Ok(false);
        }
        let batch =
            brew_physical_planner::Fetch::gather(chunk, chunk.column(ordinal)?, false, |rows| {
                host.fetch_rows(table_ref, &specs, rows)
            })?;
        destination.emit(&mut out, batch)
    })?;
    Ok(out)
}

/// The rows of `chunks` in the order they came, `offset` of them skipped and `count` kept.
pub(super) fn limit(
    chunks: Vec<Chunk>,
    count: Option<u64>,
    offset: u64,
    destination: Destination<'_, '_>,
) -> Result<Vec<Chunk>> {
    let mut limit = super::output::Limit::new(count, offset);
    let mut out = Vec::new();
    for chunk in chunks {
        if limit.done() {
            break;
        }
        if let Some(batch) = limit.take(chunk)?
            && destination.emit(&mut out, batch)?
        {
            break;
        }
    }
    Ok(out)
}
