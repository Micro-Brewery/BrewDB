//! Publish a snapshot or rebase its changes onto a newer committed state.
use crate::{State, journal::Change, snapshot::Snapshot, writes::Redone};
use brew_catalog::{QualifiedName, TableMeta};
use brew_common::{Error, Result, Value};
use brew_storage::RowStorage;
use brew_vector::{Chunk, Selection, VECTOR_SIZE, Vector};
use std::collections::HashSet;

fn commit_conflict() -> Error {
    Error::transaction("Failed to commit: another transaction changed what this one changed")
}

pub(crate) fn by_oid<S: State>(state: &S, oid: i64) -> Option<&TableMeta> {
    state.catalog().tables().find(|table| table.oid() == oid)
}

/// Puts a committing transaction's database state into the committed one. See the module comment
/// for the three ways, and for what fails.
///
/// # Errors
///
/// A conflict, or a key the transaction added that a commit since added too, in the pin's words for
/// each. The committed state is left as it was.
pub(crate) fn merge<S: State>(
    committed: &mut S,
    mine: S,
    snapshot: &mut Snapshot<S>,
    workers: usize,
    blend: &HashSet<i64>,
) -> Result<Blended> {
    let base = &snapshot.base;
    if committed.catalog().generation() == base.catalog().generation() {
        committed.install(mine);
        return Ok(Vec::new());
    }
    if mine.catalog().shape() == base.catalog().shape() {
        // One table changed, which is what an autocommit write is, lands on the committed state
        // where it is: the table itself when nobody else changed it since, and the rows added to
        // it otherwise. Every check comes before the first row goes in, so there is no second
        // table for a failure to leave half done and no copy of the state to take.
        let mut changed = mine.catalog().tables().filter(|table| {
            by_oid(base, table.oid()).is_none_or(|before| table.revision() != before.revision())
        });
        if let (Some(table), None) = (changed.next(), changed.next())
            && let Some(before) = by_oid(base, table.oid())
            && let Some(now) = by_oid(committed, table.oid())
            && let Some(written) = snapshot.written.get(&table.oid())
        {
            let name = now.name().clone();
            if now.revision() == before.revision() {
                let storage =
                    mine.table_storage_arc_by_oid(table.oid()).ok_or_else(commit_conflict)?;
                committed.replace_table(&name, table.clone(), storage)?;
                return Ok(Vec::new());
            }
            if written.appends() {
                let before_storage =
                    base.row_storage_by_oid(table.oid()).ok_or_else(commit_conflict)?;
                let mine_storage =
                    mine.row_storage_by_oid(table.oid()).ok_or_else(commit_conflict)?;
                let written = snapshot.written.remove(&table.oid()).expect("asked just above");
                let changes = written.into_changes().ok_or_else(commit_conflict)?;
                let blends = blend.contains(&table.oid());
                let mut blended = Vec::new();
                rebase(
                    committed,
                    &name,
                    (before_storage, mine_storage),
                    changes,
                    workers,
                    blends,
                    &mut blended,
                )?;
                return Ok(blended);
            }
        }
        // Only rows changed here, so the committed state keeps its shape and takes this
        // transaction's tables. Worked on a copy, so a conflict in the second table leaves the
        // first one as it was.
        let mut next = committed.clone();
        let mut blended = Vec::new();
        for table in mine.catalog().tables() {
            let Some(before) = by_oid(base, table.oid()) else { return Err(commit_conflict()) };
            // A table handed out to be changed and given back as it was, which is what a `CHECK`
            // and a `RETURNING` do, has a new revision and no record of anything written.
            if table.revision() == before.revision() {
                continue;
            }
            let Some(written) = snapshot.written.remove(&table.oid()) else { continue };
            let Some(now) = by_oid(&next, table.oid()) else { return Err(commit_conflict()) };
            let name = now.name().clone();
            if now.revision() == before.revision() {
                let storage =
                    mine.table_storage_arc_by_oid(table.oid()).ok_or_else(commit_conflict)?;
                next.replace_table(&name, table.clone(), storage)?;
                continue;
            }
            let before_storage =
                base.row_storage_by_oid(table.oid()).ok_or_else(commit_conflict)?;
            let mine_storage = mine.row_storage_by_oid(table.oid()).ok_or_else(commit_conflict)?;
            let changes = written.into_changes().ok_or_else(commit_conflict)?;
            let blends = blend.contains(&table.oid());
            snapshot.renumbered |= rebase(
                &mut next,
                &name,
                (before_storage, mine_storage),
                changes,
                workers,
                blends,
                &mut blended,
            )?;
        }
        *committed = next;
        return Ok(blended);
    }
    if committed.catalog().shape() == base.catalog().shape() {
        // The schema changed here and only rows changed there, so this transaction's state is
        // the committed one from now on, with the committed rows of every table it did not write.
        let mut mine = mine;
        for table in committed.catalog().tables() {
            let Some(before) = by_oid(base, table.oid()) else { return Err(commit_conflict()) };
            if table.revision() == before.revision() {
                continue;
            }
            let Some(held) = by_oid(&mine, table.oid()) else { return Err(commit_conflict()) };
            if snapshot.written.contains_key(&table.oid()) {
                return Err(commit_conflict());
            }
            let name = held.name().clone();
            let storage =
                committed.table_storage_arc_by_oid(table.oid()).ok_or_else(commit_conflict)?;
            mine.replace_table(&name, table.clone(), storage)?;
        }
        committed.install(mine);
        return Ok(Vec::new());
    }
    Err(commit_conflict())
}

/// Rows a commit wrote other than the transaction had them, because it put a delta or other
/// columns committed since its snapshot together with its own writes, which the log is told after
/// the transaction's own records: by table, its name, the rows by the numbers those records use,
/// and the rows as the commit wrote them.
pub(crate) type Blended = Vec<(QualifiedName, Vec<u64>, Vec<Chunk>)>;

fn rebase<S: State>(
    committed: &mut S,
    name: &QualifiedName,
    (before, mine): (&dyn RowStorage, &dyn RowStorage),
    changes: Vec<Change>,
    workers: usize,
    blends: bool,
    blended: &mut Blended,
) -> Result<bool> {
    let appends = changes.iter().all(|change| matches!(change, Change::Insert(_)));
    if appends {
        let chunks = changes
            .into_iter()
            .filter_map(|change| match change {
                Change::Insert(chunks) => Some(chunks),
                _ => None,
            })
            .flatten()
            .collect::<Vec<_>>();
        let (_, table) = committed.table_appending(name)?;
        return table.append_committing(chunks, workers).map_err(failed_commit).map(|()| false);
    }
    let base = before.rows().len() as u64;
    let now = committed.row_storage(name)?;
    let others = now.rows().len() as u64 != base;
    if now.frame() == before.frame()
        && now.rows().len() as u64 >= base
        && let Some(done) = Redone::of(&changes, base)
        // The log has the transaction's update or delete of a row it added under the copy's
        // number for it, which names somebody else's row once others added rows before it.
        && !(others && done.own)
        && mine.rows().len() as u64 >= base - done.deleted.len() as u64
    {
        let kept = base - done.deleted.len() as u64;
        let numbers = done.updated.into_iter().collect::<Vec<_>>();
        let copies = copied(&numbers, &done.deleted);
        let mut rows = picked(mine, &copies)?;
        if blends && !numbers.is_empty() {
            let (together, changed) = self::blended(before, now, &numbers, &rows)?;
            if changed {
                blended.push((name.clone(), copies, together.clone()));
            }
            rows = together;
        }
        let own = picked(mine, &(kept..mine.rows().len() as u64).collect::<Vec<_>>())?;
        // Where the keys are stays built across all three, see `RowStorageMut::remove_rows`.
        let (_, table) = committed.table_appending(name)?;
        if !table.put_rows(&numbers, &rows)? {
            return Err(commit_conflict());
        }
        table.remove_rows(&done.deleted, workers)?;
        if !own.is_empty() {
            table.append_committing(own, workers).map_err(failed_commit)?;
        }
        return Ok(false);
    }
    // The rows the transaction added go on the end as its copy has them now, so what it did to
    // them needs no doing again here, only the log numbers them as the copy did. The rows found
    // again are the snapshot's as they were, so nothing committed since needs blending into them.
    if let Some(done) = Redone::of(&changes, base)
        && mine.rows().len() as u64 >= base - done.deleted.len() as u64
        && let Some((updated, deleted)) = found_again(before, now, &done)?
    {
        let kept = base - done.deleted.len() as u64;
        let numbers = done.updated.iter().copied().collect::<Vec<_>>();
        let rows = picked(mine, &copied(&numbers, &done.deleted))?;
        let own = picked(mine, &(kept..mine.rows().len() as u64).collect::<Vec<_>>())?;
        let (_, table) = committed.table_appending(name)?;
        if !table.put_rows(&updated, &rows)? {
            return Err(commit_conflict());
        }
        table.remove_rows(&deleted, workers)?;
        if !own.is_empty() {
            table.append_committing(own, workers).map_err(failed_commit)?;
        }
        return Ok(true);
    }
    // Row numbers only mean the same rows while nothing committed since moved a row or added one,
    // since the transaction's own appends were numbered from the snapshot's end.
    if blends || now.frame() != before.frame() || now.rows().len() != before.rows().len() {
        return Err(commit_conflict());
    }
    let fields = now.columns().to_vec();
    let rows = now.rows();
    let all = (0..fields.len()).collect::<Vec<_>>();
    let mut chunks = (0..rows.chunk_count())
        .map(|at| rows.read(at, &all).and_then(Chunk::settled))
        .collect::<Result<Vec<_>>>()?;
    let moves = changes.iter().any(|change| matches!(change, Change::Delete(_)));
    for change in changes {
        change.apply(&fields, &mut chunks)?;
    }
    let (_, table) = committed.table_mut(name)?;
    if moves { table.replace_all(chunks, workers) } else { table.update_all(chunks, workers) }
        .map(|()| false)
}

/// The numbers in `now` of the snapshot's rows that `done` updated and took out, found by a key of
/// the table, or `None` when the table has no key it finds rows by, a row is not there any more,
/// a row there is not the snapshot's row, or the rows are not in the snapshot's order.
///
/// The transaction holds the rows it wrote, so nobody can change them after it wrote them. A
/// commit before that can, and then the row is not the snapshot's and the commit fails, as it
/// would have for a write of that row at its own number.
fn found_again(
    before: &dyn RowStorage,
    now: &dyn RowStorage,
    done: &Redone,
) -> Result<Option<(Vec<u64>, Vec<u64>)>> {
    if now.columns() != before.columns() {
        return Ok(None);
    }
    let Some(key) =
        now.guards().iter().map(|key| key.columns.clone()).find(|key| now.finds_by(key))
    else {
        return Ok(None);
    };
    let all = (0..now.columns().len()).collect::<Vec<_>>();
    let find = |numbers: &[u64]| -> Result<Option<Vec<u64>>> {
        let mut found: Vec<u64> = Vec::with_capacity(numbers.len());
        for chunk in picked(before, numbers)? {
            // row at a time: each row is a lookup by its key, and the rows are the few the
            // transaction wrote.
            for row in 0..chunk.len() {
                let values =
                    key.iter().map(|&column| chunk.value_at(row, column)).collect::<Vec<_>>();
                let Some(Some((spot, held))) = now.spot(&key, &values, &all)? else {
                    return Ok(None);
                };
                let same = (0..all.len())
                    .all(|column| held.value_at(0, column) == chunk.value_at(row, column));
                if !same || found.last().is_some_and(|&last| spot.number <= last) {
                    return Ok(None);
                }
                found.push(spot.number);
            }
        }
        Ok(Some(found))
    };
    let updated = done.updated.iter().copied().collect::<Vec<_>>();
    let (Some(updated), Some(deleted)) = (find(&updated)?, find(&done.deleted)?) else {
        return Ok(None);
    };
    Ok(Some((updated, deleted)))
}

/// The rows `mine`, which the transaction wrote over the snapshot's rows `numbers`, put together
/// with what was committed to those rows since: each column the transaction changed from the
/// snapshot's `before` takes its value, each it left takes the committed one, and one both
/// changed, which only two deltas can, takes the committed value plus what the transaction added.
/// Whether that is anything other than `mine`.
///
/// # Errors
///
/// A column both changed that cannot be added to, or a sum that does not fit its column, which
/// fails the commit.
fn blended(
    before: &dyn RowStorage,
    now: &dyn RowStorage,
    numbers: &[u64],
    mine: &[Chunk],
) -> Result<(Vec<Chunk>, bool)> {
    let fields = now.columns();
    let was = cells(&picked(before, numbers)?)?;
    let is = cells(&picked(now, numbers)?)?;
    let mut rows = cells(mine)?;
    if was.len() != rows.len() || is.len() != rows.len() {
        return Err(Error::internal("the rows a transaction wrote are not where it wrote them"));
    }
    let mut changed = false;
    for ((row, was), is) in rows.iter_mut().zip(&was).zip(&is) {
        for ((value, was), is) in row.iter_mut().zip(was).zip(is) {
            if same_value(is, was) {
                continue;
            }
            changed = true;
            *value = if same_value(value, was) {
                is.clone()
            } else {
                added(is, value, was).ok_or_else(commit_conflict)?
            };
        }
    }
    if !changed {
        return Ok((mine.to_vec(), false));
    }
    let mut chunks = Vec::new();
    for rows in rows.chunks(VECTOR_SIZE) {
        let columns = fields
            .iter()
            .enumerate()
            .map(|(at, field)| {
                let values: Vec<Value> = rows.iter().map(|row| row[at].clone()).collect();
                Vector::from_values(field.ty.clone(), &values)
            })
            .collect::<Result<Vec<_>>>()?;
        chunks.push(Chunk::with_rows(columns, rows.len())?);
    }
    Ok((chunks, true))
}

/// Whether two values of a column are the same, a NaN the same as itself.
fn same_value(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Float(a), Value::Float(b)) => a.to_bits() == b.to_bits(),
        (Value::Double(a), Value::Double(b)) => a.to_bits() == b.to_bits(),
        _ => a == b,
    }
}

/// Every value of `chunks`, row by row.
fn cells(chunks: &[Chunk]) -> Result<Vec<Vec<Value>>> {
    let mut rows = Vec::new();
    for chunk in chunks {
        for row in 0..chunk.len() {
            rows.push(
                (0..chunk.width()).map(|at| chunk.try_value_at(row, at)).collect::<Result<_>>()?,
            );
        }
    }
    Ok(rows)
}

/// `now` plus what `mine` added to `was`, for two deltas of one column, or `None` for values that
/// are not integers or decimals of one type or a sum that does not fit it.
fn added(now: &Value, mine: &Value, was: &Value) -> Option<Value> {
    match (now, mine, was) {
        (Value::Integer(now), Value::Integer(mine), Value::Integer(was)) => {
            let sum = i64::from(*now) + i64::from(*mine) - i64::from(*was);
            Some(Value::Integer(i32::try_from(sum).ok()?))
        }
        (Value::BigInt(now), Value::BigInt(mine), Value::BigInt(was)) => {
            let sum = i128::from(*now) + i128::from(*mine) - i128::from(*was);
            Some(Value::BigInt(i64::try_from(sum).ok()?))
        }
        (
            Value::Decimal { unscaled: now, width, scale },
            Value::Decimal { unscaled: mine, width: w1, scale: s1 },
            Value::Decimal { unscaled: was, width: w2, scale: s2 },
        ) if (width, scale) == (w1, s1) && (width, scale) == (w2, s2) => {
            let sum = now.checked_add(mine.checked_sub(*was)?)?;
            let most = 10_i128.checked_pow(u32::from(*width))?;
            (sum.abs() < most).then_some(Value::Decimal {
                unscaled: sum,
                width: *width,
                scale: *scale,
            })
        }
        _ => None,
    }
}

/// The copy's numbers for the snapshot's rows `numbers`, none of them in `deleted`, both rising.
fn copied(numbers: &[u64], deleted: &[u64]) -> Vec<u64> {
    let mut skipped = 0;
    numbers
        .iter()
        .map(|&number| {
            while deleted.get(skipped).is_some_and(|&gone| gone < number) {
                skipped += 1;
            }
            number - skipped as u64
        })
        .collect()
}

/// A key the rows a commit adds repeat, in the words the pin fails a commit with.
fn failed_commit(error: Error) -> Error {
    if error.code() == brew_common::ErrorCode::Constraint {
        Error::transaction(format!("Failed to commit: {}", error.message()))
    } else {
        error
    }
}

/// Every column of the rows of `table` at `numbers`, which rise, a chunk for each chunk of the
/// table they are in.
fn picked(table: &dyn RowStorage, numbers: &[u64]) -> Result<Vec<Chunk>> {
    let rows = table.rows();
    let all = (0..table.columns().len()).collect::<Vec<_>>();
    let mut out = Vec::new();
    let (mut at, mut start) = (0, 0_u64);
    for chunk in 0..rows.chunk_count() {
        if at == numbers.len() {
            break;
        }
        let end = start + rows.chunk_len(chunk)? as u64;
        let first = at;
        while numbers.get(at).is_some_and(|&number| number < end) {
            at += 1;
        }
        if at > first {
            let picks = numbers[first..at].iter().map(|&number| (number - start) as u32).collect();
            let read = rows.read(chunk, &all)?.settled()?;
            out.push(read.compact(&Selection::from_indices(picks))?);
        }
        start = end;
    }
    if at != numbers.len() {
        return Err(Error::internal("a row a transaction wrote is past its table"));
    }
    Ok(out)
}
