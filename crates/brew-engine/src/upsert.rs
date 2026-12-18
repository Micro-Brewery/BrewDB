//! What an `INSERT` with `ON CONFLICT`, `OR REPLACE` or `OR IGNORE` does with each row it brings.
//!
//! The pin decides every row on its own and in order. The first row of the statement with a given
//! key is the one that counts and a later row with the same key is dropped, whether or not the
//! table held the key already. A row whose key the table holds is a conflict with that held row,
//! and every other row is appended. A row with a null in the key takes part in no key, so it is
//! always appended.

use std::collections::{HashMap, HashSet};

use crate::command::retry_safe;
use crate::execution::{Rows, Under, run};
use crate::foreign;
use crate::insert::{InsertBatch, InsertInput, InsertOperation, InsertOutcome};
use brew_catalog::{Key, QualifiedName};
use brew_common::{Error, Field, LogicalType, Result, Value};
use brew_logical_planner::bind::{Conflict, ConflictAction};
use brew_storage::encode_key_row;
use brew_txn::TableUpdate;
use brew_vector::{Chunk, VECTOR_SIZE, Vector};

/// What becomes of one row the statement brings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Arrival {
    /// Appended.
    New,
    /// An earlier row of the statement had its key, or it clashes and the action is to do nothing.
    Dropped,
    /// It clashes with the held row at this place in the table.
    Held(usize),
}

/// The arrival of each new row, checked against the one key the conflict names or, with no key
/// named, against all of them.
fn arrivals(
    keys: &[Key],
    target: Option<usize>,
    held: &[Vec<Value>],
    new: &[Vec<Value>],
) -> Vec<Arrival> {
    let checked: Vec<&Key> = match target {
        Some(at) => vec![&keys[at]],
        None => keys.iter().collect(),
    };
    let mut places: Vec<HashMap<Box<[u8]>, usize>> = Vec::with_capacity(checked.len());
    for key in &checked {
        let mut place = HashMap::with_capacity(held.len());
        for (at, row) in held.iter().enumerate() {
            if let Some(encoded) = encode_key_row(&key.columns, row) {
                place.insert(encoded, at);
            }
        }
        places.push(place);
    }
    let mut seen: Vec<HashSet<Box<[u8]>>> = vec![HashSet::new(); checked.len()];
    let mut out = Vec::with_capacity(new.len());
    for row in new {
        let encoded: Vec<Option<Box<[u8]>>> =
            checked.iter().map(|key| encode_key_row(&key.columns, row)).collect();
        let repeated = encoded
            .iter()
            .zip(&seen)
            .any(|(encoded, seen)| encoded.as_ref().is_some_and(|key| seen.contains(key)));
        let arrival = if repeated {
            Arrival::Dropped
        } else {
            let hit = encoded.iter().zip(&places).find_map(|(encoded, place)| {
                encoded.as_ref().and_then(|key| place.get(key).copied())
            });
            match hit {
                Some(_) if target.is_none() => Arrival::Dropped,
                Some(at) => Arrival::Held(at),
                None => Arrival::New,
            }
        };
        for (encoded, seen) in encoded.into_iter().zip(&mut seen) {
            if let Some(encoded) = encoded {
                seen.insert(encoded);
            }
        }
        out.push(arrival);
    }
    out
}

/// Every row of these chunks as its values.
fn rows_of(chunks: &[Chunk]) -> Result<Vec<Vec<Value>>> {
    let mut rows = Vec::with_capacity(chunks.iter().map(Chunk::len).sum());
    for chunk in chunks {
        for row in 0..chunk.len() {
            rows.push(
                (0..chunk.width()).map(|at| chunk.try_value_at(row, at)).collect::<Result<_>>()?,
            );
        }
    }
    Ok(rows)
}

/// Rows of these types as chunks a table can hold.
fn chunks_of(types: &[LogicalType], rows: &[Vec<Value>]) -> Result<Vec<Chunk>> {
    let mut chunks = Vec::with_capacity(rows.len().div_ceil(VECTOR_SIZE));
    for part in rows.chunks(VECTOR_SIZE) {
        let mut columns = Vec::with_capacity(types.len());
        for (at, ty) in types.iter().enumerate() {
            let values: Vec<Value> = part.iter().map(|row| row[at].clone()).collect();
            columns.push(Vector::from_values(ty.clone(), &values)?);
        }
        chunks.push(Chunk::with_rows(columns, part.len())?);
    }
    Ok(chunks)
}

impl InsertOperation<'_> {
    pub(crate) fn upsert(
        &mut self,
        source: &brew_logical_planner::Plan,
        conflict: Conflict,
        mut batch: InsertBatch,
    ) -> Result<InsertOutcome> {
        let shared = self.shared;
        let (query_context, seams, session) = self.place()?;
        let workers = shared.budget().pool.threads();
        let name = self.name;
        let sql = self.sql;
        let state = &mut *self.state;
        let (table, storage) = state.table_and_storage(name)?;
        let types = table.types();
        let fields = table.columns().to_vec();
        let keys = table.guards();
        let all: Vec<usize> = (0..fields.len()).collect();
        let mut stored = Vec::with_capacity(storage.rows().chunk_count());
        for at in 0..storage.rows().chunk_count() {
            stored.push(storage.rows().read(at, &all)?);
        }
        let mut held = rows_of(&stored)?;
        let new = rows_of(&batch.chunks)?;
        let arrivals = arrivals(&keys, conflict.key, &held, &new);
        let mut added = Vec::new();
        let mut clashes = Vec::new();
        for (row, arrival) in new.into_iter().zip(&arrivals) {
            match arrival {
                Arrival::New => added.push(row),
                Arrival::Held(at) => clashes.push((*at, row)),
                Arrival::Dropped => {}
            }
        }
        let mut updated = Vec::new();
        let mut may_wait = !shared.config_snapshot().lock_timeout().is_zero()
            && retry_safe(source)
            && self.checks.as_ref().is_none_or(|checks| retry_safe(&checks.plan));
        match conflict.action {
            ConflictAction::Nothing => {}
            ConflictAction::Replace(columns) => {
                for (at, row) in clashes {
                    for &column in &columns {
                        held[at][column] = row[column].clone();
                    }
                    updated.push(at);
                }
            }
            ConflictAction::Update { columns, mut plan, generate } if !clashes.is_empty() => {
                may_wait &= retry_safe(&plan) && generate.as_deref().is_none_or(retry_safe);
                let matched: Vec<Vec<Value>> =
                    clashes.iter().map(|(at, _)| held[*at].clone()).collect();
                let incoming: Vec<Vec<Value>> =
                    clashes.iter().map(|(_, row)| row.clone()).collect();
                let excluded = QualifiedName::excluded();
                let loose =
                    fields.iter().map(|field| Field { not_null: false, ..field.clone() }).collect();
                let mut preview = shared.preview(state, name, chunks_of(&types, &matched)?)?;
                preview.create_table(excluded.clone(), loose)?;
                preview
                    .row_storage_mut(&excluded)?
                    .append_all(chunks_of(&types, &incoming)?, workers)?;
                let context = shared.optimizer(&preview)?;
                brew_logical_planner::optimizer::optimize_with(&mut plan, &context)?;
                let under =
                    Under::new(shared.budget(), context.facts(), seams, session, Rows::ForACaller);
                let values = rows_of(
                    &run(sql, &plan, &preview, &query_context.internal(), under)?.into_chunks(),
                )?;
                if values.len() != clashes.len()
                    || values.iter().any(|row| row.len() != columns.len() + 1)
                {
                    return Err(Error::internal("ON CONFLICT projection changed the row mapping"));
                }
                for ((at, _), row) in clashes.iter().zip(&values) {
                    if row.last().and_then(Value::as_bool) != Some(true) {
                        continue;
                    }
                    for (&column, value) in columns.iter().zip(row) {
                        held[*at][column] = value.clone();
                    }
                    updated.push(*at);
                }
                if let Some(mut generate) = generate.filter(|_| !updated.is_empty()) {
                    let changed: Vec<Vec<Value>> =
                        updated.iter().map(|&at| held[at].clone()).collect();
                    let rows = chunks_of(&types, &changed)?;
                    let preview = shared.preview(state, name, rows)?;
                    let context = shared.optimizer(&preview)?;
                    brew_logical_planner::optimizer::optimize_with(&mut generate, &context)?;
                    let under = Under::new(
                        shared.budget(),
                        context.facts(),
                        seams,
                        session,
                        Rows::ForACaller,
                    );
                    let rows = rows_of(
                        &run(sql, &generate, &preview, &query_context.internal(), under)?
                            .into_chunks(),
                    )?;
                    if rows.len() != updated.len()
                        || rows.iter().any(|row| row.len() != fields.len())
                    {
                        return Err(Error::internal(
                            "generated columns changed the ON CONFLICT row mapping",
                        ));
                    }
                    for (&at, row) in updated.iter().zip(rows) {
                        held[at] = row;
                    }
                }
            }
            ConflictAction::Update { .. } => {}
        }
        let count = updated.len() + added.len();
        let mut written: Vec<Vec<Value>> = updated.iter().map(|&at| held[at].clone()).collect();
        written.extend(added.iter().cloned());
        let rows = chunks_of(&types, &written)?;
        if updated.is_empty() {
            batch.select(rows)?;
            return InsertInput::Selected(batch).write(self, true);
        }
        let place = (query_context, seams, session);
        if let Some(checks) = self.checks.as_deref_mut() {
            shared.check(sql, state, place, name, checks, &rows)?;
        }
        foreign::missing(state, name, &rows)?;
        let scanned = held.len();
        let mut kept = chunks_of(&types, &held)?;
        kept.extend(chunks_of(&types, &added)?);
        foreign::lost(state, name, &kept)?;

        // The action emits rows in input order. Only the storage and log
        // mapping is sorted. Keep RETURNING and trigger rows in action order.
        updated.sort_unstable();
        let numbers = updated.iter().map(|&at| at as u64).collect::<Vec<_>>();
        let txn = &shared.conn.txn;
        let images = if txn.transacting() || txn.logs() {
            let changed =
                updated.iter().map(|&at| std::mem::take(&mut held[at])).collect::<Vec<_>>();
            chunks_of(&types, &changed)?
        } else {
            Vec::new()
        };
        txn.update(
            state,
            name,
            TableUpdate::All { rows: &numbers, scanned, kept, images: &images, appended: &added },
            may_wait,
            workers,
            |state| {
                if let Some(plan) = self.returning.take() {
                    self.projected = Some(shared.project_returning(
                        sql,
                        state,
                        place,
                        name,
                        rows.clone(),
                        plan,
                    )?);
                }
                query_context.cancel.check()
            },
        )?;
        Ok(InsertOutcome { count, written: rows })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(columns: &[usize]) -> Key {
        Key { columns: columns.to_vec(), primary: true }
    }

    fn rows(values: &[(i32, i32)]) -> Vec<Vec<Value>> {
        values.iter().map(|&(a, b)| vec![Value::Integer(a), Value::Integer(b)]).collect()
    }

    #[test]
    fn the_first_row_with_a_key_counts_and_a_later_one_is_dropped() {
        let held = rows(&[(1, 1), (2, 2)]);
        let new = rows(&[(1, 6), (1, 5), (3, 3), (3, 4), (2, 0)]);
        let got = arrivals(&[key(&[0])], Some(0), &held, &new);
        assert_eq!(
            got,
            [Arrival::Held(0), Arrival::Dropped, Arrival::New, Arrival::Dropped, Arrival::Held(1)]
        );
    }

    #[test]
    fn with_no_key_named_a_clash_on_any_key_drops_the_row() {
        let held = rows(&[(1, 1)]);
        let new = rows(&[(2, 1), (1, 2), (3, 3)]);
        let got = arrivals(&[key(&[0]), key(&[1])], None, &held, &new);
        assert_eq!(got, [Arrival::Dropped, Arrival::Dropped, Arrival::New]);
    }
}
