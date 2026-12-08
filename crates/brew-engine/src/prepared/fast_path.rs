//! Fast-path prepared execution: direct point/range/front reads and direct inserts.

use brew_logical_planner as logical;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use brew_logical_planner::bind::{Bound, Parameters, Placeholders, Write};
use brew_catalog::{Catalog, DEFAULT_CATALOG, DETACHED, Entry, QualifiedName};
use brew_common::{DeclaredType, Error, LogicalType, Memory, Origin, Result, Session, Value};
use brew_parser::statement::{SqlStatement, StatementKind};
use brew_logical_planner::{NodeRef, Plan};
use brew_vector::{Chunk, Vector};

use crate::journal::Journal;
use crate::result::QueryResult;
use crate::settings::Settings;

use crate::query::kept;
use crate::database::*;

impl Shared {
    /// Runs a prepared `INSERT` of a row or a few without binding it, or says it cannot and leaves
    /// everything as it was, for [`Shared::execute_ast`] to run.
    ///
    /// Everything that could make the plan's answer differ from putting the rows in is checked
    /// before anything is touched: a table with checks, foreign keys or a declared order, a column
    /// the row leaves out that has a default, a null for a `NOT NULL` column, a value that is not
    /// already its column's type or a widening of it, a transaction that is read only or aborted,
    /// and a database that is read only. Mirroring is left alone, because a row of parameters
    /// reads no Parquet file to mirror. The rest is what [`Database::append`] does with a row,
    /// then the commit. A key or a unique index is the table's own to check, which it does in the
    /// same words for this row as for the plan's, and it notes where the row's keys are as it
    /// goes, so a lookup by key after it finds the row without looking through the table again.
    ///
    /// Inside a transaction the row goes into the transaction's own catalog and log without the
    /// writer lock, as the plan's insert does there: a key some other transaction committed since
    /// the snapshot is refused, the row is noted for the commit, and a failure aborts the
    /// transaction. That is how a load in batches inside `BEGIN` and `COMMIT` arrives.
    pub(crate) fn insert_direct(
        &self,
        direct: &crate::prepared::Direct,
        given: crate::prepared::Given<'_>,
        sql: &str,
        query: &crate::query::Query<'_>,
    ) -> Option<Result<QueryResult>> {
        if !self.inner.writable {
            return None;
        }
        // An aborted or read only transaction is refused by the plan, in its words.
        let transacting = match self.open().as_ref() {
            Some(open) if open.aborted || open.read_only => return None,
            open => open.is_some(),
        };
        let writing = (!transacting).then(|| self.writing());
        let mut catalog = self.write();
        let (name, targets) = match direct.found.take(catalog.generation()) {
            Some(found) => found,
            None => direct_targets(&catalog, direct)?,
        };
        let journals = self.journals(&name);
        let table = catalog.table(&name).ok()?;
        // The values as they were given are the row when there is one row with one for each
        // column, in order, and each is already its column's type, and then the table reads them
        // where they are. Anything else is gathered into rows of their own, which copies every
        // value.
        let built: Vec<Vec<Value>>;
        let mut filled = Ok(());
        let rows: Vec<&[Value]> = match as_given(direct, given, &targets.at, table) {
            Some(values) => vec![values],
            None => {
                let mut typed = direct
                    .rows
                    .iter()
                    .map(|items| typed_row(items, given, &targets.at, table))
                    .collect::<Option<Vec<_>>>()?;
                // The defaults go in once every row is sure to go this way, so a statement that
                // goes to the plan after all has moved no sequence.
                filled = self.fill_defaults(&mut typed, &targets.fills, table, query);
                built = typed;
                built.iter().map(Vec::as_slice).collect()
            }
        };
        // The rows for the log, and for a transaction to note for its commit.
        let staged = (journals || transacting)
            .then(|| rows.iter().map(|row| row.to_vec()).collect::<Vec<_>>());
        let result = filled.and_then(|()| {
            kept(sql, 0, query, |_| {
                if transacting {
                    self.refuse_row_keys_since(&catalog, &name, &rows)?;
                }
                let table = catalog.table_appending(&name)?;
                // Several rows go in together, so a key the last one repeats leaves out the first.
                match rows.as_slice() {
                    [row] => table.append_row(row)?,
                    many => table
                        .append_rows(&many.iter().map(|row| row.to_vec()).collect::<Vec<_>>())?,
                }
                if journals && let Some(rows) = &staged {
                    self.stage_rows(&name, table.columns(), rows);
                }
                if transacting && let Some(rows) = staged {
                    let fields = table.columns();
                    self.wrote(table.oid(), |written, _| written.appended_values(fields, rows));
                }
                match &targets.returning {
                    Some(target) => self.returned(target, &rows),
                    None => QueryResult::changed(rows.len()),
                }
            })
        });
        // A failure aborts an open transaction in `in_transaction`, which every prepared statement
        // runs under.
        if result.is_ok() {
            direct.found.keep(catalog.generation(), name, targets);
        }
        drop(catalog);
        let settled = writing.map_or(Ok(()), |writing| self.settle(writing));
        Some(result.and_then(|result| settled.map(|()| result)))
    }
}

impl Shared {
    /// What a `RETURNING` list of columns gives for `rows` as they went in, each one already of its
    /// column's type.
    pub(crate) fn returned(
        &self,
        target: &crate::prepared::Target,
        rows: &[&[Value]],
    ) -> Result<QueryResult> {
        let columns = target
            .columns
            .iter()
            .zip(target.types.iter())
            .map(|(&at, ty)| {
                let values = rows.iter().map(|row| row[at].clone()).collect::<Vec<_>>();
                Vector::from_values(ty.clone(), &values)
            })
            .collect::<Result<Vec<_>>>()?;
        let chunks = if rows.is_empty() { Vec::new() } else { vec![Chunk::new(columns)?] };
        let reservation = Memory::unlimited().reservation();
        let result = QueryResult::new(
            Arc::clone(&target.names),
            Arc::clone(&target.types),
            chunks,
            reservation,
        )
        .with_origins(&target.origins);
        Ok(if target.zoned { result.in_session(self.session()) } else { result })
    }
}

impl Shared {
    /// Puts the defaults that `fills` gives into each of `rows`. As in the plan, each row moves a
    /// sequence once, and the time is the start of the transaction.
    pub(crate) fn fill_defaults(
        &self,
        rows: &mut [Vec<Value>],
        fills: &[(usize, crate::prepared::Fill)],
        table: &brew_catalog::Table,
        query: &crate::query::Query<'_>,
    ) -> Result<()> {
        use crate::prepared::Fill;
        let fields = table.columns();
        let mut utc = None;
        let mut local = None;
        for row in rows {
            for (at, fill) in fills {
                let ty = &fields[*at].ty;
                row[*at] = match fill {
                    Fill::Value(value) => value.clone(),
                    Fill::Next(counter) => {
                        let next = Value::BigInt(counter.next()?);
                        if *ty == LogicalType::BigInt {
                            next
                        } else {
                            brew_functions::common::cast::cast_value(&next, ty, false)?
                        }
                    }
                    Fill::Now => {
                        let utc = *utc.get_or_insert_with(|| query.transaction_start());
                        if *ty == LogicalType::Timestamp {
                            Value::Timestamp(*local.get_or_insert_with(|| {
                                self.reading("TimeZone", |settings| settings.local_micros(utc))
                            }))
                        } else {
                            Value::TimestampTz(utc)
                        }
                    }
                };
            }
        }
        Ok(())
    }
}

impl Shared {
    /// Runs a prepared point read without binding it, or says it cannot and leaves it to
    /// [`Shared::execute_ast`], see [`crate::prepared::Lookup`].
    ///
    /// Inside a transaction it reads the transaction's own catalog, taking the snapshot if the
    /// transaction has not yet, so it sees what the transaction wrote and nothing committed since,
    /// as the plan does there. A read claims no row, so there is nothing else to note but the key
    /// a serializable transaction read, and an aborted transaction never gets here, see
    /// [`Shared::in_transaction`]. A read takes the catalog's read lock and nothing else, as
    /// [`Shared::query`] does.
    pub(crate) fn lookup(
        &self,
        lookup: &crate::prepared::Lookup,
        given: crate::prepared::Given<'_>,
        sql: &str,
        query: &crate::query::Query<'_>,
    ) -> Option<Result<QueryResult>> {
        let values =
            lookup.equal.iter().map(|(_, item)| given.value(item)).collect::<Option<Vec<_>>>()?;
        let catalog = self.read();
        let target = match lookup.found.get(catalog.naming()) {
            Some(target) => target,
            None => {
                let target = Arc::new(lookup_target(&catalog, lookup)?);
                lookup.found.keep(catalog.naming(), Arc::clone(&target));
                target
            }
        };
        let table = catalog.table(&target.name).ok()?;
        if !keys_fit(table, &target.key, &values) {
            return None;
        }
        let mut unanswered = false;
        let result = kept(sql, 0, query, |_| {
            let Some(point) = table.point(&target.key, &values, &target.columns)? else {
                unanswered = true;
                return Err(Error::internal("a point read the table cannot answer by its key"));
            };
            let chunks = match point {
                brew_catalog::Point::Absent => Vec::new(),
                brew_catalog::Point::Found(chunk) => vec![chunk],
            };
            let reservation = Memory::unlimited().reservation();
            let result = QueryResult::new(
                Arc::clone(&target.names),
                Arc::clone(&target.types),
                chunks,
                reservation,
            )
            .with_origins(&target.origins);
            // The session is built under a lock every statement shares, and only a zoned value
            // reads it.
            Ok(if target.zoned { result.in_session(self.session()) } else { result })
        });
        if !unanswered {
            query.reads().note_key(table, &target.key, &values);
        }
        (!unanswered).then_some(result)
    }
}

impl Shared {
    /// Runs a prepared short range read without binding it, or says it cannot and leaves it to
    /// [`Shared::execute_ast`], see [`crate::prepared::RangeRead`]. Inside a transaction too, as
    /// for [`Shared::lookup`].
    pub(crate) fn range_read(
        &self,
        range: &crate::prepared::RangeRead,
        given: crate::prepared::Given<'_>,
        sql: &str,
        query: &crate::query::Query<'_>,
    ) -> Option<Result<QueryResult>> {
        let [(_, bound)] = range.lookup.equal.as_slice() else { return None };
        let bound = given.value(bound)?;
        let limit = rows_given(&range.limit, given)?;
        if limit > crate::prepared::RANGE_ROWS {
            return None;
        }
        let descending = range
            .descending
            .unwrap_or_else(|| self.reading("default_order", Settings::default_descending));
        let catalog = self.read();
        let target = match range.lookup.found.get(catalog.naming()) {
            Some(target) => target,
            None => {
                let target = Arc::new(lookup_target(&catalog, &range.lookup)?);
                range.lookup.found.keep(catalog.naming(), Arc::clone(&target));
                target
            }
        };
        let table = catalog.table(&target.name).ok()?;
        let [key] = target.key.as_slice() else { return None };
        if !keys_fit(table, &target.key, std::slice::from_ref(&bound)) {
            return None;
        }
        let mut unanswered = false;
        let result = kept(sql, 0, query, |_| {
            let reach = (range.reach, &bound);
            let Some(chunks) = table.range(*key, reach, descending, limit, &target.columns)? else {
                unanswered = true;
                return Err(Error::internal("a range read the table cannot answer by its key"));
            };
            let reservation = Memory::unlimited().reservation();
            let result = QueryResult::new(
                Arc::clone(&target.names),
                Arc::clone(&target.types),
                chunks,
                reservation,
            )
            .with_origins(&target.origins);
            Ok(if target.zoned { result.in_session(self.session()) } else { result })
        });
        // A serializable transaction takes a short range for a read of the whole table.
        if !unanswered {
            query.reads().note_table(table.oid());
        }
        (!unanswered).then_some(result)
    }
}

impl Shared {
    /// Runs a prepared read of the rows over the front of a key or an index without binding it, or
    /// says it cannot and leaves it to [`Shared::execute_ast`], see
    /// [`crate::prepared::FrontRead`]. Inside a transaction too, as for [`Shared::lookup`].
    pub(crate) fn front_read(
        &self,
        front: &crate::prepared::FrontRead,
        given: crate::prepared::Given<'_>,
        sql: &str,
        query: &crate::query::Query<'_>,
    ) -> Option<Result<QueryResult>> {
        use crate::prepared::RANGE_ROWS;
        let values = front
            .lookup
            .equal
            .iter()
            .map(|(_, item)| given.value(item))
            .collect::<Option<Vec<_>>>()?;
        // With no `LIMIT` one row past the most read this way says there are too many.
        let (limit, most) = match &front.limit {
            Some(limit) => (rows_given(limit, given)?, RANGE_ROWS),
            None => (RANGE_ROWS + 1, RANGE_ROWS),
        };
        if front.limit.is_some() && limit > RANGE_ROWS {
            return None;
        }
        let descending = front
            .order
            .map(|order| order.unwrap_or_else(|| self.inner.settings.default_descending()));
        let catalog = self.read();
        let target = match front.lookup.found.get(catalog.naming()) {
            Some(target) => target,
            None => {
                let target = Arc::new(lookup_target(&catalog, &front.lookup)?);
                front.lookup.found.keep(catalog.naming(), Arc::clone(&target));
                target
            }
        };
        let table = catalog.table(&target.name).ok()?;
        let equal = front.equal;
        // A value that the normalized form of its column does not hold as the column does, such
        // as a `char(n)` with trailing spaces, is left to the plan, as for a point read.
        if !keys_fit(table, &target.key, &values) {
            return None;
        }
        let next = target.key.get(equal).copied();
        let bound = front.reach.and_then(|reach| Some((next?, reach, values.get(equal)?)));
        let order = descending.and_then(|descending| Some((next?, descending)));
        let mut unanswered = false;
        let result = kept(sql, 0, query, |_| {
            let fronted = (&target.key[..equal], &values[..equal]);
            let read = table.prefix(fronted, bound, order, (limit, most), &target.columns)?;
            let Some(chunks) =
                read.filter(|chunks| chunks.iter().map(Chunk::len).sum::<usize>() <= RANGE_ROWS)
            else {
                unanswered = true;
                return Err(Error::internal("a range read the table cannot answer by an index"));
            };
            let reservation = Memory::unlimited().reservation();
            let result = QueryResult::new(
                Arc::clone(&target.names),
                Arc::clone(&target.types),
                chunks,
                reservation,
            )
            .with_origins(&target.origins);
            Ok(if target.zoned { result.in_session(self.session()) } else { result })
        });
        // A serializable transaction takes a read over the front of a key for a read of the whole
        // table, as it does a short range.
        if !unanswered {
            query.reads().note_table(table.oid());
        }
        (!unanswered).then_some(result)
    }
}

impl Shared {
    /// The point plan a prepared statement of one of the shapes [`crate::prepared`] takes the short
    /// way with runs as against the catalog as it is now, for [`crate::Prepared::explain`], or
    /// `None` when it would go through the plan.
    ///
    /// What depends on the values is left out: a value that is not of its column's type, or a write
    /// that would not fit its column, goes through the plan whatever this says.
    pub(crate) fn point_plan(&self, shape: crate::prepared::Shape<'_>) -> Option<String> {
        use crate::prepared::Shape;
        // Inside a transaction everything skips the plan, but a write not in one that is read
        // only. Nothing does in one that is aborted.
        let refused = match self.open().as_ref() {
            Some(open) => match shape {
                Shape::Lookup(_) | Shape::Range(_) | Shape::Front(_) => open.aborted,
                Shape::Insert(_) | Shape::Write(_) | Shape::Upsert(_) => {
                    open.aborted || open.read_only
                }
            },
            None => false,
        };
        if refused {
            return None;
        }
        let catalog = self.read();
        let named = |name: &QualifiedName, key: &[usize]| {
            let fields = catalog.table(name).ok()?.columns();
            let key: Vec<&str> = key.iter().map(|&at| fields[at].name.as_str()).collect();
            Some(format!("{}({})", name.table, key.join(", ")))
        };
        match shape {
            Shape::Insert(direct) => {
                if !self.inner.writable {
                    return None;
                }
                let (name, _) = direct_targets(&catalog, direct)?;
                let plan = if direct.rows.len() == 1 { "InsertOne" } else { "InsertRows" };
                Some(format!("{plan} {}", name.table))
            }
            Shape::Lookup(lookup) => {
                let target = lookup_target(&catalog, lookup)?;
                if !catalog.table(&target.name).ok()?.finds_by(&target.key) {
                    return None;
                }
                Some(format!("POINT Lookup {}", named(&target.name, &target.key)?))
            }
            Shape::Write(write) if write.delete => {
                let target = point_write_target(&catalog, write)?;
                let table = catalog.table(&target.name).ok()?;
                if !self.inner.writable
                    || !table.finds_by(&target.key)
                    || catalog.referenced(&target.name)
                {
                    return None;
                }
                Some(format!("DeleteOne {}", named(&target.name, &target.key)?))
            }
            Shape::Write(write) => {
                let target = point_write_target(&catalog, write)?;
                let table = catalog.table(&target.name).ok()?;
                if !self.inner.writable
                    || !table.finds_by(&target.key)
                    || !writes_in_place(&catalog, &target)
                {
                    return None;
                }
                let fields = table.columns();
                let sets: Vec<&str> =
                    target.sets.iter().map(|&at| fields[at].name.as_str()).collect();
                let key = named(&target.name, &target.key)?;
                // Every value added to what the column held, section 13.4's additive update.
                let delta =
                    write.sets.iter().all(|(_, set)| matches!(set, crate::prepared::Set::Add(..)));
                let plan = if delta { "DeltaOne" } else { "UpdateOne" };
                Some(format!("{plan} {key} SET {}", sets.join(", ")))
            }
            Shape::Range(range) => {
                let target = lookup_target(&catalog, &range.lookup)?;
                let [key] = target.key.as_slice() else { return None };
                if !catalog.table(&target.name).ok()?.ranges_by(*key) {
                    return None;
                }
                Some(format!("Range {}", named(&target.name, &target.key)?))
            }
            Shape::Front(front) => {
                let target = lookup_target(&catalog, &front.lookup)?;
                let (front, next) = target.key.split_at(front.equal);
                if !catalog.table(&target.name).ok()?.reads_front(front, next.first().copied()) {
                    return None;
                }
                Some(format!("Range {}", named(&target.name, &target.key)?))
            }
            Shape::Upsert(upsert) => {
                if !self.inner.writable {
                    return None;
                }
                let (name, _, key) = upsert_target(&catalog, upsert)?;
                Some(format!("Upsert {}", named(&name, &key)?))
            }
        }
    }
}

impl Shared {
    /// Runs a prepared upsert of one row without binding it, or says it cannot and leaves
    /// everything as it was, for [`Shared::execute_ast`] to run, see [`crate::prepared::Upsert`].
    ///
    /// The table has to be one a [`crate::prepared::Direct`] row goes straight into, with one key
    /// and no unique index beside it, which is the key the statement names if it names one, and no
    /// foreign key pointing at it. The row is worked out as an insert's is and its key looked up.
    /// A row the table does not hold goes in as [`Shared::insert_direct`] puts it in. A held row is
    /// left alone for `DO NOTHING` and `OR IGNORE`, and otherwise takes its new values where it is,
    /// as [`Shared::write_point`] writes it, as long as none of them is in the key. A value that is
    /// not already its column's type or a widening of it, a sum that does not fit, or a null
    /// anywhere the table refuses one goes the long way, so the plan says what it says about them.
    ///
    /// Inside a transaction the row is the transaction's own, as for [`Shared::write_point`], and
    /// noted as an insert or an update for the commit to rebase. A held row is claimed first
    /// whenever a transaction is open anywhere, and one somebody else holds goes the long way. So
    /// does a new key another transaction committed since the snapshot, which the plan's upsert
    /// does not see and its commit refuses.
    pub(crate) fn upsert_point(
        &self,
        upsert: &crate::prepared::Upsert,
        given: crate::prepared::Given<'_>,
        sql: &str,
        query: &crate::query::Query<'_>,
    ) -> Option<Result<QueryResult>> {
        use crate::prepared::{Action, Change, Source};
        if !self.inner.writable {
            return None;
        }
        // An aborted or read only transaction is refused by the plan, in its words.
        let transacting = match self.open().as_ref() {
            Some(open) if open.aborted || open.read_only => return None,
            open => open.is_some(),
        };
        let writing = (!transacting).then(|| self.writing());
        let mut catalog = self.write();
        let (name, targets, key) = upsert_target(&catalog, upsert)?;
        let table = catalog.table(&name).ok()?;
        let fields = table.columns();
        let [items] = upsert.insert.rows.as_slice() else { return None };
        let row = typed_row(items, given, &targets, table)?;
        if row.iter().zip(fields).any(|(value, field)| value.is_null() && field.not_null) {
            return None;
        }
        let values: Vec<Value> = key.iter().map(|&at| row[at].clone()).collect();
        let all: Vec<usize> = (0..fields.len()).collect();
        let spotted = table.spot(&key, &values, &all).ok()??;
        query.reads().note_key(table, &key, &values);
        let Some((spot, held)) = spotted else {
            // Nobody holds the key, so the row goes in.
            let staged = self.journals(&name).then(|| vec![row.clone()]);
            if transacting {
                self.refuse_row_keys_since(&catalog, &name, &[row.as_slice()]).ok()?;
            }
            let result = kept(sql, 0, query, |_| {
                let table = catalog.table_appending(&name)?;
                table.append_row(&row)?;
                if let Some(rows) = &staged {
                    self.stage_rows(&name, table.columns(), rows);
                }
                if transacting {
                    let fields = table.columns();
                    self.wrote(table.oid(), |written, _| {
                        written.appended_values(fields, vec![row])
                    });
                }
                QueryResult::changed(1)
            });
            drop(catalog);
            let settled = writing.map_or(Ok(()), |writing| self.settle(writing));
            return Some(result.and_then(|result| settled.map(|()| result)));
        };
        let column = |written: &str| {
            upsert.insert.compare.find(fields.iter().map(|field| field.name.as_str()), written)
        };
        // A value of the column at `at`, as the plan's cast to it would leave it.
        let typed = |value: Value, at: usize| {
            let ty = &fields[at].ty;
            if !fits_declared(&value, table.declared_type(at)) {
                None
            } else if value.is_null() || value.is_of(ty) {
                Some(value)
            } else if widens(&value.logical_type(), ty) {
                brew_functions::common::cast::cast_value(&value, ty, false).ok()
            } else {
                None
            }
        };
        let mut sets = Vec::new();
        let mut written = Vec::new();
        match &upsert.action {
            Action::Nothing => {
                drop(catalog);
                drop(writing);
                return Some(kept(sql, 0, query, |_| QueryResult::changed(0)));
            }
            Action::Replace => {
                for &at in &targets {
                    if key.contains(&at) {
                        // The key the row was found by, which the new row has to hold as it is.
                        let was = held.column(at).ok()?.try_value_at(0).ok()?;
                        if was != row[at] {
                            return None;
                        }
                        continue;
                    }
                    sets.push(at);
                    written.push(row[at].clone());
                }
            }
            Action::Update(changes) => {
                for (named, change) in changes {
                    let at = column(named)?;
                    let source = |source: &Source| match source {
                        Source::Given(item) => given.value(item),
                        Source::Excluded(named) => Some(row[column(named)?].clone()),
                    };
                    let value = match change {
                        Change::To(from) => typed(source(from)?, at)?,
                        Change::Add(by, minus) => {
                            let was = held.column(at).ok()?.try_value_at(0).ok()?;
                            shifted(&was, &source(by)?, *minus, &fields[at].ty)?
                        }
                    };
                    sets.push(at);
                    written.push(value);
                }
            }
        }
        if sets.iter().any(|at| key.contains(at))
            || sets.iter().zip(&written).any(|(&at, value)| value.is_null() && fields[at].not_null)
        {
            return None;
        }
        let watched = transacting || self.registry().watched();
        let claim = if watched {
            self.claim(table, false, (&[spot.number], table.rows().len()), None).ok()?
        } else {
            None
        };
        let oid = table.oid();
        let mut columns = held.loosened().into_columns();
        for (&at, value) in sets.iter().zip(&written) {
            let ty = fields[at].ty.clone();
            columns[at] = Vector::from_values(ty, std::slice::from_ref(value)).ok()?;
        }
        let image = Chunk::with_rows(columns, 1).ok()?;
        let logs = self.journal().as_ref().is_some_and(Journal::logs);
        let staged = logs.then(|| {
            let journal = self.journal();
            journal.as_ref()?.encode_update(
                &name.schema,
                &name.table,
                fields,
                &[spot.number],
                std::slice::from_ref(&image),
            )
        });
        let mut unanswered = false;
        let result = kept(sql, 0, query, |_| {
            if !catalog.put_row(&name, spot, &sets, &written, &image)? {
                unanswered = true;
                return Err(Error::internal("an upsert the row cannot take where it is"));
            }
            if let Some(marks) = claim {
                self.claimed(oid, marks);
            }
            self.wrote(oid, |written, _| {
                written.updated(&[spot.number], std::slice::from_ref(&image));
            });
            if let Some(record) = staged
                && let Some(journal) = self.journal().as_mut()
            {
                journal.stage(record);
            }
            QueryResult::changed(1)
        });
        if unanswered {
            return None;
        }
        drop(catalog);
        let settled = writing.map_or(Ok(()), |writing| self.settle(writing));
        Some(result.and_then(|result| settled.map(|()| result)))
    }
}

impl Shared {
    /// Runs a prepared write by key without binding it, or says it cannot and leaves everything as
    /// it was, for [`Shared::execute_ast`] to run, see [`crate::prepared::PointWrite`].
    ///
    /// Everything that could make the plan's answer differ is checked before anything is touched:
    /// a table with checks, a declared order or a foreign key either way, a column the `SET` names
    /// in a key or a unique index, a value that is not already its column's type or a widening of
    /// it, a sum that does not fit its column, and a null for a `NOT NULL` column. The row is read
    /// by its key, written where it is, logged the way the plan's update of it would be, and
    /// committed.
    ///
    /// Inside a transaction the row is the one in the transaction's own catalog, written without
    /// the writer lock and noted for the commit, as the plan's update does there. Whenever a
    /// transaction is open anywhere the row is claimed first, against what the other transactions
    /// claimed and what was committed since this one's snapshot. A row somebody else holds goes
    /// the long way, which fails it in the pin's words or waits for the holder under
    /// `lock_timeout`. A page a snapshot still shares is copied before it is written, so nobody
    /// else sees the write before it commits.
    pub(crate) fn write_point(
        &self,
        write: &crate::prepared::PointWrite,
        given: crate::prepared::Given<'_>,
        sql: &str,
        query: &crate::query::Query<'_>,
    ) -> Option<Result<QueryResult>> {
        use crate::prepared::Set;
        if !self.inner.writable {
            return None;
        }
        let keys = write
            .lookup
            .equal
            .iter()
            .map(|(_, item)| given.value(item))
            .collect::<Option<Vec<_>>>()?;
        // An aborted or read only transaction is refused by the plan, in its words.
        let transacting = match self.open().as_ref() {
            Some(open) if open.aborted || open.read_only => return None,
            open => open.is_some(),
        };
        let writing = (!transacting).then(|| self.writing());
        let mut catalog = self.write();
        let target = match write.lookup.found.get(catalog.naming()) {
            Some(target) => target,
            None => {
                let target = Arc::new(point_write_target(&catalog, write)?);
                write.lookup.found.keep(catalog.naming(), Arc::clone(&target));
                target
            }
        };
        let name = &target.name;
        let sets = target.sets.as_slice();
        let table = catalog.table(name).ok()?;
        if !writes_in_place(&catalog, &target) || !keys_fit(table, &target.key, &keys) {
            return None;
        }
        let spotted = table.spot(&target.key, &keys, &target.columns).ok()??;
        query.reads().note_key(table, &target.key, &keys);
        let Some((spot, row)) = spotted else {
            // No row holds the key, so nothing changes and there is nothing to commit.
            drop(catalog);
            drop(writing);
            return Some(kept(sql, 0, query, |_| QueryResult::changed(0)));
        };
        let watched = transacting || self.registry().watched();
        let claim = if watched {
            // Only added to, which another writer adding to the row does not meet, unless waiting
            // is off and every write of a row is to fail as the pin's does.
            let delta = write.sets.iter().all(|(_, set)| matches!(set, Set::Add(..)))
                && !self.inner.settings.lock_timeout().is_zero();
            let at = (&[spot.number][..], table.rows().len());
            self.claim(table, false, at, Some((sets, delta))).ok()?
        } else {
            None
        };
        let oid = table.oid();
        let fields = table.columns();
        let mut values = Vec::with_capacity(sets.len());
        for ((_, set), &column) in write.sets.iter().zip(sets) {
            let ty = &fields[column].ty;
            let value = match set {
                Set::To(item) => {
                    let value = given.value(item)?;
                    if !fits_declared(&value, table.declared_type(column)) {
                        return None;
                    } else if value.is_null() || value.is_of(ty) {
                        value
                    } else if widens(&value.logical_type(), ty) {
                        brew_functions::common::cast::cast_value(&value, ty, false).ok()?
                    } else {
                        return None;
                    }
                }
                Set::Add(item, minus) => {
                    let was = row.column(column).ok()?.try_value_at(0).ok()?;
                    shifted(&was, &given.value(item)?, *minus, ty)?
                }
            };
            if value.is_null() && fields[column].not_null {
                return None;
            }
            values.push(value);
        }
        let mut columns = row.loosened().into_columns();
        for (&column, value) in sets.iter().zip(&values) {
            let ty = fields[column].ty.clone();
            columns[column] = Vector::from_values(ty, std::slice::from_ref(value)).ok()?;
        }
        let row = Chunk::with_rows(columns, 1).ok()?;
        let logs = self.journal().as_ref().is_some_and(Journal::logs);
        let staged = logs.then(|| {
            let journal = self.journal();
            let number = [spot.number];
            journal.as_ref()?.encode_update(
                &name.schema,
                &name.table,
                fields,
                &number,
                std::slice::from_ref(&row),
            )
        });
        let mut unanswered = false;
        let result = kept(sql, 0, query, |_| {
            if !catalog.put_row(name, spot, sets, &values, &row)? {
                unanswered = true;
                return Err(Error::internal("a write by key the row cannot take where it is"));
            }
            if let Some(marks) = claim {
                self.claimed(oid, marks);
            }
            self.wrote(oid, |written, _| {
                written.updated(&[spot.number], std::slice::from_ref(&row));
            });
            if let Some(record) = staged
                && let Some(journal) = self.journal().as_mut()
            {
                journal.stage(record);
            }
            QueryResult::changed(1)
        });
        if unanswered {
            return None;
        }
        drop(catalog);
        let settled = writing.map_or(Ok(()), |writing| self.settle(writing));
        Some(result.and_then(|result| settled.map(|()| result)))
    }
}

impl Shared {
    /// Runs a prepared delete by key without binding it, or says it cannot and leaves everything
    /// as it was, for [`Shared::execute_ast`] to run, see [`crate::prepared::PointWrite`].
    ///
    /// The row is found by its key and taken out where it is, see
    /// [`brew_catalog::Table::remove_rows`], rather than by a scan of every row that flags the one,
    /// and logged and committed the way the plan's delete of it would be. A table some foreign key
    /// points into goes the long way, because the plan checks that no row is left without its
    /// parent. Inside a transaction the row is the one in the transaction's own catalog and is
    /// claimed first, as for [`Shared::write_point`].
    pub(crate) fn delete_point(
        &self,
        write: &crate::prepared::PointWrite,
        given: crate::prepared::Given<'_>,
        sql: &str,
        query: &crate::query::Query<'_>,
    ) -> Option<Result<QueryResult>> {
        if !self.inner.writable {
            return None;
        }
        let keys = write
            .lookup
            .equal
            .iter()
            .map(|(_, item)| given.value(item))
            .collect::<Option<Vec<_>>>()?;
        let transacting = match self.open().as_ref() {
            Some(open) if open.aborted || open.read_only => return None,
            open => open.is_some(),
        };
        let writing = (!transacting).then(|| self.writing());
        let mut catalog = self.write();
        let target = match write.lookup.found.get(catalog.naming()) {
            Some(target) => target,
            None => {
                let target = Arc::new(point_write_target(&catalog, write)?);
                write.lookup.found.keep(catalog.naming(), Arc::clone(&target));
                target
            }
        };
        let name = &target.name;
        if catalog.referenced(name) {
            return None;
        }
        let table = catalog.table(name).ok()?;
        let spotted = table.spot(&target.key, &keys, &target.key).ok()??;
        query.reads().note_key(table, &target.key, &keys);
        let Some((spot, _)) = spotted else {
            drop(catalog);
            drop(writing);
            return Some(kept(sql, 0, query, |_| QueryResult::changed(0)));
        };
        let number = [spot.number];
        let len = table.rows().len();
        let watched = transacting || self.registry().watched();
        let claim =
            if watched { self.claim(table, true, (&number, len), None).ok()? } else { None };
        let oid = table.oid();
        let logs = self.journal().as_ref().is_some_and(Journal::logs);
        let staged = logs.then(|| {
            let journal = self.journal();
            journal.as_ref()?.encode_delete(&name.schema, &name.table, &number)
        });
        let workers = self.inner.pool.threads();
        let result = kept(sql, 0, query, |_| {
            catalog.table_appending(name)?.remove_rows(&number, workers)?;
            if let Some(marks) = claim {
                self.claimed(oid, marks);
            }
            self.wrote(oid, |written, base| written.deleted(&number, len, base));
            if let Some(record) = staged
                && let Some(journal) = self.journal().as_mut()
            {
                journal.stage(record);
            }
            QueryResult::changed(1)
        });
        drop(catalog);
        let settled = writing.map_or(Ok(()), |writing| self.settle(writing));
        Some(result.and_then(|result| settled.map(|()| result)))
    }
}

impl Shared {
    /// The types `duckdb_prepared_statements()` gives a prepared statement's answer, or `None`
    /// where the pin gives none.
    ///
    /// The pin keeps the types only of a plan it can run again as it is, which was measured
    /// statement by statement. A write with no `RETURNING` answers a count whatever it reads. A
    /// statement that answers rows has no types when a parameter is left without one, when it
    /// reads a table, which a view over one or a subquery counts as and an `UPDATE` or a `DELETE`
    /// always does, or when it calls a function the pin settles once per transaction, such as
    /// `now()` or `current_schema()`.
    pub(crate) fn result_types(
        &self,
        stmts: &[Box<dyn SqlStatement>],
        names: &[String],
        session: &Session,
    ) -> Option<Vec<LogicalType>> {
        let [stmt] = stmts else { return None };
        if !matches!(
            stmt.kind(),
            StatementKind::Select
                | StatementKind::Insert
                | StatementKind::Update
                | StatementKind::Delete
        ) {
            return None;
        }
        let placeholders =
            Placeholders::new(names.iter().map(|name| (name.clone(), None)).collect());
        let parameters = Parameters::describing(placeholders.clone());
        let bound = self.bind_sql_statement(stmt.as_ref(), &self.read(), &parameters, session).ok()?;
        let reads = |plan: &Plan| {
            (0..plan.node_count())
                .filter_map(|at| NodeRef::try_from(at).ok())
                .any(|at| (plan.node(at)).is::<logical::Get>())
        };
        match &bound {
            Bound::Query(plan) if !reads(plan) => {}
            Bound::Insert(insert) if insert.returning.is_none() => {
                return Some(vec![LogicalType::BigInt]);
            }
            Bound::Insert(insert)
                if matches!(insert.write, Write::Append) && !reads(&insert.source) => {}
            _ => return None,
        }
        let described = placeholders.described();
        let resolved =
            names.iter().all(|name| described.resolved.iter().any(|(held, _)| held == name));
        if described.per_transaction || !resolved {
            return None;
        }
        Some(described.fields?.into_iter().map(|field| field.ty).collect())
    }
}

impl Shared {
    /// What `ast` takes and gives, found by binding it with each parameter in `names` as a
    /// placeholder of the type in `declared` at the same place, and never running it.
    ///
    /// Only a query, an `INSERT`, an `UPDATE` and a `DELETE` are bound. Any other statement takes no
    /// parameters that a client can give a type to, and answers no rows that a client must know
    /// about before it runs it.
    /// What a description of a statement depends on: the catalog, the database settings and the
    /// session. Two equal stamps describe a statement the same way.
    pub(crate) fn stamp(&self) -> (u64, u64, Session) {
        let generation = self.read().generation();
        (generation, self.inner.settings_revision.load(Ordering::Relaxed), self.session())
    }
}

/// The table a [`crate::prepared::Direct`] insert names and the column each of its items lands in,
/// or `None` when the table needs the plan: it is not a plain table of the default database, it
/// has a constraint, a default the row leaves out, or a column list that does not match.
/// The values a [`Shared::insert_direct`] was given, when they are its row as they are: given by
/// position, one for each column of `fields` in order, each landing on its own column, and each a
/// null its column takes or a value of its column's type.
/// The table a [`crate::prepared::Upsert`] writes, where its row's items land, and the columns of
/// the one key the table has, or `None` when the table is not one a short upsert can write: not
/// one a [`crate::prepared::Direct`] row goes into, more than one key or unique index, a key the
/// statement names that is not that one, a key the table cannot find a row by, a `DO UPDATE` of
/// a column of the key, or a foreign key of another table pointing at it.
pub(crate) fn upsert_target(
    catalog: &Catalog,
    upsert: &crate::prepared::Upsert,
) -> Option<(QualifiedName, Vec<usize>, Vec<usize>)> {
    let (name, targets) = direct_targets(catalog, &upsert.insert)?;
    if !targets.fills.is_empty() {
        return None;
    }
    let targets = targets.at;
    let table = catalog.table(&name).ok()?;
    let guards = table.guards();
    let [guard] = guards.as_slice() else { return None };
    if !upsert.key.is_empty() {
        let fields = table.columns();
        let mut named = upsert
            .key
            .iter()
            .map(|column| {
                upsert.insert.compare.find(fields.iter().map(|field| field.name.as_str()), column)
            })
            .collect::<Option<Vec<_>>>()?;
        named.sort_unstable();
        named.dedup();
        let mut held = guard.columns.clone();
        held.sort_unstable();
        if named != held {
            return None;
        }
    }
    // A name the table does not have is the binder's to refuse, whether or not a row is held.
    if let crate::prepared::Action::Update(changes) = &upsert.action {
        let fields = table.columns();
        let known = |column: &str| {
            upsert
                .insert
                .compare
                .find(fields.iter().map(|field| field.name.as_str()), column)
                .is_some()
        };
        let named = changes.iter().all(|(column, change)| {
            let (crate::prepared::Change::To(source) | crate::prepared::Change::Add(source, _)) =
                change;
            known(column)
                && match source {
                    crate::prepared::Source::Excluded(read) => known(read),
                    crate::prepared::Source::Given(_) => true,
                }
        });
        if !named {
            return None;
        }
    }
    let pointed = catalog.tables().any(|held| held.foreign().iter().any(|key| key.table == name));
    // A `DO UPDATE` of a column of the key moves the row to another key, which is the plan's.
    let rekeys = match &upsert.action {
        crate::prepared::Action::Update(changes) => changes.iter().any(|(column, _)| {
            guard
                .columns
                .iter()
                .any(|&at| upsert.insert.compare.same(&table.columns()[at].name, column))
        }),
        _ => false,
    };
    if pointed || rekeys || !table.finds_by(&guard.columns) {
        return None;
    }
    Some((name, targets, guard.columns.clone()))
}

/// A row of `items` in the table's order, each value already its column's type, or `None` when a
/// value is missing, would need more than a widening, or is a null a column refuses.
pub(crate) fn typed_row(
    items: &[crate::prepared::Item],
    given: crate::prepared::Given<'_>,
    targets: &[usize],
    table: &brew_catalog::Table,
) -> Option<Vec<Value>> {
    let fields = table.columns();
    let mut row = vec![Value::Null; fields.len()];
    for (item, &at) in items.iter().zip(targets) {
        let value = given.value(item)?;
        let ty = &fields[at].ty;
        let value = if !fits_declared(&value, table.declared_type(at)) {
            return None;
        } else if value.is_null() {
            Value::Null
        } else if value.is_of(ty) {
            value
        } else if widens(&value.logical_type(), ty) {
            brew_functions::common::cast::cast_value(&value, ty, false).ok()?
        } else {
            return None;
        };
        if value.is_null() && fields[at].not_null {
            return None;
        }
        row[at] = value;
    }
    Some(row)
}

pub(crate) fn as_given<'a>(
    direct: &crate::prepared::Direct,
    given: crate::prepared::Given<'a>,
    targets: &[usize],
    table: &brew_catalog::Table,
) -> Option<&'a [Value]> {
    let fields = table.columns();
    use crate::prepared::{Given, Item};
    let Given::Positional(values) = given else { return None };
    let [items] = direct.rows.as_slice() else { return None };
    let fits = values.len() == fields.len()
        && items.len() == fields.len()
        && items.iter().zip(targets).enumerate().all(|(column, (item, &at))| {
            at == column && matches!(item, Item::Parameter(_, Some(place)) if *place == column)
        })
        && values.iter().zip(fields).enumerate().all(|(at, (value, field))| {
            let typed = if value.is_null() { !field.not_null } else { value.is_of(&field.ty) };
            typed && fits_declared(value, table.declared_type(at))
        });
    fits.then_some(values)
}

/// Whether a string goes into a column of this PostgreSQL type with no change. A `name` holds at
/// most 63 bytes, and a `varchar(n)` or a `char(n)` at most n characters. A `char(n)` value is
/// kept with no trailing spaces. A value that the length rule of its type cuts, refuses or changes
/// is left to the plan, which applies the rule. A string of n bytes or less has n characters or
/// less, so the check counts no characters. A string for a column of another declared type is left
/// to the plan too.
pub(crate) fn fits_declared(value: &Value, declared: Option<DeclaredType>) -> bool {
    const NAME: u32 = 19;
    const BPCHAR: u32 = 1042;
    const VARCHAR: u32 = 1043;
    const TEXT: u32 = 25;
    let (Value::Varchar(text), Some(declared)) = (value, declared) else { return true };
    let max = match declared.oid {
        NAME => 63,
        VARCHAR | BPCHAR if declared.typmod >= 4 => (declared.typmod - 4) as usize,
        TEXT | VARCHAR | BPCHAR => return true,
        _ => return false,
    };
    text.len() <= max && !(declared.oid == BPCHAR && text.ends_with(' '))
}

/// Whether the key values of a point read or a point write fit the key columns as
/// [`fits_declared`] has it.
pub(crate) fn keys_fit(table: &brew_catalog::Table, key: &[usize], values: &[Value]) -> bool {
    key.iter().zip(values).all(|(&at, value)| fits_declared(value, table.declared_type(at)))
}

/// The table a [`crate::prepared::Direct`] insert writes and where its items land, or `None` when
/// the table is not a plain one, a column is named twice or not at all, or a column the insert
/// leaves out has a default that [`fill_of`] does not know.
pub(crate) fn direct_targets(
    catalog: &Catalog,
    direct: &crate::prepared::Direct,
) -> Option<(QualifiedName, crate::prepared::Targets)> {
    let parts: Vec<&str> = direct.name.iter().map(String::as_str).collect();
    let name = catalog.resolve(&parts).ok()?;
    if !name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG)
        || catalog.entry(&name).ok()? != Entry::Table
    {
        return None;
    }
    let table = catalog.table(&name).ok()?;
    if !table.checks().is_empty()
        || !table.foreign().is_empty()
        || table.clustering().is_some()
        || table.has_generated()
    {
        return None;
    }
    let fields = table.columns();
    let targets: Vec<usize> = if direct.columns.is_empty() {
        (0..fields.len()).collect()
    } else {
        let mut targets = Vec::with_capacity(direct.columns.len());
        for column in &direct.columns {
            let at = direct.compare.find(fields.iter().map(|field| field.name.as_str()), column)?;
            if targets.contains(&at) {
                return None;
            }
            targets.push(at);
        }
        targets
    };
    if direct.rows.first().is_none_or(|row| targets.len() != row.len()) {
        return None;
    }
    // A value for a `GENERATED ALWAYS` column is refused, which the plan does.
    if targets.iter().any(|&at| table.identity(at) == Some(brew_catalog::Identity::Always)) {
        return None;
    }
    let mut fills = Vec::new();
    for at in (0..fields.len()).filter(|at| !targets.contains(at)) {
        if let Some(text) = table.default(at) {
            match fill_of(catalog, table, at, text)? {
                crate::prepared::Fill::Value(Value::Null) => {}
                fill => fills.push((at, fill)),
            }
        }
    }
    // The list reads the table the statement names, under the name or the alias it gave.
    let returning = match &direct.returning {
        Some(list) => {
            let target = lookup_target(catalog, list)?;
            if target.name != name {
                return None;
            }
            Some(Arc::new(target))
        }
        None => None,
    };
    Some((name, crate::prepared::Targets { at: targets, fills, returning }))
}

/// What the default `text` of column `at` puts in the column, when it is one of the defaults the
/// ORMs write: a constant, `nextval` of a sequence for a `serial` column, or the time of the
/// transaction. Anything else, or a value that would need more than a widening to fit the column,
/// gives `None` and the plan reads the default.
pub(crate) fn fill_of(
    catalog: &Catalog,
    table: &brew_catalog::Table,
    at: usize,
    text: &str,
) -> Option<crate::prepared::Fill> {
    use crate::prepared::Fill;
    const TIMESTAMP: u32 = 1114;
    const TIMESTAMPTZ: u32 = 1184;
    let field = &table.columns()[at];
    let text = text.trim();
    let lower = text.to_ascii_lowercase();
    if matches!(lower.as_str(), "now()" | "current_timestamp" | "transaction_timestamp()") {
        if !matches!(field.ty, LogicalType::Timestamp | LogicalType::TimestampTz) {
            return None;
        }
        // The plan does not round to a precision below microseconds yet, so neither does this.
        let declared = table.declared_type(at);
        if declared.is_some_and(|declared| {
            !matches!(declared.oid, TIMESTAMP | TIMESTAMPTZ) || (0..6).contains(&declared.typmod)
        }) {
            return None;
        }
        return Some(Fill::Now);
    }
    if let Some(sequence) = lower
        .strip_prefix("nextval('")
        .and_then(|rest| rest.strip_suffix("')").or_else(|| rest.strip_suffix("'::regclass)")))
    {
        let integer =
            matches!(field.ty, LogicalType::SmallInt | LogicalType::Integer | LogicalType::BigInt);
        if sequence.contains(['\'', '"']) || !integer {
            return None;
        }
        let parts: Vec<&str> = sequence.split('.').collect();
        let resolved = catalog.resolve_sequence(&parts).ok()?;
        return Some(Fill::Next(catalog.sequence(&resolved).ok()?.counter().clone()));
    }
    let value = match lower.as_str() {
        "null" => Value::Null,
        "true" => Value::Boolean(true),
        "false" => Value::Boolean(false),
        _ if text.starts_with('\'') => Value::Varchar(quoted_text(text)?),
        _ => {
            let digits = text.strip_prefix('-').unwrap_or(text);
            if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
                return None;
            }
            match text.parse::<i32>() {
                Ok(value) => Value::Integer(value),
                Err(_) => Value::BigInt(text.parse().ok()?),
            }
        }
    };
    if !fits_declared(&value, table.declared_type(at)) {
        return None;
    }
    let value = if value.is_null() {
        if field.not_null {
            return None;
        }
        value
    } else if value.is_of(&field.ty) {
        value
    } else if widens(&value.logical_type(), &field.ty) {
        brew_functions::common::cast::cast_value(&value, &field.ty, false).ok()?
    } else {
        return None;
    };
    Some(Fill::Value(value))
}

/// The text of a string written in single quotes, with a doubled quote standing for one, or `None`
/// when `text` is not only that.
pub(crate) fn quoted_text(text: &str) -> Option<String> {
    let inner = text.strip_prefix('\'')?.strip_suffix('\'')?;
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        if c == '\'' && chars.next() != Some('\'') {
            return None;
        }
        out.push(c);
    }
    Some(out)
}

/// The table a [`crate::prepared::Lookup`] reads, the key its `WHERE` names and the columns its
/// select list does, or `None` when a name does not resolve the simple way or the plan has to say
/// what it means: not a table, a qualifier that is not the table's, or a column the table does not
/// have once.
pub(crate) fn lookup_target(
    catalog: &Catalog,
    lookup: &crate::prepared::Lookup,
) -> Option<crate::prepared::Target> {
    use crate::prepared::Pick;
    let parts: Vec<&str> = lookup.name.iter().map(String::as_str).collect();
    let name = catalog.resolve(&parts).ok()?;
    if catalog.entry(&name).ok()? != Entry::Table {
        return None;
    }
    let table = catalog.table(&name).ok()?;
    let fields = table.columns();
    // A column is qualified by the alias when the table has one, and by its bare name otherwise.
    let qualifies = |qualifier: &[String]| match qualifier {
        [] => true,
        [one] => lookup.compare.same(one, lookup.alias.as_deref().unwrap_or(&name.table)),
        _ => false,
    };
    let column = |written: &[String]| {
        let (column, qualifier) = written.split_last()?;
        let at = lookup.compare.find(fields.iter().map(|field| field.name.as_str()), column)?;
        qualifies(qualifier).then_some(at)
    };
    let mut columns = Vec::new();
    let mut names = Vec::new();
    for pick in &lookup.picks {
        match pick {
            Pick::All(qualifier) => {
                if !qualifies(qualifier) {
                    return None;
                }
                columns.extend(0..fields.len());
                names.extend(fields.iter().map(|field| field.name.clone()));
            }
            Pick::Column(written, alias) => {
                let at = column(written)?;
                columns.push(at);
                names.push(alias.clone().unwrap_or_else(|| fields[at].name.clone()));
            }
        }
    }
    let key = lookup.equal.iter().map(|(written, _)| column(written)).collect::<Option<_>>()?;
    let types: Vec<LogicalType> = columns.iter().map(|&at| fields[at].ty.clone()).collect();
    let zoned = types.iter().any(|ty| !unzoned(ty));
    let oid = table.oid();
    let origins: Vec<Option<Origin>> = columns
        .iter()
        .map(|&at| {
            (oid != DETACHED).then(|| Origin::column(oid, at as u32, table.declared_type(at)))
        })
        .collect();
    Some(crate::prepared::Target {
        name,
        key,
        columns,
        names: names.into(),
        types: types.into(),
        origins: origins.into(),
        zoned,
        sets: Vec::new(),
    })
}

/// What a [`crate::prepared::PointWrite`] writes: its lookup's target, every column, with the
/// columns the `SET` names by place. `None` for a table of an attached database, whose writes the
/// log does not carry, and for a column the table does not have once.
pub(crate) fn point_write_target(
    catalog: &Catalog,
    write: &crate::prepared::PointWrite,
) -> Option<crate::prepared::Target> {
    let mut target = lookup_target(catalog, &write.lookup)?;
    if !target.name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG) {
        return None;
    }
    let table = catalog.table(&target.name).ok()?;
    let fields = table.columns();
    for (column, _) in &write.sets {
        let names = fields.iter().map(|field| field.name.as_str());
        let at = write.lookup.compare.find(names, column)?;
        // A `GENERATED ALWAYS` column is refused, which the plan does.
        if table.identity(at) == Some(brew_catalog::Identity::Always) {
            return None;
        }
        target.sets.push(at);
    }
    Some(target)
}

/// Whether a write by key to `target` can be made where the row is: the `SET` names no column of
/// a key or an index, and the table has no checks, no declared order and no foreign key
/// either way, each of which the plan has something to say about.
pub(crate) fn writes_in_place(catalog: &Catalog, target: &crate::prepared::Target) -> bool {
    let name = &target.name;
    let Ok(table) = catalog.table(name) else { return false };
    let touches = |columns: &[usize]| columns.iter().any(|column| target.sets.contains(column));
    !(table.guards().iter().any(|key| touches(&key.columns))
        || table.indexes().iter().any(|index| touches(&index.columns))
        || !table.checks().is_empty()
        || !table.foreign().is_empty()
        || table.clustering().is_some()
        || table.has_generated()
        || catalog.tables().any(|held| held.foreign().iter().any(|key| &key.table == name)))
}

/// The rows a `LIMIT` says, as a number written or a parameter given as an integer.
pub(crate) fn rows_given(
    limit: &crate::prepared::Limit,
    given: crate::prepared::Given<'_>,
) -> Option<usize> {
    use crate::prepared::Limit;
    match limit {
        Limit::Rows(rows) => Some(*rows),
        Limit::Given(item) => match given.value(item)? {
            Value::Integer(rows) => usize::try_from(rows).ok(),
            Value::BigInt(rows) => usize::try_from(rows).ok(),
            // A driver that binds every parameter as text, which the plan casts. Only plain digits
            // here, so a text the cast reads some other way still goes to the plan.
            Value::Varchar(text) if text.bytes().all(|byte| byte.is_ascii_digit()) => {
                text.parse().ok()
            }
            _ => None,
        },
    }
}

/// The integer or decimal `was` of a column of type `ty` plus `by`, or minus it, for an `UPDATE`
/// that sets a column to itself and a parameter or a whole number. `None` for anything but
/// integers and decimals the column holds as they are, or an answer that does not fit, which
/// leaves it to the plan and its words for the overflow.
pub(crate) fn shifted(was: &Value, by: &Value, minus: bool, ty: &LogicalType) -> Option<Value> {
    let wide = |value: &Value| match value {
        Value::Integer(value) => Some(i128::from(*value)),
        Value::BigInt(value) => Some(i128::from(*value)),
        _ => None,
    };
    if by.is_null() || was.is_null() {
        let added =
            matches!(ty, LogicalType::Integer | LogicalType::BigInt | LogicalType::Decimal { .. });
        return added.then_some(Value::Null);
    }
    if let LogicalType::Decimal { width, scale } = *ty {
        // Exactly, so only what needs no rounding into the column's scale, as the plan's sum
        // cast back to the column does.
        let Value::Decimal { unscaled: was, scale: held, .. } = *was else { return None };
        let by = match *by {
            Value::Decimal { unscaled, scale: given, .. } if given <= scale && held == scale => {
                unscaled.checked_mul(10_i128.checked_pow(u32::from(scale - given))?)?
            }
            Value::Integer(_) | Value::BigInt(_) if held == scale => {
                wide(by)?.checked_mul(10_i128.checked_pow(u32::from(scale))?)?
            }
            _ => return None,
        };
        let value = if minus { was.checked_sub(by)? } else { was.checked_add(by)? };
        let fits = value.checked_abs()? < 10_i128.checked_pow(u32::from(width))?;
        return fits.then_some(Value::Decimal { unscaled: value, width, scale });
    }
    let (was, by) = (wide(was)?, wide(by)?);
    let value = if minus { was - by } else { was + by };
    match ty {
        LogicalType::Integer => {
            i32::try_from(by).ok()?;
            Some(Value::Integer(i32::try_from(value).ok()?))
        }
        LogicalType::BigInt => Some(Value::BigInt(i64::try_from(value).ok()?)),
        _ => None,
    }
}

/// Whether a value of type `from` goes into a column of type `to` by one of the casts
/// [`Shared::insert_direct`] makes by itself: an integer into another integer or a `DOUBLE`, and a
/// `FLOAT` into a `DOUBLE`. An integer that does not fit a narrower one fails the cast, and then
/// the plan runs and refuses it in its own words.
pub(crate) fn widens(from: &LogicalType, to: &LogicalType) -> bool {
    (from.is_integer() && (to.is_integer() || matches!(to, LogicalType::Double)))
        || (matches!(from, LogicalType::Float) && matches!(to, LogicalType::Double))
}

/// Whether a column of type `ty` never holds a `TIMESTAMPTZ`, and so writes the same in every
/// session. Only the flat types are said to, which leaves a nested type to the session whatever it
/// holds.
pub(crate) fn unzoned(ty: &LogicalType) -> bool {
    use LogicalType as T;
    matches!(
        ty,
        T::Null
            | T::Boolean
            | T::TinyInt
            | T::SmallInt
            | T::Integer
            | T::BigInt
            | T::HugeInt
            | T::UTinyInt
            | T::USmallInt
            | T::UInteger
            | T::UBigInt
            | T::UHugeInt
            | T::Float
            | T::Double
            | T::Varchar
            | T::Blob
            | T::Uuid
            | T::Date
            | T::Time
            | T::TimeTz
            | T::Timestamp
            | T::TimestampS
            | T::TimestampMs
            | T::TimestampNs
            | T::TimeNs
    )
}
