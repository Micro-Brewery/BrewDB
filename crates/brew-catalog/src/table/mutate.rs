//! Thin constraint-checked write coordinators on [`Table`] delegating raw row mutation to
//! [`brew_storage::Rows`].

use std::sync::Arc;

use brew_common::{Error, Result, Value};
use brew_storage::MemoryTable;
use brew_storage::persisted::PersistedTable;
use brew_storage::rows_mutate::rows_to_chunks;
use brew_vector::Chunk;

use crate::keys::{Key, Seen};
use crate::points::{Points, Spot};

use super::{Rows, Table, next_revision};

impl Table {
    /// Writes `values` over the columns `targets` of the row at `spot`, which [`Self::spot`]
    /// found, `row` being every column of the row as it reads afterwards. Says whether it could,
    /// and when it could not the table is as it was and the caller takes the long way.
    ///
    /// What an `UPDATE` of one row by its key does, `13-the-point-path.md` section 13.4. Every row
    /// keeps its number and every key its row, so the frame and the placing stay. A column in a
    /// key is not written here, because the keys held for the next write would be wrong.
    ///
    /// # Errors
    ///
    /// If a column that refuses nulls would hold one, or the spot is not a row of the table.
    pub fn put_row(
        &mut self,
        spot: Spot,
        targets: &[usize],
        values: &[Value],
        row: &Chunk,
    ) -> Result<bool> {
        if self.keyed().iter().any(|column| targets.contains(column)) {
            return Ok(false);
        }
        self.refuse_nulls(row)?;
        self.rows.put_row_at(&self.columns, spot, targets, values, row)
    }

    /// Writes `rows`, every column of the table and a row for each of `numbers`, which rise, over
    /// the rows those numbers name, where they are, and says whether it could. When it could not,
    /// some of the rows may be written already, so the caller works on a copy.
    ///
    /// What a commit does with the rows its transaction updated when somebody else committed rows
    /// of the same table since, rather than read every row of the table to write them again. Every
    /// row keeps its number and every key its row, so the frame and the placing stay, and a row
    /// whose key is not the key already there is refused for the same reason [`Self::put_row`]
    /// does not write a column of a key.
    ///
    /// # Errors
    ///
    /// If a column that refuses nulls would hold one, a number is past the table, or there are not
    /// as many rows as numbers.
    ///
    /// # Panics
    ///
    /// Never: the keys it reads back are the ones it read just before.
    pub fn put_rows(&mut self, numbers: &[u64], rows: &[Chunk]) -> Result<bool> {
        if rows.iter().map(Chunk::len).sum::<usize>() != numbers.len() {
            return Err(Error::internal("rows written over with a row short or over"));
        }
        if numbers.is_empty() {
            return Ok(true);
        }
        for chunk in rows {
            self.refuse_nulls(chunk)?;
        }
        let keyed = self.keyed();
        self.rows.put_rows_unchecked(&self.columns, &keyed, numbers, rows)
    }

    /// Replaces an empty mutable table with its committed native snapshot.
    ///
    /// # Errors
    ///
    /// If rows are already present or the stored schema differs from this table.
    pub fn commit_native(&mut self, reader: Arc<dyn PersistedTable>) -> Result<()> {
        if !self.rows.is_empty() {
            return Err(Error::not_implemented(
                "streaming a native insert into a table that already has rows",
            ));
        }
        if reader.fields() != self.columns {
            return Err(Error::internal("a committed native snapshot changed its table schema"));
        }
        self.clustering = reader.clustering().cloned();
        self.rows = Rows::Native(reader);
        // The keys of an empty table, if a write had built them, which are not this table's now.
        self.seen = vec![None; self.guards().len()];
        Ok(())
    }

    /// Points this table at a snapshot of the rows it already holds.
    ///
    /// What a checkpoint does after it has written the file. The rows are not changing, only where
    /// they are read from, which is why this takes a table that has rows where
    /// [`Table::commit_native`] refuses one. The row count is checked rather than trusted, because
    /// a snapshot that lost rows would be a silent deletion and this is the last place to catch it.
    ///
    /// # Errors
    ///
    /// If the snapshot's schema or row count differs from this table's.
    pub fn rebind_native(&mut self, reader: Arc<dyn PersistedTable>) -> Result<()> {
        if reader.fields() != self.columns {
            return Err(Error::internal("a committed native snapshot changed its table schema"));
        }
        let clustering = reader.clustering().cloned();
        let rows = Rows::of_file(reader)?;
        if rows.len() != self.rows.len() {
            return Err(Error::internal("a committed native snapshot changed its row count"));
        }
        // The file is the record, so the declaration comes back from it rather than being kept
        // from before. If the checkpoint did not write what this table asked for, this is where
        // that shows up, as the declaration going away rather than as a claim nothing backs.
        self.clustering = clustering;
        self.rows = rows;
        Ok(())
    }

    /// The rows, to add to.
    ///
    /// This is the way past the constraint check, and the two `append` methods here are the way
    /// through it. A caller that already knows what it is holding, such as the loader that built
    /// the chunk out of a file the table was declared from, can take this one.
    ///
    /// A table read out of a committed file grows an append buffer here, and what comes back is
    /// that buffer rather than the whole table. Rows that were already in the file are not in it
    /// and are not meant to be: reading the table is [`Table::rows`], which puts the two together.
    ///
    /// # Panics
    ///
    /// Never. The branch that would is the committed file that has just been given a buffer.
    pub fn rows_mut(&mut self) -> &mut MemoryTable {
        self.rows.to_append().expect("a table that was just given somewhere to append to")
    }

    /// Adds a chunk, refusing a null in a column that said it would not have one.
    ///
    /// # Errors
    ///
    /// If the chunk does not match the table, or if a `NOT NULL` column is handed a null. DuckDB
    /// raises a constraint error there and so does this, with the same shape of message, because a
    /// program that catches one by its text is a program brew has to not surprise.
    pub fn append(&mut self, chunk: Chunk) -> Result<()> {
        self.refuse_nulls(&chunk)?;
        if !self.guards().is_empty() {
            return self.append_all(vec![chunk], 1);
        }
        self.rows.to_append()?.append(chunk)
    }

    /// Adds every chunk of a finished result, with the statistics taken on up to `workers` threads.
    ///
    /// Every chunk is checked before any of them is kept, so a null in the last chunk leaves the
    /// table as it was rather than holding the rows that came before it.
    ///
    /// # Errors
    ///
    /// The same as [`Self::append`].
    pub fn append_all(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<()> {
        for chunk in &chunks {
            self.refuse_nulls(chunk)?;
        }
        self.append_checked(chunks, workers, false)
    }

    /// [`Self::append_all`] for the rows a transaction added, going into the committed table when
    /// the commit finds rows committed by others since its snapshot. A key that is already there is
    /// refused in the words the pin fails a commit with.
    ///
    /// # Errors
    ///
    /// The same as [`Self::append`].
    pub fn append_committing(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<()> {
        for chunk in &chunks {
            self.refuse_nulls(chunk)?;
        }
        self.append_checked(chunks, workers, true)
    }

    fn append_checked(
        &mut self,
        chunks: Vec<Chunk>,
        workers: usize,
        committing: bool,
    ) -> Result<()> {
        self.append_checked_with(chunks, workers, committing, None)
    }

    /// [`Self::append_checked`], with the rows of `chunks` also given as `values` when the caller
    /// has them that way, which the table then takes rather than the chunks.
    fn append_checked_with(
        &mut self,
        chunks: Vec<Chunk>,
        workers: usize,
        committing: bool,
        values: Option<&[Vec<Value>]>,
    ) -> Result<()> {
        let seen = self.appended_keys(&chunks, committing)?;
        let appending = self.points.appending(&chunks)?;
        let before = self.rows.len() as u64;
        // Only the last part can change, a file's rows and its gone rows staying where they are.
        let from = self.rows.chunk_count().saturating_sub(1);
        let appended = self.rows.to_append().and_then(|rows| match values {
            Some(values) => rows.append_rows(values),
            None => rows.append_all(chunks, workers),
        });
        if let Err(error) = appended {
            self.points = Points::default();
            return Err(error);
        }
        self.points.appended(appending, &self.rows, before, from);
        self.hold_keys(seen);
        Ok(())
    }

    /// Swaps every row of the table for these, which is how an `UPDATE` or a `DELETE` lands.
    ///
    /// The rows are checked before the old ones are let go, so a refused null leaves the table as
    /// it was. The new rows live in memory whatever the table was before, and a table that had a
    /// file behind it is one the file no longer describes, which the next checkpoint writes again.
    ///
    /// # Errors
    ///
    /// The same as [`Self::append`].
    pub fn replace_all(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<()> {
        for chunk in &chunks {
            self.refuse_nulls(chunk)?;
        }
        let seen = self
            .guards()
            .iter()
            .map(|key| Seen::of(&chunks, &self.name, key, &self.columns, true))
            .collect::<Result<Vec<_>>>()?;
        let types = self.columns.iter().map(|field| field.ty.clone()).collect();
        let mut rows = MemoryTable::new(types);
        rows.append_all(chunks, workers)?;
        self.rows = Rows::Memory(rows);
        self.hold_keys(seen);
        self.frame = next_revision();
        Ok(())
    }

    /// [`Self::replace_all`] for rows that are the table's own in the same order, some of them with
    /// new values and perhaps some new ones after them, which is how an `UPDATE` lands. Every row
    /// keeps its number, so the frame does too.
    ///
    /// # Errors
    ///
    /// The same as [`Self::append`], and if there are fewer rows than the table has.
    pub fn update_all(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<()> {
        let count = chunks.iter().map(Chunk::len).sum::<usize>();
        if count < self.rows.len() {
            return Err(Error::internal("an update in place that lost rows"));
        }
        let frame = self.frame;
        self.replace_all(chunks, workers)?;
        self.frame = frame;
        Ok(())
    }

    /// Whether a `DELETE` can mark rows gone here rather than hand back the rows it keeps.
    ///
    /// A table with a file behind it and no rows beside it can, as long as nothing has to be
    /// checked about the rows that stay. A key is, because [`Self::replace_all`] gathers what the
    /// table holds afterwards for the next write to be checked against, and that is the read of
    /// every row this is here to save.
    #[must_use]
    pub fn takes_rows(&self) -> bool {
        let filed = match &self.rows {
            Rows::Native(_) => true,
            Rows::Masked(_, _, tail) => tail.is_empty(),
            Rows::Memory(_) | Rows::Grown(..) => false,
        };
        filed && self.guards().is_empty()
    }

    /// Takes rows out by their number in the table, which rise, without reading the others.
    ///
    /// The file stays where it is and the rows are marked gone beside it, see [`Rows::Masked`].
    /// Every row after the first one taken moves down, so the frame is new, as it is for
    /// [`Self::replace_all`].
    ///
    /// # Errors
    ///
    /// If the table cannot take rows this way, see [`Self::takes_rows`], or a number is past it.
    pub fn take_rows(&mut self, numbers: &[u64]) -> Result<()> {
        if !self.takes_rows() {
            return Err(Error::internal("rows taken out of a table that keeps them in memory"));
        }
        self.rows.take_masked(numbers)?;
        self.frame = next_revision();
        Ok(())
    }

    /// Takes the rows `numbers` names out, which rise, whatever holds the table. Every row after
    /// the first one taken moves down, so the frame is new.
    ///
    /// A file's rows are marked gone beside it, see [`Rows::Masked`], and rows in memory are taken
    /// out where they are, see [`MemoryTable::take`], so a delete of a few rows costs those rows and
    /// not a read of the table. The keys of the rows taken come out of the key sets the same way,
    /// see `Seen::forget`, and where the keys are stays built, see `Points::taken`. That is a delete
    /// by key in a table of ten million rows, which used to build all ten million again. A delete of more than a quarter of the rows reads the ones that
    /// stay and puts them back with [`Self::replace_all`], which gives back what the others held,
    /// and so does the table in memory once a quarter of the rows it holds are taken out.
    ///
    /// # Errors
    ///
    /// If a number is past the table or the numbers do not rise.
    pub fn remove_rows(&mut self, numbers: &[u64], workers: usize) -> Result<()> {
        if numbers.is_empty() {
            return Ok(());
        }
        // Where the keys are is noted again below once the rows are out, and is dropped should
        // anything go wrong on the way or the rows be put back some other way.
        let mut points = std::mem::take(&mut self.points);
        if self.takes_rows() || numbers.len().saturating_mul(4) > self.rows.len() {
            self.placed = next_revision();
            return if self.takes_rows() {
                self.take_rows(numbers)
            } else {
                self.keep_rows(numbers, workers)
            };
        }
        let picks = self.rows.picks(numbers)?;
        // The keys of the rows going, read while they are still there.
        let guards = self.guards();
        let mut going = Vec::new();
        for (at, key) in guards.iter().enumerate() {
            if !matches!(self.seen.get(at), Some(Some(_))) {
                continue;
            }
            let mut chunks = Vec::with_capacity(picks.len());
            for (part, positions) in &picks {
                chunks.push(self.rows.read_selected(*part, &key.columns, positions)?);
            }
            going.push((at, key, chunks));
        }
        let moved = self.rows.remove_picked(&picks, workers)?;
        points.taken(&self.rows, numbers, moved);
        self.points = points;
        self.frame = next_revision();
        for (at, key, chunks) in going {
            let projected = Key { columns: (0..key.columns.len()).collect(), primary: key.primary };
            let Some(seen) = self.seen[at].as_mut() else { continue };
            if let Err(error) = chunks.iter().try_for_each(|chunk| seen.forget(chunk, &projected)) {
                // Built again from the rows by the next write that needs it.
                self.seen[at] = None;
                return Err(error);
            }
        }
        Ok(())
    }

    /// [`Self::remove_rows`] by reading every row and putting back the ones that stay.
    fn keep_rows(&mut self, numbers: &[u64], workers: usize) -> Result<()> {
        let kept = self.rows.keep_unremoved(self.columns.len(), numbers)?;
        self.replace_all(kept, workers)
    }

    /// The rows `numbers` names, which rise, as they are now with `values` in the columns
    /// `targets`, for a table that [`Self::takes_rows`]. `values` holds a column for each of
    /// `targets` and a row for each number, in order, and so does what comes back, a chunk for
    /// each part of the file the rows are in.
    ///
    /// What an `UPDATE` that leaves the rest of the table in the file writes, which reads the rows
    /// it changed and none of the others.
    ///
    /// # Errors
    ///
    /// If the table is not a file, a number is past it, or a part does not read back.
    pub fn patched_rows(
        &self,
        numbers: &[u64],
        targets: &[usize],
        values: &[Chunk],
    ) -> Result<Vec<Chunk>> {
        self.rows.patched_rows(&self.columns, numbers, targets, values)
    }

    /// Writes `rows`, every column of the table and one row for each of `numbers`, which rise,
    /// over the rows those numbers name, `targets` being the columns that changed. The file stays
    /// where it is and the rows are kept beside it, see [`Rows::Masked`]. Every row keeps its
    /// number, so the frame does too.
    ///
    /// # Errors
    ///
    /// If the table cannot take rows this way, see [`Self::takes_rows`], a number is past it, or a
    /// column that refuses nulls would hold one.
    pub fn patch_rows(&mut self, numbers: &[u64], targets: &[usize], rows: &[Chunk]) -> Result<()> {
        if !self.takes_rows() {
            return Err(Error::internal("rows written over in a table that keeps them in memory"));
        }
        if numbers.is_empty() {
            return Ok(());
        }
        for chunk in rows {
            self.refuse_nulls(chunk)?;
        }
        self.rows.patch_kept(&self.columns, numbers, targets, rows)
    }

    /// Puts these rows where the table's are and hands back the ones it held, which is how a
    /// `RETURNING` list is run over the rows a statement wrote by the same plan that reads the
    /// table. The caller puts the held rows back with [`Self::put_back`].
    ///
    /// # Errors
    ///
    /// If a chunk does not fit the table's columns.
    pub fn stand_in(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<Rows> {
        let types = self.columns.iter().map(|field| field.ty.clone()).collect();
        let mut rows = MemoryTable::new(types);
        rows.append_all(chunks, workers)?;
        Ok(std::mem::replace(&mut self.rows, Rows::Memory(rows)))
    }

    /// The rows [`Self::stand_in`] handed back, in their place again.
    pub fn put_back(&mut self, rows: Rows) {
        self.rows = rows;
    }

    /// Adds one row, which is [`Self::append_rows`] with one row. The row is only read, because
    /// the table builds its values into the columns of its tail, so the caller keeps it.
    ///
    /// # Errors
    ///
    /// As [`Self::append_rows`].
    pub fn append_row(&mut self, row: &[Value]) -> Result<()> {
        if !self.guards().is_empty() {
            return self.append_rows(&[row.to_vec()]);
        }
        for (at, column) in self.columns.iter().enumerate() {
            if column.not_null && row.get(at).is_some_and(Value::is_null) {
                return Err(self.null_in(&column.name, row));
            }
        }
        self.rows.to_append()?.append_row(row)
    }

    /// Adds rows of single values, refusing a null in a column that said it would not have one.
    ///
    /// # Errors
    ///
    /// If a row is not as wide as the table, if a value will not convert to its column's type, or
    /// if a `NOT NULL` column is handed a null.
    pub fn append_rows(&mut self, rows: &[Vec<Value>]) -> Result<()> {
        if !self.guards().is_empty() {
            // The keys are checked on chunks, so the rows are built into columns for that, and the
            // rows themselves go to the table the way a table with no key takes them. They used
            // to be staged in a table of their own and read back out as chunks, and for one row
            // that cost three times what checking its keys did, most of it the counts that table
            // kept and the work of dropping it.
            let chunks = rows_to_chunks(&self.types(), rows)?;
            for chunk in &chunks {
                self.refuse_nulls(chunk)?;
            }
            return self.append_checked_with(chunks, 1, false, Some(rows));
        }
        for row in rows {
            for (at, column) in self.columns.iter().enumerate() {
                if column.not_null && row.get(at).is_some_and(Value::is_null) {
                    return Err(self.null_in(&column.name, row));
                }
            }
        }
        self.rows.to_append()?.append_rows(rows)
    }
}
