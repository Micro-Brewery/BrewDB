//! Constraint-checked write coordinators on [`CaskTable`] delegating raw row mutation to [`CaskRows`].

use std::sync::Arc;

use brew_common::{Error, Result, Value};
use brew_vector::Chunk;

use crate::cask::rows::CaskRows;
use crate::cask::rows_mutate::rows_to_chunks;
use brew_storage::MemoryTable;
use brew_storage::RowAccess;
use brew_storage::persisted::ColumnarSnapshot;
use brew_storage::points::{Points, Spot};

use brew_storage::key_set::{KeySpec, Seen};

use super::{CaskTable, next_cask_revision};

impl CaskTable {
    /// Writes `values` over the columns `targets` of the row at `spot`, which [`Self::spot`]
    /// found, `row` being every column of the row as it reads afterwards. Says whether it could,
    /// and when it could not the table is as it was and the caller takes the long way.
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

    /// Replaces an empty mutable table with its committed Cask snapshot.
    ///
    /// # Errors
    ///
    /// If rows are already present or the stored schema differs from this table.
    pub fn commit_snapshot(&mut self, reader: Arc<dyn ColumnarSnapshot>) -> Result<()> {
        if !self.rows.is_empty() {
            return Err(Error::not_implemented(
                "streaming a Cask insert into a table that already has rows",
            ));
        }
        if reader.fields() != self.columns {
            return Err(Error::internal("a committed Cask snapshot changed its table schema"));
        }
        self.clustering = reader.clustering().cloned();
        self.rows = CaskRows::of_file(reader)?;
        self.seen = vec![None; self.guards.len()];
        Ok(())
    }

    /// Points this table at a snapshot of the rows it already holds.
    ///
    /// # Errors
    ///
    /// If the snapshot's schema or row count differs from this table's.
    pub fn rebind_snapshot(&mut self, reader: Arc<dyn ColumnarSnapshot>) -> Result<()> {
        if reader.fields() != self.columns {
            return Err(Error::internal("a committed Cask snapshot changed its table schema"));
        }
        let clustering = reader.clustering().cloned();
        let rows = CaskRows::of_file(reader)?;
        if rows.len() != self.rows.len() {
            return Err(Error::internal("a committed Cask snapshot changed its row count"));
        }
        self.clustering = clustering;
        self.rows = rows;
        Ok(())
    }

    /// The mutable append buffer backing this table.
    ///
    /// # Panics
    ///
    /// Never. The branch that would is a committed file that has just been given a buffer.
    pub fn rows_mut(&mut self) -> &mut MemoryTable {
        self.rows.append_buffer().expect("a table that was just given somewhere to append to")
    }

    /// Adds a chunk, refusing a null in a column that said it would not have one.
    ///
    /// # Errors
    ///
    /// If the chunk does not match the table, or if a `NOT NULL` or key constraint is violated.
    pub fn append(&mut self, chunk: Chunk) -> Result<()> {
        self.refuse_nulls(&chunk)?;
        if !self.guards.is_empty() {
            return self.append_all(vec![chunk], 1);
        }
        self.rows.append_buffer()?.append(chunk)
    }

    /// Adds every chunk of a finished result, with the statistics taken on up to `workers` threads.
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
    /// the commit finds rows committed by others since its snapshot.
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
        let from = self.rows.chunk_count().saturating_sub(1);
        let appended = self.rows.append_buffer().and_then(|rows| match values {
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
    /// # Errors
    ///
    /// The same as [`Self::append`].
    pub fn replace_all(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<()> {
        for chunk in &chunks {
            self.refuse_nulls(chunk)?;
        }
        let seen = self
            .guards
            .iter()
            .map(|key| Seen::of(&chunks, (&self.schema, &self.table), key, &self.columns, true))
            .collect::<Result<Vec<_>>>()?;
        let types = self.columns.iter().map(|field| field.ty.clone()).collect();
        let mut rows = MemoryTable::new(types);
        rows.append_all(chunks, workers)?;
        self.rows = CaskRows::Memory(rows);
        self.hold_keys(seen);
        self.frame = next_cask_revision();
        Ok(())
    }

    /// [`Self::replace_all`] for rows that are the table's own in the same order, preserving the
    /// current row-numbering frame.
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
    #[must_use]
    pub fn takes_rows(&self) -> bool {
        let filed = match &self.rows {
            CaskRows::Persisted(_) => true,
            CaskRows::Masked(_, _, tail) => tail.is_empty(),
            CaskRows::Memory(_) | CaskRows::Grown(..) => false,
        };
        filed && self.guards.is_empty()
    }

    /// Takes rows out by their number in the table, which rise, without reading the others.
    ///
    /// # Errors
    ///
    /// If the table cannot take rows this way, see [`Self::takes_rows`], or a number is past it.
    pub fn take_rows(&mut self, numbers: &[u64]) -> Result<()> {
        if !self.takes_rows() {
            return Err(Error::internal("rows taken out of a table that keeps them in memory"));
        }
        self.rows.take_masked(numbers)?;
        self.frame = next_cask_revision();
        Ok(())
    }

    /// Takes the rows `numbers` names out, which rise, whatever holds the table. Every row after
    /// the first one taken moves down, so the frame is new.
    ///
    /// # Errors
    ///
    /// If a number is past the table or the numbers do not rise.
    pub fn remove_rows(&mut self, numbers: &[u64], workers: usize) -> Result<()> {
        if numbers.is_empty() {
            return Ok(());
        }
        let mut points = std::mem::take(&mut self.points);
        if self.takes_rows() || numbers.len().saturating_mul(4) > self.rows.len() {
            self.placed = next_cask_revision();
            return if self.takes_rows() {
                self.take_rows(numbers)
            } else {
                self.keep_rows(numbers, workers)
            };
        }
        let picks = self.rows.picks(numbers)?;
        let mut going = Vec::new();
        for (at, key) in self.guards.iter().enumerate() {
            if !matches!(self.seen.get(at), Some(Some(_))) {
                continue;
            }
            let mut chunks = Vec::with_capacity(picks.len());
            for (part, positions) in &picks {
                chunks.push(self.rows.read_selected(*part, &key.columns, positions)?);
            }
            going.push((at, key.columns.len(), key.primary, chunks));
        }
        let moved = self.rows.remove_picked(&picks, workers)?;
        points.taken(&self.rows, numbers, moved);
        self.points = points;
        self.frame = next_cask_revision();
        for (at, width, primary, chunks) in going {
            let projected = KeySpec { columns: (0..width).collect(), primary };
            let Some(seen) = self.seen[at].as_mut() else { continue };
            if let Err(error) = chunks.iter().try_for_each(|chunk| seen.forget(chunk, &projected)) {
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
    /// `targets`.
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
    /// over the rows those numbers name, `targets` being the columns that changed.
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

    /// Puts these rows where the table's are and hands back the ones it held, for `RETURNING`.
    ///
    /// # Errors
    ///
    /// If a chunk does not fit the table's columns.
    pub(crate) fn stand_in(&mut self, chunks: Vec<Chunk>, workers: usize) -> Result<CaskRows> {
        let types = self.columns.iter().map(|field| field.ty.clone()).collect();
        let mut rows = MemoryTable::new(types);
        rows.append_all(chunks, workers)?;
        Ok(std::mem::replace(&mut self.rows, CaskRows::Memory(rows)))
    }

    /// The rows [`Self::stand_in`] handed back, in their place again.
    pub(crate) fn put_back(&mut self, rows: CaskRows) {
        self.rows = rows;
    }

    /// Adds one row, which is [`Self::append_rows`] with one row.
    ///
    /// # Errors
    ///
    /// As [`Self::append_rows`].
    pub fn append_row(&mut self, row: &[Value]) -> Result<()> {
        if !self.guards.is_empty() {
            return self.append_rows(&[row.to_vec()]);
        }
        for (at, column) in self.columns.iter().enumerate() {
            if column.not_null && row.get(at).is_some_and(Value::is_null) {
                return Err(self.null_in(&column.name, row));
            }
        }
        self.rows.append_buffer()?.append_row(row)
    }

    /// Adds rows of single values, refusing a null in a column that said it would not have one.
    ///
    /// # Errors
    ///
    /// If a row is not as wide as the table, if a value will not convert to its column's type, or
    /// if a `NOT NULL` or key constraint is violated.
    pub fn append_rows(&mut self, rows: &[Vec<Value>]) -> Result<()> {
        if !self.guards.is_empty() {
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
        self.rows.append_buffer()?.append_rows(rows)
    }
}
