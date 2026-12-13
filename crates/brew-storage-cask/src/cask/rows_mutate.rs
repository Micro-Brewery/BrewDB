//! Pure row-mutation and named-statistics primitives on [`CaskRows`].

use std::sync::Arc;

use brew_common::bounds::Frequencies;
use brew_common::stat::{Provenance, Stat};
use brew_common::{Error, Field, LogicalType, Result, Value};
use brew_vector::{Builder, Chunk, Selection, VECTOR_SIZE, Vector};

use crate::cask::rows::CaskRows;
use brew_storage::MemoryTable;
use brew_storage::RowAccess;
use brew_storage::gone::Gone;
use brew_storage::held::Held;
use brew_storage::persisted::{ColumnarSnapshot, SnapshotRead, StoredPart};
use brew_storage::points::Spot;

/// Some of the rows an update names that are in one part of a file, see [`CaskRows::places`].
struct Place {
    /// The part.
    part: usize,
    /// Their positions among the rows of the part that are left, which a read takes.
    positions: Vec<u32>,
    /// Their rows in the part by the file's count, which a patch keeps.
    slots: Vec<u32>,
    /// Which of the numbers named is the first of them.
    first: usize,
}

impl Place {
    /// Which of the rows laid end to end, one for each number named, are these.
    fn picks(&self) -> Vec<u32> {
        (self.first..self.first + self.positions.len()).map(|at| at as u32).collect()
    }
}

/// Column `column` of `chunks` laid end to end as one column of `rows` rows of type `ty`.
fn lay(ty: &LogicalType, chunks: &[Chunk], column: usize, rows: usize) -> Result<Vector> {
    let pieces =
        chunks.iter().map(|chunk| chunk.column(column).cloned()).collect::<Result<Vec<_>>>()?;
    let order = (0..rows).collect::<Vec<_>>();
    brew_vector::assemble::interleave(ty, &pieces, &order)
}

/// Rows of single values as chunks of `types`, a vector's worth of rows each, built the way a table
/// builds rows it is handed one at a time.
///
/// # Errors
///
/// If a row's width does not match `types` or a value fails to convert to its column's type.
pub(super) fn rows_to_chunks(types: &[LogicalType], rows: &[Vec<Value>]) -> Result<Vec<Chunk>> {
    for (index, row) in rows.iter().enumerate() {
        if row.len() != types.len() {
            return Err(Error::internal(format!(
                "row {index} has {} values and the table has {} columns",
                row.len(),
                types.len()
            )));
        }
    }
    let mut chunks = Vec::with_capacity(rows.len().div_ceil(VECTOR_SIZE));
    for batch in rows.chunks(VECTOR_SIZE) {
        let mut columns = Vec::with_capacity(types.len());
        for (at, ty) in types.iter().enumerate() {
            let mut builder = Builder::new(ty.clone(), batch.len());
            for row in batch {
                builder.push(&row[at])?;
            }
            columns.push(builder.finish()?);
        }
        chunks.push(Chunk::with_rows(columns, batch.len())?);
    }
    Ok(chunks)
}

impl CaskRows {
    /// What every stored part of one column is encoded as, which is what `pragma_storage_info`
    /// reports. Empty for a table with no file behind it.
    ///
    /// # Errors
    ///
    /// If the column is outside the schema, or a page the reader has to open is invalid.
    pub(crate) fn stored_parts(&self, column: usize) -> Result<Vec<StoredPart>> {
        match self {
            Self::Memory(_) => Ok(Vec::new()),
            Self::Persisted(reader) | Self::Grown(reader, _) | Self::Masked(reader, ..) => {
                reader.stored_parts(column)
            }
        }
    }

    /// How many rows hold each value of each column, named, for the planner to ask.
    ///
    /// Uses `fields` to name in-memory frequency lists, and delegates to [`Self::frequencies`] for
    /// file-backed rows.
    #[must_use]
    pub(crate) fn frequencies_named(&self, fields: &[Field]) -> Option<Arc<dyn Frequencies>> {
        let Self::Memory(rows) = self else { return self.frequencies() };
        Held::of(rows, fields).map(|held| Arc::new(held) as Arc<dyn Frequencies>)
    }

    /// How many distinct values each column holds, named, for the columns something can say.
    ///
    /// Uses `fields` to name in-memory sketches, and delegates to [`Self::distincts`] for
    /// file-backed rows.
    #[must_use]
    pub(crate) fn distincts_named(&self, fields: &[Field]) -> Vec<(String, Stat<u64>)> {
        let Self::Memory(rows) = self else { return self.distincts() };
        fields
            .iter()
            .enumerate()
            .filter_map(|(at, column)| {
                let (value, exact) = rows.distinct_estimate(at)?;
                let stat = if exact {
                    Stat::exact(value, Provenance::Sketch)
                } else {
                    Stat::estimated(value, Provenance::Sketch)
                };
                Some((column.name.clone(), stat))
            })
            .collect()
    }

    /// The rows `numbers` names, which rise, as the parts they are in, each with the places in the
    /// part, as a read counts them.
    ///
    /// # Errors
    ///
    /// If the numbers do not rise or any number is past the rows.
    pub(crate) fn picks(&self, numbers: &[u64]) -> Result<Vec<(usize, Vec<u32>)>> {
        if numbers.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(Error::internal("the rows a delete took out do not rise"));
        }
        let mut picks = Vec::new();
        let mut numbers = numbers.iter().copied().peekable();
        let mut start = 0_u64;
        for part in 0..self.chunk_count() {
            if numbers.peek().is_none() {
                break;
            }
            let end = start + self.chunk_len(part)? as u64;
            let mut places = Vec::new();
            while let Some(number) = numbers.next_if(|&number| number < end) {
                places.push((number - start) as u32);
            }
            if !places.is_empty() {
                picks.push((part, places));
            }
            start = end;
        }
        if numbers.next().is_some() {
            return Err(Error::internal("a delete took out a row past the table"));
        }
        Ok(picks)
    }

    /// Where each of the rows `numbers` names is in the file behind the table, by part, for the
    /// parts that hold any of them.
    fn places(&self, numbers: &[u64]) -> Result<Vec<Place>> {
        let (reader, gone) = match self {
            Self::Persisted(reader) | Self::Grown(reader, _) => (reader, None),
            Self::Masked(reader, gone, _) => (reader, Some(&**gone)),
            Self::Memory(_) => {
                return Err(Error::internal("rows named in a table that is not a file"));
            }
        };
        let mut places = Vec::new();
        let mut at = 0;
        let mut start = 0_u64;
        for part in 0..reader.parts() {
            if at == numbers.len() {
                break;
            }
            let rows = reader.part_rows(part);
            let end = start + (rows - gone.map_or(0, |gone| gone.lost(part))) as u64;
            let first = at;
            while numbers.get(at).is_some_and(|&number| number < end) {
                at += 1;
            }
            if at > first {
                let live = gone.and_then(|gone| gone.live(part, rows));
                let mut positions = Vec::with_capacity(at - first);
                let mut slots = Vec::with_capacity(at - first);
                for &number in &numbers[first..at] {
                    let position = number
                        .checked_sub(start)
                        .ok_or_else(|| Error::internal("the rows an update names do not rise"))?
                        as u32;
                    positions.push(position);
                    slots.push(live.as_ref().map_or(position, |live| live[position as usize]));
                }
                places.push(Place { part, positions, slots, first });
            }
            start = end;
        }
        if at < numbers.len() {
            return Err(Error::internal("an update names a row past the table"));
        }
        Ok(places)
    }

    /// The rows `numbers` names, which rise, as they are now with `values` in the columns
    /// `targets`. `values` holds a column for each of `targets` and a row for each number, in
    /// order, and so does what comes back, a chunk for each part of the file the rows are in.
    ///
    /// # Errors
    ///
    /// If the rows are not backed by a file, a number is past the table, or a part does not read
    /// back.
    pub(crate) fn patched_rows(
        &self,
        fields: &[Field],
        numbers: &[u64],
        targets: &[usize],
        values: &[Chunk],
    ) -> Result<Vec<Chunk>> {
        let places = self.places(numbers)?;
        let all = (0..fields.len()).collect::<Vec<_>>();
        let laid = targets
            .iter()
            .enumerate()
            .map(|(at, &column)| {
                let field = fields
                    .get(column)
                    .ok_or_else(|| Error::internal("an update names a column past the table"))?;
                lay(&field.ty, values, at, numbers.len())
            })
            .collect::<Result<Vec<_>>>()?;
        let mut out = Vec::with_capacity(places.len());
        for place in &places {
            // Sparse, because an update that changed a row in every part has a few rows of each.
            let mut columns =
                self.read_selected(place.part, &all, &place.positions)?.loosened().into_columns();
            let picks = place.picks();
            for (new, &column) in laid.iter().zip(targets) {
                columns[column] = new.gather(&picks)?;
            }
            out.push(Chunk::with_rows(columns, picks.len())?);
        }
        Ok(out)
    }

    /// Writes `rows`, every column of the table and one row for each of `numbers`, which rise,
    /// over the rows those numbers name in a file-backed table, keeping them beside the file.
    ///
    /// # Errors
    ///
    /// If the rows are not backed by a file, a number is past the table, or a patch fails.
    pub(crate) fn patch_kept(
        &mut self,
        fields: &[Field],
        numbers: &[u64],
        targets: &[usize],
        rows: &[Chunk],
    ) -> Result<()> {
        let places = self.places(numbers)?;
        let (reader, mut gone) = match self {
            Self::Persisted(reader) | Self::Grown(reader, _) => {
                (reader.clone(), Gone::none(reader.parts()))
            }
            Self::Masked(reader, gone, _) => (reader.clone(), Gone::clone(gone)),
            Self::Memory(_) => {
                return Err(Error::internal("rows written over in a table that is not a file"));
            }
        };
        let laid = fields
            .iter()
            .enumerate()
            .map(|(at, field)| lay(&field.ty, rows, at, numbers.len()))
            .collect::<Result<Vec<_>>>()?;
        for place in places {
            let picks = place.picks();
            let columns =
                laid.iter().map(|column| column.gather(&picks)).collect::<Result<Vec<_>>>()?;
            gone.put(place.part, place.slots, Chunk::with_rows(columns, picks.len())?, targets)?;
        }
        // The rows appended since stay where they are, after the file.
        let empty = Self::Memory(MemoryTable::new(Vec::new()));
        let tail = match std::mem::replace(self, empty) {
            Self::Grown(_, tail) | Self::Masked(_, _, tail) => tail,
            Self::Persisted(_) | Self::Memory(_) => Self::tail_of(reader.as_ref()),
        };
        *self = Self::Masked(reader, Arc::new(gone), tail);
        Ok(())
    }

    /// Marks the rising row `numbers` gone in a file-backed table without an append tail.
    ///
    /// # Errors
    ///
    /// If the rows are not a Cask or masked file, the numbers do not rise, or a number is past
    /// the table.
    pub(crate) fn take_masked(&mut self, numbers: &[u64]) -> Result<()> {
        let (reader, mut gone) = match self {
            Self::Persisted(reader) => (reader.clone(), Gone::none(reader.parts())),
            Self::Masked(reader, gone, _) => (reader.clone(), Gone::clone(gone)),
            _ => return Err(Error::internal("rows taken out of a table that is not a file")),
        };
        let mut numbers = numbers.iter().copied().peekable();
        let mut start = 0_u64;
        let mut slots = Vec::new();
        for part in 0..reader.parts() {
            let rows = reader.part_rows(part);
            let live = gone.live(part, rows);
            let end = start + (rows - gone.lost(part)) as u64;
            slots.clear();
            while let Some(number) = numbers.next_if(|&number| number < end) {
                let at = number
                    .checked_sub(start)
                    .ok_or_else(|| Error::internal("the rows a delete took out do not rise"))?
                    as usize;
                slots.push(live.as_ref().map_or(at as u32, |live| live[at]));
            }
            if !slots.is_empty() {
                gone.take(part, rows, &slots)?;
            }
            start = end;
        }
        if numbers.next().is_some() {
            return Err(Error::internal("a delete took out a row past the table"));
        }
        // A file with every row gone is an empty table, which memory holds for nothing.
        *self = if gone.total() >= reader.row_count() {
            Self::Memory(Self::tail_of(reader.as_ref()))
        } else if gone.is_empty() && !gone.is_patched() {
            Self::Persisted(reader)
        } else {
            Self::masked(reader, Arc::new(gone))
        };
        Ok(())
    }

    /// Removes the rows in `picks` (as returned by [`Self::picks`]) from file and/or memory parts,
    /// compacting the memory tail once a quarter of its rows are taken out. Returns whether the
    /// part layout moved.
    ///
    /// # Errors
    ///
    /// If removing from any part fails.
    pub(crate) fn remove_picked(
        &mut self,
        picks: &[(usize, Vec<u32>)],
        workers: usize,
    ) -> Result<bool> {
        let filed = match self {
            Self::Memory(_) => 0,
            Self::Persisted(reader) | Self::Grown(reader, _) | Self::Masked(reader, ..) => {
                reader.parts()
            }
        };
        let split = picks.partition_point(|(part, _)| *part < filed);
        // Whether the parts did not stay as they were, which has where they start read again.
        let mut moved = false;
        if split > 0 {
            let (reader, mut gone) = match self {
                Self::Persisted(reader) | Self::Grown(reader, _) => {
                    (reader.clone(), Gone::none(reader.parts()))
                }
                Self::Masked(reader, gone, _) => (reader.clone(), Gone::clone(gone)),
                Self::Memory(_) => return Err(Error::internal("a file part of a table in memory")),
            };
            for (part, positions) in &picks[..split] {
                let rows = reader.part_rows(*part);
                let live = gone.live(*part, rows);
                let slots = positions
                    .iter()
                    .map(|&at| live.as_ref().map_or(at, |live| live[at as usize]))
                    .collect::<Vec<_>>();
                gone.take(*part, rows, &slots)?;
            }
            let empty = Self::Memory(MemoryTable::new(Vec::new()));
            *self = match std::mem::replace(self, empty) {
                Self::Persisted(_) if gone.total() >= reader.row_count() => {
                    moved = true;
                    Self::Memory(Self::tail_of(reader.as_ref()))
                }
                Self::Persisted(_) => Self::masked(reader, Arc::new(gone)),
                Self::Grown(_, tail) | Self::Masked(_, _, tail) => {
                    Self::Masked(reader, Arc::new(gone), tail)
                }
                memory @ Self::Memory(_) => memory,
            };
        }
        if split < picks.len() {
            let tail = self.append_buffer()?;
            for (part, positions) in &picks[split..] {
                tail.take(part - filed, positions)?;
            }
            if tail.taken().saturating_mul(4) > tail.len() + tail.taken() {
                let all = (0..tail.width()).collect::<Vec<_>>();
                let chunks = (0..tail.chunk_count())
                    .map(|at| tail.read(at, &all).and_then(Chunk::settled))
                    .filter(|chunk| !matches!(chunk, Ok(chunk) if chunk.is_empty()))
                    .collect::<Result<Vec<_>>>()?;
                let mut rows = MemoryTable::new(tail.types().to_vec());
                rows.append_all(chunks, workers)?;
                *tail = rows;
                moved = true;
            }
        }
        Ok(moved)
    }

    /// Reads all rows except those named by `numbers` (which rise), returning the kept chunks.
    ///
    /// # Errors
    ///
    /// If reading a chunk fails, the numbers do not rise, or a number is past the table.
    pub(crate) fn keep_unremoved(&self, width: usize, numbers: &[u64]) -> Result<Vec<Chunk>> {
        let all = (0..width).collect::<Vec<_>>();
        let mut kept = Vec::with_capacity(self.chunk_count());
        let mut numbers = numbers.iter().copied().peekable();
        let mut start = 0_u64;
        for at in 0..self.chunk_count() {
            let chunk = self.read(at, &all)?.settled()?;
            let end = start + chunk.len() as u64;
            let mut gone = Vec::new();
            while let Some(number) = numbers.next_if(|&number| number < end) {
                let place = number
                    .checked_sub(start)
                    .ok_or_else(|| Error::internal("the rows a delete took out do not rise"))?;
                gone.push(place as u32);
            }
            start = end;
            if gone.is_empty() {
                kept.push(chunk);
                continue;
            }
            let rest = Selection::from_indices(gone).complement(chunk.len());
            if !rest.is_empty() {
                kept.push(chunk.compact(&rest)?);
            }
        }
        if numbers.next().is_some() {
            return Err(Error::internal("a delete took out a row past the table"));
        }
        Ok(kept)
    }

    /// Writes `values` over `targets` of the row at `spot` in place, or patches it beside a file
    /// using `row`. Caller has checked key immutability and nullability.
    ///
    /// # Errors
    ///
    /// If the spot is past the table or the underlying write fails.
    #[inline]
    pub(crate) fn put_row_at(
        &mut self,
        fields: &[Field],
        spot: Spot,
        targets: &[usize],
        values: &[Value],
        row: &Chunk,
    ) -> Result<bool> {
        match self {
            Self::Memory(rows) => {
                return rows.put_row(spot.part, spot.place as usize, targets, values);
            }
            // A row appended since the file is written where it is in memory.
            Self::Grown(reader, rows) | Self::Masked(reader, _, rows)
                if spot.part >= reader.parts() =>
            {
                let part = spot.part - reader.parts();
                return rows.put_row(part, spot.place as usize, targets, values);
            }
            Self::Persisted(_) | Self::Grown(..) | Self::Masked(..) => {}
        }
        self.patch_kept(fields, &[spot.number], targets, std::slice::from_ref(row))?;
        Ok(true)
    }

    /// Writes `rows` over the rising row `numbers` in place after verifying that none of `keyed`
    /// changed. Caller has validated row counts and nullability.
    ///
    /// # Errors
    ///
    /// If a number is past the table or writing any row fails.
    ///
    /// # Panics
    ///
    /// Never: the keys it reads back are the ones it read just before.
    pub(crate) fn put_rows_unchecked(
        &mut self,
        fields: &[Field],
        keyed: &[usize],
        numbers: &[u64],
        rows: &[Chunk],
    ) -> Result<bool> {
        let targets: Vec<usize> =
            (0..fields.len()).filter(|column| !keyed.contains(column)).collect();
        let given = || rows.iter().flat_map(|chunk| (0..chunk.len()).map(move |row| (chunk, row)));
        // Where each row is, as a chunk and a place in it, with its key checked against the key
        // there. The key columns of a chunk are read once for all of its rows.
        let mut places = Vec::with_capacity(numbers.len());
        let (mut chunk, mut start) = (0, 0_u64);
        let mut len = self.chunk_len(0)? as u64;
        let mut keys: Option<(usize, Chunk)> = None;
        for (&number, (new, row)) in numbers.iter().zip(given()) {
            while number >= start + len {
                start += len;
                chunk += 1;
                len = self.chunk_len(chunk)? as u64;
            }
            let place = (number - start) as usize;
            if !keyed.is_empty() {
                if keys.as_ref().is_none_or(|(at, _)| *at != chunk) {
                    keys = Some((chunk, self.read(chunk, keyed)?.settled()?));
                }
                let (_, held) = keys.as_ref().expect("read just above");
                for (at, &column) in keyed.iter().enumerate() {
                    if held.try_value_at(place, at)? != new.try_value_at(row, column)? {
                        return Ok(false);
                    }
                }
            }
            places.push((chunk, place));
        }
        // The rows of a file come first and the rows in memory after them, so the numbers that
        // land in the file are the ones in front. Those are kept beside the file and the others
        // are written where they are.
        let parts = match self {
            Self::Memory(_) => 0,
            Self::Persisted(reader) | Self::Grown(reader, _) | Self::Masked(reader, ..) => {
                reader.parts()
            }
        };
        let filed = places.iter().take_while(|&&(chunk, _)| chunk < parts).count();
        if let Self::Memory(memory) | Self::Grown(_, memory) | Self::Masked(_, _, memory) = self {
            for (&(chunk, place), (new, row)) in places.iter().zip(given()).skip(filed) {
                let values = targets
                    .iter()
                    .map(|&column| new.try_value_at(row, column))
                    .collect::<Result<Vec<_>>>()?;
                if !memory.put_row(chunk - parts, place, &targets, &values)? {
                    return Ok(false);
                }
            }
        }
        if filed > 0 {
            // The rows are laid end to end and only the first `filed` of them are read.
            self.patch_kept(fields, &numbers[..filed], &targets, rows)?;
        }
        Ok(true)
    }
}
