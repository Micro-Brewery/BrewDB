//! Row-oriented input for the physical Insert operator.
use crate::{Connection, Database, LoadTarget};
use brew_common::{Error, Field, Result, Value};
use brew_vector::{Chunk, VECTOR_SIZE, Vector};

const WAITING: usize = 262_144;

/// A row at a time on the connection that created this handle. Only complete rows
/// participate in a flush. Explicitly close the appender to observe the last error.
#[derive(Debug)]
pub struct Appender {
    connection: Connection,
    target: LoadTarget,
    row: Vec<Value>,
    columns: Vec<Vec<Value>>,
    finished: usize,
    chunks: Vec<Chunk>,
    waiting: usize,
    held: brew_common::Reservation,
    completed_bytes: u64,
    sealed_bytes: u64,
    closed: bool,
}

impl Database {
    /// Open an appender on this database's original connection.
    ///
    /// # Errors
    /// The target must resolve to a table.
    pub fn appender(&self, name: &str) -> Result<Appender> {
        Connection::new(self.shared.clone()).appender(name)
    }
}
impl Connection {
    /// Open an appender in this connection's session and transaction.
    ///
    /// # Errors
    /// The target must resolve to a table.
    pub fn appender(&self, name: &str) -> Result<Appender> {
        let target = self.load_target(&name.split('.').collect::<Vec<_>>())?;
        let width = target.columns().len();
        Ok(Appender {
            connection: self.clone(),
            target,
            row: Vec::with_capacity(width),
            columns: vec![Vec::new(); width],
            finished: 0,
            chunks: Vec::new(),
            waiting: 0,
            held: self.input_memory(),
            completed_bytes: 0,
            sealed_bytes: 0,
            closed: false,
        })
    }
}

impl Appender {
    /// Columns in append order.
    #[must_use]
    pub fn columns(&self) -> &[Field] {
        self.target.columns()
    }

    fn next(&self) -> Result<&Field> {
        self.columns()
            .get(self.row.len())
            .ok_or_else(|| Error::invalid_input("Too many appends for chunk!"))
    }

    /// Convert a value immediately. Failure leaves the cursor on the same column.
    ///
    /// # Errors
    /// The row is full or the value fails to cast.
    pub fn append(&mut self, value: Value) -> Result<()> {
        let value = crate::insert::cast(value, self.next()?)?;
        self.held.grow(value.footprint() as u64)?;
        self.row.push(value);
        Ok(())
    }

    /// Evaluate this column's default once, or append NULL if there is none.
    ///
    /// # Errors
    /// The row is full or the default fails to evaluate.
    pub fn append_default(&mut self) -> Result<()> {
        self.next()?;
        let value = self
            .connection
            .default_values(&self.target, self.row.len(), 1)?
            .pop()
            .ok_or_else(|| Error::internal("default returned no value"))?;
        self.append(value)
    }

    /// Finish the current row, flushing automatically at the batch boundary.
    ///
    /// # Errors
    /// A short row, conversion failure, or a failed automatic flush.
    pub fn end_row(&mut self) -> Result<()> {
        if self.row.len() != self.columns.len() {
            return Err(Error::invalid_input(
                "Call to EndRow before all columns have been appended to!",
            ));
        }
        for (column, value) in self.columns.iter_mut().zip(self.row.drain(..)) {
            self.completed_bytes += value.footprint() as u64;
            column.push(value);
        }
        self.finished += 1;
        if self.finished >= VECTOR_SIZE {
            self.seal()?;
        }
        if self.waiting >= WAITING {
            self.write()?;
        }
        Ok(())
    }

    /// Append and finish one row.
    ///
    /// # Errors
    /// The same failures as append and end_row.
    pub fn append_row(&mut self, row: impl IntoIterator<Item = Value>) -> Result<()> {
        for value in row {
            self.append(value)?;
        }
        self.end_row()
    }

    /// Write completed rows, retaining any row without an end_row call.
    ///
    /// # Errors
    /// A failed write discards the submitted batch, without retrying it on drop.
    pub fn flush(&mut self) -> Result<()> {
        self.seal()?;
        self.write()
    }

    /// Flush and consume the handle.
    ///
    /// # Errors
    /// An unfinished row or a failed flush.
    pub fn close(mut self) -> Result<()> {
        self.closed = true;
        if !self.row.is_empty() {
            return Err(Error::invalid_input(
                "Failed to close appender: a row was started and not ended",
            ));
        }
        self.flush()
    }

    fn seal(&mut self) -> Result<()> {
        if self.finished == 0 {
            return Ok(());
        }
        let vectors = self
            .columns
            .iter()
            .zip(self.columns())
            .map(|(vs, f)| Vector::from_values(f.ty.clone(), vs))
            .collect::<Result<Vec<_>>>()?;
        let chunk = Chunk::with_rows(vectors, self.finished)?.into_pages();
        let bytes = chunk.footprint() as u64;
        self.held.grow(bytes.saturating_sub(self.completed_bytes))?;
        self.held.shrink(self.completed_bytes.saturating_sub(bytes));
        self.completed_bytes = 0;
        self.sealed_bytes += bytes;
        self.chunks.push(chunk);
        self.waiting += self.finished;
        self.finished = 0;
        self.columns.iter_mut().for_each(Vec::clear);
        Ok(())
    }

    fn write(&mut self) -> Result<()> {
        if self.waiting == 0 {
            return Ok(());
        }
        self.waiting = 0;
        self.held.shrink(std::mem::take(&mut self.sealed_bytes));
        self.connection.write_batches(&self.target, std::mem::take(&mut self.chunks))
    }
}
impl Drop for Appender {
    fn drop(&mut self) {
        if !self.closed && self.row.is_empty() {
            let _ = self.flush();
        }
    }
}
