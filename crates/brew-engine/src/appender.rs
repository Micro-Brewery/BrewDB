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
    // Every column has a completed prefix of exactly `finished` values.
    // Only columns below `next` have a further value in the unfinished row.
    next: usize,
    current_heap: u64,
    columns: Vec<Vec<Value>>,
    finished: usize,
    chunks: Vec<Chunk>,
    waiting: usize,
    held: brew_common::Reservation,
    completed_heap: u64,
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
            next: 0,
            current_heap: 0,
            columns: vec![Vec::new(); width],
            finished: 0,
            chunks: Vec::new(),
            waiting: 0,
            held: self.input_memory(),
            completed_heap: 0,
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
            .get(self.next)
            .ok_or_else(|| Error::invalid_input("Too many appends for chunk!"))
    }

    /// Convert a value immediately. Failure leaves the cursor on the same column.
    ///
    /// # Errors
    /// The row is full or the value fails to cast.
    pub fn append(&mut self, value: Value) -> Result<()> {
        let value = crate::insert::cast(value, self.next()?)?;
        if self.finished >= VECTOR_SIZE {
            self.seal()?;
        }
        let column = &mut self.columns[self.next];
        // Charge fixed-width storage only at allocation boundaries. String and
        // nested data are separately owned and count from the moment of append.
        if column.len() == column.capacity() {
            let additional = column.len().clamp(16, VECTOR_SIZE);
            let bytes = (additional * size_of::<Value>()) as u64;
            self.held.grow(bytes)?;
            column.reserve_exact(additional);
        }
        let heap = (value.footprint() - size_of::<Value>()) as u64;
        if heap != 0 {
            self.held.grow(heap)?;
            self.current_heap += heap;
        }
        column.push(value);
        self.next += 1;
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
            .default_values(&self.target, self.next, 1)?
            .pop()
            .ok_or_else(|| Error::internal("default returned no value"))?;
        self.append(value)
    }

    /// Finish the current row, flushing automatically at the batch boundary.
    ///
    /// # Errors
    /// A short row, conversion failure, or a failed automatic flush.
    pub fn end_row(&mut self) -> Result<()> {
        if self.next != self.columns.len() {
            return Err(Error::invalid_input(
                "Call to EndRow before all columns have been appended to!",
            ));
        }
        self.completed_heap += std::mem::take(&mut self.current_heap);
        self.next = 0;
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
        if self.next != 0 {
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
            .map(|(vs, f)| Vector::from_values(f.ty.clone(), &vs[..self.finished]))
            .collect::<Result<Vec<_>>>()?;
        let chunk = Chunk::with_rows(vectors, self.finished)?.into_pages();
        let bytes = chunk.footprint() as u64;
        self.held.grow(bytes)?;
        self.held.shrink(self.completed_heap);
        self.completed_heap = 0;
        self.sealed_bytes += bytes;
        self.chunks.push(chunk);
        self.waiting += self.finished;
        for (index, column) in self.columns.iter_mut().enumerate() {
            if index < self.next {
                column.drain(..self.finished);
            } else {
                column.clear();
            }
        }
        self.finished = 0;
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
        if !self.closed && self.next == 0 {
            let _ = self.flush();
        }
    }
}
