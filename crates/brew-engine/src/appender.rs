//! Row-oriented input for the physical Insert operator.
use crate::{Connection, Database, LoadTarget};
use brew_common::{Error, Field, Result, Value};
use brew_vector::{Builder, Chunk, VECTOR_SIZE};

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
    columns: Vec<Builder>,
    finished: usize,
    chunks: Vec<Chunk>,
    waiting: usize,
    held: brew_common::Reservation,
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
        let connection = self.statement();
        let target = connection.load_target(&name.split('.').collect::<Vec<_>>())?;
        let columns = builders(target.columns());
        Ok(Appender {
            held: connection.input_memory(),
            connection,
            target,
            next: 0,
            columns,
            finished: 0,
            chunks: Vec::new(),
            waiting: 0,
            sealed_bytes: 0,
            closed: false,
        })
    }
}

fn builders(fields: &[Field]) -> Vec<Builder> {
    fields.iter().map(|field| Builder::new(field.ty.clone(), 0)).collect()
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
    #[inline]
    pub fn append(&mut self, value: Value) -> Result<()> {
        self.append_ref(&value)
    }

    #[inline]
    fn append_ref(&mut self, value: &Value) -> Result<()> {
        if self.finished >= VECTOR_SIZE {
            self.seal()?;
        }
        let field = self.next()?;
        let converted;
        let value = if crate::insert::matches_column(value, field) {
            value
        } else {
            converted = crate::insert::convert(value, field)?;
            &converted
        };
        self.columns[self.next].push_reserved(value, &mut self.held)?;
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
        let mut bytes = size_of::<Chunk>() as u64;
        let mut vectors = Vec::with_capacity(self.columns.len());
        for column in &mut self.columns {
            let (vector, retained) = column.prefix(self.finished)?;
            bytes += retained as u64;
            vectors.push(vector);
        }
        let chunk = Chunk::with_rows(vectors, self.finished)?.into_pages();
        let mut fresh = builders(self.columns());
        let buffered = self.held.bytes() - self.sealed_bytes;
        // The complete columns transfer their pages to the chunk. Only a flush
        // in the middle of a row needs to carry a value into the next builder.
        let before = self.held.bytes();
        for (old, new) in self.columns.iter().zip(&mut fresh).take(self.next) {
            if let Err(error) = old
                .value_at(self.finished)
                .and_then(|value| new.push_reserved(&value, &mut self.held))
            {
                self.held.shrink(self.held.bytes() - before);
                return Err(error);
            }
        }
        if bytes > buffered {
            if let Err(error) = self.held.grow(bytes - buffered) {
                self.held.shrink(self.held.bytes() - before);
                return Err(error);
            }
        } else {
            self.held.shrink(buffered - bytes);
        }
        self.columns = fresh;
        self.sealed_bytes += bytes;
        self.chunks.push(chunk);
        self.waiting += self.finished;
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
