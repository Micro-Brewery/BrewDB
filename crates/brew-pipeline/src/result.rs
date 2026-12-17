//! Output batches and their memory charges, independent of any execution backend.

use brew_common::{LogicalType, Memory, Origin, Reservation, Result};
use brew_vector::Chunk;

/// Takes the rows of a query while it runs.
pub trait RowSink {
    /// The columns of the result, before the first chunk and before the query runs. An error
    /// stops the query before it runs.
    ///
    /// # Errors
    ///
    /// Whatever the sink says, which becomes the error of the statement.
    fn start(
        &mut self,
        names: &[String],
        types: &[LogicalType],
        origins: &[Option<Origin>],
    ) -> Result<()>;

    /// One chunk of rows, every column flat. An error stops the query.
    ///
    /// # Errors
    ///
    /// Whatever the sink says, which becomes the error of the statement.
    fn rows(&mut self, chunk: Chunk) -> Result<()>;
}

/// The batches retained for one result. The reservation moves with them to the caller.
#[derive(Debug)]
pub struct MaterializedResult {
    /// Column names, even for an empty result.
    pub names: Vec<String>,
    /// Column types in output order.
    pub types: Vec<LogicalType>,
    /// Batches in delivery order.
    chunks: Vec<Chunk>,
    /// Memory charged for the retained batches.
    held: Reservation,
}

impl MaterializedResult {
    /// Start an empty result against this execution's budget.
    #[must_use]
    pub fn new(names: Vec<String>, types: Vec<LogicalType>, memory: &Memory) -> Self {
        Self { names, types, chunks: Vec::new(), held: memory.reservation() }
    }

    /// Keep a batch in its current encoding, charging it only after conversion.
    ///
    /// # Errors
    /// The batch would exceed the memory budget. Earlier batches remain available.
    pub fn append(&mut self, chunk: Chunk) -> Result<()> {
        self.held.grow(u64::try_from(chunk.footprint()).unwrap_or(u64::MAX))?;
        self.chunks.push(chunk);
        Ok(())
    }

    /// Keep a batch for a caller that reads individual values.
    ///
    /// # Errors
    /// Decoding failed or the decoded batch would exceed the memory budget.
    pub fn append_flat(&mut self, chunk: Chunk) -> Result<()> {
        // flatten: external result readers expect flat vectors. Already-flat batches move through.
        self.append(chunk.into_flat()?)
    }

    /// Collect a complete set of batches for an external caller in delivery order.
    ///
    /// # Errors
    /// Return the first decoding or budget error, retaining only the successful prefix.
    pub fn extend_flat(&mut self, chunks: Vec<Chunk>) -> Result<()> {
        self.chunks.reserve(chunks.len());
        for chunk in chunks {
            self.append_flat(chunk)?;
        }
        Ok(())
    }

    /// Transfer the retained batches and their reservation together to the result owner.
    #[must_use]
    pub fn into_parts(self) -> (Vec<String>, Vec<LogicalType>, Vec<Chunk>, Reservation) {
        (self.names, self.types, self.chunks, self.held)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_common::Value;
    use brew_vector::{Form, Vector};

    #[test]
    fn only_retained_batches_are_charged_in_their_final_encoding() {
        let batch = || {
            Chunk::new(vec![Vector::constant(LogicalType::Integer, Value::Integer(7), 1024)])
                .unwrap()
        };
        let bytes = u64::try_from(batch().footprint()).unwrap();
        let memory = Memory::with_limit(bytes);
        let mut result =
            MaterializedResult::new(vec!["i".into()], vec![LogicalType::Integer], &memory);
        result.append(batch()).unwrap();
        assert_eq!(memory.used(), bytes);
        assert!(result.append_flat(batch()).is_err());
        assert_eq!(result.chunks.len(), 1);
        assert_eq!(result.chunks[0].column(0).unwrap().form(), Form::Constant);
        assert_eq!(memory.used(), bytes);
        drop(result);
        assert_eq!(memory.used(), 0);

        let memory = Memory::unlimited();
        let mut result =
            MaterializedResult::new(vec!["i".into()], vec![LogicalType::Integer], &memory);
        result.append_flat(batch()).unwrap();
        let flat = &result.chunks[0];
        assert_eq!(flat.column(0).unwrap().form(), Form::Flat);
        assert_eq!(memory.used(), u64::try_from(flat.footprint()).unwrap());
        assert!(memory.used() > bytes);
        drop(result);
        assert_eq!(memory.used(), 0);
    }
}
