//! A table whose rows are a fact about the engine rather than data somebody stored.
//!
//! Virtual system tables (`brew_strategies()`, `duckdb_keywords()`, `duckdb_types()`,
//! `duckdb_functions()`, `duckdb_settings()`, `duckdb_tables()`, etc.) as well as file-metadata
//! table functions (`read_text()`, `read_blob()`, `glob()`, `parquet_*`) share this single
//! vectorized source operator with a different list of rows behind it.
//!
//! What the operator does is the part that is easy to get subtly wrong twelve times. The plan's
//! column list is resolved against the table's own by name, because the binder projects every
//! column in order today and the moment a pass trims the list the operator has to hand back the
//! trimmed one rather than its own first few columns. The rows are then cut into chunks of
//! [`brew_vector::VECTOR_SIZE`] and handed out one chunk per morsel, which is what lets a metadata table be
//! scanned by the same parallel driver as a real one without being a special case in it.
//!
//! The rows are built when the operator is. The largest of these tables is in the low thousands, so
//! there is nothing to stream, and a row that arrived halfway through a scan would be a table that
//! answers two different questions in one query. That is the reason the settings are read once when
//! the query is built rather than looked up per row, as well: a `SET` that landed between two chunks
//! would otherwise show up as two values in one result set.

use brew_common::{Error, Field, Result, Value};
use brew_logical_planner::{Plan, Slice};
use brew_physical_planner::ScanCursor;
use brew_pipeline::{Morsel, Progress};
use brew_vector::Chunk;

use brew_expr::BoundSchema;
use brew_physical_planner::operators::table_scan::{Handout, position};

/// The rows of one metadata or virtual system table, in the columns the plan asked for.
#[derive(Debug)]
pub(crate) struct Metadata {
    schema: BoundSchema,
    chunks: Vec<Chunk>,
    handout: Handout,
}

impl Metadata {
    /// Build the table from its full column list and its rows.
    ///
    /// `name` is only used to say which table a bad column list belongs to, since the message is
    /// for whoever is reading a panic in the binder rather than for whoever wrote the query.
    ///
    /// # Errors
    ///
    /// If the plan asks for a column this table does not have, which is a bug in the binder rather
    /// than anything a query can write, or if a row is a different width from the column list.
    pub(crate) fn new(
        name: &str,
        all: &[Field],
        rows: &[Vec<Value>],
        plan: &Plan,
        index: u32,
        columns: Slice,
    ) -> Result<Self> {
        let wanted = plan.field_list(columns).to_vec();
        let mut positions = Vec::with_capacity(wanted.len());
        for field in &wanted {
            let position =
                all.iter().position(|held| held.name == field.name).ok_or_else(|| {
                    Error::internal(format!("{name}() has no column named {}", field.name))
                })?;
            positions.push(position);
        }
        let schema = BoundSchema::numbered(wanted, index);
        let chunks = brew_functions::table::metadata_chunks(name, all, rows, &positions)?;
        let handout = Handout::new(chunks.len());
        Ok(Self { schema, chunks, handout })
    }
}

impl ScanCursor for Metadata {
    fn weight(&self) -> usize {
        0
    }

    fn morsel(&self) -> Option<Morsel> {
        self.handout.take()
    }

    fn morsels(&self, _threads: usize, _weight: usize) -> Option<usize> {
        Some(self.handout.total())
    }

    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress> {
        *out = match self.chunks.get(position(morsel)) {
            Some(chunk) => chunk.clone(),
            None => Chunk::empty(&self.schema.types()),
        };
        morsel.advance(1);
        Ok(Progress::Done)
    }
}
