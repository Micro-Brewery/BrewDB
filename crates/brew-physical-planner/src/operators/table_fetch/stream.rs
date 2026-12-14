//! Fetch selected table rows on demand.
use crate::{Prepared, Schema, Scratch};
use brew_common::{Error, LogicalType, Result, Session};
use brew_expr::Slice;
use brew_logical_planner::{ExprRef, Plan};
use brew_pipeline::{Progress, Stream};
use brew_storage::RowAccess;
use brew_storage::engine::TableStorage;
use brew_vector::{Chunk, Data};

/// Reads rows back from a catalog table after a top N selected their ordinals.
#[derive(Debug)]
pub(crate) struct TableFetchStream<'a> {
    rows: &'a dyn RowAccess,
    columns: Vec<usize>,
    types: Vec<LogicalType>,
    row: Prepared,
    keep_input: bool,
    schema: Schema,
}

impl<'a> TableFetchStream<'a> {
    /// Applies the session semantics to the ordinal expression.
    #[must_use]
    pub(crate) fn in_session(mut self, session: &Session) -> Self {
        self.row = self.row.in_session(session);
        self
    }

    pub(crate) fn new(
        plan: &Plan,
        input: &Schema,
        index: u32,
        table: &'a dyn TableStorage,
        columns: Slice,
        row: ExprRef,
        keep_input: bool,
    ) -> Result<Self> {
        let fields = plan.field_list(columns).to_vec();
        let positions = fields
            .iter()
            .map(|field| {
                table.column_index(&field.name).ok_or_else(|| {
                    Error::catalog(format!(
                        "Table \"{}\" does not have a column named \"{}\"",
                        table.table_name(),
                        field.name
                    ))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let rows = table
            .row_access()
            .ok_or_else(|| Error::not_implemented("TableFetch requires CaskTable storage"))?;
        let types = fields.iter().map(|field| field.ty.clone()).collect();
        let fetched = Schema::numbered(fields, index);
        let schema = if keep_input { Schema::concat(input, &fetched) } else { fetched };
        Ok(Self {
            rows,
            columns: positions,
            types,
            row: Prepared::one(plan, row, input)?,
            keep_input,
            schema,
        })
    }
}

impl Stream for TableFetchStream<'_> {
    type Local = Scratch;

    fn local(&self) -> Scratch {
        self.row.scratch()
    }

    fn push(&self, chunk: &mut Chunk, scratch: &mut Scratch) -> Result<Progress> {
        if chunk.is_empty() {
            *chunk = Chunk::empty(&self.schema.types());
            return Ok(Progress::More);
        }
        // flatten: a computed row ordinal can have any vector form, while rows_at needs one flat
        // run to validate once and hand to the random-access reader.
        let ordinals = self.row.evaluate_one(chunk, scratch)?.flatten()?;
        let count = ordinals.len();
        let held: &[i64] = match ordinals.data() {
            Some(Data::Int64(values)) if !ordinals.validity().has_nulls(count) => values.as_slice(),
            _ => return Err(Error::internal("a table fetch was handed invalid row ordinals")),
        };
        // Read forward through the table and only once per ordinal, then restore the TopN order.
        // Cask random access keeps one decoded stripe. Reading winners in result order can bounce
        // between stripes and decode the same hundred-column stripe more than once.
        let mut order: Vec<usize> = (0..count).collect();
        order.sort_by_key(|&at| held[at]);
        let mut rows = Vec::with_capacity(count);
        let mut taken = vec![0_u32; count];
        for at in order {
            let row = u64::try_from(held[at])
                .map_err(|_| Error::internal("a table fetch was handed a negative row ordinal"))?;
            if rows.last() != Some(&row) {
                rows.push(row);
            }
            taken[at] = u32::try_from(rows.len() - 1).unwrap_or(u32::MAX);
        }
        let fetched = self.rows.rows_at(&self.types, &self.columns, &rows)?;
        let mut columns = if self.keep_input {
            let mut prev = Vec::with_capacity(chunk.width() + fetched.width());
            for at in 0..chunk.width() {
                prev.push(chunk.column(at)?.clone());
            }
            prev
        } else {
            Vec::with_capacity(fetched.width())
        };
        for at in 0..fetched.width() {
            columns.push(fetched.column(at)?.gather(&taken)?);
        }
        *chunk = Chunk::with_rows(columns, count)?;
        Ok(Progress::More)
    }
}
