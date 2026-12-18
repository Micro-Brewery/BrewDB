//! One ordinal expression and one reconstruction path for files and catalog tables.
use super::{
    Fetch, FetchTarget,
    storage::{CatalogRows, File},
};
use crate::{ExecutionResources, PrepareContext};
use brew_common::{Error, LogicalType, Result};
use brew_expr::{ExpressionExecutor, ExpressionState};
use brew_pipeline::{Progress, Stream};
use brew_storage::table_scanner::FileRows;
use brew_vector::{Chunk, Data, Vector};

#[derive(Debug)]
enum Reader<'q> {
    File(File),
    Catalog(CatalogRows<'q>),
}

#[derive(Debug)]
pub(super) struct FetchStream<'q> {
    reader: Reader<'q>,
    row: ExpressionExecutor,
    keep_input: bool,
    types: Vec<LogicalType>,
}

#[derive(Debug)]
pub(super) struct Fetching {
    scratch: ExpressionState,
    file: Option<Box<dyn FileRows>>,
}

impl<'q> FetchStream<'q> {
    pub(super) fn bind(
        fetch: &Fetch,
        ctx: &PrepareContext<'_, 'q>,
        resources: &ExecutionResources<'_, 'q>,
    ) -> Result<Self> {
        let row =
            ExpressionExecutor::one(ctx.plan, fetch.row, ctx.input(0)?)?.in_session(ctx.session);
        let fields = fetch.fetched.fields();
        let reader = match &fetch.target {
            FetchTarget::File { .. } => {
                let (_, args) = fetch
                    .exprs
                    .split_last()
                    .ok_or_else(|| Error::internal("missing file fetch ordinal"))?;
                Reader::File(File::bind(
                    ctx.plan,
                    fetch.index,
                    args,
                    fields,
                    resources.counters.cloned(),
                )?)
            }
            FetchTarget::Catalog(target) => {
                let storage = resources.tables.resolve_table(
                    &target.catalog,
                    &target.schema,
                    &target.table,
                )?;
                Reader::Catalog(CatalogRows::bind_with_access(
                    storage,
                    fields.iter().map(|f| (f.name.as_str(), &f.ty)),
                    resources.tables.row_access(storage),
                )?)
            }
        };
        Ok(Self { reader, row, keep_input: fetch.keep_input, types: fetch.output.types() })
    }
}

impl Stream for FetchStream<'_> {
    type Local = Fetching;

    fn local(&self) -> Fetching {
        Fetching { scratch: self.row.scratch(), file: None }
    }

    fn push(&self, chunk: &mut Chunk, local: &mut Fetching) -> Result<Progress> {
        if chunk.is_empty() {
            *chunk = Chunk::empty(&self.types);
            return Ok(Progress::More);
        }
        let ordinals = self.row.evaluate_one(chunk, &mut local.scratch)?;
        *chunk = Fetch::gather(chunk, ordinals, self.keep_input, |rows| match &self.reader {
            Reader::File(file) => file.read(&mut local.file, rows),
            Reader::Catalog(table) => table.read(rows),
        })?;
        Ok(Progress::More)
    }
}

impl Fetch {
    /// Read each ordinal once in ascending order, then restore input order and
    /// multiplicity. A join can repeat a row and retain its driving columns.
    ///
    /// # Errors
    /// Invalid ordinals, inconsistent row counts and storage failures propagate.
    pub fn gather(
        input: &Chunk,
        ordinals: &Vector,
        keep_input: bool,
        read: impl FnOnce(&[u64]) -> Result<Chunk>,
    ) -> Result<Chunk> {
        let count = input.len();
        // flatten: sorting an arbitrary ordinal expression needs indexed access.
        let flat = ordinals.flatten()?;
        let held = match flat.data() {
            Some(Data::Int64(values))
                if flat.len() == count && !flat.validity().has_nulls(count) =>
            {
                values.as_slice()
            }
            _ => return Err(Error::internal("Fetch requires one non-null BIGINT ordinal per row")),
        };
        let mut order: Vec<usize> = (0..count).collect();
        order.sort_unstable_by_key(|&at| held[at]);
        let mut rows = Vec::with_capacity(count);
        let mut taken = vec![0_u32; count];
        for at in order {
            let row = u64::try_from(held[at])
                .map_err(|_| Error::internal("negative fetch row ordinal"))?;
            if rows.last() != Some(&row) {
                rows.push(row);
            }
            taken[at] = u32::try_from(rows.len() - 1)
                .map_err(|_| Error::internal("too many fetch ordinals"))?;
        }
        let fetched = read(&rows)?;
        if fetched.len() != rows.len() {
            return Err(Error::internal("Fetch row count disagrees with storage"));
        }
        let mut columns =
            Vec::with_capacity(fetched.width() + if keep_input { input.width() } else { 0 });
        if keep_input {
            columns.extend_from_slice(input.columns());
        }
        for column in fetched.columns() {
            columns.push(column.gather(&taken)?);
        }
        Chunk::with_rows(columns, count)
    }
}
