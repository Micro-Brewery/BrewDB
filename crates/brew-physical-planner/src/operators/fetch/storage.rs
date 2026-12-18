//! Snapshot-bound readers for the two ordinal address spaces.
use crate::evaluate_all;
use brew_common::{Error, Field, LogicalType, Result, Value, metrics::Counters};
use brew_expr::{BoundSchema, ExprRef};
use brew_functions::common::cast;
use brew_logical_planner::Plan;
use brew_storage::{
    RowAccess,
    engine::{RowLookup, TableStorage},
    table_scanner::FileRows,
};
use brew_vector::Chunk;
use std::sync::Arc;

#[derive(Debug)]
enum Access<'q> {
    Rows(&'q dyn RowAccess),
    Lookup(Arc<dyn RowLookup>),
}

/// A column projection bound to a catalog snapshot for ordinal lookup.
#[derive(Debug)]
pub struct CatalogRows<'q> {
    access: Access<'q>,
    positions: Vec<usize>,
    types: Vec<LogicalType>,
}

impl<'q> CatalogRows<'q> {
    /// Resolve column names and the available storage capability once.
    ///
    /// # Errors
    /// Reject missing columns and stores without random access.
    pub fn bind<'a>(
        table: &'q dyn TableStorage,
        columns: impl IntoIterator<Item = (&'a str, &'a LogicalType)>,
    ) -> Result<Self> {
        Self::bind_with_access(table, columns, table.row_access())
    }

    pub(crate) fn bind_with_access<'a>(
        table: &'q dyn TableStorage,
        columns: impl IntoIterator<Item = (&'a str, &'a LogicalType)>,
        rows: Option<&'q dyn RowAccess>,
    ) -> Result<Self> {
        let mut positions = Vec::new();
        let mut types = Vec::new();
        for (name, ty) in columns {
            positions.push(table.column_index(name).ok_or_else(|| {
                Error::catalog(format!(
                    "Table \"{}\" does not have a column named \"{}\"",
                    table.table_name(),
                    name
                ))
            })?);
            types.push(ty.clone());
        }
        let access = if let Some(rows) = rows {
            Access::Rows(rows)
        } else if let Some(lookup) = table.row_lookup() {
            Access::Lookup(lookup)
        } else {
            return Err(Error::not_implemented(format!(
                "late materialization row fetch is not supported for {} storage",
                table.backend_name()
            )));
        };
        Ok(Self { access, positions, types })
    }

    /// Read the sorted, unique row ordinals requested by Fetch.
    ///
    /// # Errors
    /// Propagates row lookup and decoding errors.
    pub fn read(&self, rows: &[u64]) -> Result<Chunk> {
        match &self.access {
            Access::Rows(access) => access.rows_at(&self.types, &self.positions, rows),
            Access::Lookup(lookup) => {
                let mut out = Chunk::empty(&self.types);
                lookup.fetch(rows, &self.positions, &mut out)?;
                Ok(out)
            }
        }
    }
}

#[derive(Debug)]
pub(super) struct File {
    path: String,
    storage: Arc<dyn TableStorage>,
    wanted: Vec<Field>,
    counters: Option<Arc<Counters>>,
}

impl File {
    pub(super) fn bind(
        plan: &Plan,
        index: u32,
        args: &[ExprRef],
        wanted: &[Field],
        counters: Option<Arc<Counters>>,
    ) -> Result<Self> {
        let mut paths = file_arguments(plan, args, "read_parquet")?;
        if paths.len() != 1 {
            return Err(Error::internal(format!(
                "a fetch over {} files, where a row ordinal names no row at all",
                paths.len()
            )));
        }
        let storage = Arc::clone(
            &plan
                .bound_table_function(index)
                .ok_or_else(|| Error::internal("missing bound file for late fetch"))?
                .storage,
        );
        Ok(Self { path: paths.remove(0), storage, wanted: wanted.to_vec(), counters })
    }

    pub(super) fn read(
        &self,
        local: &mut Option<Box<dyn FileRows>>,
        rows: &[u64],
    ) -> Result<Chunk> {
        let reader = match local.as_mut() {
            Some(reader) => reader,
            None => local.insert(
                self.storage
                    .file_access()
                    .ok_or_else(|| Error::internal("file does not support late fetch"))?
                    .open_rows(&self.wanted)?,
            ),
        };
        let before = reader.bytes_read();
        let fetched = reader.rows_at(rows)?;
        if let Some(counters) = &self.counters {
            counters.read(reader.bytes_read().saturating_sub(before));
        }
        self.conform(fetched)
    }

    /// The chunk with every column in the type the plan was bound against.
    ///
    /// Almost always nothing, because the plan's types came from this file's own footer. It is not
    /// nothing when the file was replaced between binding and running, which is the same case
    /// the file scanner covers and is covered the same way.
    fn conform(&self, chunk: Chunk) -> Result<Chunk> {
        let rows = chunk.len();
        let settled = self.wanted.iter().enumerate().all(|(at, field)| {
            chunk.column(at).is_ok_and(|column| column.logical_type() == &field.ty)
        });
        if settled {
            return Ok(chunk);
        }
        let mut columns = Vec::with_capacity(self.wanted.len());
        for (at, field) in self.wanted.iter().enumerate() {
            let column = chunk.column(at)?;
            if column.logical_type() == &field.ty {
                columns.push(column.clone());
                continue;
            }
            columns.push(cast(column, &field.ty, false).map_err(|error| {
                Error::conversion(format!(
                    "Error while reading file \"{}\": failed to cast column \"{}\" from type {} \
                     to {}: {}",
                    self.path,
                    field.name,
                    column.logical_type(),
                    field.ty,
                    error.message()
                ))
            })?);
        }
        Chunk::with_rows(columns, rows)
    }
}

/// The file names a file reading table function was called with.
///
/// The binder already refused anything that is not a constant string and already expanded whatever
/// patterns there were, so a failure here is a plan that was built wrong rather than a statement
/// somebody wrote wrong, and it says so.
fn file_arguments(plan: &Plan, exprs: &[ExprRef], function: &str) -> Result<Vec<String>> {
    let source = BoundSchema::empty();
    let one = Chunk::with_rows(Vec::new(), 1)?;
    let evaluated = evaluate_all(plan, exprs, &source, &one)?;
    let mut paths = Vec::with_capacity(evaluated.len());
    for vector in &evaluated {
        match vector.value_at(0) {
            Value::Varchar(path) => paths.push(path),
            other => {
                return Err(Error::internal(format!(
                    "{}() bound with {other:?} rather than constant file names",
                    function
                )));
            }
        }
    }
    Ok(paths)
}
