//! Open one scan occurrence after admission, against the statement's table view.
use super::source::{
    ColumnarScanCursor, FileScanCursor, Filters, ProjectedScan, ScannerCursor, Series, scan_columns,
};
use super::{ScanState, TableScan, TableScanSource};
use crate::PrepareContext;
use brew_common::{Error, Result, metrics::Counters};
use brew_expr::BoundSchema;
use brew_functions::table::TableExecution;
use brew_storage::{TableResolver, engine::TableStorage};
use brew_vector::Chunk;
use std::sync::Arc;

impl TableScan {
    /// Resolve a storage or series scan and bind fresh cursor state. The caller
    /// supplies only pruning hints when it evaluates the row predicate itself.
    ///
    /// # Errors
    /// Returns catalog, projection and scanner initialization errors.
    pub fn prepare_scan<'q>(
        self: Arc<Self>,
        context: &PrepareContext<'_, 'q>,
        tables: &dyn TableResolver<'q>,
        filters: Filters<'q>,
        counters: Arc<Counters>,
    ) -> Result<Arc<ScanState<'q>>> {
        let scan = self;
        let cursor: Box<dyn crate::ScanCursor + 'q> = match &scan.source {
            TableScanSource::Series(call) => Box::new(Series::new(
                context.plan,
                match call.execution {
                    TableExecution::Series(spec) => spec,
                    _ => return Err(Error::internal("expected series scan")),
                },
                &call.exprs[..call.args.len as usize],
                call.columns,
                context.session,
                call.ordinality,
            )?),

            TableScanSource::Catalog { table: reference, request } => {
                let table = tables.resolve_table(
                    &reference.catalog,
                    &reference.schema,
                    &reference.table,
                )?;
                let columns = scan_columns(table, scan.output.fields())?;
                claim_filters(&filters);
                if let Some(rows) = table.row_access() {
                    // Static tests use original column IDs. Fusion and dynamic
                    // filters use the scan output layout, including any row ID.
                    let mut filters = filters;
                    if let Some(request) = request {
                        for test in &request.filters {
                            if let Some(at) =
                                columns.iter().position(|&col| col == Some(test.column))
                                && !filters.pruning.iter().any(|(position, op, value)| {
                                    *position == at && *op == test.op && *value == test.value
                                })
                            {
                                filters.pruning.push((at, test.op, test.value.clone()));
                            }
                        }
                    }
                    Box::new(
                        ColumnarScanCursor::with_projection(
                            context.plan,
                            rows,
                            ProjectedScan {
                                index: scan.index,
                                columns,
                                schema: scan.output.clone(),
                            },
                            filters,
                            context.seams,
                            context.session,
                        )?
                        .watched(counters),
                    )
                } else {
                    Box::new(
                        ScannerCursor::physical(
                            context.plan,
                            tables.scan_context(),
                            table,
                            &scan.source,
                            scan.index,
                            columns,
                            &scan.output,
                            filters,
                            context.seams,
                            context.session,
                        )?
                        .watched(counters),
                    )
                }
            }
            TableScanSource::Bound { storage, request, arguments } => {
                if let Some(file) = storage.file_access() {
                    // File scans apply the join filter to decoded rows. They don't own the
                    // Cask-specific range, cutoff or predicate-fusion protocols.
                    Box::new(FileScanCursor::physical(
                        file,
                        request,
                        scan.index,
                        filters.pruning,
                        filters.sideways,
                        Some(counters),
                    )?)
                } else {
                    claim_filters(&filters);
                    let columns = request.columns.iter().copied().map(Some).collect();
                    let invocation;
                    let storage = if let Some(args) = arguments {
                        use brew_functions::table::{
                            TableFunctionArgs, TableFunctionBindContext, TableFunctionStorage,
                        };
                        let function = storage
                            .as_any()
                            .downcast_ref::<TableFunctionStorage>()
                            .ok_or_else(|| Error::internal("missing runtime table function"))?;
                        let vectors = brew_expr::evaluate_all_in_time_zone(
                            context.plan,
                            &args.expressions,
                            &BoundSchema::empty(),
                            &Chunk::with_rows(Vec::new(), 1)?,
                            context.session.session_time_zone(),
                        )?;
                        let mut values = vectors.iter().map(|vector| vector.value_at(0));
                        let positional =
                            values.by_ref().take(vectors.len() - args.names.len()).collect();
                        let named = args.names.iter().cloned().zip(values).collect();
                        invocation = function.instantiate(
                            &TableFunctionArgs { positional, named },
                            TableFunctionBindContext::new(context.session),
                        )?;
                        &invocation as &dyn TableStorage
                    } else {
                        storage.as_ref()
                    };
                    Box::new(
                        ScannerCursor::physical(
                            context.plan,
                            tables.scan_context(),
                            storage,
                            &scan.source,
                            scan.index,
                            columns,
                            &scan.output,
                            filters,
                            context.seams,
                            context.session,
                        )?
                        .watched(counters),
                    )
                }
            }
            TableScanSource::Scanner(_) | TableScanSource::Metadata(_) => {
                return Err(Error::internal("expected a storage or series scan"));
            }
        };
        Ok(scan.prepare_source_state(cursor))
    }
}

fn claim_filters(filters: &Filters<'_>) {
    for aside in &filters.also {
        aside.set_aside();
    }
    if let Some(own) = &filters.sideways {
        own.own();
    }
}
