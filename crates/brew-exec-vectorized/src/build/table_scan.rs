//! Query-scoped table scan preparation supporting both [`CaskTable`] fast paths and arbitrary
//! [`TableStorage`] implementations via [`TableStorage::create_scanner`].
//!
//! Only this boundary knows catalog borrows. It creates state for the same Scan, never another
//! relation operator, and is called in topology order after the whole plan has been admitted.

use super::*;
use brew_physical_planner::{Operator, OperatorStates};
use brew_physical_planner::{TableScan, TableScanSource};

pub(super) fn try_prepare<'a>(
    building: &mut Building<'a, '_>,
    operator: &Operator,
    counters: Option<Arc<Counters>>,
) -> Result<Option<OperatorStates<'a>>> {
    let erased: Arc<dyn std::any::Any + Send + Sync> = operator.node.clone();
    let Ok(scan) = erased.downcast::<TableScan>() else {
        return Ok(None);
    };
    if matches!(&scan.source, TableScanSource::Scanner(_)) {
        return Ok(None);
    }
    #[cfg(test)]
    pipeline_builder::record_cursor_open();
    let pushed = scan.predicate.clone();
    let filters = Filters {
        pruning: pushed
            .as_ref()
            .map_or_else(|| std::mem::take(&mut building.pruning), |p| p.bounds.tests.clone()),
        needles: pushed
            .as_ref()
            .map_or_else(|| std::mem::take(&mut building.needles), |p| p.bounds.needles.clone()),
        marks: pushed.as_ref().is_some_and(|p| building.marking == Some(p.logical)),
        pushed,
        sideways: building.sideways.take(),
        also: std::mem::take(&mut building.above),
        cutoff: building.cutoff.take(),
    };
    let counters = counters.ok_or_else(|| Error::internal("scan state has no counters"))?;
    let cursor: Box<dyn brew_physical_planner::ScanCursor + 'a> = match &scan.source {
        TableScanSource::Series(call) => Box::new(Series::new(
            building.plan,
            match call.execution {
                TableExecution::Series(spec) => spec,
                _ => return Err(Error::internal("expected series scan")),
            },
            &call.exprs[..call.args.len as usize],
            call.columns,
            building.session,
            call.ordinality,
        )?),
        TableScanSource::Metadata(call) => Box::new(building.metadata_cursor(call)?),
        TableScanSource::Catalog { table: reference, request } => {
            let table = building.catalog.resolve_table(
                &reference.catalog,
                &reference.schema,
                &reference.table,
            )?;
            let columns = crate::scan::source::scan_columns(table, scan.output.fields())?;
            claim_filters(&filters);
            if let Some(rows) = table.row_access() {
                // Static tests use original column IDs. Fusion and dynamic
                // filters use the scan output layout, including any row ID.
                let mut filters = filters;
                if let Some(request) = request {
                    for test in &request.filters {
                        if let Some(at) = columns.iter().position(|&col| col == Some(test.column))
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
                        building.plan,
                        rows,
                        crate::scan::source::ProjectedScan {
                            index: scan.index,
                            columns,
                            schema: scan.output.clone(),
                        },
                        filters,
                        building.seams,
                        building.session,
                    )?
                    .watched(counters),
                )
            } else {
                Box::new(
                    ScannerCursor::physical(
                        building.plan,
                        building.catalog.scan_context(),
                        table,
                        request.as_deref(),
                        scan.index,
                        columns,
                        &scan.output,
                        filters,
                        building.seams,
                        building.session,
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
                        building.plan,
                        &args.expressions,
                        &BoundSchema::empty(),
                        &Chunk::with_rows(Vec::new(), 1)?,
                        building.session.session_time_zone(),
                    )?;
                    let mut values = vectors.iter().map(|vector| vector.value_at(0));
                    let positional =
                        values.by_ref().take(vectors.len() - args.names.len()).collect();
                    let named = args.names.iter().cloned().zip(values).collect();
                    invocation = function.instantiate(
                        &TableFunctionArgs { positional, named },
                        TableFunctionBindContext::new(building.session),
                    )?;
                    &invocation as &dyn TableStorage
                } else {
                    storage.as_ref()
                };
                Box::new(
                    ScannerCursor::physical(
                        building.plan,
                        building.catalog.scan_context(),
                        storage,
                        Some(request),
                        scan.index,
                        columns,
                        &scan.output,
                        filters,
                        building.seams,
                        building.session,
                    )?
                    .watched(counters),
                )
            }
        }
        TableScanSource::Scanner(_) => return Ok(None),
    };
    Ok(Some(OperatorStates::source(scan.prepare_source_state(cursor))))
}

fn claim_filters(filters: &Filters<'_>) {
    for aside in &filters.also {
        aside.set_aside();
    }
    if let Some(own) = &filters.sideways {
        own.own();
    }
}
