//! Query-scoped table scan preparation supporting both [`CaskTable`] fast paths and arbitrary
//! [`TableStorage`] implementations via [`TableStorage::create_scan`].
//!
//! Only this boundary knows catalog borrows. It creates state for the same Scan, never another
//! relation operator, and is called in topology order after the whole plan has been admitted.

use super::*;
use brew_physical_planner::TableScan;
use brew_physical_planner::{Operator, OperatorStates};

pub(super) fn try_prepare<'a>(
    building: &mut Building<'a, '_>,
    operator: &Operator,
    counters: Option<Arc<Counters>>,
) -> Result<Option<OperatorStates<'a>>> {
    let erased: Arc<dyn std::any::Any + Send + Sync> = operator.node.clone();
    let Ok(scan) = erased.downcast::<TableScan>() else {
        return Ok(None);
    };
    let Some(table_ref) = scan.catalog_source() else {
        return Ok(None);
    };
    let table =
        building.catalog.resolve_table(&table_ref.catalog, &table_ref.schema, &table_ref.table)?;
    let columns = crate::scan::source::scan_columns(table, scan.output.fields())?;
    #[cfg(test)]
    pipeline_builder::record_cursor_open();
    for aside in &building.above {
        aside.set_aside();
    }
    if let Some(own) = &building.sideways {
        own.own();
    }
    let pushed = scan.predicate.as_ref().map(|p| Pushdown {
        node: p.logical,
        predicate: p.predicate,
        inputs: Some(p.inputs.clone()),
        tests: p.tests.clone(),
        whole: p.whole,
        conjuncts: p.conjuncts.clone(),
        marks: building.marking == Some(p.logical),
    });
    let pushed = pushed.or_else(|| building.pushing.take());
    let filters = Filters {
        pruning: if scan.predicate.is_some() {
            scan.pruning.clone()
        } else {
            std::mem::take(&mut building.pruning)
        },
        needles: if scan.predicate.is_some() {
            scan.needles.clone()
        } else {
            std::mem::take(&mut building.needles)
        },
        pushed,
        sideways: building.sideways.take(),
        also: std::mem::take(&mut building.above),
        cutoff: building.cutoff.take(),
    };
    let counters = counters.ok_or_else(|| Error::internal("scan state has no counters"))?;
    let cursor: Box<dyn brew_physical_planner::ScanCursor + 'a> =
        if crate::cask_rows(table).is_some() {
            Box::new(
                CaskScanCursor::with_projection(
                    building.plan,
                    table,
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
                DataSourceScanCursor::physical(
                    building.plan,
                    table,
                    scan.index,
                    columns,
                    &scan.output,
                    filters,
                    building.seams,
                    building.session,
                )?
                .watched(counters),
            )
        };
    Ok(Some(OperatorStates::source(scan.prepare_source_state(cursor))))
}
