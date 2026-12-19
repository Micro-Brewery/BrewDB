//! Transfer join and ordering feedback to the chosen scan occurrence.
use super::*;
use brew_physical_planner::{Operator, OperatorStates, PhysicalNodeId};
use brew_physical_planner::{TableScan, TableScanSource};

pub(super) fn try_prepare<'a>(
    building: &mut Building<'a, '_>,
    operator: &Operator,
    occurrence: PhysicalNodeId,
    at: usize,
    context: &brew_physical_planner::PrepareContext<'_, 'a>,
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
    let accepts =
        matches!(scan.source, TableScanSource::Catalog { .. } | TableScanSource::Bound { .. });
    let mut also = std::mem::take(&mut building.above);
    also.retain(|filter| accepts && filter.attach(occurrence));
    let filters = Filters {
        pruning: pushed
            .as_ref()
            .map_or_else(|| std::mem::take(&mut building.pruning), |p| p.bounds.tests.clone()),
        needles: pushed
            .as_ref()
            .map_or_else(|| std::mem::take(&mut building.needles), |p| p.bounds.needles.clone()),
        preserve_columns: building.join_dependencies[at].preserve_columns(),
        marks: context.marking,
        pushed,
        sideways: building.sideways.take().filter(|filter| accepts && filter.attach(occurrence)),
        also,
        cutoff: building
            .scan_cutoff
            .as_ref()
            .filter(|(id, _)| *id == occurrence)
            .map(|(_, cutoff)| Arc::clone(cutoff)),
    };
    let counters = counters.ok_or_else(|| Error::internal("scan state has no counters"))?;
    let source = if let TableScanSource::Metadata(call) = &scan.source {
        let cursor = building.metadata_cursor(call)?;
        scan.prepare_source_state(Box::new(cursor))
    } else {
        scan.prepare_scan(context, building.catalog, filters, counters)?
    };
    Ok(Some(OperatorStates::source(source)))
}
