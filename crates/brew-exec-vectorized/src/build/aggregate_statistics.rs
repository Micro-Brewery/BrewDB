//! Lower a shared storage decision into a vectorized source.
use super::*;
use brew_physical_planner::{Aggregate, PhysicalPlan};
use statistics::StoredAggregate;

pub(super) fn into_segment<'a>(
    stored: StoredAggregate<'a>,
    builder: &Building<'a, '_>,
    reference: NodeRef,
    aggregate: &Aggregate,
) -> Result<Segment<'a>> {
    let id = builder.shape.operator(reference);
    let pipeline = builder.shape.pipeline(reference);
    let watch = |detail| builder.watch(reference, id, pipeline, "Aggregate", Some(detail));
    match stored {
        StoredAggregate::Summary(values) => {
            let schema = summary_schema(builder.plan, aggregate.index, aggregate.aggregates)?;
            let source = Summary::new(&schema, &values)?;
            Ok(Segment::new(Arc::new(Watched::new(source, watch("stored summary"))), schema))
        }
        StoredAggregate::Projection((reader, order, covered, group_type)) => {
            let schema = BoundSchema::numbered(
                vec![
                    Field::new("group".to_string(), group_type),
                    Field::new("count".to_string(), LogicalType::BigInt),
                ],
                aggregate.index,
            );
            let source = ProjectionDistinct::new(reader, order, covered, schema.clone());
            Ok(Segment::new(
                Arc::new(Watched::new(source, watch("covering grouped distinct"))),
                schema,
            ))
        }
        StoredAggregate::Records(records) => {
            let schema = aggregate.output.clone();
            let source = Frequencies::records(schema.clone(), records)?;
            Ok(Segment::new(Arc::new(Watched::new(source, watch("cask host groups"))), schema))
        }
        StoredAggregate::Groups(groups, detail) => {
            let schema = aggregate.output.clone();
            let source = Frequencies::grouped(schema.clone(), groups)?;
            Ok(Segment::new(Arc::new(Watched::new(source, watch(detail))), schema))
        }
    }
}

/// Compatibility adapter for callers that prepare a vectorized query and
/// its scan driver together. New callers can probe the physical plan directly.
#[derive(Debug)]
pub struct PreparedAggregates<'a, 'b> {
    context: BuildContext<'a, 'b>,
    plan: &'a Plan,
    physical: &'b PhysicalPlan,
    resolver: crate::scan_driver::ScopedResolver<'b, 'a>,
    statistics: statistics::AggregateStatistics<'a>,
}

impl<'a> PreparedAggregates<'a, '_> {
    /// Whether every input can use a stored result.
    #[must_use]
    pub fn is_exact(&self) -> bool {
        self.statistics.is_exact()
    }

    /// Bind the compiled scan driver to this statement's metadata.
    #[must_use]
    pub fn scan_driver(&self) -> crate::VectorizedScanDriver<'_> {
        let mut driver =
            crate::scan_driver(self.plan, &self.resolver).with_physical_plan(self.physical);
        driver.statistics = Some(&self.statistics);
        driver
    }

    /// Prepare the vectorized query using the probed statistics.
    ///
    /// # Errors
    /// Propagates preparation errors.
    pub fn prepare(self, metrics: &mut brew_common::metrics::Document) -> Result<Query<'a>> {
        self.context.prepare_with_statistics(self.plan, self.physical, self.statistics, metrics)
    }
}

impl<'a, 'b> BuildContext<'a, 'b> {
    /// Compatibility entry point for [`PhysicalPlan::aggregate_statistics`].
    ///
    /// # Errors
    /// Propagates physical plan and storage errors.
    pub fn aggregate_statistics(
        self,
        plan: &'a Plan,
        physical: &'b PhysicalPlan,
    ) -> Result<PreparedAggregates<'a, 'b>> {
        let resolver = crate::scan_driver::ScopedResolver(self.resolver);
        let statistics =
            physical.aggregate_statistics(plan, self.resolver, self.execution.session)?;
        Ok(PreparedAggregates { context: self, plan, physical, resolver, statistics })
    }

    /// Bind the chosen physical plan and its statement-local statistics.
    ///
    /// # Errors
    /// Propagates preparation errors.
    pub fn prepare_with_statistics(
        self,
        plan: &'a Plan,
        physical: &PhysicalPlan,
        statistics: statistics::AggregateStatistics<'a>,
        metrics: &mut brew_common::metrics::Document,
    ) -> Result<Query<'a>> {
        self.prepare_root(plan, RootMode::Planned(physical, statistics), metrics)
    }
}
