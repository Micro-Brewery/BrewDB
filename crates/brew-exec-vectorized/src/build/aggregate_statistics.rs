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

impl<'a> BuildContext<'a, '_> {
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
