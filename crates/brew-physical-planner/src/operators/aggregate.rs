//! Physical aggregation operators (`Aggregate`, `Consistent`).

use std::sync::Arc;

use super::runtime::{
    aggregate::consistent::{Answer, Collect, Reduction},
    join::sideways::Sideways,
};
use brew_common::{Error, Memory, Result};
use brew_expr::{ExprRef, Slice};
use brew_logical_planner::{NodeRef, Plan};
use brew_pipeline::{GlobalSinkState, GlobalSourceState};

use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties, Schema};

/// Physical hash/clustered/dense grouped or ungrouped aggregate (`Aggregate`).
#[derive(Debug, Clone)]
pub struct Aggregate {
    /// Child physical node.
    pub input: usize,
    /// Table index introduced for group + aggregate output columns.
    pub index: u32,
    /// Grouping key expressions slice.
    pub groups: Slice,
    /// Aggregate call expressions slice.
    pub aggregates: Slice,
    /// Combined grouping + aggregate expression roots.
    pub exprs: Vec<ExprRef>,
    /// Output layout.
    pub output: Schema,
    /// Properties inherited from child.
    pub provided: Properties,
    /// Whether the single grouping key arrives in contiguous runs (from `aggregate_cluster`).
    pub clustered: bool,
    /// When `clustered` is true, whether runs are grouped (arbitrary key order) rather than ascending.
    pub grouped: bool,
}

impl PhysicalOperator for Aggregate {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::BREAKER)
    }

    fn prepare_state_for_query<'q>(
        self: Arc<Self>,
        ctx: &crate::PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
    ) -> Result<crate::OperatorStates<'q>> {
        self.prepare_bounded(ctx, resources.memory, AggregateBound::default(), None)
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_aggregate(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Breaker
    }

    fn name(&self) -> &str {
        "Aggregate"
    }

    fn inputs(&self) -> &[usize] {
        std::slice::from_ref(&self.input)
    }

    fn schema(&self) -> &Schema {
        &self.output
    }

    fn properties(&self) -> Properties {
        self.provided
    }

    fn expressions(&self) -> &[ExprRef] {
        &self.exprs
    }

    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        let _ = context.input(self.input)?;
        if self.output.width() != (self.groups.len + self.aggregates.len) as usize {
            return Err(Error::internal(
                "physical Aggregate output width disagrees with groups+aggregates",
            ));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let input = single_input(inputs)?;
        let child = context.input(input)?;
        let mut updated = self.clone();
        updated.input = input;
        updated.provided = child.node.properties();
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical Aggregate expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}

/// Physical Yannakakis full-reducer extreme-over-join operator (`Consistent`).
#[derive(Debug, Clone)]
pub struct Consistent {
    /// Output table index.
    pub index: u32,
    /// Output columns slice in the logical plan's field pool.
    pub columns: Slice,
    /// Index into `Plan::reducers`.
    pub reducer: u32,
    /// Output layout.
    pub output: Schema,
    /// Finite-output proof.
    pub provided: Properties,
}

impl PhysicalOperator for Consistent {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::SOURCE)
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_consistent(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Source
    }

    fn name(&self) -> &str {
        "Consistent"
    }

    fn inputs(&self) -> &[usize] {
        &[]
    }

    fn schema(&self) -> &Schema {
        &self.output
    }

    fn properties(&self) -> Properties {
        self.provided
    }

    fn expressions(&self) -> &[ExprRef] {
        &[]
    }

    fn validate(&self, _context: &OperatorContext<'_>) -> Result<()> {
        if self.output.width() != self.columns.len as usize {
            return Err(Error::internal("physical Consistent schema width disagrees with columns"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !inputs.is_empty() {
            return Err(Error::internal("physical Consistent takes no direct inputs"));
        }
        Ok(Arc::new(self.clone()))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !roots.is_empty() {
            return Err(Error::internal("physical Consistent owns no expressions"));
        }
        Ok(Arc::new(self.clone()))
    }
}

/// Bounds established by operators consuming grouped results.
#[derive(Debug, Clone, Copy, Default)]
pub struct AggregateBound {
    /// Upper bound on requested groups, including OFFSET.
    pub max_groups: Option<usize>,
    /// How many groups a count descending TopN above can observe, and which call it ranks them by.
    pub top_counts: Option<(usize, usize)>,
    /// Minimum count required by a HAVING filter and the call it constrains.
    pub having_count: Option<(usize, i64)>,
    /// Minimum total required by a HAVING filter and the call it constrains.
    pub having_total: Option<(usize, i128)>,
}

impl Aggregate {
    /// Bind grouping kernels to the current input layout and downstream bounds.
    ///
    /// # Errors
    /// Returns invalid expression or grouping errors before execution starts.
    pub fn prepare_bounded<'q>(
        &self,
        ctx: &crate::PrepareContext<'_, 'q>,
        memory: &Memory,
        bound: AggregateBound,
        counted_input: Option<u64>,
    ) -> Result<crate::OperatorStates<'q>> {
        let index = self.index;
        let (groups, calls) = self
            .exprs
            .split_at_checked(self.groups.len as usize)
            .ok_or_else(|| Error::internal("invalid aggregate expression layout"))?;
        let (aggregate, out) = super::runtime::aggregate::group::Aggregate::new_expressions(
            ctx.plan,
            ctx.input(0)?,
            index,
            groups,
            calls,
            memory,
        )?;
        let aggregate = aggregate.in_session(ctx.session);
        let aggregate = match bound.max_groups {
            Some(limit) => aggregate.limit_groups(limit),
            None => aggregate,
        };
        let aggregate = match ctx.plan.presized(index).filter(|_| !self.clustered) {
            Some(groups) => aggregate.presize(match bound.max_groups {
                Some(limit) => groups.min(u64::try_from(limit).unwrap_or(u64::MAX)),
                None => groups,
            }),
            None => aggregate,
        };
        let aggregate = match counted_input {
            Some(rows) => aggregate.counted_input(rows),
            None => aggregate,
        };
        let aggregate = if ctx.session.rules().enabled(brew_common::Rule::MemoryReservation) {
            aggregate.reserved()
        } else {
            aggregate
        };
        let aggregate = match ctx.plan.dense(index) {
            Some((low, values)) => aggregate.over_range(low, values),
            None => aggregate,
        };
        let aggregate = match ctx.plan.key_ends(index) {
            Some((low, values)) => aggregate.within(low, values),
            None => aggregate,
        };
        let aggregate = if self.grouped {
            aggregate.grouped()
        } else if self.clustered {
            aggregate.clustered()
        } else {
            aggregate
        };
        let aggregate = match bound.top_counts {
            Some((bound, call)) => aggregate.top_counts(bound, call),
            None => aggregate,
        };
        let aggregate = match bound.having_count {
            Some((call, minimum)) => aggregate.having_count(call, minimum),
            None => aggregate,
        };
        let aggregate = match bound.having_total {
            Some((call, minimum)) => aggregate.having_total(call, minimum),
            None => aggregate,
        };

        Ok(crate::OperatorStates::breaker(Arc::new(aggregate), Arc::new(out)))
    }
}

/// One reducer input, including the row filters supplied by earlier inputs.
#[derive(Debug)]
pub struct ReductionInput<'q> {
    /// Logical plan root of the relation.
    pub logical: NodeRef,
    /// Positions of the input stages that must have finished first.
    pub after: Vec<usize>,
    /// Bindings to attach to this relation's scan before it is opened.
    pub filters: Vec<(u32, Arc<Sideways<'q>>)>,
    /// Collect rows for this relation.
    pub sink: Arc<dyn GlobalSinkState + 'q>,
}

/// A reduction shares one set of keys and extremes across all its leaf collectors.
#[derive(Debug)]
pub struct ReductionPlan<'q> {
    /// Leaf stages in dependency order.
    pub inputs: Vec<ReductionInput<'q>>,
    /// Read the answer after all collectors have finished.
    pub source: Arc<dyn GlobalSourceState + 'q>,
}

impl Consistent {
    /// Build one independent reducer and wire the forward and backward passes.
    ///
    /// # Errors
    /// Returns an error for invalid reducer edges or incompatible storage bindings.
    pub fn prepare_reduction<'q>(
        &self,
        plan: &Plan,
        memory: &Memory,
        fetches: Vec<Option<(&'q dyn brew_storage::engine::TableStorage, usize)>>,
        counters: Arc<brew_common::metrics::Counters>,
    ) -> Result<ReductionPlan<'q>> {
        let tree = plan.reducer(self.reducer);
        if fetches.len() != tree.extremes.len() {
            return Err(Error::internal("missing bindings for reducer extremes"));
        }
        let shared = Arc::new(Reduction::new(tree, self.output.types(), memory)?);
        let mut inputs = Vec::with_capacity(tree.leaves.len());
        let mut filters = vec![Vec::new(); tree.leaves.len()];
        let mut dependencies = vec![Vec::new(); tree.leaves.len()];
        for (at, leaf) in tree.leaves.iter().enumerate() {
            let position =
                u32::try_from(at).map_err(|_| Error::internal("too many reducer leaves"))?;
            let after = &mut dependencies[at];
            after.extend(
                tree.children(position)
                    .filter(|&(child, _)| child < position)
                    .map(|(child, _)| child as usize),
            );
            if let Some(edge) = leaf.parent.filter(|_| tree.trailing(position)) {
                after.push(edge.leaf as usize);
            }
            after.sort_unstable();
            after.dedup();
            if after.iter().any(|&source| source >= at) {
                return Err(Error::internal("forward dependency in reducer"));
            }
            let after = std::mem::take(after);
            let mut feeds = Vec::new();
            for (reader, column) in shared.readers(at) {
                if reader <= at || reader >= tree.leaves.len() {
                    return Err(Error::internal("invalid reducer reader"));
                }
                let feed = Sideways::new();
                filters[reader].push((column, Arc::clone(&feed)));
                dependencies[reader].push(at);
                feeds.push(feed);
            }
            inputs.push(ReductionInput {
                logical: leaf.input,
                after,
                filters: std::mem::take(&mut filters[at]),
                sink: Arc::new(Collect::new(Arc::clone(&shared), at, feeds, fetches.clone())),
            });
        }
        Ok(ReductionPlan {
            inputs,
            source: Arc::new(Answer::new(shared, fetches).watched(counters)),
        })
    }
}
