//! Grouped and scalar aggregation.
mod blocks;
mod group_count;
mod group_distinct;
mod group_mixed;
mod group_ranged;
mod group_sum;
mod pairs;
mod places;
mod signed;
pub(crate) mod sink;
mod spill;
pub mod statistics;

use super::common::reserved_vec as buffer;
use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};
use brew_common::{Error, Memory, Result, metrics::Counters};
use brew_expr::{BoundSchema, ExprAccess, ExprRef, Slice};
use std::sync::Arc;

/// Physical hash/clustered/dense grouped or ungrouped aggregate (`Aggregate`).
#[derive(Debug, Clone)]
pub struct Aggregate {
    /// Child physical node.
    pub input: usize,
    /// Table index introduced for group + aggregate output columns.
    pub index: u32,
    /// Original grouping keys. Execute the roots from [`Self::effective_expressions`].
    pub groups: Slice,
    /// Original aggregate calls, before physical rewrites.
    pub aggregates: Slice,
    /// Combined grouping + aggregate expression roots.
    pub exprs: Vec<ExprRef>,
    /// Output layout.
    pub output: BoundSchema,
    /// Properties inherited from child.
    pub provided: Properties,
    /// Whether the single grouping key arrives in contiguous runs (from `aggregate_cluster`).
    pub clustered: bool,
    /// When `clustered` is true, whether runs are grouped (arbitrary key order) rather than ascending.
    pub grouped: bool,
    /// A rewrite below this aggregate invalidated its logical input statistics.
    pub(crate) input_rewritten: bool,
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
        self.prepare_bounded_for_query(ctx, resources, AggregateBound::default(), None)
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

    fn schema(&self) -> &BoundSchema {
        &self.output
    }

    fn properties(&self) -> Properties {
        self.provided
    }

    fn expressions(&self) -> &[ExprRef] {
        &self.exprs
    }

    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        let child = context.input(self.input)?;
        let (groups, calls) = self.effective_expressions()?;
        if context.inputs_changed(self.inputs()) && !self.input_rewritten {
            return Err(Error::internal("physical Aggregate retained stale input statistics"));
        }
        if self.provided != child.node.properties() {
            return Err(Error::internal("physical Aggregate properties disagree with its input"));
        }
        if self.output.width() != self.exprs.len() {
            return Err(Error::internal(
                "physical Aggregate output width disagrees with groups+aggregates",
            ));
        }
        for (at, &root) in self.exprs.iter().enumerate() {
            let binding = self.output.bindings()[at];
            if binding.table != self.index
                || binding.column as usize != at
                || context.expressions.expr_type(root) != &self.output.fields()[at].ty
            {
                return Err(Error::internal(
                    "physical Aggregate expression disagrees with its output slot",
                ));
            }
        }
        context.expressions.bind_aggregate(groups, calls, child.output())?;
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
        if context.replaced_input(self.input, input) {
            updated.invalidate_input();
        }
        updated.input = input;
        updated.provided = child.node.properties();
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical Aggregate expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        let (groups, _) = self.effective_expressions()?;
        if roots[..groups.len()] != *groups {
            updated.clustered = false;
            updated.grouped = false;
        }
        updated.exprs = roots.to_vec();
        updated.validate(context)?;
        Ok(Arc::new(updated))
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
    /// Current grouping keys and calls, in physical output order.
    ///
    /// # Errors
    /// Reject a layout that disagrees with the number of groups or calls.
    pub fn effective_expressions(&self) -> Result<(&[ExprRef], &[ExprRef])> {
        self.exprs
            .split_at_checked(self.groups.len as usize)
            .filter(|(_, calls)| calls.len() == self.aggregates.len as usize)
            .ok_or_else(|| Error::internal("invalid aggregate expression layout"))
    }

    /// Logical statistics and bounds apply only to the original expression roots.
    #[must_use]
    pub fn has_original_expressions(&self, plan: &dyn ExprAccess) -> bool {
        self.exprs.iter().copied().eq(plan
            .expr_list(self.groups)
            .iter()
            .chain(plan.expr_list(self.aggregates))
            .copied())
    }

    /// Input statistics require the original expressions throughout the input subtree.
    #[must_use]
    pub fn can_use_logical_statistics(&self, plan: &dyn ExprAccess) -> bool {
        !self.input_rewritten && self.has_original_expressions(plan)
    }

    fn invalidate_input(&mut self) {
        self.clustered = false;
        self.grouped = false;
        self.input_rewritten = true;
    }

    /// A replacement node can retain the original flags even after changing its keys.
    #[must_use]
    pub fn has_clustered_input(&self, plan: &dyn ExprAccess) -> bool {
        !self.input_rewritten
            && self.clustered
            && self.exprs.starts_with(plan.expr_list(self.groups))
    }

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
        self.prepare_bounded_with_counters(ctx, memory, bound, counted_input, None)
    }

    /// Prepare as in [`Self::prepare_bounded`], charging spill I/O to the
    /// same operator counters as the sink and source when available.
    ///
    /// # Errors
    /// Returns invalid expression or grouping errors before execution starts.
    pub fn prepare_bounded_with_counters<'q>(
        &self,
        ctx: &crate::PrepareContext<'_, 'q>,
        memory: &Memory,
        bound: AggregateBound,
        counted_input: Option<u64>,
        counters: Option<&Arc<Counters>>,
    ) -> Result<crate::OperatorStates<'q>> {
        self.prepare_aggregate(ctx, memory, bound, counted_input, counters, Default::default())
    }

    /// Bind bounds and the execution's cancellation token to the same aggregate.
    ///
    /// # Errors
    /// Returns invalid expression or grouping errors before execution starts.
    pub fn prepare_bounded_for_query<'q>(
        &self,
        ctx: &crate::PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
        bound: AggregateBound,
        counted_input: Option<u64>,
    ) -> Result<crate::OperatorStates<'q>> {
        self.prepare_aggregate(
            ctx,
            resources.memory,
            bound,
            counted_input,
            resources.counters,
            resources.cancel.clone(),
        )
    }

    fn prepare_aggregate<'q>(
        &self,
        ctx: &crate::PrepareContext<'_, 'q>,
        memory: &Memory,
        bound: AggregateBound,
        counted_input: Option<u64>,
        counters: Option<&Arc<Counters>>,
        cancel: brew_common::Cancel,
    ) -> Result<crate::OperatorStates<'q>> {
        let index = self.index;
        let (groups, calls) = self.effective_expressions()?;
        // Dense ranges can depend on the call shape as well as the key. The
        // logical index stays the same even when either has been replaced.
        let original = self.can_use_logical_statistics(ctx.plan);
        let bound = if original { bound } else { AggregateBound::default() };
        let (aggregate, out) = sink::AggregateSink::new_expressions(
            ctx.plan,
            ctx.input(0)?,
            index,
            (groups, calls),
            memory,
            counters.cloned(),
            cancel,
        )?;
        let aggregate = aggregate.in_session(ctx.session);
        let aggregate = match bound.max_groups {
            Some(limit) => aggregate.limit_groups(limit),
            None => aggregate,
        };
        let aggregate = match ctx.plan.presized(index).filter(|_| original && !self.clustered) {
            Some(groups) => aggregate.presize(match bound.max_groups {
                Some(limit) => groups.min(u64::try_from(limit).unwrap_or(u64::MAX)),
                None => groups,
            }),
            None => aggregate,
        };
        let aggregate = match counted_input.filter(|_| original) {
            Some(rows) => aggregate.counted_input(rows),
            None => aggregate,
        };
        let aggregate = if ctx.session.rules().enabled(brew_common::Rule::MemoryReservation) {
            aggregate.reserved()
        } else {
            aggregate
        };
        let aggregate = match ctx.plan.dense(index).filter(|_| original) {
            Some((low, values)) => aggregate.over_range(low, values),
            None => aggregate,
        };
        let aggregate = match ctx.plan.key_ends(index).filter(|_| original) {
            Some((low, values)) => aggregate.within(low, values),
            None => aggregate,
        };
        let aggregate = if self.has_clustered_input(ctx.plan) {
            if self.grouped { aggregate.grouped() } else { aggregate.clustered() }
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
