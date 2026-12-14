//! Physical CTE operators (`MaterializedCte`, `CteScan`, `RecursiveCte`).

use super::{
    Buffered, IterationDriver,
    runtime::recursive::{Fixpoint, Fold, Round},
};
use brew_logical_planner::{self as logical, NodeRef, Plan};
use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{ExprRef, Slice, StrRef};

use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties, Schema};

/// Physical materialized CTE coordinator (`MaterializedCte`).
#[derive(Debug, Clone)]
pub struct MaterializedCte {
    /// Pair of `[definition, body]` physical input indices.
    pub inputs: [usize; 2],
    /// CTE name token.
    pub name: StrRef,
    /// CTE identifier matched by [`CteScan`].
    pub cte: u32,
    /// Materialized column definitions slice.
    pub columns: Slice,
    /// Output layout (inherited from `body`).
    pub output: Schema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for MaterializedCte {
    fn input_order(&self) -> Option<crate::InputOrder> {
        Some(crate::InputOrder::Materialize)
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_materialized_cte(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::MultiInput
    }

    fn name(&self) -> &str {
        "MaterializedCte"
    }

    fn inputs(&self) -> &[usize] {
        &self.inputs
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

    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        let _ = context.input(self.inputs[0])?;
        let body = context.input(self.inputs[1])?;
        if body.output() != &self.output {
            return Err(Error::internal("physical MaterializedCte schema disagrees with its body"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let [definition, body] = *inputs else {
            return Err(Error::internal("physical MaterializedCte requires two inputs"));
        };
        let _ = context.input(definition)?;
        let body_node = context.input(body)?;
        let mut updated = self.clone();
        updated.inputs = [definition, body];
        updated.output = body_node.output().clone();
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !roots.is_empty() {
            return Err(Error::internal("physical MaterializedCte owns no expressions"));
        }
        Ok(Arc::new(self.clone()))
    }
}

/// Physical scan over a materialized or recursive CTE buffer (`CteScan`).
#[derive(Debug, Clone)]
pub struct CteScan {
    /// Table index introduced by this scan.
    pub index: u32,
    /// CTE identifier being read.
    pub cte: u32,
    /// CTE name token.
    pub name: StrRef,
    /// Output columns slice.
    pub columns: Slice,
    /// Output layout.
    pub output: Schema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for CteScan {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::SOURCE)
    }

    fn reads_storage(&self) -> bool {
        false
    }

    fn prepare_state_for_query<'q>(
        self: Arc<Self>,
        _ctx: &crate::PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
    ) -> Result<crate::OperatorStates<'q>> {
        let held = resources.materialized.ok_or_else(|| {
            Error::internal("a read of a materialisation that is not being filled")
        })?;
        Ok(crate::OperatorStates::source(Arc::new(held.reader())))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_cte_scan(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Source
    }

    fn name(&self) -> &str {
        "CteScan"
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
            return Err(Error::internal("physical CteScan schema width disagrees with columns"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !inputs.is_empty() {
            return Err(Error::internal("physical CteScan takes no inputs"));
        }
        Ok(Arc::new(self.clone()))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !roots.is_empty() {
            return Err(Error::internal("physical CteScan owns no expressions"));
        }
        Ok(Arc::new(self.clone()))
    }
}

/// Physical recursive fixpoint CTE operator (`RecursiveCte`).
#[derive(Debug, Clone)]
pub struct RecursiveCte {
    /// Pair of `[anchor, recursive]` physical input indices.
    pub inputs: [usize; 2],
    /// Table index introduced by this CTE.
    pub index: u32,
    /// CTE identifier read inside `recursive`.
    pub cte: u32,
    /// CTE name token.
    pub name: StrRef,
    /// Whether `UNION ALL` semantics apply.
    pub all: bool,
    /// Output columns slice.
    pub columns: Slice,
    /// Identifier for `recurring.` scans inside `recursive`.
    pub recurring: u32,
    /// `USING KEY` column positions slice.
    pub key: Slice,
    /// `USING KEY` aggregate specifications slice.
    pub aggregates: Slice,
    /// `USING KEY` fold target positions slice.
    pub folds: Slice,
    /// Optional row cap pushed down from an outer `LIMIT`.
    pub wanted: Option<u64>,
    /// Output layout.
    pub output: Schema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for RecursiveCte {
    fn input_order(&self) -> Option<crate::InputOrder> {
        Some(crate::InputOrder::Iterate)
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_recursive_cte(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::MultiInput
    }

    fn name(&self) -> &str {
        "RecursiveCte"
    }

    fn inputs(&self) -> &[usize] {
        &self.inputs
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

    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        let _ = context.input(self.inputs[0])?;
        let _ = context.input(self.inputs[1])?;
        if self.output.width() != self.columns.len as usize {
            return Err(Error::internal(
                "physical RecursiveCte schema width disagrees with columns",
            ));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let [anchor, recursive] = *inputs else {
            return Err(Error::internal("physical RecursiveCte requires two inputs"));
        };
        let _ = context.input(anchor)?;
        let _ = context.input(recursive)?;
        let mut updated = self.clone();
        updated.inputs = [anchor, recursive];
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !roots.is_empty() {
            return Err(Error::internal("physical RecursiveCte owns no expressions"));
        }
        Ok(Arc::new(self.clone()))
    }
}

/// Whether anything under `at` reads the materialisation numbered `cte`.
fn reads_cte(plan: &Plan, at: NodeRef, cte: u32) -> bool {
    let node = plan.node(at);
    node.downcast_ref::<logical::CteScan>().is_some_and(|scan| scan.cte == cte)
        || node.inputs().any(|child| reads_cte(plan, child, cte))
}

impl MaterializedCte {
    /// Collect the definition once, keeping a separate cursor for each scan of the body.
    #[must_use]
    pub fn prepare_definition<'q>(
        &self,
        memory: &brew_common::Memory,
    ) -> (Arc<dyn brew_pipeline::GlobalSinkState + 'q>, Buffered) {
        let (sink, chunks) = super::runtime::join::gather::Keep::new(memory);
        (Arc::new(sink), chunks)
    }
}

impl RecursiveCte {
    /// Bind the anchor sink, keyed state and delta loop for one recursive execution.
    ///
    /// # Errors
    /// Reject inconsistent layouts and invalid fold positions.
    pub fn prepare_iterations<'q>(
        &self,
        ctx: &crate::PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
        recursive: NodeRef,
        driver: Box<dyn IterationDriver<'q> + 'q>,
    ) -> Result<crate::OperatorStates<'q>> {
        let plan = ctx.plan;
        let recurring = reads_cte(plan, recursive, self.recurring).then_some(self.recurring);
        let round = Round {
            cte: self.cte,
            recurring,
            once: recurring.is_none() && !reads_cte(plan, recursive, self.cte),
            memory: resources.memory.clone(),
            cancel: resources.cancel.clone(),
            driver,
        };
        let keys = plan.position_list(self.key).iter().map(|&at| at as usize).collect();
        let positions = plan.position_list(self.folds);
        if positions.len() != self.aggregates.len as usize * 2 {
            return Err(Error::internal("recursive aggregate layout disagrees with folds"));
        }
        let folds = plan
            .field_list(self.aggregates)
            .iter()
            .zip(positions.chunks_exact(2))
            .map(|(call, into)| Fold {
                into: into[0] as usize,
                name: call.name.clone(),
                returns: call.ty.clone(),
                args: into[1] as usize,
            })
            .collect();
        let mut working = self.output.types();
        if self.all {
            let width = working.len();
            working.clone_from_slice(
                ctx.input(0)?
                    .types()
                    .get(..width)
                    .ok_or_else(|| Error::internal("recursive anchor is too narrow"))?,
            );
        }
        let wanted = self.wanted.map(|wanted| usize::try_from(wanted).unwrap_or(usize::MAX));
        let (fixpoint, out) =
            Fixpoint::new(round, self.output.clone(), self.all, keys, folds, working, wanted);
        Ok(crate::OperatorStates::breaker(Arc::new(fixpoint), Arc::new(out)))
    }
}
