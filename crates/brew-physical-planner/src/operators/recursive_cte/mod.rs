//! Recursive CTE driver and state.
mod state;

use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};
use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef, Slice, StrRef};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};
pub use state::IterationDriver;
use state::{Fold, RecursiveCteSink, Round};
use std::sync::Arc;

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
    pub output: BoundSchema,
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

    fn schema(&self) -> &BoundSchema {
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
        if self.provided.boundedness != crate::Boundedness::Unknown {
            return Err(Error::internal("recursive termination is unproven"));
        }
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
        let (fixpoint, out) = RecursiveCteSink::new(
            round,
            self.output.clone(),
            self.all,
            keys,
            folds,
            working,
            wanted,
        );
        Ok(crate::OperatorStates::breaker(Arc::new(fixpoint), Arc::new(out)))
    }
}
