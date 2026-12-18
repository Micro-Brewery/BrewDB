//! Forward-link join using a stored parent lookup.
mod lookup;
mod stream;
pub use lookup::Linked;
pub use stream::{Resolve, Tested};

use super::common::inputs::{join_output, pair_inputs};
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};
use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef, Slice};
use brew_logical_planner::JoinKind;
use std::sync::Arc;

/// Physical forward-link gather join (`LinkJoin`).
#[derive(Debug, Clone)]
pub struct LinkJoin {
    /// Pair of `[child, parent]` physical input indices (`parent` is read via link gather).
    pub inputs: [usize; 2],
    /// Join semantics (`INNER`, `LEFT`, `SEMI`, `ANTI`).
    pub kind: JoinKind,
    /// Equality condition expressions slice.
    pub conditions: Slice,
    /// Row-id or key expression on the child side.
    pub rid: ExprRef,
    /// Whether `rid` is a direct parent key rather than a child row id.
    pub keyed: bool,
    /// Combined condition + rid expressions.
    pub exprs: Vec<ExprRef>,
    /// Output layout.
    pub output: BoundSchema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for LinkJoin {
    fn input_order(&self) -> Option<crate::InputOrder> {
        Some(crate::InputOrder::Lookup)
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_link_join(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::MultiInput
    }

    fn name(&self) -> &str {
        "LinkJoin"
    }

    fn explain_detail(&self) -> Option<String> {
        Some(self.kind.keyword().to_owned())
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
        &self.exprs
    }

    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        let child = context.input(self.inputs[0])?;
        let parent = context.input(self.inputs[1])?;
        let expected = join_output(self.kind, child.output(), parent.output());
        if self.provided != Properties::combine(child.node.properties(), parent.node.properties()) {
            return Err(Error::internal("physical properties disagree with inputs"));
        }
        if expected != self.output {
            return Err(Error::internal("physical LinkJoin schema disagrees with its inputs"));
        }
        if self.exprs.len() != self.conditions.len as usize + 1
            || self.exprs.last() != Some(&self.rid)
        {
            return Err(Error::internal("physical LinkJoin has inconsistent lookup expressions"));
        }
        context.expressions.bind(&[self.rid], child.output())?;
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let pair = pair_inputs(inputs, "LinkJoin")?;
        let child = context.input(pair[0])?;
        let parent = context.input(pair[1])?;
        let mut updated = self.clone();
        updated.provided = Properties::combine(child.node.properties(), parent.node.properties());
        updated.inputs = pair;
        updated.output = join_output(self.kind, child.output(), parent.output());
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical LinkJoin expression rewrite changed arity"));
        }
        if roots != self.exprs {
            return Err(Error::not_implemented(
                "physical LinkJoin expression rewrite requires replanning",
            ));
        }
        Ok(Arc::new(self.clone()))
    }
}
