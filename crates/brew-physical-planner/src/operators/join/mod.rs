//! Hash, broadcast, mark and nested-loop joins.
pub mod bindings;
mod dependencies;
pub use dependencies::JoinDependencies;
pub(crate) use dependencies::original_scan;
mod extents;
mod lookup;
mod probe;
pub mod siblings;
mod side;
pub mod sideways;
mod stages;
pub use probe::columns;
pub use stages::{JoinBuild, JoinFilters};

use super::common::inputs::{join_output, pair_inputs};
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};
use brew_common::{Error, LogicalType, Result};
use brew_expr::{BoundSchema, ExprRef, Slice};
use brew_logical_planner::{BuildSide, JoinKind};
use std::sync::Arc;

/// Physical hash / nested-loop / positional / mark join (`Join`).
#[derive(Debug, Clone)]
pub struct Join {
    /// Pair of `[left, right]` physical input indices.
    pub inputs: [usize; 2],
    /// Join semantics (`INNER`, `LEFT`, `RIGHT`, `FULL`, `SEMI`, `ANTI`, `SINGLE`, `MARK`, `POSITIONAL`).
    pub kind: JoinKind,
    /// Original condition list, used only to check rewrite arity and logical proofs.
    pub conditions: Slice,
    /// Chosen build side (`Right` or `Left`).
    pub build: BuildSide,
    /// Current conditions, including hash keys and residual predicates.
    pub exprs: Vec<ExprRef>,
    /// Output layout.
    pub output: BoundSchema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for Join {
    fn input_order(&self) -> Option<crate::InputOrder> {
        Some(crate::InputOrder::BuildProbe(self.build))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_join(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::MultiInput
    }

    fn name(&self) -> &str {
        "Join"
    }

    fn explain_detail(&self) -> Option<String> {
        Some(format!("{} build={}", self.kind.keyword(), self.build.keyword()))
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
        let left = context.input(self.inputs[0])?;
        let right = context.input(self.inputs[1])?;
        let expected = join_output(self.kind, left.output(), right.output());
        if self.provided != Properties::combine(left.node.properties(), right.node.properties()) {
            return Err(Error::internal("physical properties disagree with inputs"));
        }
        if expected != self.output {
            return Err(Error::internal("physical Join schema disagrees with its inputs"));
        }
        if self.exprs.len() != self.conditions.len as usize {
            return Err(Error::internal("physical Join condition count disagrees with its source"));
        }
        if self
            .exprs
            .iter()
            .any(|&root| context.expressions.expr_type(root) != &LogicalType::Boolean)
        {
            return Err(Error::internal("physical Join condition must be BOOLEAN"));
        }
        // Even SEMI and ANTI read both sides, although they only return the left.
        if matches!(self.kind, JoinKind::Semi | JoinKind::Anti) {
            let both = BoundSchema::concat(left.output(), right.output());
            context.expressions.bind(&self.exprs, &both)?;
        } else {
            context.expressions.bind(&self.exprs, &self.output)?;
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let pair = pair_inputs(inputs, "Join")?;
        let left = context.input(pair[0])?;
        let right = context.input(pair[1])?;
        let mut updated = self.clone();
        updated.provided = Properties::combine(left.node.properties(), right.node.properties());
        updated.inputs = pair;
        updated.output = join_output(self.kind, left.output(), right.output());
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical Join expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        updated.validate(context)?;
        Ok(Arc::new(updated))
    }
}
