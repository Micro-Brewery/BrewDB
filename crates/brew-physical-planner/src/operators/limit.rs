//! Physical row-limit operators (`Limit`, `LimitPercent`, `LimitTies`).

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{ExprRef, Slice};
use brew_logical_planner::{Bound, Share};

use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties, Schema};

/// Streaming row-count limit and offset.
#[derive(Debug, Clone)]
pub struct Limit {
    /// Child physical node.
    pub input: usize,
    /// Row count bound (fixed or dynamic column).
    pub count: Bound,
    /// Offset bound (fixed or dynamic column).
    pub offset: Bound,
    /// Dynamic bound expressions owned by this operator.
    pub exprs: Vec<ExprRef>,
    /// Output layout inherited from child.
    pub output: Schema,
    /// Properties inherited from child.
    pub provided: Properties,
}

impl PhysicalOperator for Limit {
    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_limit(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Streaming
    }

    fn name(&self) -> &str {
        "Limit"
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
        let child = context.input(self.input)?;
        if child.output() != &self.output {
            return Err(Error::internal("physical Limit schema disagrees with its input"));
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
        updated.output = child.output().clone();
        updated.provided = child.node.properties();
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical Limit expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}

/// Pipeline-breaking percentage limit (`LIMIT p PERCENT`).
#[derive(Debug, Clone)]
pub struct LimitPercent {
    /// Child physical node.
    pub input: usize,
    /// Share of input rows to keep (`0..=100`).
    pub percent: Share,
    /// Offset bound.
    pub offset: Bound,
    /// Dynamic bound/share expressions owned by this operator.
    pub exprs: Vec<ExprRef>,
    /// Output layout inherited from child.
    pub output: Schema,
    /// Properties inherited from child.
    pub provided: Properties,
}

impl PhysicalOperator for LimitPercent {
    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_limit_percent(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Breaker
    }

    fn name(&self) -> &str {
        "LimitPercent"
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
        let child = context.input(self.input)?;
        if child.output() != &self.output {
            return Err(Error::internal("physical LimitPercent schema disagrees with its input"));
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
        updated.output = child.output().clone();
        updated.provided = child.node.properties();
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical LimitPercent expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}

/// Streaming limit over sorted rows preserving ties on `keys` (`FETCH FIRST n ROWS WITH TIES`).
#[derive(Debug, Clone)]
pub struct LimitTies {
    /// Child physical node.
    pub input: usize,
    /// Sort keys slice defining tie equivalence.
    pub keys: Slice,
    /// Row count bound before ties.
    pub count: Bound,
    /// Offset bound.
    pub offset: Bound,
    /// Expressions owned by this operator (key expressions and any dynamic bounds).
    pub exprs: Vec<ExprRef>,
    /// Output layout inherited from child.
    pub output: Schema,
    /// Properties inherited from child.
    pub provided: Properties,
}

impl PhysicalOperator for LimitTies {
    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_limit_ties(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Streaming
    }

    fn name(&self) -> &str {
        "LimitTies"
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
        let child = context.input(self.input)?;
        if child.output() != &self.output {
            return Err(Error::internal("physical LimitTies schema disagrees with its input"));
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
        updated.output = child.output().clone();
        updated.provided = child.node.properties();
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical LimitTies expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}
