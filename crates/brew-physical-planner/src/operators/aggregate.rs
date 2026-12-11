//! Physical aggregation operators (`Aggregate`, `Consistent`).

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{ExprRef, Slice};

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
