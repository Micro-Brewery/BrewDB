//! Streaming filters and markers for predicates evaluated by a selected scan.

use crate::validation::single_input;
use crate::{
    FilterMode, InputBindings, OperatorContext, PhysicalOperator, Properties, Scan, Schema,
};
use brew_common::{Error, LogicalType, Result};
use brew_expr::ExprRef;
use std::sync::Arc;

/// A filter with fixed placement, scoped executable inputs and an inherited layout.
#[derive(Debug, Clone)]
pub struct Filter {
    /// Child physical node.
    pub input: usize,
    /// Original predicate, retained for source mapping even when the scan evaluates it.
    pub predicate: ExprRef,
    /// Executable predicate bindings for this input.
    pub bindings: InputBindings,
    /// Selected evaluation placement.
    pub mode: FilterMode,
    /// Actual input-preserving output layout.
    pub output: Schema,
    /// Provided properties inherited from the input.
    pub provided: Properties,
}

impl PhysicalOperator for Filter {
    fn name(&self) -> &str {
        if self.mode == FilterMode::Scan { "Filter (in Scan)" } else { "Filter" }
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
        // The scan owns fused predicate evaluation and rewrites it exactly once.
        if self.mode == FilterMode::Scan { &[] } else { std::slice::from_ref(&self.predicate) }
    }
    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        let child = context.input(self.input)?;
        if self.output != *child.output()
            || self.provided != child.node.properties()
            || context.expressions.expr_type(self.predicate) != &LogicalType::Boolean
        {
            return Err(Error::internal(
                "physical filter schema, properties or predicate type is invalid",
            ));
        }
        context.expressions.validate(&[self.predicate], child.output(), &self.bindings)?;
        if self.mode == FilterMode::Scan {
            let predicate = child.node.downcast_ref::<Scan>().and_then(|s| s.predicate.as_ref());
            if !predicate
                .is_some_and(|p| p.logical == context.logical && p.predicate == self.predicate)
            {
                return Err(Error::internal("physical filter placement disagrees with its scan"));
            }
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
        let mut filter = self.clone();
        filter.input = input;
        filter.output = child.output().clone();
        filter.provided = child.node.properties();
        if filter.mode == FilterMode::Scan {
            filter.predicate = child
                .node
                .downcast_ref::<Scan>()
                .and_then(|s| s.predicate.as_ref())
                .ok_or_else(|| Error::internal("fused filter lost its scan predicate"))?
                .predicate;
        }
        filter.bindings = context.expressions.bind(&[filter.predicate], &filter.output)?;
        filter.validate(context)?;
        Ok(Arc::new(filter))
    }
    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if self.mode == FilterMode::Scan {
            if !roots.is_empty() {
                return Err(Error::internal("a fused predicate must be rewritten on its scan"));
            }
            return self.with_new_inputs(self.inputs(), context);
        }
        let [predicate] = roots else {
            return Err(Error::internal("physical filter requires one predicate"));
        };
        let mut filter = self.clone();
        filter.predicate = *predicate;
        filter.bindings = context.expressions.bind(roots, context.input(self.input)?.output())?;
        filter.validate(context)?;
        Ok(Arc::new(filter))
    }
}
