//! Session-dependent table scan expressions and lateral table-function operator.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{ExprRef, Slice, StrRef};

use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties, Schema};

/// Arguments evaluated when preparing a series or a metadata cursor.
#[derive(Debug, Clone)]
pub struct TableFunction {
    /// Table index introduced by this table function call.
    pub index: u32,
    /// Canonical lowercase function name token.
    pub function: StrRef,
    /// Implementation chosen at binding.
    pub execution: brew_functions::table::TableExecution,
    /// Human-readable function name for EXPLAIN and diagnostics.
    pub function_name: String,
    /// Positional argument expressions slice.
    pub args: Slice,
    /// Named option keys slice.
    pub options: Slice,
    /// Named option value expressions slice.
    pub settings: Slice,
    /// Output columns slice.
    pub columns: Slice,
    /// Whether `WITH ORDINALITY` is active.
    pub ordinality: bool,
    /// All argument and setting expression roots.
    pub exprs: Vec<ExprRef>,
}

/// Physical lateral table-function operator (`LateralFunction`: `unnest`, `json_each`, `range(t.n)`).
#[derive(Debug, Clone)]
pub struct LateralFunction {
    /// Child physical node.
    pub input: usize,
    /// Table index introduced by the lateral function's columns.
    pub index: u32,
    /// Canonical lowercase function name token.
    pub function: StrRef,
    /// Implementation chosen at binding.
    pub execution: brew_functions::table::TableExecution,
    /// Human-readable function name for EXPLAIN.
    pub function_name: String,
    /// Positional argument expressions slice.
    pub args: Slice,
    /// Named option keys slice.
    pub options: Slice,
    /// Named option value expressions slice.
    pub settings: Slice,
    /// Output columns slice appended after input columns.
    pub columns: Slice,
    /// Whether `WITH ORDINALITY` is active.
    pub ordinality: bool,
    /// All argument and setting expression roots.
    pub exprs: Vec<ExprRef>,
    /// Output layout (input columns followed by function output columns).
    pub output: Schema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for LateralFunction {
    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_lateral_function(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Streaming
    }

    fn name(&self) -> &str {
        "LateralFunction"
    }

    fn explain_detail(&self) -> Option<String> {
        Some(self.function_name.clone())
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
        if self.output.width() != child.output().width() + self.columns.len as usize {
            return Err(Error::internal(
                "physical LateralFunction output width disagrees with input+columns",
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
            return Err(Error::internal(
                "physical LateralFunction expression rewrite changed arity",
            ));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}
