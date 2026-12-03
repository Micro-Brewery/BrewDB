//! Streaming projection nodes with scoped executable bindings.

use crate::validation::single_input;
use crate::{InputBindings, OperatorContext, PhysicalOperator, Properties, Schema};
use brew_common::{Error, Result};
use brew_expr::ExprRef;
use std::sync::Arc;

/// A selected projection; expressions and logical output identities retain their original owners.
#[derive(Debug, Clone)]
pub struct Project {
    /// Child physical node.
    pub input: usize,
    /// Expression roots in output order.
    pub exprs: Vec<ExprRef>,
    /// Executable bindings for the child's layout.
    pub bindings: InputBindings,
    /// Output fields and logical identities.
    pub output: Schema,
    /// Finite-input proof inherited from its child.
    pub provided: Properties,
}
impl PhysicalOperator for Project {
    fn name(&self) -> &str {
        "Project"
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
        if self.exprs.len() != self.output.width()
            || self
                .exprs
                .iter()
                .zip(self.output.fields())
                .any(|(&expr, field)| context.expressions.expr_type(expr) != &field.ty)
        {
            return Err(Error::internal(
                "physical projection schema does not match its expressions",
            ));
        }
        if self.provided != child.node.properties() {
            return Err(Error::internal("physical projection properties disagree with its input"));
        }
        context.expressions.validate(&self.exprs, child.output(), &self.bindings)
    }
    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let input = single_input(inputs)?;
        let child = context.input(input)?;
        let mut project = self.clone();
        project.input = input;
        project.provided = child.node.properties();
        project.bindings = context.expressions.bind(&project.exprs, child.output())?;
        project.validate(context)?;
        Ok(Arc::new(project))
    }
    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.output.width() {
            return Err(Error::internal("physical projection rewrite changed its output arity"));
        }
        let mut project = self.clone();
        project.exprs = roots.to_vec();
        let mut fields = self.output.fields().to_vec();
        for (field, &expr) in fields.iter_mut().zip(roots) {
            field.ty = context.expressions.expr_type(expr).clone();
        }
        project.output = Schema::new(fields, self.output.bindings().to_vec())?;
        project.bindings = context.expressions.bind(roots, context.input(self.input)?.output())?;
        project.validate(context)?;
        Ok(Arc::new(project))
    }
}
