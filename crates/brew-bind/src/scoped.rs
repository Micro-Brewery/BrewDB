//! Binding adapters hand explicit services to the owning function definition.
use crate::binder::Binder;
use brew_common::{Error, LogicalType, Result};
use brew_plan::{Expr, ExprRef};
use std::sync::Arc;
impl Binder<'_> {
    pub(crate) fn scoped_scalar(
        &mut self,
        name: &str,
        arguments: &[ExprRef],
        returns: LogicalType,
        sequence: Option<Arc<brew_common::sequence::Counter>>,
    ) -> Result<ExprRef> {
        let functions = match &self.functions {
            Some(functions) => functions.clone(),
            None => brew_functions_scalar::context_functions()?,
        };
        let signature = brew_expr::function::Signature {
            arguments: arguments.iter().map(|&arg| self.plan().expr_type(arg).clone()).collect(),
            returns: returns.clone(),
        };
        let context = brew_expr::function::ScalarBindContext {
            session: self.session,
            sequence: sequence.as_ref(),
        };
        let selected = functions
            .bind_scoped_scalar(name, &signature, context)?
            .ok_or_else(|| Error::internal(format!("no scoped implementation for {name}")))?;
        let name = self.plan_mut().bind_function(selected);
        let args = self.plan_mut().add_expr_list(arguments);
        Ok(self.add_expr(Expr::Function { name, args }, returns))
    }
}
