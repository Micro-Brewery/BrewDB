//! Binding adapters hand explicit services to the owning function definition.
use crate::bind::binder::Binder;
use crate::plan::{ExprRef, FunctionExpr};
use brew_common::{Error, LogicalType, Result};
use std::sync::Arc;
impl Binder<'_> {
    /// Bind the aggregate owner after SQL casts, literal typing and ordering/export decoration.
    pub(crate) fn aggregate_name(
        &mut self,
        name: &str,
        arguments: &[ExprRef],
        returns: &LogicalType,
    ) -> Result<crate::plan::StrRef> {
        let functions = match &self.context.bind.functions {
            Some(view) => view.clone(),
            None => brew_functions::aggregate::builtin_functions()?,
        };
        let signature = brew_expr::function::Signature {
            arguments: arguments.iter().map(|&a| self.plan().expr_type(a).clone()).collect(),
            returns: returns.clone(),
        };
        let base = brew_functions::aggregate::registration::base_name(name);
        let options =
            brew_functions::aggregate::registration::native_options(name, arguments.len())?;
        // A standalone caller may provide only extension/scalar registrations. Preserve its
        // access to builtin aggregates while still retaining the aggregate owner's typed lease.
        let selected = match functions.bind_aggregate(base, &signature, &options)? {
            Some(selected) => selected,
            None => brew_functions::aggregate::builtin_functions()?
                .bind_aggregate(base, &signature, &options)?
                .ok_or_else(|| {
                    Error::internal(format!("no aggregate implementation for {name}"))
                })?,
        };
        Ok(self.plan_mut().bind_function(selected))
    }
    /// Select the dedicated window implementation after dialect typing and final casts.
    pub(crate) fn window_name(
        &mut self,
        name: &str,
        arguments: &[ExprRef],
        returns: &LogicalType,
    ) -> Result<crate::plan::StrRef> {
        let functions = match &self.context.bind.functions {
            Some(view) => view.clone(),
            None => brew_functions::window::builtin_functions()?,
        };
        let signature = brew_expr::function::Signature {
            arguments: arguments.iter().map(|&a| self.plan().expr_type(a).clone()).collect(),
            returns: returns.clone(),
        };
        let selected = match functions.bind_window(name, &signature)? {
            Some(selected) => selected,
            None => brew_functions::window::builtin_functions()?
                .bind_window(name, &signature)?
                .ok_or_else(|| Error::internal(format!("no window implementation for {name}")))?,
        };
        Ok(self.plan_mut().bind_function(selected))
    }
    pub(crate) fn scoped_scalar(
        &mut self,
        name: &str,
        arguments: &[ExprRef],
        returns: LogicalType,
        sequence: Option<Arc<brew_common::sequence::Counter>>,
    ) -> Result<ExprRef> {
        let functions = match &self.context.bind.functions {
            Some(functions) => functions.clone(),
            None => brew_functions::scalar::context_functions()?,
        };
        let signature = brew_expr::function::Signature {
            arguments: arguments.iter().map(|&arg| self.plan().expr_type(arg).clone()).collect(),
            returns: returns.clone(),
        };
        let context = brew_functions::common::ScalarBindContext {
            session: self.context.bind.session,
            sequence: sequence.as_ref(),
        };
        let selected = functions
            .bind_scoped_scalar(name, &signature, context)?
            .ok_or_else(|| Error::internal(format!("no scoped implementation for {name}")))?;
        let name = self.plan_mut().bind_function(selected);
        let args = self.plan_mut().add_expr_list(arguments);
        Ok(self.add_expression(FunctionExpr { name, args }, returns))
    }
}
