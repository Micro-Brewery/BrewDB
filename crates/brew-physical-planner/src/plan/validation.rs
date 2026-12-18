//! Operator-scoped binding and validation over the existing expression owner.

use crate::{ExpressionBinder, InputBindings};
use brew_common::{Error, LogicalType, Result};
use brew_expr::{AggregateExpr, BoundSchema, ExprAccess, ExprRef};

pub(crate) struct Expressions<'a, E>(pub &'a E);
impl<E: ExprAccess> ExpressionBinder for Expressions<'_, E> {
    fn source(&self) -> Result<&dyn ExprAccess> {
        Ok(self.0)
    }
    fn expr_type(&self, expr: ExprRef) -> &LogicalType {
        self.0.expr_type(expr)
    }
    fn bind(&self, roots: &[ExprRef], input: &BoundSchema) -> Result<InputBindings> {
        InputBindings::resolve(self.0, roots, input)
    }
    fn bind_aggregate(
        &self,
        groups: &[ExprRef],
        calls: &[ExprRef],
        input: &BoundSchema,
    ) -> Result<InputBindings> {
        let mut roots = groups.to_vec();
        for &root in calls {
            let call = self
                .0
                .expr_as::<AggregateExpr>(root)
                .ok_or_else(|| Error::internal("physical Aggregate expected an aggregate call"))?;
            roots.extend_from_slice(self.0.expr_list(call.args));
            if let Some(filter) = call.filter {
                if self.expr_type(filter) != &LogicalType::Boolean {
                    return Err(Error::internal("physical Aggregate FILTER must be BOOLEAN"));
                }
                roots.push(filter);
            }
        }
        self.bind(&roots, input)
    }
    fn validate(
        &self,
        roots: &[ExprRef],
        input: &BoundSchema,
        bindings: &InputBindings,
    ) -> Result<()> {
        bindings.validate(self.0, roots, input)
    }
}

pub(crate) fn single_input(inputs: &[usize]) -> Result<usize> {
    match inputs {
        [input] => Ok(*input),
        _ => Err(Error::internal("physical unary operator requires one input")),
    }
}

/// A relation introduces consecutive bindings after any columns it passes through.
/// An unchanged width alone cannot establish which input column a slot carries.
pub(crate) fn validate_output(
    output: &BoundSchema,
    input: &BoundSchema,
    index: u32,
    width: usize,
) -> Result<()> {
    if output.width() != input.width() + width
        || !output.fields().starts_with(input.fields())
        || !output.bindings().starts_with(input.bindings())
        || input.bindings().iter().any(|binding| binding.table == index)
        || output.bindings()[input.width()..]
            .iter()
            .zip(0..width)
            .any(|(binding, column)| binding.table != index || binding.column as usize != column)
    {
        return Err(Error::internal("physical output disagrees with its input or column bindings"));
    }
    Ok(())
}

/// A table function was selected for a particular argument signature. Only a
/// runtime invocation evaluates named settings again when opening the scan.
pub(crate) fn bind_table_arguments(
    binder: &dyn ExpressionBinder,
    input: &BoundSchema,
    roots: &[ExprRef],
    args: brew_expr::Slice,
    settings: brew_expr::Slice,
    runtime_settings: bool,
) -> Result<()> {
    if roots.len() != args.len as usize + settings.len as usize {
        return Err(Error::internal("invalid table function argument count"));
    }
    let source = binder.source()?;
    let named = source.expr_list(settings);
    if !runtime_settings && &roots[args.len as usize..] != named {
        return Err(Error::not_implemented(
            "changing bound table function settings requires replanning",
        ));
    }
    if source
        .expr_list(args)
        .iter()
        .chain(named)
        .zip(roots)
        .any(|(&old, &new)| source.expr_type(old) != source.expr_type(new))
    {
        return Err(Error::internal("physical table function argument type changed"));
    }
    binder.bind(roots, input)?;
    Ok(())
}
