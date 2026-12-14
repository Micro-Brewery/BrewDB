//! Complete dedicated window definitions implement the shared expr contract.
use crate::registry::{WindowFunctionBinding, WindowFunctionFactory};
use crate::window::kind::Kind;
use brew_common::{Error, Result, Value};
use brew_expr::function::{Signature, WindowFrame, WindowFunction};
use brew_vector::Vector;
use std::sync::Arc;

#[derive(Debug)]
pub(crate) struct Definition {
    pub definition: &'static crate::window::signature::Definition,
}
#[derive(Debug)]
struct Function {
    definition: &'static crate::window::signature::Definition,
    signature: Signature,
}
impl WindowFunctionFactory for Definition {
    fn bind(&self, signature: &Signature) -> Result<Option<WindowFunctionBinding>> {
        if self.definition.resolve(&signature.arguments)? != *signature {
            return Ok(None);
        }
        let descriptor = self.definition.descriptor(
            brew_expr::function::FunctionKind::Window,
            signature,
            crate::window::signature::ALIASES,
        );
        Ok(Some(WindowFunctionBinding {
            descriptor,
            implementation: Arc::new(Function {
                definition: self.definition,
                signature: signature.clone(),
            }),
        }))
    }
}
impl Function {
    fn validate(&self, arguments: &[&Vector]) -> Result<usize> {
        let rows = arguments.first().map_or(0, |argument| argument.len());
        if arguments.len() != self.signature.arguments.len()
            || arguments
                .iter()
                .zip(&self.signature.arguments)
                .any(|(argument, ty)| argument.logical_type() != ty || argument.len() != rows)
        {
            return Err(Error::internal("window argument shape does not match its signature"));
        }
        Ok(rows)
    }
}
impl WindowFunction for Function {
    fn builtin_lowering(&self) -> Option<&str> {
        Some(self.definition.name)
    }
    fn evaluate_frame(&self, call: brew_expr::function::WindowFunctionArgs<'_>) -> Result<Value> {
        let arguments = call.arguments;
        let context = call.context;
        if call.return_field.logical_type != &self.signature.returns {
            return Err(Error::internal("window return field does not match its signature"));
        }
        let rows = self.validate(arguments)?;
        if context.row >= call.rows
            || (!arguments.is_empty()
                && (context.row >= rows
                    || match &context.frame {
                        WindowFrame::Range(range) => range.start > range.end || range.end > rows,
                        WindowFrame::Selected(selected) => selected.iter().any(|&row| row >= rows),
                    }))
            || context.position.row_number == 0
            || context.position.rank == 0
            || context.position.dense_rank == 0
        {
            return Err(Error::internal("window position is outside its input"));
        }
        if !arguments.is_empty() && rows != call.rows {
            return Err(Error::internal("window logical row count does not match its input"));
        }
        match self.definition.shape {
            Kind::Position(ranking) => {
                let argument = arguments.first().map(|argument| argument.value_at(context.row));
                crate::window::ranking::ranked(ranking, context.position, argument.as_ref())
            }
            Kind::Picked(pick) => {
                let count = arguments.get(1).map(|argument| argument.value_at(context.row));
                crate::window::value::picked(
                    pick,
                    count.as_ref(),
                    context.rules,
                    context.ignore_nulls,
                    || Ok(context.frame.rows()),
                    |_| false,
                    |row| arguments[0].value_at(row),
                )
            }
            Kind::Shifted(look) => {
                let count = arguments.get(1).map(|argument| argument.value_at(context.row));
                let Some(count) =
                    crate::window::value::offset(self.definition.name, count.as_ref())?
                else {
                    return Ok(Value::Null);
                };
                let row = crate::window::value::shifted_row(
                    look,
                    context.row,
                    count,
                    rows,
                    context.ignore_nulls,
                    |row| arguments[0].is_null_at(row),
                );
                Ok(match row {
                    Some(row) => arguments[0].value_at(row),
                    None => arguments
                        .get(2)
                        .map_or(Value::Null, |default| default.value_at(context.row)),
                })
            }
            Kind::Filled => Err(Error::internal("fill is answered a partition at a time")),
        }
    }
    fn evaluate_partition(
        &self,
        call: brew_expr::function::WindowPartitionArgs<'_>,
    ) -> Result<Option<Vector>> {
        let arguments = call.arguments;
        let order = call.order;
        if call.return_field.logical_type != &self.signature.returns || call.rows != order.len() {
            return Err(Error::internal("window partition metadata does not match its signature"));
        }
        if self.definition.shape != Kind::Filled {
            return Ok(None);
        }
        let rows = self.validate(arguments)?;
        if order.len() != rows {
            return Err(Error::internal("fill order shape does not match its input"));
        }
        let walk = (0..rows).collect::<Vec<_>>();
        let values = crate::window::fill::fill(
            rows,
            &walk,
            &self.signature.returns,
            |row| arguments[0].value_at(row),
            |row| crate::window::fill::placement(&order.value_at(row)),
        )?;
        Ok(Some(Vector::from_values(self.signature.returns.clone(), &values)?))
    }
}
