//! Complete dedicated window definitions implement the shared expr contract.
use crate::kind::Kind;
use brew_common::{Error, Result, Value};
use brew_expr::function::{
    FunctionDescriptor, Signature, WindowContext, WindowFrame, WindowFunction,
    WindowFunctionBinding, WindowFunctionFactory,
};
use brew_vector::Vector;
use std::sync::Arc;

#[derive(Debug)]
pub(crate) struct Definition {
    pub definition: &'static crate::signature::Definition,
}
#[derive(Debug)]
struct Function {
    definition: &'static crate::signature::Definition,
    signature: Signature,
}
impl WindowFunctionFactory for Definition {
    fn bind(&self, signature: &Signature) -> Result<Option<WindowFunctionBinding>> {
        if self.definition.resolve(&signature.arguments)? != *signature {
            return Ok(None);
        }
        let mut descriptor = FunctionDescriptor::window(
            self.definition.name,
            signature.arguments.clone(),
            signature.returns.clone(),
        );
        descriptor.aliases = crate::signature::ALIASES
            .iter()
            .filter(|(_, name)| *name == self.definition.name)
            .map(|(alias, _)| (*alias).to_owned())
            .collect();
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
    fn evaluate_frame(&self, arguments: &[&Vector], context: &WindowContext<'_>) -> Result<Value> {
        let rows = self.validate(arguments)?;
        if (!arguments.is_empty()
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
        match self.definition.kind {
            Kind::Position(ranking) => {
                let argument = arguments.first().map(|argument| argument.value_at(context.row));
                crate::ranking::ranked(ranking, context.position, argument.as_ref())
            }
            Kind::Picked(pick) => {
                let count = arguments.get(1).map(|argument| argument.value_at(context.row));
                crate::value::picked(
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
                let Some(count) = crate::value::offset(self.definition.name, count.as_ref())?
                else {
                    return Ok(Value::Null);
                };
                let row = crate::value::shifted_row(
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
    fn evaluate_partition(&self, arguments: &[&Vector], order: &Vector) -> Result<Option<Vector>> {
        if self.definition.kind != Kind::Filled {
            return Ok(None);
        }
        let rows = self.validate(arguments)?;
        if order.len() != rows {
            return Err(Error::internal("fill order shape does not match its input"));
        }
        let walk = (0..rows).collect::<Vec<_>>();
        let values = crate::fill::fill(
            rows,
            &walk,
            &self.signature.returns,
            |row| arguments[0].value_at(row),
            |row| crate::fill::placement(&order.value_at(row)),
        )?;
        Ok(Some(Vector::from_values(self.signature.returns.clone(), &values)?))
    }
}
