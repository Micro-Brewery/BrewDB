//! Plan/schema preparation and body evaluation for higher-order collection calls.
//! Collection computation belongs to brew-functions-nested; this adapter owns expression bindings.

use crate::Schema;
use brew_common::{Error, Field, LogicalType, Result};
use brew_expr::function::LambdaFunction;
use brew_functions::nested::lambda::Kind;
use brew_logical_planner::{ColumnBinding, ExprRef, InputExpr, LambdaExpr, LambdaParamExpr, Slice};
use brew_vector::{Chunk, Vector};
pub(crate) fn lambda_call(
    plan: &impl brew_expr::ExprAccess,
    args: Slice,
) -> Option<(ExprRef, Vec<ExprRef>)> {
    let is_lambda = |lambda: ExprRef| plan.is_expr::<LambdaExpr>(lambda);
    let args = plan.expr_list(args);
    match args {
        [lambda, rest @ ..] if is_lambda(*lambda) => Some((*lambda, rest.to_vec())),
        [list, lambda, rest @ ..] if is_lambda(*lambda) && rest.len() <= 1 => {
            Some((*lambda, [*list].into_iter().chain(rest.iter().copied()).collect()))
        }
        _ => None,
    }
}
#[derive(Debug)]
pub(crate) struct Lambda {
    schema: Schema,
    implementation: brew_functions::nested::lambda::Lambda,
}
impl Lambda {
    pub(crate) fn new(
        plan: &impl brew_expr::ExprAccess,
        name: &str,
        lambda: ExprRef,
        inputs: &[ExprRef],
        schema: &Schema,
    ) -> Result<Self> {
        let kind = Kind::of(name)
            .ok_or_else(|| Error::internal(format!("{name} does not take a lambda")))?;
        let Some(&LambdaExpr { table, params, body }) = plan.expr_as::<LambdaExpr>(lambda) else {
            return Err(Error::internal("a lambda call without a lambda"));
        };
        let names = plan.name_list(params);
        let body_type = plan.expr_type(body).clone();
        let mut types = if kind == Kind::Invoke {
            inputs.iter().map(|&input| plan.expr_type(input).clone()).collect()
        } else {
            let list = inputs.first().copied();
            let Some(LogicalType::List(element)) = list.map(|list| plan.expr_type(list)) else {
                return Err(Error::internal(format!("{name} over something other than a list")));
            };
            match kind {
                Kind::Reduce => vec![body_type.clone(), (**element).clone(), LogicalType::BigInt],
                _ => vec![(**element).clone(), LogicalType::BigInt],
            }
        };
        read_types(plan, body, table, &mut types);
        let mut fields = Vec::with_capacity(names.len());
        let mut bindings = Vec::with_capacity(names.len());
        for (at, (&name, ty)) in names.iter().zip(types).enumerate() {
            fields.push(Field::new(plan.string(name), ty));
            bindings.push(ColumnBinding::new(table, at as u32));
        }
        let mut captured = vec![false; schema.width()];
        plan.read_columns(body, &mut |_, binding| {
            if let Some(position) = schema.position_of(binding) {
                captured[position] = true;
            }
        });
        brew_expr::visit_expr(plan, body, &mut |reference| {
            if let Some(input) = plan.expr_as::<InputExpr>(reference)
                && let Some(flag) = captured.get_mut(input.index as usize)
            {
                *flag = true;
            }
            brew_expr::VisitControl::Continue
        });
        plan.read_parameters(body, &mut |binding| {
            if let Some(position) = schema.position_of(binding) {
                captured[position] = true;
            }
        });
        let schema = Schema::concat(schema, &Schema::new(fields, bindings)?);
        let implementation = brew_functions::nested::lambda::Lambda::new(
            kind,
            schema.fields().iter().map(|field| field.ty.clone()).collect(),
            captured,
            names.len(),
            body_type,
        )?;
        Ok(Self { schema, implementation })
    }
    pub(crate) fn schema(&self) -> &Schema {
        &self.schema
    }
    pub(crate) fn run(
        &self,
        inputs: &[&Vector],
        chunk: &Chunk,
        body: &mut dyn FnMut(&Chunk) -> Result<Vector>,
    ) -> Result<Vector> {
        self.implementation.evaluate(inputs, chunk, body)
    }
}
fn read_types(
    plan: &impl brew_expr::ExprAccess,
    expr: ExprRef,
    table: u32,
    types: &mut [LogicalType],
) {
    if let Some(param) = plan.expr_as::<LambdaParamExpr>(expr)
        && param.binding.table == table
        && let Some(slot) = types.get_mut(param.binding.column as usize)
    {
        *slot = plan.expr_type(expr).clone();
    }
    plan.for_each_operand(expr, &mut |operand| read_types(plan, operand, table, types));
}
