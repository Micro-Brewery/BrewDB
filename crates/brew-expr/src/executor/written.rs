//! Writing a bound expression back out the way an error message quotes it.
//!
//! One message in the engine names the expression it failed in rather than the values it failed on,
//! which is division by zero, and the expression it names is the bound one. That means the casts the
//! binder inserted are in the text, a column is the name its operator produces rather than the name
//! the query wrote, and a literal is the value it was folded to. `SELECT a // 0 FROM t` says
//! `(a // 0)` and `SELECT a::DOUBLE // 0.0 FROM t` says `(CAST(a AS DOUBLE) // 0.0)`, both measured.
//!
//! This is the third way an expression is written in this engine and the three are not
//! interchangeable. The plan dump in `brew-plan` annotates every node with its type, because a dump
//! that cannot be read back without a catalog is not a dump. The column namer in `brew-parser` writes
//! the text as the user typed it, because that is what goes in the result header. This one writes
//! what DuckDB's `ToString` writes, because the reader is somebody comparing two engines' error
//! messages.

use std::fmt::{self, Write};

use crate::{
    AggregateExpr, BoundExprVisitor, CaseExpr, CastExpr, ColumnBinding, ColumnExpr, CompareExpr,
    ConjunctionExpr, ConstantExpr, ExprRef, Expression, FunctionExpr, InputExpr, LambdaExpr,
    LambdaParamExpr, WindowExpr,
};
use brew_common::{Field, LogicalType, Value};

use crate::BoundSchema;

/// How this bound expression is written in an error message.
#[must_use]
pub fn written(plan: &impl crate::ExprAccess, expr: ExprRef, schema: &BoundSchema) -> String {
    let mut out = String::new();
    // A `String` is not a writer that can fail, so the result of writing into one says nothing.
    // Dropped rather than unwrapped, because the caller is an error message and an error message is
    // not worth a panic.
    let _ = form(plan, &mut out, expr, schema);
    out
}

fn form<W: Write>(
    plan: &impl crate::ExprAccess,
    out: &mut W,
    expr: ExprRef,
    schema: &BoundSchema,
) -> fmt::Result {
    struct Formatter<'a, P, W> {
        plan: &'a P,
        out: &'a mut W,
        expr: ExprRef,
        schema: &'a BoundSchema,
        result: fmt::Result,
    }
    impl<P: crate::ExprAccess, W: Write> BoundExprVisitor for Formatter<'_, P, W> {
        fn visit_input(&mut self, node: &InputExpr) {
            self.result = match self.schema.fields().get(node.index as usize) {
                Some(field) => self.out.write_str(&field.name),
                None => write!(self.out, "$input.{}", node.index),
            };
        }
        fn visit_column(&mut self, node: &ColumnExpr) {
            let binding = node.binding;
            self.result = match self.schema.position_of(binding) {
                Some(position) => self.out.write_str(&self.schema.fields()[position].name),
                // Unreachable from a message, since an expression over a column the schema does not
                // have fails before it computes anything. Written the way the plan dump writes it
                // rather than panicked on, because no error message is worth a panic.
                None => write!(self.out, "#{}.{}", binding.table, binding.column),
            };
        }
        // An interval is the one constant that is quoted and cast rather than written plain, which
        // is `'1 day'::INTERVAL`. It is also the only constant of its kind that can reach a
        // message at all: every other non numeric type is folded away before the division that
        // would name it, and dividing an interval by zero is the one division of a non number
        // there is. Measured for #393.
        fn visit_constant(&mut self, node: &ConstantExpr) {
            self.result = match self.plan.value(node.value) {
                held @ Value::Interval { .. } => write!(self.out, "'{held}'::INTERVAL"),
                held => write!(self.out, "{held}"),
            };
        }
        fn visit_cast(&mut self, node: &CastExpr) {
            self.result = (|| {
                self.out.write_str(if node.try_cast { "TRY_CAST(" } else { "CAST(" })?;
                form(self.plan, self.out, node.input, self.schema)?;
                write!(self.out, " AS {})", self.plan.expr_type(self.expr))
            })();
        }
        fn visit_compare(&mut self, node: &CompareExpr) {
            self.result = (|| {
                self.out.write_char('(')?;
                form(self.plan, self.out, node.left, self.schema)?;
                write!(self.out, " {} ", node.op.symbol())?;
                form(self.plan, self.out, node.right, self.schema)?;
                self.out.write_char(')')
            })();
        }
        fn visit_conjunction(&mut self, node: &ConjunctionExpr) {
            self.result = (|| {
                self.out.write_char('(')?;
                for (position, &child) in self.plan.expr_list(node.children).iter().enumerate() {
                    if position > 0 {
                        write!(self.out, " {} ", node.op.keyword())?;
                    }
                    form(self.plan, self.out, child, self.schema)?;
                }
                self.out.write_char(')')
            })();
        }
        fn visit_function(&mut self, node: &FunctionExpr) {
            self.result = call(
                self.plan,
                self.out,
                self.plan.function_name(node.name),
                node.args,
                self.schema,
            );
        }
        fn visit_aggregate(&mut self, node: &AggregateExpr) {
            self.result = call(
                self.plan,
                self.out,
                self.plan.function_name(node.name),
                node.args,
                self.schema,
            );
        }
        fn visit_window(&mut self, node: &WindowExpr) {
            self.result = call(
                self.plan,
                self.out,
                self.plan.function_name(node.name),
                node.args,
                self.schema,
            );
        }
        fn visit_case(&mut self, node: &CaseExpr) {
            self.result = (|| {
                self.out.write_str("CASE")?;
                for arm in self.plan.arm_list(node.arms) {
                    self.out.write_str(" WHEN ")?;
                    form(self.plan, self.out, arm.when, self.schema)?;
                    self.out.write_str(" THEN ")?;
                    form(self.plan, self.out, arm.then, self.schema)?;
                }
                if let Some(otherwise) = node.otherwise {
                    self.out.write_str(" ELSE ")?;
                    form(self.plan, self.out, otherwise, self.schema)?;
                }
                self.out.write_str(" END")
            })();
        }
        // The body is run over the parameters as columns of their own, and when the message comes
        // from inside it the schema it was given has them under their names. From outside, the
        // lambda puts them there itself.
        fn visit_lambda_param(&mut self, node: &LambdaParamExpr) {
            let binding = node.binding;
            self.result = match self.schema.position_of(binding) {
                Some(position) => self.out.write_str(&self.schema.fields()[position].name),
                None => write!(self.out, "@{}.{}", binding.table, binding.column),
            };
        }
        fn visit_lambda(&mut self, node: &LambdaExpr) {
            self.result = (|| {
                let names = self.plan.name_list(node.params);
                self.out.write_str("(lambda ")?;
                let mut fields = Vec::with_capacity(names.len());
                let mut bindings = Vec::with_capacity(names.len());
                for (at, &name) in names.iter().enumerate() {
                    if at > 0 {
                        self.out.write_str(", ")?;
                    }
                    self.out.write_str(self.plan.string(name))?;
                    fields.push(Field::new(self.plan.string(name), LogicalType::Null));
                    bindings.push(ColumnBinding::new(node.table, at as u32));
                }
                self.out.write_str(": ")?;
                match BoundSchema::new(fields, bindings) {
                    Ok(inner) => form(
                        self.plan,
                        self.out,
                        node.body,
                        &BoundSchema::concat(self.schema, &inner),
                    )?,
                    Err(_) => form(self.plan, self.out, node.body, self.schema)?,
                }
                self.out.write_char(')')
            })();
        }
        fn visit_extension(&mut self, node: &dyn Expression) {
            self.result = (|| {
                let mut formatted = String::new();
                node.format_expr(self.plan.as_access(), self.expr, &mut formatted)?;
                self.out.write_str(&formatted)
            })();
        }
    }
    let mut visitor = Formatter { plan, out, expr, schema, result: Ok(()) };
    plan.expression(expr).accept(&mut visitor);
    visitor.result
}

/// A binary operator goes between its operands and everything else goes in front of them.
///
/// Whether a name is an operator is the first character and nothing else: every operator in the
/// catalog is punctuation and every named function starts with a letter, so there is no table to
/// consult. Only the binary case is written between, which is measured rather than assumed: `a // 0`
/// comes out as `(a // 0)` and unary minus comes out as `-(a)`, brackets and all, the same as a call
/// to a function whose name happens to be a dash.
fn call<W: Write>(
    plan: &impl crate::ExprAccess,
    out: &mut W,
    name: &str,
    args: crate::Slice,
    schema: &BoundSchema,
) -> fmt::Result {
    let name = match name {
        "__brew_checked_slash" => "/",
        "__brew_checked_remainder" => "%",
        "__brew_pg_float_add" => "+",
        "__brew_pg_float_subtract" => "-",
        "__brew_pg_float_multiply" => "*",
        "__brew_pg_float_divide" => "/",
        "__brew_divide" => "divide",
        "__brew_mod" => "mod",
        other => other,
    };
    let operator = !name.starts_with(|first: char| first.is_alphabetic() || first == '_');
    let args = plan.expr_list(args);
    match (operator, args) {
        (true, [left, right]) => {
            out.write_char('(')?;
            form(plan, out, *left, schema)?;
            write!(out, " {name} ")?;
            form(plan, out, *right, schema)?;
            out.write_char(')')
        }
        _ => {
            write!(out, "{name}(")?;
            for (position, &arg) in args.iter().enumerate() {
                if position > 0 {
                    out.write_str(", ")?;
                }
                form(plan, out, arg, schema)?;
            }
            out.write_char(')')
        }
    }
}
