//! PostgreSQL array definitions retain catalog properties and explicitly captured entropy.
use crate::registry::{ScalarBindContext, ScalarFunctionBinding, ScalarFunctionFactory};
use brew_common::{Error, LogicalType, Result, Value, random::Generator};
use brew_expr::function::{
    ErrorBehavior, FunctionDescriptor, NullBehavior, ScalarFunction, Signature, Volatility,
};
use brew_vector::{Form, Vector};
use std::sync::Arc;
#[derive(Debug)]
pub(crate) struct Definition {
    pub name: Arc<str>,
    pub source: &'static str,
}
#[derive(Debug)]
struct Function {
    name: Arc<str>,
    source: &'static str,
    returns: LogicalType,
    strict: bool,
    random: Option<Arc<Generator>>,
}
impl Definition {
    fn selected(
        &self,
        signature: &Signature,
        random: Option<Arc<Generator>>,
    ) -> ScalarFunctionBinding {
        let strict = !crate::nested::pg_array::NULLS.contains(&self.source);
        let mut descriptor = FunctionDescriptor::scalar(
            self.name.as_ref(),
            signature.arguments.clone(),
            signature.returns.clone(),
        );
        descriptor.volatility = match brew_pgtypes::source_volatility(self.source) {
            b'v' => Volatility::Volatile,
            b's' => Volatility::Stable,
            _ => Volatility::Immutable,
        };
        if strict {
            descriptor.null_behavior = NullBehavior::Strict;
        }
        if random.is_some() {
            descriptor.side_effects = true;
            descriptor.parallel_safe = false;
            descriptor.retry_safe = false;
            descriptor.errors = ErrorBehavior::ExecutionOnly;
        }
        ScalarFunctionBinding {
            descriptor,
            implementation: Arc::new(Function {
                name: self.name.clone(),
                source: self.source,
                returns: signature.returns.clone(),
                strict,
                random,
            }),
        }
    }
}
impl ScalarFunctionFactory for Definition {
    fn bind(&self, signature: &Signature) -> Result<Option<ScalarFunctionBinding>> {
        Ok((!crate::nested::pg_array::VOLATILE.contains(&self.source))
            .then(|| self.selected(signature, None)))
    }
    fn bind_scoped(
        &self,
        signature: &Signature,
        context: ScalarBindContext<'_>,
    ) -> Result<Option<ScalarFunctionBinding>> {
        if !crate::nested::pg_array::VOLATILE.contains(&self.source) {
            return Ok(None);
        }
        let valid = match (self.source, signature.arguments.as_slice()) {
            ("array_shuffle", [array @ LogicalType::List(_)]) => array == &signature.returns,
            ("array_sample", [array @ LogicalType::List(_), LogicalType::Integer]) => {
                array == &signature.returns
            }
            _ => false,
        };
        if !valid {
            return Ok(None);
        }
        let source = context.session.random().ok_or_else(|| {
            Error::internal("array random function requires its connection source")
        })?;
        Ok(Some(self.selected(signature, Some(source.clone()))))
    }
}
impl Function {
    fn value(&self, args: &[Value]) -> Result<Value> {
        if self.strict && args.iter().any(Value::is_null) {
            return Ok(Value::Null);
        }
        crate::nested::pg_array::proc_with_source(
            self.source,
            args,
            &self.returns,
            self.random.as_deref(),
        )?
        .ok_or_else(|| Error::internal(format!("unrecognized array source {}", self.source)))
    }
}
impl ScalarFunction for Function {
    fn evaluate(&self, call: brew_expr::function::ScalarFunctionArgs<'_>) -> Result<Vector> {
        let args = call.arguments;
        let rows = call.rows;
        if rows == 0 {
            return Vector::from_values(self.returns.clone(), &[]);
        }
        let constant = args.iter().all(|arg| arg.form() == Form::Constant);
        let count = if constant { 1 } else { rows };
        if !constant {
            let left = args.first().map_or(Form::Flat, |a| a.form());
            crate::common::fallback::record(
                crate::common::fallback::Kernel::Scalar,
                left,
                args.get(1).map_or(left, |a| a.form()),
            );
        }
        let mut values = Vec::with_capacity(count);
        let mut operands = Vec::with_capacity(args.len());
        // row at a time: PostgreSQL array procedures retain the existing value computation path.
        for row in 0..count {
            operands.clear();
            for arg in args {
                operands.push(arg.try_value_at(row)?);
            }
            values.push(self.value(&operands)?);
        }
        if constant {
            Ok(Vector::constant(self.returns.clone(), values.remove(0), rows))
        } else {
            Vector::from_values(self.returns.clone(), &values)
        }
    }
    fn handles_strict_nulls(&self) -> bool {
        true
    }
    fn supports_compiled_vcall(&self) -> bool {
        self.random.is_none()
    }
    fn builtin_lowering(&self) -> Option<&str> {
        self.random.is_none().then_some(self.name.as_ref())
    }
}
