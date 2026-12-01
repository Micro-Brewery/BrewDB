//! PostgreSQL prosrc definitions retain their owning component's null and error semantics.
use brew_common::{Error, LogicalType, Result, SessionTimeZone, Value};
use brew_expr::{
    FunctionDescriptor, NullBehavior, ScalarFunction, ScalarFunctionBinding, ScalarFunctionFactory,
    Signature,
};
use brew_vector::{Form, Vector};
use std::sync::Arc;
pub(crate) type Evaluate = fn(&str, &[Value]) -> Result<Option<Value>>;
#[derive(Debug)]
pub(crate) struct PgDefinition {
    pub name: Arc<str>,
    pub source: &'static str,
    pub strict: bool,
    pub evaluate: Evaluate,
    pub volatility: brew_expr::Volatility,
}
#[derive(Debug)]
struct PgFunction {
    name: Arc<str>,
    source: &'static str,
    strict: bool,
    evaluate: Evaluate,
    returns: LogicalType,
    zone: SessionTimeZone,
}
impl PgDefinition {
    fn selected(&self, signature: &Signature, zone: SessionTimeZone) -> ScalarFunctionBinding {
        let mut descriptor = FunctionDescriptor::scalar(
            self.name.as_ref(),
            signature.arguments.clone(),
            signature.returns.clone(),
        );
        descriptor.volatility = self.volatility;
        if crate::pgdatetime::ZONED.contains(&self.source)
            && descriptor.volatility == brew_expr::Volatility::Immutable
        {
            descriptor.volatility = brew_expr::Volatility::Stable;
        }
        descriptor.null_behavior =
            if self.strict { NullBehavior::Strict } else { NullBehavior::CalledOnNull };
        ScalarFunctionBinding {
            descriptor,
            implementation: Arc::new(PgFunction {
                name: self.name.clone(),
                source: self.source,
                strict: self.strict,
                evaluate: self.evaluate,
                returns: signature.returns.clone(),
                zone,
            }),
        }
    }
}
impl ScalarFunctionFactory for PgDefinition {
    fn bind(&self, signature: &Signature) -> Result<Option<ScalarFunctionBinding>> {
        Ok(Some(self.selected(signature, SessionTimeZone::default())))
    }
    fn bind_scoped(
        &self,
        signature: &Signature,
        context: brew_expr::ScalarBindContext<'_>,
    ) -> Result<Option<ScalarFunctionBinding>> {
        // UTC is a value-only specialization and may share the signature cache.
        if context.session.session_time_zone().is_utc()
            || !crate::pgdatetime::ZONED.contains(&self.source)
        {
            return Ok(None);
        }

        Ok(Some(self.selected(signature, context.session.session_time_zone())))
    }
}
impl ScalarFunction for PgFunction {
    fn evaluate(&self, args: &[&Vector], rows: usize) -> Result<Vector> {
        if rows == 0 {
            return Vector::from_values(self.returns.clone(), &[]);
        }
        if crate::pgdatetime::ZONED.contains(&self.source)
            && let Some(answer) =
                crate::zoned::call_in_time_zone(self.name.as_ref(), args, &self.returns, self.zone)
        {
            return answer;
        }
        let constant = args.iter().all(|a| a.form() == Form::Constant);
        if !constant {
            let left = args.first().map_or(Form::Flat, |a| a.form());
            brew_functions_common::fallback::record(
                brew_functions_common::fallback::Kernel::Scalar,
                left,
                args.get(1).map_or(left, |a| a.form()),
            );
        }
        let mut values = Vec::with_capacity(if constant { 1 } else { rows });
        let mut operands = Vec::with_capacity(args.len());
        // row at a time: preserve the counted value fallback for unspecialized layouts.
        for row in 0..if constant { 1 } else { rows } {
            operands.clear();
            for a in args {
                operands.push(a.try_value_at(row)?);
            }
            let value = if self.strict && operands.iter().any(Value::is_null) {
                Value::Null
            } else {
                (self.evaluate)(self.source, &operands)
                    .map_err(Error::unplaced)?
                    .ok_or_else(|| Error::internal("unrecognized PostgreSQL scalar source"))?
            };
            values.push(value);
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
    fn builtin_lowering(&self) -> Option<&str> {
        (self.zone.is_utc() || !crate::pgdatetime::ZONED.contains(&self.source))
            .then_some(self.name.as_ref())
    }
    fn supports_compiled_vcall(&self) -> bool {
        true
    }
}

/// Immutable source properties come from the same pinned PostgreSQL declarations as SQL binding.
/// Caching these declarations shares no session or execution state between engine instances.
pub(crate) fn volatility(source: &str) -> brew_expr::Volatility {
    use brew_expr::Volatility;
    static SOURCES: std::sync::OnceLock<std::collections::HashMap<&'static str, Volatility>> =
        std::sync::OnceLock::new();
    SOURCES
        .get_or_init(|| {
            let mut sources = std::collections::HashMap::new();
            for procedure in brew_pgtypes::builtin_procs().iter().filter(|p| p.kind == b'f') {
                let value = match procedure.volatility {
                    b's' => Volatility::Stable,
                    b'v' => Volatility::Volatile,
                    _ => Volatility::Immutable,
                };
                sources
                    .entry(procedure.src)
                    .and_modify(|previous| {
                        if value == Volatility::Volatile
                            || (*previous == Volatility::Immutable && value == Volatility::Stable)
                        {
                            *previous = value;
                        }
                    })
                    .or_insert(value);
            }
            sources
        })
        .get(source)
        .copied()
        .unwrap_or(Volatility::Immutable)
}
