//! PostgreSQL sleep captures an explicit session cancellation capability.
use brew_common::{LogicalType, Result, Value};
use brew_expr::function::{
    ErrorBehavior, FunctionDescriptor, FunctionRegistry, ScalarBindContext, ScalarFunction,
    ScalarFunctionBinding, ScalarFunctionFactory, Signature, Volatility,
};
use brew_vector::Vector;
use std::sync::Arc;
use std::time::{Duration, Instant};
#[derive(Debug)]
pub(crate) struct Sleep;
#[derive(Debug)]
struct Wait {
    locks: Arc<brew_common::advisory::Locks>,
    owner: i32,
}
pub(crate) fn register_all(registry: &mut FunctionRegistry) -> Result<()> {
    registry.register_scalar_factory(&["pg_sleep"], Arc::new(Sleep))
}
impl ScalarFunctionFactory for Sleep {
    fn bind(&self, _: &Signature) -> Result<Option<ScalarFunctionBinding>> {
        Ok(None)
    }
    fn bind_scoped(
        &self,
        signature: &Signature,
        context: ScalarBindContext<'_>,
    ) -> Result<Option<ScalarFunctionBinding>> {
        let Some(pg) = context.session.postgres() else { return Ok(None) };
        if signature.arguments != [LogicalType::Double] || signature.returns != LogicalType::Varchar
        {
            return Ok(None);
        }
        let mut descriptor = FunctionDescriptor::scalar(
            "pg_sleep",
            signature.arguments.clone(),
            signature.returns.clone(),
        );
        descriptor.volatility = Volatility::Volatile;
        descriptor.side_effects = true;
        descriptor.parallel_safe = false;
        descriptor.retry_safe = false;
        descriptor.errors = ErrorBehavior::ExecutionOnly;
        Ok(Some(ScalarFunctionBinding {
            descriptor,
            implementation: Arc::new(Wait { locks: pg.advisory.clone(), owner: pg.backend }),
        }))
    }
}
impl ScalarFunction for Wait {
    fn evaluate(&self, arguments: &[&Vector], rows: usize) -> Result<Vector> {
        let cancel = self.locks.cancel_of(self.owner);
        // row at a time: each input duration waits with the currently captured cancellation scope.
        for row in 0..rows {
            let Value::Double(seconds) = arguments[0].try_value_at(row)? else { continue };
            let Ok(wait) = Duration::try_from_secs_f64(seconds) else { continue };
            let started = Instant::now();
            loop {
                if let Some(cancel) = &cancel {
                    cancel.check()?;
                }
                let left = wait.saturating_sub(started.elapsed());
                if left.is_zero() {
                    break;
                }
                std::thread::sleep(left.min(Duration::from_millis(10)));
            }
        }
        Vector::from_values(LogicalType::Varchar, &vec![Value::Varchar(String::new()); rows])
    }
}
