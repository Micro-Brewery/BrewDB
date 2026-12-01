//! PostgreSQL advisory functions bound to one explicit server/session lock scope.
use brew_common::advisory::{Key, Level, Locks, Mode, Request};
use brew_common::{LogicalType, Result, Value};
use brew_expr::function::{
    ErrorBehavior, FunctionDescriptor, FunctionRegistry, NullBehavior, ScalarBindContext,
    ScalarFunction, ScalarFunctionBinding, ScalarFunctionFactory, Signature, Volatility,
};
use brew_vector::Vector;
use std::sync::Arc;
use std::time::Duration;

/// What a function does.
#[derive(Debug, Clone, Copy)]
enum Action {
    /// Waits for the lock.
    Lock(Mode, Level),
    /// Takes the lock if it is free, and gives whether it did.
    Try(Mode, Level),
    /// Releases a lock of the session level, and gives whether the session held it.
    Unlock(Mode),
    /// Releases all the locks of the session level.
    UnlockAll,
}

/// The names of the functions.
pub const FUNCTIONS: [&str; 11] = [
    "pg_advisory_lock",
    "pg_advisory_lock_shared",
    "pg_advisory_unlock",
    "pg_advisory_unlock_all",
    "pg_advisory_unlock_shared",
    "pg_advisory_xact_lock",
    "pg_advisory_xact_lock_shared",
    "pg_try_advisory_lock",
    "pg_try_advisory_lock_shared",
    "pg_try_advisory_xact_lock",
    "pg_try_advisory_xact_lock_shared",
];

fn action(name: &str) -> Option<Action> {
    use Level::{Session, Transaction};
    use Mode::{Exclusive, Share};
    Some(match name {
        "pg_advisory_lock" => Action::Lock(Exclusive, Session),
        "pg_advisory_lock_shared" => Action::Lock(Share, Session),
        "pg_advisory_xact_lock" => Action::Lock(Exclusive, Transaction),
        "pg_advisory_xact_lock_shared" => Action::Lock(Share, Transaction),
        "pg_try_advisory_lock" => Action::Try(Exclusive, Session),
        "pg_try_advisory_lock_shared" => Action::Try(Share, Session),
        "pg_try_advisory_xact_lock" => Action::Try(Exclusive, Transaction),
        "pg_try_advisory_xact_lock_shared" => Action::Try(Share, Transaction),
        "pg_advisory_unlock" => Action::Unlock(Exclusive),
        "pg_advisory_unlock_shared" => Action::Unlock(Share),
        "pg_advisory_unlock_all" => Action::UnlockAll,
        _ => return None,
    })
}

/// Whether the function gives `void`, which goes to the client as an empty value.
#[must_use]
pub fn gives_void(name: &str) -> bool {
    matches!(action(name), Some(Action::Lock(..) | Action::UnlockAll))
}

#[derive(Debug)]
struct Advisory {
    name: &'static str,
    action: Action,
}
#[derive(Debug)]
struct BoundAdvisory {
    action: Action,
    locks: Arc<Locks>,
    owner: i32,
    database: u32,
    timeout: Option<Duration>,
}

pub(crate) fn register_all(registry: &mut FunctionRegistry) -> Result<()> {
    for name in FUNCTIONS {
        registry.register_scalar_factory(
            &[name],
            Arc::new(Advisory { name, action: action(name).expect("declared advisory action") }),
        )?;
    }
    Ok(())
}
impl ScalarFunctionFactory for Advisory {
    fn bind(&self, _signature: &Signature) -> Result<Option<ScalarFunctionBinding>> {
        Ok(None)
    }
    fn bind_scoped(
        &self,
        signature: &Signature,
        context: ScalarBindContext<'_>,
    ) -> Result<Option<ScalarFunctionBinding>> {
        let Some(pg) = context.session.postgres() else { return Ok(None) };
        let valid = match (self.action, signature.arguments.as_slice()) {
            (Action::UnlockAll, []) => true,
            (Action::UnlockAll, _) => false,
            (_, [LogicalType::BigInt]) => true,
            (_, [LogicalType::Integer, LogicalType::Integer]) => true,
            _ => false,
        };
        let returns =
            if gives_void(self.name) { LogicalType::Varchar } else { LogicalType::Boolean };
        if !valid || signature.returns != returns {
            return Ok(None);
        }
        let mut descriptor = FunctionDescriptor::scalar(
            self.name,
            signature.arguments.clone(),
            signature.returns.clone(),
        );
        descriptor.volatility = Volatility::Volatile;
        descriptor.side_effects = true;
        descriptor.parallel_safe = false;
        descriptor.retry_safe = false;
        descriptor.errors = ErrorBehavior::ExecutionOnly;
        descriptor.null_behavior = NullBehavior::Strict;
        let timeout = brew_common::guc::find("lock_timeout").map(|p| pg.settings.setting(p));
        let timeout = match timeout {
            Some(brew_common::guc::Setting::Int(ms)) if ms > 0 => {
                Some(Duration::from_millis(ms as u64))
            }
            _ => None,
        };
        Ok(Some(ScalarFunctionBinding {
            descriptor,
            implementation: Arc::new(BoundAdvisory {
                action: self.action,
                locks: pg.advisory.clone(),
                owner: pg.backend,
                database: pg.database,
                timeout,
            }),
        }))
    }
}
impl ScalarFunction for BoundAdvisory {
    fn handles_strict_nulls(&self) -> bool {
        true
    }
    fn evaluate(&self, keys: &[&Vector], rows: usize) -> Result<Vector> {
        let returns = match self.action {
            Action::Try(..) | Action::Unlock(_) => LogicalType::Boolean,
            Action::Lock(..) | Action::UnlockAll => LogicalType::Varchar,
        };
        let void = || Value::Varchar(String::new());
        let mut values = Vec::with_capacity(rows);
        // row at a time: each row takes or gives back a lock, which is a call into the lock table per row.
        for row in 0..rows {
            let mode = match self.action {
                Action::UnlockAll => {
                    self.locks.unlock_all(self.owner);
                    values.push(void());
                    continue;
                }
                Action::Lock(mode, _) | Action::Try(mode, _) | Action::Unlock(mode) => mode,
            };
            let key = match keys {
                [key] => key
                    .as_ref()
                    .try_value_at(row)?
                    .as_i64()
                    .map(|key| Key::single(self.database, key)),
                [first, second] => {
                    let first = first.as_ref().try_value_at(row)?.as_i64();
                    let second = second.as_ref().try_value_at(row)?.as_i64();
                    first.zip(second).map(|(first, second)| {
                        Key::pair(self.database, first as i32, second as i32)
                    })
                }
                _ => None,
            };
            let Some(key) = key else {
                values.push(Value::Null);
                continue;
            };
            values.push(match self.action {
                Action::Lock(_, level) => {
                    self.locks
                        .lock(&Request { owner: self.owner, key, mode, level }, self.timeout)?;
                    void()
                }
                Action::Try(_, level) => Value::Boolean(self.locks.try_lock(&Request {
                    owner: self.owner,
                    key,
                    mode,
                    level,
                })),
                Action::Unlock(_) | Action::UnlockAll => {
                    Value::Boolean(self.locks.unlock(self.owner, &key, mode))
                }
            });
        }
        Vector::from_values(returns, &values)
    }
}
