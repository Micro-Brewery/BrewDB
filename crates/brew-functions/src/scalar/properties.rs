//! Properties of named builtin definitions, also used for unmigrated call spellings.
use brew_expr::function::{ErrorBehavior, FunctionProperties, Volatility};

pub const VOLATILE: [&str; 30] = [
    "clock_timestamp",
    "current_connection_id",
    "current_query",
    "current_query_id",
    "current_transaction_id",
    "currval",
    "error",
    "gen_random_uuid",
    "nextval",
    "pg_advisory_lock",
    "pg_advisory_lock_shared",
    "pg_advisory_unlock",
    "pg_advisory_unlock_all",
    "pg_advisory_unlock_shared",
    "pg_advisory_xact_lock",
    "pg_advisory_xact_lock_shared",
    "pg_sleep",
    "pg_try_advisory_lock",
    "pg_try_advisory_lock_shared",
    "pg_try_advisory_xact_lock",
    "pg_try_advisory_xact_lock_shared",
    "random",
    "setseed",
    "setval",
    "sleep_ms",
    "stats",
    "uuid",
    "uuidv4",
    "uuidv7",
    "write_log",
];

/// A descriptor's scoped/type-sensitive refinements remain authoritative once a call is bound.
pub fn named(name: &str) -> FunctionProperties {
    let mut properties = FunctionProperties::default();
    if VOLATILE.contains(&name) {
        properties.volatility = Volatility::Volatile;
        properties.errors = ErrorBehavior::ExecutionOnly;
        properties.side_effects =
            !matches!(name, "clock_timestamp" | "currval" | "error" | "stats");
        properties.parallel_safe = matches!(name, "error" | "stats");
        properties.retry_safe = properties.parallel_safe;
    }
    properties
}
