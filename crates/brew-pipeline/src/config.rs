//! Worker requests and the separate hard ceiling on parallelism.
use brew_common::config::{ALL, ConfigKey, RegistryBuilder, Scope, integer_of};
use brew_common::{Error, Result, Value};

pub const THREADS: ConfigKey<usize> = ConfigKey::new("threads");
pub const THREAD_CAP: ConfigKey<usize> = ConfigKey::new("thread_cap");

pub fn register(r: &mut RegistryBuilder, threads: usize) -> Result<()> {
    r.register(THREADS, ALL, &["worker_threads"], threads, threads_of, ToString::to_string)?;
    r.register(THREAD_CAP, &[Scope::Global], &[], usize::MAX, threads_of, ToString::to_string)
}
/// The thread count a value names.
fn threads_of(value: &Value) -> Result<usize> {
    let count = integer_of(value, "INT64")?;
    // A `Syntax Error` for a value that is the right type and the wrong number is not the class
    // anybody would pick, and it is the class the binary prints, so it is the class here.
    usize::try_from(count)
        .ok()
        .filter(|count| *count >= 1)
        .ok_or_else(|| Error::syntax("Must have at least 1 thread!"))
}
