//! SQL random/UUID functions over a generator owned by the connection.
use brew_common::random::{Generator, Pcg32, entropy};
use brew_common::{Error, LogicalType, Result, Value, uuid};
use brew_vector::{Data, Vector};
use std::sync::{Mutex, PoisonError};
pub fn random(source: &Generator, rows: usize) -> Result<Vector> {
    let mut own = Pcg32::seeded(source.next64());
    let values: Vec<f64> = (0..rows).map(|_| own.double()).collect();
    Vector::flat(LogicalType::Double, Data::Float64(values.into()))
}
/// The generator of `pg_global_prng_state` in PostgreSQL, which `array_shuffle` and
/// `array_sample` draw from and `setseed` does not move.
static GLOBAL: Mutex<Option<Pcg32>> = Mutex::new(None);

/// A number in `0..=bound` from the generator that `setseed` does not move.
pub fn unseeded_up_to(bound: u64) -> u64 {
    let mut global = GLOBAL.lock().unwrap_or_else(PoisonError::into_inner);
    let drawn = global.get_or_insert_with(|| Pcg32::seeded(entropy())).next64();
    match bound.checked_add(1) {
        Some(span) => drawn % span,
        None => drawn,
    }
}

/// Whether `name` is a call with no arguments that the executor has to give a row count to.
#[must_use]
pub fn draws(name: &str) -> bool {
    matches!(name, "random" | "gen_random_uuid" | "uuid" | "uuidv4" | "uuidv7" | "clock_timestamp")
}

/// `rows` answers for one call to `name`, which [`draws`] said yes to.
///
/// # Errors
///
/// When `name` is not one of them.
pub fn drawn(source: &Generator, name: &str, rows: usize) -> Result<Vector> {
    match name {
        "random" => random(source, rows),
        "gen_random_uuid" | "uuid" | "uuidv4" => uuids(source, rows, version4),
        "uuidv7" => {
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
            let millis = now.map_or(0, |now| now.as_millis());
            uuids(source, rows, |own| version7(own, millis))
        }
        // The clock of PostgreSQL, read again for each row as `clock_timestamp()` reads it there.
        "clock_timestamp" => {
            let values: Vec<i64> = (0..rows).map(|_| micros_now()).collect();
            Vector::flat(LogicalType::TimestampTz, Data::Int64(values.into()))
        }
        _ => Err(Error::internal(format!("{name} is not drawn"))),
    }
}

/// The time now, in microseconds since the epoch, or the epoch for a clock set before it.
fn micros_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| i64::try_from(since.as_micros()).unwrap_or(i64::MAX))
}

/// `rows` UUIDs, each made by `make` from a generator seeded the way `random()` seeds its own.
fn uuids(
    source: &Generator,
    rows: usize,
    mut make: impl FnMut(&mut Pcg32) -> [u8; 16],
) -> Result<Vector> {
    let mut own = Pcg32::seeded(source.next64());
    let values: Vec<i128> = (0..rows).map(|_| uuid::from_bytes(make(&mut own))).collect();
    Vector::flat(LogicalType::Uuid, Data::Int128(values.into()))
}

/// A version 4 UUID the pin's way: four outputs laid down low byte first, the version and variant
/// bits put in, and the top bit flipped, since the pin builds the number without the flip its
/// stored form has and so every one it prints has that bit the other way round.
fn version4(own: &mut Pcg32) -> [u8; 16] {
    let mut bytes = [0; 16];
    for chunk in bytes.chunks_exact_mut(4) {
        chunk.copy_from_slice(&own.next32().to_le_bytes());
    }
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    bytes[0] ^= 0x80;
    bytes
}

/// A version 7 UUID the pin's way: the forty eight bits of `millis`, then ten random bytes from
/// three outputs laid down high byte first, with the version and variant bits put in.
fn version7(own: &mut Pcg32, millis: u128) -> [u8; 16] {
    let mut bytes = [0; 16];
    bytes[..6].copy_from_slice(&millis.to_be_bytes()[10..]);
    let mut random = [0; 12];
    for chunk in random.chunks_exact_mut(4) {
        chunk.copy_from_slice(&own.next32().to_be_bytes());
    }
    bytes[6..].copy_from_slice(&random[..10]);
    bytes[6] = (bytes[6] & 0x0f) | 0x70;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    bytes
}

/// `setseed(x)`, which reseeds the shared generator and answers NULL. A null seed leaves it alone.
pub(crate) fn setseed(source: &Generator, seed: &Value) -> Result<Value> {
    let Value::Double(seed) = *seed else {
        return Ok(Value::Null);
    };
    if !(-1.0..=1.0).contains(&seed) {
        return Err(Error::invalid_input(
            "SETSEED accepts seed values between -1.0 and 1.0, inclusive",
        ));
    }
    let half = f64::from(u32::MAX / 2);
    #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss, reason = "0 to u32::MAX")]
    let seed = ((seed + 1.0) * half) as u32;
    source.seed(u64::from(seed));
    Ok(Value::Null)
}

/// The SQL operations select a connection capability at binding, before execution starts.
#[derive(Debug, Clone, Copy)]
enum Operation {
    Random,
    Uuid4,
    Uuid7,
    Clock,
    Seed,
}
#[derive(Debug)]
struct Factory {
    name: &'static str,
    operation: Operation,
}
#[derive(Debug)]
struct BoundRandom {
    name: &'static str,
    operation: Operation,
    source: std::sync::Arc<Generator>,
}
impl brew_expr::ScalarFunctionFactory for Factory {
    fn bind(
        &self,
        _signature: &brew_expr::Signature,
    ) -> Result<Option<brew_expr::ScalarFunctionBinding>> {
        Ok(None)
    }
    fn bind_scoped(
        &self,
        signature: &brew_expr::Signature,
        context: brew_expr::ScalarBindContext<'_>,
    ) -> Result<Option<brew_expr::ScalarFunctionBinding>> {
        let (arguments, returns) = match self.operation {
            Operation::Random => (vec![], LogicalType::Double),
            Operation::Uuid4 | Operation::Uuid7 => (vec![], LogicalType::Uuid),
            Operation::Clock => (vec![], LogicalType::TimestampTz),
            Operation::Seed => (vec![LogicalType::Double], LogicalType::Null),
        };
        if signature.arguments != arguments || signature.returns != returns {
            return Ok(None);
        }
        let mut descriptor = brew_expr::FunctionDescriptor::scalar(self.name, arguments, returns);
        descriptor.volatility = brew_expr::Volatility::Volatile;
        descriptor.side_effects = !matches!(self.operation, Operation::Clock);
        descriptor.parallel_safe = false;
        descriptor.retry_safe = false;
        descriptor.errors = brew_expr::ErrorBehavior::ExecutionOnly;
        let implementation: std::sync::Arc<dyn brew_expr::ScalarFunction> =
            if matches!(self.operation, Operation::Clock) {
                std::sync::Arc::new(Clock)
            } else {
                std::sync::Arc::new(BoundRandom {
                    name: self.name,
                    operation: self.operation,
                    source: context.session.random().cloned().ok_or_else(|| {
                        Error::internal("random function requires a connection-owned source")
                    })?,
                })
            };
        Ok(Some(brew_expr::ScalarFunctionBinding { descriptor, implementation }))
    }
}
#[derive(Debug)]
struct Clock;
impl brew_expr::ScalarFunction for Clock {
    fn evaluate(&self, _arguments: &[&Vector], rows: usize) -> Result<Vector> {
        let values: Vec<i64> = (0..rows).map(|_| micros_now()).collect();
        Vector::flat(LogicalType::TimestampTz, Data::Int64(values.into()))
    }
}
impl brew_expr::ScalarFunction for BoundRandom {
    fn evaluate(&self, arguments: &[&Vector], rows: usize) -> Result<Vector> {
        if matches!(self.operation, Operation::Seed) {
            let constant = arguments[0].form() == brew_vector::Form::Constant;
            if !constant && rows > 0 {
                brew_functions_common::fallback::record(
                    brew_functions_common::fallback::Kernel::Scalar,
                    arguments[0].form(),
                    arguments[0].form(),
                );
            }
            // row at a time: retain legacy reseeding once for a constant batch, otherwise in row order.
            for row in 0..if rows == 0 {
                0
            } else if constant {
                1
            } else {
                rows
            } {
                setseed(&self.source, &arguments[0].try_value_at(row)?)?;
            }
            return Ok(Vector::constant(LogicalType::Null, Value::Null, rows));
        }
        drawn(&self.source, self.name, rows)
    }
}
pub(crate) fn register_all(registry: &mut brew_expr::FunctionRegistry) -> Result<()> {
    use Operation::{Clock, Random, Seed, Uuid4, Uuid7};
    for (name, operation) in [
        ("random", Random),
        ("gen_random_uuid", Uuid4),
        ("uuid", Uuid4),
        ("uuidv4", Uuid4),
        ("uuidv7", Uuid7),
        ("clock_timestamp", Clock),
        ("setseed", Seed),
    ] {
        registry
            .register_scalar_factory(&[name], std::sync::Arc::new(Factory { name, operation }))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seeded_generator_repeats_the_pins_numbers() {
        // `setseed(0.5)` on the pin, then the first two values of the first `random()`.
        let mut shared = Pcg32::seeded(u64::from(((0.5 + 1.0) * f64::from(u32::MAX / 2)) as u32));
        let mut own = Pcg32::seeded(shared.next64());
        assert_eq!(own.double(), 0.851_113_188_628_732_5);
        assert_eq!(own.double(), 0.564_860_018_730_782_4);
        let mut second = Pcg32::seeded(shared.next64());
        assert_eq!(second.double(), 0.002_978_387_269_385_594);
    }

    #[test]
    fn a_seeded_generator_makes_the_pins_uuids() {
        // `setseed(0.5)` on the pin, then `SELECT uuid(), uuidv7() FROM range(2)`, whose second
        // call takes the second seed from the shared generator.
        let mut shared = Pcg32::seeded(u64::from(((0.5 + 1.0) * f64::from(u32::MAX / 2)) as u32));
        let text = |bytes: [u8; 16]| Value::Uuid(uuid::from_bytes(bytes)).to_string();
        let mut own = Pcg32::seeded(shared.next64());
        assert_eq!(text(version4(&mut own)), "4e8de2d9-2ca9-4c5a-8baa-9a9005b24344");
        assert_eq!(text(version4(&mut own)), "f8db6a10-3fb6-41db-b068-b3ba73ab29fd");
        let mut own = Pcg32::seeded(shared.next64());
        assert_eq!(text(version4(&mut own)), "8b31c300-db9f-45ea-b7ce-319e8056e58c");
        let mut shared = Pcg32::seeded(u64::from(((0.5 + 1.0) * f64::from(u32::MAX / 2)) as u32));
        let mut own = Pcg32::seeded(shared.next64());
        let millis = 0x01a0_edf1_eca9;
        assert_eq!(text(version7(&mut own, millis)), "01a0edf1-eca9-79e2-8dce-5acca92c909a");
        assert_eq!(text(version7(&mut own, millis)), "01a0edf1-eca9-7443-b205-106adb78dbd1");
    }
}
