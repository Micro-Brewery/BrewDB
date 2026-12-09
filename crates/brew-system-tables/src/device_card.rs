//! `brew_device_card(path[, iterations])`, the rows of the device card for the directory it names.
//!
//! The measuring is `brew_io::device` and this is only the table. It is measured while the operator
//! is built, like every other metadata table here reads its facts then, so the rows are fixed
//! before the first chunk goes out. That also means `EXPLAIN` alone does not probe: it never builds
//! the operator.
//!
//! A process measures a device once and every later call on that device gets the kept card back,
//! and a call that names an iteration count measures again at that count. A database file keeps
//! the card of the device it is on in its catalog, so a process that opens a file there starts with
//! that card and does not measure at all, and `PRAGMA device_card_refresh` measures again and
//! writes the new card into the file.

use std::path::Path;

use brew_common::{Error, Field, Result, Value};
use brew_functions::device_card_fields;
use brew_io::device::{Card, card};

use crate::text;

/// Evaluates `brew_device_card(path)` from an optional directory path argument.
///
/// # Errors
///
/// Returns an error if `arg` is `None` or if measuring the device at `path` fails.
pub(crate) fn device_card_arg(arg: Option<&str>) -> Result<(Vec<Field>, Vec<Vec<Value>>)> {
    let path = arg.ok_or_else(|| {
        Error::invalid_input("brew_device_card() needs the path of a directory")
    })?;
    device_card(path, None)
}

/// Evaluates `brew_device_card(path[, iterations])` for `path` and optional `iterations`.
///
/// # Errors
///
/// Returns an error when `path` is not a writable directory or when probing the device fails.
pub fn device_card(path: &str, iterations: Option<u32>) -> Result<(Vec<Field>, Vec<Vec<Value>>)> {
    let measured = card(Path::new(path), iterations)?;
    Ok((device_card_fields(), rows(&measured)))
}

/// Evaluates `brew_device_card(path[, iterations])` from bound constant SQL argument values.
///
/// # Errors
///
/// Returns an error when the first argument is missing or not a `VARCHAR` directory path, when the
/// optional second argument is not a positive 32-bit `BIGINT`, or when probing the device fails.
pub fn device_card_from_values(values: &[&Value]) -> Result<(Vec<Field>, Vec<Vec<Value>>)> {
    let path = match values.first() {
        Some(Value::Varchar(path)) => path.as_str(),
        _ => return Err(Error::invalid_input("brew_device_card() needs the path of a directory")),
    };
    let iterations = match values.get(1) {
        None => None,
        Some(Value::BigInt(n)) => {
            Some(u32::try_from(*n).ok().filter(|n| *n > 0).ok_or_else(|| {
                Error::invalid_input(format!("brew_device_card() cannot run {n} iterations"))
            })?)
        }
        Some(other) => {
            return Err(Error::internal(format!(
                "an iteration count bound as BIGINT arrived as {other}"
            )));
        }
    };
    device_card(path, iterations)
}

/// The card as rows, with the device wide columns repeated on each.
#[expect(
    clippy::cast_precision_loss,
    reason = "nanosecond latencies and byte rates on a real device are far under 2^53"
)]
fn rows(card: &Card) -> Vec<Vec<Value>> {
    let micros = |ns: u64| Value::Double(ns as f64 / 1_000.0);
    let count = |n: u64| Value::BigInt(i64::try_from(n).unwrap_or(i64::MAX));
    card.probes
        .iter()
        .enumerate()
        .map(|(at, probe)| {
            vec![
                text(&card.path.display().to_string()),
                text(&card.device),
                text(&card.filesystem),
                text(probe.call.name()),
                Value::Boolean(at == 0),
                micros(probe.p50_4k_ns),
                micros(probe.p99_4k_ns),
                micros(probe.p50_64k_ns),
                micros(probe.p99_64k_ns),
                Value::Boolean(probe.plausible),
                Value::Double(card.write_bytes_per_s as f64 / f64::from(1 << 20)),
                count(card.syncs_per_s[0]),
                count(card.syncs_per_s[1]),
                count(card.syncs_per_s[2]),
                count(card.syncs_per_s[3]),
                Value::Double(card.scaling),
                text(card.plp.name()),
                Value::Boolean(card.memory_backed),
                Value::Integer(i32::try_from(card.lanes).unwrap_or(i32::MAX)),
                Value::Integer(i32::try_from(card.iterations).unwrap_or(i32::MAX)),
            ]
        })
        .collect()
}
