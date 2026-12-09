//! `brew_strategies()`, the table that says what the engine can be made of.
//!
//! One row per registered implementation of a seam, and one row for every seam that has no
//! implementations yet. Registered rows arrive through
//! [`brew_storage::SystemTableContext::strategies`] so `brew-system-tables` stays at Rank 4 with
//! zero dependency on `brew-exec-vectorized`.

use brew_common::seam::{SeamId, StrategyRow};
use brew_common::{Field, Result, Value};
use brew_functions::strategy_fields;

use crate::text;

/// Every seam and everything registered against it.
pub(crate) fn strategies(registered: &[StrategyRow]) -> Result<(Vec<Field>, Vec<Vec<Value>>)> {
    let mut rows = Vec::new();
    for seam in SeamId::ALL.iter().copied() {
        let mut any = false;
        for row in registered.iter().filter(|row| row.seam == seam) {
            rows.push(implemented(row));
            any = true;
        }
        if !any {
            rows.push(planned(seam));
        }
    }
    Ok((strategy_fields(), rows))
}

/// The row an implementation produces.
fn implemented(row: &StrategyRow) -> Vec<Value> {
    vec![
        text(row.seam.name()),
        text(row.seam.milestone()),
        text(row.seam.describe()),
        text(row.name),
        text(row.describe),
        text(&row.provenance.to_string()),
        text(&row.determinism.to_string()),
        Value::Boolean(row.is_reference),
        Value::Boolean(row.is_default),
    ]
}

/// The row a seam with no registry produces.
///
/// The three columns that describe the seam are filled and the six that describe an implementation
/// are null, rather than the seam being left out of the table. A seam nobody has built is a
/// commitment somebody has made, the milestone column says who owes it, and a table that listed
/// only what exists would make the engine look finished.
fn planned(seam: SeamId) -> Vec<Value> {
    vec![
        text(seam.name()),
        text(seam.milestone()),
        text(seam.describe()),
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
    ]
}
