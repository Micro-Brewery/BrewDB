//! Collection aggregation delegates to the existing aggregate state and native grouped loops.
use crate::aggregate::{Accumulator, NOWHERE, finish_run, update_runs, update_scattered};
use brew_common::{Error, LogicalType, Result, Value};
use brew_vector::Vector;
pub fn aggregated(
    list: &Vector,
    aggregate: &Vector,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    let (Some((entries, child)), Some(Value::Varchar(aggregate))) =
        (list.list_parts(), aggregate.constant_value())
    else {
        return Ok(None);
    };
    let live = list.validity().live();
    let mut slots = vec![NOWHERE; child.len()];
    for (row, &(start, len)) in entries.iter().enumerate() {
        if !live.at(row) {
            continue;
        }
        let (start, len) = (start as usize, len as usize);
        let Some(held) = slots.get_mut(start..start + len) else {
            return Err(Error::internal("a list entry past the end of its child"));
        };
        if held.iter().any(|&slot| slot != NOWHERE) {
            return Ok(None);
        }
        held.fill(row);
    }
    let rows = entries.len();
    let mut states = vec![Accumulator::new(aggregate, returns)?; rows];
    let mut runs: Vec<(usize, usize)> = Vec::new();
    for (at, &slot) in slots.iter().enumerate() {
        match runs.last_mut() {
            Some((held, end)) if *held == slot => *end = at + 1,
            _ => runs.push((slot, at + 1)),
        }
    }
    if !update_runs(&mut states, &runs, 1, 0, Some(child), child.len())? {
        update_scattered(&mut states, &slots, 1, 0, Some(child), child.len())?;
    }
    let every: Vec<usize> = (0..rows).collect();
    let answer = match finish_run(&states, &every, 1, 0, returns)? {
        Some(answer) => answer,
        None => {
            let values = states.iter().map(Accumulator::finish).collect::<Result<Vec<_>>>()?;
            Vector::from_values(returns.clone(), &values)?
        }
    };
    let validity = answer.validity().and(list.validity(), rows);
    Ok(Some(answer.with_validity(validity)))
}

pub fn value(args: &[Value], returns: &LogicalType) -> Result<Value> {
    if args.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    let [Value::List { values, .. }, Value::Varchar(aggregate), extra @ ..] = args else {
        return Err(Error::internal("list_aggr without a list and aggregate name"));
    };
    let mut accumulator = Accumulator::new(aggregate, returns)?;
    let mut row = Vec::with_capacity(1 + extra.len());
    for value in values {
        row.clear();
        row.push(value.clone());
        row.extend(extra.iter().cloned());
        accumulator.update(&row)?;
    }
    accumulator.finish()
}
pub fn evaluate(args: &[&Vector], returns: &LogicalType, rows: usize) -> Result<Vector> {
    if rows == 0 {
        return Vector::from_values(returns.clone(), &[]);
    }
    if args.iter().all(|arg| arg.form() == brew_vector::Form::Constant) {
        let values = args.iter().map(|arg| arg.try_value_at(0)).collect::<Result<Vec<_>>>()?;
        return Ok(Vector::constant(returns.clone(), value(&values, returns)?, rows));
    }
    if let [list, aggregate] = args
        && let Some(answer) = aggregated(list, aggregate, returns)?
    {
        return Ok(answer);
    }
    let left = args.first().map_or(brew_vector::Form::Flat, |arg| arg.form());
    brew_functions_common::fallback::record(
        brew_functions_common::fallback::Kernel::Scalar,
        left,
        args.get(1).map_or(left, |arg| arg.form()),
    );
    let mut values = Vec::with_capacity(rows);
    let mut operands = Vec::with_capacity(args.len());
    // row at a time: layouts rejected by the original native aggregate loop retain its value path.
    for row in 0..rows {
        operands.clear();
        for arg in args {
            operands.push(arg.try_value_at(row)?);
        }
        values.push(value(&operands, returns)?);
    }
    Vector::from_values(returns.clone(), &values)
}

#[derive(Debug)]
pub struct CollectionAggregate;
impl brew_functions_nested::aggregate::ListAggregate for CollectionAggregate {
    fn evaluate(&self, args: &[&Vector], returns: &LogicalType, rows: usize) -> Result<Vector> {
        evaluate(args, returns, rows)
    }
    fn value(&self, args: &[Value], returns: &LogicalType) -> Result<Value> {
        value(args, returns)
    }
}
