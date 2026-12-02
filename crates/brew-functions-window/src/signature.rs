//! Dedicated window overloads, aliases and catalog spelling, owned with their computation.
use crate::kind::{Kind, Looks, Picks, Ranking};
use brew_common::{Error, LogicalType, Result};
use brew_expr::function::Signature;

#[derive(Debug)]
pub struct Definition {
    pub name: &'static str,
    pub kind: Kind,
    pub least: usize,
    pub most: usize,
}
impl Definition {
    pub fn resolve(&self, arguments: &[LogicalType]) -> Result<Signature> {
        if !(self.least..=self.most).contains(&arguments.len()) {
            let types = arguments.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ");
            return Err(Error::binder(format!(
                "No function matches the given name and argument types '{}({types})'. You might need to add explicit type casts.",
                self.name
            )));
        }
        let (arguments, returns) = match self.kind {
            Kind::Position(Ranking::Ntile) => (vec![LogicalType::BigInt], LogicalType::BigInt),
            Kind::Position(Ranking::PercentRank | Ranking::CumeDist) => {
                (vec![], LogicalType::Double)
            }
            Kind::Position(_) => (vec![], LogicalType::BigInt),
            Kind::Picked(_) | Kind::Shifted(_) => {
                let returns = arguments[0].clone();
                let mut arguments = vec![returns.clone(); arguments.len()];
                if let Some(count) = arguments.get_mut(1) {
                    *count = LogicalType::BigInt;
                }
                (arguments, returns)
            }
            Kind::Filled => (arguments.to_vec(), arguments[0].clone()),
        };
        Ok(Signature { arguments, returns })
    }
    pub fn declared(&self, count: usize) -> (Vec<&'static str>, &'static str) {
        match self.kind {
            Kind::Position(Ranking::Ntile) => (vec!["BIGINT"], "BIGINT"),
            Kind::Position(Ranking::PercentRank | Ranking::CumeDist) => (vec![], "DOUBLE"),
            Kind::Position(_) => (vec![], "BIGINT"),
            Kind::Picked(_) | Kind::Shifted(_) => {
                let value = if matches!(self.kind, Kind::Shifted(_)) { "T" } else { "ANY" };
                (
                    (0..count)
                        .map(|at| match at {
                            0 => value,
                            1 => "BIGINT",
                            _ => "ANY",
                        })
                        .collect(),
                    value,
                )
            }
            Kind::Filled => (vec!["ANY"], "ANY"),
        }
    }
}
const DEFINITIONS: &[Definition] = &[
    Definition { name: "cume_dist", kind: Kind::Position(Ranking::CumeDist), least: 0, most: 0 },
    Definition { name: "dense_rank", kind: Kind::Position(Ranking::DenseRank), least: 0, most: 0 },
    Definition { name: "ntile", kind: Kind::Position(Ranking::Ntile), least: 1, most: 1 },
    Definition {
        name: "percent_rank",
        kind: Kind::Position(Ranking::PercentRank),
        least: 0,
        most: 0,
    },
    Definition { name: "rank", kind: Kind::Position(Ranking::Rank), least: 0, most: 0 },
    Definition { name: "row_number", kind: Kind::Position(Ranking::RowNumber), least: 0, most: 0 },
    Definition { name: "first_value", kind: Kind::Picked(Picks::First), least: 1, most: 1 },
    Definition { name: "lag", kind: Kind::Shifted(Looks::Back), least: 1, most: 3 },
    Definition { name: "last_value", kind: Kind::Picked(Picks::Last), least: 1, most: 1 },
    Definition { name: "lead", kind: Kind::Shifted(Looks::Forward), least: 1, most: 3 },
    Definition { name: "nth_value", kind: Kind::Picked(Picks::Nth), least: 2, most: 2 },
    Definition { name: "fill", kind: Kind::Filled, least: 1, most: 1 },
];
pub fn definitions() -> &'static [Definition] {
    DEFINITIONS
}
pub const ALIASES: &[(&str, &str)] = &[("rank_dense", "dense_rank")];

/// Whether a type is one `fill` can interpolate over, which is the pin's phrase for it.
///
/// The pin refuses `fill` with `FILL argument must support subtraction` and its sort key with
/// `FILL ordering must support subtraction`, and the two lists are not the same list, which is why
/// this takes a flag rather than answering one question. Every number is on both, so are `DATE`,
/// `TIME` and the two timestamps, and `TIME WITH TIME ZONE` is a sort key there but not an
/// argument. `INTERVAL` is on neither, which is worth saying out loud because an interval does
/// subtract: the sentence names subtraction and the rule is narrower than the sentence.
fn subtractable(ty: &LogicalType, ordering: bool) -> bool {
    if ty.is_numeric() {
        return true;
    }
    match ty {
        LogicalType::Date
        | LogicalType::Time
        | LogicalType::Timestamp
        | LogicalType::TimestampS
        | LogicalType::TimestampMs
        | LogicalType::TimestampNs
        | LogicalType::TimestampTz => true,
        LogicalType::TimeTz => ordering,
        _ => false,
    }
}

/// Refuses a `fill` call the way the pin refuses one, in the pin's order.
///
/// The order was measured and it is not the order the clauses are written in. A `fill` over a
/// `VARCHAR` with no `ORDER BY` at all complains about the argument, so the argument is looked at
/// before the sort key is counted, and a `fill` with `DISTINCT` and no `ORDER BY` complains about
/// the `ORDER BY`, so the count comes before the clauses. `IGNORE NULLS` is refused here rather
/// than being answered as a no-op, since there is nothing for it to skip: `fill` is the one window
/// whose whole job is the nulls. `RESPECT NULLS` is refused with it in the same sentence.
pub fn validate_fill(
    argument: &LogicalType,
    order: &[LogicalType],
    distinct: bool,
    treated: bool,
) -> Result<()> {
    if !subtractable(argument, false) {
        return Err(Error::binder("FILL argument must support subtraction"));
    }
    let [key] = order else {
        return Err(Error::binder("FILL functions must have only one ORDER BY expression"));
    };
    if !subtractable(key, true) {
        return Err(Error::binder("FILL ordering must support subtraction"));
    }
    if distinct {
        return Err(Error::binder(
            "DISTINCT is not implemented for the window function \"\"fill\"\"",
        ));
    }
    if treated {
        return Err(Error::binder(
            "RESPECT/IGNORE NULLS is not supported for the window function \"fill\"",
        ));
    }
    Ok(())
}
