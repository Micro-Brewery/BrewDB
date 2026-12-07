//! Numeric bounds used by the existing guarded nonnull decimal specialization.
use crate::codegen::{Known, scale_of};
use brew_common::Value;
use crate::ir::eval::pow10;
use crate::plan::{Expr, Kind};

/// The bound and source guards are identical for legacy and registered builtin arithmetic.
pub(crate) fn reach(e: &Expr, known: &[Known], used: &mut Vec<(usize, u32)>) -> Option<u128> {
    match &e.kind {
        Kind::Column(c) => {
            let k = known.get(*c)?.bits?;
            if !used.iter().any(|&(u, _)| u == *c) {
                used.push((*c, k));
            }
            1u128.checked_shl(k)
        }
        Kind::Constant(v) => match *v {
            Value::Decimal { unscaled, .. } | Value::HugeInt(unscaled) => {
                Some(unscaled.unsigned_abs())
            }
            Value::BigInt(x) => Some(u128::from(x.unsigned_abs())),
            Value::Integer(x) => Some(u128::from(x.unsigned_abs())),
            Value::SmallInt(x) => Some(u128::from(x.unsigned_abs())),
            Value::TinyInt(x) => Some(u128::from(x.unsigned_abs())),
            _ => None,
        },
        // A cast between integers and decimals that adds digits after the point multiplies.
        Kind::Cast { input, .. } => {
            let (from, to) = (scale_of(&input.ty)?, scale_of(&e.ty)?);
            let up = u32::from(to.checked_sub(from)?);
            reach(input, known, used)?.checked_mul(pow10(up).unsigned_abs())
        }
        Kind::Function { name, args } => arithmetic(name, args, known, used),
        Kind::Registered { function, args } => {
            arithmetic(function.scalar().ok()?.builtin_lowering()?, args, known, used)
        }
        _ => None,
    }
}

fn arithmetic(
    name: &str,
    args: &[Expr],
    known: &[Known],
    used: &mut Vec<(usize, u32)>,
) -> Option<u128> {
    match (name, args) {
        ("+" | "-", [l, r]) => reach(l, known, used)?.checked_add(reach(r, known, used)?),
        ("*", [l, r]) => reach(l, known, used)?.checked_mul(reach(r, known, used)?),
        ("-", [x]) => reach(x, known, used),
        _ => None,
    }
}
