//! Numeric SQL adapters and their statically specialized physical loops.
use crate::{bits, bitstring, math, pgmath};
use brew_common::{Error, LogicalType, Result, SqlState, Value, bignum};
use brew_expr::function::Written;
use brew_functions_common::{
    batch::{blank, finish, over_valid},
    by_form, cast,
    number::{approximate, beyond, digits, fit, integral, pow10, rescale},
    shape::{first, identity, nulls_of, single},
};
use brew_vector::{Data, Form, Validity, Vector};

/// The spelling of an arithmetic operator as the operator and its checks, and `None` for anything
/// else.
fn arithmetic_op(name: &str) -> Option<(Op, Checks)> {
    Some(match name {
        "+" => (Op::Add, Checks::Overflow),
        "-" => (Op::Subtract, Checks::Overflow),
        "*" => (Op::Multiply, Checks::Overflow),
        "//" | "__brew_checked_slash" | "__brew_divide" => (Op::Divide, Checks::FloatZero),
        "%" | "__brew_mod" => (Op::Modulo, Checks::Overflow),
        "__brew_checked_remainder" => (Op::Modulo, Checks::FloatZero),
        PG_FLOAT_ADD => (Op::Add, Checks::FloatRange),
        PG_FLOAT_SUBTRACT => (Op::Subtract, Checks::FloatRange),
        PG_FLOAT_MULTIPLY => (Op::Multiply, Checks::FloatRange),
        PG_FLOAT_DIVIDE => (Op::Divide, Checks::FloatRange),

        _ => return None,
    })
}

/// `float8pl` and the other float operators of PostgreSQL, which check the range of the result.
/// The binder calls them in place of `+`, `-`, `*` and `/` of a float under
/// [`FloatRange::Postgres`](brew_common::FloatRange::Postgres).
pub const PG_FLOAT_ADD: &str = "__brew_pg_float_add";
/// See [`PG_FLOAT_ADD`].
pub const PG_FLOAT_SUBTRACT: &str = "__brew_pg_float_subtract";
/// See [`PG_FLOAT_ADD`].
pub const PG_FLOAT_MULTIPLY: &str = "__brew_pg_float_multiply";
/// See [`PG_FLOAT_ADD`].
pub const PG_FLOAT_DIVIDE: &str = "__brew_pg_float_divide";

/// What an arithmetic operator checks besides the operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Checks {
    /// The overflow of an integer or a decimal. A float gives the IEEE result.
    Overflow,
    /// Also a zero divisor of a float, which is an error and not an infinity or a nan.
    FloatZero,
    /// Also the range of a float result as PostgreSQL checks it, see [`float_range_error`].
    FloatRange,
}

/// Unary minus and `abs`, where the argument and the result are the same type.
fn sign_of<A: Fn(usize) -> usize>(
    name: &str,
    data: &Data,
    at: A,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
    arg: &Vector,
) -> Result<Option<Vector>> {
    // Hoisted, because which of the two functions this is does not change from row to row and a
    // string comparison inside the loop would be most of what the loop costs.
    let negating = name == "-";
    macro_rules! runs {
        ($(($variant:ident, $native:ty, $zero:expr)),+ $(,)?) => {
            match data {
                $(
                    Data::$variant(held) => {
                        let mut out = vec![0; rows];
                        let validity = over_valid(rows, base, |index| {
                            let value = held[at(index)];
                            let computed =
                                if negating { value.checked_neg() } else { value.checked_abs() };
                            match computed {
                                Some(answer) => {
                                    out[index] = answer;
                                    Ok(())
                                }
                                None if negating => Err(negation_overflow(returns)),
                                None => Err(abs_overflow(&arg.value_at(index))),
                            }
                        })?;
                        finish(returns, Data::$variant(out.into()), validity)
                    }
                )+
                Data::Float32(held) => {
                    let mut out = vec![0.0f32; rows];
                    let validity = over_valid(rows, base, |index| {
                        let value = held[at(index)];
                        out[index] = if negating { -value } else { value.abs() };
                        Ok(())
                    })?;
                    finish(returns, Data::Float32(out.into()), validity)
                }
                Data::Float64(held) => {
                    let mut out = vec![0.0f64; rows];
                    let validity = over_valid(rows, base, |index| {
                        let value = held[at(index)];
                        out[index] = if negating { -value } else { value.abs() };
                        Ok(())
                    })?;
                    finish(returns, Data::Float64(out.into()), validity)
                }
                _ => Ok(None),
            }
        };
    }
    // The unsigned runs are left out on purpose, which is what the `signed` group is for. Negating
    // a `UBIGINT` is an overflow at every row but zero, so the fallback's error message is the right
    // answer and a loop for it would be a loop that exists to fail.
    brew_vector::for_each_layout!(signed, runs)
}

/// `+`, `-`, `*`, `//` and `%`, on the types the binder has already made match.
fn arithmetic_of(
    op: Op,
    checks: Checks,
    left: &Vector,
    right: &Vector,
    returns: &LogicalType,
    written: Written<'_>,
) -> Result<Option<Vector>> {
    // Both sides already the result type is what makes a native operation on the run's own width
    // exactly the oracle's widen to `i128` and narrow back, rather than nearly it. A decimal
    // product is the exception: its two sides are the answer's width and keep their own scales, so
    // the runs still line up while the types do not, and what the loop needs is the width.
    let lined_up = match (returns, left.logical_type(), right.logical_type()) {
        (
            LogicalType::Decimal { width, .. },
            LogicalType::Decimal { width: one, .. },
            LogicalType::Decimal { width: other, .. },
        ) => one == width && other == width,
        (_, one, other) => one == returns && other == returns,
    };
    if !lined_up {
        return Ok(None);
    }
    // A side none of the pairings can read, which is a packed column or a dictionary over one, is
    // opened once here rather than read a `Value` at a time by the path below, and so is the left
    // side when both are dictionaries, since no pairing has a mapping on each side. Only an integer
    // side, since that is what those forms hold. See [`Vector::opened`].
    let direct = |side: &Vector| side.data().is_some() || side.constant_value().is_some();
    let mapped =
        |side: &Vector| side.positions().is_some_and(|(_, values)| values.data().is_some());
    let integer = |side: &Vector| side.logical_type().is_integer();
    let open_left = integer(left) && !direct(left) && (!mapped(left) || !direct(right));
    let open_right = integer(right) && !direct(right) && !mapped(right);
    if open_left || open_right {
        let opened_left = if open_left { Some(left.opened()?) } else { None };
        let opened_right = if open_right { Some(right.opened()?) } else { None };
        let left = opened_left.as_ref().unwrap_or(left);
        let right = opened_right.as_ref().unwrap_or(right);
        if (direct(left) || mapped(left)) && (direct(right) || mapped(right)) {
            return arithmetic_of(op, checks, left, right, returns, written);
        }
        return Ok(None);
    }
    by_form!(left, right, arithmetic_runs, op, checks, left, right, returns, written)
}

/// The bitwise operators and `xor` over two runs of one integer type.
///
/// The binder cast both sides to the answer's type, so the runs line up and the loop is the native
/// operation. A left shift the pin refuses sets the flag and hands the vector back to the row at a
/// time path, which raises with the pin's words and the two operands in them, or does not raise
/// because the row was null.
fn bitwise_of(
    name: &str,
    left: &Vector,
    right: &Vector,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    if !returns.is_integer() || left.logical_type() != returns || right.logical_type() != returns {
        return Ok(None);
    }
    by_form!(left, right, bitwise_runs, name, left, right, returns)
}

#[expect(
    clippy::too_many_arguments,
    reason = "the same two sides with an index each that every run in this file takes, and the name \
              and the answer's type"
)]
fn bitwise_runs<L, R>(
    one: &Data,
    at_left: L,
    other: &Data,
    at_right: R,
    name: &str,
    left: &Vector,
    right: &Vector,
    returns: &LogicalType,
) -> Result<Option<Vector>>
where
    L: Fn(usize) -> usize,
    R: Fn(usize) -> usize,
{
    let rows = left.len();
    let base = nulls_of(left).and(&nulls_of(right), rows);
    macro_rules! integers {
        ($(($variant:ident, $native:ty, $zero:expr)),+ $(,)?) => {
            $(
                if let (Data::$variant(a), Data::$variant(b)) = (one, other) {
                    let mut out = vec![0 as $native; rows];
                    let signed = <$native>::MIN != (0 as $native);
                    let trouble = match name {
                        "&" => sweep(&mut out, a, &at_left, b, &at_right, |x, y| (x & y, false)),
                        "|" => sweep(&mut out, a, &at_left, b, &at_right, |x, y| (x | y, false)),
                        "xor" => sweep(&mut out, a, &at_left, b, &at_right, |x, y| (x ^ y, false)),
                        // A count outside the width, a negative one included, empties the value.
                        ">>" => sweep(&mut out, a, &at_left, b, &at_right, |x, y: $native| {
                            let shifted = u32::try_from(y).ok().and_then(|by| x.checked_shr(by));
                            (shifted.unwrap_or(0 as $native), false)
                        }),
                        // A signed value has to keep its top bit clear and an unsigned one only
                        // has to keep its bits, which is what the leading zeros say directly.
                        // Everything else, a negative value or count or a zero shifted past the
                        // width, is the row path's to answer.
                        _ => sweep(&mut out, a, &at_left, b, &at_right, |x: $native, y: $native| {
                            let Some(by) = u32::try_from(y).ok() else { return (0 as $native, true) };
                            let room = x.leading_zeros();
                            let fits = if signed { room > by } else { room >= by };
                            (x.checked_shl(by).unwrap_or(0 as $native), !fits)
                        }),
                    };
                    if trouble {
                        return Ok(None);
                    }
                    blank(&mut out, &base);
                    return finish(returns, Data::$variant(out.into()), base);
                }
            )+
        };
    }
    brew_vector::for_each_layout!(integer, integers);
    Ok(None)
}

/// `~` and `bit_count` over a run of one integer type.
fn bits_of<A: Fn(usize) -> usize>(
    invert: bool,
    data: &Data,
    at: A,
    base: &Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    macro_rules! integers {
        ($(($variant:ident, $native:ty, $zero:expr)),+ $(,)?) => {
            $(
                if let Data::$variant(held) = data {
                    if invert {
                        let mut out: Vec<$native> = (0..rows).map(|index| !held[at(index)]).collect();
                        blank(&mut out, base);
                        return finish(returns, Data::$variant(out.into()), base.clone());
                    }
                    // The pin counts into a TINYINT, so the 128 bits of a HUGEINT minus one wrap.
                    #[expect(clippy::cast_possible_truncation)]
                    let mut out: Vec<i8> =
                        (0..rows).map(|index| held[at(index)].count_ones() as i8).collect();
                    blank(&mut out, base);
                    return finish(returns, Data::Int8(out.into()), base.clone());
                }
            )+
        };
    }
    brew_vector::for_each_layout!(integer, integers);
    Ok(None)
}

/// One optimistic pass over the two runs, with the operator hoisted out of the loop.
///
/// The step reports whether the row overflowed rather than raising, and the flag is accumulated
/// rather than branched on, so the loop has one exit and no error handling in it at all. That is
/// what lets it be the shape a compiler will unroll and, on the fixed width runs, vectorize.
///
/// The caller decides what an overflow means. In this file it means hand the whole vector back to
/// the row at a time path, which knows how to build the message and knows whether the row was null
/// and therefore never overflowed in the first place.
fn sweep<T, L, R, S>(out: &mut [T], a: &[T], at_left: L, b: &[T], at_right: R, step: S) -> bool
where
    T: Copy,
    L: Fn(usize) -> usize,
    R: Fn(usize) -> usize,
    S: Fn(T, T) -> (T, bool),
{
    let mut trouble = false;
    for (index, slot) in out.iter_mut().enumerate() {
        let (value, overflowed) = step(a[at_left(index)], b[at_right(index)]);
        *slot = value;
        trouble |= overflowed;
    }
    trouble
}

/// Writes the type's zero at every null position.
///
/// The arithmetic, once per form pairing, split by what the operator needs from the loop.
#[expect(
    clippy::too_many_arguments,
    reason = "two sides with an index each, the operator, the two vectors the error message needs \
              and the type of the answer, none of which is worth a struct that exists for three \
              calls"
)]
fn arithmetic_runs<L, R>(
    one: &Data,
    at_left: L,
    other: &Data,
    at_right: R,
    op: Op,
    checks: Checks,
    left: &Vector,
    right: &Vector,
    returns: &LogicalType,
    written: Written<'_>,
) -> Result<Option<Vector>>
where
    L: Fn(usize) -> usize,
    R: Fn(usize) -> usize,
{
    let rows = left.len();
    let base = nulls_of(left).and(&nulls_of(right), rows);
    // A decimal shares its run with the integer of the same width and the two want different
    // arithmetic, so `returns` and not the run is what decides, and it decides first.
    if matches!(returns, LogicalType::Decimal { .. }) {
        return decimal_runs(
            one, at_left, other, at_right, op, &base, left, right, returns, written,
        );
    }
    // Dividing has to look at the divisor before it computes, and has to know whether the row was
    // already null before it raises on a zero, so it keeps the careful loop.
    if matches!(op, Op::Divide | Op::Modulo) {
        return guarded_runs(
            one, at_left, other, at_right, op, checks, base, left, right, returns, written,
        );
    }
    let range = checks == Checks::FloatRange;
    fast_runs(one, at_left, other, at_right, op, range, &base, returns, rows)
}

/// Adding, subtracting and multiplying, which is the arithmetic a scan spends its time in.
#[expect(
    clippy::too_many_arguments,
    reason = "two sides with an index each, the operator, the nulls and the type and length of the \
              answer, none of which is worth a struct that exists for three calls"
)]
fn fast_runs<L, R>(
    one: &Data,
    at_left: L,
    other: &Data,
    at_right: R,
    op: Op,
    range: bool,
    base: &Validity,
    returns: &LogicalType,
    rows: usize,
) -> Result<Option<Vector>>
where
    L: Fn(usize) -> usize,
    R: Fn(usize) -> usize,
{
    macro_rules! integers {
        ($(($variant:ident, $native:ty, $zero:expr)),+ $(,)?) => {
            $(
                if let (Data::$variant(a), Data::$variant(b)) = (one, other) {
                    let mut out = vec![0 as $native; rows];
                    let trouble = match op {
                        Op::Add => {
                            sweep(&mut out, a, &at_left, b, &at_right, <$native>::overflowing_add)
                        }
                        Op::Subtract => {
                            sweep(&mut out, a, &at_left, b, &at_right, <$native>::overflowing_sub)
                        }
                        Op::Multiply => {
                            sweep(&mut out, a, &at_left, b, &at_right, <$native>::overflowing_mul)
                        }
                        // Never reached, because dividing was sent elsewhere before this function
                        // was called. Saying trouble rather than saying nothing keeps the answer
                        // right if that ever stops being true.
                        Op::Divide | Op::Modulo => true,
                    };
                    // A row that overflowed, or a null row holding something that looked like one,
                    // sends the whole vector back to the row at a time path. That path raises the
                    // error with the right two operands in the message, or does not raise at all
                    // because the row was null. Deciding it here would be a branch per row for a
                    // case that ends the query anyway.
                    if trouble {
                        return Ok(None);
                    }
                    blank(&mut out, base);
                    return finish(returns, Data::$variant(out.into()), base.clone());
                }
            )+
        };
    }

    macro_rules! floats {
        ($variant:ident, $native:ty, $widen:expr, $narrow:expr) => {
            if let (Data::$variant(a), Data::$variant(b)) = (one, other) {
                let mut out = vec![0 as $native; rows];
                // A float does not overflow, it reaches infinity, so the flag is never set and the
                // operator match can stay inside the step rather than outside the loop. Where the
                // range is checked, a result out of it sends the vector back to the row at a time
                // path as an overflow does, which raises the error or does not for a null row.
                if range {
                    let step = |x: $native, y: $native| {
                        let (x, y) = ($widen(x), $widen(y));
                        let result = $narrow(float_step(op, x, y));
                        (result, float_out_of_range(op, x, y, f64::from(result)))
                    };
                    if sweep(&mut out, a, &at_left, b, &at_right, step) {
                        return Ok(None);
                    }
                } else {
                    let step = |x: $native, y: $native| {
                        let (x, y) = ($widen(x), $widen(y));
                        ($narrow(float_step(op, x, y)), false)
                    };
                    let _ = sweep(&mut out, a, &at_left, b, &at_right, step);
                }
                blank(&mut out, base);
                return finish(returns, Data::$variant(out.into()), base.clone());
            }
        };
    }

    // A date and a timestamp are stored in the same runs the integers are, and arithmetic on them
    // is not integer arithmetic, so the run is not enough to decide by. The oracle answers a date
    // plus a date with a message saying it is not implemented, and that is the answer this path has
    // to leave it room to give.
    if returns.is_integer() {
        brew_vector::for_each_layout!(integer, integers);
    }
    floats!(Float64, f64, |x| x, |x| x);
    // Widened, computed and narrowed, which is what the oracle does. For one addition, subtraction
    // or multiplication the double rounding is exact, so this is the same bits either way, but
    // doing it the same way is how the property test stays an equality rather than a tolerance.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "arithmetic on a FLOAT column produces a FLOAT"
    )]
    {
        floats!(Float32, f32, f64::from, |x| x as f32);
    }
    Ok(None)
}

/// Dividing and taking a remainder, where a zero on the right is an error rather than an answer,
/// except on the float remainder, where it is a nan.
#[expect(
    clippy::too_many_arguments,
    reason = "two sides with an index each, the operator, the nulls, the two vectors the error \
              message needs and the type of the answer, none of which is worth a struct that \
              exists for three calls"
)]
fn guarded_runs<L, R>(
    one: &Data,
    at_left: L,
    other: &Data,
    at_right: R,
    op: Op,
    checks: Checks,
    base: Validity,
    left: &Vector,
    right: &Vector,
    returns: &LogicalType,
    written: Written<'_>,
) -> Result<Option<Vector>>
where
    L: Fn(usize) -> usize,
    R: Fn(usize) -> usize,
{
    let rows = left.len();
    macro_rules! integers {
        ($(($variant:ident, $native:ty, $zero:expr)),+ $(,)?) => {
            $(
                if let (Data::$variant(a), Data::$variant(b)) = (one, other) {
                    let mut out = vec![0; rows];
                    let validity = over_valid(rows, base, |index| {
                        let (x, y) = (a[at_left(index)], b[at_right(index)]);
                        if y == 0 {
                            return Err(divided_by_zero(
                                written,
                                op.symbol(),
                                &left.value_at(index),
                                &right.value_at(index),
                            ));
                        }
                        let computed = if matches!(op, Op::Divide) {
                            x.checked_div(y)
                        } else {
                            // Wrapping rather than checked, because the one case they differ on is
                            // the smallest value of the type modulo negative one, where the checked
                            // form says overflow and the true answer, which is what the oracle
                            // reaches through `i128`, is zero.
                            Some(x.wrapping_rem(y))
                        };
                        match computed {
                            Some(answer) => {
                                out[index] = answer;
                                Ok(())
                            }
                            None => Err(overflow(
                                op,
                                returns,
                                &left.value_at(index),
                                &right.value_at(index),
                            )),
                        }
                    })?;
                    return finish(returns, Data::$variant(out.into()), validity);
                }
            )+
        };
    }

    macro_rules! floats {
        ($variant:ident, $native:ty, $widen:expr, $narrow:expr) => {
            if let (Data::$variant(a), Data::$variant(b)) = (one, other) {
                let mut out = vec![0 as $native; rows];
                let validity = over_valid(rows, base, |index| {
                    let (x, y) = (a[at_left(index)], b[at_right(index)]);
                    if checks == Checks::FloatRange {
                        let (x, y) = ($widen(x), $widen(y));
                        let result = $narrow(float_step(op, x, y));
                        if let Some(error) = float_range_error(op, x, y, f64::from(result)) {
                            return Err(error);
                        }
                        out[index] = result;
                        return Ok(());
                    }
                    if y == 0.0 && checks == Checks::FloatZero {
                        return Err(divided_by_zero(
                            written,
                            op.symbol(),
                            &left.value_at(index),
                            &right.value_at(index),
                        ));
                    }
                    out[index] = $narrow(float_step(op, $widen(x), $widen(y)));
                    Ok(())
                })?;
                return finish(returns, Data::$variant(out.into()), validity);
            }
        };
    }

    if returns.is_integer() {
        brew_vector::for_each_layout!(integer, integers);
    }
    floats!(Float64, f64, |x| x, |x| x);
    #[expect(
        clippy::cast_possible_truncation,
        reason = "arithmetic on a FLOAT column produces a FLOAT"
    )]
    {
        floats!(Float32, f32, f64::from, |x| x as f32);
    }
    Ok(None)
}

/// Decimal arithmetic, which is integer arithmetic on the unscaled values plus a rescale and a
/// width check, and is rare enough on a scan to keep the careful loop for all five operators.
///
/// A product is the one that does not take its operands at the answer's scale. `DECIMAL(4,2) *
/// DECIMAL(4,2)` is a `DECIMAL(8,4)` and the two sides arrive holding two decimal places each, so
/// the unscaled values multiply straight into the answer. Everything else arrives at the answer's
/// own scale and is added, subtracted or divided there.
#[expect(
    clippy::too_many_arguments,
    reason = "two sides with an index each, the operator, the nulls, the type of the answer and \
              the two vectors the error message needs, none of which is worth a struct that \
              exists for three calls"
)]
fn decimal_runs<L, R>(
    one: &Data,
    at_left: L,
    other: &Data,
    at_right: R,
    op: Op,
    base: &Validity,
    left: &Vector,
    right: &Vector,
    returns: &LogicalType,
    written: Written<'_>,
) -> Result<Option<Vector>>
where
    L: Fn(usize) -> usize,
    R: Fn(usize) -> usize,
{
    let LogicalType::Decimal { width, scale } = *returns else {
        return Ok(None);
    };
    let (Some((_, left_scale)), Some((_, right_scale))) =
        (left.logical_type().decimal_shape(), right.logical_type().decimal_shape())
    else {
        return Ok(None);
    };
    let held = left_scale.saturating_add(right_scale);
    // Everything but a product wants both sides at the answer's scale, which is what the binder
    // casts them to. Anything else goes to the row at a time path, which rescales as it reads.
    if !matches!(op, Op::Multiply) && (left_scale != scale || right_scale != scale) {
        return Ok(None);
    }
    let rows = left.len();
    let guarding = matches!(op, Op::Divide | Op::Modulo);
    // The optimistic pass first, and the careful loop below only for what it hands back.
    if let Some(answer) =
        decimal_sweep(one, &at_left, other, &at_right, op, base, returns, width, scale, held, rows)?
    {
        return Ok(Some(answer));
    }
    // What the answer's width will not hold, worked out once for the whole run rather than by
    // counting the digits of every row. See [`brew_functions_common::number::beyond`], which is the whole argument.
    let limit = beyond(width);
    macro_rules! runs {
        ($($variant:ident => $native:ty),+ $(,)?) => {
            $(
                if let (Data::$variant(a), Data::$variant(b)) = (one, other) {
                    let mut out = vec![0 as $native; rows];
                    let validity = over_valid(rows, base.clone(), |index| {
                        let x = i128::from(a[at_left(index)]);
                        let y = i128::from(b[at_right(index)]);
                        if guarding && y == 0 {
                            return Err(divided_by_zero(
                                written,
                                op.symbol(),
                                &left.value_at(index),
                                &right.value_at(index),
                            ));
                        }
                        let unscaled = match op {
                            Op::Add => x.checked_add(y),
                            Op::Subtract => x.checked_sub(y),
                            Op::Multiply => {
                                x.checked_mul(y).and_then(|wide| rescale(wide, held, scale))
                            }
                            Op::Modulo => x.checked_rem(y),
                            // Nothing reaches this. `/` promotes both sides to DOUBLE and `//`
                            // does the same the moment a side is a decimal, which is DuckDB's
                            // rule and was measured, so a decimal run is never divided as a
                            // decimal. It is here because the match is over every operator.
                            Op::Divide => {
                                x.checked_div(y).and_then(|whole| whole.checked_mul(pow10(scale)))
                            }
                        };
                        let fits = unscaled
                            .filter(|value| value.unsigned_abs() < limit)
                            .and_then(|value| <$native>::try_from(value).ok());
                        match fits {
                            Some(answer) => {
                                out[index] = answer;
                                Ok(())
                            }
                            None => Err(overflow(
                                op,
                                returns,
                                &left.value_at(index),
                                &right.value_at(index),
                            )),
                        }
                    })?;
                    return finish(returns, Data::$variant(out.into()), validity);
                }
            )+
        };
    }
    runs!(Int16 => i16, Int32 => i32, Int64 => i64, Int128 => i128);
    Ok(None)
}

/// Adding, subtracting and multiplying a decimal in one pass on the run's own width.
///
/// The loop above widens every row to `i128`, computes, rescales, asks whether the answer fits and
/// asks the vector for the two operands as `Value`s the moment it does not, and it does all of that
/// inside a closure returning a `Result`, which is a shape nothing vectorizes and a compiler will
/// not unroll. That was written on the reading that decimal arithmetic is rare on a scan. It is not
/// rare on this workload: `l_extendedprice * (1 - l_discount)` is the argument of an aggregate in
/// eight of the twenty two TPC-H queries, so the pass runs over every lineitem row those queries
/// read, twice.
///
/// So the three operators that are one native instruction get the same treatment the integers get
/// in [`fast_runs`]: compute at the run's own width, accumulate whether any row went wrong rather
/// than branching on it, and hand the whole vector back to the loop above the moment one did. That
/// loop then produces the right answer or the right error message, so nothing here has to know how
/// to say what went wrong.
///
/// What "went wrong" means is two things at once. The native operation can wrap, and the answer can
/// be wider than the answer's type allows. Both have to be caught, and the first has to be caught
/// even though the second is the one the careful loop is checking, because a wrapped product is a
/// small number that would sail through a range check. The range is a pair of constants worked out
/// once per run, rather than [`beyond`]'s `u128` compared against a widened row, because the
/// answer's width always fits the run it is stored in: four digits in an `i16`, nine in an `i32`,
/// eighteen in an `i64` and thirty eight in an `i128` are each inside the type by a factor of at
/// least one and a half.
///
/// Dividing keeps the careful loop because a zero divisor is an error rather than an answer, and a
/// product whose operand scales do not already add up to the answer's keeps it because the rescale
/// is a division per row and the careful loop is already the place division lives.
#[expect(
    clippy::too_many_arguments,
    reason = "two sides with an index each, the operator, the nulls, and the four numbers \
              describing the answer, none of which is worth a struct that exists for one call"
)]
fn decimal_sweep<L, R>(
    one: &Data,
    at_left: L,
    other: &Data,
    at_right: R,
    op: Op,
    base: &Validity,
    returns: &LogicalType,
    width: u8,
    scale: u8,
    held: u8,
    rows: usize,
) -> Result<Option<Vector>>
where
    L: Fn(usize) -> usize,
    R: Fn(usize) -> usize,
{
    match op {
        Op::Add | Op::Subtract => {}
        Op::Multiply if held == scale => {}
        _ => return Ok(None),
    }
    macro_rules! runs {
        ($($variant:ident => $native:ty),+ $(,)?) => {
            $(
                if let (Data::$variant(a), Data::$variant(b)) = (one, other) {
                    // Refused rather than asserted, since a width the run cannot hold is a bug
                    // elsewhere and the careful loop answers it correctly either way.
                    let Some(cap) = <$native>::try_from(pow10(width)).ok() else {
                        return Ok(None);
                    };
                    let checked = |value: $native, overflowed: bool| {
                        (value, overflowed || value >= cap || value <= -cap)
                    };
                    let mut out = vec![0 as $native; rows];
                    let trouble = match op {
                        Op::Add => sweep(&mut out, a, &at_left, b, &at_right, |x, y| {
                            let (value, overflowed) = <$native>::overflowing_add(x, y);
                            checked(value, overflowed)
                        }),
                        Op::Subtract => sweep(&mut out, a, &at_left, b, &at_right, |x, y| {
                            let (value, overflowed) = <$native>::overflowing_sub(x, y);
                            checked(value, overflowed)
                        }),
                        Op::Multiply => sweep(&mut out, a, &at_left, b, &at_right, |x, y| {
                            let (value, overflowed) = <$native>::overflowing_mul(x, y);
                            checked(value, overflowed)
                        }),
                        // Never reached, because the match above sent them away already.
                        Op::Divide | Op::Modulo => true,
                    };
                    if trouble {
                        return Ok(None);
                    }
                    blank(&mut out, base);
                    // What [`over_valid`] returns for the same run, so that the two paths cannot
                    // produce vectors that differ in how they spell the same nulls.
                    let validity = if rows == 0 {
                        Validity::AllValid
                    } else {
                        base.clone().normalize(rows)
                    };
                    return finish(returns, Data::$variant(out.into()), validity);
                }
            )+
        };
    }
    runs!(Int16 => i16, Int32 => i32, Int64 => i64, Int128 => i128);
    Ok(None)
}

/// One float operation, in the one place, so that the two paths cannot disagree.
///
/// `Op::Divide` gets here from `//`, and it does not truncate. `//` is integer division only when
/// there are integers on both sides of it: `7.0 // 2.0` is 3.5 on the pinned binary and
/// `7.9 // 1.0` is 7.9, so once a side is a float it is `/` under another spelling. The truncation
/// that is left is the one the integer path does by dividing integers.
fn float_step(op: Op, x: f64, y: f64) -> f64 {
    match op {
        Op::Add => x + y,
        Op::Subtract => x - y,
        Op::Multiply => x * y,
        Op::Divide => x / y,
        Op::Modulo => x % y,
    }
}

/// Whether `x op y = result` is past the range of a float, as `float8_pl`, `float8_mi`,
/// `float8_mul` and `float8_div` of `float.h` check it. That is an infinity from operands that are
/// not infinite, and a zero from a product or a quotient of operands that are not zero. A zero
/// divisor of a number is out of the range too. A `float4` result is checked after it is narrowed,
/// with the operands that it was computed from.
fn float_out_of_range(op: Op, x: f64, y: f64, result: f64) -> bool {
    let infinite = result.is_infinite() && !x.is_infinite();
    match op {
        Op::Add | Op::Subtract => infinite && !y.is_infinite(),
        Op::Multiply => (infinite && !y.is_infinite()) || (result == 0.0 && x != 0.0 && y != 0.0),
        Op::Divide => {
            (y == 0.0 && !x.is_nan()) || infinite || (result == 0.0 && x != 0.0 && !y.is_infinite())
        }
        Op::Modulo => false,
    }
}

/// The error of PostgreSQL for a result that [`float_out_of_range`] finds, or `None`.
fn float_range_error(op: Op, x: f64, y: f64, result: f64) -> Option<Error> {
    if !float_out_of_range(op, x, y, result) {
        return None;
    }
    let message = match op {
        Op::Divide if y == 0.0 => {
            return Some(
                Error::invalid_input("division by zero")
                    .state(SqlState::DIVISION_BY_ZERO)
                    .unplaced(),
            );
        }
        _ if result.is_infinite() => "value out of range: overflow",
        _ => "value out of range: underflow",
    };
    Some(Error::out_of_range(message).state(SqlState::NUMERIC_VALUE_OUT_OF_RANGE).unplaced())
}

/// A float operator of PostgreSQL over two values, see [`PG_FLOAT_ADD`].
fn pg_float_arithmetic(op: Op, left: &Value, right: &Value, ty: &LogicalType) -> Result<Value> {
    let (Some(x), Some(y)) = (approximate(left), approximate(right)) else {
        let types = (left.logical_type(), right.logical_type());
        return Err(Error::internal(format!("{} on {} and {}", op.word(), types.0, types.1)));
    };
    let result = float_step(op, x, y);
    if matches!(ty, LogicalType::Float) {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "arithmetic on a FLOAT column produces a FLOAT"
        )]
        let result = result as f32;
        return match float_range_error(op, x, y, f64::from(result)) {
            Some(error) => Err(error),
            None => Ok(Value::Float(result)),
        };
    }
    match float_range_error(op, x, y, result) {
        Some(error) => Err(error),
        None => Ok(Value::Double(result)),
    }
}

/// `/`, which the binder has already promoted both sides to `DOUBLE` for.
fn slash_of(left: &Vector, right: &Vector, returns: &LogicalType) -> Result<Option<Vector>> {
    if !matches!(returns, LogicalType::Float | LogicalType::Double)
        || left.logical_type() != returns
        || right.logical_type() != returns
    {
        return Ok(None);
    }
    by_form!(left, right, slash_runs, left, right, returns)
}

/// The `/` loop itself, once per form pairing.
fn slash_runs<L, R>(
    one: &Data,
    at_left: L,
    other: &Data,
    at_right: R,
    left: &Vector,
    right: &Vector,
    returns: &LogicalType,
) -> Result<Option<Vector>>
where
    L: Fn(usize) -> usize,
    R: Fn(usize) -> usize,
{
    let rows = left.len();
    let base = nulls_of(left).and(&nulls_of(right), rows);
    macro_rules! slash {
        ($variant:ident, $native:ty) => {
            if let (Data::$variant(a), Data::$variant(b)) = (one, other) {
                let mut out = vec![0.0 as $native; rows];
                let validity = over_valid(rows, base, |index| {
                    out[index] = a[at_left(index)] / b[at_right(index)];
                    Ok(())
                })?;
                return finish(returns, Data::$variant(out.into()), validity);
            }
        };
    }
    slash!(Float32, f32);
    slash!(Float64, f64);
    Ok(None)
}

/// Arithmetic operation shared by numeric overflow diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
}

impl Op {
    fn word(self) -> &'static str {
        match self {
            Self::Add => "addition",
            Self::Subtract => "subtraction",
            Self::Multiply => "multiplication",
            Self::Divide => "division",
            Self::Modulo => "modulo",
        }
    }

    fn symbol(self) -> &'static str {
        match self {
            Self::Add => "+",
            Self::Subtract => "-",
            Self::Multiply => "*",
            Self::Divide => "//",
            Self::Modulo => "%",
        }
    }
}

/// The overflow message, which is DuckDB's sentence down to the punctuation on the end.
///
/// There is more shape to it than there looks. The type is the physical integer rather than the SQL
/// name, a decimal prints its operands unscaled, an integer ends the sentence on `!` and a decimal
/// on `;`, a decimal subtraction is called `subtract` where everything else is called by the noun,
/// and a decimal multiplication ends on a hint instead of punctuation. All of it was measured
/// against the pinned binary, and every arithmetic message in the engine comes through here so
/// there is one place to keep it right.
pub fn overflow(op: Op, ty: &LogicalType, left: &Value, right: &Value) -> Error {
    let decimal = matches!(ty, LogicalType::Decimal { .. });
    let (left, right) = if decimal {
        (unscaled(left), unscaled(right))
    } else {
        (left.to_string(), right.to_string())
    };
    let word = if decimal && matches!(op, Op::Subtract) { "subtract" } else { op.word() };
    let error = Error::out_of_range(format!(
        "Overflow in {word} of {} ({left} {} {right}){}",
        ty.physical_name(),
        op.symbol(),
        ending(op, ty)
    ));
    integer_range(error, ty)
}

/// `error` with the text and the SQLSTATE of PostgreSQL for an integer result past the range of
/// `ty`, such as `22003 integer out of range` of `int4pl`. A type that PostgreSQL does not have
/// keeps the error as it is.
fn integer_range(error: Error, ty: &LogicalType) -> Error {
    let name = match ty {
        LogicalType::SmallInt => "smallint",
        LogicalType::Integer => "integer",
        LogicalType::BigInt => "bigint",
        _ => return error,
    };
    error.state(SqlState::NUMERIC_VALUE_OUT_OF_RANGE).pg(format!("{name} out of range")).unplaced()
}

/// The sentence DuckDB says when a divisor is zero, which is not every divisor by zero.
///
/// `/` never gets here: it promotes to a double and answers an infinity or a nan. `//` always gets
/// here, whatever it was given. `%` gets here on integers and decimals and not on floats, where the
/// IEEE answer is a nan. The sentence names the expression rather than the numbers, so a caller with
/// the plan hands one down and a caller without one quotes the two values, which is the same text
/// whenever the expression was folded to a pair of constants.
pub fn divided_by_zero(written: Written<'_>, symbol: &str, left: &Value, right: &Value) -> Error {
    let quoted = written.map_or_else(|| format!("({left} {symbol} {right})"), |render| render());
    Error::invalid_input(format!(
        "Division by zero in expression {quoted}. Use TRY(...) to return NULL for this expression, \
         or SET null_on_division_by_zero=true to return NULL for all divisions by zero."
    ))
    .state(SqlState::DIVISION_BY_ZERO)
    .pg("division by zero")
    .unplaced()
}

/// `abs` says it differently: `Overflow on abs(-2147483648)`, with no type in it and no punctuation
/// on the end.
fn abs_overflow(value: &Value) -> Error {
    integer_range(Error::out_of_range(format!("Overflow on abs({value})")), &value.logical_type())
}

/// Negation says it differently again, and names neither the type nor the value it was given.
///
/// This used to come out of [`overflow`] as the subtraction `0 - -2147483648`, which reads like an
/// expression nobody wrote and is not what upstream says. There are only two ways to reach it, and
/// both are a value nothing can widen: a column, where the constant folder has no value to look at
/// until the loop is already running, and a `HUGEINT`, where there is no wider signed type to move
/// to. Per #264.
pub fn negation_overflow(ty: &LogicalType) -> Error {
    integer_range(Error::out_of_range("Overflow in negation of numeric value!"), ty)
}

/// The digits a decimal holds, rather than the number it means.
///
/// Upstream says `(999999999999 * 999999999999)` for a pair of DECIMAL(38,2) values, so the point
/// is gone from the operands the same way the scale is gone from the type name.
fn unscaled(value: &Value) -> String {
    match value {
        Value::Decimal { unscaled, .. } => unscaled.to_string(),
        other => other.to_string(),
    }
}

/// What the sentence ends on.
///
/// A decimal multiplication ends on advice rather than punctuation, and which advice depends on
/// whether there is a wider decimal to move to. At 38 digits there is not one, so the only way out
/// is to give up scale.
fn ending(op: Op, ty: &LogicalType) -> &'static str {
    let Some(width) = ty.decimal_storage() else {
        return "!";
    };
    match op {
        Op::Multiply if width == 38 => {
            ". You might want to add an explicit cast to a decimal with a smaller scale."
        }
        Op::Multiply => ". You might want to add an explicit cast to a bigger decimal.",
        _ => ";",
    }
}

fn arithmetic(
    op: Op,
    left: &Value,
    right: &Value,
    ty: &LogicalType,
    written: Written<'_>,
) -> Result<Value> {
    match ty {
        LogicalType::Float | LogicalType::Double => float_arithmetic(op, left, right, ty, written),
        LogicalType::Decimal { width, scale } => {
            decimal_arithmetic(op, left, right, *width, *scale, written)
        }
        other if other.is_integer() => integer_arithmetic(op, left, right, ty, written),
        // A number of any size only adds and subtracts as itself, and the binder sends everything
        // else through a double, as the pin does.
        LogicalType::BigNum => match (op, left, right) {
            (Op::Add, Value::BigNum(a), Value::BigNum(b)) => Ok(Value::BigNum(bignum::add(a, b))),
            (Op::Subtract, Value::BigNum(a), Value::BigNum(b)) => {
                Ok(Value::BigNum(bignum::subtract(a, b)))
            }
            _ => Err(Error::not_implemented(format!("{} on BIGNUM", op.word()))),
        },
        LogicalType::Numeric => numeric_arithmetic(op, left, right),
        other => Err(Error::not_implemented(format!("{} on {other}", op.word()))),
    }
}

/// The arithmetic of the `numeric` of PostgreSQL, whose result scale is the one `numeric.c` picks.
fn numeric_arithmetic(op: Op, left: &Value, right: &Value) -> Result<Value> {
    use brew_pgtypes::Numeric;
    let operand = |value: &Value| -> Result<Numeric> {
        match cast::cast_value(value, &LogicalType::Numeric, false)? {
            Value::Numeric(bytes) => Ok(Numeric::from_bytes(&bytes)),
            other => Err(Error::internal(format!("{other} is not a numeric"))),
        }
    };
    let (a, b) = (operand(left)?, operand(right)?);
    let answer = match op {
        Op::Add => a.add(&b),
        Op::Subtract => a.sub(&b),
        Op::Multiply => a.mul(&b),
        Op::Divide => a.div(&b),
        Op::Modulo => a.modulo(&b),
    }
    // A division by zero or an overflow is a fault of the row and not of a place in the text.
    .map_err(|error| Error::from(error).unplaced())?;
    Ok(Value::Numeric(answer.to_bytes()))
}

fn integer_arithmetic(
    op: Op,
    left: &Value,
    right: &Value,
    ty: &LogicalType,
    written: Written<'_>,
) -> Result<Value> {
    // A UHUGEINT past the top of an i128 has no signed form to work in, so two of them are worked
    // in their own width.
    if let (Value::UHugeInt(a), Value::UHugeInt(b)) = (left, right) {
        if matches!(op, Op::Divide | Op::Modulo) && *b == 0 {
            return Err(divided_by_zero(written, op.symbol(), left, right));
        }
        let wide = match op {
            Op::Add => a.checked_add(*b),
            Op::Subtract => a.checked_sub(*b),
            Op::Multiply => a.checked_mul(*b),
            Op::Divide => a.checked_div(*b),
            Op::Modulo => a.checked_rem(*b),
        };
        return wide.map(Value::UHugeInt).ok_or_else(|| overflow(op, ty, left, right));
    }
    let (a, b) = match (integral(left), integral(right)) {
        (Some(a), Some(b)) => (a, b),
        _ => {
            return Err(Error::not_implemented(format!(
                "{} on {} and {}",
                op.word(),
                left.logical_type(),
                right.logical_type()
            )));
        }
    };
    if matches!(op, Op::Divide | Op::Modulo) && b == 0 {
        return Err(divided_by_zero(written, op.symbol(), left, right));
    }
    let wide = match op {
        Op::Add => a.checked_add(b),
        Op::Subtract => a.checked_sub(b),
        Op::Multiply => a.checked_mul(b),
        Op::Divide => a.checked_div(b),
        Op::Modulo => a.checked_rem(b),
    };
    wide.and_then(|whole| fit(whole, ty)).ok_or_else(|| overflow(op, ty, left, right))
}

fn float_arithmetic(
    op: Op,
    left: &Value,
    right: &Value,
    ty: &LogicalType,
    written: Written<'_>,
) -> Result<Value> {
    let (a, b) = match (approximate(left), approximate(right)) {
        (Some(a), Some(b)) => (a, b),
        _ => {
            return Err(Error::not_implemented(format!(
                "{} on {} and {}",
                op.word(),
                left.logical_type(),
                right.logical_type()
            )));
        }
    };
    // `//` raises on a zero divisor whatever it was given and `%` does not, so a float remainder
    // by zero is the IEEE answer and a float `//` by zero is the error. Measured both ways.
    if matches!(op, Op::Divide) && b == 0.0 {
        return Err(divided_by_zero(written, op.symbol(), left, right));
    }
    let result = float_step(op, a, b);
    if matches!(ty, LogicalType::Float) {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "arithmetic on a FLOAT column produces a FLOAT"
        )]
        return Ok(Value::Float(result as f32));
    }
    Ok(Value::Double(result))
}

fn decimal_arithmetic(
    op: Op,
    left: &Value,
    right: &Value,
    width: u8,
    scale: u8,
    written: Written<'_>,
) -> Result<Value> {
    let ty = LogicalType::Decimal { width, scale };
    if matches!(op, Op::Multiply) {
        return decimal_product(left, right, width, scale, &ty);
    }
    let (a, b) = match (unscaled_at(left, scale), unscaled_at(right, scale)) {
        (Some(a), Some(b)) => (a, b),
        _ => {
            return Err(Error::not_implemented(format!(
                "{} on {} and {}",
                op.word(),
                left.logical_type(),
                right.logical_type()
            )));
        }
    };
    if matches!(op, Op::Divide | Op::Modulo) && b == 0 {
        return Err(divided_by_zero(written, op.symbol(), left, right));
    }
    let unscaled = match op {
        Op::Add => a.checked_add(b),
        Op::Subtract => a.checked_sub(b),
        Op::Multiply => unreachable!("a product is handled above"),
        Op::Modulo => a.checked_rem(b),
        Op::Divide => a.checked_div(b).and_then(|whole| whole.checked_mul(pow10(scale))),
    };
    let unscaled = unscaled.ok_or_else(|| overflow(op, &ty, left, right))?;
    if digits(unscaled) > width {
        return Err(overflow(op, &ty, left, right));
    }
    Ok(Value::Decimal { unscaled, width, scale })
}

/// A product, which multiplies the two unscaled values as they are rather than at the same scale.
///
/// The answer's scale is the two scales added together, so `1.50 * 1.50` is 150 times 150 written
/// with four decimal places, which is 2.2500 and is what DuckDB answers. Lifting both sides to the
/// answer's scale first would multiply the same number by ten thousand and then divide it back,
/// which is the same answer for small values and an overflow for large ones.
fn decimal_product(
    left: &Value,
    right: &Value,
    width: u8,
    scale: u8,
    ty: &LogicalType,
) -> Result<Value> {
    let (a, b) = match (unscaled_and_scale(left), unscaled_and_scale(right)) {
        (Some(a), Some(b)) => (a, b),
        _ => {
            return Err(Error::not_implemented(format!(
                "multiplication on {} and {}",
                left.logical_type(),
                right.logical_type()
            )));
        }
    };
    let held = a.1.saturating_add(b.1);
    let unscaled =
        a.0.checked_mul(b.0)
            .and_then(|wide| rescale(wide, held, scale))
            .ok_or_else(|| overflow(Op::Multiply, ty, left, right))?;
    if digits(unscaled) > width {
        return Err(overflow(Op::Multiply, ty, left, right));
    }
    Ok(Value::Decimal { unscaled, width, scale })
}

/// A value as the integer it is written with and the scale it is written at.
fn unscaled_and_scale(value: &Value) -> Option<(i128, u8)> {
    match *value {
        Value::Decimal { unscaled, scale, .. } => Some((unscaled, scale)),
        _ => integral(value).map(|whole| (whole, 0)),
    }
}

/// A value as an unscaled integer at the given scale, for the decimal path.
fn unscaled_at(value: &Value, scale: u8) -> Option<i128> {
    match *value {
        Value::Decimal { unscaled, scale: held, .. } => rescale(unscaled, held, scale),
        _ => integral(value).and_then(|whole| whole.checked_mul(pow10(scale))),
    }
}

/// `/`, which the binder has already promoted both sides to the result type.
fn divide(left: &Value, right: &Value, returns: &LogicalType) -> Result<Value> {
    if returns == &LogicalType::Numeric {
        return numeric_arithmetic(Op::Divide, left, right);
    }
    let (a, b) = match (approximate(left), approximate(right)) {
        (Some(a), Some(b)) => (a, b),
        _ => {
            return Err(Error::not_implemented(format!(
                "division on {} and {}",
                left.logical_type(),
                right.logical_type()
            )));
        }
    };
    // No guard. `/` uses IEEE arithmetic, so a zero divisor is an infinity or a nan and never an
    // error, whatever the arguments were written as. Two floats keep their width upstream.
    if returns == &LogicalType::Float {
        #[expect(clippy::cast_possible_truncation, reason = "the resolved result is FLOAT")]
        return Ok(Value::Float((a / b) as f32));
    }
    Ok(Value::Double(a / b))
}

fn negate(value: &Value, ty: &LogicalType) -> Result<Value> {
    match value {
        Value::BigNum(held) => Ok(Value::BigNum(bignum::negate(held))),
        Value::Numeric(held) => {
            Ok(Value::Numeric(brew_pgtypes::Numeric::from_bytes(held).negate().to_bytes()))
        }
        Value::Float(v) => Ok(Value::Float(-v)),
        Value::Double(v) => Ok(Value::Double(-v)),
        Value::Decimal { unscaled, width, scale } => {
            Ok(Value::Decimal { unscaled: -unscaled, width: *width, scale: *scale })
        }
        _ => match integral(value) {
            Some(whole) => whole
                .checked_neg()
                .and_then(|negated| fit(negated, ty))
                .ok_or_else(|| negation_overflow(ty)),
            None => Err(Error::not_implemented(format!("negating a {}", value.logical_type()))),
        },
    }
}

fn absolute(value: &Value, ty: &LogicalType) -> Result<Value> {
    match value {
        Value::Float(v) => Ok(Value::Float(v.abs())),
        Value::Double(v) => Ok(Value::Double(v.abs())),
        Value::Numeric(bytes) => {
            Ok(Value::Numeric(brew_pgtypes::Numeric::from_bytes(bytes).abs().to_bytes()))
        }
        Value::Decimal { unscaled, width, scale } => {
            Ok(Value::Decimal { unscaled: unscaled.abs(), width: *width, scale: *scale })
        }
        _ => match integral(value) {
            Some(whole) => whole
                .checked_abs()
                .and_then(|positive| fit(positive, ty))
                .ok_or_else(|| abs_overflow(value)),
            None => Err(Error::not_implemented(format!("abs of a {}", value.logical_type()))),
        },
    }
}

/// A prepared batch retains its output type and dialect spelling; no registry lookup occurs here.
pub fn call<V: AsRef<Vector>>(
    name: &str,
    args: &[V],
    returns: &LogicalType,
    rows: usize,
    written: Written<'_>,
) -> Result<Vector> {
    if rows == 0 {
        return Vector::from_values(returns.clone(), &[]);
    }
    if !args.is_empty() && args.iter().all(|a| a.as_ref().form() == Form::Constant) {
        let values = args.iter().map(|a| a.as_ref().try_value_at(0)).collect::<Result<Vec<_>>>()?;
        return Ok(Vector::constant(returns.clone(), row(name, &values, returns, written)?, rows));
    }
    if let Some(answer) = specialized(name, args, returns, rows, written)? {
        return Ok(answer);
    }
    let left = args.first().map_or(Form::Flat, |a| a.as_ref().form());
    brew_functions_common::fallback::record(
        brew_functions_common::fallback::Kernel::Scalar,
        left,
        args.get(1).map_or(left, |a| a.as_ref().form()),
    );
    let mut values = Vec::with_capacity(rows);
    let mut one = Vec::with_capacity(args.len());
    // row at a time: the unchanged fallback for forms without a typed loop, recorded above.
    for at in 0..rows {
        one.clear();
        for arg in args {
            one.push(arg.as_ref().try_value_at(at)?);
        }
        values.push(row(name, &one, returns, written)?);
    }
    Vector::from_values(returns.clone(), &values)
}

pub fn specialized<V: AsRef<Vector>>(
    name: &str,
    args: &[V],
    returns: &LogicalType,
    rows: usize,
    written: Written<'_>,
) -> Result<Option<Vector>> {
    if let (Some(subtract), [left, right]) = (widened(name), args) {
        return widened_of(subtract, left.as_ref(), right.as_ref(), returns, rows, written);
    }
    match args {
        [value, digits] if matches!(name, "round" | "trunc" | "round_even") => {
            math::rounded_column(name, value.as_ref(), digits.as_ref(), returns, rows)
        }
        [left, right] => {
            let (left, right) = (left.as_ref(), right.as_ref());
            if let Some((op, checks)) = arithmetic_op(name) {
                return arithmetic_of(op, checks, left, right, returns, written);
            }
            match name {
                "&" | "|" | "xor" | "<<" | ">>" => bitwise_of(name, left, right, returns),
                "/" => slash_of(left, right, returns),
                _ => Ok(None),
            }
        }
        [only] => {
            let arg = only.as_ref();
            let base = nulls_of(arg);
            if let Some(data) = arg.data() {
                return unary_data(name, data, identity, base, rows, returns, arg);
            }
            if let Some((codes, values)) = arg.positions()
                && codes.len() >= rows
                && let Some(data) = values.data()
            {
                return unary_data(
                    name,
                    data,
                    move |i| codes[i] as usize,
                    base,
                    rows,
                    returns,
                    arg,
                );
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

pub fn unary_data<A: Fn(usize) -> usize>(
    name: &str,
    data: &Data,
    at: A,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
    arg: &Vector,
) -> Result<Option<Vector>> {
    match name {
        "__brew_zero_to_null" => {
            let validity = Validity::from_iter(rows, |index| {
                base.is_valid(index) && approximate(&arg.value_at(index)) != Some(0.0)
            });
            Ok(Some(arg.clone().with_validity(validity)))
        }
        "-" | "abs" if arg.logical_type() == returns => {
            sign_of(name, data, at, base, rows, returns, arg)
        }
        "~" | "bit_count" => bits_of(name == "~", data, at, &base, rows, returns),
        _ => match name.strip_prefix("__brew_pgproc_").and_then(pgmath::float_unary) {
            Some(body) => math::over_float(body, data, at, base, rows, returns),
            None => math::vectorized(name, data, at, base, rows, returns),
        },
    }
}

/// SQL row adapter; callers must have selected a numeric/encoding overload.
pub fn row(
    name: &str,
    args: &[Value],
    returns: &LogicalType,
    written: Written<'_>,
) -> Result<Value> {
    if args.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    if let Some(src) = name.strip_prefix("__brew_pgproc_") {
        if let Some(v) = pgmath::call(src, args).map_err(Error::unplaced)? {
            return Ok(v);
        }
        if let Some(v) = crate::pgcodec::call(src, args).map_err(Error::unplaced)? {
            return Ok(v);
        }
    }
    if let Some(v) = value(name, args, returns, written) {
        return v;
    }
    Err(Error::internal(format!("unimplemented scalar overload {name}")))
}

/// Legacy callers forward to the same adapters until their own family migrates.
pub fn value(
    name: &str,
    args: &[Value],
    returns: &LogicalType,
    written: Written<'_>,
) -> Option<Result<Value>> {
    if let ("__brew_zero_to_null", [value]) = (name, args) {
        return Some(Ok(if approximate(value) == Some(0.0) { Value::Null } else { value.clone() }));
    }
    if let (Some(subtract), [one, other]) = (widened(name), args) {
        return Some((|| {
            let one = cast::cast_value(one, returns, false)?;
            let other = cast::cast_value(other, returns, false)?;
            row(if subtract { "-" } else { "+" }, &[one, other], returns, written)
        })());
    }
    if let Some(v) = bitstring::value(name, args) {
        return Some(v);
    }
    if let Some(v) = math::value(name, args, returns) {
        return Some(v);
    }
    if let Some(v) = bits::value(name, args) {
        return Some(v);
    }
    Some(match (name, args) {
        ("+", [only]) => Ok(only.clone()),
        ("-", [only]) if is_number(&only.logical_type()) => negate(only, returns),
        ("abs", [only]) => absolute(only, returns),
        ("+", [left, right]) if args.iter().all(|a| is_number(&a.logical_type())) => {
            arithmetic(Op::Add, left, right, returns, written)
        }
        ("-", [left, right]) if args.iter().all(|a| is_number(&a.logical_type())) => {
            arithmetic(Op::Subtract, left, right, returns, written)
        }
        ("*", [left, right]) if args.iter().all(|a| is_number(&a.logical_type())) => {
            arithmetic(Op::Multiply, left, right, returns, written)
        }
        ("%" | "__brew_mod", [left, right]) => {
            arithmetic(Op::Modulo, left, right, returns, written)
        }
        ("//" | "__brew_divide" | "__brew_checked_slash", [left, right]) => {
            arithmetic(Op::Divide, left, right, returns, written)
        }
        (PG_FLOAT_ADD, [left, right]) => pg_float_arithmetic(Op::Add, left, right, returns),
        (PG_FLOAT_SUBTRACT, [left, right]) => {
            pg_float_arithmetic(Op::Subtract, left, right, returns)
        }
        (PG_FLOAT_MULTIPLY, [left, right]) => {
            pg_float_arithmetic(Op::Multiply, left, right, returns)
        }
        (PG_FLOAT_DIVIDE, [left, right]) => pg_float_arithmetic(Op::Divide, left, right, returns),
        ("__brew_checked_remainder", [left, right]) => {
            if approximate(right) == Some(0.0) {
                Err(divided_by_zero(written, "%", left, right))
            } else {
                arithmetic(Op::Modulo, left, right, returns, written)
            }
        }
        ("/", [left, right]) if args.iter().all(|a| is_number(&a.logical_type())) => {
            divide(left, right, returns)
        }
        // The signature cast every argument of these to a type the pin declares for it. A FLOAT
        // or a DOUBLE given to `hex` or `bin` stands for the BIGNUM the pin casts it to.
        ("md5" | "md5_number" | "sha1" | "sha256", [Value::Varchar(text)]) => {
            Ok(crate::hashing::hashed(name, text.as_bytes()))
        }
        ("md5" | "md5_number" | "sha1" | "sha256", [Value::Blob(blob)]) => {
            Ok(crate::hashing::hashed(name, blob))
        }
        ("hex" | "to_hex", [held]) => crate::codec::written(false, held),
        ("bin" | "to_binary", [held]) => crate::codec::written(true, held),
        ("unhex" | "from_hex", [Value::Varchar(text)]) => {
            crate::codec::unhex(text).map(Value::Blob)
        }
        ("unbin" | "from_binary", [Value::Varchar(text)]) => {
            crate::codec::unbin(text).map(Value::Blob)
        }
        ("encode", [Value::Varchar(text)]) => Ok(Value::Blob(text.as_bytes().to_vec())),
        ("decode", [Value::Blob(blob)]) => crate::codec::decode(blob, None).map(Value::Varchar),
        ("decode", [Value::Blob(blob), Value::Varchar(behavior)]) => {
            crate::codec::decode(blob, Some(behavior)).map(Value::Varchar)
        }
        ("base64" | "to_base64", [Value::Blob(blob)]) => {
            Ok(Value::Varchar(crate::codec::base64(blob)))
        }
        ("from_base64", [Value::Varchar(text)]) => crate::codec::from_base64(text).map(Value::Blob),
        ("to_base", [Value::BigInt(number), Value::Integer(radix), min_length @ ..]) => {
            let min_length = match min_length {
                [Value::Integer(min_length)] => *min_length,
                _ => 0,
            };
            crate::codec::to_base(*number, *radix, min_length)
        }
        _ => return None,
    })
}

/// Whether `name` is `__brew_widened_subtract` rather than `__brew_widened_add`, and `None` for
/// any other name.
fn widened(name: &str) -> Option<bool> {
    match name {
        "__brew_widened_add" => Some(false),
        "__brew_widened_subtract" => Some(true),
        _ => None,
    }
}

/// `a + b` or `a - b` of two decimals of at most 18 digits, answered at the wider type `returns`
/// the binder would have cast both of them to.
///
/// The prepared expression writes the call this way when the casts are the only reason the sides
/// would have been 128 bits wide. Two flat 64 bit runs are added or subtracted in 128 bits a row at
/// a time, which cannot overflow, and anything else is cast and handed to `+` or `-` as it was
/// written, so the two always agree.
fn widened_of(
    subtract: bool,
    left: &Vector,
    right: &Vector,
    returns: &LogicalType,
    rows: usize,
    written: Written<'_>,
) -> Result<Option<Vector>> {
    if let (Some(Data::Int64(one)), Some(Data::Int64(other))) = (left.data(), right.data())
        && let (Some(one), Some(other)) = (one.get(..rows), other.get(..rows))
        && matches!(returns, LogicalType::Decimal { width: 19.., .. })
    {
        let base = nulls_of(left).and(&nulls_of(right), rows);
        let pairs = one.iter().zip(other);
        let mut out: Vec<i128> = if subtract {
            pairs.map(|(&x, &y)| i128::from(x) - i128::from(y)).collect()
        } else {
            pairs.map(|(&x, &y)| i128::from(x) + i128::from(y)).collect()
        };
        blank(&mut out, &base);
        let validity = if rows == 0 { Validity::AllValid } else { base.normalize(rows) };
        return finish(returns, Data::Int128(out.into()), validity);
    }
    let (left, right) = (cast(left, returns, false)?, cast(right, returns, false)?);
    let name = if subtract { "-" } else { "+" };
    specialized(name, &[left, right], returns, rows, written)
}

/// SQL exact numbers include the arbitrary-width BIGNUM and PostgreSQL numeric families.
pub(crate) fn is_number(ty: &LogicalType) -> bool {
    ty.is_numeric() || matches!(ty, LogicalType::BigNum | LogicalType::Numeric)
}
