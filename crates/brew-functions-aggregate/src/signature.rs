//! Aggregate definitions, overload rules and diagnostics owned by the aggregate family.
use brew_common::{Error, Field, LogicalType, MAX_DECIMAL_WIDTH, Result};
use brew_expr::function::Signature;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fixed {
    Boolean,
    UInteger,
    BigInt,
    UBigInt,
    HugeInt,
    Double,
    Varchar,
}
impl Fixed {
    pub fn ty(self) -> LogicalType {
        match self {
            Self::Boolean => LogicalType::Boolean,
            Self::UInteger => LogicalType::UInteger,
            Self::BigInt => LogicalType::BigInt,
            Self::UBigInt => LogicalType::UBigInt,
            Self::HugeInt => LogicalType::HugeInt,
            Self::Double => LogicalType::Double,
            Self::Varchar => LogicalType::Varchar,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Arity {
    Exactly(usize),
    Between(usize, Option<usize>),
    OneOf(&'static [usize]),
}

impl Arity {
    const fn exactly(count: usize) -> Self {
        Self::Exactly(count)
    }

    const fn between(least: usize, most: usize) -> Self {
        Self::Between(least, Some(most))
    }

    const fn one_of(counts: &'static [usize]) -> Self {
        Self::OneOf(counts)
    }

    fn accepts(self, count: usize) -> bool {
        match self {
            Self::Exactly(wanted) => count == wanted,
            Self::Between(least, most) => count >= least && most.is_none_or(|most| count <= most),
            Self::OneOf(counts) => counts.contains(&count),
        }
    }
}

/// Aggregate-specific argument coercion and result typing, selected before execution.
/// Literal/dialect adjustments remain in the SQL binder; these rules own type-only overloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shape {
    /// sum(value): promote inputs, then widen integers/decimals for the running total.
    Accumulated,
    /// count/entropy/sketch: keep the input types and return the declared fixed type.
    AnyTo(Fixed),
    /// first/last/any_value/mode: preserve the selected value's input type.
    AsGiven,
    /// bitstring_agg(value[, minimum, maximum]): keep the integer type and return BIT.
    Bits,
    /// bit_and/or/xor: promote integers; all-NULL inputs resolve to BIGINT.
    Bitwise,
    /// quantile_cont(value, fraction): interpolate a supported numeric or temporal value type.
    Continuous,
    /// mad(value): interpolate values; temporal distances return INTERVAL.
    Deviation,
    /// approx_quantile(value, fraction): select the digest's value and scalar/list fraction types.
    Digested,
    /// quantile_disc(value, fraction): preserve the value type, returning a list for list fractions.
    Discrete,
    /// min/max(value[, count]): preserve the value type, or return a list for the top-count form.
    Extreme,
    /// Statistical aggregates cast every argument to the first type and return the second type.
    FixedTo(Fixed, Fixed),
    /// histogram(value[, bins]): reconcile the bin element type and return MAP(value, UBIGINT).
    Histogram,
    /// list(value): return LIST of the input element type, including an untyped NULL element.
    Listed,
    /// median(value): interpolate where supported, otherwise preserve the selected value's type.
    Median,
    /// arg_min/max(value, key[, count]): preserve value/key types; count selects a list result.
    Picked,
    /// lttb(x, y, count): select supported coordinate types and return LIST(STRUCT(x, y)).
    Plotted,
    /// avg(value): promote the input and return the declared mean type.
    PromotedTo(Fixed),
    /// reservoir_quantile(value, fraction[, sample_size]): select value/fraction/count overloads.
    Sampled,
    /// approx_top_k(value, count): preserve values, coerce count to BIGINT, return LIST(value).
    Topped,
    /// combine_aggr(state[, repetitions]): return the same state type; repetitions is BIGINT.
    /// This is state merging, independent of window offsets and default-value arguments.
    RepeatedState,
    /// Boolean aggregates accept inputs that widen to the first type and return the second type.
    Widened(Fixed, Fixed),
}
#[derive(Debug, Clone, Copy)]
pub struct Definition {
    pub name: &'static str,
    pub arity: Arity,
    pub shape: Shape,
    pub numeric_only: bool,
}
type Entry = Definition;
const fn aggregate(name: &'static str, arity: Arity, shape: Shape, numeric_only: bool) -> Entry {
    Entry { name, arity, shape, numeric_only }
}
pub fn definitions() -> &'static [Definition] {
    DEFINITIONS
}
const DEFINITIONS: &[Definition] = &[
    aggregate("count_star", Arity::exactly(0), Shape::AnyTo(Fixed::BigInt), false),
    aggregate("count", Arity::exactly(1), Shape::AnyTo(Fixed::BigInt), false),
    aggregate("sum", Arity::exactly(1), Shape::Accumulated, true),
    aggregate("avg", Arity::exactly(1), Shape::PromotedTo(Fixed::Double), true),
    aggregate("min", Arity::between(1, 2), Shape::Extreme, false),
    aggregate("max", Arity::between(1, 2), Shape::Extreme, false),
    aggregate("list", Arity::exactly(1), Shape::Listed, false),
    aggregate("first", Arity::exactly(1), Shape::AsGiven, false),
    aggregate("last", Arity::exactly(1), Shape::AsGiven, false),
    aggregate("any_value", Arity::exactly(1), Shape::AsGiven, false),
    aggregate("bool_and", Arity::exactly(1), Shape::Widened(Fixed::Boolean, Fixed::Boolean), false),
    aggregate("bool_or", Arity::exactly(1), Shape::Widened(Fixed::Boolean, Fixed::Boolean), false),
    aggregate("bit_and", Arity::exactly(1), Shape::Bitwise, false),
    aggregate("bit_or", Arity::exactly(1), Shape::Bitwise, false),
    aggregate("bit_xor", Arity::exactly(1), Shape::Bitwise, false),
    // The pin declares these over DOUBLE alone, so a string or a boolean is refused rather than
    // read as a number.
    aggregate("product", Arity::exactly(1), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate("var_samp", Arity::exactly(1), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate("var_pop", Arity::exactly(1), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate("stddev_samp", Arity::exactly(1), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate("stddev_pop", Arity::exactly(1), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate("sem", Arity::exactly(1), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate("fsum", Arity::exactly(1), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate("favg", Arity::exactly(1), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate("count_if", Arity::exactly(1), Shape::Widened(Fixed::Boolean, Fixed::HugeInt), false),
    aggregate("entropy", Arity::exactly(1), Shape::AnyTo(Fixed::Double), false),
    aggregate("approx_count_distinct", Arity::exactly(1), Shape::AnyTo(Fixed::BigInt), false),
    aggregate("histogram", Arity::between(1, 2), Shape::Histogram, false),
    aggregate("histogram_exact", Arity::exactly(2), Shape::Histogram, false),
    // A bit per value from the smallest to the largest, set for the values that came up.
    aggregate("bitstring_agg", Arity::one_of(&[1, 3]), Shape::Bits, false),
    aggregate("skewness", Arity::exactly(1), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate("kurtosis", Arity::exactly(1), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate(
        "kurtosis_pop",
        Arity::exactly(1),
        Shape::FixedTo(Fixed::Double, Fixed::Double),
        true,
    ),
    // The pairs, each `(y, x)` in that order.
    aggregate("corr", Arity::exactly(2), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate("covar_pop", Arity::exactly(2), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate("covar_samp", Arity::exactly(2), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate("regr_avgx", Arity::exactly(2), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate("regr_avgy", Arity::exactly(2), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate(
        "regr_count",
        Arity::exactly(2),
        Shape::FixedTo(Fixed::Double, Fixed::UInteger),
        true,
    ),
    aggregate(
        "regr_intercept",
        Arity::exactly(2),
        Shape::FixedTo(Fixed::Double, Fixed::Double),
        true,
    ),
    aggregate("regr_r2", Arity::exactly(2), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate("regr_slope", Arity::exactly(2), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate("regr_sxx", Arity::exactly(2), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate("regr_sxy", Arity::exactly(2), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate("regr_syy", Arity::exactly(2), Shape::FixedTo(Fixed::Double, Fixed::Double), true),
    aggregate(
        "string_agg",
        Arity::between(1, 2),
        Shape::FixedTo(Fixed::Varchar, Fixed::Varchar),
        false,
    ),
    aggregate("quantile_cont", Arity::exactly(2), Shape::Continuous, false),
    aggregate("quantile_disc", Arity::exactly(2), Shape::Discrete, false),
    aggregate("reservoir_quantile", Arity::between(2, 3), Shape::Sampled, false),
    aggregate("approx_quantile", Arity::exactly(2), Shape::Digested, false),
    aggregate("approx_top_k", Arity::exactly(2), Shape::Topped, false),
    // A state and how many times to fold it in, which the pin declares the way it declares `lag`.
    aggregate("combine_aggr", Arity::between(1, 2), Shape::RepeatedState, false),
    aggregate("lttb", Arity::exactly(3), Shape::Plotted, false),
    aggregate("median", Arity::exactly(1), Shape::Median, false),
    aggregate("mad", Arity::exactly(1), Shape::Deviation, false),
    aggregate("mode", Arity::exactly(1), Shape::AsGiven, false),
    aggregate("arg_min", Arity::between(2, 3), Shape::Picked, false),
    aggregate("arg_max", Arity::between(2, 3), Shape::Picked, false),
    aggregate("arg_min_null", Arity::exactly(2), Shape::Picked, false),
    aggregate("arg_max_null", Arity::exactly(2), Shape::Picked, false),
    aggregate("arg_min_nulls_last", Arity::between(2, 3), Shape::Picked, false),
    aggregate("arg_max_nulls_last", Arity::between(2, 3), Shape::Picked, false),
];
fn bitstring(name: &str, arguments: &[LogicalType]) -> Option<(Vec<LogicalType>, LogicalType)> {
    use LogicalType::{Bit, Null};
    if matches!(name, "bit_and" | "bit_or" | "bit_xor") && arguments == [Bit] {
        return Some((vec![Bit], Bit));
    }
    if name == "bitstring_agg"
        && !arguments.is_empty()
        && arguments[0].is_integer()
        && arguments[1..].iter().all(|ty| ty.is_integer() || *ty == Null)
    {
        return Some((vec![arguments[0].clone(); arguments.len()], Bit));
    }
    None
}
fn bignummed(name: &str, arguments: &[LogicalType]) -> Option<(Vec<LogicalType>, LogicalType)> {
    (name == "sum" && arguments == [LogicalType::BigNum])
        .then(|| (vec![LogicalType::BigNum], LogicalType::BigNum))
}
fn numericked(name: &str, arguments: &[LogicalType]) -> Option<(Vec<LogicalType>, LogicalType)> {
    (matches!(name, "sum" | "avg") && arguments == [LogicalType::Numeric])
        .then(|| (vec![LogicalType::Numeric], LogicalType::Numeric))
}
fn fractioned(fraction: &LogicalType, answer: LogicalType) -> LogicalType {
    if matches!(fraction, LogicalType::List(_)) { LogicalType::list(answer) } else { answer }
}
fn interpolated(value: &LogicalType) -> Option<LogicalType> {
    Some(match value {
        LogicalType::Null | LogicalType::Double => LogicalType::Double,
        LogicalType::Float => LogicalType::Float,
        LogicalType::Decimal { .. } => value.clone(),
        integer if integer.is_integer() => LogicalType::Double,
        LogicalType::Date
        | LogicalType::Timestamp
        | LogicalType::TimestampS
        | LogicalType::TimestampMs
        | LogicalType::TimestampNs => LogicalType::Timestamp,
        LogicalType::TimestampTz => LogicalType::TimestampTz,
        LogicalType::Time => LogicalType::Time,
        _ => return None,
    })
}
fn sampled(arguments: &[LogicalType]) -> Option<(Vec<LogicalType>, LogicalType)> {
    let held = match &arguments[0] {
        LogicalType::UTinyInt
        | LogicalType::USmallInt
        | LogicalType::UInteger
        | LogicalType::Null => LogicalType::BigInt,
        LogicalType::UBigInt => LogicalType::HugeInt,
        LogicalType::UHugeInt => LogicalType::Double,
        ty @ (LogicalType::TinyInt
        | LogicalType::SmallInt
        | LogicalType::Integer
        | LogicalType::BigInt
        | LogicalType::HugeInt
        | LogicalType::Float
        | LogicalType::Double
        | LogicalType::Decimal { .. }) => ty.clone(),
        _ => return None,
    };
    let number = |ty: &LogicalType| ty.is_numeric() || *ty == LogicalType::Null;
    let fraction = match &arguments[1] {
        LogicalType::List(element) if number(element) => LogicalType::list(LogicalType::Double),
        ty if number(ty) => LogicalType::Double,
        _ => return None,
    };
    let mut wanted = vec![held.clone(), fraction.clone()];
    if let Some(size) = arguments.get(2) {
        let fits = matches!(
            size,
            LogicalType::TinyInt
                | LogicalType::SmallInt
                | LogicalType::Integer
                | LogicalType::UTinyInt
                | LogicalType::USmallInt
                | LogicalType::Null
        );
        if !fits {
            return None;
        }
        wanted.push(LogicalType::Integer);
    }
    Some((wanted, fractioned(&fraction, held)))
}
fn digested(arguments: &[LogicalType]) -> Option<(Vec<LogicalType>, LogicalType)> {
    let floats = |ty: &LogicalType| {
        matches!(ty, LogicalType::Float | LogicalType::Decimal { .. } | LogicalType::Null)
            || ty.is_integer()
    };
    let (fraction, listed) = match &arguments[1] {
        LogicalType::List(element) if floats(element) => {
            (LogicalType::list(LogicalType::Float), true)
        }
        ty if floats(ty) => (LogicalType::Float, false),
        _ => return None,
    };
    let held = match &arguments[0] {
        LogicalType::TinyInt if listed => LogicalType::TinyInt,
        LogicalType::Float if listed => LogicalType::Float,
        ty @ LogicalType::Decimal { .. } if listed => ty.clone(),
        LogicalType::Decimal { width, .. } => match width {
            ..=4 => LogicalType::SmallInt,
            5..=9 => LogicalType::Integer,
            10..=18 => LogicalType::BigInt,
            _ => LogicalType::HugeInt,
        },
        LogicalType::TinyInt
        | LogicalType::UTinyInt
        | LogicalType::USmallInt
        | LogicalType::UInteger
        | LogicalType::Null => LogicalType::BigInt,
        LogicalType::UBigInt => LogicalType::HugeInt,
        LogicalType::UHugeInt | LogicalType::Float => LogicalType::Double,
        LogicalType::TimestampS | LogicalType::TimestampMs | LogicalType::TimestampNs => {
            LogicalType::Timestamp
        }
        ty @ (LogicalType::SmallInt
        | LogicalType::Integer
        | LogicalType::BigInt
        | LogicalType::HugeInt
        | LogicalType::Double
        | LogicalType::Date
        | LogicalType::Time
        | LogicalType::Timestamp
        | LogicalType::TimestampTz) => ty.clone(),
        _ => return None,
    };
    Some((vec![held.clone(), fraction.clone()], fractioned(&fraction, held)))
}
fn counted(ty: &LogicalType) -> bool {
    matches!(
        ty,
        LogicalType::TinyInt
            | LogicalType::SmallInt
            | LogicalType::Integer
            | LogicalType::BigInt
            | LogicalType::UTinyInt
            | LogicalType::USmallInt
            | LogicalType::UInteger
            | LogicalType::Varchar
            | LogicalType::Null
    )
}
fn plotted(arguments: &[LogicalType]) -> Option<(Vec<LogicalType>, LogicalType)> {
    let real = |ty: &LogicalType| match ty {
        LogicalType::Float => Some(LogicalType::Float),
        LogicalType::Double | LogicalType::Decimal { .. } | LogicalType::Null => {
            Some(LogicalType::Double)
        }
        ty if ty.is_integer() => Some(LogicalType::Double),
        _ => None,
    };
    let x = match &arguments[0] {
        LogicalType::Date => LogicalType::TimestampNs,
        ty @ (LogicalType::Timestamp
        | LogicalType::TimestampS
        | LogicalType::TimestampMs
        | LogicalType::TimestampNs
        | LogicalType::TimestampTz) => ty.clone(),
        ty => real(ty)?,
    };
    let y = real(&arguments[1])?;
    if !counted(&arguments[2]) {
        return None;
    }
    let point = LogicalType::Struct(vec![Field::new("x", x.clone()), Field::new("y", y.clone())]);
    Some((vec![x, y, LogicalType::BigInt], LogicalType::list(point)))
}
fn accumulator(ty: &LogicalType) -> LogicalType {
    match ty {
        _ if ty.is_integer() => LogicalType::HugeInt,
        LogicalType::Float => LogicalType::Double,
        LogicalType::Decimal { scale, .. } => {
            LogicalType::Decimal { width: MAX_DECIMAL_WIDTH, scale: *scale }
        }
        _ => ty.clone(),
    }
}
fn promote_all(name: &str, arguments: &[LogicalType]) -> Result<LogicalType> {
    // Only reachable for a signature whose arity allows no arguments and whose shape promotes,
    // which is a combination the table does not contain and which the test below holds it to.
    let mut common = match arguments.first() {
        Some(first) => first.clone(),
        None => {
            return Err(Error::internal(format!("{name} promotes over no arguments")));
        }
    };
    for ty in &arguments[1..] {
        common = common.promote(ty).ok_or_else(|| {
            Error::binder(format!(
                "No function matches the given name and argument types '{name}({})'. You might need to add explicit type casts.",
                arguments.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
            ))
        })?;
    }
    // Every argument was a null literal, which has no type. Untyped null is not a type an executor
    // can hold a vector of, so it becomes an integer, which is what DuckDB does with `SELECT NULL`.
    if common == LogicalType::Null {
        common = LogicalType::Integer;
    }
    Ok(common)
}
fn list_element(arguments: &[LogicalType]) -> Result<LogicalType> {
    let mut element = LogicalType::Null;
    for ty in arguments {
        element = element.promote(ty).ok_or_else(|| {
            Error::binder(format!("Cannot mix values of type {element} and type {ty} in a list"))
        })?;
    }
    Ok(element)
}
fn no_match(name: &str, arguments: &[LogicalType]) -> Error {
    let types = arguments.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ");
    no_match_spelled(name, &types)
}
fn no_match_spelled(name: &str, types: &str) -> Error {
    let mut message = format!(
        "No function matches the given name and argument types '{name}({types})'. You might need to add explicit type casts."
    );
    let mut known = CANDIDATES.iter();
    if let Some((_, overloads)) = known.find(|(entry, _)| *entry == name) {
        message.push_str("\n\tCandidate functions:");
        for overload in *overloads {
            message.push_str("\n\t");
            message.push_str(overload);
        }
        message.push('\n');
    }
    Error::binder(message)
}

pub fn resolve(at: usize, arguments: &[LogicalType]) -> Result<Signature> {
    let entry = &DEFINITIONS[at];
    let name = entry.name;
    if !entry.arity.accepts(arguments.len()) {
        return Err(no_match(name, arguments));
    }
    if name == "avg"
        && let Some(signature) = temporal_average(arguments)
    {
        return Ok(signature);
    }
    if entry.computes_variant() && arguments.contains(&LogicalType::Variant) {
        let beside = arguments
            .iter()
            .find(|t| !matches!(t, LogicalType::Variant | LogicalType::Null))
            .cloned();
        for ty in beside.into_iter().chain([
            LogicalType::BigInt,
            LogicalType::Integer,
            LogicalType::HugeInt,
            LogicalType::Double,
            LogicalType::Bit,
            LogicalType::Blob,
            LogicalType::Varchar,
        ]) {
            let replaced = arguments
                .iter()
                .map(|t| if *t == LogicalType::Variant { ty.clone() } else { t.clone() })
                .collect::<Vec<_>>();
            if let Ok(answer) = resolve(at, &replaced) {
                return Ok(answer);
            }
        }
        return Err(no_match(name, arguments));
    }
    if let Some((arguments, returns)) = bitstring(name, arguments)
        .or_else(|| bignummed(name, arguments))
        .or_else(|| numericked(name, arguments))
    {
        return Ok(Signature { arguments, returns });
    }
    if name == "sum" && arguments == [LogicalType::Boolean] {
        return Ok(Signature {
            arguments: vec![LogicalType::Integer],
            returns: LogicalType::HugeInt,
        });
    }
    let wide = |ty: &LogicalType| matches!(ty, LogicalType::BigNum | LogicalType::Numeric);
    if entry.numeric_only && arguments.iter().any(wide) {
        let doubles = arguments
            .iter()
            .map(|ty| if wide(ty) { LogicalType::Double } else { ty.clone() })
            .collect::<Vec<_>>();
        return resolve(at, &doubles).map_err(|_| no_match(name, arguments));
    }
    if entry.numeric_only && arguments.iter().any(|t| !t.is_numeric() && *t != LogicalType::Null) {
        return Err(no_match(name, arguments));
    }
    let (cast_to, returns) = match entry.shape {
        Shape::PromotedTo(fixed) => {
            let common = promote_all(name, arguments)?;
            (vec![common; arguments.len()], fixed.ty())
        }
        Shape::FixedTo(argument, result) => (vec![argument.ty(); arguments.len()], result.ty()),

        Shape::Widened(argument, result) => {
            let wanted = argument.ty();
            for ty in arguments {
                // A null is accepted here for the reason it is accepted above, and it is the only
                // type that does not have to promote anywhere, since it has nothing to promote.
                if *ty != LogicalType::Null && ty.promote(&wanted).as_ref() != Some(&wanted) {
                    return Err(no_match(entry.name, arguments));
                }
            }
            (vec![wanted; arguments.len()], result.ty())
        }
        Shape::AnyTo(result) => (arguments.to_vec(), result.ty()),
        Shape::Accumulated => {
            let common = promote_all(name, arguments)?;
            let returns = accumulator(&common);
            (vec![common; arguments.len()], returns)
        }
        Shape::Bitwise => {
            // A null literal promotes to INTEGER on its own, and the pin's answer is BIGINT.
            let common = if arguments.iter().all(|ty| *ty == LogicalType::Null) {
                LogicalType::BigInt
            } else {
                promote_all(name, arguments)?
            };
            if !common.is_integer() {
                return Err(no_match(entry.name, arguments));
            }
            (vec![common.clone(); arguments.len()], common)
        }
        Shape::Discrete => {
            let (value, fraction) = (&arguments[0], &arguments[1]);
            (vec![value.clone(), fraction.clone()], fractioned(fraction, value.clone()))
        }
        Shape::Continuous => {
            let (value, fraction) = (&arguments[0], &arguments[1]);
            let held = interpolated(value).ok_or_else(|| no_match(entry.name, arguments))?;
            (vec![held.clone(), fraction.clone()], fractioned(fraction, held))
        }
        Shape::Sampled => sampled(arguments).ok_or_else(|| no_match(entry.name, arguments))?,
        Shape::Digested => digested(arguments).ok_or_else(|| no_match(entry.name, arguments))?,
        Shape::Topped if counted(&arguments[1]) => (
            vec![arguments[0].clone(), LogicalType::BigInt],
            LogicalType::list(arguments[0].clone()),
        ),
        Shape::Plotted => plotted(arguments).ok_or_else(|| no_match(entry.name, arguments))?,
        Shape::Topped => return Err(no_match(entry.name, arguments)),
        Shape::Extreme => match arguments {
            [_] => {
                let common = promote_all(name, arguments)?;
                (vec![common.clone()], common)
            }
            [value, n] if counted(n) => {
                (vec![value.clone(), LogicalType::BigInt], LogicalType::list(value.clone()))
            }
            _ => return Err(no_match(entry.name, arguments)),
        },
        Shape::Picked => match arguments {
            [arg, by] => (vec![arg.clone(), by.clone()], arg.clone()),
            [arg, by, n] if counted(n) => {
                (vec![arg.clone(), by.clone(), LogicalType::BigInt], LogicalType::list(arg.clone()))
            }
            _ => return Err(no_match(entry.name, arguments)),
        },
        Shape::Histogram => match arguments {
            [value] => (vec![value.clone()], LogicalType::map(value.clone(), LogicalType::UBigInt)),
            [value, LogicalType::List(_) | LogicalType::Null] => {
                let key = match value {
                    LogicalType::Decimal { .. } => LogicalType::Double,
                    _ => value.clone(),
                };
                let returns = LogicalType::map(key.clone(), LogicalType::UBigInt);
                (vec![key.clone(), LogicalType::list(key)], returns)
            }
            _ => return Err(no_match(entry.name, arguments)),
        },
        Shape::Bits => {
            bitstring(entry.name, arguments).ok_or_else(|| no_match(entry.name, arguments))?
        }
        Shape::Median => {
            let value = &arguments[0];
            let held = match value {
                LogicalType::Interval => Some(LogicalType::Interval),
                _ => interpolated(value),
            };
            let held = held.unwrap_or_else(|| value.clone());
            (vec![held.clone()], held)
        }
        Shape::Deviation => {
            let held =
                interpolated(&arguments[0]).ok_or_else(|| no_match(entry.name, arguments))?;
            let returns = match held {
                LogicalType::Timestamp | LogicalType::TimestampTz | LogicalType::Time => {
                    LogicalType::Interval
                }
                ref number => number.clone(),
            };
            (vec![held], returns)
        }
        Shape::Listed => {
            let element = list_element(arguments)?;
            (vec![element.clone(); arguments.len()], LogicalType::list(element))
        }
        Shape::RepeatedState => {
            let first = arguments[0].clone();
            let mut cast_to = vec![first.clone(); arguments.len()];
            if let Some(count) = cast_to.get_mut(1) {
                *count = LogicalType::BigInt;
            }
            (cast_to, first)
        }
        Shape::AsGiven => (vec![arguments[0].clone()], arguments[0].clone()),
    };
    Ok(Signature { arguments: cast_to, returns })
}

/// Temporal avg preserves microsecond time/timestamp or interval values. A DATE and timestamps
/// with another precision first cast to TIMESTAMP, matching the native temporal accumulator.
fn temporal_average(arguments: &[LogicalType]) -> Option<Signature> {
    use LogicalType::{
        Date, Interval, Time, TimeTz, Timestamp, TimestampMs, TimestampNs, TimestampS, TimestampTz,
    };
    let [argument] = arguments else { return None };
    let ty = match argument {
        Interval | Time | TimeTz | Timestamp | TimestampTz => argument.clone(),
        Date | TimestampS | TimestampMs | TimestampNs => Timestamp,
        _ => return None,
    };
    Some(Signature { arguments: vec![ty.clone()], returns: ty })
}
impl Definition {
    pub fn computes_variant(&self) -> bool {
        matches!(self.shape, Shape::Accumulated | Shape::PromotedTo(_))
    }
}
const SAME: &str = "T";
const ANY: &str = "ANY";
const SAME_LIST: &str = "T[]";
const NULL_LIST: &str = "\"NULL\"[]";
const ANY_LIST: &str = "ANY[]";
impl Fixed {
    /// The name this type goes by in a catalog table, which is the name a cast spells.
    const fn name(self) -> &'static str {
        match self {
            Self::Boolean => "BOOLEAN",
            Self::UInteger => "UINTEGER",
            Self::BigInt => "BIGINT",
            Self::UBigInt => "UBIGINT",
            Self::HugeInt => "HUGEINT",
            Self::Double => "DOUBLE",
            Self::Varchar => "VARCHAR",
        }
    }
}
impl Definition {
    pub fn declared(&self, count: usize) -> (Vec<&'static str>, &'static str) {
        self.shape.declared(count)
    }
}
impl Shape {
    fn declared(self, count: usize) -> (Vec<&'static str>, &'static str) {
        let all = |name: &'static str| vec![name; count];
        let leading = |taken: usize, first: &'static str, rest: &'static str| {
            (0..count).map(|at| if at < taken { first } else { rest }).collect::<Vec<_>>()
        };
        match self {
            Self::Bitwise => (all(SAME), SAME),

            Self::Accumulated => (all(SAME), ANY),
            Self::PromotedTo(fixed) => (all(SAME), fixed.name()),

            Self::FixedTo(from, to) | Self::Widened(from, to) => (all(from.name()), to.name()),
            Self::AnyTo(fixed) => (all(ANY), fixed.name()),
            Self::RepeatedState => (leading(1, ANY, "BIGINT"), ANY),

            Self::AsGiven => (all(ANY), ANY),

            Self::Listed => (all(SAME), if count == 0 { NULL_LIST } else { SAME_LIST }),

            Self::Discrete | Self::Continuous => (leading(1, ANY, "DOUBLE"), ANY),
            Self::Sampled => ([ANY, "DOUBLE", "INTEGER"][..count.min(3)].to_vec(), ANY),
            Self::Digested => (vec![ANY, "FLOAT"], ANY),
            Self::Topped => (vec![ANY, "BIGINT"], ANY_LIST),
            Self::Plotted => (vec!["DOUBLE", "DOUBLE", "BIGINT"], ANY_LIST),
            Self::Median | Self::Deviation => (all(ANY), ANY),
            Self::Picked => (leading(2, ANY, "BIGINT"), ANY),
            Self::Extreme if count == 2 => (vec![ANY, "BIGINT"], ANY_LIST),
            Self::Extreme => (all(SAME), SAME),
            Self::Histogram => (leading(1, ANY, ANY_LIST), "MAP"),
            Self::Bits => (all(ANY), "BIT"),
        }
    }
}

pub const CANDIDATES: &[(&str, &[&str])] = &[];

pub const ALIASES: &[(&str, &str)] = &[
    ("mean", "avg"),
    ("array_agg", "list"),
    ("arbitrary", "first"),
    ("stddev", "stddev_samp"),
    ("variance", "var_samp"),
    ("group_concat", "string_agg"),
    ("quantile", "quantile_disc"),
    ("argmin", "arg_min"),
    ("countif", "count_if"),
    ("kahan_sum", "fsum"),
    ("sumkahan", "fsum"),
    ("min_by", "arg_min"),
    ("argmax", "arg_max"),
    ("max_by", "arg_max"),
    ("listagg", "string_agg"),
];
