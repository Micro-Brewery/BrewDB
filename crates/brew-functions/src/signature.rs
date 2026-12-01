//! Compatibility catalog and overload facade for the migrating function families.
//!
//! Numeric, text, temporal, JSON and context definitions are owned by brew-functions-scalar.
//! Nested and aggregate definitions are owned by their respective function crates.
//! Dedicated window definitions migrate in R10.
//! SQL-specific literal typing stays with the binder; no computation depends on this facade.

#[cfg(test)]
use brew_common::MAX_DECIMAL_WIDTH;
use brew_common::{Error, LogicalType, Result};
pub use brew_functions_scalar::family_signature::json_text_at;
use brew_functions_scalar::family_signature::{
    JSON_NAMES, JSONED, READ_OFF, every_match, filename, jsoned, printed, temporal,
};

/// Whether a name is a scalar function, an aggregate or a window.
///
/// The binder needs to ask before it knows which slot the call goes in, since an aggregate is only
/// legal in an aggregate list and the error for one in the wrong place should say so.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionKind {
    /// One row in, one row out.
    Scalar,
    /// Many rows in, one row out.
    Aggregate,
    /// Many rows in, one row out per row, and the answer comes from where the row sits.
    ///
    /// Every aggregate is also usable as a window, so this is not the kind of everything that can
    /// go inside an `OVER`. It is the kind of the names that can go nowhere else, which is why a
    /// call to one without an `OVER` is an error rather than a call.
    Window,
}

/// A resolved call.
///
/// `arguments` is what the arguments have to be cast to and not what they were, so the binder can
/// insert the casts without redoing the resolution. It is the same length as what was passed in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved {
    /// The function's own name, which is what the plan records.
    pub name: &'static str,
    /// Scalar or aggregate.
    pub kind: FunctionKind,
    /// What each argument has to be cast to.
    pub arguments: Vec<LogicalType>,
    /// What the call produces.
    pub returns: LogicalType,
}

/// How the argument types decide the return type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shape {
    /// lag/lead(value[, offset[, default]]) and nth_value(value, position).
    /// The result keeps the value type; offset/position becomes BIGINT and default becomes value.
    /// Catalog spelling of that type (T or ANY) is independent of argument coercion.
    PositionalWindowValue(WindowTypeDisplay),
    /// Compatibility indexes delegate metadata and resolution to the owning function family.
    Migrated(usize),
    Family(usize),
    Nested(usize),
    Aggregate(usize),
    /// All operands meet at one type; the result has that same type (for example comparisons).
    Promoted,
    /// Cast every argument to the first fixed type and return the second type.
    FixedTo(Fixed, Fixed),
    /// Accept only arguments that widen to the first fixed type; return the second type.
    Widened(Fixed, Fixed),
    /// Preserve argument types and return a fixed type (for example ranking windows).
    AnyTo(Fixed),
    /// Cast the first N arguments, preserve the rest, and return a fixed type.
    LeadingFixedTo(usize, Fixed, Fixed),
    /// nullif compares promoted operands but returns the original first-argument type.
    PromotedToFirst,
    /// fill preserves its input value type; interpolation constraints belong to the binder.
    AsGiven,
    /// cast_to_type takes its result type from the second argument.
    Retyped,
    /// range/generate_series select integer or temporal overloads and return a list.
    Ranged,
    /// equi_width_bins reconciles numeric/temporal bounds, count and rounding flag.
    Binned,
}

/// Catalog spelling of a positional window function's input and output type.
///
/// `T` says the two are the same type and `ANY` says the name does not commit to one. They mean the
/// same thing to the binder, since both resolve from what was passed, and they are different words
/// in the table `duckdb_functions()` prints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WindowTypeDisplay {
    Same,
    Any,
}

impl WindowTypeDisplay {
    const fn name(self) -> &'static str {
        match self {
            Self::Same => SAME,
            Self::Any => ANY,
        }
    }
}

/// The return types a signature can name outright.
///
/// A small enum rather than a `LogicalType` so that the table stays a `const` and there is no
/// allocation behind a lookup that happens once per expression in every query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fixed {
    Boolean,
    BigInt,
    UBigInt,
    Double,
    Varchar,
    TimeTz,
    /// `TYPE`, a type as a value.
    Type,
    /// The type of a bare `NULL`, which is what `setseed` answers.
    /// `VARCHAR[]`, which is what the splits answer.
    Blob,
}

impl Fixed {
    fn ty(self) -> LogicalType {
        match self {
            Self::Boolean => LogicalType::Boolean,
            Self::BigInt => LogicalType::BigInt,
            Self::UBigInt => LogicalType::UBigInt,
            Self::Double => LogicalType::Double,
            Self::Varchar => LogicalType::Varchar,
            Self::TimeTz => LogicalType::TimeTz,
            Self::Type => LogicalType::Type,
            Self::Blob => LogicalType::Blob,
        }
    }
}

/// How many arguments a function takes.
///
/// A range rather than a count because `-` is both the negation and the subtraction, and one name
/// with two arities is much less trouble than two names that the transformer would have to tell
/// apart before the binder ever sees the call.
///
/// `OneOf` is the range with a hole in it. `make_date` takes one argument or three and not two, and
/// a range that accepted two would bind a call DuckDB refuses and then have nothing to compute.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Arity {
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

    const fn at_least(least: usize) -> Self {
        Self::Between(least, None)
    }

    fn accepts(self, count: usize) -> bool {
        match self {
            Self::Exactly(wanted) => count == wanted,
            Self::Between(least, most) => count >= least && most.is_none_or(|most| count <= most),
            Self::OneOf(counts) => counts.contains(&count),
        }
    }

    /// Every count this accepts, with an open end stopped one past where it starts, for the tests
    /// that hold each row of the table to its own shape at each count it claims to take.
    #[cfg(test)]
    fn counts(self) -> Vec<usize> {
        match self {
            Self::Exactly(count) => vec![count],
            Self::Between(least, most) => (least..=most.unwrap_or(least + 1)).collect(),
            Self::OneOf(counts) => counts.to_vec(),
        }
    }

    #[cfg(test)]
    fn least(self) -> usize {
        match self {
            Self::Exactly(count) | Self::Between(count, _) => count,
            Self::OneOf(counts) => counts.iter().copied().min().unwrap_or(0),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Entry {
    name: &'static str,
    kind: FunctionKind,
    arity: Arity,
    shape: Shape,
    /// Whether every argument has to be a number, which is the only argument constraint M0 needs.
    numeric_only: bool,
}

/// The whole table.
///
/// One row per name. There are no overloads by argument type in here yet, because every name below
/// has exactly one shape, and a second row for a name would need a rule for which one wins that is
/// worth writing when there is a name that needs it.
const TABLE: &[Entry] = &[
    // The digests and the functions that write bytes or numbers as text and read them back. Each
    // has overloads over types other than strings, so these are read off by [`rewritten`] too, and
    // every spelling has a row of its own so a refusal names the one that was written.
    // The functions that count a grapheme cluster as one character, and `reverse`, which reverses
    // clusters rather than code points. The counts are BIGINT parameters that take nothing wider.

    // Pattern matching. The transformer emits the operator spellings, so those are the names, and
    // `LIKE` is one of them rather than a keyword the binder has to know about separately.

    // `GLOB` is `~~~`, and a `LIKE` with an `ESCAPE` on it is one of these four with the escape
    // as the third argument.

    // Logic. `AND` and `OR` are conjunctions in the plan rather than calls, so only `NOT` is here.
    Entry {
        name: "not",
        kind: FunctionKind::Scalar,
        arity: Arity::exactly(1),
        shape: Shape::FixedTo(Fixed::Boolean, Fixed::Boolean),
        numeric_only: false,
    },
    // `coalesce` promotes across every argument, which is exactly what `Shape::Promoted` says, and
    // it is the one scalar here that takes a variable number of them.
    Entry {
        name: "coalesce",
        kind: FunctionKind::Scalar,
        arity: Arity::at_least(1),
        shape: Shape::Promoted,
        numeric_only: false,
    },
    // `greatest` and `least` promote across every argument the way `coalesce` does, and they
    // skip a null argument rather than answering null for it.
    Entry {
        name: "greatest",
        kind: FunctionKind::Scalar,
        arity: Arity::at_least(1),
        shape: Shape::Promoted,
        numeric_only: false,
    },
    Entry {
        name: "least",
        kind: FunctionKind::Scalar,
        arity: Arity::at_least(1),
        shape: Shape::Promoted,
        numeric_only: false,
    },
    // `nullif(a, b)` is a macro upstream, `CASE WHEN a = b THEN NULL ELSE a END`, and it is a
    // function here because the column it produces is named after the call rather than after the
    // expansion. What that costs is the message for the wrong number of arguments: upstream's is a
    // binder error about a macro listing `"nullif"(a, b)` under `Candidate macros:`, and the one
    // below is the ordinary sentence about a function. Both refuse, and the reachable spelling of the
    // mistake is the quoted `"nullif"(1)`, since the grammar has NULLIF with exactly two arguments
    // and refuses any other count before the binder sees it.
    Entry {
        name: "nullif",
        kind: FunctionKind::Scalar,
        arity: Arity::exactly(2),
        shape: Shape::PromotedToFirst,
        numeric_only: false,
    },
    // `range` and `generate_series` as scalars, which answer with the whole series as one list.
    // The table functions of the same names are a different table and are not affected.
    Entry {
        name: "range",
        kind: FunctionKind::Scalar,
        arity: Arity::between(1, 3),
        shape: Shape::Ranged,
        numeric_only: false,
    },
    Entry {
        name: "generate_series",
        kind: FunctionKind::Scalar,
        arity: Arity::between(1, 3),
        shape: Shape::Ranged,
        numeric_only: false,
    },
    // The type of an expression, as a string. Nothing is cast and nothing runs: the binder folds
    // this to the name of the type it just decided, so the argument is only ever looked at and the
    // executor never sees the call.
    Entry {
        name: "typeof",
        kind: FunctionKind::Scalar,
        arity: Arity::exactly(1),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    // A type as a value. The binder folds both of these, `make_type` from the name and parameters it
    // was given and `get_type` from its argument's type, so the executor never sees either call.
    Entry {
        name: "make_type",
        kind: FunctionKind::Scalar,
        arity: Arity::at_least(1),
        shape: Shape::LeadingFixedTo(1, Fixed::Varchar, Fixed::Type),
        numeric_only: false,
    },
    Entry {
        name: "get_type",
        kind: FunctionKind::Scalar,
        arity: Arity::exactly(1),
        shape: Shape::AnyTo(Fixed::Type),
        numeric_only: false,
    },
    // Bit strings. The operators, `bit_count`, `length` and the bit aggregates take them too,
    // through the same [`bitstring`] rule.
    // The pin's hash of its arguments, which a null goes into like any other value.
    Entry {
        name: "hash",
        kind: FunctionKind::Scalar,
        arity: Arity::at_least(1),
        shape: Shape::AnyTo(Fixed::UBigInt),
        numeric_only: false,
    },
    // The bytes the pin sorts rows by. The binder reads the modifiers, passes the types of the
    // keys, and makes the answer a BIGINT when the keys fit in one.
    Entry {
        name: "create_sort_key",
        kind: FunctionKind::Scalar,
        arity: Arity::at_least(1),
        shape: Shape::AnyTo(Fixed::Blob),
        numeric_only: false,
    },
    // The key an ART index holds a row under. The binder finds the index, casts the keys and
    // passes them alone with their types, so what reaches this entry is never the path and name.
    Entry {
        name: "index_key",
        kind: FunctionKind::Scalar,
        arity: Arity::at_least(2),
        shape: Shape::AnyTo(Fixed::Blob),
        numeric_only: false,
    },
    // Whether a value of the first argument's type casts to the second's without being asked to.
    // The binder folds it from the two types, as the pin does, so the executor never sees it.
    Entry {
        name: "can_cast_implicitly",
        kind: FunctionKind::Scalar,
        arity: Arity::exactly(2),
        shape: Shape::AnyTo(Fixed::Boolean),
        numeric_only: false,
    },
    // The upper boundaries of bins of equal width between two ends.
    Entry {
        name: "equi_width_bins",
        kind: FunctionKind::Scalar,
        arity: Arity::exactly(4),
        shape: Shape::Binned,
        numeric_only: false,
    },
    // A value cast to the type of another. The binder makes it the cast, so this row only answers
    // a call with the wrong number of arguments and the catalog.
    Entry {
        name: "cast_to_type",
        kind: FunctionKind::Scalar,
        arity: Arity::exactly(2),
        shape: Shape::Retyped,
        numeric_only: false,
    },
    // A value cast to its own type with one type inside it replaced by another. The binder makes
    // it the cast, as it does `cast_to_type`.
    Entry {
        name: "replace_type",
        kind: FunctionKind::Scalar,
        arity: Arity::exactly(3),
        shape: Shape::Retyped,
        numeric_only: false,
    },
    // The number a zoned time sorts by, which is the number it is held in.
    Entry {
        name: "timetz_byte_comparable",
        kind: FunctionKind::Scalar,
        arity: Arity::exactly(1),
        shape: Shape::Widened(Fixed::TimeTz, Fixed::UBigInt),
        numeric_only: false,
    },
    // Whether a value is the key `histogram(x, bins)` counts the values no bin took under.
    Entry {
        name: "is_histogram_other_bin",
        kind: FunctionKind::Scalar,
        arity: Arity::exactly(1),
        shape: Shape::AnyTo(Fixed::Boolean),
        numeric_only: false,
    },
    // The ranking windows, which answer from where the row sits in its partition rather than from
    // anything in it. Six names and seven rows, since `rank_dense` is an alias upstream reports
    // with `dense_rank` in its `alias_of`. The three that count rows are BIGINT and the two that
    // divide one count by another are DOUBLE, which was read off the pin with `typeof` rather than
    // assumed, and `ntile` takes the one argument the family has and takes it as a BIGINT.
    ranking("cume_dist", Arity::exactly(0), Shape::AnyTo(Fixed::Double)),
    ranking("dense_rank", Arity::exactly(0), Shape::AnyTo(Fixed::BigInt)),
    ranking("ntile", Arity::exactly(1), Shape::FixedTo(Fixed::BigInt, Fixed::BigInt)),
    ranking("percent_rank", Arity::exactly(0), Shape::AnyTo(Fixed::Double)),
    ranking("rank", Arity::exactly(0), Shape::AnyTo(Fixed::BigInt)),
    ranking("row_number", Arity::exactly(0), Shape::AnyTo(Fixed::BigInt)),
    // The windows that read a row rather than count one. Five names, one shape, and the answer is
    // the first argument's own type in every case, which was read off the pin with `typeof` the way
    // the ranking types were. `lag` and `lead` take an optional count and an optional default, and
    // `nth_value` takes a count it requires.
    value_window("first_value", Arity::exactly(1), WindowTypeDisplay::Any),
    value_window("lag", Arity::between(1, 3), WindowTypeDisplay::Same),
    value_window("last_value", Arity::exactly(1), WindowTypeDisplay::Any),
    value_window("lead", Arity::between(1, 3), WindowTypeDisplay::Same),
    value_window("nth_value", Arity::exactly(2), WindowTypeDisplay::Any),
    // The thirteenth window name, which reads neither a position nor a row. It fills the gaps in a
    // column by interpolating between the values on either side of each one, so the answer is the
    // argument's own type and there is nothing else to declare.
    Entry {
        name: "fill",
        kind: FunctionKind::Window,
        arity: Arity::exactly(1),
        shape: Shape::AsGiven,
        numeric_only: false,
    },
];

/// The arguments and the answer of a call that takes bit strings, or `None` when it is not one.
///
/// A string or a null stands in for a bit string, which is how a literal reaches one, and a count
/// or a position is an `INTEGER` whatever whole number was written. The operators and the bit
/// aggregates only take this reading when a bit string is among their arguments, and leave the
/// whole numbers to the rule they already have.
fn bitstring(name: &str, arguments: &[LogicalType]) -> Option<(Vec<LogicalType>, LogicalType)> {
    brew_functions_scalar::signature::bitstring(name, arguments)
}

/// A window that reads where the row sits rather than what is in it.
const fn ranking(name: &'static str, arity: Arity, shape: Shape) -> Entry {
    Entry { name, kind: FunctionKind::Window, arity, shape, numeric_only: false }
}

/// A window that reads a row of the partition rather than aggregating one.
const fn value_window(name: &'static str, arity: Arity, spelled: WindowTypeDisplay) -> Entry {
    Entry {
        name,
        kind: FunctionKind::Window,
        arity,
        shape: Shape::PositionalWindowValue(spelled),
        numeric_only: false,
    }
}

/// Whether a name is a function at all, and which kind.
///
/// The binder asks this before it knows what to do with a call, since `count(x)` in a projection
/// has to become an error naming the aggregate rather than a lookup failure naming the name.
#[must_use]
pub fn kind_of(name: &str) -> Option<FunctionKind> {
    find(name).map(|entry| entry.kind)
}

/// What `date_part` answers with when the specifier is known at binding time.
///
/// `epoch` counts seconds and `julian` counts days, and both of them carry a fraction, so those two
/// are doubles and every other part is a whole number. A specifier that names no part at all is a
/// double as well, since the call is going to fail anyway and the sentence about it belongs to the
/// one place that knows every spelling.
///
/// This is the only place a call's type comes from the value of an argument rather than the type of
/// one, and it is upstream's rule rather than an optimization: the declared overload there is a
/// double and the binder narrows it, which is why `date_part(p, ts)` over a column of specifiers is
/// a double even when every row of it says `year`.
#[must_use]
pub fn part_type(spelling: &str) -> LogicalType {
    let fraction = ["epoch", "julian", "jd"];
    if fraction.iter().any(|name| name.eq_ignore_ascii_case(spelling)) {
        LogicalType::Double
    } else {
        LogicalType::BigInt
    }
}

/// Resolves a call.
///
/// # Errors
///
/// If there is no function of that name, if the argument count is wrong, if an argument is not a
/// number where the function needs one, or if the arguments have no type in common. The messages
/// are DuckDB's, since a great deal of code in the wild asserts on them.
pub fn resolve(name: &str, arguments: &[LogicalType]) -> Result<Resolved> {
    if let Some(answer) = unvaried(name, arguments) {
        return answer;
    }
    // An `ENUM` goes wherever a string does, which is how `upper(mood)` binds on the pin. It is
    // tried as itself first so that a function that takes anything keeps the enum, and the failure
    // that is reported is the one about the types that were written. A `JSON` is text the same way,
    // which is how `upper(doc)` answers a `VARCHAR`.
    let texty = |ty: &LogicalType| ty.labels().is_some() || *ty == LogicalType::Json;
    match resolved(name, arguments) {
        Err(error) if arguments.iter().any(texty) => {
            let texts: Vec<LogicalType> = arguments
                .iter()
                .map(|ty| if texty(ty) { LogicalType::Varchar } else { ty.clone() })
                .collect();
            resolved(name, &texts).map_err(|_| error)
        }
        answer => answer,
    }
}

/// A scalar over numbers or text called with a `VARIANT`, which goes to the type of an argument
/// beside it, or with none, to the first of the types the pin's casts out of a variant cost least
/// to reach, `BIGINT` before `INTEGER`, `HUGEINT`, `DOUBLE` and then `VARCHAR`. A variant casts to
/// anything at a cost on the pin, so the overload chosen is the cheapest one, and that is the one
/// whose types sit beside it, or the widest integer.
///
/// `None` for a call with no variant in it, and for one that takes any type as it is, such as
/// `typeof` or `=`, which keeps the variant.
fn unvaried(name: &str, arguments: &[LogicalType]) -> Option<Result<Resolved>> {
    if !arguments.contains(&LogicalType::Variant) {
        return None;
    }
    let entry = find(name)?;
    let computed = entry.kind == FunctionKind::Scalar
        && match entry.shape {
            Shape::Migrated(at) => {
                brew_functions_scalar::signature::definitions()[at].computes_variant()
            }
            Shape::Family(at) => {
                brew_functions_scalar::family_signature::definitions()[at].computes_variant()
            }
            Shape::Nested(at) => {
                brew_functions_nested::signature::definitions()[at].computes_variant()
            }
            Shape::Promoted | Shape::FixedTo(..) | Shape::Widened(..) => true,
            _ => false,
        };
    // An aggregate that reads a number reads a variant as one, so `sum` of variants is a `HUGEINT`.
    let counted = entry.kind == FunctionKind::Aggregate
        && matches!(entry.shape,Shape::Aggregate(at) if brew_functions_aggregate::signature::definitions()[at].computes_variant());
    // The ones that pick an argument rather than compute from it keep the variant, since the
    // common type of a variant and anything else is a variant.
    let picks = matches!(entry.name, "coalesce" | "greatest" | "least");
    if picks || !(computed || counted) || entry.name.starts_with("variant_") {
        return None;
    }
    let beside = arguments
        .iter()
        .find(|ty| !matches!(ty, LogicalType::Variant | LogicalType::Null))
        .cloned();
    let tried = beside.into_iter().chain([
        LogicalType::BigInt,
        LogicalType::Integer,
        LogicalType::HugeInt,
        LogicalType::Double,
        LogicalType::Bit,
        LogicalType::Blob,
        LogicalType::Varchar,
    ]);
    for ty in tried {
        let replaced: Vec<LogicalType> = arguments
            .iter()
            .map(|held| if *held == LogicalType::Variant { ty.clone() } else { held.clone() })
            .collect();
        if let Ok(answer) = resolve(name, &replaced) {
            return Some(Ok(answer));
        }
    }
    Some(Err(no_match(name, arguments)))
}

fn resolved(name: &str, arguments: &[LogicalType]) -> Result<Resolved> {
    let entry = find(name).ok_or_else(|| {
        Error::catalog(format!("Scalar Function with name {name} does not exist!"))
    })?;
    if !entry.arity.accepts(arguments.len()) {
        return Err(no_match(entry.name, arguments));
    }
    if let Shape::Aggregate(at) = entry.shape {
        let signature = brew_functions_aggregate::signature::resolve(at, arguments)?;
        return Ok(Resolved {
            name: entry.name,
            kind: entry.kind,
            arguments: signature.arguments,
            returns: signature.returns,
        });
    }
    if let Shape::Nested(at) = entry.shape {
        if let Some((arguments, returns)) = bitstring(entry.name, arguments) {
            return Ok(Resolved { name: entry.name, kind: entry.kind, arguments, returns });
        }
        if entry.name == "contains"
            && matches!(arguments.first(), Some(LogicalType::List(_) | LogicalType::Array(..)))
        {
            return resolve("list_contains", arguments);
        }
        let signature = brew_functions_nested::signature::resolve(at, arguments)?;
        return Ok(Resolved {
            name: entry.name,
            kind: entry.kind,
            arguments: signature.arguments,
            returns: signature.returns,
        });
    }
    if entry.name == "contains"
        && matches!(arguments.first(), Some(LogicalType::List(_) | LogicalType::Array(..)))
    {
        return resolve("list_contains", arguments);
    }
    if let Some((cast_to, returns)) = temporal(entry.name, arguments) {
        return Ok(Resolved { name: entry.name, kind: entry.kind, arguments: cast_to, returns });
    }
    if JSON_NAMES.contains(&entry.name) {
        let (cast_to, returns) =
            jsoned(entry.name, arguments).ok_or_else(|| no_match(entry.name, arguments))?;
        return Ok(Resolved { name: entry.name, kind: entry.kind, arguments: cast_to, returns });
    }
    if entry.name == "regexp_extract_all" {
        let (cast_to, returns) = every_match(arguments).ok_or_else(|| no_match(name, arguments))?;
        return Ok(Resolved { name: entry.name, kind: entry.kind, arguments: cast_to, returns });
    }
    if entry.name == "parse_filename" {
        let cast_to = filename(arguments).ok_or_else(|| no_match(name, arguments))?;
        let returns = LogicalType::Varchar;
        return Ok(Resolved { name: entry.name, kind: entry.kind, arguments: cast_to, returns });
    }
    if matches!(entry.name, "format" | "printf") {
        let cast_to = printed(arguments).ok_or_else(|| no_match(name, arguments))?;
        let returns = LogicalType::Varchar;
        return Ok(Resolved { name: entry.name, kind: entry.kind, arguments: cast_to, returns });
    }
    if let Some(read) = brew_functions_scalar::family_signature::rewritten(entry.name, arguments)
        .or_else(|| rewritten(entry.name, arguments))
    {
        let (cast_to, returns) = read?;
        return Ok(Resolved { name: entry.name, kind: entry.kind, arguments: cast_to, returns });
    }
    if READ_OFF.contains(&entry.name) {
        return Err(no_match(entry.name, arguments));
    }
    if let Some((cast_to, returns)) = bitstring(entry.name, arguments) {
        return Ok(Resolved { name: entry.name, kind: entry.kind, arguments: cast_to, returns });
    }
    if let Shape::Family(at) = entry.shape {
        let signature = brew_functions_scalar::family_signature::resolve(at, arguments)?;
        return Ok(Resolved {
            name: entry.name,
            kind: entry.kind,
            arguments: signature.arguments,
            returns: signature.returns,
        });
    }
    if let Shape::Migrated(at) = entry.shape {
        let signature = brew_functions_scalar::signature::resolve(at, arguments)?;
        return Ok(Resolved {
            name: entry.name,
            kind: entry.kind,
            arguments: signature.arguments,
            returns: signature.returns,
        });
    }

    // Anything else numeric over a number of any size goes through a double, which is the one
    // implicit cast the pin has out of one, so `big * 2` and `abs(big)` answer a double.
    let wide = |ty: &LogicalType| matches!(ty, LogicalType::BigNum | LogicalType::Numeric);
    if entry.numeric_only && arguments.iter().any(wide) {
        let doubles: Vec<LogicalType> = arguments
            .iter()
            .map(|ty| if wide(ty) { LogicalType::Double } else { ty.clone() })
            .collect();
        return resolved(name, &doubles).map_err(|_| no_match(entry.name, arguments));
    }
    if entry.numeric_only {
        for ty in arguments {
            // A null literal has no type yet and every function accepts one, since the alternative
            // is that `sum(NULL)` fails to bind rather than returning null.
            if !ty.is_numeric() && *ty != LogicalType::Null {
                return Err(no_match(entry.name, arguments));
            }
        }
    }
    let (cast_to, returns) = match entry.shape {
        Shape::PositionalWindowValue(_) => {
            let first = arguments[0].clone();
            let mut cast_to = vec![first.clone(); arguments.len()];
            if let Some(count) = cast_to.get_mut(1) {
                *count = LogicalType::BigInt;
            }
            (cast_to, first)
        }
        Shape::Aggregate(_) | Shape::Nested(_) | Shape::Family(_) | Shape::Migrated(_) => {
            unreachable!("migrated family resolved above")
        }
        Shape::Promoted => {
            let common = promote_all(name, arguments)?;
            (vec![common.clone(); arguments.len()], common)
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
        Shape::LeadingFixedTo(count, first, result) => {
            (leading(count, first, arguments), result.ty())
        }
        Shape::Binned => binned(arguments).ok_or_else(|| no_match(entry.name, arguments))??,
        Shape::AsGiven => (vec![arguments[0].clone()], arguments[0].clone()),
        Shape::Retyped => (arguments.to_vec(), arguments[1].clone()),
        Shape::PromotedToFirst => {
            let common = promote_all(name, arguments)?;
            // An untyped null keeps nothing to hand back, so it takes the promoted type the way
            // every other shape here does. Upstream says NULL for `typeof(nullif(NULL, NULL))`
            // because it has a type for a null literal and this engine does not, which is #244.
            let first = &arguments[0];
            let returns = if *first == LogicalType::Null { common.clone() } else { first.clone() };
            (vec![common; arguments.len()], returns)
        }
        // Reaching here means the binder could not fold the call, and the only reason it cannot is
        // an argument that is not a constant. The pin says exactly this and names the parameter.
        Shape::Ranged => {
            let moment = |ty: &LogicalType| {
                matches!(
                    ty,
                    LogicalType::Date
                        | LogicalType::Timestamp
                        | LogicalType::TimestampTz
                        | LogicalType::Null
                )
            };
            let whole = |ty: &LogicalType| {
                matches!(
                    ty,
                    LogicalType::TinyInt
                        | LogicalType::SmallInt
                        | LogicalType::Integer
                        | LogicalType::BigInt
                        | LogicalType::UTinyInt
                        | LogicalType::USmallInt
                        | LogicalType::UInteger
                        | LogicalType::Null
                )
            };
            match arguments {
                [start, stop, LogicalType::Interval] if moment(start) && moment(stop) => {
                    let zoned = [start, stop].contains(&&LogicalType::TimestampTz);
                    let when =
                        if zoned { LogicalType::TimestampTz } else { LogicalType::Timestamp };
                    (
                        vec![when.clone(), when.clone(), LogicalType::Interval],
                        LogicalType::list(when),
                    )
                }
                _ if arguments.iter().all(whole) => (
                    vec![LogicalType::BigInt; arguments.len()],
                    LogicalType::list(LogicalType::BigInt),
                ),
                _ => return Err(no_match(entry.name, arguments)),
            }
        }
    };
    Ok(Resolved { name: entry.name, kind: entry.kind, arguments: cast_to, returns })
}

/// Whether a count of `approx_top_k`, `lttb`, `max` or `arg_max` casts to the BIGINT the pin wants
/// without a DECIMAL, a DOUBLE or a wider integer in the way.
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

/// The argument types and answer of `equi_width_bins`, `None` when the count or the flag is not
/// one the pin casts, and the pin's refusal when the two ends are not a number or a timestamp.
///
/// The ends meet at a BIGINT when both fit one, at a DOUBLE when either is a wider number, and at
/// a TIMESTAMP when both are a date or a timestamp without a zone. The answer is a list of the type
/// of `max`, so `equi_width_bins(1.5, 10, ...)` is an INTEGER[], and a null anywhere is a null.
fn binned(arguments: &[LogicalType]) -> Option<Result<(Vec<LogicalType>, LogicalType)>> {
    let flag =
        matches!(arguments[3], LogicalType::Boolean | LogicalType::Varchar | LogicalType::Null);
    if !counted(&arguments[2]) || !flag {
        return None;
    }
    let reads = |ty: &LogicalType| match ty {
        LogicalType::Null => Some(None),
        LogicalType::UBigInt
        | LogicalType::HugeInt
        | LogicalType::UHugeInt
        | LogicalType::Float
        | LogicalType::Double
        | LogicalType::Decimal { .. } => Some(Some(LogicalType::Double)),
        LogicalType::Date
        | LogicalType::Timestamp
        | LogicalType::TimestampS
        | LogicalType::TimestampMs
        | LogicalType::TimestampNs => Some(Some(LogicalType::Timestamp)),
        ty if ty.is_integer() => Some(Some(LogicalType::BigInt)),
        _ => None,
    };
    let refused =
        || Error::binder(format!("Unsupported type \"{}\" for equi_width_bins", arguments[0]));
    let met = match (reads(&arguments[0]), reads(&arguments[1])) {
        (Some(None), Some(None)) => LogicalType::BigInt,
        (Some(Some(one)), Some(None)) | (Some(None), Some(Some(one))) => one,
        (Some(Some(left)), Some(Some(right))) if left == right => left,
        (Some(Some(left)), Some(Some(right)))
            if [&left, &right].iter().all(|ty| ty.is_numeric()) =>
        {
            LogicalType::Double
        }
        _ => return Some(Err(refused())),
    };
    let cast_to = vec![met.clone(), met, LogicalType::BigInt, LogicalType::Boolean];
    let returns = match &arguments[1] {
        _ if arguments.contains(&LogicalType::Null) => LogicalType::Null,
        LogicalType::Decimal { .. } => LogicalType::list(LogicalType::Double),
        max => LogicalType::list(max.clone()),
    };
    Some(Ok((cast_to, returns)))
}

fn no_match(name: &str, arguments: &[LogicalType]) -> Error {
    let types = arguments.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ");
    no_match_spelled(name, &types)
}

/// The pin's refusal of a call no overload takes, with the argument types already written out.
fn no_match_spelled(name: &str, types: &str) -> Error {
    let mut message = format!(
        "No function matches the given name and argument types '{name}({types})'. You might need to add explicit type casts."
    );
    let mut known = CANDIDATES
        .iter()
        .chain(SETTLED)
        .chain(JSONED)
        .chain(brew_functions_scalar::signature::candidates())
        .chain(brew_functions_scalar::family_signature::CANDIDATES)
        .chain(brew_functions_nested::signature::CANDIDATES)
        .chain(brew_functions_aggregate::signature::CANDIDATES);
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

/// Candidate blocks for calls that brew-bind settles itself and that have no entry in [`TABLE`],
/// which are the struct searches and `struct_extract_at`. The binder refuses them with these.
const SETTLED: &[(&str, &[&str])] = &[
    ("struct_contains", &["struct_contains(col0 TUPLE, col1 ANY) -> BOOLEAN"]),
    ("struct_has", &["struct_has(col0 TUPLE, col1 ANY) -> BOOLEAN"]),
    ("struct_position", &["struct_position(col0 TUPLE, col1 ANY) -> INTEGER"]),
    ("struct_indexof", &["struct_indexof(col0 TUPLE, col1 ANY) -> INTEGER"]),
    ("struct_extract_at", &["struct_extract_at(\"struct\" STRUCT, \"index\" BIGINT) -> ANY"]),
];

/// The pin's refusal of a call whose named arguments fit none of the function's lists of
/// parameters, or fit two of them in different orders, with each argument already spelled the way
/// the pin spells it and a named one written `"name" := TYPE`.
pub fn named_mismatch(name: &str, spelled: &[String], ambiguous: bool) -> Error {
    let arguments = spelled.join(", ");
    if !ambiguous {
        return no_match_spelled(name, &arguments);
    }
    Error::binder(format!(
        "Could not choose a best candidate function for the function call \"{name}({arguments})\". In order to select one, please add explicit type casts."
    ))
}

/// The types a string builder reads its arguments as and the type it answers, or `None` when the
/// call is not to one of them.
///
/// Each of these has a fixed list of parameter types per overload in the pin. A string parameter
/// takes a string and nothing else, so `ascii(65)` and `ascii('a'::BLOB)` are refused, and a
/// number parameter takes a number that widens to it, so `lpad('a', 3::UTINYINT, 'x')` is answered
/// and `lpad('a', 3::BIGINT, 'x')` is refused. A string literal in a number's place was cast by
/// the binder before it got here, which is the pin's cast too.
///
/// `repeat` has three overloads and the first argument picks one. An untyped null picks the BLOB
/// one, since that is the one the pin picks, and a fixed size array repeats into a list.
/// `concat_ws` casts a list to a list of strings and anything else to a string, and a list of lists
/// is the pin's binder error rather than a cast.
///
/// `hex` and `bin` take a string, a blob for `hex` only, or a whole number, and a whole number up
/// to a BIGINT is read as a BIGINT. A FLOAT or a DOUBLE is the pin's implicit cast to BIGNUM, which
/// this engine does not have, so it is left as it is and the kernel writes the BIGNUM's bytes.
fn rewritten(
    name: &str,
    arguments: &[LogicalType],
) -> Option<Result<(Vec<LogicalType>, LogicalType)>> {
    use LogicalType::{
        Blob, Integer, List, Null, SmallInt, TinyInt, UBigInt, UInteger, USmallInt, UTinyInt,
        Varchar,
    };
    match name {
        // A variant is only ever taken as one, so a call on anything else is refused rather than
        // cast, and a path is a key or a position.
        "variant_typeof" | "variant_comparator" => {
            let returns = if name == "variant_typeof" { Varchar } else { Blob };
            Some(match arguments {
                [LogicalType::Variant | Null] => Ok((vec![LogicalType::Variant], returns)),
                _ => Err(no_match(name, arguments)),
            })
        }
        // A path is a key or a list of keys, and a list of keys answers a list.
        "variant_keys"
        | "variant_type"
        | "variant_exists"
        | "variant_array_length"
        | "variant_extract_string" => {
            let returns = match name {
                "variant_keys" => List(Box::new(Varchar)),
                "variant_type" | "variant_extract_string" => Varchar,
                "variant_exists" => LogicalType::Boolean,
                _ => UBigInt,
            };
            let held = LogicalType::Variant;
            Some(match arguments {
                [LogicalType::Variant | Null] => Ok((vec![held], returns)),
                [LogicalType::Variant | Null, Varchar | Null] => Ok((vec![held, Varchar], returns)),
                [LogicalType::Variant | Null, List(path)] if matches!(**path, Varchar | Null) => {
                    Ok((vec![held, List(Box::new(Varchar))], List(Box::new(returns))))
                }
                _ => Err(no_match(name, arguments)),
            })
        }
        "variant_contains" => Some(match arguments {
            [LogicalType::Variant | Null, LogicalType::Variant | Null] => {
                Ok((vec![LogicalType::Variant, LogicalType::Variant], LogicalType::Boolean))
            }
            _ => Err(no_match(name, arguments)),
        }),
        "variant_normalize" => Some(match arguments {
            [LogicalType::Variant | Null] => Ok((vec![LogicalType::Variant], LogicalType::Variant)),
            _ => Err(no_match(name, arguments)),
        }),
        "variant_extract" => Some(match arguments {
            [LogicalType::Variant | Null, Varchar | Null] => {
                Ok((vec![LogicalType::Variant, Varchar], LogicalType::Variant))
            }
            [
                LogicalType::Variant | Null,
                UTinyInt | USmallInt | UInteger | TinyInt | SmallInt | Integer,
            ] => Ok((vec![LogicalType::Variant, UInteger], LogicalType::Variant)),
            _ => Err(no_match(name, arguments)),
        }),
        _ => None,
    }
}
/// What the reference prints under `Candidate functions:`, per function, byte for byte.
///
/// Copied off the pinned binary rather than generated from [`TABLE`], because it is not derivable
/// from what brew has. The parameters are called `col0` and `col1` for some functions and `string`,
/// `regex` and a quoted `"options"` for others, an operator is quoted where a plain name is not, and
/// `length` lists three overloads of which brew has one. That last one is the argument for copying
/// rather than deriving: the list is what DuckDB accepts, brew is meant to accept the same, and a
/// list that shrank to what is built today would have to be edited every time a gap closes.
///
/// A name missing from here gets the sentence with no block under it, which is what every function
/// outside the string family does today.
const CANDIDATES: &[(&str, &[&str])] = &[
    (
        "range",
        &[
            "\"range\"(col0 BIGINT) -> BIGINT[]",
            "\"range\"(col0 BIGINT, col1 BIGINT) -> BIGINT[]",
            "\"range\"(col0 BIGINT, col1 BIGINT, col2 BIGINT) -> BIGINT[]",
            "\"range\"(col0 TIMESTAMP, col1 TIMESTAMP, col2 INTERVAL) -> TIMESTAMP[]",
            "\"range\"(col0 TIMESTAMP WITH TIME ZONE, col1 TIMESTAMP WITH TIME ZONE, col2 \
             INTERVAL) -> TIMESTAMP WITH TIME ZONE[]",
        ],
    ),
    (
        "generate_series",
        &[
            "generate_series(col0 BIGINT) -> BIGINT[]",
            "generate_series(col0 BIGINT, col1 BIGINT) -> BIGINT[]",
            "generate_series(col0 BIGINT, col1 BIGINT, col2 BIGINT) -> BIGINT[]",
            "generate_series(col0 TIMESTAMP, col1 TIMESTAMP, col2 INTERVAL) -> TIMESTAMP[]",
            "generate_series(col0 TIMESTAMP WITH TIME ZONE, col1 TIMESTAMP WITH TIME ZONE, \
             col2 INTERVAL) -> TIMESTAMP WITH TIME ZONE[]",
        ],
    ),
    ("typeof", &["typeof(col0 ANY) -> VARCHAR"]),
    ("make_type", &["make_type(col0 VARCHAR, [ANY...]) -> TYPE"]),
    ("get_type", &["get_type(col0 ANY) -> TYPE"]),
    ("hash", &["hash(col0 ANY, [ANY...]) -> UBIGINT"]),
    ("create_sort_key", &["create_sort_key(col0 ANY, [ANY...]) -> BLOB"]),
    ("index_key", &["index_key(path STRUCT, \"name\" VARCHAR, [ANY...]) -> BLOB"]),
    ("can_cast_implicitly", &["can_cast_implicitly(col0 ANY, col1 ANY) -> BOOLEAN"]),
    (
        "equi_width_bins",
        &[
            "equi_width_bins(col0 BIGINT, col1 BIGINT, col2 BIGINT, col3 BOOLEAN) -> ANY[]",
            "equi_width_bins(col0 DOUBLE, col1 DOUBLE, col2 BIGINT, col3 BOOLEAN) -> ANY[]",
            "equi_width_bins(col0 TIMESTAMP, col1 TIMESTAMP, col2 BIGINT, col3 BOOLEAN) -> ANY[]",
            "equi_width_bins(col0 ANY, col1 ANY, col2 BIGINT, col3 BOOLEAN) -> ANY[]",
        ],
    ),
    ("cast_to_type", &["cast_to_type(col0 ANY, col1 ANY) -> ANY"]),
    ("replace_type", &["replace_type(col0 ANY, col1 ANY, col2 ANY) -> ANY"]),
    ("timetz_byte_comparable", &["timetz_byte_comparable(col0 TIME WITH TIME ZONE) -> UBIGINT"]),
];

/// The cast list for a shape that fixes the leading arguments and leaves the others as they are.
fn leading(count: usize, first: Fixed, arguments: &[LogicalType]) -> Vec<LogicalType> {
    let mut cast_to = arguments.to_vec();
    for head in cast_to.iter_mut().take(count) {
        *head = first.ty();
    }
    cast_to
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

fn entries() -> impl Iterator<Item = &'static Entry> {
    static MIGRATED: std::sync::OnceLock<Vec<Entry>> = std::sync::OnceLock::new();
    static AGGREGATE: std::sync::OnceLock<Vec<Entry>> = std::sync::OnceLock::new();
    static NESTED: std::sync::OnceLock<Vec<Entry>> = std::sync::OnceLock::new();
    static FAMILY: std::sync::OnceLock<Vec<Entry>> = std::sync::OnceLock::new();
    TABLE
        .iter()
        .chain(
            MIGRATED
                .get_or_init(|| {
                    brew_functions_scalar::signature::definitions()
                        .iter()
                        .enumerate()
                        .map(|(at, d)| Entry {
                            name: d.name,
                            kind: FunctionKind::Scalar,
                            arity: Arity::between(d.min, d.max),
                            shape: Shape::Migrated(at),
                            numeric_only: d.numeric_only,
                        })
                        .collect()
                })
                .iter(),
        )
        .chain(
            FAMILY
                .get_or_init(|| {
                    brew_functions_scalar::family_signature::definitions()
                        .iter()
                        .enumerate()
                        .map(|(at, d)| Entry {
                            name: d.name,
                            kind: FunctionKind::Scalar,
                            arity: match d.arity {
                                brew_functions_scalar::family_signature::Arity::Exactly(n) => {
                                    Arity::Exactly(n)
                                }
                                brew_functions_scalar::family_signature::Arity::Between(a, b) => {
                                    Arity::Between(a, b)
                                }
                                brew_functions_scalar::family_signature::Arity::OneOf(ns) => {
                                    Arity::OneOf(ns)
                                }
                            },
                            shape: Shape::Family(at),
                            numeric_only: d.numeric_only,
                        })
                        .collect()
                })
                .iter(),
        )
        .chain(
            NESTED
                .get_or_init(|| {
                    brew_functions_nested::signature::definitions()
                        .iter()
                        .enumerate()
                        .map(|(at, d)| Entry {
                            name: d.name,
                            kind: FunctionKind::Scalar,
                            arity: match d.arity {
                                brew_functions_nested::signature::Arity::Exactly(n) => {
                                    Arity::Exactly(n)
                                }
                                brew_functions_nested::signature::Arity::Between(a, b) => {
                                    Arity::Between(a, b)
                                }
                                brew_functions_nested::signature::Arity::OneOf(ns) => {
                                    Arity::OneOf(ns)
                                }
                            },
                            shape: Shape::Nested(at),
                            numeric_only: d.numeric_only,
                        })
                        .collect()
                })
                .iter(),
        )
        .chain(
            AGGREGATE
                .get_or_init(|| {
                    brew_functions_aggregate::signature::definitions()
                        .iter()
                        .enumerate()
                        .map(|(at, d)| Entry {
                            name: d.name,
                            kind: FunctionKind::Aggregate,
                            arity: match d.arity {
                                brew_functions_aggregate::signature::Arity::Exactly(n) => {
                                    Arity::Exactly(n)
                                }
                                brew_functions_aggregate::signature::Arity::Between(a, b) => {
                                    Arity::Between(a, b)
                                }
                                brew_functions_aggregate::signature::Arity::OneOf(ns) => {
                                    Arity::OneOf(ns)
                                }
                            },
                            shape: Shape::Aggregate(at),
                            numeric_only: d.numeric_only,
                        })
                        .collect()
                })
                .iter(),
        )
}

fn find(name: &str) -> Option<&'static Entry> {
    let name = canonical(name);
    entries().find(|entry| entry.name.eq_ignore_ascii_case(name))
}

/// One overload of one function, as `duckdb_functions()` reports it.
///
/// An overload here is a name and an argument count, because that is what an entry in this crate's
/// table has one of each. Upstream has an overload per pair of argument types instead and so reports
/// 44 rows for `+`, and `types` is where the difference shows up. See [`function_rows`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionRow {
    /// The name as it was written, which is the alias for an alias.
    pub name: &'static str,
    /// Scalar or aggregate.
    pub kind: FunctionKind,
    /// The name this one resolves to, and `None` for a name that is its own.
    pub alias_of: Option<&'static str>,
    /// One per argument, in order.
    pub types: Vec<&'static str>,
    /// What the call produces.
    pub returns: &'static str,
    /// The type of the trailing variadic argument, for the names that take one.
    pub varargs: Option<&'static str>,
}

/// Every name in the table and every argument count it takes, for `duckdb_functions()`.
///
/// The types here are declared types and not resolved ones, which is the whole difference between
/// this table and upstream's. The table in this module resolves by shape: `+` is one entry saying
/// both arguments promote and the result is what they promote to, where upstream carries an entry
/// per pair of numeric types because it carries an implementation per pair. So upstream reports 44
/// rows for `+` naming concrete types and this reports two, one per arity, with the type variable.
///
/// `T` is upstream's own spelling for an argument whose type the call decides, which it uses for
/// `list_extract` and `lag` and the rest of the generic functions, and it means the same thing here:
/// every argument spelled `T` in one row is the same type as every other. `ANY` is the weaker one
/// and means the argument is not constrained and not tied to the others, which is what `count(x)`
/// takes. A return of `ANY` means the type is decided by the arguments in a way a name cannot say,
/// which is where `sum` is, since it promotes and then widens an integer to the accumulator.
///
/// Rows come out in the order the table is written in, which is by family. The caller sorts.
///
/// [`resolve`]: crate::signature::resolve
#[must_use]
pub fn function_rows() -> Vec<FunctionRow> {
    let mut rows = Vec::new();
    for entry in entries() {
        if JSON_NAMES.contains(&entry.name) {
            rows.extend(json_rows(entry));
            continue;
        }
        for count in entry.arity.every_count() {
            let (types, returns) = entry.shape.declared(count);
            rows.push(FunctionRow {
                name: entry.name,
                kind: entry.kind,
                alias_of: None,
                types,
                returns,
                varargs: entry.arity.open().then(|| entry.shape.declared(1).0[0]),
            });
        }
    }
    // An alias is a row of its own with the same shape, because a client reading this table to find
    // out whether `len` works wants a row for `len`. Upstream does the same and fills `alias_of`
    // with the name it resolves to, which is how this crate's list was read off in the first place.
    for (alias, real) in ALIASES
        .iter()
        .chain(brew_functions_scalar::signature::aliases())
        .chain(brew_functions_scalar::family_signature::ALIASES)
        .chain(brew_functions_nested::signature::ALIASES)
        .chain(brew_functions_aggregate::signature::ALIASES)
    {
        let mut aliased: Vec<FunctionRow> = rows
            .iter()
            .filter(|row| row.name == *real)
            .map(|row| FunctionRow { name: alias, alias_of: Some(real), ..row.clone() })
            .collect();
        rows.append(&mut aliased);
    }
    rows
}

/// The rows of a `JSON` function, read off its candidates, and none for `json`, which the pin has
/// as a macro rather than a function.
fn json_rows(entry: &Entry) -> Vec<FunctionRow> {
    let Some((_, overloads)) = JSONED.iter().find(|(name, _)| *name == entry.name) else {
        return Vec::new();
    };
    overloads
        .iter()
        .filter_map(|overload| {
            let (call, returns) = overload.split_once(" -> ")?;
            let open = call.find("(col0").or_else(|| call.find("(\"json\""));
            let open = open.or_else(|| call.find("(["))?;
            let inside = &call[open + 1..call.len() - 1];
            let types = inside
                .split(", ")
                .filter_map(|argument| argument.split_once(' '))
                .map(|(_, ty)| ty)
                .collect();
            let varargs = inside
                .split(", ")
                .find_map(|argument| argument.strip_prefix('[')?.strip_suffix("...]"));
            Some(FunctionRow {
                name: entry.name,
                kind: entry.kind,
                alias_of: None,
                types,
                returns,
                varargs,
            })
        })
        .collect()
}

impl Arity {
    /// Every argument count this accepts, with an open end reported as its shortest form.
    ///
    /// An open end is `concat` and friends, which take any number, and the row for one says so in
    /// `varargs` rather than by having a row per count up to some number nobody picked.
    ///
    /// An open end that starts at nothing is two rows rather than one, which is the pin's row set
    /// for `list_value` and is not an exception to the rule above. A row of no arguments names no
    /// type, so it cannot say what the result is made of, and the second row is where the type
    /// variable is introduced. `concat` starts at one and needs no such row.
    fn every_count(self) -> Vec<usize> {
        match self {
            Self::Exactly(count) => vec![count],
            Self::Between(least, Some(most)) => (least..=most).collect(),
            Self::Between(0, None) => vec![0, 1],
            Self::Between(least, None) => vec![least],
            Self::OneOf(counts) => counts.to_vec(),
        }
    }

    /// Whether the count has no upper end.
    const fn open(self) -> bool {
        matches!(self, Self::Between(_, None))
    }
}

impl Fixed {
    /// The name this type goes by in a catalog table, which is the name a cast spells.
    const fn name(self) -> &'static str {
        match self {
            Self::Boolean => "BOOLEAN",
            Self::BigInt => "BIGINT",
            Self::UBigInt => "UBIGINT",
            Self::Double => "DOUBLE",
            Self::Varchar => "VARCHAR",
            Self::TimeTz => "TIME WITH TIME ZONE",
            Self::Type => "TYPE",
            Self::Blob => "BLOB",
        }
    }
}

/// The type variable, for an argument whose type the call decides and that every other argument
/// spelled the same way has to agree with.
const SAME: &str = "T";

/// An argument that is not constrained and is not tied to the others, or a result that the
/// arguments decide in a way no name can say.
const ANY: &str = "ANY";

/// A list whose element type the call decides and that is not tied to the other arguments.
const ANY_LIST: &str = "ANY[]";

impl Shape {
    /// What the arguments and the result are declared to be, at this argument count.
    ///
    /// Not what a call resolves to. A shape that promotes says `T` here and works out the real type
    /// in [`resolve`] from what was passed, and a shape that widens a decimal says `ANY` for the
    /// result because the width is not in the name.
    fn declared(self, count: usize) -> (Vec<&'static str>, &'static str) {
        let all = |name: &'static str| vec![name; count];
        let leading = |taken: usize, first: &'static str, rest: &'static str| {
            (0..count).map(|at| if at < taken { first } else { rest }).collect::<Vec<_>>()
        };
        match self {
            Self::PositionalWindowValue(spelled) => {
                let names = (0..count)
                    .map(|at| match at {
                        0 => spelled.name(),
                        1 => "BIGINT",
                        _ => ANY,
                    })
                    .collect();
                (names, spelled.name())
            }
            Self::Promoted | Self::PromotedToFirst => (all(SAME), SAME),
            Self::Aggregate(at) => {
                brew_functions_aggregate::signature::definitions()[at].declared(count)
            }
            Self::Nested(at) => brew_functions_nested::signature::definitions()[at].declared(count),
            Self::Family(at) => {
                brew_functions_scalar::family_signature::definitions()[at].declared(count)
            }
            Self::Migrated(at) => {
                brew_functions_scalar::signature::definitions()[at].declared(count)
            }
            // Promoting says `T` and the result is that same `T`, exactly.
            Self::FixedTo(from, to) | Self::Widened(from, to) => (all(from.name()), to.name()),
            Self::AnyTo(fixed) => (all(ANY), fixed.name()),
            Self::LeadingFixedTo(taken, first, to) => {
                (leading(taken, first.name(), ANY), to.name())
            }
            // A subscript takes a string or a list and a whole number, and the whole number is not
            // cast to one, which is why it is spelled out rather than left as `ANY`.
            Self::AsGiven | Self::Retyped => (all(ANY), ANY),
            // One overload with an `ANY` return, which is the pin's row for it. The name decides
            // the type and a name is not something a signature can hold.
            // A list of what the arguments meet at, and a list of the null type when there are no
            // arguments to meet. Both rows are the pin's, which carries the two of them for this
            // name and nothing in between.
            Self::Ranged => (all("BIGINT"), "BIGINT[]"),
            // The pin has a row per value type, each with a DOUBLE fraction and a DOUBLE[] twin, and
            // one row here stands for all of them.
            Self::Binned => (vec!["BIGINT", "BIGINT", "BIGINT", "BOOLEAN"], ANY_LIST),
        }
    }
}

/// The name a function is in [`TABLE`] under, which is its own name unless it is an alias.
///
/// Aliases are resolved here rather than by a second row in the table, so that [`Resolved::name`]
/// is always the canonical name and the plan, the executor and every kernel below it see one name
/// per function. A kernel that had to know `len` is `length` would be a kernel with a second place
/// for the two to drift apart.
///
/// The list is DuckDB's, read off `duckdb_functions()` where `alias_of` is set, and it is only ever
/// as long as the table it points into. There is no point aliasing a name onto a function this
/// engine does not have yet, because the error would move from a missing function to a missing
/// function under a different name.
fn canonical(name: &str) -> &str {
    ALIASES
        .iter()
        .chain(brew_functions_scalar::signature::aliases())
        .chain(brew_functions_scalar::family_signature::ALIASES)
        .chain(brew_functions_nested::signature::ALIASES)
        .chain(brew_functions_aggregate::signature::ALIASES)
        .find(|(alias, _)| alias.eq_ignore_ascii_case(name))
        .map_or(name, |(_, real)| *real)
}

/// Every other name DuckDB accepts for a function already in [`TABLE`].
///
/// `strlen` is deliberately not here. Upstream counts bytes with it and characters with `length`,
/// so it is a different function and it has a row of its own.
/// The three subscript spellings point the way the transformer writes them rather than the way
/// `duckdb_functions()` has them. Upstream is `array_slice` aliased onto `list_slice`, and
/// `array_extract` and `list_extract` are two functions there rather than one, differing in the
/// overloads they carry for a STRUCT and a TUPLE. Neither of those is here, so they are one function
/// here, and the name it is under is the one a bracket produces, which is what keeps the message a
/// bracket produces word for word the reference's.
///
/// What that costs is the same thing every row below costs: the message names the canonical spelling
/// and not the written one, so `list_slice(1, 2, 3)` says `array_slice` here where upstream says
/// `list_slice`, exactly as `len(1)` says `length`.
const ALIASES: &[(&str, &str)] = &[("rank_dense", "dense_rank")];

#[cfg(test)]
mod tests {
    use super::*;
    // Exercise every migrated definition at every accepted arity through the real facade resolver.
    fn nested_arguments(
        definition: &brew_functions_nested::signature::Definition,
        count: usize,
    ) -> Vec<LogicalType> {
        use brew_functions_nested::signature::Shape as Nested;
        let strings = || LogicalType::list(LogicalType::Varchar);
        let mut args = match definition.shape {
            Nested::Exact(argument, _) => vec![argument.ty(); count],
            Nested::LeadingFixedTo(_, first, _) => vec![first.ty(); count],
            Nested::ListConcatenated
            | Nested::ListsMet(_)
            | Nested::ListKept
            | Nested::ListTo(_) => vec![strings(); count],
            Nested::ListCounted => {
                let mut args = vec![LogicalType::BigInt; count];
                args[0] = strings();
                args
            }
            Nested::ListSearched(_) => vec![strings(), LogicalType::Varchar],
            Nested::ListPicked(by) => vec![strings(), LogicalType::list(by.ty())],
            Nested::Flattened => vec![LogicalType::list(strings())],
            Nested::Folded => vec![LogicalType::list(LogicalType::Double); count],
            Nested::ArrayFolded | Nested::Crossed => {
                vec![LogicalType::array(LogicalType::Double, 3); count]
            }
            Nested::Resized => {
                let mut args = vec![LogicalType::Varchar; count];
                args[0] = strings();
                args[1] = LogicalType::BigInt;
                args
            }
            Nested::Sorted | Nested::Graded => {
                let mut args = vec![LogicalType::Varchar; count];
                args[0] = strings();
                args
            }
            Nested::Extracted | Nested::Sliced => {
                let mut args = vec![LogicalType::BigInt; count];
                args[0] = LogicalType::Varchar;
                args
            }
            _ => vec![LogicalType::Varchar; count],
        };
        if definition.name == "repeat" {
            args[1] = LogicalType::BigInt;
        }
        if definition.name.starts_with("variant_") {
            args = vec![LogicalType::Variant; count];
            if count == 2 && definition.name != "variant_contains" {
                args[1] = LogicalType::Varchar;
            }
        }
        args
    }

    #[test]
    fn migrated_shapes_keep_variant_coercion_eligibility() {
        assert_eq!(
            resolve("abs", &[LogicalType::Variant]).unwrap().arguments,
            vec![LogicalType::BigInt]
        );
        for name in ["sign", "bit_length", "octet_length"] {
            assert!(resolve(name, &[LogicalType::Variant]).is_err(), "{name}");
        }
    }

    #[test]
    fn arithmetic_returns_what_its_operands_promote_to() {
        let resolved = resolve("+", &[LogicalType::Integer, LogicalType::BigInt])
            .expect("an integer and a bigint add");
        assert_eq!(resolved.returns, LogicalType::BigInt);
        assert_eq!(resolved.arguments, vec![LogicalType::BigInt, LogicalType::BigInt]);
    }

    /// Every decimal sum in here was read off `v2.0.0-dev84237` with `typeof`, per #243.
    ///
    /// The last one is the case the rule exists for. Two `DECIMAL(18,0)` hold numbers that add to
    /// nineteen digits, and a result type of eighteen means the largest pair of inputs the operator
    /// accepts is a pair it cannot answer.
    #[test]
    fn a_decimal_sum_is_a_digit_wider_than_what_its_operands_promote_to() {
        let decimal = |width, scale| LogicalType::Decimal { width, scale };
        let sum = |left: LogicalType, right: LogicalType| {
            resolve("+", &[left, right]).expect("adds").returns
        };
        assert_eq!(sum(decimal(18, 0), decimal(18, 0)), decimal(19, 0));
        assert_eq!(sum(decimal(2, 1), LogicalType::Integer), decimal(12, 1));
        assert_eq!(sum(decimal(18, 0), decimal(4, 2)), decimal(21, 2));
        assert_eq!(sum(decimal(4, 2), LogicalType::BigInt), decimal(22, 2));
        assert_eq!(sum(decimal(4, 2), LogicalType::UBigInt), decimal(23, 2));
        assert_eq!(sum(decimal(4, 2), LogicalType::HugeInt), decimal(38, 2));
        // Both sides are cast to the answer's type, because the kernel underneath adds two runs of
        // the same width and the carry digit can move the answer into a wider one.
        let resolved = resolve("-", &[decimal(18, 0), decimal(18, 0)]).expect("subtracts");
        assert_eq!(resolved.arguments, vec![decimal(19, 0), decimal(19, 0)]);
    }

    /// At the maximum width there is nowhere to carry into, so the type stops and the row raises.
    #[test]
    fn a_decimal_sum_at_the_widest_decimal_stays_there() {
        let widest = LogicalType::Decimal { width: MAX_DECIMAL_WIDTH, scale: 0 };
        let resolved = resolve("+", &[widest.clone(), widest.clone()]).expect("adds");
        assert_eq!(resolved.returns, widest);
    }

    /// Negation cannot carry, and neither can anything that is not an addition.
    ///
    /// `-1.50` is a `DECIMAL(4,2)` upstream and so is `abs(-1.50)`, and `5.50 % 3` is a
    /// `DECIMAL(12,2)`, which is the promotion with no digit added to it.
    #[test]
    fn nothing_but_a_two_sided_addition_gains_a_digit() {
        let decimal = |width, scale| LogicalType::Decimal { width, scale };
        assert_eq!(resolve("-", &[decimal(4, 2)]).expect("negates").returns, decimal(4, 2));
        assert_eq!(resolve("+", &[decimal(4, 2)]).expect("is unary plus").returns, decimal(4, 2));
        assert_eq!(resolve("abs", &[decimal(4, 2)]).expect("has a size").returns, decimal(4, 2));
        assert_eq!(
            resolve("%", &[decimal(4, 2), LogicalType::Integer]).expect("divides").returns,
            decimal(12, 2)
        );
    }

    /// Every product in here was read off `v2.0.0-dev84237` with `typeof`, per #243.
    ///
    /// The first three are the plain rule, the next two are the pair that stays in sixty four bits
    /// and the pair that does not because it has no digit left in front of the point, and the last
    /// is the width running into the widest decimal there is while the scale does not move.
    #[test]
    fn a_decimal_product_is_as_wide_as_both_of_its_operands_together() {
        let decimal = |width, scale| LogicalType::Decimal { width, scale };
        let times = |left: LogicalType, right: LogicalType| {
            resolve("*", &[left, right]).expect("multiplies").returns
        };
        assert_eq!(times(decimal(4, 2), decimal(4, 2)), decimal(8, 4));
        assert_eq!(times(decimal(4, 2), LogicalType::BigInt), decimal(23, 2));
        assert_eq!(times(decimal(18, 3), LogicalType::Integer), decimal(18, 3));
        assert_eq!(times(decimal(12, 6), decimal(12, 6)), decimal(18, 12));
        assert_eq!(times(decimal(10, 9), decimal(10, 9)), decimal(20, 18));
        assert_eq!(times(decimal(18, 17), decimal(18, 17)), decimal(36, 34));
        assert_eq!(times(decimal(20, 10), decimal(20, 10)), decimal(38, 20));
        // Nothing that is not a decimal goes near any of this.
        assert_eq!(times(LogicalType::Integer, LogicalType::Integer), LogicalType::Integer);
    }

    /// Each side takes the answer's width and keeps its own scale, which is what the kernel needs.
    ///
    /// The unscaled values then multiply into the answer with nothing rescaled on either side of
    /// the operator, which a cast of both sides to the answer's scale would not give.
    #[test]
    fn a_decimal_product_casts_its_operands_to_the_width_of_the_answer() {
        let decimal = |width, scale| LogicalType::Decimal { width, scale };
        let resolved = resolve("*", &[decimal(4, 2), LogicalType::BigInt]).expect("multiplies");
        assert_eq!(resolved.arguments, vec![decimal(23, 2), decimal(23, 0)]);
    }

    /// There is no type to put the answer in, so it is refused at bind time rather than truncated.
    #[test]
    fn a_product_that_needs_more_than_thirty_eight_decimal_places_is_refused() {
        let wide = LogicalType::Decimal { width: 30, scale: 30 };
        let error = resolve("*", &[wide.clone(), wide]).expect_err("has nowhere to put the scale");
        assert!(error.to_string().contains("Max scale is 38"), "{error}");
    }

    /// The one arithmetic result that is not the promotion, and it is DuckDB's rule rather than an
    /// invention: `7 / 2` is 3.5 and `7 // 2` is 3.
    #[test]
    fn division_gives_a_double_and_integer_division_does_not() {
        let divide = resolve("/", &[LogicalType::Integer, LogicalType::Integer]).expect("divides");
        assert_eq!(divide.returns, LogicalType::Double);
        let integer =
            resolve("//", &[LogicalType::Integer, LogicalType::Integer]).expect("divides");
        assert_eq!(integer.returns, LogicalType::Integer);
    }

    /// `//` is integer division only when there are integers on both sides of it, which was
    /// measured: `7.5 // 2.5` is the DOUBLE 3.0 upstream and `7.5 // 2` is 3.75, so it neither
    /// stays a decimal nor truncates what it divided.
    #[test]
    fn integer_division_of_anything_but_integers_is_ordinary_division() {
        let decimal = LogicalType::Decimal { width: 4, scale: 2 };
        let divides = |left: LogicalType, right: LogicalType| {
            let resolved = resolve("//", &[left, right]).expect("divides");
            (resolved.arguments, resolved.returns)
        };
        let double = || (vec![LogicalType::Double; 2], LogicalType::Double);
        assert_eq!(divides(decimal.clone(), decimal.clone()), double());
        assert_eq!(divides(decimal.clone(), LogicalType::Integer), double());
        assert_eq!(divides(LogicalType::Integer, decimal), double());
        assert_eq!(divides(LogicalType::Double, LogicalType::Double), double());
        // A float stays a float, so this is a rule about decimals rather than about width.
        assert_eq!(
            divides(LogicalType::Float, LogicalType::Float),
            (vec![LogicalType::Float; 2], LogicalType::Float)
        );
        assert_eq!(
            divides(LogicalType::Integer, LogicalType::BigInt),
            (vec![LogicalType::BigInt; 2], LogicalType::BigInt)
        );
        assert_eq!(
            divides(LogicalType::HugeInt, LogicalType::HugeInt),
            (vec![LogicalType::HugeInt; 2], LogicalType::HugeInt)
        );
    }

    /// An alias has to come back under the real name, because the name on [`Resolved`] is what the
    /// plan interns and what every kernel below it matches on. SQL is case insensitive here, so the
    /// shouted spelling has to land in the same place.
    #[test]
    fn an_alias_resolves_to_the_function_it_is_an_alias_of() {
        for (alias, real) in ALIASES
            .iter()
            .chain(brew_functions_scalar::signature::aliases())
            .chain(brew_functions_scalar::family_signature::ALIASES)
            .chain(brew_functions_nested::signature::ALIASES)
            .chain(brew_functions_aggregate::signature::ALIASES)
        {
            assert_eq!(canonical(alias), *real);
            assert_eq!(canonical(&alias.to_uppercase()), *real);
        }
        let resolved = resolve("LEN", &[LogicalType::Varchar]).expect("len resolves");
        assert_eq!(resolved.name, "length");
        assert_eq!(resolved.returns, LogicalType::BigInt);
    }

    /// Every alias has to point at a row that exists, or the error a caller gets moves from a
    /// missing function to a missing function under another name, which is worse.
    #[test]
    fn every_alias_points_at_a_real_function() {
        for (alias, real) in ALIASES
            .iter()
            .chain(brew_functions_scalar::signature::aliases())
            .chain(brew_functions_scalar::family_signature::ALIASES)
            .chain(brew_functions_nested::signature::ALIASES)
            .chain(brew_functions_aggregate::signature::ALIASES)
        {
            assert!(
                entries().any(|entry| entry.name == *real),
                "{alias} points at {real}, which is not in the table"
            );
        }
    }

    /// DuckDB refuses a string function anything that is not already a string, and the whole point
    /// of refusing is the message, so the message is what this checks.
    #[test]
    fn a_string_function_refuses_a_type_that_is_not_a_string() {
        let error = resolve("lower", &[LogicalType::Date]).expect_err("lower takes strings");
        assert_eq!(
            error.to_string(),
            "Binder Error: No function matches the given name and argument types 'lower(DATE)'. \
             You might need to add explicit type casts.\n\tCandidate functions:\n\tlower(col0 \
             VARCHAR) -> VARCHAR\n"
        );
        for name in ["upper", "length", "strlen"] {
            assert!(resolve(name, &[LogicalType::Integer]).is_err(), "{name} took an integer");
        }
        for name in ["~~", "!~~", "~~*", "!~~*"] {
            let types = [LogicalType::Integer, LogicalType::Varchar];
            assert!(resolve(name, &types).is_err(), "{name} took an integer");
        }
    }

    /// The wrong answer this shape was added for. `length([1,2,3])` used to cast the list to a
    /// string and count the nine characters of `[1, 2, 3]`, where DuckDB counts three elements.
    /// A list is counted now and anything that is neither a list nor a string is still refused.
    #[test]
    fn length_of_something_that_is_not_a_string_is_refused_rather_than_stringified() {
        let error = resolve("length", &[LogicalType::Blob]).expect_err("length takes strings");
        assert!(error.to_string().contains("length(col0 ANY[]) -> BIGINT"), "{error}");
    }

    /// `||` is the exception and it has to stay one. `1 || 'a'` is `1a` upstream.
    #[test]
    fn concatenation_still_takes_anything_and_makes_a_string_of_it() {
        let resolved = resolve("||", &[LogicalType::Integer, LogicalType::Varchar])
            .expect("concatenation takes anything");
        assert_eq!(resolved.returns, LogicalType::Varchar);
        assert_eq!(resolved.arguments, vec![LogicalType::Varchar, LogicalType::Varchar]);
    }

    /// A null literal has no type to pick an overload with, and DuckDB answers `length(NULL)` with
    /// NULL rather than refusing it.
    #[test]
    fn a_string_function_takes_an_untyped_null() {
        let resolved = resolve("length", &[LogicalType::Null]).expect("length of a null");
        assert_eq!(resolved.returns, LogicalType::BigInt);
        assert_eq!(resolved.arguments, vec![LogicalType::Varchar]);
    }

    /// A candidate block for a name nothing resolves to would be a message about a function that
    /// does not exist, which is worse than no block at all.
    #[test]
    fn every_name_with_candidates_is_a_function_this_engine_has() {
        for (name, overloads) in CANDIDATES {
            assert!(TABLE.iter().any(|entry| entry.name == *name), "{name} has no entry");
            assert!(!overloads.is_empty(), "{name} has an empty candidate list");
        }
    }

    /// `strlen` counts bytes and `length` counts characters, so it is a function and not an alias.
    /// This is the test that stops someone folding it into [`ALIASES`] to save a row.
    #[test]
    fn strlen_is_its_own_function_and_not_an_alias_of_length() {
        assert!(!ALIASES.iter().any(|(alias, _)| *alias == "strlen"));
        let resolved = resolve("strlen", &[LogicalType::Varchar]).expect("strlen resolves");
        assert_eq!(resolved.name, "strlen");
        assert_eq!(resolved.returns, LogicalType::BigInt);
    }

    #[test]
    fn a_sum_accumulates_wider_than_it_reads() {
        assert_eq!(
            resolve("sum", &[LogicalType::Integer]).expect("sums").returns,
            LogicalType::HugeInt
        );
        assert_eq!(
            resolve("sum", &[LogicalType::Double]).expect("sums").returns,
            LogicalType::Double
        );
        assert_eq!(
            resolve("sum", &[LogicalType::Float]).expect("sums").returns,
            LogicalType::Double
        );
    }

    #[test]
    fn count_takes_anything_and_returns_a_bigint() {
        let counted = resolve("count", &[LogicalType::Varchar]).expect("counts strings");
        assert_eq!(counted.returns, LogicalType::BigInt);
        assert_eq!(counted.arguments, vec![LogicalType::Varchar], "count does not cast its input");
        assert_eq!(resolve("count_star", &[]).expect("counts rows").returns, LogicalType::BigInt);
    }

    /// `date_part` says double whatever it reads and `date_trunc` hands back the type it was given,
    /// which is two answers that one shape cannot give and is why there are two new ones. A double
    /// rather than a bigint because that is upstream's declared overload, and the narrowing to a
    /// bigint happens in the binder, where the specifier can be looked at.
    #[test]
    fn a_date_function_fixes_the_part_and_leaves_the_date_alone() {
        let part = resolve("date_part", &[LogicalType::Varchar, LogicalType::Timestamp])
            .expect("a part of a timestamp");
        assert_eq!(part.returns, LogicalType::Double);
        assert_eq!(part.arguments, vec![LogicalType::Varchar, LogicalType::Timestamp]);
        let truncated = resolve("date_trunc", &[LogicalType::Varchar, LogicalType::Date])
            .expect("a truncated date");
        assert_eq!(truncated.returns, LogicalType::Timestamp, "the pin's midnight of the date");
        assert_eq!(truncated.arguments, vec![LogicalType::Varchar, LogicalType::Date]);
    }

    /// The two constructors, and the arity with a hole in it. Two arguments is not a `make_date`
    /// upstream has and it is not one here either.
    #[test]
    fn a_date_is_made_from_one_number_or_from_three_and_never_from_two() {
        let day = resolve("make_date", &[LogicalType::Integer]).expect("days since the epoch");
        assert_eq!(day.returns, LogicalType::Date);
        assert_eq!(day.arguments, vec![LogicalType::Integer]);
        let civil =
            resolve("make_date", &vec![LogicalType::BigInt; 3]).expect("a year, a month and a day");
        assert_eq!(civil.returns, LogicalType::Date);
        assert_eq!(civil.arguments, vec![LogicalType::Integer; 3]);
        let error = resolve("make_date", &vec![LogicalType::Integer; 2]).unwrap_err();
        assert!(
            error.message().starts_with(
                "No function matches the given name and argument types 'make_date(INTEGER, INTEGER)'. You might need to add explicit type casts.\n\tCandidate functions:\n\tmake_date(col0 INTEGER) -> DATE"
            ),
            "{error}"
        );
    }

    #[test]
    fn milliseconds_since_the_epoch_are_a_timestamp() {
        let stamp = resolve("epoch_ms", &[LogicalType::Integer]).expect("a timestamp");
        assert_eq!(stamp.returns, LogicalType::Timestamp);
        assert_eq!(stamp.arguments, vec![LogicalType::BigInt], "the argument widens to read it");
        let error = resolve("epoch_ms", &[LogicalType::Varchar]).unwrap_err();
        assert!(error.message().contains("'epoch_ms(VARCHAR)'"), "{error}");
    }

    /// The part is cast rather than checked, so a part that arrives as something other than a
    /// string is a string by the time the kernel sees it.
    #[test]
    fn the_part_of_a_date_function_is_cast_to_a_string() {
        let resolved = resolve("date_part", &[LogicalType::Integer, LogicalType::Date])
            .expect("the part is cast rather than refused");
        assert_eq!(resolved.arguments, vec![LogicalType::Varchar, LogicalType::Date]);
    }

    /// The group number of an extraction has to arrive as a number, since the kernel tells the
    /// option string from the group by the type rather than by the position.
    #[test]
    fn an_extraction_casts_the_text_and_the_pattern_and_leaves_the_group_alone() {
        let resolved = resolve(
            "regexp_extract",
            &[LogicalType::Varchar, LogicalType::Varchar, LogicalType::Integer],
        )
        .expect("an extraction");
        assert_eq!(resolved.returns, LogicalType::Varchar);
        assert_eq!(
            resolved.arguments,
            vec![LogicalType::Varchar, LogicalType::Varchar, LogicalType::Integer]
        );
        let matched = resolve("regexp_matches", &[LogicalType::Varchar, LogicalType::Varchar])
            .expect("a match");
        assert_eq!(matched.returns, LogicalType::Boolean);
    }

    #[test]
    fn a_name_that_is_not_a_function_says_so_the_way_duckdb_does() {
        let error = resolve("nope", &[]).expect_err("there is no function called nope");
        assert_eq!(
            error.to_string(),
            "Catalog Error: Scalar Function with name nope does not exist!"
        );
    }

    #[test]
    fn the_wrong_number_of_arguments_is_caught() {
        let error = resolve("abs", &[LogicalType::Integer, LogicalType::Integer])
            .expect_err("abs takes one");
        assert!(error.message().contains("No function matches"), "{error}");
    }

    #[test]
    fn arithmetic_on_a_string_is_refused() {
        let error =
            resolve("*", &[LogicalType::Varchar, LogicalType::Integer]).expect_err("no multiply");
        assert!(error.message().contains("No function matches"), "{error}");
    }

    #[test]
    fn a_call_over_nothing_but_nulls_lands_on_a_type_an_executor_can_hold() {
        let resolved =
            resolve("+", &[LogicalType::Null, LogicalType::Null]).expect("null plus null");
        assert_eq!(resolved.returns, LogicalType::Integer);
    }

    /// `nullif` compares at one type and answers at another, both read off the pinned binary with
    /// `typeof`. Per #306.
    #[test]
    fn nullif_answers_the_first_argument_and_compares_at_the_promotion() {
        let resolved =
            resolve("nullif", &[LogicalType::Integer, LogicalType::Decimal { width: 2, scale: 1 }])
                .expect("an integer and a decimal compare");
        assert_eq!(resolved.returns, LogicalType::Integer);
        let wide = LogicalType::Decimal { width: 11, scale: 1 };
        assert_eq!(resolved.arguments, vec![wide.clone(), wide]);
        let resolved = resolve("nullif", &[LogicalType::BigInt, LogicalType::SmallInt])
            .expect("two integers compare");
        assert_eq!(resolved.returns, LogicalType::BigInt);
        let resolved =
            resolve("nullif", &[LogicalType::Null, LogicalType::Null]).expect("two nulls compare");
        assert_eq!(resolved.returns, LogicalType::Integer, "there is nothing else to hand back");
        let error = resolve("nullif", &[LogicalType::Varchar, LogicalType::Integer])
            .expect_err("a string and a number have nothing in common here");
        assert!(error.message().contains("No function matches"), "{error}");
    }

    #[test]
    fn an_aggregate_is_known_to_be_one() {
        assert_eq!(kind_of("sum"), Some(FunctionKind::Aggregate));
        assert_eq!(kind_of("SUM"), Some(FunctionKind::Aggregate), "names are case insensitive");
        assert_eq!(kind_of("abs"), Some(FunctionKind::Scalar));
        assert_eq!(kind_of("nope"), None);
    }

    /// Two rows for one name would need a rule for which one wins, and there is no such rule yet,
    /// so the table having none is worth asserting rather than remembering.
    #[test]
    fn no_name_appears_twice() {
        let mut names: Vec<&str> = entries().map(|entry| entry.name).collect();
        let count = names.len();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), count, "a name is in the table twice");
    }

    #[test]
    fn every_entry_resolves_at_every_count_it_accepts() {
        for entry in entries() {
            // The one row that is meant not to resolve, because the binder answers the call before
            // it gets here and the only way here is the case upstream refuses. It has a test of its
            // own below rather than an exception with nothing behind it.
            if matches!(entry.shape,Shape::Family(at) if matches!(brew_functions_scalar::family_signature::definitions()[at].shape,brew_functions_scalar::family_signature::Shape::Setting))
            {
                continue;
            }
            for count in entry.arity.counts() {
                // `array_value()` is accepted by the table so that the pin's own error answers it,
                // which `tests/arrays.rs` holds it to, rather than a list of candidates.
                if entry.name == "array_value" && count == 0 {
                    continue;
                }
                // A shape that names the type it wants is asked for it, since `chr` wants an
                // INTEGER and refuses a string the way upstream does.
                let ty = match (entry.numeric_only, entry.shape) {
                    (_, Shape::Family(at)) => {
                        use brew_functions_scalar::family_signature::Shape as Family;
                        match brew_functions_scalar::family_signature::definitions()[at].shape {
                            Family::Exact(t, _)
                            | Family::Widened(t, _)
                            | Family::WidenedTogether(t, _) => t.ty(),
                            _ if entry.numeric_only => LogicalType::Integer,
                            _ => LogicalType::Varchar,
                        }
                    }
                    (_, Shape::Aggregate(at)) => {
                        use brew_functions_aggregate::signature::Shape as A;
                        match brew_functions_aggregate::signature::definitions()[at].shape {
                            A::Widened(t, _) => t.ty(),
                            A::Bitwise => LogicalType::Integer,
                            _ if entry.numeric_only => LogicalType::Integer,
                            _ => LogicalType::Varchar,
                        }
                    }
                    (_, Shape::Widened(argument, _)) => argument.ty(),
                    // Only lists go in, so it is asked with a list of the same string the rest are.
                    (true, _) => LogicalType::Integer,
                    (false, _) => LogicalType::Varchar,
                };
                let mut arguments = match entry.shape {
                    Shape::Nested(at) => nested_arguments(
                        &brew_functions_nested::signature::definitions()[at],
                        count,
                    ),
                    _ => vec![ty; count],
                };
                // A subscript and a substring are the shapes whose arguments are not all alike. The
                // leading ones are the string or the list and everything after them is a whole
                // number, so a row of strings is not a call either one accepts and not a call worth
                // asserting it accepts.
                let leading = match entry.shape {
                    Shape::Family(at) => {
                        use brew_functions_scalar::family_signature::Shape as Family;
                        match brew_functions_scalar::family_signature::definitions()[at].shape {
                            Family::TextThenIndex(n, _) => n,
                            Family::TextThenCutoff => 2,
                            _ => count,
                        }
                    }
                    _ => count,
                };
                for bound in arguments.iter_mut().skip(leading) {
                    *bound = LogicalType::BigInt;
                }
                // The list functions each want their own mix of lists and values.
                let strings = || LogicalType::list(LogicalType::Varchar);
                match entry.shape {
                    Shape::Ranged => arguments = vec![LogicalType::BigInt; count],
                    Shape::Aggregate(at)
                        if matches!(
                            brew_functions_aggregate::signature::definitions()[at].shape,
                            brew_functions_aggregate::signature::Shape::Continuous
                                | brew_functions_aggregate::signature::Shape::Deviation
                        ) =>
                    {
                        arguments = vec![LogicalType::Double; count];
                    }
                    Shape::Aggregate(at)
                        if matches!(
                            brew_functions_aggregate::signature::definitions()[at].shape,
                            brew_functions_aggregate::signature::Shape::Digested
                        ) =>
                    {
                        arguments = vec![LogicalType::Double, LogicalType::Float]
                    }
                    Shape::Aggregate(at)
                        if matches!(
                            brew_functions_aggregate::signature::definitions()[at].shape,
                            brew_functions_aggregate::signature::Shape::Topped
                        ) =>
                    {
                        arguments = vec![LogicalType::Double, LogicalType::BigInt]
                    }
                    Shape::Aggregate(at)
                        if matches!(
                            brew_functions_aggregate::signature::definitions()[at].shape,
                            brew_functions_aggregate::signature::Shape::Plotted
                        ) =>
                    {
                        arguments =
                            vec![LogicalType::Double, LogicalType::Double, LogicalType::BigInt];
                    }
                    Shape::Binned => {
                        arguments = vec![
                            LogicalType::Double,
                            LogicalType::Double,
                            LogicalType::BigInt,
                            LogicalType::Boolean,
                        ];
                    }
                    Shape::Aggregate(at)
                        if matches!(
                            brew_functions_aggregate::signature::definitions()[at].shape,
                            brew_functions_aggregate::signature::Shape::Sampled
                        ) =>
                    {
                        arguments = vec![LogicalType::Double; count];
                        if count == 3 {
                            arguments[2] = LogicalType::Integer;
                        }
                    }
                    Shape::Migrated(at)
                        if brew_functions_scalar::signature::definitions()[at].bit_string() =>
                    {
                        arguments = match entry.name {
                            "bit_position" => vec![LogicalType::Bit; count],
                            _ => {
                                let mut bits = vec![LogicalType::Integer; count];
                                bits[0] = LogicalType::Bit;
                                bits
                            }
                        };
                    }
                    _ if entry.name == "strftime" => arguments[1] = LogicalType::Varchar,
                    _ if entry.name == "regexp_extract_all" && count > 2 => {
                        arguments[2] = LogicalType::Integer;
                    }
                    _ if entry.name == "parse_filename" && count == 3 => {
                        arguments[1] = LogicalType::Boolean;
                    }
                    _ if entry.name == "time_bucket" => arguments[1] = LogicalType::Date,
                    _ if matches!(entry.name, "lpad" | "rpad") => {
                        arguments[1] = LogicalType::Integer;
                    }
                    _ if entry.name == "repeat" => arguments[1] = LogicalType::BigInt,
                    _ if entry.name.ends_with("_grapheme") && count > 1 => {
                        arguments[1..].fill(LogicalType::BigInt);
                    }
                    _ if matches!(entry.name, "decode" | "base64" | "to_base64") => {
                        arguments[0] = LogicalType::Blob;
                    }
                    _ if entry.name.starts_with("variant_") => {
                        arguments = vec![LogicalType::Variant; count];
                        if count == 2 && entry.name != "variant_contains" {
                            arguments[1] = LogicalType::Varchar;
                        }
                    }
                    _ if entry.name == "bar" => arguments = vec![LogicalType::Double; count],
                    _ if entry.name == "to_base" => {
                        arguments = vec![LogicalType::Integer; count];
                        arguments[0] = LogicalType::BigInt;
                    }
                    _ if matches!(
                        entry.name,
                        "date_diff" | "datediff" | "date_sub" | "datesub"
                    ) =>
                    {
                        arguments[1] = LogicalType::Date;
                        arguments[2] = LogicalType::Date;
                    }
                    _ if entry.name == "make_timestamptz" && count == 7 => {
                        arguments[5] = LogicalType::Double;
                        arguments[6] = LogicalType::Varchar;
                    }
                    _ if entry.name == "timezone" && count == 2 => {
                        arguments[1] = LogicalType::Timestamp;
                    }
                    Shape::Aggregate(at)
                        if matches!(
                            brew_functions_aggregate::signature::definitions()[at].shape,
                            brew_functions_aggregate::signature::Shape::Histogram
                        ) && count == 2 =>
                    {
                        arguments[1] = strings()
                    }
                    Shape::Aggregate(at)
                        if matches!(
                            brew_functions_aggregate::signature::definitions()[at].shape,
                            brew_functions_aggregate::signature::Shape::Bits
                        ) =>
                    {
                        arguments = match entry.name {
                            "bitstring_agg" => vec![LogicalType::Integer; count],
                            "bit_position" => vec![LogicalType::Bit; count],
                            _ => {
                                let mut bits = vec![LogicalType::Integer; count];
                                bits[0] = LogicalType::Bit;
                                bits
                            }
                        };
                    }
                    _ => {}
                }
                resolve(entry.name, &arguments).unwrap_or_else(|error| {
                    panic!("{} does not resolve at {count} arguments: {error}", entry.name)
                });
            }
        }
    }

    /// The three answers the pin gives a call to `current_setting`, read off `v2.0.0-dev84237`.
    ///
    /// The right number of arguments and a name the binder could not fold is the constant
    /// expression sentence, and a wrong number is the ordinary arity error with the one overload
    /// listed under it. The folded case is not here because it never reaches this table.
    #[test]
    fn a_setting_read_from_a_column_is_refused_in_the_pins_words() {
        let error = resolve("current_setting", &[LogicalType::Varchar]).expect_err("is refused");
        assert_eq!(
            error.to_string(),
            "Binder Error: The \"setting_name\" argument in function \"current_setting\" must be a constant expression"
        );
        let none = resolve("current_setting", &[]).expect_err("takes one argument");
        assert_eq!(
            none.to_string(),
            "Binder Error: No function matches the given name and argument types 'current_setting()'. \
             You might need to add explicit type casts.\n\tCandidate functions:\n\tcurrent_setting(setting_name VARCHAR) -> ANY\n"
        );
    }

    /// One row with an `ANY` return, which is what the pin's `duckdb_functions()` says about it.
    #[test]
    fn a_setting_is_declared_over_a_string_and_returns_anything() {
        let row = function_rows()
            .into_iter()
            .find(|row| row.name == "current_setting")
            .expect("a row for it");
        assert_eq!(row.types, ["VARCHAR"]);
        assert_eq!(row.returns, "ANY");
        assert_eq!(row.varargs, None);
    }

    /// A signature that promotes over its arguments and accepts none of them would reach the
    /// internal error in `promote_all`, which is a message no user should ever see.
    #[test]
    fn nothing_that_promotes_accepts_no_arguments() {
        for entry in entries() {
            let promotes = matches!(entry.shape, Shape::Promoted)
                || matches!(entry.shape, Shape::Aggregate(at) if brew_functions_aggregate::signature::definitions()[at].computes_variant());
            assert!(
                !(promotes && entry.arity.least() == 0),
                "{} promotes over its arguments and takes none",
                entry.name
            );
        }
    }

    /// `-` is the negation and the subtraction under one name, which is the reason arity is a
    /// range, so it is worth holding to.
    #[test]
    fn minus_is_both_the_negation_and_the_subtraction() {
        assert_eq!(
            resolve("-", &[LogicalType::Integer]).expect("negates").returns,
            LogicalType::Integer
        );
        assert_eq!(
            resolve("-", &[LogicalType::Integer, LogicalType::BigInt]).expect("subtracts").returns,
            LogicalType::BigInt
        );
        assert!(
            resolve("-", &vec![LogicalType::Integer; 3]).is_err(),
            "three is not an arity minus has"
        );
    }
}
