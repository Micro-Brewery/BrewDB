//! Definitions and overload rules owned by collection and nested-type implementations.
use crate::subscript::STEPPED_STRING;
use brew_common::{Error, LogicalType, Result};
use brew_expr::function::Signature;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fixed {
    Boolean,
    Integer,
    UInteger,
    BigInt,
    UBigInt,
    HugeInt,
    Double,
    Varchar,
    TimeTz,
    /// `TYPE`, a type as a value.
    Type,
    /// `VARCHAR[]`, which is what the splits answer.
    VarcharList,
    Blob,
    Variant,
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shape {
    ArrayFolded,
    Arrayed,
    Concatenated,
    Counted,
    Crossed,
    Exact(Fixed, Fixed),
    Extracted,
    Flattened,
    Folded,
    Graded,
    LeadingFixedTo(usize, Fixed, Fixed),
    ListConcatenated,
    ListCounted,
    ListKept,
    ListPicked(Fixed),
    ListSearched(Fixed),
    ListTo(Fixed),
    Listed,
    ListsMet(Option<Fixed>),
    Resized,
    Sliced,
    Sorted,
}

#[derive(Debug, Clone, Copy)]
pub struct Definition {
    pub name: &'static str,
    pub arity: Arity,
    pub shape: Shape,
    pub numeric_only: bool,
}
type Entry = Definition;
pub fn definitions() -> &'static [Definition] {
    DEFINITIONS
}
const DEFINITIONS: &[Definition] = &[
    // Shared textual/collection overloads resolve here; assembly supplies the text implementation.
    Entry { name: "||", arity: Arity::exactly(2), shape: Shape::Concatenated, numeric_only: false },
    // `error` fails with its argument as the message, and a NULL message is a NULL answer.
    Entry { name: "length", arity: Arity::exactly(1), shape: Shape::Counted, numeric_only: false },
    Entry {
        name: "array_length",
        arity: Arity::between(1, 2),
        shape: Shape::ListCounted,
        numeric_only: false,
    },
    // `strlen` is bytes where `length` is characters, and it is a separate row rather than an alias
    // for that reason. `strlen('héllo')` is 6 upstream and `length('héllo')` is 5. It is here
    // because DuckDB's own ClickBench entry writes `AVG(STRLEN(URL))` in query 28, so a brew
    // that has only `length` cannot run that board at all without the SQL being changed, and the
    // whole point of the comparison is that it is not changed.

    // The four SQL string functions that have a grammar rule of their own, plus the aliases upstream
    // answers the same call with. Each alias is a row rather than a pointer at one, because the
    // column a query gets back is named after the name that was written: `substr('abcdef', 2)` comes
    // back as `substr('abcdef', 2)` upstream and not as a substring of anything.

    // `left` and `right` count characters and clamp, and a negative count is a count from the other
    // end rather than an error, so `left('abc', -1)` is `ab`. Both are declared
    // `(VARCHAR, BIGINT)` upstream and neither casts its count, which is what
    // [`Shape::TextThenIndex`] already says.

    // `chr` is a code point and not a byte, so `chr(233)` is one character and not two bytes of
    // something else. Its one overload upstream takes an INTEGER and it narrows nothing to reach
    // it: `chr(65::BIGINT)` and `chr(65.9)` are both binder errors there.

    // `concat` takes anything, joins it and drops the nulls instead of propagating them, so
    // `concat('a', 1, NULL)` is `a1`. That last part is what makes it a third exception to the null
    // in null out rule, next to `coalesce` and `nullif`, and it is the only one of the three that is
    // an ordinary function rather than sugar for something else.

    // `contains` is also the list search when its first argument is a list, and [`resolve`] sends
    // it to `list_contains` in that case. This row is the string overload.
    text("contains", Arity::exactly(2), Fixed::Boolean),
    // The prefix and suffix tests. `^@` is the operator the transformer writes for `starts_with`, and
    // each spelling is a row because upstream names the one written in its errors.

    // The string distances, which count bytes and not characters the way upstream does.

    // The path functions. `parse_filename` reads its second argument as the separator or as
    // `trim_extension` by its type, so its arguments are read off by [`filename`] rather than by
    // the shape.

    // A count of bytes as a person writes one, and back. The two ClickHouse spellings are rows of
    // their own because the pin names them in their errors, in the case they are written in here.

    // The formatters, whose arguments after the format are cast by [`printed`] to the kinds the
    // formatting library tells apart.

    // The functions that build a string out of pieces or rewrite one a character at a time. Each
    // declares a list of parameter types that differs from one position to the next, so their
    // arguments are read off by [`rewritten`] rather than by the shape.
    text("repeat", Arity::exactly(2), Fixed::Varchar),
    Entry {
        name: "variant_typeof",
        arity: Arity::exactly(1),
        shape: Shape::Exact(Fixed::Variant, Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "variant_extract",
        arity: Arity::exactly(2),
        shape: Shape::LeadingFixedTo(1, Fixed::Variant, Fixed::Variant),
        numeric_only: false,
    },
    Entry {
        name: "variant_comparator",
        arity: Arity::exactly(1),
        shape: Shape::Exact(Fixed::Variant, Fixed::Blob),
        numeric_only: false,
    },
    variant("variant_keys", Arity::between(1, 2), Fixed::VarcharList),
    variant("variant_type", Arity::between(1, 2), Fixed::Varchar),
    variant("variant_exists", Arity::exactly(2), Fixed::Boolean),
    variant("variant_array_length", Arity::between(1, 2), Fixed::UBigInt),
    variant("variant_extract_string", Arity::exactly(2), Fixed::Varchar),
    variant("variant_contains", Arity::exactly(2), Fixed::Boolean),
    variant("variant_normalize", Arity::exactly(1), Fixed::Variant),
    // Dates and times. `EXTRACT(minute FROM x)` is spelled `date_part('minute', x)` by the time it
    // gets here, because that is what DuckDB's own parser does with it, so there is one entry for
    // the two spellings. The part is a string and the thing it is a part of is left alone, which is
    // what the two leading shapes are for: there is nothing to promote a timestamp towards.
    // The answer is a double here and a bigint by the time the binder is finished with it, for
    // every part but the two that carry a fraction. See `narrowed_part` in `brew-bind`, which is
    // where the value of the first argument gets to decide the type of the call.

    // The gap between two moments counted in calendar fields. Upstream has a one argument form as
    // well, which measures from today, and it is not here because there is no clock in the engine
    // yet and a function that invents one would be worse than a function that is missing.
    //
    // Widening rather than casting is the whole overload: a DATE widens to a TIMESTAMP and upstream
    // accepts `age(DATE, DATE)`, while a TIME and an INTERVAL do not widen anywhere and upstream
    // refuses both of those with a binder error rather than reading them as moments.

    // The two that turn a number into a date and a timestamp, which is how every ClickBench entry
    // on the board reads that data: the Parquet stores four of its columns as integers and every
    // query in the set treats them as dates and times. DuckDB's own entry wraps them in exactly
    // these two calls, so these are what let that entry run here unmodified.
    //
    // One argument is days since the epoch and three are a year, a month and a day. Upstream reads
    // the single one as an INTEGER and the triple as three BIGINTs, and both are INTEGER here,
    // because the column this is called on is an INTEGER and a widening pass over a hundred million
    // values to reach a function that immediately narrows again is a pass nobody asked for. The
    // difference shows on a year that does not fit in an INTEGER, where upstream converts and then
    // complains about the destination and this complains about the cast.

    // Milliseconds since the epoch. Upstream also has seven overloads that read a date or a time
    // and give the milliseconds back, which this table has no way to say yet because it is one row
    // per name and those pick by argument type. `epoch_ms` of a timestamp is the missing half.

    // A date or a timestamp written out in a format, which comes second or first.

    // A moment rounded down to the start of its bucket, from the default origin, an origin of the
    // caller's or an offset.

    // A moment read in a zone the call names: the wall clock an instant shows there, or the instant
    // a wall clock there names. `timezone` of one moment is its offset, which is `date_part`.

    // A time or a timestamp built out of its fields, or a timestamp out of a count since 1970.

    // An instant out of the fields of a wall clock in the session zone or a zone named last, or out
    // of a count of microseconds since 1970.

    // An instant out of a count of seconds since 1970, which PostgreSQL spells this way.

    // An interval with its microseconds carried into days and its days into months.

    // A part counted between two moments, as the boundaries crossed or as the whole parts that fit.
    // The aliases are entries of their own because upstream names the one written in its errors,
    // and `date_sub` has one overload fewer than `date_diff` to list.

    // A timestamp read out of text in a format, or in the first of a list of formats that fits.

    // The seven that read a name, a day or a count off a date, a timestamp, a time or an interval.
    // Every one of them is answered by the `temporal` hook, and what it does not answer is refused.

    // The thirteen ways to build an interval out of a count of one unit, which is what
    // `INTERVAL 1 DAY` is once the transformer has rewritten it, and `to_days(1)` written out by
    // hand is the same call. Eleven of them count whole units and the two that can carry a fraction
    // take a DOUBLE, so `INTERVAL 2.7 SECOND` is two and seven tenths of a second while
    // `INTERVAL 1.5 DAY` is one day.
    //
    // Upstream declares the eight that land in months or days twice, once over an INTEGER and once
    // over a BIGINT, and only the first is here, for the reason the head of this table gives: one
    // row per name, and a second row needs a rule for which one wins. The rewrite always casts to
    // the width the row below wants, so the literal is unaffected and what is missing is a
    // handwritten `to_days(3::BIGINT)`, which is refused here and answered there. The three that
    // land in microseconds have the BIGINT overload and no INTEGER one, so those rows are exact.

    // `trunc` is here because the interval rewrite writes it, and it is an ordinary function anybody
    // can write as well. Upstream has twenty six overloads and every one of them gives back the type
    // it was handed, which is what `Shape::Promoted` says over one argument. The exception is the
    // decimal, where upstream drops the scale and gives `DECIMAL(2,0)` for `trunc(1.7)` and this
    // keeps `DECIMAL(2,1)` holding 1.0, since no shape in this table drops a scale.
    // Regular expressions. The pattern is a string like the text is, so three of the four are the
    // plain string shape. `regexp_extract` is not, because its third argument is the group number
    // and casting that to a string and reading it back would be a way to accept `'two'`.

    // The splits, under every name the pin answers to. A null separator is not a null answer, which
    // is in `brew_kernels::split`.

    // Every match rather than the first. The third argument is a group number or a list of names,
    // and the two are overloads with different answers, so the types are decided in `every_match`
    // and the shape here is only the row the catalog lists.

    // The `JSON` functions. A document comes in as a string or a `JSON`, and the overloads differ
    // in what a list of paths answers, so the types are decided in `jsoned` and the rows that
    // `duckdb_functions()` lists are read off their candidates.

    // The builders, which take anything and whose refusals are the binder's, and the functions
    // that read whole documents.

    // Subscripting. A bracket is one of these two calls by the time the transformer is done with it,
    // `x[2]` being `array_extract(x, 2)` and `x[1:2]` being `array_slice(x, 1, 2)`, which is what
    // DuckDB's own transformer writes as well. Both take a string or a list and give back a piece of
    // the same thing, so neither one can name its return type here: it is read off the argument.
    Entry {
        name: "array_extract",
        arity: Arity::exactly(2),
        shape: Shape::Extracted,
        numeric_only: false,
    },
    // Three arguments is a range and four is a range with a step. There is no two argument form,
    // which is why a slice cannot share the row above: `array_slice([1, 2, 3], 1)` is an arity error
    // upstream rather than the whole list from the first element on.
    Entry {
        name: "array_slice",
        arity: Arity::between(3, 4),
        shape: Shape::Sliced,
        numeric_only: false,
    },
    // Building a list. `[a, b]` is `list_value(a, b)` by the time the binder is done with it, which
    // is what DuckDB's own transformer writes as well, so this is the row behind the bracket as much
    // as behind the written name. `list_pack` is the same function under another name and is an
    // alias below, which is what the pin's `alias_of` column says about it.
    Entry {
        name: "list_value",
        arity: Arity::at_least(0),
        shape: Shape::Listed,
        numeric_only: false,
    },
    // Building an array, which is building a list whose length goes into its type.
    Entry {
        name: "array_value",
        arity: Arity::at_least(0),
        shape: Shape::Arrayed,
        numeric_only: false,
    },
    // Joining lists end to end. The pin prints one overload, `list_concat([ANY[]...]) -> ANY[]`,
    // and answers to four names for it, three of which are aliases below. It is the named form of
    // `||` over two lists and is not quite the same function, because a null argument is skipped
    // here and answers null there.
    //
    // It starts at one argument and not at none, which is a divergence and a deliberate one. The pin
    // answers `list_concat()` with the empty string, of type VARCHAR, from a function that declares
    // it returns `ANY[]`. That is historical DuckDB report #11 and this refuses the call rather than copying it.
    Entry {
        name: "list_concat",
        arity: Arity::at_least(1),
        shape: Shape::ListConcatenated,
        numeric_only: false,
    },
    // Looking inside a list. Every row here is one overload on the pin, and all but `list_unique`,
    // `list_resize` and `flatten` are declared over `T`, which is what makes a list of numbers and a
    // string needle a binder error rather than a comparison that is never true.
    list_row("list_position", 2, Shape::ListSearched(Fixed::Integer)),
    list_row("list_contains", 2, Shape::ListSearched(Fixed::Boolean)),
    list_row("list_has_any", 2, Shape::ListsMet(Some(Fixed::Boolean))),
    list_row("list_has_all", 2, Shape::ListsMet(Some(Fixed::Boolean))),
    list_row("list_intersect", 2, Shape::ListsMet(None)),
    list_row("list_distinct", 1, Shape::ListKept),
    list_row("list_reverse", 1, Shape::ListKept),
    list_row("list_unique", 1, Shape::ListTo(Fixed::UBigInt)),
    list_row("list_where", 2, Shape::ListPicked(Fixed::Boolean)),
    list_row("list_select", 2, Shape::ListPicked(Fixed::BigInt)),
    list_row("flatten", 1, Shape::Flattened),
    // The folds of two lists into a number. The aliases are rows of their own because the pin
    // writes the name that was called in every error, and `<->` and `<=>` are only reachable as
    // quoted names, since the pin's parser has no operator for them.
    list_row("list_distance", 2, Shape::Folded),
    list_row("<->", 2, Shape::Folded),
    list_row("list_inner_product", 2, Shape::Folded),
    list_row("list_dot_product", 2, Shape::Folded),
    list_row("list_negative_inner_product", 2, Shape::Folded),
    list_row("list_negative_dot_product", 2, Shape::Folded),
    list_row("list_cosine_similarity", 2, Shape::Folded),
    list_row("list_cosine_distance", 2, Shape::Folded),
    list_row("<=>", 2, Shape::Folded),
    list_row("array_distance", 2, Shape::ArrayFolded),
    list_row("array_inner_product", 2, Shape::ArrayFolded),
    list_row("array_dot_product", 2, Shape::ArrayFolded),
    list_row("array_negative_inner_product", 2, Shape::ArrayFolded),
    list_row("array_negative_dot_product", 2, Shape::ArrayFolded),
    list_row("array_cosine_similarity", 2, Shape::ArrayFolded),
    list_row("array_cosine_distance", 2, Shape::ArrayFolded),
    list_row("array_cross_product", 2, Shape::Crossed),
    Entry {
        name: "list_sort",
        arity: Arity::between(1, 3),
        shape: Shape::Sorted,
        numeric_only: false,
    },
    Entry {
        name: "list_reverse_sort",
        arity: Arity::between(1, 2),
        shape: Shape::Sorted,
        numeric_only: false,
    },
    Entry {
        name: "list_grade_up",
        arity: Arity::between(1, 3),
        shape: Shape::Graded,
        numeric_only: false,
    },
    Entry {
        name: "list_resize",
        arity: Arity::between(2, 3),
        shape: Shape::Resized,
        numeric_only: false,
    },
];
impl Fixed {
    /// The name this type goes by in a catalog table, which is the name a cast spells.
    const fn name(self) -> &'static str {
        match self {
            Self::Boolean => "BOOLEAN",
            Self::Integer => "INTEGER",
            Self::UInteger => "UINTEGER",
            Self::BigInt => "BIGINT",
            Self::UBigInt => "UBIGINT",
            Self::HugeInt => "HUGEINT",
            Self::Double => "DOUBLE",
            Self::Varchar => "VARCHAR",
            Self::TimeTz => "TIME WITH TIME ZONE",
            Self::Type => "TYPE",
            Self::VarcharList => "VARCHAR[]",
            Self::Blob => "BLOB",
            Self::Variant => "VARIANT",
        }
    }
}

const fn text(name: &'static str, arity: Arity, returns: Fixed) -> Entry {
    Entry { name, arity, shape: Shape::Exact(Fixed::Varchar, returns), numeric_only: false }
}

const fn variant(name: &'static str, arity: Arity, returns: Fixed) -> Entry {
    Entry {
        name,
        arity,
        shape: Shape::LeadingFixedTo(1, Fixed::Variant, returns),
        numeric_only: false,
    }
}

const fn list_row(name: &'static str, count: usize, shape: Shape) -> Entry {
    Entry { name, arity: Arity::exactly(count), shape, numeric_only: false }
}

fn folded(name: &str, arguments: &[LogicalType]) -> Result<(Vec<LogicalType>, LogicalType)> {
    use LogicalType::{Array, Double, Float, List, Null};
    let (mut to_float, mut to_double, mut floats) = (0, 0, true);
    for ty in arguments {
        let element = match ty {
            Null => continue,
            List(element) | Array(element, _) => &**element,
            _ => return Err(no_match(name, arguments)),
        };
        match element {
            Float => to_double += 104,
            Double => floats = false,
            Null => (to_float, to_double) = (to_float + 110, to_double + 104),
            other if other.is_numeric() => {
                (to_float, to_double) = (to_float + 110, to_double + 104);
            }
            _ => return Err(no_match(name, arguments)),
        }
    }
    if floats && to_float == to_double {
        let spelled = arguments.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ");
        let mut message = format!(
            "Could not choose a best candidate function for the function call \"{name}({spelled})\". In order to select one, please add explicit type casts.\n\tCandidate functions:"
        );
        let overloads = CANDIDATES.iter().find(|(entry, _)| *entry == name).map(|(_, rows)| *rows);
        for overload in overloads.unwrap_or_default().iter().rev() {
            message.push_str("\n\t");
            message.push_str(overload);
        }
        message.push('\n');
        return Err(Error::binder(message));
    }
    let element = if floats && to_float < to_double { Float } else { Double };
    Ok((vec![LogicalType::list(element.clone()); arguments.len()], element))
}

fn array_folded(name: &str, arguments: &[LogicalType]) -> Result<(Vec<LogicalType>, LogicalType)> {
    use LogicalType::{Array, Double, Float, Null};
    if arguments.iter().any(|ty| !matches!(ty, Null | Array(..))) {
        return Err(no_match(name, arguments));
    }
    let (_, returns) = folded(name, arguments)?;
    let [left, right] = arguments else {
        return Err(no_match(name, arguments));
    };
    let (left, right) = match (left, right) {
        (Null, other) | (other, Null) => (other, other),
        sides => sides,
    };
    let (Array(left, size), Array(right, other)) = (left, right) else {
        return Err(no_match(name, arguments));
    };
    if size != other {
        return Err(Error::binder(format!(
            "{}: Array arguments must be of the same size",
            identifier(name)
        )));
    }
    let common = left.promote(right).ok_or_else(|| {
        Error::binder(format!(
            "{}: Cannot infer common element type (left = '{left}', right = '{right}')",
            identifier(name)
        ))
    })?;
    if !matches!(common, Float | Double) {
        return Err(Error::binder(format!(
            "{}: Arguments must be arrays of FLOAT or DOUBLE",
            identifier(name)
        )));
    }
    Ok((vec![LogicalType::array(common, *size); 2], returns))
}

fn crossed(name: &str, arguments: &[LogicalType]) -> Result<(Vec<LogicalType>, LogicalType)> {
    use LogicalType::{Array, List, Null};
    if arguments.iter().any(|ty| !matches!(ty, Null | List(_) | Array(_, 3))) {
        return Err(no_match(name, arguments));
    }
    let (_, element) = folded(name, arguments)?;
    let array = LogicalType::array(element, 3);
    Ok((vec![array.clone(); arguments.len()], array))
}

fn identifier(name: &str) -> String {
    let plain = name.bytes().all(|byte| byte.is_ascii_lowercase() || byte == b'_')
        && !name.starts_with('_');
    if plain { name.to_string() } else { format!("\"{}\"", name.replace('"', "\"\"")) }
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

fn element_of_list(ty: &LogicalType) -> Option<LogicalType> {
    match ty {
        LogicalType::Null => Some(LogicalType::Null),
        LogicalType::List(element) | LogicalType::Array(element, _) => Some((**element).clone()),
        _ => None,
    }
}

fn deduce(entry: &Entry, first: &LogicalType, second: &LogicalType) -> Result<LogicalType> {
    first.promote(second).ok_or_else(|| {
        let (arguments, returns) = entry.shape.declared(2);
        Error::binder(format!(
            "Cannot deduce template type 'T' in function: '{}({}) -> {returns}'\nType 'T' was \
             inferred to be:\n - '{first}', from first occurrence\n - '{second}', which is \
             incompatible with previously inferred type!",
            entry.name,
            arguments.join(", ")
        ))
    })
}

fn listed_or_null(
    first: &LogicalType,
    element: LogicalType,
    mut rest: Vec<LogicalType>,
) -> (Vec<LogicalType>, LogicalType) {
    let (taken, returns) = match first {
        LogicalType::Null => (LogicalType::Null, LogicalType::Null),
        _ => {
            let list = LogicalType::list(element);
            (list.clone(), list)
        }
    };
    rest.insert(0, taken);
    (rest, returns)
}

fn element_of(ty: &LogicalType) -> Option<LogicalType> {
    match ty {
        LogicalType::Varchar | LogicalType::Null => Some(LogicalType::Varchar),
        LogicalType::List(element) | LogicalType::Array(element, _) => Some((**element).clone()),
        _ => None,
    }
}

fn leading(count: usize, first: Fixed, arguments: &[LogicalType]) -> Vec<LogicalType> {
    let mut cast_to = arguments.to_vec();
    for head in cast_to.iter_mut().take(count) {
        *head = first.ty();
    }
    cast_to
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

pub const CANDIDATES: &[(&str, &[&str])] = &[
    (
        "repeat",
        &[
            "repeat(col0 VARCHAR, col1 BIGINT) -> VARCHAR",
            "repeat(col0 BLOB, col1 BIGINT) -> BLOB",
            "repeat(col0 T[], col1 BIGINT) -> T[]",
        ],
    ),
    (
        "length",
        &[
            "length(col0 VARCHAR) -> BIGINT",
            "length(col0 BIT) -> BIGINT",
            "length(col0 ANY[]) -> BIGINT",
        ],
    ),
    (
        "array_length",
        &["array_length(col0 ANY[]) -> BIGINT", "array_length(col0 ANY[], col1 BIGINT) -> BIGINT"],
    ),
    // The other variadic, and the one the pin prints with no leading parameter at all, which is why
    // the zero argument call binds there. See the entry in [`DEFINITIONS`].
    ("list_concat", &["list_concat([ANY[]...]) -> ANY[]"]),
    ("list_position", &["list_position(col0 T[], col1 T) -> INTEGER"]),
    ("list_contains", &["list_contains(col0 T[], col1 T) -> BOOLEAN"]),
    ("list_has_any", &["list_has_any(col0 T[], col1 T[]) -> BOOLEAN"]),
    ("list_has_all", &["list_has_all(col0 T[], col1 T[]) -> BOOLEAN"]),
    ("list_intersect", &["list_intersect(col0 T[], col1 T[]) -> T[]"]),
    ("list_distinct", &["list_distinct(col0 T[]) -> T[]"]),
    ("list_unique", &["list_unique(col0 ANY[]) -> UBIGINT"]),
    ("list_where", &["list_where(col0 T[], col1 BOOLEAN[]) -> T[]"]),
    ("list_select", &["list_select(col0 T[], col1 BIGINT[]) -> T[]"]),
    ("flatten", &["flatten(col0 T[][]) -> T[]"]),
    (
        "list_sort",
        &[
            "list_sort(list ANY[]) -> ANY[]",
            "list_sort(list ANY[], sort_order VARCHAR) -> ANY[]",
            "list_sort(list ANY[], sort_order VARCHAR, null_order VARCHAR) -> ANY[]",
        ],
    ),
    (
        "list_reverse_sort",
        &[
            "list_reverse_sort(list ANY[]) -> ANY[]",
            "list_reverse_sort(list ANY[], null_order VARCHAR) -> ANY[]",
        ],
    ),
    (
        "list_grade_up",
        &[
            "list_grade_up(list ANY[]) -> ANY[]",
            "list_grade_up(list ANY[], sort_order VARCHAR) -> ANY[]",
            "list_grade_up(list ANY[], sort_order VARCHAR, null_order VARCHAR) -> ANY[]",
        ],
    ),
    (
        "list_resize",
        &[
            "list_resize(col0 ANY[], col1 ANY) -> ANY[]",
            "list_resize(col0 ANY[], col1 ANY, col2 ANY) -> ANY[]",
        ],
    ),
    (
        "contains",
        &[
            "contains(col0 VARCHAR, col1 VARCHAR) -> BOOLEAN",
            "contains(col0 T[], col1 T) -> BOOLEAN",
            "contains(col0 MAP(K, V), col1 K) -> BOOLEAN",
            "contains(col0 TUPLE, col1 ANY) -> BOOLEAN",
        ],
    ),
    (
        "list_distance",
        &[
            "list_distance(col0 FLOAT[], col1 FLOAT[]) -> FLOAT",
            "list_distance(col0 DOUBLE[], col1 DOUBLE[]) -> DOUBLE",
        ],
    ),
    (
        "<->",
        &[
            "\"<->\"(col0 FLOAT[], col1 FLOAT[]) -> FLOAT",
            "\"<->\"(col0 DOUBLE[], col1 DOUBLE[]) -> DOUBLE",
        ],
    ),
    (
        "list_inner_product",
        &[
            "list_inner_product(col0 FLOAT[], col1 FLOAT[]) -> FLOAT",
            "list_inner_product(col0 DOUBLE[], col1 DOUBLE[]) -> DOUBLE",
        ],
    ),
    (
        "list_dot_product",
        &[
            "list_dot_product(col0 FLOAT[], col1 FLOAT[]) -> FLOAT",
            "list_dot_product(col0 DOUBLE[], col1 DOUBLE[]) -> DOUBLE",
        ],
    ),
    (
        "list_negative_inner_product",
        &[
            "list_negative_inner_product(col0 FLOAT[], col1 FLOAT[]) -> FLOAT",
            "list_negative_inner_product(col0 DOUBLE[], col1 DOUBLE[]) -> DOUBLE",
        ],
    ),
    (
        "list_negative_dot_product",
        &[
            "list_negative_dot_product(col0 FLOAT[], col1 FLOAT[]) -> FLOAT",
            "list_negative_dot_product(col0 DOUBLE[], col1 DOUBLE[]) -> DOUBLE",
        ],
    ),
    (
        "list_cosine_similarity",
        &[
            "list_cosine_similarity(col0 FLOAT[], col1 FLOAT[]) -> FLOAT",
            "list_cosine_similarity(col0 DOUBLE[], col1 DOUBLE[]) -> DOUBLE",
        ],
    ),
    (
        "list_cosine_distance",
        &[
            "list_cosine_distance(col0 FLOAT[], col1 FLOAT[]) -> FLOAT",
            "list_cosine_distance(col0 DOUBLE[], col1 DOUBLE[]) -> DOUBLE",
        ],
    ),
    (
        "<=>",
        &[
            "\"<=>\"(col0 FLOAT[], col1 FLOAT[]) -> FLOAT",
            "\"<=>\"(col0 DOUBLE[], col1 DOUBLE[]) -> DOUBLE",
        ],
    ),
    (
        "array_distance",
        &[
            "array_distance(col0 FLOAT[ANY], col1 FLOAT[ANY]) -> FLOAT",
            "array_distance(col0 DOUBLE[ANY], col1 DOUBLE[ANY]) -> DOUBLE",
        ],
    ),
    (
        "array_inner_product",
        &[
            "array_inner_product(col0 FLOAT[ANY], col1 FLOAT[ANY]) -> FLOAT",
            "array_inner_product(col0 DOUBLE[ANY], col1 DOUBLE[ANY]) -> DOUBLE",
        ],
    ),
    (
        "array_dot_product",
        &[
            "array_dot_product(col0 FLOAT[ANY], col1 FLOAT[ANY]) -> FLOAT",
            "array_dot_product(col0 DOUBLE[ANY], col1 DOUBLE[ANY]) -> DOUBLE",
        ],
    ),
    (
        "array_negative_inner_product",
        &[
            "array_negative_inner_product(col0 FLOAT[ANY], col1 FLOAT[ANY]) -> FLOAT",
            "array_negative_inner_product(col0 DOUBLE[ANY], col1 DOUBLE[ANY]) -> DOUBLE",
        ],
    ),
    (
        "array_negative_dot_product",
        &[
            "array_negative_dot_product(col0 FLOAT[ANY], col1 FLOAT[ANY]) -> FLOAT",
            "array_negative_dot_product(col0 DOUBLE[ANY], col1 DOUBLE[ANY]) -> DOUBLE",
        ],
    ),
    (
        "array_cosine_similarity",
        &[
            "array_cosine_similarity(col0 FLOAT[ANY], col1 FLOAT[ANY]) -> FLOAT",
            "array_cosine_similarity(col0 DOUBLE[ANY], col1 DOUBLE[ANY]) -> DOUBLE",
        ],
    ),
    (
        "array_cosine_distance",
        &[
            "array_cosine_distance(col0 FLOAT[ANY], col1 FLOAT[ANY]) -> FLOAT",
            "array_cosine_distance(col0 DOUBLE[ANY], col1 DOUBLE[ANY]) -> DOUBLE",
        ],
    ),
    (
        "array_cross_product",
        &[
            "array_cross_product(col0 FLOAT[3], col1 FLOAT[3]) -> FLOAT[3]",
            "array_cross_product(col0 DOUBLE[3], col1 DOUBLE[3]) -> DOUBLE[3]",
        ],
    ),
    ("variant_typeof", &["variant_typeof(col0 VARIANT) -> VARCHAR"]),
    ("variant_comparator", &["variant_comparator(col0 VARIANT) -> BLOB"]),
    (
        "variant_keys",
        &[
            "variant_keys(input_variant VARIANT) -> VARCHAR[]",
            "variant_keys(input_variant VARIANT, path VARCHAR) -> VARCHAR[]",
            "variant_keys(input_variant VARIANT, path VARCHAR[]) -> VARCHAR[][]",
        ],
    ),
    (
        "variant_type",
        &[
            "variant_type(input_variant VARIANT) -> VARCHAR",
            "variant_type(input_variant VARIANT, path VARCHAR) -> VARCHAR",
            "variant_type(input_variant VARIANT, path VARCHAR[]) -> VARCHAR[]",
        ],
    ),
    (
        "variant_exists",
        &[
            "variant_exists(input_variant VARIANT, path VARCHAR) -> BOOLEAN",
            "variant_exists(input_variant VARIANT, path VARCHAR[]) -> BOOLEAN[]",
        ],
    ),
    (
        "variant_array_length",
        &[
            "variant_array_length(input_variant VARIANT) -> UBIGINT",
            "variant_array_length(input_variant VARIANT, path VARCHAR) -> UBIGINT",
            "variant_array_length(input_variant VARIANT, path VARCHAR[]) -> UBIGINT[]",
        ],
    ),
    (
        "variant_extract_string",
        &[
            "variant_extract_string(input_variant VARIANT, path VARCHAR) -> VARCHAR",
            "variant_extract_string(input_variant VARIANT, path VARCHAR[]) -> VARCHAR[]",
        ],
    ),
    ("variant_contains", &["variant_contains(col0 VARIANT, col1 VARIANT) -> BOOLEAN"]),
    ("variant_normalize", &["variant_normalize(col0 VARIANT) -> VARIANT"]),
    (
        "variant_extract",
        &[
            "variant_extract(input_variant VARIANT, path VARCHAR) -> VARIANT",
            "variant_extract(input_variant VARIANT, path UINTEGER) -> VARIANT",
        ],
    ),
    // Four overloads of which this engine has two. The STRUCT one is `x.y`, which the transformer
    // writes as `struct_extract`, and a TUPLE is the positional half of the same idea.
    (
        "array_extract",
        &[
            "array_extract(\"array\" T[], \"index\" BIGINT) -> T",
            "array_extract(col0 VARCHAR, col1 BIGINT) -> VARCHAR",
            "array_extract(\"struct\" STRUCT, \"key\" VARCHAR) -> ANY",
            "array_extract(\"tuple\" TUPLE, \"index\" BIGINT) -> ANY",
        ],
    ),
    (
        "array_slice",
        &[
            "array_slice(col0 ANY, col1 ANY, col2 ANY) -> ANY",
            "array_slice(col0 ANY, col1 ANY, col2 ANY, col3 BIGINT) -> ANY",
        ],
    ),
];

pub const ALIASES: &[(&str, &str)] = &[
    ("len", "length"),
    ("char_length", "length"),
    ("character_length", "length"),
    ("list_extract", "array_extract"),
    ("list_element", "array_extract"),
    ("list_slice", "array_slice"),
    ("list_pack", "list_value"),
    ("list_cat", "list_concat"),
    ("array_concat", "list_concat"),
    ("array_cat", "list_concat"),
    ("list_indexof", "list_position"),
    ("array_position", "list_position"),
    ("array_indexof", "list_position"),
    ("list_has", "list_contains"),
    ("array_contains", "list_contains"),
    ("array_has", "list_contains"),
    ("array_has_any", "list_has_any"),
    ("array_has_all", "list_has_all"),
    ("array_intersect", "list_intersect"),
    ("array_distinct", "list_distinct"),
    ("array_reverse", "list_reverse"),
    ("array_unique", "list_unique"),
    ("array_where", "list_where"),
    ("array_select", "list_select"),
    ("array_resize", "list_resize"),
    ("array_sort", "list_sort"),
    ("array_reverse_sort", "list_reverse_sort"),
    ("array_grade_up", "list_grade_up"),
    ("grade_up", "list_grade_up"),
];

const SAME: &str = "T";
const ANY: &str = "ANY";
const SAME_LIST: &str = "T[]";
const NULL_LIST: &str = "\"NULL\"[]";
const ANY_LIST: &str = "ANY[]";
pub fn resolve(at: usize, arguments: &[LogicalType]) -> Result<Signature> {
    let entry = DEFINITIONS.get(at).ok_or_else(|| Error::internal("unknown nested signature"))?;
    let name = entry.name;
    if !entry.arity.accepts(arguments.len()) {
        return Err(no_match(name, arguments));
    }
    if name == "contains"
        && matches!(arguments.first(), Some(LogicalType::List(_) | LogicalType::Array(..)))
    {
        let at = DEFINITIONS
            .iter()
            .position(|d| d.name == "list_contains")
            .ok_or_else(|| Error::internal("missing list_contains definition"))?;
        return resolve(at, arguments);
    }
    if name == "repeat" {
        use LogicalType::{Array, BigInt, Blob, List, Null, Varchar};
        let held = match arguments.first() {
            Some(Varchar) => Varchar,
            Some(Blob | Null) => Blob,
            Some(List(element) | Array(element, _)) => List(element.clone()),
            _ => return Err(no_match(name, arguments)),
        };
        let count = &arguments[1];
        if *count != Null
            && (!count.is_numeric() || count.promote(&BigInt).as_ref() != Some(&BigInt))
        {
            return Err(no_match(name, arguments));
        }
        return Ok(Signature { arguments: vec![held.clone(), BigInt], returns: held });
    }
    if let Some(answer) = rewritten(name, arguments) {
        let (arguments, returns) = answer?;
        return Ok(Signature { arguments, returns });
    }
    let (cast_to, returns) = match entry.shape {
        Shape::Exact(argument, result) => {
            let wanted = argument.ty();
            for ty in arguments {
                // An untyped null is accepted the way it is everywhere else here. DuckDB answers
                // `length(NULL)` with NULL rather than refusing it, because a null has no type to
                // pick an overload with and every overload would return null anyway.
                if *ty != wanted && *ty != LogicalType::Null {
                    return Err(no_match(entry.name, arguments));
                }
            }
            (vec![wanted; arguments.len()], result.ty())
        }
        Shape::LeadingFixedTo(count, first, result) => {
            (leading(count, first, arguments), result.ty())
        }
        Shape::Listed => {
            let element = list_element(arguments)?;
            (vec![element.clone(); arguments.len()], LogicalType::list(element))
        }
        Shape::Arrayed => {
            let size =
                u32::try_from(arguments.len()).ok().filter(|&size| size > 0).ok_or_else(|| {
                    Error::invalid_input("array_value requires at least one argument")
                })?;
            let element = list_element(arguments)?;
            (vec![element.clone(); arguments.len()], LogicalType::array(element, size))
        }
        Shape::Concatenated => {
            // An array is joined as the list it is held as, so what comes out has no fixed length.
            let listed = |ty: &LogicalType| match ty {
                LogicalType::Array(element, _) => LogicalType::List(element.clone()),
                other => other.clone(),
            };
            let (left, right) = (&listed(&arguments[0]), &listed(&arguments[1]));
            match (left, right) {
                (LogicalType::List(_), _) | (_, LogicalType::List(_)) => {
                    // A null on one side is not a list and is not the string reading either, so it
                    // takes the reading the other side is already in and the answer is a null of
                    // that side's type.
                    let wanted = match (left, right) {
                        (LogicalType::Null, ty) | (ty, LogicalType::Null) => ty.clone(),
                        (LogicalType::List(_), LogicalType::List(_)) => {
                            left.promote(right).ok_or_else(|| {
                                Error::binder(format!(
                                    "Cannot concatenate lists of types {left} and {right} - an explicit cast is required"
                                ))
                            })?
                        }
                        _ => {
                            return Err(Error::binder(format!(
                                "Cannot concatenate types {left} and {right} - an explicit cast is required"
                            )));
                        }
                    };
                    (vec![wanted.clone(), wanted.clone()], wanted)
                }
                // Two blobs are joined as bytes and give a blob, and a null takes the other side.
                (LogicalType::Blob, LogicalType::Blob | LogicalType::Null)
                | (LogicalType::Null, LogicalType::Blob) => {
                    (vec![LogicalType::Blob; 2], LogicalType::Blob)
                }
                _ => (vec![LogicalType::Varchar; 2], LogicalType::Varchar),
            }
        }
        Shape::ListConcatenated => {
            let mut wanted = LogicalType::Null;
            for ty in arguments {
                // A null is every type's, so it is left out of the meeting rather than dragging the
                // answer down to the untyped null, and the cast below turns it into a null list of
                // whatever the rest of them settled on.
                if *ty == LogicalType::Null {
                    continue;
                }
                // An array is joined as the list it is held as, the way `||` joins one.
                let ty = &match ty {
                    LogicalType::List(_) => ty.clone(),
                    LogicalType::Array(element, _) => LogicalType::List(element.clone()),
                    _ => return Err(no_match(entry.name, arguments)),
                };
                // An argument of the wrong shape is the candidate block above and an argument whose
                // elements will not meet the rest is the operator's sentence, which is the pin's
                // split too: `list_concat([1], 2)` is a candidate block and
                // `list_concat([1], ['a'])` is the sentence.
                let met = wanted.promote(ty).ok_or_else(|| {
                    Error::binder(format!(
                        "Cannot concatenate lists of types {wanted} and {ty} - an explicit cast is required"
                    ))
                })?;
                wanted = met;
            }
            if wanted == LogicalType::Null {
                wanted = LogicalType::list(LogicalType::Null);
            }
            (vec![wanted.clone(); arguments.len()], wanted)
        }
        Shape::Counted => {
            // A null goes to the string overload, which is the one the pin lists first, and it is
            // a null answer whichever overload it went to.
            let taken = match &arguments[0] {
                LogicalType::Varchar | LogicalType::Null => LogicalType::Varchar,
                list @ (LogicalType::List(_) | LogicalType::Array(_, _)) => list.clone(),
                _ => return Err(no_match(entry.name, arguments)),
            };
            (vec![taken], LogicalType::BigInt)
        }
        Shape::ListCounted => {
            let target = &arguments[0];
            if !matches!(
                target,
                LogicalType::List(_) | LogicalType::Array(_, _) | LogicalType::Null
            ) {
                return Err(no_match(entry.name, arguments));
            }
            if let Some(dimension) = arguments.get(1)
                && !dimension.is_integer()
                && *dimension != LogicalType::Null
            {
                return Err(no_match(entry.name, arguments));
            }
            let mut cast_to = vec![LogicalType::BigInt; arguments.len()];
            cast_to[0] = target.clone();
            (cast_to, LogicalType::BigInt)
        }
        Shape::Extracted => {
            let target = &arguments[0];
            let index = &arguments[1];
            let Some(element) = element_of(target) else {
                return Err(no_match(entry.name, arguments));
            };
            if !index.is_integer() && *index != LogicalType::Null {
                return Err(no_match(entry.name, arguments));
            }
            (vec![target.clone(), LogicalType::BigInt], element)
        }
        Shape::Sliced => {
            let target = &arguments[0];
            if element_of(target).is_none() {
                // Upstream's own sentence, shouted, and it is the same sentence whichever of the two
                // spellings the call was written with.
                return Err(Error::binder("ARRAY_SLICE can only operate on LISTs and VARCHARs"));
            }
            // A step is declared BIGINT and so it is not cast to one either, while the two bounds
            // are declared ANY and are: `array_slice([1, 2, 3], 1.5, 2)` is `[2]` upstream, rounded,
            // and `array_slice([1, 2, 3], 1, 2, 1.5)` is a binder error.
            if let Some(step) = arguments.get(3)
                && !step.is_integer()
                && *step != LogicalType::Null
            {
                return Err(no_match(entry.name, arguments));
            }
            let mut cast_to = vec![LogicalType::BigInt; arguments.len()];
            cast_to[0] = target.clone();
            (cast_to, target.clone())
        }
        Shape::ListSearched(to) => {
            let Some(element) = element_of_list(&arguments[0]) else {
                return Err(no_match(entry.name, arguments));
            };
            let element = deduce(entry, &element, &arguments[1])?;
            (vec![LogicalType::list(element.clone()), element], to.ty())
        }
        Shape::Folded => folded(entry.name, arguments)?,
        Shape::ArrayFolded => array_folded(entry.name, arguments)?,
        Shape::Crossed => crossed(entry.name, arguments)?,
        Shape::ListsMet(to) => {
            let (Some(left), Some(right)) =
                (element_of_list(&arguments[0]), element_of_list(&arguments[1]))
            else {
                return Err(no_match(entry.name, arguments));
            };
            let list = LogicalType::list(deduce(entry, &left, &right)?);
            let returns = to.map_or_else(|| list.clone(), Fixed::ty);
            (vec![list.clone(), list], returns)
        }
        Shape::ListKept => {
            let Some(element) = element_of_list(&arguments[0]) else {
                // `list_reverse` is a macro over a slice on the pin, so what it says about a value
                // that is not a list is what the slice says.
                if entry.name == "list_reverse" {
                    return Err(match arguments[0] {
                        LogicalType::Varchar => Error::not_implemented(STEPPED_STRING),
                        _ => Error::binder("ARRAY_SLICE can only operate on LISTs and VARCHARs"),
                    });
                }
                return Err(no_match(entry.name, arguments));
            };
            listed_or_null(&arguments[0], element, Vec::new())
        }
        Shape::ListTo(to) => {
            let Some(element) = element_of_list(&arguments[0]) else {
                return Err(no_match(entry.name, arguments));
            };
            let taken = match arguments[0] {
                LogicalType::Null => LogicalType::Null,
                _ => LogicalType::list(element),
            };
            (vec![taken], to.ty())
        }
        Shape::ListPicked(by) => {
            let picks = match &arguments[1] {
                LogicalType::Null => true,
                LogicalType::List(inner) => match by {
                    Fixed::Boolean => matches!(**inner, LogicalType::Boolean | LogicalType::Null),
                    _ => inner.is_integer() || **inner == LogicalType::Null,
                },
                _ => false,
            };
            let Some(element) = element_of_list(&arguments[0]).filter(|_| picks) else {
                return Err(no_match(entry.name, arguments));
            };
            listed_or_null(&arguments[0], element, vec![LogicalType::list(by.ty())])
        }
        Shape::Flattened => {
            let element = match &arguments[0] {
                LogicalType::Null => None,
                LogicalType::List(inner) | LogicalType::Array(inner, _) => match &**inner {
                    LogicalType::Null => Some(LogicalType::Null),
                    LogicalType::List(element) | LogicalType::Array(element, _) => {
                        Some((**element).clone())
                    }
                    _ => return Err(no_match(entry.name, arguments)),
                },
                _ => return Err(no_match(entry.name, arguments)),
            };
            match element {
                None => (vec![LogicalType::Null], LogicalType::Null),
                Some(element) => {
                    let list = LogicalType::list(element.clone());
                    (vec![LogicalType::list(list.clone())], list)
                }
            }
        }
        Shape::Resized => {
            let Some(element) = element_of_list(&arguments[0]) else {
                return Err(no_match(entry.name, arguments));
            };
            let mut rest = vec![LogicalType::UBigInt];
            if arguments.len() == 3 {
                rest.push(match element {
                    LogicalType::Null => arguments[2].clone(),
                    ref element => element.clone(),
                });
            }
            listed_or_null(&arguments[0], element, rest)
        }
        Shape::Sorted => {
            let spelled = arguments[1..]
                .iter()
                .all(|ty| matches!(ty, LogicalType::Varchar | LogicalType::Null));
            let Some(element) = element_of_list(&arguments[0]).filter(|_| spelled) else {
                return Err(no_match(entry.name, arguments));
            };
            listed_or_null(&arguments[0], element, arguments[1..].to_vec())
        }
        Shape::Graded => {
            let spelled = arguments[1..]
                .iter()
                .all(|ty| matches!(ty, LogicalType::Varchar | LogicalType::Null));
            let Some(element) = element_of_list(&arguments[0]).filter(|_| spelled) else {
                return Err(no_match(entry.name, arguments));
            };
            let (cast_to, returns) =
                listed_or_null(&arguments[0], element, arguments[1..].to_vec());
            let returns = match returns {
                LogicalType::Null => LogicalType::Null,
                _ => LogicalType::list(LogicalType::BigInt),
            };
            (cast_to, returns)
        }
    };
    Ok(Signature { arguments: cast_to, returns })
}
impl Definition {
    pub fn counts(&self) -> Vec<usize> {
        match self.arity {
            Arity::Exactly(n) => vec![n],
            Arity::Between(a, Some(b)) => (a..=b).collect(),
            Arity::Between(0, None) => vec![0, 1],
            Arity::Between(a, None) => vec![a],
            Arity::OneOf(ns) => ns.to_vec(),
        }
    }
    pub fn open(&self) -> bool {
        matches!(self.arity, Arity::Between(_, None))
    }
    pub fn computes_variant(&self) -> bool {
        matches!(self.shape, Shape::Exact(..) | Shape::Counted | Shape::Extracted)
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
            Self::Exact(from, to) => (all(from.name()), to.name()),
            Self::LeadingFixedTo(taken, first, to) => {
                (leading(taken, first.name(), ANY), to.name())
            }
            // A subscript takes a string or a list and a whole number, and the whole number is not
            // cast to one, which is why it is spelled out rather than left as `ANY`.
            Self::Extracted => (leading(1, SAME, "BIGINT"), ANY),
            Self::Sliced => (leading(1, SAME, "BIGINT"), SAME),
            // The value, then a row count, then another value of the first one's type. The third
            // one is `ANY` and not the spelling of the first, which is the pin's row for `lag` and
            // is where the declaration stops being the rule: the binder casts the default to the
            // column's type whatever the table says here.
            Self::Listed => (all(SAME), if count == 0 { NULL_LIST } else { SAME_LIST }),
            // The pin's one row, whose length is not in the name any more than a width is.
            Self::Arrayed => (all(ANY), "ARRAY"),
            // The string reading's row, which is the one the pin lists first for this name. The list
            // reading gets no row of its own because an entry here is a name and an argument count,
            // and this name at two arguments is already spoken for.
            Self::Concatenated => (all(Fixed::Varchar.name()), Fixed::Varchar.name()),
            // The pin's row, which is one variadic overload over lists of anything. The element type
            // is not `T` because the arguments do not have to agree on it, they promote to it.
            Self::ListConcatenated => (all(ANY_LIST), ANY_LIST),
            // The string row, which is the one the pin lists first for `length`. The list row is
            // the same name at the same count and an entry here has only one row per count.
            Self::Counted => (all(Fixed::Varchar.name()), Fixed::BigInt.name()),
            // Both of the pin's rows, the list alone and the list with a dimension.
            Self::ListCounted => (leading(1, ANY_LIST, "BIGINT"), Fixed::BigInt.name()),
            // No arguments, so `all` is empty whatever it is handed and only the result is named.
            Self::ListSearched(to) => (leading(1, SAME_LIST, SAME), to.name()),
            Self::ListsMet(to) => (all(SAME_LIST), to.map_or(SAME_LIST, Fixed::name)),
            Self::ListKept => (all(SAME_LIST), SAME_LIST),
            Self::ListTo(to) => (all(ANY_LIST), to.name()),
            Self::ListPicked(by) => {
                let picks = match by {
                    Fixed::Boolean => "BOOLEAN[]",
                    _ => "BIGINT[]",
                };
                (leading(1, SAME_LIST, picks), SAME_LIST)
            }
            Self::Flattened => (all("T[][]"), SAME_LIST),
            Self::Folded => (all(SAME_LIST), SAME),
            Self::ArrayFolded => (all("T[ANY]"), SAME),
            Self::Crossed => (all("T[3]"), "T[3]"),
            Self::Resized => (leading(1, ANY_LIST, ANY), ANY_LIST),
            Self::Sorted => (leading(1, ANY_LIST, Fixed::Varchar.name()), ANY_LIST),
            Self::Graded => (leading(1, ANY_LIST, Fixed::Varchar.name()), ANY_LIST),
        }
    }
}

impl Fixed {
    pub fn ty(self) -> LogicalType {
        match self {
            Self::Boolean => LogicalType::Boolean,
            Self::Integer => LogicalType::Integer,
            Self::UInteger => LogicalType::UInteger,
            Self::BigInt => LogicalType::BigInt,
            Self::UBigInt => LogicalType::UBigInt,
            Self::HugeInt => LogicalType::HugeInt,
            Self::Double => LogicalType::Double,
            Self::Varchar => LogicalType::Varchar,
            Self::TimeTz => LogicalType::TimeTz,
            Self::Type => LogicalType::Type,
            Self::VarcharList => LogicalType::list(LogicalType::Varchar),
            Self::Blob => LogicalType::Blob,
            Self::Variant => LogicalType::Variant,
        }
    }
}
