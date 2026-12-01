//! Compatibility dispatch for nested functions and legacy scalar callers.
//!
//! Text, temporal, JSON and numeric implementations live in the scalar family. These directed
//! adapters retain the original vector forms while remaining families migrate through R08–R11.
//! The name-based facade is removed in R19.

use brew_common::{Error, LogicalType, Result, Value};
use brew_functions_scalar::temporal::{
    count_of, date_of, made_date, made_interval, made_timestamp, shift_of, stamp_seconds,
    stamp_seconds_of,
};
use brew_vector::{Data, Form, NO_ROW, Validity, Vector, picked};

use crate::aggregate::{Accumulator, divide_mean, exactly};
use crate::cast;
use crate::compare::{self, Comparison};
use crate::datetime;
use crate::fallback::{self, Kernel};
use crate::folds;
use crate::hash;
use crate::histogram;
use crate::lists;
use crate::maps;
use crate::prepare::{Hoisted, Recipe};
use crate::regexp;
use crate::shape::{identity, nulls_of};
use crate::split;
use crate::structs;
use crate::subscript;
use crate::text;
pub(crate) use brew_functions_common::batch::{finish, over_valid};
use brew_functions_scalar::compat as numeric;
use brew_functions_scalar::string::{
    Text, concat_of, cut_of, end_of, like_of, read_text, substring_of, text_of,
};
pub use numeric::{PG_FLOAT_ADD, PG_FLOAT_DIVIDE, PG_FLOAT_MULTIPLY, PG_FLOAT_SUBTRACT};

// How the call being evaluated is written, for the one error that quotes it.
//
// DuckDB's division by zero message names the expression rather than the numbers in it, and the
// expression it names is the bound one, so `a // 0` over a column says `a` and a decimal literal
// says the digits the cast gave it. A kernel has the numbers and not the expression, so the caller
// that has the plan hands this down.
//
// It is a closure rather than a string because it is wanted only on the row that fails. Rendering
// an expression once a chunk to carry it into an error that almost never happens is a cost every
// chunk pays for a message nobody reads. `None` is a caller with no expression to name, which
// quotes the two values instead.
pub use brew_functions_scalar::Written;

// Calls a scalar function on a batch.
//
// `returns` is the type the binder resolved the call to, and it is passed in rather than derived
// because deriving it would mean consulting the signature table from inside a kernel, and the
// signature table lives seven ranks above this crate.
//
// # Errors
//
// If the arguments are not all the same length, if the function is not one of the ones written
// here, or if the call fails at some row.
pub fn call<V: AsRef<Vector>>(
    name: &str,
    args: &[V],
    returns: &LogicalType,
    written: Written<'_>,
) -> Result<Vector> {
    run(name, &Hoisted::Nothing, args, returns, written)
}

// Calls a scalar function on a batch, with the per query work already done.
//
// The same function as [`call`] and the same answer. What the recipe saves is everything the call
// would otherwise decide on every chunk from arguments that were literals in the query, which for
// a regular expression is compiling it. See [`crate::prepare`].
//
// # Errors
//
// The same ones [`call`] reports, on the same inputs. A recipe never moves an error earlier.
pub fn call_prepared<V: AsRef<Vector>>(
    recipe: &Recipe,
    args: &[V],
    returns: &LogicalType,
    written: Written<'_>,
) -> Result<Vector> {
    run(recipe.name(), recipe.hoisted(), args, returns, written)
}

// The body both entry points share.
fn run<V: AsRef<Vector>>(
    name: &str,
    hoisted: &Hoisted,
    args: &[V],
    returns: &LogicalType,
    written: Written<'_>,
) -> Result<Vector> {
    let rows = args.first().map_or(0, |arg| arg.as_ref().len());
    for (at, arg) in args.iter().enumerate() {
        if arg.as_ref().len() != rows {
            return Err(Error::internal(format!(
                "argument {at} of {name} is {} rows and argument 0 is {rows}",
                arg.as_ref().len()
            )));
        }
    }

    // A batch of no rows has the same answer whichever function this is and whichever form the
    // arguments came in, so there is nothing here to dispatch on. This is the same empty vector the
    // row at a time path at the end builds out of no values, and it used to be built there: an
    // empty batch fell past every path below and was recorded as a call that reached the row at a
    // time path, which is what `scalar constant against constant 1248` in the TPC-H fallback ledger
    // was. It was q19 evaluating `-` and `*` over an empty batch six hundred and twenty four times
    // each, with no row read at all.
    if rows == 0 {
        return Vector::from_values(returns.clone(), &[]);
    }

    if let ("__brew_pg_output", [value, settings @ ..]) = (name, args) {
        let settings: Vec<Value> = settings
            .iter()
            .map(|setting| setting.as_ref().try_value_at(0))
            .collect::<Result<_>>()?;
        return cast::postgres_output(value.as_ref(), &settings);
    }
    if let Some(answer) = crate::json::build_vectors(name, args, None) {
        return answer;
    }
    if name == "strftime" {
        let refs: Vec<&Vector> = args.iter().map(AsRef::as_ref).collect();
        if let Some(vector) = crate::strftime::vectorized(&refs, rows)? {
            return Ok(vector);
        }
    }
    if matches!(name, "date_diff" | "datediff" | "date_sub" | "datesub") {
        let refs: Vec<&Vector> = args.iter().map(AsRef::as_ref).collect();
        if let Some(vector) = crate::datediff::vectorized(name, &refs, returns, rows)? {
            return Ok(vector);
        }
    }
    if let Some(vector) = crate::path::vectorized(name, args, rows)? {
        return Ok(vector);
    }
    if matches!(name, "strptime" | "try_strptime") {
        let refs: Vec<&Vector> = args.iter().map(AsRef::as_ref).collect();
        let strict = name == "strptime";
        if let Some(vector) = crate::strptime::vectorized(&refs, returns, strict, rows)? {
            return Ok(vector);
        }
    }
    // The one call whose answer is how its argument is stored rather than what it says, so it is
    // answered off the vector before anything reads a value out of it as a string.
    if let ("enum_code", [only]) = (name, args) {
        return only.as_ref().enum_codes();
    }

    // Every argument constant is one call rather than 1024 of them. This is `3 * 4` surviving
    // constant folding, and it is also every correlated scalar the optimizer has already evaluated.
    if !args.is_empty() && args.iter().all(|arg| arg.as_ref().form() == Form::Constant) {
        let row: Vec<Value> =
            args.iter().map(|arg| arg.as_ref().try_value_at(0)).collect::<Result<_>>()?;
        return Ok(Vector::constant(
            returns.clone(),
            call_values(name, &row, returns, written)?,
            rows,
        ));
    }

    if let Some(vector) = specialized(name, hoisted, args, returns, rows, written)? {
        return Ok(vector);
    }

    // A unary function reports its one form on both sides of the table, because a column for the
    // argument that is not there would be a column of zeros in every row of the report.
    let left = args.first().map_or(Form::Flat, |arg| arg.as_ref().form());
    fallback::record(Kernel::Scalar, left, args.get(1).map_or(left, |arg| arg.as_ref().form()));

    let mut row = Vec::with_capacity(args.len());
    let mut values = Vec::with_capacity(rows);
    // row at a time: the path recorded above, which is every function that has no vectorized form
    // yet, and counts itself so which functions those are shows up in the report.
    for index in 0..rows {
        row.clear();
        for arg in args {
            row.push(arg.as_ref().try_value_at(index)?);
        }
        values.push(call_values(name, &row, returns, written)?);
    }
    Vector::from_values(returns.clone(), &values)
}

// The result for a call this file has a loop for, or `None` to say it has not.
fn specialized<V: AsRef<Vector>>(
    name: &str,
    hoisted: &Hoisted,
    args: &[V],
    returns: &LogicalType,
    rows: usize,
    written: Written<'_>,
) -> Result<Option<Vector>> {
    if regexp::is_regexp(name) {
        return regexp::vectorized(name, hoisted.regexp(), args, returns, rows);
    }
    if crate::pgregexp::is_pg_regexp(name) {
        return crate::pgregexp::vectorized(name, hoisted.pg_regexp(), args, returns, rows);
    }
    if matches!(name, "substring" | "substr") {
        return substring_of(args, returns, rows);
    }
    if name == text::PG_SUBSTR {
        return cut_of(args, returns, rows, true);
    }
    if matches!(name, "left" | "right") {
        return end_of(name, args, returns, rows);
    }
    if name == "coalesce" {
        return coalesced(args, returns, rows);
    }
    if let Some(vector) = folds::vectorized(name, args, returns, rows)? {
        return Ok(Some(vector));
    }
    if let Some(vector) = lists::vectorized(name, args, returns, rows)? {
        return Ok(Some(vector));
    }
    if let Some(vector) = structs::vectorized(name, args, returns)? {
        return Ok(Some(vector));
    }
    if let Some(vector) = numeric::specialized(name, args, returns, rows, written)? {
        return Ok(Some(vector));
    }
    match args {
        [only] => unary(name, only.as_ref(), returns, rows),
        [left, right] => {
            binary(name, hoisted, left.as_ref(), right.as_ref(), returns, rows, written)
        }
        _ => Ok(None),
    }
}

// What a recipe can lift out of a call to `name`, given the arguments that were literals.
//
// `None` says there was nothing to lift, which covers three cases that behave the same: the
// function has no prepare step, the argument that would drive it is not a literal, and the literal
// is one that does not compile. The third is the one worth stating, because it is what keeps a
// recipe from moving an error to a place the query did not put it.

// A one argument call, for the functions with a loop.
//
// The argument is read through an index mapping rather than out of a slice, for the reason given on
// `by_form!`: a string column out of Parquet is dictionary encoded, and asking for `Vector::data`
// here meant every one of these functions fell out of its loop and took the row at a time path on
// the only files anybody runs. That was the second half of #288, and on the ClickBench file it is
// `length`, `strlen` and the `lower` in front of a `LIKE`.
//
// A column read out of a native table is a third shape: its bytes are in the file, so there is no
// run of them to index into and `Vector::data` answers `None` whether it is asked of the vector or
// of a dictionary's values. Every string function here used to decline on that and fall to the row
// at a time path, which reads the same value and then pays for a `Value` and the boxed string
// inside it as well. They go through [`Text`] now, which reads it either way.
fn unary(name: &str, arg: &Vector, returns: &LogicalType, rows: usize) -> Result<Option<Vector>> {
    let base = nulls_of(arg);
    match arg.form() {
        Form::Flat => {
            let Some(data) = arg.data() else {
                return Ok(None);
            };
            one_of(name, data, identity, base, rows, returns, arg)
        }
        // Text held as views into an arena, or read out of a file. Neither keeps a `Data` to index
        // into, so the vector is asked for the row and finds the bytes whichever way it holds them.
        Form::StringView => read_text(name, arg, base, rows, returns),
        Form::Dictionary | Form::Rle => {
            let Some((codes, values)) = arg.positions() else {
                return Ok(None);
            };
            if codes.len() < rows {
                return Ok(None);
            }
            match values.data() {
                // Every code is inside the dictionary because `Vector::dictionary` checks that on
                // the way in, so the gather needs no bound of its own.
                Some(data) => {
                    one_of(name, data, move |index| codes[index] as usize, base, rows, returns, arg)
                }
                // A dictionary whose values are read out of a file, which is what every string
                // column of a native table is. Following the code here would mean reading the
                // dictionary's row rather than the vector's, so the vector is asked for the row
                // instead and does the lookup on the way.
                None => read_text(name, arg, base, rows, returns),
            }
        }
        // There is no constant arm, and there is no point in one. A function whose every argument is
        // constant is answered by `call` in a single row before it reaches here, and a one argument
        // function has only the one argument to be constant. A sequence is a run of integers and
        // none of these is worth a loop over one of those, `abs` being the closest and nobody
        // writing it.
        _ => Ok(None),
    }
}

// Which one argument function this is, once the argument's form has been turned into a mapping.
fn one_of<A: Fn(usize) -> usize>(
    name: &str,
    data: &Data,
    at: A,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
    arg: &Vector,
) -> Result<Option<Vector>> {
    match name {
        "not" => not_of(data, at, base, rows, returns),
        "length" | "strlen" | "lower" | "upper" | "nfc_normalize" | "strip_accents" => match data {
            Data::Varlen(column) => text_of(name, &Text::Held { column, at }, base, rows, returns),
            _ => Ok(None),
        },
        "make_date" => made_date(data, at, base, rows, returns),
        "epoch_ms" if *returns == LogicalType::Timestamp => {
            made_timestamp(data, at, base, rows, returns)
        }
        name if datetime::is_interval(name) => made_interval(name, data, at, base, rows, returns),
        _ => numeric::unary_data(name, data, at, base, rows, returns, arg),
    }
}

// Where a one argument string function reads its argument.
//
// A string column that lives in a buffer is a run of bytes and an index into it, and a string
// column that lives in a file is neither. `Vector::data` answers `None` for the second one, because
// the bytes are in the file and the only way to a value is to ask the vector to read it, and every
// string function here used to give up the moment it saw that. That is the form every column of a
// native table arrives in, so all of them fell to the row at a time path, which does the same read
// and then pays for a `Value` and the boxed string inside it on top of it. Measured on `Referer`
// under `WHERE Referer <> ''`, which is eighty one million rows, `COUNT(LOWER(Referer))` took 1.98
// seconds against 1.11 for `COUNT(LENGTH(Referer))`, and the only difference between the two was
// that `length` had a special case written for this shape and `lower` did not. This is that special
// case, written once for the shape rather than again for each function.
// The string functions, over a vector that reads its own values.

// Which one argument string function this is, once its argument has been turned into a source.

// `coalesce` over columns, as one pick per row of the first argument that is not null there.
//
// TPC-H q13 counts each customer's orders under a left join and reads the count through
// `coalesce(count, 0)`, which on the row at a time path built a `Value` for both arguments of all
// 150 thousand customers and a vector back out of them. The pick is a copy of one value a row.
//
// An argument that is never null answers every row that gets to it, so nothing after it is read,
// and when that is the first one it is the answer as it stands. A null constant answers no row and
// is left out. `None` for arguments of another type than the answer, which the signature casts
// away, and for a form the pick does not copy, which goes the row at a time way.
fn coalesced<V: AsRef<Vector>>(
    args: &[V],
    returns: &LogicalType,
    rows: usize,
) -> Result<Option<Vector>> {
    let args: Vec<&Vector> = args.iter().map(AsRef::as_ref).collect();
    if args.iter().any(|arg| arg.logical_type() != returns) {
        return Ok(None);
    }
    let upto = args.iter().position(|arg| arg.never_null()).map_or(args.len(), |at| at + 1);
    let args = &args[..upto];
    if let [only] = args {
        return Ok(Some((*only).clone()));
    }
    if let [column, fallback] = args
        && let Some(value) = fallback.constant_value().filter(|value| !value.is_null())
        && let Some(filled) = filled(column, value, returns, rows)?
    {
        return Ok(Some(filled));
    }
    // A constant is one row that every row picks, and anything the pick cannot read is flattened
    // into a run it can.
    let mut held = Vec::with_capacity(args.len());
    let mut once = Vec::with_capacity(args.len());
    for arg in args {
        match (arg.form(), arg.constant_value()) {
            (_, Some(Value::Null)) => continue,
            (_, Some(value)) => {
                held.push(Vector::from_values(returns.clone(), std::slice::from_ref(value))?);
                once.push(true);
            }
            (Form::Flat | Form::Dictionary, None) => {
                held.push((*arg).clone());
                once.push(false);
            }
            _ => {
                // flatten: a run or a gather has no layout the pick indexes, and the copy out of
                // it is one of the copies the pick was going to make anyway.
                held.push(arg.flatten()?);
                once.push(false);
            }
        }
    }
    let picks: Vec<(u32, u32)> = (0..rows)
        .map(|row| {
            held.iter()
                .zip(&once)
                .position(|(source, &once)| !source.is_null_at(if once { 0 } else { row }))
                // Under the argument count, and a row under the batch's length, both far under a
                // `u32`.
                .map_or((NO_ROW, 0), |at| (at as u32, if once[at] { 0 } else { row as u32 }))
        })
        .collect();
    let sources: Vec<&Vector> = held.iter().collect();
    picked(returns, &sources, &picks)
}

// `coalesce(column, constant)` over a column of fixed width values, as the column's values with
// the constant written over its nulls.
//
// That is the shape nearly every `coalesce` has, a default for a value that may be missing, and
// q13's `coalesce(count, 0)` over the 150 thousand customers of a left join is one. The pick above
// asks each row which argument it reads and then copies one value at a time, 27 million
// instructions a run on q13. Here the values are copied whole and the mask is walked a word at a
// time, so a row costs nothing unless it is null, and the answer has no nulls left to carry.
//
// `None` for a column of another form than flat or a gather, for a value that is not fixed width,
// and for a constant that does not lay out as one, which all go the way of the pick.
fn filled(
    column: &Vector,
    value: &Value,
    returns: &LogicalType,
    rows: usize,
) -> Result<Option<Vector>> {
    if column.len() != rows || !matches!(column.form(), Form::Flat | Form::Gathered) {
        return Ok(None);
    }
    // flatten: a gather is copied out once so the fill can write over whole values, which is the
    // copy the pick was going to make a value at a time.
    let column = column.flatten()?;
    let one = Vector::from_values(returns.clone(), std::slice::from_ref(value))?;
    let words: &[u64] = match column.validity() {
        Validity::AllValid => return Ok(Some(column)),
        Validity::AllInvalid => &[],
        Validity::Mask(mask) => mask.words(),
    };
    macro_rules! fill {
        ($($variant:ident),*) => {
            match (column.data(), one.data()) {
                $((Some(Data::$variant(values)), Some(Data::$variant(one)))
                    if values.len() >= rows && !one.is_empty() =>
                {
                    Data::$variant(written_over(&values[..rows], words, one[0]).into())
                })*
                _ => return Ok(None),
            }
        };
    }
    let data = fill!(
        Bool, Int8, Int16, Int32, Int64, Int128, UInt8, UInt16, UInt32, UInt64, UInt128, Float32,
        Float64
    );
    Ok(Some(Vector::flat(returns.clone(), data)?.with_validity(Validity::AllValid)))
}

// `values` with `one` in every row whose bit in `words` is clear, a row past the last word being a
// clear bit, which is how a mask reads one.
fn written_over<T: Copy>(values: &[T], words: &[u64], one: T) -> Vec<T> {
    let mut out = values.to_vec();
    for (at, &word) in words.iter().enumerate() {
        let mut nulls = !word;
        while nulls != 0 {
            let row = at * 64 + nulls.trailing_zeros() as usize;
            let Some(slot) = out.get_mut(row) else { break };
            *slot = one;
            nulls &= nulls - 1;
        }
    }
    out.iter_mut().skip(words.len() * 64).for_each(|slot| *slot = one);
    out
}

// `substring` over a column, with a start and a length that are the same on every row.
//
// TPC-H q22 is `substring(c_phone, 1, 2)` over every customer, and the planner expands the `IN`
// list around it into seven comparisons that each evaluate it again. On the row at a time path
// each of those built a `Value`, a `Vec<char>` and a new string for every row, which was about 220
// nanoseconds a row. A start or a length that differs from row to row still goes that way, and so
// does a null one, because the answer is then null everywhere and the row at a time path says so.

// [`substring_of`] with the rule of the pin, or with the rule of [`text::PG_SUBSTR`] when
// `postgres` is set.

// `left` and `right` over a column, with a count that is the same on every row, as the
// `substring` each of them is.
//
// `left(text, count)` is `substring(text, 1, count)` and `right(text, count)` is
// `substring(text, -count)`, so both go through the loop [`substring_of`] has. On the row at a time
// path each row built a `Value`, a `Vec<char>` and a new string, and `count(DISTINCT left(Referer,
// 12))` over the ten million row ClickBench file spent 19 seconds there. A negative count keeps all
// but that many characters, which is no fixed window, and a `right` of zero keeps nothing where
// `substring(text, 0)` keeps everything, so those two stay on the row at a time path, as does a
// null count.

// The loop `substring_of` runs once it knows where the text is.

// `make_date(days)`, which is the identity on the bytes.
//
// A date is days since the epoch in an `i32` and so is the argument, so the whole function is the
// logical type changing and the run of values staying exactly as it was. It is here rather than
// left to the row at a time path because the ClickBench entry wraps a hundred million row column in
// it, and a copy is the difference between that costing one pass over a run of integers and costing
// a hundred million boxed values.

// `epoch_ms(milliseconds)`, which is one multiply per row.

// `to_seconds(count)` and the other twelve interval constructors, over a run of counts.
//
// The benchmark view turns every stored `EventTime` into a timestamp through `to_seconds`, and on
// the row at a time path that cost six times what DuckDB spends on it, most of it in making a
// `Value` of each count and each interval. The arithmetic is [`datetime::Unit::count`], the same
// one that path calls, so the answers and the errors are the ones it gives.

// The intervals `make` gives for every row that is not null.

// Milliseconds since the epoch as microseconds since the epoch.
//
// The overflow is upstream's sentence, which names the two units rather than the function, because
// upstream reads the argument as a millisecond timestamp and then converts it.

// `NOT`, which is one pass over a run of bytes.
fn not_of<A: Fn(usize) -> usize>(
    data: &Data,
    at: A,
    base: Validity,
    rows: usize,
    returns: &LogicalType,
) -> Result<Option<Vector>> {
    let Data::Bool(held) = data else {
        return Ok(None);
    };
    let mut out = vec![false; rows];
    let validity = over_valid(rows, base, |index| {
        out[index] = !held[at(index)];
        Ok(())
    })?;
    finish(returns, Data::Bool(out.into()), validity)
}

// `length`, which counts characters rather than bytes.

// `strlen`, which counts bytes where `length` counts characters.
//
// The two differ on anything outside ASCII. `strlen('héllo')` is 6 and `length('héllo')` is 5,
// which is why this is a function of its own upstream rather than another name for `length`.
// ClickBench queries 28 and 29 are `AVG(STRLEN(URL))` and `AVG(STRLEN(Referer))` over a hundred
// million rows, so it gets the vectorized path for the same reason `length` has one.

// `lower` and `upper`.

// `nfc_normalize` and `strip_accents`.

// Builds a string column where every row gets a push, including the null ones.
//
// A string column is append only and has no way to write row 7 without having written rows 0
// through 6, so this is the shape a string producing kernel has to take rather than the shape
// [`over_valid`] takes. A null pushes the empty string, which is what `Vector::from_values` writes
// under a null and is therefore what keeps a specialized result equal to the oracle's.

// [`each_string`], for a body that reads its values out of storage and can fail doing it.
//
// # Errors
//
// Whatever `body` raises, at the first row that raises it.

// [`try_each_string`] for a vector whose text is read out of storage, read in one visit.
//
// Read a row at a time through [`Text::get`], a stored dictionary decodes the block each row lands
// in and keeps it for as long as the table is open, so a scan of `lower` over a whole column ended
// up holding the column decoded. [`Vector::try_visit_text`] hands the whole vector to the source
// instead, which reads each block once for the call and decides for itself what to keep. The rows
// come back in the source's order rather than in row order, so `each` writes each answer into one
// buffer for the vector and the column is built from that in row order afterwards.
//
// `each` is handed the value as text, empty where it is not valid UTF-8 the way [`Text::get`]
// makes it, and appends its answer to the buffer. `None` is a vector the source cannot take whole,
// which the caller reads a row at a time as before.
//
// # Errors
//
// Whatever reading the text out of storage raises.

// [`visited_strings`] for a body that works on bytes, and whose answer is text wherever its input
// was, which a value read out of a string column already is.

// A two argument call, for the functions with a loop.
fn binary(
    name: &str,
    hoisted: &Hoisted,
    left: &Vector,
    right: &Vector,
    returns: &LogicalType,
    rows: usize,
    _written: Written<'_>,
) -> Result<Option<Vector>> {
    // Nested rather than a let chain, because the minimum supported Rust version is 1.85 and let
    // chains landed in 1.88.
    if matches!(name, "+" | "-") {
        if let Some(moved) = shift_of(name == "-", left, right, returns)? {
            return Ok(Some(moved));
        }
        if let Some(moved) = count_of(name == "-", left, right, returns)? {
            return Ok(Some(moved));
        }
    }
    if name == "__brew_stamp_seconds" {
        return stamp_seconds_of(left, right, returns);
    }
    if name == "__brew_mean" {
        return mean_of(left, right, returns, rows);
    }
    match name {
        "||" => concat_of(left, right, returns),
        "~~" | "!~~" | "~~*" | "!~~*" => like_of(name, hoisted.like(), left, right, returns, rows),
        "date_part" | "date_trunc" => date_of(name, left, right, returns, rows),
        _ => Ok(None),
    }
}

// The number of rows an end of a limit asks for, as a `BIGINT`, or a null. See
// [`cast::bound_rows`].
pub const LIMIT_ROWS: &str = "__brew_limit_rows";
// See [`LIMIT_ROWS`].
pub const OFFSET_ROWS: &str = "__brew_offset_rows";

// A timestamp with an interval added to it or taken off it, over runs of both.
//
// This is the other half of the benchmark view's `EventTime`, the epoch plus the interval
// `to_seconds` made, and it is [`datetime::shifted_stamp`] on each row, which is what the row at a
// time path reaches through `datetime::shift`. A date or a time on the moving side is left to that
// path, since neither comes back as the type it went in as.

// `stamp + to_seconds(CAST(count AS DOUBLE))` with a whole count, which the prepared expression
// writes as one call to `__brew_stamp_seconds` so the doubles and the intervals in between are
// never built.
//
// The benchmark view's `EventTime` is this, and on ClickBench 43 the cast, the interval and the
// shift were three passes and three vectors for every row the filter kept. A count of seconds
// under 2^53 microseconds is exact as a double and exact once multiplied, so it is the integer
// product. Anything larger takes the double the way the three calls would have.

// [`stamp_seconds`] over runs of timestamps and counts.

// `__brew_mean(total, count)`, an average put back together from a `sum` and a `count` of the same
// argument.
//
// The optimizer writes `avg(x)` this way when the same aggregate already adds `x` up, so that the
// column is added up once rather than twice. The answer is null where the total is, which is where
// the count is zero, and otherwise the division [`divide_mean`] does for `avg` itself, so the two
// agree to the bit. `None` for a side in a form other than flat, which the value path answers.
fn mean_of(
    total: &Vector,
    count: &Vector,
    returns: &LogicalType,
    rows: usize,
) -> Result<Option<Vector>> {
    let Some(scale) = mean_scale(total.logical_type()) else { return Ok(None) };
    let (Some(Data::Int128(totals)), Some(Data::Int64(counts))) = (total.data(), count.data())
    else {
        return Ok(None);
    };
    if returns != &LogicalType::Double || totals.len() < rows || counts.len() < rows {
        return Ok(None);
    }
    let (total_nulls, count_nulls) = (nulls_of(total), nulls_of(count));
    let mut valid = vec![true; rows];
    let mut answers = Vec::with_capacity(rows);
    for row in 0..rows {
        let seen = counts[row];
        if seen > 0 && total_nulls.is_valid(row) && count_nulls.is_valid(row) {
            answers.push(divide_mean(exactly(totals[row]), seen, scale));
        } else {
            valid[row] = false;
            answers.push(0.0);
        }
    }
    finish(returns, Data::Float64(answers.into()), Validity::from_run(&valid))
}

// Where the point goes in a total `__brew_mean` divides, or `None` for a type it does not take.
fn mean_scale(ty: &LogicalType) -> Option<u8> {
    match ty {
        LogicalType::HugeInt => Some(0),
        LogicalType::Decimal { scale, .. } => Some(*scale),
        _ => None,
    }
}

// The unscaled total in one value of a `sum`, or `None` for a null.
fn mean_total(value: &Value) -> Option<i128> {
    match *value {
        Value::HugeInt(total) => Some(total),
        Value::Decimal { unscaled, .. } => Some(unscaled),
        _ => None,
    }
}

// An integer side opened into flat values when it is in a form [`by_form!`] has no arm for, which
// is a packed column or a dictionary over one, and `None` when it can be read where it lies.
//
// The seconds under the benchmark view's `EventTime` come out of a scan packed about one batch in
// twelve, and ClickBench q19 sent those four hundred batches through the row at a time path.

// [`stamp_seconds`] at every row as one pass with no branch in it, or `false` when some row is one
// it would answer another way, which is an infinity, a count too large to be exact or a sum out of
// range. Those rows are rare enough that the run is then done again the careful way.
//
// The careful loop asks three questions of every row and can stop at each, so it never became
// vector code, and on ClickBench q19 over Parquet it was a twentieth of the query.

// The loop under [`stamp_seconds_of`], once each side's form has been turned into a mapping.

// A date with a count of days added to it or taken off it, over runs of both.
//
// The benchmark view's `EventDate` is the epoch plus the stored day count, and this is
// [`datetime::counted`] on each row, which is what the row at a time path reaches. ClickBench q41
// hands the answer's seventy five thousand rows to that path one `Value` at a time without it.
// A count can only be taken off a date and not the other way round, the same as the signature.

// The loop under [`count_of`], once each side's form has been turned into a mapping.

// The loop under [`shift_of`], once each side's form has been turned into a mapping.

// Each timestamp moved by the interval beside it, with the timestamps and the intervals each
// read through their own mapping.

// `||`, where both sides are already strings.

// The `||` loop itself, once per form pairing.

// The four `LIKE` spellings, against a pattern that is the same on every row.
//
// A pattern that varies per row is possible in SQL and is vanishingly rare, and it falls through
// to the row at a time path where it is counted. Everything that matters is a literal.
//
// The text is read through an index mapping and not straight out of a slice, for the reason given
// on `by_form!`: a dictionary encoded column is the normal shape of a string column read out of
// Parquet, and every string column in the published ClickBench file is one. Asking for a flat
// vector here meant the real file never reached this loop at all. That was #288, and it cost six
// times the whole predicate.

// A `LIKE` whose pattern has been looked at, which is everything about the call bar the text.
//
// This is what [`crate::prepare`] lifts out of the per chunk path. It is small, and what it saves
// per chunk is the walk over the spelling, the four allocations the walk can make and, for the
// case folding spellings, a `to_lowercase` of the pattern.
pub fn needs_rows(name: &str) -> bool {
    crate::draws(name)
        || (name.starts_with(crate::pgproc::PREFIX) && !crate::pgproc::volatile(name))
}

// `rows` answers for one call of `name` with no argument, which [`needs_rows`] said yes to.
//
// # Errors
//
// If the call fails.
pub fn call_rows(name: &str, returns: &LogicalType, rows: usize) -> Result<Vector> {
    if crate::draws(name) {
        return Err(Error::internal(format!(
            "{name} requires an explicitly bound connection source"
        )));
    }
    let value = call_values(name, &[], returns, None)?;
    Ok(Vector::constant(returns.clone(), value, rows))
}

// Calls a scalar function on one row.
//
// # Errors
//
// If the function is not one of the ones written here, or if the call fails.
pub fn call_values(
    name: &str,
    args: &[Value],
    returns: &LogicalType,
    written: Written<'_>,
) -> Result<Value> {
    if let Some(value) = crate::pgproc::call(name, args, returns)? {
        return Ok(value);
    }
    if let Some(value) = crate::aggregate::state_call(name, args, returns)? {
        return Ok(value);
    }
    if let Some(value) = crate::json::call(name, args, returns)? {
        return Ok(value);
    }
    if let ("__brew_pg_number", [value]) = (name, args) {
        return cast::postgres_number(value, returns);
    }
    if let ("__brew_pg_output", [value, settings @ ..]) = (name, args) {
        return cast::postgres_output_value(value, settings);
    }
    if name.starts_with("__brew_pg_")
        && let Some(value) = text::postgres(name, args)?
    {
        return Ok(value);
    }
    if let Some(value) = crate::pginput::call(name, args)? {
        return Ok(value);
    }
    if let Some(value) = crate::pgjson::call(name, args)? {
        return Ok(value);
    }
    if let Some(value) = crate::pgjsonbsubs::call(name, args)? {
        return Ok(value);
    }
    if let Some(value) = crate::pgjsonbuild::writer(name, args)? {
        return Ok(value);
    }
    if name == crate::pgjsonbuild::TIME {
        return crate::pgjsonbuild::time(args, brew_common::SessionTimeZone::default());
    }
    if let Some(value) = crate::pgregexp::call(name, args)? {
        return Ok(value);
    }
    if let Some(value) = crate::pgarray::call(name, args, returns)? {
        return Ok(value);
    }
    // The binder folds only the calls that read no `timestamptz`, which read no zone.
    if let Some(value) =
        crate::pgformat::call_value(name, args, brew_common::SessionTimeZone::default())?
    {
        return Ok(value);
    }
    if let Some(value) = crate::variant::call(name, args)? {
        return Ok(value);
    }
    if let (LIMIT_ROWS | OFFSET_ROWS, [value]) = (name, args) {
        return cast::bound_rows(value, if name == LIMIT_ROWS { "LIMIT" } else { "OFFSET" });
    }
    if let ("__brew_stamp_seconds", [stamp, count]) = (name, args) {
        if stamp.is_null() || count.is_null() {
            return Ok(Value::Null);
        }
        let (Value::Timestamp(stamp), Some(count)) = (stamp, count.as_i64()) else {
            return Err(Error::internal(format!(
                "{name} of a {} and a {}",
                stamp.logical_type(),
                count.logical_type()
            )));
        };
        return stamp_seconds(*stamp, count).map(Value::Timestamp);
    }
    if let ("__brew_mean", [total, count]) = (name, args) {
        let (Some(total), Some(scale)) = (mean_total(total), mean_scale(&total.logical_type()))
        else {
            return Ok(Value::Null);
        };
        return Ok(match count.as_i64() {
            Some(seen) if seen > 0 => Value::Double(divide_mean(exactly(total), seen, scale)),
            _ => Value::Null,
        });
    }
    if name == "coalesce" {
        let found = args.iter().find(|value| !value.is_null());
        return Ok(found.cloned().unwrap_or(Value::Null));
    }
    // `greatest` and `least` look past a null argument, so the answer is null only when every
    // argument is.
    if matches!(name, "greatest" | "least") {
        let wanted =
            if name == "greatest" { std::cmp::Ordering::Greater } else { std::cmp::Ordering::Less };
        // An enum is weighed by where its labels were declared rather than by how they are spelled.
        let weigh = |value: &Value, held: &Value| {
            if returns.labels().is_some() {
                compare::order_as(returns, value, held)
            } else {
                compare::extreme_order(value, held)
            }
        };
        let mut best: Option<&Value> = None;
        for value in args.iter().filter(|value| !value.is_null()) {
            best = match best {
                Some(held) if weigh(value, held)? != wanted => Some(held),
                _ => Some(value),
            };
        }
        return Ok(best.cloned().unwrap_or(Value::Null));
    }
    // `list_value` is above the null rule because a null argument is an element of the list rather
    // than an answer for the whole call. `[1, NULL]` is a list of two things on the pin and not null,
    // and the difference between a null list and a list holding a null is the difference this whole
    // family of types exists to keep.
    // A struct holds a null field as a field, and a field of a null struct is null, so both of
    // these answer before the null rule does.
    if let Some(value) = structs::value(name, args, returns)? {
        return Ok(value);
    }
    if name == "list_value" || name == "array_value" {
        let (LogicalType::List(element) | LogicalType::Array(element, _)) = returns else {
            return Err(Error::internal(format!("{name} returning {returns}")));
        };
        return Ok(Value::List { element: (**element).clone(), values: args.to_vec() });
    }
    // `nullif` is above the null rule for the same reason `coalesce` is. It is
    // `CASE WHEN a = b THEN NULL ELSE a END`, and `a = NULL` is null rather than true, so a null on
    // the right hands back the left value instead of blanking it: `nullif(1, NULL)` is 1 upstream.
    if let ("nullif", [left, right]) = (name, args) {
        if compare::compare_values(Comparison::Equal, left, right)?.as_bool() == Some(true) {
            return Ok(Value::Null);
        }
        // The two arguments were cast to the type they promote to so that the comparison happens
        // there, and the answer is the first argument's own type, so it goes back to where it
        // started. Promotion only ever widens, so this cast cannot fail and cannot lose anything.
        return cast::cast_value(left, returns, false);
    }
    // `concat` is the third one above the null rule and the only one of the three that is an
    // ordinary function rather than sugar. It drops a null argument rather than answering null for
    // the whole call, so `concat('a', 1, NULL)` is `a1` upstream, and the arguments reaching here
    // have already been cast to strings by the signature.
    if name == "concat" {
        let mut out = String::new();
        for value in args.iter().filter(|value| !value.is_null()) {
            out.push_str(&value.to_string());
        }
        return Ok(Value::Varchar(out));
    }
    // `concat_ws` passes a null piece by the same way, though a null separator is a null answer.
    if name == "concat_ws" {
        return crate::strings::concat_ws(args);
    }
    // `list_concat` is the fourth one above the null rule and it follows `concat`'s rule rather than
    // the operator's. A null argument is a list with nothing in it here, so `list_concat([1], NULL)`
    // is `[1]` upstream while `[1] || NULL` is null, and the two spellings are not the same function
    // even though they answer the same thing whenever no argument is null.
    if name == "list_concat" {
        let LogicalType::List(element) = returns else {
            return Err(Error::internal(format!("list_concat returning {returns}")));
        };
        // Every argument was cast to the answer's type by the signature, so an element reaching here
        // is already the element type and nothing is cast a second time.
        let mut values = Vec::new();
        let mut seen = false;
        for value in args {
            let Value::List { values: held, .. } = value else {
                continue;
            };
            seen = true;
            values.extend(held.iter().cloned());
        }
        // Every argument was null, which is a null answer and not an empty list. `list_concat(NULL,
        // NULL)` is NULL upstream where `list_concat([], [])` is `[]`.
        if !seen {
            return Ok(Value::Null);
        }
        return Ok(Value::List { element: (**element).clone(), values });
    }
    // `list_position` and `list_resize` are the last two above the null rule. A null needle finds
    // the first null element and a null size is the empty list, and both are answers the pin gives.
    if let Some(answer) = lists::before_nulls(name, args, returns) {
        return answer;
    }
    if let Some(answer) = maps::before_nulls(name, args, returns) {
        return answer;
    }
    // The splits answer a null separator with the whole string, and refuse a null option string.
    if let Some(answer) = split::before_nulls(name, args) {
        return answer;
    }
    // The path functions read a null option as the option not given.
    if let Some(answer) = crate::path::before_nulls(name, args) {
        return answer;
    }
    // A sort key writes a null like any other value.
    match name {
        "create_sort_key" => return crate::sortkey::create(args, returns),
        "index_key" => return crate::sortkey::index_key(args),
        _ => {}
    }
    // `hash` hashes a null like any other value.
    if name == "hash" {
        return Ok(Value::UBigInt(hash::hash_all(args)));
    }
    if args.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    // A zoned time is held in its sort key already, and the key is never negative.
    if let ("timetz_byte_comparable", [Value::TimeTz(key)]) = (name, args) {
        return Ok(Value::UBigInt(key.cast_unsigned()));
    }
    if let ("is_histogram_other_bin", [value]) = (name, args) {
        let other = histogram::other_bin(&value.logical_type());
        return Ok(Value::Boolean(other.as_ref() == Some(value)));
    }
    if let Some(answer) = crate::binning::value(name, args, returns) {
        return answer;
    }
    if let Some(answer) = lists::value(name, args, returns) {
        return answer;
    }
    if let Some(answer) = folds::value(name, args) {
        return answer;
    }
    if let Some(answer) = maps::value(name, args, returns) {
        return answer;
    }
    if let Some(answer) = numeric::value(name, args, returns, written) {
        return answer;
    }
    // `list_aggr` over one list. The binder resolved the aggregate and put its name second, and
    // cast the list to the element type it takes, so this is the accumulator a `GROUP BY` would use
    // with the elements as its rows, and an empty list answers what an empty group does.
    if let ("list_aggr", [Value::List { values, .. }, Value::Varchar(aggregate), extra @ ..]) =
        (name, args)
    {
        let mut accumulator = Accumulator::new(aggregate, returns)?;
        let mut row = Vec::with_capacity(1 + extra.len());
        for value in values {
            row.clear();
            row.push(value.clone());
            row.extend(extra.iter().cloned());
            accumulator.update(&row)?;
        }
        return accumulator.finish();
    }
    if let ("repeat", [held @ Value::List { .. }, count]) = (name, args) {
        return brew_functions_scalar::strings::repeat(held, count, returns);
    }
    if brew_functions_scalar::string::owns(name, args) {
        return brew_functions_scalar::string::value(name, args, returns);
    }
    if brew_functions_scalar::temporal::owns(name, args) {
        return brew_functions_scalar::temporal::value(name, args, returns, written);
    }
    if let Some(value) = brew_functions_scalar::context::value(name, args)? {
        return Ok(value);
    }
    match (name, args) {
        // Two lists joined end to end, which is the reading of this operator the arguments picked.
        // It is below the null rule and the named form is above it, which is the whole of the
        // difference between the two: `[1] || NULL` is null and `list_concat([1], NULL)` is `[1]`.
        ("||", [Value::List { values: left, .. }, Value::List { values: right, .. }]) => {
            let LogicalType::List(element) = returns else {
                return Err(Error::internal(format!("|| returning {returns}")));
            };
            let mut values = left.clone();
            values.extend(right.iter().cloned());
            Ok(Value::List { element: (**element).clone(), values })
        }
        ("not", [only]) => match only.as_bool() {
            Some(held) => Ok(Value::Boolean(!held)),
            None => Err(Error::internal(format!("not of a {}", only.logical_type()))),
        },
        // A list is counted at its top level, and a null element is an element.
        ("length" | "array_length", [Value::List { values, .. }]) => {
            Ok(Value::BigInt(elements(values)))
        }
        ("array_length", [Value::List { values, .. }, dimension]) => {
            // The signature cast the dimension to a BIGINT, so anything but 1 here is a number the
            // pin has no answer for either, and this is its sentence for it.
            if dimension.as_i64() != Some(1) {
                return Err(Error::not_implemented(
                    "array_length for lists with dimensions other than 1 not implemented",
                ));
            }
            Ok(Value::BigInt(elements(values)))
        }
        ("array_extract", [target, index]) => subscript::extract(target, index),
        ("array_slice", [target, begin, end]) => subscript::slice(target, begin, end, None),
        ("array_slice", [target, begin, end, step]) => {
            subscript::slice(target, begin, end, Some(step))
        }
        (_, [_, _, ..]) if regexp::is_regexp(name) => regexp::value(name, args),
        _ => Err(Error::not_implemented(format!(
            "the {name} function with {} arguments",
            args.len()
        ))),
    }
}

// Which arithmetic, kept separate from the spelling so that the overflow message can name it the
// way DuckDB names it.
//
// How many elements a list holds, as the BIGINT `length` answers with.
fn elements(values: &[Value]) -> i64 {
    i64::try_from(values.len()).unwrap_or(i64::MAX)
}

// `strlen`, which counts bytes rather than characters, the way DuckDB does.

// SQL `LIKE`, where `%` is any run and `_` is one character.
//
// The loop is the standard one with a single backtracking point, which is linear on the patterns
// that appear in practice and avoids the exponential blowup a naive recursion has on a pattern
// like `%a%a%a%a%`. ClickBench query 21 is `LIKE '%google%'` over 100 million rows, so this is
// somewhere the shape of the algorithm is going to matter.

// `like_escape` and its three relatives, which are `LIKE`, `NOT LIKE`, `ILIKE` and `NOT ILIKE`
// with an `ESCAPE` written on them. An empty escape is no escape at all.

// The `LIKE` walk itself, on characters that somebody else has already decoded and case folded.
//
// Split out from [`matches`] so that the vectorized path can call it without going through a
// `Value` and a `String` per row. It is the only copy of the algorithm, which is the point: a
// second copy that drifted would be a wrong answer that only appears on one of the two paths.

// Non-numeric overloads and volatile services retain their original owners until R07.

#[cfg(test)]
mod tests {
    use super::*;
    use brew_common::days_from_civil;
    use brew_functions_common::number::pow10;
    use brew_vector::StringColumn;
    use std::sync::Arc;

    fn called(name: &str, args: &[Value], returns: &LogicalType) -> Value {
        call_values(name, args, returns, None).expect("this call is written")
    }

    /// What `nullif` does with the nulls and with a comparison that was cast. Per #306.
    #[test]
    fn nullif_blanks_a_pair_that_matches_and_keeps_the_left_one_otherwise() {
        let integer = LogicalType::Integer;
        assert_eq!(
            called("nullif", &[Value::Integer(2), Value::Integer(2)], &integer),
            Value::Null
        );
        assert_eq!(
            called("nullif", &[Value::Integer(1), Value::Integer(2)], &integer),
            Value::Integer(1)
        );
        // `1 = NULL` is null and not true, so the left value comes back rather than being blanked.
        assert_eq!(
            called("nullif", &[Value::Integer(1), Value::Null], &integer),
            Value::Integer(1)
        );
        assert_eq!(called("nullif", &[Value::Null, Value::Integer(1)], &integer), Value::Null);
        // The binder casts both sides to what they promote to and the answer goes back to the first
        // argument's type, which is the one thing this function has to do that the others do not.
        let decimal = |unscaled| Value::Decimal { unscaled, width: 11, scale: 1 };
        assert_eq!(
            called("nullif", &[decimal(20), decimal(25)], &integer),
            Value::Integer(2),
            "2 is not 2.5, and what comes back is the 2 the query wrote"
        );
        assert_eq!(called("nullif", &[decimal(20), decimal(20)], &integer), Value::Null);
    }

    #[test]
    fn null_in_is_null_out_for_everything_but_coalesce() {
        assert_eq!(
            called("+", &[Value::Integer(1), Value::Null], &LogicalType::Integer),
            Value::Null
        );
        assert_eq!(
            called("coalesce", &[Value::Null, Value::Integer(2)], &LogicalType::Integer),
            Value::Integer(2)
        );
        assert_eq!(
            called("coalesce", &[Value::Null, Value::Null], &LogicalType::Integer),
            Value::Null
        );
    }

    /// Each row takes the first argument that is not null there, whatever form the arguments are
    /// in, and a row where every one is null stays null.
    #[test]
    fn coalesce_over_columns_takes_the_first_value_each_row_has() {
        let ty = LogicalType::BigInt;
        let big = |values: &[Option<i64>]| {
            let values: Vec<Value> =
                values.iter().map(|value| value.map_or(Value::Null, Value::BigInt)).collect();
            Vector::from_values(ty.clone(), &values).unwrap()
        };
        let first = big(&[Some(1), None, None, Some(4), None]);
        let codes = Vector::dictionary(vec![1, 0, 1, 1, 1], big(&[Some(20), None])).unwrap();
        let zero = Vector::constant(ty.clone(), Value::BigInt(0), 5);
        let null = Vector::constant(ty.clone(), Value::Null, 5);
        let answer = |args: &[&Vector]| -> Vec<Value> {
            call("coalesce", args, &ty, None).unwrap().iter().collect()
        };
        let expect = |values: &[Option<i64>]| -> Vec<Value> {
            values.iter().map(|value| value.map_or(Value::Null, Value::BigInt)).collect()
        };
        assert_eq!(
            answer(&[&first, &zero]),
            expect(&[Some(1), Some(0), Some(0), Some(4), Some(0)])
        );
        assert_eq!(
            answer(&[&null, &first, &codes, &zero]),
            expect(&[Some(1), Some(20), Some(0), Some(4), Some(0)])
        );
        assert_eq!(answer(&[&first, &codes]), expect(&[Some(1), Some(20), None, Some(4), None]));
        assert_eq!(answer(&[&null, &null]), expect(&[None, None, None, None, None]));
        assert_eq!(answer(&[&zero, &first]), expect(&[Some(0); 5]));
    }

    #[test]
    fn coalesce_of_a_column_and_a_constant_writes_the_constant_over_the_nulls() {
        let ty = LogicalType::BigInt;
        let rows = 200;
        let held: Vec<Option<i64>> =
            (0..rows).map(|row| (row % 3 != 0 && row != 130).then_some(row)).collect();
        let values: Vec<Value> =
            held.iter().map(|v| v.map_or(Value::Null, Value::BigInt)).collect();
        let column = Vector::from_values(ty.clone(), &values).unwrap();
        let seven = Vector::constant(ty.clone(), Value::BigInt(7), rows as usize);
        let expect: Vec<Value> = held.iter().map(|v| Value::BigInt(v.unwrap_or(7))).collect();
        let answer = call("coalesce", &[&column, &seven], &ty, None).unwrap();
        assert!(answer.never_null());
        assert_eq!(answer.iter().collect::<Vec<_>>(), expect);

        // A gather, with rows that are no row at all, and a column of nothing but nulls.
        let rids: Vec<u32> =
            (0..rows as u32).rev().map(|row| if row == 5 { NO_ROW } else { row }).collect();
        let gathered = column.gather(&rids).unwrap();
        let expect: Vec<Value> = rids
            .iter()
            .map(|&rid| Value::BigInt(held.get(rid as usize).copied().flatten().unwrap_or(7)))
            .collect();
        let answer = call("coalesce", &[&gathered, &seven], &ty, None).unwrap();
        assert_eq!(answer.iter().collect::<Vec<_>>(), expect);
        let nothing = Vector::from_values(ty.clone(), &vec![Value::Null; 70]).unwrap();
        let seven = Vector::constant(ty.clone(), Value::BigInt(7), 70);
        let answer = call("coalesce", &[&nothing, &seven], &ty, None).unwrap();
        assert_eq!(answer.iter().collect::<Vec<_>>(), vec![Value::BigInt(7); 70]);
    }

    #[test]
    fn arithmetic_that_overflows_says_so_rather_than_wrapping() {
        let error = call_values(
            "+",
            &[Value::Integer(i32::MAX), Value::Integer(1)],
            &LogicalType::Integer,
            None,
        )
        .expect_err("2147483647 + 1 is not an integer");
        assert_eq!(error.message(), "Overflow in addition of INT32 (2147483647 + 1)!");
    }

    /// The float operators of PostgreSQL give the errors of `float.h` on both paths, with a null
    /// row that holds no error, and an integer overflow has the text of PostgreSQL too.
    #[test]
    fn the_float_operators_of_postgres_check_the_range_of_the_result() {
        let state = |error: Error| {
            let text = error.fields().and_then(|fields| fields.postgres.clone());
            format!("{} {}", error.reported_state(), text.unwrap_or_else(|| error.message().into()))
        };
        let double = |values: &[Option<f64>]| {
            let values: Vec<Value> =
                values.iter().map(|value| value.map_or(Value::Null, Value::Double)).collect();
            Vector::from_values(LogicalType::Double, &values).expect("rows")
        };
        let ten = Vector::constant(LogicalType::Double, Value::Double(10.0), 3);
        let big = double(&[Some(1.0), None, Some(1e308)]);
        let tiny = double(&[Some(1.0), None, Some(1e-308)]);
        let negative = double(&[Some(1.0), None, Some(-1e308)]);
        for (name, left, right, expected) in [
            (PG_FLOAT_MULTIPLY, &big, &ten, "22003 value out of range: overflow"),
            (PG_FLOAT_ADD, &big, &big, "22003 value out of range: overflow"),
            (PG_FLOAT_SUBTRACT, &big, &negative, "22003 value out of range: overflow"),
            (PG_FLOAT_MULTIPLY, &tiny, &tiny, "22003 value out of range: underflow"),
            (PG_FLOAT_DIVIDE, &tiny, &big, "22003 value out of range: underflow"),
            (PG_FLOAT_DIVIDE, &big, &tiny, "22003 value out of range: overflow"),
        ] {
            let args = [left.clone(), right.clone()];
            agrees(name, &args, &LogicalType::Double);
            let error = call(name, &args, &LogicalType::Double, None).expect_err(name);
            assert_eq!(state(error), expected, "{name}");
        }
        let zero = double(&[Some(0.0), None, Some(0.0)]);
        let nan = double(&[Some(f64::NAN), None, Some(1.0)]);
        let error = call(PG_FLOAT_DIVIDE, &[nan.clone(), zero.clone()], &LogicalType::Double, None);
        assert_eq!(state(error.expect_err("one by zero")), "22012 division by zero");
        let nan = Vector::constant(LogicalType::Double, Value::Double(f64::NAN), 1);
        let zero = Vector::constant(LogicalType::Double, Value::Double(0.0), 1);
        let answer = call(PG_FLOAT_DIVIDE, &[nan, zero], &LogicalType::Double, None);
        assert!(matches!(answer.expect("nan").value_at(0), Value::Double(v) if v.is_nan()));
        // An infinity from an infinity, and a nan, are results.
        let infinite = double(&[Some(f64::INFINITY), None, Some(f64::NEG_INFINITY)]);
        for name in [PG_FLOAT_ADD, PG_FLOAT_SUBTRACT, PG_FLOAT_MULTIPLY, PG_FLOAT_DIVIDE] {
            let args = [infinite.clone(), ten.clone()];
            agrees(name, &args, &LogicalType::Double);
            assert!(call(name, &args, &LogicalType::Double, None).is_ok(), "{name}");
        }
        // A `float4` result is checked after it is narrowed.
        let float = |value: f32| Vector::constant(LogicalType::Float, Value::Float(value), 1);
        let error = call(PG_FLOAT_MULTIPLY, &[float(3e38), float(10.0)], &LogicalType::Float, None);
        assert_eq!(state(error.expect_err("past a float4")), "22003 value out of range: overflow");
        let error =
            call(PG_FLOAT_MULTIPLY, &[float(1e-38), float(1e-10)], &LogicalType::Float, None);
        assert_eq!(
            state(error.expect_err("under a float4")),
            "22003 value out of range: underflow"
        );
        for (ty, left, expected) in [
            (LogicalType::SmallInt, Value::SmallInt(i16::MAX), "22003 smallint out of range"),
            (LogicalType::Integer, Value::Integer(i32::MAX), "22003 integer out of range"),
            (LogicalType::BigInt, Value::BigInt(i64::MAX), "22003 bigint out of range"),
        ] {
            let one = cast::cast_value(&Value::Integer(1), &ty, false).expect("one");
            let error =
                call_values("+", &[left.clone(), one], &ty, None).expect_err("past the type");
            assert_eq!(state(error), expected);
            let error =
                call_values("abs", &[cast::cast_value(&left, &ty, false).expect("max")], &ty, None);
            assert!(error.is_ok());
        }
        let error = call_values("-", &[Value::Integer(i32::MIN)], &LogicalType::Integer, None);
        assert_eq!(state(error.expect_err("past an int4")), "22003 integer out of range");
        let error = call_values("abs", &[Value::BigInt(i64::MIN)], &LogicalType::BigInt, None);
        assert_eq!(state(error.expect_err("past an int8")), "22003 bigint out of range");
    }

    /// A zero divisor is three different things depending on the operator, and this is the line
    /// that records which is which. Per #262.
    #[test]
    fn a_zero_divisor_is_an_infinity_on_slash_and_an_error_on_the_other_two() {
        assert_eq!(
            called("/", &[Value::Double(1.0), Value::Double(0.0)], &LogicalType::Double),
            Value::Double(f64::INFINITY)
        );
        let error =
            call_values("//", &[Value::Integer(1), Value::Integer(0)], &LogicalType::Integer, None)
                .expect_err("1 // 0 raises");
        assert_eq!(
            error.message(),
            "Division by zero in expression (1 // 0). Use TRY(...) to return NULL for this \
             expression, or SET null_on_division_by_zero=true to return NULL for all divisions by \
             zero."
        );
        let error =
            call_values("%", &[Value::Integer(1), Value::Integer(0)], &LogicalType::Integer, None)
                .expect_err("1 % 0 raises");
        assert!(error.message().starts_with("Division by zero in expression (1 % 0)."), "{error}");
        // The float remainder is the exception. IEEE says nan and so does the pinned binary.
        let remainder =
            called("%", &[Value::Double(1.0), Value::Double(0.0)], &LogicalType::Double);
        assert!(matches!(remainder, Value::Double(answer) if answer.is_nan()), "{remainder}");
    }

    /// The caller with a plan hands down the expression, and the message quotes that rather than
    /// the two values.
    #[test]
    fn a_named_expression_is_what_the_message_quotes() {
        let written = || "(a // 0)".to_string();
        let error = call_values(
            "//",
            &[Value::Integer(7), Value::Integer(0)],
            &LogicalType::Integer,
            Some(&written),
        )
        .expect_err("7 // 0 raises");
        assert!(error.message().starts_with("Division by zero in expression (a // 0)."), "{error}");
    }

    #[test]
    fn a_division_is_a_double_even_when_both_sides_are_whole() {
        assert_eq!(
            called("/", &[Value::Integer(7), Value::Integer(2)], &LogicalType::Double),
            Value::Double(3.5)
        );
        assert_eq!(
            called("//", &[Value::Integer(7), Value::Integer(2)], &LogicalType::Integer),
            Value::Integer(3)
        );
    }

    /// `//` over floats does not truncate, which was measured: `7.0 // 2.0` is 3.5 on the pinned
    /// binary and `7.9 // 1.0` is 7.9. Once a side is not an integer it is `/` under another
    /// spelling, and the truncation that is left is the one dividing two integers does.
    #[test]
    fn integer_division_over_floats_divides_and_does_not_truncate() {
        let slash = |left, right| {
            called("//", &[Value::Double(left), Value::Double(right)], &LogicalType::Double)
        };
        assert_eq!(slash(7.0, 2.0), Value::Double(3.5));
        assert_eq!(slash(7.5, 2.0), Value::Double(3.75));
        assert_eq!(slash(7.9, 1.0), Value::Double(7.9));
        assert_eq!(slash(-7.9, 1.0), Value::Double(-7.9));
    }

    #[test]
    fn decimals_add_at_their_own_scale_and_multiply_back_down_to_it() {
        let ty = LogicalType::decimal(10, 2).expect("a legal decimal");
        let two_fifty = Value::Decimal { unscaled: 250, width: 10, scale: 2 };
        let four = Value::Decimal { unscaled: 400, width: 10, scale: 2 };
        assert_eq!(
            called("+", &[two_fifty.clone(), four.clone()], &ty),
            Value::Decimal { unscaled: 650, width: 10, scale: 2 }
        );
        assert_eq!(
            called("*", &[two_fifty, four], &ty),
            Value::Decimal { unscaled: 1000, width: 10, scale: 2 }
        );
    }

    #[test]
    fn strings_join_and_fold() {
        assert_eq!(
            called(
                "||",
                &[Value::Varchar("ab".into()), Value::Varchar("cd".into())],
                &LogicalType::Varchar
            ),
            Value::Varchar("abcd".into())
        );
        assert_eq!(
            called("upper", &[Value::Varchar("aB".into())], &LogicalType::Varchar),
            Value::Varchar("AB".into())
        );
        assert_eq!(
            called("length", &[Value::Varchar("héllo".into())], &LogicalType::BigInt),
            Value::BigInt(5)
        );
        // The one string where the two disagree, and the reason `strlen` is not an alias. Upstream
        // says 6 here and 5 above.
        assert_eq!(
            called("strlen", &[Value::Varchar("héllo".into())], &LogicalType::BigInt),
            Value::BigInt(6)
        );
    }

    #[test]
    fn like_matches_the_way_sql_says_it_does() {
        let text = Value::Varchar("google.com".into());
        for (pattern, expected) in [
            ("%google%", true),
            ("google%", true),
            ("%com", true),
            ("g_ogle.com", true),
            ("g__gle.com", true),
            ("goggle%", false),
            ("%GOOGLE%", false),
            ("google.com", true),
            ("%", true),
        ] {
            let held = called(
                "~~",
                &[text.clone(), Value::Varchar(pattern.into())],
                &LogicalType::Boolean,
            );
            assert_eq!(held, Value::Boolean(expected), "{pattern}");
        }
    }

    #[test]
    fn like_backtracks_rather_than_giving_up_at_the_first_star() {
        let text = Value::Varchar("aaaaaaab".into());
        let held = called("~~", &[text, Value::Varchar("%a%a%b".into())], &LogicalType::Boolean);
        assert_eq!(held, Value::Boolean(true));
    }

    /// A percent sign in the string is a character and a percent sign in the pattern is a wildcard.
    ///
    /// The pairs worth reading together are `ax%b` against `a%b`, where the match is at the same
    /// offset and the only difference is the character after it, and `a%` against `a%b`, where the
    /// pattern is the same and the string grows by one. The percent sign in the text is the part
    /// that was once wrong, and it is wrong in the same way whichever of the compiled shapes or the
    /// backtracking walk answers, so the list runs across both.
    #[test]
    fn a_percent_sign_in_the_string_is_a_character_and_not_a_wildcard() {
        for (text, pattern, expected) in [
            ("a%b", "%a%", true),
            ("ax%b", "%a%", true),
            ("a%%b", "%a%", true),
            ("a%b", "a%", true),
            ("a%", "a%", true),
            ("%a", "%", true),
            ("%%", "%", true),
            ("%", "%", true),
            ("a%b", "%b%", true),
            ("a%b", "%a%b%", true),
            ("a%b", "_%_", true),
            ("http://x/google%2F12.15", "%google%", true),
            // One of the nine URLs that went missing out of ClickBench q21, cut down to the part
            // that matters, which is the `%` sitting immediately after the word the pattern wants.
            ("amalgama-lab.com.ua/google%2F12.15&he=900&Select", "%google%", true),
            ("a%", "%a", false),
            ("a%b", "%a", false),
            ("%b", "a%", false),
            // The other direction. A `%` in the text stands for itself there too, so it does not
            // stand in for the two characters the pattern is asking for.
            ("goo%gle", "google", false),
            ("goo%gle", "%google%", false),
        ] {
            let held = called(
                "~~",
                &[Value::Varchar(text.into()), Value::Varchar(pattern.into())],
                &LogicalType::Boolean,
            );
            assert_eq!(held, Value::Boolean(expected), "{text} LIKE {pattern}");
        }
    }

    #[test]
    fn the_case_folding_like_ignores_case_and_the_negated_ones_invert() {
        let text = Value::Varchar("Google".into());
        let pattern = Value::Varchar("%GOOGLE%".into());
        assert_eq!(
            called("~~*", &[text.clone(), pattern.clone()], &LogicalType::Boolean),
            Value::Boolean(true)
        );
        assert_eq!(called("!~~", &[text, pattern], &LogicalType::Boolean), Value::Boolean(true));
    }

    /// A chunk searched as one run of bytes finds what a search a string finds, including where
    /// the needle only turns up across the end of one string and the start of the next.
    #[test]
    fn a_match_across_two_strings_is_not_a_match_in_either() {
        let texts = ["ab", "cd", "abc", "", "xbc", "Downey, Robert", "Robert Downey", "bcbc"];
        let mut values: Vec<Value> =
            texts.iter().map(|text| Value::Varchar((*text).into())).collect();
        values.push(Value::Null);
        let rows = values.len();
        let text = Vector::from_values(LogicalType::Varchar, &values).expect("builds");
        for (spelling, negated) in [
            ("%bc%", false),
            ("%bc%", true),
            ("%Downey%Robert%", false),
            ("%b%d%", false),
            ("%dx%", false),
        ] {
            let pattern =
                Vector::constant(LogicalType::Varchar, Value::Varchar(spelling.into()), rows);
            let name = if negated { "!~~" } else { "~~" };
            let answer =
                binary(name, &Hoisted::Nothing, &text, &pattern, &LogicalType::Boolean, rows, None)
                    .expect("the call is written")
                    .expect("a flat text has a loop of its own");
            for (row, value) in values.iter().enumerate() {
                let expected = called(
                    name,
                    &[value.clone(), Value::Varchar(spelling.into())],
                    &LogicalType::Boolean,
                );
                assert_eq!(answer.value_at(row), expected, "{spelling} {value:?}");
            }
        }
    }

    /// A column read off a page is searched where its strings lie, and a needle that spans the end
    /// of one string and the start of the next still matches neither.
    #[test]
    fn a_page_of_strings_is_searched_in_place_with_the_same_answers() {
        let texts = ["ab", "cd", "a string well past the inline limit, Film", "", "Warner Bros"];
        let page: Vec<u8> = texts.concat().into_bytes();
        let mut ends = Vec::new();
        let mut at = 0;
        for text in texts {
            at += text.len();
            ends.push(at);
        }
        let mut column = StringColumn::over(brew_vector::Buffer::from_vec(page));
        column.push_run_in_place(0, &ends).expect("text");
        let rows = texts.len();
        let text = Vector::flat(LogicalType::Varchar, Data::Varlen(column)).expect("builds");
        for (spelling, negated) in
            [("%bc%", false), ("%Film%", false), ("%Warner%", true), ("%bcd%", false)]
        {
            let pattern =
                Vector::constant(LogicalType::Varchar, Value::Varchar(spelling.into()), rows);
            let name = if negated { "!~~" } else { "~~" };
            let answer =
                binary(name, &Hoisted::Nothing, &text, &pattern, &LogicalType::Boolean, rows, None)
                    .expect("the call is written")
                    .expect("a flat text has a loop of its own");
            for (row, value) in texts.iter().enumerate() {
                let expected = called(
                    name,
                    &[Value::Varchar((*value).into()), Value::Varchar(spelling.into())],
                    &LogicalType::Boolean,
                );
                assert_eq!(answer.value_at(row), expected, "{spelling} {value:?}");
            }
        }
    }

    /// A dictionary encoded text reaches the compiled loop instead of falling out of it.
    ///
    /// This is the one thing the property test cannot say, because `agrees` is happy when the row at
    /// a time path answers for both sides. Per #288 every string column in the published ClickBench
    /// file is dictionary encoded, so `like_of` handing back `None` here is the difference between
    /// the predicate costing a compiled walk and costing a `Value` per row, which over twenty
    /// million rows was measured at 13.8 seconds against 2.2.
    #[test]
    fn a_dictionary_or_constant_text_reaches_the_compiled_like() {
        let values = Vector::from_values(
            LogicalType::Varchar,
            &[
                Value::Varchar("a google search".into()),
                Value::Varchar("goggle".into()),
                Value::Null,
            ],
        )
        .expect("builds");
        let text = Vector::dictionary(vec![0, 1, 2, 0], values).expect("codes are in range");
        let pattern = Vector::constant(LogicalType::Varchar, Value::Varchar("%google%".into()), 4);
        let answer =
            binary("~~", &Hoisted::Nothing, &text, &pattern, &LogicalType::Boolean, 4, None)
                .expect("the call is written")
                .expect("a dictionary text has a loop of its own");
        let rows: Vec<Value> = (0..4).map(|row| answer.value_at(row)).collect();
        assert_eq!(
            rows,
            [Value::Boolean(true), Value::Boolean(false), Value::Null, Value::Boolean(true)]
        );

        // A constant text is not the other arm, because there is no other arm. `call` answers a
        // call whose every argument is constant in one row, and a constant text under a pattern
        // that is not constant does not get past the pattern check.
        let text = Vector::constant(LogicalType::Varchar, Value::Varchar("google".into()), 4);
        assert!(
            binary("~~", &Hoisted::Nothing, &text, &pattern, &LogicalType::Boolean, 4, None)
                .expect("the call is written")
                .is_none()
        );
        assert_eq!(
            call("~~", &[text, pattern], &LogicalType::Boolean, None)
                .expect("the call is written")
                .value_at(0),
            Value::Boolean(true)
        );
    }

    /// Answering per distinct value and answering per row give the same column.
    ///
    /// Both dictionary arms are reached here, because the arm is chosen on whether the dictionary is
    /// shorter than the chunk and the two dictionaries below are on either side of the same row
    /// count. Both are compared against the flat answer over the same values, which is the loop that
    /// was there before either of them.
    #[test]
    fn answering_a_like_per_distinct_value_agrees_with_answering_it_per_row() {
        let seen = [
            Value::Varchar("a google search".into()),
            Value::Varchar("goggle".into()),
            Value::Null,
            Value::Varchar("GOOGLE".into()),
            Value::Varchar("".into()),
            Value::Varchar("google.com/google".into()),
        ];
        for spelling in ["%google%", "%GOOGLE%", "goggle", "g%e", "%le", "go%"] {
            for name in ["~~", "!~~", "~~*"] {
                let pattern =
                    Vector::constant(LogicalType::Varchar, Value::Varchar(spelling.into()), 12);
                let answer = |text: Vector| {
                    let out = binary(
                        name,
                        &Hoisted::Nothing,
                        &text,
                        &pattern,
                        &LogicalType::Boolean,
                        12,
                        None,
                    )
                    .expect("the call is written")
                    .expect("text in this form has a loop of its own");
                    (0..12).map(|row| out.value_at(row)).collect::<Vec<Value>>()
                };
                let codes: Vec<u32> = (0..12).map(|row| (row % seen.len()) as u32).collect();
                let rows: Vec<Value> =
                    codes.iter().map(|&code| seen[code as usize].clone()).collect();
                let flat = Vector::from_values(LogicalType::Varchar, &rows).expect("builds");
                let values = Vector::from_values(LogicalType::Varchar, &seen).expect("builds");
                // Six values under twelve rows, which answers once per value and gathers.
                let short = Vector::dictionary(codes, values).expect("codes are in range");
                // Twelve values under twelve rows, which is not shorter than the chunk and walks it
                // a row at a time instead.
                let long = Vector::dictionary(
                    (0..12).collect(),
                    Vector::from_values(LogicalType::Varchar, &rows).expect("builds"),
                )
                .expect("codes are in range");
                let want = answer(flat);
                assert_eq!(answer(short), want, "{name} {spelling} over a short dictionary");
                assert_eq!(answer(long), want, "{name} {spelling} over a long one");
            }
        }
    }

    /// A prefix decided on a view's length and first four bytes agrees with the bytes themselves,
    /// for strings held in the view and in the arena, ones that share the first four bytes and part
    /// later, ones shorter than the prefix, and nulls.
    #[test]
    fn a_prefix_like_on_the_views_agrees_with_the_bytes() {
        let seen = [
            Some("forest green almond"),
            Some("forest"),
            Some("fore"),
            Some("foresee the weather"),
            Some("forestx"),
            Some("frosted lace navy"),
            Some(""),
            None,
            Some("forest green almond blue"),
            Some("f"),
        ];
        let rows: Vec<Value> = seen
            .iter()
            .map(|text| text.map_or(Value::Null, |text| Value::Varchar(text.into())))
            .collect();
        let text = Vector::from_values(LogicalType::Varchar, &rows).expect("builds");
        let count = rows.len();
        for prefix in ["", "f", "fore", "fores", "forest", "forest green almond b", "x"] {
            let pattern =
                Vector::constant(LogicalType::Varchar, Value::Varchar(format!("{prefix}%")), count);
            for (name, negated) in [("~~", false), ("!~~", true)] {
                let out = binary(
                    name,
                    &Hoisted::Nothing,
                    &text,
                    &pattern,
                    &LogicalType::Boolean,
                    count,
                    None,
                )
                .expect("the call is written")
                .expect("flat text has a loop of its own");
                for (row, held) in seen.iter().enumerate() {
                    let want = held.map_or(Value::Null, |held| {
                        Value::Boolean(held.starts_with(prefix) != negated)
                    });
                    assert_eq!(out.value_at(row), want, "{name} {prefix:?} on {held:?}");
                }
            }
        }
    }

    /// Text behind a reader with a substring signature per block of [`LIKE_GROUP`] values, which
    /// counts every value read out of a block the signature rules out.
    #[test]
    fn a_dictionary_argument_reaches_the_one_argument_loops() {
        let values = Vector::from_values(
            LogicalType::Varchar,
            &[Value::Varchar("héllo".into()), Value::Varchar(String::new()), Value::Null],
        )
        .expect("builds");
        let arg = Vector::dictionary(vec![0, 1, 2, 0], values).expect("codes are in range");
        let read = |name: &str| {
            let answer = unary(name, &arg, &LogicalType::BigInt, 4)
                .expect("the call is written")
                .expect("a dictionary argument has a loop of its own");
            (0..4).map(|row| answer.value_at(row)).collect::<Vec<_>>()
        };
        // `length` counts characters and `strlen` counts bytes, and the first word is five of one
        // and six of the other, so this says which loop ran as well as that one did.
        assert_eq!(
            read("length"),
            [Value::BigInt(5), Value::BigInt(0), Value::Null, Value::BigInt(5)]
        );
        assert_eq!(
            read("strlen"),
            [Value::BigInt(6), Value::BigInt(0), Value::Null, Value::BigInt(6)]
        );

        let days = Vector::from_values(
            LogicalType::Date,
            &[Value::Date(0), Value::Date(16_000), Value::Null],
        )
        .expect("builds");
        let when = Vector::dictionary(vec![0, 1, 2, 1], days).expect("codes are in range");
        let part = Vector::constant(LogicalType::Varchar, Value::Varchar("year".into()), 4);
        let years = date_of("date_part", &part, &when, &LogicalType::BigInt, 4)
            .expect("the call is written")
            .expect("a dictionary date has a loop of its own");
        assert_eq!(
            (0..4).map(|row| years.value_at(row)).collect::<Vec<_>>(),
            [Value::BigInt(1970), Value::BigInt(2013), Value::Null, Value::BigInt(2013)]
        );
    }

    #[test]
    fn a_function_nobody_has_written_says_which_one() {
        let error = call_values("jaro_winkler", &[Value::Double(4.0)], &LogicalType::Double, None)
            .expect_err("jaro_winkler is not written yet");
        assert!(error.message().contains("the jaro_winkler function"), "{error}");
    }

    #[test]
    fn a_batch_call_is_one_answer_per_row() {
        let left = Vector::from_values(
            LogicalType::Integer,
            &[Value::Integer(1), Value::Integer(2), Value::Null],
        )
        .expect("three rows");
        let right = Vector::constant(LogicalType::Integer, Value::Integer(10), 3);
        let sum = call("+", &[left, right], &LogicalType::Integer, None).expect("adds");
        assert_eq!(sum.value_at(0), Value::Integer(11));
        assert_eq!(sum.value_at(1), Value::Integer(12));
        assert_eq!(sum.value_at(2), Value::Null);
    }

    #[test]
    fn arguments_of_different_lengths_are_caught() {
        let left = Vector::constant(LogicalType::Integer, Value::Integer(1), 3);
        let right = Vector::constant(LogicalType::Integer, Value::Integer(1), 4);
        let error = call("+", &[left, right], &LogicalType::Integer, None).expect_err("ragged");
        assert!(error.message().contains("argument 1"), "{error}");
    }

    /// The row at a time path, kept as the oracle rather than deleted.
    ///
    /// This is the body [`call`] had before the specializations went in, written out here so that a
    /// test can run it on the same vectors the fast path is given. It returns a `Result` because
    /// overflow is an error and the two paths have to agree on that too, down to the message.
    fn oracle(name: &str, args: &[Vector], returns: &LogicalType) -> Result<Vector> {
        let rows = args.first().map_or(0, Vector::len);
        let mut row = Vec::with_capacity(args.len());
        let mut values = Vec::with_capacity(rows);
        for index in 0..rows {
            row.clear();
            row.extend(args.iter().map(|arg| arg.value_at(index)));
            values.push(call_values(name, &row, returns, None)?);
        }
        Vector::from_values(returns.clone(), &values)
    }

    /// Asserts that the two paths produce the same vector, not merely the same answers.
    ///
    /// Same vector means the same data, the same validity representation and the same filler at
    /// every null position, which is a much stronger statement than same answers and is free to
    /// check. An error has to match too, because a query that overflows on one path and not on the
    /// other is exactly the kind of difference nobody finds until a user reports it.
    fn agrees(name: &str, args: &[Vector], returns: &LogicalType) {
        let forms: Vec<Form> = args.iter().map(Vector::form).collect();
        let what = format!("{name} on {forms:?} returning {returns}");
        match (call(name, args, returns, None), oracle(name, args, returns)) {
            // The debug rendering rather than the vectors themselves, because a nan is a real
            // answer here now that a float remainder by zero is one, and no nan equals any nan.
            // Comparing the text is the stronger check everywhere else too, since it tells a
            // negative zero from a positive one where `==` does not.
            (Ok(fast), Ok(slow)) => assert_eq!(format!("{fast:?}"), format!("{slow:?}"), "{what}"),
            (Err(fast), Err(slow)) => assert_eq!(fast.message(), slow.message(), "{what}"),
            (fast, slow) => panic!("{what}: one path gave {fast:?} and the other gave {slow:?}"),
        }
    }

    /// A small deterministic generator, because a property test with no seed is a test that fails
    /// on somebody else's machine and passes on yours.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, bound: u64) -> u64 {
            self.next() % bound
        }
    }

    /// One column of a given type, with roughly one row in `nulls` null, and zero deliberately
    /// frequent so that dividing by it is exercised rather than hoped for.
    fn sample(ty: &LogicalType, rows: usize, nulls: u64, rng: &mut Rng) -> Vector {
        let mut values = Vec::with_capacity(rows);
        for _ in 0..rows {
            if nulls > 0 && rng.below(nulls) == 0 {
                values.push(Value::Null);
                continue;
            }
            let small = rng.below(9) as i64 - 4;
            let edge = rng.below(32) == 0;
            values.push(match ty {
                LogicalType::TinyInt => Value::TinyInt(if edge { i8::MIN } else { small as i8 }),
                LogicalType::Integer => Value::Integer(if edge { i32::MAX } else { small as i32 }),
                LogicalType::BigInt => Value::BigInt(if edge { i64::MIN } else { small }),
                LogicalType::HugeInt => Value::HugeInt(i128::from(small)),
                LogicalType::UInteger => {
                    Value::UInteger(if edge { u32::MAX } else { small.unsigned_abs() as u32 })
                }
                LogicalType::Float => Value::Float(small as f32 / 2.0),
                LogicalType::Double => Value::Double(small as f64 / 2.0),
                // The edge here is the largest value the width holds, so that a sum carries out of
                // the width and a product overflows the run it is computed in, which is what
                // [`decimal_sweep`] hands back to the careful loop and is otherwise never reached.
                LogicalType::Decimal { width, scale } => Value::Decimal {
                    unscaled: if edge {
                        (pow10(*width) - 1) * if small < 0 { -1 } else { 1 }
                    } else {
                        i128::from(small) * 37
                    },
                    width: *width,
                    scale: *scale,
                },
                LogicalType::Boolean => Value::Boolean(small > 0),
                LogicalType::Varchar => Value::Varchar(text(rng)),
                // Roughly the years 600 to 3300 either side of the epoch, and nine thousand years
                // of timestamps, because a calendar that is only ever asked about this decade is a
                // calendar whose leap years and week numbers are never asked about at all.
                LogicalType::Date => Value::Date(rng.below(1_000_000) as i32 - 500_000),
                LogicalType::Timestamp => {
                    Value::Timestamp(rng.next() as i64 % 300_000_000_000_000_000)
                }
                other => panic!("the generator has nothing for a {other}"),
            });
        }
        Vector::from_values(ty.clone(), &values).expect("the generator builds legal columns")
    }

    /// A string, chosen so that the inline limit, the empty string, multi byte characters and the
    /// substring the `LIKE` patterns look for all turn up often.
    ///
    /// Three of these hold a `%` or a `_`, which are the pattern characters, because a text is not a
    /// pattern and nothing in it is special. That the list held neither is why #279 got past this
    /// test for as long as it did. The compiled forms and the general walk disagreed about a `%` in
    /// the text and there was no text here to disagree over, so a property test that compares the
    /// two forms against each other on every string it can think of never thought of one.
    ///
    /// Holding a `%` somewhere is not enough on its own, which is why `goo%gle` is here as well.
    /// The two forms only part company when the pattern's `%` lands on the text's `%`, and against
    /// the patterns this test uses that needs the text to have one exactly where `goo%` has one. The
    /// other two go through all eight patterns agreeing either way, so with those alone the wildcard
    /// branch can be moved back below the literal one and this test still passes.
    fn text(rng: &mut Rng) -> String {
        let words = [
            "",
            "google",
            "Google",
            "a google search",
            "GOOGLE",
            "goggle",
            "twelve bytes",
            "thirteen bytes",
            "π is two bytes and this string is not inline at all",
            "g",
            "google%2F12",
            "goo_gle%",
            "goo%gle",
        ];
        words[rng.below(words.len() as u64) as usize].to_owned()
    }

    /// The form pairings that have a loop, as a pair of vectors built from one column.
    ///
    /// Constant against constant is not here on purpose: that pair returns a constant vector rather
    /// than a flat one, so it is right without being equal, and it has a test of its own below.
    ///
    /// The dictionary is built over the column itself with codes that repeat and run backwards, so
    /// a null in the column is a null under several codes and the loop cannot pass by reading the
    /// rows in order. Its last entry is deliberately unreferenced, which is the case where computing
    /// once per distinct value and computing once per row are allowed to disagree about whether
    /// something overflowed.
    /// The one argument forms that have a loop, as a vector each, over the one column.
    ///
    /// A constant is not here, and the reason is the one `pairings` gives for leaving out constant
    /// against constant. A call whose every argument is constant is answered by `call` in a single
    /// row and comes back as a constant vector, which is right without being equal to the flat
    /// vector the oracle builds, so `agrees` is the wrong test for it.
    fn forms(arg: &Vector) -> Vec<Vector> {
        let rows = arg.len();
        let codes: Vec<u32> = (0..rows).map(|index| (rows - 1 - index) as u32 / 2).collect();
        vec![arg.clone(), Vector::dictionary(codes, arg.clone()).expect("codes are in range")]
    }

    fn pairings(left: &Vector, right: &Vector) -> Vec<(Vector, Vector)> {
        let rows = left.len();
        let as_constant = |vector: &Vector| {
            Vector::constant(vector.logical_type().clone(), vector.value_at(0), rows)
        };
        let as_dictionary = |vector: &Vector| {
            let codes: Vec<u32> = (0..rows).map(|index| (rows - 1 - index) as u32 / 2).collect();
            Vector::dictionary(codes, vector.clone()).expect("codes are in range")
        };
        vec![
            (left.clone(), right.clone()),
            (left.clone(), as_constant(right)),
            (as_constant(left), right.clone()),
            (as_dictionary(left), right.clone()),
            (left.clone(), as_dictionary(right)),
            (as_dictionary(left), as_constant(right)),
            (as_constant(left), as_dictionary(right)),
        ]
    }

    #[test]
    fn every_specialized_arithmetic_agrees_with_the_row_at_a_time_path() {
        let mut rng = Rng(0x5eed_1234_9abc_def1);
        let types = [
            LogicalType::TinyInt,
            LogicalType::Integer,
            LogicalType::BigInt,
            LogicalType::HugeInt,
            LogicalType::UInteger,
            LogicalType::Float,
            LogicalType::Double,
            // One decimal per storage width, because the sweep works out its range from the width
            // and the four ranges are four different constants in four different types.
            LogicalType::decimal(4, 2).expect("a legal decimal"),
            LogicalType::decimal(9, 4).expect("a legal decimal"),
            LogicalType::decimal(10, 2).expect("a legal decimal"),
            LogicalType::decimal(18, 6).expect("a legal decimal"),
            LogicalType::decimal(38, 4).expect("a legal decimal"),
        ];
        for ty in &types {
            for nulls in [0, 7, 1] {
                let left = sample(ty, 96, nulls, &mut rng);
                let right = sample(ty, 96, nulls, &mut rng);
                for name in ["+", "-", "*", "//", "%"] {
                    for (one, other) in pairings(&left, &right) {
                        agrees(name, &[one, other], ty);
                    }
                }
                for name in ["-", "abs"] {
                    for arg in forms(&left) {
                        agrees(name, std::slice::from_ref(&arg), ty);
                    }
                }
                // The shape a bound product actually has, which the loop above cannot produce
                // because it gives both sides and the answer one type. A real product takes its
                // two sides at the answer's width with their own scales, which add up to the
                // answer's, so the unscaled values multiply straight into the answer and there is
                // no rescale. That is the case `l_extendedprice * (1 - l_discount)` is, it is the
                // only case [`decimal_sweep`] computes a product in, and with the sides and the
                // answer all one type it is never reached.
                if let LogicalType::Decimal { width, scale } = ty {
                    let doubled = LogicalType::decimal(*width, scale.saturating_mul(2))
                        .expect("a scale of twice a legal one is inside the width");
                    for (one, other) in pairings(&left, &right) {
                        agrees("*", &[one, other], &doubled);
                    }
                }
                if matches!(ty, LogicalType::Double) {
                    for (one, other) in pairings(&left, &right) {
                        agrees("/", &[one, other], ty);
                    }
                }
            }
        }
    }

    /// A string column whose bytes are behind a reader rather than in a buffer.
    ///
    /// Which is what every string column of a native table is. What matters about it here is what
    /// it does not have: `Vector::data` answers `None` for a vector over one of these, and that is
    /// the whole of why the string functions used to decline on a real file.
    #[derive(Debug)]
    struct Kept(Vec<Vec<u8>>);

    impl brew_vector::TextSource for Kept {
        fn len(&self) -> usize {
            self.0.len()
        }

        fn bytes_at(&self, index: usize) -> Result<Option<&[u8]>> {
            Ok(self.0.get(index).map(Vec::as_slice))
        }

        fn footprint(&self) -> usize {
            self.0.iter().map(Vec::len).sum()
        }
    }

    /// The string functions take the vectorized path over a column that is read rather than held.
    ///
    /// Per #1019. `agrees` cannot make this assertion, because a function that declines is answered
    /// by the row at a time path and the row at a time path is the oracle, so the two agree exactly
    /// when nothing is specialized at all. What has to be checked is that `unary` hands back a
    /// vector rather than `None`, and then separately that the vector it hands back is the right
    /// one.
    ///
    /// Both shapes a file gives, since a native table writes a column either way: the values read
    /// straight through, and the values behind a dictionary of codes, which is the one ClickBench
    /// produces and the one that was falling through ninety seven thousand times a query.
    #[test]
    fn a_string_function_over_a_column_that_is_read_rather_than_held_stays_vectorized() {
        let values = ["Ärger", "b", "", "Straße", "http://EXAMPLE.com/Q"];
        let kept = Kept(values.iter().map(|text| text.as_bytes().to_vec()).collect());
        let read = Vector::external_text(LogicalType::Varchar, Arc::new(kept))
            .expect("the source is text");
        let coded = Vector::dictionary(vec![4, 0, 2, 1, 3, 0, 4], read.clone())
            .expect("every code names a value");
        for arg in [read, coded] {
            for (name, returns) in [
                ("lower", LogicalType::Varchar),
                ("upper", LogicalType::Varchar),
                ("length", LogicalType::BigInt),
                ("strlen", LogicalType::BigInt),
            ] {
                let form = arg.form();
                let taken = unary(name, &arg, &returns, arg.len())
                    .expect("the call is written")
                    .unwrap_or_else(|| panic!("{name} on {form:?} took the row at a time path"));
                let want = oracle(name, std::slice::from_ref(&arg), &returns)
                    .expect("the row at a time path answers");
                assert_eq!(format!("{taken:?}"), format!("{want:?}"), "{name} on {form:?}");
            }
        }
    }

    /// A `LIKE` over codes that repeat into a column that is read answers once per distinct code,
    /// and the rows get what the row at a time path gives them, negated or not.
    #[test]
    fn a_like_over_repeating_codes_into_a_read_column_agrees_with_the_row_at_a_time_path() {
        let values = ["USA:2005", "Japan:2007", "(USA) (TV)", "", "Japan:1999 (worldwide)"];
        let kept = Kept(values.iter().map(|text| text.as_bytes().to_vec()).collect());
        let read = Vector::external_text(LogicalType::Varchar, Arc::new(kept))
            .expect("the source is text");
        let codes: Vec<u32> = (0..40_u32).map(|row| (row * 7 + row / 3) % 5).collect();
        let rows = codes.len();
        let coded = Vector::dictionary(codes, read).expect("every code names a value");
        for name in ["~~", "!~~"] {
            for spelling in ["%(USA)%", "Japan:%200%", "%worldwide%", "USA:%", "%"] {
                let pattern =
                    Vector::constant(LogicalType::Varchar, Value::Varchar(spelling.into()), rows);
                let taken = like_of(name, None, &coded, &pattern, &LogicalType::Boolean, rows)
                    .expect("the call is written")
                    .unwrap_or_else(|| panic!("{name} {spelling} took the row at a time path"));
                let want = oracle(name, &[coded.clone(), pattern], &LogicalType::Boolean)
                    .expect("the row at a time path answers");
                assert_eq!(format!("{taken:?}"), format!("{want:?}"), "{name} {spelling}");
            }
        }
    }

    /// `substring` with a start and a length that are literals, over every shape a text column
    /// comes in, has a loop and answers what the row at a time path answers. The starts and lengths
    /// cover the negative cases, which count from the end and backwards, and the values cover text
    /// that is not ASCII, which is the one case where a character is not a byte.
    #[test]
    fn substring_with_a_literal_start_and_length_agrees_with_the_row_at_a_time_path() {
        let values = ["Ärger", "b", "", "Straße", "13-715-945-6730", "日本語のテキスト"];
        let kept = Kept(values.iter().map(|text| text.as_bytes().to_vec()).collect());
        let read = Vector::external_text(LogicalType::Varchar, Arc::new(kept))
            .expect("the source is text");
        let coded = Vector::dictionary(vec![4, 0, 2, 1, 3, 5, 4], read.clone())
            .expect("every code names a value");
        let held = Vector::from_values(
            LogicalType::Varchar,
            &values.iter().map(|text| Value::Varchar((*text).into())).collect::<Vec<_>>(),
        )
        .expect("builds");
        let mut rng = Rng(0x5eed_0f5b_57e1_0001);
        let sampled = sample(&LogicalType::Varchar, 96, 7, &mut rng);
        let mut columns = vec![read, coded];
        columns.extend(forms(&held));
        columns.extend(forms(&sampled));
        let whole =
            |at: i64, rows: usize| Vector::constant(LogicalType::BigInt, Value::BigInt(at), rows);
        for arg in columns {
            let rows = arg.len();
            for start in [-9, -2, -1, 0, 1, 2, 3, 7] {
                let begin = whole(start, rows);
                if arg.form() != Form::Constant {
                    let taken = substring_of(&[&arg, &begin], &LogicalType::Varchar, rows)
                        .expect("the call is written");
                    assert!(
                        taken.is_some(),
                        "substring on {:?} took the row at a time path",
                        arg.form()
                    );
                }
                agrees("substring", &[arg.clone(), begin.clone()], &LogicalType::Varchar);
                for length in [-3, -1, 0, 1, 2, 5, 40] {
                    let args = [arg.clone(), begin.clone(), whole(length, rows)];
                    agrees("substring", &args, &LogicalType::Varchar);
                }
            }
        }
    }

    /// `left` and `right` with a literal count answer what the row at a time path answers over every
    /// shape a text column comes in, and every count that is not negative, a zero for `right` aside,
    /// has a loop. The negative counts, which keep all but that many characters, are covered too.
    #[test]
    fn left_and_right_with_a_literal_count_agree_with_the_row_at_a_time_path() {
        let values = ["Ärger", "b", "", "Straße", "13-715-945-6730", "日本語のテキスト"];
        let kept = Kept(values.iter().map(|text| text.as_bytes().to_vec()).collect());
        let read = Vector::external_text(LogicalType::Varchar, Arc::new(kept))
            .expect("the source is text");
        let coded = Vector::dictionary(vec![4, 0, 2, 1, 3, 5, 4], read.clone())
            .expect("every code names a value");
        let mut rng = Rng(0x1eff_0f5b_57e1_0002);
        let sampled = sample(&LogicalType::Varchar, 96, 7, &mut rng);
        let mut columns = vec![read, coded];
        columns.extend(forms(&sampled));
        for arg in columns {
            let rows = arg.len();
            for count in [-99, -3, -1, 0, 1, 2, 3, 7, 99] {
                let count = Vector::constant(LogicalType::BigInt, Value::BigInt(count), rows);
                for name in ["left", "right"] {
                    let args = [arg.clone(), count.clone()];
                    agrees(name, &args, &LogicalType::Varchar);
                    let looped = count.constant_value().is_some_and(|held| match held {
                        Value::BigInt(at) => *at > 0 || (*at == 0 && name == "left"),
                        _ => false,
                    });
                    if looped && arg.form() != Form::Constant {
                        let taken = end_of(name, &args, &LogicalType::Varchar, rows)
                            .expect("the call is written");
                        assert!(taken.is_some(), "{name} on {:?} took the row path", arg.form());
                    }
                }
            }
        }
    }

    #[test]
    fn every_specialized_string_and_boolean_function_agrees_with_the_row_at_a_time_path() {
        let mut rng = Rng(0x1234_5eed_dead_beef);
        for nulls in [0, 7, 1] {
            let left = sample(&LogicalType::Varchar, 96, nulls, &mut rng);
            let right = sample(&LogicalType::Varchar, 96, nulls, &mut rng);
            for arg in forms(&left) {
                for name in ["length", "strlen"] {
                    agrees(name, std::slice::from_ref(&arg), &LogicalType::BigInt);
                }
                for name in ["lower", "upper"] {
                    agrees(name, std::slice::from_ref(&arg), &LogicalType::Varchar);
                }
            }
            for (one, other) in pairings(&left, &right) {
                agrees("||", &[one, other], &LogicalType::Varchar);
            }
            // One of each pattern shape, so that the compiled form and the general walk are both
            // checked against the walk the oracle always takes. Through `pairings` because a text
            // that is a dictionary has a loop of its own now, and per #288 the form a ClickBench
            // string column actually arrives in is that one and not the flat one.
            for spelling in ["google", "goo%", "%gle", "%oog%", "g_ogle", "%g%l%", "%", ""] {
                // A flat column of the one spelling, and `pairings` is what makes it constant. A
                // pattern that arrives here already constant would ask `pairings` for constant
                // against constant, which is the one pair it leaves out.
                let column = vec![Value::Varchar(spelling.into()); 96];
                let pattern = Vector::from_values(LogicalType::Varchar, &column).expect("builds");
                for name in ["~~", "!~~", "~~*", "!~~*"] {
                    for (text, pattern) in pairings(&left, &pattern) {
                        agrees(name, &[text, pattern], &LogicalType::Boolean);
                    }
                }
            }
            let flags = sample(&LogicalType::Boolean, 96, nulls, &mut rng);
            for arg in forms(&flags) {
                agrees("not", std::slice::from_ref(&arg), &LogicalType::Boolean);
            }
        }
    }

    /// Every part, on both the types that have a loop, against the row at a time path.
    ///
    /// The part is what decides which piece of calendar arithmetic runs, so a test that only asks
    /// for the minute is a test of one branch out of twenty. An era does not truncate and both
    /// paths have to refuse it with the same words, which is a thing `agrees` checks for free.
    #[test]
    fn every_part_of_a_date_agrees_with_the_row_at_a_time_path() {
        const PARTS: &[&str] = &[
            "year",
            "month",
            "day",
            "hour",
            "minute",
            "second",
            "millisecond",
            "microsecond",
            "week",
            "quarter",
            "dayofweek",
            "isodow",
            "dayofyear",
            "decade",
            "century",
            "millennium",
            "era",
            "isoyear",
            "yearweek",
        ];
        let mut rng = Rng(0xdead_beef_1234_5eed);
        for nulls in [0, 7, 1] {
            for ty in [LogicalType::Date, LogicalType::Timestamp] {
                let when = sample(&ty, 96, nulls, &mut rng);
                for spelling in PARTS {
                    let part = Vector::constant(
                        LogicalType::Varchar,
                        Value::Varchar((*spelling).to_owned()),
                        96,
                    );
                    for arg in forms(&when) {
                        agrees("date_part", &[part.clone(), arg.clone()], &LogicalType::BigInt);
                        agrees("date_trunc", &[part.clone(), arg], &ty);
                    }
                }
            }
        }
    }

    /// A part that changes from row to row has no loop, the same way a `LIKE` pattern that changes
    /// from row to row has none, and it still has to be right.
    #[test]
    fn a_part_that_varies_per_row_is_still_right() {
        let part = Vector::from_values(
            LogicalType::Varchar,
            &[Value::Varchar("minute".into()), Value::Varchar("hour".into())],
        )
        .expect("two rows");
        let when = Vector::from_values(
            LogicalType::Timestamp,
            &[Value::Timestamp(13 * 3_600_000_000 + 45 * 60_000_000), Value::Timestamp(0)],
        )
        .expect("two rows");
        let found =
            call("date_part", &[part, when], &LogicalType::BigInt, None).expect("two parts");
        assert_eq!(found.value_at(0), Value::BigInt(45));
        assert_eq!(found.value_at(1), Value::BigInt(0));
    }

    /// A pattern that changes from row to row is legal SQL and has no loop, so it has to come out
    /// right through the fallback and it has to say that it did.
    #[test]
    fn a_pattern_that_varies_per_row_is_still_right_and_says_so() {
        let text = Vector::from_values(
            LogicalType::Varchar,
            &[Value::Varchar("google".into()), Value::Varchar("goggle".into())],
        )
        .expect("two rows");
        let pattern = Vector::from_values(
            LogicalType::Varchar,
            &[Value::Varchar("goo%".into()), Value::Varchar("goo%".into())],
        )
        .expect("two rows");
        // The counters are per thread in a test build, so this reads its own and nothing else's.
        let before = fallback::count(Kernel::Scalar, Form::Flat, Form::Flat);
        agrees("~~", &[text, pattern], &LogicalType::Boolean);
        assert!(fallback::count(Kernel::Scalar, Form::Flat, Form::Flat) > before);
    }

    /// Two dictionaries side by side, and a packed column, are what a filtered scan hands an
    /// expression over its narrow integer columns. No pairing has a mapping on both sides or reads
    /// packed bits, so one side is opened and the loop runs rather than a `Value` per row.
    #[test]
    fn integer_arithmetic_over_dictionaries_and_packed_runs_has_a_loop() {
        let small = |values: &[i16]| {
            Vector::from_values(
                LogicalType::SmallInt,
                &values.iter().map(|&value| Value::SmallInt(value)).collect::<Vec<_>>(),
            )
            .expect("small integers")
        };
        let one = Vector::dictionary(vec![0, 1, 1, 2], small(&[-1, 4, 7])).expect("codes");
        let other = Vector::dictionary(vec![2, 0, 1, 1], small(&[3, 0, 9])).expect("codes");
        // 900, 901, 903 and 900, as two bit codes over a base of 900.
        let packed =
            Vector::packed(LogicalType::SmallInt, vec![0b11_0100], 2, 900, 4).expect("packs");
        assert_eq!(packed.form(), Form::BitPacked);
        for args in [[one.clone(), other.clone()], [packed.clone(), other], [one, packed]] {
            let forms = (args[0].form(), args[1].form());
            let before = fallback::count(Kernel::Scalar, forms.0, forms.1);
            agrees("+", &args, &LogicalType::SmallInt);
            let sum = call("+", &args, &LogicalType::SmallInt, None).expect("adds");
            assert_eq!(sum.len(), 4);
            assert_eq!(fallback::count(Kernel::Scalar, forms.0, forms.1), before);
        }
    }

    #[test]
    fn a_date_with_days_added_has_a_loop_and_keeps_the_range_check() {
        let epoch = Vector::constant(LogicalType::Date, Value::Date(0), 3);
        let days = Vector::from_values(
            LogicalType::Integer,
            &[Value::Integer(15_887), Value::Null, Value::Integer(-3)],
        )
        .expect("days");
        let before = fallback::count(Kernel::Scalar, Form::Constant, Form::Flat);
        agrees("+", &[epoch.clone(), days.clone()], &LogicalType::Date);
        agrees("+", &[days.clone(), epoch.clone()], &LogicalType::Date);
        agrees("-", &[epoch.clone(), days], &LogicalType::Date);
        assert_eq!(fallback::count(Kernel::Scalar, Form::Constant, Form::Flat), before);
        let far = Vector::from_values(LogicalType::Integer, &[Value::Integer(i32::MAX)])
            .expect("one day count");
        let one = Vector::constant(LogicalType::Date, Value::Date(0), 1);
        agrees("+", &[one, far], &LogicalType::Date);
    }

    /// The 64 bit sides of a widened decimal sum or difference give what casting both and calling
    /// `+` or `-` gives, at the ends of 18 digits, with a null on either side, and in a form other
    /// than flat.
    #[test]
    fn a_widened_decimal_sum_is_the_sum_of_the_casts() {
        let narrow = LogicalType::Decimal { width: 18, scale: 4 };
        let wide = LogicalType::Decimal { width: 19, scale: 4 };
        let most = 999_999_999_999_999_999_i64;
        let side = |values: Vec<i64>, valid: &[bool]| {
            Vector::flat(narrow.clone(), Data::Int64(values.into()))
                .expect("a decimal run")
                .with_validity(Validity::from_run(valid))
        };
        let left = side(vec![most, -most, 12_345, 0, 7], &[true, true, true, false, true]);
        let right = side(vec![-most, most, -9, 4, 0], &[true, true, true, true, false]);
        let constant = Vector::constant(narrow.clone(), left.value_at(0), 5);
        for (name, written) in [("__brew_widened_add", "+"), ("__brew_widened_subtract", "-")] {
            for args in [[left.clone(), right.clone()], [constant.clone(), right.clone()]] {
                agrees(name, &args, &wide);
                let widen = |side: &Vector| cast(side, &wide, false).expect("widens");
                let expected = call(written, &[widen(&args[0]), widen(&args[1])], &wide, None);
                let answer = call(name, &args, &wide, None).expect("answers");
                assert_eq!(format!("{answer:?}"), format!("{:?}", expected.expect("answers")));
            }
        }
    }

    /// The seconds and the days under the benchmark view's times can come out of a scan packed, and
    /// both loops open that side once rather than handing every row over as a `Value`.
    #[test]
    fn a_stamp_or_a_date_moved_by_a_packed_count_has_a_loop() {
        // 900, 901, 903 and 900, as two bit codes over a base of 900.
        for ty in [LogicalType::Integer, LogicalType::BigInt] {
            let packed = Vector::packed(ty.clone(), vec![0b11_0100], 2, 900, 4).expect("packs");
            assert_eq!(packed.form(), Form::BitPacked);
            let stamp = Vector::constant(LogicalType::Timestamp, Value::Timestamp(7), 4);
            let before = fallback::count(Kernel::Scalar, Form::Constant, Form::BitPacked);
            let args = [stamp, packed.clone()];
            agrees("__brew_stamp_seconds", &args, &LogicalType::Timestamp);
            let moved =
                call("__brew_stamp_seconds", &args, &LogicalType::Timestamp, None).expect("moves");
            assert_eq!(moved.value_at(2), Value::Timestamp(7 + 903 * 1_000_000));
            if ty == LogicalType::Integer {
                let epoch = Vector::constant(LogicalType::Date, Value::Date(0), 4);
                agrees("+", &[epoch, packed], &LogicalType::Date);
            }
            assert_eq!(fallback::count(Kernel::Scalar, Form::Constant, Form::BitPacked), before);
        }
    }

    /// The one pass without a branch answers the run only when no row in it is one the careful way
    /// would answer differently, so an infinity, a count past the exact doubles or a sum past either
    /// end anywhere in a run still comes out the way the row at a time call has it.
    #[test]
    fn a_stamp_moved_by_seconds_agrees_at_the_edges() {
        let exact = (1_i64 << 53) / 1_000_000;
        let stamps = [0, 7, i64::MAX, -i64::MAX, i64::MAX - 2_000_000, -9_223_372_022_400_000_000];
        let counts = [0, 1, -1, exact, exact + 1, -exact - 1, 3_600];
        for stamp in stamps {
            let stamp = Vector::constant(LogicalType::Timestamp, Value::Timestamp(stamp), 7);
            let values: Vec<Value> = counts.iter().map(|&count| Value::BigInt(count)).collect();
            let count = Vector::from_values(LogicalType::BigInt, &values).expect("counts");
            agrees("__brew_stamp_seconds", &[stamp.clone(), count], &LogicalType::Timestamp);
            for &one in &counts {
                let values: Vec<Value> = (0..7).map(|_| Value::BigInt(one)).collect();
                let count = Vector::from_values(LogicalType::BigInt, &values).expect("counts");
                agrees("__brew_stamp_seconds", &[stamp.clone(), count], &LogicalType::Timestamp);
            }
        }
    }

    #[test]
    fn a_call_where_every_argument_is_constant_costs_one_call() {
        let left = Vector::constant(LogicalType::Integer, Value::Integer(3), 1024);
        let right = Vector::constant(LogicalType::Integer, Value::Integer(4), 1024);
        let sum = call("+", &[left, right], &LogicalType::Integer, None).expect("adds");
        assert_eq!(sum.form(), Form::Constant);
        assert_eq!(sum.len(), 1024);
        assert_eq!(sum.value_at(1000), Value::Integer(7));
    }

    /// An empty batch is still a call, and a plan that hands one down often hands down a lot of
    /// them. TPC-H q19 does it 624 times for `-` and again for `*`, and every one of those used to
    /// be counted as work the row at a time path had to do, which made the ledger read as if a
    /// third of the scalar fallbacks in the whole benchmark were real.
    #[test]
    fn a_call_on_an_empty_batch_costs_nothing_and_says_so() {
        for forms in [
            vec![
                Vector::constant(LogicalType::Integer, Value::Integer(3), 0),
                Vector::constant(LogicalType::Integer, Value::Integer(4), 0),
            ],
            vec![
                Vector::from_values(LogicalType::Integer, &[]).expect("no rows"),
                Vector::constant(LogicalType::Integer, Value::Integer(4), 0),
            ],
        ] {
            let left = forms[0].form();
            let right = forms[1].form();
            let before = fallback::count(Kernel::Scalar, left, right);
            let sum = call("+", &forms, &LogicalType::Integer, None).expect("adds nothing");
            assert_eq!(sum.len(), 0);
            assert_eq!(fallback::count(Kernel::Scalar, left, right), before);
        }
    }

    /// A dictionary's nulls come from the vector it points at rather than from its own validity,
    /// and the code at a null position still indexes a real entry. This was the property that made
    /// falling through to the row at a time path safe, and it is the property the loop needs now
    /// that there is one.
    #[test]
    fn a_dictionary_argument_reads_its_nulls_from_the_values() {
        let values = Vector::from_values(
            LogicalType::Integer,
            &[Value::Null, Value::Integer(5), Value::Integer(6)],
        )
        .expect("three values");
        let codes = Vector::dictionary(vec![0, 1, 2, 1, 0], values).expect("a dictionary");
        let ten = Vector::constant(LogicalType::Integer, Value::Integer(10), 5);
        let sum = call("+", &[codes, ten], &LogicalType::Integer, None).expect("adds");
        assert_eq!(sum.value_at(0), Value::Null);
        assert_eq!(sum.value_at(1), Value::Integer(15));
        assert_eq!(sum.value_at(4), Value::Null);
    }

    /// The two the ClickBench entry is written in terms of. The days are the ones the real data
    /// holds, since the whole point of these is that the column stores an integer and every query
    /// in the set reads a date.
    #[test]
    fn a_number_becomes_a_date_and_a_timestamp() {
        assert_eq!(
            called("make_date", &[Value::Integer(16_000)], &LogicalType::Date),
            Value::Date(16_000)
        );
        assert_eq!(
            called(
                "make_date",
                &[Value::Integer(2013), Value::Integer(7), Value::Integer(1)],
                &LogicalType::Date
            ),
            Value::Date(days_from_civil(2013, 7, 1))
        );
        assert_eq!(
            called("epoch_ms", &[Value::BigInt(1_600_000_000_000)], &LogicalType::Timestamp),
            Value::Timestamp(1_600_000_000_000_000)
        );
        assert_eq!(
            called("epoch_ms", &[Value::BigInt(-1)], &LogicalType::Timestamp),
            Value::Timestamp(-1_000)
        );
    }

    /// The round trip check, which is the whole of the calendar this function needs. Thirty
    /// February is the case that a month length table would be written for.
    #[test]
    fn a_day_that_is_not_in_its_month_is_a_date_out_of_range() {
        for (year, month, day, written) in [
            (2013, 13, 1, "2013-13-1"),
            (2013, 2, 30, "2013-2-30"),
            (0, 0, 0, "0-0-0"),
            (2013, 7, 0, "2013-7-0"),
        ] {
            let error = call_values(
                "make_date",
                &[Value::Integer(year), Value::Integer(month), Value::Integer(day)],
                &LogicalType::Date,
                None,
            )
            .expect_err("a date that is not a date");
            assert_eq!(error.message(), format!("Date out of range: {written}"));
        }
        // The leap day itself is a date, which is the other half of the round trip check.
        assert_eq!(
            called(
                "make_date",
                &[Value::Integer(2024), Value::Integer(2), Value::Integer(29)],
                &LogicalType::Date
            ),
            Value::Date(days_from_civil(2024, 2, 29))
        );
    }

    /// Milliseconds so large that microseconds do not hold them, which is the one way this can fail
    /// on data that bound.
    #[test]
    fn milliseconds_that_do_not_fit_in_microseconds_say_which_two_units_they_are() {
        let error =
            call_values("epoch_ms", &[Value::BigInt(i64::MAX)], &LogicalType::Timestamp, None)
                .expect_err("that is not a timestamp");
        assert_eq!(error.message(), "Could not convert Timestamp(MS) to Timestamp(US)");
    }

    /// The loop and the row at a time path over the same column, including the nulls, since the
    /// date one hands back the argument's own run of bytes and a mistake there would be invisible
    /// in the values and wrong in the validity.
    #[test]
    fn the_loops_for_the_two_constructors_agree_with_the_row_at_a_time_path() {
        let days = Vector::from_values(
            LogicalType::Integer,
            &[Value::Integer(0), Value::Null, Value::Integer(16_000), Value::Integer(-1)],
        )
        .expect("four days");
        for arg in forms(&days) {
            agrees("make_date", &[arg], &LogicalType::Date);
        }
        let millis = Vector::from_values(
            LogicalType::BigInt,
            &[Value::BigInt(0), Value::Null, Value::BigInt(1_600_000_000_000), Value::BigInt(-1)],
        )
        .expect("four stamps");
        for arg in forms(&millis) {
            agrees("epoch_ms", &[arg], &LogicalType::Timestamp);
        }
        let overflowing =
            Vector::from_values(LogicalType::BigInt, &[Value::BigInt(i64::MAX)]).expect("one row");
        for arg in forms(&overflowing) {
            agrees("epoch_ms", &[arg], &LogicalType::Timestamp);
        }
    }

    /// The interval constructors and a timestamp moved by an interval, which is how the benchmark
    /// view turns a stored count of seconds into `EventTime`, on both paths and in every form,
    /// with a count too large to be an interval and a move past the last timestamp among them.
    #[test]
    fn the_loops_for_counted_intervals_and_moved_timestamps_agree_with_the_row_at_a_time_path() {
        let seconds = Vector::from_values(
            LogicalType::Double,
            &[Value::Double(1_373_000_000.0), Value::Null, Value::Double(2.7), Value::Double(-0.5)],
        )
        .expect("four counts");
        for arg in forms(&seconds) {
            agrees("to_seconds", &[arg], &LogicalType::Interval);
        }
        let days = Vector::from_values(
            LogicalType::BigInt,
            &[Value::BigInt(3), Value::Null, Value::BigInt(-40)],
        )
        .expect("three counts");
        for arg in forms(&days) {
            agrees("to_days", std::slice::from_ref(&arg), &LogicalType::Interval);
            agrees("to_months", &[arg], &LogicalType::Interval);
        }
        let huge = Vector::from_values(LogicalType::Double, &[Value::Double(1e300)]).expect("one");
        for arg in forms(&huge) {
            agrees("to_seconds", &[arg], &LogicalType::Interval);
        }
        let intervals = Vector::from_values(
            LogicalType::Interval,
            &[
                Value::Interval { months: 0, days: 0, micros: 1_373_000_000_000_000 },
                Value::Null,
                Value::Interval { months: 1, days: 1, micros: -5 },
                Value::Interval { months: 0, days: 0, micros: i64::MAX },
            ],
        )
        .expect("four intervals");
        let stamps = Vector::from_values(
            LogicalType::Timestamp,
            &[
                Value::Timestamp(0),
                Value::Timestamp(86_400_000_000),
                Value::Null,
                Value::Timestamp(-1),
            ],
        )
        .expect("four stamps");
        let epoch = Vector::constant(LogicalType::Timestamp, Value::Timestamp(0), 4);
        for interval in forms(&intervals) {
            for stamp in forms(&stamps).into_iter().chain([epoch.clone()]) {
                let pair = [stamp.clone(), interval.clone()];
                agrees("+", &pair, &LogicalType::Timestamp);
                agrees("-", &pair, &LogicalType::Timestamp);
                agrees("+", &[interval.clone(), stamp], &LogicalType::Timestamp);
            }
        }
    }

    #[test]
    fn an_empty_call_is_an_empty_answer() {
        let empty = Vector::from_values(LogicalType::Integer, &[]).expect("no rows");
        let sum = call("+", &[empty.clone(), empty], &LogicalType::Integer, None).expect("adds");
        assert_eq!(sum.len(), 0);
        assert_eq!(sum.validity(), &Validity::AllValid);
    }

    /// The one case where a native operation on the run's own width and the oracle's trip through
    /// `i128` could disagree, written down so that it stays checked.
    #[test]
    fn the_smallest_value_of_a_type_modulo_negative_one_is_zero_on_both_paths() {
        let left =
            Vector::from_values(LogicalType::TinyInt, &[Value::TinyInt(i8::MIN)]).expect("one row");
        let right = Vector::constant(LogicalType::TinyInt, Value::TinyInt(-1), 1);
        agrees("%", &[left.clone(), right.clone()], &LogicalType::TinyInt);
        let answer = call("%", &[left, right], &LogicalType::TinyInt, None).expect("modulo");
        assert_eq!(answer.value_at(0), Value::TinyInt(0));
    }
}
