//! JSON functions and paths over the shared conversion representation.
use brew_common::{Error, Field, LogicalType, Result, SessionTimeZone, Value};
pub use brew_functions_common::json::{
    Document, Malformed, cast_from_json, cast_to_json, cast_to_jsonb, cast_typed, cast_vector,
    checked, read, to_json, valid,
};
use brew_functions_common::json::{
    NULL_KEY, Node, Reading, Style, document, read_into, strict_text, string_text, type_name,
    value_text,
};
use brew_vector::Vector;
pub mod scan;
/// works out from the structure and hands over as the type of the answer.
pub const TRANSFORMS: &[&str] =
    &["json_transform", "json_transform_strict", "from_json", "from_json_strict"];

/// Calls one of the [`TRANSFORMS`] on one row, and nothing for a name that is not one of them.
fn transform(name: &str, args: &[Value], returns: &LogicalType) -> Result<Option<Value>> {
    if !TRANSFORMS.contains(&name) {
        return Ok(None);
    }
    let Some(Value::Varchar(text)) = args.first() else { return Ok(Some(Value::Null)) };
    let document = document(text)?;
    if *returns == LogicalType::Null {
        return Ok(Some(Value::Null));
    }
    let reading = if name.ends_with("_strict") { Reading::Strict } else { Reading::Lenient };
    match document.convert(0, returns, reading) {
        Ok(value) => Ok(Some(value)),
        // The pin raises a key it cannot read as it is, where anything else it reports as input.
        Err(error) if error.message().ends_with(NULL_KEY) => Err(error),
        Err(error) => Err(Error::invalid_input(error.message())),
    }
}

/// The type a structure given to `json_transform` names, where an array of one element is a list
/// of it, an object is a struct with a field for each key, and a string is a type name, which
/// `named` reads.
///
/// # Errors
///
/// A malformed structure and the pin's refusals of one that names no type, and what `named`
/// reports for a type name it does not know.
pub fn structure_type(
    text: &str,
    named: &mut dyn FnMut(&str) -> Result<LogicalType>,
) -> Result<LogicalType> {
    document(text)?.structure_type(0, named)
}

/// One step of a `$` path.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Step {
    Key(String),
    /// `[n]`, counted from the front.
    Index(u64),
    /// `[-n]` or `[#-n]`, counted from the back.
    Back(u64),
    /// `[#]`, which is one past the end and so never there.
    Append,
}

/// What reading a key gave: how many bytes it took, whether it was recursive and the key, where
/// the key `*` is the wildcard.
struct KeyRead {
    taken: usize,
    recursive: bool,
    key: String,
}

impl KeyRead {
    fn wild(&self) -> bool {
        self.key == "*"
    }
}

fn read_key(bytes: &[u8], from: usize) -> Option<KeyRead> {
    let end = bytes.len();
    let mut at = from;
    if bytes[at] == b'*' {
        let double = at + 1 != end && bytes[at + 1] == b'*';
        return Some(KeyRead {
            taken: if double { 2 } else { 1 },
            recursive: double,
            key: "*".into(),
        });
    }
    let mut recursive = false;
    if bytes[at] == b'.' {
        let next = bytes.get(at + 1).copied().unwrap_or(0);
        if next == b'*' {
            return Some(KeyRead { taken: 2, recursive: true, key: "*".into() });
        }
        if next == b'[' {
            return Some(KeyRead { taken: 1, recursive: true, key: "*".into() });
        }
        at += 1;
        recursive = true;
    }
    if at == end {
        return None;
    }
    let quoted = bytes[at] == b'"';
    if quoted {
        at += 1;
    }
    let before = at;
    let mut key = Vec::new();
    if quoted {
        let mut backslash = false;
        while at != end {
            if backslash {
                if bytes[at] != b'"' && bytes[at] != b'\\' {
                    key.push(b'\\');
                }
                backslash = false;
            } else if bytes[at] == b'"' {
                break;
            } else if bytes[at] == b'\\' {
                backslash = true;
                at += 1;
                continue;
            }
            key.push(bytes[at]);
            at += 1;
        }
        if at == end || backslash {
            return None;
        }
    } else {
        while at != end && bytes[at] != b'.' && bytes[at] != b'[' {
            at += 1;
        }
        key.extend_from_slice(&bytes[before..at]);
    }
    let mut taken = at - before;
    if taken == 0 {
        return None;
    }
    if quoted {
        taken += 2;
    }
    if recursive {
        taken += 1;
    }
    Some(KeyRead { taken, recursive, key: String::from_utf8_lossy(&key).into_owned() })
}

/// What an index in brackets is, with the reader moved past it as the pin's moves.
enum IndexRead {
    Wild,
    Step(Step),
}

fn read_index(bytes: &[u8], at: &mut usize) -> Option<IndexRead> {
    let end = bytes.len();
    if bytes[*at] == b'*' {
        *at += 1;
        if *at == end || bytes[*at] != b']' {
            return None;
        }
        *at += 1;
        return Some(IndexRead::Wild);
    }
    let mut back = false;
    if bytes[*at] == b'#' {
        *at += 1;
        if *at == end {
            return None;
        }
        if bytes[*at] == b']' {
            *at += 1;
            return Some(IndexRead::Step(Step::Append));
        }
        if bytes[*at] != b'-' {
            return None;
        }
    }
    if bytes[*at] == b'-' {
        *at += 1;
        back = true;
    }
    let before = *at;
    let mut index: u64 = 0;
    let mut cursor = *at;
    for _ in 0..19 {
        if cursor == end {
            return None;
        }
        if bytes[cursor] == b']' {
            break;
        }
        let digit = bytes[cursor].wrapping_sub(b'0');
        if digit > 9 {
            return None;
        }
        index = index * 10 + u64::from(digit);
        cursor += 1;
    }
    let length = cursor - before;
    if length == 0 || index == u64::MAX {
        return None;
    }
    *at = cursor + 1;
    Some(IndexRead::Step(if back { Step::Back(index) } else { Step::Index(index) }))
}

/// The pin's refusal of a path, which names it from the byte it gave up at.
fn path_error(bytes: &[u8], at: usize, binder: bool) -> Error {
    let message = format!(
        "JSON path error near '{}'",
        String::from_utf8_lossy(&bytes[at.saturating_sub(1)..])
    );
    if binder { Error::binder(message) } else { Error::invalid_input(message) }
}

/// The steps of a `$` path and whether it has a wildcard, refused the way the pin refuses one.
fn parse_path(path: &str, binder: bool) -> Result<(Vec<Step>, bool)> {
    let bytes = path.as_bytes();
    let mut at = 1;
    let mut steps = Vec::new();
    let mut wild = false;
    while at != bytes.len() {
        let byte = bytes[at];
        at += 1;
        if at == bytes.len() {
            return Err(path_error(bytes, at, binder));
        }
        match byte {
            b'.' => {
                let key = read_key(bytes, at).ok_or_else(|| path_error(bytes, at, binder))?;
                at += key.taken;
                if key.recursive || key.wild() {
                    wild = true;
                } else {
                    steps.push(Step::Key(key.key));
                }
            }
            b'[' => match read_index(bytes, &mut at) {
                Some(IndexRead::Wild) => wild = true,
                Some(IndexRead::Step(step)) => steps.push(step),
                None => return Err(path_error(bytes, at, binder)),
            },
            _ => return Err(path_error(bytes, at, binder)),
        }
    }
    Ok((steps, wild))
}

/// What a path argument means once it is written as one: the whole document, a pointer, or a `$`
/// path with its steps.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Path {
    Root,
    Pointer(String),
    Steps(Vec<Step>),
    /// A `$` path with a wildcard in it, kept as text since it is walked as text.
    Wild(String),
}

/// The path a path argument is, which is the pin's reading of one: nothing is the whole document,
/// a `/` is a pointer and a `$` a path, a number is an index, and anything else is a key, which is
/// a pointer to it when it has a quote in it.
///
/// # Errors
///
/// A `$` path the pin refuses, as a binder error when the path is a constant being bound and as an
/// invalid input error when it is a value met on a row.
fn path_of(path: &Value, binder: bool) -> Result<Option<Path>> {
    let text = match path {
        Value::Null => return Ok(None),
        Value::Varchar(text) => text.clone(),
        other if other.as_i64().is_some() => format!("$[{other}]"),
        other => other.to_string(),
    };
    Ok(Some(written_path(&text, binder)?))
}

fn written_path(text: &str, binder: bool) -> Result<Path> {
    if text.is_empty() {
        return Ok(Path::Root);
    }
    match text.as_bytes()[0] {
        b'/' => Ok(Path::Pointer(text.to_string())),
        b'$' => {
            let (steps, wild) = parse_path(text, binder)?;
            Ok(if wild { Path::Wild(text.to_string()) } else { Path::Steps(steps) })
        }
        _ if text.contains('"') => Ok(Path::Pointer(format!("/{text}"))),
        _ => written_path(&format!("$.\"{text}\""), binder),
    }
}

/// Whether a constant path argument has a wildcard in it, read at bind time, which decides that a
/// call answers a list of every match rather than one of them.
///
/// # Errors
///
/// The pin's binder error for a path it cannot read.
pub fn wild_path(path: &Value) -> Result<bool> {
    Ok(matches!(path_of(path, true)?, Some(Path::Wild(_))))
}

/// The position an array token of a pointer names, which is `0` or digits with no leading zero.
fn array_token(token: &[u8]) -> Option<usize> {
    if token.is_empty() || token.len() > 19 || token == b"-" {
        return None;
    }
    if token[0] == b'0' {
        return (token.len() == 1).then_some(0);
    }
    let mut number: u64 = 0;
    for &byte in token {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            return None;
        }
        number = number * 10 + u64::from(digit);
    }
    usize::try_from(number).ok()
}

/// The functions here, by name, which is every name `call` answers.
pub const NAMES: &[&str] = &[
    "json",
    "json_valid",
    "json_type",
    "json_array_length",
    "json_keys",
    "json_extract",
    "json_extract_path",
    "json_extract_string",
    "json_extract_path_text",
    "->>",
    "json_value",
    "json_exists",
];

/// What a function answers for one value it found.
fn answer(name: &str, document: &Document, at: Option<usize>) -> Value {
    let Some(at) = at else {
        return if name == "json_exists" { Value::Boolean(false) } else { Value::Null };
    };
    let node = &document.nodes[at];
    match name {
        "json_exists" => Value::Boolean(true),
        "json_type" => Value::Varchar(type_name(node).to_string()),
        "json_array_length" => Value::UBigInt(match node {
            Node::Array(children) => children.len() as u64,
            _ => 0,
        }),
        "json_keys" => Value::List {
            element: LogicalType::Varchar,
            values: match node {
                Node::Object(children) => {
                    children.iter().map(|(key, _)| Value::Varchar(key.clone())).collect()
                }
                _ => Vec::new(),
            },
        },
        "json_extract_string" | "json_extract_path_text" | "->>" => match node {
            Node::Null => Value::Null,
            Node::Str(text) => Value::Varchar(text.clone()),
            _ => Value::Varchar(document.written(at)),
        },
        "json_value" => match node {
            Node::Null | Node::Array(_) | Node::Object(_) => Value::Null,
            _ => Value::Varchar(document.written(at)),
        },
        _ => Value::Varchar(document.written(at)),
    }
}

/// The type one answer of a function is.
fn answer_type(name: &str) -> LogicalType {
    match name {
        "json_exists" | "json_valid" => LogicalType::Boolean,
        "json_type" | "json_extract_string" | "json_extract_path_text" | "->>" | "json_value" => {
            LogicalType::Varchar
        }
        "json_array_length" => LogicalType::UBigInt,
        "json_keys" => LogicalType::list(LogicalType::Varchar),
        _ => LogicalType::Json,
    }
}

/// Calls one of the functions here on one row, and nothing for a name that is not one of them.
///
/// `returns` says whether a constant path with a wildcard was bound, which answers a list of every
/// value the path picks: the call's type is a list of what one answer is then, where a list of paths
/// also answers a list but has a list for its argument.
///
/// # Errors
///
/// A malformed document, and a path a row holds that the pin refuses.
pub fn call(name: &str, args: &[Value], returns: &LogicalType) -> Result<Option<Value>> {
    if let Some(answer) = transform(name, args, returns)? {
        return Ok(Some(answer));
    }
    if let Some(answer) = whole(name, args)? {
        return Ok(Some(answer));
    }
    if let Some(answer) = edit(name, args)? {
        return Ok(Some(answer));
    }
    if !NAMES.contains(&name) {
        return Ok(None);
    }
    let Some(Value::Varchar(text)) = args.first() else {
        return Ok(Some(Value::Null));
    };
    if name == "json_valid" {
        return Ok(Some(Value::Boolean(valid(text))));
    }
    let document = document(text)?;
    let path = match args.get(1) {
        None => Path::Root,
        Some(Value::List { values, .. }) => {
            let element = answer_type(name);
            let mut answers = Vec::with_capacity(values.len());
            for path in values {
                let Some(path) = path_of(path, false)? else {
                    answers.push(Value::Null);
                    continue;
                };
                answers.push(answer(name, &document, document.find(&path)));
            }
            return Ok(Some(Value::List { element, values: answers }));
        }
        Some(path) => match path_of(path, false)? {
            Some(path) => path,
            None => return Ok(Some(Value::Null)),
        },
    };
    if name == "json" {
        return Ok(Some(Value::Varchar(document.minified())));
    }
    if let Path::Wild(text) = &path {
        if !matches!(returns, LogicalType::List(_)) || *returns == answer_type(name) {
            return Err(Error::invalid_input(
                "JSON path cannot contain wildcards if the path is not a constant parameter",
            ));
        }
        let values =
            document.every(text).into_iter().map(|at| answer(name, &document, Some(at))).collect();
        return Ok(Some(Value::List { element: answer_type(name), values }));
    }
    Ok(Some(answer(name, &document, document.find(&path))))
}

/// The functions that make a document out of values of any type, which need the types and not only
/// the values, since a string and a `JSON` are both held as text and are written differently.
pub const BUILDERS: &[&str] =
    &["to_json", "json_quote", "array_to_json", "row_to_json", "json_array", "json_object"];

/// Calls one of the [`BUILDERS`] on one row, and nothing for a name that is not one of them.
///
/// `to_json` and the two that check their argument answer null for a null, where `json_array`
/// writes a null as `null` and `json_object` refuses one as a key.
///
/// # Errors
///
/// A null key, and a value that cannot be written as text.
pub fn build(
    name: &str,
    args: &[Value],
    types: &[LogicalType],
    zone: Option<SessionTimeZone>,
) -> Result<Option<Value>> {
    if !BUILDERS.contains(&name) {
        return Ok(None);
    }
    let mut out = String::new();
    match name {
        "json_array" => {
            out.push('[');
            for (index, (value, ty)) in args.iter().zip(types).enumerate() {
                if index > 0 {
                    out.push(',');
                }
                value_text(value, ty, zone, &mut out)?;
            }
            out.push(']');
        }
        "json_object" => {
            out.push('{');
            // row at a time: not rows at all, the key and value pairs of one call's arguments.
            for (index, pair) in args.chunks(2).zip(types.chunks(2)).enumerate() {
                let ([key, value], [_, ty]) = pair else { continue };
                let Value::Varchar(key) = key else {
                    return Err(Error::invalid_input("JSON key cannot be NULL"));
                };
                if index > 0 {
                    out.push(',');
                }
                string_text(key, &mut out);
                out.push(':');
                value_text(value, ty, zone, &mut out)?;
            }
            out.push('}');
        }
        _ => match (args, types) {
            ([Value::Null], _) | ([], _) => return Ok(Some(Value::Null)),
            ([value, ..], [ty, ..]) => value_text(value, ty, zone, &mut out)?,
            _ => return Ok(Some(Value::Null)),
        },
    }
    Ok(Some(Value::Varchar(out)))
}

/// Calls one of the [`BUILDERS`] on a batch, and nothing for a name that is not one of them.
///
/// # Errors
///
/// What [`build`] reports.
pub fn build_vectors<V: AsRef<Vector>>(
    name: &str,
    args: &[V],
    zone: Option<SessionTimeZone>,
) -> Option<Result<Vector>> {
    if !BUILDERS.contains(&name) {
        return None;
    }
    let types: Vec<LogicalType> =
        args.iter().map(|arg| arg.as_ref().logical_type().clone()).collect();
    let rows = args.first().map_or(1, |arg| arg.as_ref().len());
    let answer = (|| {
        let mut row = Vec::with_capacity(args.len());
        let mut values = Vec::with_capacity(rows);
        // row at a time: each row is a document written whole from values of any type.
        for index in 0..rows {
            row.clear();
            for arg in args {
                row.push(arg.as_ref().try_value_at(index)?);
            }
            values.push(build(name, &row, &types, zone)?.unwrap_or(Value::Null));
        }
        Vector::from_values(LogicalType::Json, &values)
    })();
    Some(answer)
}

/// The functions that read whole documents and answer one, or answer something about them, which
/// [`call`] answers along with the ones that take a path.
pub const WHOLE: &[&str] = &[
    "json_merge_patch",
    "json_deep_merge",
    "json_merge_patch_diff",
    "json_pretty",
    "json_normalize",
    "json_strip_nulls",
    "json_contains",
    "json_structure",
];

/// One of the [`WHOLE`] functions on one row, and nothing for a name that is not one of them.
fn whole(name: &str, args: &[Value]) -> Result<Option<Value>> {
    if !WHOLE.contains(&name) {
        return Ok(None);
    }
    let text = |value: &Value| match value {
        Value::Varchar(text) => Some(text.clone()),
        _ => None,
    };
    let answer = match (name, args) {
        ("json_merge_patch" | "json_deep_merge", [first, rest @ ..]) => {
            let mut merged: Option<(Document, usize)> = match text(first) {
                Some(first) => Some((document(&first)?, 0)),
                None => None,
            };
            for patch in rest {
                let patch = match text(patch) {
                    Some(patch) => document(&patch)?,
                    None => {
                        merged = None;
                        continue;
                    }
                };
                merged = Some(match merged {
                    None => (patch, 0),
                    Some((original, root)) => {
                        let (mut joined, patched) = joined(original, &patch);
                        let root = if name == "json_merge_patch" {
                            joined.merge_patch(root, patched)
                        } else {
                            joined.deep_merge(root, patched)
                        };
                        (joined, root)
                    }
                });
            }
            merged.map(|(document, root)| Value::Varchar(document.written(root)))
        }
        ("json_merge_patch_diff", [old, new]) => match (text(old), text(new)) {
            (_, None) => None,
            (None, Some(new)) => Some(Value::Varchar(document(&new)?.minified())),
            (Some(old), Some(new)) => {
                let new = document(&new)?;
                let (mut joined, new) = joined(document(&old)?, &new);
                let root = joined.diff(0, new);
                Some(Value::Varchar(joined.written(root)))
            }
        },
        ("json_contains", [haystack, needle]) => match (text(haystack), text(needle)) {
            (Some(haystack), Some(needle)) => {
                let needle = document(&needle)?;
                let (joined, needle) = joined(document(&haystack)?, &needle);
                Some(Value::Boolean((0..needle).any(|at| joined.fuzzy(at, needle))))
            }
            _ => None,
        },
        (_, [only]) => match text(only) {
            None => None,
            Some(only) => {
                let document = document(&only)?;
                let mut out = String::new();
                match name {
                    "json_pretty" => {
                        document.write_styled(0, Style { pretty: true, strip: false }, &mut out);
                    }
                    "json_strip_nulls" => {
                        document.write_styled(0, Style { pretty: false, strip: true }, &mut out);
                    }
                    "json_normalize" => {
                        let mut document = document;
                        document.sort_keys();
                        out = document.minified();
                    }
                    _ => out = document.structure(),
                }
                Some(Value::Varchar(out))
            }
        },
        _ => None,
    };
    Ok(Some(answer.unwrap_or(Value::Null)))
}

/// The functions that change one place in a document: `json_set` writes a value there whether or
/// not there was one, `json_insert` only where there was none, `json_replace` only where there was
/// one, and `json_remove` takes it out.
pub const EDITS: &[&str] = &["json_set", "json_insert", "json_replace", "json_remove"];

/// Which of the [`EDITS`] a call is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Edit {
    Set,
    Insert,
    Replace,
    Remove,
}

impl Edit {
    /// Whether the edit makes the containers missing on the way to the place it writes, the way
    /// SQLite does, which an edit that only touches what is there does not.
    fn creates(self) -> bool {
        matches!(self, Self::Set | Self::Insert)
    }
}

/// One of the [`EDITS`] on one row, and nothing for a name that is not one of them.
///
/// The place is the pin's: nothing is the whole document, a `/` starts a JSON pointer, a `$` a
/// path, and anything else is the one key it spells. A path with a wildcard is refused, and so is
/// one the pin cannot read, both when a row reaches them and not when the call is bound, so that a
/// `TRY` around the call catches them.
fn edit(name: &str, args: &[Value]) -> Result<Option<Value>> {
    let edit = match name {
        "json_set" => Edit::Set,
        "json_insert" => Edit::Insert,
        "json_replace" => Edit::Replace,
        "json_remove" => Edit::Remove,
        _ => return Ok(None),
    };
    let mut texts = Vec::with_capacity(args.len());
    for arg in args {
        match arg {
            Value::Varchar(text) => texts.push(text.as_str()),
            _ => return Ok(Some(Value::Null)),
        }
    }
    let (place, mut document, value) = match texts[..] {
        [document_text, place] => (place, document(document_text)?, 0),
        [document_text, place, value] => {
            let value = document(value)?;
            let (joined, value) = joined(document(document_text)?, &value);
            (place, joined, value)
        }
        _ => return Ok(Some(Value::Null)),
    };
    let root = if place.is_empty() {
        root_after(edit, value)
    } else if place.starts_with('/') {
        document.edit_pointer(place, edit, value);
        Some(0)
    } else {
        let steps = if place.starts_with('$') {
            let (steps, wild) = parse_path(place, false)?;
            if wild {
                return Err(Error::invalid_input(
                    "JSON path wildcards are not supported in JSON modification functions",
                ));
            }
            steps
        } else {
            vec![Step::Key(place.to_string())]
        };
        if steps.is_empty() {
            root_after(edit, value)
        } else {
            document.edit_steps(&steps, edit, value);
            Some(0)
        }
    };
    Ok(Some(root.map_or(Value::Null, |root| Value::Varchar(document.written(root)))))
}

/// The root once an edit at the whole document is made: a new one for a set or a replace, the same
/// one for an insert, since there is always a root, and none for a remove.
fn root_after(edit: Edit, value: usize) -> Option<usize> {
    match edit {
        Edit::Set | Edit::Replace => Some(value),
        Edit::Insert => Some(0),
        Edit::Remove => None,
    }
}

/// Where an array step lands in an array of `length` elements, which may be one past the end and
/// no further: `[#]` and `[-0]` are the end itself, and `[-n]` is `n` back from it.
fn landing(length: usize, step: &Step) -> Option<usize> {
    let at = match *step {
        Step::Index(index) => usize::try_from(index).ok()?,
        Step::Back(back) => length.checked_sub(usize::try_from(back).ok()?)?,
        Step::Append => length,
        Step::Key(_) => return None,
    };
    (at <= length).then_some(at)
}

/// A JSON pointer token where an array is, which is a whole number with no leading zero or the `-`
/// that is one past the end.
fn pointer_landing(length: usize, token: &str) -> Option<usize> {
    let at = if token == "-" { length } else { array_token(token.as_bytes())? };
    (at <= length).then_some(at)
}

/// An edit at a position in an array that is at most one past its end, and whether it changed
/// anything. Only a set and an insert write past the end, and only an insert leaves an element that
/// is there alone.
fn edit_item(items: &mut Vec<usize>, position: usize, edit: Edit, value: usize) -> bool {
    let there = position < items.len();
    match edit {
        Edit::Set | Edit::Insert if !there => items.push(value),
        Edit::Set | Edit::Replace if there => items[position] = value,
        Edit::Remove if there => {
            items.remove(position);
        }
        _ => return false,
    }
    true
}

/// Two documents in one, the second after the first, and where the second's root is now, so that a
/// value made out of both can point into either without copying.
fn joined(mut first: Document, second: &Document) -> (Document, usize) {
    let offset = first.nodes.len();
    first.nodes.extend(second.nodes.iter().map(|node| match node {
        Node::Array(children) => Node::Array(children.iter().map(|at| at + offset).collect()),
        Node::Object(children) => {
            Node::Object(children.iter().map(|(key, at)| (key.clone(), at + offset)).collect())
        }
        other => other.clone(),
    }));
    (first, offset)
}

/// Where one of a document's values comes from while a merge or a diff is put together: a slot
/// that is to hold the merge of a value, if there is one, with another.
type Pending = (usize, Option<usize>, usize);

/// An array, or an object, that a needle is being matched against: the needle's child it is on and,
/// for an array, the haystack's element that child is being tried against.
#[derive(Debug, Clone, Copy)]
struct Matching {
    haystack: usize,
    needle: usize,
    looking: usize,
    trying: usize,
}

/// What `json_structure` says one kind of value is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shape {
    Null,
    Boolean,
    UBigInt,
    BigInt,
    HugeInt,
    Double,
    Varchar,
    List,
    Struct,
}

impl Shape {
    fn of(node: &Node) -> Self {
        match node {
            Node::Null => Self::Null,
            Node::Bool(_) => Self::Boolean,
            Node::Unsigned(_) => Self::UBigInt,
            Node::Signed(_) => Self::BigInt,
            Node::Real(..) | Node::Raw(_) => Self::Double,
            Node::Str(_) => Self::Varchar,
            Node::Array(_) => Self::List,
            Node::Object(_) => Self::Struct,
        }
    }

    fn numeric(self) -> bool {
        matches!(self, Self::UBigInt | Self::BigInt | Self::HugeInt | Self::Double)
    }

    /// The number type two different ones meet at, where a signed and an unsigned one need a
    /// `HUGEINT` between them.
    fn widest(self, other: Self) -> Self {
        if self == Self::Double || other == Self::Double {
            Self::Double
        } else if self == Self::HugeInt
            || other == Self::HugeInt
            || matches!(
                (self, other),
                (Self::BigInt, Self::UBigInt) | (Self::UBigInt, Self::BigInt)
            )
        {
            Self::HugeInt
        } else {
            Self::BigInt
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Null => "NULL",
            Self::Boolean => "BOOLEAN",
            Self::UBigInt => "UBIGINT",
            Self::BigInt => "BIGINT",
            Self::HugeInt => "HUGEINT",
            Self::Double => "DOUBLE",
            Self::Varchar => "VARCHAR",
            Self::List => "LIST",
            Self::Struct => "STRUCT",
        }
    }
}

/// One kind of value seen at a place in a document, and for a list or a struct where its element or
/// its fields are described.
#[derive(Debug)]
struct Described {
    shape: Shape,
    element: Option<usize>,
    fields: Vec<(String, usize)>,
}

/// Every kind of value seen at one place, in the order they were first seen. More than one kind is
/// a `JSON` in the answer.
#[derive(Debug, Default)]
struct Place {
    kinds: Vec<Described>,
}

/// The places of a structure, the root first.
#[derive(Debug)]
struct Structure {
    places: Vec<Place>,
}

impl Structure {
    fn place(&mut self) -> usize {
        self.places.push(Place::default());
        self.places.len() - 1
    }

    /// The kind a value of a shape is at a place, which is the pin's rules: a null alone is replaced
    /// by what comes next, a null after anything is not recorded, and two numbers are one kind.
    fn kind(&mut self, place: usize, shape: Shape) -> usize {
        let kinds = &mut self.places[place].kinds;
        let fresh = Described { shape, element: None, fields: Vec::new() };
        if kinds.is_empty() {
            kinds.push(fresh);
            return 0;
        }
        if kinds.len() == 1 && kinds[0].shape == Shape::Null {
            kinds[0].shape = shape;
            return 0;
        }
        if shape == Shape::Null {
            return kinds.len() - 1;
        }
        for (index, kind) in kinds.iter_mut().enumerate() {
            if kind.shape == shape {
                return index;
            }
            if shape.numeric() && kind.shape.numeric() {
                kind.shape = shape.widest(kind.shape);
                return index;
            }
        }
        kinds.push(fresh);
        kinds.len() - 1
    }
}

/// One row of `json_each` or `json_tree`, in the order of the columns the pin gives them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// The key in its object, the index in its array as text, or nothing for the value the walk
    /// started at.
    pub key: Option<String>,
    /// The value written out.
    pub value: String,
    /// What `json_type` says the value is.
    pub kind: &'static str,
    /// The value written out when it is a scalar other than null.
    pub atom: Option<String>,
    /// Where the value sits in the pin's reading of the whole document, counting keys too.
    pub id: u64,
    /// The id of the container the value is in, which only `json_tree` says.
    pub parent: Option<u64>,
    /// The path to the value.
    pub fullkey: String,
    /// The path to the container the value is in.
    pub path: String,
}

/// The pin's refusal of a path `json_each` and `json_tree` cannot start from.
fn not_from_root() -> Error {
    Error::binder("JSON path must start with '$' for json_each/json_tree")
}

/// The rows `json_each` makes of a document, or `json_tree` when `tree` is set, starting at the
/// value a path picks, which is the whole document when there is no path.
///
/// `json_each` makes one row for each value inside the one the path picks, or one for that value
/// when it is a scalar. `json_tree` makes one for it and then one for everything under it, depth
/// first. A path that picks nothing makes no rows.
///
/// # Errors
///
/// A path that is not a `$` path or has a wildcard in it, as the pin's binder errors although the
/// pin raises them for each row, and a malformed document.
pub fn entries(document_text: &str, path: Option<&str>, tree: bool) -> Result<Vec<Entry>> {
    let base = match path {
        None => "$".to_string(),
        Some(text) => match written_path(text, true)? {
            Path::Wild(_) => {
                return Err(Error::binder(
                    "Wildcard JSON path not supported in json_each/json_tree",
                ));
            }
            Path::Root | Path::Pointer(_) => return Err(not_from_root()),
            Path::Steps(_) if text.starts_with('$') => text.to_string(),
            // A bare key, which the pin reads as the quoted key it stands for and then writes out
            // that way in every path it gives back.
            Path::Steps(_) => format!("$.\"{text}\""),
        },
    };
    let document = document(document_text)?;
    let Path::Steps(steps) = written_path(&base, true)? else {
        return Err(Error::internal("a json_each path that is not a $ path"));
    };
    let Some(start) = steps.iter().try_fold(0, |at, step| document.child(at, step)) else {
        return Ok(Vec::new());
    };
    let ids = document.yyjson_ids();
    let mut rows = Vec::new();
    let container = matches!(document.nodes[start], Node::Array(_) | Node::Object(_));
    if !container || tree {
        rows.push(document.entry(&ids, start, None, None, base.clone(), base.clone()));
    }
    if !container {
        return Ok(rows);
    }
    // The containers being walked, each with its own path and how far into it the walk is, so a
    // document a million deep is walked without recursing.
    let mut stack: Vec<(usize, String, usize)> = vec![(start, base, 0)];
    while let Some((parent, path, next)) = stack.last_mut() {
        let parent = *parent;
        let found = match &document.nodes[parent] {
            Node::Array(items) => items.get(*next).map(|&item| (None, item)),
            Node::Object(members) => members.get(*next).map(|(key, value)| (Some(key), *value)),
            _ => None,
        };
        let Some((key, child)) = found else {
            stack.pop();
            continue;
        };
        let index = *next;
        *next += 1;
        let path = path.clone();
        let mut fullkey = path.clone();
        let key = match key {
            Some(key) => {
                push_path_key(key, &mut fullkey);
                key.to_string()
            }
            None => {
                fullkey.push_str(&format!("[{index}]"));
                index.to_string()
            }
        };
        let above = tree.then(|| ids[parent]);
        rows.push(document.entry(&ids, child, Some(key), above, fullkey.clone(), path));
        if tree && matches!(document.nodes[child], Node::Array(_) | Node::Object(_)) {
            stack.push((child, fullkey, 0));
        }
    }
    Ok(rows)
}

/// Writes `.key` onto a path, quoting the key unless it is an ASCII letter followed by ASCII
/// letters, digits and underscores, which is when the pin leaves it bare.
fn push_path_key(key: &str, path: &mut String) {
    path.push('.');
    let bytes = key.as_bytes();
    let bare = bytes.first().is_some_and(u8::is_ascii_alphabetic)
        && bytes[1..].iter().all(|&byte| byte.is_ascii_alphanumeric() || byte == b'_');
    if bare {
        path.push_str(key);
        return;
    }
    path.push('"');
    for character in key.chars() {
        if character == '"' || character == '\\' {
            path.push('\\');
        }
        path.push(character);
    }
    path.push('"');
}

trait JsonFunctions {
    fn child(&self, at: usize, step: &Step) -> Option<usize>;
    fn pointer(&self, pointer: &str) -> Option<usize>;
    fn find(&self, path: &Path) -> Option<usize>;
    fn every(&self, path: &str) -> Vec<usize>;
    fn wild_walk(&self, node: usize, bytes: &[u8], at: usize, found: &mut Vec<usize>);
    fn push(&mut self, node: Node) -> usize;
    fn put(&mut self, object: usize, key: &str, value: usize);
    fn hang(&mut self, parent: usize, step: &Step, child: usize);
    fn edit_steps(&mut self, steps: &[Step], edit: Edit, value: usize);
    fn edit_at(&mut self, parent: usize, step: &Step, edit: Edit, value: usize) -> bool;
    fn edit_pointer(&mut self, pointer: &str, edit: Edit, value: usize);
    fn is_object(&self, at: usize) -> bool;
    fn is_null(&self, at: usize) -> bool;
    fn member(&self, object: usize, key: &str) -> Option<usize>;
    fn members(&self, object: usize) -> Vec<(String, usize)>;
    fn slot(&mut self) -> usize;
    fn merge_patch(&mut self, original: usize, patch: usize) -> usize;
    fn deep_merge(&mut self, original: usize, patch: usize) -> usize;
    fn diff(&mut self, old: usize, new: usize) -> usize;
    fn equal(&self, left: usize, right: usize) -> bool;
    fn fuzzy(&self, haystack: usize, needle: usize) -> bool;
    fn begin(&self, haystack: usize, needle: usize, stack: &mut Vec<Matching>) -> Option<bool>;
    fn structure(&self) -> String;
    fn sort_keys(&mut self);
    fn yyjson_ids(&self) -> Vec<u64>;
    fn entry(
        &self,
        ids: &[u64],
        at: usize,
        key: Option<String>,
        parent: Option<u64>,
        fullkey: String,
        path: String,
    ) -> Entry;
    fn structure_type(
        &self,
        at: usize,
        named: &mut dyn FnMut(&str) -> Result<LogicalType>,
    ) -> Result<LogicalType>;
}
impl JsonFunctions for Document {
    fn child(&self, at: usize, step: &Step) -> Option<usize> {
        match (&self.nodes[at], step) {
            (Node::Object(children), Step::Key(key)) => {
                children.iter().find(|(name, _)| name == key).map(|entry| entry.1)
            }
            (Node::Array(children), Step::Index(index)) => {
                children.get(usize::try_from(*index).ok()?).copied()
            }
            (Node::Array(children), Step::Back(index)) => {
                let position =
                    if *index == 0 { 0 } else { (children.len() as u64).wrapping_sub(*index) };
                children.get(usize::try_from(position).ok()?).copied()
            }
            _ => None,
        }
    }

    fn pointer(&self, pointer: &str) -> Option<usize> {
        let bytes = pointer.as_bytes();
        let mut at = 0;
        let mut node = 0;
        while at < bytes.len() {
            let start = at + 1;
            let mut end = start;
            while end < bytes.len() && bytes[end] != b'/' {
                end += 1;
            }
            let raw = &bytes[start..end];
            let mut token = Vec::with_capacity(raw.len());
            let mut index = 0;
            while index < raw.len() {
                if raw[index] == b'~' {
                    match raw.get(index + 1) {
                        Some(b'0') => token.push(b'~'),
                        Some(b'1') => token.push(b'/'),
                        _ => return None,
                    }
                    index += 2;
                } else {
                    token.push(raw[index]);
                    index += 1;
                }
            }
            node = match &self.nodes[node] {
                Node::Object(children) => children
                    .iter()
                    .find(|(name, _)| name.as_bytes() == token)
                    .map(|entry| entry.1)?,
                Node::Array(children) => {
                    let position = array_token(&token)?;
                    *children.get(position)?
                }
                _ => return None,
            };
            at = end;
        }
        Some(node)
    }

    /// The value a path without a wildcard picks, if it is there.
    fn find(&self, path: &Path) -> Option<usize> {
        match path {
            Path::Root => Some(0),
            Path::Pointer(pointer) => self.pointer(pointer),
            Path::Steps(steps) => steps.iter().try_fold(0, |at, step| self.child(at, step)),
            Path::Wild(_) => None,
        }
    }

    /// Every value a path with a wildcard picks, in the pin's order.
    fn every(&self, path: &str) -> Vec<usize> {
        let mut found = Vec::new();
        self.wild_walk(0, path.as_bytes(), 1, &mut found);
        found
    }

    fn wild_walk(&self, mut node: usize, bytes: &[u8], mut at: usize, found: &mut Vec<usize>) {
        let end = bytes.len();
        while at != end {
            let byte = bytes[at];
            at += 1;
            match byte {
                b'.' => {
                    let Some(key) = read_key(bytes, at) else { return };
                    if key.recursive {
                        if key.wild() {
                            at += key.taken;
                        }
                        let mut queue = vec![node];
                        let mut index = 0;
                        while index < queue.len() {
                            let current = queue[index];
                            match &self.nodes[current] {
                                Node::Array(children) => queue.extend(children.iter().copied()),
                                Node::Object(children) => {
                                    queue.extend(children.iter().map(|entry| entry.1));
                                }
                                _ => {}
                            }
                            if index > 0 || at != end {
                                self.wild_walk(current, bytes, at, found);
                            }
                            index += 1;
                        }
                        return;
                    }
                    at += key.taken;
                    let Node::Object(children) = &self.nodes[node] else { return };
                    if key.wild() {
                        for (_, child) in children {
                            self.wild_walk(*child, bytes, at, found);
                        }
                        return;
                    }
                    match children.iter().find(|(name, _)| *name == key.key) {
                        Some((_, child)) => node = *child,
                        None => return,
                    }
                }
                b'[' => {
                    let Node::Array(children) = &self.nodes[node] else { return };
                    match read_index(bytes, &mut at) {
                        Some(IndexRead::Wild) => {
                            for child in children {
                                self.wild_walk(*child, bytes, at, found);
                            }
                            return;
                        }
                        Some(IndexRead::Step(step)) => match self.child(node, &step) {
                            Some(child) => node = child,
                            None => return,
                        },
                        None => return,
                    }
                }
                _ => return,
            }
        }
        found.push(node);
    }
    fn push(&mut self, node: Node) -> usize {
        self.nodes.push(node);
        self.nodes.len() - 1
    }

    /// Writes `value` under `key` in an object, over the first member of that name, with the others
    /// of that name dropped, or after the last member when there is none.
    fn put(&mut self, object: usize, key: &str, value: usize) {
        let Node::Object(members) = &mut self.nodes[object] else { return };
        match members.iter().position(|(name, _)| name == key) {
            Some(first) => {
                members[first].1 = value;
                let mut at = 0;
                members.retain(|(name, _)| {
                    at += 1;
                    at - 1 == first || name != key
                });
            }
            None => members.push((key.to_string(), value)),
        }
    }

    /// Hangs a container made on the way down under the step that was missing, which for an array
    /// is always its end.
    fn hang(&mut self, parent: usize, step: &Step, child: usize) {
        match (&mut self.nodes[parent], step) {
            (Node::Object(_), Step::Key(key)) => self.put(parent, key, child),
            (Node::Array(items), _) => items.push(child),
            _ => {}
        }
    }

    /// An edit at a `$` path. The containers missing on the way are made, an object where the next
    /// step is a key and an array where it is not, but are only hung in the document once the edit
    /// at the end of the path is made, so a set that ends up changing nothing leaves nothing behind.
    fn edit_steps(&mut self, steps: &[Step], edit: Edit, value: usize) {
        let mut at = 0;
        let mut made: Option<(usize, usize, usize)> = None;
        for (index, pair) in steps.windows(2).enumerate() {
            let (step, next) = (&pair[0], &pair[1]);
            let child = match (&self.nodes[at], step) {
                (Node::Object(members), Step::Key(key)) => {
                    members.iter().find(|(name, _)| name == key).map(|member| member.1)
                }
                (Node::Array(items), _) => match landing(items.len(), step) {
                    Some(position) => items.get(position).copied(),
                    None => return,
                },
                _ => return,
            };
            at = match child {
                Some(child) => child,
                None if edit.creates() => {
                    let fresh = self.push(if matches!(next, Step::Key(_)) {
                        Node::Object(Vec::new())
                    } else {
                        Node::Array(Vec::new())
                    });
                    match made {
                        None => made = Some((at, index, fresh)),
                        Some(_) => self.hang(at, step, fresh),
                    }
                    fresh
                }
                None => return,
            };
        }
        let Some(last) = steps.last() else { return };
        if self.edit_at(at, last, edit, value)
            && let Some((parent, index, fresh)) = made
        {
            self.hang(parent, &steps[index], fresh);
        }
    }

    /// The edit at the last step of a path, and whether it changed anything.
    fn edit_at(&mut self, parent: usize, step: &Step, edit: Edit, value: usize) -> bool {
        match (&mut self.nodes[parent], step) {
            (Node::Object(members), Step::Key(key)) => {
                let there = members.iter().any(|(name, _)| name == key);
                match edit {
                    Edit::Insert if there => false,
                    Edit::Replace | Edit::Remove if !there => false,
                    Edit::Remove => {
                        members.retain(|(name, _)| name != key);
                        true
                    }
                    _ => {
                        self.put(parent, key, value);
                        true
                    }
                }
            }
            (Node::Array(items), _) => {
                let Some(position) = landing(items.len(), step) else { return false };
                edit_item(items, position, edit, value)
            }
            _ => false,
        }
    }

    /// An edit at a JSON pointer, which is read the way yyjson reads one: the containers missing on
    /// the way are objects whatever the token, and are made for a set or an insert only.
    fn edit_pointer(&mut self, pointer: &str, edit: Edit, value: usize) {
        let mut tokens = Vec::new();
        for raw in pointer[1..].split('/') {
            let mut token = String::with_capacity(raw.len());
            let mut chars = raw.chars();
            while let Some(next) = chars.next() {
                if next != '~' {
                    token.push(next);
                    continue;
                }
                match chars.next() {
                    Some('0') => token.push('~'),
                    Some('1') => token.push('/'),
                    _ => return,
                }
            }
            tokens.push(token);
        }
        let Some((last, walk)) = tokens.split_last() else { return };
        let mut at = 0;
        for token in walk {
            let child = match &self.nodes[at] {
                Node::Object(members) => {
                    members.iter().find(|(name, _)| name == token).map(|m| m.1)
                }
                Node::Array(items) => match pointer_landing(items.len(), token) {
                    Some(position) => items.get(position).copied(),
                    None => return,
                },
                _ => return,
            };
            at = match child {
                Some(child) => child,
                None if edit.creates() => {
                    let fresh = self.push(Node::Object(Vec::new()));
                    match &mut self.nodes[at] {
                        Node::Array(items) => items.push(fresh),
                        _ => self.put(at, token, fresh),
                    }
                    fresh
                }
                None => return,
            };
        }
        match &mut self.nodes[at] {
            Node::Object(members) => {
                let there = members.iter().any(|(name, _)| name == last);
                match edit {
                    Edit::Insert if there => {}
                    Edit::Replace | Edit::Remove if !there => {}
                    Edit::Remove => members.retain(|(name, _)| name != last),
                    _ => self.put(at, last, value),
                }
            }
            Node::Array(items) => {
                if let Some(position) = pointer_landing(items.len(), last) {
                    edit_item(items, position, edit, value);
                }
            }
            _ => {}
        }
    }
    fn is_object(&self, at: usize) -> bool {
        matches!(self.nodes[at], Node::Object(_))
    }

    fn is_null(&self, at: usize) -> bool {
        matches!(self.nodes[at], Node::Null)
    }

    /// The first value an object has for a key, which is the one yyjson finds.
    fn member(&self, object: usize, key: &str) -> Option<usize> {
        match &self.nodes[object] {
            Node::Object(children) => {
                children.iter().find(|(name, _)| name == key).map(|entry| entry.1)
            }
            _ => None,
        }
    }

    fn members(&self, object: usize) -> Vec<(String, usize)> {
        match &self.nodes[object] {
            Node::Object(children) => children.clone(),
            _ => Vec::new(),
        }
    }

    fn slot(&mut self) -> usize {
        self.nodes.push(Node::Null);
        self.nodes.len() - 1
    }

    /// `json_merge_patch`, which is RFC 7386 when both sides are objects and the patch otherwise,
    /// as MySQL's is. A null in the patch takes the key out and an object in it merges into what
    /// the key held, and the keys the patch does not name come first in the order they were in.
    fn merge_patch(&mut self, original: usize, patch: usize) -> usize {
        if !self.is_object(original) || !self.is_object(patch) {
            return patch;
        }
        let root = self.slot();
        let mut pending: Vec<Pending> = vec![(root, Some(original), patch)];
        while let Some((slot, original, patch)) = pending.pop() {
            if !self.is_object(patch) {
                self.nodes[slot] = self.nodes[patch].clone();
                continue;
            }
            let original = original.filter(|&at| self.is_object(at));
            let mut entries = Vec::new();
            if let Some(original) = original {
                for (key, value) in self.members(original) {
                    if self.member(patch, &key).is_none() {
                        entries.push((key, value));
                    }
                }
            }
            for (key, value) in self.members(patch) {
                if self.is_null(value) {
                    continue;
                }
                let held = original.and_then(|original| self.member(original, &key));
                let child = self.slot();
                pending.push((child, held, value));
                entries.push((key, child));
            }
            self.nodes[slot] = Node::Object(entries);
        }
        root
    }

    /// `json_deep_merge`, where a null in the patch keeps what was there rather than taking it out
    /// and objects on both sides merge.
    fn deep_merge(&mut self, original: usize, patch: usize) -> usize {
        if !self.is_object(original) || !self.is_object(patch) {
            return if self.is_null(patch) { original } else { patch };
        }
        let root = self.slot();
        let mut pending: Vec<Pending> = vec![(root, Some(original), patch)];
        while let Some((slot, Some(original), patch)) = pending.pop() {
            let mut entries = Vec::new();
            for (key, value) in self.members(original) {
                if self.member(patch, &key).is_none_or(|at| self.is_null(at)) {
                    entries.push((key, value));
                }
            }
            for (key, value) in self.members(patch) {
                if self.is_null(value) {
                    continue;
                }
                match self.member(original, &key) {
                    Some(held) if self.is_object(held) && self.is_object(value) => {
                        let child = self.slot();
                        pending.push((child, Some(held), value));
                        entries.push((key, child));
                    }
                    _ => entries.push((key, value)),
                }
            }
            self.nodes[slot] = Node::Object(entries);
        }
        root
    }

    /// `json_merge_patch_diff`, the smallest patch that makes the old document the new one: a key
    /// taken out is a null, a value that changed is the new one, two objects are the diff of them
    /// and are left out when it is empty, and a key whose value is the same is left out.
    fn diff(&mut self, old: usize, new: usize) -> usize {
        if !self.is_object(old) || !self.is_object(new) {
            return new;
        }
        let root = self.slot();
        let mut made = Vec::new();
        let mut pending: Vec<Pending> = vec![(root, Some(old), new)];
        while let Some((slot, Some(old), new)) = pending.pop() {
            made.push(slot);
            let mut entries = Vec::new();
            for (key, _) in self.members(old) {
                if self.member(new, &key).is_none() {
                    let removed = self.slot();
                    entries.push((key, removed));
                }
            }
            for (key, value) in self.members(new) {
                match self.member(old, &key) {
                    Some(held) if self.is_object(held) && self.is_object(value) => {
                        let child = self.slot();
                        pending.push((child, Some(held), value));
                        entries.push((key, child));
                    }
                    Some(held) if self.equal(held, value) => {}
                    _ => entries.push((key, value)),
                }
            }
            self.nodes[slot] = Node::Object(entries);
        }
        // An object is made after the one that holds it, so going back over them sees every one
        // after everything in it, and an object left with nothing in it goes from its parent.
        let mut empty = vec![false; self.nodes.len()];
        for &slot in made.iter().rev() {
            if let Node::Object(entries) = &mut self.nodes[slot] {
                entries.retain(|(_, at)| !empty[*at]);
                empty[slot] = entries.is_empty() && slot != root;
            }
        }
        root
    }

    /// Whether two values are the same as yyjson compares them: numbers by their kind and bits, so
    /// `1` is not `1.0`, objects by their keys in any order and arrays element by element.
    fn equal(&self, left: usize, right: usize) -> bool {
        let mut pending = vec![(left, right)];
        while let Some((left, right)) = pending.pop() {
            let same = match (&self.nodes[left], &self.nodes[right]) {
                (Node::Null, Node::Null) => true,
                (Node::Bool(a), Node::Bool(b)) => a == b,
                (Node::Unsigned(a), Node::Unsigned(b)) => a == b,
                (Node::Signed(a), Node::Signed(b)) => a == b,
                (Node::Unsigned(a), Node::Signed(b)) | (Node::Signed(b), Node::Unsigned(a)) => {
                    u64::try_from(*b).is_ok_and(|b| b == *a)
                }
                (Node::Real(a, _), Node::Real(b, _)) => a.to_bits() == b.to_bits(),
                (Node::Raw(a), Node::Raw(b)) | (Node::Str(a), Node::Str(b)) => a == b,
                (Node::Array(a), Node::Array(b)) => {
                    pending.extend(a.iter().copied().zip(b.iter().copied()));
                    a.len() == b.len()
                }
                (Node::Object(a), Node::Object(b)) => {
                    a.len() == b.len()
                        && a.iter().all(|(key, at)| match self.member(right, key) {
                            Some(other) => {
                                pending.push((*at, other));
                                true
                            }
                            None => false,
                        })
                }
                _ => false,
            };
            if !same {
                return false;
            }
        }
        true
    }

    /// Whether a needle is in a value the way `json_contains` reads it: the same value, or an
    /// array with an element in it for each of the needle's, or an object with each of the
    /// needle's keys holding what the needle's does.
    fn fuzzy(&self, haystack: usize, needle: usize) -> bool {
        // `answer` is what the last match that finished said, which the frame under it reads.
        let mut stack: Vec<Matching> = Vec::new();
        let mut answer = self.begin(haystack, needle, &mut stack);
        while let Some(&frame) = stack.last() {
            let Matching { haystack, needle, mut looking, mut trying } = frame;
            match (&self.nodes[haystack], &self.nodes[needle]) {
                (Node::Array(elements), Node::Array(wanted)) => {
                    match answer.take() {
                        Some(true) => {
                            looking += 1;
                            trying = 0;
                        }
                        Some(false) => trying += 1,
                        None => {}
                    }
                    if looking == wanted.len() || trying == elements.len() {
                        stack.pop();
                        answer = Some(looking == wanted.len());
                        continue;
                    }
                    *stack.last_mut().expect("the frame is there") =
                        Matching { haystack, needle, looking, trying };
                    answer = self.begin(elements[trying], wanted[looking], &mut stack);
                }
                (Node::Object(_), Node::Object(wanted)) => {
                    match answer.take() {
                        Some(false) => {
                            stack.pop();
                            answer = Some(false);
                            continue;
                        }
                        Some(true) => looking += 1,
                        None => {}
                    }
                    let held =
                        wanted.get(looking).map(|(key, at)| (self.member(haystack, key), *at));
                    match held {
                        None => {
                            stack.pop();
                            answer = Some(true);
                        }
                        Some((None, _)) => {
                            stack.pop();
                            answer = Some(false);
                        }
                        Some((Some(held), wanted)) => {
                            *stack.last_mut().expect("the frame is there") =
                                Matching { haystack, needle, looking, trying };
                            answer = self.begin(held, wanted, &mut stack);
                        }
                    }
                }
                _ => {
                    stack.pop();
                    answer = Some(false);
                }
            }
        }
        answer.unwrap_or(false)
    }

    /// Starts matching a needle against a value, answering at once when the two are equal or cannot
    /// match, and otherwise pushing the frame that goes through the needle's children.
    fn begin(&self, haystack: usize, needle: usize, stack: &mut Vec<Matching>) -> Option<bool> {
        if self.equal(haystack, needle) {
            return Some(true);
        }
        match (&self.nodes[haystack], &self.nodes[needle]) {
            (Node::Array(_), Node::Array(_)) | (Node::Object(_), Node::Object(_)) => {
                stack.push(Matching { haystack, needle, looking: 0, trying: 0 });
                None
            }
            _ => Some(false),
        }
    }
    /// `json_structure`: the type of every place in the document, as the pin infers it when it
    /// reads one, with a list's elements merged into one and the objects at a place merged into
    /// one struct whose fields are every key any of them has.
    fn structure(&self) -> String {
        let mut structure = Structure { places: vec![Place::default()] };
        // In the order a walk down the document meets values, which is the order the pin sees
        // them in and so the order the keys of a struct come in.
        let mut pending = vec![(0, 0)];
        while let Some((at, place)) = pending.pop() {
            let shape = Shape::of(&self.nodes[at]);
            let kind = structure.kind(place, shape);
            match &self.nodes[at] {
                Node::Array(children) => {
                    let element = match structure.places[place].kinds[kind].element {
                        Some(element) => element,
                        None => {
                            let element = structure.place();
                            structure.places[place].kinds[kind].element = Some(element);
                            element
                        }
                    };
                    pending.extend(children.iter().rev().map(|&child| (child, element)));
                }
                Node::Object(children) => {
                    let mut found = Vec::with_capacity(children.len());
                    for (key, child) in children {
                        let known = structure.places[place].kinds[kind]
                            .fields
                            .iter()
                            .find(|(name, _)| name == key)
                            .map(|field| field.1);
                        let field = match known {
                            Some(field) => field,
                            None => {
                                let field = structure.place();
                                structure.places[place].kinds[kind]
                                    .fields
                                    .push((key.clone(), field));
                                field
                            }
                        };
                        found.push((*child, field));
                    }
                    pending.extend(found.into_iter().rev());
                }
                _ => {}
            }
        }
        // The answer is a document of its own, one node for each place, written by the writer.
        let mut answer = Document { nodes: vec![Node::Null] };
        let mut pending = vec![(0, 0)];
        while let Some((place, slot)) = pending.pop() {
            let kinds = &structure.places[place].kinds;
            let named = |name: &str| Node::Str(name.to_string());
            answer.nodes[slot] = match kinds.as_slice() {
                [] => named("NULL"),
                [kind] => match kind.shape {
                    Shape::List => {
                        let child = answer.slot();
                        pending.push((kind.element.unwrap_or_default(), child));
                        Node::Array(vec![child])
                    }
                    Shape::Struct if kind.fields.is_empty() => named("JSON"),
                    Shape::Struct => {
                        let mut entries = Vec::with_capacity(kind.fields.len());
                        for (key, field) in &kind.fields {
                            let child = answer.slot();
                            pending.push((*field, child));
                            entries.push((key.clone(), child));
                        }
                        Node::Object(entries)
                    }
                    shape => named(shape.name()),
                },
                _ => named("JSON"),
            };
        }
        answer.minified()
    }
    /// Puts the keys of every object in byte order, keeping a repeated key's values in the order
    /// they were written, which is what `json_normalize` does before it writes a document out.
    fn sort_keys(&mut self) {
        for node in &mut self.nodes {
            if let Node::Object(members) = node {
                members.sort_by(|left, right| left.0.as_bytes().cmp(right.0.as_bytes()));
            }
        }
    }
    /// The position yyjson gives every value, which is its place in a walk of the document in order
    /// where an object's keys take a place each too.
    fn yyjson_ids(&self) -> Vec<u64> {
        let mut ids = vec![0; self.nodes.len()];
        let mut next = 0;
        let mut stack = vec![0];
        while let Some(at) = stack.pop() {
            ids[at] = next;
            next += 1;
            match &self.nodes[at] {
                Node::Array(items) => stack.extend(items.iter().rev()),
                // The key takes the place before its value, which is the same as the value taking
                // one more.
                Node::Object(members) => {
                    for (_, value) in members.iter().rev() {
                        stack.push(*value);
                        stack.push(usize::MAX);
                    }
                }
                _ => {}
            }
            while stack.last() == Some(&usize::MAX) {
                stack.pop();
                next += 1;
            }
        }
        ids
    }

    fn entry(
        &self,
        ids: &[u64],
        at: usize,
        key: Option<String>,
        parent: Option<u64>,
        fullkey: String,
        path: String,
    ) -> Entry {
        let node = &self.nodes[at];
        let value = self.written(at);
        let atom = match node {
            Node::Null | Node::Array(_) | Node::Object(_) => None,
            _ => Some(value.clone()),
        };
        Entry { key, value, kind: type_name(node), atom, id: ids[at], parent, fullkey, path }
    }
    fn structure_type(
        &self,
        at: usize,
        named: &mut dyn FnMut(&str) -> Result<LogicalType>,
    ) -> Result<LogicalType> {
        match &self.nodes[at] {
            Node::Array(children) => match children[..] {
                [only] => Ok(LogicalType::list(self.structure_type(only, named)?)),
                _ => Err(Error::binder("Too many values in array of JSON structure")),
            },
            Node::Object(children) => {
                let mut fields: Vec<Field> = Vec::with_capacity(children.len());
                for (key, child) in children {
                    if fields.iter().any(|field| field.name == *key) {
                        return Err(Error::invalid_input(format!(
                            "Duplicate keys in object in JSON structure: {}",
                            self.written(*child)
                        )));
                    }
                    fields.push(Field::new(key.clone(), self.structure_type(*child, named)?));
                }
                if fields.is_empty() {
                    return Err(Error::binder("Empty object in JSON structure"));
                }
                Ok(LogicalType::Struct(fields))
            }
            Node::Str(name) => named(name),
            _ => Err(Error::binder("invalid JSON structure")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_functions_common::json::real_text;

    fn refused(text: &str) -> String {
        read(text).unwrap_err().describe(text)
    }

    fn round(text: &str) -> String {
        read(text).unwrap().minified()
    }

    #[test]
    fn a_document_is_written_back_minified() {
        assert_eq!(
            round(" { \"a\" : [1, 2.5, \"x\\u001fy\", null, true,], \"b\": {} } "),
            "{\"a\":[1,2.5,\"x\\u001Fy\",null,true],\"b\":{}}"
        );
        assert_eq!(
            round(
                "[1e-7, 1E+2, 0.5, 10.0, -0, 1.0e400, 18446744073709551616, -9223372036854775809]"
            ),
            "[1e-7,100.0,0.5,10.0,0,1.0e400,18446744073709551616,-9223372036854775809]"
        );
        assert_eq!(round("[nan, -Infinity, inf]"), "[nan,-Infinity,inf]");
        assert_eq!(round("\"\\u00e9\\/\\ud83d\\ude00\""), "\"é/😀\"");
    }

    #[test]
    fn a_malformed_document_is_refused_where_the_pin_refuses_it() {
        assert_eq!(
            refused("{\"a\":"),
            "Malformed JSON at byte 5 of input: unexpected end of data.  Input: \"{\"a\":\""
        );
        assert_eq!(
            refused("x\"y"),
            "Malformed JSON at byte 0 of input: unexpected character.  Input: \"x\"y\""
        );
        assert_eq!(read("").unwrap_err().message, "input length is 0");
        assert_eq!(read("   ").unwrap_err().message, "input data is empty");
        assert_eq!(
            read("tru").unwrap_err(),
            Malformed { at: 3, message: "unexpected end of data" }
        );
        assert_eq!(read("trux").unwrap_err(), Malformed { at: 0, message: "invalid literal" });
        assert_eq!(read("01").unwrap_err().message, "number with leading zero is not allowed");
        assert_eq!(
            read("1 2").unwrap_err(),
            Malformed { at: 2, message: "unexpected content after document" }
        );
        assert_eq!(read("infin").unwrap_err().message, "unexpected end of data");
        assert_eq!(
            read("\"\\x\"").unwrap_err(),
            Malformed { at: 2, message: "invalid escaped character in string" }
        );
    }

    #[test]
    fn deep_nesting_does_not_recurse() {
        let deep = format!("{}{}", "[".repeat(200_000), "]".repeat(200_000));
        assert_eq!(round(&deep), deep);
    }

    #[test]
    fn doubles_are_written_as_yyjson_writes_them() {
        let text = |number: f64| {
            let mut out = String::new();
            real_text(number, &mut out);
            out
        };
        assert_eq!(text(1e-7), "1e-7");
        assert_eq!(text(1e21), "1e21");
        assert_eq!(text(1e20), "100000000000000000000.0");
        assert_eq!(text(0.000_001), "0.000001");
        assert_eq!(text(1.5e-10), "1.5e-10");
        assert_eq!(text(-0.0), "-0.0");
        assert_eq!(text(f64::from(0.1_f32)), "0.10000000149011612");
    }

    #[test]
    fn paths_pick_what_the_pin_picks() {
        let document = read("{\"a\":{\"b\":[1,2,3]},\"c\":{\"a\":3},\"a b\":4,\"m~n\":5}").unwrap();
        let find = |path: &str| {
            document.find(&written_path(path, true).unwrap()).map(|at| document.written(at))
        };
        assert_eq!(find("$.a.b[0]"), Some("1".into()));
        assert_eq!(find("$.a.b[-1]"), Some("3".into()));
        assert_eq!(find("$.a.b[#-1]"), Some("3".into()));
        assert_eq!(find("$.a.b[#]"), None);
        assert_eq!(find("a b"), Some("4".into()));
        assert_eq!(find("/m~0n"), Some("5".into()));
        assert_eq!(find(""), Some(document.minified()));
        let every = |path: &str| {
            document.every(path).into_iter().map(|at| document.written(at)).collect::<Vec<_>>()
        };
        assert_eq!(every("$..a"), ["{\"b\":[1,2,3]}", "3"]);
        assert_eq!(every("$.a.b[*]"), ["1", "2", "3"]);
        let error = |path: &str| parse_path(path, true).unwrap_err().to_string();
        assert_eq!(error("$."), "Binder Error: JSON path error near '.'");
        assert_eq!(error("$a"), "Binder Error: JSON path error near 'a'");
        assert_eq!(error("$.a[1"), "Binder Error: JSON path error near '[1'");
    }
}
