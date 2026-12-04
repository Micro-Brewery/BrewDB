//! Shared JSON representation, parsing, writing and typed conversion.
//! SQL functions and paths are implemented by their function family.
//!
//! The reader takes what the pin's reader takes, which is RFC 8259 with three additions: a trailing
//! comma in an array or an object, `NaN` and `Infinity` in any case, and a number too big for 64
//! bits, which is kept as the text it was written as. It refuses what the pin refuses at the byte
//! the pin names, with the pin's words, since `'{"a":'::JSON` is refused with both. A document that
//! stops early is refused at its end as `unexpected end of data` rather than wherever the parse got
//! to, which is a rule the pin's reader applies after the fact and so this one does too.
//!
//! A document is held flat, every value in one vector and a container holding the positions of
//! what is in it. Nothing here recurses on the depth of a document, so `[[[[...]]]]` a million deep
//! is read, written, walked, merged and matched without running out of stack.

use brew_common::{Error, Field, LogicalType, Result, SessionTimeZone, Value};
use brew_vector::Vector;

use crate::common::cast::cast_value;

/// One value in a document.
#[derive(Debug, Clone, PartialEq)]
pub enum Node {
    Null,
    Bool(bool),
    /// A whole number that is not negative and fits in 64 bits.
    Unsigned(u64),
    /// A negative whole number that fits in 64 bits, and `-0`.
    Signed(i64),
    /// A number with a fraction or an exponent, and the digits as written when there are more than
    /// fifteen of them, since a double does not hold that many and a cast to a decimal reads them.
    Real(f64, Option<Box<str>>),
    /// A number held as it was written, which is one too big for 64 bits, `NaN` and `Infinity`.
    Raw(String),
    Str(String),
    /// The positions of the elements, in order.
    Array(Vec<usize>),
    /// The keys and the positions of their values, in order and with any repeated key kept.
    Object(Vec<(String, usize)>),
}

/// A document, its root at position zero.
#[derive(Debug, Clone, PartialEq)]
pub struct Document {
    pub nodes: Vec<Node>,
}

/// Where a document stopped parsing and why, in the pin's words.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Malformed {
    /// The byte the pin names.
    pub at: usize,
    /// What it says went wrong there.
    pub message: &'static str,
}

impl Malformed {
    /// The pin's sentence for this failure in this input.
    #[must_use]
    pub fn describe(&self, input: &str) -> String {
        let shown = if input.len() > 50 {
            let mut end = 47;
            while !input.is_char_boundary(end) {
                end -= 1;
            }
            format!("{}...", &input[..end])
        } else {
            input.to_string()
        };
        format!(
            "Malformed JSON at byte {} of input: {}.  Input: \"{}\"",
            self.at,
            self.message,
            shown.replace('\r', "\\r")
        )
    }
}

/// The family of an error, which decides whether the end of the input explains it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Character,
    Number,
    Literal,
    Text,
    Content,
    Empty,
}

type Failed = (usize, Kind, &'static str);

struct Reader<'a> {
    bytes: &'a [u8],
    cur: usize,
}

/// One container being read, and the key its next value goes under when it is an object.
struct Frame {
    at: usize,
    key: Option<String>,
}

const fn space(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | b'\r')
}

impl Reader<'_> {
    /// The byte at a position, and zero past the end, which is how the pin's padded buffer reads.
    fn at(&self, index: usize) -> u8 {
        self.bytes.get(index).copied().unwrap_or(0)
    }

    fn skip(&mut self) {
        while space(self.at(self.cur)) && self.cur < self.bytes.len() {
            self.cur += 1;
        }
    }

    fn rest_is(&self, from: usize, word: &[u8], fold: bool) -> bool {
        let rest = &self.bytes[from.min(self.bytes.len())..];
        rest.len() >= word.len()
            && if fold {
                rest[..word.len()].eq_ignore_ascii_case(word)
            } else {
                &rest[..word.len()] == word
            }
    }

    /// `inf`, `infinity` or `nan` in any case, with a minus sign in front if one was written.
    fn inf_or_nan(&mut self) -> Option<Node> {
        let start = self.cur;
        let mut at = start;
        if self.at(at) == b'-' {
            at += 1;
        }
        let length = if self.rest_is(at, b"infinity", true) {
            8
        } else if self.rest_is(at, b"inf", true) || self.rest_is(at, b"nan", true) {
            3
        } else {
            return None;
        };
        self.cur = at + length;
        Some(Node::Raw(String::from_utf8_lossy(&self.bytes[start..self.cur]).into_owned()))
    }

    fn literal(&mut self, word: &[u8], node: Node) -> Option<Node> {
        if self.rest_is(self.cur, word, false) {
            self.cur += word.len();
            Some(node)
        } else {
            None
        }
    }

    /// A value that is not a container, at a byte that is not `{` or `[`.
    fn scalar(&mut self) -> std::result::Result<Node, Failed> {
        let byte = self.at(self.cur);
        if byte == b'-' || byte.is_ascii_digit() {
            return self.number();
        }
        match byte {
            b'"' => self.string().map(Node::Str),
            b't' => self.literal(b"true", Node::Bool(true)).ok_or((
                self.cur,
                Kind::Literal,
                "invalid literal",
            )),
            b'f' => self.literal(b"false", Node::Bool(false)).ok_or((
                self.cur,
                Kind::Literal,
                "invalid literal",
            )),
            b'n' => self.literal(b"null", Node::Null).or_else(|| self.inf_or_nan()).ok_or((
                self.cur,
                Kind::Literal,
                "invalid literal",
            )),
            _ => self.inf_or_nan().ok_or((self.cur, Kind::Character, "unexpected character")),
        }
    }

    fn number(&mut self) -> std::result::Result<Node, Failed> {
        let start = self.cur;
        let negative = self.at(self.cur) == b'-';
        if negative {
            self.cur += 1;
        }
        if !self.at(self.cur).is_ascii_digit() {
            self.cur = start;
            if let Some(node) = self.inf_or_nan() {
                return Ok(node);
            }
            return Err((start + 1, Kind::Number, "no digit after minus sign"));
        }
        if self.at(self.cur) == b'0' && self.at(self.cur + 1).is_ascii_digit() {
            return Err((self.cur, Kind::Number, "number with leading zero is not allowed"));
        }
        while self.at(self.cur).is_ascii_digit() {
            self.cur += 1;
        }
        let mut real = false;
        if self.at(self.cur) == b'.' {
            real = true;
            self.cur += 1;
            if !self.at(self.cur).is_ascii_digit() {
                return Err((self.cur, Kind::Number, "no digit after decimal point"));
            }
            while self.at(self.cur).is_ascii_digit() {
                self.cur += 1;
            }
        }
        if matches!(self.at(self.cur), b'e' | b'E') {
            real = true;
            self.cur += 1;
            if matches!(self.at(self.cur), b'+' | b'-') {
                self.cur += 1;
            }
            if !self.at(self.cur).is_ascii_digit() {
                return Err((self.cur, Kind::Number, "no digit after exponent sign"));
            }
            while self.at(self.cur).is_ascii_digit() {
                self.cur += 1;
            }
        }
        let text = std::str::from_utf8(&self.bytes[start..self.cur]).unwrap_or_default();
        let raw = || Node::Raw(text.to_string());
        if real {
            return Ok(match text.parse::<f64>() {
                Ok(value) if value.is_finite() => Node::Real(value, precise(text)),
                _ => raw(),
            });
        }
        let digits = if negative { &text[1..] } else { text };
        Ok(match digits.parse::<u64>() {
            Ok(magnitude) if !negative => Node::Unsigned(magnitude),
            Ok(magnitude) if magnitude <= 1 << 63 => {
                Node::Signed(0_i64.wrapping_sub_unsigned(magnitude))
            }
            _ => raw(),
        })
    }

    fn hex(&self, from: usize) -> Option<u32> {
        let mut value = 0;
        for index in from..from + 4 {
            value = value * 16 + char::from(self.at(index)).to_digit(16)?;
        }
        Some(value)
    }

    /// A string, from its opening quote, with its escapes undone.
    fn string(&mut self) -> std::result::Result<String, Failed> {
        let mut out = Vec::new();
        let mut cur = self.cur + 1;
        loop {
            let byte = self.at(cur);
            match byte {
                b'"' => break,
                b'\\' => {
                    let escaped = match self.at(cur + 1) {
                        b'"' => Some(b'"'),
                        b'\\' => Some(b'\\'),
                        b'/' => Some(b'/'),
                        b'b' => Some(0x08),
                        b'f' => Some(0x0c),
                        b'n' => Some(b'\n'),
                        b'r' => Some(b'\r'),
                        b't' => Some(b'\t'),
                        b'u' => None,
                        _ => {
                            return Err((
                                cur + 1,
                                Kind::Text,
                                "invalid escaped character in string",
                            ));
                        }
                    };
                    if let Some(escaped) = escaped {
                        out.push(escaped);
                        cur += 2;
                        continue;
                    }
                    let bad = (cur, Kind::Text, "invalid escaped sequence in string");
                    let high = self.hex(cur + 2).ok_or(bad)?;
                    let code = if (0xdc00..0xe000).contains(&high) {
                        return Err((cur, Kind::Text, "invalid high surrogate in string"));
                    } else if (0xd800..0xdc00).contains(&high) {
                        let low_at = cur + 6;
                        if self.at(low_at) != b'\\' || self.at(low_at + 1) != b'u' {
                            return Err((low_at, Kind::Text, "no low surrogate in string"));
                        }
                        let bad = (low_at, Kind::Text, "invalid escaped sequence in string");
                        let low = self.hex(low_at + 2).ok_or(bad)?;
                        if !(0xdc00..0xe000).contains(&low) {
                            return Err((low_at, Kind::Text, "invalid low surrogate in string"));
                        }
                        cur = low_at + 6;
                        0x10000 + ((high - 0xd800) << 10) + (low - 0xdc00)
                    } else {
                        cur += 6;
                        high
                    };
                    let mut buffer = [0; 4];
                    let character = char::from_u32(code).unwrap_or(char::REPLACEMENT_CHARACTER);
                    out.extend_from_slice(character.encode_utf8(&mut buffer).as_bytes());
                }
                _ if byte < 0x20 => {
                    return Err((cur, Kind::Text, "unexpected control character in string"));
                }
                _ => {
                    out.push(byte);
                    cur += 1;
                }
            }
        }
        self.cur = cur + 1;
        Ok(String::from_utf8(out)
            .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned()))
    }

    /// A container, from its opening bracket, read with a stack of its own rather than the call
    /// stack, so the depth of a document is a size and not a crash.
    fn container(&mut self, nodes: &mut Vec<Node>) -> std::result::Result<(), Failed> {
        let mut stack: Vec<Frame> = Vec::new();
        self.open(nodes, &mut stack);
        loop {
            self.skip();
            let byte = self.at(self.cur);
            let top = stack.last_mut().map(|frame| frame.at).unwrap_or_default();
            let closed = if matches!(nodes[top], Node::Array(_)) {
                if byte == b']' {
                    self.cur += 1;
                    true
                } else if byte == b'{' || byte == b'[' {
                    self.open(nodes, &mut stack);
                    continue;
                } else {
                    let node = self.element()?;
                    self.attach(nodes, &mut stack, node);
                    false
                }
            } else if byte == b'}' {
                self.cur += 1;
                true
            } else if byte == b'"' {
                let key = self.string()?;
                self.skip();
                if self.at(self.cur) != b':' {
                    return Err((self.cur, Kind::Character, "unexpected character"));
                }
                self.cur += 1;
                self.skip();
                if let Some(frame) = stack.last_mut() {
                    frame.key = Some(key);
                }
                let byte = self.at(self.cur);
                if byte == b'{' || byte == b'[' {
                    self.open(nodes, &mut stack);
                    continue;
                }
                let node = self.element()?;
                self.attach(nodes, &mut stack, node);
                false
            } else {
                return Err((self.cur, Kind::Character, "unexpected character"));
            };
            if closed {
                stack.pop();
                if stack.is_empty() {
                    return Ok(());
                }
                let child = top;
                self.link(nodes, &mut stack, child);
            }
            // After a value, a comma goes on to the next one and a bracket closes the container,
            // which may close every container above it in turn.
            loop {
                self.skip();
                let byte = self.at(self.cur);
                let top = stack.last().map(|frame| frame.at).unwrap_or_default();
                let close = if matches!(nodes[top], Node::Array(_)) { b']' } else { b'}' };
                if byte == b',' {
                    self.cur += 1;
                    break;
                }
                if byte != close {
                    return Err((self.cur, Kind::Character, "unexpected character"));
                }
                self.cur += 1;
                stack.pop();
                if stack.is_empty() {
                    return Ok(());
                }
                self.link(nodes, &mut stack, top);
            }
        }
    }

    fn open(&mut self, nodes: &mut Vec<Node>, stack: &mut Vec<Frame>) {
        let node = if self.at(self.cur) == b'[' {
            Node::Array(Vec::new())
        } else {
            Node::Object(Vec::new())
        };
        let at = nodes.len();
        nodes.push(node);
        if !stack.is_empty() {
            self.link(nodes, stack, at);
        }
        stack.push(Frame { at, key: None });
        self.cur += 1;
    }

    /// A value inside a container that is not itself a container.
    fn element(&mut self) -> std::result::Result<Node, Failed> {
        let byte = self.at(self.cur);
        if byte == b'-'
            || byte.is_ascii_digit()
            || matches!(byte, b'"' | b't' | b'f' | b'n' | b'i' | b'I' | b'N')
        {
            return self.scalar();
        }
        Err((self.cur, Kind::Character, "unexpected character"))
    }

    fn attach(&self, nodes: &mut Vec<Node>, stack: &mut [Frame], node: Node) {
        let at = nodes.len();
        nodes.push(node);
        self.link(nodes, stack, at);
    }

    /// Puts the value at a position into the container on top of the stack.
    fn link(&self, nodes: &mut [Node], stack: &mut [Frame], child: usize) {
        let Some(frame) = stack.last_mut() else { return };
        match &mut nodes[frame.at] {
            Node::Array(children) => {
                if children.last() != Some(&child) {
                    children.push(child);
                }
            }
            Node::Object(children) => {
                if let Some(key) = frame.key.take() {
                    children.push((key, child));
                }
            }
            _ => {}
        }
    }

    /// Whether an error is the input running out, which the pin reports at its end.
    fn truncated(&self, at: usize, kind: Kind) -> bool {
        let length = self.bytes.len();
        if at >= length {
            return true;
        }
        let prefix = |from: usize, word: &[u8], fold: bool| {
            let rest = &self.bytes[from.min(length)..];
            !rest.is_empty()
                && rest.len() < word.len()
                && if fold {
                    rest.eq_ignore_ascii_case(&word[..rest.len()])
                } else {
                    rest == &word[..rest.len()]
                }
        };
        if kind == Kind::Literal
            && (prefix(at, b"true", false)
                || prefix(at, b"false", false)
                || prefix(at, b"null", false))
        {
            return true;
        }
        if matches!(kind, Kind::Character | Kind::Number | Kind::Literal) {
            let from = if self.bytes[at] == b'-' { at + 1 } else { at };
            if prefix(from, b"infinity", true) || prefix(from, b"nan", true) {
                return true;
            }
        }
        if kind == Kind::Content && at >= 3 && prefix(at - 3, b"infinity", true) {
            return true;
        }
        if kind == Kind::Text && self.bytes[at] == b'\\' {
            let rest = &self.bytes[at..];
            if rest.len() == 1 {
                return true;
            }
            if rest.len() <= 5 && rest[1] == b'u' && rest[2..].iter().all(u8::is_ascii_hexdigit) {
                return true;
            }
        }
        false
    }
}

/// Reads a document.
///
/// # Errors
///
/// Where and why the pin's reader stops on the same text.
pub fn read(text: &str) -> std::result::Result<Document, Malformed> {
    let mut nodes = Vec::new();
    read_into(text, &mut nodes, false)?;
    Ok(Document { nodes })
}

/// Reads one document onto the end of `nodes`, answering where its root went and how many bytes of
/// the text it took. With `stop` the read ends at the end of the document, as the pin's
/// `YYJSON_READ_STOP_WHEN_DONE` does, and whatever follows is left for the caller to judge.
/// Nothing is added when the text is malformed.
pub fn read_into(
    text: &str,
    nodes: &mut Vec<Node>,
    stop: bool,
) -> std::result::Result<(usize, usize), Malformed> {
    let mut reader = Reader { bytes: text.as_bytes(), cur: 0 };
    let base = nodes.len();
    let outcome = (|| {
        if text.is_empty() {
            return Err((0, Kind::Empty, "input length is 0"));
        }
        reader.skip();
        if reader.cur >= reader.bytes.len() {
            return Err((0, Kind::Empty, "input data is empty"));
        }
        match reader.at(reader.cur) {
            b'{' | b'[' => reader.container(nodes)?,
            _ => {
                let node = reader.scalar()?;
                nodes.push(node);
            }
        }
        if stop {
            return Ok(());
        }
        reader.skip();
        if reader.cur < reader.bytes.len() {
            return Err((reader.cur, Kind::Content, "unexpected content after document"));
        }
        Ok(())
    })();
    match outcome {
        Ok(()) => Ok((base, reader.cur)),
        Err((at, kind, message)) => {
            nodes.truncate(base);
            if kind != Kind::Empty && reader.truncated(at, kind) {
                Err(Malformed { at: text.len(), message: "unexpected end of data" })
            } else {
                Err(Malformed { at, message })
            }
        }
    }
}

/// Reads a document a function was handed, refusing a malformed one as the functions do.
pub fn document(text: &str) -> Result<Document> {
    read(text).map_err(|malformed| Error::invalid_input(malformed.describe(text)))
}

/// Whether text is a document, which is what `json_valid` answers.
#[must_use]
pub fn valid(text: &str) -> bool {
    read(text).is_ok()
}

/// Checks that text is a document for a cast to `JSON`, which keeps the text as it was.
///
/// # Errors
///
/// A conversion error naming where the text stops being one, unless the cast is a `TRY_CAST`, which
/// answers null instead.
pub fn checked(text: &str, try_cast: bool) -> Result<Value> {
    match read(text) {
        Ok(_) => Ok(Value::Varchar(text.to_string())),
        Err(_) if try_cast => Ok(Value::Null),
        Err(malformed) => Err(Error::conversion(malformed.describe(text))),
    }
}

impl Document {
    /// The document written out with no spaces, which is how the pin writes one back.
    #[must_use]
    pub fn minified(&self) -> String {
        let mut out = String::new();
        self.write(0, &mut out);
        out
    }

    /// The value at a position as a `VARIANT`, which is the pin's: a whole number is a `UINT64`
    /// when it is not negative and an `INT64` when it is, any other number is a `DOUBLE`, and of
    /// two equal keys the last one is kept.
    #[must_use]
    pub fn variant(&self, at: usize) -> Vec<u8> {
        let mut out = Vec::new();
        match &self.nodes[at] {
            Node::Null => out.push(brew_common::variant::kind::NULL),
            Node::Bool(flag) => brew_common::variant::write(&Value::Boolean(*flag), &mut out),
            Node::Unsigned(number) => {
                brew_common::variant::write(&Value::UBigInt(*number), &mut out);
            }
            Node::Signed(number) => brew_common::variant::write(&Value::BigInt(*number), &mut out),
            Node::Real(number, _) => brew_common::variant::write(&Value::Double(*number), &mut out),
            Node::Raw(text) => {
                let number = text.parse::<f64>().unwrap_or(f64::NAN);
                brew_common::variant::write(&Value::Double(number), &mut out);
            }
            Node::Str(text) => brew_common::variant::write(&Value::Varchar(text.clone()), &mut out),
            Node::Array(items) => {
                let children: Vec<Vec<u8>> = items.iter().map(|item| self.variant(*item)).collect();
                out = brew_common::variant::array(&children);
            }
            Node::Object(members) => {
                let entries =
                    members.iter().map(|(key, item)| (key.clone(), self.variant(*item))).collect();
                out = brew_common::variant::object(entries);
            }
        }
        out
    }

    /// Writes the value at a position, with a stack of its own for the containers.
    pub fn write(&self, root: usize, out: &mut String) {
        self.write_styled(root, Style::default(), out);
    }

    /// Writes the value at a position in a style, which is how `json_pretty` and
    /// `json_strip_nulls` share the one writer.
    pub fn write_styled(&self, root: usize, style: Style, out: &mut String) {
        // Each entry is a container, how many of its children have been looked at and how many of
        // those were written, which differ once a null member is left out.
        let mut stack: Vec<(usize, usize, usize)> = Vec::new();
        let mut next = Some(root);
        loop {
            if let Some(at) = next.take() {
                match &self.nodes[at] {
                    Node::Array(_) => {
                        out.push('[');
                        stack.push((at, 0, 0));
                    }
                    Node::Object(_) => {
                        out.push('{');
                        stack.push((at, 0, 0));
                    }
                    node => scalar_text(node, out),
                }
            }
            let depth = stack.len();
            let Some((at, done, wrote)) = stack.last_mut() else { return };
            let (count, child) = match &self.nodes[*at] {
                Node::Array(children) => (children.len(), children.get(*done).copied()),
                Node::Object(children) => {
                    (children.len(), children.get(*done).map(|entry| entry.1))
                }
                _ => (0, None),
            };
            if *done == count {
                if style.pretty && *wrote > 0 {
                    indent(out, depth - 1);
                }
                out.push(if matches!(self.nodes[*at], Node::Array(_)) { ']' } else { '}' });
                stack.pop();
                continue;
            }
            let object = matches!(self.nodes[*at], Node::Object(_));
            *done += 1;
            if style.strip && object && child.is_some_and(|child| self.nodes[child] == Node::Null) {
                continue;
            }
            if *wrote > 0 {
                out.push(',');
            }
            *wrote += 1;
            if style.pretty {
                indent(out, depth);
            }
            if let Node::Object(children) = &self.nodes[*at] {
                string_text(&children[*done - 1].0, out);
                out.push_str(if style.pretty { ": " } else { ":" });
            }
            next = child;
        }
    }

    pub fn written(&self, at: usize) -> String {
        let mut out = String::new();
        self.write(at, &mut out);
        out
    }
}

/// How a document is written out.
#[derive(Debug, Clone, Copy, Default)]
pub struct Style {
    /// One value to a line, indented four spaces a level, as yyjson's pretty writer does.
    pub pretty: bool,
    /// Every member of an object whose value is null left out, at any depth.
    pub strip: bool,
}

/// A new line and the indent for a depth.
pub fn indent(out: &mut String, depth: usize) {
    out.push('\n');
    for _ in 0..depth {
        out.push_str("    ");
    }
}

/// The digits of a real number as written when a double may not hold them all, which is when
/// there are more than fifteen of them.
fn precise(text: &str) -> Option<Box<str>> {
    let mantissa = text.split(['e', 'E']).next().unwrap_or(text);
    let digits = mantissa.bytes().filter(u8::is_ascii_digit).skip_while(|&digit| digit == b'0');
    (digits.count() > 15).then(|| text.into())
}

fn scalar_text(node: &Node, out: &mut String) {
    match node {
        Node::Null => out.push_str("null"),
        Node::Bool(flag) => out.push_str(if *flag { "true" } else { "false" }),
        Node::Unsigned(number) => out.push_str(&number.to_string()),
        Node::Signed(number) => out.push_str(&number.to_string()),
        Node::Real(number, _) => real_text(*number, out),
        Node::Raw(text) => out.push_str(text),
        Node::Str(text) => string_text(text, out),
        Node::Array(_) | Node::Object(_) => {}
    }
}

/// A string with the pin's escapes: the quote, the backslash and the control characters, which go
/// out as their short form where JSON has one and as `\u00XX` in upper case where it does not.
pub fn string_text(text: &str, out: &mut String) {
    out.push('"');
    for character in text.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            control if u32::from(control) < 0x20 => {
                out.push_str(&format!("\\u{:04X}", u32::from(control)));
            }
            other => out.push(other),
        }
    }
    out.push('"');
}

/// A double the way yyjson writes one: the shortest digits that read back as the same number, in
/// plain notation between a millionth and 10^21 and with an exponent outside that, and a whole
/// number always with a `.0`.
pub fn real_text(number: f64, out: &mut String) {
    if number.is_nan() {
        out.push_str("NaN");
        return;
    }
    if number.is_infinite() {
        out.push_str(if number > 0.0 { "Infinity" } else { "-Infinity" });
        return;
    }
    if number.is_sign_negative() {
        out.push('-');
    }
    let magnitude = number.abs();
    if magnitude == 0.0 {
        out.push_str("0.0");
        return;
    }
    if magnitude.fract() == 0.0 && magnitude < 9_007_199_254_740_992.0 {
        out.push_str(&format!("{magnitude:.0}.0"));
        return;
    }
    let scientific = format!("{magnitude:e}");
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let exponent: i32 = exponent.parse().unwrap_or_default();
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    let point = exponent + 1;
    if -6 < point && point <= 21 {
        if point <= 0 {
            out.push_str("0.");
            out.extend(std::iter::repeat_n('0', point.unsigned_abs() as usize));
            out.push_str(&digits);
        } else {
            let point = point as usize;
            if digits.len() <= point {
                out.push_str(&digits);
                out.extend(std::iter::repeat_n('0', point - digits.len()));
                out.push_str(".0");
            } else {
                out.push_str(&digits[..point]);
                out.push('.');
                out.push_str(&digits[point..]);
            }
        }
    } else {
        out.push_str(&digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push_str(&format!("e{exponent}"));
    }
}

/// The text of a value made into a document, which is what a cast to `JSON` from anything that is
/// not a string answers.
///
/// A string is a JSON string, a number is a number, a list is an array and a struct or a map is an
/// object, which is the pin's `to_json`. A value already of type `JSON` goes in as the document it
/// holds. A decimal of more than 15 digits is written as its digits, so that it is not rounded on
/// the way, and a narrower one goes through a double, as the pin's does.
///
/// # Errors
///
/// If a value cannot be written as text, which a well formed value always can.
pub fn to_json(value: &Value, ty: &LogicalType, zone: Option<SessionTimeZone>) -> Result<String> {
    let mut out = String::new();
    value_text(value, ty, zone, &mut out)?;
    Ok(out)
}

pub fn value_text(
    value: &Value,
    ty: &LogicalType,
    zone: Option<SessionTimeZone>,
    out: &mut String,
) -> Result<()> {
    match (value, ty) {
        (Value::Null, _) => out.push_str("null"),
        // A variant is written as what it holds, and an instant in it in UTC whatever the session.
        (Value::Variant(held), _) => variant_text(&brew_common::variant::unwrapped(held), out)?,
        (Value::Varchar(text), LogicalType::Json) => match read(text) {
            Ok(document) => document.write(0, out),
            Err(_) => string_text(text, out),
        },
        (Value::Boolean(flag), _) => out.push_str(if *flag { "true" } else { "false" }),
        (
            Value::TinyInt(_)
            | Value::SmallInt(_)
            | Value::Integer(_)
            | Value::BigInt(_)
            | Value::HugeInt(_)
            | Value::UTinyInt(_)
            | Value::USmallInt(_)
            | Value::UInteger(_)
            | Value::UBigInt(_)
            | Value::UHugeInt(_)
            | Value::BigNum(_),
            _,
        ) => out.push_str(&value.to_string()),
        (Value::Float(number), _) => real_text(f64::from(*number), out),
        (Value::Double(number), _) => real_text(*number, out),
        (Value::Decimal { width, .. }, _) if *width > 15 => out.push_str(&value.to_string()),
        (Value::Decimal { .. }, _) => match cast_value(value, &LogicalType::Double, false)? {
            Value::Double(number) => real_text(number, out),
            _ => out.push_str("null"),
        },
        (Value::Varchar(text), _) => string_text(text, out),
        (Value::List { element, values }, _) => {
            let element = match ty {
                LogicalType::List(element) | LogicalType::Array(element, _) => element.as_ref(),
                _ => element,
            };
            out.push('[');
            for (index, item) in values.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                value_text(item, element, zone, out)?;
            }
            out.push(']');
        }
        // A union is an object of the one member it holds, under the member's name.
        (Value::Union { members, tag, value }, _) => {
            let member = members
                .get(usize::from(*tag))
                .ok_or_else(|| Error::internal("a union tag names no member"))?;
            out.push('{');
            string_text(&member.name, out);
            out.push(':');
            value_text(value, &member.ty, zone, out)?;
            out.push('}');
        }
        (Value::Struct(fields), _) => {
            let types = match ty {
                LogicalType::Struct(types) => Some(types),
                _ => None,
            };
            // An unnamed struct, which the pin calls a TUPLE, is an array of its fields.
            let unnamed = !fields.is_empty() && fields.iter().all(|(name, _)| name.is_empty());
            out.push(if unnamed { '[' } else { '{' });
            for (index, (name, item)) in fields.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                if !unnamed {
                    string_text(name, out);
                    out.push(':');
                }
                let field = types.and_then(|types| types.get(index)).map(|field| &field.ty);
                let held = item.logical_type();
                value_text(item, field.unwrap_or(&held), zone, out)?;
            }
            out.push(if unnamed { ']' } else { '}' });
        }
        (Value::Map { key, value: held, entries }, _) => {
            out.push('{');
            let mut first = true;
            for (name, item) in entries {
                if name.is_null() {
                    continue;
                }
                if !first {
                    out.push(',');
                }
                first = false;
                let name = match cast_value(name, &LogicalType::Varchar, false)? {
                    Value::Varchar(text) => text,
                    other => other.to_string(),
                };
                let _ = key;
                string_text(&name, out);
                out.push(':');
                value_text(item, held, zone, out)?;
            }
            out.push('}');
        }
        (Value::TimestampTz(_) | Value::TimestampTzNs(_), _) if zone.is_some() => {
            let zone = zone.unwrap_or_default();
            let micros = value.zoned_micros().unwrap_or(0);
            string_text(&value.to_string_at_offset(zone.offset_seconds_at(micros)), out);
        }
        _ => match cast_value(value, &LogicalType::Varchar, false)? {
            Value::Varchar(text) => string_text(&text, out),
            other => string_text(&other.to_string(), out),
        },
    }
    Ok(())
}

/// What a variant holds written as a document, which is [`value_text`] except that a decimal is
/// written as its digits at its own scale, so `1.50` stays `1.50` the way the pin writes it.
/// A variant written as a document, the way a cast of it to `JSON` writes it.
///
/// # Errors
///
/// What writing any value as a document reports.
pub fn variant_document(held: &[u8]) -> Result<String> {
    let mut out = String::new();
    variant_text(&brew_common::variant::unwrapped(held), &mut out)?;
    Ok(out)
}

fn variant_text(value: &Value, out: &mut String) -> Result<()> {
    match value {
        // A decimal with no integer digits is shown as `.5` and written as `0.5`.
        Value::Decimal { .. } => {
            let digits = value.to_string();
            let (sign, rest) =
                digits.strip_prefix('-').map_or(("", digits.as_str()), |rest| ("-", rest));
            out.push_str(sign);
            if rest.starts_with('.') {
                out.push('0');
            }
            out.push_str(rest);
        }
        Value::List { values, .. } => {
            out.push('[');
            for (index, item) in values.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                variant_text(item, out)?;
            }
            out.push(']');
        }
        Value::Struct(fields) if !fields.iter().all(|(name, _)| name.is_empty()) => {
            out.push('{');
            for (index, (name, item)) in fields.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                string_text(name, out);
                out.push(':');
                variant_text(item, out)?;
            }
            out.push('}');
        }
        _ => value_text(value, &value.logical_type(), None, out)?,
    }
    Ok(())
}

/// A value a cast to `JSON` reads: a string has to parse and is kept as it is, and anything else is
/// made into a document.
///
/// # Errors
///
/// What [`checked`] and [`to_json`] report.
pub fn cast_to_json(
    value: &Value,
    from: &LogicalType,
    try_cast: bool,
    zone: Option<SessionTimeZone>,
) -> Result<Value> {
    match (value, from) {
        (Value::Null, _) => Ok(Value::Null),
        // The null kind at the top is a null document, where inside one it is written `null`.
        (Value::Variant(held), _)
            if brew_common::variant::kind_of(held) == brew_common::variant::kind::NULL =>
        {
            Ok(Value::Null)
        }
        (Value::Varchar(text), LogicalType::Varchar | LogicalType::Json | LogicalType::Null) => {
            if *from == LogicalType::Json {
                Ok(value.clone())
            } else {
                checked(text, try_cast)
            }
        }
        _ => to_json(value, from, zone).map(Value::Varchar),
    }
}

/// Whether a cast from one type to another is one of the casts here.
fn involved(from: &LogicalType, target: &LogicalType) -> bool {
    let listed = matches!(from, LogicalType::List(element) | LogicalType::Array(element, _) if **element == LogicalType::Json);
    *target == LogicalType::Json
        || *from == LogicalType::Json
        || *target == LogicalType::Jsonb
        || *from == LogicalType::Jsonb
        || (listed && *target == LogicalType::Varchar)
        || (*target == LogicalType::Variant && crate::common::variant::mentions_json(from))
}

/// One value cast into or out of `JSON`, and nothing for a cast that has nothing to do with it,
/// which is what folding a constant cast needs, since a value of `JSON` is held as a string and
/// only its type says it is a document.
///
/// A cast into `JSON` checks a string and writes anything else as a document. A cast out of one to
/// a string is the text as it was, and to anything else reads the document into the target. A list
/// of `JSON` written as a string has its elements as they were written, with no quotes put round
/// them, as the pin's does.
///
/// # Errors
///
/// What [`cast_to_json`] and [`cast_from_json`] report.
pub fn cast_typed(
    value: &Value,
    from: &LogicalType,
    target: &LogicalType,
    try_cast: bool,
    zone: Option<SessionTimeZone>,
) -> Option<Result<Value>> {
    if !involved(from, target) {
        return None;
    }
    Some(match (from, target, value) {
        (_, _, Value::Null) => Ok(Value::Null),
        (_, LogicalType::Jsonb, _) => cast_to_jsonb(value, from, try_cast, zone),
        (LogicalType::Jsonb, _, Value::Varchar(text)) => cast_from_json(text, target, try_cast),
        (_, LogicalType::Json, _) => cast_to_json(value, from, try_cast, zone),
        (LogicalType::Json, _, Value::Varchar(text)) => cast_from_json(text, target, try_cast),
        (_, LogicalType::Varchar, Value::List { values, .. }) => {
            let items: Vec<String> = values
                .iter()
                .map(|item| match item {
                    Value::Varchar(text) => text.clone(),
                    _ => "NULL".to_string(),
                })
                .collect();
            Ok(Value::Varchar(format!("[{}]", items.join(", "))))
        }
        // A document inside a struct, a list or a map is read as one, which needs its type.
        (_, LogicalType::Variant, _) => Ok(crate::common::variant::to_variant(value, from)),
        _ => cast_value(value, target, try_cast),
    })
}

/// A value a cast to `JSONB` reads: a string or a `JSON` document is parsed and put in the normal
/// form of PostgreSQL, and anything else is first made into a document as a cast to `JSON` does.
///
/// # Errors
///
/// What [`brew_pgtypes::jsonb_in`] and [`cast_to_json`] report.
pub fn cast_to_jsonb(
    value: &Value,
    from: &LogicalType,
    try_cast: bool,
    zone: Option<SessionTimeZone>,
) -> Result<Value> {
    let text = match (value, from) {
        (Value::Null, _) => return Ok(Value::Null),
        (
            Value::Varchar(text),
            LogicalType::Varchar | LogicalType::Json | LogicalType::Jsonb | LogicalType::Null,
        ) => text.clone(),
        _ => match cast_to_json(value, from, try_cast, zone)? {
            Value::Varchar(text) => text,
            other => return Ok(other),
        },
    };
    match brew_pgtypes::jsonb_in(&text, brew_pgtypes::StackDepth::default()) {
        Ok(normal) => Ok(Value::Varchar(normal)),
        Err(_) if try_cast => Ok(Value::Null),
        Err(error) => Err(error.into()),
    }
}

/// A column cast into or out of `JSON`, and nothing for a cast that has nothing to do with it, as
/// [`cast_typed`] reads one value.
///
/// # Errors
///
/// What [`cast_typed`] reports.
pub fn cast_vector(
    input: &Vector,
    target: &LogicalType,
    try_cast: bool,
    zone: Option<SessionTimeZone>,
) -> Result<Option<Vector>> {
    let from = input.logical_type();
    if !involved(from, target) {
        return Ok(None);
    }
    // row at a time: a document is read and written whole, so there is no column of numbers to
    // sweep, and every row is a parse or a write either way.
    let mut values = Vec::with_capacity(input.len());
    for index in 0..input.len() {
        let value = input.try_value_at(index)?;
        values.push(cast_typed(&value, from, target, try_cast, zone).unwrap_or(Ok(value))?);
    }
    Vector::from_values(target.clone(), &values).map(Some)
}

/// The name the pin's `json_type` gives a value.
pub fn type_name(node: &Node) -> &'static str {
    match node {
        Node::Null => "NULL",
        Node::Bool(_) => "BOOLEAN",
        Node::Unsigned(_) => "UBIGINT",
        Node::Signed(_) => "BIGINT",
        Node::Real(..) | Node::Raw(_) => "DOUBLE",
        Node::Str(_) => "VARCHAR",
        Node::Array(_) => "ARRAY",
        Node::Object(_) => "OBJECT",
    }
}

/// A value of a document a cast out of `JSON` reads.
///
/// # Errors
///
/// The pin's refusals: a container where a scalar was wanted, the wrong kind of container, a struct
/// key the object does not have or has too many of, and a scalar that does not convert.
pub fn cast_from_json(text: &str, target: &LogicalType, try_cast: bool) -> Result<Value> {
    if matches!(target, LogicalType::Varchar | LogicalType::Json) {
        return Ok(Value::Varchar(text.to_string()));
    }
    if *target == LogicalType::Variant {
        return match read(text) {
            // A document that is only `null` is a null, where a null inside one is the null kind.
            Ok(document) if matches!(document.nodes[0], Node::Null) => Ok(Value::Null),
            Ok(document) => Ok(Value::Variant(document.variant(0))),
            Err(_) if try_cast => Ok(Value::Null),
            Err(malformed) => Err(Error::conversion(malformed.describe(text))),
        };
    }
    // The pin reads a document the way it reads a JSON file, and that has no reader for this one.
    if *target == LogicalType::BigNum {
        return Err(Error::not_implemented(format!(
            "Cannot read a value of type {target} from a json file"
        )));
    }
    let document = match read(text) {
        Ok(document) => document,
        Err(_) if try_cast => return Ok(Value::Null),
        Err(malformed) => return Err(Error::conversion(malformed.describe(text))),
    };
    document.convert(0, target, if try_cast { Reading::Try } else { Reading::Cast })
}

/// How strictly a document is read into a type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reading {
    /// A cast, which refuses a key the struct has no field for as well as all that `Strict` does.
    Cast,
    /// `json_transform_strict`, which refuses a missing key, a repeated one and a value that does
    /// not convert, and passes over a key the struct has no field for.
    Strict,
    /// `json_transform`, where what does not convert is a null in its place.
    Lenient,
    /// A `TRY_CAST`, which is lenient but for a key a map cannot read, which it still raises.
    Try,
}

/// The functions that read a document into the type a constant structure names, which the binder
/// What the pin adds to the reason a key of an object could not be read into the key type of a
/// map, since a map has no place for a null key.
pub const NULL_KEY: &str = ". Cannot default to NULL, because map keys cannot be NULL";

impl Document {
    /// The value at a position read as a type. A `TRY_CAST` is lenient the way the pin's is, where
    /// what does not convert is a null in its place rather than the whole value, so a struct read
    /// from an array is a struct of nulls and a key the struct has no field for is passed over.
    pub fn convert(&self, at: usize, target: &LogicalType, reading: Reading) -> Result<Value> {
        let lenient = matches!(reading, Reading::Lenient | Reading::Try);
        let node = &self.nodes[at];
        if matches!(node, Node::Null) {
            return Ok(Value::Null);
        }
        let outcome = self.converted(at, target, reading);
        if let Err(error) = &outcome
            && reading == Reading::Try
            && error.message().ends_with(NULL_KEY)
        {
            return outcome;
        }
        if lenient && outcome.is_err() {
            if let LogicalType::Struct(fields) = target
                && !Field::unnamed(fields)
            {
                let nulls = fields.iter().map(|field| (field.name.clone(), Value::Null)).collect();
                return Ok(Value::Struct(nulls));
            }
            return Ok(Value::Null);
        }
        outcome
    }

    pub fn converted(&self, at: usize, target: &LogicalType, reading: Reading) -> Result<Value> {
        let lenient = matches!(reading, Reading::Lenient | Reading::Try);
        let node = &self.nodes[at];
        let expected = |wanted: &str| {
            Error::conversion(format!(
                "Expected {wanted}, but got {}: {}",
                type_name(node),
                self.written(at)
            ))
        };
        match target {
            LogicalType::Json => Ok(Value::Varchar(self.written(at))),
            LogicalType::Varchar => Ok(Value::Varchar(match node {
                Node::Str(text) => text.clone(),
                _ => self.written(at),
            })),
            LogicalType::List(element) | LogicalType::Array(element, _) => {
                let Node::Array(children) = node else { return Err(expected("ARRAY")) };
                if let LogicalType::Array(_, size) = target
                    && children.len() != *size as usize
                {
                    return Err(Error::conversion(format!(
                        "Expected array of size {size}, but got '{}' with size {}",
                        self.written(at),
                        children.len()
                    )));
                }
                let values = children
                    .iter()
                    .map(|&child| self.convert(child, element, reading))
                    .collect::<Result<Vec<_>>>()?;
                Ok(Value::List { element: element.as_ref().clone(), values })
            }
            // A TUPLE is read from an array by position, where a missing element is a null and
            // one past the last field is passed over, as the pin's is.
            LogicalType::Struct(fields) if Field::unnamed(fields) => {
                let Node::Array(children) = node else { return Err(expected("ARRAY")) };
                let mut values = Vec::with_capacity(fields.len());
                for (index, field) in fields.iter().enumerate() {
                    let value = match children.get(index) {
                        Some(&child) => self.convert(child, &field.ty, reading)?,
                        None => Value::Null,
                    };
                    values.push((field.name.clone(), value));
                }
                Ok(Value::Struct(values))
            }
            LogicalType::Struct(fields) => {
                let Node::Object(children) = node else { return Err(expected("OBJECT")) };
                let mut seen = vec![false; fields.len()];
                for (key, _) in children {
                    match fields.iter().position(|field| field.name == *key) {
                        Some(field) if seen[field] && !lenient => {
                            return Err(Error::conversion(format!(
                                "Object {} has duplicate key \"{key}\"",
                                self.written(at)
                            )));
                        }
                        Some(field) => seen[field] = true,
                        None if reading == Reading::Cast => {
                            return Err(Error::conversion(format!(
                                "Object {} has unknown key \"{key}\"",
                                self.written(at)
                            )));
                        }
                        None => {}
                    }
                }
                let mut values = Vec::with_capacity(fields.len());
                for field in fields {
                    let Some((_, child)) = children.iter().find(|(key, _)| *key == field.name)
                    else {
                        if lenient {
                            values.push((field.name.clone(), Value::Null));
                            continue;
                        }
                        return Err(Error::conversion(format!(
                            "Object {} does not have key \"{}\"",
                            self.written(at),
                            field.name
                        )));
                    };
                    values.push((field.name.clone(), self.convert(*child, &field.ty, reading)?));
                }
                Ok(Value::Struct(values))
            }
            // A union is read from an object of one key, the member's name, as the pin writes it.
            LogicalType::Union(members) => {
                let Node::Object(children) = node else {
                    // The pin names the kind the way its parser does, a boolean by its value.
                    let got = match node {
                        Node::Bool(true) => "true",
                        Node::Bool(false) => "false",
                        Node::Unsigned(_) => "uint",
                        Node::Signed(_) => "sint",
                        Node::Real(..) | Node::Raw(_) => "real",
                        Node::Str(_) => "string",
                        Node::Array(_) => "array",
                        Node::Null | Node::Object(_) => "null",
                    };
                    return Err(Error::conversion(format!(
                        "Expected an object representing a union, got {got}"
                    )));
                };
                let (key, child) = match &children[..] {
                    [] => return Err(Error::conversion("Found empty object, instead of union")),
                    [(key, child)] => (key, *child),
                    _ => {
                        return Err(Error::conversion(
                            "Found object containing more than one key, instead of union",
                        ));
                    }
                };
                let Some(at) = members.iter().position(|member| member.name == *key) else {
                    return Err(Error::conversion(format!(
                        "Found object containing unknown key, instead of union: {key}"
                    )));
                };
                Ok(Value::Union {
                    members: members.clone(),
                    tag: u8::try_from(at)
                        .map_err(|_| Error::internal("a union has too many members"))?,
                    value: Box::new(self.convert(child, &members[at].ty, reading)?),
                })
            }
            LogicalType::Map(key, value) => {
                let Node::Object(children) = node else { return Err(expected("OBJECT")) };
                let entries = children
                    .iter()
                    .map(|(name, child)| {
                        let name = Document { nodes: vec![Node::Str(name.clone())] }
                            .converted(0, key, reading)
                            .map_err(|error| {
                                Error::conversion(format!("{}{NULL_KEY}", error.message()))
                            })?;
                        Ok((name, self.convert(*child, value, reading)?))
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(Value::map(key.as_ref().clone(), value.as_ref().clone(), entries))
            }
            // A boolean is read the way a number is, as the pin does.
            _ if target.is_numeric() || *target == LogicalType::Boolean => {
                let kind = if matches!(target, LogicalType::Decimal { .. }) {
                    "decimal"
                } else {
                    "numerical"
                };
                // The pin reads a decimal from the digits as written, which a double may have
                // rounded, and names those digits when they do not fit.
                let digits = match node {
                    Node::Real(_, Some(text)) if kind == "decimal" => Some(text.to_string()),
                    _ => None,
                };
                let failed = || {
                    let shown = digits.clone().unwrap_or_else(|| self.written(at));
                    Error::conversion(format!("Failed to cast value to {kind}: {shown}"))
                };
                let scalar = match &digits {
                    Some(text) => Value::Varchar(text.clone()),
                    None => self.scalar_value(node).ok_or_else(failed)?,
                };
                if let Value::Varchar(text) = &scalar
                    && reading != Reading::Lenient
                    && !strict_text(text, target)
                {
                    return Err(failed());
                }
                match cast_value(&scalar, target, true) {
                    Ok(Value::Null) | Err(_) => Err(failed()),
                    Ok(value) => Ok(value),
                }
            }
            _ => {
                let scalar =
                    self.scalar_value(node).unwrap_or_else(|| Value::Varchar(self.written(at)));
                cast_value(&scalar, target, false).map_err(|error| {
                    Error::conversion(format!(
                        "{}\n If this error occurred during read_json, line/object number information is approximate",
                        error.message()
                    ))
                })
            }
        }
    }

    /// The SQL value a scalar of a document is, and nothing for a container.
    pub fn scalar_value(&self, node: &Node) -> Option<Value> {
        Some(match node {
            Node::Null => Value::Null,
            Node::Bool(flag) => Value::Boolean(*flag),
            Node::Unsigned(number) => Value::UBigInt(*number),
            Node::Signed(number) => Value::BigInt(*number),
            Node::Real(number, _) => Value::Double(*number),
            Node::Raw(text) | Node::Str(text) => Value::Varchar(text.clone()),
            Node::Array(_) | Node::Object(_) => return None,
        })
    }
}

/// Whether a string a strict reading turns into a number is written the way the pin's strict cast
/// takes one. That refuses a leading plus, a leading zero, and for a whole number a fraction, an
/// exponent or an underscore between digits, while a hexadecimal or binary one is still taken. A
/// real number may not have spaces after it, and a boolean may not be `y`, `n`, `1` or `0`. A
/// decimal is read the same either way.
pub fn strict_text(text: &str, target: &LogicalType) -> bool {
    let space = |c: char| matches!(c, ' ' | '\t' | '\n' | '\u{b}' | '\u{c}' | '\r');
    let body = text.trim_start_matches(space);
    let bytes = body.as_bytes();
    let leading_zero = bytes.len() > 1 && bytes[0] == b'0' && bytes[1].is_ascii_digit();
    if *target == LogicalType::Boolean {
        return !matches!(text.to_ascii_lowercase().as_str(), "y" | "n" | "1" | "0");
    }
    if body.starts_with('+') {
        return false;
    }
    if target.is_integer() {
        let body = body.trim_end_matches(space);
        if let Some(digits) = body.strip_prefix('-') {
            return digits.bytes().all(|byte| byte.is_ascii_digit());
        }
        if matches!(bytes, [b'0', b'x' | b'X' | b'b' | b'B', ..]) {
            return true;
        }
        return !leading_zero && body.bytes().all(|byte| byte.is_ascii_digit());
    }
    if matches!(target, LogicalType::Float | LogicalType::Double) {
        return !leading_zero && !body.ends_with(space);
    }
    true
}
