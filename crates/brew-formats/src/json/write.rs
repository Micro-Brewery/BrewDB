//! Pure streaming JSON writer generic over `W: Write`.
//!
//! A row is one object keyed by the column names, with no spaces, which is what the pin's
//! `to_json` of the row writes. A number or a bool is bare, a decimal is written as the double it
//! casts to, a list is an array, a struct and a map are objects, and anything else is the string
//! its cast to `VARCHAR` reads. The rows go one to a line, or with `ARRAY` into one array with a
//! row a line after a tab, where no rows at all is an array holding one empty line.

use std::fmt::Debug;
use std::io::Write;

use brew_common::{Error, Field, LogicalType, Result, SessionTimeZone, Value};
use brew_functions::common::cast::{cast_in_time_zone, cast_value};
use brew_functions::kernels::strftime::Format;
use brew_storage::format::{FormatWriter, JsonWriteOptions, WrittenFileStats};
use brew_vector::{Chunk, Vector};

/// Streaming JSON encoder writing rows into an arbitrary `W: Write` sink.
#[derive(Debug)]
pub struct Writer<W: Write> {
    out: W,
    names: Vec<String>,
    types: Vec<LogicalType>,
    array: bool,
    moments: Moments,
    bytes: u64,
    rows: usize,
    line: String,
}

impl<W: Write> Writer<W> {
    /// Starts a JSON stream with `fields`, parsing any `date_format`/`timestamp_format` and
    /// writing the opening `[` line when `options.array` is enabled.
    ///
    /// # Errors
    ///
    /// Returns an error if a date/timestamp format string is invalid or writing the array prefix
    /// fails.
    pub fn new(
        mut out: W,
        fields: &[Field],
        options: &JsonWriteOptions,
        zone: SessionTimeZone,
    ) -> Result<Self> {
        let moments = Moments {
            zone,
            date: options.date_format.as_deref().map(Format::parse).transpose()?,
            timestamp: options.timestamp_format.as_deref().map(Format::parse).transpose()?,
        };
        let mut bytes = 0_u64;
        if options.array {
            out.write_all(b"[\n").map_err(write_failed)?;
            bytes += 2;
        }
        let (names, types) =
            fields.iter().map(|field| (field.name.clone(), field.ty.clone())).unzip();
        Ok(Self {
            out,
            names,
            types,
            array: options.array,
            moments,
            bytes,
            rows: 0,
            line: String::new(),
        })
    }

    /// Encodes and writes one chunk of rows.
    ///
    /// # Errors
    ///
    /// Returns an error if casting/formatting fails or the underlying write fails.
    pub fn write_chunk(&mut self, chunk: &Chunk) -> Result<()> {
        let mut columns = Vec::with_capacity(chunk.width());
        for (column, ty) in self.types.iter().enumerate() {
            let vector = chunk.column(column)?;
            columns.push(if quoted(ty) && !self.moments.formats(ty) {
                cast_in_time_zone(vector, &LogicalType::Varchar, false, Some(self.moments.zone))?
            } else {
                vector.clone()
            });
        }
        // row at a time: a JSON file is written one object per row.
        for row in 0..chunk.len() {
            self.line.clear();
            if self.array {
                self.line.push_str(if self.rows == 0 { "\t" } else { ",\n\t" });
            }
            self.line.push('{');
            for (column, vector) in columns.iter().enumerate() {
                if column > 0 {
                    self.line.push(',');
                }
                string(&mut self.line, &self.names[column]);
                self.line.push(':');
                json(
                    &mut self.line,
                    &vector.try_value_at(row)?,
                    &self.types[column],
                    &self.moments,
                )?;
            }
            self.line.push('}');
            if !self.array {
                self.line.push('\n');
            }
            self.out.write_all(self.line.as_bytes()).map_err(write_failed)?;
            self.bytes += self.line.len() as u64;
            self.rows += 1;
        }
        Ok(())
    }

    /// Total bytes written to the sink so far.
    #[must_use]
    pub const fn bytes_written(&self) -> u64 {
        self.bytes
    }

    /// Writes any closing JSON array trailer, flushes the underlying sink, and returns it.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if writing or flushing fails.
    pub fn finish(mut self) -> Result<W> {
        self.write_trailer()?;
        Ok(self.out)
    }

    fn write_trailer(&mut self) -> Result<()> {
        if self.array {
            let end: &[u8] = if self.rows == 0 { b"\t\n]\n" } else { b"\n]\n" };
            self.out.write_all(end).map_err(write_failed)?;
            self.bytes += end.len() as u64;
        }
        self.out.flush().map_err(write_failed)?;
        Ok(())
    }
}

impl<W: Write + Debug + Send> FormatWriter for Writer<W> {
    fn write_chunk(&mut self, chunk: &Chunk) -> Result<()> {
        Self::write_chunk(self, chunk)
    }

    fn bytes_written(&self) -> u64 {
        self.bytes
    }

    fn finish(mut self: Box<Self>) -> Result<WrittenFileStats> {
        self.write_trailer()?;
        Ok(WrittenFileStats {
            rows: self.rows,
            bytes: self.bytes,
            footer_bytes: 0,
            columns: Vec::new(),
            row_groups: 0,
        })
    }
}

fn write_failed(error: std::io::Error) -> Error {
    Error::io(format!("Could not write JSON stream: {error}"))
}

/// Whether a value of `ty` is written as a JSON string, the text of its cast to `VARCHAR`.
fn quoted(ty: &LogicalType) -> bool {
    !matches!(
        ty,
        LogicalType::Null
            | LogicalType::Boolean
            | LogicalType::TinyInt
            | LogicalType::SmallInt
            | LogicalType::Integer
            | LogicalType::BigInt
            | LogicalType::HugeInt
            | LogicalType::UTinyInt
            | LogicalType::USmallInt
            | LogicalType::UInteger
            | LogicalType::UBigInt
            | LogicalType::UHugeInt
            | LogicalType::Float
            | LogicalType::Double
            | LogicalType::Decimal { .. }
            | LogicalType::List(_)
            | LogicalType::Array(..)
            | LogicalType::Struct(_)
            | LogicalType::Map(..)
            | LogicalType::Union(_)
    )
}

/// Appends one value of type `ty`. A whole column of a quoted type arrives already cast to
/// `VARCHAR`, and what is nested in a list, a struct or a map is cast here, one value at a time.
fn json(line: &mut String, value: &Value, ty: &LogicalType, moments: &Moments) -> Result<()> {
    match value {
        Value::Null => line.push_str("null"),
        Value::Boolean(value) => line.push_str(if *value { "true" } else { "false" }),
        Value::TinyInt(value) => line.push_str(&value.to_string()),
        Value::SmallInt(value) => line.push_str(&value.to_string()),
        Value::Integer(value) => line.push_str(&value.to_string()),
        Value::BigInt(value) if !quoted(ty) => line.push_str(&value.to_string()),
        Value::HugeInt(value) if !quoted(ty) => line.push_str(&value.to_string()),
        Value::UTinyInt(value) => line.push_str(&value.to_string()),
        Value::USmallInt(value) => line.push_str(&value.to_string()),
        Value::UInteger(value) => line.push_str(&value.to_string()),
        Value::UBigInt(value) => line.push_str(&value.to_string()),
        Value::UHugeInt(value) => line.push_str(&value.to_string()),
        Value::Float(value) => double(line, f64::from(*value)),
        Value::Double(value) => double(line, *value),
        Value::Decimal { .. } => match cast_value(value, &LogicalType::Double, false)? {
            Value::Double(value) => double(line, value),
            other => line.push_str(&other.to_string()),
        },
        Value::Varchar(text) => string(line, text),
        Value::List { values, .. } => {
            let element = match ty {
                LogicalType::List(element) | LogicalType::Array(element, _) => element.as_ref(),
                _ => &LogicalType::Null,
            };
            line.push('[');
            for (at, value) in values.iter().enumerate() {
                if at > 0 {
                    line.push(',');
                }
                json(line, value, element, moments)?;
            }
            line.push(']');
        }
        Value::Struct(fields) => {
            let types = match ty {
                LogicalType::Struct(types) => types.as_slice(),
                _ => &[],
            };
            line.push('{');
            for (at, (name, value)) in fields.iter().enumerate() {
                if at > 0 {
                    line.push(',');
                }
                string(line, name);
                line.push(':');
                let ty = types.get(at).map_or(&LogicalType::Null, |field| &field.ty);
                json(line, value, ty, moments)?;
            }
            line.push('}');
        }
        Value::Map { key, value: value_type, entries } => {
            line.push('{');
            for (at, (name, value)) in entries.iter().enumerate() {
                if at > 0 {
                    line.push(',');
                }
                match moments.text(name, key)? {
                    Some(name) => string(line, &name),
                    None => line.push_str("null"),
                }
                line.push(':');
                json(line, value, value_type, moments)?;
            }
            line.push('}');
        }
        // A union is an object of the one member it holds, under the member's name.
        Value::Union { members, tag, value } => {
            let Some(member) = members.get(usize::from(*tag)) else {
                return Err(Error::internal("a union tag names no member"));
            };
            line.push('{');
            string(line, &member.name);
            line.push(':');
            json(line, value, &member.ty, moments)?;
            line.push('}');
        }
        other => match moments.text(other, ty)? {
            Some(text) => string(line, &text),
            None => line.push_str("null"),
        },
    }
    Ok(())
}

/// What the JSON writer needs to write a moment: the session's time zone, and the `dateformat`
/// and the `timestampformat` it was given, if any.
#[derive(Debug)]
struct Moments {
    zone: SessionTimeZone,
    date: Option<Format>,
    timestamp: Option<Format>,
}

impl Moments {
    /// The text a value that is not a JSON number, a list or an object is written as: a moment
    /// through its format, and anything else as its cast to `VARCHAR` under the session's zone.
    fn text(&self, value: &Value, ty: &LogicalType) -> Result<Option<String>> {
        match self.formatted(value)? {
            Some(text) => Ok(Some(text)),
            None => text(value, ty, self.zone),
        }
    }

    /// Whether a value of `ty` is written through one of the formats rather than its cast.
    fn formats(&self, ty: &LogicalType) -> bool {
        match ty {
            LogicalType::Date => self.date.is_some(),
            LogicalType::Timestamp
            | LogicalType::TimestampS
            | LogicalType::TimestampMs
            | LogicalType::TimestampNs
            | LogicalType::TimestampTz => self.timestamp.is_some(),
            _ => false,
        }
    }

    /// The text of a date or a timestamp written through its format, or `None` for any other
    /// value and for a moment there is no format for. A timestamp in seconds or milliseconds is
    /// written as a timestamp in microseconds, and one with a time zone as the wall clock it shows
    /// in the session's zone, which are the pin's answers.
    fn formatted(&self, value: &Value) -> Result<Option<String>> {
        let written = match (value, &self.date, &self.timestamp) {
            (Value::Date(_), Some(format), _) => format.write(value)?,
            (Value::Timestamp(_) | Value::TimestampNs(_), _, Some(format)) => {
                format.write(value)?
            }
            (Value::TimestampS(_) | Value::TimestampMs(_), _, Some(format)) => {
                format.write(&cast_value(value, &LogicalType::Timestamp, false)?)?
            }
            (Value::TimestampTz(micros), _, Some(format)) => {
                format.write_zoned(*micros, self.zone)?
            }
            _ => return Ok(None),
        };
        Ok(match written {
            Value::Null => None,
            Value::Varchar(text) => Some(text),
            other => Some(other.to_string()),
        })
    }
}

/// A value's cast to `VARCHAR` under the session's time zone, or `None` for a null.
fn text(value: &Value, ty: &LogicalType, zone: SessionTimeZone) -> Result<Option<String>> {
    let ty = if matches!(ty, LogicalType::Null) { value.logical_type() } else { ty.clone() };
    let vector = Vector::from_values(ty, std::slice::from_ref(value))?;
    let cast = cast_in_time_zone(&vector, &LogicalType::Varchar, false, Some(zone))?;
    Ok(match cast.try_value_at(0)? {
        Value::Null => None,
        Value::Varchar(text) => Some(text),
        other => Some(other.to_string()),
    })
}

/// Appends `text` as a JSON string, escaped the way the pin's writer escapes it.
fn string(line: &mut String, text: &str) {
    line.push('"');
    for character in text.chars() {
        match character {
            '"' => line.push_str("\\\""),
            '\\' => line.push_str("\\\\"),
            '\n' => line.push_str("\\n"),
            '\t' => line.push_str("\\t"),
            '\r' => line.push_str("\\r"),
            '\u{8}' => line.push_str("\\b"),
            '\u{c}' => line.push_str("\\f"),
            control if u32::from(control) < 0x20 => {
                line.push_str(&format!("\\u{:04X}", u32::from(control)));
            }
            other => line.push(other),
        }
    }
    line.push('"');
}

/// Appends a double the way the pin's JSON writer does: the shortest digits that read back the
/// same, laid out plainly with a `.0` on a whole number when the exponent is from -6 to 20, and as
/// `1.5e-7` or `1e21` outside that, with `Infinity`, `-Infinity` and `NaN` bare.
fn double(line: &mut String, value: f64) {
    if value.is_nan() {
        line.push_str("NaN");
        return;
    }
    if value.is_infinite() {
        line.push_str(if value > 0.0 { "Infinity" } else { "-Infinity" });
        return;
    }
    if value == 0.0 {
        line.push_str(if value.is_sign_negative() { "-0.0" } else { "0.0" });
        return;
    }
    let scientific = format!("{:e}", value.abs());
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((scientific.as_str(), "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    let digits = mantissa.replace('.', "");
    if value < 0.0 {
        line.push('-');
    }
    if !(-6..=20).contains(&exponent) {
        line.push_str(mantissa);
        line.push('e');
        line.push_str(&exponent.to_string());
        return;
    }
    if exponent < 0 {
        line.push_str("0.");
        for _ in 0..(-exponent - 1) {
            line.push('0');
        }
        line.push_str(&digits);
        return;
    }
    let whole = usize::try_from(exponent).unwrap_or(0) + 1;
    if digits.len() <= whole {
        line.push_str(&digits);
        for _ in digits.len()..whole {
            line.push('0');
        }
        line.push_str(".0");
    } else {
        line.push_str(&digits[..whole]);
        line.push('.');
        line.push_str(&digits[whole..]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_ndjson_and_array_modes_in_memory() {
        let fields =
            vec![Field::new("i", LogicalType::Integer), Field::new("s", LogicalType::Varchar)];
        let chunk = Chunk::new(vec![
            Vector::from_values(LogicalType::Integer, &[Value::Integer(1), Value::Integer(2)])
                .unwrap(),
            Vector::from_values(
                LogicalType::Varchar,
                &[Value::Varchar("a\"b".into()), Value::Null],
            )
            .unwrap(),
        ])
        .unwrap();

        let mut ndjson = Writer::new(
            Vec::new(),
            &fields,
            &JsonWriteOptions::default(),
            SessionTimeZone::default(),
        )
        .unwrap();
        ndjson.write_chunk(&chunk).unwrap();
        assert_eq!(
            String::from_utf8(ndjson.finish().unwrap()).unwrap(),
            "{\"i\":1,\"s\":\"a\\\"b\"}\n{\"i\":2,\"s\":null}\n"
        );

        let mut array = Writer::new(
            Vec::new(),
            &fields,
            &JsonWriteOptions { array: true, ..JsonWriteOptions::default() },
            SessionTimeZone::default(),
        )
        .unwrap();
        array.write_chunk(&chunk).unwrap();
        assert_eq!(
            String::from_utf8(array.finish().unwrap()).unwrap(),
            "[\n\t{\"i\":1,\"s\":\"a\\\"b\"},\n\t{\"i\":2,\"s\":null}\n]\n"
        );

        let empty_array = Writer::new(
            Vec::new(),
            &fields,
            &JsonWriteOptions { array: true, ..JsonWriteOptions::default() },
            SessionTimeZone::default(),
        )
        .unwrap();
        assert_eq!(String::from_utf8(empty_array.finish().unwrap()).unwrap(), "[\n\t\n]\n");
    }
}
