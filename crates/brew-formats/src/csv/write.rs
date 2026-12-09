//! Pure streaming CSV writer generic over `W: Write`.
//!
//! Every value is written as its cast to `VARCHAR` under the session's time zone, which is what the
//! pin writes: a list is `[1, 2]`, a double is `1e+20`, a blob is `\x00\xFF`. A value is quoted
//! when it holds the delimiter, the quote or a line break, or when it reads the same as a null
//! would, so an empty string beside an empty null is `""` and a null is nothing at all. An escape
//! character alone does not quote a value. Spaces at either end are left bare, the way the pin
//! leaves them.

use std::fmt::Debug;
use std::io::Write;

use brew_common::{Error, Field, LogicalType, Result, SessionTimeZone, Value};
use brew_functions::common::cast::cast_in_time_zone;
use brew_storage::format::{CsvWriteOptions, FormatWriter, WrittenFileStats};
use brew_vector::Chunk;

/// Streaming CSV encoder writing rows into an arbitrary `W: Write` sink.
#[derive(Debug)]
pub struct Writer<W: Write> {
    out: W,
    options: CsvWriteOptions,
    zone: SessionTimeZone,
    /// Whether every value of a column is quoted (`FORCE_QUOTE`).
    forced: Vec<bool>,
    bytes: u64,
    rows: usize,
    line: String,
}

impl<W: Write> Writer<W> {
    /// Starts a CSV stream with `fields`, validates `FORCE_QUOTE`, and writes the header line if
    /// requested.
    ///
    /// # Errors
    ///
    /// Returns a binder error if a `FORCE_QUOTE` column is not present in `fields`, or an I/O
    /// error if writing the header fails.
    pub fn new(
        mut out: W,
        fields: &[Field],
        options: CsvWriteOptions,
        zone: SessionTimeZone,
    ) -> Result<Self> {
        let forced = fields
            .iter()
            .map(|field| {
                options.force_quote_all
                    || options
                        .force_quote
                        .iter()
                        .any(|column| column.eq_ignore_ascii_case(&field.name))
            })
            .collect::<Vec<_>>();
        for column in &options.force_quote {
            if !fields.iter().any(|field| field.name.eq_ignore_ascii_case(column)) {
                return Err(Error::binder(format!(
                    "\"force_quote\" expected to find {column}, but it was not found in the table"
                )));
            }
        }
        let mut bytes = 0_u64;
        let mut line = String::new();
        if options.header {
            for (column, field) in fields.iter().enumerate() {
                if column > 0 {
                    line.push_str(&options.delimiter);
                }
                write_field(&mut line, &field.name, false, &options);
            }
            line.push('\n');
            out.write_all(line.as_bytes()).map_err(write_failed)?;
            bytes += line.len() as u64;
        }
        Ok(Self { out, options, zone, forced, bytes, rows: 0, line })
    }

    /// Encodes and writes one chunk of rows.
    ///
    /// # Errors
    ///
    /// Returns an error if casting a column to `VARCHAR` fails or the underlying write fails.
    pub fn write_chunk(&mut self, chunk: &Chunk) -> Result<()> {
        let mut columns = Vec::with_capacity(chunk.width());
        for column in 0..chunk.width() {
            columns.push(cast_in_time_zone(
                chunk.column(column)?,
                &LogicalType::Varchar,
                false,
                Some(self.zone),
            )?);
        }
        // row at a time: a CSV file is written a line per row, and every column is already text.
        for row in 0..chunk.len() {
            self.line.clear();
            for (column, vector) in columns.iter().enumerate() {
                if column > 0 {
                    self.line.push_str(&self.options.delimiter);
                }
                match vector.try_value_at(row)? {
                    Value::Null => self.line.push_str(&self.options.null),
                    Value::Varchar(text) => {
                        write_field(&mut self.line, &text, self.forced[column], &self.options);
                    }
                    other => {
                        write_field(
                            &mut self.line,
                            &other.to_string(),
                            self.forced[column],
                            &self.options,
                        );
                    }
                }
            }
            self.line.push('\n');
            self.out.write_all(self.line.as_bytes()).map_err(write_failed)?;
            self.bytes += self.line.len() as u64;
        }
        self.rows += chunk.len();
        Ok(())
    }

    /// Total bytes written to the sink so far.
    #[must_use]
    pub const fn bytes_written(&self) -> u64 {
        self.bytes
    }

    /// Flushes the underlying sink and returns it.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if flushing fails.
    pub fn finish(mut self) -> Result<W> {
        self.out.flush().map_err(write_failed)?;
        Ok(self.out)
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
        self.out.flush().map_err(write_failed)?;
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
    Error::io(format!("Could not write CSV stream: {error}"))
}

/// Appends one value, quoted if it has to be or was asked to be.
fn write_field(line: &mut String, text: &str, forced: bool, options: &CsvWriteOptions) {
    // An empty quote writes every value as it is, with nothing escaped either, whatever the escape
    // is. The pin does, and the corpus writes JSON lines that way through `quote ''`.
    if options.quote.is_empty() {
        line.push_str(text);
        return;
    }
    let quoted = forced
        || text == options.null
        || text.contains(options.delimiter.as_str())
        || (!options.quote.is_empty() && text.contains(options.quote.as_str()))
        || text.contains(['\n', '\r']);
    if !quoted {
        line.push_str(text);
        return;
    }
    line.push_str(&options.quote);
    let mut rest = text;
    while !rest.is_empty() {
        let special = [options.quote.as_str(), options.escape.as_str()]
            .into_iter()
            .filter(|mark| !mark.is_empty())
            .find(|mark| rest.starts_with(mark));
        if let Some(mark) = special {
            line.push_str(&options.escape);
            line.push_str(mark);
            rest = &rest[mark.len()..];
        } else {
            let next = rest.chars().next().map_or(1, char::len_utf8);
            line.push_str(&rest[..next]);
            rest = &rest[next..];
        }
    }
    line.push_str(&options.quote);
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_vector::Vector;

    #[test]
    fn writes_csv_header_quotes_and_nulls_in_memory() {
        let fields = vec![
            Field::new("id", LogicalType::Integer),
            Field::new("name", LogicalType::Varchar),
        ];
        let mut writer = Writer::new(
            Vec::new(),
            &fields,
            CsvWriteOptions::default(),
            SessionTimeZone::default(),
        )
        .expect("opens writer");
        let chunk = Chunk::new(vec![
            Vector::from_values(LogicalType::Integer, &[Value::Integer(1), Value::Integer(2)])
                .unwrap(),
            Vector::from_values(
                LogicalType::Varchar,
                &[Value::Varchar("a,b".into()), Value::Null],
            )
            .unwrap(),
        ])
        .unwrap();
        writer.write_chunk(&chunk).expect("writes chunk");
        let bytes_written = writer.bytes_written();
        let bytes = writer.finish().expect("finishes");
        assert_eq!(bytes_written, bytes.len() as u64);
        assert_eq!(String::from_utf8(bytes).unwrap(), "id,name\n1,\"a,b\"\n2,\n");
    }

    #[test]
    fn rejects_unknown_force_quote_column() {
        let fields = vec![Field::new("id", LogicalType::Integer)];
        let options = CsvWriteOptions {
            force_quote: vec!["missing".to_string()],
            ..CsvWriteOptions::default()
        };
        let err = Writer::new(Vec::new(), &fields, options, SessionTimeZone::default())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("\"force_quote\" expected to find missing, but it was not found in the table"),
            "{err}"
        );
    }
}
