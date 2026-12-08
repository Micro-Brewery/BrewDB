//! What a CSV file's punctuation is, and working it out from the bytes.
//!
//! A CSV file does not say how it is written. The delimiter, the quote, the escape and whether the
//! first line is a header are all conventions, and a reader that demands to be told them is a
//! reader every loader script has to be rewritten for. DuckDB sniffs, so this sniffs, and every
//! rule here was read off duckdb v1.4.1's `sniff_csv` rather than reasoned about.
//!
//! The candidates are DuckDB's: comma, pipe, semicolon and tab for the delimiter, and the double
//! quote for the quote and the escape. A file with no quote character in it is reported as having
//! no quote at all rather than as having the default one, which is visible in `sniff_csv` and is
//! reproduced because the same field is printed back in an error message.

use crate::csv::scan::Comments;

pub use brew_storage::format::{Given, Retype};

/// The delimiters tried, in the order they are tried.
///
/// Order settles a tie and ties happen: a one column file of `a;b` has neither a comma nor a tab in
/// it and is one column under both. Comma first is DuckDB's order and is the one that matters,
/// since the file that arrives with no clue in it is a comma separated one often enough.
pub const DELIMITERS: [u8; 4] = *b",|;\t";

/// The comments the sniffer tries when the call names none, which are the pin's: none, and `#`.
pub const COMMENTS: [Option<u8>; 2] = [None, Some(b'#')];

/// How a CSV file is punctuated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Dialect {
    /// The byte between two fields.
    pub delimiter: u8,
    /// The byte that opens and closes a field that may hold a delimiter or a newline, if the file
    /// has one.
    pub quote: Option<u8>,
    /// The byte that makes the next quote a literal one, if the file has one. When it is the quote
    /// itself, which is what RFC 4180 says and what every writer does, a doubled quote is one
    /// quote.
    pub escape: Option<u8>,
    /// Whether the first line names the columns rather than being one of them.
    pub header: bool,
    /// The byte that starts a comment, which runs to the end of its line, if the file has one.
    pub comment: Option<u8>,
}

/// Internal CSV-sniffer helpers on [`Given`] that depend on [`crate::csv::infer`] and [`Dialect`].
pub(crate) trait GivenExt {
    fn sample(&self) -> usize;
    fn sample_shown(&self) -> u64;
    fn clocks(&self) -> brew_common::Result<crate::csv::infer::Clocks>;
}

impl GivenExt for Given {
    fn sample(&self) -> usize {
        self.sample_chunks
            .map_or(crate::csv::infer::SAMPLE, |chunks| chunks.saturating_mul(Self::CHUNK))
    }

    fn sample_shown(&self) -> u64 {
        self.sample_chunks.map_or(crate::csv::infer::SAMPLE as u64, |chunks| {
            (chunks as u64).wrapping_mul(Self::CHUNK as u64)
        })
    }

    fn clocks(&self) -> brew_common::Result<crate::csv::infer::Clocks> {
        Ok(crate::csv::infer::Clocks {
            date: self.date_format.as_deref().map(given_written).transpose()?,
            timestamp: self.timestamp_format.as_deref().map(given_written).transpose()?,
        })
    }
}

/// How a byte is written in the block under a conversion error, and where it came from.
#[must_use]
pub(crate) fn given_shown(given: Option<u8>, sniffed: Option<u8>) -> String {
    format!("{} {}", Dialect::shown(sniffed), Given::source(given.is_some()))
}

/// A date or timestamp format a call gave, once it is known to be one.
///
/// # Errors
///
/// When it does not parse, in the pin's words.
pub(crate) fn given_format(text: &str) -> brew_common::Result<String> {
    given_written(text)?;
    Ok(text.to_string())
}

fn given_written(text: &str) -> brew_common::Result<crate::csv::infer::Written> {
    crate::csv::infer::Written::parse(text).map_err(|why| {
        brew_common::Error::invalid_input(format!("Could not parse DATEFORMAT: {why}"))
    })
}

impl Dialect {
    /// The dialect a file with nothing unusual in it has.
    #[must_use]
    pub const fn comma_separated() -> Self {
        Self { delimiter: b',', quote: None, escape: None, header: true, comment: None }
    }

    /// The quote byte, or the double quote when the file has none.
    ///
    /// A file with no quote in it still needs a byte to compare against while splitting, and the
    /// one that cannot appear is the one that never appeared. Splitting on the default is what makes
    /// a quote that turns up after the sample still read as a quote.
    #[must_use]
    pub const fn quote_byte(self) -> u8 {
        match self.quote {
            Some(quote) => quote,
            None => b'"',
        }
    }

    /// The escape byte, or the quote byte when the file has none.
    #[must_use]
    pub const fn escape_byte(self) -> u8 {
        match self.escape {
            Some(escape) => escape,
            None => self.quote_byte(),
        }
    }

    /// How a byte is written in the block DuckDB prints under a CSV error.
    ///
    /// A tab is `\t` there and a byte that is nothing is `(empty)`, which is why this takes the
    /// option rather than the byte.
    #[must_use]
    pub fn shown(byte: Option<u8>) -> String {
        match byte {
            None => "(empty)".to_string(),
            Some(b'\t') => "\\t".to_string(),
            Some(byte) => (byte as char).to_string(),
        }
    }
}

/// The line ending the first line of `sample` has, written the way the block under an error writes
/// it, which is `\n` for a sample with no line ending in it.
#[must_use]
pub fn line_ending(sample: &[u8]) -> &'static str {
    match sample.iter().position(|&byte| byte == b'\n' || byte == b'\r') {
        Some(at) if sample[at] == b'\r' && sample.get(at + 1) == Some(&b'\n') => "\\r\\n",
        Some(at) if sample[at] == b'\r' => "\\r",
        _ => "\\n",
    }
}

/// Which delimiter splits `sample` into the most columns, consistently.
///
/// Consistently is the whole test. Every candidate splits every line into some number of fields,
/// and the one to take is the candidate under which all the lines agree, because a delimiter that
/// is really just a character inside the data will land in some lines and not others. Among the
/// candidates that agree, the one that found the most columns wins, since a file is more likely to
/// have three columns separated by something than one column containing it. An empty sample has
/// nothing to count and is a comma.
///
/// Each comment in `comments` is tried with each delimiter, and a comment only counts when the
/// lines it takes out look like comments, which [`comments_fit`] decides. A file with no comment in
/// it splits the same with one as without, and the earlier candidate wins a tie, so the answer is
/// the delimiter and the comment.
#[must_use]
pub fn delimiter(sample: &[u8], quote: Option<u8>, comments: &[Option<u8>]) -> (u8, Option<u8>) {
    let mut best = (1usize, DELIMITERS[0], comments.first().copied().flatten());
    for &comment in comments {
        for candidate in DELIMITERS {
            let dialect =
                Dialect { delimiter: candidate, quote, escape: quote, header: false, comment };
            let Some(width) = consistent_width(sample, dialect, comments.len() > 1) else {
                continue;
            };
            if width > best.0 {
                best = (width, candidate, comment);
            }
        }
    }
    (best.1, best.2)
}

/// The first delimiter that splits every line of `sample` into `columns` fields, for a read that
/// set its columns.
///
/// The pin's sniffer only takes a dialect that finds as many columns as were set, so a file of one
/// column set as one is not split on a `|` that happens to be in it. Measured on
/// `v2.0.0-dev84237`, where a one line file with a `|` and a `;` in it is two columns sniffed and
/// one column read with `columns={'col1': 'BLOB'}`.
#[must_use]
pub fn delimiter_of_width(
    sample: &[u8],
    quote: Option<u8>,
    comments: &[Option<u8>],
    columns: usize,
) -> Option<(u8, Option<u8>)> {
    comments.iter().find_map(|&comment| {
        DELIMITERS.into_iter().find_map(|candidate| {
            let dialect =
                Dialect { delimiter: candidate, quote, escape: quote, header: false, comment };
            let width = consistent_width(sample, dialect, comments.len() > 1);
            (width == Some(columns)).then_some((candidate, comment))
        })
    })
}

/// The comment of `comments` that goes with a delimiter the call set, which is the first that
/// gives every line the same width, or the first of them when none does.
#[must_use]
pub fn delimiter_with(
    sample: &[u8],
    quote: Option<u8>,
    comments: &[Option<u8>],
    delimiter: u8,
) -> Option<u8> {
    let mut best = (0, comments.first().copied().flatten());
    for &comment in comments {
        let dialect = Dialect { delimiter, quote, escape: quote, header: false, comment };
        if let Some(width) = consistent_width(sample, dialect, comments.len() > 1)
            && width > best.0
        {
            best = (width, comment);
        }
    }
    best.1
}

/// The number of fields every line has under `dialect`, when they all have the same number.
///
/// With `doubt` set the dialect's comment is a guess, and a width it gives only counts when the
/// lines the comment took out look like comments.
fn consistent_width(sample: &[u8], dialect: Dialect, doubt: bool) -> Option<usize> {
    let mut at = 0;
    let mut fields = Vec::new();
    let mut width = None;
    let mut lines = 0;
    let mut comments = Comments::default();
    while at < sample.len() {
        let Some(next) =
            crate::csv::scan::record_noting(sample, at, dialect, true, &mut fields, &mut comments)
                .ok()?
        else {
            break;
        };
        at = next;
        lines += 1;
        match width {
            None => width = Some(fields.len()),
            Some(held) if held == fields.len() => {}
            Some(_) => return None,
        }
    }
    let width = if lines == 0 { None } else { width }?;
    if doubt && dialect.comment.is_some() && !comments_fit(&comments, width) {
        return None;
    }
    Some(width)
}

/// Whether what a guessed comment took out of a file looks like comments, the pin's
/// `AreCommentsAcceptable`.
///
/// At least one whole line has to have been a comment, and of the lines the comment touched, three
/// in five have to fit: a whole line that would not have had the file's width, or a line the
/// comment cut short that still has it. A `#` that is only ever part way through a line is data.
#[must_use]
pub fn comments_fit(comments: &Comments, width: usize) -> bool {
    let whole = if width == 1 { 0 } else { comments.lines };
    if whole == 0 {
        return false;
    }
    let cut = comments.mids.iter().filter(|&&found| found == width).count();
    let seen = comments.lines + comments.mids.len();
    (whole + cut) * 5 >= seen * 3
}

/// Whether the file uses a quote character at all, and which one.
///
/// Only the double quote is looked for, which is what `sniff_csv` reports and what every writer
/// emits. A field is quoted when the first byte after a delimiter or a line start is the quote, so
/// a double quote sitting in the middle of a field does not make the file a quoted one.
#[must_use]
pub fn quote(sample: &[u8]) -> Option<u8> {
    let mut at_field_start = true;
    for &byte in sample {
        if at_field_start && byte == b'"' {
            return Some(b'"');
        }
        at_field_start = byte == b'\n' || byte == b'\r' || DELIMITERS.contains(&byte);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_delimiter_is_the_one_every_line_agrees_on() {
        assert_eq!(delimiter(b"a,b,c\n1,2,3\n", None, &[None]).0, b',');
        assert_eq!(delimiter(b"a|b\n1|x\n", None, &[None]).0, b'|');
        assert_eq!(delimiter(b"a;b\n1;x\n", None, &[None]).0, b';');
        assert_eq!(delimiter(b"a\tb\n1\tx\n", None, &[None]).0, b'\t');
    }

    #[test]
    fn a_character_that_lands_in_some_lines_and_not_others_is_not_the_delimiter() {
        // The semicolon splits the first line into two and the second into one, so it is a
        // character in the data. The comma splits both into two and is the answer.
        let sample = b"a,b;c\n1,2\n";
        assert_eq!(delimiter(sample, None, &[None]).0, b',');
    }

    #[test]
    fn the_delimiter_that_finds_more_columns_wins_among_the_ones_that_agree() {
        // Every line is one field under a tab and three under a comma, and both are consistent.
        assert_eq!(delimiter(b"a,b,c\nx,y,z\n", None, &[None]).0, b',');
    }

    #[test]
    fn a_file_with_nothing_to_split_on_is_comma_separated_and_one_column() {
        assert_eq!(delimiter(b"a\nb\n", None, &[None]).0, b',');
    }

    #[test]
    fn the_line_ending_is_the_one_the_first_line_has() {
        assert_eq!(line_ending(b"a,b\r\n1,2\n"), "\\r\\n");
        assert_eq!(line_ending(b"a,b\r1,2\r"), "\\r");
        assert_eq!(line_ending(b"a,b\n1,2\r\n"), "\\n");
        assert_eq!(line_ending(b"a,b"), "\\n");
        assert_eq!(Given::new_line("\\r\\n").expect("takes it"), "\\r\\n");
        let error = Given::new_line("\n").unwrap_err();
        assert_eq!(error.message(), "This is not accepted as a newline: \n");
    }

    #[test]
    fn a_read_that_set_its_columns_takes_the_delimiter_that_finds_that_many() {
        assert_eq!(delimiter(b"a|b;c\n", None, &[None]).0, b'|');
        assert_eq!(delimiter_of_width(b"a|b;c\n", None, &[None], 1), Some((b',', None)));
        assert_eq!(delimiter_of_width(b"a|b;c\n", None, &[None], 2), Some((b'|', None)));
        assert_eq!(delimiter_of_width(b"a|b;c\n", None, &[None], 3), None);
    }

    #[test]
    fn a_comment_is_sniffed_when_the_lines_it_takes_out_look_like_comments() {
        assert_eq!(delimiter(b"a,b\n# c\n1,2\n3,4", None, &COMMENTS), (b',', Some(b'#')));
        assert_eq!(delimiter(b"a;b\n1;2\n#x\n", None, &COMMENTS), (b';', Some(b'#')));
        // A file with no comment in it is read without one.
        assert_eq!(delimiter(b"a,b\n1,2\n", None, &COMMENTS), (b',', None));
        // A `#` that is only ever part way through a line is data.
        assert_eq!(delimiter(b"a,#b,c\n1,#2,3\n", None, &COMMENTS), (b',', None));
        // A comment the call set is taken without the doubt.
        assert_eq!(delimiter(b"a,#b\n1,#2\n", None, &[Some(b'#')]), (b',', Some(b'#')));
        assert_eq!(delimiter_with(b"a|b\n#x\n1|2\n", None, &COMMENTS, b'|'), Some(b'#'));
        let sample = b"#x\na,b\n";
        assert_eq!(delimiter_of_width(sample, None, &COMMENTS, 2), Some((b',', Some(b'#'))));
    }

    #[test]
    fn comments_fit_when_three_in_five_of_the_lines_they_touch_do() {
        let fit = |lines, mids: &[usize], width| {
            comments_fit(&Comments { lines, mids: mids.to_vec() }, width)
        };
        assert!(fit(1, &[], 2));
        assert!(!fit(0, &[2, 2], 2));
        assert!(fit(1, &[2, 3], 2));
        assert!(!fit(1, &[3, 3], 2));
        // A whole line comment in a file of one column has the file's width and says nothing.
        assert!(!fit(3, &[], 1));
    }

    #[test]
    fn a_delimiter_inside_a_quoted_field_does_not_count() {
        let sample = b"a,b\n1,\"x,y\"\n";
        assert_eq!(delimiter(sample, Some(b'"'), &[None]).0, b',');
    }

    #[test]
    fn a_quote_is_found_where_a_field_starts_and_not_in_the_middle_of_one() {
        assert_eq!(quote(b"a,b\n1,\"x\"\n"), Some(b'"'));
        assert_eq!(quote(b"a,b\n1,x\n"), None);
        assert_eq!(quote(b"a,b\n1,he said \"hi\"\n"), None);
    }

    #[test]
    fn the_block_duckdb_prints_writes_a_tab_as_two_characters() {
        assert_eq!(Dialect::shown(None), "(empty)");
        assert_eq!(Dialect::shown(Some(b'\t')), "\\t");
        assert_eq!(Dialect::shown(Some(b',')), ",");
    }
}
