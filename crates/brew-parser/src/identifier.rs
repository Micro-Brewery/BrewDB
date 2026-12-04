//! SQL identifier quoting, splitting and keyword classification shared across dialects and layers.

use brew_common::generated::keywords::{KEYWORDS, LONGEST};

/// A word is not a keyword.
///
/// `u16::MAX` rather than an `Option<u16>`, which would be four bytes and would put a branch on
/// the path that reads the keyword out. There are 514 keywords and there is no prospect of 65,535.
pub const NOT_A_KEYWORD: u16 = u16::MAX;

/// The index of `word` in the generated keyword table, or [`NOT_A_KEYWORD`].
///
/// ASCII folded into a fixed buffer, because every keyword is a plain ASCII word and the longest
/// is 15 bytes, so a longer candidate cannot be one and never touches the table.
#[must_use]
pub fn lookup(word: &str) -> u16 {
    if word.len() > LONGEST {
        return NOT_A_KEYWORD;
    }
    let mut folded = [0u8; LONGEST];
    for (slot, byte) in folded.iter_mut().zip(word.bytes()) {
        *slot = byte.to_ascii_lowercase();
    }
    let folded = &folded[..word.len()];
    match KEYWORDS.binary_search_by(|(candidate, _)| candidate.as_bytes().cmp(folded)) {
        Ok(at) => at as u16,
        Err(_) => NOT_A_KEYWORD,
    }
}

/// The classes `word` belongs to, or zero.
///
/// Zero for a word that is in the table with no class, which is one of the soft words, and
/// zero for a word that is not in the table at all. Those two are the same answer to the only
/// question this function is asked, which is whether the word blocks an identifier here.
#[must_use]
pub fn classes(keyword: u16) -> u8 {
    if keyword == NOT_A_KEYWORD { 0 } else { KEYWORDS[keyword as usize].1 }
}

/// An identifier as DuckDB's deparser writes it, quoted when it has to be.
///
/// Two grounds for quoting. One is that the word is a keyword in a class, so a column called `name`
/// comes back as `"name"` while one called `alias` comes back bare, since `alias` is spelled by a
/// grammar rule and is in no class. The other is that the text is not one word the tokenizer
/// would read back, so `my col`, `9x` and `é` keep their quotes.
///
/// Case is not a ground. `UserID` comes back exactly like that even though reading it again folds
/// it, which is the whole reason ClickBench's column names agree between the two engines.
#[must_use]
pub fn quoted(text: &str) -> String {
    let mut bytes = text.bytes();
    let plain = matches!(bytes.next(), Some(byte) if byte.is_ascii_alphabetic() || byte == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_');
    if plain && classes(lookup(text)) == 0 {
        return text.to_string();
    }
    format!("\"{}\"", text.replace('"', "\"\""))
}

/// A dotted name split into its parts, with the quoting taken off each one.
///
/// The inverse of [`quoted`] over a whole name rather than over one identifier. Quoting is per
/// part: `"a.b".c` is `a.b` and `c`, a doubled quote inside a quoted part is one quote, and a part
/// with no quotes keeps whatever case it was written in, because nothing in this crate folds a
/// name. An unterminated quote takes the rest of the text.
#[must_use]
pub fn identifier_parts(text: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut part = String::new();
    let mut rest = text.chars().peekable();
    while let Some(c) = rest.next() {
        match c {
            '.' => parts.push(std::mem::take(&mut part)),
            '"' => {
                while let Some(inside) = rest.next() {
                    if inside != '"' {
                        part.push(inside);
                        continue;
                    }
                    if rest.peek() == Some(&'"') {
                        rest.next();
                        part.push('"');
                    } else {
                        break;
                    }
                }
            }
            _ => part.push(c),
        }
    }
    parts.push(part);
    parts
}

#[cfg(test)]
mod tests {
    use brew_common::generated::keywords::{RESERVED, UNRESERVED};

    use super::{NOT_A_KEYWORD, classes, identifier_parts, lookup, quoted};

    #[test]
    fn a_deparsed_identifier_is_quoted_on_a_keyword_or_a_word_that_will_not_read_back() {
        assert_eq!(quoted("name"), "\"name\"");
        assert_eq!(quoted("alias"), "alias");
        assert_eq!(quoted("x"), "x");
        assert_eq!(quoted("_x9"), "_x9");
        assert_eq!(quoted("my col"), "\"my col\"");
        assert_eq!(quoted("9x"), "\"9x\"");
        assert_eq!(quoted("e\u{301}"), "\"e\u{301}\"");
        assert_eq!(quoted("UserID"), "UserID");
        assert_eq!(quoted("a\"b"), "\"a\"\"b\"");
    }

    #[test]
    fn the_classes_come_back_off_the_index() {
        assert_eq!(classes(lookup("select")) & RESERVED, RESERVED);
        assert_eq!(classes(lookup("abort")) & UNRESERVED, UNRESERVED);
        assert_eq!(lookup("supercalifragilistic"), NOT_A_KEYWORD);
        assert_eq!(lookup(""), NOT_A_KEYWORD);
    }

    #[test]
    fn a_dotted_name_splits_where_the_tokenizer_would_split_it() {
        assert_eq!(identifier_parts("t"), ["t"]);
        assert_eq!(identifier_parts("main.t"), ["main", "t"]);
        assert_eq!(identifier_parts("memory.main.t"), ["memory", "main", "t"]);
        assert_eq!(identifier_parts("Memory.Main.MyTable"), ["Memory", "Main", "MyTable"]);
    }

    #[test]
    fn a_quoted_part_holds_the_dots_that_are_inside_it() {
        assert_eq!(identifier_parts("\"a.b\""), ["a.b"]);
        assert_eq!(identifier_parts("\"a.b\".c"), ["a.b", "c"]);
        assert_eq!(identifier_parts("\"a\"\"b\""), ["a\"b"]);
        assert_eq!(identifier_parts("main.\"My Table\""), ["main", "My Table"]);
        assert_eq!(identifier_parts("\"a.b"), ["a.b"]);
    }

    #[test]
    fn an_empty_name_is_one_empty_part_rather_than_nothing() {
        assert_eq!(identifier_parts(""), [""]);
        assert_eq!(identifier_parts("."), ["", ""]);
        assert_eq!(identifier_parts("a."), ["a", ""]);
        assert_eq!(identifier_parts("memory..t"), ["memory", "", "t"]);
    }
}
