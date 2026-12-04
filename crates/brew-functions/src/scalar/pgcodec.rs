//! PostgreSQL encoding and digest functions, selected by pg_proc.prosrc.
use crate::scalar::hashing;
use brew_common::{Error, Result, SqlState, Value};
pub const SOURCES: &[&str] = &[
    "binary_decode",
    "binary_encode",
    "byteaGetBit",
    "byteaGetByte",
    "byteaSetBit",
    "byteaSetByte",
    "bytea_bit_count",
    "crc32_bytea",
    "crc32c_bytea",
    "sha224_bytea",
    "sha256_bytea",
    "sha384_bytea",
    "sha512_bytea",
];
pub fn call(src: &str, args: &[Value]) -> Result<Option<Value>> {
    use Value::{BigInt, Blob, Integer, Varchar};
    Ok(Some(match (src, args) {
        ("binary_decode", [Varchar(data), Varchar(format)]) => Blob(decode(data, format)?),
        ("binary_encode", [Blob(data), Varchar(format)]) => Varchar(encode(data, format)?),
        ("byteaGetBit", [Blob(bytes), BigInt(n)]) => {
            let (byte, bit) = bit_index(bytes, *n)?;
            Integer(i32::from(bytes[byte] >> bit & 1))
        }
        ("byteaGetByte", [Blob(bytes), Integer(n)]) => {
            Integer(i32::from(bytes[byte_index(bytes, *n)?]))
        }
        ("byteaSetBit", [Blob(bytes), BigInt(n), Integer(new)]) => {
            let (byte, bit) = bit_index(bytes, *n)?;
            if !matches!(new, 0 | 1) {
                return Err(invalid("new bit must be 0 or 1"));
            }
            let mut bytes = bytes.clone();
            bytes[byte] = bytes[byte] & !(1 << bit) | new.to_le_bytes()[0] << bit;
            Blob(bytes)
        }
        ("byteaSetByte", [Blob(bytes), Integer(n), Integer(new)]) => {
            let at = byte_index(bytes, *n)?;
            let mut bytes = bytes.clone();
            bytes[at] = new.to_le_bytes()[0];
            Blob(bytes)
        }
        ("bytea_bit_count", [Blob(bytes)]) => {
            BigInt(bytes.iter().map(|byte| i64::from(byte.count_ones())).sum())
        }
        ("crc32_bytea", [Blob(bytes)]) => BigInt(i64::from(hashing::crc32(bytes, CRC32))),
        ("crc32c_bytea", [Blob(bytes)]) => BigInt(i64::from(hashing::crc32(bytes, CRC32C))),
        ("sha224_bytea", [Blob(bytes)]) => Blob(hashing::sha224(bytes).to_vec()),
        ("sha256_bytea", [Blob(bytes)]) => Blob(hashing::sha256(bytes).to_vec()),
        ("sha384_bytea", [Blob(bytes)]) => Blob(hashing::sha384(bytes).to_vec()),
        ("sha512_bytea", [Blob(bytes)]) => Blob(hashing::sha512(bytes).to_vec()),
        _ => return Ok(None),
    }))
}
fn invalid(message: impl Into<String>) -> Error {
    Error::invalid_input(message).state(SqlState::INVALID_PARAMETER_VALUE).unplaced()
}
/// The reflected polynomials of CRC-32 and of CRC-32C.
const CRC32: u32 = 0xedb8_8320;
const CRC32C: u32 = 0x82f6_3b78;

/// `bytea_get_bit` and the others: the byte and the bit of the bit `n`, the bit 0 being the
/// lowest bit of the first byte.
fn bit_index(bytes: &[u8], n: i64) -> Result<(usize, u32)> {
    let bits = i64::try_from(bytes.len()).map_or(i64::MAX, |len| len.saturating_mul(8));
    match usize::try_from(n) {
        Ok(at) if n < bits => Ok((at / 8, u32::try_from(at % 8).unwrap_or_default())),
        _ => Err(index_error(n, bits - 1)),
    }
}

fn byte_index(bytes: &[u8], n: i32) -> Result<usize> {
    let len = i64::try_from(bytes.len()).unwrap_or(i64::MAX);
    match usize::try_from(n) {
        Ok(at) if at < bytes.len() => Ok(at),
        _ => Err(index_error(i64::from(n), len - 1)),
    }
}

fn index_error(n: i64, last: i64) -> Error {
    Error::invalid_input(format!("index {n} out of valid range, 0..{last}"))
        .state(SqlState::ARRAY_SUBSCRIPT_ERROR)
        .unplaced()
}

/// The text forms of `encode` and `decode`.
#[derive(Clone, Copy)]
enum Codec {
    Base32Hex,
    Base64,
    Base64Url,
    Escape,
    Hex,
}

fn codec(name: &str) -> Result<Codec> {
    Ok(match name.to_ascii_lowercase().as_str() {
        "base32hex" => Codec::Base32Hex,
        "base64" => Codec::Base64,
        "base64url" => Codec::Base64Url,
        "escape" => Codec::Escape,
        "hex" => Codec::Hex,
        _ => {
            return Err(invalid(format!("unrecognized encoding: \"{name}\"")).hint(
                "Valid encodings are \"base32hex\", \"base64\", \"base64url\", \"escape\", and \
                 \"hex\".",
            ));
        }
    })
}

/// `binary_encode`.
pub fn encode(bytes: &[u8], name: &str) -> Result<String> {
    Ok(match codec(name)? {
        Codec::Base32Hex => base32hex_encode(bytes),
        Codec::Base64 => base64_encode(bytes, false),
        Codec::Base64Url => base64_encode(bytes, true),
        Codec::Escape => escape_encode(bytes),
        Codec::Hex => hashing::lower_hex(bytes),
    })
}

/// `binary_decode`.
pub fn decode(text: &str, name: &str) -> Result<Vec<u8>> {
    match codec(name)? {
        Codec::Base32Hex => base32hex_decode(text),
        Codec::Base64 => base64_decode(text, false),
        Codec::Base64Url => base64_decode(text, true),
        Codec::Escape => escape_decode(text.as_bytes()),
        Codec::Hex => hex_decode(text),
    }
}

/// The whitespace that a decoder skips.
fn skipped(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r')
}

fn invalid_symbol(c: char, codec: &str) -> Error {
    invalid(format!("invalid symbol \"{c}\" found while decoding {codec} sequence"))
}

/// `hex_decode`: two hexadecimal digits for each byte, with whitespace between the bytes.
fn hex_decode(text: &str) -> Result<Vec<u8>> {
    let digit = |c: char| {
        c.to_digit(16)
            .and_then(|digit| u8::try_from(digit).ok())
            .ok_or_else(|| invalid(format!("invalid hexadecimal digit: \"{c}\"")))
    };
    let mut bytes = Vec::with_capacity(text.len() / 2);
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if skipped(c) {
            continue;
        }
        let high = digit(c)?;
        let low = chars
            .next()
            .ok_or_else(|| invalid("invalid hexadecimal data: odd number of digits"))?;
        bytes.push(high << 4 | digit(low)?);
    }
    Ok(bytes)
}

const BASE64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const BASE64URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// `pg_base64_encode` and `pg_base64url_encode`. Base64 has a newline after each 76 characters
/// and pads the last group with `=`. Base64url has neither.
fn base64_encode(bytes: &[u8], url: bool) -> String {
    let alphabet = if url { BASE64URL } else { BASE64 };
    let mut text = String::with_capacity(bytes.len().div_ceil(3) * 4 + bytes.len() / 57);
    let mut line = 0;
    for group in bytes.chunks(3) {
        let byte = |at: usize| u32::from(group.get(at).copied().unwrap_or(0));
        let buf = byte(0) << 16 | byte(1) << 8 | byte(2);
        let symbol = |shift: u32| char::from(alphabet[(buf >> shift & 0x3f) as usize]);
        text.push(symbol(18));
        text.push(symbol(12));
        match group.len() {
            3 => {
                text.push(symbol(6));
                text.push(symbol(0));
                line += 4;
                if !url && line >= 76 {
                    text.push('\n');
                    line = 0;
                }
            }
            2 => {
                text.push(symbol(6));
                if !url {
                    text.push('=');
                }
            }
            _ if !url => text.push_str("=="),
            _ => {}
        }
    }
    text
}

/// `pg_base64_decode` and `pg_base64url_decode`. Base64url can leave out the padding.
fn base64_decode(text: &str, url: bool) -> Result<Vec<u8>> {
    let name = if url { "base64url" } else { "base64" };
    let mut bytes = Vec::with_capacity(text.len() / 4 * 3 + 2);
    let (mut buf, mut pos, mut end) = (0u32, 0, 0);
    for given in text.chars() {
        if skipped(given) {
            continue;
        }
        let c = match given {
            '-' if url => '+',
            '_' if url => '/',
            c => c,
        };
        let value = if c == '=' {
            if end == 0 {
                end = match pos {
                    2 => 1,
                    3 => 2,
                    _ => {
                        return Err(invalid(format!(
                            "unexpected \"=\" while decoding {name} sequence"
                        )));
                    }
                };
            }
            0
        } else {
            let at = BASE64.iter().position(|&symbol| char::from(symbol) == c);
            u32::try_from(at.ok_or_else(|| invalid_symbol(given, name))?).unwrap_or_default()
        };
        buf = buf << 6 | value;
        pos += 1;
        if pos == 4 {
            let [_, first, second, third] = buf.to_be_bytes();
            bytes.push(first);
            if end != 1 {
                bytes.push(second);
            }
            if end == 0 {
                bytes.push(third);
            }
            buf = 0;
            pos = 0;
        }
    }
    match pos {
        0 => {}
        2 if url => bytes.push((buf << 12).to_be_bytes()[1]),
        3 if url => bytes.extend_from_slice(&(buf << 6).to_be_bytes()[1..3]),
        _ => {
            return Err(invalid(format!("invalid {name} end sequence"))
                .hint("Input data is missing padding, is truncated, or is otherwise corrupted."));
        }
    }
    Ok(bytes)
}

const BASE32HEX: &[u8; 32] = b"0123456789ABCDEFGHIJKLMNOPQRSTUV";

/// `base32hex_encode`: five bits for each character, padded with `=` to a multiple of eight
/// characters.
fn base32hex_encode(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len().div_ceil(5) * 8);
    let (mut buf, mut bits) = (0u32, 0);
    for &byte in bytes {
        buf = buf << 8 | u32::from(byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            text.push(char::from(BASE32HEX[(buf >> bits & 0x1f) as usize]));
            buf &= (1 << bits) - 1;
        }
    }
    if bits > 0 {
        text.push(char::from(BASE32HEX[(buf << (5 - bits) & 0x1f) as usize]));
    }
    while !text.len().is_multiple_of(8) {
        text.push('=');
    }
    text
}

/// `base32hex_decode`. The first `=` of a group must be where a group of one to four bytes
/// ends, and no symbol can come after it.
fn base32hex_decode(text: &str) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(text.len() * 5 / 8);
    let (mut buf, mut bits, mut pos, mut end) = (0u32, 0, 0, false);
    for c in text.chars() {
        if skipped(c) {
            continue;
        }
        if c == '=' {
            if !end {
                if !matches!(pos, 2 | 4 | 5 | 7) {
                    return Err(invalid("unexpected \"=\" while decoding base32hex sequence"));
                }
                end = true;
            }
            pos += 1;
            continue;
        }
        let value =
            c.to_digit(32).filter(|_| !end).ok_or_else(|| invalid_symbol(c, "base32hex"))?;
        buf = buf << 5 | value;
        bits += 5;
        pos += 1;
        while bits >= 8 {
            bits -= 8;
            bytes.push((buf >> bits).to_le_bytes()[0]);
            buf &= (1 << bits) - 1;
        }
        if pos == 8 {
            pos = 0;
        }
    }
    Ok(bytes)
}

/// `esc_encode`: a zero byte and each byte with the high bit as `\` and three octal digits, and
/// a backslash doubled.
fn escape_encode(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len());
    for &byte in bytes {
        match byte {
            0 | 0x80.. => {
                text.push('\\');
                for digit in [byte >> 6, byte >> 3 & 7, byte & 7] {
                    text.push(char::from(b'0' + digit));
                }
            }
            b'\\' => text.push_str("\\\\"),
            byte => text.push(char::from(byte)),
        }
    }
    text
}

/// `esc_decode`: `\\` and `\` with three octal digits are escapes, and any other backslash is an
/// error.
fn escape_decode(text: &[u8]) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(text.len());
    let mut at = 0;
    while at < text.len() {
        if text[at] != b'\\' {
            bytes.push(text[at]);
            at += 1;
        } else if let [high @ b'0'..=b'3', middle @ b'0'..=b'7', low @ b'0'..=b'7', ..] =
            text[at + 1..]
        {
            bytes.push((high - b'0') << 6 | (middle - b'0') << 3 | (low - b'0'));
            at += 4;
        } else if text.get(at + 1) == Some(&b'\\') {
            bytes.push(b'\\');
            at += 2;
        } else {
            return Err(Error::invalid_input("invalid input syntax for type bytea")
                .state(SqlState::INVALID_TEXT_REPRESENTATION)
                .unplaced());
        }
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn text(src: &str, args: &[Value]) -> Result<String> {
        match call(src, args)? {
            Some(Value::Varchar(text)) => Ok(text),
            other => panic!("{src} gave {other:?}"),
        }
    }
    fn bytes(src: &str, args: &[Value]) -> Result<Vec<u8>> {
        match call(src, args)? {
            Some(Value::Blob(bytes)) => Ok(bytes),
            other => panic!("{src} gave {other:?}"),
        }
    }
    fn varchar(text: &str) -> Value {
        Value::Varchar(text.to_owned())
    }
    fn state<T: std::fmt::Debug>(result: Result<T>) -> String {
        let error = result.unwrap_err();
        format!("{} {}", error.reported_state(), error.message())
    }
    #[test]
    fn the_codecs_of_encode_and_decode_are_the_codecs_of_postgresql() {
        let blob = |data: &[u8]| Value::Blob(data.to_vec());
        let encode = |data: &[u8], name: &str| text("binary_encode", &[blob(data), varchar(name)]);
        let decode =
            |data: &str, name: &str| bytes("binary_decode", &[varchar(data), varchar(name)]);
        assert_eq!(encode(b"abc", "HEX").unwrap(), "616263");
        assert_eq!(encode(b"\x01\x02", "base64").unwrap(), "AQI=");
        assert_eq!(encode(b"\x01\x02", "base64url").unwrap(), "AQI");
        assert_eq!(encode(&[0xab; 57], "base64").unwrap().matches('\n').count(), 1);
        assert_eq!(encode(b"\0\xff\\a", "escape").unwrap(), "\\000\\377\\\\a");
        assert_eq!(encode(b"f", "base32hex").unwrap(), "CO======");
        assert_eq!(encode(b"foobar", "base32hex").unwrap(), "CPNMUOJ1E8======");
        assert_eq!(decode("61 62\n", "hex").unwrap(), b"ab");
        assert_eq!(decode("YW Jj", "base64").unwrap(), b"abc");
        assert_eq!(decode("YW=j", "base64").unwrap(), b"a");
        assert_eq!(decode("YWI", "base64url").unwrap(), b"ab");
        assert_eq!(decode("\\\\\\101b", "escape").unwrap(), b"\\Ab");
        assert_eq!(decode("cpnmuoj1e8======", "base32hex").unwrap(), b"foobar");
        for (data, name, expected) in [
            ("6", "hex", "22023 invalid hexadecimal data: odd number of digits"),
            ("6g", "hex", "22023 invalid hexadecimal digit: \"g\""),
            ("Y", "base64", "22023 invalid base64 end sequence"),
            ("Y===", "base64", "22023 unexpected \"=\" while decoding base64 sequence"),
            (
                "Y!",
                "base64url",
                "22023 invalid symbol \"!\" found while decoding base64url sequence",
            ),
            ("C=", "base32hex", "22023 unexpected \"=\" while decoding base32hex sequence"),
            (
                "CO==C",
                "base32hex",
                "22023 invalid symbol \"C\" found while decoding base32hex sequence",
            ),
            ("a\\9", "escape", "22P02 invalid input syntax for type bytea"),
            ("x", "nope", "22023 unrecognized encoding: \"nope\""),
        ] {
            assert_eq!(state(decode(data, name)), expected, "{data} {name}");
        }
    }
}
