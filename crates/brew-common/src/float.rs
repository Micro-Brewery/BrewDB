//! Shortest-representation IEEE-754 floating-point text formatting.
//!
//! Shared by diagnostic error formatting and PostgreSQL text output (`extra_float_digits > 0`):
//! fixed notation for decimal exponents in `[-4, 15)` (`f64`) or `[-4, 6)` (`f32`), otherwise
//! scientific notation with explicit exponent sign and at least two exponent digits.

use std::fmt::Write as _;

struct Stack {
    buf: [u8; 64],
    len: usize,
}

impl Stack {
    fn new() -> Self {
        Self { buf: [0; 64], len: 0 }
    }

    fn bytes(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

impl std::fmt::Write for Stack {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        let end = self.len + s.len();
        self.buf.get_mut(self.len..end).ok_or(std::fmt::Error)?.copy_from_slice(s.as_bytes());
        self.len = end;
        Ok(())
    }
}

fn split_exp(text: &[u8]) -> (&[u8], i32) {
    let e = text.iter().position(|&b| b == b'e').unwrap_or(text.len());
    let exp = std::str::from_utf8(&text[e + 1..]).ok().and_then(|t| t.parse().ok()).unwrap_or(0);
    (&text[..e], exp)
}

fn push_u32(mut value: u32, out: &mut Vec<u8>) {
    let mut digits = [0u8; 10];
    let mut len = 0;
    loop {
        digits[len] = b'0' + (value % 10) as u8;
        len += 1;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    for &byte in digits[..len].iter().rev() {
        out.push(byte);
    }
}

fn exponent(exp: i32, out: &mut Vec<u8>) {
    out.push(b'e');
    out.push(if exp < 0 { b'-' } else { b'+' });
    let exp = exp.unsigned_abs();
    if exp < 10 {
        out.push(b'0');
    }
    push_u32(exp, out);
}

fn fixed(digits: &[u8], exp: i32, out: &mut Vec<u8>) {
    let n = digits.len() as i32;
    if exp < 0 {
        out.extend_from_slice(b"0.");
        out.extend(std::iter::repeat_n(b'0', (-exp - 1) as usize));
        out.extend_from_slice(digits);
    } else if exp + 1 >= n {
        out.extend_from_slice(digits);
        out.extend(std::iter::repeat_n(b'0', (exp + 1 - n) as usize));
    } else {
        let point = (exp + 1) as usize;
        out.extend_from_slice(&digits[..point]);
        out.push(b'.');
        out.extend_from_slice(&digits[point..]);
    }
}

fn shortest(sci: &[u8], fixed_limit: i32, out: &mut Vec<u8>) {
    let (digits, exp) = split_exp(sci);
    if (-4..fixed_limit).contains(&exp) {
        let plain: Vec<u8> = digits.iter().copied().filter(|&b| b != b'.').collect();
        fixed(&plain, exp, out);
    } else {
        out.extend_from_slice(digits);
        exponent(exp, out);
    }
}

fn special(nan: bool, inf: bool, zero: bool, negative: bool, out: &mut Vec<u8>) -> bool {
    if nan {
        out.extend_from_slice(b"NaN");
        return true;
    }
    if negative {
        out.push(b'-');
    }
    if inf {
        out.extend_from_slice(b"Infinity");
    } else if zero {
        out.push(b'0');
    }
    inf || zero
}

/// Appends the shortest round-tripping decimal representation of an `f32` to `out`.
pub fn format_shortest_f32(v: f32, out: &mut Vec<u8>) {
    if special(v.is_nan(), v.is_infinite(), v == 0.0, v.is_sign_negative(), out) {
        return;
    }
    let mut sci = Stack::new();
    let _ = write!(sci, "{:e}", v.abs());
    shortest(sci.bytes(), 6, out);
}

/// Appends the shortest round-tripping decimal representation of an `f64` to `out`.
pub fn format_shortest_f64(v: f64, out: &mut Vec<u8>) {
    if special(v.is_nan(), v.is_infinite(), v == 0.0, v.is_sign_negative(), out) {
        return;
    }
    let mut sci = Stack::new();
    let _ = write!(sci, "{:e}", v.abs());
    shortest(sci.bytes(), 15, out);
}
