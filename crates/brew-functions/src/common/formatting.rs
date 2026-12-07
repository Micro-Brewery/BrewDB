//! Floating digit generation and rendering shared by function implementations.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FloatFormat {
    General,
    Exp,
    Fixed,
    Hex,
}

#[derive(Clone, Copy, Debug)]
pub struct FloatSpecs {
    pub format: FloatFormat,
    pub upper: bool,
    pub trailing_zeros: bool,
    pub separator: u8,
}

/// fmt's `format_float`: the digits of a non-negative double and the power of ten after them.
///
/// A precision is Grisu's to meet when it can, and snprintf's when Grisu cannot tell which way to
/// round or the precision is past 17. Grisu's answer is kept exactly, including where it is not
/// the correctly rounded one: its error term is an unsigned 64 bit integer that wraps when a fixed
/// format asks for many digits, so `printf('%.3f', 1e300)` has digits that are not those of 1e300.
pub fn float_digits(value: f64, precision: i32, float: &FloatSpecs) -> (Vec<u8>, i32) {
    let fixed = float.format == FloatFormat::Fixed;
    if value == 0.0 {
        if precision <= 0 || !fixed {
            return (b"0".to_vec(), 0);
        }
        return (vec![b'0'; precision as usize], -precision);
    }
    if precision == -1 {
        let written = format!("{value:e}");
        return significant(&written, true);
    }
    if precision <= 17
        && let Some(answer) = grisu(value, precision, fixed)
    {
        return answer;
    }
    if fixed {
        if precision == 0 {
            // snprintf's own digits are kept whole, and `%#.0f` writes a point after them.
            let mut digits = format!("{value:.0}").into_bytes();
            if float.trailing_zeros {
                digits.push(b'.');
            }
            return (digits, 0);
        }
        let digits = format!("{value:.*}", precision as usize).replace('.', "").into_bytes();
        return (digits, -precision);
    }
    // snprintf is asked for `%e`, with no precision when there were no digits to ask for, which
    // is six after the point.
    let after = if precision > 0 { precision as usize - 1 } else { 6 };
    significant(&format!("{value:.*e}", after), true)
}

/// Grisu's powers of ten, `10^k` for `k` from -348 to 340 in steps of 8, as a significand and a
/// binary exponent.
const POW10_SIGNIFICANDS: [u64; 87] = [
    0xfa8fd5a0081c0288,
    0xbaaee17fa23ebf76,
    0x8b16fb203055ac76,
    0xcf42894a5dce35ea,
    0x9a6bb0aa55653b2d,
    0xe61acf033d1a45df,
    0xab70fe17c79ac6ca,
    0xff77b1fcbebcdc4f,
    0xbe5691ef416bd60c,
    0x8dd01fad907ffc3c,
    0xd3515c2831559a83,
    0x9d71ac8fada6c9b5,
    0xea9c227723ee8bcb,
    0xaecc49914078536d,
    0x823c12795db6ce57,
    0xc21094364dfb5637,
    0x9096ea6f3848984f,
    0xd77485cb25823ac7,
    0xa086cfcd97bf97f4,
    0xef340a98172aace5,
    0xb23867fb2a35b28e,
    0x84c8d4dfd2c63f3b,
    0xc5dd44271ad3cdba,
    0x936b9fcebb25c996,
    0xdbac6c247d62a584,
    0xa3ab66580d5fdaf6,
    0xf3e2f893dec3f126,
    0xb5b5ada8aaff80b8,
    0x87625f056c7c4a8b,
    0xc9bcff6034c13053,
    0x964e858c91ba2655,
    0xdff9772470297ebd,
    0xa6dfbd9fb8e5b88f,
    0xf8a95fcf88747d94,
    0xb94470938fa89bcf,
    0x8a08f0f8bf0f156b,
    0xcdb02555653131b6,
    0x993fe2c6d07b7fac,
    0xe45c10c42a2b3b06,
    0xaa242499697392d3,
    0xfd87b5f28300ca0e,
    0xbce5086492111aeb,
    0x8cbccc096f5088cc,
    0xd1b71758e219652c,
    0x9c40000000000000,
    0xe8d4a51000000000,
    0xad78ebc5ac620000,
    0x813f3978f8940984,
    0xc097ce7bc90715b3,
    0x8f7e32ce7bea5c70,
    0xd5d238a4abe98068,
    0x9f4f2726179a2245,
    0xed63a231d4c4fb27,
    0xb0de65388cc8ada8,
    0x83c7088e1aab65db,
    0xc45d1df942711d9a,
    0x924d692ca61be758,
    0xda01ee641a708dea,
    0xa26da3999aef774a,
    0xf209787bb47d6b85,
    0xb454e4a179dd1877,
    0x865b86925b9bc5c2,
    0xc83553c5c8965d3d,
    0x952ab45cfa97a0b3,
    0xde469fbd99a05fe3,
    0xa59bc234db398c25,
    0xf6c69a72a3989f5c,
    0xb7dcbf5354e9bece,
    0x88fcf317f22241e2,
    0xcc20ce9bd35c78a5,
    0x98165af37b2153df,
    0xe2a0b5dc971f303a,
    0xa8d9d1535ce3b396,
    0xfb9b7cd9a4a7443c,
    0xbb764c4ca7a44410,
    0x8bab8eefb6409c1a,
    0xd01fef10a657842c,
    0x9b10a4e5e9913129,
    0xe7109bfba19c0c9d,
    0xac2820d9623bf429,
    0x80444b5e7aa7cf85,
    0xbf21e44003acdd2d,
    0x8e679c2f5e44ff8f,
    0xd433179d9c8cb841,
    0x9e19db92b4e31ba9,
    0xeb96bf6ebadf77d9,
    0xaf87023b9bf0ee6b,
];

const POW10_EXPONENTS: [i16; 87] = [
    -1220, -1193, -1166, -1140, -1113, -1087, -1060, -1034, -1007, -980, -954, -927, -901, -874,
    -847, -821, -794, -768, -741, -715, -688, -661, -635, -608, -582, -555, -529, -502, -475, -449,
    -422, -396, -369, -343, -316, -289, -263, -236, -210, -183, -157, -130, -103, -77, -50, -24, 3,
    30, 56, 83, 109, 136, 162, 189, 216, 242, 269, 295, 322, 348, 375, 402, 428, 455, 481, 508,
    534, 561, 588, 614, 641, 667, 694, 720, 747, 774, 800, 827, 853, 880, 907, 933, 960, 986, 1013,
    1039, 1066,
];

#[derive(Clone, Copy, PartialEq, Eq)]
enum Round {
    Unknown,
    Up,
    Down,
}

/// fmt's `get_round_direction`, with the wrapping of its unsigned arithmetic.
fn round_direction(divisor: u64, remainder: u64, error: u64) -> Round {
    if remainder <= divisor.wrapping_sub(remainder)
        && error.wrapping_mul(2) <= divisor.wrapping_sub(remainder.wrapping_mul(2))
    {
        return Round::Down;
    }
    if remainder >= error && remainder - error >= divisor.wrapping_sub(remainder - error) {
        return Round::Up;
    }
    Round::Unknown
}

/// Grisu's digits for a precision, which is a count of significant digits unless `fixed` makes it
/// a count after the point, or None when Grisu gives up and snprintf is asked instead.
fn grisu(value: f64, precision: i32, fixed: bool) -> Option<(Vec<u8>, i32)> {
    // The double as f times 2^e, normalized so the top bit of f is set.
    let bits = value.to_bits();
    let mut f = bits & ((1 << 52) - 1);
    let mut biased = (bits >> 52) & 0x7ff;
    if biased != 0 {
        f += 1 << 52;
    } else {
        biased = 1;
    }
    let mut e = biased as i32 - 1075;
    while f & (1 << 52) == 0 {
        f <<= 1;
        e -= 1;
    }
    f <<= 11;
    e -= 11;
    // A cached power of ten that brings the binary exponent into [-60, -32].
    let min_exponent = -60 - (e + 64);
    let index = ((i64::from(min_exponent + 63)).wrapping_mul(0x4d10_4d42) + ((1 << 32) - 1)) >> 32;
    let index = ((index as i32 + 348 - 1) / 8 + 1) as usize;
    let cached_exp10 = -348 + index as i32 * 8;
    let product = u128::from(f) * u128::from(POW10_SIGNIFICANDS[index]);
    let rounded = (product as u64) & (1 << 63) != 0;
    let f = (product >> 64) as u64 + u64::from(rounded);
    let e = e + i32::from(POW10_EXPONENTS[index]) + 64;
    // fmt's `grisu_gen_digits` with its `fixed_handler`.
    let shift = (-e) as u32;
    let one = 1u64 << shift;
    let mut integral = (f >> shift) as u32;
    let mut fractional = f & (one - 1);
    let mut exp = integral.checked_ilog10().map_or(1, |log| log as i32 + 1);
    let mut error: u64 = 1;
    let mut digits: Vec<u8> = Vec::new();
    let mut precision = precision;
    let exp10 = -cached_exp10;
    const POW10: [u64; 11] =
        [1, 10, 100, 1000, 10000, 100000, 1000000, 10000000, 100000000, 1000000000, 10000000000];
    let finish = |mut digits: Vec<u8>, mut exp: i32| {
        if !fixed {
            while digits.last() == Some(&b'0') {
                digits.pop();
                exp += 1;
            }
        }
        Some((digits, exp - cached_exp10))
    };
    if fixed {
        precision += exp + exp10;
        if precision < 0 {
            return finish(digits, exp);
        }
        if precision == 0 {
            let divisor = POW10[exp as usize - 1] << shift;
            match round_direction(divisor, f / 10, error * 10) {
                Round::Unknown => return None,
                direction => digits.push(if direction == Round::Up { b'1' } else { b'0' }),
            }
            return finish(digits, exp);
        }
    }
    // Rounds the last digit written, where a carry out of the first makes it a one and a zero.
    let round_up = |digits: &mut Vec<u8>| {
        let last = digits.len() - 1;
        digits[last] += 1;
        let mut i = last;
        while i > 0 && digits[i] > b'9' {
            digits[i] = b'0';
            digits[i - 1] += 1;
            i -= 1;
        }
        if digits[0] > b'9' {
            digits[0] = b'1';
            digits.push(b'0');
        }
    };
    loop {
        let divisor = POW10[exp as usize - 1] as u32;
        let digit = integral / divisor;
        integral %= divisor;
        exp -= 1;
        let remainder = (u64::from(integral) << shift) + fractional;
        digits.push(b'0' + digit as u8);
        if (digits.len() as i32) >= precision {
            match round_direction(POW10[exp as usize] << shift, remainder, error) {
                Round::Down => return finish(digits, exp),
                Round::Unknown => return None,
                Round::Up => {
                    round_up(&mut digits);
                    return finish(digits, exp);
                }
            }
        }
        if exp == 0 {
            break;
        }
    }
    loop {
        fractional = fractional.wrapping_mul(10);
        error = error.wrapping_mul(10);
        let digit = (fractional >> shift) as u8;
        fractional &= one - 1;
        exp -= 1;
        digits.push(b'0' + digit);
        if (digits.len() as i32) < precision {
            continue;
        }
        if error >= one || error >= one - error {
            return None;
        }
        match round_direction(one, fractional, error) {
            Round::Down => return finish(digits, exp),
            Round::Unknown => return None,
            Round::Up => {
                round_up(&mut digits);
                return finish(digits, exp);
            }
        }
    }
}

/// The digits of Rust's `{:e}` and the power of ten after them, without trailing zeros when
/// `strip` is set.
fn significant(written: &str, strip: bool) -> (Vec<u8>, i32) {
    let (mantissa, exponent) = written.split_once('e').unwrap_or((written, "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    let mut digits: Vec<u8> = mantissa.bytes().filter(u8::is_ascii_digit).collect();
    let mut exp = exponent - (digits.len() as i32 - 1);
    if strip {
        while digits.len() > 1 && digits.last() == Some(&b'0') {
            digits.pop();
            exp += 1;
        }
    }
    (digits, exp)
}

fn write_exponent(out: &mut Vec<u8>, exp: i32) {
    let (sign, exp) = if exp < 0 { (b'-', -exp) } else { (b'+', exp) };
    out.push(sign);
    out.extend_from_slice(format!("{exp:02}").as_bytes());
}

/// Writes `digits` times ten to `exp` with a separator between each group of three integer
/// digits, padding the integer part with zeros to `full_exp` digits.
fn grouped(out: &mut Vec<u8>, digits: &[u8], full_exp: usize, separator: u8) {
    let mut count = if full_exp.is_multiple_of(3) { 3 } else { full_exp % 3 };
    let mut i = 0;
    while i < full_exp {
        if i > 0 {
            out.push(separator);
        }
        for at in i..i + count {
            out.push(digits.get(at).copied().unwrap_or(b'0'));
        }
        i += count;
        count = 3;
    }
}

/// fmt's `float_writer`.
pub fn prettify(
    out: &mut Vec<u8>,
    digits: &[u8],
    exp: i32,
    float: &FloatSpecs,
    precision: i32,
    point: u8,
) {
    let count = digits.len() as i32;
    let full_exp = count + exp;
    let mut format = float.format;
    let limit = if precision > 0 { precision } else { 16 };
    if format == FloatFormat::General && !(full_exp > -4 && full_exp - 1 < limit) {
        format = FloatFormat::Exp;
    }
    let zeros = |out: &mut Vec<u8>, count: i32| {
        out.extend(std::iter::repeat_n(b'0', count.max(0) as usize));
    };
    if format == FloatFormat::Exp {
        out.push(digits[0]);
        let num_zeros = precision - count;
        let trailing = num_zeros > 0 && float.trailing_zeros;
        if count > 1 || trailing {
            out.push(point);
        }
        out.extend_from_slice(&digits[1..]);
        if trailing {
            zeros(out, num_zeros);
        }
        out.push(if float.upper { b'E' } else { b'e' });
        write_exponent(out, full_exp - 1);
        return;
    }
    if count <= full_exp {
        if float.separator != 0 && full_exp > 3 {
            grouped(out, digits, full_exp as usize, float.separator);
        } else {
            out.extend_from_slice(digits);
            zeros(out, full_exp - count);
        }
        if float.trailing_zeros {
            out.push(point);
            let num_zeros = precision - full_exp;
            if num_zeros <= 0 {
                if format != FloatFormat::Fixed {
                    out.push(b'0');
                }
                return;
            }
            zeros(out, num_zeros);
        }
    } else if full_exp > 0 {
        let whole = full_exp as usize;
        if float.separator != 0 && full_exp > 3 {
            grouped(out, digits, whole, float.separator);
        } else {
            out.extend_from_slice(&digits[..whole]);
        }
        if !float.trailing_zeros {
            let mut end = digits.len();
            while end > whole && digits[end - 1] == b'0' {
                end -= 1;
            }
            if end != whole {
                out.push(point);
            }
            out.extend_from_slice(&digits[whole..end]);
            return;
        }
        out.push(point);
        out.extend_from_slice(&digits[whole..]);
        if precision > count {
            zeros(out, precision - count);
        }
    } else {
        out.push(b'0');
        let mut num_zeros = -full_exp;
        if count == 0 && precision >= 0 && precision < num_zeros {
            num_zeros = precision;
        }
        let mut end = digits.len();
        if !float.trailing_zeros {
            while end > 0 && digits[end - 1] == b'0' {
                end -= 1;
            }
        }
        if num_zeros != 0 || end != 0 {
            out.push(point);
            zeros(out, num_zeros);
            out.extend_from_slice(&digits[..end]);
        }
    }
}

/// glibc's `%a`, which fmt hands a hexadecimal float to. A subnormal keeps its leading zero, and
/// rounding to a precision rounds half to even and does not renormalize, so
/// `printf('%.1a', 1.96875)` is `0x2.0p+0`.
pub fn hex_float(out: &mut Vec<u8>, value: f64, precision: i32, alt: bool, upper: bool) {
    let bits = value.to_bits();
    let biased = ((bits >> 52) & 0x7ff) as i32;
    let mut mantissa = bits & ((1 << 52) - 1);
    let (mut lead, exp) = match (value == 0.0, biased) {
        (true, _) => (0u64, 0),
        (false, 0) => (0, -1022),
        (false, _) => (1, biased - 1023),
    };
    let mut fraction = format!("{mantissa:013x}").into_bytes();
    if precision < 0 {
        while fraction.last() == Some(&b'0') {
            fraction.pop();
        }
    } else if precision < 13 {
        let dropped_bits = 4 * (13 - precision as u32);
        let dropped = mantissa & ((1 << dropped_bits) - 1);
        let half = 1u64 << (dropped_bits - 1);
        let mut kept = mantissa >> dropped_bits;
        let odd = if precision == 0 { lead & 1 == 1 } else { kept & 1 == 1 };
        if dropped > half || (dropped == half && odd) {
            kept += 1;
            if precision == 0 || kept >> (4 * precision as u32) != 0 {
                lead += 1;
                kept &= (1 << (4 * precision as u32)) - 1;
            }
        }
        mantissa = kept;
        fraction = if precision == 0 {
            Vec::new()
        } else {
            format!("{mantissa:0width$x}", width = precision as usize).into_bytes()
        };
    } else {
        fraction.resize(precision as usize, b'0');
    }
    out.extend_from_slice(if upper { b"0X" } else { b"0x" });
    out.extend_from_slice(lead.to_string().as_bytes());
    if !fraction.is_empty() || alt {
        out.push(b'.');
    }
    if upper {
        fraction.make_ascii_uppercase();
    }
    out.extend_from_slice(&fraction);
    out.push(if upper { b'P' } else { b'p' });
    out.push(if exp < 0 { b'-' } else { b'+' });
    out.extend_from_slice(exp.unsigned_abs().to_string().as_bytes());
}

/// General finite/inf/nan spelling at an explicit significant-digit precision.
pub fn general(value: f64, precision: i32) -> String {
    let mut out = Vec::new();
    if value.is_sign_negative() {
        out.push(b'-');
    }
    let value = value.abs();
    if !value.is_finite() {
        out.extend_from_slice(if value.is_infinite() { b"inf" } else { b"nan" });
    } else {
        let specs = FloatSpecs {
            format: FloatFormat::General,
            upper: false,
            trailing_zeros: false,
            separator: 0,
        };
        let (digits, exp) = float_digits(value, precision, &specs);
        prettify(&mut out, &digits, exp, &specs, precision, b'.');
    }
    // Rendering emits only ASCII digits and punctuation.
    String::from_utf8_lossy(&out).into_owned()
}
