//! Numeric signatures, aliases and diagnostic candidates owned by the scalar family.
use crate::registry::{Arity, DeclarationRule, SignatureRule};
use brew_common::{Error, LogicalType, MAX_DECIMAL_WIDTH, Result};
use brew_expr::function::Signature;
#[derive(Debug, Clone, Copy)]
pub enum Fixed {
    Double,
    Boolean,
    TinyInt,
    Integer,
    HugeInt,
}
impl Fixed {
    fn ty(self) -> LogicalType {
        match self {
            Self::Double => LogicalType::Double,
            Self::Boolean => LogicalType::Boolean,
            Self::TinyInt => LogicalType::TinyInt,
            Self::Integer => LogicalType::Integer,
            Self::HugeInt => LogicalType::HugeInt,
        }
    }
    fn name(self) -> &'static str {
        match self {
            Self::Double => "DOUBLE",
            Self::Boolean => "BOOLEAN",
            Self::TinyInt => "TINYINT",
            Self::Integer => "INTEGER",
            Self::HugeInt => "HUGEINT",
        }
    }
}
#[derive(Debug, Clone, Copy)]
pub enum Rule {
    Promoted,
    Multiplied,
    Divided,
    Slashed,
    PromotedWithCarry,
    PromotedTo(Fixed),
    FixedTo(Fixed, Fixed),
    Floored,
    Rounded,
    Whole,
    BitCounted,
    Widened(Fixed, Fixed),
    Bitwise,
    Constant(Fixed),
    Encoding,
    Bits,
}

pub type Definition = crate::registry::FunctionDefinition<Rule>;
pub fn definitions() -> &'static [Definition] {
    DEFINITIONS
}
pub fn aliases() -> &'static [(&'static str, &'static str)] {
    ALIASES
}
pub fn candidates() -> &'static [(&'static str, &'static [&'static str])] {
    CANDIDATES
}
const ALIASES: &[(&str, &str)] = &[
    ("ceiling", "ceil"),
    ("power", "pow"),
    ("**", "pow"),
    ("^", "pow"),
    ("roundbankers", "round_even"),
    ("greatest_common_divisor", "gcd"),
    ("least_common_multiple", "lcm"),
    ("mod", "%"),
    ("add", "+"),
    ("subtract", "-"),
    ("multiply", "*"),
    ("divide", "//"),
];
const DEFINITIONS: &[Definition] = &[
    Definition {
        name: "+",
        arity: Arity::between(1, 2),
        numeric_only: true,
        shape: Rule::PromotedWithCarry,
    },
    Definition {
        name: "-",
        arity: Arity::between(1, 2),
        numeric_only: true,
        shape: Rule::PromotedWithCarry,
    },
    Definition {
        name: "*",
        arity: Arity::between(2, 2),
        numeric_only: true,
        shape: Rule::Multiplied,
    },
    Definition {
        name: "%",
        arity: Arity::between(2, 2),
        numeric_only: true,
        shape: Rule::Promoted,
    },
    Definition { name: "/", arity: Arity::between(2, 2), numeric_only: true, shape: Rule::Slashed },
    Definition {
        name: "//",
        arity: Arity::between(2, 2),
        numeric_only: true,
        shape: Rule::Divided,
    },
    Definition {
        name: "abs",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::Promoted,
    },
    Definition {
        name: "sqrt",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "cbrt",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "exp",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "ln",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "log",
        arity: Arity::between(1, 2),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "log10",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "log2",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "sin",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "cos",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "tan",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "cot",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "asin",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "acos",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "atan",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "atan2",
        arity: Arity::between(2, 2),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "sinh",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "cosh",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "tanh",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "asinh",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "acosh",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "atanh",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "degrees",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "radians",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "even",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "gamma",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "lgamma",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "pow",
        arity: Arity::between(2, 2),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "nextafter",
        arity: Arity::between(2, 2),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Double),
    },
    Definition {
        name: "pi",
        arity: Arity::between(0, 0),
        numeric_only: true,
        shape: Rule::Constant(Fixed::Double),
    },
    Definition {
        name: "floor",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::Floored,
    },
    Definition {
        name: "ceil",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::Floored,
    },
    Definition {
        name: "round",
        arity: Arity::between(1, 2),
        numeric_only: true,
        shape: Rule::Rounded,
    },
    Definition {
        name: "round_even",
        arity: Arity::between(2, 2),
        numeric_only: true,
        shape: Rule::Rounded,
    },
    Definition {
        name: "sign",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::PromotedTo(Fixed::TinyInt),
    },
    Definition {
        name: "signbit",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Boolean),
    },
    Definition {
        name: "isnan",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Boolean),
    },
    Definition {
        name: "isinf",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Boolean),
    },
    Definition {
        name: "isfinite",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::FixedTo(Fixed::Double, Fixed::Boolean),
    },
    Definition { name: "gcd", arity: Arity::between(2, 2), numeric_only: true, shape: Rule::Whole },
    Definition { name: "lcm", arity: Arity::between(2, 2), numeric_only: true, shape: Rule::Whole },
    Definition {
        name: "factorial",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::Widened(Fixed::Integer, Fixed::HugeInt),
    },
    Definition {
        name: "binom",
        arity: Arity::between(2, 2),
        numeric_only: true,
        shape: Rule::Widened(Fixed::Integer, Fixed::HugeInt),
    },
    Definition {
        name: "bit_count",
        arity: Arity::between(1, 1),
        numeric_only: true,
        shape: Rule::BitCounted,
    },
    Definition { name: "&", arity: Arity::between(2, 2), numeric_only: true, shape: Rule::Bitwise },
    Definition { name: "|", arity: Arity::between(2, 2), numeric_only: true, shape: Rule::Bitwise },
    Definition {
        name: "<<",
        arity: Arity::between(2, 2),
        numeric_only: true,
        shape: Rule::Bitwise,
    },
    Definition {
        name: ">>",
        arity: Arity::between(2, 2),
        numeric_only: true,
        shape: Rule::Bitwise,
    },
    Definition { name: "~", arity: Arity::between(1, 1), numeric_only: true, shape: Rule::Bitwise },
    Definition {
        name: "xor",
        arity: Arity::between(2, 2),
        numeric_only: true,
        shape: Rule::Bitwise,
    },
    Definition {
        name: "trunc",
        arity: Arity::between(1, 2),
        numeric_only: true,
        shape: Rule::Rounded,
    },
    Definition {
        name: "md5",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Encoding,
    },
    Definition {
        name: "md5_number",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Encoding,
    },
    Definition {
        name: "sha1",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Encoding,
    },
    Definition {
        name: "sha256",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Encoding,
    },
    Definition {
        name: "hex",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Encoding,
    },
    Definition {
        name: "to_hex",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Encoding,
    },
    Definition {
        name: "bin",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Encoding,
    },
    Definition {
        name: "to_binary",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Encoding,
    },
    Definition {
        name: "unhex",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Encoding,
    },
    Definition {
        name: "from_hex",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Encoding,
    },
    Definition {
        name: "unbin",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Encoding,
    },
    Definition {
        name: "from_binary",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Encoding,
    },
    Definition {
        name: "encode",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Encoding,
    },
    Definition {
        name: "decode",
        arity: Arity::between(1, 2),
        numeric_only: false,
        shape: Rule::Encoding,
    },
    Definition {
        name: "base64",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Encoding,
    },
    Definition {
        name: "to_base64",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Encoding,
    },
    Definition {
        name: "from_base64",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Encoding,
    },
    Definition {
        name: "get_bit",
        arity: Arity::between(2, 2),
        numeric_only: false,
        shape: Rule::Bits,
    },
    Definition {
        name: "set_bit",
        arity: Arity::between(3, 3),
        numeric_only: false,
        shape: Rule::Bits,
    },
    Definition {
        name: "bit_position",
        arity: Arity::between(2, 2),
        numeric_only: false,
        shape: Rule::Bits,
    },
    Definition {
        name: "bitstring",
        arity: Arity::between(2, 2),
        numeric_only: false,
        shape: Rule::Bits,
    },
    Definition {
        name: "bit_length",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Bits,
    },
    Definition {
        name: "octet_length",
        arity: Arity::between(1, 1),
        numeric_only: false,
        shape: Rule::Bits,
    },
    Definition {
        name: "to_base",
        arity: Arity::between(2, 3),
        numeric_only: false,
        shape: Rule::Encoding,
    },
];
const CANDIDATES: &[(&str, &[&str])] = &[
    ("sqrt", &["sqrt(col0 DOUBLE) -> DOUBLE"]),
    ("cbrt", &["cbrt(col0 DOUBLE) -> DOUBLE"]),
    ("exp", &["exp(col0 DOUBLE) -> DOUBLE"]),
    ("ln", &["ln(col0 DOUBLE) -> DOUBLE"]),
    ("log", &["log(col0 DOUBLE) -> DOUBLE", "log(col0 DOUBLE, col1 DOUBLE) -> DOUBLE"]),
    ("log10", &["log10(col0 DOUBLE) -> DOUBLE"]),
    ("log2", &["log2(col0 DOUBLE) -> DOUBLE"]),
    ("sin", &["sin(col0 DOUBLE) -> DOUBLE"]),
    ("cos", &["cos(col0 DOUBLE) -> DOUBLE"]),
    ("tan", &["tan(col0 DOUBLE) -> DOUBLE"]),
    ("cot", &["cot(col0 DOUBLE) -> DOUBLE"]),
    ("asin", &["asin(col0 DOUBLE) -> DOUBLE"]),
    ("acos", &["acos(col0 DOUBLE) -> DOUBLE"]),
    ("atan", &["atan(col0 DOUBLE) -> DOUBLE"]),
    ("atan2", &["atan2(col0 DOUBLE, col1 DOUBLE) -> DOUBLE"]),
    ("sinh", &["sinh(col0 DOUBLE) -> DOUBLE"]),
    ("cosh", &["cosh(col0 DOUBLE) -> DOUBLE"]),
    ("tanh", &["tanh(col0 DOUBLE) -> DOUBLE"]),
    ("asinh", &["asinh(col0 DOUBLE) -> DOUBLE"]),
    ("acosh", &["acosh(col0 DOUBLE) -> DOUBLE"]),
    ("atanh", &["atanh(col0 DOUBLE) -> DOUBLE"]),
    ("degrees", &["degrees(col0 DOUBLE) -> DOUBLE"]),
    ("radians", &["radians(col0 DOUBLE) -> DOUBLE"]),
    ("even", &["even(col0 DOUBLE) -> DOUBLE"]),
    ("gamma", &["gamma(col0 DOUBLE) -> DOUBLE"]),
    ("lgamma", &["lgamma(col0 DOUBLE) -> DOUBLE"]),
    ("pow", &["pow(col0 DOUBLE, col1 DOUBLE) -> DOUBLE"]),
    (
        "nextafter",
        &[
            "nextafter(col0 DOUBLE, col1 DOUBLE) -> DOUBLE",
            "nextafter(col0 FLOAT, col1 FLOAT) -> FLOAT",
        ],
    ),
    ("pi", &["pi() -> DOUBLE"]),
    (
        "floor",
        &[
            "floor(col0 FLOAT) -> FLOAT",
            "floor(col0 DOUBLE) -> DOUBLE",
            "floor(col0 DECIMAL) -> DECIMAL",
        ],
    ),
    (
        "ceil",
        &[
            "ceil(col0 FLOAT) -> FLOAT",
            "ceil(col0 DOUBLE) -> DOUBLE",
            "ceil(col0 DECIMAL) -> DECIMAL",
        ],
    ),
    (
        "round",
        &[
            "round(x TINYINT) -> TINYINT",
            "round(x TINYINT, \"precision\" INTEGER) -> TINYINT",
            "round(x SMALLINT) -> SMALLINT",
            "round(x SMALLINT, \"precision\" INTEGER) -> SMALLINT",
            "round(x INTEGER) -> INTEGER",
            "round(x INTEGER, \"precision\" INTEGER) -> INTEGER",
            "round(x BIGINT) -> BIGINT",
            "round(x BIGINT, \"precision\" INTEGER) -> BIGINT",
            "round(x HUGEINT) -> HUGEINT",
            "round(x HUGEINT, \"precision\" INTEGER) -> HUGEINT",
            "round(x FLOAT) -> FLOAT",
            "round(x FLOAT, \"precision\" INTEGER) -> FLOAT",
            "round(x DOUBLE) -> DOUBLE",
            "round(x DOUBLE, \"precision\" INTEGER) -> DOUBLE",
            "round(x DECIMAL) -> DECIMAL",
            "round(x DECIMAL, \"precision\" INTEGER) -> DECIMAL",
        ],
    ),
    (
        "round_even",
        &[
            "round_even(x TINYINT, \"precision\" INTEGER) -> TINYINT",
            "round_even(x SMALLINT, \"precision\" INTEGER) -> SMALLINT",
            "round_even(x INTEGER, \"precision\" INTEGER) -> INTEGER",
            "round_even(x BIGINT, \"precision\" INTEGER) -> BIGINT",
            "round_even(x HUGEINT, \"precision\" INTEGER) -> HUGEINT",
            "round_even(x FLOAT, \"precision\" INTEGER) -> FLOAT",
            "round_even(x DOUBLE, \"precision\" INTEGER) -> DOUBLE",
            "round_even(x DECIMAL, \"precision\" INTEGER) -> DECIMAL",
        ],
    ),
    (
        "trunc",
        &[
            "trunc(col0 TINYINT) -> TINYINT",
            "trunc(col0 TINYINT, col1 INTEGER) -> TINYINT",
            "trunc(col0 SMALLINT) -> SMALLINT",
            "trunc(col0 SMALLINT, col1 INTEGER) -> SMALLINT",
            "trunc(col0 INTEGER) -> INTEGER",
            "trunc(col0 INTEGER, col1 INTEGER) -> INTEGER",
            "trunc(col0 BIGINT) -> BIGINT",
            "trunc(col0 BIGINT, col1 INTEGER) -> BIGINT",
            "trunc(col0 HUGEINT) -> HUGEINT",
            "trunc(col0 HUGEINT, col1 INTEGER) -> HUGEINT",
            "trunc(col0 FLOAT) -> FLOAT",
            "trunc(col0 FLOAT, col1 INTEGER) -> FLOAT",
            "trunc(col0 DOUBLE) -> DOUBLE",
            "trunc(col0 DOUBLE, col1 INTEGER) -> DOUBLE",
            "trunc(col0 DECIMAL) -> DECIMAL",
            "trunc(col0 DECIMAL, col1 INTEGER) -> DECIMAL",
            "trunc(col0 UTINYINT) -> UTINYINT",
            "trunc(col0 UTINYINT, col1 INTEGER) -> UTINYINT",
            "trunc(col0 USMALLINT) -> USMALLINT",
            "trunc(col0 USMALLINT, col1 INTEGER) -> USMALLINT",
            "trunc(col0 UINTEGER) -> UINTEGER",
            "trunc(col0 UINTEGER, col1 INTEGER) -> UINTEGER",
            "trunc(col0 UBIGINT) -> UBIGINT",
            "trunc(col0 UBIGINT, col1 INTEGER) -> UBIGINT",
            "trunc(col0 UHUGEINT) -> UHUGEINT",
            "trunc(col0 UHUGEINT, col1 INTEGER) -> UHUGEINT",
        ],
    ),
    (
        "sign",
        &[
            "sign(col0 TINYINT) -> TINYINT",
            "sign(col0 SMALLINT) -> TINYINT",
            "sign(col0 INTEGER) -> TINYINT",
            "sign(col0 BIGINT) -> TINYINT",
            "sign(col0 HUGEINT) -> TINYINT",
            "sign(col0 FLOAT) -> TINYINT",
            "sign(col0 DOUBLE) -> TINYINT",
            "sign(col0 UTINYINT) -> TINYINT",
            "sign(col0 USMALLINT) -> TINYINT",
            "sign(col0 UINTEGER) -> TINYINT",
            "sign(col0 UBIGINT) -> TINYINT",
            "sign(col0 UHUGEINT) -> TINYINT",
        ],
    ),
    ("signbit", &["signbit(col0 FLOAT) -> BOOLEAN", "signbit(col0 DOUBLE) -> BOOLEAN"]),
    ("isnan", &["isnan(col0 FLOAT) -> BOOLEAN", "isnan(col0 DOUBLE) -> BOOLEAN"]),
    (
        "isinf",
        &[
            "isinf(col0 FLOAT) -> BOOLEAN",
            "isinf(col0 DOUBLE) -> BOOLEAN",
            "isinf(col0 DATE) -> BOOLEAN",
            "isinf(col0 TIMESTAMP) -> BOOLEAN",
            "isinf(col0 TIMESTAMP WITH TIME ZONE) -> BOOLEAN",
        ],
    ),
    (
        "isfinite",
        &[
            "isfinite(col0 FLOAT) -> BOOLEAN",
            "isfinite(col0 DOUBLE) -> BOOLEAN",
            "isfinite(col0 DATE) -> BOOLEAN",
            "isfinite(col0 TIMESTAMP) -> BOOLEAN",
            "isfinite(col0 TIMESTAMP WITH TIME ZONE) -> BOOLEAN",
        ],
    ),
    (
        "gcd",
        &["gcd(col0 BIGINT, col1 BIGINT) -> BIGINT", "gcd(col0 HUGEINT, col1 HUGEINT) -> HUGEINT"],
    ),
    (
        "lcm",
        &["lcm(col0 BIGINT, col1 BIGINT) -> BIGINT", "lcm(col0 HUGEINT, col1 HUGEINT) -> HUGEINT"],
    ),
    ("factorial", &["factorial(col0 INTEGER) -> HUGEINT"]),
    (
        "&",
        &[
            "\"&\"(col0 TINYINT, col1 TINYINT) -> TINYINT",
            "\"&\"(col0 SMALLINT, col1 SMALLINT) -> SMALLINT",
            "\"&\"(col0 INTEGER, col1 INTEGER) -> INTEGER",
            "\"&\"(col0 BIGINT, col1 BIGINT) -> BIGINT",
            "\"&\"(col0 HUGEINT, col1 HUGEINT) -> HUGEINT",
            "\"&\"(col0 UTINYINT, col1 UTINYINT) -> UTINYINT",
            "\"&\"(col0 USMALLINT, col1 USMALLINT) -> USMALLINT",
            "\"&\"(col0 UINTEGER, col1 UINTEGER) -> UINTEGER",
            "\"&\"(col0 UBIGINT, col1 UBIGINT) -> UBIGINT",
            "\"&\"(col0 UHUGEINT, col1 UHUGEINT) -> UHUGEINT",
            "\"&\"(col0 BIT, col1 BIT) -> BIT",
        ],
    ),
    (
        "|",
        &[
            "\"|\"(col0 TINYINT, col1 TINYINT) -> TINYINT",
            "\"|\"(col0 SMALLINT, col1 SMALLINT) -> SMALLINT",
            "\"|\"(col0 INTEGER, col1 INTEGER) -> INTEGER",
            "\"|\"(col0 BIGINT, col1 BIGINT) -> BIGINT",
            "\"|\"(col0 HUGEINT, col1 HUGEINT) -> HUGEINT",
            "\"|\"(col0 UTINYINT, col1 UTINYINT) -> UTINYINT",
            "\"|\"(col0 USMALLINT, col1 USMALLINT) -> USMALLINT",
            "\"|\"(col0 UINTEGER, col1 UINTEGER) -> UINTEGER",
            "\"|\"(col0 UBIGINT, col1 UBIGINT) -> UBIGINT",
            "\"|\"(col0 UHUGEINT, col1 UHUGEINT) -> UHUGEINT",
            "\"|\"(col0 BIT, col1 BIT) -> BIT",
        ],
    ),
    (
        "~",
        &[
            "\"~\"(col0 TINYINT) -> TINYINT",
            "\"~\"(col0 SMALLINT) -> SMALLINT",
            "\"~\"(col0 INTEGER) -> INTEGER",
            "\"~\"(col0 BIGINT) -> BIGINT",
            "\"~\"(col0 HUGEINT) -> HUGEINT",
            "\"~\"(col0 UTINYINT) -> UTINYINT",
            "\"~\"(col0 USMALLINT) -> USMALLINT",
            "\"~\"(col0 UINTEGER) -> UINTEGER",
            "\"~\"(col0 UBIGINT) -> UBIGINT",
            "\"~\"(col0 UHUGEINT) -> UHUGEINT",
            "\"~\"(col0 BIT) -> BIT",
        ],
    ),
    (
        "xor",
        &[
            "xor(col0 TINYINT, col1 TINYINT) -> TINYINT",
            "xor(col0 SMALLINT, col1 SMALLINT) -> SMALLINT",
            "xor(col0 INTEGER, col1 INTEGER) -> INTEGER",
            "xor(col0 BIGINT, col1 BIGINT) -> BIGINT",
            "xor(col0 HUGEINT, col1 HUGEINT) -> HUGEINT",
            "xor(col0 UTINYINT, col1 UTINYINT) -> UTINYINT",
            "xor(col0 USMALLINT, col1 USMALLINT) -> USMALLINT",
            "xor(col0 UINTEGER, col1 UINTEGER) -> UINTEGER",
            "xor(col0 UBIGINT, col1 UBIGINT) -> UBIGINT",
            "xor(col0 UHUGEINT, col1 UHUGEINT) -> UHUGEINT",
            "xor(col0 BIT, col1 BIT) -> BIT",
        ],
    ),
    (
        "<<",
        &[
            "\"<<\"(col0 TINYINT, col1 TINYINT) -> TINYINT",
            "\"<<\"(col0 SMALLINT, col1 SMALLINT) -> SMALLINT",
            "\"<<\"(col0 INTEGER, col1 INTEGER) -> INTEGER",
            "\"<<\"(col0 BIGINT, col1 BIGINT) -> BIGINT",
            "\"<<\"(col0 HUGEINT, col1 HUGEINT) -> HUGEINT",
            "\"<<\"(col0 UTINYINT, col1 UTINYINT) -> UTINYINT",
            "\"<<\"(col0 USMALLINT, col1 USMALLINT) -> USMALLINT",
            "\"<<\"(col0 UINTEGER, col1 UINTEGER) -> UINTEGER",
            "\"<<\"(col0 UBIGINT, col1 UBIGINT) -> UBIGINT",
            "\"<<\"(col0 UHUGEINT, col1 UHUGEINT) -> UHUGEINT",
            "\"<<\"(col0 BIT, col1 INTEGER) -> BIT",
        ],
    ),
    (
        ">>",
        &[
            "\">>\"(col0 TINYINT, col1 TINYINT) -> TINYINT",
            "\">>\"(col0 SMALLINT, col1 SMALLINT) -> SMALLINT",
            "\">>\"(col0 INTEGER, col1 INTEGER) -> INTEGER",
            "\">>\"(col0 BIGINT, col1 BIGINT) -> BIGINT",
            "\">>\"(col0 HUGEINT, col1 HUGEINT) -> HUGEINT",
            "\">>\"(col0 UTINYINT, col1 UTINYINT) -> UTINYINT",
            "\">>\"(col0 USMALLINT, col1 USMALLINT) -> USMALLINT",
            "\">>\"(col0 UINTEGER, col1 UINTEGER) -> UINTEGER",
            "\">>\"(col0 UBIGINT, col1 UBIGINT) -> UBIGINT",
            "\">>\"(col0 UHUGEINT, col1 UHUGEINT) -> UHUGEINT",
            "\">>\"(col0 BIT, col1 INTEGER) -> BIT",
        ],
    ),
    (
        "bit_count",
        &[
            "bit_count(col0 TINYINT) -> TINYINT",
            "bit_count(col0 SMALLINT) -> TINYINT",
            "bit_count(col0 INTEGER) -> TINYINT",
            "bit_count(col0 BIGINT) -> TINYINT",
            "bit_count(col0 HUGEINT) -> TINYINT",
            "bit_count(col0 BIT) -> BIGINT",
        ],
    ),
    ("binom", &["binom(col0 INTEGER, col1 INTEGER) -> HUGEINT"]),
    ("md5", &["md5(col0 VARCHAR) -> VARCHAR", "md5(col0 BLOB) -> VARCHAR"]),
    ("sha1", &["sha1(col0 VARCHAR) -> VARCHAR", "sha1(col0 BLOB) -> VARCHAR"]),
    ("sha256", &["sha256(col0 VARCHAR) -> VARCHAR", "sha256(col0 BLOB) -> VARCHAR"]),
    ("md5_number", &["md5_number(col0 VARCHAR) -> UHUGEINT", "md5_number(col0 BLOB) -> UHUGEINT"]),
    (
        "hex",
        &[
            "hex(col0 VARCHAR) -> VARCHAR",
            "hex(col0 BIGNUM) -> VARCHAR",
            "hex(col0 BLOB) -> VARCHAR",
            "hex(col0 BIGINT) -> VARCHAR",
            "hex(col0 UBIGINT) -> VARCHAR",
            "hex(col0 HUGEINT) -> VARCHAR",
            "hex(col0 UHUGEINT) -> VARCHAR",
        ],
    ),
    (
        "to_hex",
        &[
            "to_hex(col0 VARCHAR) -> VARCHAR",
            "to_hex(col0 BIGNUM) -> VARCHAR",
            "to_hex(col0 BLOB) -> VARCHAR",
            "to_hex(col0 BIGINT) -> VARCHAR",
            "to_hex(col0 UBIGINT) -> VARCHAR",
            "to_hex(col0 HUGEINT) -> VARCHAR",
            "to_hex(col0 UHUGEINT) -> VARCHAR",
        ],
    ),
    (
        "bin",
        &[
            "bin(col0 VARCHAR) -> VARCHAR",
            "bin(col0 BIGNUM) -> VARCHAR",
            "bin(col0 UBIGINT) -> VARCHAR",
            "bin(col0 BIGINT) -> VARCHAR",
            "bin(col0 HUGEINT) -> VARCHAR",
            "bin(col0 UHUGEINT) -> VARCHAR",
        ],
    ),
    (
        "to_binary",
        &[
            "to_binary(col0 VARCHAR) -> VARCHAR",
            "to_binary(col0 BIGNUM) -> VARCHAR",
            "to_binary(col0 UBIGINT) -> VARCHAR",
            "to_binary(col0 BIGINT) -> VARCHAR",
            "to_binary(col0 HUGEINT) -> VARCHAR",
            "to_binary(col0 UHUGEINT) -> VARCHAR",
        ],
    ),
    ("unhex", &["unhex(col0 VARCHAR) -> BLOB"]),
    ("from_hex", &["from_hex(col0 VARCHAR) -> BLOB"]),
    ("unbin", &["unbin(col0 VARCHAR) -> BLOB"]),
    ("from_binary", &["from_binary(col0 VARCHAR) -> BLOB"]),
    ("encode", &["encode(col0 VARCHAR) -> BLOB"]),
    ("from_base64", &["from_base64(col0 VARCHAR) -> BLOB"]),
    ("decode", &["decode(col0 BLOB) -> VARCHAR", "decode(col0 BLOB, col1 VARCHAR) -> VARCHAR"]),
    ("base64", &["base64(col0 BLOB) -> VARCHAR"]),
    ("to_base64", &["to_base64(col0 BLOB) -> VARCHAR"]),
    (
        "to_base",
        &[
            "to_base(col0 BIGINT, col1 INTEGER) -> VARCHAR",
            "to_base(col0 BIGINT, col1 INTEGER, col2 INTEGER) -> VARCHAR",
        ],
    ),
];
impl DeclarationRule for Rule {
    /// Preserve the old shape's eligibility for implicit VARIANT argument selection.
    fn computes_variant(&self) -> bool {
        !matches!(*self, Rule::PromotedTo(_) | Rule::Constant(_) | Rule::Bits)
    }

    fn declared(&self, count: usize) -> (Vec<&'static str>, &'static str) {
        let all = |ty| vec![ty; count];
        match *self {
            Rule::Promoted | Rule::Bitwise => (all("T"), "T"),
            Rule::Multiplied | Rule::Divided | Rule::Slashed | Rule::PromotedWithCarry => {
                (all("T"), "ANY")
            }
            Rule::PromotedTo(t) => (all("T"), t.name()),
            Rule::FixedTo(a, b) | Rule::Widened(a, b) => (all(a.name()), b.name()),
            Rule::Floored => (all("DECIMAL"), "DECIMAL"),
            Rule::Rounded => {
                ((0..count).map(|at| if at == 0 { "T" } else { "INTEGER" }).collect(), "T")
            }
            Rule::Whole => (all("BIGINT"), "BIGINT"),
            Rule::BitCounted => (all("TINYINT"), "TINYINT"),
            Rule::Constant(t) => (vec![], t.name()),
            Rule::Bits => (all("ANY"), "BIT"),
            Rule::Encoding => (all("VARCHAR"), "VARCHAR"),
        }
    }
}
pub fn resolve(at: usize, arguments: &[LogicalType]) -> Result<Signature> {
    let entry = &DEFINITIONS[at];
    entry.resolve(arguments)
}
fn resolve_definition(entry: &Definition, arguments: &[LogicalType]) -> Result<Signature> {
    let name = entry.name;
    if let Some((cast_to, returns)) =
        bignummed(name, arguments).or_else(|| numericked(name, arguments))
    {
        return Ok(Signature { arguments: cast_to, returns });
    }
    let wide = |ty: &LogicalType| matches!(ty, LogicalType::BigNum | LogicalType::Numeric);
    if entry.numeric_only && arguments.iter().any(wide) {
        let doubles = arguments
            .iter()
            .map(|ty| if wide(ty) { LogicalType::Double } else { ty.clone() })
            .collect::<Vec<_>>();
        return resolve_definition(entry, &doubles).map_err(|_| no_match(name, arguments));
    }
    if entry.numeric_only && arguments.iter().any(|ty| !ty.is_numeric() && *ty != LogicalType::Null)
    {
        return Err(no_match(name, arguments));
    }
    let (cast_to, returns) = match entry.shape {
        Rule::Promoted => {
            let common = promote_all(name, arguments)?;
            (vec![common.clone(); arguments.len()], common)
        }
        Rule::Multiplied => {
            let common = promote_all(name, arguments)?;
            match product(arguments)? {
                // Each side keeps its own scale and takes the answer's width, so the two runs are
                // the same physical type and the unscaled values multiply into the answer with no
                // rescaling anywhere. That is what the decimal loop in brew-kernels expects.
                Some(LogicalType::Decimal { width, scale }) => {
                    let cast_to = arguments
                        .iter()
                        .map(|ty| match ty.decimal_shape() {
                            Some((_, held)) => LogicalType::Decimal { width, scale: held },
                            None => ty.clone(),
                        })
                        .collect();
                    (cast_to, LogicalType::Decimal { width, scale })
                }
                _ => (vec![common.clone(); arguments.len()], common),
            }
        }
        Rule::Divided => {
            let common = promote_all(name, arguments)?;
            // The cast goes with the answer rather than being left where promotion put it, because
            // a decimal run divided as a decimal and then widened to a double is not the same
            // number as the same pair of values divided as doubles.
            let returns = match common {
                LogicalType::Decimal { .. } => LogicalType::Double,
                other => other,
            };
            (vec![returns.clone(); arguments.len()], returns)
        }
        Rule::Slashed => {
            let common = promote_all(name, arguments)?;
            let returns =
                if common == LogicalType::Float { LogicalType::Float } else { LogicalType::Double };
            (vec![returns.clone(); arguments.len()], returns)
        }
        Rule::PromotedWithCarry => {
            let common = promote_all(name, arguments)?;
            // One argument is a negation or a unary plus, and neither one can carry. Negating the
            // smallest value of a type is the exception and it is not a signature's to take, since
            // the type of the answer depends on the value: the constant folder widens that one
            // value by a step, per #264, and the signature says the same thing here as upstream's
            // does.
            let returns = if arguments.len() > 1 { carrying(common) } else { common };
            (vec![returns.clone(); arguments.len()], returns)
        }
        Rule::PromotedTo(fixed) => {
            let common = promote_all(name, arguments)?;
            (vec![common; arguments.len()], fixed.ty())
        }
        Rule::FixedTo(argument, result) => (vec![argument.ty(); arguments.len()], result.ty()),
        Rule::Floored => {
            let held = arguments.first().cloned().unwrap_or(LogicalType::Null);
            match held {
                LogicalType::Float => (vec![LogicalType::Float], LogicalType::Float),
                LogicalType::Decimal { width, .. } => {
                    (vec![held], LogicalType::Decimal { width, scale: 0 })
                }
                _ => (vec![LogicalType::Double], LogicalType::Double),
            }
        }
        Rule::Rounded => {
            let held = arguments.first().cloned().unwrap_or(LogicalType::Null);
            // An untyped null is a `BIGINT` here, which is what the pin's first overload is.
            let held = if held == LogicalType::Null { LogicalType::BigInt } else { held };
            let returns = match held {
                LogicalType::Decimal { width, .. } if arguments.len() == 1 => {
                    LogicalType::Decimal { width, scale: 0 }
                }
                ref other => other.clone(),
            };
            let mut cast_to = vec![held];
            cast_to.extend(arguments.iter().skip(1).map(|_| LogicalType::Integer));
            (cast_to, returns)
        }
        Rule::Whole => {
            if arguments.iter().any(|ty| !ty.is_integer() && *ty != LogicalType::Null) {
                return Err(no_match(entry.name, arguments));
            }
            let common = promote_all(name, arguments)?;
            let returns = if matches!(
                common,
                LogicalType::HugeInt | LogicalType::UHugeInt | LogicalType::UBigInt
            ) {
                LogicalType::HugeInt
            } else {
                LogicalType::BigInt
            };
            (vec![returns.clone(); arguments.len()], returns)
        }
        Rule::BitCounted => {
            let mut wanted = Vec::with_capacity(arguments.len());
            for ty in arguments {
                wanted.push(match ty {
                    LogicalType::Null | LogicalType::UBigInt => LogicalType::HugeInt,
                    LogicalType::UTinyInt => LogicalType::SmallInt,
                    LogicalType::USmallInt => LogicalType::Integer,
                    LogicalType::UInteger => LogicalType::BigInt,
                    LogicalType::TinyInt
                    | LogicalType::SmallInt
                    | LogicalType::Integer
                    | LogicalType::BigInt
                    | LogicalType::HugeInt => ty.clone(),
                    _ => return Err(no_match(entry.name, arguments)),
                });
            }
            (wanted, LogicalType::TinyInt)
        }
        Rule::Widened(argument, result) => {
            let wanted = argument.ty();
            for ty in arguments {
                // A null is accepted here for the reason it is accepted above, and it is the only
                // type that does not have to promote anywhere, since it has nothing to promote.
                if *ty != LogicalType::Null && ty.promote(&wanted).as_ref() != Some(&wanted) {
                    return Err(no_match(entry.name, arguments));
                }
            }
            (vec![wanted; arguments.len()], result.ty())
        }
        Rule::Bitwise => {
            // A null literal promotes to INTEGER on its own, and the pin's answer is BIGINT.
            let common = if arguments.iter().all(|ty| *ty == LogicalType::Null) {
                LogicalType::BigInt
            } else {
                promote_all(name, arguments)?
            };
            if !common.is_integer() {
                return Err(no_match(entry.name, arguments));
            }
            (vec![common.clone(); arguments.len()], common)
        }

        Rule::Constant(fixed) => (vec![], fixed.ty()),
        Rule::Bits => bitstring(name, arguments).ok_or_else(|| no_match(name, arguments))?,
        Rule::Encoding => encoding(name, arguments)?,
    };
    Ok(Signature { arguments: cast_to, returns })
}
fn encoding(name: &str, arguments: &[LogicalType]) -> Result<(Vec<LogicalType>, LogicalType)> {
    use LogicalType::*;
    let reaches = |a: &LogicalType, b: &LogicalType| match b {
        Varchar => matches!(a, Varchar | Null),
        Blob => matches!(a, Blob | Null),
        _ => *a == Null || (a.is_numeric() && a.promote(b).as_ref() == Some(b)),
    };
    let declared = |wanted: Vec<LogicalType>, returns: LogicalType| {
        if wanted.len() == arguments.len()
            && arguments.iter().zip(&wanted).all(|(a, b)| reaches(a, b))
        {
            Some(Ok((wanted, returns)))
        } else {
            Some(Err(no_match(name, arguments)))
        }
    };
    let answer = match name {
        "to_base" => {
            let mut wanted = vec![BigInt, Integer];
            wanted.extend(arguments.iter().skip(2).map(|_| Integer));
            declared(wanted, Varchar)
        }
        "md5" | "md5_number" | "sha1" | "sha256" => {
            let returns = if name == "md5_number" { UHugeInt } else { Varchar };
            let takes = if arguments == [Blob] { Blob } else { Varchar };
            declared(vec![takes], returns)
        }
        "hex" | "to_hex" | "bin" | "to_binary" => {
            let takes = match arguments {
                [Varchar | Null] => Varchar,
                [Blob] if matches!(name, "hex" | "to_hex") => Blob,
                [ty @ (Float | Double | UBigInt | HugeInt | UHugeInt)] => ty.clone(),
                [TinyInt | SmallInt | Integer | BigInt | UTinyInt | USmallInt | UInteger] => BigInt,
                _ => return Err(no_match(name, arguments)),
            };
            declared(vec![takes], Varchar)
        }
        "unhex" | "from_hex" | "unbin" | "from_binary" | "from_base64" | "encode" => {
            declared(vec![Varchar], Blob)
        }
        "decode" => {
            let mut wanted = vec![Blob];
            wanted.extend(arguments.iter().skip(1).map(|_| Varchar));
            declared(wanted, Varchar)
        }
        "base64" | "to_base64" => declared(vec![Blob], Varchar),

        _ => None,
    };
    answer.unwrap_or_else(|| Err(no_match(name, arguments)))
}
const WIDEST_SIXTY_FOUR_BIT: u8 = 18;
fn product(arguments: &[LogicalType]) -> Result<Option<LogicalType>> {
    let mut decimals = false;
    let (mut width, mut scale, mut widest) = (0u8, 0u8, 0u8);
    for ty in arguments {
        decimals |= matches!(ty, LogicalType::Decimal { .. });
        let Some((one, held)) = ty.decimal_shape() else { return Ok(None) };
        width = width.saturating_add(one);
        scale = scale.saturating_add(held);
        widest = widest.max(one);
    }
    if !decimals {
        return Ok(None);
    }
    if scale > MAX_DECIMAL_WIDTH {
        return Err(Error::out_of_range(format!(
            "Needed scale {scale} to accurately represent the multiplication result, but this is out of range of the DECIMAL type. Max scale is {MAX_DECIMAL_WIDTH}; could not perform an accurate multiplication. Either add a cast to DOUBLE, or add an explicit cast to a decimal with a lower scale."
        )));
    }
    if widest <= WIDEST_SIXTY_FOUR_BIT
        && width > WIDEST_SIXTY_FOUR_BIT
        && scale < WIDEST_SIXTY_FOUR_BIT
    {
        width = WIDEST_SIXTY_FOUR_BIT;
    }
    Ok(Some(LogicalType::Decimal { width: width.min(MAX_DECIMAL_WIDTH), scale }))
}

fn carrying(common: LogicalType) -> LogicalType {
    match common {
        LogicalType::Decimal { width, scale } if width < MAX_DECIMAL_WIDTH => {
            LogicalType::Decimal { width: width + 1, scale }
        }
        other => other,
    }
}

fn promote_all(name: &str, arguments: &[LogicalType]) -> Result<LogicalType> {
    // Only reachable for a signature whose arity allows no arguments and whose shape promotes,
    // which is a combination the table does not contain and which the test below holds it to.
    let mut common = match arguments.first() {
        Some(first) => first.clone(),
        None => {
            return Err(Error::internal(format!("{name} promotes over no arguments")));
        }
    };
    for ty in &arguments[1..] {
        common = common.promote(ty).ok_or_else(|| {
            Error::binder(format!(
                "No function matches the given name and argument types '{name}({})'. You might need to add explicit type casts.",
                arguments.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
            ))
        })?;
    }
    // Every argument was a null literal, which has no type. Untyped null is not a type an executor
    // can hold a vector of, so it becomes an integer, which is what DuckDB does with `SELECT NULL`.
    if common == LogicalType::Null {
        common = LogicalType::Integer;
    }
    Ok(common)
}

fn bignummed(name: &str, arguments: &[LogicalType]) -> Option<(Vec<LogicalType>, LogicalType)> {
    use LogicalType::{BigNum, Float, Null};
    if !arguments.contains(&BigNum) {
        return None;
    }
    let fits = |ty: &LogicalType| ty.is_integer() || matches!(ty, BigNum | Float | Null);
    match (name, arguments) {
        ("+" | "-", [_, _]) if arguments.iter().all(fits) => Some((vec![BigNum, BigNum], BigNum)),
        ("-" | "sum", [BigNum]) => Some((vec![BigNum], BigNum)),
        _ => None,
    }
}

/// The arguments and the answer of the arithmetic over the `numeric` of PostgreSQL, or `None`
/// for any other call. An integer, a decimal or a null next to one goes into a `numeric` too, and
/// a call with a double is left to go through a double.
fn numericked(name: &str, arguments: &[LogicalType]) -> Option<(Vec<LogicalType>, LogicalType)> {
    use LogicalType::{Decimal, Null, Numeric};
    if !arguments.contains(&Numeric) {
        return None;
    }
    let exact = |ty: &LogicalType| ty.is_integer() || matches!(ty, Numeric | Decimal { .. } | Null);
    match (name, arguments) {
        (
            "+"
            | "-"
            | "*"
            | "/"
            | "//"
            | "%"
            | "__brew_checked_slash"
            | "__brew_checked_remainder"
            | "__brew_divide"
            | "__brew_mod",
            [_, _],
        ) if arguments.iter().all(exact) => Some((vec![Numeric, Numeric], Numeric)),
        ("-", [Numeric]) => Some((vec![Numeric], Numeric)),
        // PostgreSQL sums a `numeric` and takes its mean as a `numeric`, with all the digits.
        ("sum" | "avg", [Numeric]) => Some((vec![Numeric], Numeric)),
        // The roundings of a `numeric` keep it a `numeric`, as they do in PostgreSQL, rather than
        // going through a double and losing the digits past the sixteenth.
        ("round" | "trunc" | "abs" | "ceil" | "ceiling" | "floor", [Numeric]) => {
            Some((vec![Numeric], Numeric))
        }
        ("round" | "trunc", [Numeric, digits]) if digits.is_integer() || *digits == Null => {
            Some((vec![Numeric, LogicalType::Integer], Numeric))
        }
        _ => None,
    }
}

fn no_match(name: &str, arguments: &[LogicalType]) -> Error {
    mismatch(name, &arguments.iter().map(ToString::to_string).collect::<Vec<_>>().join(", "))
}
pub fn mismatch(name: &str, types: &str) -> Error {
    let mut message = format!(
        "No function matches the given name and argument types '{name}({types})'. You might need to add explicit type casts."
    );
    if let Some((_, overloads)) = CANDIDATES.iter().find(|(n, _)| *n == name) {
        message.push_str("\n\tCandidate functions:");
        for overload in *overloads {
            message.push_str("\n\t");
            message.push_str(overload);
        }
        message.push('\n');
    }
    Error::binder(message)
}

pub fn bitstring(name: &str, arguments: &[LogicalType]) -> Option<(Vec<LogicalType>, LogicalType)> {
    use LogicalType::{BigInt, Bit, Blob, Integer, Null, Varchar};
    let bitish = |ty: &LogicalType| matches!(ty, Bit | Varchar | Null);
    let whole = |ty: &LogicalType| ty.is_integer() || *ty == Null;
    let some_bit = arguments.contains(&Bit);
    Some(match (name, arguments) {
        ("&" | "|" | "xor", [left, right]) if some_bit && bitish(left) && bitish(right) => {
            (vec![Bit, Bit], Bit)
        }
        ("~", [Bit]) => (vec![Bit], Bit),
        ("<<" | ">>", [Bit, shift]) if whole(shift) => (vec![Bit, Integer], Bit),
        ("bit_count" | "length" | "bit_length" | "octet_length", [Bit]) => (vec![Bit], BigInt),
        ("bit_length", [Varchar | Null]) => (vec![Varchar], BigInt),
        ("octet_length", [Blob | Null]) => (vec![Blob], BigInt),
        ("get_bit", [bits, at]) if bitish(bits) && whole(at) => (vec![Bit, Integer], Integer),
        ("set_bit", [bits, at, to]) if bitish(bits) && whole(at) && whole(to) => {
            (vec![Bit, Integer, Integer], Bit)
        }
        ("bit_position", [needle, bits]) if bitish(needle) && bitish(bits) => {
            (vec![Bit, Bit], Integer)
        }
        ("bitstring", [Bit, len]) if whole(len) => (vec![Bit, Integer], Bit),
        ("bitstring", [Varchar | Null, len]) if whole(len) => (vec![Varchar, Integer], Bit),
        _ => return None,
    })
}

impl SignatureRule for Rule {
    fn resolve(&self, definition: &Definition, arguments: &[LogicalType]) -> Result<Signature> {
        resolve_definition(definition, arguments)
    }
}

impl Rule {
    pub fn bit_string(self) -> bool {
        matches!(self, Self::Bits)
    }
}
