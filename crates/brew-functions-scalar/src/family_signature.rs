//! Signatures owned by text, temporal, JSON and scoped scalar definitions.
use brew_common::{Error, Field, LogicalType, Result};
use brew_expr::Signature;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fixed {
    Boolean,
    Integer,
    UInteger,
    BigInt,
    UBigInt,
    HugeInt,
    Double,
    Varchar,
    Date,
    Time,
    TimeTz,
    Timestamp,
    TimestampTz,
    Interval,
    Uuid,
    /// `TYPE`, a type as a value.
    Type,
    /// The type of a bare `NULL`, which is what `setseed` answers.
    Null,
    /// `VARCHAR[]`, which is what the splits answer.
    VarcharList,
    Blob,
    Variant,
}

impl Fixed {
    pub fn ty(self) -> LogicalType {
        match self {
            Self::Boolean => LogicalType::Boolean,
            Self::Integer => LogicalType::Integer,
            Self::UInteger => LogicalType::UInteger,
            Self::BigInt => LogicalType::BigInt,
            Self::UBigInt => LogicalType::UBigInt,
            Self::HugeInt => LogicalType::HugeInt,
            Self::Double => LogicalType::Double,
            Self::Varchar => LogicalType::Varchar,
            Self::Date => LogicalType::Date,
            Self::Time => LogicalType::Time,
            Self::TimeTz => LogicalType::TimeTz,
            Self::Timestamp => LogicalType::Timestamp,
            Self::TimestampTz => LogicalType::TimestampTz,
            Self::Interval => LogicalType::Interval,
            Self::Uuid => LogicalType::Uuid,
            Self::Type => LogicalType::Type,
            Self::Null => LogicalType::Null,
            Self::VarcharList => LogicalType::list(LogicalType::Varchar),
            Self::Blob => LogicalType::Blob,
            Self::Variant => LogicalType::Variant,
        }
    }
}

impl Fixed {
    /// The name this type goes by in a catalog table, which is the name a cast spells.
    const fn name(self) -> &'static str {
        match self {
            Self::Boolean => "BOOLEAN",
            Self::Integer => "INTEGER",
            Self::UInteger => "UINTEGER",
            Self::BigInt => "BIGINT",
            Self::UBigInt => "UBIGINT",
            Self::HugeInt => "HUGEINT",
            Self::Double => "DOUBLE",
            Self::Varchar => "VARCHAR",
            Self::Date => "DATE",
            Self::Time => "TIME",
            Self::TimeTz => "TIME WITH TIME ZONE",
            Self::Timestamp => "TIMESTAMP",
            Self::TimestampTz => "TIMESTAMP WITH TIME ZONE",
            Self::Interval => "INTERVAL",
            Self::Uuid => "UUID",
            Self::Type => "TYPE",
            Self::Null => "\"NULL\"",
            Self::VarcharList => "VARCHAR[]",
            Self::Blob => "BLOB",
            Self::Variant => "VARIANT",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Arity {
    Exactly(usize),
    Between(usize, Option<usize>),
    OneOf(&'static [usize]),
}

impl Arity {
    const fn exactly(count: usize) -> Self {
        Self::Exactly(count)
    }

    const fn between(least: usize, most: usize) -> Self {
        Self::Between(least, Some(most))
    }

    const fn at_least(least: usize) -> Self {
        Self::Between(least, None)
    }

    const fn one_of(counts: &'static [usize]) -> Self {
        Self::OneOf(counts)
    }

    fn accepts(self, count: usize) -> bool {
        match self {
            Self::Exactly(wanted) => count == wanted,
            Self::Between(least, most) => count >= least && most.is_none_or(|most| count <= most),
            Self::OneOf(counts) => counts.contains(&count),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum Shape {
    AnyTo(Fixed),
    Constant(Fixed),
    Exact(Fixed, Fixed),
    FixedTo(Fixed, Fixed),
    LeadingFixedTo(usize, Fixed, Fixed),
    LeadingFixedToLast(Fixed),
    Setting,
    TextThenCutoff,
    TextThenIndex(usize, Fixed),
    Widened(Fixed, Fixed),
    WidenedTogether(Fixed, Fixed),
}

#[derive(Debug, Clone, Copy)]
pub struct Definition {
    pub name: &'static str,
    pub arity: Arity,
    pub shape: Shape,
    pub numeric_only: bool,
}
type Entry = Definition;
pub fn definitions() -> &'static [Definition] {
    DEFINITIONS
}
const DEFINITIONS: &[Definition] = &[
    number("random", Arity::exactly(0), Shape::Constant(Fixed::Double)),
    Entry {
        name: "setseed",
        arity: Arity::exactly(1),
        shape: Shape::FixedTo(Fixed::Double, Fixed::Null),
        numeric_only: false,
    },
    made("gen_random_uuid"),
    made("uuid"),
    made("uuidv4"),
    made("uuidv7"),
    Entry {
        name: "uuid_extract_version",
        arity: Arity::exactly(1),
        shape: Shape::Exact(Fixed::Uuid, Fixed::UInteger),
        numeric_only: false,
    },
    Entry {
        name: "uuid_extract_timestamp",
        arity: Arity::exactly(1),
        shape: Shape::Exact(Fixed::Uuid, Fixed::TimestampTz),
        numeric_only: false,
    },
    text("lower", Arity::exactly(1), Fixed::Varchar),
    text("error", Arity::exactly(1), Fixed::Null),
    text("upper", Arity::exactly(1), Fixed::Varchar),
    text("strlen", Arity::exactly(1), Fixed::BigInt),
    Entry {
        name: "substring",
        arity: Arity::one_of(&[2, 3]),
        shape: Shape::TextThenIndex(1, Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "substr",
        arity: Arity::one_of(&[2, 3]),
        shape: Shape::TextThenIndex(1, Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "overlay",
        arity: Arity::one_of(&[3, 4]),
        shape: Shape::TextThenIndex(2, Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "left",
        arity: Arity::exactly(2),
        shape: Shape::TextThenIndex(1, Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "right",
        arity: Arity::exactly(2),
        shape: Shape::TextThenIndex(1, Fixed::Varchar),
        numeric_only: false,
    },
    text("replace", Arity::exactly(3), Fixed::Varchar),
    Entry {
        name: "chr",
        arity: Arity::exactly(1),
        shape: Shape::Exact(Fixed::Integer, Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "concat",
        arity: Arity::at_least(1),
        shape: Shape::FixedTo(Fixed::Varchar, Fixed::Varchar),
        numeric_only: false,
    },
    text("position", Arity::exactly(2), Fixed::BigInt),
    text("starts_with", Arity::exactly(2), Fixed::Boolean),
    text("prefix", Arity::exactly(2), Fixed::Boolean),
    text("^@", Arity::exactly(2), Fixed::Boolean),
    text("ends_with", Arity::exactly(2), Fixed::Boolean),
    text("suffix", Arity::exactly(2), Fixed::Boolean),
    text("levenshtein", Arity::exactly(2), Fixed::BigInt),
    text("editdist3", Arity::exactly(2), Fixed::BigInt),
    text("damerau_levenshtein", Arity::exactly(2), Fixed::BigInt),
    text("mismatches", Arity::exactly(2), Fixed::BigInt),
    text("hamming", Arity::exactly(2), Fixed::BigInt),
    text("jaccard", Arity::exactly(2), Fixed::Double),
    Entry {
        name: "jaro_similarity",
        arity: Arity::between(2, 3),
        shape: Shape::TextThenCutoff,
        numeric_only: false,
    },
    Entry {
        name: "jaro_winkler_similarity",
        arity: Arity::between(2, 3),
        shape: Shape::TextThenCutoff,
        numeric_only: false,
    },
    text("strpos", Arity::exactly(2), Fixed::BigInt),
    text("instr", Arity::exactly(2), Fixed::BigInt),
    text("trim", Arity::between(1, 2), Fixed::Varchar),
    text("ltrim", Arity::between(1, 2), Fixed::Varchar),
    text("rtrim", Arity::between(1, 2), Fixed::Varchar),
    text("parse_path", Arity::between(1, 2), Fixed::VarcharList),
    text("parse_dirname", Arity::between(1, 2), Fixed::Varchar),
    text("parse_dirpath", Arity::between(1, 2), Fixed::Varchar),
    text("parse_filename", Arity::between(1, 3), Fixed::Varchar),
    text("path_join", Arity::at_least(1), Fixed::Varchar),
    Entry {
        name: "format_bytes",
        arity: Arity::exactly(1),
        shape: Shape::Widened(Fixed::BigInt, Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "formatReadableSize",
        arity: Arity::exactly(1),
        shape: Shape::Widened(Fixed::BigInt, Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "formatReadableDecimalSize",
        arity: Arity::exactly(1),
        shape: Shape::Widened(Fixed::BigInt, Fixed::Varchar),
        numeric_only: false,
    },
    text("parse_formatted_bytes", Arity::exactly(1), Fixed::UBigInt),
    text("format", Arity::at_least(1), Fixed::Varchar),
    text("printf", Arity::at_least(1), Fixed::Varchar),
    text("concat_ws", Arity::at_least(2), Fixed::Varchar),
    text("lpad", Arity::exactly(3), Fixed::Varchar),
    text("rpad", Arity::exactly(3), Fixed::Varchar),
    text("ascii", Arity::exactly(1), Fixed::Integer),
    text("unicode", Arity::exactly(1), Fixed::Integer),
    text("ord", Arity::exactly(1), Fixed::Integer),
    text("translate", Arity::exactly(3), Fixed::Varchar),
    text("url_encode", Arity::exactly(1), Fixed::Varchar),
    text("url_decode", Arity::exactly(1), Fixed::Varchar),
    text("bar", Arity::between(3, 4), Fixed::Varchar),
    text("length_grapheme", Arity::exactly(1), Fixed::BigInt),
    text("left_grapheme", Arity::exactly(2), Fixed::Varchar),
    text("right_grapheme", Arity::exactly(2), Fixed::Varchar),
    text("substring_grapheme", Arity::between(2, 3), Fixed::Varchar),
    text("reverse", Arity::exactly(1), Fixed::Varchar),
    text("regexp_escape", Arity::exactly(1), Fixed::Varchar),
    text("nfc_normalize", Arity::exactly(1), Fixed::Varchar),
    text("strip_accents", Arity::exactly(1), Fixed::Varchar),
    text("~~", Arity::exactly(2), Fixed::Boolean),
    text("!~~", Arity::exactly(2), Fixed::Boolean),
    text("~~*", Arity::exactly(2), Fixed::Boolean),
    text("!~~*", Arity::exactly(2), Fixed::Boolean),
    text("~~~", Arity::exactly(2), Fixed::Boolean),
    text("like_escape", Arity::exactly(3), Fixed::Boolean),
    text("not_like_escape", Arity::exactly(3), Fixed::Boolean),
    text("ilike_escape", Arity::exactly(3), Fixed::Boolean),
    text("not_ilike_escape", Arity::exactly(3), Fixed::Boolean),
    Entry {
        name: "date_part",
        arity: Arity::exactly(2),
        shape: Shape::LeadingFixedTo(1, Fixed::Varchar, Fixed::Double),
        numeric_only: false,
    },
    Entry {
        name: "date_trunc",
        arity: Arity::exactly(2),
        shape: Shape::LeadingFixedToLast(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "age",
        arity: Arity::one_of(&[1, 2]),
        shape: Shape::WidenedTogether(Fixed::Timestamp, Fixed::Interval),
        numeric_only: false,
    },
    Entry {
        name: "make_date",
        arity: Arity::one_of(&[1, 3]),
        shape: Shape::FixedTo(Fixed::Integer, Fixed::Date),
        numeric_only: true,
    },
    Entry {
        name: "epoch_ms",
        arity: Arity::exactly(1),
        shape: Shape::FixedTo(Fixed::BigInt, Fixed::Timestamp),
        numeric_only: true,
    },
    Entry {
        name: "strftime",
        arity: Arity::exactly(2),
        shape: Shape::Exact(Fixed::Date, Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "time_bucket",
        arity: Arity::between(2, 3),
        shape: Shape::Exact(Fixed::Interval, Fixed::Timestamp),
        numeric_only: false,
    },
    Entry {
        name: "timezone",
        arity: Arity::exactly(2),
        shape: Shape::Exact(Fixed::Varchar, Fixed::Timestamp),
        numeric_only: false,
    },
    Entry {
        name: "make_time",
        arity: Arity::exactly(3),
        shape: Shape::Exact(Fixed::BigInt, Fixed::Time),
        numeric_only: false,
    },
    Entry {
        name: "make_timestamp",
        arity: Arity::one_of(&[1, 6]),
        shape: Shape::Exact(Fixed::BigInt, Fixed::Timestamp),
        numeric_only: false,
    },
    Entry {
        name: "make_timestamp_ns",
        arity: Arity::exactly(1),
        shape: Shape::Exact(Fixed::BigInt, Fixed::Timestamp),
        numeric_only: false,
    },
    Entry {
        name: "make_timestamp_ms",
        arity: Arity::exactly(1),
        shape: Shape::Exact(Fixed::BigInt, Fixed::Timestamp),
        numeric_only: false,
    },
    Entry {
        name: "make_timestamptz",
        arity: Arity::one_of(&[1, 6, 7]),
        shape: Shape::Exact(Fixed::BigInt, Fixed::TimestampTz),
        numeric_only: false,
    },
    Entry {
        name: "to_timestamp",
        arity: Arity::exactly(1),
        shape: Shape::Exact(Fixed::Double, Fixed::TimestampTz),
        numeric_only: false,
    },
    Entry {
        name: "normalized_interval",
        arity: Arity::exactly(1),
        shape: Shape::Exact(Fixed::Interval, Fixed::Interval),
        numeric_only: false,
    },
    Entry {
        name: "date_diff",
        arity: Arity::exactly(3),
        shape: Shape::Exact(Fixed::Varchar, Fixed::BigInt),
        numeric_only: false,
    },
    Entry {
        name: "datediff",
        arity: Arity::exactly(3),
        shape: Shape::Exact(Fixed::Varchar, Fixed::BigInt),
        numeric_only: false,
    },
    Entry {
        name: "date_sub",
        arity: Arity::exactly(3),
        shape: Shape::Exact(Fixed::Varchar, Fixed::BigInt),
        numeric_only: false,
    },
    Entry {
        name: "datesub",
        arity: Arity::exactly(3),
        shape: Shape::Exact(Fixed::Varchar, Fixed::BigInt),
        numeric_only: false,
    },
    Entry {
        name: "strptime",
        arity: Arity::exactly(2),
        shape: Shape::Exact(Fixed::Varchar, Fixed::Timestamp),
        numeric_only: false,
    },
    Entry {
        name: "try_strptime",
        arity: Arity::exactly(2),
        shape: Shape::Exact(Fixed::Varchar, Fixed::Timestamp),
        numeric_only: false,
    },
    Entry {
        name: "dayname",
        arity: Arity::exactly(1),
        shape: Shape::Exact(Fixed::Date, Fixed::BigInt),
        numeric_only: false,
    },
    Entry {
        name: "monthname",
        arity: Arity::exactly(1),
        shape: Shape::Exact(Fixed::Date, Fixed::BigInt),
        numeric_only: false,
    },
    Entry {
        name: "last_day",
        arity: Arity::exactly(1),
        shape: Shape::Exact(Fixed::Date, Fixed::BigInt),
        numeric_only: false,
    },
    Entry {
        name: "nanosecond",
        arity: Arity::exactly(1),
        shape: Shape::Exact(Fixed::Date, Fixed::BigInt),
        numeric_only: false,
    },
    Entry {
        name: "epoch_us",
        arity: Arity::exactly(1),
        shape: Shape::Exact(Fixed::Date, Fixed::BigInt),
        numeric_only: false,
    },
    Entry {
        name: "epoch_ns",
        arity: Arity::exactly(1),
        shape: Shape::Exact(Fixed::Date, Fixed::BigInt),
        numeric_only: false,
    },
    built("to_years", Fixed::Integer),
    built("to_months", Fixed::Integer),
    built("to_quarters", Fixed::Integer),
    built("to_decades", Fixed::Integer),
    built("to_centuries", Fixed::Integer),
    built("to_millennia", Fixed::Integer),
    built("to_days", Fixed::Integer),
    built("to_weeks", Fixed::Integer),
    built("to_hours", Fixed::BigInt),
    built("to_minutes", Fixed::BigInt),
    built("to_microseconds", Fixed::BigInt),
    built("to_seconds", Fixed::Double),
    built("to_milliseconds", Fixed::Double),
    text("regexp_replace", Arity::between(3, 4), Fixed::Varchar),
    text("regexp_matches", Arity::between(2, 3), Fixed::Boolean),
    text("regexp_full_match", Arity::between(2, 3), Fixed::Boolean),
    text("string_split", Arity::exactly(2), Fixed::VarcharList),
    text("str_split", Arity::exactly(2), Fixed::VarcharList),
    text("string_to_array", Arity::exactly(2), Fixed::VarcharList),
    text("split", Arity::exactly(2), Fixed::VarcharList),
    text("string_split_regex", Arity::between(2, 3), Fixed::VarcharList),
    text("str_split_regex", Arity::between(2, 3), Fixed::VarcharList),
    text("regexp_split_to_array", Arity::between(2, 3), Fixed::VarcharList),
    Entry {
        name: "regexp_extract",
        arity: Arity::between(2, 4),
        shape: Shape::LeadingFixedTo(2, Fixed::Varchar, Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "regexp_extract_all",
        arity: Arity::between(2, 4),
        shape: Shape::LeadingFixedTo(2, Fixed::Varchar, Fixed::VarcharList),
        numeric_only: false,
    },
    Entry {
        name: "json",
        arity: Arity::exactly(1),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_valid",
        arity: Arity::exactly(1),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_type",
        arity: Arity::between(1, 2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_array_length",
        arity: Arity::between(1, 2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_keys",
        arity: Arity::between(1, 2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_extract",
        arity: Arity::exactly(2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_extract_path",
        arity: Arity::exactly(2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_extract_string",
        arity: Arity::exactly(2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_extract_path_text",
        arity: Arity::exactly(2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "->>",
        arity: Arity::exactly(2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_value",
        arity: Arity::exactly(2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_exists",
        arity: Arity::exactly(2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "to_json",
        arity: Arity::at_least(0),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_quote",
        arity: Arity::at_least(0),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "array_to_json",
        arity: Arity::at_least(0),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "row_to_json",
        arity: Arity::at_least(0),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_array",
        arity: Arity::at_least(0),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_object",
        arity: Arity::at_least(0),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_merge_patch",
        arity: Arity::at_least(2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_deep_merge",
        arity: Arity::at_least(2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_set",
        arity: Arity::exactly(3),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_insert",
        arity: Arity::exactly(3),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_replace",
        arity: Arity::exactly(3),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_remove",
        arity: Arity::exactly(2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_merge_patch_diff",
        arity: Arity::exactly(2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_pretty",
        arity: Arity::exactly(1),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_normalize",
        arity: Arity::exactly(1),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_strip_nulls",
        arity: Arity::exactly(1),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_contains",
        arity: Arity::exactly(2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_structure",
        arity: Arity::exactly(1),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_transform",
        arity: Arity::exactly(2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "json_transform_strict",
        arity: Arity::exactly(2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "from_json",
        arity: Arity::exactly(2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "from_json_strict",
        arity: Arity::exactly(2),
        shape: Shape::AnyTo(Fixed::Varchar),
        numeric_only: false,
    },
    Entry {
        name: "current_setting",
        arity: Arity::exactly(1),
        shape: Shape::Setting,
        numeric_only: false,
    },
    Entry {
        name: "getvariable",
        arity: Arity::exactly(1),
        shape: Shape::Setting,
        numeric_only: false,
    },
    Entry {
        name: "in_search_path",
        arity: Arity::exactly(2),
        shape: Shape::Exact(Fixed::Varchar, Fixed::Boolean),
        numeric_only: false,
    },
    text("getenv", Arity::exactly(1), Fixed::Varchar),
    text("nextval", Arity::exactly(1), Fixed::BigInt),
    text("currval", Arity::exactly(1), Fixed::BigInt),
    Entry {
        name: "setval",
        arity: Arity::between(2, 3),
        shape: Shape::LeadingFixedTo(1, Fixed::Varchar, Fixed::BigInt),
        numeric_only: false,
    },
    session("now", Fixed::TimestampTz),
    session("get_current_timestamp", Fixed::TimestampTz),
    session("transaction_timestamp", Fixed::TimestampTz),
    session("current_localtimestamp", Fixed::Timestamp),
    session("get_current_time", Fixed::TimeTz),
    session("current_localtime", Fixed::Time),
    session("current_date", Fixed::Date),
    session("today", Fixed::Date),
    session("current_schema", Fixed::Varchar),
    session("current_database", Fixed::Varchar),
    session("current_catalog", Fixed::Varchar),
    session("current_user", Fixed::Varchar),
    session("session_user", Fixed::Varchar),
    session("user", Fixed::Varchar),
    session("current_query", Fixed::Varchar),
    session("txid_current", Fixed::UBigInt),
    session("version", Fixed::Varchar),
    Entry {
        name: "sleep_ms",
        arity: Arity::exactly(1),
        shape: Shape::FixedTo(Fixed::BigInt, Fixed::Null),
        numeric_only: false,
    },
];

const fn number(name: &'static str, arity: Arity, shape: Shape) -> Entry {
    Entry { name, arity, shape, numeric_only: true }
}

const fn made(name: &'static str) -> Entry {
    Entry {
        name,
        arity: Arity::exactly(0),
        shape: Shape::Constant(Fixed::Uuid),
        numeric_only: false,
    }
}

const fn text(name: &'static str, arity: Arity, returns: Fixed) -> Entry {
    Entry { name, arity, shape: Shape::Exact(Fixed::Varchar, returns), numeric_only: false }
}

const fn built(name: &'static str, count: Fixed) -> Entry {
    Entry {
        name,
        arity: Arity::exactly(1),
        shape: Shape::Widened(count, Fixed::Interval),
        numeric_only: false,
    }
}

const fn session(name: &'static str, returns: Fixed) -> Entry {
    Entry { name, arity: Arity::exactly(0), shape: Shape::Constant(returns), numeric_only: false }
}
pub const CANDIDATES: &[(&str, &[&str])] = &[
    (
        "make_date",
        &[
            "make_date(col0 INTEGER) -> DATE",
            "make_date(col0 BIGINT, col1 BIGINT, col2 BIGINT) -> DATE",
            "make_date(col0 STRUCT(\"year\" BIGINT, \"month\" BIGINT, \"day\" BIGINT)) -> DATE",
        ],
    ),
    ("make_time", &["make_time(col0 BIGINT, col1 BIGINT, col2 DOUBLE) -> TIME"]),
    (
        "make_timestamp",
        &[
            "make_timestamp(col0 BIGINT, col1 BIGINT, col2 BIGINT, col3 BIGINT, col4 BIGINT, col5 DOUBLE) -> TIMESTAMP",
            "make_timestamp(col0 BIGINT) -> TIMESTAMP",
        ],
    ),
    ("make_timestamp_ns", &["make_timestamp_ns(col0 BIGINT) -> TIMESTAMP_NS"]),
    ("make_timestamp_ms", &["make_timestamp_ms(col0 BIGINT) -> TIMESTAMP"]),
    (
        "make_timestamptz",
        &[
            "make_timestamptz(col0 BIGINT, col1 BIGINT, col2 BIGINT, col3 BIGINT, col4 BIGINT, col5 DOUBLE) -> TIMESTAMP WITH TIME ZONE",
            "make_timestamptz(col0 BIGINT, col1 BIGINT, col2 BIGINT, col3 BIGINT, col4 BIGINT, col5 DOUBLE, col6 VARCHAR) -> TIMESTAMP WITH TIME ZONE",
            "make_timestamptz(col0 BIGINT) -> TIMESTAMP WITH TIME ZONE",
        ],
    ),
    ("to_timestamp", &["to_timestamp(col0 DOUBLE) -> TIMESTAMP WITH TIME ZONE"]),
    ("normalized_interval", &["normalized_interval(col0 INTERVAL) -> INTERVAL"]),
    (
        "timezone",
        &[
            "timezone(col0 DATE) -> BIGINT",
            "timezone(col0 INTERVAL) -> BIGINT",
            "timezone(col0 INTERVAL, col1 TIME WITH TIME ZONE) -> TIME WITH TIME ZONE",
            "timezone(col0 TIME) -> BIGINT",
            "timezone(col0 TIMESTAMP) -> BIGINT",
            "timezone(col0 TIME WITH TIME ZONE) -> BIGINT",
            "timezone(col0 TIME_NS) -> BIGINT",
            "timezone(col0 TIMESTAMP WITH TIME ZONE) -> BIGINT",
            "timezone(col0 VARCHAR, col1 TIMESTAMP) -> TIMESTAMP WITH TIME ZONE",
            "timezone(col0 VARCHAR, col1 TIMESTAMP WITH TIME ZONE) -> TIMESTAMP",
            "timezone(col0 VARCHAR, col1 TIME WITH TIME ZONE) -> TIME WITH TIME ZONE",
        ],
    ),
    (
        "date_diff",
        &[
            "date_diff(col0 VARCHAR, col1 DATE, col2 DATE) -> BIGINT",
            "date_diff(col0 VARCHAR, col1 TIME, col2 TIME) -> BIGINT",
            "date_diff(col0 VARCHAR, col1 TIMESTAMP, col2 TIMESTAMP) -> BIGINT",
            "date_diff(col0 VARCHAR, col1 TIMESTAMP WITH TIME ZONE, col2 TIMESTAMP WITH TIME ZONE) -> BIGINT",
            "date_diff(col0 VARCHAR, col1 TIMESTAMPTZ_NS, col2 TIMESTAMPTZ_NS) -> BIGINT",
        ],
    ),
    (
        "datediff",
        &[
            "datediff(col0 VARCHAR, col1 DATE, col2 DATE) -> BIGINT",
            "datediff(col0 VARCHAR, col1 TIME, col2 TIME) -> BIGINT",
            "datediff(col0 VARCHAR, col1 TIMESTAMP, col2 TIMESTAMP) -> BIGINT",
            "datediff(col0 VARCHAR, col1 TIMESTAMP WITH TIME ZONE, col2 TIMESTAMP WITH TIME ZONE) -> BIGINT",
            "datediff(col0 VARCHAR, col1 TIMESTAMPTZ_NS, col2 TIMESTAMPTZ_NS) -> BIGINT",
        ],
    ),
    (
        "date_sub",
        &[
            "date_sub(col0 VARCHAR, col1 DATE, col2 DATE) -> BIGINT",
            "date_sub(col0 VARCHAR, col1 TIME, col2 TIME) -> BIGINT",
            "date_sub(col0 VARCHAR, col1 TIMESTAMP, col2 TIMESTAMP) -> BIGINT",
            "date_sub(col0 VARCHAR, col1 TIMESTAMP WITH TIME ZONE, col2 TIMESTAMP WITH TIME ZONE) -> BIGINT",
        ],
    ),
    (
        "datesub",
        &[
            "datesub(col0 VARCHAR, col1 DATE, col2 DATE) -> BIGINT",
            "datesub(col0 VARCHAR, col1 TIME, col2 TIME) -> BIGINT",
            "datesub(col0 VARCHAR, col1 TIMESTAMP, col2 TIMESTAMP) -> BIGINT",
            "datesub(col0 VARCHAR, col1 TIMESTAMP WITH TIME ZONE, col2 TIMESTAMP WITH TIME ZONE) -> BIGINT",
        ],
    ),
    (
        "time_bucket",
        &[
            "time_bucket(col0 INTERVAL, col1 DATE) -> DATE",
            "time_bucket(col0 INTERVAL, col1 DATE, col2 DATE) -> DATE",
            "time_bucket(col0 INTERVAL, col1 DATE, col2 INTERVAL) -> DATE",
            "time_bucket(col0 INTERVAL, col1 TIME) -> TIME",
            "time_bucket(col0 INTERVAL, col1 TIME, col2 INTERVAL) -> TIME",
            "time_bucket(col0 INTERVAL, col1 TIME, col2 TIME) -> TIME",
            "time_bucket(col0 INTERVAL, col1 TIMESTAMP) -> TIMESTAMP",
            "time_bucket(col0 INTERVAL, col1 TIMESTAMP, col2 INTERVAL) -> TIMESTAMP",
            "time_bucket(col0 INTERVAL, col1 TIMESTAMP, col2 TIMESTAMP) -> TIMESTAMP",
            "time_bucket(col0 INTERVAL, col1 TIMESTAMP WITH TIME ZONE) -> TIMESTAMP WITH TIME ZONE",
            "time_bucket(col0 INTERVAL, col1 TIMESTAMP WITH TIME ZONE, col2 INTERVAL) -> TIMESTAMP WITH TIME ZONE",
            "time_bucket(col0 INTERVAL, col1 TIMESTAMP WITH TIME ZONE, col2 TIMESTAMP WITH TIME ZONE) -> TIMESTAMP WITH TIME ZONE",
            "time_bucket(col0 INTERVAL, col1 TIMESTAMP WITH TIME ZONE, col2 VARCHAR) -> TIMESTAMP WITH TIME ZONE",
        ],
    ),
    (
        "strptime",
        &[
            "strptime(\"text\" VARCHAR, format VARCHAR) -> TIMESTAMP",
            "strptime(\"text\" VARCHAR, format VARCHAR[]) -> TIMESTAMP",
        ],
    ),
    (
        "try_strptime",
        &[
            "try_strptime(\"text\" VARCHAR, format VARCHAR) -> TIMESTAMP",
            "try_strptime(\"text\" VARCHAR, format VARCHAR[]) -> TIMESTAMP",
        ],
    ),
    // What reads a name or a count off a date, word for word the pin's lists.
    (
        "strftime",
        &[
            "strftime(\"data\" DATE, format VARCHAR) -> VARCHAR",
            "strftime(format VARCHAR, \"data\" DATE) -> VARCHAR",
            "strftime(\"data\" TIMESTAMP, format VARCHAR) -> VARCHAR",
            "strftime(format VARCHAR, \"data\" TIMESTAMP) -> VARCHAR",
            "strftime(\"data\" TIMESTAMP_NS, format VARCHAR) -> VARCHAR",
            "strftime(format VARCHAR, \"data\" TIMESTAMP_NS) -> VARCHAR",
            "strftime(\"data\" TIMESTAMP WITH TIME ZONE, format VARCHAR) -> VARCHAR",
            "strftime(format VARCHAR, \"data\" TIMESTAMP WITH TIME ZONE) -> VARCHAR",
            "strftime(\"data\" TIMESTAMPTZ_NS, format VARCHAR) -> VARCHAR",
            "strftime(format VARCHAR, \"data\" TIMESTAMPTZ_NS) -> VARCHAR",
        ],
    ),
    (
        "dayname",
        &[
            "dayname(col0 DATE) -> VARCHAR",
            "dayname(col0 TIMESTAMP) -> VARCHAR",
            "dayname(col0 TIMESTAMP WITH TIME ZONE) -> VARCHAR",
        ],
    ),
    (
        "monthname",
        &[
            "monthname(col0 DATE) -> VARCHAR",
            "monthname(col0 TIMESTAMP) -> VARCHAR",
            "monthname(col0 TIMESTAMP WITH TIME ZONE) -> VARCHAR",
        ],
    ),
    (
        "last_day",
        &[
            "last_day(col0 DATE) -> DATE",
            "last_day(col0 TIMESTAMP) -> DATE",
            "last_day(col0 TIMESTAMP WITH TIME ZONE) -> DATE",
        ],
    ),
    (
        "nanosecond",
        &[
            "nanosecond(col0 DATE) -> BIGINT",
            "nanosecond(col0 TIMESTAMP) -> BIGINT",
            "nanosecond(col0 INTERVAL) -> BIGINT",
            "nanosecond(col0 TIME) -> BIGINT",
            "nanosecond(col0 TIME_NS) -> BIGINT",
            "nanosecond(col0 TIME WITH TIME ZONE) -> BIGINT",
            "nanosecond(col0 TIMESTAMP_NS) -> BIGINT",
            "nanosecond(col0 TIMESTAMPTZ_NS) -> BIGINT",
            "nanosecond(col0 TIMESTAMP WITH TIME ZONE) -> BIGINT",
        ],
    ),
    (
        "epoch_us",
        &[
            "epoch_us(col0 DATE) -> BIGINT",
            "epoch_us(col0 TIMESTAMP) -> BIGINT",
            "epoch_us(col0 INTERVAL) -> BIGINT",
            "epoch_us(col0 TIME) -> BIGINT",
            "epoch_us(col0 TIME_NS) -> BIGINT",
            "epoch_us(col0 TIME WITH TIME ZONE) -> BIGINT",
            "epoch_us(col0 TIMESTAMP WITH TIME ZONE) -> BIGINT",
        ],
    ),
    (
        "epoch_ns",
        &[
            "epoch_ns(col0 DATE) -> BIGINT",
            "epoch_ns(col0 TIMESTAMP) -> BIGINT",
            "epoch_ns(col0 INTERVAL) -> BIGINT",
            "epoch_ns(col0 TIME) -> BIGINT",
            "epoch_ns(col0 TIME_NS) -> BIGINT",
            "epoch_ns(col0 TIME WITH TIME ZONE) -> BIGINT",
            "epoch_ns(col0 TIMESTAMP WITH TIME ZONE) -> BIGINT",
            "epoch_ns(col0 TIMESTAMP_NS) -> BIGINT",
            "epoch_ns(col0 TIMESTAMPTZ_NS) -> BIGINT",
        ],
    ),
    (
        "epoch_ms",
        &[
            "epoch_ms(col0 DATE) -> BIGINT",
            "epoch_ms(col0 TIMESTAMP) -> BIGINT",
            "epoch_ms(col0 INTERVAL) -> BIGINT",
            "epoch_ms(col0 TIME) -> BIGINT",
            "epoch_ms(col0 TIME_NS) -> BIGINT",
            "epoch_ms(col0 TIME WITH TIME ZONE) -> BIGINT",
            "epoch_ms(col0 TIMESTAMP WITH TIME ZONE) -> BIGINT",
            "epoch_ms(col0 BIGINT) -> TIMESTAMP",
        ],
    ),
    // The math family, word for word the pin's lists.
    ("random", &["random() -> DOUBLE"]),
    ("setseed", &["setseed(col0 DOUBLE) -> \"NULL\""]),
    ("gen_random_uuid", &["gen_random_uuid() -> UUID"]),
    ("uuid", &["uuid() -> UUID"]),
    ("uuidv4", &["uuidv4() -> UUID"]),
    ("uuidv7", &["uuidv7() -> UUID"]),
    ("uuid_extract_version", &["uuid_extract_version(col0 UUID) -> UINTEGER"]),
    ("uuid_extract_timestamp", &["uuid_extract_timestamp(col0 UUID) -> TIMESTAMP WITH TIME ZONE"]),
    // The bitwise family, word for word the pin's lists.
    // The session context functions, which all print the same way because they all take nothing.
    // The four spelled as macros upstream are not here on purpose: the pin answers those with
    // "Macro current_user() does not support the supplied arguments" and a `Candidate macros:` block
    // under it, and brew has no macros to say that about, so a block naming candidate functions
    // would be a second thing wrong rather than the sentence with nothing under it.
    ("now", &["now() -> TIMESTAMP WITH TIME ZONE"]),
    ("get_current_timestamp", &["get_current_timestamp() -> TIMESTAMP WITH TIME ZONE"]),
    ("transaction_timestamp", &["transaction_timestamp() -> TIMESTAMP WITH TIME ZONE"]),
    ("current_localtimestamp", &["current_localtimestamp() -> TIMESTAMP"]),
    ("get_current_time", &["get_current_time() -> TIME WITH TIME ZONE"]),
    ("current_localtime", &["current_localtime() -> TIME"]),
    ("current_date", &["current_date() -> DATE"]),
    ("today", &["today() -> DATE"]),
    ("current_schema", &["current_schema() -> VARCHAR"]),
    ("current_database", &["current_database() -> VARCHAR"]),
    ("current_query", &["current_query() -> VARCHAR"]),
    ("txid_current", &["txid_current() -> UBIGINT"]),
    ("version", &["\"version\"() -> VARCHAR"]),
    ("sleep_ms", &["sleep_ms(col0 BIGINT) -> \"NULL\""]),
    ("lower", &["lower(col0 VARCHAR) -> VARCHAR"]),
    ("error", &["\"error\"(col0 VARCHAR) -> \"NULL\""]),
    ("upper", &["upper(col0 VARCHAR) -> VARCHAR"]),
    ("strlen", &["strlen(col0 VARCHAR) -> BIGINT"]),
    ("chr", &["chr(col0 INTEGER) -> VARCHAR"]),
    ("left", &["\"left\"(col0 VARCHAR, col1 BIGINT) -> VARCHAR"]),
    ("right", &["\"right\"(col0 VARCHAR, col1 BIGINT) -> VARCHAR"]),
    ("replace", &["\"replace\"(col0 VARCHAR, col1 VARCHAR, col2 VARCHAR) -> VARCHAR"]),
    // The one overload upstream prints with a repeated parameter in it, which is how it writes a
    // variadic. Reachable with no arguments at all, since the grammar has nothing to say about the
    // count of an ordinary call.
    ("concat", &["concat(col0 ANY, [ANY...]) -> ANY"]),
    (
        "substring",
        &[
            "\"substring\"(col0 VARCHAR, col1 BIGINT, col2 BIGINT) -> VARCHAR",
            "\"substring\"(col0 VARCHAR, col1 BIGINT) -> VARCHAR",
        ],
    ),
    (
        "substr",
        &[
            "substr(col0 VARCHAR, col1 BIGINT, col2 BIGINT) -> VARCHAR",
            "substr(col0 VARCHAR, col1 BIGINT) -> VARCHAR",
        ],
    ),
    (
        "overlay",
        &[
            "\"overlay\"(col0 VARCHAR, col1 VARCHAR, col2 BIGINT) -> VARCHAR",
            "\"overlay\"(col0 VARCHAR, col1 VARCHAR, col2 BIGINT, col3 BIGINT) -> VARCHAR",
        ],
    ),
    ("position", &["\"position\"(col0 VARCHAR, col1 VARCHAR) -> BIGINT"]),
    ("strpos", &["strpos(col0 VARCHAR, col1 VARCHAR) -> BIGINT"]),
    ("starts_with", &["starts_with(col0 VARCHAR, col1 VARCHAR) -> BOOLEAN"]),
    ("prefix", &["prefix(col0 VARCHAR, col1 VARCHAR) -> BOOLEAN"]),
    ("^@", &["\"^@\"(col0 VARCHAR, col1 VARCHAR) -> BOOLEAN"]),
    ("ends_with", &["ends_with(col0 VARCHAR, col1 VARCHAR) -> BOOLEAN"]),
    ("suffix", &["suffix(col0 VARCHAR, col1 VARCHAR) -> BOOLEAN"]),
    ("levenshtein", &["levenshtein(col0 VARCHAR, col1 VARCHAR) -> BIGINT"]),
    ("editdist3", &["editdist3(col0 VARCHAR, col1 VARCHAR) -> BIGINT"]),
    ("damerau_levenshtein", &["damerau_levenshtein(col0 VARCHAR, col1 VARCHAR) -> BIGINT"]),
    ("mismatches", &["mismatches(col0 VARCHAR, col1 VARCHAR) -> BIGINT"]),
    ("hamming", &["hamming(col0 VARCHAR, col1 VARCHAR) -> BIGINT"]),
    ("jaccard", &["jaccard(col0 VARCHAR, col1 VARCHAR) -> DOUBLE"]),
    (
        "regexp_extract_all",
        &[
            "regexp_extract_all(string VARCHAR, regex VARCHAR) -> VARCHAR[]",
            "regexp_extract_all(string VARCHAR, regex VARCHAR, \"group\" INTEGER) -> VARCHAR[]",
            "regexp_extract_all(string VARCHAR, regex VARCHAR, \"group\" INTEGER, \"options\" VARCHAR) -> VARCHAR[]",
            "regexp_extract_all(string VARCHAR, regex VARCHAR, name_list VARCHAR[]) -> VARCHAR[]",
            "regexp_extract_all(string VARCHAR, regex VARCHAR, name_list VARCHAR[], \"options\" VARCHAR) -> VARCHAR[]",
        ],
    ),
    (
        "jaro_similarity",
        &[
            "jaro_similarity(col0 VARCHAR, col1 VARCHAR) -> DOUBLE",
            "jaro_similarity(col0 VARCHAR, col1 VARCHAR, col2 DOUBLE) -> DOUBLE",
        ],
    ),
    (
        "jaro_winkler_similarity",
        &[
            "jaro_winkler_similarity(col0 VARCHAR, col1 VARCHAR) -> DOUBLE",
            "jaro_winkler_similarity(col0 VARCHAR, col1 VARCHAR, col2 DOUBLE) -> DOUBLE",
        ],
    ),
    ("instr", &["instr(col0 VARCHAR, col1 VARCHAR) -> BIGINT"]),
    (
        "trim",
        &["\"trim\"(col0 VARCHAR) -> VARCHAR", "\"trim\"(col0 VARCHAR, col1 VARCHAR) -> VARCHAR"],
    ),
    ("ltrim", &["ltrim(col0 VARCHAR) -> VARCHAR", "ltrim(col0 VARCHAR, col1 VARCHAR) -> VARCHAR"]),
    ("rtrim", &["rtrim(col0 VARCHAR) -> VARCHAR", "rtrim(col0 VARCHAR, col1 VARCHAR) -> VARCHAR"]),
    (
        "parse_path",
        &[
            "parse_path(col0 VARCHAR) -> VARCHAR[]",
            "parse_path(col0 VARCHAR, col1 VARCHAR) -> VARCHAR[]",
        ],
    ),
    (
        "parse_dirname",
        &[
            "parse_dirname(col0 VARCHAR) -> VARCHAR",
            "parse_dirname(col0 VARCHAR, col1 VARCHAR) -> VARCHAR",
        ],
    ),
    (
        "parse_dirpath",
        &[
            "parse_dirpath(col0 VARCHAR) -> VARCHAR",
            "parse_dirpath(col0 VARCHAR, col1 VARCHAR) -> VARCHAR",
        ],
    ),
    (
        "parse_filename",
        &[
            "parse_filename(col0 VARCHAR) -> VARCHAR",
            "parse_filename(col0 VARCHAR, col1 VARCHAR) -> VARCHAR",
            "parse_filename(col0 VARCHAR, col1 BOOLEAN) -> VARCHAR",
            "parse_filename(col0 VARCHAR, col1 BOOLEAN, col2 VARCHAR) -> VARCHAR",
        ],
    ),
    ("path_join", &["path_join(col0 VARCHAR, [VARCHAR...]) -> VARCHAR"]),
    ("length_grapheme", &["length_grapheme(col0 VARCHAR) -> BIGINT"]),
    ("left_grapheme", &["left_grapheme(col0 VARCHAR, col1 BIGINT) -> VARCHAR"]),
    ("right_grapheme", &["right_grapheme(col0 VARCHAR, col1 BIGINT) -> VARCHAR"]),
    (
        "substring_grapheme",
        &[
            "substring_grapheme(col0 VARCHAR, col1 BIGINT, col2 BIGINT) -> VARCHAR",
            "substring_grapheme(col0 VARCHAR, col1 BIGINT) -> VARCHAR",
        ],
    ),
    ("reverse", &["reverse(col0 VARCHAR) -> VARCHAR"]),
    ("regexp_escape", &["regexp_escape(col0 VARCHAR) -> VARCHAR"]),
    ("nfc_normalize", &["nfc_normalize(col0 VARCHAR) -> VARCHAR"]),
    ("strip_accents", &["strip_accents(col0 VARCHAR) -> VARCHAR"]),
    ("format", &["format(col0 VARCHAR, [ANY...]) -> VARCHAR"]),
    ("concat_ws", &["concat_ws(col0 VARCHAR, col1 ANY, [ANY...]) -> VARCHAR"]),
    ("lpad", &["lpad(col0 VARCHAR, col1 INTEGER, col2 VARCHAR) -> VARCHAR"]),
    ("rpad", &["rpad(col0 VARCHAR, col1 INTEGER, col2 VARCHAR) -> VARCHAR"]),
    ("ascii", &["ascii(col0 VARCHAR) -> INTEGER"]),
    ("unicode", &["unicode(col0 VARCHAR) -> INTEGER"]),
    ("ord", &["ord(col0 VARCHAR) -> INTEGER"]),
    ("translate", &["translate(col0 VARCHAR, col1 VARCHAR, col2 VARCHAR) -> VARCHAR"]),
    ("url_encode", &["url_encode(col0 VARCHAR) -> VARCHAR"]),
    ("url_decode", &["url_decode(col0 VARCHAR) -> VARCHAR"]),
    (
        "bar",
        &[
            "bar(col0 DOUBLE, col1 DOUBLE, col2 DOUBLE, col3 DOUBLE) -> VARCHAR",
            "bar(col0 DOUBLE, col1 DOUBLE, col2 DOUBLE) -> VARCHAR",
        ],
    ),
    ("printf", &["printf(col0 VARCHAR, [ANY...]) -> VARCHAR"]),
    ("format_bytes", &["format_bytes(col0 BIGINT) -> VARCHAR"]),
    ("formatReadableSize", &["formatReadableSize(col0 BIGINT) -> VARCHAR"]),
    ("formatReadableDecimalSize", &["formatReadableDecimalSize(col0 BIGINT) -> VARCHAR"]),
    ("parse_formatted_bytes", &["parse_formatted_bytes(col0 VARCHAR) -> UBIGINT"]),
    ("~~", &["\"~~\"(col0 VARCHAR, col1 VARCHAR) -> BOOLEAN"]),
    ("!~~", &["\"!~~\"(col0 VARCHAR, col1 VARCHAR) -> BOOLEAN"]),
    ("~~*", &["\"~~*\"(col0 VARCHAR, col1 VARCHAR) -> BOOLEAN"]),
    ("!~~*", &["\"!~~*\"(col0 VARCHAR, col1 VARCHAR) -> BOOLEAN"]),
    (
        "regexp_replace",
        &[
            "regexp_replace(string VARCHAR, regex VARCHAR, replacement VARCHAR) -> VARCHAR",
            "regexp_replace(string VARCHAR, regex VARCHAR, replacement VARCHAR, \"options\" VARCHAR) -> VARCHAR",
        ],
    ),
    (
        "regexp_matches",
        &[
            "regexp_matches(string VARCHAR, regex VARCHAR) -> BOOLEAN",
            "regexp_matches(string VARCHAR, regex VARCHAR, \"options\" VARCHAR) -> BOOLEAN",
        ],
    ),
    (
        "regexp_full_match",
        &[
            "regexp_full_match(string VARCHAR, regex VARCHAR) -> BOOLEAN",
            "regexp_full_match(string VARCHAR, regex VARCHAR, \"options\" VARCHAR) -> BOOLEAN",
        ],
    ),
    // The splits list their arguments as `col0` here, though `duckdb_functions()` names them.
    ("string_split", &["string_split(col0 VARCHAR, col1 VARCHAR) -> VARCHAR[]"]),
    ("str_split", &["str_split(col0 VARCHAR, col1 VARCHAR) -> VARCHAR[]"]),
    ("string_to_array", &["string_to_array(col0 VARCHAR, col1 VARCHAR) -> VARCHAR[]"]),
    ("split", &["split(col0 VARCHAR, col1 VARCHAR) -> VARCHAR[]"]),
    (
        "string_split_regex",
        &[
            "string_split_regex(col0 VARCHAR, col1 VARCHAR) -> VARCHAR[]",
            "string_split_regex(col0 VARCHAR, col1 VARCHAR, col2 VARCHAR) -> VARCHAR[]",
        ],
    ),
    (
        "str_split_regex",
        &[
            "str_split_regex(col0 VARCHAR, col1 VARCHAR) -> VARCHAR[]",
            "str_split_regex(col0 VARCHAR, col1 VARCHAR, col2 VARCHAR) -> VARCHAR[]",
        ],
    ),
    (
        "regexp_split_to_array",
        &[
            "regexp_split_to_array(col0 VARCHAR, col1 VARCHAR) -> VARCHAR[]",
            "regexp_split_to_array(col0 VARCHAR, col1 VARCHAR, col2 VARCHAR) -> VARCHAR[]",
        ],
    ),
    // Both overloads of each interval constructor, including the BIGINT one this engine does not
    // have a row for, because the list is what DuckDB accepts and somebody reading it is being told
    // what to write rather than what is built here.
    ("to_years", &["to_years(col0 INTEGER) -> INTERVAL", "to_years(col0 BIGINT) -> INTERVAL"]),
    ("to_months", &["to_months(col0 INTEGER) -> INTERVAL", "to_months(col0 BIGINT) -> INTERVAL"]),
    (
        "to_quarters",
        &["to_quarters(col0 INTEGER) -> INTERVAL", "to_quarters(col0 BIGINT) -> INTERVAL"],
    ),
    (
        "to_decades",
        &["to_decades(col0 INTEGER) -> INTERVAL", "to_decades(col0 BIGINT) -> INTERVAL"],
    ),
    (
        "to_centuries",
        &["to_centuries(col0 INTEGER) -> INTERVAL", "to_centuries(col0 BIGINT) -> INTERVAL"],
    ),
    (
        "to_millennia",
        &["to_millennia(col0 INTEGER) -> INTERVAL", "to_millennia(col0 BIGINT) -> INTERVAL"],
    ),
    ("to_days", &["to_days(col0 INTEGER) -> INTERVAL", "to_days(col0 BIGINT) -> INTERVAL"]),
    ("to_weeks", &["to_weeks(col0 INTEGER) -> INTERVAL", "to_weeks(col0 BIGINT) -> INTERVAL"]),
    // The five that have one overload each, which is why they are not in the pattern above. The
    // three that land in microseconds are declared over a BIGINT and never over an INTEGER, since
    // an hour of INTEGER hours does not fit the field anyway.
    ("to_hours", &["to_hours(col0 BIGINT) -> INTERVAL"]),
    ("to_minutes", &["to_minutes(col0 BIGINT) -> INTERVAL"]),
    ("to_microseconds", &["to_microseconds(col0 BIGINT) -> INTERVAL"]),
    ("to_seconds", &["to_seconds(col0 DOUBLE) -> INTERVAL"]),
    ("to_milliseconds", &["to_milliseconds(col0 DOUBLE) -> INTERVAL"]),
    ("current_setting", &["current_setting(setting_name VARCHAR) -> ANY"]),
    ("getvariable", &["getvariable(variable_name VARCHAR) -> ANY"]),
    ("in_search_path", &["in_search_path(col0 VARCHAR, col1 VARCHAR) -> BOOLEAN"]),
    ("getenv", &["getenv(col0 VARCHAR) -> VARCHAR"]),
    ("nextval", &["nextval(sequence_name VARCHAR) -> BIGINT"]),
    ("currval", &["currval(sequence_name VARCHAR) -> BIGINT"]),
    (
        "setval",
        &[
            "setval(sequence_name VARCHAR, new_value BIGINT) -> BIGINT",
            "setval(sequence_name VARCHAR, new_value BIGINT, is_called BOOLEAN) -> BIGINT",
        ],
    ),
    (
        "repeat",
        &[
            "repeat(col0 VARCHAR, col1 BIGINT) -> VARCHAR",
            "repeat(col0 BLOB, col1 BIGINT) -> BLOB",
            "repeat(col0 T[], col1 BIGINT) -> T[]",
        ],
    ),
];

pub const ALIASES: &[(&str, &str)] = &[
    ("pg_size_pretty", "format_bytes"),
    ("datepart", "date_part"),
    ("datetrunc", "date_trunc"),
    ("lcase", "lower"),
    ("ucase", "upper"),
];

pub const JSONED: &[(&str, &[&str])] = &[
    ("json_valid", &["json_valid(col0 VARCHAR) -> BOOLEAN", "json_valid(col0 JSON) -> BOOLEAN"]),
    (
        "json_type",
        &[
            "json_type(col0 VARCHAR) -> VARCHAR",
            "json_type(col0 VARCHAR, col1 VARCHAR) -> VARCHAR",
            "json_type(col0 VARCHAR, col1 VARCHAR[]) -> VARCHAR[]",
            "json_type(col0 JSON) -> VARCHAR",
            "json_type(col0 JSON, col1 VARCHAR) -> VARCHAR",
            "json_type(col0 JSON, col1 VARCHAR[]) -> VARCHAR[]",
        ],
    ),
    (
        "json_array_length",
        &[
            "json_array_length(col0 VARCHAR) -> UBIGINT",
            "json_array_length(\"json\" VARCHAR, path VARCHAR) -> UBIGINT",
            "json_array_length(\"json\" VARCHAR, path VARCHAR[]) -> UBIGINT[]",
            "json_array_length(col0 JSON) -> UBIGINT",
            "json_array_length(\"json\" JSON, path VARCHAR) -> UBIGINT",
            "json_array_length(\"json\" JSON, path VARCHAR[]) -> UBIGINT[]",
        ],
    ),
    (
        "json_keys",
        &[
            "json_keys(col0 VARCHAR) -> VARCHAR[]",
            "json_keys(\"json\" VARCHAR, path VARCHAR) -> VARCHAR[]",
            "json_keys(\"json\" VARCHAR, path VARCHAR[]) -> VARCHAR[][]",
            "json_keys(col0 JSON) -> VARCHAR[]",
            "json_keys(\"json\" JSON, path VARCHAR) -> VARCHAR[]",
            "json_keys(\"json\" JSON, path VARCHAR[]) -> VARCHAR[][]",
        ],
    ),
    (
        "json_extract",
        &[
            "json_extract(col0 VARCHAR, col1 BIGINT) -> JSON",
            "json_extract(col0 VARCHAR, col1 VARCHAR) -> JSON",
            "json_extract(col0 VARCHAR, col1 VARCHAR[]) -> JSON[]",
            "json_extract(col0 JSON, col1 BIGINT) -> JSON",
            "json_extract(col0 JSON, col1 VARCHAR) -> JSON",
            "json_extract(col0 JSON, col1 VARCHAR[]) -> JSON[]",
        ],
    ),
    (
        "json_extract_path",
        &[
            "json_extract_path(col0 VARCHAR, col1 BIGINT) -> JSON",
            "json_extract_path(col0 VARCHAR, col1 VARCHAR) -> JSON",
            "json_extract_path(col0 VARCHAR, col1 VARCHAR[]) -> JSON[]",
            "json_extract_path(col0 JSON, col1 BIGINT) -> JSON",
            "json_extract_path(col0 JSON, col1 VARCHAR) -> JSON",
            "json_extract_path(col0 JSON, col1 VARCHAR[]) -> JSON[]",
        ],
    ),
    (
        "json_extract_string",
        &[
            "json_extract_string(col0 VARCHAR, col1 BIGINT) -> VARCHAR",
            "json_extract_string(col0 VARCHAR, col1 VARCHAR) -> VARCHAR",
            "json_extract_string(col0 VARCHAR, col1 VARCHAR[]) -> VARCHAR[]",
            "json_extract_string(col0 JSON, col1 BIGINT) -> VARCHAR",
            "json_extract_string(col0 JSON, col1 VARCHAR) -> VARCHAR",
            "json_extract_string(col0 JSON, col1 VARCHAR[]) -> VARCHAR[]",
        ],
    ),
    (
        "json_extract_path_text",
        &[
            "json_extract_path_text(col0 VARCHAR, col1 BIGINT) -> VARCHAR",
            "json_extract_path_text(col0 VARCHAR, col1 VARCHAR) -> VARCHAR",
            "json_extract_path_text(col0 VARCHAR, col1 VARCHAR[]) -> VARCHAR[]",
            "json_extract_path_text(col0 JSON, col1 BIGINT) -> VARCHAR",
            "json_extract_path_text(col0 JSON, col1 VARCHAR) -> VARCHAR",
            "json_extract_path_text(col0 JSON, col1 VARCHAR[]) -> VARCHAR[]",
        ],
    ),
    (
        "->>",
        &[
            "\"->>\"(col0 VARCHAR, col1 BIGINT) -> VARCHAR",
            "\"->>\"(col0 VARCHAR, col1 VARCHAR) -> VARCHAR",
            "\"->>\"(col0 VARCHAR, col1 VARCHAR[]) -> VARCHAR[]",
            "\"->>\"(col0 JSON, col1 BIGINT) -> VARCHAR",
            "\"->>\"(col0 JSON, col1 VARCHAR) -> VARCHAR",
            "\"->>\"(col0 JSON, col1 VARCHAR[]) -> VARCHAR[]",
        ],
    ),
    (
        "json_value",
        &[
            "json_value(col0 VARCHAR, col1 BIGINT) -> VARCHAR",
            "json_value(col0 VARCHAR, col1 VARCHAR) -> VARCHAR",
            "json_value(col0 VARCHAR, col1 VARCHAR[]) -> VARCHAR[]",
            "json_value(col0 JSON, col1 BIGINT) -> VARCHAR",
            "json_value(col0 JSON, col1 VARCHAR) -> VARCHAR",
            "json_value(col0 JSON, col1 VARCHAR[]) -> VARCHAR[]",
        ],
    ),
    (
        "json_exists",
        &[
            "json_exists(col0 VARCHAR, col1 VARCHAR) -> BOOLEAN",
            "json_exists(col0 VARCHAR, col1 VARCHAR[]) -> BOOLEAN[]",
            "json_exists(col0 JSON, col1 VARCHAR) -> BOOLEAN",
            "json_exists(col0 JSON, col1 VARCHAR[]) -> BOOLEAN[]",
        ],
    ),
    ("to_json", &["to_json([ANY...]) -> JSON"]),
    ("json_quote", &["json_quote([ANY...]) -> JSON"]),
    ("array_to_json", &["array_to_json([ANY...]) -> JSON"]),
    ("row_to_json", &["row_to_json([ANY...]) -> JSON"]),
    ("json_array", &["json_array([ANY...]) -> JSON"]),
    ("json_object", &["json_object([ANY...]) -> JSON"]),
    ("json_merge_patch", &["json_merge_patch(col0 JSON, col1 JSON, [JSON...]) -> JSON"]),
    ("json_deep_merge", &["json_deep_merge(col0 JSON, col1 JSON, [JSON...]) -> JSON"]),
    ("json_merge_patch_diff", &["json_merge_patch_diff(col0 JSON, col1 JSON) -> JSON"]),
    ("json_set", &["json_set(col0 JSON, col1 VARCHAR, col2 JSON) -> JSON"]),
    ("json_insert", &["json_insert(col0 JSON, col1 VARCHAR, col2 JSON) -> JSON"]),
    ("json_replace", &["json_replace(col0 JSON, col1 VARCHAR, col2 JSON) -> JSON"]),
    ("json_remove", &["json_remove(col0 JSON, col1 VARCHAR) -> JSON"]),
    ("json_pretty", &["json_pretty(col0 JSON) -> VARCHAR"]),
    ("json_normalize", &["json_normalize(col0 JSON) -> VARCHAR"]),
    ("json_strip_nulls", &["json_strip_nulls(col0 JSON) -> JSON"]),
    (
        "json_contains",
        &[
            "json_contains(col0 VARCHAR, col1 VARCHAR) -> BOOLEAN",
            "json_contains(col0 VARCHAR, col1 JSON) -> BOOLEAN",
            "json_contains(col0 JSON, col1 VARCHAR) -> BOOLEAN",
            "json_contains(col0 JSON, col1 JSON) -> BOOLEAN",
        ],
    ),
    (
        "json_structure",
        &["json_structure(col0 VARCHAR) -> JSON", "json_structure(col0 JSON) -> JSON"],
    ),
    (
        "json_transform",
        &[
            "json_transform(\"json\" VARCHAR, structure VARCHAR) -> ANY",
            "json_transform(\"json\" JSON, structure VARCHAR) -> ANY",
        ],
    ),
    (
        "from_json",
        &[
            "from_json(\"json\" VARCHAR, structure VARCHAR) -> ANY",
            "from_json(\"json\" JSON, structure VARCHAR) -> ANY",
        ],
    ),
    (
        "json_transform_strict",
        &[
            "json_transform_strict(col0 VARCHAR, col1 VARCHAR) -> ANY",
            "json_transform_strict(col0 JSON, col1 VARCHAR) -> ANY",
        ],
    ),
    (
        "from_json_strict",
        &[
            "from_json_strict(col0 VARCHAR, col1 VARCHAR) -> ANY",
            "from_json_strict(col0 JSON, col1 VARCHAR) -> ANY",
        ],
    ),
];

pub const JSON_NAMES: &[&str] = &[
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
    "to_json",
    "json_quote",
    "array_to_json",
    "row_to_json",
    "json_array",
    "json_object",
    "json_merge_patch",
    "json_deep_merge",
    "json_merge_patch_diff",
    "json_set",
    "json_insert",
    "json_replace",
    "json_remove",
    "json_pretty",
    "json_normalize",
    "json_strip_nulls",
    "json_contains",
    "json_structure",
    "json_transform",
    "json_transform_strict",
    "from_json",
    "from_json_strict",
];

pub const READ_OFF: &[&str] = &[
    "dayname",
    "monthname",
    "last_day",
    "nanosecond",
    "epoch_us",
    "epoch_ns",
    "strftime",
    "strptime",
    "try_strptime",
    "time_bucket",
    "date_diff",
    "datediff",
    "date_sub",
    "datesub",
    "make_time",
    "make_timestamp",
    "make_timestamp_ns",
    "make_timestamp_ms",
    "make_timestamptz",
    "to_timestamp",
    "normalized_interval",
    "timezone",
];

pub fn temporal(name: &str, arguments: &[LogicalType]) -> Option<(Vec<LogicalType>, LogicalType)> {
    use LogicalType::{
        BigInt, Date, Double, HugeInt, Integer, Interval, Null, SmallInt, Time, TimeNs, TimeTz,
        Timestamp, TimestampMs, TimestampNs, TimestampS, TimestampTz, TimestampTzNs, TinyInt,
        UBigInt, UHugeInt, USmallInt, UTinyInt,
    };
    // The second, millisecond and nanosecond timestamps have no arithmetic of their own. Upstream
    // casts each of them to a plain timestamp and answers as it would for one, so `NS + INTERVAL`
    // is a `TIMESTAMP` and `NS - NS` is an interval.
    let precise = |ty: &LogicalType| matches!(ty, TimestampS | TimestampMs | TimestampNs);
    if matches!(
        (name, arguments),
        ("nanosecond" | "epoch_ns", [TimestampNs | TimeNs | TimestampTzNs])
    ) {
        return Some((arguments.to_vec(), BigInt));
    }
    // The nanoseconds are what `%n` writes, so this one keeps them too.
    match (name, arguments) {
        ("strftime", [TimestampNs, LogicalType::Varchar | Null]) => {
            return Some((vec![TimestampNs, LogicalType::Varchar], LogicalType::Varchar));
        }
        ("strftime", [LogicalType::Varchar, TimestampNs]) => {
            return Some((arguments.to_vec(), LogicalType::Varchar));
        }
        _ => {}
    }
    if arguments.iter().any(precise) {
        let plain: Vec<LogicalType> =
            arguments.iter().map(|ty| if precise(ty) { Timestamp } else { ty.clone() }).collect();
        return temporal(name, &plain);
    }
    let kept = |returns| Some((arguments.to_vec(), returns));
    // A null literal has no type yet, so it counts as the number and the cast to a double is what
    // turns the whole call into a null.
    let number = |ty: &LogicalType| ty.is_numeric() || *ty == Null;
    let counted = |ty: &LogicalType| ty.is_integer() && !matches!(ty, HugeInt | UHugeInt | UBigInt);
    // The days a date moves by are an `INTEGER`, so this is the set of types that widen into one.
    let days =
        |ty: &LogicalType| matches!(ty, TinyInt | SmallInt | Integer | UTinyInt | USmallInt | Null);
    match (name, arguments) {
        ("-", [Interval]) => kept(Interval),
        // The pin truncates a date as the timestamp at its midnight, so the answer is a timestamp
        // whatever the part, and `date_trunc('month', DATE '2020-05-07')` is 2020-05-01 00:00:00.
        ("date_trunc", [_, Date]) => Some((vec![LogicalType::Varchar, Date], Timestamp)),
        // A list of parts answers a struct with a field for each, and which fields those are is
        // only known once the list is, so the struct here is empty and `narrowed_part` in
        // `brew-bind` fills it in from the constant.
        (
            "date_part",
            [
                LogicalType::List(element),
                Date | Timestamp | TimestampTz | Time | TimeTz | TimeNs | Interval,
            ],
        ) if matches!(**element, LogicalType::Varchar | Null) => Some((
            vec![LogicalType::List(Box::new(LogicalType::Varchar)), arguments[1].clone()],
            LogicalType::Struct(Vec::new()),
        )),
        ("strftime", [Date | Timestamp | TimestampTz, LogicalType::Varchar | Null]) => {
            Some((vec![arguments[0].clone(), LogicalType::Varchar], LogicalType::Varchar))
        }
        ("strftime", [LogicalType::Varchar, Date | Timestamp | TimestampTz]) => {
            kept(LogicalType::Varchar)
        }
        ("strftime", [Null, LogicalType::Varchar | Null]) => {
            Some((vec![Date, LogicalType::Varchar], LogicalType::Varchar))
        }
        // A string literal is read as the width, which is the one place upstream has only an interval.
        (
            "time_bucket",
            [Interval | LogicalType::Varchar, Date | Timestamp | TimestampTz | Time],
        ) => Some((vec![Interval, arguments[1].clone()], arguments[1].clone())),
        (
            "time_bucket",
            [Interval | LogicalType::Varchar, Date | Timestamp | TimestampTz | Time, Interval],
        ) => Some((vec![Interval, arguments[1].clone(), Interval], arguments[1].clone())),
        // The third argument names the zone the buckets are cut in.
        (
            "time_bucket",
            [Interval | LogicalType::Varchar, TimestampTz, LogicalType::Varchar | Null],
        ) => Some((vec![Interval, TimestampTz, LogicalType::Varchar], TimestampTz)),
        ("time_bucket", [Interval | LogicalType::Varchar, when, origin]) if when == origin => {
            Some((vec![Interval, when.clone(), when.clone()], when.clone()))
        }
        // An instant gives the wall clock it shows in the zone, and anything else is read as a wall
        // clock in the zone and gives the instant it names there.
        // A null moment is taken as a `TIME WITH TIME ZONE`, which is the pin's pick of the three.
        ("timezone", [LogicalType::Varchar | Null, Null]) => {
            Some((vec![LogicalType::Varchar, TimeTz], TimeTz))
        }
        // A zoned time is read at the zone's offset now, or at the offset an interval gives.
        ("timezone", [LogicalType::Varchar | Null, TimeTz]) => {
            Some((vec![LogicalType::Varchar, TimeTz], TimeTz))
        }
        ("timezone", [Interval, TimeTz | Null]) => Some((vec![Interval, TimeTz], TimeTz)),
        ("timezone", [LogicalType::Varchar | Null, TimestampTz]) => {
            Some((vec![LogicalType::Varchar, TimestampTz], Timestamp))
        }
        (
            "timezone",
            [
                LogicalType::Varchar | Null,
                Date | Timestamp | TimestampS | TimestampMs | TimestampNs,
            ],
        ) => Some((vec![LogicalType::Varchar, Timestamp], TimestampTz)),
        // A struct of a year, a month and a day, which are matched by name in any order and any
        // case, the way the pin casts one struct to another.
        ("make_date", [LogicalType::Struct(fields)])
            if fields.len() == 3
                && ["year", "month", "day"].iter().all(|wanted| {
                    fields.iter().any(|field| field.name.eq_ignore_ascii_case(wanted))
                })
                && fields.iter().all(|field| counted(&field.ty) || field.ty == Null) =>
        {
            let fields =
                fields.iter().map(|field| Field::new(field.name.clone(), BigInt)).collect();
            Some((vec![LogicalType::Struct(fields)], Date))
        }
        // The fields are whole numbers and the seconds are a double.
        ("make_time", [hour, minute, seconds])
            if [hour, minute].into_iter().all(|ty| counted(ty) || *ty == Null)
                && number(seconds) =>
        {
            Some((vec![BigInt, BigInt, Double], Time))
        }
        ("make_timestamp", [count]) if counted(count) || *count == Null => {
            Some((vec![BigInt], Timestamp))
        }
        ("make_timestamp_ns", [count]) if counted(count) || *count == Null => {
            Some((vec![BigInt], TimestampNs))
        }
        ("make_timestamp_ms", [count]) if counted(count) || *count == Null => {
            Some((vec![BigInt], Timestamp))
        }
        ("make_timestamptz", [count]) if counted(count) || *count == Null => {
            Some((vec![BigInt], TimestampTz))
        }
        ("make_timestamptz", [fields @ .., seconds, zone])
            if fields.len() == 5
                && fields.iter().all(|ty| counted(ty) || *ty == Null)
                && number(seconds)
                && matches!(zone, LogicalType::Varchar | Null) =>
        {
            Some((
                vec![BigInt, BigInt, BigInt, BigInt, BigInt, Double, LogicalType::Varchar],
                TimestampTz,
            ))
        }
        ("to_timestamp", [seconds]) if number(seconds) => Some((vec![Double], TimestampTz)),
        ("normalized_interval", [Interval | Null]) => Some((vec![Interval], Interval)),
        ("make_timestamp" | "make_timestamptz", [fields @ .., seconds])
            if fields.len() == 5
                && fields.iter().all(|ty| counted(ty) || *ty == Null)
                && number(seconds) =>
        {
            let returns = if name == "make_timestamp" { Timestamp } else { TimestampTz };
            Some((vec![BigInt, BigInt, BigInt, BigInt, BigInt, Double], returns))
        }
        // Two moments of one kind, where a null or a string takes the type of the other and a date
        // against a timestamp is counted as two timestamps. Two nulls are ambiguous upstream.
        (
            "date_diff" | "datediff" | "date_sub" | "datesub",
            [LogicalType::Varchar | Null, start, end],
        ) => {
            let moment = match (start, end) {
                (Date | Timestamp | TimestampTz | Time, Null | LogicalType::Varchar) => {
                    start.clone()
                }
                (Null | LogicalType::Varchar, Date | Timestamp | TimestampTz | Time) => end.clone(),
                (Date, Timestamp) | (Timestamp, Date) => Timestamp,
                (Date, Date)
                | (Timestamp, Timestamp)
                | (TimestampTz, TimestampTz)
                | (Time, Time) => start.clone(),
                _ => return None,
            };
            Some((vec![LogicalType::Varchar, moment.clone(), moment], BigInt))
        }
        // A date against a timestamp is bucketed as two timestamps.
        ("time_bucket", [Interval | LogicalType::Varchar, Date, Timestamp])
        | ("time_bucket", [Interval | LogicalType::Varchar, Timestamp, Date]) => {
            Some((vec![Interval, Timestamp, Timestamp], Timestamp))
        }
        // The type a format reads into is settled by the binder once it has the format, since `%n`
        // and `%z` make it a nanosecond timestamp or one with a time zone.
        (
            "strptime" | "try_strptime",
            [LogicalType::Varchar | Null, LogicalType::Varchar | Null],
        ) => Some((vec![LogicalType::Varchar, LogicalType::Varchar], Timestamp)),
        (
            "strptime" | "try_strptime",
            [LogicalType::Varchar | Null, LogicalType::List(element)],
        ) if matches!(**element, LogicalType::Varchar | Null) => {
            Some((vec![LogicalType::Varchar, arguments[1].clone()], Timestamp))
        }
        ("dayname" | "monthname", [Date | Timestamp | TimestampTz]) => kept(LogicalType::Varchar),
        ("last_day", [Date | Timestamp | TimestampTz]) => kept(Date),
        // A null costs less to make a date than a timestamp, so the pin reads it through the date
        // overload.
        ("dayname" | "monthname", [Null]) => Some((vec![Date], LogicalType::Varchar)),
        ("last_day", [Null]) => Some((vec![Date], Date)),
        ("nanosecond" | "epoch_ns", [TimestampNs | TimeNs | TimestampTzNs]) => kept(BigInt),
        (
            "nanosecond" | "epoch_ms" | "epoch_us" | "epoch_ns",
            [Date | Timestamp | TimestampTz | Time | TimeTz | Interval],
        ) => kept(BigInt),
        // A date or a timestamp can be one of the two infinities, so these read it as it is.
        ("isinf" | "isfinite", [Date | Timestamp | TimestampTz]) => kept(LogicalType::Boolean),
        // The pin averages these in their own type, and a date through a timestamp, which is the
        // overload it casts a date to.
        ("avg", [Interval | Time | TimeTz | Timestamp | TimestampTz]) => kept(arguments[0].clone()),
        ("avg", [Date]) => Some((vec![Timestamp], Timestamp)),
        ("+" | "-", [Date | Timestamp, Interval]) | ("+", [Interval, Date | Timestamp]) => {
            kept(Timestamp)
        }
        ("+" | "-", [Time, Interval]) | ("+", [Interval, Time]) => kept(Time),
        ("+" | "-", [Interval, Interval]) => kept(Interval),
        ("-", [Date, Date]) => kept(BigInt),
        ("-", [Timestamp, Timestamp]) => kept(Interval),
        ("-", [Date, Timestamp] | [Timestamp, Date]) => {
            Some((vec![Timestamp, Timestamp], Interval))
        }
        ("+", [Date, Time] | [Time, Date]) => kept(Timestamp),
        // A zoned value keeps its zone through all of this, which is upstream's answer for every one
        // of these rather than something read off the unzoned rows above. The mixed subtraction is
        // the one that has a cast in it: a plain timestamp or a date next to a zoned one becomes
        // zoned first, and then the two of them are two of the same kind.
        ("+" | "-", [TimestampTz, Interval]) | ("+", [Interval, TimestampTz]) => kept(TimestampTz),
        ("+" | "-", [TimeTz, Interval]) | ("+", [Interval, TimeTz]) => kept(TimeTz),
        ("-", [TimestampTz, TimestampTz]) => kept(Interval),
        ("-", [TimestampTz, Timestamp | Date] | [Timestamp | Date, TimestampTz]) => {
            Some((vec![TimestampTz, TimestampTz], Interval))
        }
        ("+", [Date, TimeTz] | [TimeTz, Date]) => kept(TimestampTz),
        ("+" | "-", [TimestampTz, Null]) | ("+", [Null, TimestampTz]) => kept(TimestampTz),
        ("+" | "-", [Date, count]) if days(count) => Some((vec![Date, Integer], Date)),
        ("+", [count, Date]) if days(count) => Some((vec![Integer, Date], Date)),
        ("+" | "-", [Timestamp, Null]) | ("+", [Null, Timestamp]) => kept(Timestamp),
        ("*", [Interval, count]) if counted(count) => Some((vec![Interval, BigInt], Interval)),
        ("*", [count, Interval]) if counted(count) => Some((vec![BigInt, Interval], Interval)),
        ("*" | "/", [Interval, scale]) if number(scale) => Some((vec![Interval, Double], Interval)),
        ("*", [scale, Interval]) if number(scale) => Some((vec![Double, Interval], Interval)),
        _ => None,
    }
}

pub fn jsoned(name: &str, arguments: &[LogicalType]) -> Option<(Vec<LogicalType>, LogicalType)> {
    use LogicalType::{BigInt, Json, Null, Varchar};
    // A document read whole is a `JSON` and anything else is cast to one, except where the
    // function also has an overload over strings.
    let whole = |ty: &LogicalType| match ty {
        Varchar | Json => ty.clone(),
        _ => Json,
    };
    match (name, arguments) {
        (
            "to_json" | "json_quote" | "array_to_json" | "row_to_json" | "json_array"
            | "json_object",
            _,
        ) => {
            return Some((arguments.to_vec(), Json));
        }
        ("json_merge_patch" | "json_deep_merge" | "json_merge_patch_diff", _) => {
            return Some((vec![Json; arguments.len()], Json));
        }
        // The pin casts nothing but a string to these, so `json_set(j, 1, '2')` is refused.
        ("json_set" | "json_insert" | "json_replace", [_, _, _]) | ("json_remove", [_, _]) => {
            if !arguments.iter().all(|ty| matches!(ty, Varchar | Json | Null)) {
                return None;
            }
            return Some(([Json, Varchar, Json][..arguments.len()].to_vec(), Json));
        }
        ("json_pretty" | "json_normalize", [_]) => return Some((vec![Json], Varchar)),
        ("json_strip_nulls", [_]) => return Some((vec![Json], Json)),
        ("json_contains", [haystack, needle]) => {
            return Some((vec![whole(haystack), whole(needle)], LogicalType::Boolean));
        }
        ("json_structure", [document]) => return Some((vec![whole(document)], Json)),
        // The answer is the type the structure names, which the binder reads off the constant.
        (
            "json_transform" | "json_transform_strict" | "from_json" | "from_json_strict",
            [document, structure],
        ) => {
            let text = |ty: &LogicalType| matches!(ty, Varchar | Json | Null);
            if !text(document) || !text(structure) {
                return None;
            }
            let document = if *document == Json { Json } else { Varchar };
            return Some((vec![document, Varchar], Varchar));
        }
        _ => {}
    }
    let (one, takes_path, needs_path) = match name {
        "json" | "json_valid" => {
            (if name == "json" { Json } else { LogicalType::Boolean }, false, false)
        }
        "json_type" => (Varchar, true, false),
        "json_array_length" => (LogicalType::UBigInt, true, false),
        "json_keys" => (LogicalType::list(Varchar), true, false),
        "json_extract" | "json_extract_path" => (Json, true, true),
        "json_exists" => (LogicalType::Boolean, true, true),
        _ => (Varchar, true, true),
    };
    let indexed = !matches!(name, "json_type" | "json_array_length" | "json_keys" | "json_exists");
    let (document, path) = match arguments {
        [document] if !needs_path => (document, None),
        [document, path] if takes_path => (document, Some(path)),
        _ => return None,
    };
    let document = match document {
        Varchar | Json => document.clone(),
        Null => Varchar,
        _ => Json,
    };
    let Some(path) = path else { return Some((vec![document], one)) };
    let (path, returns) = match path {
        Varchar | Json | Null => (Varchar, one),
        LogicalType::List(element) if matches!(**element, Varchar | Null) => {
            (LogicalType::list(Varchar), LogicalType::list(one))
        }
        ty if indexed && ty.is_integer() => (BigInt, one),
        _ => return None,
    };
    Some((vec![document, path], returns))
}

pub fn every_match(arguments: &[LogicalType]) -> Option<(Vec<LogicalType>, LogicalType)> {
    use LogicalType::{Integer, Null, SmallInt, TinyInt, USmallInt, UTinyInt, Varchar};
    let text = |ty: &LogicalType| matches!(ty, Varchar | Null);
    let (leading, rest) = arguments.split_at(arguments.len().min(2));
    if leading.len() < 2 || !leading.iter().all(text) {
        return None;
    }
    let mut cast_to = vec![Varchar, Varchar];
    let mut returns = LogicalType::list(Varchar);
    if let [third, options @ ..] = rest {
        match third {
            Null | TinyInt | SmallInt | Integer | UTinyInt | USmallInt => cast_to.push(Integer),
            LogicalType::List(element) if text(element) => {
                cast_to.push(LogicalType::list(Varchar));
                returns = LogicalType::list(LogicalType::Struct(Vec::new()));
            }
            _ => return None,
        }
        if !options.iter().all(text) {
            return None;
        }
        cast_to.extend(options.iter().map(|_| Varchar));
    }
    Some((cast_to, returns))
}

pub fn filename(arguments: &[LogicalType]) -> Option<Vec<LogicalType>> {
    use LogicalType::{Boolean, Null, Varchar};
    let text = |ty: &LogicalType| matches!(ty, Varchar | Null);
    match arguments {
        [path] if text(path) => Some(vec![Varchar]),
        [path, Boolean] if text(path) => Some(vec![Varchar, Boolean]),
        [path, separator] if text(path) && text(separator) => Some(vec![Varchar, Varchar]),
        [path, Boolean | Null, separator] if text(path) && text(separator) => {
            Some(vec![Varchar, Boolean, Varchar])
        }
        _ => None,
    }
}

pub fn printed(arguments: &[LogicalType]) -> Option<Vec<LogicalType>> {
    use LogicalType as T;
    let (format, rest) = arguments.split_first()?;
    if !matches!(format, T::Varchar | T::Null) {
        return None;
    }
    let mut cast_to = vec![T::Varchar];
    cast_to.extend(rest.iter().map(|ty| match ty {
        T::Boolean => T::Boolean,
        T::TinyInt | T::SmallInt | T::Integer | T::BigInt => T::BigInt,
        T::UTinyInt | T::USmallInt | T::UInteger | T::UBigInt => T::UBigInt,
        T::HugeInt => T::HugeInt,
        T::UHugeInt => T::UHugeInt,
        T::Float | T::Double | T::Decimal { .. } => T::Double,
        _ => T::Varchar,
    }));
    Some(cast_to)
}

pub fn json_text_at(name: &str, at: usize, count: usize) -> bool {
    let Some((_, overloads)) = JSONED.iter().find(|(entry, _)| entry.eq_ignore_ascii_case(name))
    else {
        return false;
    };
    let fitting: Vec<&str> = overloads
        .iter()
        .filter_map(|overload| {
            let (call, _) = overload.split_once(" -> ")?;
            let inside = &call[call.find('(')? + 1..call.len() - 1];
            let mut fixed = Vec::new();
            let mut varargs = None;
            for argument in inside.split(", ") {
                match argument.strip_prefix('[').and_then(|rest| rest.strip_suffix("...]")) {
                    Some(ty) => varargs = Some(ty),
                    None => fixed.push(argument.rsplit_once(' ')?.1),
                }
            }
            match (fixed.get(at).copied(), varargs) {
                _ if count < fixed.len() || (varargs.is_none() && count > fixed.len()) => None,
                (Some(ty), _) | (None, Some(ty)) => Some(ty),
                (None, None) => None,
            }
        })
        .collect();
    !fitting.is_empty() && fitting.iter().all(|ty| matches!(*ty, "VARCHAR" | "JSON"))
}

pub fn rewritten(
    name: &str,
    arguments: &[LogicalType],
) -> Option<Result<(Vec<LogicalType>, LogicalType)>> {
    use LogicalType::{Array, BigInt, Blob, Double, Integer, List, Null, Varchar};
    let text = |ty: &LogicalType| matches!(ty, Varchar | Null);
    let reaches = |ty: &LogicalType, wanted: &LogicalType| match wanted {
        Varchar => text(ty),
        List(element) => {
            *ty == Null || matches!(ty, List(held) | Array(held, _) if held == element)
        }
        Blob => matches!(ty, Blob | Null),
        _ => *ty == Null || (ty.is_numeric() && ty.promote(wanted).as_ref() == Some(wanted)),
    };
    let declared = |wanted: Vec<LogicalType>, returns: LogicalType| {
        let fits = wanted.len() == arguments.len()
            && arguments.iter().zip(&wanted).all(|(ty, wanted)| reaches(ty, wanted));
        Some(if fits { Ok((wanted, returns)) } else { Err(no_match(name, arguments)) })
    };
    match name {
        "lpad" | "rpad" => declared(vec![Varchar, Integer, Varchar], Varchar),
        "ascii" | "unicode" | "ord" => declared(vec![Varchar], Integer),
        "translate" => declared(vec![Varchar; 3], Varchar),
        "url_encode" | "url_decode" => declared(vec![Varchar], Varchar),
        "bar" => declared(vec![Double; arguments.len()], Varchar),
        "repeat" => {
            let held = match arguments.first() {
                Some(Varchar) => Varchar,
                Some(Blob | Null) => Blob,
                Some(List(element) | Array(element, _)) => List(element.clone()),
                _ => return Some(Err(no_match(name, arguments))),
            };
            declared(vec![held.clone(), BigInt], held)
        }
        "reverse" | "regexp_escape" | "nfc_normalize" | "strip_accents" | "getenv" => {
            declared(vec![Varchar], Varchar)
        }
        "length_grapheme" => declared(vec![Varchar], BigInt),
        "left_grapheme" | "right_grapheme" | "substring_grapheme" => {
            let mut wanted = vec![Varchar];
            wanted.extend(arguments.iter().skip(1).map(|_| BigInt));
            declared(wanted, Varchar)
        }
        "concat_ws" => {
            let (separator, rest) = arguments.split_first()?;
            if !text(separator) {
                return Some(Err(no_match(name, arguments)));
            }
            let mut cast_to = vec![Varchar];
            for ty in rest {
                cast_to.push(match ty {
                    List(element) if matches!(**element, List(_)) => {
                        return Some(Err(Error::binder(
                            "concat_ws() does not support nested lists".to_string(),
                        )));
                    }
                    List(_) => LogicalType::list(Varchar),
                    _ => Varchar,
                });
            }
            Some(Ok((cast_to, Varchar)))
        }
        _ => None,
    }
}

fn no_match(name: &str, arguments: &[LogicalType]) -> Error {
    let types = arguments.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ");
    no_match_spelled(name, &types)
}

fn no_match_spelled(name: &str, types: &str) -> Error {
    let mut message = format!(
        "No function matches the given name and argument types '{name}({types})'. You might need to add explicit type casts."
    );
    let mut known = CANDIDATES
        .iter()
        .chain(std::iter::empty())
        .chain(JSONED)
        .chain(crate::signature::candidates());
    if let Some((_, overloads)) = known.find(|(entry, _)| *entry == name) {
        message.push_str("\n\tCandidate functions:");
        for overload in *overloads {
            message.push_str("\n\t");
            message.push_str(overload);
        }
        message.push('\n');
    }
    Error::binder(message)
}

fn leading(count: usize, first: Fixed, arguments: &[LogicalType]) -> Vec<LogicalType> {
    let mut cast_to = arguments.to_vec();
    for head in cast_to.iter_mut().take(count) {
        *head = first.ty();
    }
    cast_to
}

pub fn resolve(at: usize, arguments: &[LogicalType]) -> Result<Signature> {
    let entry = &DEFINITIONS[at];
    let name = entry.name;
    if !entry.arity.accepts(arguments.len()) {
        return Err(no_match(name, arguments));
    }
    if let Some((arguments, returns)) = temporal(name, arguments) {
        return Ok(Signature { arguments, returns });
    }
    if JSON_NAMES.contains(&name) {
        let (arguments, returns) =
            jsoned(name, arguments).ok_or_else(|| no_match(name, arguments))?;
        return Ok(Signature { arguments, returns });
    }
    if name == "regexp_extract_all" {
        let (arguments, returns) =
            every_match(arguments).ok_or_else(|| no_match(name, arguments))?;
        return Ok(Signature { arguments, returns });
    }
    if name == "parse_filename" {
        return Ok(Signature {
            arguments: filename(arguments).ok_or_else(|| no_match(name, arguments))?,
            returns: LogicalType::Varchar,
        });
    }
    if matches!(name, "format" | "printf") {
        return Ok(Signature {
            arguments: printed(arguments).ok_or_else(|| no_match(name, arguments))?,
            returns: LogicalType::Varchar,
        });
    }
    if let Some(answer) = rewritten(name, arguments) {
        let (arguments, returns) = answer?;
        return Ok(Signature { arguments, returns });
    }
    if READ_OFF.contains(&name) {
        return Err(no_match(name, arguments));
    }
    let wide = |ty: &LogicalType| matches!(ty, LogicalType::BigNum | LogicalType::Numeric);
    if entry.numeric_only && arguments.iter().any(wide) {
        let doubles = arguments
            .iter()
            .map(|ty| if wide(ty) { LogicalType::Double } else { ty.clone() })
            .collect::<Vec<_>>();
        return resolve(at, &doubles).map_err(|_| no_match(name, arguments));
    }
    if entry.numeric_only && arguments.iter().any(|ty| !ty.is_numeric() && *ty != LogicalType::Null)
    {
        return Err(no_match(name, arguments));
    }
    let (cast_to, returns) = match entry.shape {
        Shape::AnyTo(result) => (arguments.to_vec(), result.ty()),
        Shape::Constant(fixed) => (Vec::new(), fixed.ty()),
        Shape::Exact(argument, result) => {
            let wanted = argument.ty();
            for ty in arguments {
                // An untyped null is accepted the way it is everywhere else here. DuckDB answers
                // `length(NULL)` with NULL rather than refusing it, because a null has no type to
                // pick an overload with and every overload would return null anyway.
                if *ty != wanted && *ty != LogicalType::Null {
                    return Err(no_match(entry.name, arguments));
                }
            }
            (vec![wanted; arguments.len()], result.ty())
        }
        Shape::FixedTo(argument, result) => (vec![argument.ty(); arguments.len()], result.ty()),

        Shape::LeadingFixedTo(count, first, result) => {
            (leading(count, first, arguments), result.ty())
        }
        Shape::LeadingFixedToLast(first) => {
            // A null literal has no type and DuckDB refuses `date_trunc('month', NULL)` outright,
            // because it cannot tell the date overload from the interval one. Refusing needs a
            // table with both overloads in it to refuse from, which this is not yet, so the answer
            // is the widest of the candidates rather than a message about a choice nobody made.
            let last = match arguments.last() {
                // The second, millisecond and nanosecond timestamps have no overload of their own
                // and upstream casts them to a plain timestamp, which is also what comes back.
                Some(
                    LogicalType::Null
                    | LogicalType::TimestampS
                    | LogicalType::TimestampMs
                    | LogicalType::TimestampNs,
                )
                | None => LogicalType::Timestamp,
                Some(ty) => ty.clone(),
            };
            let mut cast_to = leading(1, first, arguments);
            if let Some(
                slot @ (LogicalType::TimestampS
                | LogicalType::TimestampMs
                | LogicalType::TimestampNs),
            ) = cast_to.last_mut()
            {
                *slot = LogicalType::Timestamp;
            }
            (cast_to, last)
        }
        Shape::Setting => {
            // A name that is not a string has no overload, which the pin says before it asks for
            // a constant.
            if !matches!(arguments[0], LogicalType::Varchar | LogicalType::Null) {
                return Err(no_match(entry.name, arguments));
            }
            let parameter =
                if entry.name == "getvariable" { "variable_name" } else { "setting_name" };
            return Err(Error::binder(format!(
                "The \"{parameter}\" argument in function \"{}\" must be a constant expression",
                entry.name
            )));
        }
        // The arity check above already refused every call but the one with no arguments, so there
        // is nothing to cast and nothing left to decide.
        Shape::TextThenCutoff => {
            let (text, cutoff) = arguments.split_at(2.min(arguments.len()));
            for ty in text {
                if *ty != LogicalType::Varchar && *ty != LogicalType::Null {
                    return Err(no_match(entry.name, arguments));
                }
            }
            for ty in cutoff {
                if !ty.is_numeric() && *ty != LogicalType::Varchar && *ty != LogicalType::Null {
                    return Err(no_match(entry.name, arguments));
                }
            }
            let mut cast_to = vec![LogicalType::Varchar; arguments.len()];
            for slot in cast_to.iter_mut().skip(2) {
                *slot = LogicalType::Double;
            }
            (cast_to, LogicalType::Double)
        }
        Shape::TextThenIndex(count, result) => {
            let (text, indexes) = arguments.split_at(count.min(arguments.len()));
            for ty in text {
                if *ty != LogicalType::Varchar && *ty != LogicalType::Null {
                    return Err(no_match(entry.name, arguments));
                }
            }
            for ty in indexes {
                if !ty.is_integer() && *ty != LogicalType::Null {
                    return Err(no_match(entry.name, arguments));
                }
            }
            let mut cast_to = vec![LogicalType::BigInt; arguments.len()];
            for slot in &mut cast_to[..text.len()] {
                *slot = LogicalType::Varchar;
            }
            (cast_to, result.ty())
        }
        Shape::Widened(argument, result) => {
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
        Shape::WidenedTogether(floor, result) => {
            // A null has nothing to pull with, so it is left out of the meeting and then cast to
            // whatever the rest of them settled on, which is the floor when they were all nulls.
            let mut wanted = floor.ty();
            for ty in arguments {
                if *ty == LogicalType::Null {
                    continue;
                }
                match ty.promote(&wanted) {
                    Some(met) => wanted = met,
                    None => return Err(no_match(entry.name, arguments)),
                }
            }
            (vec![wanted.clone(); arguments.len()], result.ty())
        }
    };
    Ok(Signature { arguments: cast_to, returns })
}
impl Definition {
    pub fn counts(&self) -> Vec<usize> {
        match self.arity {
            Arity::Exactly(n) => vec![n],
            Arity::Between(a, Some(b)) => (a..=b).collect(),
            Arity::Between(0, None) => vec![0, 1],
            Arity::Between(a, None) => vec![a],
            Arity::OneOf(ns) => ns.to_vec(),
        }
    }
    pub fn open(&self) -> bool {
        matches!(self.arity, Arity::Between(_, None))
    }
    pub fn computes_variant(&self) -> bool {
        matches!(
            self.shape,
            Shape::Exact(..)
                | Shape::FixedTo(..)
                | Shape::Widened(..)
                | Shape::WidenedTogether(..)
                | Shape::TextThenIndex(..)
                | Shape::TextThenCutoff
        )
    }
    pub fn declared(&self, count: usize) -> (Vec<&'static str>, &'static str) {
        let all = |t| vec![t; count];
        let leading = |n, t, rest| (0..count).map(|i| if i < n { t } else { rest }).collect();
        match self.shape {
            Shape::FixedTo(a, b)
            | Shape::Exact(a, b)
            | Shape::Widened(a, b)
            | Shape::WidenedTogether(a, b) => (all(a.name()), b.name()),
            Shape::AnyTo(t) => (all("ANY"), t.name()),
            Shape::LeadingFixedTo(n, a, b) => (leading(n, a.name(), "ANY"), b.name()),
            Shape::LeadingFixedToLast(t) => (leading(1, t.name(), "T"), "T"),
            Shape::TextThenIndex(n, t) => (leading(n, "VARCHAR", "BIGINT"), t.name()),
            Shape::TextThenCutoff => (leading(2, "VARCHAR", "DOUBLE"), "DOUBLE"),
            Shape::Setting => (all("VARCHAR"), "ANY"),
            Shape::Constant(t) => (vec![], t.name()),
        }
    }
}
