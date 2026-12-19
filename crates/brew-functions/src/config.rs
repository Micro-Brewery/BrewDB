//! DuckDB-compatible SQL settings. The public catalog also contains rows
//! whose implementation is registered by the parser, planner or resource manager.
use crate::pragma_named;
use crate::{
    Behaviour, Kept, LOCAL, SettingEntry, every_setting, kept, setting_named, unknown_enum_value,
};
use brew_common::config::{
    ALL, ConfigKey, ConfigSnapshot, DATABASE, RegistryBuilder, Scope, boolean_of, integer_of,
    text_of,
};
use brew_common::{
    DefaultNullOrder, Error, IdentifierCase, LogicalType, Result, Session, ShowBehavior, Value,
    human, parse_size,
};

/// The setting a name means, which is itself for every name but one half of each alias pair.
///
/// Seven settings have two spellings and the pin gives each spelling a row of its own, so one of the
/// two has to be the one everything else here reads and writes. For the three brew acts on that is
/// the spelling the rest of the engine already uses, which is `memory_limit`, `threads` and
/// `default_null_order`. For the other four nothing here reads either spelling, so it is whichever
/// one the pin puts in the other's alias list, the way round the first two of the three landed
/// anyway.
///
/// A name that is not a setting comes back as written, so that whoever asked gets to say so.
pub(super) const ALIASES: [(&str, &str); 7] = [
    ("max_memory", "memory_limit"),
    ("worker_threads", "threads"),
    ("null_order", "default_null_order"),
    ("checkpoint_threshold", "wal_autocheckpoint"),
    ("max_streaming_buffer_size", "streaming_buffer_size"),
    ("profiling_output", "profile_output"),
    ("username", "user"),
];

/// The setting a name means, in the spelling this file and the settings table both use for it.
pub fn canonical(name: &str) -> &str {
    for (written, meant) in ALIASES {
        if name.eq_ignore_ascii_case(written) {
            return meant;
        }
    }
    setting_named(name).map_or(name, |entry| entry.name)
}
/// The values `lambda_syntax` takes, in the order the pin declares them.
const LAMBDA_SYNTAXES: [&str; 3] = ["DEFAULT", "ENABLE_SINGLE_ARROW", "DISABLE_SINGLE_ARROW"];

/// The values `default_transaction_invalidation_policy` takes, in the order the pin declares them.
const INVALIDATION_POLICIES: [&str; 2] =
    ["ALL_ERRORS_INVALIDATE_TRANSACTION", "SYNTACTIC_ERRORS_DO_NOT_INVALIDATE"];

/// The knobs whose value is one of a fixed set of words, each with the enum the pin names when it
/// refuses another word and the words in the order the pin declares them.
const KNOB_WORDS: &[(&str, &str, &[&str])] = &[
    ("explain_output", "ExplainOutputType", &["ALL", "OPTIMIZED_ONLY", "PHYSICAL_ONLY"]),
    (
        "force_bitpacking_mode",
        "BitpackingMode",
        &["AUTO", "CONSTANT", "CONSTANT_DELTA", "DELTA_FOR", "FOR"],
    ),
    ("logging_level", "LogLevel", &LOG_LEVELS),
    ("logging_mode", "LogMode", &["LEVEL_ONLY", "DISABLE_SELECTED", "ENABLE_SELECTED"]),
];

/// The knobs that read back as the word the enum spells rather than as it was written, so
/// `SET logging_level = 'debug'` reads back as `DEBUG`. `explain_output` is not one of them.
const SPELLED_KNOBS: [&str; 2] = ["logging_level", "logging_mode"];

/// The settings the pin warns about when one is written, because it is going away.
///
/// `profiling_mode` warns as well and in words of its own, which [`deprecation`] has.
const DEPRECATED: [&str; 11] = [
    "delim_join_as_cte",
    "enable_object_cache",
    "experimental_metadata_reuse",
    "extension_directory",
    "force_column_metadata_reuse",
    "legacy_disable_null_type",
    "legacy_metrics_format",
    "null_on_division_by_zero",
    "old_implicit_casting",
    "regex_match_operator_semantics",
    "table_function_identifier_conversion",
];

/// The pragmas that do nothing on the pin any more and warn that they are going away.
const DEPRECATED_PRAGMAS: [&str; 4] =
    ["disable_object_cache", "disable_verification", "enable_object_cache", "enable_verification"];

/// The pin's refusal of a value one of its two enum settings that are going away cannot take.
///
/// The pin reads the value into its enum before it warns that the setting is deprecated, so a null
/// or a word the enum does not have is refused in those words and not with the warning, whether
/// or not warnings are errors.
fn refused_choice(name: &str, value: &Value) -> Result<()> {
    let (spelled, values): (&str, &[&str]) = match name {
        "regex_match_operator_semantics" => ("RegexMatchOperatorSemantics", &["PARTIAL", "FULL"]),
        "table_function_identifier_conversion" => (
            "TableFunctionIdentifierConversion",
            &["DEFAULT", "ENABLE_IMPLICIT_STRING", "DISABLE_IMPLICIT_STRING"],
        ),
        _ => return Ok(()),
    };
    if value.is_null() {
        return Err(Error::invalid_input(format!("{name} setting cannot be NULL")));
    }
    let written = text_of(value);
    if !values.iter().any(|known| known.eq_ignore_ascii_case(&written)) {
        return Err(Error::not_implemented(unknown_enum_value(&written, spelled, values)));
    }
    Ok(())
}

/// The warning the pin raises when a deprecated setting is written, and `None` for the rest.
fn deprecation(name: &str) -> Option<String> {
    if name == "profiling_mode" {
        return Some(
            "the profiling_mode setting is deprecated: detailed profiling information is always collected - use \"PRAGMA enable_profiling\" to enable profiling instead"
                .to_string(),
        );
    }
    DEPRECATED.contains(&name).then(|| {
        format!("The '{name}' setting is deprecated and will be removed in a future release.")
    })
}

/// The words `allow_parser_override_extension` takes, in the order the pin declares them.
const PARSER_OVERRIDES: [&str; 3] = ["DEFAULT", "FALLBACK", "STRICT"];

/// The words `profiling_mode` takes, in the order the pin lists them when it refuses another.
const PROFILING_MODES: [&str; 3] = ["standard", "detailed", "all"];

/// The log levels, most verbose first, which is the order a level compares in.
const LOG_LEVELS: [&str; 6] = ["TRACE", "DEBUG", "INFO", "WARNING", "ERROR", "FATAL"];

/// The log types `enable_logging` takes, spelled the way `enabled_log_types` reads them back, each
/// with the level it is written at. Turning a type on lowers the level to that one, so asking for
/// `FileSystem` alone is asking for `TRACE`. The pin writes a `Transaction` type and a `Checkpoint`
/// one too, and refuses both by name here, so they are not in the list.
const LOG_TYPES: [(&str, &str); 9] = [
    ("AdaptiveFilter", "DEBUG"),
    ("AsyncTaskSchedule", "DEBUG"),
    ("ExternalResource", "INFO"),
    ("FileSystem", "TRACE"),
    ("HTTP", "DEBUG"),
    ("Metrics", "INFO"),
    ("ParquetPrefetch", "DEBUG"),
    ("PhysicalOperator", "DEBUG"),
    ("QueryLog", "INFO"),
];

/// The log storages, by the name a statement uses and the class name the pin's messages use.
const LOG_STORAGES: [(&str, &str); 4] = [
    ("memory", "InMemoryLogStorage"),
    ("stdout", "StdOutLogStorage"),
    ("file", "FileLogStorage"),
    ("shell_log_storage", "ShellLogStorage"),
];

/// A value in the text its setting's own type reads it back as.
///
/// The pin type checks a `SET` whether or not it goes on to read the setting, and brew has to as
/// well, or `SET partitioned_write_max_open_files = 'blue'` is a number setting holding a word and
/// the mistake surfaces at whatever reads it instead of at the statement that made it. The types
/// here are the pin's spellings from the settings table, so this is a match on those and not on a
/// [`brew_common::LogicalType`]. Anything else is text, which is what `VARCHAR`, `VARCHAR[]` and the
/// one `MAP` among them all want.
fn typed(entry: &SettingEntry, value: &Value) -> Result<String> {
    match entry.input_type {
        "BOOLEAN" => Ok(boolean_of(value)?.to_string()),
        "BIGINT" => Ok(integer_of(value, "INT64")?.to_string()),
        "UBIGINT" => {
            let count = integer_of(value, "UINT64")?;
            if count < 0 {
                return Err(Error::invalid_input(format!(
                    "Failed to cast value: Could not convert string '{count}' to UINT64"
                )));
            }
            Ok(count.to_string())
        }
        // Written the way a `DOUBLE` prints, so `1.0` reads back as `1.0` and not as `1`.
        "DOUBLE" => {
            let number = double_of(value)?;
            if entry.name == "index_scan_percentage" && !(0.0..=1.0).contains(&number) {
                return Err(Error::invalid_input(
                    "the index scan percentage must be within [0, 1]".to_string(),
                ));
            }
            Ok(Value::Double(number).to_string())
        }
        _ => Ok(text_of(value)),
    }
}

/// The number a value names, for the one setting in the table whose type is `DOUBLE`.
fn double_of(value: &Value) -> Result<f64> {
    match value {
        Value::Float(number) => Ok(f64::from(*number)),
        Value::Double(number) => Ok(*number),
        // `1.0` is a decimal literal before it is anything else, which is the value a `SET` of a
        // fraction arrives as.
        #[allow(clippy::cast_precision_loss)]
        Value::Decimal { unscaled, scale, .. } => {
            Ok(*unscaled as f64 / 10f64.powi(i32::from(*scale)))
        }
        Value::Varchar(text) => text.trim().parse::<f64>().map_err(|_| {
            Error::invalid_input(format!(
                "Failed to cast value: Could not convert string '{text}' to DOUBLE"
            ))
        }),
        other => integer_of(other, "DOUBLE").map(|count| count as f64),
    }
}

/// Refuses a write to a deprecated setting when warnings are errors.
///
/// A deprecated setting warns when it is written, and with warnings as errors the warning is
/// the error and the value is not kept. The value is still read first, so one of the wrong type
/// or one the setting does not take is refused for that, which is the order the pin does the
/// two in. Warnings as errors is only ever the database's, so this reads it from the database's
/// settings even for a write that goes to a connection.
pub fn warn(warnings_as_errors: bool, entry: &SettingEntry, value: Option<&Value>) -> Result<()> {
    let Some(value) = value else { return Ok(()) };
    refused_choice(entry.name, value)?;
    if warnings_as_errors && let Some(warning) = deprecation(entry.name) {
        typed(entry, value)?;
        return Err(Error::invalid_input(warning));
    }
    Ok(())
}
fn carry(entry: &'static SettingEntry, value: &Value) -> Result<String> {
    let default = match entry.behaviour {
        Behaviour::Honoured => unreachable!("an honoured setting has a field of its own"),
        Behaviour::Knob(default) | Behaviour::DefaultOnly(default) => default,
    };
    let mut written = typed(entry, value)?;
    if let Some((_, enum_name, words)) = KNOB_WORDS.iter().find(|(name, ..)| *name == entry.name)
        && !words.iter().any(|word| word.eq_ignore_ascii_case(&written))
    {
        return Err(Error::not_implemented(unknown_enum_value(&written, enum_name, words)));
    }
    if let Some((_, _, words)) = KNOB_WORDS.iter().find(|(name, ..)| *name == entry.name)
        && SPELLED_KNOBS.contains(&entry.name)
        && let Some(word) = words.iter().find(|word| word.eq_ignore_ascii_case(&written))
    {
        written = (*word).to_string();
    }
    // The pin takes this one as a boolean and reads it back as the number, `1` or `0`.
    if entry.name == "enable_logging" {
        written = if written == "true" { "1" } else { "0" }.to_string();
    }
    // A storage is looked up by name and kept in lower case, and one the pin has not heard of
    // is refused rather than carried, so a later read does not report a storage nothing has.
    if entry.name == "logging_storage" {
        written = written.to_lowercase();
        if !LOG_STORAGES.iter().any(|(name, _)| *name == written) {
            return Err(Error::invalid_input(format!(
                "Log storage '{written}' is not yet registered"
            )));
        }
    }
    // Deprecated on the pin, which still checks the word and then reads back `standard` whatever
    // was written, because every mode collects the same detail now. Setting it turns profiling
    // on in the pin's default format when profiling is off, and leaves a format already chosen.
    if entry.name == "profiling_mode" {
        if !PROFILING_MODES.iter().any(|mode| mode.eq_ignore_ascii_case(&written)) {
            return Err(Error::parser(format!(
                "Unrecognized profiling mode \"{written}\", supported formats: [{}]",
                PROFILING_MODES.join(", ")
            )));
        }
        written = "standard".to_string();
    }
    // The one knob a commit reads, so it is a size or it is refused, and it reads back the way
    // the pin prints it. Both spellings land here as wal_autocheckpoint.
    if entry.name == "wal_autocheckpoint" {
        written = human(parse_size(&written)?);
    }
    if matches!(entry.behaviour, Behaviour::DefaultOnly(_))
        && !written.eq_ignore_ascii_case(default)
    {
        return Err(Error::not_implemented(format!(
            "SET {} = '{written}' is not implemented. brew behaves as if {} were '{default}' and takes no other value, because a setting it accepted and did not act on would be a wrong answer one statement later.",
            entry.name, entry.name
        )));
    }
    Ok(written)
}

/// Runs a pragma that is a statement, which is a `SET` with the name and the value in one word.
///
/// Nine of the nineteen write nothing, because on the pin they move a flag `duckdb_settings()`
/// does not list or they are deprecated and do nothing at all. Those succeed and leave
/// everything where it was, which is what the pin does with them.
///
/// # Errors
///
/// For a name that is not one of the nineteen, in the words the catalog uses for a pragma it
/// does not have.
pub fn toggle(
    warnings_as_errors: bool,
    name: &str,
) -> Result<Option<(&'static str, &'static str)>> {
    let Some(pragma) = pragma_named(name) else {
        return Err(Error::catalog(format!("Pragma Function with name {name} does not exist!")));
    };
    if DEPRECATED_PRAGMAS.contains(&pragma.name) && warnings_as_errors {
        return Err(Error::invalid_input(format!(
            "The '{}' pragma no longer has any effect; it is deprecated and will be removed in a future release.",
            pragma.name
        )));
    }
    Ok(pragma.writes)
}

fn parse_timezone(value: &Value) -> Result<String> {
    let zone = text_of(value);
    // The pin keeps the name its lookup found, so a zone set in the wrong case reads
    // back in the right one.
    let Some(named) = brew_common::SessionTimeZone::named(&zone) else {
        return Err(Error::not_implemented(format!("Unknown TimeZone '{zone}'!")));
    };
    Ok(named.name().to_string())
}

fn parse_default_order(value: &Value) -> Result<String> {
    let written = text_of(value);
    let normalized = match written.to_ascii_uppercase().as_str() {
        "ASC" | "ASCENDING" => "ASC",
        "DESC" | "DESCENDING" => "DESC",
        _ => {
            return Err(Error::invalid_input(format!(
                "Unrecognized parameter for option DEFAULT_ORDER \"{written}\". Expected ASC or DESC."
            )));
        }
    };
    Ok(normalized.to_string())
}

fn parse_allow_parser_override_extension(value: &Value) -> Result<String> {
    // Which parser an extension may put in front of the built in one, and no extension
    // here has one, so every mode parses with the same parser. The pin keeps the word as
    // it was written, so `strict` reads back in lower case and a reset as `DEFAULT`.
    let written = text_of(value);
    if !PARSER_OVERRIDES.iter().any(|mode| mode.eq_ignore_ascii_case(&written)) {
        return Err(Error::not_implemented(unknown_enum_value(
            &written,
            "AllowParserOverride",
            &PARSER_OVERRIDES,
        )));
    }
    Ok(written)
}

fn parse_dialect_compatibility_mode(value: &Value) -> Result<String> {
    let written = text_of(value);
    if !written.eq_ignore_ascii_case("none") && !written.eq_ignore_ascii_case("spark") {
        return Err(Error::not_implemented(format!(
            "Enum value: unrecognized value \"{written}\" for enum \"DialectCompatibilityMode\"\n\nCandidates: \"NONE\""
        )));
    }
    Ok(written)
}

fn parse_default_null_order(value: &Value) -> Result<String> {
    let written = text_of(value);
    let normalized = match written.to_ascii_uppercase().replace(' ', "_").as_str() {
        "FIRST" | "NULLS_FIRST" => "NULLS_FIRST",
        "LAST" | "NULLS_LAST" => "NULLS_LAST",
        "SQLITE" => "SQLITE",
        "MYSQL" => "MYSQL",
        "POSTGRES" | "POSTGRESQL" => "POSTGRES",
        _ => {
            return Err(Error::parser(format!(
                "Unrecognized parameter for option NULL_ORDER \"{written}\", expected either NULLS FIRST, NULLS LAST, SQLite, MySQL or Postgres"
            )));
        }
    };
    Ok(normalized.to_string())
}

fn parse_preserve_identifier_case(value: &Value) -> Result<String> {
    if value.is_null() {
        return Err(Error::invalid_input("preserve_identifier_case setting cannot be NULL"));
    }
    let written = match boolean_of(value) {
        Ok(true) => "preserve_case".to_string(),
        Ok(false) => "lowercase".to_string(),
        Err(_) => text_of(value),
    };
    let normalized = match written.to_ascii_lowercase().as_str() {
        "preserve_case" => "preserve_case",
        "lowercase" => "lowercase",
        "uppercase" => "uppercase",
        _ => {
            return Err(Error::invalid_input(format!(
                "Unrecognized parameter for option preserve_identifier_case \"{written}\", expected one of: preserve_case, lowercase, uppercase"
            )));
        }
    };
    Ok(normalized.to_string())
}

fn parse_pivot_limit(value: &Value) -> Result<u64> {
    let limit = u64::try_from(integer_of(value, "UINT64")?).map_err(|_| {
        Error::invalid_input(format!(
            "Failed to cast value: Could not convert string '{}' to UINT64",
            text_of(value)
        ))
    })?;
    Ok(limit)
}

fn parse_regex_match_operator_semantics(value: &Value) -> Result<String> {
    Ok(text_of(value))
}

fn parse_lambda_syntax(value: &Value) -> Result<String> {
    let written = text_of(value);
    if !LAMBDA_SYNTAXES.iter().any(|syntax| syntax.eq_ignore_ascii_case(&written)) {
        return Err(Error::not_implemented(unknown_enum_value(
            &written,
            "LambdaSyntax",
            &LAMBDA_SYNTAXES,
        )));
    }
    Ok(written)
}

fn parse_show_behavior(value: &Value) -> Result<String> {
    let written = text_of(value);
    match written.to_ascii_uppercase().as_str() {
        "AUTO" | "SETTING" | "TABLE" => {}
        _ => {
            return Err(Error::not_implemented(format!(
                "Enum value: unrecognized value \"{written}\" for enum \"ShowBehaviorType\"\n\nCandidates: \"AUTO\""
            )));
        }
    }
    Ok(written)
}

fn parse_default_transaction_invalidation_policy(value: &Value) -> Result<String> {
    let written = text_of(value);
    if !INVALIDATION_POLICIES.iter().any(|policy| policy.eq_ignore_ascii_case(&written)) {
        return Err(Error::not_implemented(unknown_enum_value(
            &written,
            "TransactionInvalidationPolicy",
            &INVALIDATION_POLICIES,
        )));
    }
    Ok(written)
}

/// Each canonical name is registered once. The catalog keeps both spellings for readback.
pub fn register(r: &mut RegistryBuilder, zone: &str) -> Result<()> {
    for entry in every_setting() {
        let name = entry.name;
        if canonical(name) != name {
            continue;
        }
        use brew_common::config::SqlAccess;
        let (scope, access) = if entry.scope == LOCAL {
            // Validate search paths only after a connection has a catalog.
            if matches!(name, "schema" | "search_path") {
                (&[Scope::Session, Scope::Query][..], SqlAccess::SessionOnly)
            } else {
                (ALL, SqlAccess::Local)
            }
        } else {
            match kept(name) {
                Kept::Global(_) | Kept::Older => (DATABASE, SqlAccess::DatabaseOnly),
                Kept::Connection => (ALL, SqlAccess::Session),
                Kept::Database => (ALL, SqlAccess::Database),
            }
        };
        let aliases: Vec<_> =
            ALIASES.iter().filter_map(|&(a, b)| (b == name).then_some(a)).collect();
        match entry.behaviour {
            Behaviour::DefaultOnly(_) if name == "search_path" => {}
            Behaviour::DefaultOnly(default) if name == "schema" => {
                r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    default.to_string(),
                    |v| Ok(text_of(v)),
                    Clone::clone,
                )?;
            }
            Behaviour::Knob(default) | Behaviour::DefaultOnly(default) => {
                r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    default.to_owned(),
                    move |v| carry(entry, v),
                    Clone::clone,
                )?;
            }
            Behaviour::Honoured => match name {
                "threads"
                | "memory_limit"
                | "enable_optimizer"
                | "disabled_optimizers"
                | "default_collation"
                | "current_dialect" => {}
                "TimeZone" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    zone.to_string(),
                    parse_timezone,
                    Clone::clone,
                )?,
                "default_order" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    "ASCENDING".to_string(),
                    parse_default_order,
                    Clone::clone,
                )?,
                "allow_parser_override_extension" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    "DEFAULT".to_string(),
                    parse_allow_parser_override_extension,
                    Clone::clone,
                )?,
                "dialect_compatibility_mode" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    "NONE".to_string(),
                    parse_dialect_compatibility_mode,
                    Clone::clone,
                )?,
                "default_null_order" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    "NULLS_LAST".to_string(),
                    parse_default_null_order,
                    Clone::clone,
                )?,
                "disable_timestamptz_casts" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    false,
                    boolean_of,
                    ToString::to_string,
                )?,
                "errors_as_json" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    false,
                    boolean_of,
                    ToString::to_string,
                )?,
                "ieee_floating_point_ops" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    true,
                    boolean_of,
                    ToString::to_string,
                )?,
                "integer_division" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    false,
                    boolean_of,
                    ToString::to_string,
                )?,
                "preserve_identifier_case" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    "preserve_case".to_string(),
                    parse_preserve_identifier_case,
                    Clone::clone,
                )?,
                "null_on_division_by_zero" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    false,
                    boolean_of,
                    ToString::to_string,
                )?,
                "order_by_non_integer_literal" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    false,
                    boolean_of,
                    ToString::to_string,
                )?,
                "pivot_limit" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    100_000u64,
                    parse_pivot_limit,
                    ToString::to_string,
                )?,
                "regex_match_operator_semantics" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    "partial".to_string(),
                    parse_regex_match_operator_semantics,
                    Clone::clone,
                )?,
                "lambda_syntax" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    "DEFAULT".to_string(),
                    parse_lambda_syntax,
                    Clone::clone,
                )?,
                "scalar_subquery_error_on_multiple_rows" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    true,
                    boolean_of,
                    ToString::to_string,
                )?,
                "show_behavior" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    "AUTO".to_string(),
                    parse_show_behavior,
                    Clone::clone,
                )?,
                "warnings_as_errors" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    false,
                    boolean_of,
                    ToString::to_string,
                )?,
                "max_execution_time" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    0i64,
                    move |value| {
                        typed(entry, value)?
                            .parse::<i64>()
                            .map_err(|_| Error::invalid_input("max_execution_time is out of range"))
                    },
                    ToString::to_string,
                )?,
                "default_transaction_invalidation_policy" => r.register(
                    ConfigKey::new(name),
                    scope,
                    &aliases,
                    INVALIDATION_POLICIES[0].to_string(),
                    parse_default_transaction_invalidation_policy,
                    Clone::clone,
                )?,
                _ => return Err(Error::internal(format!("missing setting definition for {name}"))),
            },
        }
        r.sql_access(name, access)?;
    }
    Ok(())
}

/// Build the immutable SQL view once per version. Session and query overrides
/// are marked LOCAL for all spellings of the name.
pub fn session(config: &ConfigSnapshot) -> Result<Session> {
    let mut session = Session::new();
    session.set_time_zone(config.text("TimeZone")?);
    session.set_default_descending(config.text("default_order")? == "DESC");
    session.set_default_null_order(match config.text("default_null_order")? {
        "NULLS_FIRST" => DefaultNullOrder::First,
        "SQLITE" | "MYSQL" => DefaultNullOrder::Sqlite,
        "POSTGRES" => DefaultNullOrder::Postgres,
        _ => DefaultNullOrder::Last,
    });
    session.set_disable_timestamptz_casts(
        *config.get(ConfigKey::<bool>::new("disable_timestamptz_casts"))?,
    );
    session.set_errors_as_json(*config.get(ConfigKey::<bool>::new("errors_as_json"))?);
    session.set_ieee_floating_point_ops(
        *config.get(ConfigKey::<bool>::new("ieee_floating_point_ops"))?,
    );
    session.set_integer_division(*config.get(ConfigKey::<bool>::new("integer_division"))?);
    session.set_null_on_division_by_zero(
        *config.get(ConfigKey::<bool>::new("null_on_division_by_zero"))?,
    );
    session.set_order_by_non_integer_literal(
        *config.get(ConfigKey::<bool>::new("order_by_non_integer_literal"))?,
    );
    session.set_pivot_limit(*config.get(ConfigKey::<u64>::new("pivot_limit"))?);
    session.set_identifier_case(match config.text("preserve_identifier_case")? {
        "lowercase" => IdentifierCase::Lower,
        "uppercase" => IdentifierCase::Upper,
        _ => IdentifierCase::Preserve,
    });
    session.set_regex_match_full(
        config.text("regex_match_operator_semantics")?.eq_ignore_ascii_case("full"),
    );
    session.set_single_arrow_lambdas(
        config.text("lambda_syntax")?.eq_ignore_ascii_case("ENABLE_SINGLE_ARROW"),
    );
    session.set_scalar_subquery_error_on_multiple_rows(
        *config.get(ConfigKey::<bool>::new("scalar_subquery_error_on_multiple_rows"))?,
    );
    session.set_show_behavior(match config.text("show_behavior")?.to_ascii_uppercase().as_str() {
        "SETTING" => ShowBehavior::Setting,
        "TABLE" => ShowBehavior::Table,
        _ => ShowBehavior::Auto,
    });
    session.set_warnings_as_errors(*config.get(ConfigKey::<bool>::new("warnings_as_errors"))?);

    let mut local = Vec::new();
    for entry in every_setting() {
        session.set(entry.name, config.text(entry.name)?.to_string());
        if matches!(config.source(entry.name)?, Some(Scope::Session | Scope::Query)) {
            local.push(entry.name.to_string());
        }
    }
    session.set_local(local);
    Ok(session)
}
/// The writes `CALL enable_logging(...)` makes, checked in the order the pin checks them.
///
/// `current` is the storage in use, which is the one kept when the call names none and gives no
/// path. Several types are written back in the reverse of the order they were first named, with a
/// type named twice kept once, which is the order the pin reads them back in.
pub fn enable_logging(
    positional: &[Value],
    named: &[(String, Value)],
    current: &str,
) -> Result<Vec<(&'static str, String)>> {
    let mut level = None;
    let mut storage = None;
    let mut shape = None;
    let mut config: Vec<(String, Value)> = Vec::new();
    for (name, value) in named {
        match name.to_ascii_lowercase().as_str() {
            "level" => level = Some(logged_text(value)),
            "storage" => storage = Some(logged_text(value)),
            "storage_config" => shape = Some(value),
            "storage_path" => config.push(("path".to_string(), value.clone())),
            "storage_buffer_size" => config.push(("buffer_size".to_string(), value.clone())),
            "storage_normalize" => config.push(("normalize".to_string(), value.clone())),
            _ => {
                return Err(Error::binder(format!(
                    "Invalid named parameter \"{name}\" for function enable_logging\nCandidates:\n    level VARCHAR\n    storage VARCHAR\n    storage_buffer_size UBIGINT\n    storage_config ANY\n    storage_normalize BOOLEAN\n    storage_path VARCHAR\n"
                )));
            }
        }
    }
    if positional.len() > 1 {
        return Err(Error::invalid_input("EnableLogging: expected 0 or 1 parameter"));
    }
    let types: Option<Vec<String>> = match positional.first() {
        None => None,
        Some(Value::Varchar(text)) => Some(vec![text.clone()]),
        Some(Value::List { element: LogicalType::Varchar, values }) => {
            Some(values.iter().map(logged_text).collect())
        }
        Some(_) => {
            return Err(Error::binder("Unexpected type positional parameter to enable_logging"));
        }
    };
    let level = match level {
        None => None,
        Some(written) => match LOG_LEVELS.iter().find(|word| word.eq_ignore_ascii_case(&written)) {
            Some(word) => Some(*word),
            None => {
                return Err(Error::not_implemented(unknown_enum_value(
                    &written,
                    "LogLevel",
                    &LOG_LEVELS,
                )));
            }
        },
    };
    if let Some(value) = shape {
        let Value::Struct(fields) = value else {
            return Err(Error::invalid_input("EnableLogging: storage_config must be a struct"));
        };
        config.extend(fields.iter().cloned());
    }
    // A path is a file, so naming one is enough to ask for the file storage, even a null one.
    let path = config.iter().find(|(key, _)| key.eq_ignore_ascii_case("path"));
    let storage = storage
        .unwrap_or_else(|| if path.is_some() { "file".to_string() } else { current.to_string() });
    let Some(&(_, class)) =
        LOG_STORAGES.iter().find(|(name, _)| name.eq_ignore_ascii_case(&storage))
    else {
        return Err(Error::invalid_input(format!("Log storage '{storage}' is not yet registered")));
    };
    if class == "FileLogStorage" {
        if path.is_none_or(|(_, path)| matches!(path, Value::Null) || text_of(path).is_empty()) {
            return Err(Error::invalid_input(
                "Cannot enable 'file' log storage without a valid path. Provide one via storage_path, e.g. CALL enable_logging(storage='file', storage_path='mylog.csv');",
            ));
        }
        return Err(Error::not_implemented(
            "CALL enable_logging with the file storage is not implemented. brew keeps no log, so the file a later query reads back would not be there.",
        ));
    }
    if class == "ShellLogStorage" && !config.is_empty() {
        return Err(Error::invalid_input(
            "Log storage 'ShellLogStorage' does not support passing configuration",
        ));
    }
    if let Some((key, _)) = config
        .iter()
        .rev()
        .find(|(key, _)| !["buffer_size", "only_flush_on_full_buffer"].contains(&key.as_str()))
    {
        return Err(Error::invalid_input(format!(
            "Unrecognized log storage config option for storage: '{class}': '{key}'"
        )));
    }
    let mut writes = vec![("enable_logging", "true".to_string()), ("logging_storage", storage)];
    let Some(types) = types else {
        writes.push(("enabled_log_types", String::new()));
        writes.push(("logging_mode", "LEVEL_ONLY".to_string()));
        writes.push(("logging_level", level.unwrap_or("INFO").to_string()));
        return Ok(writes);
    };
    let mut named: Vec<&str> = Vec::new();
    let mut verbose = "INFO";
    for written in &types {
        // An empty name is taken and turns nothing on, which is what the pin does with it.
        let name = if written.is_empty() {
            ""
        } else {
            let Some(&(name, at)) =
                LOG_TYPES.iter().find(|(name, _)| name.eq_ignore_ascii_case(written))
            else {
                return Err(Error::invalid_input(format!("Unknown log type: '{written}'")));
            };
            let rank = |level: &str| LOG_LEVELS.iter().position(|word| *word == level);
            if rank(at) < rank(verbose) {
                verbose = at;
            }
            name
        };
        if !named.contains(&name) {
            named.push(name);
        }
    }
    named.reverse();
    writes.push(("enabled_log_types", named.join(",")));
    writes.push(("logging_mode", "ENABLE_SELECTED".to_string()));
    writes.push(("logging_level", verbose.to_string()));
    Ok(writes)
}

/// The write `CALL disable_logging()` makes, which turns the logger off and leaves its level, its
/// types and its storage where they were for the next `enable_logging`.
///
/// # Errors
///
/// For any argument, in the words the pin uses for a function that takes none.
pub fn disable_logging(
    positional: &[Value],
    named: &[(String, Value)],
) -> Result<Vec<(&'static str, String)>> {
    if let Some((name, _)) = named.first() {
        return Err(Error::binder(format!(
            "Invalid named parameter \"{name}\" for function disable_logging\nFunction does not accept any named parameters."
        )));
    }
    if !positional.is_empty() {
        let types: Vec<String> =
            positional.iter().map(|value| value.logical_type().to_string()).collect();
        return Err(Error::binder(format!(
            "No function matches the given name and argument types 'disable_logging({})'. You might need to add explicit type casts.\n\tCandidate functions:\n\t\"disable_logging\"()\n",
            types.join(", ")
        )));
    }
    Ok(vec![("enable_logging", "false".to_string())])
}

/// A logging argument as text, where a null is the word, because that is what the pin puts in the
/// message when it refuses one.
fn logged_text(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        other => text_of(other),
    }
}
