//! The tables that describe the engine itself rather than anything somebody stored in it.
//!
//! Seven catalog-free tables live here: `duckdb_extensions()`, `duckdb_optimizers()`,
//! `duckdb_dialects()`, `duckdb_grammar_extensions()`, `pragma_version()`, `pragma_platform()`,
//! and `pragma_user_agent()`. Every one is something a tool reads on connect to find out what it
//! is talking to, and every one is a place where brew has to answer about itself rather than
//! reproduce what the pin says.
//!
//! `duckdb_optimizers()` reads the list passed through
//! [`brew_storage::SystemTableContext::optimizers`] so `brew-system-tables` stays at Rank 4 with
//! zero dependency on `brew-logical-planner`.
//!
//! `duckdb_extensions()` keeps the pin's extension names, descriptions, and aliases, while the two
//! boolean columns report brew's own state (`core_functions` and `parquet` are loaded and
//! installed; everything else is `NOT_INSTALLED`).

use brew_common::{Field, LogicalType, Result, Value};
use brew_functions::{
    dialect_fields, extension_fields, grammar_extension_fields, optimizer_fields, platform_fields,
    user_agent_fields, version_fields,
};

use crate::text;

/// What a built in extension reports as its `install_path`, which is the pin's spelling.
const BUILT_IN: &str = "(BUILT-IN)";

/// Every extension DuckDB's default build advertises, and whether brew has it.
///
/// The name, then whether brew provides it, then the aliases, then the description. The aliases and
/// the description are the pin's word for word, because they say what the extension is rather than
/// what this engine does about it.
const EXTENSIONS: &[(&str, bool, &[&str], &str)] = &[
    ("autocomplete", false, &[], "Adds support for autocomplete in the shell"),
    ("avro", false, &[], "Adds support for reading Avro files"),
    ("aws", false, &[], "Provides features that depend on the AWS SDK"),
    ("azure", false, &[], "Adds a filesystem abstraction for Azure blob storage to DuckDB"),
    ("core_functions", true, &[], "Core function library"),
    ("delta", false, &[], "Adds support for Delta Lake"),
    ("ducklake", false, &[], "Adds support for DuckLake, SQL as a Lakehouse Format"),
    ("encodings", false, &[], "All unicode encodings to UTF-8"),
    ("excel", false, &[], "Adds support for Excel-like format strings"),
    ("fts", false, &[], "Adds support for Full-Text Search Indexes"),
    (
        "httpfs",
        false,
        &["http", "https", "s3"],
        "Adds support for reading and writing files over a HTTP(S) connection",
    ),
    ("iceberg", false, &[], "Adds support for Apache Iceberg"),
    ("icu", false, &[], "Adds support for time zones and collations using the ICU library"),
    ("inet", false, &[], "Adds support for IP-related data types and functions"),
    ("json", false, &[], "Adds support for JSON operations"),
    ("lance", false, &[], "Adds support for querying Lance datasets"),
    ("motherduck", false, &["md"], "Enables motherduck integration with the system"),
    ("mysql_scanner", false, &["mysql"], "Adds support for connecting to a MySQL database"),
    ("odbc_scanner", false, &["odbc"], "Adds support for connecting to remote databases over ODBC"),
    ("parquet", true, &[], "Adds support for reading and writing parquet files"),
    (
        "postgres_scanner",
        false,
        &["postgres"],
        "Adds support for connecting to a Postgres database",
    ),
    ("quack", false, &[], "The DuckDB 'Quack' Client/Server Protocol"),
    ("shell", false, &[], "Adds CLI-specific support and functionalities"),
    (
        "spatial",
        false,
        &[],
        "Geospatial extension that adds support for working with spatial data and functions",
    ),
    (
        "sqlite_scanner",
        false,
        &["sqlite", "sqlite3"],
        "Adds support for reading and writing SQLite database files",
    ),
    ("tpcds", false, &[], "Adds TPC-DS data generation and query support"),
    ("tpch", false, &[], "Adds TPC-H data generation and query support"),
    ("ui", false, &[], "Adds local UI for DuckDB"),
    ("unity_catalog", false, &["uc_catalog"], "Adds support for connecting to Unity Catalog"),
    (
        "vortex",
        false,
        &[],
        "Adds support for reading and writing files using the Vortex file format",
    ),
    ("vss", false, &[], "Adds indexing support to accelerate Vector Similarity Search"),
];

/// Every extension and whether this engine has it.
pub(crate) fn extensions() -> Result<(Vec<Field>, Vec<Vec<Value>>)> {
    let mut rows = Vec::with_capacity(EXTENSIONS.len());
    for (name, held, aliases, description) in EXTENSIONS {
        let version = if *held { env!("CARGO_PKG_VERSION") } else { "" };
        rows.push(vec![
            text(name),
            Value::Boolean(*held),
            Value::Boolean(*held),
            text(if *held { BUILT_IN } else { "" }),
            text(description),
            Value::List {
                element: LogicalType::Varchar,
                values: aliases.iter().map(|alias| text(alias)).collect(),
            },
            text(version),
            text(if *held { "STATICALLY_LINKED" } else { "NOT_INSTALLED" }),
            text(""),
            Value::Null,
        ]);
    }
    Ok((extension_fields(), rows))
}

/// Every name `SET disabled_optimizers` takes, supplied via [`brew_storage::SystemTableContext`].
pub(crate) fn optimizers(names: &[&str]) -> Result<(Vec<Field>, Vec<Vec<Value>>)> {
    let rows: Vec<Vec<Value>> = names.iter().map(|name| vec![text(name)]).collect();
    Ok((optimizer_fields(), rows))
}

/// Every installed SQL parser dialect, matching `brew_parser::dialect::DIALECTS`.
pub(crate) fn dialects() -> Result<(Vec<Field>, Vec<Vec<Value>>)> {
    let rows = vec![vec![text("duckdb")]];
    Ok((dialect_fields(), rows))
}

/// Every installed grammar extension. This build has none, which is also the pin's default answer.
pub(crate) fn grammar_extensions() -> Result<(Vec<Field>, Vec<Vec<Value>>)> {
    Ok((grammar_extension_fields(), Vec::new()))
}

/// What this build calls itself, which is the crate version with the `v` the pin writes.
fn library_version() -> String {
    format!("v{}", env!("CARGO_PKG_VERSION"))
}

/// The revision this build was made from, or nothing when the build was not told.
fn source_id() -> &'static str {
    option_env!("BREW_SOURCE_ID").unwrap_or("")
}

/// The name of this release, which is `Development Version` and will be for a while.
const CODENAME: &str = "Development Version";

/// The operating system and processor this build was made for, in DuckDB's spelling.
fn platform_name() -> String {
    let os = match std::env::consts::OS {
        "macos" => "osx",
        other => other,
    };
    let arch = match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        other => other,
    };
    format!("{os}_{arch}")
}

/// The version of the engine answering.
pub(crate) fn version() -> Result<(Vec<Field>, Vec<Vec<Value>>)> {
    let rows = vec![vec![text(&library_version()), text(source_id()), text(CODENAME)]];
    Ok((version_fields(), rows))
}

/// The platform this build was made for.
pub(crate) fn platform() -> Result<(Vec<Field>, Vec<Vec<Value>>)> {
    let rows = vec![vec![text(&platform_name())]];
    Ok((platform_fields(), rows))
}

/// The line a client sends to say who it is.
///
/// The pin writes `duckdb/<version>(<platform>) cli` from its shell, where the last word is the
/// client naming itself. brew has no way for a client to name itself yet, so the line stops after
/// the platform, and the day there is one it goes on the end in the same place.
pub(crate) fn user_agent() -> Result<(Vec<Field>, Vec<Vec<Value>>)> {
    let written = format!("brew/{}({})", library_version(), platform_name());
    let rows = vec![vec![text(&written)]];
    Ok((user_agent_fields(), rows))
}

#[cfg(test)]
mod tests {
    use super::{CODENAME, EXTENSIONS, library_version, platform_name, source_id};

    /// The pin returns thirty one rows and so does this, and the names are sorted there and here.
    #[test]
    fn the_extension_list_is_the_pins_list_in_the_pins_order() {
        assert_eq!(EXTENSIONS.len(), 31);
        let mut sorted: Vec<&str> = EXTENSIONS.iter().map(|(name, ..)| *name).collect();
        let written = sorted.clone();
        sorted.sort_unstable();
        assert_eq!(written, sorted);
    }

    /// Two are held and the rest are not, and a held one is one somebody can point at.
    #[test]
    fn the_two_extensions_this_engine_claims_are_the_two_it_has() {
        let held: Vec<&str> =
            EXTENSIONS.iter().filter(|(_, held, ..)| *held).map(|(name, ..)| *name).collect();
        assert_eq!(held, vec!["core_functions", "parquet"]);
    }

    /// The version is this crate's with the pin's `v` on the front and nothing else in it.
    #[test]
    fn the_version_is_written_the_way_the_pin_writes_one() {
        let written = library_version();
        let number = written.strip_prefix('v').expect("a leading v, which is the pin's spelling");
        assert_eq!(number, env!("CARGO_PKG_VERSION"));
        assert_eq!(number.split('.').count(), 3);
        assert!(number.split('.').all(|part| part.parse::<u32>().is_ok()), "{written}");
    }

    /// A build nobody told a revision to says nothing rather than making one up.
    #[test]
    fn the_source_id_is_empty_unless_the_build_was_told_one() {
        let written = source_id();
        assert!(written.is_empty() || written.chars().all(|c| c.is_ascii_hexdigit()), "{written}");
        assert_eq!(CODENAME, "Development Version");
    }

    /// The platform is two words joined by an underscore, in the spelling a download path uses.
    #[test]
    fn the_platform_is_the_os_and_the_processor_in_duckdbs_spelling() {
        let written = platform_name();
        let (os, arch) = written.split_once('_').expect("an os and an arch");
        assert!(!os.is_empty() && !arch.is_empty(), "{written}");
        // Neither of the two Rust spellings that DuckDB does not use may reach the string, because
        // the whole point of the mapping is that this is the name an extension is published under.
        assert_ne!(os, "macos");
        assert_ne!(arch, "x86_64");
        assert_ne!(arch, "aarch64");
    }
}
