//! Unified scalar, nested, aggregate, window, regex, and metadata function library.
//!
//! Rank 3 in the layer rule. See `xtask/layers.toml` and `docs/specs/18-package-layout.md`.
//!
//! [`file_scan`] provides shared file storage and work distribution. The concrete
//! readers and file discovery come from `brew-formats` through
//! [`brew_storage::format::FormatInspector`].

#![forbid(unsafe_code)]

pub mod aggregate;
pub mod common;
pub mod entrycatalog;
pub mod evaluation;
pub mod functioncatalog;
pub use brew_common::implicit;
pub mod file_bind;
pub mod file_metadata;
pub mod file_scan;
pub mod kernels;
pub mod nested;
pub mod pragmacatalog;
pub mod regex;
pub mod registry;
pub mod scalar;
pub mod settingcatalog;
pub mod signature;
pub mod table;
pub mod table_function;
pub mod table_functions;
pub mod typecatalog;
pub mod window;

pub use entrycatalog::{
    DUCKDB, canonical, column_fields, constraint_fields, database_fields, dependency_fields,
    index_fields, numeric_facts, schema_fields, sequence_fields, show_database_fields,
    show_expanded_fields, show_table_fields, table_fields, trigger_fields, view_fields,
};
pub use functioncatalog::{
    CONSISTENT, FUNCTION_CATALOG, FUNCTION_SCHEMA, FunctionEntry, function_entries, function_fields,
};
pub use pragmacatalog::{PRAGMAS, PragmaEntry, pragma_named};
pub use registry::{
    builtin_function_view, builtin_table_function_view, register_all_functions,
    register_builtin_table_functions,
};
pub use settingcatalog::{
    Behaviour, GLOBAL, Kept, LOCAL, SETTINGS, SettingEntry, UNLISTED, UNSET, every_setting, kept,
    setting_fields, setting_named, unknown_enum_value, unknown_setting,
};
pub use signature::{
    FunctionKind, FunctionRow, Resolved, function_rows, json_text_at, kind_of, named_mismatch,
    part_type, resolve,
};
pub use table::{
    Columns, FILE_ROW_NUMBER, ResolvedTable, TableFunction, codec_metric_fields, content_fields,
    database_size_fields, device_card_fields, dialect_fields, extension_fields,
    grammar_extension_fields, json_walk_fields, keyword_categories, keyword_fields, link_fields,
    optimizer_fields, platform_fields, prepared_statement_fields, resolve_pragma, resolve_table,
    series, series_length, statement_metric_fields, strategy_fields, user_agent_fields,
    variable_fields, version_fields, write_metric_fields,
};
pub use typecatalog::{
    Signature, TYPE_NAMES, TypeEntry, representative, sort_key, type_category, type_fields,
    type_oid, type_size,
};

/// Whether a built-in scalar function can return a non-null result when one of its arguments is
/// `NULL` (non-strict null semantics).
///
/// Optimizer null-rejection analysis consults this function instead of hardcoding dialect-specific
/// internal function names.
#[must_use]
pub fn is_null_tolerant(name: &str) -> bool {
    matches!(name, "coalesce" | "greatest" | "least" | "__brew_pg_array_fill")
}
