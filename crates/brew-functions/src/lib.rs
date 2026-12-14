//! Unified scalar, nested, aggregate, window, table, regex, and metadata function library.
//!
//! Rank 3 in the layer rule. See `xtask/layers.toml` and `docs/specs/18-package-layout.md`.
#![forbid(unsafe_code)]

pub mod aggregate;
pub mod catalog;
pub mod common;
pub mod kernels;
pub mod nested;
pub mod regex;
pub mod registry;
pub mod scalar;
pub mod table;
pub mod window;

pub use brew_common::implicit;
pub use catalog::entries::{
    DUCKDB, canonical, column_fields, constraint_fields, database_fields, dependency_fields,
    index_fields, numeric_facts, schema_fields, sequence_fields, show_database_fields,
    show_expanded_fields, show_table_fields, table_fields, trigger_fields, view_fields,
};
pub use catalog::functions::{
    CONSISTENT, FUNCTION_CATALOG, FUNCTION_SCHEMA, FunctionEntry, function_entries, function_fields,
};
pub use catalog::pragmas::{PRAGMAS, PragmaEntry, pragma_named};
pub use catalog::settings::{
    Behaviour, GLOBAL, Kept, LOCAL, SETTINGS, SettingEntry, UNLISTED, UNSET, every_setting, kept,
    setting_fields, setting_named, unknown_enum_value, unknown_setting,
};
pub use catalog::types::{
    Signature, TYPE_NAMES, TypeEntry, representative, sort_key, type_category, type_fields,
    type_oid, type_size,
};
pub use registry::signature::{
    FunctionKind, FunctionRow, Resolved, function_rows, json_text_at, kind_of, named_mismatch,
    part_type, resolve,
};
pub use registry::{builtin_function_view, register_all_functions};
pub use scalar::properties::is_null_tolerant;
pub use table::{
    Columns, ResolvedTable, builtin_table_function_view, json_walk_fields,
    register_builtin_table_functions, series, series_length,
};
