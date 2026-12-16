//! Unified scalar, nested, aggregate, window, table, regex, and metadata function library.
//!
//! Rank 3 in the layer rule. See `xtask/layers.toml` and `docs/specs/18-package-layout.md`.
#![forbid(unsafe_code)]

pub mod aggregate;
pub mod common;
pub mod nested;
pub mod regex;
pub mod scalar;
pub mod table;
pub mod window;

pub use brew_common::implicit;
pub use common::signature::{
    FunctionKind, FunctionRow, Resolved, function_rows, json_text_at, kind_of, named_mismatch,
    part_type, resolve,
};
pub use common::{builtin_function_view, register_all_functions};
pub use scalar::properties::is_null_tolerant;
pub use table::entries::{
    DUCKDB, canonical, column_fields, constraint_fields, database_fields, dependency_fields,
    index_fields, numeric_facts, schema_fields, sequence_fields, show_database_fields,
    show_expanded_fields, show_table_fields, table_fields, trigger_fields, view_fields,
};
pub use table::functions::{
    CONSISTENT, FUNCTION_CATALOG, FUNCTION_SCHEMA, FunctionEntry, function_entries, function_fields,
};
pub use table::pragmas::{PRAGMAS, PragmaEntry, pragma_named};
pub use table::settings::{
    Behaviour, GLOBAL, Kept, LOCAL, SETTINGS, SettingEntry, UNLISTED, UNSET, every_setting, kept,
    setting_fields, setting_named, unknown_enum_value, unknown_setting,
};
pub use table::types::{
    Signature, TYPE_NAMES, TypeEntry, representative, sort_key, type_category, type_fields,
    type_oid, type_size,
};
pub use table::{
    Columns, ResolvedTable, builtin_table_function_view, json_walk_fields,
    register_builtin_table_functions, series, series_length,
};

/// Configuration owned by this module.
pub mod config;

pub static FUNCTION_PROVIDER: brew_expr::FunctionProvider = brew_expr::FunctionProvider {
    cast: common::cast_in_time_zone,
    lambda: |kind, types, captured, params, body| {
        Ok(Box::new(nested::lambda::Lambda::new(kind, types, captured, params, body)?))
    },
    scalar: |name, literals| {
        let prepared = scalar::prepare::Recipe::new(name, literals);
        brew_expr::Intrinsic {
            hoisted: prepared.hoists(),
            implementation: std::sync::Arc::new(prepared),
        }
    },
};
