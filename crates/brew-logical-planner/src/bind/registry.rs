//! Registration conflicts belong with the resolver that owns special SQL calls.

use brew_catalog::Catalog;

/// Whether a name is already owned by an intrinsic, builtin function or catalog macro.
/// Registering such a name cannot silently produce an implementation that SQL never selects.
#[must_use]
pub fn registration_name_conflict(
    name: &str,
    catalog: &Catalog,
    path: &brew_catalog::SearchPath,
) -> bool {
    brew_functions::kind_of(name).is_some()
        || crate::bind::macros::is_macro(name)
        || crate::bind::context::reserved_call(name)
        || !brew_pgtypes::procs(name).is_empty()
        || catalog.resolve_macro(path, &[name], None).is_some()
        || matches!(
            name.to_ascii_lowercase().as_str(),
            "try"
                | "cast"
                | "try_cast"
                | "columns"
                | "extract"
                | "unnest"
                | "make_type"
                | "get_type"
                | "union_value"
                | "count"
                | "count_star"
        )
}
