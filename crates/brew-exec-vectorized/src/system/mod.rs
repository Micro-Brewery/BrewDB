//! Engine-local system diagnostics views (catalog-backed system tables live in `brew-engine`
//! behind `brew_storage::SystemTableProvider`).

pub(crate) mod devicecard;
pub(crate) mod enginenames;
pub(crate) mod extents;
pub(crate) mod keywords;
pub(crate) mod metadata;
pub(crate) mod settingnames;
pub(crate) mod strategies;
pub(crate) mod writemetrics;
