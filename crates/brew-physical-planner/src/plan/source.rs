//! Catalog references for physical scans.

/// SQL three-part table reference retained on physical [`crate::TableScan`] operators until
/// execution lowering resolves it via `brew_storage::TableResolver`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableReference {
    /// Database name.
    pub catalog: String,
    /// Schema name.
    pub schema: String,
    /// Table name.
    pub table: String,
}
