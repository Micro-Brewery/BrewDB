//! Bound table function arguments for a scan.
use brew_expr::{ExprRef, Slice, StrRef};
use brew_functions::table::TableExecution;
/// Arguments evaluated when preparing a series or a metadata cursor.
#[derive(Debug, Clone)]
pub struct TableFunction {
    /// Table index introduced by this table function call.
    pub index: u32,
    /// Canonical lowercase function name token.
    pub function: StrRef,
    /// Implementation chosen at binding.
    pub execution: TableExecution,
    /// Human-readable function name for EXPLAIN and diagnostics.
    pub function_name: String,
    /// Positional argument expressions slice.
    pub args: Slice,
    /// Named option keys slice.
    pub options: Slice,
    /// Named option value expressions slice.
    pub settings: Slice,
    /// Output columns slice.
    pub columns: Slice,
    /// Whether `WITH ORDINALITY` is active.
    pub ordinality: bool,
    /// All argument and setting expression roots.
    pub exprs: Vec<ExprRef>,
}
