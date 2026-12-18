//! Bound table function arguments for a scan.
use super::{TableScan, TableScanSource};
use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef, Slice, StrRef};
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

impl TableFunction {
    pub(super) fn validate(
        &self,
        scan: &TableScan,
        binder: &dyn crate::ExpressionBinder,
    ) -> Result<()> {
        use brew_functions::table::SystemInput;
        if self.index != scan.index || self.options.len != self.settings.len {
            return Err(Error::internal("invalid session scan arguments or index"));
        }
        let input = BoundSchema::empty();
        crate::plan::validation::validate_output(
            &scan.output,
            &input,
            scan.index,
            self.columns.len as usize,
        )?;
        crate::plan::validation::bind_table_arguments(
            binder,
            &input,
            &self.exprs,
            self.args,
            self.settings,
            false,
        )?;
        let args = self.arguments()?;
        match (&scan.source, self.execution) {
            (TableScanSource::Series(_), TableExecution::Series(_))
                if (1..=3).contains(&args.len()) => {}
            (TableScanSource::Metadata(_), TableExecution::System(kind)) => {
                let source = binder.source()?;
                let valid = match kind {
                    SystemInput::TableName => args.len() == 1,
                    SystemInput::Constants => true,
                    SystemInput::None | SystemInput::Strategies => args.is_empty(),
                };
                if !valid
                    || args
                        .iter()
                        .any(|&arg| !source.expression(arg).is::<brew_expr::ConstantExpr>())
                {
                    return Err(Error::not_implemented(
                        "metadata scan requires constant arguments matching its declaration",
                    ));
                }
            }
            _ => return Err(Error::internal("invalid session scan execution or arity")),
        }
        Ok(())
    }

    /// Current positional arguments for series and metadata cursors.
    ///
    /// # Errors
    /// If the argument and setting counts disagree with the current roots.
    pub fn arguments(&self) -> Result<&[ExprRef]> {
        if self.exprs.len() != self.args.len as usize + self.settings.len as usize {
            return Err(Error::internal("invalid table function argument count"));
        }
        Ok(&self.exprs[..self.args.len as usize])
    }
}
