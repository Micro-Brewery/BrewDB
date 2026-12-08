//! Physical scan descriptor backed by any [`DataSource`] (native, memory, Parquet, CSV, system).

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_storage::datasource::DataSource;
use brew_expr::{ColumnBinding, ExprRef};

use crate::{Boundedness, OperatorContext, PhysicalOperator, PhysicalRole, Properties, Schema};

/// Physical leaf scan over an abstract [`DataSource`].
#[derive(Debug, Clone)]
pub struct DataSourceScan {
    source: Arc<dyn DataSource>,
    table_index: u32,
    output: Schema,
    provided: Properties,
}

impl DataSourceScan {
    /// Creates a physical scan node backed by `source`, assigning column bindings under `table_index`.
    ///
    /// # Errors
    ///
    /// Returns an error if the source schema is invalid.
    pub fn new(source: Arc<dyn DataSource>, table_index: u32) -> Result<Self> {
        let fields = source.schema().to_vec();
        let bindings = (0..fields.len())
            .map(|col| {
                ColumnBinding::new(table_index, u32::try_from(col).unwrap_or(u32::MAX))
            })
            .collect();
        let output = Schema::new(fields, bindings)?;
        Ok(Self {
            source,
            table_index,
            output,
            provided: Properties { boundedness: Boundedness::Finite },
        })
    }

    /// Returns the underlying [`DataSource`].
    #[must_use]
    pub fn source(&self) -> &Arc<dyn DataSource> {
        &self.source
    }

    /// Returns the logical table index bound to this scan's output columns.
    #[must_use]
    pub const fn table_index(&self) -> u32 {
        self.table_index
    }
}

impl PhysicalOperator for DataSourceScan {
    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_data_source_scan(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Source
    }

    fn explain_detail(&self) -> Option<String> {
        Some(self.source.name().to_owned())
    }

    fn name(&self) -> &str {
        "DataSourceScan"
    }

    fn source_name(&self) -> Option<&str> {
        Some(self.source.name())
    }

    fn inputs(&self) -> &[usize] {
        &[]
    }

    fn schema(&self) -> &Schema {
        &self.output
    }

    fn properties(&self) -> Properties {
        self.provided
    }

    fn expressions(&self) -> &[ExprRef] {
        &[]
    }

    fn validate(&self, _context: &OperatorContext<'_>) -> Result<()> {
        if self.output.width() != self.source.schema().len() {
            return Err(Error::internal("DataSourceScan schema width disagrees with DataSource"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !inputs.is_empty() {
            return Err(Error::internal("DataSourceScan takes no inputs"));
        }
        Ok(Arc::new(self.clone()))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !roots.is_empty() {
            return Err(Error::internal("DataSourceScan owns no expressions"));
        }
        Ok(Arc::new(self.clone()))
    }
}
