//! Late materialization for a stream of row ordinals.
mod storage;
mod stream;
use crate::TableReference;
use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};
use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef};
use std::sync::Arc;
pub use storage::CatalogRows;

/// Storage to read after the child has selected row ordinals.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FetchTarget {
    /// File storage was bound for this exact path argument list.
    File {
        /// Original arguments in the expression pool.
        args: brew_expr::Slice,
    },
    /// A catalog relation resolved against the execution snapshot.
    Catalog(TableReference),
}

/// A unary transform that reads columns in the input's row order.
#[derive(Debug, Clone)]
pub struct Fetch {
    /// Child physical node carrying row ordinals.
    pub input: usize,
    /// Table index introduced for fetched columns.
    pub index: u32,
    /// Where row ordinals are resolved.
    pub target: FetchTarget,
    /// Columns supplied by storage, with their own output bindings.
    pub fetched: BoundSchema,
    /// Keep the input columns before the fetched columns.
    pub keep_input: bool,
    /// Input expression holding the `BIGINT` row ordinal.
    pub row: ExprRef,
    /// Owned expressions (args + row).
    pub exprs: Vec<ExprRef>,
    /// Output layout.
    pub output: BoundSchema,
    /// Output properties.
    pub provided: Properties,
}

impl Fetch {
    pub(crate) fn output_for(&self, input: &BoundSchema) -> BoundSchema {
        if self.keep_input {
            BoundSchema::concat(input, &self.fetched)
        } else {
            self.fetched.clone()
        }
    }
}

impl PhysicalOperator for Fetch {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::STREAM)
    }

    fn prepare_state_for_query<'q>(
        self: Arc<Self>,
        ctx: &crate::PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
    ) -> Result<crate::OperatorStates<'q>> {
        let fetch = stream::FetchStream::bind(&self, ctx, resources)?;
        Ok(crate::OperatorStates::stream(Arc::new(fetch)))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_fetch(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Streaming
    }

    fn name(&self) -> &str {
        "Fetch"
    }

    fn inputs(&self) -> &[usize] {
        std::slice::from_ref(&self.input)
    }

    fn schema(&self) -> &BoundSchema {
        &self.output
    }

    fn properties(&self) -> Properties {
        self.provided
    }

    fn expressions(&self) -> &[ExprRef] {
        &self.exprs
    }

    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        let input = context.input(self.input)?;
        let child = input.output();
        if self.provided != input.node.properties() {
            return Err(Error::internal("physical Fetch properties disagree with its input"));
        }
        let Some((&row, args)) = self.exprs.split_last() else {
            return Err(Error::internal("missing fetch ordinal"));
        };
        if row != self.row
            || context.expressions.expr_type(row) != &brew_common::LogicalType::BigInt
        {
            return Err(Error::internal("physical Fetch requires a BIGINT row ordinal"));
        }
        context.expressions.bind(&[row], child)?;
        match self.target {
            FetchTarget::File { args: original } => {
                if args != context.expressions.source()?.expr_list(original) {
                    return Err(Error::not_implemented(
                        "changing the bound Fetch file requires replanning",
                    ));
                }
                context.expressions.bind(args, &BoundSchema::empty())?;
            }
            FetchTarget::Catalog(_) if !args.is_empty() => {
                return Err(Error::internal("catalog Fetch has file arguments"));
            }
            FetchTarget::Catalog(_) => {}
        }
        crate::plan::validation::validate_output(
            &self.fetched,
            &BoundSchema::empty(),
            self.index,
            self.fetched.width(),
        )?;
        if self.output != self.output_for(child) {
            return Err(Error::internal(
                "physical Fetch output disagrees with the input and fetched columns",
            ));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let input = single_input(inputs)?;
        let child = context.input(input)?;
        let mut updated = self.clone();
        updated.input = input;
        updated.output = self.output_for(child.output());
        updated.provided = child.node.properties();
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical Fetch expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.row = *roots.last().ok_or_else(|| Error::internal("missing fetch ordinal"))?;
        updated.exprs = roots.to_vec();
        updated.validate(context)?;
        Ok(Arc::new(updated))
    }
}
