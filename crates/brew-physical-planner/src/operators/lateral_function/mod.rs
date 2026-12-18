//! Correlated table functions.

mod jsonwalk;
mod series;
mod unnest;
use self::{jsonwalk::LateralJson, series::LateralSeries, unnest::LateralUnnest};
use brew_functions::table::TableExecution;
use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef, Slice, StrRef};

use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};

/// Physical lateral table-function operator (`LateralFunction`: `unnest`, `json_each`, `range(t.n)`).
#[derive(Debug, Clone)]
pub struct LateralFunction {
    /// Child physical node.
    pub input: usize,
    /// Table index introduced by the lateral function's columns.
    pub index: u32,
    /// Canonical lowercase function name token.
    pub function: StrRef,
    /// Implementation chosen at binding.
    pub execution: TableExecution,
    /// Human-readable function name for EXPLAIN.
    pub function_name: String,
    /// Positional argument expressions slice.
    pub args: Slice,
    /// Named option keys slice.
    pub options: Slice,
    /// Named option value expressions slice.
    pub settings: Slice,
    /// Output columns slice appended after input columns.
    pub columns: Slice,
    /// Whether `WITH ORDINALITY` is active.
    pub ordinality: bool,
    /// All argument and setting expression roots.
    pub exprs: Vec<ExprRef>,
    /// Output layout (input columns followed by function output columns).
    pub output: BoundSchema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for LateralFunction {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        match self.execution {
            TableExecution::ExpandList
            | TableExecution::JsonWalk { .. }
            | TableExecution::Series(_) => Ok(crate::ExecutionCapabilities::STREAM),
            _ => Err(Error::internal("unexpected execution for lateral function")),
        }
    }

    fn prepare_state_for_query<'q>(
        self: Arc<Self>,
        ctx: &crate::PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
    ) -> Result<crate::OperatorStates<'q>> {
        let plan = ctx.plan;
        let input = ctx.input(0)?;
        let args = self
            .exprs
            .get(..self.args.len as usize)
            .ok_or_else(|| Error::internal("invalid lateral argument count"))?;
        let (stream, schema): (Arc<dyn brew_pipeline::GlobalOperatorState>, BoundSchema) =
            match self.execution {
                TableExecution::ExpandList => {
                    let op = LateralUnnest::new(
                        plan,
                        input,
                        self.index,
                        args,
                        self.columns,
                        self.ordinality,
                        resources.cancel,
                    )?
                    .in_session(ctx.session);
                    let schema = op.schema().clone();
                    (Arc::new(op), schema)
                }
                TableExecution::JsonWalk { recursive } => {
                    let op = LateralJson::new(
                        plan,
                        input,
                        self.index,
                        (&self.function_name, recursive),
                        args,
                        self.columns,
                        self.ordinality,
                        resources.cancel,
                    )?
                    .in_session(ctx.session);
                    let schema = op.schema().clone();
                    (Arc::new(op), schema)
                }
                TableExecution::Series(spec) => {
                    let op = LateralSeries::new(
                        plan,
                        input,
                        self.index,
                        spec,
                        args,
                        self.columns,
                        self.ordinality,
                        resources.cancel,
                    )?
                    .in_session(ctx.session);
                    let schema = op.schema().clone();
                    (Arc::new(op), schema)
                }
                _ => return Err(Error::internal("unexpected execution for lateral function")),
            };
        if schema != self.output {
            return Err(Error::internal("lateral function layout disagrees with plan"));
        }
        Ok(crate::OperatorStates::stream(stream))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_lateral_function(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Streaming
    }

    fn name(&self) -> &str {
        "LateralFunction"
    }

    fn execution_name(&self) -> &str {
        match self.execution {
            TableExecution::ExpandList => "Unnest",
            TableExecution::JsonWalk { .. } => "JsonWalk",
            TableExecution::Series(_) => "Series",
            _ => self.name(),
        }
    }

    fn source_name(&self) -> Option<&str> {
        (self.execution != TableExecution::ExpandList).then_some(&self.function_name)
    }

    fn explain_detail(&self) -> Option<String> {
        Some(self.function_name.clone())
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
        let child = context.input(self.input)?;
        let width = self.columns.len.checked_sub(u32::from(self.ordinality));
        let valid = match self.execution {
            TableExecution::Series(_) => (1..=3).contains(&self.args.len) && width == Some(1),
            TableExecution::ExpandList => width == Some(self.args.len),
            TableExecution::JsonWalk { .. } => (1..=2).contains(&self.args.len),
            _ => false,
        };
        if self.provided != child.node.properties()
            || self.settings.len != self.options.len
            || !valid
        {
            return Err(Error::internal(
                "invalid physical LateralFunction properties or arguments",
            ));
        }
        crate::plan::validation::validate_output(
            &self.output,
            child.output(),
            self.index,
            self.columns.len as usize,
        )?;
        crate::plan::validation::bind_table_arguments(
            context.expressions,
            child.output(),
            &self.exprs,
            self.args,
            self.settings,
            false,
        )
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
        updated.provided = child.node.properties();
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal(
                "physical LateralFunction expression rewrite changed arity",
            ));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        updated.validate(context)?;
        Ok(Arc::new(updated))
    }
}
