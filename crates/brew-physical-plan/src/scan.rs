//! Stored scan choices and their common node contract.

use crate::{Boundedness, OperatorContext, PhysicalOperator, Properties, Schema};
use crate::{ScanPredicate, SourceBinding, TableReference};
use brew_common::bounds::{Bound, Op};
use brew_common::{Error, LogicalType, Result};
use brew_expr::ExprRef;
use std::sync::Arc;

/// A stored-table scan choice, with no cursor, reader, lock, scratch or code addresses.
#[derive(Debug, Clone)]
pub struct Scan {
    /// Actual fields and column identities in scan output order.
    pub output: Schema,
    /// Resolved source and stored projection.
    pub binding: SourceBinding,
    /// Name retained for diagnostics, never resolved again by lowering.
    pub table: TableReference,
    /// Bound relation index used by the existing runtime-filter protocol.
    pub index: u32,
    /// Zone tests selected during physical planning.
    pub pruning: Vec<(usize, Op, Bound)>,
    /// LIKE needles selected during physical planning.
    pub needles: Vec<(usize, Vec<u8>)>,
    /// A filter physically fused into this scan, if chosen.
    pub predicate: Option<ScanPredicate>,
}

impl PhysicalOperator for Scan {
    fn name(&self) -> &str {
        "Scan"
    }
    fn inputs(&self) -> &[usize] {
        &[]
    }
    fn schema(&self) -> &Schema {
        &self.output
    }
    fn properties(&self) -> Properties {
        Properties { boundedness: Boundedness::Finite }
    }
    fn expressions(&self) -> &[ExprRef] {
        self.predicate.as_ref().map_or(&[], |p| std::slice::from_ref(&p.predicate))
    }
    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        if self.binding.columns.len() != self.output.width() {
            return Err(Error::internal("physical scan layout does not match its source"));
        }
        if let Some(predicate) = &self.predicate {
            if context.expressions.expr_type(predicate.predicate) != &LogicalType::Boolean {
                return Err(Error::internal("physical scan predicate is not BOOLEAN"));
            }
            context.expressions.validate(
                &[predicate.predicate],
                &self.output,
                &predicate.inputs,
            )?;
        }
        Ok(())
    }
    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !inputs.is_empty() {
            return Err(Error::internal("physical scan cannot have inputs"));
        }
        self.with_new_expressions(self.expressions(), context)
    }
    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let mut scan = self.clone();
        match (&mut scan.predicate, roots) {
            (None, []) => {}
            (Some(predicate), [expr]) => {
                if *expr != predicate.predicate {
                    // Bounds, LIKE needles and complete-predicate proofs refer to the old root.
                    scan.pruning.clear();
                    scan.needles.clear();
                    predicate.tests.clear();
                    predicate.whole = false;
                    predicate.conjuncts.clear();
                    predicate.predicate = *expr;
                }
                predicate.inputs = context.expressions.bind(roots, &scan.output)?;
            }
            _ => return Err(Error::internal("physical scan predicate rewrite changed its arity")),
        }
        scan.validate(context)?;
        Ok(Arc::new(scan))
    }
}
