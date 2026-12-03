//! Physical scan/filter/project choices; runtime state belongs to the consuming backend.

use std::fmt::Write;

use brew_common::bounds::{Bound, Op};
use brew_common::{Error, LogicalType, Result};
use brew_expr::{ExprAccess, ExprRef};
use brew_plan::NodeRef;

use crate::{InputBindings, Schema};

/// A source in one preparation context, not a durable table or global snapshot identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceId(pub usize);

/// SQL spelling used by the temporary catalog resolver; R12 introduces source/snapshot identities.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableReference {
    /// Database name.
    pub catalog: String,
    /// Schema name.
    pub schema: String,
    /// Table name.
    pub table: String,
}

/// A source already resolved by the planning context, in output-column order.
#[derive(Debug, Clone)]
pub struct SourceBinding {
    /// Context-local source handle, acquired once by the planner.
    pub source: SourceId,
    /// Stored column for each output, or None for the existing file-row-number pseudo-column.
    pub columns: Vec<Option<usize>>,
}

/// A predicate applied by the chosen stored-table scan.
#[derive(Debug, Clone)]
pub struct ScanPredicate {
    /// Logical filter that owns its metrics and source range.
    pub logical: NodeRef,
    /// Original expression reference; its columns are read through `inputs`.
    pub predicate: ExprRef,
    /// Operator-scoped executable column bindings.
    pub inputs: InputBindings,
    /// Conservative zone tests in scan output order.
    pub tests: Vec<(usize, Op, Bound)>,
    /// Whether these tests cover the complete predicate.
    pub whole: bool,
    /// Exact tests for each top-level conjunct, when available.
    pub conjuncts: Vec<Option<Vec<(usize, Op, Bound)>>>,
}

/// A stored-table scan choice, with no cursor, reader, lock, scratch or code addresses.
#[derive(Debug, Clone)]
pub struct Scan {
    /// Source selected by the context.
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

/// The actual placement of a filter's row evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterMode {
    /// Evaluation runs in the stored scan immediately below this node.
    Scan,
    /// Evaluation runs as the original streaming filter.
    Stream,
}

/// Selected physical operations. Other relation families remain on the named R20 adapters.
#[derive(Debug, Clone)]
pub enum PhysicalNode {
    /// Scan with resolved source and column positions.
    Scan(Scan),
    /// Filter with fixed placement and an executable predicate view.
    Filter {
        /// Child physical node index.
        input: usize,
        /// Predicate in the original expression pools.
        predicate: ExprRef,
        /// Executable input references for this layout.
        inputs: InputBindings,
        /// Chosen evaluation placement.
        mode: FilterMode,
    },
    /// Streaming projection with fixed output order and expressions.
    Project {
        /// Child physical node index.
        input: usize,
        /// Executable projection roots in output order.
        exprs: Vec<ExprRef>,
        /// Executable input references for this layout.
        inputs: InputBindings,
    },
}

/// One operator's identity, choice and provided output layout.
#[derive(Debug, Clone)]
pub struct Operator {
    /// Source logical node, also used by existing metrics operator/pipeline IDs.
    pub logical: NodeRef,
    /// Selected operation and its child references.
    pub node: PhysicalNode,
    /// Actual fields and logical identities in output batch order.
    pub output: Schema,
}

/// A physical fragment in child-before-parent order, consumed by lowering without reselection.
///
/// Its descriptors own no expression pools or execution resources. Expressions refer to the
/// source pools supplied alongside it; InputBindings borrows that owner only while preparing.
/// Stored scans are finite. Ordering and vector representation remain unspecified until the
/// corresponding R20D/R21 rules can prove them; this fragment promises neither.
#[derive(Debug, Clone)]
pub struct PhysicalPlan {
    operators: Vec<Operator>,
}

impl PhysicalPlan {
    /// Construct and validate an executable fragment against its expression owner.
    ///
    /// # Errors
    /// If children, layouts, expression types or filter placement disagree.
    pub fn new(operators: Vec<Operator>, expressions: &impl ExprAccess) -> Result<Self> {
        let plan = Self { operators };
        plan.validate(expressions)?;
        Ok(plan)
    }

    /// Selected operators, in execution order.
    #[must_use]
    pub fn operators(&self) -> &[Operator] {
        &self.operators
    }

    /// Check structure and re-resolve expressions to detect a changed input layout.
    ///
    /// # Errors
    /// If an operator has an invalid child, output, expression, or stale slot binding.
    pub fn validate(&self, expressions: &impl ExprAccess) -> Result<()> {
        if self.operators.is_empty() {
            return Err(Error::internal("an empty physical fragment"));
        }
        for (at, operator) in self.operators.iter().enumerate() {
            let input = match &operator.node {
                PhysicalNode::Scan(scan) => {
                    if at != 0 || scan.binding.columns.len() != operator.output.width() {
                        return Err(Error::internal(
                            "physical scan layout does not match its source",
                        ));
                    }
                    if let Some(predicate) = &scan.predicate {
                        if expressions.expr_type(predicate.predicate) != &LogicalType::Boolean {
                            return Err(Error::internal("physical scan predicate is not BOOLEAN"));
                        }
                        validate_inputs(
                            expressions,
                            &[predicate.predicate],
                            &operator.output,
                            &predicate.inputs,
                        )?;
                    }
                    continue;
                }
                PhysicalNode::Filter { input, .. } | PhysicalNode::Project { input, .. } => *input,
            };
            if input.checked_add(1) != Some(at) {
                return Err(Error::internal(
                    "physical fragment child is not its preceding operator",
                ));
            }
            let schema = &self.operators[input].output;
            match &operator.node {
                PhysicalNode::Scan(_) => unreachable!(),
                PhysicalNode::Filter { predicate, inputs, mode, .. } => {
                    if &operator.output != schema
                        || expressions.expr_type(*predicate) != &LogicalType::Boolean
                    {
                        return Err(Error::internal(
                            "physical filter schema or predicate type is invalid",
                        ));
                    }
                    validate_inputs(expressions, &[*predicate], schema, inputs)?;
                    if *mode == FilterMode::Scan
                        && !matches!(&self.operators[input].node, PhysicalNode::Scan(scan)
                            if scan.predicate.as_ref().is_some_and(|p| p.logical == operator.logical && p.predicate == *predicate))
                    {
                        return Err(Error::internal(
                            "physical filter placement disagrees with its scan",
                        ));
                    }
                }
                PhysicalNode::Project { exprs, inputs, .. } => {
                    if exprs.len() != operator.output.width()
                        || exprs
                            .iter()
                            .zip(operator.output.fields())
                            .any(|(&expr, field)| expressions.expr_type(expr) != &field.ty)
                    {
                        return Err(Error::internal(
                            "physical projection schema does not match its expressions",
                        ));
                    }
                    validate_inputs(expressions, exprs, schema, inputs)?;
                }
            }
        }
        Ok(())
    }

    /// Explain these actual choices and their logical/physical source mapping.
    ///
    /// # Panics
    /// If the internal nonempty-fragment invariant established by construction is broken.
    #[must_use]
    pub fn explain(&self) -> String {
        let mut out = String::new();
        let fragment = self.operators.last().expect("a validated physical fragment").logical;
        for (id, operator) in self.operators.iter().enumerate().rev() {
            let name = match &operator.node {
                PhysicalNode::Scan(_) => "Scan",
                PhysicalNode::Filter { mode: FilterMode::Scan, .. } => "Filter (in Scan)",
                PhysicalNode::Filter { .. } => "Filter",
                PhysicalNode::Project { .. } => "Project",
            };
            let _ = writeln!(
                out,
                "{name} [fragment={fragment}, physical={id}, logical={}, columns={}]",
                operator.logical,
                operator.output.width()
            );
        }
        out
    }
}

fn validate_inputs(
    source: &impl ExprAccess,
    roots: &[ExprRef],
    schema: &Schema,
    bindings: &InputBindings,
) -> Result<()> {
    let expected = InputBindings::resolve(source, roots, schema)?;
    let actual = bindings.expressions(source);
    let resolved = expected.expressions(source);
    fn check(
        source: &impl ExprAccess,
        actual: &impl ExprAccess,
        expected: &impl ExprAccess,
        at: ExprRef,
    ) -> Result<()> {
        if actual.expr(at) != expected.expr(at) {
            return Err(Error::internal(
                "physical expression binding is stale for its input layout",
            ));
        }
        let mut result = Ok(());
        source.for_each_operand(at, &mut |child| {
            if result.is_ok() {
                result = check(source, actual, expected, child);
            }
        });
        result
    }
    for &root in roots {
        check(source, &actual, &resolved, root)?;
    }
    Ok(())
}
