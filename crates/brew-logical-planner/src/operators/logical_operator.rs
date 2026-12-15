//! The logical operator contract, independent of concrete relation families.

use crate::plan::{NodeRef, Plan};
use brew_common::{Result, Span};
use std::any::Any;
use std::fmt::Debug;

/// How an operator introduces or propagates visible table indices for optimizer scope analysis.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableVisibility {
    /// Introduces `index` and hides child table indices (`TableScan`, `Project`, `Aggregate`, `SetOp`).
    Replace(u32),
    /// Keeps visible tables from `input` and adds `index` (`Window`, `LateralFunction`).
    Append { input: NodeRef, index: u32 },
    /// Propagates visible tables from one child (`MaterializedCte` body).
    ForwardOne(NodeRef),
    /// Propagates visible tables from all `self.inputs()` (`Filter`, `Join`, `Sort`, `Dummy`).
    ForwardAll,
}

/// Where a directly held expression is evaluated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpressionScope {
    /// A scalar expression; nested aggregate/window calls are invalid.
    Scalar,
    /// An aggregate call at the root of an aggregate output.
    Aggregate,
    /// A window call at the root of a window output.
    Window,
}

/// A directly held expression and the evaluation position in which it is legal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpressionRoot {
    /// The bound expression in the owning plan's arena.
    pub expression: crate::plan::ExprRef,
    /// Whether this root is scalar, an aggregate output or a window output.
    pub scope: ExpressionScope,
}

/// Clone and trait-object coercion support for [`LogicalOperator`], without per-node allocation.
#[doc(hidden)]
pub trait CloneOperator {
    /// Clone this concrete value behind an owned trait object.
    fn clone_operator(&self) -> Box<dyn LogicalOperator>;
    /// Coerce `&self` to `&dyn LogicalOperator` for default visitor dispatch.
    fn as_operator(&self) -> &dyn LogicalOperator;
    /// Move an owned snapshot into the target plan's typed arena.
    fn insert_owned(self: Box<Self>, plan: &mut Plan, span: Span) -> NodeRef;
}
impl<T: LogicalOperator + Clone> CloneOperator for T {
    fn clone_operator(&self) -> Box<dyn LogicalOperator> {
        Box::new(self.clone())
    }
    fn as_operator(&self) -> &dyn LogicalOperator {
        self
    }
    fn insert_owned(self: Box<Self>, plan: &mut Plan, span: Span) -> NodeRef {
        plan.insert_operator(*self, span)
    }
}

/// Compile-time exhaustive visitor over all 27 built-in [`LogicalOperator`] types plus extensions.
///
/// Built-in operators dispatch statically to their typed `visit_*` method via
/// [`LogicalOperator::accept`] without `Any::downcast_ref` ladders or rule-table scans.
/// Out-of-crate custom [`LogicalOperator`] implementations automatically route to
/// [`Self::visit_extension`].
pub trait LogicalOperatorVisitor {
    fn visit_table_scan(&mut self, op: &super::TableScan);
    fn visit_filter(&mut self, op: &super::Filter);
    fn visit_project(&mut self, op: &super::Project);
    fn visit_dummy(&mut self, op: &super::Dummy);
    fn visit_explain(&mut self, op: &super::Explain);
    fn visit_insert(&mut self, op: &super::Insert);
    fn visit_chunk_scan(&mut self, op: &super::ChunkScan);
    fn visit_values(&mut self, op: &super::Values);
    fn visit_limit(&mut self, op: &super::Limit);
    fn visit_limit_percent(&mut self, op: &super::LimitPercent);
    fn visit_limit_ties(&mut self, op: &super::LimitTies);
    fn visit_sort(&mut self, op: &super::Sort);
    fn visit_top_n(&mut self, op: &super::TopN);
    fn visit_distinct(&mut self, op: &super::Distinct);
    fn visit_aggregate(&mut self, op: &super::Aggregate);
    /// Visits a multi-set aggregation; visitors without a family-specific rule keep it opaque.
    fn visit_grouping_sets(&mut self, op: &super::GroupingSets) {
        self.visit_extension(op);
    }
    fn visit_consistent(&mut self, op: &super::Consistent);
    fn visit_join(&mut self, op: &super::Join);
    fn visit_cross_product(&mut self, op: &super::CrossProduct);
    fn visit_link_join(&mut self, op: &super::LinkJoin);
    fn visit_dependent_join(&mut self, op: &super::DependentJoin);
    fn visit_window(&mut self, op: &super::Window);
    fn visit_set_op(&mut self, op: &super::SetOp);
    fn visit_lateral_function(&mut self, op: &super::LateralFunction);
    fn visit_materialized_cte(&mut self, op: &super::MaterializedCte);
    fn visit_cte_scan(&mut self, op: &super::CteScan);
    fn visit_recursive_cte(&mut self, op: &super::RecursiveCte);
    fn visit_fetch(&mut self, op: &super::Fetch);
    fn visit_table_fetch(&mut self, op: &super::TableFetch);
    fn visit_extension(&mut self, op: &dyn LogicalOperator);
}

/// A bound logical relation; execution belongs to the physical operator layer.
pub trait LogicalOperator: Any + Debug + Send + Sync + CloneOperator {
    /// Dispatch this operator to a [`LogicalOperatorVisitor`].
    ///
    /// Built-in operators override this to call their typed `visit_*` method; custom out-of-crate
    /// operators inherit this default and route directly to [`LogicalOperatorVisitor::visit_extension`].
    fn accept(&self, visitor: &mut dyn LogicalOperatorVisitor) {
        visitor.visit_extension(self.as_operator());
    }
    /// Canonical textual name. Type identity, not this name, identifies concrete types.
    fn keyword(&self) -> &'static str;
    /// Number of inputs. There is no fixed limit on a relation's arity.
    fn arity(&self) -> usize;
    /// Input at a position in semantic order; `None` outside `0..arity()`.
    fn input(&self, position: usize) -> Option<NodeRef>;
    /// The binding index introduced by this relation, when it introduces columns.
    fn table_index(&self) -> Option<u32>;
    /// How this operator introduces or propagates visible table indices for scope analysis.
    ///
    /// Defaults to [`TableVisibility::Replace`] when [`Self::table_index`] is `Some`, and
    /// [`TableVisibility::ForwardAll`] otherwise. Operators that append columns (`Window`,
    /// `LateralFunction`) or hide one input (`MaterializedCte`) override this method.
    fn table_visibility(&self) -> TableVisibility {
        match self.table_index() {
            Some(index) => TableVisibility::Replace(index),
            None => TableVisibility::ForwardAll,
        }
    }
    /// Whether this operator has the same concrete type and bound fields.
    fn equals(&self, other: &dyn LogicalOperator) -> bool;
    /// Replace inputs without changing their semantic order.
    ///
    /// # Errors
    /// If the replacement has the wrong arity.
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()>;
    /// Check this relation's fields and pool references after generic input ordering checks.
    ///
    /// # Errors
    /// If this relation is malformed.
    fn validate(&self, plan: &Plan, reference: NodeRef) -> Result<()>;
    /// Print this operator's own arguments in the logical EXPLAIN format.
    /// The common printer writes the keyword, indentation and displayed children.
    ///
    /// # Errors
    /// If the destination cannot be written.
    fn print(&self, plan: &Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result;
    /// Visit relations displayed beneath this operator, in diagnostic order.
    ///
    /// Usually these are the relational inputs. An operator that retains other relation
    /// references can include them without making them ordinary optimizer inputs.
    ///
    /// # Panics
    /// If an implementation omits an input inside its reported arity.
    fn visit_explain_inputs(&self, _plan: &Plan, visit: &mut dyn FnMut(NodeRef)) {
        for position in 0..self.arity() {
            visit(self.input(position).expect("input position below arity"));
        }
    }
    /// Visit each directly held expression, in field order, with its evaluation scope.
    fn visit_expressions(
        &self,
        plan: &Plan,
        visit: &mut dyn FnMut(crate::plan::ExprRef, ExpressionScope),
    );
    /// Rewrite directly held expression roots, retaining unchanged pool slices.
    /// Rewriters must preserve types and the expression's evaluation scope.
    fn rewrite_expressions(
        &mut self,
        plan: &mut Plan,
        rewrite: &mut dyn FnMut(&mut Plan, crate::plan::ExprRef) -> crate::plan::ExprRef,
    );
    /// Every output column's binding and logical type, in semantic output order.
    /// The plan must have valid pool references and acyclic inputs.
    fn output_columns(
        &self,
        plan: &Plan,
    ) -> Vec<(crate::plan::ColumnBinding, brew_common::LogicalType)>;
    /// Performance choices this relation uses; extensions with no configurable choices use none.
    fn seams(&self) -> &'static [brew_common::seam::SeamId] {
        &[]
    }
    /// Whether this relation is a leaf source with no relational inputs.
    fn is_leaf(&self) -> bool {
        self.arity() == 0
    }
    /// Whether this operator preserves the row ordering of its primary input.
    fn preserves_order(&self) -> bool {
        false
    }
    /// Whether this operator emits exactly one output row per input row (no filtering, expansion,
    /// or grouping).
    fn preserves_row_count(&self) -> bool {
        false
    }
    /// Whether predicates above this operator may be considered for filter pushdown through or
    /// into this operator.
    fn supports_filter_pushdown(&self) -> bool {
        false
    }
}

impl dyn LogicalOperator + '_ {
    /// Snapshot input identities so callers may rewrite the plan while walking them.
    /// Built-in unary and binary relations need no allocation; wider extension relations use a tail.
    ///
    /// # Panics
    /// If an implementation reports an arity but omits an input inside that range.
    pub fn inputs(&self) -> impl DoubleEndedIterator<Item = NodeRef> + Clone + use<> {
        let count = self.arity();
        let mut inline = [None; 2];
        for (position, slot) in inline.iter_mut().enumerate().take(count) {
            *slot = Some(self.input(position).expect("input position below arity"));
        }
        let tail: Vec<_> = (2..count)
            .map(|position| self.input(position).expect("input position below arity"))
            .collect();
        inline.into_iter().flatten().chain(tail)
    }
    /// Whether this operator has a concrete relation type.
    pub fn is<T: LogicalOperator>(&self) -> bool {
        (self as &dyn Any).is::<T>()
    }
    /// Access the catalog payload only for this kind of scan.
    pub fn catalog_scan(&self) -> Option<&super::CatalogScan> {
        match self.downcast_ref::<super::TableScan>()? {
            super::TableScan::Catalog(scan) => Some(scan),
            _ => None,
        }
    }

    /// Access the catalog payload only for this kind of scan.
    pub fn catalog_scan_mut(&mut self) -> Option<&mut super::CatalogScan> {
        match self.downcast_mut::<super::TableScan>()? {
            super::TableScan::Catalog(scan) => Some(scan),
            _ => None,
        }
    }

    /// Access the function payload only for this kind of scan.
    pub fn function_scan(&self) -> Option<&super::TableFunction> {
        match self.downcast_ref::<super::TableScan>()? {
            super::TableScan::Function(scan) => Some(scan),
            _ => None,
        }
    }

    /// Access the function payload only for this kind of scan.
    pub fn function_scan_mut(&mut self) -> Option<&mut super::TableFunction> {
        match self.downcast_mut::<super::TableScan>()? {
            super::TableScan::Function(scan) => Some(scan),
            _ => None,
        }
    }

    /// Inspect a concrete relation at a node-specific semantic rule.
    pub fn downcast_ref<T: LogicalOperator>(&self) -> Option<&T> {
        (self as &dyn Any).downcast_ref::<T>()
    }
    /// Modify a concrete relation at a node-specific semantic rule.
    pub fn downcast_mut<T: LogicalOperator>(&mut self) -> Option<&mut T> {
        (self as &mut dyn Any).downcast_mut::<T>()
    }
    /// An owned mutable snapshot used when rewriting also needs the plan's pools.
    pub fn snapshot(&self) -> Box<dyn LogicalOperator> {
        self.clone_operator()
    }
}
impl PartialEq for dyn LogicalOperator {
    fn eq(&self, other: &Self) -> bool {
        self.equals(other)
    }
}
impl<T: LogicalOperator> PartialEq<T> for dyn LogicalOperator {
    fn eq(&self, other: &T) -> bool {
        self.equals(other)
    }
}
impl Clone for Box<dyn LogicalOperator> {
    fn clone(&self) -> Self {
        (**self).clone_operator()
    }
}
