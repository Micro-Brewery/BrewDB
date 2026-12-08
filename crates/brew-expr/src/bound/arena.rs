//! Owned expression storage shared by binding, rewriting and execution preparation.

use std::any::{Any, TypeId};
use std::collections::{BTreeMap, HashMap};
use std::fmt::Debug;

use brew_common::{Error, LogicalType, Result, Span, Value};

use super::{
    AggregateExpr, Arm, CaseExpr, CastExpr, ColumnBinding, ColumnExpr, CompareExpr,
    ConjunctionExpr, ConstantExpr, ExprAccess, ExprRef, Expression, FunctionExpr, InputExpr,
    LambdaExpr, LambdaParamExpr, Slice, SortKey, StrRef, ValueRef, WindowExpr,
};

/// Input accepted by [`ExprArena::add_expression`]; owned trait objects are unpacked into
/// concrete typed pools.
#[doc(hidden)]
pub trait InsertExpression {
    /// Insert the concrete expression with its return type and source range.
    fn insert(self, arena: &mut ExprArena, ty: LogicalType, span: Span) -> ExprRef;
}

impl<T: Expression + Clone> InsertExpression for T {
    fn insert(self, arena: &mut ExprArena, ty: LogicalType, span: Span) -> ExprRef {
        arena.insert_expression(self, ty, span)
    }
}

impl InsertExpression for Box<dyn Expression> {
    fn insert(self, arena: &mut ExprArena, ty: LogicalType, span: Span) -> ExprRef {
        self.insert_owned(arena, ty, span)
    }
}

const BUILTIN_POOL_COUNT: u16 = 12;

#[derive(Debug, Clone, Copy)]
struct ExprSlot {
    pool: u16,
    at: u32,
}

trait ExtPool: Debug + Send + Sync {
    fn clone_pool(&self) -> Box<dyn ExtPool>;
    fn as_any_mut(&mut self) -> &mut dyn Any;
    fn get(&self, at: usize) -> &dyn Expression;
    fn get_mut(&mut self, at: usize) -> &mut dyn Expression;
}

#[derive(Debug, Clone)]
struct TypedExtPool<T> {
    values: Vec<T>,
}

impl<T: Expression + Clone> ExtPool for TypedExtPool<T> {
    fn clone_pool(&self) -> Box<dyn ExtPool> {
        Box::new(self.clone())
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn get(&self, at: usize) -> &dyn Expression {
        &self.values[at]
    }

    fn get_mut(&mut self, at: usize) -> &mut dyn Expression {
        &mut self.values[at]
    }
}

#[derive(Debug, Default)]
struct ExtExprPools {
    pools: Vec<Box<dyn ExtPool>>,
    types: HashMap<TypeId, u16>,
}

impl Clone for ExtExprPools {
    fn clone(&self) -> Self {
        Self {
            pools: self.pools.iter().map(|pool| pool.clone_pool()).collect(),
            types: self.types.clone(),
        }
    }
}

/// Heterogeneous expressions stored in contiguous pools of concrete values.
///
/// The 12 built-in bound expression structs live in direct typed `Vec<T>` fields with zero
/// `HashMap` lookups and zero per-node heap allocations. Custom extension [`Expression`] types
/// live in lazily allocated contiguous `TypedExtPool<T>` vectors.
#[derive(Debug, Clone, Default)]
struct ExpressionPool {
    nodes: Vec<ExprSlot>,
    columns: Vec<ColumnExpr>,
    inputs: Vec<InputExpr>,
    constants: Vec<ConstantExpr>,
    casts: Vec<CastExpr>,
    compares: Vec<CompareExpr>,
    conjunctions: Vec<ConjunctionExpr>,
    functions: Vec<FunctionExpr>,
    aggregates: Vec<AggregateExpr>,
    windows: Vec<WindowExpr>,
    cases: Vec<CaseExpr>,
    lambdas: Vec<LambdaExpr>,
    lambda_params: Vec<LambdaParamExpr>,
    ext: Option<Box<ExtExprPools>>,
}

macro_rules! push_builtin_expr {
    ($pool:expr, $val_opt:expr, $tag:expr, $field:ident, $ty:ty) => {
        if TypeId::of::<T>() == TypeId::of::<$ty>() {
            let value = $val_opt.take().expect("checked type");
            let concrete = *(&value as &dyn Any).downcast_ref::<$ty>().expect("checked type");
            let at = u32::try_from($pool.$field.len())
                .expect("expression pool length fits u32");
            $pool.$field.push(concrete);
            return ExprSlot { pool: $tag, at };
        }
    };
}

impl ExpressionPool {
    fn len(&self) -> usize {
        self.nodes.len()
    }

    #[inline]
    fn store<T: Expression + Clone>(&mut self, value: T) -> ExprSlot {
        let mut slot = Some(value);
        push_builtin_expr!(self, slot, 0, columns, ColumnExpr);
        push_builtin_expr!(self, slot, 1, inputs, InputExpr);
        push_builtin_expr!(self, slot, 2, constants, ConstantExpr);
        push_builtin_expr!(self, slot, 3, casts, CastExpr);
        push_builtin_expr!(self, slot, 4, compares, CompareExpr);
        push_builtin_expr!(self, slot, 5, conjunctions, ConjunctionExpr);
        push_builtin_expr!(self, slot, 6, functions, FunctionExpr);
        push_builtin_expr!(self, slot, 7, aggregates, AggregateExpr);
        push_builtin_expr!(self, slot, 8, windows, WindowExpr);
        push_builtin_expr!(self, slot, 9, cases, CaseExpr);
        push_builtin_expr!(self, slot, 10, lambdas, LambdaExpr);
        push_builtin_expr!(self, slot, 11, lambda_params, LambdaParamExpr);
        self.store_ext(slot.expect("non-builtin expression"))
    }

    #[cold]
    fn store_ext<T: Expression + Clone>(&mut self, value: T) -> ExprSlot {
        let ext = self.ext.get_or_insert_with(Default::default);
        let pool = *ext.types.entry(TypeId::of::<T>()).or_insert_with(|| {
            let id = u16::try_from(BUILTIN_POOL_COUNT as usize + ext.pools.len())
                .expect("expression pool count fits u16");
            ext.pools.push(Box::new(TypedExtPool::<T> { values: Vec::new() }));
            id
        });
        let ext_idx = (pool - BUILTIN_POOL_COUNT) as usize;
        let values = ext.pools[ext_idx]
            .as_any_mut()
            .downcast_mut::<TypedExtPool<T>>()
            .expect("type-indexed extension expression pool");
        let at = u32::try_from(values.values.len()).expect("expression pool length fits u32");
        values.values.push(value);
        ExprSlot { pool, at }
    }

    #[inline]
    fn push<T: Expression + Clone>(&mut self, value: T) -> ExprRef {
        let slot = self.store(value);
        let id = u32::try_from(self.nodes.len())
            .expect("a plan arena cannot hold four billion entries");
        self.nodes.push(slot);
        id
    }

    #[inline]
    fn get(&self, at: usize) -> &dyn Expression {
        let slot = self.nodes[at];
        let idx = slot.at as usize;
        match slot.pool {
            0 => &self.columns[idx],
            1 => &self.inputs[idx],
            2 => &self.constants[idx],
            3 => &self.casts[idx],
            4 => &self.compares[idx],
            5 => &self.conjunctions[idx],
            6 => &self.functions[idx],
            7 => &self.aggregates[idx],
            8 => &self.windows[idx],
            9 => &self.cases[idx],
            10 => &self.lambdas[idx],
            11 => &self.lambda_params[idx],
            other => {
                let ext = self.ext.as_deref().expect("extension expression pool present");
                ext.pools[(other - BUILTIN_POOL_COUNT) as usize].get(idx)
            }
        }
    }

    #[inline]
    fn get_mut(&mut self, at: usize) -> &mut dyn Expression {
        let slot = self.nodes[at];
        let idx = slot.at as usize;
        match slot.pool {
            0 => &mut self.columns[idx],
            1 => &mut self.inputs[idx],
            2 => &mut self.constants[idx],
            3 => &mut self.casts[idx],
            4 => &mut self.compares[idx],
            5 => &mut self.conjunctions[idx],
            6 => &mut self.functions[idx],
            7 => &mut self.aggregates[idx],
            8 => &mut self.windows[idx],
            9 => &mut self.cases[idx],
            10 => &mut self.lambdas[idx],
            11 => &mut self.lambda_params[idx],
            other => {
                let ext = self.ext.as_deref_mut().expect("extension expression pool present");
                ext.pools[(other - BUILTIN_POOL_COUNT) as usize].get_mut(idx)
            }
        }
    }
}

/// Bound expressions and their parallel types, source spans, constants and list pools.
///
/// One owner holds every pool. Built-in typed expressions (`ColumnExpr`, `CompareExpr`,
/// `FunctionExpr`, ...) and custom [`Expression`] extensions live in contiguous typed pools
/// without per-node heap allocations. A relational plan embeds this arena and uses its interned
/// strings, expression lists and ordering keys directly, so moving expressions between layers
/// requires no conversion or per-node allocation. Cloning keeps indices stable and shares
/// function leases.
#[derive(Debug, Clone, Default)]
pub struct ExprArena {
    exprs: ExpressionPool,
    has_input_slots: bool,
    expr_spans: Vec<Span>,
    types: Vec<LogicalType>,
    values: Vec<Value>,
    strings: Vec<String>,
    functions: BTreeMap<StrRef, crate::function::BoundFunction>,
    function_version: Option<u64>,
    expr_lists: Vec<ExprRef>,
    name_lists: Vec<StrRef>,
    sort_keys: Vec<SortKey>,
    arms: Vec<Arm>,
}

impl ExprArena {
    /// Registry version selected before binding, including calls later folded to constants.
    #[must_use]
    pub fn function_version(&self) -> Option<u64> {
        self.function_version
    }

    /// Attach the binding environment's version before building expressions.
    pub fn set_function_version(&mut self, version: u64) {
        self.function_version = Some(version);
    }

    /// Attach an already selected implementation to an arena-local identity token.
    pub fn bind_function(&mut self, function: crate::function::BoundFunction) -> StrRef {
        let name = self.intern(&function.id().execution_key());
        self.functions.insert(name, function);
        name
    }

    /// Read a bound implementation by its arena identity; never resolves a SQL name.
    #[must_use]
    pub fn function(&self, name: StrRef) -> Option<&crate::function::BoundFunction> {
        self.functions.get(&name)
    }

    /// SQL display spelling for a function token; identity stays in the bound lease.
    #[must_use]
    pub fn function_name(&self, name: StrRef) -> &str {
        self.function(name).map_or_else(|| self.string(name), |f| f.descriptor().name.as_str())
    }

    /// Whether a bound call has effects or cannot be treated as immutable.
    #[must_use]
    pub fn function_volatile(&self, name: StrRef) -> bool {
        self.function(name).is_some_and(|f| {
            f.descriptor().volatility != crate::function::Volatility::Immutable
                || f.descriptor().side_effects
        })
    }

    /// Whether an execution-slot leaf has been stored in this arena.
    ///
    /// Slot rewriting normally uses physical views. This constant-time stage check also rejects
    /// slots appended directly by an invalid logical-plan caller, without scanning every query.
    #[must_use]
    pub fn has_input_slots(&self) -> bool {
        self.has_input_slots
    }

    /// How many expressions are in the arena, reachable or not.
    #[must_use]
    pub fn expr_count(&self) -> usize {
        self.exprs.len()
    }

    /// Appends any concrete [`Expression`] (built-in typed struct or custom extension) or boxed
    /// `Box<dyn Expression>` and its return type, inferring its span from its operands.
    pub fn add_expression(&mut self, expr: impl InsertExpression, ty: LogicalType) -> ExprRef {
        let id = expr.insert(self, ty, Span::new(0, 0));
        let span = self.inferred_expr_span(self.expression(id));
        self.expr_spans[id as usize] = span;
        id
    }

    /// Appends any concrete [`Expression`] or boxed `Box<dyn Expression>` with an explicit source
    /// span.
    pub fn add_expression_at(
        &mut self,
        expr: impl InsertExpression,
        ty: LogicalType,
        span: Span,
    ) -> ExprRef {
        expr.insert(self, ty, span)
    }

    pub(crate) fn insert_expression<T: Expression + Clone>(
        &mut self,
        expr: T,
        ty: LogicalType,
        span: Span,
    ) -> ExprRef {
        self.has_input_slots |= TypeId::of::<T>() == TypeId::of::<InputExpr>();
        self.types.push(ty);
        self.expr_spans.push(span);
        self.exprs.push(expr)
    }

    fn inferred_expr_span(&self, expr: &dyn Expression) -> Span {
        let mut span = Span::new(0, 0);
        expr.for_each_child(self, &mut |reference| {
            span = merge_span(span, self.expr_span(reference));
        });
        span
    }

    /// Appends a constant.
    pub fn add_value(&mut self, value: Value) -> ValueRef {
        push(&mut self.values, value)
    }

    /// Appends a constant expression, taking its type from the value.
    ///
    /// The shorthand for the common case. A typed null needs [`Self::add_expression`] with
    /// [`ConstantExpr`] instead, since a `NULL` literal knows its type from context and not from
    /// itself.
    pub fn add_constant(&mut self, value: Value) -> ExprRef {
        let ty = value.logical_type();
        let reference = self.add_value(value);
        self.add_expression(ConstantExpr { value: reference }, ty)
    }

    /// Sets the constant at `reference` to `value`, which is how a kept plan is given the values of
    /// another execution.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    pub fn set_value(&mut self, reference: ValueRef, value: Value) {
        self.values[reference as usize] = value;
    }

    /// Interns a string, returning an existing entry if there is one.
    ///
    /// # Panics
    ///
    /// If the string table has more than `u32::MAX` entries.
    pub fn intern(&mut self, text: &str) -> StrRef {
        if let Some(found) = self.strings.iter().position(|held| held == text) {
            return u32::try_from(found).expect("a string table this large cannot be built");
        }
        push(&mut self.strings, text.to_string())
    }

    /// Appends a run to the expression list pool.
    pub fn add_expr_list(&mut self, exprs: &[ExprRef]) -> Slice {
        extend(&mut self.expr_lists, exprs.iter().copied())
    }

    /// Appends a run to the name list pool.
    pub fn add_name_list(&mut self, names: &[StrRef]) -> Slice {
        extend(&mut self.name_lists, names.iter().copied())
    }

    /// Appends a run to the sort key pool.
    pub fn add_sort_keys(&mut self, keys: &[SortKey]) -> Slice {
        extend(&mut self.sort_keys, keys.iter().copied())
    }

    /// Appends a run to the `CASE` arm pool.
    pub fn add_arms(&mut self, arms: &[Arm]) -> Slice {
        extend(&mut self.arms, arms.iter().copied())
    }

    /// Polymorphic [`Expression`] trait object stored at `reference`.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    #[must_use]
    pub fn expression(&self, reference: ExprRef) -> &dyn Expression {
        self.exprs.get(reference as usize)
    }

    /// Downcasts the expression at `reference` to concrete type `T`.
    #[must_use]
    pub fn expr_as<T: Expression>(&self, reference: ExprRef) -> Option<&T> {
        self.expression(reference).downcast_ref::<T>()
    }

    /// Returns whether the expression at `reference` has concrete type `T`.
    #[must_use]
    pub fn is_expr<T: Expression>(&self, reference: ExprRef) -> bool {
        self.expression(reference).is::<T>()
    }

    /// The type the expression at `reference` evaluates to.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    #[must_use]
    pub fn expr_type(&self, reference: ExprRef) -> &LogicalType {
        &self.types[reference as usize]
    }

    /// The source range carried by an expression.
    #[must_use]
    pub fn expr_span(&self, reference: ExprRef) -> Span {
        self.expr_spans[reference as usize]
    }

    /// The constant at `reference`.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    #[must_use]
    pub fn value(&self, reference: ValueRef) -> &Value {
        &self.values[reference as usize]
    }

    /// The string at `reference`.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    #[must_use]
    pub fn string(&self, reference: StrRef) -> &str {
        if let Some(function) = self.functions.get(&reference) {
            use crate::function::FunctionImplementation;
            let lowering = match function.implementation() {
                FunctionImplementation::Scalar(scalar) => scalar.builtin_lowering(),
                FunctionImplementation::Aggregate(aggregate) => aggregate.builtin_lowering(),
                FunctionImplementation::Window(window) => window.builtin_lowering(),
            };
            if let Some(lowering) = lowering {
                return lowering;
            }
        }
        &self.strings[reference as usize]
    }

    /// The expression run at `slice`.
    ///
    /// # Panics
    ///
    /// If the run is not in the pool.
    #[must_use]
    pub fn expr_list(&self, slice: Slice) -> &[ExprRef] {
        &self.expr_lists[slice.range()]
    }

    /// The name run at `slice`.
    ///
    /// # Panics
    ///
    /// If the run is not in the pool.
    #[must_use]
    pub fn name_list(&self, slice: Slice) -> &[StrRef] {
        &self.name_lists[slice.range()]
    }

    /// The sort key run at `slice`.
    ///
    /// # Panics
    ///
    /// If the run is not in the pool.
    #[must_use]
    pub fn sort_key_list(&self, slice: Slice) -> &[SortKey] {
        &self.sort_keys[slice.range()]
    }

    /// The `CASE` arm run at `slice`.
    ///
    /// # Panics
    ///
    /// If the run is not in the pool.
    #[must_use]
    pub fn arm_list(&self, slice: Slice) -> &[Arm] {
        &self.arms[slice.range()]
    }

    /// Points a column reference at a different column.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena, or if it is not a column reference.
    pub fn rebind(&mut self, reference: ExprRef, binding: ColumnBinding) {
        let node = self.exprs.get_mut(reference as usize);
        if let Some(column) = node.downcast_mut::<ColumnExpr>() {
            column.binding = binding;
        } else {
            panic!("expression {reference} is {node:?}, not a column");
        }
    }

    /// Checks a list run and its expression references, naming its owner in diagnostics.
    ///
    /// # Errors
    ///
    /// Returns an internal error for a run or reference outside this arena.
    pub fn checked_expr_list(&self, slice: Slice, owner: u32) -> Result<&[ExprRef]> {
        let end = slice.start as usize + slice.len as usize;
        if end > self.expr_lists.len() {
            return Err(Error::internal(format!(
                "{owner} names an expression run that is not in the pool"
            )));
        }
        let list = self.expr_list(slice);
        for &reference in list {
            if reference as usize >= self.exprs.len() {
                return Err(Error::internal(format!(
                    "{owner} names expression {reference}, which is not in the arena"
                )));
            }
        }
        Ok(list)
    }

    fn validate_expr(&self, reference: ExprRef) -> Result<()> {
        self.expression(reference).validate(self, reference)
    }

    /// Number of entries in the value table.
    #[must_use]
    pub fn value_count(&self) -> usize {
        self.values.len()
    }

    /// Number of entries in the `CASE` arm pool.
    #[must_use]
    pub fn arm_count(&self) -> usize {
        self.arms.len()
    }

    /// Number of interned strings, including names used by the enclosing relational plan.
    #[must_use]
    pub fn string_count(&self) -> usize {
        self.strings.len()
    }

    /// Number of entries in the shared name list pool.
    #[must_use]
    pub fn name_count(&self) -> usize {
        self.name_lists.len()
    }

    /// Number of entries in the shared ordering key pool.
    #[must_use]
    pub fn sort_key_count(&self) -> usize {
        self.sort_keys.len()
    }

    /// Checks pool alignment, operand references and expression-local type invariants.
    ///
    /// # Errors
    ///
    /// Returns an internal error for an invalid expression or pool reference.
    ///
    /// # Panics
    ///
    /// If a pool exceeds the `u32` reference limit enforced by its builders.
    pub fn validate(&self) -> Result<()> {
        if self.exprs.len() != self.expr_spans.len() {
            return Err(Error::internal(format!(
                "the plan has {} expressions and {} expression spans",
                self.exprs.len(),
                self.expr_spans.len()
            )));
        }
        if self.exprs.len() != self.types.len() {
            return Err(Error::internal(format!(
                "the plan has {} expressions and {} types",
                self.exprs.len(),
                self.types.len()
            )));
        }
        for index in 0..self.exprs.len() {
            self.validate_expr(u32::try_from(index).expect("index came from a length"))?;
        }
        Ok(())
    }
}

impl ExprAccess for ExprArena {
    fn expression(&self, reference: ExprRef) -> &dyn Expression {
        self.expression(reference)
    }
    fn as_access(&self) -> &dyn ExprAccess {
        self
    }
    fn expr_type(&self, reference: ExprRef) -> &LogicalType {
        self.expr_type(reference)
    }
    fn expr_span(&self, reference: ExprRef) -> Span {
        self.expr_span(reference)
    }
    fn value(&self, reference: ValueRef) -> &Value {
        self.value(reference)
    }
    fn string(&self, reference: StrRef) -> &str {
        self.string(reference)
    }
    fn expr_list(&self, slice: Slice) -> &[ExprRef] {
        self.expr_list(slice)
    }
    fn name_list(&self, slice: Slice) -> &[StrRef] {
        self.name_list(slice)
    }
    fn sort_key_list(&self, slice: Slice) -> &[SortKey] {
        self.sort_key_list(slice)
    }
    fn arm_list(&self, slice: Slice) -> &[Arm] {
        self.arm_list(slice)
    }
    fn function(&self, name: StrRef) -> Option<&crate::function::BoundFunction> {
        self.function(name)
    }
    fn function_version(&self) -> Option<u64> {
        self.function_version()
    }
}

fn merge_span(left: Span, right: Span) -> Span {
    match (left.is_empty(), right.is_empty()) {
        (true, _) => right,
        (_, true) => left,
        (false, false) => Span::new(left.start.min(right.start), left.end.max(right.end)),
    }
}

fn push<T>(pool: &mut Vec<T>, item: T) -> u32 {
    let index = u32::try_from(pool.len()).expect("a plan arena cannot hold four billion entries");
    pool.push(item);
    index
}

fn extend<T>(pool: &mut Vec<T>, items: impl Iterator<Item = T>) -> Slice {
    let start = u32::try_from(pool.len()).expect("a plan arena cannot hold four billion entries");
    pool.extend(items);
    let len =
        u32::try_from(pool.len()).expect("a plan arena cannot hold four billion entries") - start;
    Slice { start, len }
}
