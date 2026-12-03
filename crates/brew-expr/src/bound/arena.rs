//! Owned expression storage shared by binding, rewriting and execution preparation.

use std::collections::BTreeMap;

use brew_common::{Error, LogicalType, Result, Span, Value};

use super::{Arm, ColumnBinding, Expr, ExprAccess, ExprRef, Slice, SortKey, StrRef, ValueRef};

/// Bound expressions and their parallel types, source spans, constants and list pools.
///
/// One owner holds every pool. A relational plan embeds this arena and uses its interned strings,
/// expression lists and ordering keys directly, so moving expressions between layers requires no
/// conversion or per-node allocation. Cloning keeps indices stable and shares function leases.
#[derive(Debug, Clone, Default)]
pub struct ExprArena {
    exprs: Vec<Expr>,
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

    /// Appends an expression and the type it evaluates to.
    pub fn add_expr(&mut self, expr: Expr, ty: LogicalType) -> ExprRef {
        let span = self.inferred_expr_span(&expr);
        self.add_expr_at(expr, ty, span)
    }

    /// Appends an expression and its type with the source range that produced it.
    pub fn add_expr_at(&mut self, expr: Expr, ty: LogicalType, span: Span) -> ExprRef {
        self.has_input_slots |= matches!(expr, Expr::Input(_));
        self.types.push(ty);
        self.expr_spans.push(span);
        push(&mut self.exprs, expr)
    }

    fn inferred_expr_span(&self, expr: &Expr) -> Span {
        let mut span = Span::new(0, 0);
        let mut include = |reference: ExprRef| {
            span = merge_span(span, self.expr_span(reference));
        };
        match *expr {
            Expr::Column(_) | Expr::Input(_) | Expr::Constant(_) | Expr::LambdaParam(_) => {}
            Expr::Cast { input, .. } => include(input),
            Expr::Lambda { body, .. } => include(body),
            Expr::Compare { left, right, .. } => {
                include(left);
                include(right);
            }
            Expr::Conjunction { children, .. } => {
                for &child in self.expr_list(children) {
                    include(child);
                }
            }
            Expr::Function { args, .. } => {
                for &arg in self.expr_list(args) {
                    include(arg);
                }
            }
            Expr::Aggregate { args, filter, .. } => {
                for &arg in self.expr_list(args) {
                    include(arg);
                }
                if let Some(filter) = filter {
                    include(filter);
                }
            }
            Expr::Window { args, filter, order, .. } => {
                for &arg in self.expr_list(args) {
                    include(arg);
                }
                if let Some(filter) = filter {
                    include(filter);
                }
                for key in self.sort_key_list(order) {
                    include(key.expr);
                }
            }
            Expr::Case { arms, otherwise } => {
                for arm in self.arm_list(arms) {
                    include(arm.when);
                    include(arm.then);
                }
                if let Some(otherwise) = otherwise {
                    include(otherwise);
                }
            }
        }
        span
    }

    /// Appends a constant.
    pub fn add_value(&mut self, value: Value) -> ValueRef {
        push(&mut self.values, value)
    }

    /// Appends a constant expression, taking its type from the value.
    ///
    /// The shorthand for the common case. A typed null needs [`Self::add_expr`] with
    /// [`Expr::Constant`] instead, since a `NULL` literal knows its type from context and not from
    /// itself.
    pub fn add_constant(&mut self, value: Value) -> ExprRef {
        let ty = value.logical_type();
        let reference = self.add_value(value);
        self.add_expr(Expr::Constant(reference), ty)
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
    /// A linear scan, because a plan's string table is table names, column names and function
    /// names and runs to tens of entries. A hash map here would be a second copy of every string
    /// to save a scan nobody can measure.
    ///
    /// # Panics
    ///
    /// If the string table has more than `u32::MAX` entries. Every pool in the arena is indexed by
    /// a `u32` and the reference type says so, so a plan that large is not a plan this type can
    /// hold and there is nothing sensible to return instead.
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

    /// The expression at `reference`.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    #[must_use]
    pub fn expr(&self, reference: ExprRef) -> &Expr {
        &self.exprs[reference as usize]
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
    /// What column pruning does after it narrows a scan, since dropping a column moves every column
    /// after it up. The type does not change, because it is the same column of the same operator
    /// read from a different position.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena, or if it is not a column reference, both of which are
    /// bugs in the pass rather than anything a plan can be.
    pub fn rebind(&mut self, reference: ExprRef, binding: ColumnBinding) {
        match &mut self.exprs[reference as usize] {
            Expr::Column(held) => *held = binding,
            other => panic!("expression {reference} is {other:?}, not a column"),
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
        let fail = |what: &str| Err(Error::internal(format!("expression {reference} {what}")));
        let backwards = |operand: ExprRef| -> Result<()> {
            if operand < reference {
                Ok(())
            } else {
                Err(Error::internal(format!(
                    "expression {reference} refers to expression {operand}, which is not behind it"
                )))
            }
        };
        match *self.expr(reference) {
            Expr::Column(_) | Expr::Input(_) | Expr::LambdaParam(_) => {}
            Expr::Lambda { body, .. } => backwards(body)?,
            Expr::Constant(value) => {
                if value as usize >= self.values.len() {
                    return fail("names a constant that is not in the value table");
                }
                // A null literal takes its type from context, so it is the one case where the
                // stored type is allowed to disagree with the value. A `TYPE`, a `JSON` and a
                // `JSONB` are held as their text, which is a string. Read past `value`, since
                // checking a parameter's type is not reading the value a kept plan would have to
                // bind again.
                let held = &self.values[value as usize];
                let ty = self.expr_type(reference);
                let text = matches!(ty, LogicalType::Type | LogicalType::Json | LogicalType::Jsonb)
                    && matches!(held, Value::Varchar(_));
                if !held.is_null() && !text && held.logical_type() != *ty {
                    return fail("is a constant whose type disagrees with the value it holds");
                }
            }
            Expr::Cast { input, .. } => backwards(input)?,
            Expr::Compare { left, right, .. } => {
                backwards(left)?;
                backwards(right)?;
                if *self.expr_type(reference) != LogicalType::Boolean {
                    return fail("is a comparison that does not produce BOOLEAN");
                }
            }
            Expr::Conjunction { children, .. } => {
                if children.len < 2 {
                    return fail("is a conjunction with fewer than two operands");
                }
                for &child in self.checked_expr_list(children, reference)? {
                    backwards(child)?;
                }
                if *self.expr_type(reference) != LogicalType::Boolean {
                    return fail("is a conjunction that does not produce BOOLEAN");
                }
            }
            Expr::Function { name, args }
            | Expr::Aggregate { name, args, .. }
            | Expr::Window { name, args, .. } => {
                if name as usize >= self.strings.len() {
                    return fail("names a function that is not in the string table");
                }
                for &arg in self.checked_expr_list(args, reference)? {
                    backwards(arg)?;
                }
                if let Expr::Aggregate { filter: Some(filter), .. }
                | Expr::Window { filter: Some(filter), .. } = *self.expr(reference)
                {
                    backwards(filter)?;
                    if *self.expr_type(filter) != LogicalType::Boolean {
                        return fail("has a FILTER that is not BOOLEAN");
                    }
                }
                if let Expr::Window { order, .. } = *self.expr(reference) {
                    let end = order.start as usize + order.len as usize;
                    if end > self.sort_keys.len() {
                        return fail("names an argument order run that is not in the pool");
                    }
                    for key in self.sort_key_list(order) {
                        backwards(key.expr)?;
                    }
                }
            }
            Expr::Case { arms, otherwise } => {
                if arms.is_empty() {
                    return fail("is a CASE with no arms");
                }
                let end = arms.start as usize + arms.len as usize;
                if end > self.arms.len() {
                    return fail("names an arm run that is not in the pool");
                }
                for arm in self.arm_list(arms) {
                    backwards(arm.when)?;
                    backwards(arm.then)?;
                    if *self.expr_type(arm.when) != LogicalType::Boolean {
                        return fail("has a WHEN that is not BOOLEAN");
                    }
                }
                if let Some(otherwise) = otherwise {
                    backwards(otherwise)?;
                }
            }
        }
        Ok(())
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
    /// Relational owners separately check column scopes and aggregate/window placement.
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
    fn expr(&self, reference: ExprRef) -> &Expr {
        self.expr(reference)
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

/// Appends a run and hands back the slice that names it.
///
/// # Panics
///
/// As [`push`].
fn extend<T>(pool: &mut Vec<T>, items: impl Iterator<Item = T>) -> Slice {
    let start = u32::try_from(pool.len()).expect("a plan arena cannot hold four billion entries");
    pool.extend(items);
    let len =
        u32::try_from(pool.len()).expect("a plan arena cannot hold four billion entries") - start;
    Slice { start, len }
}
