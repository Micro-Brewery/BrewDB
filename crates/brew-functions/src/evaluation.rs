//! Builtin constant semantics shared by binding, optimization and validation.
use brew_common::{LogicalType, Result, Value};
use brew_expr::function::evaluation::{self, ConstantSemantics};
use brew_expr::{CompareOp, ConjunctionOp, ExprAccess, ExprRef};
use brew_functions_common::{Comparison, Connective, cast_value, combine, compare_values};
use brew_vector::Vector;

pub use evaluation::caught;
pub fn value_of(plan: &impl ExprAccess, expr: ExprRef) -> Result<Option<Value>> {
    evaluation::value_of(plan, expr, &Builtins)
}
pub fn value_with_lambdas(plan: &impl ExprAccess, expr: ExprRef) -> Result<Option<Value>> {
    evaluation::value_with_lambdas(plan, expr, &Builtins)
}
pub fn planned_value(plan: &impl ExprAccess, expr: ExprRef) -> Result<Option<Value>> {
    evaluation::planned_value(plan, expr, &Builtins)
}
struct Builtins;
impl ConstantSemantics for Builtins {
    fn cast_is_constant(&self, from: &LogicalType, to: &LogicalType) -> bool {
        !brew_functions_common::cast::reads_time_zone(from, to)
    }
    fn cast(
        &self,
        value: &Value,
        from: &LogicalType,
        to: &LogicalType,
        try_cast: bool,
    ) -> Result<Value> {
        if matches!(to, LogicalType::Union(_)) {
            return brew_functions_common::cast::cast_to_union(value, from, to, try_cast);
        }
        match brew_functions_common::json::cast_typed(value, from, to, try_cast, None) {
            Some(answer) => answer,
            None => cast_value(value, to, try_cast),
        }
    }
    fn compare(&self, op: CompareOp, left: &Value, right: &Value) -> Result<Value> {
        compare_values(comparison(op), left, right)
    }
    fn combine(&self, op: ConjunctionOp, values: &[Value]) -> Result<Value> {
        let vectors = values
            .iter()
            .map(|v| Vector::constant(LogicalType::Boolean, v.clone(), 1))
            .collect::<Vec<_>>();
        combine(connective(op), &vectors).map(|v| v.value_at(0))
    }
    fn folds(&self, name: &str, count: usize, planning: bool) -> bool {
        !volatile_function(name) && (!planning || planner_folds(name, count))
    }
    fn call(
        &self,
        name: &str,
        values: &[Value],
        args: &[ExprRef],
        returns: &LogicalType,
        access: &impl ExprAccess,
    ) -> Result<Option<Value>> {
        if brew_kernels::json::BUILDERS.contains(&name) {
            let types = args.iter().map(|&a| access.expr_type(a).clone()).collect::<Vec<_>>();
            return brew_kernels::json::build(name, values, &types, None);
        }
        brew_kernels::call_values(name, values, returns, None).map(Some)
    }
}

/// Compatibility names and registered definitions share the scalar family's property source.
pub use brew_functions_scalar::properties::VOLATILE;
pub fn volatile_function(name: &str) -> bool {
    brew_functions_scalar::properties::named(name).volatility
        != brew_expr::function::Volatility::Immutable
        || brew_kernels::pgproc::volatile(name)
}

/// The prefix of the name of a kernel that the binder writes by hand for a function of a
/// PostgreSQL session, such as `__brew_pg_to_char` for `to_char`.
const PG_KERNEL: &str = "__brew_pg_";

/// Whether the planner of PostgreSQL folds a call of the function `name` with `count` arguments,
/// as `eval_const_expressions` decides it: only a function that is immutable and does not return
/// a set.
///
/// The kernel of a C function of `pg_proc` is found by its `prosrc`, and any other name by its
/// `proname` and the number of its arguments. A call of the engine that `pg_proc` does not have,
/// such as an operator, folds.
fn planner_folds(name: &str, count: usize) -> bool {
    static SOURCES: std::sync::OnceLock<std::collections::HashMap<&str, bool>> =
        std::sync::OnceLock::new();
    let folds = |proc: &brew_pgtypes::Proc| proc.volatility == b'i' && !proc.retset;
    if let Some(src) = name.strip_prefix(brew_kernels::pgproc::PREFIX) {
        let sources = SOURCES.get_or_init(|| {
            let mut sources = std::collections::HashMap::new();
            for proc in brew_pgtypes::builtin_procs().iter().filter(|proc| proc.kind == b'f') {
                *sources.entry(proc.src).or_insert(false) |= folds(proc);
            }
            sources
        });
        return sources.get(src).copied().unwrap_or(true);
    }
    let name = name.strip_prefix(PG_KERNEL).unwrap_or(name);
    let mut called = brew_pgtypes::procs(name)
        .iter()
        .filter(|proc| proc.kind == b'f' && proc.takes(count))
        .peekable();
    called.peek().is_none() || called.any(folds)
}

/// The kernels' comparison for the plan's.
///
/// A translation rather than one shared enum, because the kernels are rank 3 and the plan is rank 9.
/// There is a second copy in `brew-exec`, which does not depend on this crate. The match is
/// exhaustive in both, so a ninth comparison stops both of them compiling rather than quietly
/// folding to the wrong answer in one.
pub fn comparison(op: CompareOp) -> Comparison {
    match op {
        CompareOp::Equal => Comparison::Equal,
        CompareOp::NotEqual => Comparison::NotEqual,
        CompareOp::Less => Comparison::Less,
        CompareOp::LessOrEqual => Comparison::LessOrEqual,
        CompareOp::Greater => Comparison::Greater,
        CompareOp::GreaterOrEqual => Comparison::GreaterOrEqual,
        CompareOp::DistinctFrom => Comparison::DistinctFrom,
        CompareOp::NotDistinctFrom => Comparison::NotDistinctFrom,
    }
}

/// The kernels' connective for the plan's.
pub fn connective(op: ConjunctionOp) -> Connective {
    match op {
        ConjunctionOp::And => Connective::And,
        ConjunctionOp::Or => Connective::Or,
    }
}

/// Shared expression properties for binders, rewrites and write validation.
pub fn volatile(plan: &impl ExprAccess, expr: ExprRef) -> bool {
    evaluation::volatile(plan, expr, &volatile_function)
}
