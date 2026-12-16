use crate::function::{
    BoundFunction, LambdaFunction, ReturnField, ScalarFunction, ScalarFunctionArgs, Written,
};
use brew_common::{LogicalType, Result, SessionTimeZone, Value};
use brew_vector::Vector;
use std::sync::Arc;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LambdaKind {
    /// The answers are the new elements.
    Transform,
    /// The answers say which elements stay.
    Filter,
    /// The answer is the next step's accumulator, and the last one is the result.
    Reduce,
    /// The answers are the answer, a row each.
    Invoke,
}
impl LambdaKind {
    pub fn of(name: &str) -> Option<Self> {
        Some(match name {
            "list_transform" => Self::Transform,
            "list_filter" => Self::Filter,
            "list_reduce" => Self::Reduce,
            "invoke" => Self::Invoke,
            _ => return None,
        })
    }
}

/// A prepared cast uses the time zone captured by the enclosing expression.
pub(super) type Cast = fn(&Vector, &LogicalType, bool, Option<SessionTimeZone>) -> Result<Vector>;
type LambdaFactory = fn(
    LambdaKind,
    Vec<LogicalType>,
    Vec<bool>,
    usize,
    LogicalType,
) -> Result<Box<dyn LambdaFunction>>;

/// Entry points supplied by the function library at expression preparation time.
/// No catalog, session or planner reference escapes into the prepared program.
#[derive(Debug)]
pub struct FunctionProvider {
    pub cast: Cast,
    pub lambda: LambdaFactory,
    pub scalar: fn(&str, &[Option<Value>]) -> Intrinsic,
}
/// An expression owner that can resolve casts, internal calls and collection functions.
pub trait ExecutionInput: crate::ExprAccess {
    fn function_provider(&self) -> &FunctionProvider;
}
/// A compiler-generated or unregistered scalar call with literal-dependent state.
#[derive(Debug)]
pub struct Intrinsic {
    pub implementation: Arc<dyn ScalarFunction>,
    pub hoisted: bool,
}
#[derive(Debug)]
pub(super) enum Call {
    Registered(BoundFunction),
    Intrinsic(Intrinsic),
}
impl Call {
    pub(super) fn name(&self) -> Option<&str> {
        match self {
            Self::Registered(f) => f.scalar().ok()?.builtin_lowering(),
            Self::Intrinsic(f) => f.implementation.builtin_lowering(),
        }
    }
    pub(super) fn evaluate(
        &self,
        args: &[&Vector],
        rows: usize,
        ty: &LogicalType,
        time_zone: SessionTimeZone,
        written: Written<'_>,
    ) -> Result<Vector> {
        match self {
            Self::Registered(f) => f.evaluate_in_time_zone(args, rows, written, time_zone),
            Self::Intrinsic(f) => f.implementation.evaluate(ScalarFunctionArgs {
                arguments: args,
                rows,
                written,
                time_zone,
                return_field: ReturnField { logical_type: ty, nullability: Default::default() },
            }),
        }
    }
}
