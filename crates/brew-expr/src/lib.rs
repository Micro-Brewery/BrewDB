//! Expression semantics and function contracts.
#![forbid(unsafe_code)]

pub mod function;

pub use function::{
    AggregateFunction, AggregateState, BoundFunction, ErrorBehavior, FunctionDescriptor,
    FunctionId, FunctionImplementation, FunctionKind, FunctionRegistry, FunctionView, NullBehavior,
    Registration, Registry, RegistryView, ScalarBindContext, ScalarFunction, ScalarFunctionBinding,
    ScalarFunctionFactory, Signature, Volatility, WindowFunction, Written,
};

pub use function::{LambdaBody, LambdaFunction};
