//! Function contracts, descriptors and versioned registration.

mod aggregate;
mod arguments;
pub use arguments::{
    FunctionBindArgs, Nullability, ResolvedSignature, ReturnField, ScalarFunctionArgs,
    ScalarPrepareArgs, expression_nullability,
};
mod declaration;
mod descriptor;
pub mod evaluation;
pub use declaration::{
    Arity, DeclarationRule, FunctionDefinition, SignatureRule, function_aliases, function_names,
};
mod identity;
mod lambda;
mod list_aggregate;
mod registry;
mod scalar;
mod window;

pub use aggregate::{
    AggregateFunction, AggregateFunctionBinding, AggregateFunctionFactory, AggregateOptions,
    AggregateState,
};
pub use descriptor::{
    ErrorBehavior, FunctionDescriptor, FunctionKind, FunctionProperties, NullBehavior, Signature,
    Volatility,
};
pub use identity::FunctionId;
pub use lambda::{LambdaBody, LambdaFunction};
pub use registry::{
    BoundFunction, FunctionImplementation, FunctionRegistry, FunctionView, Registration, Registry,
    RegistryView,
};
pub use scalar::{
    ScalarBindContext, ScalarFunction, ScalarFunctionBinding, ScalarFunctionFactory, Written,
};
pub use window::{
    WindowContext, WindowFrame, WindowFunction, WindowFunctionArgs, WindowFunctionBinding,
    WindowFunctionFactory, WindowPartitionArgs, WindowPosition,
};

pub use list_aggregate::ListAggregate;
