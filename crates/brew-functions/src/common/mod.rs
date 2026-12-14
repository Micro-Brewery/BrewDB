//! Shared function contracts, registration, overload resolution and computation.
pub mod arithmetic;
pub mod batch;
pub mod cast;
pub mod coercion;
pub mod compare;
mod declaration;
mod factory;
pub mod fallback;
mod form;
pub mod formatting;
pub mod hash;
pub mod interval;
pub mod json;
pub mod logic;
pub mod map;
pub mod membership;
pub mod nested_text;
pub mod number;
pub(crate) mod overload;
pub mod peel;
pub mod prepare;
mod registration;
mod registry;
pub mod select;
pub mod series;
pub mod shape;
pub mod signature;
pub mod sort_key;
pub mod temporal;
mod unary;
pub mod variant;

pub use crate::by_form;
pub use cast::{
    cast, cast_in_time_zone, cast_value, cast_value_in_time_zone, percentage, plain_timestamp,
    row_count,
};
pub use compare::{
    Bound, Comparison, compare, compare_prepared, compare_values, mask_against, mask_selection,
    mask_within, order, order_with_nulls, rank_at, rank_within, refine, refine_prepared,
    select_against_rank, select_prepared, select_range,
};
pub use declaration::{
    Arity, DeclarationRule, FunctionDefinition, SignatureRule, function_aliases, function_names,
};
pub use factory::{
    AggregateFunctionBinding, AggregateFunctionFactory, AggregateOptions, FunctionBindArgs,
    ResolvedSignature, ScalarBindContext, ScalarFunctionBinding, ScalarFunctionFactory,
    WindowFunctionBinding, WindowFunctionFactory,
};
pub use fallback::Kernel;
pub use logic::{Connective, combine, is_true};
pub use membership::{Members, in_set, select_in};
pub use overload::{Registry, RegistryView};
pub use peel::{Found, Lookup};
pub use prepare::Held;
pub use registration::{builtin_function_view, register_all_functions};
pub use registry::{FunctionRegistry, FunctionView};
pub use select::{refine as refine_flags, selection};
pub use unary::{checked_signed_unary, checked_unary};
