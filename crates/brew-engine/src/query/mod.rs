//! Statement execution scope, SQL parsing/binding/optimization orchestration, and plan caching.

pub(crate) mod pipeline;
mod scope;

pub(crate) use pipeline::{
    CachedNativeAggregate, kept, optimized, parse_client_statements, parse_statements,
    plain_parameters_for, single_statement, statement_parameters, supply_parameters, timed,
};
pub(crate) use scope::Query;
