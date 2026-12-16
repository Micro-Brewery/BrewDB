//! Bind a query against the function snapshot under test without optimizing it.

use brew_catalog::Catalog;
use brew_common::{Result, Session};
use brew_functions::common::FunctionView;
use brew_logical_planner::{BindContext, Binder, Plan, StatementContext, bind::Parameters};
use brew_parser::statement::{from_ast, single_statement};

pub(super) fn query_plan(sql: &str, functions: FunctionView) -> Result<Plan> {
    let statements = from_ast(brew_parser_duckdb::parse_ast(sql)?);
    let catalog = Catalog::new();
    let session = Session::new();
    let bind = BindContext::new(&catalog, &session).with_functions(functions);
    let parameters = Parameters::new();
    let ctx = StatementContext::new(&bind, &parameters);
    Binder::bind(&ctx, single_statement(&statements)?)?.into_query()
}
