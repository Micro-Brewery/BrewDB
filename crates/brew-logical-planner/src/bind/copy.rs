//! Resolve a COPY target once against the binding snapshot and fold its SQL options.

use std::sync::Arc;

use brew_catalog::Catalog;
use brew_common::{Error, Field, LogicalType, Result, Session};
use brew_functions::table_function::{
    TableFunctionBindContext, WriteBindArgs, WriteOption, Written,
};
use brew_parser::NONE;
use brew_parser::ast::{self, Ast};
use brew_storage::engine::TableStorage;

use crate::bind::binder::Binder;
use crate::bind::parameters::BindingContext;
use crate::plan::Plan;

/// Input plan and immutable destination of a bound `COPY ... TO`.
#[derive(Debug)]
pub struct CopyTo {
    pub plan: Plan,
    pub target: Arc<dyn TableStorage>,
}

/// Bind the destination against the input schema and this statement's function snapshot.
pub(crate) fn bind_copy_to(
    ast: &Ast,
    copy: &ast::CopyTo,
    req: &super::statement::BindRequest<'_>,
    schema: &[Field],
    plan: Plan,
) -> Result<CopyTo> {
    let lowered = copy.path.to_ascii_lowercase();
    let mut format_name = if lowered.ends_with(".parquet") {
        "parquet"
    } else if [".json", ".ndjson", ".jsonl"].iter().any(|end| lowered.ends_with(end)) {
        "json"
    } else {
        "csv"
    }
    .to_string();
    if let Some((_, Some(written))) = copy.options.iter().rev().find(|(name, _)| name == "format") {
        format_name = written.trim_matches('\'').to_ascii_lowercase();
    }
    let (_, function) = req.table_functions().resolve_format(&format_name).ok_or_else(|| {
        Error::catalog(format!("Copy Function with name {format_name} does not exist!"))
    })?;
    let options = copy_values(ast, copy, req.catalog, req.parameters, req.session);
    let target = function.bind_write(&WriteBindArgs {
        path: &copy.path,
        format: &format_name,
        schema,
        options: &options,
        context: TableFunctionBindContext::new(req.session),
    })?;
    Ok(CopyTo { plan, target })
}

/// What each option of a `COPY ... TO` was written as, for the checks the pin makes of an option's
/// type before it reads the value. One written bare, as a word, or as anything that does not bind
/// over no rows has none and is read from its text.
///
/// `FIELD_IDS` is bound with a name that is no column read as the string it spells, the way the
/// pin binds it, and keeps the error of a value that does not bind or fold, which the pin gives.
fn copy_values(
    ast: &Ast,
    copy: &ast::CopyTo,
    catalog: &Catalog,
    parameters: &BindingContext<'_>,
    session: &Session,
) -> Vec<WriteOption> {
    let written = |name: &str, expr: ast::ExprRef| {
        if expr == NONE {
            return None;
        }
        let ids = name == "field_ids";
        let mut binder = Binder::with_context(catalog, parameters, session);
        binder.identifiers_as_strings = ids;
        let bound = match binder.bind_expr(ast, expr, &crate::bind::scope::Scope::empty()) {
            Ok(bound) => bound,
            Err(error) if ids => {
                return Some(Written { ty: LogicalType::Null, value: None, failed: Some(error) });
            }
            Err(_) => return None,
        };
        let ty = binder.plan().expr_type(bound).clone();
        let (value, failed) = match crate::bind::fold::value_of(binder.plan(), bound) {
            Ok(value) => (value, None),
            Err(error) => (None, ids.then_some(error)),
        };
        Some(Written { ty, value, failed })
    };
    copy.options
        .iter()
        .enumerate()
        .map(|(i, (name, text))| WriteOption {
            name: name.clone(),
            text: text.clone(),
            written: written(name, copy.values.get(i).copied().unwrap_or(NONE)),
        })
        .collect()
}
