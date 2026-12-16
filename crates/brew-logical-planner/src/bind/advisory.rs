//! The advisory lock functions of a PostgreSQL session, such as `pg_advisory_lock(1)`.
//!
//! The binder handles PostgreSQL overloads and passes only the SQL keys. The selected function
//! captures the explicit advisory scope, owner, database and timeout from the session view.

use crate::plan::ExprRef;
use brew_common::{Error, ErrorCode, LogicalType, Result, SqlState};
use brew_parser::ast::{self, Ast, LiteralKind};

use crate::bind::binder::Binder;
use crate::bind::scope::Scope;

fn advisory_name(written: &str) -> Option<&'static str> {
    brew_functions::scalar::advisory::FUNCTIONS
        .into_iter()
        .find(|name| brew_catalog::same_name(written, name))
}

/// Whether a target of the select list is a call of an advisory lock function or of `pg_sleep`
/// that gives `void`.
pub(crate) fn gives_void(ast: &Ast, expr: ast::ExprRef) -> bool {
    match ast.expr_as::<ast::FunctionExpr>(expr) {
        Some(&ast::FunctionExpr { name, .. }) => ast.name(name).last().is_some_and(|written| {
            brew_catalog::same_name(written, "pg_sleep")
                || advisory_name(written).is_some_and(brew_functions::scalar::advisory::gives_void)
        }),
        None => false,
    }
}

impl Binder<'_> {
    /// The call of an advisory lock function in a PostgreSQL session, or `None` for another name
    /// or another session.
    pub(crate) fn advisory_call(
        &mut self,
        ast: &Ast,
        written: &str,
        arguments: &[ast::ExprRef],
        scope: &Scope,
    ) -> Result<Option<ExprRef>> {
        let Some(name) = advisory_name(written) else {
            return Ok(None);
        };
        if self.context.bind.session.postgres().is_none() {
            return Ok(None);
        }
        let mut bound = Vec::with_capacity(arguments.len());
        let mut unknown = Vec::with_capacity(arguments.len());
        // A string literal is read as the key type, as in PostgreSQL, so that a bad key gives the
        // error of the input function.
        let key = match arguments.len() {
            1 => Some(brew_pgtypes::oid::INT8),
            2 => Some(brew_pgtypes::oid::INT4),
            _ => None,
        };
        for &argument in arguments {
            let literal = matches!(
                ast.expr_as::<ast::LiteralExpr>(argument),
                Some(&ast::LiteralExpr { kind: LiteralKind::String, .. })
            );
            let read = key.and_then(|oid| self.read_literal(ast, argument, oid));
            bound.push(match read {
                Some(value) => value?,
                None => self.bind_expr(ast, argument, scope)?,
            });
            unknown.push(literal);
        }
        let types: Vec<LogicalType> =
            bound.iter().map(|&arg| self.plan().expr_type(arg).clone()).collect();
        // `pg_advisory_unlock_all()` takes no key, the others take one `bigint` key or two
        // `integer` keys. An argument of another type has no implicit cast to the key.
        let wanted = match (name, bound.len()) {
            ("pg_advisory_unlock_all", 0) => Some(LogicalType::BigInt),
            ("pg_advisory_unlock_all", _) => None,
            (_, 1) => Some(LogicalType::BigInt),
            (_, 2) => Some(LogicalType::Integer),
            _ => None,
        };
        let long = wanted == Some(LogicalType::BigInt);
        let fits = |ty: &LogicalType, literal: bool| {
            use LogicalType as L;
            let integer = [L::TinyInt, L::SmallInt, L::Integer, L::UTinyInt, L::USmallInt];
            literal
                || *ty == L::Null
                || integer.contains(ty)
                || (long && matches!(ty, L::BigInt | L::UInteger))
        };
        let fit = types.iter().zip(&unknown).all(|(ty, &literal)| fits(ty, literal));
        let Some(wanted) = wanted.filter(|_| fit) else {
            return Err(no_such_function(name, &types, &unknown));
        };
        let mut args = Vec::with_capacity(bound.len());
        for arg in bound {
            args.push(self.checked_cast_to(arg, &wanted, false)?);
        }
        let returns = match brew_functions::scalar::advisory::gives_void(name) {
            true => LogicalType::Varchar,
            false => LogicalType::Boolean,
        };
        self.scoped_scalar(name, &args, returns, None).map(Some)
    }
}

impl Binder<'_> {
    /// The call `pg_sleep(seconds)` in a PostgreSQL session, or `None` for another name or another
    /// session. The bound function reads its current cancel flag through the captured scope.
    pub(crate) fn sleep_call(
        &mut self,
        ast: &Ast,
        written: &str,
        arguments: &[ast::ExprRef],
        scope: &Scope,
    ) -> Result<Option<ExprRef>> {
        if !brew_catalog::same_name(written, "pg_sleep") {
            return Ok(None);
        }
        if self.context.bind.session.postgres().is_none() {
            return Ok(None);
        }
        let [seconds] = arguments[..] else {
            let unknown: Vec<bool> = arguments
                .iter()
                .map(|&argument| {
                    matches!(
                        ast.expr_as::<ast::LiteralExpr>(argument),
                        Some(&ast::LiteralExpr { kind: LiteralKind::String, .. })
                    )
                })
                .collect();
            let mut types = Vec::with_capacity(arguments.len());
            for &argument in arguments {
                let bound = self.bind_expr(ast, argument, scope)?;
                types.push(self.plan().expr_type(bound).clone());
            }
            return Err(no_such_function("pg_sleep", &types, &unknown));
        };
        let bound = match self.read_literal(ast, seconds, brew_pgtypes::oid::FLOAT8) {
            Some(value) => value?,
            None => self.bind_expr(ast, seconds, scope)?,
        };
        let seconds = self.checked_cast_to(bound, &LogicalType::Double, false)?;
        self.scoped_scalar("pg_sleep", &[seconds], LogicalType::Varchar, None).map(Some)
    }
}

/// The error of PostgreSQL for a call of a function that no form of it takes.
pub(crate) fn no_such_function(name: &str, types: &[LogicalType], unknown: &[bool]) -> Error {
    let message = format!("function {} does not exist", spelled_call(name, types, unknown, &[]));
    Error::new(ErrorCode::Binder, message.clone())
        .state(SqlState::UNDEFINED_FUNCTION)
        .pg(message)
        .detail("No function of that name accepts the given argument types.")
        .hint("You might need to add explicit type casts.")
}

/// A call as the messages of PostgreSQL name it, `name(types)`, with `unknown` for a string
/// literal and a null. The last arguments have the names `names` in front of their types, as in
/// `make_interval(integer, days => integer)`.
pub(crate) fn spelled_call(
    name: &str,
    types: &[LogicalType],
    unknown: &[bool],
    names: &[&str],
) -> String {
    let first_named = types.len().saturating_sub(names.len());
    let spelled = types
        .iter()
        .zip(unknown)
        .enumerate()
        .map(|(at, (ty, &unknown))| {
            let ty = match unknown || *ty == LogicalType::Null {
                true => "unknown".into(),
                false => brew_pgtypes::format_type(brew_pgtypes::pg_type(ty).oid),
            };
            match at.checked_sub(first_named).and_then(|index| names.get(index)) {
                Some(name) => format!("{name} => {ty}"),
                None => ty.into_owned(),
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!("{name}({spelled})")
}
