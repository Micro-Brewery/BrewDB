//! Visitor-driven expression binding with an open extension registry.
//!
//! All 26 built-in [`ParsedExpression`] structs bind through [`ExprBindVisitor`] implementing
//! [`ParsedExprVisitor`] via static double dispatch (zero `HashMap` lookup, compile-time
//! exhaustiveness). Custom out-of-crate [`ParsedExpression`] types — or explicit built-in
//! overrides — register [`ExprBinderRule`]s in [`ExprBinderDispatcher`].

use std::any::TypeId;
use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::{Arc, OnceLock};

use brew_common::{Error, FunctionRules, LogicalType, Result, SetFunctions, Span, SqlState, Value};
use brew_expr::InsertExpression;
use brew_parser::ast::{
    self, Ast, BetweenExpr, BinaryExpr, CaseExpr, CastExpr, ColumnExpr, ColumnsExpr, DefaultExpr,
    ExistsExpr, FieldsExpr, FunctionExpr, InExpr, InSubqueryExpr, LambdaExpr, ListExpr,
    LiteralExpr, MultiAssignExpr, ParameterExpr, PositionalExpr, QuantifiedArrayExpr,
    QuantifiedSubqueryExpr, RowExpr, StarExpr, StructExpr, SubqueryExpr, UnaryExpr, WindowExpr,
};
use brew_parser::{NONE, ParsedExprVisitor, ParsedExpression};

use crate::bind::binder::{Binder, WindowCall};
use crate::bind::expr::{method_call, set_function};
use crate::bind::scope::Scope;
use crate::plan::{ExprRef, Plan};

/// Per-expression binding context passed into an [`ExprBinderRule`] or `ExprBindVisitor`.
///
/// Gives both built-in visitor methods and out-of-crate extension rules controlled access to the
/// source [`Ast`], the current [`ast::ExprRef`] and [`Span`], recursive child binding, and the
/// target logical [`Plan`] arena.
#[derive(Debug)]
pub struct ExprBindContext<'a, 'b> {
    binder: &'a mut Binder<'b>,
    ast: &'a Ast,
    expr_ref: ast::ExprRef,
    scope: &'a Scope,
}

impl<'a, 'b> ExprBindContext<'a, 'b> {
    /// Creates a new binding context for `expr_ref` inside `ast`.
    pub(crate) fn new(
        binder: &'a mut Binder<'b>,
        ast: &'a Ast,
        expr_ref: ast::ExprRef,
        scope: &'a Scope,
    ) -> Self {
        Self { binder, ast, expr_ref, scope }
    }

    /// Returns the parsed AST currently being bound.
    #[must_use]
    pub fn ast(&self) -> &'a Ast {
        self.ast
    }

    /// Returns the handle of the parsed expression currently being bound.
    #[must_use]
    pub fn expr_ref(&self) -> ast::ExprRef {
        self.expr_ref
    }

    /// Returns the source span of the expression currently being bound.
    #[must_use]
    pub fn span(&self) -> Span {
        self.ast.expr_span(self.expr_ref)
    }

    /// Recursively binds a child parsed expression in the same scope.
    ///
    /// # Errors
    ///
    /// Propagates any error returned while binding `child`.
    pub fn bind_child(&mut self, child: ast::ExprRef) -> Result<ExprRef> {
        self.binder.bind_expr(self.ast, child, self.scope)
    }

    /// Returns an immutable reference to the logical [`Plan`] under construction.
    #[must_use]
    pub fn plan(&self) -> &Plan {
        self.binder.plan()
    }

    /// Returns a mutable reference to the logical [`Plan`] under construction.
    pub fn plan_mut(&mut self) -> &mut Plan {
        self.binder.plan_mut()
    }

    /// Interns a constant [`Value`] into the plan and returns its [`ExprRef`].
    pub fn add_constant(&mut self, value: Value) -> ExprRef {
        self.binder.add_constant(value)
    }

    /// Appends any [`brew_expr::Expression`] node (built-in or custom extension) into the plan
    /// with the given logical result type and the current expression's span.
    pub fn add_expression(&mut self, expr: impl InsertExpression, ty: LogicalType) -> ExprRef {
        let span = self.span();
        self.binder.plan_mut().add_expression_at(expr, ty, span)
    }

    /// Splits the context into its internal parts for built-in visitor methods.
    pub(crate) fn split(&mut self) -> (&mut Binder<'b>, &'a Ast, ast::ExprRef, &'a Scope) {
        (self.binder, self.ast, self.expr_ref, self.scope)
    }
}

/// Extension binding rule converting a custom (or overridden) [`ParsedExpression`] into a bound
/// [`ExprRef`].
pub trait ExprBinderRule: Debug + Send + Sync {
    /// Binds `expr` inside `ctx`, appending bound expressions into `ctx.plan_mut()`.
    ///
    /// # Errors
    ///
    /// Returns a binder or catalog error if binding fails.
    fn bind(
        &self,
        expr: &dyn ParsedExpression,
        ctx: &mut ExprBindContext<'_, '_>,
    ) -> Result<ExprRef>;
}

/// Open expression binder coordinator backed by [`ParsedExprVisitor`] for all 26 built-in
/// expressions (zero `HashMap` lookup) plus an optional extension/override rule registry.
#[derive(Debug, Default)]
pub struct ExprBinderDispatcher {
    rules: HashMap<TypeId, Arc<dyn ExprBinderRule>>,
}

impl ExprBinderDispatcher {
    /// Creates an empty extension registry; built-in expressions bind via [`ParsedExprVisitor`].
    #[must_use]
    pub fn new() -> Self {
        Self { rules: HashMap::new() }
    }

    /// Registers a custom [`ExprBinderRule`] for an extension (or built-in override) expression `E`.
    pub fn register<E: ParsedExpression>(&mut self, rule: Arc<dyn ExprBinderRule>) {
        self.rules.insert(TypeId::of::<E>(), rule);
    }

    /// Returns whether an explicit extension or override rule is registered for `E`.
    #[must_use]
    pub fn supports<E: ParsedExpression>(&self) -> bool {
        self.rules.contains_key(&TypeId::of::<E>())
    }

    /// Returns whether an explicit extension or override rule is registered for `type_id`.
    #[must_use]
    pub fn supports_type(&self, type_id: TypeId) -> bool {
        self.rules.contains_key(&type_id)
    }

    /// Number of registered custom extension or override rules.
    #[must_use]
    pub fn len(&self) -> usize {
        self.rules.len()
    }

    /// Whether no custom extension or override rules are registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    /// Binds `expr` via `ExprBindVisitor` (static double dispatch for all 26 built-in
    /// expressions), consulting registered extension/override rules when present.
    ///
    /// # Errors
    ///
    /// Returns `NotImplemented` for unregistered custom expressions, or propagates any error
    /// raised during binding.
    pub fn dispatch(
        &self,
        expr: &dyn ParsedExpression,
        ctx: &mut ExprBindContext<'_, '_>,
    ) -> Result<ExprRef> {
        if !self.rules.is_empty()
            && let Some(rule) = self.rules.get(&expr.type_id())
        {
            return rule.bind(expr, ctx);
        }
        let mut visitor = ExprBindVisitor { ctx, result: None };
        expr.accept(&mut visitor);
        visitor.result.unwrap_or_else(|| {
            Err(Error::not_implemented(format!(
                "parsed expression `{}` has no binder rule",
                expr.name()
            ))
            .with_span(ctx.span()))
        })
    }
}

/// Exhaustive [`ParsedExprVisitor`] binding all 26 built-in [`ParsedExpression`] structs via
/// static double dispatch.
struct ExprBindVisitor<'a, 'b, 'c> {
    ctx: &'a mut ExprBindContext<'b, 'c>,
    result: Option<Result<ExprRef>>,
}

impl ParsedExprVisitor for ExprBindVisitor<'_, '_, '_> {
    fn visit_star(&mut self, _expr: &StarExpr) {
        let (binder, ast, expr_ref, _) = self.ctx.split();
        self.result = Some((|| {
            if let Some(name) = binder.star_name.clone() {
                return Ok(binder.add_constant(Value::Varchar(name)));
            }
            match binder.star_names(ast, expr_ref)? {
                Some(names) => Ok(names),
                None if binder.folding => {
                    Err(Error::binder("STAR expression is not supported here"))
                }
                None => Err(Error::binder(format!("* is not allowed in the {}", binder.clause))),
            }
        })());
    }

    fn visit_columns(&mut self, expr: &ColumnsExpr) {
        if expr.unpacked {
            self.result = Some(Err(Error::binder("*COLUMNS() can not be used in this place")));
            return;
        }
        let (binder, ast, _, scope) = self.ctx.split();
        self.result = Some(binder.bind_picked(ast, scope));
    }

    fn visit_fields(&mut self, _expr: &FieldsExpr) {
        // A select list and a row take `(r).*` apart before they bind their items.
        self.result = Some(Err(Error::binder("row expansion via \"*\" is not supported here")
            .state(SqlState::FEATURE_NOT_SUPPORTED)));
    }

    fn visit_column(&mut self, expr: &ColumnExpr) {
        let (binder, ast, expr_ref, scope) = self.ctx.split();
        self.result = Some(if ast.relation_row(expr_ref) {
            binder.bind_relation_row(ast, expr.name, scope)
        } else {
            binder.bind_column(ast, expr.name, scope)
        });
    }

    fn visit_positional(&mut self, expr: &PositionalExpr) {
        let (binder, ast, _, scope) = self.ctx.split();
        self.result = Some((|| {
            let found = scope.positional(expr.index).map_err(|total| {
                Error::binder(format!(
                    "Positional reference {} out of range (total {total} columns)",
                    expr.index
                ))
            })?;
            let (table, column) = (found.table.clone(), found.name.clone());
            if table.is_empty() {
                binder.bind_column_parts(Some(ast), &[&column], scope)
            } else {
                binder.bind_column_parts(Some(ast), &[&table, &column], scope)
            }
        })());
    }

    fn visit_literal(&mut self, expr: &LiteralExpr) {
        let (binder, ast, _, _) = self.ctx.split();
        self.result = Some(binder.bind_literal(ast, expr.kind, expr.text));
    }

    fn visit_unary(&mut self, expr: &UnaryExpr) {
        let (binder, ast, _, scope) = self.ctx.split();
        self.result = Some(binder.bind_unary(ast, expr.op, expr.operand, scope));
    }

    fn visit_binary(&mut self, expr: &BinaryExpr) {
        let (binder, ast, _, scope) = self.ctx.split();
        self.result = Some(binder.bind_binary(ast, expr.op, expr.left, expr.right, scope));
    }

    fn visit_function(&mut self, expr: &FunctionExpr) {
        let &FunctionExpr { name, args, distinct, filter } = expr;
        let (binder, ast, expr_ref, scope) = self.ctx.split();
        self.result = Some((|| {
            // `s.upper()` is `upper(s)` when `s` is not a schema or a database, which is the pin's
            // reading of it once no function of that name is found under the qualifier.
            if name.len > 1
                && binder.semantics.function_rules() == FunctionRules::Pin
                && binder.receiver(ast, name)
            {
                return binder.bind_expr(&method_call(ast, expr_ref), expr_ref, scope);
            }
            // A set-returning function in the select list of a PostgreSQL session makes a row per
            // value. See `Binder::bind_series`.
            if !distinct
                && filter == NONE
                && name.len == 1
                && binder.unnest_here
                && !binder.in_unnest
                && !binder.in_aggregate
                && !binder.in_window
                && !binder.in_lambda()
                && binder.semantics.set_functions() == SetFunctions::Postgres
                && set_function(ast.name(name).last().unwrap_or_default(), binder.semantics)
            {
                let args = ast.expr_list(args).to_vec();
                let written = ast.name(name).last().unwrap_or_default();
                return match brew_catalog::same_name(written, "generate_series") {
                    true => binder.bind_series(ast, expr_ref, &args, scope),
                    false => binder.bind_unnest(ast, expr_ref, &[expr_ref], scope),
                };
            }
            if ast.assignment(expr_ref) {
                return binder.pg_assignment(ast, expr_ref, scope);
            }
            if name.len == 1
                && brew_catalog::same_name(ast.name(name).last().unwrap_or_default(), "unnest")
            {
                if distinct || filter != NONE {
                    return Err(Error::binder("UNNEST not supported here"));
                }
                let args = ast.expr_list(args).to_vec();
                return binder.bind_unnest(ast, expr_ref, &args, scope);
            }
            if name.len == 1
                && !distinct
                && filter == NONE
                && ["make_type", "get_type"].iter().any(|called| {
                    brew_catalog::same_name(ast.name(name).last().unwrap_or_default(), called)
                })
            {
                let written = ast.name(name).last().unwrap_or_default().to_string();
                return match binder.type_call(ast, expr_ref, &written, args, scope)? {
                    Some(folded) => Ok(folded),
                    None => binder.bind_call(ast, name, args, distinct, filter, &[], scope),
                };
            }
            if name.len == 1
                && !distinct
                && filter == NONE
                && brew_catalog::same_name(
                    ast.name(name).last().unwrap_or_default(),
                    crate::bind::structs::UNION_VALUE,
                )
            {
                let mut names = Vec::new();
                let mut bound = Vec::new();
                for &arg in ast.expr_list(args) {
                    names.push(String::new());
                    bound.push(binder.bind_expr(ast, arg, scope)?);
                }
                for target in ast.named_args(expr_ref).to_vec() {
                    names.push(ast.string(target.alias).to_string());
                    bound.push(binder.bind_expr(ast, target.expr, scope)?);
                }
                if names.len() == 1 && names[0].is_empty() {
                    return Err(Error::binder(
                        "Need named argument for union tag, e.g. UNION_VALUE(a := b)",
                    ));
                }
                return binder.union_value(&names, &bound);
            }
            if binder.catalog().macros().next().is_some()
                && binder
                    .catalog()
                    .resolve_macro(binder.search_path(), &ast.name(name).collect::<Vec<_>>(), None)
                    .is_some()
            {
                let modified =
                    distinct || filter != NONE || !ast.aggregate_order(expr_ref).is_empty();
                let expanded = binder.user_macro(ast, expr_ref, name, args, modified, scope)?;
                return expanded
                    .ok_or_else(|| Error::internal("a macro that went away while it was bound"));
            }
            if let Some(sorted) = ast.within_group(expr_ref) {
                let written = ast.name(name).last().unwrap_or_default();
                let direct = ast.expr_list(args);
                return binder
                    .bind_within_group(ast, expr_ref, written, direct, sorted, filter, scope);
            }
            if binder.semantics.function_rules() == FunctionRules::Postgres
                && (ast.variadic(expr_ref) || !ast.named_args(expr_ref).is_empty())
            {
                let written = ast.name(name).last().unwrap_or_default();
                let arguments = ast.expr_list(args);
                let bound = binder.pg_written_call(ast, expr_ref, written, arguments, scope)?;
                return Ok(binder.postgres_result(written, bound));
            }
            if let Some((message, _)) = ast.misnamed(expr_ref) {
                return Err(Error::binder(message));
            }
            if !ast.named_args(expr_ref).is_empty() {
                let written = ast.name(name).last().unwrap_or_default().to_string();
                let sorted = ast.aggregate_order(expr_ref);
                return binder.refuse_named(
                    ast,
                    expr_ref,
                    &written,
                    ast.expr_list(args),
                    sorted,
                    scope,
                );
            }
            let sorted = ast.aggregate_order(expr_ref);
            // Only an aggregate reads this, and the pin lets any other call write it and
            // ignores it, apart from the name of the column.
            binder.exporting = ast.exports_state(expr_ref);
            let bound = binder.bind_call(ast, name, args, distinct, filter, sorted, scope);
            binder.exporting = false;
            match binder.semantics.function_rules() {
                FunctionRules::Postgres => {
                    let written = ast.name(name).last().unwrap_or_default();
                    let bound = bound?;
                    if ast.null_treated(expr_ref) {
                        return Err(crate::bind::overcall::treated_call(written));
                    }
                    Ok(binder.postgres_result(written, bound))
                }
                FunctionRules::Pin => bound,
            }
        })());
    }

    fn visit_window(&mut self, expr: &WindowExpr) {
        let &WindowExpr { name, args, distinct, filter, ignore_nulls, order, spec } = expr;
        let (binder, ast, expr_ref, scope) = self.ctx.split();
        self.result = Some((|| {
            if binder.catalog().macros().next().is_some()
                && binder
                    .catalog()
                    .resolve_macro(
                        binder.search_path(),
                        &ast.name(name).collect::<Vec<_>>(),
                        Some(false),
                    )
                    .is_some()
            {
                let written = ast.name(name).last().unwrap_or_default().to_string();
                let listed = ast.expr_list(args).to_vec();
                let call = WindowCall {
                    call: expr_ref,
                    name: &written,
                    args: &listed,
                    distinct,
                    filter,
                    ignore_nulls,
                    order,
                    spec,
                };
                let expanded = binder.user_window_macro(ast, expr_ref, name, args, &call, scope)?;
                return expanded
                    .ok_or_else(|| Error::internal("a macro that went away while it was bound"));
            }
            if !ast.named_args(expr_ref).is_empty() {
                let written = ast.name(name).last().unwrap_or_default().to_string();
                return binder.refuse_named(
                    ast,
                    expr_ref,
                    &written,
                    ast.expr_list(args),
                    &[],
                    scope,
                );
            }
            let written = ast.name(name).last().unwrap_or_default().to_string();
            let args = ast.expr_list(args).to_vec();
            let call = WindowCall {
                call: expr_ref,
                name: &written,
                args: &args,
                distinct,
                filter,
                ignore_nulls,
                order,
                spec,
            };
            match binder.builtin_window_macro(ast, &call, scope)? {
                Some(expanded) => Ok(expanded),
                None => binder.bind_window(ast, &call, scope),
            }
        })());
    }

    fn visit_cast(&mut self, expr: &CastExpr) {
        let (binder, ast, _, scope) = self.ctx.split();
        self.result =
            Some(binder.bind_cast(ast, expr.operand, ast.string(expr.ty), expr.try_cast, scope));
    }

    fn visit_case(&mut self, expr: &CaseExpr) {
        let (binder, ast, _, scope) = self.ctx.split();
        self.result = Some(binder.bind_case(ast, expr.operand, expr.arms, expr.otherwise, scope));
    }

    fn visit_between(&mut self, expr: &BetweenExpr) {
        let (binder, ast, _, scope) = self.ctx.split();
        self.result =
            Some(binder.bind_between(ast, expr.operand, expr.low, expr.high, expr.negated, scope));
    }

    fn visit_in(&mut self, expr: &InExpr) {
        let (binder, ast, _, scope) = self.ctx.split();
        self.result = Some(binder.bind_in(ast, expr.operand, expr.list, expr.negated, scope));
    }

    fn visit_in_subquery(&mut self, expr: &InSubqueryExpr) {
        let (binder, ast, _, scope) = self.ctx.split();
        if binder.in_lambda() {
            self.result =
                Some(Err(Error::binder("subqueries in lambda expressions are not supported")));
            return;
        }
        self.result =
            Some(binder.bind_in_subquery(ast, expr.operand, expr.query, expr.negated, scope));
    }

    fn visit_quantified_subquery(&mut self, expr: &QuantifiedSubqueryExpr) {
        let (binder, ast, _, scope) = self.ctx.split();
        if binder.in_lambda() {
            self.result =
                Some(Err(Error::binder("subqueries in lambda expressions are not supported")));
            return;
        }
        self.result = Some(binder.bind_quantified_subquery(
            ast,
            expr.operand,
            expr.op,
            expr.query,
            expr.all,
            scope,
        ));
    }

    fn visit_quantified_array(&mut self, expr: &QuantifiedArrayExpr) {
        let (binder, ast, _, scope) = self.ctx.split();
        self.result = Some(binder.bind_quantified_array(
            ast,
            expr.operand,
            expr.op,
            expr.array,
            expr.all,
            scope,
        ));
    }

    fn visit_default(&mut self, _expr: &DefaultExpr) {
        // A whole item of an insert's `VALUES` row is taken care of before it gets here, so a
        // `DEFAULT` that reaches this is one written anywhere else.
        let (binder, _, _, _) = self.ctx.split();
        self.result = Some(if binder.default_as_null {
            Ok(binder.add_constant(Value::Null))
        } else {
            Err(Error::binder("DEFAULT is not allowed here!"))
        });
    }

    fn visit_parameter(&mut self, expr: &ParameterExpr) {
        let (binder, ast, _, _) = self.ctx.split();
        self.result = Some(binder.bind_parameter(ast, expr.name));
    }

    fn visit_list(&mut self, expr: &ListExpr) {
        let (binder, ast, _, scope) = self.ctx.split();
        self.result = Some(binder.bind_list(ast, expr.items, scope));
    }

    fn visit_lambda(&mut self, _expr: &LambdaExpr) {
        // A lambda that got here is not the argument of a function that takes one, since that
        // function binds it itself. See `crate::bind::lambda`.
        self.result = Some(Err(Error::binder("invalid lambda expression")));
    }

    fn visit_struct(&mut self, expr: &StructExpr) {
        let (binder, ast, _, scope) = self.ctx.split();
        self.result = Some((|| {
            let names: Vec<String> = ast.name(expr.names).map(str::to_string).collect();
            // A field has to have a name, and the one way to write one without is `{'': 1}`.
            if names.iter().any(String::is_empty) {
                return Err(Error::binder(
                    "Need named argument for struct pack, e.g. STRUCT_PACK(a := b)",
                ));
            }
            let written = ast.expr_list(expr.values).to_vec();
            let mut bound = Vec::with_capacity(written.len());
            for value in written {
                bound.push(binder.bind_expr(ast, value, scope)?);
            }
            binder.pack_struct(&names, &bound)
        })());
    }

    fn visit_row(&mut self, expr: &RowExpr) {
        // A row is a struct whose fields have no names, which the pin calls a TUPLE.
        // `row((r).*, 3)` has a field for each field of `r`, then the `3`.
        let (binder, ast, _, scope) = self.ctx.split();
        self.result = Some((|| {
            let written = ast.expr_list(expr.items).to_vec();
            let mut bound = Vec::with_capacity(written.len());
            for value in written {
                if let Some(&FieldsExpr { record }) = ast.expr_as::<FieldsExpr>(value) {
                    bound.extend(
                        binder.bind_fields(ast, record, scope)?.into_iter().map(|(e, _)| e),
                    );
                } else {
                    bound.push(binder.bind_expr(ast, value, scope)?);
                }
            }
            binder.pack_struct(&vec![String::new(); bound.len()], &bound)
        })());
    }

    fn visit_subquery(&mut self, expr: &SubqueryExpr) {
        let (binder, ast, _, scope) = self.ctx.split();
        if binder.in_lambda() {
            self.result =
                Some(Err(Error::binder("subqueries in lambda expressions are not supported")));
            return;
        }
        if binder.trying {
            self.result = Some(Err(Error::binder(
                "TRY can not be used in combination with a scalar subquery",
            )));
            return;
        }
        self.result = Some(binder.bind_scalar_subquery(ast, expr.query, expr.array, scope));
    }

    fn visit_exists(&mut self, expr: &ExistsExpr) {
        let (binder, ast, _, scope) = self.ctx.split();
        if binder.in_lambda() {
            self.result =
                Some(Err(Error::binder("subqueries in lambda expressions are not supported")));
            return;
        }
        if binder.trying {
            self.result = Some(Err(Error::binder(
                "TRY can not be used in combination with a scalar subquery",
            )));
            return;
        }
        self.result = Some(binder.bind_exists_subquery(ast, expr.query, expr.negated, scope));
    }

    fn visit_multi_assign(&mut self, expr: &MultiAssignExpr) {
        let (binder, ast, _, scope) = self.ctx.split();
        self.result =
            Some(binder.bind_multi_assign(ast, expr.source, expr.column, expr.columns, scope));
    }

    fn visit_extension(&mut self, expr: &dyn ParsedExpression) {
        self.result = Some(Err(Error::not_implemented(format!(
            "parsed expression `{}` has no binder rule",
            expr.name()
        ))
        .with_span(self.ctx.span())));
    }
}

/// Builds a fresh expression binder extension registry.
///
/// Built-in parsed expressions bind directly through [`ParsedExprVisitor`] with zero `HashMap`
/// lookup; callers may register custom [`ParsedExpression`] rules or overrides here.
#[must_use]
pub fn new_expr_dispatcher() -> ExprBinderDispatcher {
    ExprBinderDispatcher::new()
}

/// Returns the process-wide default (empty) expression extension registry.
#[must_use]
pub fn default_expr_dispatcher() -> &'static ExprBinderDispatcher {
    static DISPATCHER: OnceLock<ExprBinderDispatcher> = OnceLock::new();
    DISPATCHER.get_or_init(new_expr_dispatcher)
}
