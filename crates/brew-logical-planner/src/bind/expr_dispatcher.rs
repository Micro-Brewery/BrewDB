//! Extensible `TypeId`-indexed expression binder dispatcher.
//!
//! Mirrors [`brew_parser::statement::ScopedStatementDispatcher`] and
//! `PhysicalPlanner` at the expression layer: every [`ParsedExpression`]
//! type — built-in or out-of-crate — binds through a registered
//! [`ExprBinderRule`] in [`ExprBinderDispatcher`], rather than a closed
//! enum `match` in [`Binder`].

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
use brew_parser::{NONE, ParsedExpression};

use crate::bind::binder::{Binder, WindowCall};
use crate::bind::expr::{method_call, set_function};
use crate::bind::scope::Scope;
use crate::plan::{ExprRef, Plan};

/// Per-expression binding context passed into an [`ExprBinderRule`].
///
/// Gives both built-in and out-of-crate rules controlled access to the source
/// [`Ast`], the current [`ast::ExprRef`] and [`Span`], recursive child binding,
/// and the target logical [`Plan`] arena.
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

    /// Splits the context into its internal parts for built-in binder rules.
    pub(crate) fn split(&mut self) -> (&mut Binder<'b>, &'a Ast, ast::ExprRef, &'a Scope) {
        (self.binder, self.ast, self.expr_ref, self.scope)
    }
}

/// Binding rule converting one concrete [`ParsedExpression`] type into a bound [`ExprRef`].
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

/// Open `TypeId`-indexed dispatcher mapping concrete [`ParsedExpression`] types
/// to their [`ExprBinderRule`] implementations.
#[derive(Debug, Default)]
pub struct ExprBinderDispatcher {
    rules: HashMap<TypeId, Arc<dyn ExprBinderRule>>,
}

impl ExprBinderDispatcher {
    /// Creates an empty expression binder dispatcher with no registered rules.
    #[must_use]
    pub fn new() -> Self {
        Self { rules: HashMap::new() }
    }

    /// Registers (or replaces) the binding rule for parsed expression type `E`.
    pub fn register<E: ParsedExpression>(&mut self, rule: Arc<dyn ExprBinderRule>) {
        self.rules.insert(TypeId::of::<E>(), rule);
    }

    /// Returns whether a rule is registered for parsed expression type `E`.
    #[must_use]
    pub fn supports<E: ParsedExpression>(&self) -> bool {
        self.rules.contains_key(&TypeId::of::<E>())
    }

    /// Returns whether a rule is registered for `type_id`.
    #[must_use]
    pub fn supports_type(&self, type_id: TypeId) -> bool {
        self.rules.contains_key(&type_id)
    }

    /// Number of registered expression binder rules.
    #[must_use]
    pub fn len(&self) -> usize {
        self.rules.len()
    }

    /// Whether no expression binder rules are registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    /// Dispatches `expr` to the [`ExprBinderRule`] registered for its concrete [`TypeId`].
    ///
    /// # Errors
    ///
    /// Returns `NotImplemented` if no rule is registered for `expr`'s concrete type, or
    /// propagates the error returned by the matched rule.
    pub fn dispatch(
        &self,
        expr: &dyn ParsedExpression,
        ctx: &mut ExprBindContext<'_, '_>,
    ) -> Result<ExprRef> {
        let type_id = expr.type_id();
        let Some(rule) = self.rules.get(&type_id) else {
            return Err(Error::not_implemented(format!(
                "parsed expression `{}` has no binder rule",
                expr.name()
            ))
            .with_span(ctx.span()));
        };
        rule.bind(expr, ctx)
    }
}

macro_rules! define_expr_binder {
    ($rule:ident, $expr_ty:ty, |$e:ident, $ctx:ident| $body:block) => {
        #[derive(Debug)]
        struct $rule;

        impl ExprBinderRule for $rule {
            fn bind(
                &self,
                expr: &dyn ParsedExpression,
                $ctx: &mut ExprBindContext<'_, '_>,
            ) -> Result<ExprRef> {
                let $e = expr.downcast_ref::<$expr_ty>().ok_or_else(|| {
                    Error::internal(concat!(
                        "expression binder dispatcher type mismatch for ",
                        stringify!($expr_ty)
                    ))
                })?;
                $body
            }
        }
    };
}

define_expr_binder!(StarBinder, StarExpr, |_expr, ctx| {
    let (binder, ast, expr_ref, _) = ctx.split();
    if let Some(name) = binder.star_name.clone() {
        return Ok(binder.add_constant(Value::Varchar(name)));
    }
    match binder.star_names(ast, expr_ref)? {
        Some(names) => Ok(names),
        None if binder.folding => Err(Error::binder("STAR expression is not supported here")),
        None => Err(Error::binder(format!("* is not allowed in the {}", binder.clause))),
    }
});

define_expr_binder!(ColumnsBinder, ColumnsExpr, |expr, ctx| {
    if expr.unpacked {
        return Err(Error::binder("*COLUMNS() can not be used in this place"));
    }
    let (binder, ast, _, scope) = ctx.split();
    binder.bind_picked(ast, scope)
});

define_expr_binder!(FieldsBinder, FieldsExpr, |_expr, _ctx| {
    // A select list and a row take `(r).*` apart before they bind their items.
    Err(Error::binder("row expansion via \"*\" is not supported here")
        .state(SqlState::FEATURE_NOT_SUPPORTED))
});

define_expr_binder!(ColumnBinder, ColumnExpr, |expr, ctx| {
    let (binder, ast, expr_ref, scope) = ctx.split();
    if ast.relation_row(expr_ref) {
        binder.bind_relation_row(ast, expr.name, scope)
    } else {
        binder.bind_column(ast, expr.name, scope)
    }
});

define_expr_binder!(PositionalBinder, PositionalExpr, |expr, ctx| {
    let (binder, ast, _, scope) = ctx.split();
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
});

define_expr_binder!(LiteralBinder, LiteralExpr, |expr, ctx| {
    let (binder, ast, _, _) = ctx.split();
    binder.bind_literal(ast, expr.kind, expr.text)
});

define_expr_binder!(UnaryBinder, UnaryExpr, |expr, ctx| {
    let (binder, ast, _, scope) = ctx.split();
    binder.bind_unary(ast, expr.op, expr.operand, scope)
});

define_expr_binder!(BinaryBinder, BinaryExpr, |expr, ctx| {
    let (binder, ast, _, scope) = ctx.split();
    binder.bind_binary(ast, expr.op, expr.left, expr.right, scope)
});

define_expr_binder!(FunctionBinder, FunctionExpr, |expr, ctx| {
    let &FunctionExpr { name, args, distinct, filter } = expr;
    let (binder, ast, expr_ref, scope) = ctx.split();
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
    if name.len == 1 && brew_catalog::same_name(ast.name(name).last().unwrap_or_default(), "unnest")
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
            .resolve_macro(&ast.name(name).collect::<Vec<_>>(), None)
            .is_some()
    {
        let modified = distinct || filter != NONE || !ast.aggregate_order(expr_ref).is_empty();
        let expanded = binder.user_macro(ast, expr_ref, name, args, modified, scope)?;
        return expanded
            .ok_or_else(|| Error::internal("a macro that went away while it was bound"));
    }
    if let Some(sorted) = ast.within_group(expr_ref) {
        let written = ast.name(name).last().unwrap_or_default();
        let direct = ast.expr_list(args);
        return binder.bind_within_group(ast, expr_ref, written, direct, sorted, filter, scope);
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
        return binder.refuse_named(ast, expr_ref, &written, ast.expr_list(args), sorted, scope);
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
});

define_expr_binder!(WindowBinder, WindowExpr, |expr, ctx| {
    let &WindowExpr { name, args, distinct, filter, ignore_nulls, order, spec } = expr;
    let (binder, ast, expr_ref, scope) = ctx.split();
    if binder.catalog().macros().next().is_some()
        && binder
            .catalog()
            .resolve_macro(&ast.name(name).collect::<Vec<_>>(), Some(false))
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
        return binder.refuse_named(ast, expr_ref, &written, ast.expr_list(args), &[], scope);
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
});

define_expr_binder!(CastBinder, CastExpr, |expr, ctx| {
    let (binder, ast, _, scope) = ctx.split();
    binder.bind_cast(ast, expr.operand, ast.string(expr.ty), expr.try_cast, scope)
});

define_expr_binder!(CaseBinder, CaseExpr, |expr, ctx| {
    let (binder, ast, _, scope) = ctx.split();
    binder.bind_case(ast, expr.operand, expr.arms, expr.otherwise, scope)
});

define_expr_binder!(BetweenBinder, BetweenExpr, |expr, ctx| {
    let (binder, ast, _, scope) = ctx.split();
    binder.bind_between(ast, expr.operand, expr.low, expr.high, expr.negated, scope)
});

define_expr_binder!(InBinder, InExpr, |expr, ctx| {
    let (binder, ast, _, scope) = ctx.split();
    binder.bind_in(ast, expr.operand, expr.list, expr.negated, scope)
});

define_expr_binder!(InSubqueryBinder, InSubqueryExpr, |expr, ctx| {
    let (binder, ast, _, scope) = ctx.split();
    if binder.in_lambda() {
        return Err(Error::binder("subqueries in lambda expressions are not supported"));
    }
    binder.bind_in_subquery(ast, expr.operand, expr.query, expr.negated, scope)
});

define_expr_binder!(QuantifiedSubqueryBinder, QuantifiedSubqueryExpr, |expr, ctx| {
    let (binder, ast, _, scope) = ctx.split();
    if binder.in_lambda() {
        return Err(Error::binder("subqueries in lambda expressions are not supported"));
    }
    binder.bind_quantified_subquery(ast, expr.operand, expr.op, expr.query, expr.all, scope)
});

define_expr_binder!(QuantifiedArrayBinder, QuantifiedArrayExpr, |expr, ctx| {
    let (binder, ast, _, scope) = ctx.split();
    binder.bind_quantified_array(ast, expr.operand, expr.op, expr.array, expr.all, scope)
});

define_expr_binder!(RowBinder, RowExpr, |expr, ctx| {
    // A row is a struct whose fields have no names, which the pin calls a TUPLE.
    // `row((r).*, 3)` has a field for each field of `r`, then the `3`.
    let (binder, ast, _, scope) = ctx.split();
    let written = ast.expr_list(expr.items).to_vec();
    let mut bound = Vec::with_capacity(written.len());
    for value in written {
        if let Some(&FieldsExpr { record }) = ast.expr_as::<FieldsExpr>(value) {
            bound.extend(binder.bind_fields(ast, record, scope)?.into_iter().map(|(e, _)| e));
        } else {
            bound.push(binder.bind_expr(ast, value, scope)?);
        }
    }
    binder.pack_struct(&vec![String::new(); bound.len()], &bound)
});

define_expr_binder!(LambdaBinder, LambdaExpr, |_expr, _ctx| {
    // A lambda that got here is not the argument of a function that takes one, since that
    // function binds it itself. See `crate::bind::lambda`.
    Err(Error::binder("invalid lambda expression"))
});

define_expr_binder!(ListBinder, ListExpr, |expr, ctx| {
    let (binder, ast, _, scope) = ctx.split();
    binder.bind_list(ast, expr.items, scope)
});

define_expr_binder!(StructBinder, StructExpr, |expr, ctx| {
    let (binder, ast, _, scope) = ctx.split();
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
});

define_expr_binder!(ParameterBinder, ParameterExpr, |expr, ctx| {
    let (binder, ast, _, _) = ctx.split();
    binder.bind_parameter(ast, expr.name)
});

define_expr_binder!(DefaultBinder, DefaultExpr, |_expr, ctx| {
    // A whole item of an insert's `VALUES` row is taken care of before it gets here, so a
    // `DEFAULT` that reaches this is one written anywhere else.
    let (binder, _, _, _) = ctx.split();
    if binder.default_as_null {
        Ok(binder.add_constant(Value::Null))
    } else {
        Err(Error::binder("DEFAULT is not allowed here!"))
    }
});

define_expr_binder!(SubqueryBinder, SubqueryExpr, |expr, ctx| {
    let (binder, ast, _, scope) = ctx.split();
    if binder.in_lambda() {
        return Err(Error::binder("subqueries in lambda expressions are not supported"));
    }
    if binder.trying {
        return Err(Error::binder("TRY can not be used in combination with a scalar subquery"));
    }
    binder.bind_scalar_subquery(ast, expr.query, expr.array, scope)
});

define_expr_binder!(ExistsBinder, ExistsExpr, |expr, ctx| {
    let (binder, ast, _, scope) = ctx.split();
    if binder.in_lambda() {
        return Err(Error::binder("subqueries in lambda expressions are not supported"));
    }
    if binder.trying {
        return Err(Error::binder("TRY can not be used in combination with a scalar subquery"));
    }
    binder.bind_exists_subquery(ast, expr.query, expr.negated, scope)
});

define_expr_binder!(MultiAssignBinder, MultiAssignExpr, |expr, ctx| {
    let (binder, ast, _, scope) = ctx.split();
    binder.bind_multi_assign(ast, expr.source, expr.column, expr.columns, scope)
});

/// Builds a fresh [`ExprBinderDispatcher`] pre-populated with all 26 built-in
/// [`ParsedExpression`] binder rules.
#[must_use]
pub fn new_expr_dispatcher() -> ExprBinderDispatcher {
    let mut dispatcher = ExprBinderDispatcher::new();
    dispatcher.register::<StarExpr>(Arc::new(StarBinder));
    dispatcher.register::<ColumnsExpr>(Arc::new(ColumnsBinder));
    dispatcher.register::<FieldsExpr>(Arc::new(FieldsBinder));
    dispatcher.register::<ColumnExpr>(Arc::new(ColumnBinder));
    dispatcher.register::<PositionalExpr>(Arc::new(PositionalBinder));
    dispatcher.register::<LiteralExpr>(Arc::new(LiteralBinder));
    dispatcher.register::<UnaryExpr>(Arc::new(UnaryBinder));
    dispatcher.register::<BinaryExpr>(Arc::new(BinaryBinder));
    dispatcher.register::<FunctionExpr>(Arc::new(FunctionBinder));
    dispatcher.register::<WindowExpr>(Arc::new(WindowBinder));
    dispatcher.register::<CastExpr>(Arc::new(CastBinder));
    dispatcher.register::<CaseExpr>(Arc::new(CaseBinder));
    dispatcher.register::<BetweenExpr>(Arc::new(BetweenBinder));
    dispatcher.register::<InExpr>(Arc::new(InBinder));
    dispatcher.register::<InSubqueryExpr>(Arc::new(InSubqueryBinder));
    dispatcher.register::<QuantifiedSubqueryExpr>(Arc::new(QuantifiedSubqueryBinder));
    dispatcher.register::<QuantifiedArrayExpr>(Arc::new(QuantifiedArrayBinder));
    dispatcher.register::<RowExpr>(Arc::new(RowBinder));
    dispatcher.register::<LambdaExpr>(Arc::new(LambdaBinder));
    dispatcher.register::<ListExpr>(Arc::new(ListBinder));
    dispatcher.register::<StructExpr>(Arc::new(StructBinder));
    dispatcher.register::<ParameterExpr>(Arc::new(ParameterBinder));
    dispatcher.register::<DefaultExpr>(Arc::new(DefaultBinder));
    dispatcher.register::<SubqueryExpr>(Arc::new(SubqueryBinder));
    dispatcher.register::<ExistsExpr>(Arc::new(ExistsBinder));
    dispatcher.register::<MultiAssignExpr>(Arc::new(MultiAssignBinder));
    dispatcher
}

/// Returns the process-wide default [`ExprBinderDispatcher`] covering all built-in SQL expressions.
#[must_use]
pub fn default_expr_dispatcher() -> &'static ExprBinderDispatcher {
    static DISPATCHER: OnceLock<ExprBinderDispatcher> = OnceLock::new();
    DISPATCHER.get_or_init(new_expr_dispatcher)
}
