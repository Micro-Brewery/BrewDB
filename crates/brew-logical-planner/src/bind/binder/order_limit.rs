//! ORDER BY, DISTINCT ON, and LIMIT/OFFSET/PERCENT/WITH TIES binding.

use super::*;

impl<'a> Binder<'a> {
    /// Complex ORDER BY aliases read selected values from a lower projection. This preserves
    /// one evaluation of volatile calls and scalar subqueries, rather than copying them into
    /// another expression in the same projection (whose evaluator may evaluate them again).
    pub(super) fn order_projection(
        &mut self,
        input: NodeRef,
        index: u32,
        exprs: &mut Vec<ExprRef>,
    ) -> Result<NodeRef> {
        use brew_expr::{ExprArena, ExprRewriter, RewriteControl};
        use std::collections::BTreeMap;

        let dependent: Vec<bool> = exprs
            .iter()
            .map(|&expr| {
                let mut found = false;
                self.plan.read_columns(expr, &mut |_, binding| found |= binding.table == index);
                found
            })
            .collect();
        if !dependent.iter().any(|&found| found) {
            return Ok(input);
        }
        let below = self.fresh_index();
        let mut values = Vec::new();
        let positions: Vec<Option<usize>> = exprs
            .iter()
            .zip(&dependent)
            .map(|(&expr, &dependent)| {
                if dependent {
                    None
                } else {
                    let position = values.len();
                    values.push(expr);
                    Some(position)
                }
            })
            .collect();
        let mut columns = BTreeMap::new();
        for (position, &expr) in values.iter().enumerate() {
            if let Some(column) = self.plan.expr_as::<ColumnExpr>(expr) {
                columns.entry(column.binding).or_insert(position);
            }
        }
        struct Carry<'a> {
            from: u32,
            to: u32,
            positions: &'a [Option<usize>],
            values: &'a mut Vec<ExprRef>,
            columns: &'a mut BTreeMap<ColumnBinding, usize>,
        }
        impl ExprRewriter for Carry<'_> {
            fn pre_rewrite(
                &mut self,
                arena: &mut ExprArena,
                expr: ExprRef,
            ) -> Result<RewriteControl> {
                let Some(&ColumnExpr { binding }) = arena.expr_as::<ColumnExpr>(expr) else {
                    return Ok(RewriteControl::Continue);
                };
                let position = if binding.table == self.from {
                    self.positions.get(binding.column as usize).copied().flatten().ok_or_else(
                        || Error::internal("a sort alias depends on an uncomputed target"),
                    )?
                } else {
                    *self.columns.entry(binding).or_insert_with(|| {
                        let position = self.values.len();
                        self.values.push(expr);
                        position
                    })
                };
                let ty = arena.expr_type(expr).clone();
                Ok(RewriteControl::Replace(arena.add_expression(
                    ColumnExpr::new(ColumnBinding::new(self.to, position as u32)),
                    ty,
                )))
            }
        }
        let mut upper = Vec::with_capacity(exprs.len());
        for (position, &expr) in exprs.iter().enumerate() {
            let rewritten = if let Some(position) = positions[position] {
                let ty = self.plan.expr_type(expr).clone();
                self.column(below, position, ty)
            } else {
                brew_expr::rewrite_expr(
                    self.plan.expr_arena_mut(),
                    expr,
                    &mut Carry {
                        from: index,
                        to: below,
                        positions: &positions,
                        values: &mut values,
                        columns: &mut columns,
                    },
                )?
            };
            upper.push(rewritten);
        }
        let names: Vec<_> = (0..values.len())
            .map(|position| self.plan.intern(&format!("sort_input_{position}")))
            .collect();
        let values = self.plan.add_expr_list(&values);
        let names = self.plan.add_name_list(&names);
        *exprs = upper;
        Ok(self.add_node(logical::Project { input, index: below, exprs: values, names }))
    }

    /// Sort keys for a select, projecting anything sorted on that is not already selected.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn select_sort_keys(
        &mut self,
        ast: &Ast,
        query: &ast::Query,
        input: &Scope,
        output: &Scope,
        project: u32,
        exprs: &mut Vec<ExprRef>,
        names: &mut Vec<String>,
        sorted: &mut Vec<Sorted>,
        above: &mut Vec<PendingSubquery>,
    ) -> Result<Vec<SortKey>> {
        if query.order_by_all {
            return self.every_column(ast, query, output, Some(&exprs[..]));
        }
        let items = ast.order_list(query.order_by).to_vec();
        let mut keys = Vec::with_capacity(items.len());
        for item in items {
            let (item, ordinal) = self.ordinal_collation(ast, item, output);
            if let Some(expanded) = self.bind_star_each(ast, item.expr, input)? {
                for bound in expanded {
                    let bound = self.over_aggregate(bound, input)?;
                    let held = exprs.iter().position(|&held| self.same_expr(held, bound));
                    let position = held.unwrap_or_else(|| {
                        exprs.push(bound);
                        names.push(describe(ast, item.expr, self.semantics));
                        exprs.len() - 1
                    });
                    sorted.push(Sorted { position, written: item.expr, extra: held.is_none() });
                    let ty = self.plan.expr_type(exprs[position]).clone();
                    let item = self.sort_operators(ast, item, &ty)?;
                    let expr = self.column(project, position, ty);
                    let expr = self.collate_key(expr, exprs[position])?;
                    keys.push(self.sort_key(expr, item));
                }
                continue;
            }
            self.check_order_literal(ast, item.expr)?;
            let (position, extra) = match self.output_position(ast, item.expr, output)? {
                Some(position) => (position, false),
                None => {
                    let before = self.scalar_subqueries.len();
                    let bound = self.bind_expr(ast, item.expr, input)?;
                    self.lift_over_aggregate(before, above, input)?;
                    let bound = self.over_aggregate(bound, input)?;
                    match exprs.iter().position(|&held| self.same_expr(held, bound)) {
                        Some(position) => (position, false),
                        None => {
                            exprs.push(bound);
                            names.push(describe(ast, item.expr, self.semantics));
                            (exprs.len() - 1, true)
                        }
                    }
                }
            };
            sorted.push(Sorted { position, written: item.expr, extra });
            let ty = self.plan.expr_type(exprs[position]).clone();
            let item = self.sort_operators(ast, item, &ty)?;
            let expr = self.column(project, position, ty);
            let expr = self.order_key(expr, exprs[position], ordinal.as_deref())?;
            keys.push(self.sort_key(expr, item));
        }
        Ok(keys)
    }

    /// Sort keys over an output that has nothing behind it to project, which is a set operation.
    pub(super) fn sort_keys(
        &mut self,
        ast: &Ast,
        query: &ast::Query,
        output: &Scope,
        targets: &[ast::Target],
    ) -> Result<Vec<SortKey>> {
        if query.order_by_all {
            return self.every_column(ast, query, output, None);
        }
        let items = ast.order_list(query.order_by).to_vec();
        let mut keys = Vec::with_capacity(items.len());
        for item in items {
            let (item, ordinal) = self.ordinal_collation(ast, item, output);
            if let Some(expanded) = self.bind_star_each(ast, item.expr, output)? {
                for expr in expanded {
                    let ty = self.plan.expr_type(expr).clone();
                    let item = self.sort_operators(ast, item, &ty)?;
                    let expr = self.collate_key(expr, expr)?;
                    keys.push(self.sort_key(expr, item));
                }
                continue;
            }
            self.check_order_literal(ast, item.expr)?;
            let expr = match self.output_position(ast, item.expr, output)? {
                Some(position) => {
                    let column = &output.columns[position];
                    let (binding, ty) = (column.binding, column.ty.clone());
                    self.plan.add_expression(ColumnExpr::new(binding), ty)
                }
                None => {
                    let _ = targets;
                    self.bind_expr(ast, item.expr, output)?
                }
            };
            let ty = self.plan.expr_type(expr).clone();
            let item = self.sort_operators(ast, item, &ty)?;
            let expr = self.order_key(expr, expr, ordinal.as_deref())?;
            keys.push(self.sort_key(expr, item));
        }
        Ok(keys)
    }

    /// The sort keys of `ORDER BY ALL`, one for each output column, each under the collation of
    /// the select list entry in `from` it was made from when there is one.
    pub(super) fn every_column(
        &mut self,
        ast: &Ast,
        query: &ast::Query,
        output: &Scope,
        from: Option<&[ExprRef]>,
    ) -> Result<Vec<SortKey>> {
        // `ORDER BY ALL DESC` is one item with no expression, which carries the direction and the
        // null placement for every column.
        let written = ast.order_list(query.order_by).first().copied();
        let columns: Vec<(ColumnBinding, LogicalType)> =
            output.columns.iter().map(|column| (column.binding, column.ty.clone())).collect();
        let mut keys = Vec::with_capacity(columns.len());
        for (position, (binding, ty)) in columns.into_iter().enumerate() {
            let expr = self.plan.add_expression(ColumnExpr::new(binding), ty);
            let made = from.and_then(|from| from.get(position).copied()).unwrap_or(expr);
            let expr = self.collate_key(expr, made)?;
            if let Some(item) = written {
                keys.push(self.sort_key(expr, item));
                continue;
            }
            let expr = self.by_position(expr);
            let descending = self.semantics.default_descending();
            keys.push(SortKey {
                expr,
                descending,
                nulls_first: self.semantics.nulls_first(descending),
            });
        }
        Ok(keys)
    }

    /// Whether a sort direction is descending, with the session default for none. `USING op` is
    /// made `ASC` or `DESC` by [`Binder::sort_operators`] once the type of the key is known.
    pub(crate) fn descending(&self, order: Order) -> bool {
        match order {
            Order::Unstated => self.semantics.default_descending(),
            Order::Ascending => false,
            Order::Descending => true,
            Order::Using { .. } => unreachable!("sort_operators resolves USING before a sort"),
        }
    }

    /// A sort key with the session defaults filled in.
    pub(super) fn sort_key(&mut self, expr: ExprRef, item: ast::OrderItem) -> SortKey {
        let expr = self.by_position(expr);
        let descending = self.descending(item.order);
        let nulls_first = match item.nulls {
            Nulls::First => true,
            Nulls::Last => false,
            Nulls::Unstated => self.semantics.nulls_first(descending),
        };
        SortKey { expr, descending, nulls_first }
    }

    /// Which output column a term names, by position or by name.
    pub(super) fn output_position(
        &self,
        ast: &Ast,
        item: ast::ExprRef,
        output: &Scope,
    ) -> Result<Option<usize>> {
        let node = ast.expression(item);
        if let Some(&ast::LiteralExpr { kind: LiteralKind::Number, text }) =
            node.downcast_ref::<ast::LiteralExpr>()
        {
            let written = ast.string(text);
            if written.contains(['.', 'e', 'E']) {
                return Ok(None);
            }
            let position: usize = written
                .parse()
                .map_err(|_| Error::binder(format!("ORDER BY term {written} is not a column")))?;
            return Self::output_ordinal(ast, item, position, output).map(Some);
        }
        // `#2` in an `ORDER BY` is the second column of the select list, not of the `FROM`
        // clause, as the pin's `OrderBinder` reads it.
        if let Some(&ast::PositionalExpr { index }) = node.downcast_ref::<ast::PositionalExpr>() {
            let position = usize::try_from(index).unwrap_or(usize::MAX);
            return Self::output_ordinal(ast, item, position, output).map(Some);
        }
        if let Some(&ast::ColumnExpr { name }) = node.downcast_ref::<ast::ColumnExpr>() {
            let parts: Vec<&str> = ast.name(name).collect();
            let [written] = parts.as_slice() else { return Ok(None) };
            return Ok(output.position_of(self.semantics.identifier_compare(), None, written));
        }
        Ok(None)
    }

    /// The place in `output` of the column at `position`, counted from one.
    pub(super) fn output_ordinal(
        ast: &Ast,
        item: ast::ExprRef,
        position: usize,
        output: &Scope,
    ) -> Result<usize> {
        if position == 0 || position > output.len() {
            return Err(Error::binder(format!(
                "ORDER term out of range - should be between 1 and {}",
                output.len()
            ))
            .state(SqlState::INVALID_COLUMN_REFERENCE)
            .pg(format!("ORDER BY position {position} is not in select list"))
            .with_span(ast.expr_span(item)));
        }
        Ok(position - 1)
    }

    /// Refuses a literal sort key unless the session explicitly accepts its no-op behavior.
    pub(super) fn check_order_literal(&self, ast: &Ast, item: ast::ExprRef) -> Result<()> {
        if !self.semantics.order_by_non_integer_literal()
            && matches!(
                ast.expr_as::<ast::LiteralExpr>(item),
                Some(&ast::LiteralExpr { kind, text })
                    if kind != LiteralKind::Number
                        || ast.string(text).contains(['.', 'e', 'E'])
            )
        {
            return Err(Error::binder(
                "ORDER BY non-integer literal has no effect.\n* SET order_by_non_integer_literal=true to allow this behavior.",
            ));
        }
        Ok(())
    }

    /// The rule of [`DistinctOrder::Postgres`] for what a `SELECT DISTINCT` sorts on, as
    /// `transformDistinctClause` and `transformDistinctOnClause` check it. A plain `DISTINCT`
    /// sorts only on the columns that it selects. The `ORDER BY` of a `DISTINCT ON` starts with
    /// the expressions of the `DISTINCT ON`, in any order, and the error is at the first one that
    /// comes after a key that is not one of them.
    pub(super) fn distinct_order(
        &self,
        ast: &Ast,
        distinct: Distinct,
        output: &Scope,
        sorted: &[Sorted],
    ) -> Result<()> {
        if self.semantics.distinct_order() != DistinctOrder::Postgres {
            return Ok(());
        }
        let misplaced = |written: ast::ExprRef, message: &str| {
            Err(Error::binder(message.to_string())
                .state(SqlState::INVALID_COLUMN_REFERENCE)
                .with_span(ast.leftmost_span(written)))
        };
        let items = match distinct {
            Distinct::No => return Ok(()),
            Distinct::Yes => {
                return match sorted.iter().find(|key| key.extra) {
                    Some(key) => misplaced(
                        key.written,
                        "for SELECT DISTINCT, ORDER BY expressions must appear in select list",
                    ),
                    None => Ok(()),
                };
            }
            Distinct::On(items) => ast.expr_list(items),
        };
        let mut on = Vec::with_capacity(items.len());
        for &item in items {
            if let Some(position) = self.output_position(ast, item, output)? {
                on.push((position, item));
            }
        }
        let message = "SELECT DISTINCT ON expressions must match initial ORDER BY expressions";
        // A key that sorts on a column a second time is no key, as `addTargetToSortList` drops it.
        let mut keys: Vec<usize> = Vec::with_capacity(sorted.len());
        let mut skipped = false;
        for key in sorted {
            if keys.contains(&key.position) {
                continue;
            }
            keys.push(key.position);
            match on.iter().find(|(position, _)| *position == key.position) {
                Some(&(_, item)) if skipped => return misplaced(item, message),
                Some(_) => {}
                None => skipped = true,
            }
        }
        if skipped
            && let Some(&(_, item)) = on.iter().find(|(position, _)| !keys.contains(position))
        {
            return misplaced(item, message);
        }
        Ok(())
    }

    /// The rule of [`SortOperators::Postgres`] for a key, as `get_sort_group_operators` checks
    /// it: a key that sorts needs the ordering operator of its type, and each key needs the
    /// equality operator. The operators come from the default btree or hash operator class of
    /// the type, so a type with none, such as `json`, is error 42883 at `span`. A type that
    /// PostgreSQL does not have is left to the pin.
    pub(crate) fn sort_group_operators(
        &self,
        ty: &LogicalType,
        sorts: bool,
        span: Span,
    ) -> Result<()> {
        if self.semantics.sort_operators() != SortOperators::Postgres {
            return Ok(());
        }
        let Some(oid) = crate::bind::pgcalls::exact_oid(ty) else {
            return Ok(());
        };
        let name = brew_pgtypes::format_type(oid);
        let error = |missing: &str| {
            Error::binder(format!("could not identify {missing} operator for type {name}"))
                .state(SqlState::UNDEFINED_FUNCTION)
                .with_span(span)
        };
        if sorts && !brew_pgtypes::has_ordering(oid) {
            return Err(
                error("an ordering").hint("Use an explicit ordering operator or modify the query.")
            );
        }
        if !brew_pgtypes::has_equality(oid) {
            return Err(error("an equality"));
        }
        Ok(())
    }

    /// The rule of [`SortOperators::Postgres`] for the keys of a `DISTINCT`, as
    /// `transformDistinctClause` and `transformDistinctOnClause` check them: each column that a
    /// plain `DISTINCT` selects, or each expression of a `DISTINCT ON`, needs the equality
    /// operator of its type. `exprs` are the columns that the query selects and `on` the bound
    /// expressions of a `DISTINCT ON`.
    pub(super) fn distinct_operators(
        &self,
        ast: &Ast,
        distinct: Distinct,
        targets: &[ast::Target],
        exprs: &[ExprRef],
        on: &[ExprRef],
    ) -> Result<()> {
        let keys: Vec<(ExprRef, ast::ExprRef)> = match distinct {
            Distinct::No => return Ok(()),
            // A star selects more than one column, and its columns are placed at the star.
            Distinct::Yes => {
                let written = |at: usize| match targets.len() == exprs.len() {
                    true => targets[at].expr,
                    false => targets.first().map_or(NONE, |target| target.expr),
                };
                exprs.iter().enumerate().map(|(at, &expr)| (expr, written(at))).collect()
            }
            Distinct::On(items) => {
                on.iter().copied().zip(ast.expr_list(items).iter().copied()).collect()
            }
        };
        for (expr, written) in keys {
            let ty = self.plan.expr_type(expr).clone();
            self.sort_group_operators(&ty, false, ast.leftmost_span(written))?;
        }
        Ok(())
    }

    /// The rule of [`SortOperators::Postgres`] for the arguments of a `DISTINCT` aggregate, as
    /// `transformAggregateCall` checks them: each one needs the equality operator of its type,
    /// and then the ordering operator, because the aggregate sorts its inputs to find the values
    /// that are the same.
    pub(crate) fn distinct_aggregate_operators(
        &self,
        ast: &Ast,
        args: &[ast::ExprRef],
        bound: &[ExprRef],
    ) -> Result<()> {
        for (&arg, &written) in bound.iter().zip(args) {
            let ty = self.plan.expr_type(arg).clone();
            self.sort_group_operators(&ty, false, ast.leftmost_span(written))?;
        }
        if self.semantics.sort_operators() != SortOperators::Postgres {
            return Ok(());
        }
        for (&arg, &written) in bound.iter().zip(args) {
            let ty = self.plan.expr_type(arg);
            if let Some(oid) = crate::bind::pgcalls::exact_oid(ty)
                && !brew_pgtypes::has_ordering(oid)
            {
                return Err(Error::binder(format!(
                    "could not identify an ordering operator for type {}",
                    brew_pgtypes::format_type(oid)
                ))
                .state(SqlState::UNDEFINED_FUNCTION)
                .detail("Aggregates with DISTINCT must be able to sort their inputs.")
                .with_span(ast.leftmost_span(written)));
            }
        }
        Ok(())
    }

    /// The expressions a `DISTINCT ON` names, which have to be columns of the output.
    pub(super) fn distinct_on(
        &mut self,
        ast: &Ast,
        distinct: Distinct,
        output: &Scope,
    ) -> Result<Vec<ExprRef>> {
        let Distinct::On(items) = distinct else {
            return Ok(Vec::new());
        };
        let items = ast.expr_list(items).to_vec();
        let mut on = Vec::with_capacity(items.len());
        for item in items {
            let Some(position) = self.output_position(ast, item, output)? else {
                return Err(Error::not_implemented(
                    "DISTINCT ON an expression that is not in the select list",
                ));
            };
            let column = &output.columns[position];
            let (binding, ty) = (column.binding, column.ty.clone());
            on.push(self.plan.add_expression(ColumnExpr::new(binding), ty));
        }
        Ok(on)
    }

    /// The `LIMIT` and the `OFFSET`, over the rows everything else in the query produced.
    ///
    /// The scope is taken by reference because a limit the binder could not work out reads its
    /// number off a query joined in underneath, and that join puts a column in the rows which the
    /// query did not ask for. A projection over the limit drops it again, and the scope has to say
    /// so, since its bindings are what anything above this reads.
    pub(super) fn apply_limit(
        &mut self,
        ast: &Ast,
        query: &ast::Query,
        input: NodeRef,
        scope: &mut Scope,
    ) -> Result<NodeRef> {
        let waiting = self.scalar_subqueries.len();
        if query.limit_percent {
            let percent = self.share(ast, query.limit)?;
            let offset = self.skipped(ast, query.offset)?;
            let node = |binder: &mut Self, input| match percent {
                Some(percent) => binder.add_node(logical::LimitPercent { input, percent, offset }),
                // A null share is no limit at all, the same as a null row count, so what is left
                // is whatever the offset asked for.
                None => binder.limited(input, Bound::All, offset),
            };
            return self.over_subqueries(waiting, input, scope, node);
        }
        if query.with_ties {
            let count = self.count_bound(ast, query.limit, "LIMIT")?;
            let offset = self.skipped(ast, query.offset)?;
            let keys = self.tied_on(input);
            let node = |binder: &mut Self, input| match count {
                // A count that is null when the plan is built is every row, and then no row is
                // left over to tie with the last one.
                Bound::All => binder.limited(input, Bound::All, offset),
                count => binder.add_node(logical::LimitTies { input, keys, count, offset }),
            };
            return self.over_subqueries(waiting, input, scope, node);
        }
        let count = self.count_bound(ast, query.limit, "LIMIT")?;
        let offset = self.skipped(ast, query.offset)?;
        let node = |binder: &mut Self, input| binder.limited(input, count, offset);
        self.over_subqueries(waiting, input, scope, node)
    }

    /// The sort keys a `WITH TIES` compares rows on, which are the ones of the `ORDER BY` just below
    /// the limit.
    ///
    /// A `DISTINCT ON` has its sort below the distinct, and the distinct keeps the order. An
    /// `ORDER BY` that left no key, which is one of constants only, is no keys at all, and then
    /// every row ties with every other one.
    pub(super) fn tied_on(&self, input: NodeRef) -> crate::plan::Slice {
        {
            let matched_relation = self.plan.node(input);

            if let Some(logical::Sort { keys, .. }) =
                matched_relation.downcast_ref::<logical::Sort>()
            {
                *keys
            } else if let Some(logical::Distinct { input, .. }) =
                matched_relation.downcast_ref::<logical::Distinct>()
            {
                {
                    if let Some(logical::Sort { keys, .. }) =
                        (self.plan.node(*input)).downcast_ref::<logical::Sort>()
                    {
                        *keys
                    } else {
                        crate::plan::Slice::default()
                    }
                }
            } else {
                crate::plan::Slice::default()
            }
        }
    }

    /// The offset a query wrote, as nought rows skipped when it wrote none.
    ///
    /// An offset the query left off is nought rows skipped, where a limit it left off is every row
    /// emitted, so the two clauses read the same word differently.
    pub(super) fn skipped(&mut self, ast: &Ast, written: ast::ExprRef) -> Result<Bound> {
        Ok(match self.count_bound(ast, written, "OFFSET")? {
            Bound::All => Bound::Rows(0),
            named => named,
        })
    }

    /// Builds a limit node over `input`, joining in whatever queries its bounds turned out to need.
    ///
    /// A bound the binder could not work out reads its number off a column, and that column comes
    /// from a query joined in underneath. The join puts a column in the rows nobody asked for, so a
    /// projection over the limit drops it again and the scope is told to read that projection. When
    /// no query had to be joined in there is nothing to drop and the limit stands on its own.
    pub(super) fn over_subqueries(
        &mut self,
        waiting: usize,
        input: NodeRef,
        scope: &mut Scope,
        node: impl FnOnce(&mut Self, NodeRef) -> NodeRef,
    ) -> Result<NodeRef> {
        let joined = self.scalar_subqueries.split_off(waiting);
        if joined.is_empty() {
            return Ok(node(self, input));
        }
        let mut input = input;
        for pending in joined {
            input = self.attach_subquery(input, pending);
        }
        let limit = node(self, input);
        Ok(self.reproject(limit, scope))
    }

    /// A row count limit over `input`, or `input` itself when neither half of the clause asks for
    /// anything.
    pub(super) fn limited(&mut self, input: NodeRef, count: Bound, offset: Bound) -> NodeRef {
        if count == Bound::All && offset == Bound::Rows(0) {
            return input;
        }
        self.add_node(logical::Limit { input, count, offset })
    }

    /// A projection over `node` handing back exactly the columns `scope` names.
    ///
    /// The scope's bindings are rewritten to this projection's, because its columns are the ones
    /// anything above reads. Only a limit that had a query joined in under it wants this, and only
    /// because there is not always a projection above to drop the column that join added.
    pub(super) fn reproject(&mut self, node: NodeRef, scope: &mut Scope) -> NodeRef {
        let index = self.fresh_index();
        let mut exprs = Vec::with_capacity(scope.columns.len());
        let mut names = Vec::with_capacity(scope.columns.len());
        for column in &scope.columns {
            exprs
                .push(self.plan.add_expression(ColumnExpr::new(column.binding), column.ty.clone()));
            names.push(self.plan.intern(&column.name));
        }
        for (at, column) in scope.columns.iter_mut().enumerate() {
            column.binding = ColumnBinding::new(index, at as u32);
        }
        self.carry_rowids(scope, 0..usize::MAX, index, &mut exprs, &mut names);
        let exprs = self.plan.add_expr_list(&exprs);
        let names = self.plan.add_name_list(&names);
        self.add_node(logical::Project { input: node, index, exprs, names })
    }

    /// The share of the input a `LIMIT n PERCENT` names.
    ///
    /// The same evaluation as a row count and a different type at the end of it: the value is cast
    /// to `DOUBLE` rather than to `BIGINT`, so `LIMIT '30'%` is thirty percent and `LIMIT true%` is
    /// one percent, which is what the pin answers. A null is no limit at all.
    ///
    /// The range is checked here because the pin checks it here. `LIMIT 101 PERCENT` fails an
    /// `EXPLAIN` on the pinned binary, so it is refused while the query is planned and not when it
    /// is run, and a `NAN` is outside the range like any other value that is not between nought and
    /// a hundred.
    ///
    /// What the binder cannot work out is a subquery and a call that answers differently every
    /// time, the same two things a row count cannot work out, and those become a [`Share::Read`]
    /// over the expression. The value is checked where it turns up instead, which is the executor.
    /// Only the sign can be written that way, because the grammar refuses `PERCENT` after a closing
    /// bracket, but nothing below here depends on which of the two was typed.
    pub(super) fn share(&mut self, ast: &Ast, written: ast::ExprRef) -> Result<Option<Share>> {
        if written == NONE {
            return Ok(None);
        }
        self.clause = "LIMIT clause";
        let scope = Scope::empty();
        let bound = self.bind_expr(ast, written, &scope)?;
        let Some(value) = fold::value_of(&self.plan, bound)? else {
            return Ok(Some(Share::Read(bound)));
        };
        if value.is_null() {
            return Ok(None);
        }
        let percent = percentage(&value)?;
        if !(0.0..=100.0).contains(&percent) {
            return Err(Error::out_of_range(
                "Limit percent out of range, should be between 0% and 100%",
            ));
        }
        Ok(Some(Share::Percent(percent)))
    }

    /// The row count a `LIMIT` or an `OFFSET` names.
    ///
    /// It does not have to be a literal. Anything whose value is settled before the first row is
    /// read will do, so `LIMIT 1 + 1` and `LIMIT CAST(3 AS BIGINT)` are both two, and that is what
    /// the pin does with them: its binder evaluates the expression and writes the number down.
    ///
    /// What is left over is an expression the binder cannot settle, which is a subquery, because it
    /// has to run first, and a call that answers differently every time it is made, such as
    /// `RANDOM()` or `nextval`. Those become a [`Bound::Read`] holding the expression, and the
    /// number comes off the first chunk that reaches the limit. The pin takes both and answers them
    /// the same way.
    ///
    /// The value is cast to `BIGINT` whatever it was written as, which is the whole of the type
    /// rule. `LIMIT '3'` is three rows because the string converts, `LIMIT 2.5` is three rows
    /// because the conversion rounds, `LIMIT true` is one row, and `LIMIT DATE '2020-01-01'` is the
    /// cast refusing a date. Every one of those messages is the cast's own, which is why there is
    /// no type check here to write a worse one. A limit that is read while the query runs is cast
    /// the same way by the operator that reads it, so the two paths answer alike.
    pub(super) fn count_bound(
        &mut self,
        ast: &Ast,
        written: ast::ExprRef,
        clause: &str,
    ) -> Result<Bound> {
        if written == NONE {
            return Ok(Bound::All);
        }
        self.clause = if clause == "OFFSET" { "OFFSET clause" } else { "LIMIT clause" };
        let scope = Scope::empty();
        let bound = self.bind_expr(ast, written, &scope)?;
        // PostgreSQL casts the count to `bigint`, and a parameter takes that type.
        if self.semantics.unknown_types() == UnknownTypes::Postgres {
            self.resolve_placeholder(bound, &LogicalType::BigInt);
        }
        let bound = self.as_count(ast, written, bound, clause)?;
        let Some(value) = fold::value_of(&self.plan, bound)? else {
            return Ok(Bound::Read(bound));
        };
        // A null is no limit at all, the same as leaving the clause off, and the pin agrees:
        // `LIMIT NULL` and `LIMIT CAST(NULL AS INTEGER)` both answer every row.
        if value.is_null() {
            return Ok(Bound::All);
        }
        let texts = self.semantics.error_texts() == ErrorTexts::Postgres;
        row_count(&value, clause, texts).map(Bound::Rows)
    }
}
