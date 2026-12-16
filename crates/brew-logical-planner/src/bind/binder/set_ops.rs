//! SHOW, DESCRIBE, VALUES, and set-operation (UNION/INTERSECT/EXCEPT) binding.

use super::*;

impl<'a> Binder<'a> {
    /// `SHOW name`, resolved while binding so execution receives an ordinary constant plan.
    pub(super) fn bind_show(
        &mut self,
        ast: &Ast,
        query: &ast::Query,
        name: ast::Slice,
        relation: ast::QueryRef,
    ) -> Result<(NodeRef, Scope)> {
        let text = ast.name_text(name);
        let parts: Vec<&str> = ast.name(name).collect();
        let table_exists = self.context.bind.catalog.resolve(self.search_path(), &parts).is_ok();
        let as_table = match self.semantics.show_behavior() {
            ShowBehavior::Auto => table_exists,
            ShowBehavior::Setting => false,
            ShowBehavior::Table => true,
        };
        if as_table {
            return self.bind_describe(ast, query, relation);
        }
        // A name the session has no answer for is either a setting brew has and DuckDB does not, in
        // which case [`Binder::beyond`] reads it, or it is nothing, in which case that says so in
        // upstream's words. `SHOW` prints and printing is text, so a rule's boolean comes back here
        // as the word it reads back as rather than as a boolean column.
        let shown = match self
            .context
            .bind
            .session
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(&text))
        {
            Some((_, value)) => value.to_string(),
            None => match self.beyond(&text)? {
                Some(Value::Varchar(declared)) => declared,
                Some(other) => other.to_string(),
                None => {
                    return Err(Error::catalog(format!(
                        "Setting with name \"{text}\" does not exist"
                    )));
                }
            },
        };
        let field = Field::new(text, LogicalType::Varchar);
        let expr = self.plan.add_constant(Value::Varchar(shown));
        let row = self.plan.add_expr_list(&[expr]);
        let rows = self.plan.add_rows(&[row]);
        let columns = self.plan.add_fields(std::slice::from_ref(&field));
        let index = self.fresh_index();
        let node = self.add_node(logical::Values { index, columns, rows });
        let mut scope = Scope::empty();
        scope.push(Visible {
            table: String::new(),
            name: field.name,
            binding: ColumnBinding::new(index, 0),
            ty: LogicalType::Varchar,
            not_null: false,
            key: None,
            default: None,
            origin: None,
            qualified: false,
            also: None,
            hidden: false,
            using: None,
        });
        Ok((node, scope))
    }

    /// `DESCRIBE <query>`, which is six VARCHAR columns saying what the query returns.
    ///
    /// The query is bound and never run, because binding is the whole of the answer: the names and
    /// the types of a query's columns are settled by the time the binder is done with it, so the
    /// rows of a describe are a constant from there on. That is why this comes out as a `VALUES`
    /// whose rows were computed here rather than as an operator of its own, and it is what makes
    /// `SELECT column_name FROM (DESCRIBE ...) WHERE ...` an ordinary query over an ordinary
    /// relation with no special case above it.
    ///
    /// The six columns, their order and their types are the reference binary's. `key` says which
    /// key of its table a column passed straight through from one is in. `default` is the SQL of the column's `DEFAULT` in the pin's spelling, and
    /// `extra` is empty upstream as well on every table it was asked about. They are here rather
    /// than left out because the width of a result is part of the result, and a program that reads
    /// the fifth column has to find one.
    pub(super) fn bind_describe(
        &mut self,
        ast: &Ast,
        query: &ast::Query,
        inner: ast::QueryRef,
    ) -> Result<(NodeRef, Scope)> {
        let (_, described) = self.bind_query_node(ast, inner)?;
        let fields: Vec<Field> = ["column_name", "column_type", "null", "key", "default", "extra"]
            .iter()
            .map(|name| Field::new(*name, LogicalType::Varchar))
            .collect();
        let mut slices = Vec::with_capacity(described.columns.len());
        for column in described.columns.clone() {
            // `NO` and `YES` and not a boolean, because the column is VARCHAR upstream and a
            // client that prints the result has to get the same four or three characters.
            let written = [
                column.name.clone(),
                column.ty.to_string(),
                if column.not_null { "NO" } else { "YES" }.to_owned(),
            ];
            let mut items: Vec<ExprRef> = written
                .into_iter()
                .map(|text| self.plan.add_constant(Value::Varchar(text)))
                .collect();
            let mark = match column.key {
                Some(mark) => self.plan.add_constant(Value::Varchar(mark.to_owned())),
                None => {
                    let empty = self.plan.add_constant(Value::Null);
                    self.cast_to(empty, &LogicalType::Varchar)
                }
            };
            items.push(mark);
            if let Some(default) = &column.default {
                items.push(self.plan.add_constant(Value::Varchar(default.clone())));
            }
            while items.len() < 6 {
                let empty = self.plan.add_constant(Value::Null);
                items.push(self.cast_to(empty, &LogicalType::Varchar));
            }
            slices.push(self.plan.add_expr_list(&items));
        }
        let rows = self.plan.add_rows(&slices);
        let columns = self.plan.add_fields(&fields);
        let index = self.fresh_index();
        let mut node = self.add_node(logical::Values { index, columns, rows });
        let mut scope = Scope::empty();
        for (at, field) in fields.iter().enumerate() {
            scope.push(Visible {
                table: String::new(),
                name: field.name.clone(),
                binding: ColumnBinding::new(index, at as u32),
                ty: field.ty.clone(),
                not_null: false,
                key: None,
                default: None,
                origin: None,
                qualified: false,
                also: None,
                hidden: false,
                using: None,
            });
        }
        let keys = self.sort_keys(ast, query, &scope, &[])?;
        if !keys.is_empty() {
            let keys = self.plan.add_sort_keys(&keys);
            node = self.add_node(logical::Sort { input: node, keys });
        }
        node = self.apply_limit(ast, query, node, &mut scope)?;
        Ok((node, scope))
    }

    /// A column's default as an expression of the column's type, or a null of that type for a
    /// column with none. A typed null rather than `add_constant`, which would give it the null
    /// type and make the column's type depend on whether a row happened to be inserted into it.
    pub(crate) fn bind_default(&mut self, text: Option<&str>, ty: &LogicalType) -> Result<ExprRef> {
        let Some(text) = text else {
            let value = self.plan.add_value(Value::Null);
            return Ok(self.plan.add_expression(ConstantExpr::new(value), ty.clone()));
        };
        let ast = self.context.parse(&format!("SELECT {text}"))?;
        let found = match ast.statements.first() {
            Some(&ast::Statement::Query(query)) => match ast.query(query).body {
                ast::QueryBody::Select(select) => {
                    ast.target_list(ast.select(select).targets).first().map(|target| target.expr)
                }
                _ => None,
            },
            _ => None,
        };
        let Some(expr) = found else {
            return Err(Error::internal(format!("a default that is not an expression: {text}")));
        };
        let expr = self.bind_expr(&ast, expr, &Scope::empty())?;
        self.checked_cast_to(expr, ty, false)
    }

    /// Whether a projected expression is a column passed straight through from below.
    ///
    /// Only `DESCRIBE` asks, and only to decide whether the `null` column says `NO`. Anything that
    /// is computed is nullable however strict its inputs were, which is both the safe reading and
    /// the one the reference binary gives.
    pub(super) fn passes_through(&self, expr: ExprRef, input: &Scope) -> bool {
        let Some(&ColumnExpr { binding }) = self.plan.expr_as::<ColumnExpr>(expr) else {
            return false;
        };
        input.columns.iter().any(|column| column.binding == binding && column.not_null)
    }

    /// The key a projected expression is in, when it is a column passed straight through from a
    /// table that has one. The same question as [`Self::passes_through`], asked for `DESCRIBE`'s
    /// `key` column.
    pub(super) fn key_through(&self, expr: ExprRef, input: &Scope) -> Option<&'static str> {
        self.through(expr, input).and_then(|column| column.key)
    }

    /// The column a projected expression passes straight through from below, if it is one.
    pub(crate) fn through<'s>(&self, expr: ExprRef, input: &'s Scope) -> Option<&'s Visible> {
        let &ColumnExpr { binding } = self.plan.expr_as::<ColumnExpr>(expr)?;
        input.columns.iter().find(|column| column.binding == binding)
    }

    /// The table column that a target passes straight through, from below or, as PostgreSQL's
    /// `markTargetListOrigins` finds it, from a query around this one.
    pub(super) fn origin_through(&self, expr: ExprRef, input: &Scope) -> Option<Origin> {
        let &ColumnExpr { binding } = self.plan.expr_as::<ColumnExpr>(expr)?;
        std::iter::once(input)
            .chain(self.outer_scopes.iter().rev())
            .flat_map(|visible| visible.columns.iter())
            .find(|column| column.binding == binding)
            .and_then(|column| column.origin)
    }

    /// `VALUES (1, 'a'), (2, 'b')`, as a query in its own right.
    ///
    /// The column names are `col0`, `col1` and so on, which is what DuckDB calls them, and the
    /// column types are what every row in that position promotes to. Promotion is the same rule a
    /// set operation uses, and for the same reason: a column has one type and the rows have to
    /// agree on it before anything downstream can read the column.
    pub(super) fn bind_values(
        &mut self,
        ast: &Ast,
        query: &ast::Query,
        rows: ast::Slice,
    ) -> Result<(NodeRef, Scope)> {
        let written = ast.rows(rows).to_vec();
        let Some(first) = written.first() else {
            return Err(Error::binder("VALUES needs at least one row"));
        };
        let width = first.len as usize;
        for (at, row) in written.iter().enumerate() {
            if row.len as usize != width {
                let error = Error::binder(format!(
                    "VALUES lists must all be the same length, expected {width} columns but row {} has {}",
                    at + 1,
                    row.len
                ))
                .state(SqlState::SYNTAX_ERROR)
                .pg("VALUES lists must all be the same length");
                return Err(match ast.expr_list(*row).first() {
                    Some(&first) => error.with_span(ast.expr_span(first)),
                    None => error,
                });
            }
        }
        // A row of a `VALUES` cannot see a column, because there is nothing under it to see.
        let empty = Scope::empty();
        // A row can be narrower than the columns of the `INSERT`, when the values go to the leading
        // columns as in PostgreSQL. It lands in the first columns, so it reads only those.
        let mut defaults = self.insert_defaults.take();
        let mut inputs = self.insert_inputs.take().unwrap_or_default();
        if let Some(defaults) = defaults.as_mut() {
            defaults.truncate(width);
        }
        inputs.truncate(width);
        let previous = std::mem::replace(&mut self.clause, "VALUES clause");
        let mut bound: Vec<Vec<ExprRef>> = Vec::with_capacity(written.len());
        // The scalar queries of each row, which join into the one row that row is made from.
        let mut waiting: Vec<Vec<PendingSubquery>> = Vec::with_capacity(written.len());
        for row in &written {
            let before = self.scalar_subqueries.len();
            let mut items = Vec::with_capacity(width);
            for (at, &expr) in ast.expr_list(*row).iter().enumerate() {
                let column = defaults.as_ref().and_then(|defaults| defaults.get(at));
                items.push(
                    if ast.is_expr::<ast::DefaultExpr>(expr)
                        && let Some((ty, default)) = column
                    {
                        self.bind_default(default.as_deref(), ty)?
                    } else {
                        match inputs.get(at).and_then(|&oid| self.read_literal(ast, expr, oid)) {
                            Some(value) => value?,
                            None => self.bind_expr(ast, expr, &empty)?,
                        }
                    },
                );
            }
            bound.push(items);
            waiting.push(self.scalar_subqueries.split_off(before));
        }
        self.clause = previous;
        // The rows of an `INSERT ... VALUES` are cast to the columns they land in, one by one,
        // rather than to a type they all agree on first. So `('a'), (2)` goes into a VARCHAR
        // column and `('1'), (2.5)` into an INTEGER one, both of which the pin takes, though
        // neither pair has a type in common on its own.
        if let Some(defaults) = defaults.as_ref().filter(|defaults| defaults.len() == width) {
            let types = defaults.iter().map(|(ty, _)| ty.clone()).collect();
            return self.values_node(ast, query, &bound, waiting, types);
        }
        if self.semantics.common_types() == CommonTypes::Postgres {
            for at in 0..width {
                let column: Vec<ast::ExprRef> =
                    written.iter().map(|&row| ast.expr_list(row)[at]).collect();
                let mut values: Vec<ExprRef> = bound.iter().map(|row| row[at]).collect();
                self.common_type(ast, &column, &mut values, Some("VALUES"))?;
                for (row, value) in bound.iter_mut().zip(values) {
                    row[at] = value;
                }
            }
        }
        let mut types = Vec::with_capacity(width);
        for at in 0..width {
            let mut ty = self.plan.expr_type(bound[0][at]).clone();
            for row in &bound[1..] {
                let other = self.plan.expr_type(row[at]).clone();
                ty = ty.promote(&other).ok_or_else(|| {
                    Error::binder(format!(
                        "Cannot combine a value of type {ty} with a value of type {other} in column {} of a VALUES",
                        at + 1
                    ))
                })?;
            }
            types.push(ty);
        }
        self.values_node(ast, query, &bound, waiting, types)
    }

    /// The `VALUES` node over rows already bound, each cast to the type of its column.
    ///
    /// A row with a scalar query in it reads the result of that query, which a `VALUES` node has
    /// no input to read from. Such a row is a projection over one row that the queries join into
    /// instead, and the rows are put back together in the order they were written with a
    /// `UNION ALL`. The rows between two such rows stay one `VALUES` node.
    pub(super) fn values_node(
        &mut self,
        ast: &Ast,
        query: &ast::Query,
        bound: &[Vec<ExprRef>],
        waiting: Vec<Vec<PendingSubquery>>,
        types: Vec<LogicalType>,
    ) -> Result<(NodeRef, Scope)> {
        let (prefix, first) = match self.semantics.values_names() {
            ValuesNames::FromZero => ("col", 0),
            ValuesNames::FromOne => ("column", 1),
        };
        let fields: Vec<Field> = types
            .iter()
            .enumerate()
            .map(|(at, ty)| Field::new(format!("{prefix}{}", at + first), ty.clone()))
            .collect();
        let columns = self.plan.add_fields(&fields);
        let names: Vec<_> = fields.iter().map(|field| self.plan.intern(&field.name)).collect();
        let names = self.plan.add_name_list(&names);
        let mut parts: Vec<(NodeRef, u32)> = Vec::new();
        let mut slices = Vec::with_capacity(bound.len());
        for (row, pending) in bound.iter().zip(waiting) {
            let items: Vec<ExprRef> = row
                .iter()
                .zip(&types)
                .map(|(&expr, ty)| self.checked_cast_to(expr, ty, false))
                .collect::<Result<_>>()?;
            if pending.is_empty() {
                slices.push(self.plan.add_expr_list(&items));
                continue;
            }
            if !slices.is_empty() {
                let rows = self.plan.add_rows(&std::mem::take(&mut slices));
                let index = self.fresh_index();
                parts.push((self.add_node(logical::Values { index, columns, rows }), index));
            }
            let mut input = self.add_node(logical::Dummy);
            for pending in pending {
                input = self.attach_subquery(input, pending);
            }
            let exprs = self.plan.add_expr_list(&items);
            let index = self.fresh_index();
            parts.push((self.add_node(logical::Project { input, index, exprs, names }), index));
        }
        if !slices.is_empty() || parts.is_empty() {
            let rows = self.plan.add_rows(&slices);
            let index = self.fresh_index();
            parts.push((self.add_node(logical::Values { index, columns, rows }), index));
        }
        let mut parts = parts.into_iter();
        let (mut node, mut index) = parts.next().expect("a VALUES has a part");
        for (right, _) in parts {
            index = self.fresh_index();
            let (kind, all) = (SetOpKind::Union, true);
            node = self.add_node(logical::SetOp { left: node, right, kind, all, index });
        }
        let mut scope = Scope::empty();
        for (at, field) in fields.iter().enumerate() {
            scope.push(Visible {
                table: String::new(),
                name: field.name.clone(),
                binding: ColumnBinding::new(index, at as u32),
                ty: field.ty.clone(),
                not_null: false,
                key: None,
                default: None,
                origin: None,
                qualified: false,
                also: None,
                hidden: false,
                using: None,
            });
        }
        let keys = self.sort_keys(ast, query, &scope, &[])?;
        if !keys.is_empty() {
            let keys = self.plan.add_sort_keys(&keys);
            node = self.add_node(logical::Sort { input: node, keys });
        }
        node = self.apply_limit(ast, query, node, &mut scope)?;
        Ok((node, scope))
    }

    pub(super) fn bind_set_op(
        &mut self,
        ast: &Ast,
        query: &ast::Query,
        operator: Operator,
        left: ast::QueryRef,
        right: ast::QueryRef,
    ) -> Result<(NodeRef, Scope)> {
        // A parameter of no type in one side takes the type of the column of the other side.
        self.unknowns_kept = true;
        let (left_node, mut left_scope) = self.bind_query_node(ast, left)?;
        self.unknowns_kept = true;
        let (right_node, mut right_scope) = self.bind_query_node(ast, right)?;
        let mut common = Vec::new();
        if !operator.by_name
            && left_scope.len() == right_scope.len()
            && self.semantics.common_types() == CommonTypes::Postgres
        {
            let sides = [(left, left_node, &mut left_scope), (right, right_node, &mut right_scope)];
            common = self.set_op_types(ast, operator.op, sides)?;
        }
        let mut merged = if operator.by_name {
            match_by_name(&left_scope, &right_scope)?
        } else {
            match_by_position(&left_scope, &right_scope, operator.op)
                .map_err(|error| error.with_fallback_span(first_column(ast, right)))?
        };
        let mut declared = vec![None; merged.len()];
        for ((column, (ty, typed)), declared) in merged.iter_mut().zip(common).zip(&mut declared) {
            if let Some(ty) = ty {
                column.ty = ty;
            }
            *declared = typed.map(Origin::typed);
        }
        let index = self.fresh_index();
        let all = operator.quantifier == Quantifier::All;
        if !all {
            for (at, column) in merged.iter().enumerate() {
                let span = set_op_column(ast, left, at, left_scope.len());
                self.sort_group_operators(&column.ty, false, span)?;
            }
        }
        let sides: Vec<[Option<(ColumnBinding, LogicalType)>; 2]> = merged
            .iter()
            .map(|column| {
                let side = |scope: &Scope, at: Option<usize>| {
                    at.map(|at| (scope.columns[at].binding, scope.columns[at].ty.clone()))
                };
                [side(&left_scope, column.left), side(&right_scope, column.right)]
            })
            .collect();
        self.set_op_collations(index, &sides, operator.op == SetOp::Union && all)?;
        let conformed = self.conform(left_node, &left_scope, &merged, |column| column.left)?;
        let left_columns = self.conformed(left_node, conformed, &left_scope, &merged, true);
        let left_node = conformed;
        let conformed = self.conform(right_node, &right_scope, &merged, |column| column.right)?;
        let right_columns = self.conformed(right_node, conformed, &right_scope, &merged, false);
        let right_node = conformed;
        let kind = match operator.op {
            SetOp::Union => SetOpKind::Union,
            SetOp::Except => SetOpKind::Except,
            SetOp::Intersect => SetOpKind::Intersect,
        };
        let columns: Vec<(String, LogicalType)> =
            merged.iter().map(|column| (column.name.clone(), column.ty.clone())).collect();
        let sides = [(left_node, left_columns), (right_node, right_columns)];
        // UNION alone removes duplicates and UNION ALL keeps them, which is the one place the
        // unwritten quantifier and ALL disagree.
        let mut node = match self.collated_set_op(kind, all, index, sides, &columns)? {
            Some(node) => node,
            None => self.add_node(logical::SetOp {
                left: left_node,
                right: right_node,
                kind,
                all,
                index,
            }),
        };
        let mut scope = Scope::empty();
        for (at, column) in merged.iter().enumerate() {
            scope.push(Visible {
                table: String::new(),
                name: column.name.clone(),
                binding: ColumnBinding::new(index, at as u32),
                ty: column.ty.clone(),
                // A column of a set operation is nullable whatever the two sides were, because a
                // column that refuses nulls on one side and takes them on the other takes them.
                not_null: false,
                key: None,
                default: None,
                origin: declared[at],
                qualified: false,
                also: None,
                hidden: false,
                using: None,
            });
        }
        // Above a set operation there is nothing but the output columns, so an ORDER BY term is
        // either a position, an output name, or an expression over the output, and never needs a
        // column projected for it that the query did not ask for.
        let keys = self.sort_keys(ast, query, &scope, &[])?;
        if !keys.is_empty() {
            let keys = self.plan.add_sort_keys(&keys);
            node = self.add_node(logical::Sort { input: node, keys });
        }
        node = self.apply_limit(ast, query, node, &mut scope)?;
        Ok((node, scope))
    }

    /// The types of the columns of a set operation in a PostgreSQL session, the rule of
    /// `transformSetOperationTree`, with one entry for each column.
    ///
    /// The two columns at a position take the type of `select_common_type`, and two categories
    /// are error 42804 `UNION types integer and boolean cannot be matched` at the column of the
    /// side that does not match. A string literal that a plain `SELECT` writes as its column has
    /// no type of its own, so it is read with the input function of the common type, and its error
    /// is at the literal. The entry is the common type when the two sides hold different types,
    /// and `None` when they hold the same one or when the rule leaves the column to the pin.
    ///
    /// A side reads as the type its column declares, so a `char(n)` column is a `bpchar` and not
    /// the `text` its value is. The second entry is the PostgreSQL type of the column when it says
    /// more than the type of its value: the common type, with the type modifier of the two sides
    /// when they have the same type and modifier, as `select_common_typmod` keeps it.
    pub(super) fn set_op_types(
        &mut self,
        ast: &Ast,
        op: SetOp,
        mut sides: [(ast::QueryRef, NodeRef, &mut Scope); 2],
    ) -> Result<Vec<(Option<LogicalType>, Option<DeclaredType>)>> {
        let width = sides[0].2.len();
        let mut common = Vec::with_capacity(width);
        'column: for at in 0..width {
            let mut written = [None; 2];
            let mut types = [None; 2];
            let mut typmods = [None; 2];
            for (side, (query, _, scope)) in sides.iter().enumerate() {
                let (expr, ty) = side_type(ast, *query, scope, at);
                written[side] = expr;
                match ty {
                    // A parameter of no type takes the type of the other side in `conform`.
                    SideType::Parameter | SideType::Other => {
                        common.push((None, None));
                        continue 'column;
                    }
                    SideType::Unknown => {}
                    SideType::Typed(oid, typmod) => {
                        types[side] = Some(oid);
                        typmods[side] = Some(typmod);
                    }
                }
            }
            let oid = brew_pgtypes::common_type(&types).map_err(|mismatch| {
                let first = brew_pgtypes::format_type(mismatch.first);
                let other = brew_pgtypes::format_type(mismatch.other);
                let (query, _, _) = &sides[mismatch.at];
                let span = written[mismatch.at]
                    .map_or_else(|| first_column(ast, *query), |expr| ast.leftmost_span(expr));
                Error::binder(format!("{} types {first} and {other} cannot be matched", op.name()))
                    .state(SqlState::DATATYPE_MISMATCH)
                    .with_span(span)
            })?;
            let Some(target) = brew_pgtypes::logical_type(oid) else {
                common.push((None, None));
                continue;
            };
            // A side of another type, or one of no type, leaves the column with no modifier.
            let typmod = match (types, typmods) {
                ([Some(left), Some(right)], [Some(one), Some(other)])
                    if left == oid && right == oid && one == other =>
                {
                    one
                }
                _ => -1,
            };
            let declared = (Some(oid) != postgres_oid(&target) || typmod != -1)
                .then_some(DeclaredType { oid, typmod });
            for (side, (_, node, scope)) in sides.iter_mut().enumerate() {
                let Some(expr) = written[side] else { continue };
                if scope.columns[at].ty == target {
                    continue;
                }
                let Some(value) = self.read_literal(ast, expr, oid) else { continue };
                let value = self.cast_to(value?, &target);
                // The literal is the column of the projection of its `SELECT`, which takes the
                // value read in its place. Under an `ORDER BY` or a `LIMIT` the side is cast to
                // the type in `conform`, which gives the same value.
                let binding = scope.columns[at].binding;
                let Some(logical::Project { index, exprs, .. }) =
                    (self.plan.node(*node)).downcast_ref::<logical::Project>().copied()
                else {
                    continue;
                };
                if index != binding.table {
                    continue;
                }
                let mut list = self.plan.expr_list(exprs).to_vec();
                list[binding.column as usize] = value;
                let list = self.plan.add_expr_list(&list);
                if let Some(logical::Project { exprs, .. }) =
                    (self.plan.node_mut(*node)).downcast_mut::<logical::Project>()
                {
                    *exprs = list;
                }
                scope.columns[at].ty = target.clone();
            }
            // Two nulls are the common type too, which is `text`.
            let (one, other) = (&sides[0].2.columns[at].ty, &sides[1].2.columns[at].ty);
            let same = one == other && *one != LogicalType::Null;
            common.push((if same { None } else { Some(target) }, declared));
        }
        Ok(common)
    }

    /// Projects one side of a set operation onto the columns the operation comes out with.
    ///
    /// `pick` says which column of this side each output column is. It answers nothing for a
    /// column only the other side wrote, which happens under `BY NAME` and which this side fills
    /// with a null, since that is the row it would have written if it had written the column.
    pub(super) fn conform(
        &mut self,
        node: NodeRef,
        scope: &Scope,
        merged: &[Merged],
        pick: impl Fn(&Merged) -> Option<usize>,
    ) -> Result<NodeRef> {
        let unchanged = merged.len() == scope.len()
            && merged
                .iter()
                .enumerate()
                .all(|(at, column)| pick(column) == Some(at) && column.ty == scope.columns[at].ty);
        if unchanged {
            return Ok(node);
        }
        let index = self.fresh_index();
        let mut exprs = Vec::with_capacity(merged.len());
        let mut names = Vec::with_capacity(merged.len());
        for column in merged {
            let expr = match pick(column) {
                Some(at) => {
                    let held = &scope.columns[at];
                    self.plan.add_expression(ColumnExpr::new(held.binding), held.ty.clone())
                }
                None => self.plan.add_constant(Value::Null),
            };
            exprs.push(self.checked_cast_to(expr, &column.ty, false)?);
            names.push(self.plan.intern(&column.name));
        }
        let exprs = self.plan.add_expr_list(&exprs);
        let names = self.plan.add_name_list(&names);
        Ok(self.add_node(logical::Project { input: node, index, exprs, names }))
    }

    /// The columns `conform` left `before` with as `after`, which are the columns of the
    /// projection it added or, when it added none, the columns of the side as they were.
    pub(super) fn conformed(
        &self,
        before: NodeRef,
        after: NodeRef,
        scope: &Scope,
        merged: &[Merged],
        left: bool,
    ) -> Vec<ColumnBinding> {
        if before != after
            && let Some(logical::Project { index, .. }) =
                (self.plan.node(after)).downcast_ref::<logical::Project>().copied()
        {
            return (0..merged.len()).map(|at| ColumnBinding::new(index, at as u32)).collect();
        }
        merged
            .iter()
            .enumerate()
            .map(|(at, column)| {
                let picked = if left { column.left } else { column.right };
                scope.columns[picked.unwrap_or(at)].binding
            })
            .collect()
    }
}
