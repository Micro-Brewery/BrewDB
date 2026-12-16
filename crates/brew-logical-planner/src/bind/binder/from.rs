//! FROM clause, table/view/CTE resolution, and JOIN binding.

use super::*;

impl<'a> Binder<'a> {
    /// Refuses an aggregate in a block that reads, in its own `FROM`, a recursive definition whose
    /// recursive side is being bound. PostgreSQL makes this check last of its checks on the
    /// grouping, as `parseCheckAggregates` in `parse_agg.c` does, and gives the place of the first
    /// aggregate. A read inside a subquery of the `FROM` is a block of its own and does not count.
    pub(super) fn check_recursive_aggregates(
        &self,
        ast: &Ast,
        written: &ast::Select,
    ) -> Result<()> {
        if self.semantics.recursive_union() != RecursiveUnion::Postgres
            || self.recursing.is_empty()
            || self.aggregation.as_ref().is_none_or(|held| held.aggregates.is_empty())
        {
            return Ok(());
        }
        fn reads(ast: &Ast, source: ast::SourceRef, recursing: &[u32]) -> bool {
            match ast.source(source) {
                ast::Source::Cte { cte, .. } => recursing.contains(&cte),
                ast::Source::Join { left, right, .. } => {
                    reads(ast, left, recursing) || reads(ast, right, recursing)
                }
                _ => false,
            }
        }
        if !ast.source_list(written.from).iter().any(|&source| reads(ast, source, &self.recursing))
        {
            return Ok(());
        }
        let first = ast
            .target_list(written.targets)
            .iter()
            .map(|target| target.expr)
            .chain([written.having])
            .find_map(|expr| crate::bind::expr::first_aggregate(ast, expr, &|_| false));
        let error = Error::binder(
            "aggregate functions are not allowed in a recursive query's recursive term",
        )
        .state(SqlState::INVALID_RECURSION);
        Err(match first {
            Some(call) => error.with_span(ast.expr_span(call)),
            None => error.unplaced(),
        })
    }

    pub(super) fn bind_from(&mut self, ast: &Ast, from: ast::Slice) -> Result<(NodeRef, Scope)> {
        let sources = ast.source_list(from).to_vec();
        let Some((first, rest)) = sources.split_first() else {
            // No FROM clause is one row of no columns, which is what SELECT 1 sits on. Not an
            // empty table: an empty table would make SELECT 1 return nothing.
            return Ok((self.add_node(logical::Dummy), Scope::empty()));
        };
        let (mut node, mut scope) = self.bind_source(ast, *first)?;
        for (at, source) in rest.iter().enumerate() {
            let (right, right_scope, correlations) = self.bind_lateral(ast, *source, &scope)?;
            self.distinct_table_names(ast, &sources[..=at], *source)?;
            node = if correlations.is_empty() {
                self.add_node(logical::CrossProduct { left: node, right })
            } else {
                let conditions = self.plan.add_expr_list(&[]);
                self.add_node(logical::DependentJoin {
                    left: node,
                    right,
                    kind: JoinKind::Inner,
                    conditions,
                })
            };
            scope = scope.concat(right_scope);
        }
        Ok((node, scope))
    }

    /// Binds one FROM entry with everything written to its left already visible.
    ///
    /// That is what LATERAL means, and it is what a comma separated FROM does here whether the word
    /// was written or not, because the pinned build resolves `FROM o, (SELECT o.k + 1)` without it.
    /// PostgreSQL does not: a subquery written without the word is closed, and a name in it skips
    /// the left and resolves in the query around, so `(select q2) y` reads the `q2` of an
    /// enclosing query and not the one of its neighbour. A function is open in both.
    ///
    /// The columns of the left that the entry read come back with it, and an entry that read none
    /// is an ordinary product. The rest are somebody else's: a name that resolved past the left
    /// neighbours belongs to an enclosing query, so it is handed up to whichever frame is waiting
    /// for it rather than counted here, or the subquery this FROM sits in would lose track of its
    /// own correlation.
    pub(super) fn bind_lateral(
        &mut self,
        ast: &Ast,
        source: ast::SourceRef,
        left: &Scope,
    ) -> Result<(NodeRef, Scope, Vec<ColumnBinding>)> {
        if let Some(closed) = ast.closed(source) {
            self.closed_scopes.push((left.clone(), closed));
            let bound = self.bind_source(ast, source);
            self.closed_scopes.pop();
            let (node, scope) = bound?;
            return Ok((node, scope, Vec::new()));
        }
        self.lateral_scopes.push(self.outer_scopes.len());
        self.outer_scopes.push(left.clone());
        self.correlations.push(Vec::new());
        let bound = self.bind_source(ast, source);
        let read = self.correlations.pop().expect("correlation frame");
        self.outer_scopes.pop();
        self.lateral_scopes.pop();
        let (node, scope) = bound?;

        let mut here = Vec::new();
        for binding in read {
            if left.holds(binding) {
                here.push(binding);
            } else if let Some(enclosing) = self.correlations.last_mut()
                && !enclosing.contains(&binding)
            {
                enclosing.push(binding);
            }
        }
        // A table function is allowed to read the left the same as anything else here. There is
        // nothing underneath one for the domain to be pushed into, since its arguments are what
        // produce its rows, so the unnesting pass turns it into a `LateralFunction` and the call is
        // made once per domain value. That is `domain.rs`.
        //
        // Nothing has to be turned down here for the functions that would not survive it. The only
        // table functions taking an argument that is not a name are the series family, `unnest` and
        // the two document walks, which are what that operator answers, and a name that is not a constant is refused where the
        // columns are settled, because settling them means opening the file or reading the catalog.
        Ok((node, scope, here))
    }

    pub(crate) fn bind_source(
        &mut self,
        ast: &Ast,
        source: ast::SourceRef,
    ) -> Result<(NodeRef, Scope)> {
        let (node, mut scope) = self.bind_one_source(ast, source)?;
        // A join is made of sources that went through here on their own, and a table already has
        // its row number to count by.
        // A join that PostgreSQL names is one relation outside, and `count(j.*)` counts its rows.
        let joined = matches!(ast.source(source), ast::Source::Join { .. })
            && ast.join_names(source).is_none_or(|names| names.alias == NONE);
        if joined || !scope.rowids.is_empty() || !self.counts_relations(ast) {
            return Ok((node, scope));
        }
        Ok((self.mark_rows(node, &mut scope), scope))
    }

    pub(super) fn bind_one_source(
        &mut self,
        ast: &Ast,
        source: ast::SourceRef,
    ) -> Result<(NodeRef, Scope)> {
        match ast.source(source) {
            // An error about the table points at its name, as it does in both dialects.
            ast::Source::Table { name, alias, columns } => {
                let future = ast.names_future_definition(source);
                self.bind_table(ast, name, alias, columns, future)
                    .map_err(|error| error.with_fallback_span(ast.source_span(source)))
            }
            ast::Source::Function { name, args, alias, columns, pragma } => {
                let ordinality = ast.with_ordinality(source);
                if let Some(call) = self.value_call(ast, source, name) {
                    return self.bind_value_source(ast, &[call], alias, columns, ordinality);
                }
                // A call that PostgreSQL parsed is at the place of its name, where an error of the
                // call points.
                let span = ast.source_call(source).map(|call| ast.expr_span(call));
                let outer = span.map(|span| std::mem::replace(&mut self.current_span, span));
                let bound =
                    self.bind_table_function(ast, name, args, alias, columns, pragma, ordinality);
                if let Some(outer) = outer {
                    self.current_span = outer;
                }
                bound
            }
            ast::Source::Subquery { query, alias, columns } => {
                let (node, mut scope) = self.bind_query(ast, query)?;
                let label = if alias == NONE {
                    "unnamed_subquery".to_string()
                } else {
                    ast.string(alias).to_string()
                };
                scope.relabel(&label);
                if !columns.is_empty() {
                    let names: Vec<&str> = ast.name(columns).collect();
                    scope.rename(&names, &label)?;
                }
                Ok((node, scope))
            }
            ast::Source::Calls { calls, alias, columns } => {
                let calls = ast.expr_list(calls).to_vec();
                let ordinality = ast.with_ordinality(source);
                self.bind_value_source(ast, &calls, alias, columns, ordinality)
            }
            ast::Source::Values { rows, alias, columns } => {
                let bare = ast::Query::bare(ast::QueryBody::Values(rows));
                let (node, mut scope) = self.bind_values(ast, &bare, rows)?;
                let label =
                    if alias == NONE { String::new() } else { ast.string(alias).to_string() };
                scope.relabel(&label);
                if !columns.is_empty() {
                    let names: Vec<&str> = ast.name(columns).collect();
                    scope.rename(&names, &label)?;
                }
                Ok((node, scope))
            }
            ast::Source::Cte { cte, alias, columns, recurring } => {
                self.bind_cte_scan(ast, cte, alias, columns, recurring)
            }
            ast::Source::Join { left, right, kind, natural, on, using } => {
                let (node, scope) = self.bind_join(ast, left, right, kind, natural, on, using)?;
                match ast.join_names(source) {
                    Some(names) => Ok((node, self.name_join(ast, source, names, scope)?)),
                    None => Ok((node, scope)),
                }
            }
            ast::Source::Pivot { pivot } => self.bind_pivot(ast, pivot),
        }
    }

    /// The scope of a join that PostgreSQL gives a name, as `transformFromClauseItem` in
    /// `parse_clause.c` leaves it.
    ///
    /// A name after `USING (...)` is the table name of the joined-on columns, which come first,
    /// and the two sides stay reachable by their own names. A name after the parentheses is the
    /// table name of every column the join gives, a column list renames them in order, and the
    /// tables inside are no longer reachable: their own copies of the joined-on columns go, and a
    /// name that reaches for one of them is told that it cannot.
    pub(super) fn name_join(
        &self,
        ast: &Ast,
        source: ast::SourceRef,
        names: ast::JoinNames,
        mut scope: Scope,
    ) -> Result<Scope> {
        let ast::Source::Join { left, right, using, .. } = ast.source(source) else {
            return Ok(scope);
        };
        let mut screened: Vec<String> = Vec::new();
        for column in &scope.columns {
            if !column.table.is_empty() && !screened.contains(&column.table) {
                screened.push(column.table.clone());
            }
        }
        if names.using != NONE {
            let label = ast.string(names.using);
            let mut held = Vec::new();
            self.table_names(ast, left, &mut held);
            self.table_names(ast, right, &mut held);
            if held.iter().any(|(name, _)| name == label) {
                return Err(Error::binder(format!(
                    "table name \"{label}\" specified more than once"
                ))
                .state(SqlState::DUPLICATE_ALIAS)
                .unplaced());
            }
            let merged = scope
                .columns
                .iter_mut()
                .filter(|column| matches!(column.using, Some(Joined::Merged(_))) && !column.hidden);
            for column in merged.take(ast.name(using).count()) {
                column.table = label.to_string();
            }
        }
        if names.alias == NONE {
            return Ok(scope);
        }
        let label = ast.string(names.alias);
        scope.columns.retain(|column| !column.hidden);
        scope.rowids.clear();
        scope.screened.extend(screened);
        if names.columns.len as usize > scope.columns.len() {
            return Err(Error::binder(format!(
                "join expression \"{label}\" has {} columns available but {} columns specified",
                scope.columns.len(),
                names.columns.len
            ))
            .state(SqlState::INVALID_COLUMN_REFERENCE)
            .unplaced());
        }
        for column in &mut scope.columns {
            column.table = label.to_string();
            column.using = None;
        }
        let renamed: Vec<&str> = ast.name(names.columns).collect();
        scope.rename_prefix(&renamed);
        Ok(scope)
    }

    /// The check of `checkNameSpaceConflicts` in a PostgreSQL session: an item of `FROM`, bound
    /// after the items `held`, has no name that one of them has. This is the rule for the items
    /// of one `FROM` and for the two sides of a join.
    pub(super) fn distinct_table_names(
        &self,
        ast: &Ast,
        held: &[ast::SourceRef],
        added: ast::SourceRef,
    ) -> Result<()> {
        if self.semantics.table_names() != TableNames::Postgres {
            return Ok(());
        }
        let mut before = Vec::new();
        for &source in held {
            self.table_names(ast, source, &mut before);
        }
        let mut after = Vec::new();
        self.table_names(ast, added, &mut after);
        for (name, table) in &after {
            let twice = before.iter().any(|(other, other_table)| {
                // Two tables with no alias can be two different tables of one name.
                name == other
                    && !matches!((table, other_table), (Some(one), Some(other)) if one != other)
            });
            if twice {
                return Err(Error::binder(format!(
                    "table name \"{name}\" specified more than once"
                ))
                .state(SqlState::DUPLICATE_ALIAS)
                .unplaced());
            }
        }
        Ok(())
    }

    /// The names that an item of `FROM` is reached by, the `refname` of PostgreSQL. Each one has the
    /// table that it names with it when the item is a table with no alias. A join has the names
    /// of both of its sides, and a subquery or a `VALUES` with no alias has none.
    pub(super) fn table_names(
        &self,
        ast: &Ast,
        source: ast::SourceRef,
        names: &mut Vec<(String, Option<String>)>,
    ) {
        let alias = match ast.source(source) {
            ast::Source::Table { name, alias: NONE, .. } => {
                let parts: Vec<&str> = ast.name(name).collect();
                let table = match self.request.catalog.resolve(self.search_path(), &parts) {
                    Ok(resolved) => {
                        format!("{}.{}.{}", resolved.catalog, resolved.schema, resolved.table)
                    }
                    Err(_) => parts.join("."),
                };
                if let Some(last) = parts.last() {
                    names.push(((*last).to_string(), Some(table)));
                }
                return;
            }
            ast::Source::Function { name, alias: NONE, .. } => {
                if let Some(last) = ast.name(name).last() {
                    names.push((last.to_string(), None));
                }
                return;
            }
            ast::Source::Cte { cte, alias: NONE, .. } => ast.cte(cte).name,
            // A join that PostgreSQL names is reached by that name alone, and one with a name for
            // its joined-on columns is reached by that name too.
            ast::Source::Join { left, right, .. } => match ast.join_names(source) {
                Some(joined) if joined.alias != NONE => joined.alias,
                joined => {
                    self.table_names(ast, left, names);
                    self.table_names(ast, right, names);
                    match joined {
                        Some(joined) => joined.using,
                        None => return,
                    }
                }
            },
            ast::Source::Pivot { pivot } => ast.pivot(pivot).alias,
            ast::Source::Table { alias, .. }
            | ast::Source::Function { alias, .. }
            | ast::Source::Calls { alias, .. }
            | ast::Source::Cte { alias, .. }
            | ast::Source::Subquery { alias, .. }
            | ast::Source::Values { alias, .. } => alias,
        };
        if alias != NONE {
            names.push((ast.string(alias).to_string(), None));
        }
    }

    /// A read of a materialised `WITH`, which is a leaf the same way a table scan is.
    ///
    /// Which definition it reads was settled by the parser, so there is no name to look up here and
    /// no shadowing left to think about. What is looked up is the materialisation that definition
    /// turned into, and the search runs backwards because the same definition is bound again for
    /// each use of a plain `WITH` it sits inside, and a read means the innermost of those.
    pub(super) fn bind_cte_scan(
        &mut self,
        ast: &Ast,
        written: u32,
        alias: ast::StrRef,
        columns: ast::Slice,
        recurring: bool,
    ) -> Result<(NodeRef, Scope)> {
        let Some(held) = self.materialized.iter().rev().find(|held| held.written == written) else {
            let name = ast.string(ast.cte(written).name);
            return Err(Error::binder(format!("Table with name {name} does not exist!")));
        };
        let cte = if recurring { held.recurring } else { held.cte };
        let fields = if recurring { held.finished.clone() } else { held.fields.clone() };
        let text = held.name.clone();
        let output = held.output;
        let origins = held.origins.clone();
        let label = if alias == NONE { text.clone() } else { ast.string(alias).to_string() };
        let name = self.plan.intern(&text);
        let index = self.fresh_index();
        if let Some(output) = output {
            self.collated.reads.insert(index, output);
        }
        // The right side of a definition with a `SEARCH` or `CYCLE` clause passes the added
        // columns of this read through.
        if let Some(passing) = &mut self.passing
            && passing.written == written
            && !recurring
        {
            passing.reads.push(index);
        }
        let mut scope = Scope::empty();
        for (at, field) in fields.iter().enumerate() {
            scope.push(Visible {
                table: label.clone(),
                name: field.name.clone(),
                binding: ColumnBinding::new(index, at as u32),
                ty: field.ty.clone(),
                not_null: field.not_null,
                key: None,
                default: None,
                origin: origins.get(at).copied().flatten(),
                qualified: false,
                also: None,
                hidden: false,
                using: None,
            });
        }
        if !columns.is_empty() {
            let names: Vec<&str> = ast.name(columns).collect();
            scope.rename(&names, &label)?;
        }
        let columns = self.plan.add_fields(&fields);
        let node = self.add_node(logical::CteScan { index, cte, name, columns });
        Ok((node, scope))
    }

    /// A table, or what else the name means. `future` is true for a name of a `WITH` definition
    /// that the place cannot read, see [`ast::Ast::future_sources`].
    pub(super) fn bind_table(
        &mut self,
        ast: &Ast,
        name: ast::Slice,
        alias: ast::StrRef,
        columns: ast::Slice,
        future: bool,
    ) -> Result<(NodeRef, Scope)> {
        let parts: Vec<&str> = ast.name(name).collect();
        // The source of a pivot, read by the query written for the pivot.
        if let [single] = parts[..]
            && let Some((node, mut scope)) = self.pivot_source(single)
        {
            let label =
                if alias == NONE { single.to_string() } else { ast.string(alias).to_string() };
            scope.relabel(&label);
            return Ok((node, scope));
        }
        // Rows the statement was handed under a name, which a trigger's body reads the rows that
        // fired it through, and which hide a table of the same name the way a `WITH` does.
        if let [single] = parts[..]
            && let Some(rows) = self.request.parameters.relation(single)
        {
            let rows = rows.clone();
            let label =
                if alias == NONE { single.to_string() } else { ast.string(alias).to_string() };
            return self.bind_rows(&rows, &label);
        }
        let catalog = self.request.catalog;
        // The catalog is asked first and the file is the fallback, which is the order DuckDB uses:
        // a table really called `mixed.parquet` wins over a file of that name sitting next to it.
        let resolved = match catalog.resolve(self.search_path(), &parts) {
            Ok(resolved) => resolved,
            Err(missing) => {
                let mut missing = missing_relation(missing, &parts);
                if future {
                    let detail = format!(
                        "There is a WITH item named \"{}\", but it cannot be referenced from this \
                         part of the query.",
                        parts.join(".")
                    );
                    missing = missing
                        .detail(detail)
                        .hint("Use WITH RECURSIVE, or re-order the WITH items to remove forward references.");
                }
                return self.bind_replacement_scan(ast, &parts, alias, columns, missing);
            }
        };
        if catalog.entry(&resolved)? == Entry::View {
            return self.bind_view(ast, &resolved, alias, columns);
        }
        let label =
            if alias == NONE { resolved.table.clone() } else { ast.string(alias).to_string() };
        self.bind_catalog_table(ast, &resolved, label, columns)
    }

    /// A table the catalog holds, under the name `label`, which is where [`Self::bind_table`] ends
    /// and where a Parquet file with a native mirror goes instead of to its reader.
    pub(crate) fn bind_catalog_table(
        &mut self,
        ast: &Ast,
        resolved: &QualifiedName,
        label: String,
        columns: ast::Slice,
    ) -> Result<(NodeRef, Scope)> {
        let catalog = self.request.catalog;
        let table = catalog.table(resolved)?;
        let fields: &[Field] = table.columns();
        // The new rows of an `ON CONFLICT DO UPDATE`, which the write puts in a table of their own
        // before it runs the query. Nothing the table knows about its own rows holds for them.
        let excluded = self.upsert && same_name(&label, "excluded");
        // `PRI` for a column of the primary key and `UNI` for one of a unique key, the primary key
        // winning where a column is in both.
        let mut marks = vec![None; fields.len()];
        for key in table.keys() {
            for &column in &key.columns {
                if key.primary || marks[column].is_none() {
                    marks[column] = Some(if key.primary { "PRI" } else { "UNI" });
                }
            }
        }
        // A table of no catalog, such as the held rows of `excluded`, is no table to a client.
        let origin = |at: usize| {
            let oid = table.oid();
            (oid != DETACHED && !excluded)
                .then(|| Origin::column(oid, at as u32, table.declared_type(at)))
        };
        let index = self.fresh_index();
        let mut scope = Scope::empty();
        for (at, field) in fields.iter().enumerate() {
            scope.push(Visible {
                table: label.clone(),
                name: field.name.clone(),
                binding: ColumnBinding::new(index, at as u32),
                ty: field.ty.clone(),
                not_null: field.not_null,
                key: marks[at],
                default: table.default(at).map(str::to_owned),
                origin: origin(at),
                qualified: excluded,
                also: None,
                hidden: false,
                using: None,
            });
        }
        if !columns.is_empty() {
            let names: Vec<&str> = ast.name(columns).collect();
            scope.rename(&names, &label)?;
        }
        if self.semantics.collations() == Collations::Pin {
            let collations: Vec<(u32, String)> = (0..fields.len())
                .filter_map(|at| table.collation(at).map(|name| (at as u32, name.to_string())))
                .collect();
            self.collated_columns(index, collations);
        }
        let resolved = if excluded { &QualifiedName::excluded() } else { resolved };
        let catalog_name = self.plan.intern(&resolved.catalog);
        let schema = self.plan.intern(&resolved.schema);
        let table_name = self.plan.intern(&resolved.table);
        let alias = self.plan.intern(&label);
        let columns = self.plan.add_fields(fields);
        if !excluded {
            if let Some(storage) = self.request.host.and_then(|ctx| {
                ctx.table_storage(&resolved.catalog, &resolved.schema, &resolved.table)
            }) {
                self.plan.bind_catalog_scan(index, storage);
                attach_facts(&mut self.plan, index, storage, self.want_ascending);
            }
            let names = [resolved.catalog.as_str(), &resolved.schema, &resolved.table];
            self.plan.note_table(index, names, self.want_ascending);
        }
        let node = self.add_node(logical::TableScan::Catalog(logical::CatalogScan {
            catalog: catalog_name,
            schema,
            table: table_name,
            alias,
            index,
            columns,
        }));
        // The row number a scan counts, which is what the pin's `rowid` is until a row is deleted.
        // The pin keeps the number of a row that is gone unused and the store here moves the rows
        // after it down, so after a `DELETE` the two count differently.
        let compare = self.semantics.identifier_compare();
        let unnumbered = std::mem::take(&mut self.unnumbered);
        if !excluded && !unnumbered {
            let shadowed = fields.iter().any(|field| compare.same(&field.name, ROWID));
            let column = Visible {
                table: label.clone(),
                name: ROWID.to_string(),
                binding: ColumnBinding::new(index, fields.len() as u32),
                ty: LogicalType::BigInt,
                not_null: false,
                key: None,
                default: None,
                origin: None,
                qualified: false,
                also: None,
                hidden: false,
                using: None,
            };
            // A column of the table's own called `rowid` wins the name, and the row number is
            // still what `count(t.*)` counts the table's rows by.
            if shadowed {
                scope.add_marker(column, node, 0);
            } else {
                scope.add_rowid(column, node, 0);
            }
        }
        Ok((node, scope))
    }

    /// Has the scan `node` produce its row number, as the column after its last, once a `rowid`
    /// reads it.
    pub(crate) fn number_scan(&mut self, node: NodeRef) {
        let Some(logical::CatalogScan { columns, .. }) =
            (self.plan.node(node)).catalog_scan().copied()
        else {
            return;
        };
        let mut fields = self.plan.field_list(columns).to_vec();
        if fields.last().is_some_and(|field| field.name == FILE_ROW_NUMBER) {
            return;
        }
        fields.push(Field::required(FILE_ROW_NUMBER.to_string(), LogicalType::BigInt));
        let widened = self.plan.add_fields(&fields);
        if let Some(logical::CatalogScan { columns, .. }) =
            (self.plan.node_mut(node)).catalog_scan_mut()
        {
            *columns = widened;
        }
    }

    /// Reads the `rowid` of each table placed in `places` through the projection `index` that is
    /// being built over its scan, after the expressions already in `exprs`. The scan numbers its
    /// rows from here on, since nothing can tell yet whether a name above reads them.
    pub(crate) fn carry_rowids(
        &mut self,
        scope: &mut Scope,
        places: std::ops::Range<usize>,
        index: u32,
        exprs: &mut Vec<ExprRef>,
        names: &mut Vec<crate::plan::StrRef>,
    ) {
        let width = exprs.len();
        for (binding, scan) in scope.rowids_in(places.clone()) {
            self.number_scan(scan);
            exprs.push(self.plan.add_expression(ColumnExpr::new(binding), LogicalType::BigInt));
            names.push(self.plan.intern(ROWID));
        }
        scope.move_rowids(places, index, width);
    }

    /// A view where a table goes, which is the body bound again right here.
    ///
    /// Inline and not behind a node. The view is gone by the time the plan exists, so everything
    /// downstream sees the query somebody would have written by hand, and the column pruning that
    /// makes `SELECT COUNT(*) FROM 'hits.parquet'` read no columns at all keeps working through
    /// `FROM hits`. A `Node::View` would be a barrier with nothing on the other side of it.
    ///
    /// The scope this builds is a subquery's, right down to the name in the error message. duckdb
    /// v1.5.1 reports a view whose column list has gone stale as `table "unnamed_subquery" has 1
    /// columns available but 2 columns specified`, which is the sentence its subquery alias rule
    /// produces, so a view there is a subquery with the view's name written over it afterwards.
    pub(super) fn bind_view(
        &mut self,
        ast: &Ast,
        name: &QualifiedName,
        alias: ast::StrRef,
        columns: ast::Slice,
    ) -> Result<(NodeRef, Scope)> {
        let view = self.request.catalog.view(name)?;
        let full = name.to_string();
        if self.expanding.contains(&full) {
            // Two quotes each side, which is what the binary prints. It quotes the name on the way
            // in and then formats the quoted name into a quoted slot, so a view called `a` comes
            // back as `""a""`. That is upstream's wart and copying it is the whole job here.
            return Err(Error::binder(format!(
                "infinite recursion detected: attempting to recursively bind view \"\"{}\"\"",
                name.table
            )));
        }
        self.keep_statement(ast);
        let body = self.request.parse(view.sql())?;
        let query = match body.statements.as_slice() {
            [ast::Statement::Query(query)] => *query,
            // Only a query can have got past the binder at creation, so this is a view the catalog
            // was handed some other way rather than anything a statement can produce.
            _ => return Err(Error::binder(format!("view \"{}\" is not a query", name.table))),
        };
        self.expanding.push(full);
        let bound = self.bind_query(&body, query);
        self.expanding.pop();
        let (node, mut scope) = bound?;

        let aliases: Vec<&str> = view.aliases().iter().map(String::as_str).collect();
        if !aliases.is_empty() {
            scope.rename(&aliases, "unnamed_subquery")?;
        }
        // What the catalog tables report as this view's columns, written down here because this is
        // the moment they are known. Upstream refreshes the same cache at the same point, which was
        // measured: both `duckdb_columns()` and `duckdb_views().column_count` keep reporting the old
        // list after an `ALTER TABLE` underneath until something reads the view, and then both move.
        // It is written before the label and before the `AS t(a, b)` list below, because those two
        // rename the view for one query and not for everyone.
        view.remember(scope.fields());
        // PostgreSQL gives the column of a view as the origin, not the table column under it.
        let shown = scope.columns.iter_mut().filter(|column| !column.hidden);
        for (at, column) in shown.enumerate() {
            let ty = column.origin.and_then(|origin| origin.ty);
            column.origin =
                (view.oid() != DETACHED).then(|| Origin::column(view.oid(), at as u32, ty));
        }
        let label = if alias == NONE { name.table.clone() } else { ast.string(alias).to_string() };
        scope.relabel(&label);
        if !columns.is_empty() {
            let names: Vec<&str> = ast.name(columns).collect();
            scope.rename(&names, &label)?;
        }
        Ok((node, scope))
    }
    /// Which input of a join a query written in its `ON` has to be joined into.
    ///
    /// A join condition is evaluated by the join, over the rows its two inputs handed it, so a
    /// column the condition reads has to be produced by one of those two. A query written in the
    /// `ON` produces columns the condition reads, which means the query cannot be joined in above
    /// the join the way one written in a `WHERE` or a `SELECT` is. It has to go underneath, into
    /// one input or the other.
    ///
    /// Which input is decided by what the query reads. A query whose body reads the right side can
    /// only be evaluated where those rows are, so it goes into the right input, and the same for
    /// the left. A query that reads neither could go into either and goes into the left, which is
    /// also where an `IN` puts one whose left hand side reads the left and whose body reads
    /// nothing.
    ///
    /// The one that has no answer is a query that reads both sides. There is no single input that
    /// produces what it needs, and the shape upstream calls a pair dependent join is what handles
    /// it. `None` is that case, and the caller turns it into a refusal rather than a plan.
    pub(super) fn side_of(
        &self,
        pending: &PendingSubquery,
        left_tables: &[u32],
        right_tables: &[u32],
    ) -> Option<Side> {
        let mut needs_left = false;
        let mut needs_right = false;
        let mut note = |binding: ColumnBinding| {
            needs_left |= left_tables.contains(&binding.table);
            needs_right |= right_tables.contains(&binding.table);
        };
        for &binding in &pending.reads {
            note(binding);
        }
        // A mark join carries the comparison rather than the condition carrying it, and that
        // comparison is written over the join's own rows. `l.a IN (SELECT ...)` reads the left side
        // there and nowhere else, so leaving it out would put the query on whichever side its body
        // happened to name and let the comparison ask a join for a column it was not given.
        for &condition in &pending.conditions {
            self.plan.read_columns(condition, &mut |_, binding| note(binding));
        }
        match (needs_left, needs_right) {
            (true, true) => None,
            (_, true) => Some(Side::Right),
            _ => Some(Side::Left),
        }
    }

    /// A join whose condition holds a query that reads rows from both of its inputs.
    ///
    /// This is the one [`Binder::side_of`] has no side for. The query has to be evaluated once per
    /// pair of rows, and there is no input that produces a pair, so it cannot go into either input
    /// the way the other two cases do. What produces a pair is the join itself, so the join becomes
    /// a product, the query is joined into the product's rows the way a query in a `WHERE` is joined
    /// into the rows the whole `FROM` produced, and the condition becomes a filter above that.
    ///
    /// That rewrite is only the same query for an inner join. An inner join keeps the pairs its
    /// condition holds and drops the rest, which is what a product and a filter do. Every other kind
    /// does something with the pairs it dropped, a left join pads them and a semi join asks whether
    /// there were any, and a filter above a product has already thrown away which left row a
    /// dropped pair came from. So those kinds become a lateral instead: each row of the side that
    /// is kept is an outer row, and the other side filtered by the condition is what is evaluated
    /// for it. A full join keeps both sides and is built from two of these, in
    /// [`Binder::bind_full_pair_join`].
    ///
    /// The product is not the plan that runs. The condition goes back into the join as a condition
    /// when filter pushdown looks at it, which is the pass that already turns a filter over an inner
    /// join into a join condition, so an equality in the `ON` is still an equality the hash join can
    /// build on. What cannot be pushed back down is the part that reads the query's output, and that
    /// part could not have been a join condition in the first place.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn bind_pair_dependent_join(
        &mut self,
        kind: ast::JoinKind,
        independent: bool,
        split: usize,
        left: NodeRef,
        right: NodeRef,
        pair: Vec<PendingSubquery>,
        conditions: Vec<ExprRef>,
        scope: Scope,
    ) -> Result<(NodeRef, Scope)> {
        if kind == ast::JoinKind::Full {
            return Err(Error::not_implemented(
                "a subquery that reads both sides of that join, written in the condition of a full \
                 join"
                    .to_string(),
            ));
        }
        // A lateral right side is already evaluated per left row, so the product this would build is
        // not the product the query means.
        if !independent {
            return Err(Error::not_implemented(
                "a subquery that reads both sides of that join, written in the condition of a join \
                 whose right side is lateral"
                    .to_string(),
            ));
        }
        // `ON` and `USING` cannot both be written, and this is only reached from the `ON` path, so
        // the list is the one bound condition. The fold is here so that it stays right if that stops
        // being true rather than for a case that exists today.
        let mut conditions = conditions.into_iter();
        let mut predicate = conditions.next().expect("a join condition was bound");
        for next in conditions {
            let children = self.plan.add_expr_list(&[predicate, next]);
            let conjunction = ConjunctionExpr { op: ConjunctionOp::And, children };
            predicate = self.plan.add_expression(conjunction, LogicalType::Boolean);
        }
        if kind != ast::JoinKind::Inner {
            // The rows of the side a left join keeps whole are the outer rows of a lateral, and the
            // other side filtered by the condition is what is evaluated for each of them, which is
            // how the pin plans it too. A right join is the same with the sides the other way
            // round, and the order the two come out in does not matter because every column is
            // read through its binding. A semi or an anti join asks whether that filtered side has
            // a row at all.
            let (kept, other) =
                if kind == ast::JoinKind::Right { (right, left) } else { (left, right) };
            let mut node = other;
            for pending in pair {
                node = self.attach_subquery(node, pending);
            }
            let node = self.add_node(logical::Filter { input: node, predicate });
            // The filtered side is a relation of its own under a projection, the way a lateral
            // subquery would be written, and its columns are read from there. A semi or an anti
            // join reads none of them, so it keeps one constant.
            let index = self.fresh_index();
            let mut scope = scope;
            let others = match kind {
                ast::JoinKind::Right => 0..split,
                ast::JoinKind::Left => split..scope.len(),
                _ => 0..0,
            };
            let mut exprs = Vec::with_capacity(others.len().max(1));
            let mut names = Vec::with_capacity(others.len().max(1));
            for (at, column) in scope.columns[others.clone()].iter_mut().enumerate() {
                exprs.push(
                    self.plan.add_expression(ColumnExpr::new(column.binding), column.ty.clone()),
                );
                names.push(self.plan.intern(&column.name));
                column.binding = ColumnBinding::new(index, at as u32);
            }
            self.carry_rowids(&mut scope, others, index, &mut exprs, &mut names);
            if exprs.is_empty() {
                let yes = self.plan.add_value(Value::Boolean(true));
                exprs.push(self.plan.add_expression(ConstantExpr::new(yes), LogicalType::Boolean));
                names.push(self.plan.intern("exists"));
            }
            let exprs = self.plan.add_expr_list(&exprs);
            let names = self.plan.add_name_list(&names);
            let node = self.add_node(logical::Project { input: node, index, exprs, names });
            let kind = match kind {
                ast::JoinKind::Semi => JoinKind::Semi,
                ast::JoinKind::Anti => JoinKind::Anti,
                _ => JoinKind::Left,
            };
            let conditions = self.plan.add_expr_list(&[]);
            let node =
                self.add_node(logical::DependentJoin { left: kept, right: node, kind, conditions });
            return Ok((node, scope));
        }
        let mut node = self.add_node(logical::CrossProduct { left, right });
        for pending in pair {
            node = self.attach_subquery(node, pending);
        }
        let node = self.add_node(logical::Filter { input: node, predicate });
        Ok((node, scope))
    }

    /// A full join whose condition holds a query that reads rows from both of its inputs.
    ///
    /// A full join is the left join with the same condition and then the rows of the right side
    /// that no left row matched, padded with nulls on the left, and that is how this builds it.
    /// Each half is bound again from what was written, the first as a left join and the second as
    /// an anti join with the two sides the other way round, so both take the lateral plan in
    /// [`Binder::bind_pair_dependent_join`], and a `UNION ALL` puts them together. The scope is the
    /// one the full join was bound with, read from the union.
    pub(super) fn bind_full_pair_join(
        &mut self,
        ast: &Ast,
        left: ast::SourceRef,
        right: ast::SourceRef,
        on: ast::ExprRef,
        scope: Scope,
    ) -> Result<(NodeRef, Scope)> {
        let none = ast::Slice::default();
        let (matched, matched_scope) =
            self.bind_join(ast, left, right, ast::JoinKind::Left, false, on, none)?;
        let (lone, lone_scope) =
            self.bind_join(ast, right, left, ast::JoinKind::Anti, false, on, none)?;
        let split = matched_scope.len() - lone_scope.len();
        let mut kept = Vec::with_capacity(matched_scope.len());
        let mut padded = Vec::with_capacity(matched_scope.len());
        let mut names = Vec::with_capacity(matched_scope.len());
        for (at, column) in matched_scope.columns.iter().enumerate() {
            kept.push(self.plan.add_expression(ColumnExpr::new(column.binding), column.ty.clone()));
            padded.push(if at < split {
                let null = self.plan.add_value(Value::Null);
                self.plan.add_expression(ConstantExpr::new(null), column.ty.clone())
            } else {
                let column = &lone_scope.columns[at - split];
                self.plan.add_expression(ColumnExpr::new(column.binding), column.ty.clone())
            });
            names.push(self.plan.intern(&column.name));
        }
        // A `rowid` of the left side is null in the half that has no left row, as a column is.
        let (left_rowids, right_rowids) =
            (matched_scope.rowids_in(0..split), matched_scope.rowids_in(split..usize::MAX));
        let lone_rowids = lone_scope.rowids_in(0..usize::MAX);
        let carried = right_rowids.len() == lone_rowids.len()
            && left_rowids.len() + right_rowids.len() == scope.rowids.len();
        if carried {
            for (binding, scan) in left_rowids {
                self.number_scan(scan);
                kept.push(self.plan.add_expression(ColumnExpr::new(binding), LogicalType::BigInt));
                let null = self.plan.add_value(Value::Null);
                padded.push(self.plan.add_expression(ConstantExpr::new(null), LogicalType::BigInt));
                names.push(self.plan.intern(ROWID));
            }
            for ((binding, scan), (lone_binding, lone_scan)) in
                right_rowids.into_iter().zip(lone_rowids)
            {
                self.number_scan(scan);
                self.number_scan(lone_scan);
                kept.push(self.plan.add_expression(ColumnExpr::new(binding), LogicalType::BigInt));
                padded.push(
                    self.plan.add_expression(ColumnExpr::new(lone_binding), LogicalType::BigInt),
                );
                names.push(self.plan.intern(ROWID));
            }
        }
        let names = self.plan.add_name_list(&names);
        let mut sides = [matched, lone];
        for (side, exprs) in sides.iter_mut().zip([kept, padded]) {
            let index = self.fresh_index();
            let exprs = self.plan.add_expr_list(&exprs);
            *side = self.add_node(logical::Project { input: *side, index, exprs, names });
        }
        let index = self.fresh_index();
        let [left, right] = sides;
        let node =
            self.add_node(logical::SetOp { left, right, kind: SetOpKind::Union, all: true, index });
        let mut scope = scope;
        for (at, column) in scope.columns.iter_mut().enumerate() {
            column.binding = ColumnBinding::new(index, at as u32);
            column.not_null = false;
        }
        if carried {
            let width = scope.columns.len();
            scope.move_rowids(0..usize::MAX, index, width);
        } else {
            scope.rowids.clear();
        }
        Ok((node, scope))
    }

    /// A join, with any side it held wrapped around it, see [`Binder::bind_held_side`].
    #[allow(clippy::too_many_arguments)]
    pub(super) fn bind_join(
        &mut self,
        ast: &Ast,
        left: ast::SourceRef,
        right: ast::SourceRef,
        kind: ast::JoinKind,
        natural: bool,
        on: ast::ExprRef,
        using: ast::Slice,
    ) -> Result<(NodeRef, Scope)> {
        let held = self.held.len();
        let sources = self.held_sources.len();
        let result = self.bind_join_inner(ast, left, right, kind, natural, on, using);
        self.held_sources.truncate(sources);
        let definitions = self.held.split_off(held);
        let (mut node, scope) = result?;
        for side in definitions.into_iter().rev() {
            let HeldSide { definition, cte, name, columns } = side;
            node = self.add_node(logical::MaterializedCte {
                definition,
                body: node,
                name,
                cte,
                columns,
            });
        }
        Ok((node, scope))
    }

    /// One side of a join whose condition has a subquery in it, held when it has to run once.
    ///
    /// A subquery that reads both sides of a join that is not inner is lowered into a plan that
    /// reads a side more than once: the rows it keeps and the values the subquery is asked about
    /// come from two reads of it, and a full join reads both sides twice more. That is the same
    /// answer as one read only while the side gives the same rows every time, and a side with
    /// `nextval` or `random()` in it does not. The pin holds such a side in a CTE, so `nextval` is
    /// called once per row and the rows the subquery sees are the rows that come out. This does
    /// the same, and a full join, which binds its sides again for each half, reads the one that
    /// was held here rather than binding a second one.
    pub(super) fn bind_held_side(
        &mut self,
        source: ast::SourceRef,
        bound: Option<(NodeRef, Scope)>,
    ) -> Option<(NodeRef, Scope)> {
        let (side, scope) = match bound {
            Some((node, scope)) => {
                if !volatile_node(&self.plan, node) {
                    return Some((node, scope));
                }
                let mut exprs = Vec::with_capacity(scope.len());
                let mut names = Vec::with_capacity(scope.len());
                for column in &scope.columns {
                    exprs.push(
                        self.plan
                            .add_expression(ColumnExpr::new(column.binding), column.ty.clone()),
                    );
                    names.push(self.plan.intern(&column.name));
                }
                let index = self.fresh_index();
                let mut scope = scope;
                self.carry_rowids(&mut scope, 0..usize::MAX, index, &mut exprs, &mut names);
                let exprs = self.plan.add_expr_list(&exprs);
                let names = self.plan.add_name_list(&names);
                let definition =
                    self.add_node(logical::Project { input: node, index, exprs, names });
                let cte = self.next_cte;
                self.next_cte += 1;
                let name = self.plan.intern("pair_side");
                let mut fields = scope.fields();
                for _ in scope.rowids_in(0..usize::MAX) {
                    fields.push(Field::required(ROWID.to_string(), LogicalType::BigInt));
                }
                let columns = self.plan.add_fields(&fields);
                let side = HeldSide { definition, cte, name, columns };
                self.held.push(side);
                self.held_sources.push((source, side, scope.clone()));
                (side, scope)
            }
            None => {
                let (_, side, scope) =
                    self.held_sources.iter().find(|(held, ..)| *held == source)?.clone();
                (side, scope)
            }
        };
        let index = self.fresh_index();
        let HeldSide { cte, name, columns, .. } = side;
        let node = self.add_node(logical::CteScan { index, cte, name, columns });
        let mut scope = scope;
        for (at, column) in scope.columns.iter_mut().enumerate() {
            column.binding = ColumnBinding::new(index, at as u32);
        }
        let width = scope.columns.len();
        scope.move_rowids(0..usize::MAX, index, width);
        Some((node, scope))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn bind_join_inner(
        &mut self,
        ast: &Ast,
        left: ast::SourceRef,
        right: ast::SourceRef,
        kind: ast::JoinKind,
        natural: bool,
        on: ast::ExprRef,
        using: ast::Slice,
    ) -> Result<(NodeRef, Scope)> {
        // A mark join compares the two sides and nothing else, so a query in its condition has no
        // place to run. The corpus refuses it in the same words as a condition of the wrong shape.
        if kind == ast::JoinKind::Mark && on != NONE && crate::bind::columns::has_subquery(ast, on)
        {
            return Err(unsupported_mark());
        }
        let hold = !matches!(kind, ast::JoinKind::Inner | ast::JoinKind::Cross)
            && on != NONE
            && crate::bind::columns::has_subquery(ast, on);
        let (left_node, left_scope) = match hold.then(|| self.bind_held_side(left, None)).flatten()
        {
            Some(held) => held,
            None => {
                let bound = self.bind_source(ast, left)?;
                if hold { self.bind_held_side(left, Some(bound)).expect("bound") } else { bound }
            }
        };
        let (right_node, right_scope, correlated) =
            match hold.then(|| self.bind_held_side(right, None)).flatten() {
                Some((node, scope)) => (node, scope, Vec::new()),
                None => {
                    let (node, scope, correlated) = self.bind_lateral(ast, right, &left_scope)?;
                    if hold && correlated.is_empty() {
                        let (node, scope) =
                            self.bind_held_side(right, Some((node, scope))).expect("bound");
                        (node, scope, correlated)
                    } else {
                        (node, scope, correlated)
                    }
                }
            };
        // A row of the right side exists only for the left row it was evaluated against, so a kind
        // that has to produce right rows with no left row has nothing to produce them from. The
        // pinned build says this and names only the two kinds that work.
        if !correlated.is_empty() && kind == ast::JoinKind::Mark {
            return Err(unsupported_mark());
        }
        if !correlated.is_empty()
            && !matches!(kind, ast::JoinKind::Inner | ast::JoinKind::Cross | ast::JoinKind::Left)
        {
            return Err(Error::binder(
                "The combining JOIN type must be INNER or LEFT for a LATERAL reference",
            ));
        }
        let (right_node, right_scope, marker) = if kind == ast::JoinKind::Mark {
            let (node, scope, marker) = self.mark_side(right_node, right_scope);
            (node, scope, Some(marker))
        } else {
            (right_node, right_scope, None)
        };
        self.distinct_table_names(ast, &[left], right)?;
        let split = left_scope.len();
        // Which table index came from which side, kept before the two scopes become one. A query
        // written in the `ON` is joined into one of the inputs rather than above the join, and this
        // is what says which. A `USING` drops the right side's copy of a joined-on column out of
        // the scope below, and dropping a column does not change the index it came from, so the
        // answer this gives is still right afterwards.
        let left_tables: Vec<u32> =
            left_scope.columns.iter().map(|column| column.binding.table).collect();
        let right_tables: Vec<u32> =
            right_scope.columns.iter().map(|column| column.binding.table).collect();
        let mut scope = left_scope.concat(right_scope);

        // NATURAL is USING over whatever both sides happen to call the same thing, which is why it
        // is resolved here and never reaches the plan as its own idea.
        let compare = self.semantics.identifier_compare();
        let first = self.semantics.join_columns() == JoinColumns::MergedFirst
            && matches!(
                kind,
                ast::JoinKind::Inner
                    | ast::JoinKind::Left
                    | ast::JoinKind::Right
                    | ast::JoinKind::Full
            );
        let merged: Vec<String> = if natural {
            let mut names = Vec::new();
            for (at, column) in scope.columns.iter().enumerate().take(split) {
                if !column.hidden
                    && scope.columns[split..]
                        .iter()
                        .any(|right| !right.hidden && compare.same(&right.name, &column.name))
                    && !names.iter().any(|held: &String| compare.same(held, &column.name))
                {
                    let _ = at;
                    names.push(column.name.clone());
                }
            }
            names
        } else {
            // A name written twice is one column, not two. `USING (id, id)` is legal and means what
            // `USING (id)` means, and the reference binary agrees. Taking it twice would build the
            // same equality twice and, worse, drop the right side's copy twice, which takes a
            // column out of the answer that nobody named and runs off the end of the scope when the
            // copy was the last column in it. PostgreSQL refuses the second name.
            let mut names: Vec<String> = Vec::new();
            for name in ast.name(using) {
                if !names.iter().any(|held| compare.same(held, name)) {
                    names.push(name.to_string());
                } else if first {
                    return Err(Error::binder(format!(
                        "column name \"{name}\" appears more than once in USING clause"
                    ))
                    .state(SqlState::DUPLICATE_COLUMN)
                    .unplaced());
                }
            }
            names
        };

        let mut conditions = Vec::new();
        let mut pairs = Vec::new();
        for name in &merged {
            let left_at = scope.columns[..split]
                .iter()
                .position(|column| !column.hidden && compare.same(&column.name, name))
                .ok_or_else(|| {
                    Error::binder(format!(
                        "column \"{name}\" specified in USING clause does not exist in left table"
                    ))
                    .state(SqlState::UNDEFINED_COLUMN)
                    .unplaced()
                })?;
            let right_at = scope.columns[split..]
                .iter()
                .position(|column| !column.hidden && compare.same(&column.name, name))
                .map(|at| at + split)
                .ok_or_else(|| {
                    Error::binder(format!(
                        "column \"{name}\" specified in USING clause does not exist in right table"
                    ))
                    .state(SqlState::UNDEFINED_COLUMN)
                    .unplaced()
                })?;
            let left_column = &scope.columns[left_at];
            let (left_binding, left_type) = (left_column.binding, left_column.ty.clone());
            let right_column = &scope.columns[right_at];
            let (right_binding, right_type) = (right_column.binding, right_column.ty.clone());
            let left_expr = self.plan.add_expression(ColumnExpr::new(left_binding), left_type);
            let right_expr = self.plan.add_expression(ColumnExpr::new(right_binding), right_type);
            conditions.push(self.compare(crate::plan::CompareOp::Equal, left_expr, right_expr)?);
            pairs.push((left_at, right_at));
        }
        // A joined-on column appears once in `SELECT *` and for a bare name, so the right side's
        // copy is hidden there. It stays for `b.k` and `b.*`, which still read the right side's own
        // value on the pin. A `RIGHT` or `FULL` join hides the left copy as well, because there the
        // bare name is not the left value, and puts the column it does read in its place once the
        // join is built. PostgreSQL does this for each kind of join, and puts the merged columns
        // first. See `Binder::merged`.
        let outer = matches!(kind, ast::JoinKind::Right | ast::JoinKind::Full) || first;
        for &(left_at, right_at) in &pairs {
            // The two copies join one group, and so does anything already in a group with either,
            // which is a column joined on again in a chain of joins.
            let group =
                scope.columns[left_at].using.map_or(scope.columns[left_at].binding, Joined::group);
            let before = [&scope.columns[left_at], &scope.columns[right_at]]
                .map(|column| column.using.map(Joined::group));
            for column in &mut scope.columns {
                if let Some(joined) = column.using
                    && before.contains(&Some(joined.group()))
                {
                    column.using = Some(match joined {
                        Joined::Copy(_) => Joined::Copy(group),
                        Joined::Merged(_) => Joined::Merged(group),
                    });
                }
            }
            for at in [left_at, right_at] {
                if scope.columns[at].using.is_none() {
                    scope.columns[at].using = Some(Joined::Copy(group));
                }
            }
            scope.columns[right_at].hidden = true;
            if outer {
                scope.columns[left_at].hidden = true;
            }
        }

        let mut left_node = left_node;
        let mut right_node = right_node;
        let mut pair = Vec::new();
        if on != NONE {
            if !merged.is_empty() {
                return Err(Error::binder("a join cannot have both ON and USING"));
            }
            self.clause = "JOIN condition";
            let waiting = self.scalar_subqueries.len();
            let predicate = self.bind_expr(ast, on, &scope)?;
            conditions.push(self.as_boolean(ast, on, predicate, "JOIN/ON")?);
            for pending in self.scalar_subqueries.split_off(waiting) {
                match self.side_of(&pending, &left_tables, &right_tables) {
                    Some(Side::Right) => right_node = self.attach_subquery(right_node, pending),
                    Some(Side::Left) => left_node = self.attach_subquery(left_node, pending),
                    None => pair.push(pending),
                }
            }
        }

        if kind == ast::JoinKind::Cross && !conditions.is_empty() {
            return Err(Error::binder("a CROSS JOIN cannot have a condition"));
        }
        // A semi join and an anti join ask a question about the right side rather than producing
        // any of it, so what is in scope after one is the left side alone. The condition is bound
        // above and is the last thing that can name the right side. Without this, `SELECT *` over
        // one expanded to both sides and the projection asked a join whose output is the left side
        // for columns it does not have, which came out as an internal error about a column not
        // being in the schema. That is historical engine issue #847. The reference binary refuses `b.w` here with
        // a binder error naming `a` as the only candidate table, which is the same rule said from
        // the other end.
        if matches!(kind, ast::JoinKind::Semi | ast::JoinKind::Anti) {
            scope.truncate(split);
        }
        // A mark join is the left side and the one column saying whether a row matched, and a
        // right semi or anti join is the right side alone.
        if let Some(marker) = marker {
            self.mark_conditions(&conditions, &left_tables, &right_tables)?;
            for condition in &mut conditions {
                *condition = self.tuple_not_equal(*condition)?;
            }
            scope.truncate(split);
            scope.push(marker);
        }
        if matches!(kind, ast::JoinKind::RightSemi | ast::JoinKind::RightAnti) {
            scope.columns.drain(..split);
            scope.rowids.retain(|rowid| rowid.at >= split);
            for rowid in &mut scope.rowids {
                rowid.at -= split;
            }
        }
        if !pair.is_empty()
            && matches!(
                kind,
                ast::JoinKind::Single | ast::JoinKind::RightSemi | ast::JoinKind::RightAnti
            )
        {
            return Err(Error::not_implemented(
                "a subquery that reads both sides of a JOIN BY join, written in its condition"
                    .to_string(),
            ));
        }
        if !pair.is_empty() && kind == ast::JoinKind::Full && correlated.is_empty() {
            return self.bind_full_pair_join(ast, left, right, on, scope);
        }
        if !pair.is_empty() {
            return self.bind_pair_dependent_join(
                kind,
                correlated.is_empty(),
                split,
                left_node,
                right_node,
                pair,
                conditions,
                scope,
            );
        }
        // A product is the join with nothing to join on, and it is not one when the right side has
        // to be evaluated per left row, because then there is a dependency to lower even though
        // there is no condition to test.
        if correlated.is_empty()
            && conditions.is_empty()
            && matches!(kind, ast::JoinKind::Cross | ast::JoinKind::Inner)
        {
            let node = self.add_node(logical::CrossProduct { left: left_node, right: right_node });
            return Ok((node, scope));
        }
        let swap = matches!(kind, ast::JoinKind::RightSemi | ast::JoinKind::RightAnti);
        let kind = match kind {
            ast::JoinKind::Inner | ast::JoinKind::Cross => JoinKind::Inner,
            ast::JoinKind::Left => JoinKind::Left,
            ast::JoinKind::Right => JoinKind::Right,
            ast::JoinKind::Full => JoinKind::Full,
            ast::JoinKind::Semi => JoinKind::Semi,
            ast::JoinKind::Anti => JoinKind::Anti,
            ast::JoinKind::Positional => JoinKind::Positional,
            ast::JoinKind::Mark => JoinKind::Mark,
            ast::JoinKind::Single => JoinKind::Single,
            ast::JoinKind::RightSemi => JoinKind::Semi,
            ast::JoinKind::RightAnti => JoinKind::Anti,
        };
        // The right side is the one that is kept, so it is the left input of the join that keeps
        // it. Every column is read through its binding, so nothing else changes.
        let (left_node, right_node) =
            if swap { (right_node, left_node) } else { (left_node, right_node) };
        let conditions = self.plan.add_expr_list(&conditions);
        let node = if correlated.is_empty() {
            self.add_node(logical::Join {
                left: left_node,
                right: right_node,
                kind,
                conditions,
                build: BuildSide::default(),
            })
        } else {
            self.add_node(logical::DependentJoin {
                left: left_node,
                right: right_node,
                kind,
                conditions,
            })
        };
        if outer && !pairs.is_empty() {
            let node = self.merged(node, &mut scope, kind, &pairs, first)?;
            return Ok((node, scope));
        }
        Ok((node, scope))
    }

    /// The right side of a `JOIN BY (TYPE MARK)`, under a projection that adds the column the join
    /// sets to whether a left row matched, and that column as the scope will show it.
    ///
    /// The mark join takes its marker from the last column of its right input, which is how a
    /// subquery planned as one hands it over too. The column is named `__mark_join_marker` and
    /// its table is `__internal_mark_join_ref` and an index, as on the pin, so `t1.*` leaves it
    /// out. The right side's own columns stay visible to the condition and to nothing after it.
    pub(super) fn mark_side(
        &mut self,
        node: NodeRef,
        mut scope: Scope,
    ) -> (NodeRef, Scope, Visible) {
        let index = self.fresh_index();
        let mut exprs = Vec::with_capacity(scope.columns.len() + 1);
        let mut names = Vec::with_capacity(scope.columns.len() + 1);
        for (at, column) in scope.columns.iter_mut().enumerate() {
            exprs
                .push(self.plan.add_expression(ColumnExpr::new(column.binding), column.ty.clone()));
            names.push(self.plan.intern(&column.name));
            column.binding = ColumnBinding::new(index, at as u32);
        }
        scope.rowids.clear();
        let marker = Visible {
            table: format!("__internal_mark_join_ref{index}"),
            name: "__mark_join_marker".to_string(),
            binding: ColumnBinding::new(index, exprs.len() as u32),
            ty: LogicalType::Boolean,
            not_null: false,
            key: None,
            default: None,
            origin: None,
            qualified: false,
            also: None,
            hidden: false,
            using: None,
        };
        let yes = self.plan.add_value(Value::Boolean(true));
        exprs.push(self.plan.add_expression(ConstantExpr::new(yes), LogicalType::Boolean));
        names.push(self.plan.intern(&marker.name));
        let exprs = self.plan.add_expr_list(&exprs);
        let names = self.plan.add_name_list(&names);
        let node = self.add_node(logical::Project { input: node, index, exprs, names });
        (node, scope, marker)
    }

    /// Whether the condition of a `JOIN BY (TYPE MARK)` has a shape a mark join answers.
    ///
    /// Each conjunct has to be a comparison whose operands read one side each, or no side, which
    /// is what a subquery planned as a mark join produces. Then the whole has to be one such
    /// comparison, equalities alone, `IS NOT DISTINCT FROM` alone, or a group: `IS NOT DISTINCT
    /// FROM` on operands of one type followed by one last comparison of any kind but the two
    /// distinct ones, on operands of one type that is not a union or an unnamed struct, and not
    /// nested at all for an ordered comparison. That is the list upstream accepts, in its order,
    /// so the group keys have to come first.
    pub(super) fn mark_conditions(
        &self,
        conditions: &[ExprRef],
        left_tables: &[u32],
        right_tables: &[u32],
    ) -> Result<()> {
        use crate::plan::CompareOp;
        let mut conjuncts = Vec::new();
        // Popped in the order they are written, since the group rule reads the last one.
        let mut pending: Vec<ExprRef> = conditions.iter().rev().copied().collect();
        while let Some(at) = pending.pop() {
            if let Some(&ConjunctionExpr { op: ConjunctionOp::And, children }) =
                self.plan.expr_as::<ConjunctionExpr>(at)
            {
                pending.extend(self.plan.expr_list(children).iter().rev());
            } else {
                conjuncts.push(at);
            }
        }
        // Which sides an operand reads, as (left, right).
        let sides = |expr: ExprRef| {
            let mut read = (false, false);
            self.plan.read_columns(expr, &mut |_, binding| {
                read.0 |= left_tables.contains(&binding.table);
                read.1 |= right_tables.contains(&binding.table);
            });
            read
        };
        let mut comparisons = Vec::with_capacity(conjuncts.len());
        for &conjunct in &conjuncts {
            let Some(&CompareExpr { op, left, right }) = self.plan.expr_as::<CompareExpr>(conjunct)
            else {
                return Err(unsupported_mark());
            };
            let (a, b) = (sides(left), sides(right));
            let one_each = |a: (bool, bool), b: (bool, bool)| !a.1 && !b.0;
            if !one_each(a, b) && !one_each(b, a) {
                return Err(unsupported_mark());
            }
            comparisons.push((op, self.plan.expr_type(left), self.plan.expr_type(right)));
        }
        let all = |wanted: CompareOp| comparisons.iter().all(|&(op, ..)| op == wanted);
        if comparisons.len() == 1 || all(CompareOp::Equal) || all(CompareOp::NotDistinctFrom) {
            return Ok(());
        }
        let Some((&(last, left, right), groups)) = comparisons.split_last() else {
            return Err(unsupported_mark());
        };
        let grouped = groups
            .iter()
            .all(|&(op, left, right)| op == CompareOp::NotDistinctFrom && left == right);
        let ordered = matches!(
            last,
            CompareOp::Less
                | CompareOp::LessOrEqual
                | CompareOp::Greater
                | CompareOp::GreaterOrEqual
        );
        let quantified = left == right
            && !matches!(left, LogicalType::Union(_))
            && !matches!(left, LogicalType::Struct(fields) if Field::unnamed(fields))
            && (matches!(last, CompareOp::Equal | CompareOp::NotEqual)
                || (ordered && !left.is_nested()));
        if grouped && quantified { Ok(()) } else { Err(unsupported_mark()) }
    }

    /// The column a bare name reads after a join `USING` it, when the left copy is not that
    /// column.
    ///
    /// After a `RIGHT` join it is the right side's value, which is there on every row, and its
    /// type is the right side's. After a `FULL` join it is `COALESCE(a.k, b.k)` at the type the two
    /// meet at, so a row from either side has its key, and that needs a projection above the join
    /// to compute it in. `SELECT typeof(k)` over an `INTEGER` and a `BIGINT` key is `BIGINT` on the
    /// pin for both kinds and `INTEGER` for an inner or a left join, which reads the left copy.
    /// The column has the place of the left copy.
    ///
    /// With `first`, which is the rule of PostgreSQL, this is done for an inner and a left join
    /// too, which read the left value. Each column has the common type of its two copies, so a
    /// projection casts a value that has another type. The columns come first, in the order of
    /// `pairs`.
    ///
    /// The column has no table name, so `a.k` and `b.k` still find each side's hidden copy.
    pub(super) fn merged(
        &mut self,
        node: NodeRef,
        scope: &mut Scope,
        kind: JoinKind,
        pairs: &[(usize, usize)],
        first: bool,
    ) -> Result<NodeRef> {
        /// The value of one merged column: a copy that the join gives, or an expression that a
        /// projection above the join computes.
        enum Taken {
            Copy(usize),
            Computed(ExprRef),
        }
        let mut values = Vec::with_capacity(pairs.len());
        for &(left_at, right_at) in pairs {
            let (left, right) = (&scope.columns[left_at], &scope.columns[right_at]);
            let ty = if first { left.ty.promote(&right.ty) } else { None };
            let value = match kind {
                JoinKind::Full => {
                    let left =
                        self.plan.add_expression(ColumnExpr::new(left.binding), left.ty.clone());
                    let right =
                        self.plan.add_expression(ColumnExpr::new(right.binding), right.ty.clone());
                    Taken::Computed(self.call("coalesce", vec![left, right])?)
                }
                JoinKind::Right => Taken::Copy(right_at),
                _ => Taken::Copy(left_at),
            };
            values.push(match (value, ty) {
                (Taken::Copy(at), Some(ty)) if scope.columns[at].ty != ty => {
                    let column = &scope.columns[at];
                    let value = self
                        .plan
                        .add_expression(ColumnExpr::new(column.binding), column.ty.clone());
                    Taken::Computed(self.cast_to(value, &ty))
                }
                (Taken::Computed(value), Some(ty)) => Taken::Computed(self.cast_to(value, &ty)),
                (value, _) => value,
            });
        }
        let mut node = node;
        let mut computed = Vec::new();
        if values.iter().any(|value| matches!(value, Taken::Computed(_))) {
            let index = self.fresh_index();
            let mut exprs = Vec::with_capacity(scope.columns.len() + values.len());
            let mut names = Vec::with_capacity(scope.columns.len() + values.len());
            for column in &scope.columns {
                exprs.push(
                    self.plan.add_expression(ColumnExpr::new(column.binding), column.ty.clone()),
                );
                names.push(self.plan.intern(&column.name));
            }
            let width = scope.columns.len();
            for (at, column) in scope.columns.iter_mut().enumerate() {
                column.binding = ColumnBinding::new(index, at as u32);
            }
            for (value, &(left_at, _)) in values.iter().zip(pairs) {
                if let Taken::Computed(value) = *value {
                    let binding = ColumnBinding::new(index, (width + computed.len()) as u32);
                    exprs.push(value);
                    names.push(self.plan.intern(&scope.columns[left_at].name));
                    computed.push((binding, self.plan.expr_type(value).clone()));
                }
            }
            self.carry_rowids(scope, 0..usize::MAX, index, &mut exprs, &mut names);
            let exprs = self.plan.add_expr_list(&exprs);
            let names = self.plan.add_name_list(&names);
            node = self.add_node(logical::Project { input: node, index, exprs, names });
        }
        let mut computed = computed.into_iter();
        let mut made = Vec::with_capacity(pairs.len());
        for (value, &(left_at, _)) in values.iter().zip(pairs) {
            let (binding, ty, origin) = match *value {
                Taken::Copy(at) => {
                    let column = &scope.columns[at];
                    (column.binding, column.ty.clone(), column.origin)
                }
                Taken::Computed(_) => {
                    let (binding, ty) = computed.next().expect("one column for each value");
                    (binding, ty, None)
                }
            };
            let left = &scope.columns[left_at];
            let column = Visible {
                table: String::new(),
                name: left.name.clone(),
                binding,
                ty,
                not_null: false,
                key: None,
                default: None,
                origin,
                qualified: false,
                also: None,
                hidden: false,
                using: left.using.map(|joined| Joined::Merged(joined.group())),
            };
            made.push((left_at, column));
        }
        if first {
            scope.columns.splice(0..0, made.into_iter().map(|(_, column)| column));
        } else {
            // From the back, so the positions of the ones still to place are where they were.
            made.sort_by_key(|&(left_at, _)| left_at);
            for (left_at, column) in made.into_iter().rev() {
                scope.columns.insert(left_at, column);
            }
        }
        Ok(node)
    }
}
