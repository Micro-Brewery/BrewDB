//! Table functions, external file scans (Parquet/CSV/JSON), pragmas, and replacement scans.

use super::*;
use brew_expr::function::FunctionId;
use brew_functions::table::NamedParameter;
use brew_functions::table_function::TableDispatch;
use brew_functions::table_function::{
    ReadBindArgs, ReadCatalog, TableFunctionArgs, TableFunctionBindContext,
};
use brew_storage::engine::TableStorage;

type FileSettings = Vec<(&'static str, Value)>;

#[derive(Debug)]
struct ReaderCatalog<'a> {
    catalog: &'a Catalog,
    mirror: std::cell::OnceCell<Mirror>,
}

#[derive(Debug)]
enum Mirror {
    Current(QualifiedName),
    Missing(String, bool),
}

impl ReadCatalog for ReaderCatalog<'_> {
    fn read_type(&self, text: &str) -> Result<LogicalType> {
        crate::bind::statement::read_type(self.catalog, text)
    }

    fn mirror_schema(&self, paths: &[String], binary: bool) -> Option<&[Field]> {
        let (path, stamp) = mirror_target(paths)?;
        if let Some(name) = self.catalog.mirror(&path, binary, stamp) {
            let fields = self.catalog.table(name).ok()?.columns();
            self.mirror.set(Mirror::Current(name.clone())).ok()?;
            Some(fields)
        } else {
            self.mirror.set(Mirror::Missing(path, binary)).ok()?;
            None
        }
    }
}

struct BuiltinCall<'a> {
    called: TableFunction,
    spelling: &'a str,
    arguments: Vec<ExprRef>,
    settings: FileSettings,
    label: String,
    alias: ast::StrRef,
    columns: ast::Slice,
    waiting: usize,
    pragma: bool,
    ordinality: bool,
    integers: bool,
}

enum Read {
    Fixed(Vec<Field>),
    File(Arc<dyn TableStorage>),
}

impl<'a> Binder<'a> {
    /// A function call where a table goes, such as `range(10)`.
    ///
    /// The arguments are bound against an empty scope. A table function that can see the row on its
    /// left is `LATERAL`, and this is not it, so a column name in here is not resolved against
    /// whatever happens to be to the left in the `FROM` list. Letting it would mean `FROM t,
    /// range(t.n)` quietly binding to something whose meaning depends on the order the sources were
    /// written in.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn bind_table_function(
        &mut self,
        ast: &Ast,
        name: ast::Slice,
        args: ast::Slice,
        alias: ast::StrRef,
        columns: ast::Slice,
        pragma: bool,
        ordinality: bool,
    ) -> Result<(NodeRef, Scope)> {
        // A call that is not made by one operator has no place for each row to number.
        let numbered = |bound: (NodeRef, Scope)| {
            if ordinality {
                let name: Vec<&str> = ast.name(name).collect();
                return Err(unnumbered(&name.join(".")));
            }
            Ok(bound)
        };
        // The column names written after the alias, kept under a name of their own because the
        // match on what the function's columns are below binds `columns` to something else.
        let renamed = columns;
        let copy = self.copy_reader.take();
        if copy.is_none()
            && !pragma
            && let Some(bound) = self.table_macro(ast, name, args, alias, columns)?
        {
            return numbered(bound);
        }
        let parts: Vec<&str> = ast.name(name).collect();
        // A qualified call names a schema, and the two schemas that exist are the ones every
        // built-in lives in. Anything else is a name that has to fail rather than fall through to
        // the unqualified lookup and be found somewhere it was not asked for.
        let function_name =
            copy.as_ref().map_or_else(|| *parts.last().unwrap_or(&""), |(_, reader)| reader.name());
        if let Some(schema) = parts.iter().rev().nth(1)
            && !schema.eq_ignore_ascii_case("main")
            && !schema.eq_ignore_ascii_case("system")
        {
            return Err(Error::catalog(format!(
                "Table Function with name {} does not exist!",
                parts.join(".")
            )));
        }
        if copy.is_none()
            && !pragma
            && let Some(bound) = self.query_function(ast, function_name, args, alias, columns)?
        {
            return numbered(bound);
        }
        if copy.is_none()
            && !pragma
            && let Some(bound) = self.all_types(ast, function_name, args, alias, columns)?
        {
            return numbered(bound);
        }
        if !pragma
            && let Some(bound) = self.vector_types(ast, function_name, args, alias, columns)?
        {
            return numbered(bound);
        }
        // The name is looked up before the arguments are bound so that a call of something that is
        // not a table function says that, rather than reporting whatever is wrong with the
        // arguments of a function that was never going to exist.
        let called = match self.table_functions.resolve(function_name) {
            Some(TableDispatch::Builtin(slot)) => TableFunction::from_slot(slot),
            Some(TableDispatch::Registered(id, custom)) if !pragma => {
                return numbered(self.bind_registered_table_function(
                    ast,
                    (id, custom),
                    function_name,
                    args,
                    alias,
                    renamed,
                )?);
            }
            _ => None,
        };
        let Some(called) = called else {
            if pragma {
                // `PRAGMA database_list` is a view upstream and not a function, and the pragma
                // namespace holds both, so a name that is not a function gets one more look in the
                // catalog before it is turned down. It has to be the no argument form: a view
                // takes none, and `pragma_database_list()` with parentheses is a missing function
                // on the pin too.
                if args.is_empty() && self.catalog.resolve(&parts).is_ok() {
                    return self.bind_table(ast, name, alias, columns, false);
                }
                let spelled = function_name.strip_prefix("pragma_").unwrap_or(function_name);
                return Err(Error::catalog(format!(
                    "Pragma Function with name {spelled} does not exist!"
                )));
            }
            return Err(Error::catalog(format!(
                "Table Function with name {function_name} does not exist!"
            )));
        };
        let written = ast.target_list(args).to_vec();
        let empty = Scope::empty();
        let waiting = self.scalar_subqueries.len();
        let previous = std::mem::replace(&mut self.clause, "table function arguments");
        let mut bound = Vec::new();
        let mut positional = Vec::new();
        let mut written_options = Vec::new();
        for argument in written {
            let identifiers =
                std::mem::replace(&mut self.identifiers_as_strings, called.takes_identifiers());
            let expr = self.bind_expr(ast, argument.expr, &empty);
            self.identifiers_as_strings = identifiers;
            let expr = expr?;
            if argument.alias == NONE {
                bound.push(expr);
                positional.push(argument.expr);
            } else {
                let name = ast.string(argument.alias).to_string();
                written_options.push(self.named_argument(called, function_name, &name, expr)?);
            }
        }
        self.clause = previous;
        // The types are what resolve the call, not the count, because `read_parquet(3)` is a
        // different answer from `read_parquet('3')` and only the types tell them apart.
        // The series of PostgreSQL is the function of `pg_proc` that the arguments resolve to.
        // The engine streams the ones that it has, and the others are the unnest of the array of
        // their kernel.
        let series = match pragma {
            true => None,
            false => self.pg_series(ast, function_name, &positional, &mut bound)?,
        };
        if let Some(proc) = series
            && !ENGINE_SERIES.contains(&proc.src)
            && let Some(array) = brew_functions::kernels::pgproc::rows_of(proc.src)
            && let Some(returns) = brew_pgtypes::logical_type(proc.result)
        {
            let list = self.pgproc_kernel(array, &bound, LogicalType::List(Box::new(returns)))?;
            return self.bind_list_source(
                ast,
                list,
                function_name,
                waiting,
                alias,
                renamed,
                ordinality,
            );
        }
        let integers = series.is_some_and(|proc| proc.src.ends_with("_int4"));
        let label =
            if alias == NONE { called.name().to_string() } else { ast.string(alias).to_string() };
        self.finish_builtin(
            ast,
            BuiltinCall {
                called,
                spelling: function_name,
                arguments: bound,
                settings: written_options,
                label,
                alias,
                columns,
                waiting,
                pragma,
                ordinality,
                integers,
            },
        )
    }

    /// SQL, filename shorthand and replacement hooks enter with the same typed
    /// arguments. In particular, a hook cannot bypass mirrors or session binding.
    fn finish_builtin(&mut self, ast: &Ast, call: BuiltinCall<'_>) -> Result<(NodeRef, Scope)> {
        let BuiltinCall {
            called,
            spelling: function_name,
            arguments: bound,
            settings: mut written_options,
            label,
            alias,
            columns,
            waiting,
            pragma,
            ordinality,
            integers,
        } = call;
        let renamed = columns;
        let given: Vec<LogicalType> =
            bound.iter().map(|&expr| self.plan.expr_type(expr).clone()).collect();
        let resolved = if pragma {
            called.resolve_pragma(function_name, &given)?
        } else {
            called.resolve(function_name, &given)?
        };
        let mut cast: Vec<ExprRef> = bound
            .iter()
            .zip(&resolved.arguments)
            .map(|(&expr, ty)| self.checked_cast_to(expr, ty, false))
            .collect::<Result<_>>()?;

        if resolved.function.answered_when_bound() {
            let Columns::Fixed(fields) = resolved.columns else {
                return Err(Error::internal("a pragma that resolved to a file"));
            };
            let [argument] = cast[..] else {
                return Err(Error::internal("a pragma that resolved to more than one name"));
            };
            return self.bind_pragma(ast, resolved.function, &fields, argument, alias, columns);
        }
        let names: Vec<&str> = ast.name(renamed).collect();
        let written = if ordinality { &[][..] } else { &names[..] };
        let function = resolved.function;
        let read = if function.scans_files() || function.file_metadata() {
            let reader = self.table_functions.get(function.name()).ok_or_else(|| {
                Error::binder(format!("file reader {} is not registered", function.name()))
            })?;
            let mut positional = vec![self.file_argument(cast[0])?];
            for &expr in &cast[1..] {
                positional.push(fold::value_of(&self.plan, expr)?.ok_or_else(|| {
                    Error::not_implemented("a parquet_bloom_probe argument that is not a constant")
                })?);
            }
            let args = TableFunctionArgs { positional, named: Default::default() };
            let catalog = ReaderCatalog { catalog: self.catalog, mirror: Default::default() };
            let mut request = ReadBindArgs::new(&args, TableFunctionBindContext::new(self.session));
            request.target = self.copy_into.as_deref();
            request.options = &written_options;
            request.catalog = Some(&catalog);
            request.outlined = self.outlined;
            let storage = reader.bind_read(&request)?;
            let paths = storage
                .input_paths()
                .ok_or_else(|| Error::internal("file binding omitted its paths"))?;
            match catalog.mirror.into_inner() {
                Some(Mirror::Current(name)) => {
                    return self.bind_catalog_table(ast, &name, label, renamed);
                }
                Some(Mirror::Missing(path, binary)) => {
                    if let Some(rows) = storage.statistics().row_count()
                        && let Some(&rows) = rows.value()
                    {
                        self.plan.want_mirror(&path, binary, rows);
                    }
                }
                None => {}
            }
            if let Some(file) = storage.file_access() {
                written_options = file.settings().to_vec();
            }
            let mut expanded = Vec::with_capacity(paths.len() + cast.len() - 1);
            for (&expr, value) in cast[1..].iter().zip(args.positional.into_iter().skip(1)) {
                let ty = self.plan.expr_type(expr).clone();
                let value = self.plan.add_value(value);
                expanded.push(self.plan.add_expression(ConstantExpr::new(value), ty));
            }
            expanded.extend(paths.iter().map(|path| self.path_constant(path)));
            cast = expanded;
            Read::File(storage)
        } else if let Columns::Fixed(fields) = resolved.columns {
            Read::Fixed(fields)
        } else {
            return Err(Error::internal("non-file function resolved a file schema"));
        };
        let (node, mut scope) = self.table_function_source(
            resolved.function,
            &cast,
            written_options,
            read,
            &label,
            written,
        )?;
        let node = self.lateral_over_subqueries(node, waiting);
        if ordinality {
            self.number_rows(node, &mut scope)?;
        }
        let (node, mut scope) =
            if integers { self.integer_series(node, scope) } else { (node, scope) };
        if ordinality && !names.is_empty() {
            scope.rename(&names, &label)?;
        }
        Ok((node, scope))
    }

    /// A series or an unnest whose arguments read a query, `range((SELECT 3))`, as the same call
    /// made laterally over the one row that query makes.
    ///
    /// The query cannot be joined in above the call the way it is above a table, because the call
    /// is what reads it. So it is joined into a row with nothing in it, and the call runs over that
    /// row the way it runs over the rows of a table to its left.
    pub(super) fn lateral_over_subqueries(&mut self, node: NodeRef, waiting: usize) -> NodeRef {
        if self.scalar_subqueries.len() <= waiting {
            return node;
        }
        let Some(logical::TableFunction {
            index,
            function,
            builtin,
            args,
            options,
            settings,
            columns,
            ordinality,
        }) = (self.plan.node(node).snapshot()).function_scan().copied()
        else {
            return node;
        };
        let series = matches!(
            builtin,
            Some(
                TableFunction::Range
                    | TableFunction::GenerateSeries
                    | TableFunction::Unnest
                    | TableFunction::JsonEach
                    | TableFunction::JsonTree
            )
        );
        if !series {
            return node;
        }
        let mut input = self.add_node(logical::Dummy);
        for pending in self.scalar_subqueries.split_off(waiting) {
            input = self.attach_subquery(input, pending);
        }
        self.add_node(logical::LateralFunction {
            input,
            index,
            function,
            builtin,
            args,
            options,
            settings,
            columns,
            ordinality,
        })
    }

    /// `pragma_table_info('t')` or `pragma_show('t')`, answered while it is bound.
    ///
    /// The same trick `DESCRIBE` uses and for the same reason: the columns of a table are settled by
    /// the time the name has resolved, so the rows are a constant from there on and this comes out
    /// as a `VALUES` rather than as an operator that reads a catalog while the query runs. It also
    /// means `SELECT name FROM pragma_table_info('t') WHERE notnull` is an ordinary query over an
    /// ordinary relation, which is the whole reason these exist as functions rather than only as
    /// statements.
    ///
    /// The name arrives as a string rather than as something the parser read, so it is split here
    /// under the identifier rule and then resolved like any other name. A name that is not there
    /// comes back as the catalog's own complaint, which is what the pin answers with too.
    pub(super) fn bind_pragma(
        &mut self,
        ast: &Ast,
        function: TableFunction,
        fields: &[Field],
        argument: ExprRef,
        alias: ast::StrRef,
        columns: ast::Slice,
    ) -> Result<(NodeRef, Scope)> {
        let written = self.pragma_name(argument, function)?;
        let parts = identifier_parts(&written);
        let spelled: Vec<&str> = parts.iter().map(String::as_str).collect();
        let name = self.catalog.resolve(&spelled)?;
        let described = self.described(ast, &name)?;
        // A view has neither defaults nor keys, and a generated column shows its expression.
        let table = (self.catalog.entry(&name)? == Entry::Table)
            .then(|| self.catalog.table(&name))
            .transpose()?;
        let mut rows = Vec::with_capacity(described.len());
        for (at, field) in described.iter().enumerate() {
            let items = if matches!(function, TableFunction::PragmaShow) {
                self.describing(field)
            } else {
                let default = table.and_then(|table| {
                    table.generation(at).or_else(|| table.default(at).map(str::to_owned))
                });
                let key = table.is_some_and(|table| {
                    table.keys().iter().any(|key| key.primary && key.columns.contains(&at))
                });
                self.table_info(at, field, default, key)
            };
            rows.push(self.plan.add_expr_list(&items));
        }
        let rows = self.plan.add_rows(&rows);
        let held = self.plan.add_fields(fields);
        let index = self.fresh_index();
        let node = self.add_node(logical::Values { index, columns: held, rows });
        let label =
            if alias == NONE { function.name().to_string() } else { ast.string(alias).to_string() };
        let mut scope = Scope::empty();
        for (at, field) in fields.iter().enumerate() {
            scope.push(Visible {
                table: label.clone(),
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
        if !columns.is_empty() {
            let names: Vec<&str> = ast.name(columns).collect();
            scope.rename(&names, &label)?;
        }
        Ok((node, scope))
    }

    /// The name a pragma was called with, which has to be a constant.
    ///
    /// A null is a name spelled `NULL` rather than an error about nulls, because the pin turns
    /// whatever it was handed into text before it goes looking and then says a table of that name
    /// does not exist. Writing `pragma_table_info(NULL)` is a mistake either way and this is the
    /// sentence the mistake already has.
    ///
    /// `pragma_table_info('t' || 'x')` is the pin's `tx` and is turned away here, which is the same
    /// missing constant folding [`Binder::named_argument`] writes about and closes the same day.
    pub(super) fn pragma_name(&self, argument: ExprRef, function: TableFunction) -> Result<String> {
        let Some(&ConstantExpr { value: reference }) = self.plan.expr_as::<ConstantExpr>(argument)
        else {
            return Err(Error::not_implemented(format!(
                "{}() given a name that is not a constant",
                function.name()
            )));
        };
        match self.plan.value(reference) {
            Value::Varchar(name) => Ok(name.clone()),
            Value::Null => Ok("NULL".to_string()),
            other => {
                Err(Error::internal(format!("a pragma name bound as VARCHAR arrived as {other}")))
            }
        }
    }

    /// The columns of whatever a pragma was pointed at.
    ///
    /// A view is bound here, which is how it comes to have columns at all. Reading a view is what
    /// binds it and describing one counts as reading it, so a view the engine ships with reports a
    /// column count from this point on, the same as it would after a select. The node that binding
    /// produces is thrown away, because the answer is the scope and not the query.
    ///
    /// Every column of a view is nullable whatever the column underneath was declared as, which is
    /// the pin's answer through `pragma_table_info()`, `pragma_show()` and `duckdb_columns()` alike.
    /// [`Scope::fields`] drops the flag on its own, so there is nothing to clear here.
    pub(super) fn described(&mut self, ast: &Ast, name: &QualifiedName) -> Result<Vec<Field>> {
        if self.catalog.entry(name)? == Entry::Table {
            return Ok(self.catalog.table(name)?.columns().to_vec());
        }
        let (_, scope) = self.bind_view(ast, name, NONE, ast::Slice::default())?;
        Ok(scope.fields())
    }

    /// One row of `pragma_show()`, which is one row of `DESCRIBE` written by the other caller.
    pub(super) fn describing(&mut self, field: &Field) -> Vec<ExprRef> {
        let written = [
            field.name.clone(),
            field.ty.to_string(),
            if field.not_null { "NO" } else { "YES" }.to_owned(),
        ];
        let mut items: Vec<ExprRef> =
            written.into_iter().map(|text| self.plan.add_constant(Value::Varchar(text))).collect();
        for _ in 0..3 {
            let empty = self.plan.add_constant(Value::Null);
            items.push(self.cast_to(empty, &LogicalType::Varchar));
        }
        items
    }

    /// One row of `pragma_table_info()`, which is SQLite's six columns about the same column.
    ///
    /// `cid` counts from zero, which is SQLite's numbering and not the one based `ordinal_position`
    /// the standard views report. `dflt_value` is the default as SQL, or a generated column's
    /// expression cast to its type, and `pk` is whether the column is in the primary key.
    pub(super) fn table_info(
        &mut self,
        at: usize,
        field: &Field,
        default: Option<String>,
        key: bool,
    ) -> Vec<ExprRef> {
        let cid = self.plan.add_constant(Value::Integer(i32::try_from(at).unwrap_or(i32::MAX)));
        let name = self.plan.add_constant(Value::Varchar(field.name.clone()));
        let ty = self.plan.add_constant(Value::Varchar(field.ty.to_string()));
        let not_null = self.plan.add_constant(Value::Boolean(field.not_null));
        let default = self.plan.add_constant(default.map_or(Value::Null, Value::Varchar));
        let default = self.cast_to(default, &LogicalType::Varchar);
        let key = self.plan.add_constant(Value::Boolean(key));
        vec![cid, name, ty, not_null, default, key]
    }

    /// Look up the name before folding so an unknown option wins over an invalid value.
    fn named_argument(
        &self,
        function: TableFunction,
        spelled: &str,
        name: &str,
        expr: ExprRef,
    ) -> Result<(&'static str, Value)> {
        let parameter = NamedParameter::lookup(function, spelled, name)?;
        let Some(value) = fold::value_of(&self.plan, expr)? else {
            return Err(Error::not_implemented(format!(
                "the named parameter {} with a value that is not a constant",
                parameter.name
            )));
        };
        let reader = self
            .table_functions
            .get(function.name())
            .ok_or_else(|| Error::binder(format!("reader {spelled} is not registered")))?;
        let value = reader.normalize_option(
            parameter,
            value,
            self.plan.expr_type(expr),
            self.copy_into.is_some(),
            &mut |text| crate::bind::statement::read_type(self.catalog, text),
        )?;
        Ok((parameter.name, value))
    }

    /// Binds a user-registered [`brew_functions::table_function::TableFunction`] into a
    /// [`logical::TableFunction`] leaf node with its bound data attached on [`Plan`].
    pub(super) fn bind_registered_table_function(
        &mut self,
        ast: &Ast,
        selected: (FunctionId, Arc<dyn brew_functions::table_function::TableFunction>),
        called_name: &str,
        args: ast::Slice,
        alias: ast::StrRef,
        renamed: ast::Slice,
    ) -> Result<(NodeRef, Scope)> {
        let written = ast.target_list(args).to_vec();
        let empty = Scope::empty();
        let previous = std::mem::replace(&mut self.clause, "table function arguments");
        let mut positional = Vec::new();
        let mut named = std::collections::BTreeMap::new();
        let waiting = self.scalar_subqueries.len();
        for argument in written {
            let expr = self.bind_expr(ast, argument.expr, &empty)?;
            if argument.alias == NONE {
                positional.push(expr);
            } else {
                let name = ast.string(argument.alias).to_ascii_lowercase();
                if named.insert(name.clone(), expr).is_some() {
                    return Err(Error::binder(format!(
                        "duplicate table function parameter {name}"
                    )));
                }
            }
        }
        self.clause = previous;
        if self.scalar_subqueries.len() != waiting {
            return Err(Error::binder("subqueries in extension table arguments are unsupported"));
        }
        let label = if alias == NONE {
            selected.1.name().to_string()
        } else {
            ast.string(alias).to_string()
        };
        let names: Vec<&str> = ast.name(renamed).collect();
        self.bind_registered_scan(selected, called_name, positional, named, &label, &names)
    }

    fn bind_registered_scan(
        &mut self,
        selected: (FunctionId, Arc<dyn brew_functions::table_function::TableFunction>),
        called_name: &str,
        mut positional: Vec<ExprRef>,
        mut named: std::collections::BTreeMap<String, ExprRef>,
        label: &str,
        names: &[&str],
    ) -> Result<(NodeRef, Scope)> {
        use brew_functions::table_function::{TableFunctionStorage, TableFunctionTypes};
        let (id, function) = selected;
        let given = TableFunctionTypes {
            positional: positional.iter().map(|&e| self.plan.expr_type(e).clone()).collect(),
            named: named
                .iter()
                .map(|(n, &e)| (n.clone(), self.plan.expr_type(e).clone()))
                .collect(),
        };
        let storage: Arc<dyn TableStorage> = if self.copy_into.is_none()
            && let Some(signature) = function.signature(&given)?
        {
            let wanted = signature.arguments;
            if wanted.positional.len() != positional.len() || !wanted.named.keys().eq(named.keys())
            {
                return Err(Error::binder("table signature changed argument count or names"));
            }
            for (expr, ty) in positional
                .iter_mut()
                .chain(named.values_mut())
                .zip(wanted.positional.iter().chain(wanted.named.values()))
            {
                *expr = self.checked_cast_to(*expr, ty, false)?;
            }
            Arc::new(TableFunctionStorage::deferred(function, signature.fields))
        } else {
            let constant = |expr| {
                fold::value_of(&self.plan, expr)?.ok_or_else(|| {
                    Error::binder(format!(
                        "table function \"{called_name}\" requires constant arguments"
                    ))
                })
            };
            let args = TableFunctionArgs {
                positional: positional.drain(..).map(constant).collect::<Result<_>>()?,
                named: std::mem::take(&mut named)
                    .into_iter()
                    .map(|(key, expr)| Ok((key, constant(expr)?)))
                    .collect::<Result<_>>()?,
            };
            let mut request = ReadBindArgs::new(&args, TableFunctionBindContext::new(self.session));
            request.target = self.copy_into.as_deref();
            function.bind_read(&request)?
        };
        let fields = storage.schema();
        let index = self.fresh_index();
        if let Some(rows) = storage.statistics().row_count().filter(Stat::is_known) {
            self.plan.measure(index, rows);
        }
        attach_facts(&mut self.plan, index, storage.as_ref(), self.want_ascending);
        let mut scope = Scope::empty();
        for (at, field) in fields.iter().enumerate() {
            scope.push(Visible {
                table: label.to_string(),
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
        if !names.is_empty() {
            scope.rename(names, label)?;
        }
        let columns = self.plan.add_fields(fields);
        let function_name = self.plan.intern(&called_name.to_ascii_lowercase());
        let args = self.plan.add_expr_list(&positional);
        let keys: Vec<_> = named.keys().map(|key| self.plan.intern(key)).collect();
        let options = self.plan.add_name_list(&keys);
        let settings = self.plan.add_expr_list(&named.into_values().collect::<Vec<_>>());
        self.plan.bind_table_function(index, id, storage);
        let node = self.plan.add_node(logical::TableScan::Function(logical::TableFunction {
            index,
            function: function_name,
            builtin: None,
            args,
            options,
            settings,
            columns,
            ordinality: false,
        }));
        Ok((node, scope))
    }

    /// A file where a table name goes, which is what DuckDB calls a replacement scan.
    ///
    /// `SELECT * FROM 'hits.parquet'` is how most DuckDB queries in the wild are written, ClickBench
    /// among them, so this is not sugar over `read_parquet` so much as the spelling people use. The
    /// catalog has already been asked and has already said no, and `missing` is what it said, so a
    /// name that is not a file comes back with the catalog's own answer rather than with a complaint
    /// about files.
    ///
    /// Only a single unqualified name is a candidate. A qualified one names a schema and a schema
    /// that does not exist is not a path.
    pub(super) fn bind_replacement_scan(
        &mut self,
        ast: &Ast,
        parts: &[&str],
        alias: ast::StrRef,
        columns: ast::Slice,
        missing: Error,
    ) -> Result<(NodeRef, Scope)> {
        let [path] = parts else { return Err(missing) };
        let path = *path;
        for hook in &self.replacement_scans {
            if let Some((func_name, pos_args)) = hook.resolve(path)
                && let Some(selected) = self.table_functions.resolve(&func_name)
            {
                let label =
                    if alias == NONE { path.to_string() } else { ast.string(alias).to_string() };
                return match selected {
                    TableDispatch::Registered(id, function) => {
                        let names = ast.name(columns).collect::<Vec<_>>();
                        let args =
                            pos_args.into_iter().map(|v| self.plan.add_constant(v)).collect();
                        self.bind_registered_scan(
                            (id, function),
                            &func_name,
                            args,
                            Default::default(),
                            &label,
                            &names,
                        )
                    }
                    TableDispatch::Builtin(slot) => {
                        let called = TableFunction::from_slot(slot)
                            .ok_or_else(|| Error::internal("invalid table declaration"))?;
                        let arguments =
                            pos_args.into_iter().map(|v| self.plan.add_constant(v)).collect();
                        self.finish_builtin(
                            ast,
                            BuiltinCall {
                                called,
                                spelling: &func_name,
                                arguments,
                                settings: Vec::new(),
                                label,
                                alias,
                                columns,
                                waiting: self.scalar_subqueries.len(),
                                pragma: false,
                                ordinality: false,
                                integers: false,
                            },
                        )
                    }
                };
            }
        }
        let extension = path.rsplit_once('.').map(|(_, after)| after).unwrap_or_default();
        let Some((id, reader)) = self.table_functions.resolve_format(extension) else {
            if is_file(path) {
                // A file that is really there and that nothing here can read is a different mistake
                // from a name that is not a file, and DuckDB says so with both lines, the second of
                // which is the way out. A file with no dot in it lands here too, which is why the
                // test is on the extension having a reader rather than on there being an extension.
                return Err(Error::binder(format!(
                    "No extension found that is capable of reading the file \"{path}\"\n* If this \
                     file is a supported file format you can explicitly use the reader functions, \
                     such as read_csv, read_json or read_parquet"
                )));
            }
            return Err(missing);
        };
        // The name the columns answer to is the file's stem, so `SELECT mixed.a FROM
        // 'data/mixed.parquet'` works. That is DuckDB's choice and it is the useful one, since the
        // alternative is a table name with a dot and a slash in it that nothing can write. A pattern
        // keeps the whole of what was written instead, which is DuckDB's choice too and was
        // measured: there is no stem to take when the name stands for a directory full of files.
        let label = if alias == NONE {
            if is_pattern(path) {
                path.to_string()
            } else {
                let file = path.rsplit_once('/').map_or(path, |(_, file)| file);
                file.rsplit_once('.').map_or(file, |(stem, _)| stem).to_string()
            }
        } else {
            ast.string(alias).to_string()
        };
        let argument = self.path_constant(path);
        let Some(TableDispatch::Builtin(slot)) = self.table_functions.resolve(reader.name()) else {
            let names = ast.name(columns).collect::<Vec<_>>();
            let name = reader.name().to_owned();
            return self.bind_registered_scan(
                (id, reader),
                &name,
                vec![argument],
                Default::default(),
                &label,
                &names,
            );
        };
        let function = TableFunction::from_slot(slot)
            .ok_or_else(|| Error::internal("unknown file declaration"))?;
        self.finish_builtin(
            ast,
            BuiltinCall {
                called: function,
                spelling: function.name(),
                arguments: vec![argument],
                settings: Vec::new(),
                label,
                alias,
                columns,
                waiting: self.scalar_subqueries.len(),
                pragma: false,
                ordinality: false,
                integers: false,
            },
        )
    }

    /// One file name, as a constant expression in the plan.
    pub(super) fn path_constant(&mut self, path: &str) -> ExprRef {
        let value = self.plan.add_value(Value::Varchar(path.to_string()));
        self.plan.add_expression(ConstantExpr::new(value), LogicalType::Varchar)
    }

    fn table_function_source(
        &mut self,
        function: TableFunction,
        args: &[ExprRef],
        written: FileSettings,
        read: Read,
        label: &str,
        names: &[&str],
    ) -> Result<(NodeRef, Scope)> {
        let index = self.fresh_index();
        let fields = match read {
            Read::Fixed(fields) => fields,
            Read::File(storage) => {
                if let Some(rows) = storage.statistics().row_count().filter(Stat::is_known) {
                    self.plan.measure(index, rows);
                }
                for (name, distinct) in storage.statistics().distincts() {
                    self.plan.measure_distinct(index, &name, distinct);
                }
                if let Some(zones) = storage.statistics().zones() {
                    self.plan.set_zones(index, zones);
                }
                let fields = storage.schema().to_vec();
                self.plan.bind_scan(index, self.table_functions.id(function.name()), storage);
                fields
            }
        };
        let mut scope = Scope::empty();
        for (at, field) in fields.iter().enumerate() {
            scope.push(Visible {
                table: label.to_string(),
                name: field.name.clone(),
                binding: ColumnBinding::new(index, at as u32),
                ty: field.ty.clone(),
                // A reader takes what the file has, and no file format this reads says a column
                // cannot be null. The reference binary answers YES for every column of a Parquet.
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
        if !names.is_empty() {
            scope.rename(names, label)?;
        } else if matches!(
            function,
            TableFunction::Range | TableFunction::GenerateSeries | TableFunction::Unnest
        ) {
            // The PostgreSQL naming, which the pin follows for these three and for no reader: the
            // alias names the one column, and the column keeps answering to its own name too.
            for column in &mut scope.columns {
                column.also = Some(std::mem::replace(&mut column.name, label.to_string()));
            }
        }
        if function == TableFunction::DuckdbFunctions {
            self.plan.table_function_catalog = Some(self.table_functions.clone());
        }
        let builtin = function;
        let function = self.plan.intern(function.name());
        let args = self.plan.add_expr_list(args);
        let named: Vec<u32> =
            written.iter().map(|(parameter, _)| self.plan.intern(parameter)).collect();
        let settings: Vec<ExprRef> =
            written.into_iter().map(|(_, value)| self.plan.add_constant(value)).collect();
        let options = self.plan.add_name_list(&named);
        let settings = self.plan.add_expr_list(&settings);
        let columns = self.plan.add_fields(&fields);
        let node = self.add_node(logical::TableScan::Function(logical::TableFunction {
            index,
            function,
            builtin: Some(builtin),
            args,
            options,
            settings,
            columns,
            ordinality: false,
        }));
        Ok((node, scope))
    }

    /// Every file a table function's file argument names, in the order they were written.
    ///
    /// Fold paths before discovery, including concatenations and list expressions.
    fn file_argument(&self, expr: ExprRef) -> Result<Value> {
        fold::value_of(&self.plan, expr)?.ok_or_else(|| {
            Error::not_implemented("a table function file name that is not a constant")
        })
    }
}
