//! Table functions, external file scans (Parquet/CSV/JSON), pragmas, and replacement scans.

use super::*;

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
        if !pragma && let Some(bound) = self.table_macro(ast, name, args, alias, columns)? {
            return numbered(bound);
        }
        let parts: Vec<&str> = ast.name(name).collect();
        // A qualified call names a schema, and the two schemas that exist are the ones every
        // built-in lives in. Anything else is a name that has to fail rather than fall through to
        // the unqualified lookup and be found somewhere it was not asked for.
        let function_name = *parts.last().unwrap_or(&"");
        if let Some(schema) = parts.iter().rev().nth(1)
            && !schema.eq_ignore_ascii_case("main")
            && !schema.eq_ignore_ascii_case("system")
        {
            return Err(Error::catalog(format!(
                "Table Function with name {} does not exist!",
                parts.join(".")
            )));
        }
        if !pragma
            && let Some(bound) = self.query_function(ast, function_name, args, alias, columns)?
        {
            return numbered(bound);
        }
        if !pragma && let Some(bound) = self.all_types(ast, function_name, args, alias, columns)? {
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
        let Some(called) = TableFunction::lookup(function_name) else {
            if !pragma
                && let Some(custom) = self.table_functions.get(function_name)
            {
                return numbered(self.bind_registered_table_function(
                    ast,
                    custom,
                    function_name,
                    args,
                    alias,
                    renamed,
                )?);
            }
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
        let options = Options::of(&written_options, called)?;
        // A `COPY t FROM` with `AUTO_DETECT false` has the table's columns, which are put in later.
        if options.given.fixed && options.given.types.is_none() && self.copy_into.is_none() {
            return Err(Error::binder(
                "read_csv requires columns to be specified through the 'columns' option. Use \
                 read_csv_auto or set read_csv(..., AUTO_DETECT=TRUE) to automatically guess \
                 columns.",
            ));
        }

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
        let given: Vec<LogicalType> =
            bound.iter().map(|&expr| self.plan.expr_type(expr).clone()).collect();
        let resolved = if pragma {
            resolve_pragma(function_name, &given)?
        } else {
            resolve_table(function_name, &given)?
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
        // Filled in by the arm below that has the file names, and left alone by a function whose
        // columns are fixed, because none of those reads a file to find out how tall it is.
        let mut measured = Stat::Unknown;
        let mut counted: Vec<(String, Stat<u64>)> = Vec::new();
        let mut bounded: Option<Arc<dyn Zones>> = None;
        let fields = match resolved.columns {
            // The whole file readers take their patterns the way the file readers do, and like
            // them hand the executor one name per file, though their columns never change.
            Columns::Fixed(fields) if resolved.function.lists_files() => {
                let paths = self.content_paths(cast[0], resolved.function.name())?;
                cast = paths.iter().map(|path| self.path_constant(path)).collect();
                fields
            }
            Columns::Fixed(fields) if resolved.function == TableFunction::ParquetBloomProbe => {
                cast = self.bloom_probe_arguments(&cast)?;
                fields
            }
            // The footer tables take their patterns the way the file readers do, a pattern that
            // matches nothing included, which is an error here and no rows for `read_text`.
            Columns::ParquetMetadata => {
                let paths = self.footer_paths(cast[0])?;
                cast = paths.iter().map(|path| self.path_constant(path)).collect();
                let kind = parquet_metadata_kind(resolved.function)
                    .ok_or_else(|| Error::internal("a parquet metadata call with no table kind"))?;
                default_format_inspector().parquet_metadata_fields(kind)
            }
            Columns::Fixed(fields) => fields,
            columns => {
                // The one argument is a pattern, and what replaces it is one constant per file it
                // matched. The executor is handed names rather than a pattern, so it never walks a
                // directory and the answer cannot change between binding a prepared statement and
                // running it, which is the same reason the schema is settled here.
                let empty_allowed = resolved.function.json().is_some() && {
                    let named: Vec<(&str, Value)> = written_options
                        .iter()
                        .map(|(parameter, value, _)| (*parameter, value.clone()))
                        .collect();
                    scan::allows_empty(&named)?
                };
                let paths = if resolved.function == TableFunction::ReadSingleJsonFile {
                    self.single_path(cast[0], resolved.function.name())?
                } else if empty_allowed {
                    self.paths_or_none(cast[0], resolved.function.name())?
                } else {
                    self.file_paths(cast[0], resolved.function.name())?
                };
                // Not for a `COPY t FROM`, whose columns are the table's.
                let extras = if self.copy_into.is_some() {
                    Extras::default()
                } else {
                    self.file_extras(resolved.function, &paths, &mut written_options)?
                };
                let mut mirrorable = None;
                if resolved.function == TableFunction::ReadParquet
                    && !options.file_row_number
                    && extras.is_empty()
                    && let Some((path, stamp)) = mirror_target(&paths)
                {
                    if let Some(name) = self.catalog.mirror(&path, options.binary_as_string, stamp)
                    {
                        let name = name.clone();
                        let label = if alias == NONE {
                            resolved.function.name().to_string()
                        } else {
                            ast.string(alias).to_string()
                        };
                        return self.bind_catalog_table(ast, &name, label, renamed);
                    }
                    mirrorable = Some(path);
                }
                let copy_into = match columns {
                    Columns::Csv | Columns::Json => self.copy_into.take(),
                    _ => None,
                };
                let mut fields = match columns {
                    Columns::Csv if copy_into.is_some() => {
                        let into = copy_into.unwrap_or_default();
                        self.copy_fields(&paths, &options.given, &into, &mut written_options)?
                    }
                    Columns::Csv if options.given.union_by_name => {
                        let inspector = default_format_inspector();
                        let fields_of =
                            |path: &str| inspector.csv_file_fields(path, options.given.clone());
                        union_fields(&paths, fields_of, |one, other| {
                            forced(one, other).unwrap_or(LogicalType::Varchar)
                        })?
                    }
                    // Parquet takes the first file's footer as the answer and CSV sniffs the first
                    // few, which is not a choice made here. See `csv_fields`.
                    Columns::Csv => {
                        self.csv_fields(&paths, &options.given, &mut written_options)?
                    }
                    Columns::Json => {
                        if let Some(into) = copy_into {
                            self.copy_json_columns(&into, &mut written_options);
                        }
                        self.json_fields(resolved.function, &paths, &mut written_options)?
                    }
                    _ => {
                        let footers = self.footers(&paths, mirrorable.as_deref())?;
                        if let Some(path) = mirrorable.as_deref() {
                            self.want_mirror(path, options.binary_as_string, &footers.rows);
                        }
                        measured = footers.rows;
                        bounded = footers.zones;
                        if options.union_by_name {
                            // The first file's counts say nothing about a column it does not have,
                            // so none are claimed.
                            let inspector = default_format_inspector();
                            let fields_of = |path: &str| inspector.parquet_file_fields(path);
                            union_fields(&paths, fields_of, |one, other| {
                                forced(one, other).unwrap_or(LogicalType::Varchar)
                            })?
                        } else {
                            counted = footers.distincts;
                            footers.fields
                        }
                    }
                };
                // Every name has to be a column of the read, with case not mattering, which is
                // what the corpus holds the pin to. A column only some of the files of a
                // `union_by_name` read have is one, and each file forces it where it has it. A `*`
                // is every column.
                if matches!(columns, Columns::Csv)
                    && let Some(name) = options.given.force_not_null.iter().find(|name| {
                        *name != "*"
                            && !fields.iter().any(|field| field.name.eq_ignore_ascii_case(name))
                    })
                {
                    return Err(Error::binder(format!(
                        "\"force_not_null\" expected to find {name}, but it was not found in the \
                         table"
                    )));
                }
                if options.binary_as_string {
                    // A byte array column with no annotation on it is a BLOB, and this is the caller
                    // saying that the file's writer meant text. The reader already holds both in the
                    // same string column and already validates the bytes, so the whole of the option
                    // is what the column is called from here on.
                    for field in &mut fields {
                        if field.ty == LogicalType::Blob {
                            field.ty = LogicalType::Varchar;
                        }
                    }
                }
                if options.file_row_number {
                    // Not a column of the file, so it goes on the end where a projection cannot be
                    // confused about which one it is, and the executor counts it as the rows come
                    // out. A file that already has a column of that name is the one case where the
                    // option cannot be honoured, and saying so is better than handing back two
                    // columns with the same name and letting a reference to it pick one.
                    if fields.iter().any(|field| field.name == FILE_ROW_NUMBER) {
                        return Err(Error::binder(format!(
                            "Duplicate column name \"{FILE_ROW_NUMBER}\": the file already has a \
                             column of that name, so file_row_number cannot add one"
                        )));
                    }
                    fields.push(Field::required(FILE_ROW_NUMBER.to_string(), LogicalType::BigInt));
                }
                // A file column a partition key took over holds the key's value now, so what the
                // file's statistics say about it is about values nobody reads.
                let taken = default_format_inspector().add_extras(&mut fields, &extras)?;
                if !taken.is_empty() {
                    bounded = None;
                    counted.retain(|(name, _)| !taken.contains(name));
                }
                cast = paths.iter().map(|path| self.path_constant(path)).collect();
                fields
            }
        };
        let label = if alias == NONE {
            resolved.function.name().to_string()
        } else {
            ast.string(alias).to_string()
        };
        // The column list names the number too, so it goes on once the number is there.
        let names: Vec<&str> = ast.name(columns).collect();
        let written = if ordinality { &[][..] } else { &names[..] };
        let (node, mut scope) = self.table_function_source(
            resolved.function,
            &cast,
            &written_options,
            Read { fields, rows: measured, distincts: counted, zones: bounded },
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
            args,
            options,
            settings,
            columns,
            ordinality,
        }) = (self.plan.node(node).snapshot()).downcast_ref::<logical::TableFunction>().copied()
        else {
            return node;
        };
        let series = matches!(
            TableFunction::lookup(self.plan.string(function)),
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
            args,
            options,
            settings,
            columns,
            ordinality,
        })
    }

    /// The columns of a JSON read, detected from the files or given by `columns`.
    ///
    /// The files are read here the way the executor will read them, because the columns come out
    /// of a sample of their documents, and how the detection settled goes into the plan as a hidden
    /// setting. The executor needs it to know which key each column is read from, since two keys
    /// that differ only in case answer as two names, and to word its errors the way the pin does.
    pub(super) fn json_fields(
        &mut self,
        function: TableFunction,
        paths: &[String],
        written: &mut Vec<(&'static str, Value, ExprRef)>,
    ) -> Result<Vec<Field>> {
        let Some(kind) = function.json() else {
            return Err(Error::internal("a JSON read of a function that is not one"));
        };
        let named: Vec<(&str, Value)> =
            written.iter().map(|(parameter, value, _)| (*parameter, value.clone())).collect();
        let catalog = self.catalog;
        let mut resolve = |text: &str| crate::bind::statement::read_type(catalog, text);
        let options = scan::Options::parse(kind, &named, Some(&mut resolve))?;
        let compression = match options.compression {
            scan::Compression::Auto => FileCompression::Auto,
            scan::Compression::None => FileCompression::None,
            scan::Compression::Gzip => FileCompression::Gzip,
            scan::Compression::Zstd => FileCompression::Zstd,
        };
        let inspector = default_format_inspector();
        let mut load = |path: &str| inspector.json_text(path, compression);
        let (fields, settled) = scan::bind(&options, paths, &mut load)?;
        let value = Value::Varchar(settled.written());
        let reference = self.plan.add_value(value.clone());
        let expr = self.plan.add_expression(ConstantExpr::new(reference), LogicalType::Varchar);
        written.push((scan::SETTLED, value, expr));
        Ok(fields)
    }

    /// The columns of the `read_json` a `COPY t FROM` became, which are the table's, given to it
    /// as a `columns` parameter in place of any the statement wrote. A key the table has no column
    /// for is skipped and a column the object has no key for is null, which is the pin's answer.
    pub(super) fn copy_json_columns(
        &mut self,
        into: &[Field],
        written: &mut Vec<(&'static str, Value, ExprRef)>,
    ) {
        written.retain(|(parameter, _, _)| *parameter != "columns");
        let value = Value::Struct(
            into.iter()
                .map(|field| (field.name.clone(), Value::Varchar(field.ty.to_string())))
                .collect(),
        );
        let ty = LogicalType::Struct(
            into.iter().map(|field| Field::new(field.name.clone(), LogicalType::Varchar)).collect(),
        );
        let reference = self.plan.add_value(value.clone());
        let expr = self.plan.add_expression(ConstantExpr::new(reference), ty);
        written.push(("columns", value, expr));
    }

    /// The columns of the `read_csv` a `COPY t FROM` became, which are the table's.
    ///
    /// The file is still sniffed, since the delimiter and whether the first line is a header are
    /// still the file's to say when the statement did not, and so is how many columns it has. That
    /// has to be how many the statement loads, and a file that disagrees gets the line of DuckDB's
    /// sniffer error that says so. The rest of that error is a list of fixes for a sniffer this one
    /// is not, and is left out.
    ///
    /// The file is sniffed knowing how many columns the table has, so the delimiter is one that
    /// splits it that many ways when there is one, which is what the pin's sniffer does with them.
    ///
    /// The names go into the plan as a `names` parameter and the width as `types_set`, which also
    /// says the types were set, because the executor opens the file again from what the plan says,
    /// and the columns it finds have to be the ones the plan was built against. The types need
    /// nothing, since the executor already reads a CSV file as the types the plan holds.
    pub(super) fn copy_fields(
        &mut self,
        paths: &[String],
        given: &Given,
        into: &[Field],
        written: &mut Vec<(&'static str, Value, ExprRef)>,
    ) -> Result<Vec<Field>> {
        let given = &Given { width: Some(into.len()), ..given.clone() };
        let inspector = default_format_inspector();
        let (sniffed, _) = inspector.csv_fields(paths, given.clone())?;
        // A file with nothing in it is read as no rows whatever the table looks like.
        let empty = || {
            paths.iter().try_fold(true, |all, path| {
                Ok::<_, Error>(all && inspector.csv_file_empty(path, given.clone())?)
            })
        };
        if sniffed.len() != into.len() && !empty()? {
            let set: Vec<String> =
                into.iter().map(|field| format!("'{}' : '{}'", field.name, field.ty)).collect();
            return Err(Error::invalid_input(format!(
                "Error when sniffing file \"{}\".\nIt was not possible to automatically detect the \
                 CSV parsing dialect\n* Columns are set as: \"columns = {{ {}}}\", and they \
                 contain: {} columns. It does not match the number of columns found by the \
                 sniffer: {}. Verify the columns parameter is correctly set.",
                paths.first().map_or("", String::as_str),
                set.join(", "),
                into.len(),
                sniffed.len()
            )));
        }
        let width = i64::try_from(into.len()).unwrap_or(i64::MAX);
        let names: Vec<Value> =
            into.iter().map(|field| Value::Varchar(field.name.clone())).collect();
        let names = Value::List { element: LogicalType::Varchar, values: names };
        let list = LogicalType::List(Box::new(LogicalType::Varchar));
        for (parameter, value, ty) in
            [("names", names, list), (TYPES_SET, Value::BigInt(width), LogicalType::BigInt)]
        {
            self.hidden(written, parameter, value, ty);
        }
        Ok(into.to_vec())
    }

    /// The columns of a `read_csv` of `paths`, with the file their names came from written into
    /// the plan when there are several, so the scan can name it when a later file does not fit.
    /// See [`brew_storage::format::FormatInspector::csv_fields`].
    pub(super) fn csv_fields(
        &mut self,
        paths: &[String],
        given: &Given,
        written: &mut Vec<(&'static str, Value, ExprRef)>,
    ) -> Result<Vec<Field>> {
        let (fields, main) = default_format_inspector().csv_fields(paths, given.clone())?;
        if paths.len() > 1 {
            self.hidden(
                written,
                MAIN_FILE,
                Value::Varchar(paths[main].clone()),
                LogicalType::Varchar,
            );
        }
        Ok(fields)
    }

    /// Writes a parameter into the plan that the call did not write, for the executor to read.
    pub(super) fn hidden(
        &mut self,
        written: &mut Vec<(&'static str, Value, ExprRef)>,
        parameter: &'static str,
        value: Value,
        ty: LogicalType,
    ) {
        let reference = self.plan.add_value(value.clone());
        let expr = self.plan.add_expression(ConstantExpr::new(reference), ty);
        written.push((parameter, value, expr));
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
        let Some(&ConstantExpr { value: reference }) =
            self.plan.expr_as::<ConstantExpr>(argument)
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

    /// One named parameter of a table function call, folded into what the call was given.
    ///
    /// The value has to be a constant, because an option can decide what the columns are and the
    /// columns are settled here. It is folded and cast to the type the parameter wants, so
    /// `header=2` and `header='true'` are both true, as they are on the pin.
    ///
    /// A name that is not a parameter of this function is the binary's sentence followed by what it
    /// could have been. The binary puts the candidates on their own indented lines and this puts
    /// them on the same line, because an error is one line here.
    pub(super) fn named_argument(
        &mut self,
        function: TableFunction,
        spelled: &str,
        name: &str,
        expr: ExprRef,
    ) -> Result<(&'static str, Value, ExprRef)> {
        // The JSON readers name the function as it was called, `_auto` and all, and list a
        // parameter that takes any value as `ANY`.
        let called = if function.json().is_some() {
            spelled.to_ascii_lowercase()
        } else {
            function.name().to_string()
        };
        let known = function
            .parameters()
            .iter()
            .find(|(parameter, _)| parameter.eq_ignore_ascii_case(name));
        let Some((parameter, wanted)) = known else {
            let candidates: Vec<String> = function
                .parameters()
                .iter()
                .map(|(parameter, ty)| {
                    if *ty == LogicalType::Null {
                        format!("    {parameter} ANY")
                    } else {
                        format!("    {parameter} {ty}")
                    }
                })
                .collect();
            // A function with no named parameters at all says so rather than listing none.
            if candidates.is_empty() {
                return Err(Error::binder(format!(
                    "Invalid named parameter \"{name}\" for function {called}\nFunction does not \
                     accept any named parameters."
                )));
            }
            return Err(Error::binder(format!(
                "Invalid named parameter \"{name}\" for function {called}\nCandidates:\n{}\n",
                candidates.join("\n")
            )));
        };
        // Folded rather than read off a literal, for the reason [`Binder::file_patterns`] gives: a
        // list is a call to `list_value`, and `nullstr = ['NA', '-']` has to arrive as a list.
        let Some(value) = fold::value_of(&self.plan, expr)? else {
            return Err(Error::not_implemented(format!(
                "the named parameter {parameter} with a value that is not a constant"
            )));
        };
        // The multi file options, which the pin parses in one place for every reader.
        let shared = matches!(
            *parameter,
            "filename"
                | "hive_partitioning"
                | "hive_types"
                | "hive_types_autocast"
                | "union_by_name"
        ) || function.reads_contents();
        if value == Value::Null && shared {
            // The ones the shared file options refuse rather than the reader's own list.
            return Err(Error::invalid_input(format!(
                "Cannot use NULL as argument for \"{parameter}\""
            )));
        }
        // The one the pin reads as a string before it looks at it, so a null is an empty one.
        if value == Value::Null && *parameter == "new_line" && function.json().is_none() {
            return Err(Error::invalid_input("This is not accepted as a newline: "));
        }
        let format = matches!(*parameter, "dateformat" | "timestampformat");
        if value == Value::Null && format && function == TableFunction::ReadCsv {
            return Err(Error::invalid_input("Could not parse DATEFORMAT: Empty format string"));
        }
        // A null comment is no comment, the same as an empty one, so it arrives as an empty one.
        if value == Value::Null && *parameter == "comment" && function == TableFunction::ReadCsv {
            let value = Value::Varchar(String::new());
            let at = self.plan.add_value(value.clone());
            let expr = self.plan.add_expression(ConstantExpr::new(at), LogicalType::Varchar);
            return Ok((parameter, value, expr));
        }
        if value == Value::Null {
            return Err(Error::binder(null_parameter(function, parameter)));
        }
        // The JSON readers cast what they are given to the parameter's type themselves, and say
        // so in their own words when it does not cast.
        if function.json().is_some() || *parameter == "filename" {
            return Ok((parameter, value, expr));
        }
        if *parameter == "hive_types" {
            return self.hive_types_argument(parameter, value, expr);
        }
        if *parameter == "columns" {
            // The type names are read here, against the catalog, and the plan keeps them written
            // out as what they came to. See `csv_columns`.
            let catalog = self.catalog;
            let mut read = |text: &str| crate::bind::statement::read_type(catalog, text);
            let (names, types) = csv_columns(&value, &mut read)?;
            let fields =
                names.iter().map(|name| Field::new(name.clone(), LogicalType::Varchar)).collect();
            let written = names.into_iter().zip(types);
            let value = Value::Struct(
                written.map(|(name, ty)| (name, Value::Varchar(ty.to_string()))).collect(),
            );
            let at = self.plan.add_value(value.clone());
            let expr =
                self.plan.add_expression(ConstantExpr::new(at), LogicalType::Struct(fields));
            return Ok((parameter, value, expr));
        }
        if matches!(*parameter, "types" | "dtypes" | "column_types") {
            // The same for the types set over the sniffer's, by name or by position.
            let catalog = self.catalog;
            let mut read = |text: &str| crate::bind::statement::read_type(catalog, text);
            let written = |ty: LogicalType| Value::Varchar(ty.to_string());
            let (value, ty) = match csv_types(parameter, &value, &mut read)? {
                Retype::Named(named) => {
                    let fields = named
                        .iter()
                        .map(|(name, _)| Field::new(name.clone(), LogicalType::Varchar))
                        .collect();
                    let named = named.into_iter().map(|(name, ty)| (name, written(ty)));
                    (Value::Struct(named.collect()), LogicalType::Struct(fields))
                }
                Retype::Positional(types) => (
                    Value::List {
                        element: LogicalType::Varchar,
                        values: types.into_iter().map(written).collect(),
                    },
                    LogicalType::list(LogicalType::Varchar),
                ),
            };
            let at = self.plan.add_value(value.clone());
            let expr = self.plan.add_expression(ConstantExpr::new(at), ty);
            return Ok((parameter, value, expr));
        }
        if *parameter == "auto_type_candidates" {
            // Read here against the catalog the same way, and kept as written, in the order given.
            let catalog = self.catalog;
            let mut read = |text: &str| crate::bind::statement::read_type(catalog, text);
            let types = default_format_inspector().csv_candidates(&value, &mut read)?;
            let value = Value::List {
                element: LogicalType::Varchar,
                values: types.into_iter().map(|ty| Value::Varchar(ty.to_string())).collect(),
            };
            let at = self.plan.add_value(value.clone());
            let ty = LogicalType::list(LogicalType::Varchar);
            let expr = self.plan.add_expression(ConstantExpr::new(at), ty);
            return Ok((parameter, value, expr));
        }
        let given = self.plan.expr_type(expr).clone();
        // `nullstr` takes one string or a list of them, which is the one parameter so far that
        // takes two types, and the parameter table has room for one.
        let listed = *parameter == "nullstr" && given == LogicalType::list(LogicalType::Varchar);
        if *parameter == "nullstr" && given != *wanted && !listed {
            return Err(Error::binder(
                "CSV Reader function option \"nullstr\" requires a string or a list as input",
            ));
        }
        if given == *wanted || listed {
            return Ok((parameter, value, expr));
        }
        // Anything else is cast to the type the parameter wants, so `header=0` is false and
        // `delim=1` is the string `1`, as the pin casts it.
        match brew_functions::common::cast_value(&value, wanted, false) {
            Ok(value) => {
                let at = self.plan.add_value(value.clone());
                let cast = self.plan.add_expression(ConstantExpr::new(at), wanted.clone());
                Ok((parameter, value, cast))
            }
            Err(_) if self.copy_into.is_some() => Err(Error::invalid_input(format!(
                "Copy option \"{parameter}\" expected an argument of type {wanted} - the argument \
                 \"{value}\" of type {given} could not be cast as this type"
            ))),
            Err(error) => {
                Err(Error::invalid_input(format!("Failed to cast value: {}", error.message())))
            }
        }
    }

    /// The `hive_types` struct, checked the way the pin checks it and kept with each type written
    /// out as what it came to, so that [`Binder::hive_types`] reads it back without a doubt about
    /// what a name meant.
    pub(super) fn hive_types_argument(
        &mut self,
        parameter: &'static str,
        value: Value,
        expr: ExprRef,
    ) -> Result<(&'static str, Value, ExprRef)> {
        let given = self.plan.expr_type(expr).clone();
        let (LogicalType::Struct(fields), Value::Struct(values)) = (&given, &value) else {
            return Err(Error::invalid_input(format!(
                "'hive_types' only accepts a STRUCT('name':VARCHAR, ...), but '{given}' was \
                 provided"
            )));
        };
        let mut written = Vec::with_capacity(values.len());
        for (field, (name, child)) in fields.iter().zip(values) {
            let Value::Varchar(text) = child else {
                return Err(Error::invalid_input(format!(
                    "hive_types: \"{name}\" must be a VARCHAR, instead: '{}' was provided",
                    field.ty
                )));
            };
            let ty = crate::bind::statement::read_type(self.catalog, text)?;
            written.push((name.clone(), Value::Varchar(ty.to_string())));
        }
        let fields = written.iter().map(|(name, _)| Field::new(name.clone(), LogicalType::Varchar));
        let ty = LogicalType::Struct(fields.collect());
        let value = Value::Struct(written);
        let at = self.plan.add_value(value.clone());
        let expr = self.plan.add_expression(ConstantExpr::new(at), ty);
        Ok((parameter, value, expr))
    }

    /// What `hive_types` sets each partition key to, from the struct [`Self::hive_types_argument`]
    /// left in the options. Two of them add up, the later one winning a key they both set.
    pub(super) fn hive_types(&self, named: &[(&str, Value)]) -> Result<Vec<(String, LogicalType)>> {
        let mut types: Vec<(String, LogicalType)> = Vec::new();
        for (parameter, value) in named {
            let ("hive_types", Value::Struct(fields)) = (*parameter, value) else { continue };
            for (name, written) in fields {
                let Value::Varchar(text) = written else { continue };
                let ty = crate::bind::statement::read_type(self.catalog, text)?;
                types.retain(|(other, _)| other != name);
                types.push((name.clone(), ty));
            }
        }
        Ok(types)
    }

    /// The columns `filename` and the Hive partitions add to a read of `paths`, for the two readers
    /// that take them, and nothing for the rest.
    ///
    /// The options are rewritten to say what was decided, `filename='<column>'` when there is a
    /// filename column and `hive_partitioning=true` when there are partition columns, and neither
    /// when there is not, because the executor works the values out from those two and the file
    /// names and should not have to guess the layout a second time.
    pub(super) fn file_extras(
        &mut self,
        function: TableFunction,
        paths: &[String],
        written: &mut Vec<(&'static str, Value, ExprRef)>,
    ) -> Result<Extras> {
        if !matches!(function, TableFunction::ReadParquet | TableFunction::ReadCsv) {
            return Ok(Extras::default());
        }
        let named: Vec<(&str, Value)> =
            written.iter().map(|(parameter, value, _)| (*parameter, value.clone())).collect();
        let types = self.hive_types(&named)?;
        let extras = default_format_inspector().extras(&named, paths, &types)?;
        written.retain(|(parameter, _, _)| !matches!(*parameter, "filename" | "hive_partitioning"));
        if let Some(name) = &extras.filename {
            let at = self.plan.add_value(Value::Varchar(name.clone()));
            let expr = self.plan.add_expression(ConstantExpr::new(at), LogicalType::Varchar);
            written.push(("filename", Value::Varchar(name.clone()), expr));
        }
        if !extras.hive.is_empty() {
            let at = self.plan.add_value(Value::Boolean(true));
            let expr = self.plan.add_expression(ConstantExpr::new(at), LogicalType::Boolean);
            written.push(("hive_partitioning", Value::Boolean(true), expr));
        }
        Ok(extras)
    }

    /// Binds a user-registered [`brew_storage::table_function::TableFunction`] into a
    /// [`logical::TableFunction`] leaf node with its bound data attached on [`Plan`].
    pub(super) fn bind_registered_table_function(
        &mut self,
        ast: &Ast,
        function: Arc<dyn brew_storage::table_function::TableFunction>,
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
        for argument in written {
            let expr = self.bind_expr(ast, argument.expr, &empty)?;
            let Some(value) = fold::value_of(&self.plan, expr)? else {
                self.clause = previous;
                return Err(Error::binder(format!(
                    "table function \"{called_name}\" requires constant arguments"
                )));
            };
            if argument.alias == NONE {
                positional.push(value);
            } else {
                named.insert(ast.string(argument.alias).to_ascii_lowercase(), value);
            }
        }
        self.clause = previous;
        let label = if alias == NONE {
            function.name().to_string()
        } else {
            ast.string(alias).to_string()
        };
        let names: Vec<&str> = ast.name(renamed).collect();
        let tf_args = brew_storage::table_function::TableFunctionArgs { positional, named };
        self.bind_data_source_scan(function, called_name, &tf_args, &label, &names)
    }

    pub(super) fn bind_data_source_scan(
        &mut self,
        function: Arc<dyn brew_storage::table_function::TableFunction>,
        called_name: &str,
        args: &brew_storage::table_function::TableFunctionArgs,
        label: &str,
        names: &[&str],
    ) -> Result<(NodeRef, Scope)> {
        let context = brew_storage::table_function::TableFunctionBindContext::new(self.session);
        let bind_data = function.bind_with_context(args, context)?;
        let fields = bind_data.schema().to_vec();
        let index = self.fresh_index();
        if let Some(stats) = bind_data.statistics() {
            if let Some(rows) = stats.row_count().filter(Stat::is_known) {
                self.plan.measure(index, rows);
            }
            if let Some(zones) = stats.zones() {
                self.plan.set_zones(index, zones);
            }
        }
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
        let columns = self.plan.add_fields(&fields);
        let function_name = self.plan.intern(&called_name.to_ascii_lowercase());
        let empty_exprs = self.plan.add_expr_list(&[]);
        let empty_names = self.plan.add_name_list(&[]);
        self.plan.bind_table_function(index, function, bind_data);
        let node = self.plan.add_node(logical::TableFunction {
            index,
            function: function_name,
            args: empty_exprs,
            options: empty_names,
            settings: empty_exprs,
            columns,
            ordinality: false,
        });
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
                && let Some(custom) = self.table_functions.get(&func_name)
            {
                let label = if alias == NONE {
                    path.to_string()
                } else {
                    ast.string(alias).to_string()
                };
                let names: Vec<&str> = ast.name(columns).collect();
                let tf_args = brew_storage::table_function::TableFunctionArgs {
                    positional: pos_args,
                    named: std::collections::BTreeMap::new(),
                };
                return self.bind_data_source_scan(custom, &func_name, &tf_args, &label, &names);
            }
        }
        let extension = path.rsplit_once('.').map(|(_, after)| after).unwrap_or_default();
        let Some(function) = Self::reader_for(extension) else {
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
        // The pattern is expanded before it is known to match anything, so a name that ends in .csv
        // and is not there gives the reader's own message rather than the catalog's. That is
        // DuckDB's order and it is the helpful one: somebody who wrote a file name wants to hear
        // about the file.
        let paths = files(path)?;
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
        let mut written = Vec::new();
        let extras = self.file_extras(function, &paths, &mut written)?;
        let mut mirrorable = None;
        if function == TableFunction::ReadParquet
            && extras.is_empty()
            && let Some((canonical, stamp)) = mirror_target(&paths)
        {
            if let Some(name) = self.catalog.mirror(&canonical, false, stamp) {
                let name = name.clone();
                return self.bind_catalog_table(ast, &name, label, columns);
            }
            mirrorable = Some(canonical);
        }
        let mut read = match function {
            TableFunction::ReadParquet => {
                let footers = self.footers(&paths, mirrorable.as_deref())?;
                if let Some(canonical) = mirrorable.as_deref() {
                    self.want_mirror(canonical, false, &footers.rows);
                }
                Read {
                    fields: footers.fields,
                    rows: footers.rows,
                    distincts: footers.distincts,
                    zones: footers.zones,
                }
            }
            TableFunction::ReadJson => {
                Read::uncounted(self.json_fields(function, &paths, &mut written)?)
            }
            _ => Read::uncounted(self.csv_fields(&paths, &Given::default(), &mut written)?),
        };
        let taken = default_format_inspector().add_extras(&mut read.fields, &extras)?;
        if !taken.is_empty() {
            read.zones = None;
            read.distincts.retain(|(name, _)| !taken.contains(name));
        }
        let arguments: Vec<ExprRef> = paths.iter().map(|path| self.path_constant(path)).collect();
        let names: Vec<&str> = ast.name(columns).collect();
        self.table_function_source(function, &arguments, &written, read, &label, &names)
    }

    /// What the footers of `paths` say, from the outline alone where this bind is outlined and the
    /// read could go through a mirror.
    ///
    /// An outline that does not state a row count is read again in full, because a read that asks
    /// for no mirror would leave the plan outlined with nothing telling the caller to bind again.
    pub(super) fn footers(&self, paths: &[String], mirrorable: Option<&str>) -> Result<Footers> {
        let inspector = default_format_inspector();
        if let Some(path) = mirrorable.filter(|_| self.outlined) {
            let outline = inspector.parquet_outline(path)?;
            if outline.rows.value().is_some() {
                return Ok(outline);
            }
        }
        inspector.parquet_footers(paths)
    }

    /// Says the Parquet file at `path` could have been read through a native mirror, when its
    /// footer says how many rows it holds, which is what the database decides whether one would
    /// repay itself by.
    pub(super) fn want_mirror(&mut self, path: &str, binary_as_string: bool, rows: &Stat<u64>) {
        if let Some(&rows) = rows.value() {
            self.plan.want_mirror(path, binary_as_string, rows);
        }
    }

    /// The arguments of `parquet_bloom_probe` the way the executor takes them, the column name and
    /// the value first and then one constant per file the pattern matches.
    ///
    /// Both are needed here as values, and a null in either is the pin's error before it looks
    /// for a file, as is a null pattern, which it names the way it names its whole family.
    pub(super) fn bloom_probe_arguments(&mut self, cast: &[ExprRef]) -> Result<Vec<ExprRef>> {
        let [path, column, probe] = cast[..] else {
            return Err(Error::internal("parquet_bloom_probe bound without its three arguments"));
        };
        let mut values = Vec::new();
        for expr in [column, probe] {
            let Some(value) = fold::value_of(&self.plan, expr)? else {
                return Err(Error::not_implemented(
                    "a parquet_bloom_probe argument that is not a constant",
                ));
            };
            if value.is_null() {
                return Err(Error::invalid_input(
                    "Can't have NULL parameters for parquet_bloom_probe",
                ));
            }
            let ty = self.plan.expr_type(expr).clone();
            let value = self.plan.add_value(value);
            values.push(self.plan.add_expression(ConstantExpr::new(value), ty));
        }
        for path in self.footer_paths(path)? {
            values.push(self.path_constant(&path));
        }
        Ok(values)
    }

    /// One file name, as a constant expression in the plan.
    pub(super) fn path_constant(&mut self, path: &str) -> ExprRef {
        let value = self.plan.add_value(Value::Varchar(path.to_string()));
        self.plan.add_expression(ConstantExpr::new(value), LogicalType::Varchar)
    }

    /// The table function a file with this extension is read by, and `None` for one nothing reads.
    ///
    /// Both spellings of a tab separated file go to the CSV reader, which is not a shortcut: the
    /// extension picks the reader and the reader sniffs the punctuation, so a `.tsv` file that holds
    /// commas is read as commas. That was measured rather than assumed. The comparison ignores case
    /// because `UP.CSV` reads in duckdb v1.4.1.
    pub(super) fn reader_for(extension: &str) -> Option<TableFunction> {
        if extension.eq_ignore_ascii_case("parquet") {
            return Some(TableFunction::ReadParquet);
        }
        if extension.eq_ignore_ascii_case("csv") || extension.eq_ignore_ascii_case("tsv") {
            return Some(TableFunction::ReadCsv);
        }
        if ["json", "jsonl", "ndjson"].iter().any(|json| extension.eq_ignore_ascii_case(json)) {
            return Some(TableFunction::ReadJson);
        }
        None
    }

    /// The node and the scope of a table function call whose arguments and columns are settled.
    ///
    /// The half a written out call shares with a replacement scan, which is everything after the
    /// question of what the file is called has been answered one way or the other.
    ///
    /// `read` is what the caller found out about the files, which comes in here rather than being
    /// read here because this function has the names and not the files: a replacement scan has
    /// already expanded its pattern and a written out call has already cast its argument, and
    /// neither of them wants to do it twice.
    pub(super) fn table_function_source(
        &mut self,
        function: TableFunction,
        args: &[ExprRef],
        written: &[(&'static str, Value, ExprRef)],
        read: Read,
        label: &str,
        names: &[&str],
    ) -> Result<(NodeRef, Scope)> {
        let Read { fields, rows, distincts, zones } = read;
        let index = self.fresh_index();
        // Against the table index rather than against the node, because a pass is free to move the
        // node and none of them can move an index: an index is what a column reference names and
        // rewriting one would mean rewriting every expression above it. Nothing is recorded for a
        // function nobody measured, since an absent entry already reads back as unknown.
        if rows.is_known() {
            self.plan.measure(index, rows);
        }
        for (column, distinct) in distincts {
            self.plan.measure_distinct(index, &column, distinct);
        }
        if let Some(zones) = zones {
            self.plan.set_zones(index, zones);
        }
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
        let function = self.plan.intern(function.name());
        let args = self.plan.add_expr_list(args);
        let named: Vec<u32> =
            written.iter().map(|(parameter, _, _)| self.plan.intern(parameter)).collect();
        let settings: Vec<ExprRef> = written.iter().map(|(_, _, expr)| *expr).collect();
        let options = self.plan.add_name_list(&named);
        let settings = self.plan.add_expr_list(&settings);
        let columns = self.plan.add_fields(&fields);
        let node = self.add_node(logical::TableFunction {
            index,
            function,
            args,
            options,
            settings,
            columns,
            ordinality: false,
        });
        Ok((node, scope))
    }

    /// Every file a table function's file argument names, in the order they were written.
    ///
    /// Each pattern has to find at least one file of its own, which is DuckDB's rule and is why
    /// this expands one at a time rather than gathering everything and looking at the total. A
    /// list keeps its written order and its duplicates, so a file named twice is read twice, which
    /// was measured: the sort and the dedup belong to one pattern rather than to the list.
    pub(super) fn file_paths(&self, expr: ExprRef, name: &str) -> Result<Vec<String>> {
        let mut paths = Vec::new();
        for pattern in self.file_patterns(expr, name)? {
            paths.extend(files(&pattern)?);
        }
        Ok(paths)
    }

    /// The files a function that prints a Parquet footer names, with the pin's errors, which call
    /// the reader `"ParquetMetadata"` for every one of them and quote it where the others do not.
    pub(super) fn footer_paths(&self, expr: ExprRef) -> Result<Vec<String>> {
        match fold::value_of(&self.plan, expr)? {
            Some(Value::Null) => {
                return Err(Error::parser(
                    "\"ParquetMetadata\" cannot take NULL list as parameter",
                ));
            }
            Some(Value::List { values, .. }) if values.iter().any(Value::is_null) => {
                return Err(Error::parser(
                    "\"ParquetMetadata\" reader cannot take NULL input as parameter",
                ));
            }
            _ => {}
        }
        self.file_paths(expr, "ParquetMetadata")
    }

    /// The files a JSON read with `allow_empty` names, where a pattern that matches nothing adds
    /// nothing rather than failing, so the call can come to no files at all.
    pub(super) fn paths_or_none(&self, expr: ExprRef, name: &str) -> Result<Vec<String>> {
        let mut paths = Vec::new();
        for pattern in self.file_patterns(expr, name)? {
            paths.extend(content_files(&pattern)?);
        }
        Ok(paths)
    }

    /// The one file `read_single_json_file` reads, taken as it is written. Nothing is expanded, so
    /// a glob is the name of a file that is not there, which is how the pin answers it.
    pub(super) fn single_path(&self, expr: ExprRef, name: &str) -> Result<Vec<String>> {
        let path = self.file_patterns(expr, name)?.into_iter().next().unwrap_or_default();
        if !std::path::Path::new(&path).is_file() {
            return Err(Error::io(format!(
                "Cannot open file \"{path}\": No such file or directory"
            )));
        }
        Ok(vec![path])
    }

    /// The patterns a table function argument names, which have to be constants.
    ///
    /// A table function that reads a file is resolved by opening the file, and that happens here
    /// rather than when the query runs, because the rest of the statement cannot bind until the
    /// column names are known. So the path has to be something this binder can work out without
    /// running anything, and a literal is that. DuckDB folds a constant expression first, so
    /// `read_parquet('a' || '.parquet')` works there, and folding is M1 work that this will pick up
    /// for free once the optimizer runs before the plan is finished rather than after.
    ///
    /// One string is one pattern and a list is one pattern an item, which is DuckDB's pair of
    /// overloads. A null is a different sentence in each of them, both of them measured.
    ///
    /// The argument is folded rather than required to be a literal. A list is a call to `list_value`
    /// as of the work on #467, so requiring a literal here would have turned every `read_parquet`
    /// over a list into the message about a name that is not a constant, and the sentence this
    /// comment used to carry about folding being picked up for free was the plan for exactly that.
    /// What it buys beyond keeping the list working is `read_parquet('a' || '.parquet')`, which the
    /// pin answers and which used to be refused here.
    pub(super) fn file_patterns(&self, expr: ExprRef, name: &str) -> Result<Vec<String>> {
        let Some(value) = fold::value_of(&self.plan, expr)? else {
            return Err(Error::not_implemented(
                "a table function file name that is not a constant",
            ));
        };
        match value {
            Value::Varchar(path) => Ok(vec![path]),
            // DuckDB's own wording, which says list because its other overload takes one.
            Value::Null => Err(Error::parser(format!("{name} cannot take NULL list as parameter"))),
            // An empty list reaches the reader rather than failing to bind, because `[]` carries an
            // element type of the untyped null and a null promotes to VARCHAR, so the call resolves.
            // The pin says this, and it says it as an IO error rather than as a binder one, since
            // the list was a fine list and the objection is that there is no file in it.
            Value::List { values, .. } if values.is_empty() => {
                Err(Error::io(format!("\"{name}\" needs at least one file to read")))
            }
            Value::List { values, .. } => values
                .iter()
                .map(|value| match value {
                    Value::Varchar(path) => Ok(path.clone()),
                    _ => Err(Error::parser(format!(
                        "{name} reader cannot take NULL input as parameter"
                    ))),
                })
                .collect(),
            other => {
                Err(Error::internal(format!("a file name bound as VARCHAR arrived as {other}")))
            }
        }
    }

    /// The files a `read_text` or a `read_blob` reads, each pattern expanded in the order the list
    /// gives them, so a file named twice is read twice.
    ///
    /// Nothing to read is no rows rather than an error, whether the path is missing, the pattern
    /// matches nothing or the list is empty, which are the pin's answers. A null and a list that is
    /// not of strings are turned away in the pin's words.
    pub(super) fn content_paths(&self, expr: ExprRef, name: &str) -> Result<Vec<String>> {
        let Some(value) = fold::value_of(&self.plan, expr)? else {
            return Err(Error::not_implemented(
                "a table function file name that is not a constant",
            ));
        };
        let patterns = match value {
            Value::Varchar(path) => vec![path],
            Value::Null => {
                return Err(Error::parser(format!(
                    "\"{name}\" cannot take NULL list as parameter"
                )));
            }
            Value::List { values, .. } => values
                .into_iter()
                .map(|value| match value {
                    Value::Varchar(path) => Ok(path),
                    Value::Null => Err(Error::parser(format!(
                        "\"{name}\" reader cannot take NULL input as parameter"
                    ))),
                    _ => Err(Error::parser(format!(
                        "\"{name}\" reader can only take a list of strings, structs or variants \
                         as a parameter"
                    ))),
                })
                .collect::<Result<_>>()?,
            other => {
                return Err(Error::internal(format!(
                    "a file name bound as VARCHAR arrived as {other}"
                )));
            }
        };
        let mut paths = Vec::new();
        for pattern in patterns {
            paths.extend(content_files(&pattern)?);
        }
        Ok(paths)
    }

}
