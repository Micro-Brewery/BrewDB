//! The reader for the textual form.
//!
//! Recursive descent over lines for the tree and over characters for the expressions. It is a
//! hand-written parser rather than a generated one because the grammar is fixed by the printer in
//! `print.rs`, the two are edited together, and the useful property is that every construct the
//! printer emits has exactly one place here that reads it back.
//!
//! Two things make this a small parser rather than a large one. Expressions are fully bracketed,
//! so there is no precedence and no lookahead beyond one token. And every expression is followed
//! by its type, so a constant is read with its type already in hand: `5` is an `INTEGER` or a
//! `DATE` or the unscaled part of a `DECIMAL(6,2)` depending on what comes after it, and none of
//! that has to be guessed from the digits.

use crate as logical;
use std::ops::Range;

use brew_common::{Error, Field, LogicalType, Result, Value};

use crate::plan::tree::Plan;
use crate::plan::types::{
    Bound, BuildSide, JoinKind, SetOpKind, Share, WindowBound, WindowExclude, WindowFrame,
    WindowUnit,
};
use crate::plan::{ExprRef, NodeRef, Slice};
use brew_expr::{
    AggregateExpr, Arm, CaseExpr, CastExpr, ColumnBinding, ColumnExpr, CompareExpr, CompareOp,
    ConjunctionExpr, ConjunctionOp, ConstantExpr, Expression, FunctionExpr, LambdaExpr,
    LambdaParamExpr, SortKey, WindowExpr,
};

impl Plan {
    /// Restore the file scans of a printed plan using one database's registry snapshot.
    /// Arguments in the dump have already been expanded and must not be globbed again.
    ///
    /// # Errors
    /// Rejects malformed plans, missing implementations and incompatible projected fields.
    pub fn parse_with_table_functions(
        text: &str,
        functions: &brew_functions::table::TableFunctionView,
        zone: brew_common::SessionTimeZone,
    ) -> Result<Self> {
        let mut plan = Self::parse_using(text, functions)?;
        let mut fetches = Vec::new();
        for at in 0..plan.node_count() {
            let node = plan.node(at as NodeRef);
            if let Some(fetch) = node.downcast_ref::<logical::Fetch>() {
                fetches.push((fetch.index, fetch.input));
            }
            let Some(call) = node.function_scan().copied() else { continue };
            let name = plan.string(call.function);
            match call.execution {
                Some(brew_functions::table::TableExecution::Storage { .. }) => {}
                Some(_) => continue,
                None => return Err(Error::binder(format!("missing reader {name}"))),
            }
            let reader = functions
                .get(name)
                .ok_or_else(|| Error::binder(format!("missing reader {name}")))?;
            let constant = |expr| {
                let value = plan
                    .expr_as::<ConstantExpr>(expr)
                    .ok_or_else(|| Error::parser("file plan requires constant arguments"))?;
                Ok::<_, Error>(plan.value(value.value).clone())
            };
            let args = plan
                .expr_list(call.args)
                .iter()
                .copied()
                .map(constant)
                .collect::<Result<Vec<_>>>()?;
            let settings = plan
                .name_list(call.options)
                .iter()
                .zip(plan.expr_list(call.settings))
                .map(|(&name, &expr)| Ok((plan.string(name), constant(expr)?)))
                .collect::<Result<Vec<_>>>()?;
            let fields = plan.field_list(call.columns);
            let storage = reader.restore_read(&args, fields, &settings, zone)?;
            let columns = if fields == storage.schema() {
                (0..fields.len()).collect()
            } else {
                fields
                    .iter()
                    .map(|f| {
                        storage
                            .schema()
                            .iter()
                            .position(|s| s.name == f.name && s.ty == f.ty)
                            .ok_or_else(|| {
                                Error::binder(format!("missing column {} in {name}", f.name))
                            })
                    })
                    .collect::<Result<_>>()?
            };
            plan.bind_scan(call.index, functions.id(name), storage);
            if let Some(scan) = plan.bound_scan_mut(call.index) {
                scan.request.columns = columns;
                scan.request.count_only = scan.request.columns.is_empty();
            }
        }
        for (index, mut at) in fetches {
            loop {
                let node = plan.node(at);
                if let Some(source) = node.function_scan() {
                    plan.copy_scan_binding(source.index, index);
                    break;
                }
                at = node.input(0).ok_or_else(|| Error::parser("missing file scan below Fetch"))?;
            }
        }

        Ok(plan)
    }

    /// Reads a plan back from its textual form.
    ///
    /// Printing the result produces the text that was read, which is a test in
    /// `tests/roundtrip.rs` rather than a claim here. The plan is validated before it is returned,
    /// so a text that parses is a text that names a plan somebody could have built.
    ///
    /// # Errors
    ///
    /// With the line number and the column, because the thing a person wants from a dump that will
    /// not read back is which character of which operator.
    pub fn parse(text: &str) -> Result<Self> {
        Self::parse_using(text, &brew_functions::builtin_table_function_view())
    }

    pub(crate) fn parse_using(
        text: &str,
        functions: &brew_functions::table::TableFunctionView,
    ) -> Result<Self> {
        let lines = split_lines(text)?;
        if lines.is_empty() {
            return Err(Error::parser("a plan has at least one operator".to_string()));
        }
        let mut reader = Reader { functions, lines, at: 0, plan: Self::without_nodes() };
        let root = reader.node(0)?;
        if let Some(line) = reader.lines.get(reader.at) {
            return Err(Error::parser(format!(
                "line {}: \"{}\" is past the end of the plan",
                line.number, line.text
            )));
        }
        let mut plan = reader.plan;
        plan.set_root(root);
        plan.validate()?;
        Ok(plan)
    }
}

/// One operator line, with its blank lines and its indentation already dealt with.
#[derive(Debug)]
struct Line<'a> {
    /// How many levels in, which is half the leading spaces.
    depth: usize,
    /// The line with the indentation removed.
    text: &'a str,
    /// The line number in the original text, one based, for error messages.
    number: usize,
}

fn split_lines(text: &str) -> Result<Vec<Line<'_>>> {
    let mut lines = Vec::new();
    for (index, raw) in text.lines().enumerate() {
        let number = index + 1;
        if raw.trim().is_empty() {
            continue;
        }
        if raw.contains('\t') {
            return Err(Error::parser(format!("line {number}: indented with a tab")));
        }
        let spaces = raw.len() - raw.trim_start_matches(' ').len();
        if spaces % 2 != 0 {
            return Err(Error::parser(format!(
                "line {number}: indented {spaces} spaces, which is not a whole number of levels"
            )));
        }
        lines.push(Line { depth: spaces / 2, text: raw[spaces..].trim_end(), number });
    }
    Ok(lines)
}

struct Reader<'a> {
    functions: &'a brew_functions::table::TableFunctionView,
    lines: Vec<Line<'a>>,
    at: usize,
    plan: Plan,
}

impl Reader<'_> {
    /// Reads the operator at `depth` and everything under it.
    ///
    /// Children are read before the node is built, which is not a stylistic choice: the arena's
    /// backwards-reference rule says a child index is smaller than its parent's, and building the
    /// parent first would break it on every plan with more than one operator.
    fn node(&mut self, depth: usize) -> Result<NodeRef> {
        let Some(line) = self.lines.get(self.at) else {
            return Err(Error::parser(format!("expected an operator {depth} levels in")));
        };
        if line.depth != depth {
            return Err(Error::parser(format!(
                "line {}: \"{}\" is {} levels in and {depth} was expected",
                line.number, line.text, line.depth
            )));
        }
        let number = line.number;
        let text = line.text;
        self.at += 1;

        let (keyword, arguments) = match text.find(' ') {
            Some(space) => (&text[..space], &text[space..]),
            None => (text, ""),
        };
        let mut cursor = Cursor::new(arguments);
        let built = self
            .arguments(keyword, &mut cursor)
            .map_err(|error| Error::parser(format!("line {number}: {}", error.message())))?;
        if !cursor.done() {
            return Err(Error::parser(format!(
                "line {number}: \"{}\" is left over after the {keyword}",
                cursor.rest()
            )));
        }

        let left = if built.arity > 0 { Some(self.node(depth + 1)?) } else { None };
        let right = if built.arity > 1 { Some(self.node(depth + 1)?) } else { None };
        Ok(self.plan.add_node((built.assemble)(left.unwrap_or(0), right.unwrap_or(0))))
    }

    /// Reads one operator's arguments, returning how many inputs it takes and how to build it once
    /// they have been read.
    fn arguments(&mut self, keyword: &str, c: &mut Cursor<'_>) -> Result<Built> {
        let plan = &mut self.plan;
        match keyword {
            "Dummy" => {
                Ok(Built::leaf(Box::new(logical::Dummy) as Box<dyn crate::plan::LogicalOperator>))
            }
            "Explain" => {
                let index = read_table_index(c)?;
                let mut analyze = false;
                let mut statistics = false;
                let mut codegen = false;
                let mut postgres = None;
                loop {
                    if c.eat_word("analyze") {
                        analyze = true;
                    } else if c.eat_word("statistics") {
                        statistics = true;
                    } else if c.eat_word("codegen") {
                        codegen = true;
                    } else if c.eat_word("pg") {
                        let pg = read_pg_explain_options(c)?;
                        analyze = analyze || pg.analyze;
                        postgres = Some(pg);
                    } else {
                        break;
                    }
                }
                Ok(Built::unary(move |input| {
                    Box::new(logical::Explain {
                        input,
                        index,
                        analyze,
                        statistics,
                        codegen,
                        postgres,
                    }) as Box<dyn crate::plan::LogicalOperator>
                }))
            }
            "CrossProduct" => Ok(Built {
                arity: 2,
                assemble: Box::new(|left, right| {
                    Box::new(logical::CrossProduct { left, right })
                        as Box<dyn crate::plan::LogicalOperator>
                }),
            }),
            "TableScan" | "Get" => {
                let catalog = read_name(plan, c)?;
                c.expect(".")?;
                let schema = read_name(plan, c)?;
                c.expect(".")?;
                let table = read_name(plan, c)?;
                c.expect_word("AS")?;
                let alias = read_name(plan, c)?;
                let index = read_table_index(c)?;
                let columns = read_schema(plan, c)?;
                Ok(Built::leaf(Box::new(logical::TableScan::Catalog(logical::CatalogScan {
                    catalog,
                    schema,
                    table,
                    alias,
                    index,
                    columns,
                })) as Box<dyn crate::plan::LogicalOperator>))
            }
            "Values" => {
                let index = read_table_index(c)?;
                let columns = read_schema(plan, c)?;
                c.expect_word("rows")?;
                c.expect("=")?;
                c.expect("[")?;
                let mut rows = Vec::new();
                if !c.eat_space_then("]") {
                    loop {
                        rows.push(read_expr_list(plan, c)?);
                        if !c.eat_space_then(",") {
                            break;
                        }
                    }
                    c.expect("]")?;
                }
                let rows = plan.add_rows(&rows);
                Ok(Built::leaf(Box::new(logical::Values { index, columns, rows })
                    as Box<dyn crate::plan::LogicalOperator>))
            }
            "TableFunction" => {
                let function = read_name(plan, c)?;
                c.expect_word("args")?;
                c.expect("=")?;
                let args = read_expr_list(plan, c)?;
                let (options, settings) = read_options(plan, c)?;
                let index = read_table_index(c)?;
                let columns = read_schema(plan, c)?;
                let ordinality = c.eat_word("ordinality");
                let selected = self.functions.resolve(plan.string(function));
                let declaration = selected.as_ref().and_then(|r| r.descriptor().declaration());
                if let Some(selected) = selected
                    && let Some(sql) = declaration
                    && matches!(sql.execution, brew_functions::table::TableExecution::System(_))
                {
                    plan.system_functions.insert(index, selected);
                    if sql.capture_catalog {
                        plan.table_function_catalog = Some(self.functions.clone());
                    }
                }
                Ok(Built::leaf(Box::new(logical::TableScan::Function(logical::TableFunction {
                    index,
                    function,
                    execution: declaration.map(|sql| sql.execution),
                    args,
                    options,
                    settings,
                    columns,
                    ordinality,
                })) as Box<dyn crate::plan::LogicalOperator>))
            }
            "LateralFunction" => {
                let function = read_name(plan, c)?;
                let execution = self
                    .functions
                    .resolve(plan.string(function))
                    .and_then(|r| r.descriptor().declaration())
                    .map(|sql| sql.execution);
                c.expect_word("args")?;
                c.expect("=")?;
                let args = read_expr_list(plan, c)?;
                let (options, settings) = read_options(plan, c)?;
                let index = read_table_index(c)?;
                let columns = read_schema(plan, c)?;
                let ordinality = c.eat_word("ordinality");
                Ok(Built::unary(move |input| {
                    Box::new(logical::LateralFunction {
                        input,
                        index,
                        function,
                        execution,
                        args,
                        options,
                        settings,
                        columns,
                        ordinality,
                    }) as Box<dyn crate::plan::LogicalOperator>
                }))
            }
            "Fetch" => {
                c.expect_word("args")?;
                c.expect("=")?;
                let args = read_expr_list(plan, c)?;
                c.expect_word("row")?;
                c.expect("=")?;
                let row = read_expr(plan, c)?;
                let index = read_table_index(c)?;
                let columns = read_schema(plan, c)?;
                Ok(Built::unary(move |input| {
                    Box::new(logical::Fetch { input, index, args, columns, row })
                        as Box<dyn crate::plan::LogicalOperator>
                }))
            }
            "TableFetch" => {
                let catalog = read_name(plan, c)?;
                c.expect(".")?;
                let schema = read_name(plan, c)?;
                c.expect(".")?;
                let table = read_name(plan, c)?;
                c.expect_word("row")?;
                c.expect("=")?;
                let row = read_expr(plan, c)?;
                let keep_input = c.eat_word("keep_input");
                let index = read_table_index(c)?;
                let columns = read_schema(plan, c)?;
                Ok(Built::unary(move |input| {
                    Box::new(logical::TableFetch {
                        input,
                        index,
                        catalog,
                        schema,
                        table,
                        columns,
                        row,
                        keep_input,
                    }) as Box<dyn crate::plan::LogicalOperator>
                }))
            }
            "Filter" => {
                let predicate = read_expr(plan, c)?;
                Ok(Built::unary(move |input| {
                    Box::new(logical::Filter { input, predicate })
                        as Box<dyn crate::plan::LogicalOperator>
                }))
            }
            "Project" => {
                let index = read_table_index(c)?;
                let mut exprs = Vec::new();
                let mut names = Vec::new();
                c.expect("[")?;
                if !c.eat_space_then("]") {
                    loop {
                        exprs.push(read_expr(plan, c)?);
                        c.expect_word("AS")?;
                        names.push(read_name(plan, c)?);
                        if !c.eat_space_then(",") {
                            break;
                        }
                    }
                    c.expect("]")?;
                }
                let exprs = plan.add_expr_list(&exprs);
                let names = plan.add_name_list(&names);
                Ok(Built::unary(move |input| {
                    Box::new(logical::Project { input, index, exprs, names })
                        as Box<dyn crate::plan::LogicalOperator>
                }))
            }
            "GroupingSets" => {
                let index = read_table_index(c)?;
                c.expect_word("groups")?;
                c.expect("=")?;
                let groups = read_expr_list(plan, c)?;
                c.expect_word("sets")?;
                c.expect("=")?;
                let sets = read_grouping_sets(c)?;
                c.expect_word("aggregates")?;
                c.expect("=")?;
                let aggregates = read_aggregate_list(plan, c)?;
                Ok(Built::unary(move |input| {
                    Box::new(logical::GroupingSets { input, index, groups, sets, aggregates })
                        as Box<dyn crate::plan::LogicalOperator>
                }))
            }
            "Aggregate" => {
                let index = read_table_index(c)?;
                c.expect_word("groups")?;
                c.expect("=")?;
                let groups = read_expr_list(plan, c)?;
                c.expect_word("aggregates")?;
                c.expect("=")?;
                let aggregates = read_aggregate_list(plan, c)?;
                Ok(Built::unary(move |input| {
                    Box::new(logical::Aggregate { input, index, groups, aggregates })
                        as Box<dyn crate::plan::LogicalOperator>
                }))
            }
            "Window" => {
                let index = read_table_index(c)?;
                c.expect_word("partition")?;
                c.expect("=")?;
                let partition = read_expr_list(plan, c)?;
                c.expect_word("order")?;
                c.expect("=")?;
                let order = read_sort_keys(plan, c)?;
                c.expect_word("frame")?;
                c.expect("=")?;
                let frame = read_window_frame(plan, c)?;
                c.expect_word("expressions")?;
                c.expect("=")?;
                let expressions = read_window_list(plan, c)?;
                Ok(Built::unary(move |input| {
                    Box::new(logical::Window { input, index, partition, order, frame, expressions })
                        as Box<dyn crate::plan::LogicalOperator>
                }))
            }
            "Sort" => {
                let keys = read_sort_keys(plan, c)?;
                Ok(Built::unary(move |input| {
                    Box::new(logical::Sort { input, keys }) as Box<dyn crate::plan::LogicalOperator>
                }))
            }
            "Limit" => {
                let count = read_bound(plan, c)?;
                c.expect_word("offset")?;
                let offset = read_bound(plan, c)?;
                Ok(Built::unary(move |input| {
                    Box::new(logical::Limit { input, count, offset })
                        as Box<dyn crate::plan::LogicalOperator>
                }))
            }
            "LimitTies" => {
                let keys = read_sort_keys(plan, c)?;
                c.expect_word("count")?;
                let count = read_bound(plan, c)?;
                c.expect_word("offset")?;
                let offset = read_bound(plan, c)?;
                Ok(Built::unary(move |input| {
                    Box::new(logical::LimitTies { input, keys, count, offset })
                        as Box<dyn crate::plan::LogicalOperator>
                }))
            }
            "LimitPercent" => {
                let percent = read_share(plan, c)?;
                c.expect_word("offset")?;
                let offset = read_bound(plan, c)?;
                Ok(Built::unary(move |input| {
                    Box::new(logical::LimitPercent { input, percent, offset })
                        as Box<dyn crate::plan::LogicalOperator>
                }))
            }
            "TopN" => {
                let count = read_count(c)?;
                c.expect_word("offset")?;
                let offset = read_count(c)?;
                let keys = read_sort_keys(plan, c)?;
                Ok(Built::unary(move |input| {
                    Box::new(logical::TopN { input, keys, count, offset })
                        as Box<dyn crate::plan::LogicalOperator>
                }))
            }
            "Distinct" => {
                c.expect_word("on")?;
                c.expect("=")?;
                let on = read_expr_list(plan, c)?;
                Ok(Built::unary(move |input| {
                    Box::new(logical::Distinct { input, on })
                        as Box<dyn crate::plan::LogicalOperator>
                }))
            }
            // The child first and the parent second, which is the order the printer writes the
            // inputs in and the order `children` hands them back. There is no build side to read
            // because there is no build.
            "LinkJoin" => {
                let kind = read_keyword(c, &JoinKind::ALL, JoinKind::keyword, "a join kind")?;
                c.expect_word("on")?;
                c.expect("=")?;
                let conditions = read_expr_list(plan, c)?;
                let keyed = c.eat_word("key");
                if !keyed {
                    c.expect_word("rid")?;
                }
                c.expect("=")?;
                let rid = read_expr(plan, c)?;
                Ok(Built {
                    arity: 2,
                    assemble: Box::new(move |child, parent| {
                        Box::new(logical::LinkJoin { child, parent, kind, conditions, rid, keyed })
                            as Box<dyn crate::plan::LogicalOperator>
                    }),
                })
            }
            "Join" | "DependentJoin" => {
                let kind = read_keyword(c, &JoinKind::ALL, JoinKind::keyword, "a join kind")?;
                c.expect_word("on")?;
                c.expect("=")?;
                let conditions = read_expr_list(plan, c)?;
                let dependent = keyword == "DependentJoin";
                // Absent means the side the binder emits, which is what the printer leaves out.
                let build = if c.eat_word("build") {
                    c.expect("=")?;
                    read_keyword(c, &BuildSide::ALL, BuildSide::keyword, "a build side")?
                } else {
                    BuildSide::default()
                };
                Ok(Built {
                    arity: 2,
                    assemble: Box::new(move |left, right| {
                        if dependent {
                            Box::new(logical::DependentJoin { left, right, kind, conditions })
                                as Box<dyn crate::plan::LogicalOperator>
                        } else {
                            Box::new(logical::Join { left, right, kind, conditions, build })
                                as Box<dyn crate::plan::LogicalOperator>
                        }
                    }),
                })
            }
            "MaterializedCte" => {
                let name = read_name(plan, c)?;
                let cte = read_cte_index(c)?;
                let columns = read_schema(plan, c)?;
                Ok(Built {
                    arity: 2,
                    assemble: Box::new(move |definition, body| {
                        Box::new(logical::MaterializedCte { definition, body, name, cte, columns })
                            as Box<dyn crate::plan::LogicalOperator>
                    }),
                })
            }
            "CteScan" => {
                let name = read_name(plan, c)?;
                let cte = read_cte_index(c)?;
                let index = read_table_index(c)?;
                let columns = read_schema(plan, c)?;
                Ok(Built::leaf(Box::new(logical::CteScan { index, cte, name, columns })
                    as Box<dyn crate::plan::LogicalOperator>))
            }
            "RecursiveCte" => {
                let name = read_name(plan, c)?;
                let cte = read_cte_index(c)?;
                let recurring = read_cte_index(c)?;
                let all = if c.eat_word("ALL") {
                    true
                } else if c.eat_word("DISTINCT") {
                    false
                } else {
                    return Err(c.error("expected ALL or DISTINCT"));
                };
                let mut positions = Vec::new();
                if c.eat_word("KEY") {
                    c.expect("(")?;
                    loop {
                        positions.push(read_number(c)?);
                        if !c.eat_space_then(",") {
                            break;
                        }
                    }
                    c.expect(")")?;
                }
                let key = plan.add_positions(&positions);
                let mut calls = Vec::new();
                let mut into = Vec::new();
                if c.eat_word("FOLD") {
                    c.expect("(")?;
                    loop {
                        into.push(read_number(c)?);
                        let name = read_identifier(c)?;
                        into.push(read_number(c)?);
                        calls.push(Field::new(name, read_type(c)?));
                        if !c.eat_space_then(",") {
                            break;
                        }
                    }
                    c.expect(")")?;
                }
                let aggregates = plan.add_fields(&calls);
                let folds = plan.add_positions(&into);
                let wanted = if c.eat_word("WANTED") { Some(read_count(c)?) } else { None };
                let index = read_table_index(c)?;
                let columns = read_schema(plan, c)?;
                Ok(Built {
                    arity: 2,
                    assemble: Box::new(move |anchor, recursive| {
                        Box::new(logical::RecursiveCte {
                            anchor,
                            recursive,
                            index,
                            cte,
                            name,
                            all,
                            columns,
                            recurring,
                            key,
                            aggregates,
                            folds,
                            wanted,
                        }) as Box<dyn crate::plan::LogicalOperator>
                    }),
                })
            }
            "SetOp" => {
                let kind = read_keyword(c, &SetOpKind::ALL, SetOpKind::keyword, "a set operation")?;
                let all = if c.eat_word("ALL") {
                    true
                } else if c.eat_word("DISTINCT") {
                    false
                } else {
                    return Err(c.error("expected ALL or DISTINCT"));
                };
                let index = read_table_index(c)?;
                Ok(Built {
                    arity: 2,
                    assemble: Box::new(move |left, right| {
                        Box::new(logical::SetOp { left, right, kind, all, index })
                            as Box<dyn crate::plan::LogicalOperator>
                    }),
                })
            }
            other => Err(Error::parser(format!("\"{other}\" is not an operator"))),
        }
    }
}

/// An operator whose arguments have been read and whose inputs have not.
struct Built {
    arity: usize,
    assemble: Box<dyn FnOnce(NodeRef, NodeRef) -> Box<dyn crate::plan::LogicalOperator>>,
}

impl Built {
    fn leaf(node: Box<dyn crate::plan::LogicalOperator>) -> Self {
        Self { arity: 0, assemble: Box::new(move |_, _| node) }
    }

    fn unary(
        make: impl FnOnce(NodeRef) -> Box<dyn crate::plan::LogicalOperator> + 'static,
    ) -> Self {
        Self { arity: 1, assemble: Box::new(move |input, _| make(input)) }
    }
}

// Node arguments.

/// Which materialisation a line names, written `@0` so that it does not read as a table index.
fn read_cte_index(c: &mut Cursor<'_>) -> Result<u32> {
    c.expect("@")?;
    read_number(c)
}

fn read_table_index(c: &mut Cursor<'_>) -> Result<u32> {
    c.expect("#")?;
    read_number(c)
}

fn read_pg_explain_options(c: &mut Cursor<'_>) -> Result<crate::explain::Options> {
    use crate::explain::{Format, Options, Serialize};
    c.expect("(")?;
    let mut opts = Options::default();
    if !c.eat_space_then(")") {
        loop {
            if c.eat_word("format") {
                c.expect("=")?;
                if c.eat_word("text") {
                    opts.format = Format::Text;
                } else if c.eat_word("xml") {
                    opts.format = Format::Xml;
                } else if c.eat_word("json") {
                    opts.format = Format::Json;
                } else if c.eat_word("yaml") {
                    opts.format = Format::Yaml;
                } else {
                    return Err(c.error("expected text, xml, json, or yaml"));
                }
            } else if c.eat_word("analyze") {
                opts.analyze = read_optional_bool(c, true)?;
            } else if c.eat_word("verbose") {
                opts.verbose = read_optional_bool(c, true)?;
            } else if c.eat_word("costs") {
                opts.costs = read_optional_bool(c, true)?;
            } else if c.eat_word("buffers") {
                opts.buffers = read_optional_bool(c, true)?;
            } else if c.eat_word("wal") {
                opts.wal = read_optional_bool(c, true)?;
            } else if c.eat_word("settings") {
                opts.settings = read_optional_bool(c, true)?;
            } else if c.eat_word("generic") {
                opts.generic = read_optional_bool(c, true)?;
            } else if c.eat_word("timing") {
                opts.timing = read_optional_bool(c, true)?;
            } else if c.eat_word("summary") {
                opts.summary = read_optional_bool(c, true)?;
            } else if c.eat_word("memory") {
                opts.memory = read_optional_bool(c, true)?;
            } else if c.eat_word("serialize") {
                c.expect("=")?;
                if c.eat_word("none") {
                    opts.serialize = Serialize::None;
                } else if c.eat_word("text") {
                    opts.serialize = Serialize::Text;
                } else if c.eat_word("binary") {
                    opts.serialize = Serialize::Binary;
                } else {
                    return Err(c.error("expected none, text, or binary"));
                }
            } else if c.eat_word("io") {
                opts.io = read_optional_bool(c, true)?;
            } else {
                return Err(c.error("expected a PostgreSQL explain option"));
            }
            if !c.eat_space_then(",") {
                break;
            }
        }
        c.expect(")")?;
    }
    Ok(opts)
}

fn read_optional_bool(c: &mut Cursor<'_>, default: bool) -> Result<bool> {
    if c.eat_space_then("=") {
        if c.eat_word("true") {
            Ok(true)
        } else if c.eat_word("false") {
            Ok(false)
        } else {
            Err(c.error("expected true or false"))
        }
    } else {
        Ok(default)
    }
}

fn read_count(c: &mut Cursor<'_>) -> Result<u64> {
    c.skip_space();
    let start = c.at;
    while c.peek().is_some_and(|ch| ch.is_ascii_digit()) {
        c.at += 1;
    }
    if c.at == start {
        return Err(c.error("expected a row count"));
    }
    c.text[start..c.at].parse().map_err(|_| c.error("that row count does not fit in 64 bits"))
}

/// One end of a limit, which is `ALL`, a number, or the expression the number is read out of.
///
/// Which of the three it is can be told from the first character, because a number starts with a
/// digit and an expression never does.
fn read_bound(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<Bound> {
    c.skip_space();
    if c.eat_word("ALL") {
        return Ok(Bound::All);
    }
    if c.peek().is_some_and(|ch| ch.is_ascii_digit()) {
        return Ok(Bound::Rows(read_count(c)?));
    }
    Ok(Bound::Read(read_expr(plan, c)?))
}

/// A share of the input, which is a number or an expression, and either way ends in a `%`.
///
/// Which one it is can be told from the first character the same way a bound's can, because a
/// number starts with a digit or a minus sign and a printed expression never does.
fn read_share(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<Share> {
    c.skip_space();
    if c.peek().is_some_and(|ch| ch.is_ascii_digit() || ch == '-') {
        return Ok(Share::Percent(read_percent(c)?));
    }
    let expr = read_expr(plan, c)?;
    c.expect("%")?;
    Ok(Share::Read(expr))
}

/// A share written out, the way `Display` for a `f64` writes it and ended by a `%`.
///
/// Anything outside nought to a hundred is refused here as well as in the binder, because a plan
/// that was typed rather than bound goes through this and a share of two hundred percent has no
/// meaning further down. A share read off a column gets the same check where the value turns up,
/// which is the executor rather than here.
fn read_percent(c: &mut Cursor<'_>) -> Result<f64> {
    c.skip_space();
    let start = c.at;
    while c.peek().is_some_and(|ch| ch.is_ascii_digit() || ch == '.' || ch == 'e' || ch == '-') {
        c.at += 1;
    }
    if c.at == start {
        return Err(c.error("expected a percentage"));
    }
    let percent: f64 =
        c.text[start..c.at].parse().map_err(|_| c.error("that percentage is not a number"))?;
    c.expect("%")?;
    if !(0.0..=100.0).contains(&percent) {
        return Err(c.error("a percentage is between 0 and 100"));
    }
    Ok(percent)
}

fn read_number(c: &mut Cursor<'_>) -> Result<u32> {
    c.skip_space();
    let start = c.at;
    while c.peek().is_some_and(|ch| ch.is_ascii_digit()) {
        c.at += 1;
    }
    if c.at == start {
        return Err(c.error("expected a number"));
    }
    c.text[start..c.at].parse().map_err(|_| c.error("that number does not fit in 32 bits"))
}

/// One of a fixed set of keywords, matched longest first so that a keyword which is a prefix of
/// another cannot shadow it.
fn read_keyword<T: Copy>(
    c: &mut Cursor<'_>,
    all: &[T],
    spell: impl Fn(T) -> &'static str,
    what: &str,
) -> Result<T> {
    let mut candidates: Vec<T> = all.to_vec();
    candidates.sort_by_key(|&kind| std::cmp::Reverse(spell(kind).len()));
    for candidate in candidates {
        if c.eat_word(spell(candidate)) {
            return Ok(candidate);
        }
    }
    Err(c.error(&format!("expected {what}")))
}

fn read_name(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<u32> {
    let name = read_identifier(c)?;
    Ok(plan.intern(&name))
}

/// A named and typed column list, which is what a scan and a `VALUES` produce.
fn read_schema(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<Slice> {
    let mut fields = Vec::new();
    c.expect("[")?;
    if !c.eat_space_then("]") {
        loop {
            let name = read_identifier(c)?;
            c.expect("::")?;
            let ty = read_type(c)?;
            fields.push(Field::new(name, ty));
            if !c.eat_space_then(",") {
                break;
            }
        }
        c.expect("]")?;
    }
    Ok(plan.add_fields(&fields))
}

/// The named parameters a table function call was written with, which most calls have none of.
///
/// Nothing is written when there are none, so the whole segment is optional and its absence is two
/// empty slices rather than an error.
fn read_options(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<(Slice, Slice)> {
    if !c.eat_space_then("options=[") {
        return Ok((Slice::EMPTY, Slice::EMPTY));
    }
    let mut names = Vec::new();
    let mut settings = Vec::new();
    if !c.eat_space_then("]") {
        loop {
            names.push(read_name(plan, c)?);
            c.expect("=")?;
            settings.push(read_expr(plan, c)?);
            if !c.eat_space_then(",") {
                break;
            }
        }
        c.expect("]")?;
    }
    Ok((plan.add_name_list(&names), plan.add_expr_list(&settings)))
}

fn read_grouping_sets(c: &mut Cursor<'_>) -> Result<std::sync::Arc<[std::sync::Arc<[u32]>]>> {
    let mut sets = Vec::new();
    c.expect("[")?;
    if !c.eat_space_then("]") {
        loop {
            c.expect("[")?;
            let mut keys = Vec::new();
            if !c.eat_space_then("]") {
                loop {
                    keys.push(read_number(c)?);
                    if !c.eat_space_then(",") {
                        break;
                    }
                }
                c.expect("]")?;
            }
            sets.push(std::sync::Arc::from(keys));
            if !c.eat_space_then(",") {
                break;
            }
        }
        c.expect("]")?;
    }
    Ok(sets.into())
}

fn read_expr_list(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<Slice> {
    let mut exprs = Vec::new();
    c.expect("[")?;
    if !c.eat_space_then("]") {
        loop {
            exprs.push(read_expr(plan, c)?);
            if !c.eat_space_then(",") {
                break;
            }
        }
        c.expect("]")?;
    }
    Ok(plan.add_expr_list(&exprs))
}

/// The aggregate list of an `Aggregate`, which is the only place an aggregate can appear.
///
/// An aggregate and a scalar function print identically, so this is not a different syntax, it is
/// the same syntax read in the one slot where it means something else. Reading it anywhere else
/// would produce a plan `Plan::validate` rejects, which is the check that keeps the two in step.
fn read_aggregate_list(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<Slice> {
    let mut exprs = Vec::new();
    c.expect("[")?;
    if !c.eat_space_then("]") {
        loop {
            exprs.push(read_aggregate(plan, c)?);
            if !c.eat_space_then(",") {
                break;
            }
        }
        c.expect("]")?;
    }
    Ok(plan.add_expr_list(&exprs))
}

fn read_aggregate(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<ExprRef> {
    c.skip_space();
    let Some(name) = try_call_name(c) else {
        return Err(c.error("expected an aggregate call"));
    };
    let name = plan.intern(&name);
    let distinct = c.eat_keyword_before_argument("DISTINCT");
    let mut args = Vec::new();
    let mut filter = None;
    if !c.eat_space_then(")") {
        // `count(*) FILTER (WHERE p)` binds to a zero argument aggregate with a filter, so the
        // filter has to be reachable without going through the argument loop first.
        let mut filtered = c.eat_keyword_before_argument("FILTER");
        if !filtered {
            loop {
                args.push(read_expr(plan, c)?);
                if !c.eat_space_then(",") {
                    break;
                }
            }
            filtered = c.eat_keyword_before_argument("FILTER");
        }
        if filtered {
            filter = Some(read_expr(plan, c)?);
        }
        c.expect(")")?;
    }
    let args = plan.add_expr_list(&args);
    let ty = read_annotation(c)?;
    Ok(plan.add_expression(AggregateExpr { name, args, distinct, filter }, ty))
}

fn read_window_list(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<Slice> {
    let mut exprs = Vec::new();
    c.expect("[")?;
    if !c.eat_space_then("]") {
        loop {
            exprs.push(read_window(plan, c)?);
            if !c.eat_space_then(",") {
                break;
            }
        }
        c.expect("]")?;
    }
    Ok(plan.add_expr_list(&exprs))
}

fn read_window(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<ExprRef> {
    c.skip_space();
    let Some(name) = try_call_name(c) else {
        return Err(c.error("expected a window function call"));
    };
    let name = plan.intern(&name);
    let distinct = c.eat_keyword_before_argument("DISTINCT");
    let mut args = Vec::new();
    let mut order = Slice::EMPTY;
    let mut filter = None;
    let mut ignore_nulls = false;
    if !c.eat_space_then(")") {
        // The three modifiers all come after the arguments and all of them are optional, so seeing
        // one of their words first is what says there are no arguments at all. They are taken in
        // the order the printer writes them, and each of the three is looked for once.
        let mut ordered = c.eat_keyword_before_argument("ORDER");
        let mut filtered = !ordered && c.eat_keyword_before_argument("FILTER");
        let mut ignoring = !ordered && !filtered && c.eat_keyword_before_argument("IGNORE");
        if ignoring {
            c.expect_word("NULLS")?;
        }
        if !ordered && !filtered && !ignoring {
            loop {
                args.push(read_expr(plan, c)?);
                if !c.eat_space_then(",") {
                    break;
                }
            }
            ordered = c.eat_keyword_before_argument("ORDER");
        }
        if ordered {
            order = read_sort_keys(plan, c)?;
        }
        if !filtered && !ignoring {
            filtered = c.eat_keyword_before_argument("FILTER");
        }
        if filtered {
            filter = Some(read_expr(plan, c)?);
        }
        if !ignoring {
            ignoring = c.eat_keyword_before_argument("IGNORE");
            if ignoring {
                c.expect_word("NULLS")?;
            }
        }
        ignore_nulls = ignoring;
        c.expect(")")?;
    }
    let args = plan.add_expr_list(&args);
    let ty = read_annotation(c)?;
    Ok(plan.add_expression(WindowExpr { name, args, distinct, filter, ignore_nulls, order }, ty))
}

fn read_window_frame(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<WindowFrame> {
    let unit = if c.eat_word("ROWS") {
        WindowUnit::Rows
    } else if c.eat_word("RANGE") {
        WindowUnit::Range
    } else if c.eat_word("GROUPS") {
        WindowUnit::Groups
    } else {
        return Err(c.error("expected ROWS, RANGE or GROUPS"));
    };
    let start = read_window_bound(plan, c)?;
    c.expect_word("TO")?;
    let end = read_window_bound(plan, c)?;
    c.expect_word("EXCLUDE")?;
    let exclude = if c.eat_word("NO") {
        c.expect_word("OTHERS")?;
        WindowExclude::NoOthers
    } else if c.eat_word("CURRENT") {
        c.expect_word("ROW")?;
        WindowExclude::CurrentRow
    } else if c.eat_word("GROUP") {
        WindowExclude::Group
    } else if c.eat_word("TIES") {
        WindowExclude::Ties
    } else {
        return Err(c.error("expected a window exclusion"));
    };
    Ok(WindowFrame { unit, start, end, exclude })
}

fn read_window_bound(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<WindowBound> {
    if c.eat_word("UNBOUNDED") {
        if c.eat_word("PRECEDING") {
            return Ok(WindowBound::UnboundedPreceding);
        }
        c.expect_word("FOLLOWING")?;
        return Ok(WindowBound::UnboundedFollowing);
    }
    if c.eat_word("CURRENT") {
        c.expect_word("ROW")?;
        return Ok(WindowBound::CurrentRow);
    }
    let offset = read_expr(plan, c)?;
    if c.eat_word("PRECEDING") {
        Ok(WindowBound::Preceding(offset))
    } else if c.eat_word("FOLLOWING") {
        Ok(WindowBound::Following(offset))
    } else {
        Err(c.error("expected PRECEDING or FOLLOWING"))
    }
}

/// A bracketed list of sort keys, which is what a sort and a top N both carry.
fn read_sort_keys(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<Slice> {
    let mut keys = Vec::new();
    c.expect("[")?;
    if !c.eat_space_then("]") {
        loop {
            keys.push(read_sort_key(plan, c)?);
            if !c.eat_space_then(",") {
                break;
            }
        }
        c.expect("]")?;
    }
    Ok(plan.add_sort_keys(&keys))
}

fn read_sort_key(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<SortKey> {
    let expr = read_expr(plan, c)?;
    let descending = if c.eat_word("DESC") {
        true
    } else if c.eat_word("ASC") {
        false
    } else {
        return Err(c.error("expected ASC or DESC"));
    };
    c.expect_word("NULLS")?;
    let nulls_first = if c.eat_word("FIRST") {
        true
    } else if c.eat_word("LAST") {
        false
    } else {
        return Err(c.error("expected FIRST or LAST"));
    };
    Ok(SortKey { expr, descending, nulls_first })
}

// Expressions.

/// What an expression's form turned out to be.
///
/// A constant cannot be finished until its type has been read, because the type is what says
/// whether `5` is an integer, a day number or the unscaled part of a decimal. Everything else is
/// finished by the time the type arrives.
enum Form {
    Done(Box<dyn Expression>),
    Constant(Range<usize>),
}

fn read_expr(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<ExprRef> {
    let form = read_form(plan, c)?;
    let ty = read_annotation(c)?;
    match form {
        Form::Done(expr) => Ok(plan.add_expression(expr, ty)),
        Form::Constant(span) => {
            let text = &c.text[span];
            let value = read_value(text, &ty)
                .map_err(|error| c.error(&format!("{text} is not a {ty}: {}", error.message())))?;
            let val = plan.add_value(value);
            Ok(plan.add_expression(ConstantExpr { value: val }, ty))
        }
    }
}

fn read_annotation(c: &mut Cursor<'_>) -> Result<LogicalType> {
    c.expect("::")?;
    read_type(c)
}

fn read_type(c: &mut Cursor<'_>) -> Result<LogicalType> {
    c.skip_space();
    let end = type_extent(c.text, c.at);
    if end == c.at {
        return Err(c.error("expected a type"));
    }
    let text = &c.text[c.at..end];
    c.at = end;
    LogicalType::parse(text)
}

fn read_form(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<Form> {
    c.skip_space();
    if c.eat("#") {
        let table = read_number(c)?;
        c.expect(".")?;
        let column = read_number(c)?;
        return Ok(Form::Done(Box::new(ColumnExpr { binding: ColumnBinding::new(table, column) })));
    }
    if c.eat("@") {
        let table = read_number(c)?;
        c.expect(".")?;
        let column = read_number(c)?;
        return Ok(Form::Done(Box::new(LambdaParamExpr {
            binding: ColumnBinding::new(table, column),
        })));
    }
    if c.eat("(") {
        return read_bracketed(plan, c).map(Form::Done);
    }
    if c.eat_word("LAMBDA") {
        c.expect("#")?;
        let table = read_number(c)?;
        c.expect("(")?;
        let mut names = vec![read_name(plan, c)?];
        while c.eat_space_then(",") {
            names.push(read_name(plan, c)?);
        }
        c.expect(")")?;
        c.expect(":")?;
        let params = plan.add_name_list(&names);
        let body = read_expr(plan, c)?;
        return Ok(Form::Done(Box::new(LambdaExpr { table, params, body })));
    }
    if c.eat_word("CASE") {
        return read_case(plan, c).map(Form::Done);
    }
    for (word, try_cast) in [("TRY_CAST", true), ("CAST", false)] {
        if c.eat_word(word) {
            c.expect("(")?;
            let input = read_expr(plan, c)?;
            c.expect(")")?;
            return Ok(Form::Done(Box::new(CastExpr { input, try_cast })));
        }
    }
    if let Some(name) = try_call_name(c) {
        let name = plan.intern(&name);
        let mut args = Vec::new();
        if !c.eat_space_then(")") {
            loop {
                args.push(read_expr(plan, c)?);
                if !c.eat_space_then(",") {
                    break;
                }
            }
            c.expect(")")?;
        }
        let args = plan.add_expr_list(&args);
        return Ok(Form::Done(Box::new(FunctionExpr { name, args })));
    }

    let end = literal_extent(c.text, c.at);
    if end == c.at {
        return Err(c.error("expected an expression"));
    }
    let span = c.at..end;
    c.at = end;
    Ok(Form::Constant(span))
}

/// A comparison or a conjunction, with the opening parenthesis already eaten.
///
/// Which of the two it is only becomes clear after the first operand, since both start the same
/// way. That is one token of lookahead over an operand that has already been parsed, which is why
/// there is no backtracking here.
fn read_bracketed(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<Box<dyn Expression>> {
    let left = read_expr(plan, c)?;
    for op in [ConjunctionOp::And, ConjunctionOp::Or] {
        if c.eat_word(op.keyword()) {
            let mut children = vec![left];
            loop {
                children.push(read_expr(plan, c)?);
                if !c.eat_word(op.keyword()) {
                    break;
                }
            }
            c.expect(")")?;
            let children = plan.add_expr_list(&children);
            return Ok(Box::new(ConjunctionExpr { op, children }));
        }
    }
    c.skip_space();
    let found = CompareOp::SPELLINGS.into_iter().find(|op| c.eat(op.symbol()));
    let Some(op) = found else {
        return Err(c.error("expected a comparison, AND or OR"));
    };
    let right = read_expr(plan, c)?;
    c.expect(")")?;
    Ok(Box::new(CompareExpr { op, left, right }))
}

fn read_case(plan: &mut Plan, c: &mut Cursor<'_>) -> Result<Box<dyn Expression>> {
    let mut arms = Vec::new();
    while c.eat_word("WHEN") {
        let when = read_expr(plan, c)?;
        c.expect_word("THEN")?;
        let then = read_expr(plan, c)?;
        arms.push(Arm { when, then });
    }
    let otherwise = if c.eat_word("ELSE") { Some(read_expr(plan, c)?) } else { None };
    c.expect_word("END")?;
    let arms = plan.add_arms(&arms);
    Ok(Box::new(CaseExpr { arms, otherwise }))
}

/// A function name followed immediately by its opening parenthesis, or nothing consumed.
///
/// The parenthesis has to be adjacent, which is what separates a call from the bare words `NULL`,
/// `TRUE` and `FALSE`. It is also why a function called `cast` is printed quoted: an unquoted
/// `CAST(` is syntax and is checked before this runs, and `"cast"(` reaches here.
fn try_call_name(c: &mut Cursor<'_>) -> Option<String> {
    let start = c.at;
    let Ok(name) = read_identifier(c) else {
        c.at = start;
        return None;
    };
    if c.peek() == Some('(') {
        c.at += 1;
        Some(name)
    } else {
        c.at = start;
        None
    }
}

fn read_identifier(c: &mut Cursor<'_>) -> Result<String> {
    c.skip_space();
    if c.eat("\"") {
        let mut name = String::new();
        loop {
            let Some(character) = c.peek() else {
                return Err(c.error("a quoted name is not closed"));
            };
            c.at += character.len_utf8();
            if character == '"' {
                if c.peek() == Some('"') {
                    name.push('"');
                    c.at += 1;
                    continue;
                }
                break;
            }
            name.push(character);
        }
        return Ok(name);
    }
    let start = c.at;
    while c.peek().is_some_and(|ch| ch.is_ascii_alphanumeric() || ch == '_') {
        c.at += 1;
    }
    if c.at == start {
        return Err(c.error("expected a name"));
    }
    Ok(c.text[start..c.at].to_string())
}

// Constants, read with their type already known.

fn read_value(text: &str, ty: &LogicalType) -> Result<Value> {
    let text = text.trim();
    if text.eq_ignore_ascii_case("NULL") {
        return Ok(Value::Null);
    }
    let whole = |what: &str| Error::parser(format!("{text} is not {what}"));
    match ty {
        LogicalType::Boolean => match text {
            "TRUE" => Ok(Value::Boolean(true)),
            "FALSE" => Ok(Value::Boolean(false)),
            _ => Err(whole("TRUE or FALSE")),
        },
        LogicalType::TinyInt => text.parse().map(Value::TinyInt).map_err(|_| whole("a TINYINT")),
        LogicalType::SmallInt => text.parse().map(Value::SmallInt).map_err(|_| whole("a SMALLINT")),
        LogicalType::Integer => text.parse().map(Value::Integer).map_err(|_| whole("an INTEGER")),
        LogicalType::BigInt => text.parse().map(Value::BigInt).map_err(|_| whole("a BIGINT")),
        LogicalType::HugeInt => text.parse().map(Value::HugeInt).map_err(|_| whole("a HUGEINT")),
        LogicalType::UTinyInt => text.parse().map(Value::UTinyInt).map_err(|_| whole("a UTINYINT")),
        LogicalType::USmallInt => {
            text.parse().map(Value::USmallInt).map_err(|_| whole("a USMALLINT"))
        }
        LogicalType::UInteger => text.parse().map(Value::UInteger).map_err(|_| whole("a UINTEGER")),
        LogicalType::UBigInt => text.parse().map(Value::UBigInt).map_err(|_| whole("a UBIGINT")),
        LogicalType::UHugeInt => text.parse().map(Value::UHugeInt).map_err(|_| whole("a UHUGEINT")),
        LogicalType::Uuid => text.parse().map(Value::Uuid).map_err(|_| whole("a UUID")),
        LogicalType::Float => text.parse().map(Value::Float).map_err(|_| whole("a FLOAT")),
        LogicalType::Double => text.parse().map(Value::Double).map_err(|_| whole("a DOUBLE")),
        LogicalType::Decimal { width, scale } => read_decimal(text, *width, *scale),
        LogicalType::Varchar => read_string(text).map(Value::Varchar),
        LogicalType::Blob => read_blob(text).map(Value::Blob),
        LogicalType::Date => text.parse().map(Value::Date).map_err(|_| whole("a day number")),
        LogicalType::Time => {
            text.parse().map(Value::Time).map_err(|_| whole("a microsecond count"))
        }
        LogicalType::TimeTz => {
            text.parse().map(Value::TimeTz).map_err(|_| whole("a microsecond count"))
        }
        LogicalType::Timestamp => {
            text.parse().map(Value::Timestamp).map_err(|_| whole("a microsecond count"))
        }
        LogicalType::TimestampTz => {
            text.parse().map(Value::TimestampTz).map_err(|_| whole("a microsecond count"))
        }
        LogicalType::TimestampS => {
            text.parse().map(Value::TimestampS).map_err(|_| whole("a second count"))
        }
        LogicalType::TimestampMs => {
            text.parse().map(Value::TimestampMs).map_err(|_| whole("a millisecond count"))
        }
        LogicalType::TimestampNs => {
            text.parse().map(Value::TimestampNs).map_err(|_| whole("a nanosecond count"))
        }
        LogicalType::TimeNs => {
            text.parse().map(Value::TimeNs).map_err(|_| whole("a nanosecond count"))
        }
        LogicalType::TimestampTzNs => {
            text.parse().map(Value::TimestampTzNs).map_err(|_| whole("a nanosecond count"))
        }
        LogicalType::Interval => {
            let parts = read_braced(text)?;
            let [months, days, micros] = parts.as_slice() else {
                return Err(whole("an interval, which is three numbers in braces"));
            };
            Ok(Value::Interval {
                months: months.trim().parse().map_err(|_| whole("an interval"))?,
                days: days.trim().parse().map_err(|_| whole("an interval"))?,
                micros: micros.trim().parse().map_err(|_| whole("an interval"))?,
            })
        }
        LogicalType::List(element) => {
            let values = read_braced(text)?
                .into_iter()
                .map(|part| read_value(part, element))
                .collect::<Result<Vec<_>>>()?;
            Ok(Value::List { element: element.as_ref().clone(), values })
        }
        LogicalType::Struct(fields) => {
            let parts = read_braced(text)?;
            if parts.len() != fields.len() {
                return Err(whole(&format!("a struct of {} fields", fields.len())));
            }
            let mut held = Vec::with_capacity(parts.len());
            for (part, field) in parts.into_iter().zip(fields) {
                held.push((field.name.clone(), read_value(part, &field.ty)?));
            }
            Ok(Value::Struct(held))
        }
        // Everything left is a type brew_common::Value cannot hold, so a constant of that type
        // cannot have been printed and cannot be built here either. A typed null of one of them is
        // fine and was handled above.
        other => Err(Error::not_implemented(format!(
            "a constant of type {other} has no value representation yet"
        ))),
    }
}

fn read_decimal(text: &str, width: u8, scale: u8) -> Result<Value> {
    let bad = || Error::parser(format!("{text} is not a DECIMAL({width},{scale})"));
    let negative = text.starts_with('-');
    let body = text.strip_prefix(['-', '+']).unwrap_or(text);
    let digits = if scale == 0 {
        if body.contains('.') {
            return Err(bad());
        }
        body.to_string()
    } else {
        let (whole, fraction) = body.split_once('.').ok_or_else(bad)?;
        if fraction.len() != usize::from(scale) {
            return Err(bad());
        }
        format!("{whole}{fraction}")
    };
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(bad());
    }
    let signed = if negative { format!("-{digits}") } else { digits };
    let unscaled: i128 = signed.parse().map_err(|_| bad())?;
    Ok(Value::Decimal { unscaled, width, scale })
}

fn read_string(text: &str) -> Result<String> {
    let inner = text
        .strip_prefix('\'')
        .and_then(|rest| rest.strip_suffix('\''))
        .ok_or_else(|| Error::parser(format!("{text} is not a quoted string")))?;
    let mut out = String::new();
    let mut characters = inner.chars();
    while let Some(character) = characters.next() {
        match character {
            '\'' => {
                if characters.next() != Some('\'') {
                    return Err(Error::parser(format!("{text} has a quote that is not doubled")));
                }
                out.push('\'');
            }
            '\\' => match characters.next() {
                Some('\\') => out.push('\\'),
                Some('x') => {
                    let high = characters.next().unwrap_or(' ');
                    let low = characters.next().unwrap_or(' ');
                    let code = u8::from_str_radix(&format!("{high}{low}"), 16)
                        .map_err(|_| Error::parser(format!("{text} has a bad escape")))?;
                    out.push(char::from(code));
                }
                _ => return Err(Error::parser(format!("{text} has a bad escape"))),
            },
            other => out.push(other),
        }
    }
    Ok(out)
}

fn read_blob(text: &str) -> Result<Vec<u8>> {
    let bad = || Error::parser(format!("{text} is not a hex blob"));
    let inner = text
        .strip_prefix(['X', 'x'])
        .and_then(|rest| rest.strip_prefix('\''))
        .and_then(|rest| rest.strip_suffix('\''))
        .ok_or_else(bad)?;
    if inner.len() % 2 != 0 {
        return Err(bad());
    }
    let mut bytes = Vec::with_capacity(inner.len() / 2);
    for pair in inner.as_bytes().chunks(2) {
        let pair = std::str::from_utf8(pair).map_err(|_| bad())?;
        bytes.push(u8::from_str_radix(pair, 16).map_err(|_| bad())?);
    }
    Ok(bytes)
}

/// The comma separated parts of a braced list, at brace depth one.
fn read_braced(text: &str) -> Result<Vec<&str>> {
    let inner = text
        .strip_prefix('{')
        .and_then(|rest| rest.strip_suffix('}'))
        .ok_or_else(|| Error::parser(format!("{text} is not a braced list")))?;
    if inner.trim().is_empty() {
        return Ok(Vec::new());
    }
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    let bytes = inner.as_bytes();
    let mut at = 0usize;
    while at < bytes.len() {
        match bytes[at] {
            b'\'' => at = skip_string(inner, at) - 1,
            b'{' => depth += 1,
            b'}' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                parts.push(inner[start..at].trim());
                start = at + 1;
            }
            _ => {}
        }
        at += 1;
    }
    parts.push(inner[start..].trim());
    Ok(parts)
}

// Extents. Both of these answer the same question from two directions: how much of this text
// belongs to the thing that starts here. They are byte scans rather than parses because the answer
// is handed to a real parser afterwards, and a second grammar that has to agree with the first is
// a second grammar that will not.

/// How far a type annotation starting at `from` runs.
///
/// A type is a name, then an optional balanced parenthesis group, then optionally `WITH TIME ZONE`,
/// then any number of balanced bracket groups. The time zone suffix comes before the brackets and
/// not after, because a list of them prints as `TIME WITH TIME ZONE[]`: the suffix belongs to the
/// element type and the brackets are the list wrapped around it. Every type
/// [`LogicalType`](brew_common::LogicalType) prints fits that, which `print::prints_readably`
/// asserts over the whole type set.
pub(crate) fn type_extent(text: &str, from: usize) -> usize {
    let bytes = text.as_bytes();
    let mut at = if bytes.get(from) == Some(&b'"') {
        skip_quoted_name(text, from)
    } else {
        let mut at = from;
        while at < bytes.len() && (bytes[at].is_ascii_alphanumeric() || bytes[at] == b'_') {
            at += 1;
        }
        at
    };
    at = balanced(text, at, b'(', b')');
    for suffix in [" WITH TIME ZONE", " WITHOUT TIME ZONE"] {
        if starts_with_ignoring_case(&text[at..], suffix) {
            at += suffix.len();
            break;
        }
    }
    loop {
        let next = balanced(text, at, b'[', b']');
        if next == at {
            break;
        }
        at = next;
    }
    at
}

/// How far a constant starting at `from` runs, which is up to the `::` that types it.
///
/// Braces nest and single quotes hide everything inside them, so a string holding a colon pair and
/// a list of structs both come out in one piece.
fn literal_extent(text: &str, from: usize) -> usize {
    let bytes = text.as_bytes();
    let mut at = from;
    let mut depth = 0usize;
    while at < bytes.len() {
        match bytes[at] {
            b'\'' => {
                at = skip_string(text, at);
                continue;
            }
            b'{' => depth += 1,
            b'}' => depth = depth.saturating_sub(1),
            b':' if depth == 0 && bytes.get(at + 1) == Some(&b':') => return at,
            _ => {}
        }
        at += 1;
    }
    at
}

/// Past a balanced group starting at `at`, or `at` unchanged if no group starts there.
fn balanced(text: &str, at: usize, open: u8, close: u8) -> usize {
    let bytes = text.as_bytes();
    if bytes.get(at) != Some(&open) {
        return at;
    }
    let mut depth = 0usize;
    let mut here = at;
    while here < bytes.len() {
        match bytes[here] {
            b'"' => {
                here = skip_quoted_name(text, here);
                continue;
            }
            b'\'' => {
                here = skip_string(text, here);
                continue;
            }
            byte if byte == open => depth += 1,
            byte if byte == close => {
                depth -= 1;
                if depth == 0 {
                    return here + 1;
                }
            }
            _ => {}
        }
        here += 1;
    }
    // Unbalanced. Handing the rest of the line to the type parser gets a message naming the text
    // that is wrong, which is more useful than one naming the character where counting stopped.
    text.len()
}

/// Past a single quoted string starting at `at`, doubled quotes included.
fn skip_string(text: &str, at: usize) -> usize {
    let bytes = text.as_bytes();
    let mut here = at + 1;
    while here < bytes.len() {
        if bytes[here] == b'\'' {
            if bytes.get(here + 1) == Some(&b'\'') {
                here += 2;
                continue;
            }
            return here + 1;
        }
        here += 1;
    }
    text.len()
}

/// Past a double quoted name starting at `at`, doubled quotes included.
fn skip_quoted_name(text: &str, at: usize) -> usize {
    let bytes = text.as_bytes();
    let mut here = at + 1;
    while here < bytes.len() {
        if bytes[here] == b'"' {
            if bytes.get(here + 1) == Some(&b'"') {
                here += 2;
                continue;
            }
            return here + 1;
        }
        here += 1;
    }
    text.len()
}

fn starts_with_ignoring_case(text: &str, prefix: &str) -> bool {
    text.len() >= prefix.len()
        && text.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
}

/// A position in one operator's argument text.
struct Cursor<'a> {
    text: &'a str,
    at: usize,
}

impl<'a> Cursor<'a> {
    fn new(text: &'a str) -> Self {
        Self { text, at: 0 }
    }

    fn rest(&self) -> &'a str {
        &self.text[self.at..]
    }

    fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn skip_space(&mut self) {
        while self.rest().starts_with(' ') {
            self.at += 1;
        }
    }

    fn eat(&mut self, token: &str) -> bool {
        if self.rest().starts_with(token) {
            self.at += token.len();
            true
        } else {
            false
        }
    }

    /// Eats a keyword, case insensitively, only if a whole word is there.
    ///
    /// Without the boundary check `ALL` would match the front of a column called `ALLOWED` and the
    /// error would land on whatever came after it.
    fn eat_word(&mut self, word: &str) -> bool {
        let start = self.at;
        self.skip_space();
        if !starts_with_ignoring_case(self.rest(), word) {
            self.at = start;
            return false;
        }
        let after = self.text[self.at + word.len()..].chars().next();
        if after.is_some_and(|ch| ch.is_ascii_alphanumeric() || ch == '_') {
            self.at = start;
            return false;
        }
        self.at += word.len();
        true
    }

    /// Eats a keyword that stands where an argument could stand.
    ///
    /// `DISTINCT` and `FILTER` sit just inside an aggregate's parentheses, which is exactly where a
    /// call to a function of the same name could be, and [`Cursor::eat_word`] would take
    /// `filter(x)` for the keyword followed by a parenthesised expression. The printed form always
    /// puts a space after these two and a call always has its parenthesis hard against the name,
    /// so requiring the space is what tells them apart.
    fn eat_keyword_before_argument(&mut self, word: &str) -> bool {
        let start = self.at;
        self.skip_space();
        if starts_with_ignoring_case(self.rest(), word)
            && self.text[self.at + word.len()..].starts_with(' ')
        {
            self.at += word.len();
            return true;
        }
        self.at = start;
        false
    }

    /// Eats a token after any spaces, leaving the cursor alone if the token is not there.
    fn eat_space_then(&mut self, token: &str) -> bool {
        let start = self.at;
        self.skip_space();
        if self.eat(token) {
            true
        } else {
            self.at = start;
            false
        }
    }

    fn expect(&mut self, token: &str) -> Result<()> {
        if self.eat_space_then(token) {
            Ok(())
        } else {
            Err(self.error(&format!("expected \"{token}\"")))
        }
    }

    fn expect_word(&mut self, word: &str) -> Result<()> {
        if self.eat_word(word) { Ok(()) } else { Err(self.error(&format!("expected \"{word}\""))) }
    }

    fn done(&mut self) -> bool {
        self.skip_space();
        self.at >= self.text.len()
    }

    fn error(&self, what: &str) -> Error {
        Error::parser(format!("{what} at column {}, reading \"{}\"", self.at + 1, self.text.trim()))
    }
}

#[cfg(test)]
mod tests {
    use crate as logical;

    use super::*;
    use crate::plan::print::{RESERVED, is_plain_identifier};

    #[test]
    fn legacy_get_plans_print_as_table_scans() {
        let old = "Get memory.main.t AS t #0 [id::INTEGER]";
        let canonical = "TableScan memory.main.t AS t #0 [id::INTEGER]";
        for text in [old, canonical] {
            let plan = Plan::parse(text).unwrap();
            assert_eq!(plan.to_string().trim_end(), canonical);
        }
    }

    #[test]
    fn a_type_annotation_ends_where_the_type_does() {
        for (text, expected) in [
            ("INTEGER DESC", "INTEGER"),
            ("INTEGER, x", "INTEGER"),
            ("INTEGER)", "INTEGER"),
            ("DECIMAL(18,3) AS a", "DECIMAL(18,3)"),
            ("INTEGER[] AS a", "INTEGER[]"),
            ("INTEGER[3][] ", "INTEGER[3][]"),
            ("MAP(VARCHAR, INTEGER)[]", "MAP(VARCHAR, INTEGER)[]"),
            ("STRUCT(a INTEGER, b VARCHAR) AS s", "STRUCT(a INTEGER, b VARCHAR)"),
            ("TIMESTAMP WITH TIME ZONE, x", "TIMESTAMP WITH TIME ZONE"),
            ("TIME WITH TIME ZONE]", "TIME WITH TIME ZONE"),
            ("TIME WITH TIME ZONE[], x", "TIME WITH TIME ZONE[]"),
            ("TIMESTAMP WITH TIME ZONE[4] AS t", "TIMESTAMP WITH TIME ZONE[4]"),
            ("TIMESTAMP DESC", "TIMESTAMP"),
            ("\"NULL\" AS n", "\"NULL\""),
        ] {
            let end = type_extent(text, 0);
            assert_eq!(&text[..end], expected, "wrong extent in {text}");
            LogicalType::parse(expected)
                .unwrap_or_else(|e| panic!("{expected} does not parse: {e}"));
        }
    }

    /// A field name inside a struct that needs quoting can hold a bracket, and the extent scanner
    /// counting it would end the type in the middle of itself.
    #[test]
    fn a_quoted_field_name_does_not_end_the_type_early() {
        let text = "STRUCT(\"a)b\" INTEGER) AS s";
        let end = type_extent(text, 0);
        assert_eq!(&text[..end], "STRUCT(\"a)b\" INTEGER)");
    }

    #[test]
    fn a_constant_ends_at_the_colon_pair_that_types_it() {
        for (text, expected) in [
            ("5::INTEGER", "5"),
            ("-5::INTEGER", "-5"),
            ("''::VARCHAR", "''"),
            ("'a::b'::VARCHAR", "'a::b'"),
            ("'it''s'::VARCHAR", "'it''s'"),
            ("{1, 2}::INTEGER[]", "{1, 2}"),
            ("{{1}, {2}}::INTEGER[][]", "{{1}, {2}}"),
            ("X'00ff'::BLOB", "X'00ff'"),
            ("NULL::VARCHAR", "NULL"),
        ] {
            let end = literal_extent(text, 0);
            assert_eq!(&text[..end], expected, "wrong extent in {text}");
        }
    }

    #[test]
    fn a_decimal_reads_back_at_its_own_scale() {
        assert_eq!(
            read_decimal("12.34", 6, 2).unwrap(),
            Value::Decimal { unscaled: 1234, width: 6, scale: 2 }
        );
        assert_eq!(
            read_decimal("-0.005", 6, 3).unwrap(),
            Value::Decimal { unscaled: -5, width: 6, scale: 3 }
        );
        assert_eq!(
            read_decimal("1234", 6, 0).unwrap(),
            Value::Decimal { unscaled: 1234, width: 6, scale: 0 }
        );
    }

    /// The digits after the point have to be exactly the scale. `1.5::DECIMAL(6,2)` is a hundred
    /// times off from `1.50::DECIMAL(6,2)` and there is no reading of it that is obviously right,
    /// so it is rejected rather than guessed at.
    #[test]
    fn a_decimal_with_the_wrong_number_of_digits_is_rejected() {
        assert!(read_decimal("1.5", 6, 2).is_err());
        assert!(read_decimal("1.500", 6, 2).is_err());
        assert!(read_decimal("15", 6, 2).is_err());
        assert!(read_decimal("1.5", 6, 0).is_err());
    }

    #[test]
    fn a_string_gives_its_quotes_and_escapes_back() {
        assert_eq!(read_string("''").unwrap(), "");
        assert_eq!(read_string("'it''s'").unwrap(), "it's");
        assert_eq!(read_string("'a\\\\b'").unwrap(), "a\\b");
        assert_eq!(read_string("'one\\x0atwo'").unwrap(), "one\ntwo");
        assert!(read_string("'").is_err());
        assert!(read_string("no quotes").is_err());
    }

    #[test]
    fn a_blob_is_pairs_of_hex_digits() {
        assert_eq!(read_blob("X''").unwrap(), Vec::<u8>::new());
        assert_eq!(read_blob("X'00ff10'").unwrap(), vec![0x00, 0xff, 0x10]);
        assert!(read_blob("X'0'").is_err(), "an odd number of digits is not a byte string");
        assert!(read_blob("X'zz'").is_err());
    }

    #[test]
    fn a_braced_list_splits_at_the_top_level_only() {
        assert_eq!(read_braced("{}").unwrap(), Vec::<&str>::new());
        assert_eq!(read_braced("{1}").unwrap(), vec!["1"]);
        assert_eq!(read_braced("{1, 2}").unwrap(), vec!["1", "2"]);
        assert_eq!(read_braced("{{1, 2}, {3}}").unwrap(), vec!["{1, 2}", "{3}"]);
        assert_eq!(read_braced("{'a,b', 'c'}").unwrap(), vec!["'a,b'", "'c'"]);
        assert!(read_braced("1, 2").is_err());
    }

    #[test]
    fn a_keyword_needs_a_word_boundary() {
        let mut c = Cursor::new(" ALLOWED");
        assert!(!c.eat_word("ALL"), "ALL should not match the front of ALLOWED");
        assert!(c.eat_word("ALLOWED"));
        let mut c = Cursor::new(" all ");
        assert!(c.eat_word("ALL"), "keywords are case insensitive");
    }

    #[test]
    fn an_odd_indent_is_an_error_and_says_so() {
        let message = Plan::parse("Filter x\n   Dummy\n").unwrap_err().to_string();
        assert!(message.contains("whole number of levels"), "unhelpful message: {message}");
    }

    #[test]
    fn a_tab_is_an_error_rather_than_a_guess() {
        let message = Plan::parse("Filter x\n\tDummy\n").unwrap_err().to_string();
        assert!(message.contains("tab"), "unhelpful message: {message}");
    }

    #[test]
    fn an_unknown_operator_names_itself() {
        let message = Plan::parse("Frobnicate\n").unwrap_err().to_string();
        assert!(message.contains("Frobnicate"), "unhelpful message: {message}");
    }

    #[test]
    fn a_missing_child_is_an_error_rather_than_a_plan_with_a_hole() {
        let message = Plan::parse("Filter TRUE::BOOLEAN\n").unwrap_err().to_string();
        assert!(message.contains("expected an operator"), "unhelpful message: {message}");
    }

    #[test]
    fn a_second_root_is_an_error() {
        let message = Plan::parse("Dummy\nDummy\n").unwrap_err().to_string();
        assert!(message.contains("past the end"), "unhelpful message: {message}");
    }

    #[test]
    fn text_left_over_on_a_line_is_an_error() {
        let message = Plan::parse("Dummy nonsense\n").unwrap_err().to_string();
        assert!(message.contains("left over"), "unhelpful message: {message}");
    }

    #[test]
    fn an_empty_plan_is_not_a_plan() {
        assert!(Plan::parse("").is_err());
        assert!(Plan::parse("\n\n  \n").is_err());
    }

    /// The reader has to reject what the validator rejects, or a hand-written dump becomes a way
    /// to build a plan nobody could build through the arena.
    #[test]
    fn the_reader_runs_the_plan_invariant() {
        let message = Plan::parse("Filter 1::INTEGER\n  Dummy\n").unwrap_err().to_string();
        assert!(message.contains("BOOLEAN"), "unhelpful message: {message}");
    }

    #[test]
    fn a_dependent_join_round_trips_with_its_correlation_visible() {
        let text = concat!(
            "DependentJoin SINGLE on=[]\n",
            "  Values #0 [x::INTEGER] rows=[[1::INTEGER]]\n",
            "  Project #1 [#0.0::INTEGER AS x]\n",
            "    Dummy\n",
        );
        let plan = Plan::parse(text).expect("the dependent join reads");
        assert!({ (plan.node(plan.root())).is::<logical::DependentJoin>() });
        assert_eq!(plan.to_string(), text);
    }

    /// The printer quotes a function whose name is a reserved word. If that quoting did not buy a
    /// different reading here it would be quoting for nothing, and a function called `cast` would
    /// come back as a cast with the wrong number of operands.
    #[test]
    fn a_quoted_reserved_word_is_a_function_and_not_syntax() {
        for reserved in RESERVED {
            let text = format!("Project #1 [\"{reserved}\"(1::INTEGER)::INTEGER AS a]\n  Dummy\n");
            let plan = Plan::parse(&text).unwrap_or_else(|e| panic!("{text} does not read: {e}"));
            assert!(plan.is_expr::<ConstantExpr>(0));
            assert!(plan.is_expr::<FunctionExpr>(1), "{reserved} became syntax");
            assert_eq!(plan.to_string(), text);
        }
    }

    #[test]
    fn an_unquoted_cast_is_syntax_and_not_a_function() {
        let text = "Project #1 [CAST(1::INTEGER)::BIGINT AS a]\n  Dummy\n";
        let plan = Plan::parse(text).expect("a cast reads back");
        assert!(matches!(plan.expr_as::<CastExpr>(1), Some(CastExpr { try_cast: false, .. })));
        assert_eq!(plan.to_string(), text);
    }

    /// `FILTER` and `DISTINCT` stand where an argument could stand, so a function of the same name
    /// in argument position is the case that tells whether the keyword check is precise enough.
    #[test]
    fn a_function_called_filter_in_argument_position_is_a_call() {
        let text = "Aggregate #1 groups=[] aggregates=[sum(filter(1::INTEGER)::INTEGER)::HUGEINT]\n  Dummy\n";
        let plan = Plan::parse(text).expect("an argument called filter reads back");
        assert_eq!(plan.to_string(), text);
    }

    #[test]
    fn an_aggregate_with_no_arguments_can_still_have_a_filter() {
        let text = "Aggregate #1 groups=[] aggregates=[count_star(FILTER TRUE::BOOLEAN)::BIGINT]\n  Dummy\n";
        let plan = Plan::parse(text).expect("count(*) FILTER (WHERE p) is a real query");
        assert_eq!(plan.to_string(), text);
    }

    #[test]
    fn a_name_that_is_not_a_plain_identifier_is_quoted_by_the_printer_and_read_here() {
        let mut c = Cursor::new("\"say \"\"hi\"\"\" rest");
        assert_eq!(read_identifier(&mut c).unwrap(), "say \"hi\"");
        assert_eq!(c.rest(), " rest");
        assert!(!is_plain_identifier("say \"hi\""));
    }
}
