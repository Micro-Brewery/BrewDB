//! The physical plan the compiled engine runs, per `docs/specs/compiler/04-the-physical-plan.md`.
//!
//! [`lower_physical`] reads a [`PhysicalPlan`] and either returns the same query as a [`Rel`] tree or
//! says why it will not, as a [`Refusal`] the router logs before it hands the query to the first
//! engine. The tree is smaller than the plan on purpose. A column is a position in the input's
//! output rather than a binding, a constant is a [`Value`] rather than a reference into a pool, and
//! everything the generator cannot translate yet is refused here, so that the crates above never
//! meet a node or a type they would have to refuse halfway through writing code for it.
//!
//! What C1 accepts is what ClickBench needs: scans, filters, projections, grouped and ungrouped
//! aggregates, sorts, top N and limits, literal rows, and the late materialisation fetch, plus the
//! inner equi-join of section 10.5 that the join benchmarks need first. Every other node is a
//! refusal that names it, which is how the refusal log says what C2 has to add.

use std::fmt;

pub use brew_physical_planner::BuildSide;

use brew_common::{Field, LogicalType, PhysicalType, Value};
use brew_expr::{
    AggregateExpr, BoundExprVisitor, CaseExpr, CastExpr, ColumnBinding, ColumnExpr, CompareExpr,
    CompareOp, ConjunctionExpr, ConjunctionOp, ConstantExpr, ExprAccess, ExprRef, Expression,
    FunctionExpr, InputExpr, LambdaExpr, LambdaParamExpr, Slice, WindowExpr,
};
use brew_physical_planner::{
    self as physical, Bound, JoinKind, NodeRef, PhysicalNodeId, PhysicalPlan, TableReference,
};

/// Why the compiled engine will not run a query.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    /// What was refused, for grouping the log: a node kind, a function name or a type.
    pub what: String,
    /// The sentence the log prints.
    pub why: String,
}

impl Refusal {
    /// A refusal of `what` because of `why`.
    pub fn new(what: impl Into<String>, why: impl Into<String>) -> Refusal {
        Refusal { what: what.into(), why: why.into() }
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.what, self.why)
    }
}

/// A result of lowering.
pub type Result<T> = std::result::Result<T, Refusal>;

/// One output column of a [`Rel`].
#[derive(Clone, Debug, PartialEq)]
pub struct Column {
    /// The name a result set gives it.
    pub name: String,
    /// Its type.
    pub ty: LogicalType,
}

/// An expression over the columns of one input.
#[derive(Clone, Debug, PartialEq)]
pub struct Expr {
    /// What it computes.
    pub kind: Kind,
    /// The type of the result.
    pub ty: LogicalType,
}

/// The shapes of [`Expr`].
#[derive(Clone, Debug, PartialEq)]
pub enum Kind {
    /// Column `i` of the input.
    Column(usize),
    /// A constant, possibly null.
    Constant(Value),
    /// A cast to the expression's type.
    Cast {
        /// What is cast.
        input: Box<Expr>,
        /// `TRY_CAST`, which gives null rather than failing.
        try_cast: bool,
    },
    /// A comparison.
    Compare {
        /// Which one.
        op: CompareOp,
        /// The left side.
        left: Box<Expr>,
        /// The right side.
        right: Box<Expr>,
    },
    /// `AND` of the children, with SQL's three valued logic.
    And(Vec<Expr>),
    /// `OR` of the children, with SQL's three valued logic.
    Or(Vec<Expr>),
    /// A scalar function by the name the binder gave it.
    Registered { function: brew_expr::function::BoundFunction, args: Vec<Expr> },
    Function {
        /// The name, such as `+`, `~~` or `regexp_replace`.
        name: String,
        /// The arguments.
        args: Vec<Expr>,
    },
    /// `CASE WHEN ... THEN ... ELSE ... END`.
    Case {
        /// The arms in order, each a condition and a result.
        arms: Vec<(Expr, Expr)>,
        /// The `ELSE`, null when there is none.
        otherwise: Option<Box<Expr>>,
    },
}

impl Expr {
    /// Column `i` of type `ty`.
    #[must_use]
    pub fn column(i: usize, ty: LogicalType) -> Expr {
        Expr { kind: Kind::Column(i), ty }
    }

    /// Calls `f` on every direct child.
    pub fn children(&self, mut f: impl FnMut(&Expr)) {
        match &self.kind {
            Kind::Column(_) | Kind::Constant(_) => {}
            Kind::Cast { input, .. } => f(input),
            Kind::Compare { left, right, .. } => {
                f(left);
                f(right);
            }
            Kind::And(c)
            | Kind::Or(c)
            | Kind::Registered { args: c, .. }
            | Kind::Function { args: c, .. } => c.iter().for_each(f),
            Kind::Case { arms, otherwise } => {
                for (w, t) in arms {
                    f(w);
                    f(t);
                }
                if let Some(o) = otherwise {
                    f(o);
                }
            }
        }
    }

    /// The same expression with every column `i` replaced by `with[i]`.
    #[must_use]
    pub fn substitute(&self, with: &[Expr]) -> Expr {
        let sub = |e: &Expr| Box::new(e.substitute(with));
        let kind = match &self.kind {
            Kind::Column(i) => return with[*i].clone(),
            Kind::Constant(v) => Kind::Constant(v.clone()),
            Kind::Cast { input, try_cast } => Kind::Cast { input: sub(input), try_cast: *try_cast },
            Kind::Compare { op, left, right } => {
                Kind::Compare { op: *op, left: sub(left), right: sub(right) }
            }
            Kind::And(c) => Kind::And(c.iter().map(|e| e.substitute(with)).collect()),
            Kind::Or(c) => Kind::Or(c.iter().map(|e| e.substitute(with)).collect()),
            Kind::Registered { function, args } => Kind::Registered {
                function: function.clone(),
                args: args.iter().map(|e| e.substitute(with)).collect(),
            },
            Kind::Function { name, args } => Kind::Function {
                name: name.clone(),
                args: args.iter().map(|e| e.substitute(with)).collect(),
            },
            Kind::Case { arms, otherwise } => Kind::Case {
                arms: arms.iter().map(|(w, t)| (w.substitute(with), t.substitute(with))).collect(),
                otherwise: otherwise.as_ref().map(|o| sub(o)),
            },
        };
        Expr { kind, ty: self.ty.clone() }
    }

    /// The columns the expression reads, each once, in the order first read.
    #[must_use]
    pub fn columns(&self) -> Vec<usize> {
        let mut out = Vec::new();
        self.collect(&mut out);
        out
    }

    fn collect(&self, out: &mut Vec<usize>) {
        if let Kind::Column(i) = self.kind
            && !out.contains(&i)
        {
            out.push(i);
        }
        self.children(|c| c.collect(out));
    }
}

/// One aggregate call.
#[derive(Clone, Debug, PartialEq)]
pub struct Aggregate {
    /// The function, such as `count_star`, `sum` or `min`.
    pub name: String,
    /// The arguments.
    pub args: Vec<Expr>,
    /// `DISTINCT`.
    pub distinct: bool,
    /// `FILTER (WHERE ...)`.
    pub filter: Option<Expr>,
    /// The result type.
    pub ty: LogicalType,
}

/// One ordering key.
#[derive(Clone, Debug, PartialEq)]
pub struct Key {
    /// What is ordered by.
    pub expr: Expr,
    /// `DESC`.
    pub descending: bool,
    /// `NULLS FIRST`.
    pub nulls_first: bool,
}

/// A relational operator of the physical plan. Every operator's output is a list of columns, and
/// an expression above it names them by position.
#[derive(Clone, Debug, PartialEq)]
pub enum Rel {
    /// A base table, read by the node of the original plan so the driver can ask the storage layer
    /// for its chunks.
    Scan {
        /// Physical occurrence retained for the scan driver, including rewritten predicates.
        physical: PhysicalNodeId,
        /// The `TableScan` node in the plan.
        node: NodeRef,
        /// Structured catalog/schema/table identifier.
        table_ref: TableReference,
        /// The table, for messages.
        table: String,
        /// The columns the scan produces.
        columns: Vec<Column>,
    },
    /// Literal rows.
    Values {
        /// The rows.
        rows: Vec<Vec<Value>>,
        /// The columns.
        columns: Vec<Column>,
    },
    /// Keeps the rows where the predicate is true.
    Filter {
        /// The input.
        input: Box<Rel>,
        /// The predicate.
        predicate: Expr,
    },
    /// New columns computed from the input's.
    Project {
        /// The input.
        input: Box<Rel>,
        /// The expressions.
        exprs: Vec<Expr>,
        /// The output columns.
        columns: Vec<Column>,
    },
    /// Grouping. The output is the groups and then the aggregates.
    Aggregate {
        /// The input.
        input: Box<Rel>,
        /// The group expressions.
        groups: Vec<Expr>,
        /// The aggregate calls.
        aggregates: Vec<Aggregate>,
        /// The output columns.
        columns: Vec<Column>,
        /// Whether the one key arrives in runs, from the plan's `aggregate_cluster` pass.
        runs: Option<Runs>,
    },
    /// All the rows in order.
    Sort {
        /// The input.
        input: Box<Rel>,
        /// The keys, first key first.
        keys: Vec<Key>,
    },
    /// The first `count` rows in order after skipping `offset`.
    TopN {
        /// The input.
        input: Box<Rel>,
        /// The keys, first key first.
        keys: Vec<Key>,
        /// How many rows.
        count: u64,
        /// How many to skip.
        offset: u64,
    },
    /// Some of the rows, in the order they arrive.
    Limit {
        /// The input.
        input: Box<Rel>,
        /// How many rows, all of them when `None`.
        count: Option<u64>,
        /// How many to skip.
        offset: u64,
    },
    /// Whole rows of a table read back by ordinal, the top half of late materialisation.
    Fetch {
        /// The input, which carries the ordinals.
        input: Box<Rel>,
        /// The `Fetch` node in the plan.
        node: NodeRef,
        /// Structured catalog/schema/table identifier for the fetched table.
        table_ref: TableReference,
        /// The ordinal, over the input.
        row: Expr,
        /// The output columns.
        columns: Vec<Column>,
    },
    /// An equi-join by a hash table, fused into the pipelines per section 10.5 of
    /// `docs/specs/compiler/10-joins.md`: the build side fills the table and the other side probes it
    /// inline. The output of an inner join is the left columns and then the right ones, whichever
    /// side builds, and that of a semi or anti join is the left columns.
    Join {
        /// The left input.
        left: Box<Rel>,
        /// The right input.
        right: Box<Rel>,
        /// Which input fills the table.
        build: BuildSide,
        /// Which left rows come out: every match, or each row once when it has a match or when
        /// it has none.
        kind: JoinType,
        /// The equalities, each a key over the left input's columns and one over the right
        /// input's, both of the same type. There is at least one.
        keys: Vec<(Expr, Expr)>,
        /// The rest of the condition, over the left columns and then the right ones, all of which
        /// must be true.
        residual: Vec<Expr>,
        /// The output columns.
        columns: Vec<Column>,
    },
}

/// Which left rows a hash join lets through.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinType {
    /// Each left row once per right row it matches, paired with it.
    Inner,
    /// Each left row with at least one match, once.
    Semi,
    /// Each left row with no match, including one with a null key.
    Anti,
}

impl JoinType {
    /// The spelling the refusals and `EXPLAIN` use.
    #[must_use]
    pub fn keyword(self) -> &'static str {
        match self {
            JoinType::Inner => "INNER",
            JoinType::Semi => "SEMI",
            JoinType::Anti => "ANTI",
        }
    }
}

/// How the rows of an aggregate's one key arrive, when the store says each value's rows are one
/// run, so a group is finished once the key moves past it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Runs {
    /// The key never goes down, which the driver checks a morsel at a time.
    Ascending,
    /// Each value's rows are together, the runs in no order.
    Grouped,
}

impl Rel {
    /// The output columns.
    #[must_use]
    pub fn columns(&self) -> &[Column] {
        match self {
            Rel::Scan { columns, .. }
            | Rel::Values { columns, .. }
            | Rel::Project { columns, .. }
            | Rel::Aggregate { columns, .. }
            | Rel::Fetch { columns, .. }
            | Rel::Join { columns, .. } => columns,
            Rel::Filter { input, .. }
            | Rel::Sort { input, .. }
            | Rel::TopN { input, .. }
            | Rel::Limit { input, .. } => input.columns(),
        }
    }

    /// The operator's name, as `EXPLAIN` prints it.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Rel::Scan { .. } => "Scan",
            Rel::Values { .. } => "Values",
            Rel::Filter { .. } => "Filter",
            Rel::Project { .. } => "Project",
            Rel::Aggregate { .. } => "Aggregate",
            Rel::Sort { .. } => "Sort",
            Rel::TopN { .. } => "TopN",
            Rel::Limit { .. } => "Limit",
            Rel::Fetch { .. } => "Fetch",
            Rel::Join { .. } => "HashJoin",
        }
    }
}

/// Whether the compiled engine has a representation for values of `ty`.
///
/// A fixed width number, a boolean, a date or time kept as a number, or a string. An enum is a
/// number in storage and a label in every comparison, and an interval and a UUID have orderings of
/// their own, so those are refused until the generator knows them.
#[must_use]
pub fn supported(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Enum(_)
        | LogicalType::Uuid
        | LogicalType::TimeTz
        | LogicalType::Bit
        | LogicalType::BigNum
        | LogicalType::Variant
        | LogicalType::Interval => false,
        other => matches!(
            other.physical(),
            PhysicalType::Bool
                | PhysicalType::Int8
                | PhysicalType::Int16
                | PhysicalType::Int32
                | PhysicalType::Int64
                | PhysicalType::Int128
                | PhysicalType::UInt8
                | PhysicalType::UInt16
                | PhysicalType::UInt32
                | PhysicalType::UInt64
                | PhysicalType::UInt128
                | PhysicalType::Float32
                | PhysicalType::Float64
                | PhysicalType::Varlen
        ),
    }
}

/// The aggregates the generator has an accumulator for.
pub const AGGREGATES: &[&str] = &["count_star", "count", "sum", "avg", "min", "max", "any_value"];

/// Lowers an optimized logical plan in unit tests by planning it through `brew_physical_planner`.
#[cfg(test)]
pub(crate) fn lower(plan: &brew_logical_planner::Plan) -> Result<Rel> {
    let physical = brew_physical_planner::plan_physical(plan, plan.root())
        .map_err(|err| Refusal::new(plan.node(plan.root()).keyword(), err.message().to_owned()))?;
    lower_physical(&physical, plan)
}

/// Lowers a validated [`PhysicalPlan`] into the compiled engine's [`Rel`] tree, or refuses it.
///
/// # Errors
///
/// A [`Refusal`] naming the first physical operator, type, or expression the compiled engine does
/// not run.
pub fn lower_physical(physical: &PhysicalPlan, expressions: &dyn ExprAccess) -> Result<Rel> {
    lower_at(physical, expressions, physical.root_id())
}

pub(crate) fn lower_at(
    physical: &PhysicalPlan,
    expressions: &dyn ExprAccess,
    root: PhysicalNodeId,
) -> Result<Rel> {
    let (rel, _) = Lower { expressions, physical }.node(root)?;
    Ok(rel)
}

struct Lower<'a> {
    expressions: &'a dyn ExprAccess,
    physical: &'a PhysicalPlan,
}

impl Lower<'_> {
    fn schema_columns(fields: &[Field]) -> Result<Vec<Column>> {
        let mut out = Vec::with_capacity(fields.len());
        for f in fields {
            check_type(&f.ty)?;
            out.push(Column { name: f.name.clone(), ty: f.ty.clone() });
        }
        Ok(out)
    }

    // A parent resolves columns against the physical output of this occurrence.
    // Rel owns the result names and types, but never assigns column identities.
    fn node(&self, at: PhysicalNodeId) -> Result<(Rel, &[ColumnBinding])> {
        let expressions = self.expressions;
        let invalid =
            |err: brew_common::Error| Refusal::new("PhysicalPlan", err.message().to_owned());
        let operator = self.physical.operator(at).map_err(invalid)?;
        let input_id = |port| self.physical.input_id(at, port).map_err(invalid);
        let logical_ref = operator.logical;
        let node = operator.node.as_ref();

        let output = operator.output();
        let rel = if let Some(scan) = node.downcast_ref::<physical::TableScan>() {
            let Some(table_ref) = scan.catalog_source() else {
                return Err(Refusal::new(
                    "Scan",
                    "external TableScanner scans execute on the vectorized backend",
                ));
            };
            let columns = Self::schema_columns(output.fields())?;
            let table = format!("{}.{}.{}", table_ref.catalog, table_ref.schema, table_ref.table);
            let input = Rel::Scan {
                physical: at,
                node: logical_ref,
                table_ref: table_ref.clone(),
                table,
                columns,
            };
            if let Some(filter) = &scan.predicate {
                let view = filter.inputs.expressions(expressions);
                let predicate = self.expr_in(&view, filter.predicate, output.bindings())?;
                Rel::Filter { input: Box::new(input), predicate }
            } else {
                input
            }
        } else if node.downcast_ref::<physical::Dummy>().is_some() {
            Rel::Values { rows: vec![Vec::new()], columns: Vec::new() }
        } else if let Some(values) = node.downcast_ref::<physical::Values>() {
            let columns = Self::schema_columns(output.fields())?;
            let width = columns.len();
            let mut out = Vec::new();
            if width == 0 {
                out.resize_with(values.rows.len as usize, Vec::new);
            } else {
                for row in values.exprs.chunks(width) {
                    let mut row_values = Vec::with_capacity(width);
                    for &e in row {
                        match expressions.expression(e).downcast_ref::<ConstantExpr>() {
                            Some(&ConstantExpr { value: v }) => {
                                row_values.push(expressions.value(v).clone())
                            }
                            None => {
                                return Err(Refusal::new(
                                    "Values",
                                    "a row holds an expression rather than a constant",
                                ));
                            }
                        }
                    }
                    out.push(row_values);
                }
            }
            Rel::Values { rows: out, columns }
        } else if let Some(filter) = node.downcast_ref::<physical::Filter>() {
            let (input, bindings) = self.node(input_id(0)?)?;
            let view = filter.bindings.expressions(expressions);
            let predicate = self.expr_in(&view, filter.predicate, bindings)?;
            Rel::Filter { input: Box::new(input), predicate }
        } else if let Some(project) = node.downcast_ref::<physical::Project>() {
            let (input, bindings) = self.node(input_id(0)?)?;
            let view = project.bindings.expressions(expressions);
            let mut out = Vec::with_capacity(project.exprs.len());
            let mut columns = Vec::with_capacity(project.exprs.len());
            for (e, field) in project.exprs.iter().zip(output.fields()) {
                let e = self.expr_in(&view, *e, bindings)?;
                columns.push(Column { name: field.name.clone(), ty: e.ty.clone() });
                out.push(e);
            }
            Rel::Project { input: Box::new(input), exprs: out, columns }
        } else if let Some(agg) = node.downcast_ref::<physical::Aggregate>() {
            let (input, bindings) = self.node(input_id(0)?)?;
            let (groups, calls) = agg
                .effective_expressions()
                .map_err(|err| Refusal::new("Aggregate", err.message().to_owned()))?;
            let mut columns = Vec::new();
            let mut gs = Vec::new();
            for (i, g) in groups.iter().enumerate() {
                let g = self.expr(*g, bindings)?;
                let name = match g.kind {
                    Kind::Column(c) => input.columns()[c].name.clone(),
                    _ => format!("group{i}"),
                };
                columns.push(Column { name, ty: g.ty.clone() });
                gs.push(g);
            }
            let mut aggs = Vec::new();
            for a in calls {
                let item = self.aggregate(*a, bindings)?;
                columns.push(Column { name: format!("{}()", item.name), ty: item.ty.clone() });
                aggs.push(item);
            }
            let runs = agg.has_clustered_input(expressions).then_some(if agg.grouped {
                Runs::Grouped
            } else {
                Runs::Ascending
            });
            Rel::Aggregate { input: Box::new(input), groups: gs, aggregates: aggs, columns, runs }
        } else if let Some(sort) = node.downcast_ref::<physical::Sort>() {
            let (input, bindings) = self.node(input_id(0)?)?;
            let keys = self.keys(sort.effective_keys(expressions), bindings)?;
            Rel::Sort { input: Box::new(input), keys }
        } else if let Some(top) = node.downcast_ref::<physical::TopN>() {
            let (input, bindings) = self.node(input_id(0)?)?;
            let keys = self.keys(top.effective_keys(expressions), bindings)?;
            Rel::TopN { input: Box::new(input), keys, count: top.count, offset: top.offset }
        } else if let Some(limit) = node.downcast_ref::<physical::Limit>() {
            let count = match limit.count {
                Bound::All => None,
                Bound::Rows(n) => Some(n),
                Bound::Read(_) => {
                    return Err(Refusal::new("Limit", "the count is read from a subquery"));
                }
            };
            let offset = match limit.offset {
                Bound::All => return Err(Refusal::new("Limit", "an offset of ALL")),
                Bound::Rows(n) => n,
                Bound::Read(_) => {
                    return Err(Refusal::new("Limit", "the offset is read from a subquery"));
                }
            };
            let (input, _) = self.node(input_id(0)?)?;
            Rel::Limit { input: Box::new(input), count, offset }
        } else if let Some(fetch) = node.downcast_ref::<physical::Fetch>() {
            let physical::FetchTarget::Catalog(table_ref) = &fetch.target else {
                return Err(Refusal::new("Fetch", "file row fetch is not compiled"));
            };
            if fetch.keep_input {
                return Err(Refusal::new(
                    "Fetch",
                    "table fetch preserving input columns is not compiled",
                ));
            }
            let columns = Self::schema_columns(output.fields())?;
            let (input, bindings) = self.node(input_id(0)?)?;
            let row = self.expr(fetch.row, bindings)?;
            let table_ref = table_ref.clone();
            Rel::Fetch { input: Box::new(input), node: logical_ref, table_ref, row, columns }
        } else if let Some(join) = node.downcast_ref::<physical::Join>() {
            let kind = match join.kind {
                JoinKind::Inner => JoinType::Inner,
                JoinKind::Semi => JoinType::Semi,
                JoinKind::Anti => JoinType::Anti,
                _ => {
                    return Err(Refusal::new(
                        format!("Join {}", join.kind.keyword()),
                        "only inner, semi and anti joins are compiled so far",
                    ));
                }
            };
            let (left, left_bindings) = self.node(input_id(0)?)?;
            let (right, right_bindings) = self.node(input_id(1)?)?;
            // SEMI and ANTI expose only the left side, but their conditions read both ports.
            let both;
            let (condition_bindings, columns) = match kind {
                JoinType::Inner => {
                    let columns = left.columns().iter().chain(right.columns()).cloned().collect();
                    (output.bindings(), columns)
                }
                JoinType::Semi | JoinType::Anti => {
                    both = [left_bindings, right_bindings].concat();
                    (both.as_slice(), left.columns().to_vec())
                }
            };
            let mut conjuncts = Vec::new();
            for c in &join.exprs {
                flatten(self.expr(*c, condition_bindings)?, &mut conjuncts);
            }
            let (keys, residual) = split(conjuncts, left_bindings.len(), right.columns())?;
            Rel::Join {
                left: Box::new(left),
                right: Box::new(right),
                build: join.build,
                kind,
                keys,
                residual,
                columns,
            }
        } else {
            return Err(Refusal::new(
                node.name(),
                "the compiled engine has no translator for this operator yet",
            ));
        };
        Ok((rel, output.bindings()))
    }

    fn keys(
        &self,
        keys: brew_common::Result<impl ExactSizeIterator<Item = brew_expr::SortKey>>,
        bindings: &[ColumnBinding],
    ) -> Result<Vec<Key>> {
        let keys = keys.map_err(|err| Refusal::new("sort keys", err.message()))?;
        let mut out = Vec::with_capacity(keys.len());
        for k in keys {
            out.push(Key {
                expr: self.expr(k.expr, bindings)?,
                descending: k.descending,
                nulls_first: k.nulls_first,
            });
        }
        Ok(out)
    }

    fn aggregate(&self, at: ExprRef, bindings: &[ColumnBinding]) -> Result<Aggregate> {
        let expressions = self.expressions;
        let Some(&AggregateExpr { name, args, distinct, filter }) =
            expressions.expression(at).downcast_ref::<AggregateExpr>()
        else {
            return Err(Refusal::new(
                "Aggregate",
                "an aggregate list holds something that is not an aggregate",
            ));
        };
        let name = expressions.string(name).to_owned();
        let ty = expressions.expr_type(at).clone();
        check_type(&ty)?;
        if !AGGREGATES.contains(&name.as_str()) {
            return Err(Refusal::new(
                format!("aggregate {name}"),
                "the generator has no accumulator for it",
            ));
        }
        let args = expressions
            .expr_list(args)
            .iter()
            .map(|a| self.expr(*a, bindings))
            .collect::<Result<Vec<_>>>()?;
        if distinct && name != "count" {
            return Err(Refusal::new(
                format!("aggregate {name}"),
                "DISTINCT is only compiled for count",
            ));
        }
        if matches!(name.as_str(), "sum" | "avg")
            && args.first().is_some_and(|a| a.ty.physical() == PhysicalType::Varlen)
        {
            return Err(Refusal::new(format!("aggregate {name}"), "over a string"));
        }
        let filter = filter.map(|f| self.expr(f, bindings)).transpose()?;
        Ok(Aggregate { name, args, distinct, filter, ty })
    }

    fn expr(&self, at: ExprRef, bindings: &[ColumnBinding]) -> Result<Expr> {
        self.expr_in(self.expressions, at, bindings)
    }

    fn expr_in(
        &self,
        view: &dyn ExprAccess,
        at: ExprRef,
        bindings: &[ColumnBinding],
    ) -> Result<Expr> {
        let ty = view.expr_type(at).clone();
        check_type(&ty)?;
        struct LowerExprVisitor<'a> {
            lowerer: &'a Lower<'a>,
            view: &'a dyn ExprAccess,
            bindings: &'a [ColumnBinding],
            out: Option<Result<Kind>>,
        }
        impl LowerExprVisitor<'_> {
            fn list(&self, s: Slice) -> Result<Vec<Expr>> {
                self.view
                    .expr_list(s)
                    .iter()
                    .map(|e| self.lowerer.expr_in(self.view, *e, self.bindings))
                    .collect()
            }
        }
        impl BoundExprVisitor for LowerExprVisitor<'_> {
            fn visit_input(&mut self, node: &InputExpr) {
                self.out = Some(Ok(Kind::Column(node.index as usize)));
            }
            fn visit_column(&mut self, node: &ColumnExpr) {
                self.out = Some(match self.bindings.iter().position(|x| *x == node.binding) {
                    Some(i) => Ok(Kind::Column(i)),
                    None => Err(Refusal::new(
                        "binding",
                        format!(
                            "#{}.{} is not an output of the input",
                            node.binding.table, node.binding.column
                        ),
                    )),
                });
            }
            fn visit_constant(&mut self, node: &ConstantExpr) {
                self.out = Some(Ok(Kind::Constant(self.view.value(node.value).clone())));
            }
            fn visit_cast(&mut self, node: &CastExpr) {
                self.out =
                    Some(self.lowerer.expr_in(self.view, node.input, self.bindings).map(|inner| {
                        Kind::Cast { input: Box::new(inner), try_cast: node.try_cast }
                    }));
            }
            fn visit_compare(&mut self, node: &CompareExpr) {
                self.out = Some((|| {
                    Ok(Kind::Compare {
                        op: node.op,
                        left: Box::new(self.lowerer.expr_in(
                            self.view,
                            node.left,
                            self.bindings,
                        )?),
                        right: Box::new(self.lowerer.expr_in(
                            self.view,
                            node.right,
                            self.bindings,
                        )?),
                    })
                })());
            }
            fn visit_conjunction(&mut self, node: &ConjunctionExpr) {
                self.out = Some(match node.op {
                    ConjunctionOp::And => self.list(node.children).map(Kind::And),
                    ConjunctionOp::Or => self.list(node.children).map(Kind::Or),
                });
            }
            fn visit_function(&mut self, node: &FunctionExpr) {
                self.out = Some((|| {
                    if let Some(function) = self.view.function(node.name) {
                        let function = function.clone();
                        if !function
                            .scalar()
                            .map_err(|e| Refusal::new("registered function", e.to_string()))?
                            .supports_compiled_vcall()
                        {
                            return Err(Refusal::new(
                                &function.descriptor().name,
                                "registered function requires batch execution",
                            ));
                        }
                        return Ok(Kind::Registered { function, args: self.list(node.args)? });
                    }
                    Ok(Kind::Function {
                        name: self.view.string(node.name).to_owned(),
                        args: self.list(node.args)?,
                    })
                })());
            }
            fn visit_aggregate(&mut self, _: &AggregateExpr) {
                self.out =
                    Some(Err(Refusal::new("expression", "an aggregate outside an aggregate list")));
            }
            fn visit_window(&mut self, _: &WindowExpr) {
                self.out = Some(Err(Refusal::new("expression", "a window function")));
            }
            fn visit_case(&mut self, node: &CaseExpr) {
                self.out = Some((|| {
                    let mut out = Vec::new();
                    for arm in self.view.arm_list(node.arms) {
                        out.push((
                            self.lowerer.expr_in(self.view, arm.when, self.bindings)?,
                            self.lowerer.expr_in(self.view, arm.then, self.bindings)?,
                        ));
                    }
                    let otherwise = node
                        .otherwise
                        .map(|o| self.lowerer.expr_in(self.view, o, self.bindings))
                        .transpose()?
                        .map(Box::new);
                    Ok(Kind::Case { arms: out, otherwise })
                })());
            }
            fn visit_lambda(&mut self, _: &LambdaExpr) {
                self.out = Some(Err(Refusal::new("expression", "a lambda")));
            }
            fn visit_lambda_param(&mut self, _: &LambdaParamExpr) {
                self.out = Some(Err(Refusal::new("expression", "a lambda")));
            }
            fn visit_extension(&mut self, _: &dyn Expression) {
                self.out = Some(Err(Refusal::new(
                    "expression",
                    "a kind of expression the generator does not know",
                )));
            }
        }
        let mut visitor = LowerExprVisitor { lowerer: self, view, bindings, out: None };
        view.expression(at).accept(&mut visitor);
        let kind = visitor.out.expect("BoundExprVisitor sets out")?;
        Ok(Expr { kind, ty })
    }
}

fn check_type(ty: &LogicalType) -> Result<()> {
    if supported(ty) || *ty == LogicalType::Null {
        Ok(())
    } else {
        Err(Refusal::new(
            format!("type {ty}"),
            "the compiled engine has no representation for it yet",
        ))
    }
}

/// A join key over the left input and the matching one over the right.
type KeyPair = (Expr, Expr);

/// Adds the conjuncts of `e` to `out`, looking through nested `AND`s.
fn flatten(e: Expr, out: &mut Vec<Expr>) {
    match e.kind {
        Kind::And(children) => children.into_iter().for_each(|c| flatten(c, out)),
        kind => out.push(Expr { kind, ty: e.ty }),
    }
}

/// Splits a join condition over the left columns and then the right ones into the key pairs a
/// hash join looks up by and the rest. An equality is a key when one side reads only left columns
/// and the other only right columns, and both read at least one. The right key is rebased onto the
/// right input's own columns.
fn split(conjuncts: Vec<Expr>, left: usize, right: &[Column]) -> Result<(Vec<KeyPair>, Vec<Expr>)> {
    let side = |e: &Expr| {
        let cs = e.columns();
        if cs.is_empty() {
            None
        } else if cs.iter().all(|&c| c < left) {
            Some(false)
        } else if cs.iter().all(|&c| c >= left) {
            Some(true)
        } else {
            None
        }
    };
    let rebase: Vec<Expr> = (0..left)
        .map(|_| Expr { kind: Kind::Constant(Value::Null), ty: LogicalType::Null })
        .chain(right.iter().enumerate().map(|(i, c)| Expr::column(i, c.ty.clone())))
        .collect();
    let mut keys = Vec::new();
    let mut residual = Vec::new();
    for c in conjuncts {
        if let Kind::Compare { op: CompareOp::Equal, left: a, right: b } = &c.kind {
            let pair = match (side(a), side(b)) {
                (Some(false), Some(true)) => Some((a, b)),
                (Some(true), Some(false)) => Some((b, a)),
                _ => None,
            };
            if let Some((l, r)) = pair {
                if l.ty != r.ty {
                    return Err(Refusal::new(
                        "Join",
                        format!("a key compares {} with {}", l.ty, r.ty),
                    ));
                }
                if matches!(l.ty.physical(), PhysicalType::Float32 | PhysicalType::Float64) {
                    return Err(Refusal::new(
                        "Join",
                        format!(
                            "a key of type {}, which the table would compare by its bits",
                            l.ty
                        ),
                    ));
                }
                keys.push(((**l).clone(), r.substitute(&rebase)));
                continue;
            }
        }
        residual.push(c);
    }
    if keys.is_empty() {
        return Err(Refusal::new("Join", "the condition has no equality between the two sides"));
    }
    Ok((keys, residual))
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_logical_planner::Plan;

    fn lowered(text: &str) -> Result<Rel> {
        let plan = Plan::parse(text).expect("the test plan parses");
        lower(&plan)
    }

    #[test]
    fn a_reduction_is_refused_before_lowering_its_hidden_scan() {
        use brew_logical_planner::{Consistent, Extreme, Leaf, Reducer};
        let mut plan = Plan::parse("TableScan memory.main.t AS t #0 [x::INTEGER]").unwrap();
        let columns = plan.node(plan.root()).catalog_scan().unwrap().columns;
        let reducer = plan.add_reducer(Reducer {
            leaves: vec![Leaf { input: plan.root(), keys: vec![], parent: None }],
            classes: 0,
            extremes: vec![Extreme { leaf: 0, column: 0, max: false, fetch: None }],
        });
        let root = plan.add_node(Consistent { index: 1, columns, reducer });
        plan.set_root(root);
        let physical = physical::plan_physical(&plan, root).unwrap();
        assert_eq!(lower_physical(&physical, &plan).unwrap_err().what, "Consistent");
    }

    #[test]
    fn lowering_borrows_each_physical_output_even_when_a_join_reads_more_columns() {
        for kind in ["INNER", "SEMI", "ANTI"] {
            let plan = Plan::parse(&format!(
                concat!(
                    "Project #5 [#4.1::INTEGER AS m, #4.0::INTEGER AS k]\n",
                    "  Aggregate #4 groups=[#2.1::INTEGER] aggregates=[min(#2.0::INTEGER)::INTEGER]\n",
                    "    Join {} on=[(#2.0::INTEGER = #3.0::INTEGER)::BOOLEAN, ",
                    "(#2.1::INTEGER < #3.1::INTEGER)::BOOLEAN] build=left\n",
                    "      TableFetch memory.main.t row=#0.0::BIGINT #2 [x::INTEGER, y::INTEGER]\n",
                    "        Values #0 [rid::BIGINT] rows=[[0::BIGINT]]\n",
                    "      Values #3 [k::INTEGER, v::INTEGER] rows=[[1::INTEGER, 2::INTEGER]]"
                ),
                kind
            ))
            .unwrap();
            let physical = physical::plan_physical(&plan, plan.root()).unwrap();
            let lower = Lower { expressions: &plan, physical: &physical };
            for (id, operator) in physical.nodes() {
                let (rel, bindings) = lower.node(id).unwrap();
                assert!(std::ptr::eq(bindings, operator.output().bindings()));
                assert_eq!(rel.columns().len(), bindings.len());
                if let Rel::Join { residual, .. } = rel {
                    assert_eq!(residual[0].columns(), [1, 3]);
                    assert_eq!(bindings.len(), if kind == "INNER" { 4 } else { 2 });
                }
            }
        }
    }

    #[test]
    fn a_grouped_count_with_a_filter_and_a_top_n_lowers_to_positions() {
        let rel = lowered(concat!(
            "TopN 10 offset 0 [#2.1::BIGINT DESC NULLS LAST]\n",
            "  Project #2 [#1.0::VARCHAR AS SearchPhrase, #1.1::BIGINT AS c]\n",
            "    Aggregate #1 groups=[#0.0::VARCHAR] aggregates=[count_star()::BIGINT]\n",
            "      Filter (#0.0::VARCHAR <> ''::VARCHAR)::BOOLEAN\n",
            "        TableScan memory.main.hits AS hits #0 [SearchPhrase::VARCHAR]\n",
        ))
        .unwrap();
        let Rel::TopN { input, keys, count: 10, offset: 0 } = &rel else { panic!("{rel:?}") };
        assert_eq!(keys[0].expr.kind, Kind::Column(1));
        assert!(keys[0].descending);
        let names: Vec<_> = rel.columns().iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["SearchPhrase", "c"]);
        let Rel::Project { input, exprs, .. } = &**input else { panic!() };
        assert_eq!(exprs[1].kind, Kind::Column(1));
        let Rel::Aggregate { input, groups, aggregates, .. } = &**input else { panic!() };
        assert_eq!(groups[0].kind, Kind::Column(0));
        assert_eq!(aggregates[0].name, "count_star");
        assert!(matches!(&**input, Rel::Filter { .. }));
    }

    #[test]
    fn an_operator_without_a_translator_is_refused_by_name() {
        let refused = lowered(concat!(
            "Distinct on=[]\n",
            "  TableScan memory.main.a AS a #0 [x::INTEGER]\n",
        ));
        match refused {
            Err(r) => assert_eq!(r.what, "Distinct"),
            Ok(rel) => panic!("{rel:?} was accepted"),
        }
    }

    #[test]
    fn an_inner_equi_join_splits_its_condition_into_keys_and_the_rest() {
        let rel = lowered(concat!(
            "Join INNER on=[(#0.0::INTEGER = #1.1::INTEGER)::BOOLEAN, ",
            "(#1.0::VARCHAR = #0.1::VARCHAR)::BOOLEAN, (#0.0::INTEGER < #1.1::INTEGER)::BOOLEAN] ",
            "build=left\n",
            "  TableScan memory.main.l AS l #0 [a::INTEGER, s::VARCHAR]\n",
            "  TableScan memory.main.r AS r #1 [s::VARCHAR, b::INTEGER]\n",
        ))
        .unwrap();
        let Rel::Join { keys, residual, build, columns, .. } = &rel else { panic!("{rel:?}") };
        assert_eq!(*build, BuildSide::Left);
        assert_eq!(columns.len(), 4);
        let pairs: Vec<_> = keys.iter().map(|(l, r)| (l.columns(), r.columns())).collect();
        assert_eq!(pairs, [(vec![0], vec![1]), (vec![1], vec![0])]);
        assert_eq!(residual.len(), 1);
        assert_eq!(residual[0].columns(), [0, 3]);
        assert_eq!(rel.name(), "HashJoin");
    }

    #[test]
    fn a_semi_join_keeps_the_left_columns_and_a_residual_over_both() {
        let rel = lowered(concat!(
            "Join SEMI on=[(#0.0::INTEGER = #1.1::INTEGER)::BOOLEAN, ",
            "(#0.1::VARCHAR <> #1.0::VARCHAR)::BOOLEAN]\n",
            "  TableScan memory.main.l AS l #0 [a::INTEGER, s::VARCHAR]\n",
            "  TableScan memory.main.r AS r #1 [s::VARCHAR, b::INTEGER]\n",
        ))
        .unwrap();
        let Rel::Join { kind, residual, columns, .. } = &rel else { panic!("{rel:?}") };
        assert_eq!(*kind, JoinType::Semi);
        assert_eq!(columns.len(), 2);
        assert_eq!(residual[0].columns(), [1, 2]);
    }

    #[test]
    fn joins_the_generator_cannot_run_are_refused_with_a_reason() {
        let what = |text: &str| lowered(text).map(|r| format!("{r:?}")).unwrap_err().what;
        let scans = concat!(
            "  TableScan memory.main.l AS l #0 [a::INTEGER, f::DOUBLE]\n",
            "  TableScan memory.main.r AS r #1 [a::INTEGER, f::DOUBLE]\n",
        );
        let left = format!("Join LEFT on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN]\n{scans}");
        assert_eq!(what(&left), "Join LEFT");
        let theta = format!("Join INNER on=[(#0.0::INTEGER < #1.0::INTEGER)::BOOLEAN]\n{scans}");
        assert_eq!(what(&theta), "Join");
        let float = format!("Join INNER on=[(#0.1::DOUBLE = #1.1::DOUBLE)::BOOLEAN]\n{scans}");
        assert_eq!(what(&float), "Join");
    }

    #[test]
    fn substitution_replaces_columns_with_expressions() {
        let x = Expr::column(0, LogicalType::Integer);
        let plus = Expr {
            kind: Kind::Function { name: "+".into(), args: vec![x.clone(), x] },
            ty: LogicalType::Integer,
        };
        let with = [Expr::column(3, LogicalType::Integer)];
        let out = plus.substitute(&with);
        assert_eq!(out.columns(), [3]);
    }
}
