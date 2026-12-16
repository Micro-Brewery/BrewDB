//! Vectorized `EXPLAIN` and `EXPLAIN ANALYZE` operators.
//!
//! Follows the DuckDB / DataFusion operator split with zero engine callback:
//! - Plain `EXPLAIN` (`!analyze`): formats the plan at build time into a static [`ExplainChunks`]
//!   leaf source.
//! - `EXPLAIN ANALYZE` (`analyze`): lowers the child physical plan directly into upstream pipelines
//!   terminated by [`ExplainAnalyzeSink`] (draining rows without full materialization and counting
//!   serialized wire bytes when PostgreSQL `SERIALIZE` is requested), followed by
//!   [`ExplainAnalyzeSource`] which reads the child [`Report`] and emits the formatted output.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use crate::{Explain as PhysicalExplain, PhysicalPlan};
use brew_common::metrics::{Document, Report};
use brew_common::seam::Settings;
use brew_common::{LogicalType, Memory, Result, Session, Value};
use brew_logical_planner::explain::{
    ExplainColumns, ExplainInput, ExplainOutput, ExplainRun, Options as PostgresOptions, Seams,
    Serialize as PostgresSerialize, Statistics, format_explain, record_estimates,
};
use brew_logical_planner::optimizer::pass::Context as OptimizerContext;
use brew_logical_planner::{self as logical, NodeRef, Plan};
use brew_pipeline::{GlobalSourceState, Lease, Morsel, Progress, Sink};
use brew_storage::TableResolver;
use brew_vector::{Chunk, VECTOR_SIZE, Vector};

/// Read-only planning phase timings and optimizer context passed to `physical::Explain`.
#[derive(Debug, Clone, Copy)]
pub struct ExplainMetadata<'a> {
    /// Optimizer pass context holding cardinality facts and pass decisions.
    pub context: &'a OptimizerContext,
    /// Parse phase duration in nanoseconds.
    pub parse_ns: u64,
    /// Bind phase duration in nanoseconds.
    pub bind_ns: u64,
    /// Rewrite phase duration in nanoseconds.
    pub rewrite_ns: u64,
    /// Optimize phase duration in nanoseconds.
    pub optimize_ns: u64,
}

impl ExplainMetadata<'_> {
    /// Total planning duration across parse, bind, rewrite, and optimize phases.
    #[must_use]
    pub const fn planning_ns(&self) -> u64 {
        self.parse_ns
            .saturating_add(self.bind_ns)
            .saturating_add(self.rewrite_ns)
            .saturating_add(self.optimize_ns)
    }
}

use crate::register::registries;

use brew_expr::BoundSchema;

/// Pre-resolved full table column types keyed by `(catalog, schema, table)`.
pub type TableColumnMap = HashMap<(String, String, String), Vec<LogicalType>>;

/// Static leaf source yielding pre-formatted `EXPLAIN` chunks built during pipeline construction.
#[derive(Debug)]
pub struct ExplainChunks {
    schema: BoundSchema,
    one: AtomicBool,
    chunks: Mutex<VecDeque<Chunk>>,
}

impl ExplainChunks {
    pub fn new(schema: BoundSchema, chunks: VecDeque<Chunk>) -> Self {
        Self { schema, one: AtomicBool::new(false), chunks: Mutex::new(chunks) }
    }
}

impl GlobalSourceState for ExplainChunks {
    fn morsel(&self) -> Option<Morsel> {
        (!self.one.swap(true, Ordering::Relaxed)).then(|| Morsel::new(0, 0, 1))
    }

    fn morsels(&self, _threads: usize, _weight: usize) -> Option<usize> {
        Some(1)
    }

    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress> {
        let mut queue = self.chunks.lock().unwrap_or_else(PoisonError::into_inner);
        drain_chunk(&mut queue, &self.schema, morsel, out)
    }
}

/// Builds a static [`ExplainChunks`] leaf source for a non-`ANALYZE` `physical::Explain`.
///
/// # Errors
/// A requested representation could not be formatted.
pub fn build_static_explain<'a>(
    plan: &'a Plan,
    physical: &PhysicalPlan,
    explain_op: &PhysicalExplain,
    resolver: &dyn TableResolver<'a>,
    seams: &Settings,
    metadata: Option<ExplainMetadata<'_>>,
    session: &Session,
) -> Result<(ExplainChunks, BoundSchema)> {
    let mut inner = plan.clone();
    inner.set_root(explain_op.logical_input);

    if explain_op.postgres.is_none()
        && session
            .get("explain_output")
            .is_some_and(|value| value.eq_ignore_ascii_case("optimized_only"))
    {
        let output = brew_logical_planner::explain::brew::optimized(&inner);
        let schema = explain_op.output.clone();
        let chunks = build_explain_chunks(&output)?;
        return Ok((ExplainChunks::new(schema.clone(), chunks), schema));
    }
    let physical_plan = (!explain_op.codegen && explain_op.postgres.is_none()).then(|| {
        let mut out = String::from("Vectorized physical plans\n");
        out.push_str(&physical.explain_from(explain_op.input));
        out
    });

    let default_context;
    let (context, planning_ns) = match metadata {
        Some(meta) => (meta.context, meta.planning_ns()),
        None => {
            default_context = OptimizerContext::default();
            (&default_context, 0)
        }
    };

    let table_columns = |cat: &str, schema: &str, table: &str| {
        let stored = resolver.resolve_table(cat, schema, table).ok()?;
        Some(stored.schema().iter().map(|field| field.ty.clone()).collect())
    };
    let input = ExplainInput {
        plan: &inner,
        context,
        table_columns: &table_columns,
        planning_ns,
        run: None,
        physical_plan: physical_plan.as_deref(),
    };
    let statistics = if explain_op.statistics { Statistics::Asked } else { Statistics::NotAsked };
    let output =
        format_explain(&input, explain_op.postgres, Seams::new(seams, registries()), statistics);
    let chunks = build_explain_chunks(&output)?;
    let schema = explain_op.output.clone();
    Ok((ExplainChunks::new(schema.clone(), chunks), schema))
}

/// Streaming sink terminating the child pipeline of `EXPLAIN ANALYZE`.
///
/// Consumes and discards child chunks without buffering the full result set in memory, while
/// optionally counting text wire-protocol bytes for PostgreSQL `EXPLAIN (ANALYZE, SERIALIZE)`.
#[derive(Debug)]
pub struct ExplainAnalyzeSink {
    measure_bytes: bool,
    session: Session,
    output_bytes: Arc<AtomicU64>,
}

impl Sink for ExplainAnalyzeSink {
    type Local = u64;

    fn local(&self) -> Self::Local {
        0
    }

    fn sink(&self, chunk: &Chunk, local: &mut Self::Local) -> Result<Progress> {
        if self.measure_bytes && !chunk.is_empty() {
            *local = local.saturating_add(chunk_wire_bytes(chunk, &self.session));
        }
        Ok(Progress::More)
    }

    fn combine(&self, local: Self::Local) -> Result<()> {
        if self.measure_bytes && local > 0 {
            self.output_bytes.fetch_add(local, Ordering::Relaxed);
        }
        Ok(())
    }

    fn finalize(&self, _threads: &Lease<'_>) -> Result<()> {
        Ok(())
    }
}

/// Source emitting formatted `EXPLAIN ANALYZE` output once all child pipelines have completed.
#[derive(Debug)]
pub struct ExplainAnalyzeSource {
    inner: Plan,
    context: OptimizerContext,
    table_columns: TableColumnMap,
    seams: Settings,
    memory: Memory,
    report: Arc<Report>,
    output_bytes: Arc<AtomicU64>,
    parse_ns: u64,
    bind_ns: u64,
    rewrite_ns: u64,
    optimize_ns: u64,
    build_wall_ns: u64,
    build_cpu_ns: u64,
    statistics: bool,
    postgres: Option<PostgresOptions>,
    schema: BoundSchema,
    one: AtomicBool,
    chunks: Mutex<Option<VecDeque<Chunk>>>,
}

impl ExplainAnalyzeSource {
    fn format_chunks(&self) -> Result<VecDeque<Chunk>> {
        let mut document = Document::new("");
        document.settings.memory_limit = self.memory.limit();
        document.timing.parse_ns = self.parse_ns;
        document.timing.bind_ns = self.bind_ns;
        document.timing.rewrite_ns = self.rewrite_ns;
        document.timing.optimize_ns = self.optimize_ns;
        document.timing.physical_ns = self.build_wall_ns;
        self.report.fill(&mut document);
        let execute_ns =
            document.pipelines.iter().fold(0_u64, |acc, p| acc.saturating_add(p.wall_ns));
        let execute_cpu_ns =
            document.pipelines.iter().fold(0_u64, |acc, p| acc.saturating_add(p.cpu_ns));
        let planning_ns = self
            .parse_ns
            .saturating_add(self.bind_ns)
            .saturating_add(self.rewrite_ns)
            .saturating_add(self.optimize_ns);
        document.timing.execute_ns = execute_ns;
        document.timing.total_ns =
            planning_ns.saturating_add(self.build_wall_ns).saturating_add(execute_ns);
        document.resource.cpu_ns = self.build_cpu_ns.saturating_add(execute_cpu_ns);
        document.resource.peak_bytes = self.memory.peak();
        record_estimates(&self.inner, self.context.facts(), &mut document);

        let table_columns = |cat: &str, schema: &str, table: &str| {
            self.table_columns.get(&(cat.to_owned(), schema.to_owned(), table.to_owned())).cloned()
        };
        let run = ExplainRun {
            document: &document,
            execution_ns: execute_ns,
            output_bytes: self.output_bytes.load(Ordering::Relaxed),
        };
        let input = ExplainInput {
            plan: &self.inner,
            context: &self.context,
            table_columns: &table_columns,
            planning_ns,
            run: Some(run),
            physical_plan: None,
        };
        let statistics = if self.statistics { Statistics::Asked } else { Statistics::NotAsked };
        let output = format_explain(
            &input,
            self.postgres,
            Seams::new(&self.seams, registries()),
            statistics,
        );
        build_explain_chunks(&output)
    }
}

impl GlobalSourceState for ExplainAnalyzeSource {
    fn morsel(&self) -> Option<Morsel> {
        (!self.one.swap(true, Ordering::Relaxed)).then(|| Morsel::new(0, 0, 1))
    }

    fn morsels(&self, _threads: usize, _weight: usize) -> Option<usize> {
        Some(1)
    }

    fn read(&self, morsel: &mut Morsel, out: &mut Chunk) -> Result<Progress> {
        let mut guard = self.chunks.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.is_none() {
            let built = self.format_chunks()?;
            *guard = Some(built);
        }
        let queue = guard.as_mut().expect("explain analyze chunks initialized");
        drain_chunk(queue, &self.schema, morsel, out)
    }
}

/// Parameters constructing a paired [`ExplainAnalyzeSink`] and [`ExplainAnalyzeSource`].
#[derive(Debug)]
pub struct AnalyzeBuild<'a> {
    pub plan: &'a Plan,
    pub explain_op: &'a PhysicalExplain,
    pub table_columns: TableColumnMap,
    pub seams: &'a Settings,
    pub session: &'a Session,
    pub memory: &'a Memory,
    pub metadata: Option<ExplainMetadata<'a>>,
    pub report: Arc<Report>,
    pub build_wall_ns: u64,
    pub build_cpu_ns: u64,
}

/// Creates a paired `(ExplainAnalyzeSink, ExplainAnalyzeSource)` for `EXPLAIN ANALYZE`.
pub fn build_analyze_pair(build: AnalyzeBuild<'_>) -> (ExplainAnalyzeSink, ExplainAnalyzeSource) {
    let mut inner = build.plan.clone();
    inner.set_root(build.explain_op.logical_input);

    let (context, parse_ns, bind_ns, rewrite_ns, optimize_ns) = match build.metadata {
        Some(meta) => {
            (meta.context.clone(), meta.parse_ns, meta.bind_ns, meta.rewrite_ns, meta.optimize_ns)
        }
        None => (OptimizerContext::default(), 0, 0, 0, 0),
    };

    let output_bytes = Arc::new(AtomicU64::new(0));
    let measure_bytes =
        build.explain_op.postgres.is_some_and(|opts| opts.serialize != PostgresSerialize::None);
    let sink = ExplainAnalyzeSink {
        measure_bytes,
        session: build.session.clone(),
        output_bytes: Arc::clone(&output_bytes),
    };
    let source = ExplainAnalyzeSource {
        inner,
        context,
        table_columns: build.table_columns,
        seams: build.seams.clone(),
        memory: build.memory.clone(),
        report: build.report,
        output_bytes,
        parse_ns,
        bind_ns,
        rewrite_ns,
        optimize_ns,
        build_wall_ns: build.build_wall_ns,
        build_cpu_ns: build.build_cpu_ns,
        statistics: build.explain_op.statistics,
        postgres: build.explain_op.postgres,
        schema: build.explain_op.output.clone(),
        one: AtomicBool::new(false),
        chunks: Mutex::new(None),
    };
    (sink, source)
}

/// Snapshots full table column types for every `logical::TableScan` reachable under `root`.
pub fn collect_table_columns<'a>(
    plan: &Plan,
    root: NodeRef,
    resolver: &dyn TableResolver<'a>,
) -> TableColumnMap {
    fn visit<'a>(
        plan: &Plan,
        node: NodeRef,
        resolver: &dyn TableResolver<'a>,
        out: &mut TableColumnMap,
    ) {
        if let Some(logical::CatalogScan { catalog, schema, table, .. }) =
            plan.node(node).catalog_scan().copied()
        {
            let cat = plan.string(catalog);
            let sch = plan.string(schema);
            let tbl = plan.string(table);
            let key = (cat.to_owned(), sch.to_owned(), tbl.to_owned());
            if !out.contains_key(&key)
                && let Ok(stored) = resolver.resolve_table(cat, sch, tbl)
            {
                let types = stored.schema().iter().map(|field| field.ty.clone()).collect();
                out.insert(key, types);
            }
        }
        for child in plan.node(node).inputs() {
            visit(plan, child, resolver, out);
        }
    }
    let mut out = HashMap::new();
    visit(plan, root, resolver, &mut out);
    out
}

fn drain_chunk(
    queue: &mut VecDeque<Chunk>,
    schema: &BoundSchema,
    morsel: &mut Morsel,
    out: &mut Chunk,
) -> Result<Progress> {
    match queue.pop_front() {
        Some(chunk) => {
            *out = chunk;
            if queue.is_empty() {
                morsel.advance(1);
                Ok(Progress::Done)
            } else {
                Ok(Progress::More)
            }
        }
        None => {
            *out = Chunk::empty(&schema.types());
            morsel.advance(1);
            Ok(Progress::Done)
        }
    }
}

fn build_explain_chunks(output: &ExplainOutput) -> Result<VecDeque<Chunk>> {
    match &output.columns {
        ExplainColumns::KeyValue { key } => {
            let key_vec =
                Vector::from_values(LogicalType::Varchar, &[Value::Varchar((*key).to_owned())])?;
            let val_vec =
                Vector::from_values(LogicalType::Varchar, &[Value::Varchar(output.text.clone())])?;
            Ok(VecDeque::from([Chunk::new(vec![key_vec, val_vec])?]))
        }
        ExplainColumns::SingleColumn { ty, split_lines, .. } => {
            let values: Vec<Value> = if *split_lines {
                output.text.lines().map(|line| Value::Varchar(line.to_owned())).collect()
            } else {
                vec![Value::Varchar(output.text.clone())]
            };
            let mut chunks = VecDeque::with_capacity(values.len().div_ceil(VECTOR_SIZE).max(1));
            for slice in values.chunks(VECTOR_SIZE) {
                let vector = Vector::from_values(ty.clone(), slice)?;
                chunks.push_back(Chunk::new(vec![vector])?);
            }
            Ok(chunks)
        }
    }
}

/// Counts text wire-protocol bytes for a chunk (`2` bytes per row + `4` bytes per column + text len).
fn chunk_wire_bytes(chunk: &Chunk, session: &Session) -> u64 {
    let mut bytes = 0_u64;
    // row at a time: EXPLAIN SERIALIZE measures the rendered wire length of each field.
    for row in 0..chunk.len() {
        bytes = bytes.saturating_add(2);
        for col in 0..chunk.width() {
            bytes = bytes.saturating_add(4);
            let value = chunk.value_at(row, col);
            if !value.is_null() {
                let len = u64::try_from(value_text(&value, session).len()).unwrap_or(u64::MAX);
                bytes = bytes.saturating_add(len);
            }
        }
    }
    bytes
}

fn value_text(value: &Value, session: &Session) -> String {
    let instant = match value {
        Value::TimestampTz(_) | Value::TimestampTzNs(_) => value.zoned_micros().unwrap_or(0),
        Value::List { .. } | Value::Struct(_) | Value::Map { .. }
            if zoned_inside(value) && !session.session_time_zone().is_utc() =>
        {
            return written_inside(value, session).to_string();
        }
        Value::Variant(held) => {
            return value_text(&brew_common::variant::unwrapped(held), session);
        }
        other => return other.to_string(),
    };
    value.to_string_at_offset(session.offset_seconds_at(instant))
}

fn zoned_inside(value: &Value) -> bool {
    match value {
        Value::TimestampTz(_) | Value::TimestampTzNs(_) => true,
        Value::List { values, .. } => values.iter().any(zoned_inside),
        Value::Struct(fields) => fields.iter().any(|(_, v)| zoned_inside(v)),
        Value::Map { entries, .. } => {
            entries.iter().any(|(k, v)| zoned_inside(k) || zoned_inside(v))
        }
        Value::Variant(held) => zoned_inside(&brew_common::variant::unwrapped(held)),
        _ => false,
    }
}

fn written_inside(value: &Value, session: &Session) -> Value {
    match value {
        Value::TimestampTz(_) | Value::TimestampTzNs(_) => {
            Value::Varchar(value_text(value, session))
        }
        Value::List { element, values } => Value::List {
            element: element.clone(),
            values: values.iter().map(|v| written_inside(v, session)).collect(),
        },
        Value::Struct(fields) => Value::Struct(
            fields.iter().map(|(n, v)| (n.clone(), written_inside(v, session))).collect(),
        ),
        Value::Map { key, value, entries } => Value::Map {
            key: key.clone(),
            value: value.clone(),
            entries: entries
                .iter()
                .map(|(k, v)| (written_inside(k, session), written_inside(v, session)))
                .collect(),
        },
        other => other.clone(),
    }
}
