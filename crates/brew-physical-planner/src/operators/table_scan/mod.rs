//! Unified physical table scan covering both catalog tables and abstract [`TableScanner`]s.

mod arguments;
pub(crate) mod chunks;
pub use arguments::TableFunction;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

mod predicate;
use brew_common::{Error, LogicalType, Result};
use brew_expr::{BoundSchema, ColumnBinding, ExprRef};
use brew_logical_planner::{self as logical, NodeRef, Plan, Slice};
use brew_storage::TableResolver;
use brew_storage::engine::TableStorage;
use brew_storage::table_scanner::{
    LocalScanCursor, ScanHints, ScanRequest, ScanStatus, TableScanner,
};
pub use predicate::ScanPredicate;

use crate::{
    Boundedness, ExecutionCapabilities, OperatorContext, OperatorStates, PhysicalOperator,
    PhysicalRole, PrepareContext, Properties, ScanCursor, TableReference,
};

/// The stored table one node reads straight through, with no filter and nothing else in the way.
///
/// Everything below answers questions about a whole table, so a node that drops rows or invents
/// them has to stop the search here. A `TableScan` is the only node that reads a table and changes
/// nothing about it.
///
/// Either kind of table, because both keep statistics now. A file has a directory per stripe and a
/// table in memory has a zone map per chunk and a sketch and a tally per column, and the questions
/// below are asked of `Rows` rather than of one or the other, so a table that cannot answer one of
/// them says so and the caller goes and reads the rows.
///
/// # Errors
/// Returns catalog errors when resolving the scan.
pub fn whole_table<'a>(
    plan: &Plan,
    catalog: &dyn TableResolver<'a>,
    node: NodeRef,
) -> Result<Option<(&'a dyn TableStorage, u32, Slice)>> {
    let Some(logical::CatalogScan { catalog: database, schema, table, index, columns, .. }) =
        (plan.node(node)).catalog_scan().copied()
    else {
        return Ok(None);
    };
    let table =
        catalog.resolve_table(plan.string(database), plan.string(schema), plan.string(table))?;
    Ok(Some((table, index, columns)))
}

/// Which column of the stored table a binding into `index` names, by name rather than by position.
#[must_use]
pub fn stored_column(
    plan: &Plan,
    table: &dyn TableStorage,
    index: u32,
    columns: Slice,
    binding: ColumnBinding,
) -> Option<usize> {
    if binding.table != index {
        return None;
    }
    let field = plan.field_list(columns).get(binding.column as usize)?;
    table.column_index(&field.name)
}

/// Named argument expressions follow positional ones in deterministic key order.
#[derive(Debug, Clone)]
pub struct ScanArguments {
    pub expressions: Vec<ExprRef>,
    pub names: Vec<String>,
}

/// Backing source of a unified [`TableScan`] physical operator.
#[derive(Debug, Clone)]
pub enum TableScanSource {
    /// A catalog table reference resolved during execution lowering via `brew_storage::TableResolver`.
    Catalog { table: TableReference, request: Option<Box<ScanRequest>> },
    /// Immutable relation selected by the binder. SQL execution opens its scanner after admission.
    Bound {
        storage: Arc<dyn TableStorage>,
        request: ScanRequest,
        arguments: Option<Arc<ScanArguments>>,
    },
    /// Sequence bounds are evaluated in the execution session's time zone.
    Series(Arc<TableFunction>),
    /// Rows depend on the executing statement's catalog or session.
    Metadata(Arc<TableFunction>),
    /// An already-open scanner supplied directly to the standalone pipeline API.
    Scanner(Arc<dyn TableScanner>),
}

/// Unified physical leaf scan over a catalog table or an abstract [`TableScanner`].
///
/// Holds no cursor, reader, lock, scratch, or code addresses; per-execution state is created via
/// [`TableScan::prepare_source_state`] (for catalog tables with query-scoped resources) or
/// [`PhysicalOperator::create_state`] (for self-contained [`TableScanner`] scans).
#[derive(Debug, Clone)]
pub struct TableScan {
    /// Actual fields and column identities in scan output order.
    pub output: BoundSchema,
    /// Backing source (catalog table or abstract [`TableScanner`]).
    pub source: TableScanSource,
    /// Bound relation index used by column bindings and the runtime-filter protocol.
    pub index: u32,
    /// A filter physically fused into this scan, if chosen.
    pub predicate: Option<ScanPredicate>,
}

impl TableScan {
    /// Creates a physical scan over a catalog table reference.
    #[must_use]
    pub fn catalog(output: BoundSchema, table: TableReference, index: u32) -> Self {
        Self {
            output,
            source: TableScanSource::Catalog { table, request: None },
            index,
            predicate: None,
        }
    }

    /// Creates a physical scan backed by an abstract [`TableScanner`], assigning column bindings
    /// under `table_index`.
    ///
    /// # Errors
    ///
    /// Returns an error if the source schema is invalid.
    pub fn from_scanner(source: Arc<dyn TableScanner>, table_index: u32) -> Result<Self> {
        let fields = source.schema().to_vec();
        let bindings = (0..fields.len())
            .map(|col| ColumnBinding::new(table_index, u32::try_from(col).unwrap_or(u32::MAX)))
            .collect();
        let output = BoundSchema::new(fields, bindings)?;
        Ok(Self {
            output,
            source: TableScanSource::Scanner(source),
            index: table_index,
            predicate: None,
        })
    }

    /// Returns the catalog table reference if this scan reads a catalog table.
    #[must_use]
    pub fn catalog_source(&self) -> Option<&TableReference> {
        match &self.source {
            TableScanSource::Catalog { table, .. } => Some(table),
            TableScanSource::Scanner(_)
            | TableScanSource::Series(_)
            | TableScanSource::Metadata(_)
            | TableScanSource::Bound { .. } => None,
        }
    }

    /// Initialize source state from this scan's resolved read cursor.
    #[must_use]
    pub fn prepare_source_state<'a>(
        self: Arc<Self>,
        cursor: Box<dyn ScanCursor + 'a>,
    ) -> Arc<ScanState<'a>> {
        Arc::new(ScanState { operator: self, cursor })
    }

    fn get_data(
        &self,
        state: &ScanState<'_>,
        morsel: &mut brew_pipeline::Morsel,
        out: &mut brew_vector::Chunk,
    ) -> Result<brew_pipeline::Progress> {
        state.cursor.read(morsel, out)
    }
}

impl PhysicalOperator for TableScan {
    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_table_scan(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Source
    }

    fn execution_capabilities(&self) -> Result<ExecutionCapabilities> {
        Ok(ExecutionCapabilities::SOURCE)
    }

    fn create_state<'a>(
        self: Arc<Self>,
        _context: &PrepareContext<'_, '_>,
    ) -> Result<OperatorStates<'a>> {
        match &self.source {
            TableScanSource::Scanner(source) => {
                let cursor = ScannerCursor::new(Arc::clone(source), self.output.types())?;
                Ok(OperatorStates::source(self.prepare_source_state(Box::new(cursor))))
            }
            TableScanSource::Catalog { .. }
            | TableScanSource::Series(_)
            | TableScanSource::Metadata(_)
            | TableScanSource::Bound { .. } => Err(Error::internal(
                "scan state must be initialized with its resolved read resources",
            )),
        }
    }

    fn fused_predicate(&self) -> Option<NodeRef> {
        self.predicate.as_ref().map(|p| p.logical)
    }

    fn explain_detail(&self) -> Option<String> {
        match &self.source {
            TableScanSource::Catalog { .. } => {
                self.predicate.as_ref().map(|p| format!("predicate logical={}", p.logical))
            }
            TableScanSource::Series(call) | TableScanSource::Metadata(call) => {
                Some(call.function_name.clone())
            }
            TableScanSource::Bound { storage, .. } => Some(storage.table_name().to_owned()),
            TableScanSource::Scanner(source) => Some(source.name().to_owned()),
        }
    }

    fn source_name(&self) -> Option<&str> {
        match &self.source {
            TableScanSource::Catalog { table, .. } => Some(&table.table),
            TableScanSource::Series(call) | TableScanSource::Metadata(call) => {
                Some(&call.function_name)
            }
            TableScanSource::Bound { storage, .. } => Some(storage.table_name()),
            TableScanSource::Scanner(source) => Some(source.name()),
        }
    }

    fn name(&self) -> &str {
        match self.source {
            TableScanSource::Series(_) => "Series",
            TableScanSource::Metadata(_) => "Metadata",
            TableScanSource::Bound { ref storage, .. } if storage.file_access().is_some() => {
                "FileScan"
            }
            _ => "Scan",
        }
    }

    fn inputs(&self) -> &[usize] {
        &[]
    }

    fn schema(&self) -> &BoundSchema {
        &self.output
    }

    fn properties(&self) -> Properties {
        Properties { boundedness: Boundedness::Finite }
    }

    fn expressions(&self) -> &[ExprRef] {
        if let TableScanSource::Bound { arguments: Some(args), .. } = &self.source {
            return &args.expressions;
        }
        if let TableScanSource::Series(call) | TableScanSource::Metadata(call) = &self.source {
            return &call.exprs;
        }
        self.predicate.as_ref().map_or(&[], |p| std::slice::from_ref(&p.predicate))
    }

    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        if self.predicate.is_some() && self.catalog_source().is_none() {
            return Err(Error::internal("this scan needs a separate residual filter"));
        }
        match &self.source {
            TableScanSource::Catalog { .. } => {}
            TableScanSource::Series(call) | TableScanSource::Metadata(call) => {
                if call.index != self.index || self.output.width() != call.columns.len as usize {
                    return Err(Error::internal("session scan disagrees with its output bindings"));
                }
            }
            TableScanSource::Bound { storage, request, arguments } => {
                if let Some(args) = arguments
                    && args.names.len() > args.expressions.len()
                {
                    return Err(Error::internal("invalid table function argument layout"));
                }
                let columns = &request.columns;
                if columns.len() != self.output.width()
                    || columns.iter().zip(self.output.fields()).any(|(&id, field)| {
                        storage.schema().get(id).is_none_or(|source| source.ty != field.ty)
                    })
                {
                    return Err(Error::internal("bound scan projection disagrees with its schema"));
                }
            }
            TableScanSource::Scanner(source) => {
                if self.output.width() != source.schema().len() {
                    return Err(Error::internal(
                        "physical TableScan schema width disagrees with TableScanner",
                    ));
                }
            }
        }
        if let Some(predicate) = &self.predicate {
            if context.expressions.expr_type(predicate.predicate) != &LogicalType::Boolean {
                return Err(Error::internal("physical scan predicate is not BOOLEAN"));
            }
            context.expressions.validate(
                &[predicate.predicate],
                &self.output,
                &predicate.inputs,
            )?;
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !inputs.is_empty() {
            return Err(Error::internal("physical scan cannot have inputs"));
        }
        self.with_new_expressions(self.expressions(), context)
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let mut scan = self.clone();
        if let TableScanSource::Bound { arguments: Some(args), .. } = &mut scan.source {
            if roots.len() != args.expressions.len() {
                return Err(Error::internal("table argument rewrite changed arity"));
            }
            Arc::make_mut(args).expressions = roots.to_vec();
            scan.validate(context)?;
            return Ok(Arc::new(scan));
        }
        if let TableScanSource::Series(call) | TableScanSource::Metadata(call) = &mut scan.source {
            if roots.len() != call.exprs.len() {
                return Err(Error::internal("session scan expression rewrite changed arity"));
            }
            Arc::make_mut(call).exprs = roots.to_vec();
            scan.validate(context)?;
            return Ok(Arc::new(scan));
        }
        match (&mut scan.predicate, roots) {
            (None, []) => {}
            (Some(predicate), [expr]) => {
                if *expr != predicate.predicate {
                    // Bounds, LIKE needles and complete-predicate proofs refer to the old root.
                    if let TableScanSource::Catalog { request: Some(request), .. } =
                        &mut scan.source
                    {
                        request.filters.clear();
                    }
                    predicate.bounds = Default::default();
                    predicate.predicate = *expr;
                }
                predicate.inputs = context.expressions.bind(roots, &scan.output)?;
            }
            _ => return Err(Error::internal("physical scan predicate rewrite changed its arity")),
        }
        scan.validate(context)?;
        Ok(Arc::new(scan))
    }
}

/// Shared source state for one execution of a [`TableScan`].
///
/// The cursor may borrow the query's catalog (for catalog scans) or own a [`TableScanner`] adapter
/// (for external/table-function scans); no borrowed state is erased through `Any`.
#[derive(Debug)]
pub struct ScanState<'a> {
    operator: Arc<TableScan>,
    cursor: Box<dyn ScanCursor + 'a>,
}

impl brew_pipeline::GlobalSourceState for ScanState<'_> {
    fn morsel(&self) -> Option<brew_pipeline::Morsel> {
        self.cursor.morsel()
    }
    fn morsels(&self, threads: usize, weight: usize) -> Option<usize> {
        self.cursor.morsels(threads, weight)
    }
    fn gather(&self, rows: usize) {
        self.cursor.gather(rows);
    }
    fn read(
        &self,
        morsel: &mut brew_pipeline::Morsel,
        out: &mut brew_vector::Chunk,
    ) -> Result<brew_pipeline::Progress> {
        self.operator.get_data(self, morsel, out)
    }
    fn weight(&self) -> usize {
        self.cursor.weight()
    }
}

/// Thin [`ScanCursor`] adapter driving any storage-level [`TableScanner`] through [`ScanState`].
#[derive(Debug)]
struct ScannerCursor {
    source: Arc<dyn TableScanner>,
    types: Vec<LogicalType>,
    next: AtomicU64,
    workers: usize,
    cursors: Vec<Mutex<Option<Box<dyn LocalScanCursor>>>>,
}

impl ScannerCursor {
    fn new(source: Arc<dyn TableScanner>, types: Vec<LogicalType>) -> Result<Self> {
        let plan = source.prepare(&ScanHints::default())?;
        let workers = plan.max_threads.max(1);
        let cursors = (0..workers).map(|_| Mutex::new(None)).collect();
        Ok(Self { source, types, next: AtomicU64::new(0), workers, cursors })
    }
}

impl ScanCursor for ScannerCursor {
    fn morsel(&self) -> Option<brew_pipeline::Morsel> {
        let at = self.next.fetch_add(1, Ordering::Relaxed);
        (at < self.workers as u64).then(|| brew_pipeline::Morsel::new(at, at, at + 1))
    }

    fn morsels(&self, _threads: usize, _weight: usize) -> Option<usize> {
        Some(self.workers)
    }

    fn read(
        &self,
        morsel: &mut brew_pipeline::Morsel,
        out: &mut brew_vector::Chunk,
    ) -> Result<brew_pipeline::Progress> {
        let slot = usize::try_from(morsel.index()).unwrap_or(0);
        let Some(mutex) = self.cursors.get(slot) else {
            return Ok(brew_pipeline::Progress::Done);
        };
        let mut guard = mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.is_none() {
            *guard = Some(self.source.init_local()?);
        }
        let Some(cursor) = guard.as_mut() else {
            return Ok(brew_pipeline::Progress::Done);
        };
        match cursor.next_chunk(out)? {
            ScanStatus::HaveMore | ScanStatus::Blocked => Ok(brew_pipeline::Progress::More),
            ScanStatus::Finished => {
                *guard = None;
                *out = brew_vector::Chunk::empty(&self.types);
                morsel.advance(1);
                Ok(brew_pipeline::Progress::Done)
            }
        }
    }

    fn weight(&self) -> usize {
        1
    }
}
