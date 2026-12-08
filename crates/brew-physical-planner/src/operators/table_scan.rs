//! Unified physical table scan covering both catalog tables and abstract [`DataSource`]s.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use brew_common::bounds::{Bound, Op};
use brew_common::{Error, LogicalType, Result};
use brew_expr::{ColumnBinding, ExprRef};
use brew_storage::datasource::{DataSource, LocalScanCursor, ScanHints, SourceStatus};

use crate::{
    Boundedness, ExecutionCapabilities, OperatorContext, OperatorStates, PhysicalOperator,
    PhysicalRole, PrepareContext, Properties, ScanCursor, ScanPredicate, Schema, SourceBinding,
    TableReference,
};

/// Backing source of a unified [`TableScan`] physical operator.
#[derive(Debug, Clone)]
pub enum TableScanSource {
    /// A catalog table resolved during physical planning.
    Catalog {
        /// Resolved source and stored projection.
        binding: SourceBinding,
        /// Name retained for diagnostics, never resolved again by lowering.
        table: TableReference,
    },
    /// Any abstract storage-level [`DataSource`] (registered table function, replacement scan, or
    /// external data source).
    DataSource(Arc<dyn DataSource>),
}

/// Unified physical leaf scan over a catalog table or an abstract [`DataSource`].
///
/// Holds no cursor, reader, lock, scratch, or code addresses; per-execution state is created via
/// [`TableScan::prepare_source_state`] (for catalog tables with query-scoped resources) or
/// [`PhysicalOperator::create_state`] (for self-contained [`DataSource`] scans).
#[derive(Debug, Clone)]
pub struct TableScan {
    /// Actual fields and column identities in scan output order.
    pub output: Schema,
    /// Backing source (catalog table or abstract [`DataSource`]).
    pub source: TableScanSource,
    /// Bound relation index used by column bindings and the runtime-filter protocol.
    pub index: u32,
    /// Zone tests selected during physical planning.
    pub pruning: Vec<(usize, Op, Bound)>,
    /// LIKE needles selected during physical planning.
    pub needles: Vec<(usize, Vec<u8>)>,
    /// A filter physically fused into this scan, if chosen.
    pub predicate: Option<ScanPredicate>,
}

impl TableScan {
    /// Creates a physical scan over a resolved catalog table.
    #[must_use]
    pub fn catalog(
        output: Schema,
        binding: SourceBinding,
        table: TableReference,
        index: u32,
    ) -> Self {
        Self {
            output,
            source: TableScanSource::Catalog { binding, table },
            index,
            pruning: Vec::new(),
            needles: Vec::new(),
            predicate: None,
        }
    }

    /// Creates a physical scan backed by an abstract [`DataSource`], assigning column bindings
    /// under `table_index`.
    ///
    /// # Errors
    ///
    /// Returns an error if the source schema is invalid.
    pub fn from_data_source(source: Arc<dyn DataSource>, table_index: u32) -> Result<Self> {
        let fields = source.schema().to_vec();
        let bindings = (0..fields.len())
            .map(|col| ColumnBinding::new(table_index, u32::try_from(col).unwrap_or(u32::MAX)))
            .collect();
        let output = Schema::new(fields, bindings)?;
        Ok(Self {
            output,
            source: TableScanSource::DataSource(source),
            index: table_index,
            pruning: Vec::new(),
            needles: Vec::new(),
            predicate: None,
        })
    }

    /// Returns the catalog binding and table reference if this scan reads a catalog table.
    #[must_use]
    pub fn catalog_source(&self) -> Option<(&SourceBinding, &TableReference)> {
        match &self.source {
            TableScanSource::Catalog { binding, table } => Some((binding, table)),
            TableScanSource::DataSource(_) => None,
        }
    }

    /// Returns the underlying [`DataSource`] if this scan reads an abstract data source.
    #[must_use]
    pub fn data_source(&self) -> Option<&Arc<dyn DataSource>> {
        match &self.source {
            TableScanSource::DataSource(source) => Some(source),
            TableScanSource::Catalog { .. } => None,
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
        _context: &PrepareContext<'_>,
    ) -> Result<OperatorStates<'a>> {
        match &self.source {
            TableScanSource::DataSource(source) => {
                let cursor = DataSourceScanCursor::new(Arc::clone(source), self.output.types())?;
                Ok(OperatorStates::source(self.prepare_source_state(Box::new(cursor))))
            }
            TableScanSource::Catalog { .. } => Err(Error::internal(
                "scan state must be initialized with its resolved read resources",
            )),
        }
    }

    fn fused_predicate(&self) -> Option<brew_logical_planner::NodeRef> {
        self.predicate.as_ref().map(|p| p.logical)
    }

    fn explain_detail(&self) -> Option<String> {
        match &self.source {
            TableScanSource::Catalog { .. } => None,
            TableScanSource::DataSource(source) => Some(source.name().to_owned()),
        }
    }

    fn source_name(&self) -> Option<&str> {
        match &self.source {
            TableScanSource::Catalog { table, .. } => Some(&table.table),
            TableScanSource::DataSource(source) => Some(source.name()),
        }
    }

    fn name(&self) -> &str {
        "Scan"
    }

    fn inputs(&self) -> &[usize] {
        &[]
    }

    fn schema(&self) -> &Schema {
        &self.output
    }

    fn properties(&self) -> Properties {
        Properties { boundedness: Boundedness::Finite }
    }

    fn expressions(&self) -> &[ExprRef] {
        self.predicate.as_ref().map_or(&[], |p| std::slice::from_ref(&p.predicate))
    }

    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        match &self.source {
            TableScanSource::Catalog { binding, .. } => {
                if binding.columns.len() != self.output.width() {
                    return Err(Error::internal("physical scan layout does not match its source"));
                }
            }
            TableScanSource::DataSource(source) => {
                if self.output.width() != source.schema().len() {
                    return Err(Error::internal(
                        "physical TableScan schema width disagrees with DataSource",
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
        match (&mut scan.predicate, roots) {
            (None, []) => {}
            (Some(predicate), [expr]) => {
                if *expr != predicate.predicate {
                    // Bounds, LIKE needles and complete-predicate proofs refer to the old root.
                    scan.pruning.clear();
                    scan.needles.clear();
                    predicate.tests.clear();
                    predicate.whole = false;
                    predicate.conjuncts.clear();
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
/// The cursor may borrow the query's catalog (for catalog scans) or own a [`DataSource`] adapter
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

/// Thin [`ScanCursor`] adapter driving any storage-level [`DataSource`] through [`ScanState`].
#[derive(Debug)]
struct DataSourceScanCursor {
    source: Arc<dyn DataSource>,
    types: Vec<LogicalType>,
    next: AtomicU64,
    workers: usize,
    cursors: Vec<Mutex<Option<Box<dyn LocalScanCursor>>>>,
}

impl DataSourceScanCursor {
    fn new(source: Arc<dyn DataSource>, types: Vec<LogicalType>) -> Result<Self> {
        let plan = source.prepare(&ScanHints::default())?;
        let workers = plan.max_threads.max(1);
        let cursors = (0..workers).map(|_| Mutex::new(None)).collect();
        Ok(Self { source, types, next: AtomicU64::new(0), workers, cursors })
    }
}

impl ScanCursor for DataSourceScanCursor {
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
            SourceStatus::HaveMore | SourceStatus::Blocked => Ok(brew_pipeline::Progress::More),
            SourceStatus::Finished => {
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
