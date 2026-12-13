//! End-to-end integration test proving a completely custom non-`CaskTable` [`TableStorage`]
//! (implementing only [`TableStorage`], [`TableScanner`], [`LocalScanCursor`], and [`TableWriter`]
//! with `row_storage() == None`) executes `SELECT`, projection, fused `WHERE` filtering,
//! `COUNT(*)`, `GROUP BY`, and `INSERT` through the public [`brew::Database`] facade.

use std::any::Any;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use brew::{Database, Field, LogicalType, Value};
use brew_catalog::QualifiedName;
use brew_common::{Error, Result};
use brew_storage::engine::{TableStorage, TableWriter, TxnContext};
use brew_storage::table_scanner::{
    LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest, ScanStatus,
    TableScanner, TableStatistics,
};
use brew_vector::Chunk;

#[derive(Debug)]
struct ExternalTable {
    requests: RwLock<Vec<ScanRequest>>,
    schema: Vec<Field>,
    chunks: Arc<RwLock<Vec<Chunk>>>,
    revision: Arc<AtomicU64>,
}

impl ExternalTable {
    fn new(schema: Vec<Field>) -> Self {
        Self {
            requests: RwLock::default(),
            schema,
            chunks: Arc::new(RwLock::new(Vec::new())),
            revision: Arc::new(AtomicU64::new(1)),
        }
    }
}

#[derive(Debug)]
struct ExternalStats;
impl TableStatistics for ExternalStats {}

#[derive(Debug)]
struct ExternalScan {
    schema: Vec<Field>,
    columns: Vec<usize>,
    chunks: Vec<Chunk>,
    cursor: Arc<AtomicUsize>,
}

#[derive(Debug)]
struct ExternalCursor {
    columns: Vec<usize>,
    chunks: Vec<Chunk>,
    cursor: Arc<AtomicUsize>,
}

impl LocalScanCursor for ExternalCursor {
    fn next_chunk(&mut self, out: &mut Chunk) -> Result<ScanStatus> {
        let idx = self.cursor.fetch_add(1, Ordering::Relaxed);
        let Some(chunk) = self.chunks.get(idx) else {
            return Ok(ScanStatus::Finished);
        };
        if self.columns.is_empty() {
            *out = Chunk::with_rows(Vec::new(), chunk.len())?;
            return Ok(ScanStatus::HaveMore);
        }
        let projected = self
            .columns
            .iter()
            .map(|&col| chunk.column(col).cloned())
            .collect::<Result<Vec<_>>>()?;
        *out = Chunk::with_rows(projected, chunk.len())?;
        Ok(ScanStatus::HaveMore)
    }
}

impl TableScanner for ExternalScan {
    fn name(&self) -> &'static str {
        "external_custom_scan"
    }

    fn schema(&self) -> &[Field] {
        &self.schema
    }

    fn capabilities(&self) -> ScanCapabilities {
        ScanCapabilities {
            projection_pushdown: true,
            filter_pushdown: false,
            limit_pushdown: false,
            late_materialization: false,
            emits_row_ids: false,
            preserves_order: false,
        }
    }

    fn prepare(&self, hints: &ScanHints) -> Result<MorselPlan> {
        let rows: u64 = self.chunks.iter().map(|c| c.len() as u64).sum();
        Ok(MorselPlan {
            morsel_count: Some(self.chunks.len()),
            estimated_rows: Some(rows),
            max_threads: hints.max_threads.max(1),
        })
    }

    fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
        Ok(Box::new(ExternalCursor {
            columns: self.columns.clone(),
            chunks: self.chunks.clone(),
            cursor: Arc::clone(&self.cursor),
        }))
    }
}

#[derive(Debug)]
struct ExternalWriter {
    chunks: Arc<RwLock<Vec<Chunk>>>,
    revision: Arc<AtomicU64>,
    staged: Vec<Chunk>,
}

impl TableWriter for ExternalWriter {
    fn append(&mut self, chunk: &Chunk) -> Result<u64> {
        let rows = chunk.len() as u64;
        self.staged.push(chunk.clone());
        Ok(rows)
    }

    fn delete_rows(&mut self, _row_ids: &[u64]) -> Result<u64> {
        Err(Error::not_implemented("external test table does not support delete"))
    }

    fn update_rows(&mut self, _row_ids: &[u64], _chunk: &Chunk) -> Result<u64> {
        Err(Error::not_implemented("external test table does not support update"))
    }

    fn finish(self: Box<Self>) -> Result<()> {
        let mut guard =
            self.chunks.write().map_err(|_| Error::internal("external chunks lock poisoned"))?;
        guard.extend(self.staged);
        self.revision.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    fn abort(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

impl TableStorage for ExternalTable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn backend_name(&self) -> &'static str {
        "external_custom"
    }

    fn schema(&self) -> &[Field] {
        &self.schema
    }

    fn revision(&self) -> u64 {
        self.revision.load(Ordering::Acquire)
    }

    fn statistics(&self) -> &dyn TableStatistics {
        &ExternalStats
    }

    fn capabilities(&self) -> ScanCapabilities {
        ScanCapabilities {
            projection_pushdown: true,
            filter_pushdown: true,
            limit_pushdown: true,
            late_materialization: false,
            emits_row_ids: false,
            preserves_order: false,
        }
    }

    fn create_scanner(
        &self,
        _txn: &TxnContext,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        self.requests.write().unwrap().push(request.clone());
        let chunks = self
            .chunks
            .read()
            .map_err(|_| Error::internal("external chunks lock poisoned"))?
            .clone();
        let columns = request.columns.clone();
        let schema = columns.iter().map(|&idx| self.schema[idx].clone()).collect();
        Ok(Arc::new(ExternalScan {
            schema,
            columns,
            chunks,
            cursor: Arc::new(AtomicUsize::new(0)),
        }))
    }

    fn create_writer(&self, _txn: &TxnContext) -> Result<Box<dyn TableWriter>> {
        Ok(Box::new(ExternalWriter {
            chunks: Arc::clone(&self.chunks),
            revision: Arc::clone(&self.revision),
            staged: Vec::new(),
        }))
    }
}

#[test]
fn custom_non_cask_table_storage_runs_insert_select_filter_and_aggregate_e2e() {
    let db = Database::new();
    let storage = Arc::new(ExternalTable::new(vec![
        Field::new("id", LogicalType::Integer),
        Field::new("team", LogicalType::Varchar),
        Field::new("score", LogicalType::BigInt),
    ]));
    assert!(storage.row_storage().is_none(), "custom storage must not rely on RowStorage");

    let name = QualifiedName::new("memory", "main", "scores");
    db.register_table_storage(name.clone(), storage.clone())
        .expect("registers external TableStorage");

    db.execute(
        "INSERT INTO scores VALUES \
         (1, 'alpha', 10), (2, 'beta', 25), (3, 'alpha', 40), (4, 'beta', 5)",
    )
    .expect("inserts via TableStorage::create_writer");

    assert_eq!(db.value("SELECT count(*) FROM scores").expect("count(*)"), Value::BigInt(4));

    let filtered: Vec<Vec<Value>> = db
        .query("SELECT team, score FROM scores WHERE score >= 25 ORDER BY id")
        .expect("projected filtered select via ScannerCursor")
        .rows()
        .collect();
    assert_eq!(
        filtered,
        vec![
            vec![Value::Varchar("beta".into()), Value::BigInt(25)],
            vec![Value::Varchar("alpha".into()), Value::BigInt(40)],
        ]
    );

    // This scanner deliberately ignores pruning hints. Its residual must
    // still run and LIMIT must not cut off matching rows before filtering.
    let result = db.query("SELECT team FROM scores WHERE score >= 25 LIMIT 1").unwrap();
    assert_eq!(result.rows().next().unwrap(), vec![Value::Varchar("beta".into())]);
    let request = storage.requests.read().unwrap().last().unwrap().clone();
    assert_eq!(request.columns, vec![1, 2]);
    assert_eq!(request.filters.len(), 1);
    assert_eq!(request.filters[0].column, 2);
    assert_eq!(request.limit, None);
    db.query("SELECT team FROM scores LIMIT 1 OFFSET 1").unwrap();
    let request = storage.requests.read().unwrap().last().unwrap().clone();
    assert_eq!(request.columns, vec![1]);
    assert_eq!(request.limit, Some(2));

    let grouped: Vec<Vec<Value>> = db
        .query("SELECT team, sum(score) FROM scores GROUP BY team ORDER BY team")
        .expect("group by over external TableStorage")
        .rows()
        .collect();
    assert_eq!(
        grouped,
        vec![
            vec![Value::Varchar("alpha".into()), Value::HugeInt(50)],
            vec![Value::Varchar("beta".into()), Value::HugeInt(30)],
        ]
    );

    let backend =
        db.with_table_storage(&name, |s| s.backend_name()).expect("resolves custom TableStorage");
    assert_eq!(backend, "external_custom");
}
