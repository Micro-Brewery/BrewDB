//! End-to-end integration test proving a completely custom non-`CaskTable` [`TableStorage`]
//! (implementing only [`TableStorage`], [`TableScanner`], [`LocalScanCursor`], and [`TableWriter`]
//! with `row_storage() == None`) executes `SELECT`, projection, fused `WHERE` filtering,
//! `COUNT(*)`, `GROUP BY`, and `INSERT` through the public [`brew::Database`] facade.

use std::any::Any;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use brew::functions::{
    LocalTableWriter, TableStorage, TableWriter, TxnContext, WriteCapabilities, WriteWorkers,
};
use brew::{Database, Field, LogicalType, Value};
use brew_catalog::QualifiedName;
use brew_common::{Error, Result};
use brew_storage::table_scanner::{
    LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest, ScanStatus,
    TableScanner, TableStatistics,
};
use brew_vector::Chunk;

#[derive(Debug)]
struct ExternalTable {
    parallel: bool,
    events: Arc<RwLock<Vec<&'static str>>>,
    fail: Option<&'static str>,
    requests: RwLock<Vec<ScanRequest>>,
    schema: Vec<Field>,
    chunks: Arc<RwLock<Vec<Chunk>>>,
    revision: Arc<AtomicU64>,
}

impl ExternalTable {
    fn new(schema: Vec<Field>) -> Self {
        Self {
            parallel: false,
            events: Arc::default(),
            fail: None,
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
struct Workers {
    events: Arc<RwLock<Vec<&'static str>>>,
    staged: RwLock<Vec<Chunk>>,
    fail: Option<&'static str>,
}

impl WriteWorkers for Workers {
    fn capabilities(&self) -> WriteCapabilities {
        WriteCapabilities { parallel: true, keeps_morsels: true, gather_rows: 4096 }
    }
    fn local(self: Arc<Self>) -> Box<dyn LocalTableWriter> {
        Box::new(Worker { owner: self, chunks: Vec::new() })
    }
}

#[derive(Debug)]
struct Worker {
    owner: Arc<Workers>,
    chunks: Vec<Chunk>,
}

impl LocalTableWriter for Worker {
    fn start_morsel(&mut self, _: u64) -> Result<()> {
        self.owner.events.write().unwrap().push("morsel");
        Ok(())
    }
    fn push(&mut self, chunk: Chunk) -> Result<()> {
        self.owner.events.write().unwrap().push("push");
        self.chunks.push(chunk);
        Ok(())
    }
    fn finish(self: Box<Self>) -> Result<()> {
        self.owner.events.write().unwrap().push("combine");
        self.owner.staged.write().unwrap().extend(self.chunks);
        if self.owner.fail == Some("combine") {
            return Err(Error::internal("injected combine failure"));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct ExternalWriter {
    workers: Option<Arc<Workers>>,
    events: Arc<RwLock<Vec<&'static str>>>,
    fail: Option<&'static str>,
    chunks: Arc<RwLock<Vec<Chunk>>>,
    revision: Arc<AtomicU64>,
    staged: Vec<Chunk>,
}

impl TableWriter for ExternalWriter {
    fn workers(&self) -> Option<Arc<dyn WriteWorkers>> {
        self.workers.clone().map(|w| w as Arc<dyn WriteWorkers>)
    }

    fn append(&mut self, chunk: &Chunk) -> Result<u64> {
        self.events.write().unwrap().push("append");
        if self.fail == Some("append") || (self.fail == Some("second") && !self.staged.is_empty()) {
            return Err(Error::internal("injected append failure"));
        }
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
        self.events.write().unwrap().push("finish");
        if self.fail == Some("finish") {
            return Err(Error::internal("injected finish failure"));
        }
        let mut guard =
            self.chunks.write().map_err(|_| Error::internal("external chunks lock poisoned"))?;
        guard.extend(self.staged);
        if let Some(workers) = self.workers {
            guard.append(&mut workers.staged.write().unwrap());
        }
        self.revision.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    fn abort(self: Box<Self>) -> Result<()> {
        self.events.write().unwrap().push("abort");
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

    fn supports_parallel_write(&self) -> bool {
        self.parallel
    }

    fn create_writer(&self, _txn: &TxnContext) -> Result<Box<dyn TableWriter>> {
        self.events.write().unwrap().push("create");
        if self.fail == Some("create") {
            return Err(Error::internal("injected create failure"));
        }
        Ok(Box::new(ExternalWriter {
            workers: (self.parallel && self.fail != Some("missing")).then(|| {
                Arc::new(Workers {
                    events: self.events.clone(),
                    staged: RwLock::default(),
                    fail: self.fail,
                })
            }),
            events: self.events.clone(),
            fail: self.fail,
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

fn destination(fail: Option<&'static str>) -> (Database, Arc<ExternalTable>) {
    writer_destination(false, fail)
}

fn writer_destination(
    parallel: bool,
    fail: Option<&'static str>,
) -> (Database, Arc<ExternalTable>) {
    let db = Database::new();
    let mut table = ExternalTable::new(vec![Field::new("id", LogicalType::Integer)]);
    table.fail = fail;
    table.parallel = parallel;
    let table = Arc::new(table);
    db.register_table_storage(QualifiedName::new("memory", "main", "dst"), table.clone()).unwrap();
    (db, table)
}

#[test]
fn a_writer_is_aborted_once_on_source_or_append_failure_and_never_after_finish() {
    for backend in ["vectorized", "compiled"] {
        for fail in [Some("create"), Some("second"), Some("finish"), None] {
            let (db, table) = destination(fail);
            db.execute("CREATE TABLE src AS SELECT i::INTEGER AS i FROM range(20000) t(i)")
                .unwrap();
            db.execute(&format!("SET engine = '{backend}'")).unwrap();
            let sql = if fail.is_some() {
                "INSERT INTO dst SELECT i FROM src"
            } else {
                "INSERT INTO dst SELECT i + 2147464000 FROM src"
            };
            let error = db.execute(sql).unwrap_err();
            let calls = table.events.read().unwrap();
            assert_eq!(calls.first(), Some(&"create"), "{backend} {error}");
            assert_eq!(calls.iter().filter(|&&c| c == "create").count(), 1);
            match fail {
                Some("create") => assert_eq!(*calls, ["create"]),
                Some("finish") => assert_eq!(calls.last(), Some(&"finish")),
                _ => {
                    assert!(calls.contains(&"append"), "{backend} {calls:?}");
                    assert_eq!(calls.last(), Some(&"abort"));
                    assert_eq!(calls.iter().filter(|&&c| c == "abort").count(), 1);
                    assert!(!calls.contains(&"finish"));
                }
            }
            assert!(table.chunks.read().unwrap().is_empty());
        }
    }
}

#[test]
fn all_append_interfaces_propagate_the_same_writer_failure() {
    let (db, table) = destination(Some("append"));
    let con = db.connect();
    let target = con.load_target(&["dst"]).unwrap();
    let mut app = con.appender("dst").unwrap();
    app.append_row([Value::Integer(1)]).unwrap();
    let stmt = con.prepare("INSERT INTO dst VALUES (?)").unwrap();
    for result in [
        db.execute("INSERT INTO dst VALUES (1)").map(|_| ()),
        db.append("dst", &[vec![Value::Integer(1)]]),
        app.flush(),
        con.load(&target, &[0], vec![vec![Value::Integer(1)]], 1),
        stmt.execute(&[Value::Integer(1)]).map(|_| ()),
    ] {
        assert!(result.unwrap_err().to_string().contains("injected append failure"));
    }
    drop(app);
    assert_eq!(*table.events.read().unwrap(), ["create", "append", "abort"].repeat(5));
}

#[test]
fn immediately_publishing_writer_refuses_transactions_before_reading_the_source() {
    let (db, table) = destination(None);
    let con = db.connect();
    con.execute("CREATE SEQUENCE s").unwrap();
    con.execute("BEGIN").unwrap();
    assert!(con.execute("INSERT INTO dst SELECT nextval('s')").is_err());
    con.execute("ROLLBACK").unwrap();
    assert!(table.events.read().unwrap().is_empty());
    assert_eq!(con.value("SELECT nextval('s')").unwrap(), Value::BigInt(1));
}

#[test]
fn returning_errors_abort_external_writes_before_publication() {
    let (db, table) = destination(None);
    let err = db.execute("INSERT INTO dst VALUES (1),(300) RETURNING id::TINYINT").unwrap_err();
    assert!(err.to_string().contains("300"), "{err}");
    assert!(table.chunks.read().unwrap().is_empty());
    assert_eq!(*table.events.read().unwrap(), ["create", "append", "abort"]);
    let result = db.execute("INSERT INTO dst VALUES (17) RETURNING id").unwrap();
    assert_eq!(result.value_at(0, 0), Value::Integer(17));
    assert_eq!(table.events.read().unwrap().last(), Some(&"finish"));
}

#[test]
fn both_backends_deliver_to_external_workers_and_publish_once() {
    for backend in ["vectorized", "compiled"] {
        let (db, table) = writer_destination(true, None);
        db.execute("CREATE TABLE src AS SELECT i::INTEGER AS i FROM range(20000) t(i)").unwrap();
        db.execute(&format!("SET engine = '{backend}'")).unwrap();
        let result = db.execute("INSERT INTO dst SELECT i FROM src").unwrap();
        assert_eq!(result.metrics().unwrap().codegen.tier.is_some(), backend == "compiled");
        assert_eq!(db.value("SELECT count(*) FROM dst").unwrap(), Value::BigInt(20000));
        assert_eq!(db.value("SELECT sum(id) FROM dst").unwrap(), Value::HugeInt(199_990_000));
        let events = table.events.read().unwrap();
        assert_eq!(events.first(), Some(&"create"));
        assert!(events.contains(&"push") && events.contains(&"combine"));
        if backend == "vectorized" {
            assert!(events.contains(&"morsel"));
        }
        assert!(!events.contains(&"append"));
        assert_eq!(events.last(), Some(&"finish"));
        assert_eq!(events.iter().filter(|&&e| e == "finish").count(), 1);
        drop(events);
        table.events.write().unwrap().clear();
        assert!(db.execute("INSERT INTO dst SELECT i + 2147464000 FROM src").is_err());
        assert_eq!(table.events.read().unwrap().last(), Some(&"abort"));
        assert_eq!(db.value("SELECT count(*) FROM dst").unwrap(), Value::BigInt(20000));
    }
}

#[test]
fn parallel_writer_failures_never_retry_on_the_serial_interface() {
    for fail in ["missing", "combine", "finish"] {
        let (db, table) = writer_destination(true, Some(fail));
        db.execute("INSERT INTO dst VALUES (1)").unwrap_err();
        let events = table.events.read().unwrap();
        assert!(!events.contains(&"append"));
        assert_eq!(events.iter().filter(|&&e| e == "create").count(), 1);
        assert_eq!(events.last(), Some(if fail == "finish" { &"finish" } else { &"abort" }));
        assert!(table.chunks.read().unwrap().is_empty());
    }
}

#[test]
fn appender_uses_workers_but_returning_defers_delivery_until_validation() {
    let (db, table) = writer_destination(true, None);
    let con = db.connect();
    let mut app = con.appender("dst").unwrap();
    app.append_row([Value::Integer(7)]).unwrap();
    app.flush().unwrap();
    assert!(table.events.read().unwrap().contains(&"push"));
    table.events.write().unwrap().clear();
    db.execute("INSERT INTO dst VALUES (300) RETURNING id::TINYINT").unwrap_err();
    assert_eq!(*table.events.read().unwrap(), ["create", "append", "abort"]);
    assert_eq!(db.value("SELECT id FROM dst").unwrap(), Value::Integer(7));
}

#[test]
fn outer_join_drain_uses_the_same_ordered_writer() {
    let (db, table) = destination(None);
    db.execute("SET engine = 'vectorized'").unwrap();
    db.execute("INSERT INTO dst SELECT b.k::INTEGER FROM range(5) a(k) RIGHT JOIN range(3, 9) b(k) ON a.k = b.k").unwrap();
    let rows: Vec<_> = db.query("SELECT id FROM dst ORDER BY id").unwrap().rows().collect();
    assert_eq!(rows, (3..9).map(|i| vec![Value::Integer(i)]).collect::<Vec<_>>());
    let events = table.events.read().unwrap();
    assert_eq!(events.iter().filter(|&&e| e == "create").count(), 1);
    assert_eq!(events.iter().filter(|&&e| e == "finish").count(), 1);
}

#[test]
fn empty_input_does_not_publish_either_writer() {
    for parallel in [false, true] {
        let (db, table) = writer_destination(parallel, None);
        db.execute("INSERT INTO dst SELECT 1 WHERE false").unwrap();
        assert!(table.chunks.read().unwrap().is_empty());
        let events = table.events.read().unwrap();
        if parallel {
            assert_eq!(events.first(), Some(&"create"));
            assert_eq!(events.last(), Some(&"abort"));
            assert!(!events.contains(&"finish"));
        } else {
            assert!(events.is_empty());
        }
    }
}
