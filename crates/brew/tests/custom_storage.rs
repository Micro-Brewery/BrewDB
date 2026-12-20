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
use brew_storage::RowAccess;
use brew_storage::persisted::FrequencyPrefix;
use brew_storage::table_scanner::{
    LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest, ScanStatus,
    TableScanner, TableStatistics,
};
use brew_vector::{Chunk, Vector};

#[derive(Debug)]
struct ExternalTable {
    cursors: Arc<CursorCounts>,
    accesses: AtomicUsize,
    columnar: Option<Columns>,
    parallel: bool,
    events: Arc<RwLock<Vec<&'static str>>>,
    fail: Option<&'static str>,
    scans: RwLock<Vec<ScanRecord>>,
    commit_on_scan: RwLock<Option<brew::Connection>>,
    write_contexts: RwLock<Vec<TxnContext>>,
    prepare_calls: Arc<AtomicUsize>,
    schema: Vec<Field>,
    chunks: Arc<RwLock<Vec<Chunk>>>,
    revision: Arc<AtomicU64>,
}

#[derive(Debug)]
struct ScanRecord {
    txn: TxnContext,
    table_revision: u64,
    request: ScanRequest,
    opened_before: usize,
    dropped_before: usize,
}

impl ExternalTable {
    fn new(schema: Vec<Field>) -> Self {
        Self {
            accesses: AtomicUsize::default(),
            cursors: Arc::default(),
            columnar: None,
            parallel: false,
            events: Arc::default(),
            fail: None,
            scans: RwLock::default(),
            commit_on_scan: RwLock::default(),
            write_contexts: RwLock::default(),
            prepare_calls: Arc::default(),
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
    fail: Option<&'static str>,
    cursors: Arc<CursorCounts>,
    prepare_calls: Arc<AtomicUsize>,
    schema: Vec<Field>,
    columns: Vec<usize>,
    chunks: Vec<Chunk>,
    cursor: Arc<AtomicUsize>,
}

#[derive(Debug)]
struct ExternalCursor {
    fail: Option<&'static str>,
    counts: Arc<CursorCounts>,
    columns: Vec<usize>,
    chunks: Vec<Chunk>,
    cursor: Arc<AtomicUsize>,
}

#[derive(Default, Debug)]
struct CursorCounts {
    init_calls: AtomicUsize,
    opened: AtomicUsize,
    dropped: AtomicUsize,
    reads: AtomicUsize,
    interrupt: RwLock<Option<brew::Connection>>,
}

impl Drop for ExternalCursor {
    fn drop(&mut self) {
        self.counts.dropped.fetch_add(1, Ordering::Relaxed);
    }
}

impl LocalScanCursor for ExternalCursor {
    fn next_chunk(&mut self, out: &mut Chunk) -> Result<ScanStatus> {
        self.counts.reads.fetch_add(1, Ordering::Relaxed);
        if self.fail == Some("read") {
            return Err(Error::internal("injected read failure"));
        }
        if let Some(connection) = self.counts.interrupt.write().unwrap().take() {
            connection.interrupt();
            return Ok(ScanStatus::HaveMore);
        }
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
        let call = self.prepare_calls.fetch_add(1, Ordering::Relaxed);
        if self.fail == Some("prepare") || (self.fail == Some("prepare_once") && call == 0) {
            return Err(Error::internal("injected prepare failure"));
        }
        let rows: u64 = self.chunks.iter().map(|c| c.len() as u64).sum();
        Ok(MorselPlan {
            morsel_count: Some(self.chunks.len()),
            estimated_rows: Some(rows),
            max_threads: hints.max_threads.max(1),
        })
    }

    fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
        self.cursors.init_calls.fetch_add(1, Ordering::Relaxed);
        if self.fail == Some("init") {
            return Err(Error::internal("injected init failure"));
        }
        self.cursors.opened.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(ExternalCursor {
            fail: self.fail,
            counts: self.cursors.clone(),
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
    fn row_access(&self) -> Option<&dyn RowAccess> {
        self.accesses.fetch_add(1, Ordering::Relaxed);
        self.columnar.as_ref().map(|columns| columns as &dyn RowAccess)
    }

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
        txn: &TxnContext,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        self.scans.write().unwrap().push(ScanRecord {
            txn: *txn,
            table_revision: self.revision(),
            request: request.clone(),
            opened_before: self.cursors.opened.load(Ordering::Relaxed),
            dropped_before: self.cursors.dropped.load(Ordering::Relaxed),
        });
        let holder = self.commit_on_scan.write().unwrap().take();
        if let Some(holder) = holder {
            holder.execute("COMMIT")?;
        }
        if self.fail == Some("scan") {
            return Err(Error::internal("injected scanner failure"));
        }
        let chunks = self
            .chunks
            .read()
            .map_err(|_| Error::internal("external chunks lock poisoned"))?
            .clone();
        let columns = request.columns.clone();
        let schema = columns.iter().map(|&idx| self.schema[idx].clone()).collect();
        Ok(Arc::new(ExternalScan {
            cursors: self.cursors.clone(),
            fail: self.fail,
            prepare_calls: self.prepare_calls.clone(),
            schema,
            columns,
            chunks,
            cursor: Arc::new(AtomicUsize::new(0)),
        }))
    }

    fn supports_parallel_write(&self) -> bool {
        self.parallel
    }

    fn create_writer(&self, txn: &TxnContext) -> Result<Box<dyn TableWriter>> {
        self.write_contexts.write().unwrap().push(*txn);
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
    let request = storage.scans.read().unwrap().last().unwrap().request.clone();
    assert_eq!(request.columns, vec![1, 2]);
    assert_eq!(request.filters.len(), 1);
    assert_eq!(request.filters[0].column, 2);
    assert_eq!(request.limit, None);
    db.query("SELECT team FROM scores LIMIT 1 OFFSET 1").unwrap();
    let request = storage.scans.read().unwrap().last().unwrap().request.clone();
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

#[test]
fn scanner_context_tracks_the_selected_view_across_prepared_executions() {
    let (db, table) = destination(None);
    db.execute("INSERT INTO dst VALUES (42)").unwrap();
    db.execute("CREATE TABLE versions(i INTEGER)").unwrap();
    db.execute("INSERT INTO versions VALUES (0)").unwrap();
    let con = db.connect();
    let statement =
        con.prepare("SELECT id, i, txid_current() FROM dst CROSS JOIN versions").unwrap();
    // This plan can be kept across transactions, unlike the one folding txid_current().
    let cached = con.prepare("SELECT id FROM dst").unwrap();
    let cached_view = || {
        let before = table.scans.read().unwrap().len();
        assert_eq!(cached.value(&[]).unwrap(), Value::Integer(42));
        let seen = table.scans.read().unwrap();
        assert_eq!(seen.len(), before + 1);
        seen[before].txn
    };
    assert!(table.scans.read().unwrap().is_empty());
    let read = |version| {
        let before = table.scans.read().unwrap().len();
        let result = statement.execute(&[]).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result.value_at(0, 0), Value::Integer(42));
        assert_eq!(result.value_at(0, 1), Value::Integer(version));
        let seen = table.scans.read().unwrap();
        assert_eq!(seen.len(), before + 1);
        assert_eq!(table.prepare_calls.load(Ordering::Relaxed), seen.len());
        let txn = seen[before].txn;
        assert_eq!(result.value_at(0, 2), Value::UBigInt(txn.id.0));
        txn
    };
    let first = read(0);
    assert_ne!(first.id.0, 0);
    assert_ne!(first.snapshot_revision, 0);
    assert!(first.read_only);
    con.execute("BEGIN").unwrap();
    db.execute("UPDATE versions SET i = 1").unwrap();
    let before_read = brew_catalog::revision_now();
    let held = read(1);
    assert_ne!(held.id, first.id);
    assert!(!held.read_only);
    assert!(held.snapshot_revision >= before_read && before_read > first.snapshot_revision);
    db.execute("UPDATE versions SET i = 2").unwrap();
    assert_eq!(cached_view(), held);
    assert_eq!(read(1), held);
    con.execute("ROLLBACK").unwrap();
    let next = read(2);
    assert_ne!(next.id, held.id);
    assert!(next.snapshot_revision > held.snapshot_revision);
    con.execute("BEGIN TRANSACTION READ ONLY").unwrap();
    db.execute("UPDATE versions SET i = 3").unwrap();
    let readonly = read(3);
    assert!(readonly.read_only);
    assert_ne!(readonly.id, next.id);
    assert!(readonly.snapshot_revision > next.snapshot_revision);
    db.execute("UPDATE versions SET i = 4").unwrap();
    assert_eq!(cached_view(), readonly);
    assert_eq!(read(3), readonly);
    con.execute("COMMIT").unwrap();
    let after = read(4);
    assert_ne!(after.id, readonly.id);
    assert!(after.snapshot_revision > readonly.snapshot_revision);
}

#[test]
fn first_statement_retry_reopens_the_scan_and_registers_reads_on_the_new_snapshot() {
    let (db, table) = destination(None);
    db.execute("SET threads = 1").unwrap();
    db.execute("SET lock_timeout = '10s'").unwrap();
    db.execute("INSERT INTO dst VALUES (1)").unwrap();
    db.execute("CREATE TABLE balances(id INTEGER, amount INTEGER)").unwrap();
    db.execute("INSERT INTO balances VALUES (1, 10)").unwrap();
    db.execute("CREATE TABLE rates(id INTEGER, delta INTEGER)").unwrap();
    db.execute("INSERT INTO rates VALUES (1, 2)").unwrap();
    let con = db.connect();
    let update = con
        .prepare(
            "UPDATE balances SET amount = amount + rates.delta
             FROM dst JOIN rates ON dst.id = rates.id WHERE balances.id = dst.id",
        )
        .unwrap();

    // Commit after the private snapshot is selected, before the UPDATE claims its row.
    // This forces a committed conflict without a race against the holder wait.
    let holder = db.connect();
    holder.execute("BEGIN").unwrap();
    holder.execute("UPDATE balances SET amount = 20").unwrap();
    *table.commit_on_scan.write().unwrap() = Some(holder);
    con.execute("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
    update.execute(&[]).unwrap();
    let scans = table.scans.read().unwrap();
    let [first, retry] = scans.as_slice() else { panic!("{scans:?}") };
    assert_ne!(first.txn.id.0, 0);
    assert_eq!(first.txn.id, retry.txn.id);
    assert!(!first.txn.read_only && !retry.txn.read_only);
    assert!(retry.txn.snapshot_revision > first.txn.snapshot_revision);
    assert_eq!(first.table_revision, retry.table_revision);
    assert_eq!(first.request.columns, [0]);
    assert_eq!(retry.request.columns, first.request.columns);
    assert_eq!((retry.opened_before, retry.dropped_before), (1, 1));
    assert_eq!(table.prepare_calls.load(Ordering::Relaxed), 2);
    assert_eq!(table.cursors.opened.load(Ordering::Relaxed), 2);
    assert_eq!(table.cursors.dropped.load(Ordering::Relaxed), 2);
    drop(scans);
    assert_eq!(con.value("SELECT amount FROM balances").unwrap(), Value::Integer(22));

    // The retry must protect its transactional source even though the first read set was discarded.
    db.execute("UPDATE rates SET delta = 3").unwrap();
    let error = con.execute("COMMIT").unwrap_err();
    assert!(error.message().contains("could not serialize access"), "{error}");
    assert_eq!(db.value("SELECT amount FROM balances").unwrap(), Value::Integer(20));
}

#[test]
fn recursive_rounds_share_the_seed_scan_context() {
    let (db, table) = destination(None);
    db.execute("INSERT INTO dst VALUES (1)").unwrap();
    db.execute("BEGIN TRANSACTION READ ONLY").unwrap();
    let result = db
        .query(
            "WITH RECURSIVE seq(i) AS (
                SELECT id FROM dst
                UNION ALL SELECT i + id FROM seq CROSS JOIN dst WHERE i < 3
             ) SELECT i FROM seq ORDER BY i",
        )
        .unwrap();
    let rows: Vec<_> = result.rows().flatten().collect();
    assert_eq!(rows, [Value::Integer(1), Value::Integer(2), Value::Integer(3)]);
    let scans = table.scans.read().unwrap();
    assert!(scans.len() > 1);
    let seed = scans[0].txn;
    assert_ne!(seed.id.0, 0);
    assert!(seed.read_only);
    assert!(scans.iter().all(|scan| scan.txn == seed));
    db.execute("COMMIT").unwrap();
}

#[test]
fn interrupted_recursive_scan_releases_its_cursor_and_restarts_with_fresh_deltas() {
    for backend in ["vectorized", "compiled"] {
        let (db, table) = destination(None);
        db.execute("INSERT INTO dst VALUES (1)").unwrap();
        let connection = db.connect();
        connection.execute("SET threads = 1").unwrap();
        connection.execute(&format!("SET engine = '{backend}'")).unwrap();
        let sql = "WITH RECURSIVE t(n) AS (
            SELECT 1 UNION ALL SELECT n + id FROM t, dst WHERE n < 3
        ) SELECT n FROM t ORDER BY n";
        let counts = &table.cursors;
        let before = db.memory().used();
        // Only the recursive term reads dst, so the anchor has already finished.
        *counts.interrupt.write().unwrap() = Some(connection.clone());
        let error = connection.query(sql).unwrap_err();
        assert_eq!(error.message(), "Interrupted!");
        assert_eq!(counts.opened.load(Ordering::Relaxed), 1);
        assert_eq!(counts.dropped.load(Ordering::Relaxed), 1);
        assert_eq!(db.memory().used(), before);

        let result = connection.query(sql).unwrap();
        assert_eq!(result.rows().flatten().collect::<Vec<_>>(), [1, 2, 3].map(Value::Integer));
        drop(result);
        // Three new bindings, including the final round that produces no rows.
        assert_eq!(table.prepare_calls.load(Ordering::Relaxed), 4);
        assert_eq!(counts.opened.load(Ordering::Relaxed), 4);
        assert_eq!(counts.dropped.load(Ordering::Relaxed), 4);
        assert_eq!(db.memory().used(), before);
    }
}

#[test]
fn scan_occurrences_get_independent_cursors_on_one_statement_view() {
    for backend in ["vectorized", "compiled"] {
        let (db, table) = destination(None);
        db.execute("INSERT INTO dst VALUES (1), (2)").unwrap();
        db.execute(&format!("SET engine = '{backend}'")).unwrap();
        let result = db
            .query("SELECT a.id, b.id FROM dst a JOIN dst b ON a.id = b.id ORDER BY a.id")
            .unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result.metrics().unwrap().codegen.tier.is_some(), backend == "compiled");
        let seen = table.scans.read().unwrap();
        assert_eq!(seen.len(), 2);
        assert_eq!(table.accesses.load(Ordering::Relaxed), 1);
        assert_eq!(table.prepare_calls.load(Ordering::Relaxed), 2);
        assert_eq!(seen[0].txn, seen[1].txn);
        assert_ne!(seen[0].txn.id.0, 0);
        assert!(seen[0].txn.read_only);
        assert_ne!(seen[0].txn.snapshot_revision, 0);
        assert_eq!(seen[0].table_revision, seen[1].table_revision);
        let opened = table.cursors.opened.load(Ordering::Relaxed);
        assert!(opened >= 2);
        assert_eq!(table.cursors.dropped.load(Ordering::Relaxed), opened);
    }
}

#[test]
fn compiled_aggregates_open_each_plugin_scan_once_even_on_refusal() {
    for (sql, expected, refused) in [
        ("SELECT sum(id) FROM dst", Value::HugeInt(3), false),
        ("SELECT count(*) FROM dst", Value::BigInt(2), false),
        (
            "SELECT row_number() OVER () FROM (SELECT sum(id) AS s FROM dst) q",
            Value::BigInt(1),
            true,
        ),
    ] {
        let (db, table) = destination(None);
        db.execute("INSERT INTO dst VALUES (1), (2)").unwrap();
        db.execute("SET engine = 'compiled'").unwrap();
        let before = brew_catalog::revision_now();
        let result = db.query(sql).unwrap();
        assert_eq!(result.value_at(0, 0), expected, "{sql}");
        assert_eq!(result.metrics().unwrap().codegen.tier.is_some(), !refused, "{sql}");
        assert_eq!(db.refusals().len(), usize::from(refused), "{sql}");
        let scans = table.scans.read().unwrap();
        assert_eq!(scans.len(), 1, "{sql}");
        let txn = scans[0].txn;
        assert!(txn.read_only && txn.id.0 != 0, "{sql}");
        assert!((before..=brew_catalog::revision_now()).contains(&txn.snapshot_revision), "{sql}");
        assert_eq!(table.prepare_calls.load(Ordering::Relaxed), 1, "{sql}");
    }
}

#[test]
fn codegen_does_not_open_the_source_and_insert_select_uses_the_statement_view() {
    for backend in ["vectorized", "compiled"] {
        let (db, table) = destination(None);
        db.execute("INSERT INTO dst VALUES (1), (2)").unwrap();
        db.execute("CREATE TABLE copied(i INTEGER)").unwrap();
        db.execute(&format!("SET engine = '{backend}'")).unwrap();
        db.query("EXPLAIN (CODEGEN) SELECT id FROM dst").unwrap();
        assert!(table.scans.read().unwrap().is_empty());
        let con = db.connect();
        con.execute("BEGIN").unwrap();
        con.query("SELECT id FROM dst").unwrap();
        con.execute("INSERT INTO copied SELECT id FROM dst").unwrap();
        assert_eq!(
            con.query("SELECT count(*) FROM copied").unwrap().value_at(0, 0),
            Value::BigInt(2)
        );
        con.execute("ROLLBACK").unwrap();
        assert_eq!(
            db.query("SELECT count(*) FROM copied").unwrap().value_at(0, 0),
            Value::BigInt(0)
        );
        let seen = table.scans.read().unwrap();
        assert_eq!(seen.len(), 2, "{backend}");
        assert_eq!(seen[0].txn, seen[1].txn);
        assert!(!seen[0].txn.read_only);
        assert_eq!(table.prepare_calls.load(Ordering::Relaxed), 2);
    }
}

#[test]
fn a_scanner_error_is_final_and_cannot_retry_in_the_other_engine() {
    for backend in ["vectorized", "compiled"] {
        let (db, table) = destination(Some("scan"));
        db.execute("INSERT INTO dst VALUES (1)").unwrap();
        db.execute(&format!("SET engine = '{backend}'")).unwrap();
        let error = db.query("SELECT sum(id) FROM dst").unwrap_err();
        assert!(error.message().contains("injected scanner failure"), "{error}");
        assert_eq!(table.scans.read().unwrap().len(), 1);
        assert_eq!(table.prepare_calls.load(Ordering::Relaxed), 0);
        assert!(db.refusals().is_empty());
    }
}

#[test]
fn autocommit_reads_and_external_writers_use_distinct_transaction_ids() {
    let (db, table) = destination(None);
    for _ in 0..6 {
        db.query("SELECT id FROM dst").unwrap();
        db.execute("INSERT INTO dst VALUES (1)").unwrap();
    }
    let reads = table.scans.read().unwrap();
    let writes = table.write_contexts.read().unwrap();
    assert_eq!((reads.len(), writes.len()), (6, 6));
    assert!(reads.iter().all(|scan| scan.txn.read_only));
    assert!(writes.iter().all(|view| !view.read_only));
    let ids: std::collections::HashSet<_> =
        reads.iter().map(|scan| &scan.txn).chain(writes.iter()).map(|view| view.id.0).collect();
    assert!(!ids.contains(&0));
    assert_eq!(ids.len(), reads.len() + writes.len());
}

#[test]
fn prepared_results_keep_their_rows_and_metrics_across_backend_changes() {
    let (db, table) = destination(None);
    let connection = db.connect();
    let statement = connection.prepare("SELECT sum(id) AS total FROM dst").unwrap();
    let mut results = Vec::new();
    for (index, engine) in ["vectorized", "compiled", "vectorized"].into_iter().enumerate() {
        db.execute("INSERT INTO dst VALUES (1)").unwrap();
        db.execute(&format!("SET engine = '{engine}'")).unwrap();
        let result = statement.execute(&[]).unwrap();
        assert_eq!(result.names(), &["total"]);
        assert_eq!(result.types(), &[LogicalType::HugeInt]);
        assert_eq!(table.prepare_calls.load(Ordering::Relaxed), index + 1);
        let metrics = result.metrics().unwrap();
        assert_eq!(metrics.codegen.tier.is_some(), engine == "compiled");
        let timing = &metrics.timing;
        assert_eq!(timing.parse_ns, 0);
        assert_eq!(
            timing.total_ns,
            timing.bind_ns + timing.optimize_ns + timing.physical_ns + timing.execute_ns
        );
        if engine == "compiled" {
            assert_eq!(timing.physical_ns, timing.codegen_ns);
        } else {
            assert_eq!(timing.codegen_ns, 0);
        }
        results.push(result);
    }
    assert!(db.refusals().is_empty());
    let mut ids = std::collections::HashSet::new();
    for (result, total) in results.iter().zip(1..=3) {
        assert_eq!(result.value_at(0, 0), Value::HugeInt(total));
        assert!(ids.insert(result.metrics().unwrap().query.query_id.unwrap()));
    }
}

/// A one-block plugin with an optional exact sum. Cursor construction asks for the block
/// length even when the cursor is later discarded without ever reading a row.
#[derive(Clone, Debug, Default)]
struct Columns {
    sum: Arc<RwLock<Option<i128>>>,
    frequencies: Arc<RwLock<Option<FrequencyPrefix>>>,
    probes: Arc<AtomicUsize>,
    ranges: Arc<AtomicUsize>,
    chunk_counts: Arc<AtomicUsize>,
    lengths: Arc<AtomicUsize>,
    reads: Arc<AtomicUsize>,
    fail: bool,
}

impl RowAccess for Columns {
    fn frequency_prefix(&self, column: usize) -> Result<Option<FrequencyPrefix>> {
        assert_eq!(column, 0);
        self.probes.fetch_add(1, Ordering::Relaxed);
        Ok(self.frequencies.read().unwrap().clone())
    }

    fn exact_extremes(
        &self,
        column: usize,
    ) -> Result<Option<(brew_common::bounds::Bound, brew_common::bounds::Bound)>> {
        use brew_common::bounds::Bound;
        assert_eq!(column, 0);
        self.ranges.fetch_add(1, Ordering::Relaxed);
        Ok(Some((Bound::Int(1), Bound::Int(2))))
    }
    fn distinct_values(&self, column: usize) -> Result<Option<u64>> {
        assert_eq!(column, 0);
        self.probes.fetch_add(1, Ordering::Relaxed);
        Ok(Some(2))
    }
    fn share(&self) -> Arc<dyn RowAccess> {
        Arc::new(self.clone())
    }
    fn len(&self) -> usize {
        2
    }
    fn types(&self) -> Vec<LogicalType> {
        vec![LogicalType::Integer]
    }
    fn chunk_count(&self) -> usize {
        self.chunk_counts.fetch_add(1, Ordering::Relaxed);
        1
    }
    fn chunk_len(&self, at: usize) -> Result<usize> {
        assert_eq!(at, 0);
        self.lengths.fetch_add(1, Ordering::Relaxed);
        Ok(2)
    }
    fn stripe_parts(&self) -> Vec<std::ops::Range<usize>> {
        std::iter::once(0..1).collect()
    }
    fn stripe_rows(&self, _: usize) -> usize {
        2
    }
    fn read(&self, at: usize, columns: &[usize]) -> Result<Chunk> {
        assert_eq!(at, 0);
        assert_eq!(columns, &[0]);
        self.reads.fetch_add(1, Ordering::Relaxed);
        Chunk::new(vec![Vector::from_values(
            LogicalType::Integer,
            &[Value::Integer(1), Value::Integer(2)],
        )?])
    }
    fn read_rows(&self, _: usize, _: &[usize], _: &[u32]) -> Result<Chunk> {
        unreachable!("no late materialization")
    }
    fn exact_sum(&self, column: usize) -> Result<Option<(i128, u64)>> {
        assert_eq!(column, 0);
        self.probes.fetch_add(1, Ordering::Relaxed);
        if self.fail {
            return Err(Error::internal("injected summary failure"));
        }
        Ok(self.sum.read().unwrap().map(|sum| (sum, 2)))
    }
}

fn columnar_table(fail: bool) -> (Database, Arc<ExternalTable>, Columns) {
    let db = Database::new();
    let columns = Columns { fail, ..Columns::default() };
    let mut table = ExternalTable::new(vec![Field::new("id", LogicalType::Integer)]);
    table.columnar = Some(columns.clone());
    let table = Arc::new(table);
    db.register_table_storage(QualifiedName::new("memory", "main", "dst"), table.clone()).unwrap();
    db.execute("SET engine = 'compiled'").unwrap();
    (db, table, columns)
}

#[test]
fn a_summary_miss_prepares_only_the_selected_scan() {
    for (sql, refused) in [
        ("SELECT sum(id) FROM dst", false),
        ("SELECT row_number() OVER (), s FROM (SELECT sum(id) AS s FROM dst) q", true),
    ] {
        let (db, table, columns) = columnar_table(false);
        let result = db.query(sql).unwrap();
        assert_eq!(result.value_at(0, usize::from(refused)), Value::HugeInt(3));
        assert_eq!(result.metrics().unwrap().codegen.tier.is_some(), !refused, "{sql}");
        assert_eq!(db.refusals().len(), usize::from(refused));
        assert_eq!(table.accesses.load(Ordering::Relaxed), 1, "{sql}");
        assert_eq!(columns.chunk_counts.load(Ordering::Relaxed), 1, "{sql}");
        assert_eq!(columns.lengths.load(Ordering::Relaxed), 1, "{sql}");
        assert_eq!(columns.probes.load(Ordering::Relaxed), 1, "{sql}");
        assert_eq!(columns.reads.load(Ordering::Relaxed), 1, "{sql}");
        assert!(table.scans.read().unwrap().is_empty());
    }
}

#[test]
fn grouped_statistics_replace_the_scan_only_for_the_current_execution() {
    for backend in ["vectorized", "compiled"] {
        let (db, table, columns) = columnar_table(false);
        db.execute(&format!("SET engine = '{backend}'")).unwrap();
        // The window forces a compilation refusal on a miss. Binding must
        // consume that miss without probing the prefix again.
        let statement = db
            .prepare(
                "SELECT id, n, row_number() OVER () FROM \
                 (SELECT id, count(*) AS n FROM dst GROUP BY id ORDER BY n DESC LIMIT 2) q",
            )
            .unwrap();
        for (attempt, hit, scans) in [(1, true, 0), (2, false, 1), (3, true, 1)] {
            *columns.frequencies.write().unwrap() = hit.then(|| FrequencyPrefix {
                entries: vec![(Value::Integer(1), 1), (Value::Integer(2), 1)],
                omitted_max: 0,
            });
            let result = statement.execute(&[]).unwrap();
            let mut rows: Vec<_> = result.rows().map(|row| row[..2].to_vec()).collect();
            rows.sort_by_key(|row| row[0].as_i64());
            assert_eq!(rows, [1, 2].map(|id| vec![Value::Integer(id), Value::BigInt(1)]));
            assert_eq!(columns.probes.load(Ordering::Relaxed), attempt, "{backend}");
            assert_eq!(columns.chunk_counts.load(Ordering::Relaxed), scans, "{backend}");
            assert_eq!(columns.reads.load(Ordering::Relaxed), scans, "{backend}");
        }
        assert_eq!(db.refusals().len(), usize::from(backend == "compiled"));
        // No TopN bound. Even with the prefix available this needs normal input.
        let result = db.query("SELECT id, count(*) FROM dst GROUP BY id").unwrap();
        assert_eq!(result.rows().count(), 2);
        assert_eq!(result.metrics().unwrap().codegen.tier.is_some(), backend == "compiled");
        assert_eq!(columns.probes.load(Ordering::Relaxed), 3);
        assert_eq!(columns.reads.load(Ordering::Relaxed), 2);
        assert!(table.scans.read().unwrap().is_empty());
    }
}

#[test]
fn prepared_aggregates_check_statistics_again_without_opening_a_cursor_on_a_hit() {
    let (db, table, columns) = columnar_table(false);
    let statement = db.prepare("SELECT sum(id) FROM dst").unwrap();
    for (attempt, sum, scans) in [(1, Some(3), 0), (2, None, 1), (3, Some(3), 1)] {
        *columns.sum.write().unwrap() = sum;
        let result = statement.execute(&[]).unwrap();
        assert_eq!(result.value_at(0, 0), Value::HugeInt(3));
        assert_eq!(result.metrics().unwrap().codegen.tier.is_some(), sum.is_none());
        assert_eq!(table.accesses.load(Ordering::Relaxed), attempt);
        assert_eq!(columns.probes.load(Ordering::Relaxed), attempt);
        assert_eq!(columns.chunk_counts.load(Ordering::Relaxed), scans);
        assert_eq!(columns.lengths.load(Ordering::Relaxed), scans);
        assert_eq!(columns.reads.load(Ordering::Relaxed), scans);
    }
    assert!(table.scans.read().unwrap().is_empty());
    assert!(db.refusals().is_empty());
}

#[test]
fn summary_errors_are_final_and_static_explain_does_not_read_the_summary() {
    let (db, table, columns) = columnar_table(true);
    db.query("EXPLAIN (CODEGEN) SELECT sum(id) FROM dst").unwrap();
    assert_eq!(columns.probes.load(Ordering::Relaxed), 0);
    let err = db.query("SELECT sum(id) FROM dst").unwrap_err();
    assert!(err.message().contains("injected summary failure"));
    assert_eq!(columns.probes.load(Ordering::Relaxed), 1);
    assert_eq!(columns.chunk_counts.load(Ordering::Relaxed), 0);
    assert_eq!(columns.lengths.load(Ordering::Relaxed), 0);
    assert_eq!(columns.reads.load(Ordering::Relaxed), 0);
    assert!(table.scans.read().unwrap().is_empty());
    assert!(db.refusals().is_empty());
}

#[test]
fn a_distinct_count_can_use_the_dictionary_after_grouping_rewrite() {
    let (db, _, columns) = columnar_table(false);
    let result = db.query("SELECT count(DISTINCT id) FROM dst").unwrap();
    assert_eq!(result.value_at(0, 0), Value::BigInt(2));
    assert_eq!(columns.probes.load(Ordering::Relaxed), 1);
    assert_eq!(columns.chunk_counts.load(Ordering::Relaxed), 0);
    assert_eq!(columns.lengths.load(Ordering::Relaxed), 0);
    assert_eq!(columns.reads.load(Ordering::Relaxed), 0);
}

#[test]
fn aggregate_statistics_are_scoped_to_each_input() {
    let (db, _, hit) = columnar_table(false);
    *hit.sum.write().unwrap() = Some(3);
    let miss = Columns::default();
    let mut other = ExternalTable::new(vec![Field::new("id", LogicalType::Integer)]);
    other.columnar = Some(miss.clone());
    db.register_table_storage(QualifiedName::new("memory", "main", "src"), Arc::new(other))
        .unwrap();
    let result = db.query("SELECT sum(id) FROM dst UNION ALL SELECT sum(id) FROM src").unwrap();
    assert_eq!(result.value_at(0, 0), Value::HugeInt(3));
    assert_eq!(result.value_at(1, 0), Value::HugeInt(3));
    for (columns, scans) in [(hit, 0), (miss, 1)] {
        assert_eq!(columns.probes.load(Ordering::Relaxed), 1);
        assert_eq!(columns.chunk_counts.load(Ordering::Relaxed), scans);
        assert_eq!(columns.lengths.load(Ordering::Relaxed), scans);
        assert_eq!(columns.reads.load(Ordering::Relaxed), scans);
    }
}

#[test]
fn paired_aggregates_share_the_same_column_statistics() {
    for (backend, disabled) in [
        ("vectorized", ""),
        ("compiled", ""),
        ("vectorized", "common_aggregate"),
        ("compiled", "common_aggregate"),
    ] {
        let (db, _, columns) = columnar_table(false);
        db.execute(&format!("SET disabled_optimizers = '{disabled}'")).unwrap();
        db.execute(&format!("SET engine = '{backend}'")).unwrap();
        *columns.sum.write().unwrap() = Some(3);
        let result = db.query("SELECT sum(id), min(id), avg(id), max(id) FROM dst").unwrap();
        assert_eq!(result.value_at(0, 0), Value::HugeInt(3));
        assert_eq!(result.value_at(0, 1), Value::Integer(1));
        assert_eq!(result.value_at(0, 2), Value::Double(1.5));
        assert_eq!(result.value_at(0, 3), Value::Integer(2));
        assert_eq!(columns.probes.load(Ordering::Relaxed), 1);
        assert_eq!(columns.ranges.load(Ordering::Relaxed), 1);
        assert_eq!(columns.chunk_counts.load(Ordering::Relaxed), 0);
        assert_eq!(columns.lengths.load(Ordering::Relaxed), 0);
        assert_eq!(columns.reads.load(Ordering::Relaxed), 0);
    }
}

#[test]
fn column_access_is_shared_within_one_execution_but_scan_state_is_per_occurrence() {
    for backend in ["vectorized", "compiled"] {
        let (db, table, columns) = columnar_table(false);
        db.execute(&format!("SET engine = '{backend}'")).unwrap();
        let sum = db.query("SELECT sum(id) FROM dst").unwrap();
        assert_eq!(sum.value_at(0, 0), Value::HugeInt(3));
        assert_eq!(table.accesses.load(Ordering::Relaxed), 1);
        assert_eq!(columns.probes.load(Ordering::Relaxed), 1);
        assert_eq!(columns.reads.load(Ordering::Relaxed), 1);
        let joined =
            db.query("SELECT a.id FROM dst a JOIN dst b ON a.id=b.id ORDER BY a.id").unwrap();
        assert_eq!(joined.metrics().unwrap().codegen.tier.is_some(), backend == "compiled");
        assert_eq!(joined.len(), 2);
        assert_eq!(joined.value_at(0, 0), Value::Integer(1));
        assert_eq!(joined.value_at(1, 0), Value::Integer(2));
        assert_eq!(table.accesses.load(Ordering::Relaxed), 2);
        assert_eq!(columns.chunk_counts.load(Ordering::Relaxed), 3);
        assert_eq!(columns.reads.load(Ordering::Relaxed), 3);
        assert!(table.scans.read().unwrap().is_empty());
    }
}

#[test]
fn a_prepare_error_belongs_to_one_execution_of_the_statement() {
    for backend in ["vectorized", "compiled"] {
        let (db, table) = destination(Some("prepare_once"));
        db.execute("INSERT INTO dst VALUES (1), (2)").unwrap();
        db.execute("SET threads = 1").unwrap();
        db.execute(&format!("SET engine = '{backend}'")).unwrap();
        if backend == "compiled" && cfg!(target_arch = "x86_64") {
            db.execute("SET qc_tier = 'direct'").unwrap();
        }
        let stmt = db.prepare("SELECT sum(id) FROM dst").unwrap();
        let err = stmt.execute(&[]).unwrap_err();
        assert!(err.message().contains("injected prepare failure"), "{err}");
        assert_eq!(table.prepare_calls.load(Ordering::Relaxed), 1);
        assert_eq!(table.cursors.opened.load(Ordering::Relaxed), 0);
        let result = stmt.execute(&[]).unwrap();
        assert_eq!(result.value_at(0, 0), Value::HugeInt(3));
        let code = &result.metrics().unwrap().codegen;
        assert_eq!(code.tier.is_some(), backend == "compiled");
        if backend == "compiled" && cfg!(target_arch = "x86_64") {
            assert_eq!(code.tier.as_deref(), Some("direct"));
            assert!(code.native > 0, "{code:?}");
        }
        assert!(db.refusals().is_empty());
        assert_eq!(table.scans.read().unwrap().len(), 2);
        assert_eq!(table.prepare_calls.load(Ordering::Relaxed), 2);
        assert_eq!(table.cursors.opened.load(Ordering::Relaxed), 1);
        assert_eq!(table.cursors.dropped.load(Ordering::Relaxed), 1);
    }
}

#[test]
fn plugin_failure_or_interrupt_releases_each_cursor_without_replaying() {
    for backend in ["compiled", "vectorized"] {
        for phase in ["prepare", "init", "read", "interrupt"] {
            let (db, table) = destination(Some(phase));
            let connection = db.connect();
            connection.execute("SET threads = 1").unwrap();
            connection.execute(&format!("SET engine = '{backend}'")).unwrap();
            let counts = &table.cursors;
            if phase == "interrupt" {
                *counts.interrupt.write().unwrap() = Some(connection.clone());
            }
            let err = connection.query("SELECT id FROM dst").unwrap_err();
            if phase == "interrupt" {
                assert_eq!(err.message(), "Interrupted!");
            } else {
                assert!(err.message().contains(&format!("injected {phase} failure")), "{err}");
            }
            assert!(db.refusals().is_empty());
            assert_eq!(table.scans.read().unwrap().len(), 1);
            assert_eq!(table.prepare_calls.load(Ordering::Relaxed), 1);
            assert_eq!(counts.init_calls.load(Ordering::Relaxed), usize::from(phase != "prepare"));
            let opened = usize::from(matches!(phase, "read" | "interrupt"));
            assert_eq!(counts.opened.load(Ordering::Relaxed), opened);
            assert_eq!(counts.reads.load(Ordering::Relaxed), opened);
            assert_eq!(counts.dropped.load(Ordering::Relaxed), opened);
            assert_eq!(connection.value("SELECT 1").unwrap(), Value::Integer(1));
        }
    }
}

#[test]
fn sibling_read_estimation_shares_table_access_with_execution() {
    for backend in ["vectorized", "compiled"] {
        for (kind, expected) in [("SEMI", 2), ("ANTI", 0)] {
            let (db, table, columns) = columnar_table(false);
            db.execute(&format!("SET engine = '{backend}'")).unwrap();
            let sql = format!("SELECT a.id FROM dst a {kind} JOIN dst b ON a.id=b.id");
            let result = db.query(&sql).unwrap();
            assert_eq!(result.len(), expected);
            assert_eq!(result.metrics().unwrap().codegen.tier.is_some(), backend == "compiled");
            assert_eq!(table.accesses.load(Ordering::Relaxed), 1);
            assert_eq!(columns.reads.load(Ordering::Relaxed), 2);
        }
    }
}
