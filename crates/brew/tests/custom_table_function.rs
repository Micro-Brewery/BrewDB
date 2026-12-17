//! End-to-end SQL execution tests for custom registered `TableFunction` and `ReplacementScan`.

use brew_common::bounds::{Bound, Op, Test};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use brew::functions::{ReplacementScan, TableFunction, TableFunctionArgs, TableFunctionBindData};
use brew::{Database, Field, LogicalType, Result, Value};
use brew_storage::table_scanner::{
    FilterPushdown, LocalScanCursor, MorselPlan, ScanHints, ScanRequest, ScanStatus, TableScanner,
};
use brew_vector::{Chunk, Vector};

#[derive(Debug)]
struct CustomSeqBind {
    schema: Vec<Field>,
    count: i64,
    prefix: String,
}

impl TableFunctionBindData for CustomSeqBind {
    fn schema(&self) -> &[Field] {
        &self.schema
    }
}

#[derive(Debug)]
struct CustomSeqScanner {
    columns: Vec<usize>,
    schema: Vec<Field>,
    count: i64,
    prefix: String,
}

#[derive(Debug)]
struct CustomSeqCursor {
    columns: Vec<usize>,
    count: i64,
    prefix: String,
    emitted: bool,
    blocked: usize,
}

impl LocalScanCursor for CustomSeqCursor {
    fn next_chunk(&mut self, out: &mut Chunk) -> Result<ScanStatus> {
        if self.emitted {
            return match self.prefix.as_str() {
                "fail_after_chunk" => Err(brew_common::Error::io("injected cursor error")),
                "stall_after_chunk" if self.blocked < 500 => {
                    self.blocked += 1;
                    std::thread::sleep(std::time::Duration::from_millis(2));
                    Ok(ScanStatus::Blocked)
                }
                _ => Ok(ScanStatus::Finished),
            };
        }
        self.emitted = true;
        let ids: Vec<Value> = (1..=self.count).map(Value::BigInt).collect();
        let labels: Vec<Value> =
            (1..=self.count).map(|i| Value::Varchar(format!("{}{i}", self.prefix))).collect();
        let id_vec = Vector::from_values(LogicalType::BigInt, &ids)?;
        let label_vec = Vector::from_values(LogicalType::Varchar, &labels)?;
        let vectors = [id_vec, label_vec];
        let output = self.columns.iter().map(|&i| vectors[i].clone()).collect();
        *out = Chunk::with_rows(output, ids.len())?;
        Ok(ScanStatus::HaveMore)
    }
}

impl TableScanner for CustomSeqScanner {
    fn name(&self) -> &'static str {
        "custom_seq"
    }

    fn schema(&self) -> &[Field] {
        &self.schema
    }

    fn prepare(&self, _hints: &ScanHints) -> Result<MorselPlan> {
        Ok(MorselPlan {
            morsel_count: Some(1),
            estimated_rows: u64::try_from(self.count).ok(),
            max_threads: 1,
        })
    }

    fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
        Ok(Box::new(CustomSeqCursor {
            columns: self.columns.clone(),
            count: self.count,
            prefix: self.prefix.clone(),
            emitted: false,
            blocked: 0,
        }))
    }
}

#[derive(Debug, Default)]
struct CustomSeqFunction {
    runtime: bool,
    names: Option<[&'static str; 2]>,
    binds: AtomicUsize,
    opens: AtomicUsize,
    pushdown: bool,
    requests: Mutex<Vec<ScanRequest>>,
}

impl CustomSeqFunction {
    fn fields(&self) -> Vec<Field> {
        let [id, label] = self.names.unwrap_or(["id", "label"]);
        vec![Field::new(id, LogicalType::BigInt), Field::new(label, LogicalType::Varchar)]
    }
}

impl TableFunction for CustomSeqFunction {
    fn name(&self) -> &str {
        "custom_seq"
    }

    fn aliases(&self) -> &[&str] {
        &["seq_alias"]
    }

    fn signature(
        &self,
        given: &brew::functions::TableFunctionTypes,
    ) -> Result<Option<brew::functions::TableFunctionSignature>> {
        if !self.runtime {
            return Ok(None);
        }
        if given.positional.len() != 1 || given.named.keys().any(|key| key != "prefix") {
            return Err(brew_common::Error::binder("custom_seq expects count and optional prefix"));
        }
        let mut arguments = given.clone();
        arguments.positional[0] = LogicalType::BigInt;
        for ty in arguments.named.values_mut() {
            *ty = LogicalType::Varchar;
        }
        Ok(Some(brew::functions::TableFunctionSignature { arguments, fields: self.fields() }))
    }

    fn supports_projection_pushdown(&self) -> bool {
        self.pushdown
    }

    fn supports_limit_pushdown(&self) -> bool {
        self.pushdown
    }

    fn filter_pushdown(&self, test: &Test) -> FilterPushdown {
        if !self.pushdown || test.column != 0 {
            return FilterPushdown::Unsupported;
        }
        match test.op {
            Op::LessOrEqual => FilterPushdown::Exact,
            _ => FilterPushdown::Inexact,
        }
    }

    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        self.binds.fetch_add(1, Ordering::Relaxed);
        let count = match args.positional.first() {
            Some(Value::Integer(n)) => i64::from(*n),
            Some(Value::BigInt(n)) => *n,
            Some(Value::TinyInt(n)) => i64::from(*n),
            Some(Value::SmallInt(n)) => i64::from(*n),
            _ => 3,
        };
        let prefix = match args.named.get("prefix") {
            Some(Value::Varchar(s)) => s.clone(),
            _ => "row_".to_string(),
        };
        let mut schema = self.fields();
        if prefix == "changed_schema" {
            schema.pop();
        }
        Ok(Arc::new(CustomSeqBind { schema, count, prefix }))
    }

    fn create_scanner(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        self.opens.fetch_add(1, Ordering::Relaxed);
        let data = bind_data.downcast_ref::<CustomSeqBind>().expect("CustomSeqBind");
        self.requests.lock().unwrap().push(request.clone());
        let mut count = data.count;
        for test in &request.filters {
            if let Test { column: 0, op: Op::LessOrEqual, value: Bound::Int(n) } = test {
                count = count.min(*n as i64);
            }
        }
        if let Some(limit) = request.limit {
            count = count.min(limit as i64);
        }
        let columns = if request.columns.is_empty() && !request.count_only {
            vec![0, 1]
        } else {
            request.columns.clone()
        };
        Ok(Arc::new(CustomSeqScanner {
            schema: columns.iter().map(|&i| data.schema[i].clone()).collect(),
            columns,
            count,
            prefix: data.prefix.clone(),
        }))
    }
}

#[derive(Debug)]
struct CustomSchemeReplacementScan;

impl ReplacementScan for CustomSchemeReplacementScan {
    fn name(&self) -> &str {
        "custom_scheme"
    }

    fn resolve(&self, table_name: &str) -> Option<(String, Vec<Value>)> {
        if table_name == "meta://settings" {
            return Some(("DUCKDB_SETTINGS".to_owned(), vec![]));
        }
        if table_name == "seq://builtin" {
            return Some(("range".to_owned(), vec![Value::BigInt(5)]));
        }
        let count: i64 = table_name.strip_prefix("seq://")?.parse().ok()?;
        Some(("custom_seq".to_string(), vec![Value::BigInt(count)]))
    }
}

#[test]
fn custom_table_function_and_replacement_scan_execute_end_to_end() -> Result<()> {
    let db = Database::new();
    db.register_table_function(Arc::new(CustomSeqFunction::default()))?;
    db.register_replacement_scan(Arc::new(CustomSchemeReplacementScan));

    assert_eq!(db.value("SELECT sum(i) FROM 'seq://builtin' AS t(i)")?, Value::HugeInt(10));
    assert_eq!(
        db.value("SELECT count(*) FROM 'meta://settings'")?,
        db.value("SELECT count(*) FROM duckdb_settings()")?
    );

    // Direct invocation with positional + named arguments, filter, and ORDER BY.
    let result = db.query(
        "SELECT id, label FROM custom_seq(4, prefix := 'item_') WHERE id >= 2 ORDER BY id DESC",
    )?;
    let rows: Vec<Vec<Value>> = result.rows().map(|row| row.to_vec()).collect();
    assert_eq!(
        rows,
        vec![
            vec![Value::BigInt(4), Value::Varchar("item_4".into())],
            vec![Value::BigInt(3), Value::Varchar("item_3".into())],
            vec![Value::BigInt(2), Value::Varchar("item_2".into())],
        ]
    );

    // ReplacementScan invocation (`seq://3` -> `custom_seq(3)`) with aggregation.
    let agg = db.query("SELECT count(*), sum(id) FROM 'seq://3'")?;
    let agg_rows: Vec<Vec<Value>> = agg.rows().map(|row| row.to_vec()).collect();
    assert_eq!(agg_rows, vec![vec![Value::BigInt(3), Value::HugeInt(6)]]);
    Ok(())
}

#[test]
fn alias_and_replacement_bind_independent_scan_requests_in_one_query() -> Result<()> {
    let db = Database::new();
    let function = Arc::new(CustomSeqFunction { pushdown: true, ..Default::default() });
    let id = db.register_table_function(function.clone())?;
    db.register_replacement_scan(Arc::new(CustomSchemeReplacementScan));
    assert_eq!(db.table_functions().id("SEQ_ALIAS"), Some(id));
    let result = db.query(
        "SELECT l.id, r.label FROM seq_alias(2) l CROSS JOIN 'seq://3' r
         WHERE l.id <= 1 AND r.id <= 2 ORDER BY r.label",
    )?;
    assert_eq!(
        result.rows().map(|row| row.to_vec()).collect::<Vec<_>>(),
        [
            [Value::BigInt(1), Value::Varchar("row_1".into())],
            [Value::BigInt(1), Value::Varchar("row_2".into())],
        ]
    );
    assert_eq!(function.binds.load(Ordering::Relaxed), 2);
    let mut requests = function.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    requests.sort_by(|a, b| a.columns.cmp(&b.columns));
    for (i, request) in requests.iter().enumerate() {
        assert_eq!(request.columns, [i]);
        assert_eq!(
            request.filters,
            [Test { column: 0, op: Op::LessOrEqual, value: Bound::Int((i + 1) as i128) }]
        );
    }
    Ok(())
}

#[test]
fn deferred_schema_mismatch_stops_before_scanning_and_does_not_poison_reuse() -> Result<()> {
    let db = Database::new();
    let function = Arc::new(CustomSeqFunction { runtime: true, ..Default::default() });
    db.register_table_function(function.clone())?;
    let prepared = db.prepare("SELECT label FROM seq_alias(1, prefix := $1)")?;
    assert_eq!(function.binds.load(Ordering::Relaxed), 0);
    let error = prepared.execute(&[Value::Varchar("changed_schema".into())]).unwrap_err();
    assert!(error.message().contains("returned a different schema at execution"), "{error}");
    assert_eq!(function.binds.load(Ordering::Relaxed), 1);
    assert_eq!(function.opens.load(Ordering::Relaxed), 0);
    assert_eq!(prepared.value(&[Value::Varchar("ok_".into())])?, Value::Varchar("ok_1".into()));
    assert_eq!(function.binds.load(Ordering::Relaxed), 2);
    assert_eq!(function.opens.load(Ordering::Relaxed), 1);
    Ok(())
}

#[test]
fn each_execution_opens_one_scanner_after_planning() -> Result<()> {
    let db = Database::new();
    let function = Arc::new(CustomSeqFunction::default());
    db.register_table_function(function.clone())?;
    db.query("EXPLAIN SELECT id FROM custom_seq(3)")?;
    let statement = db.prepare("SELECT sum(id) FROM custom_seq(3)")?;
    assert_eq!(function.opens.load(Ordering::Relaxed), 0);
    for execution in 1..=2 {
        let result = statement.execute(&[])?;
        assert_eq!(result.value_at(0, 0), Value::HugeInt(6));
        assert_eq!(function.opens.load(Ordering::Relaxed), execution);
    }
    Ok(())
}

#[test]
fn projected_aliases_keep_their_source_positions() -> Result<()> {
    for pushdown in [false, true] {
        let db = Database::new();
        let function =
            Arc::new(CustomSeqFunction { names: Some(["x", "X"]), pushdown, ..Default::default() });
        db.register_table_function(function.clone())?;
        assert_eq!(
            db.value("SELECT b FROM custom_seq(1) AS t(a,b)")?,
            Value::Varchar("row_1".into())
        );
        let request = function.requests.lock().unwrap().pop().unwrap();
        assert_eq!(request.columns, if pushdown { vec![1] } else { vec![] });
        let result = db.query("SELECT b, a FROM custom_seq(1) AS t(a,b)")?;
        assert_eq!(result.value_at(0, 0), Value::Varchar("row_1".into()));
        assert_eq!(result.value_at(0, 1), Value::BigInt(1));
    }
    Ok(())
}

#[test]
fn negotiated_scan_uses_source_ids_and_preserves_residual_filters() -> Result<()> {
    let db = Database::new();
    let function = Arc::new(CustomSeqFunction { pushdown: true, ..Default::default() });
    db.register_table_function(function.clone())?;
    let last_request = || function.requests.lock().unwrap().pop().unwrap();

    let result = db.query("SELECT label FROM custom_seq(6) WHERE 3 >= id ORDER BY label")?;
    assert_eq!(result.rows().count(), 3);
    assert_eq!(result.value_at(2, 0), Value::Varchar("row_3".into()));
    let request = last_request();
    assert_eq!(request.columns, [1]);
    assert_eq!(request.filters, [Test { column: 0, op: Op::LessOrEqual, value: Bound::Int(3) }]);

    let result = db.query("SELECT count(*) FROM custom_seq(8) WHERE id <= 4")?;
    assert_eq!(result.value_at(0, 0), Value::BigInt(4));
    let request = last_request();
    assert!(request.columns.is_empty() && request.count_only);

    let result = db.query(
        "SELECT label FROM custom_seq(6)
        WHERE id <= 5 AND id > 2 AND label <> 'row_3' LIMIT 1",
    )?;
    assert_eq!(result.value_at(0, 0), Value::Varchar("row_4".into()));
    let request = last_request();
    assert_eq!(request.columns, [0, 1]);
    assert_eq!(request.filters.len(), 2);
    assert!(request.filters.iter().all(|test| test.column == 0));
    assert_eq!(request.limit, None);

    let result = db.query("SELECT label FROM custom_seq(6) WHERE label = 'row_5'")?;
    assert_eq!(result.rows().count(), 1);
    let request = last_request();
    assert!(request.filters.is_empty());
    assert_eq!(request.columns, [1]);

    let result = db.query("SELECT label FROM custom_seq(6) LIMIT 2 OFFSET 1")?;
    assert_eq!(result.rows().count(), 2);
    assert_eq!(last_request().limit, Some(3));
    Ok(())
}

#[test]
fn concurrent_prepared_executions_have_independent_cursors() -> Result<()> {
    let db = Database::new();
    let function = Arc::new(CustomSeqFunction::default());
    db.register_table_function(function.clone())?;
    let statement = db.prepare("SELECT sum(id) FROM custom_seq(5)")?;
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let statement = statement.clone();
                scope.spawn(move || statement.value(&[]))
            })
            .collect();
        for handle in handles {
            assert_eq!(handle.join().unwrap().unwrap(), Value::HugeInt(15));
        }
    });
    assert_eq!(function.opens.load(Ordering::Relaxed), 4);
    Ok(())
}

#[test]
fn typed_arguments_are_evaluated_for_each_execution() -> Result<()> {
    let db = Database::new();
    let function =
        Arc::new(CustomSeqFunction { runtime: true, pushdown: true, ..Default::default() });
    db.register_table_function(function.clone())?;
    db.query("EXPLAIN SELECT id FROM custom_seq(CAST(random() * 0 AS INTEGER) + 3)")?;
    assert_eq!(function.opens.load(Ordering::Relaxed), 0);
    assert_eq!(
        db.value("SELECT sum(id) FROM custom_seq(CAST(random() * 0 AS INTEGER) + 3)")?,
        Value::HugeInt(6)
    );
    let prepared = db.prepare("SELECT max(label) FROM custom_seq($1, prefix := $2)")?;
    for n in [2, 5] {
        assert_eq!(
            prepared.value(&[Value::Integer(n), Value::Varchar(format!("x{n}_"))])?,
            Value::Varchar(format!("x{n}_{n}"))
        );
    }
    assert!(db.query("SELECT * FROM custom_seq(1, wrong := 2)").is_err());
    Ok(())
}

#[test]
fn volatile_named_argument_is_evaluated_once_for_a_rewritten_join() -> Result<()> {
    for join in ["FULL", "SEMI"] {
        let db = Database::new();
        let function =
            Arc::new(CustomSeqFunction { runtime: true, pushdown: true, ..Default::default() });
        db.register_table_function(function.clone())?;
        db.execute("CREATE SEQUENCE q")?;
        db.execute("CREATE TABLE r(b VARCHAR)")?;
        db.execute("INSERT INTO r VALUES ('11')")?;
        let result = db.query(&format!(
            "SELECT l.label FROM custom_seq(1, prefix := nextval('q')::VARCHAR) l
             {join} JOIN r ON EXISTS (SELECT 1 WHERE l.label = r.b)"
        ))?;
        assert_eq!(result.rows().count(), 1, "{join} JOIN");
        assert_eq!(result.value_at(0, 0), Value::Varchar("11".into()));
        assert_eq!(db.value("SELECT currval('q')")?, Value::BigInt(1));
        assert_eq!(function.opens.load(Ordering::Relaxed), 1);
    }
    Ok(())
}

#[test]
fn scanner_errors_and_cancellation_discard_partial_results() -> Result<()> {
    let db = Database::new();
    db.register_table_function(Arc::new(CustomSeqFunction::default()))?;
    let failure = db
        .query("SELECT sum(id) FROM custom_seq(3, prefix := 'fail_after_chunk')")
        .expect_err("a partial result must not escape");
    assert!(failure.to_string().contains("injected cursor error"), "{failure}");
    db.execute("SET max_execution_time=100")?;
    let timeout = db
        .query("SELECT sum(id) FROM custom_seq(3, prefix := 'stall_after_chunk')")
        .expect_err("a blocked source must yield to cancellation");
    assert!(timeout.to_string().contains("maximum execution time"), "{timeout}");
    db.execute("SET max_execution_time=60000")?;
    assert_eq!(db.value("SELECT sum(id) FROM custom_seq(3)")?, Value::HugeInt(6));
    Ok(())
}

#[test]
fn cancelled_insert_rolls_back_an_earlier_flush_in_the_same_transaction() -> Result<()> {
    let db = Database::new();
    db.register_table_function(Arc::new(CustomSeqFunction::default()))?;
    let con = db.connect();
    con.execute("CREATE TABLE dst(id BIGINT)")?;
    con.execute("BEGIN")?;
    let mut app = con.appender("dst")?;
    app.append_row([Value::BigInt(99)])?;
    app.close()?;
    con.execute("SET max_execution_time=100")?;
    let error = con
        .execute("INSERT INTO dst SELECT id FROM custom_seq(3, prefix := 'stall_after_chunk')")
        .expect_err("the blocked scan must be cancelled");
    assert!(error.to_string().contains("maximum execution time"), "{error}");
    assert_eq!(con.transaction(), brew::Transaction::Aborted);
    con.execute("COMMIT")?;
    assert_eq!(con.transaction(), brew::Transaction::Idle);
    con.execute("SET max_execution_time=60000")?;
    assert_eq!(con.value("SELECT count(*) FROM dst")?, Value::BigInt(0));
    Ok(())
}
