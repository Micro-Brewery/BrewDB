//! End-to-end SQL execution tests for custom registered `TableFunction` and `ReplacementScan`.

use std::sync::Arc;

use brew::functions::{ReplacementScan, TableFunction, TableFunctionArgs, TableFunctionBindData};
use brew::{Database, Field, LogicalType, Result, Value};
use brew_storage::table_scanner::{
    DataSource, LocalScanCursor, MorselPlan, ScanHints, ScanRequest, SourceStatus,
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
struct CustomSeqSource {
    schema: Vec<Field>,
    count: i64,
    prefix: String,
}

#[derive(Debug)]
struct CustomSeqCursor {
    count: i64,
    prefix: String,
    emitted: bool,
}

impl LocalScanCursor for CustomSeqCursor {
    fn next_chunk(&mut self, out: &mut Chunk) -> Result<SourceStatus> {
        if self.emitted {
            return Ok(SourceStatus::Finished);
        }
        self.emitted = true;
        let ids: Vec<Value> = (1..=self.count).map(Value::BigInt).collect();
        let labels: Vec<Value> =
            (1..=self.count).map(|i| Value::Varchar(format!("{}{i}", self.prefix))).collect();
        let id_vec = Vector::from_values(LogicalType::BigInt, &ids)?;
        let label_vec = Vector::from_values(LogicalType::Varchar, &labels)?;
        *out = Chunk::with_rows(vec![id_vec, label_vec], usize::try_from(self.count).unwrap_or(0))?;
        Ok(SourceStatus::HaveMore)
    }
}

impl DataSource for CustomSeqSource {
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
            count: self.count,
            prefix: self.prefix.clone(),
            emitted: false,
        }))
    }
}

#[derive(Debug)]
struct CustomSeqFunction;

impl TableFunction for CustomSeqFunction {
    fn name(&self) -> &str {
        "custom_seq"
    }

    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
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
        Ok(Arc::new(CustomSeqBind {
            schema: vec![
                Field::new("id", LogicalType::BigInt),
                Field::new("label", LogicalType::Varchar),
            ],
            count,
            prefix,
        }))
    }

    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        _request: &ScanRequest,
    ) -> Result<Arc<dyn DataSource>> {
        let data = bind_data.downcast_ref::<CustomSeqBind>().expect("CustomSeqBind");
        Ok(Arc::new(CustomSeqSource {
            schema: data.schema.clone(),
            count: data.count,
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
        let count: i64 = table_name.strip_prefix("seq://")?.parse().ok()?;
        Some(("custom_seq".to_string(), vec![Value::BigInt(count)]))
    }
}

#[test]
fn custom_table_function_and_replacement_scan_execute_end_to_end() -> Result<()> {
    let db = Database::new();
    db.register_table_function(Arc::new(CustomSeqFunction)).expect("register table function");
    db.register_replacement_scan(Arc::new(CustomSchemeReplacementScan));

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
