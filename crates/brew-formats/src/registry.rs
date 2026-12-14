//! Standalone file scanners for callers that already know the output schema.
use crate::csv::Given;
use crate::file::work::{FileInput, FileScan, Slot};
use crate::file::{CSV, PARQUET, parquet_footers};
use brew_common::{Field, Result, Stat};
use brew_storage::table_scanner::{
    LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest, TableScanner,
};

// These readers use the same parallel decoding queue as file-backed tables.
macro_rules! file_scanner {
    ($scanner:ident, $name:literal) => {
        #[derive(Debug)]
        pub struct $scanner(FileScan);

        impl TableScanner for $scanner {
            fn name(&self) -> &'static str {
                $name
            }
            fn schema(&self) -> &[Field] {
                self.0.schema()
            }
            fn capabilities(&self) -> ScanCapabilities {
                ScanCapabilities { limit_pushdown: true, ..self.0.capabilities() }
            }
            fn prepare(&self, hints: &ScanHints) -> Result<MorselPlan> {
                self.0.prepare(hints)
            }
            fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
                self.0.init_local()
            }
        }
    };
}

file_scanner!(ParquetTableScanner, "parquet_scan");
file_scanner!(CsvTableScanner, "csv_scan");

impl ParquetTableScanner {
    /// # Errors
    /// Reports an unreadable footer or invalid projection.
    pub fn open(paths: &[String], schema: &[Field], request: &ScanRequest) -> Result<Self> {
        let rows = parquet_footers(paths)?.rows;
        let input = FileInput {
            format: &PARQUET,
            fields: schema.to_vec(),
            paths: paths.to_vec(),
            slots: (0..schema.len()).map(Slot::File).collect(),
            json: None,
            given: Given::default(),
            can_have_nan: false,
        };
        input.scan(request, rows, None).map(Self)
    }
}

impl CsvTableScanner {
    /// # Errors
    /// Reports an unreadable CSV or invalid projection.
    pub fn new(
        paths: Vec<String>,
        given: Given,
        schema: &[Field],
        request: &ScanRequest,
    ) -> Result<Self> {
        let input = FileInput {
            format: &CSV,
            fields: schema.to_vec(),
            paths,
            slots: (0..schema.len()).map(Slot::File).collect(),
            json: None,
            given,
            can_have_nan: false,
        };
        input.scan(request, Stat::Unknown, None).map(Self)
    }
}

#[cfg(test)]
mod tests {
    use crate::file::FileFormat;
    use crate::{
        CsvTableScanner, Given, ParquetTableScanner,
        file::{CSV, PARQUET},
    };
    use brew_common::bounds::{Bound, Op, Test};
    use brew_common::{Field, Result};
    use brew_common::{LogicalType, SessionTimeZone, Value};
    use brew_storage::format::CopyFormatOptions;
    use brew_storage::table_scanner::ScanStatus;
    use brew_storage::table_scanner::{ScanHints, ScanRequest, TableScanner};
    use brew_vector::{Chunk, Vector};

    fn temporary(suffix: &str) -> String {
        std::env::temp_dir()
            .join(format!("brew-standalone-{}-{suffix}", std::process::id()))
            .to_string_lossy()
            .into_owned()
    }

    #[test]
    fn csv_cursors_share_a_limit_across_files_and_count_without_payload() -> Result<()> {
        let paths = vec![temporary("a.csv"), temporary("b.csv")];
        std::fs::write(&paths[0], "id;note\n1;one\n2;two\n").unwrap();
        std::fs::write(&paths[1], "id;note\n3;three\n4;four\n").unwrap();
        let options = Given { header: Some(true), delimiter: Some(b';'), ..Default::default() };
        let schema = CSV.csv_file_fields(&paths[0], options.clone())?;
        let request = ScanRequest { columns: vec![1], limit: Some(3), ..Default::default() };
        let scanner = CsvTableScanner::new(paths.clone(), options.clone(), &schema, &request)?;
        let plan = scanner.prepare(&ScanHints { max_threads: 2, ..Default::default() })?;
        assert_eq!(plan.morsel_count, Some(2));
        assert_eq!(plan.max_threads, 2);
        assert_eq!(scanner.schema(), &schema[1..]);
        let mut left = scanner.init_local()?;
        let mut right = scanner.init_local()?;
        let mut out = Chunk::empty(&[]);
        assert_eq!(left.next_chunk(&mut out)?, ScanStatus::HaveMore);
        assert_eq!(out.len(), 2);
        assert_eq!(out.value_at(0, 0), Value::Varchar("one".into()));
        assert_eq!(right.next_chunk(&mut out)?, ScanStatus::HaveMore);
        assert_eq!(out.len(), 1);
        assert_eq!(out.value_at(0, 0), Value::Varchar("three".into()));
        assert_eq!(left.next_chunk(&mut out)?, ScanStatus::Finished);
        assert_eq!(right.next_chunk(&mut out)?, ScanStatus::Finished);

        let count = ScanRequest { count_only: true, preserve_order: true, ..Default::default() };
        let scanner = CsvTableScanner::new(paths.clone(), options, &schema, &count)?;
        assert!(scanner.schema().is_empty());
        assert_eq!(
            scanner.prepare(&ScanHints { max_threads: 4, ..Default::default() })?.max_threads,
            1
        );
        let mut cursor = scanner.init_local()?;
        let mut rows = 0;
        while cursor.next_chunk(&mut out)? == ScanStatus::HaveMore {
            rows += out.len();
        }
        assert_eq!(rows, 4);
        for path in paths {
            std::fs::remove_file(path).unwrap();
        }
        Ok(())
    }

    #[test]
    fn parquet_projects_by_physical_id_and_prunes_before_the_limit() -> Result<()> {
        let paths = [temporary("rows.parquet")];
        let schema = [Field::new("id", LogicalType::BigInt), Field::new("v", LogicalType::BigInt)];
        let options = CopyFormatOptions::Parquet(Default::default());
        let mut writer =
            PARQUET.open_writer(&paths[0], &schema, &options, SessionTimeZone::default())?;
        writer.write_chunk(&Chunk::new(vec![
            Vector::from_values(LogicalType::BigInt, &[Value::BigInt(10), Value::BigInt(20)])?,
            Vector::from_values(LogicalType::BigInt, &[Value::BigInt(30), Value::BigInt(40)])?,
        ])?)?;
        writer.finish()?;

        let mut request =
            ScanRequest { columns: vec![1, 0, 1], limit: Some(1), ..Default::default() };
        let reader = ParquetTableScanner::open(&paths, &schema, &request)?;
        assert!(reader.capabilities().filter_pushdown);
        assert_eq!(reader.prepare(&ScanHints::default())?.estimated_rows, Some(1));
        let mut cursor = reader.init_local()?;
        let mut out = Chunk::empty(&[]);
        assert_eq!(cursor.next_chunk(&mut out)?, ScanStatus::HaveMore);
        assert_eq!(out.len(), 1);
        for (col, value) in [30, 10, 30].into_iter().enumerate() {
            assert_eq!(out.value_at(0, col), Value::BigInt(value));
        }
        assert_eq!(cursor.next_chunk(&mut out)?, ScanStatus::Finished);
        request.filters.push(Test { column: 0, op: Op::Greater, value: Bound::Int(25) });
        let reader = ParquetTableScanner::open(&paths, &schema, &request)?;
        assert_eq!(reader.init_local()?.next_chunk(&mut out)?, ScanStatus::Finished);
        std::fs::remove_file(&paths[0]).unwrap();
        Ok(())
    }
}
