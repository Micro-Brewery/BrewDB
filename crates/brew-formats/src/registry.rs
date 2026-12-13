//! Standalone file scanners for callers that already know the output schema.
use crate::csv::Given;
use crate::file::{DefaultFormatInspector, parquet_footers};
use brew_common::{Field, Result, Stat};
use brew_functions::file_scan::{FileTableScanner, FileTableStorage};
use brew_storage::table_scanner::{
    LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest, TableScanner,
};

// Compatibility constructors retain the public standalone API. They delegate all
// work distribution, decoding, projection and pruning to the SQL scanner.
macro_rules! file_scanner {
    ($scanner:ident, $name:literal) => {
        #[derive(Debug)]
        pub struct $scanner(FileTableScanner);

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
        Self::from_binding(paths, schema, rows, request)
    }

    fn from_binding(
        paths: &[String],
        schema: &[Field],
        rows: Stat<u64>,
        request: &ScanRequest,
    ) -> Result<Self> {
        let mut storage = FileTableStorage::bind(
            &DefaultFormatInspector,
            brew_functions::TableFunction::ReadParquet,
            paths.to_vec(),
            schema.to_vec(),
            &[],
        )?;
        storage.rows = rows;
        storage.scan(request, None).map(Self)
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
        FileTableStorage::csv(&DefaultFormatInspector, paths, schema.to_vec(), given)?
            .scan(request, None)
            .map(Self)
    }
}
