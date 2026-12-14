use super::series::{bind_series, create_series_scan};
use super::{TableFunction, TableFunctionArgs, TableFunctionBindContext, TableFunctionBindData};
use crate::TableFunction as Builtin;
use brew_common::{Result, SessionTimeZone};
use brew_storage::table_scanner::{ScanRequest, TableScanner};
use std::sync::Arc;

/// Built-in inclusive integer and timestamp series generator (`generate_series(stop)` / `generate_series(start, stop[, step])`).
#[derive(Debug, Default, Clone, Copy)]
pub struct GenerateSeriesTableFunction;

impl TableFunction for GenerateSeriesTableFunction {
    fn declaration(&self) -> Option<Builtin> {
        Some(Builtin::GenerateSeries)
    }

    fn name(&self) -> &str {
        "generate_series"
    }

    fn description(&self) -> &str {
        "Generate an inclusive series of integers or timestamps"
    }

    fn supports_projection_pushdown(&self) -> bool {
        true
    }

    fn supports_limit_pushdown(&self) -> bool {
        true
    }

    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        bind_series(args, Builtin::GenerateSeries, SessionTimeZone::default())
    }

    fn bind_with_context(
        &self,
        args: &TableFunctionArgs,
        context: TableFunctionBindContext<'_>,
    ) -> Result<Arc<dyn TableFunctionBindData>> {
        bind_series(args, Builtin::GenerateSeries, context.session.session_time_zone())
    }

    fn create_scanner(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        create_series_scan(Builtin::GenerateSeries, bind_data, request)
    }
}
