use super::series::{bind_series, create_series_scan};
use super::{TableFunction, TableFunctionArgs, TableFunctionBindContext, TableFunctionBindData};
const SPEC: super::SeriesSpec = super::SeriesSpec { name: "generate_series", inclusive: true };
use brew_common::{Result, SessionTimeZone};
use brew_storage::table_scanner::{ScanRequest, TableScanner};
use std::sync::Arc;

/// Built-in inclusive integer and timestamp series generator (`generate_series(stop)` / `generate_series(start, stop[, step])`).
#[derive(Debug, Default, Clone, Copy)]
pub struct GenerateSeriesTableFunction;

impl TableFunction for GenerateSeriesTableFunction {
    fn resolve_sql(
        &self,
        _: &str,
        arguments: &[brew_common::LogicalType],
    ) -> Result<super::ResolvedTable> {
        super::series::resolve(SPEC.name, arguments)
    }
    fn declaration(&self) -> Option<super::TableDeclaration> {
        Some(super::series::declaration(SPEC))
    }

    fn name(&self) -> &str {
        SPEC.name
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
        bind_series(args, SPEC, SessionTimeZone::default())
    }

    fn bind_with_context(
        &self,
        args: &TableFunctionArgs,
        context: TableFunctionBindContext<'_>,
    ) -> Result<Arc<dyn TableFunctionBindData>> {
        bind_series(args, SPEC, context.session.session_time_zone())
    }

    fn create_scanner(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        create_series_scan(SPEC, bind_data, request)
    }
}
