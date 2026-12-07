//! Shared physical operators and per-execution operator states.

pub(crate) mod data_source_scan;
pub(crate) mod distinct;
pub(crate) mod dummy;
pub(crate) mod filter;
pub(crate) mod limit;
pub(crate) mod project;
pub(crate) mod scan;
pub(crate) mod sort;
pub(crate) mod values;

pub use data_source_scan::DataSourceScan;
pub use distinct::Distinct;
pub use dummy::Dummy;
pub use filter::{Filter, FilterState, Filtering};
pub use limit::{Limit, LimitPercent, LimitTies};
pub use project::{Project, ProjectState, Projecting};
pub use scan::{Scan, ScanState};
pub use sort::{Sort, TopN};
pub use values::Values;
