//! Shared physical operators and per-execution operator states covering all 26 logical operators.

pub(crate) mod aggregate;
pub(crate) mod cte;
pub(crate) mod data_source_scan;
pub(crate) mod distinct;
pub(crate) mod dummy;
pub(crate) mod fetch;
pub(crate) mod filter;
pub(crate) mod join;
pub(crate) mod limit;
pub(crate) mod project;
pub(crate) mod scan;
pub(crate) mod set_op;
pub(crate) mod sort;
pub(crate) mod table_function;
pub(crate) mod values;
pub(crate) mod window;

pub use aggregate::{Aggregate, Consistent};
pub use cte::{CteScan, MaterializedCte, RecursiveCte};
pub use data_source_scan::DataSourceScan;
pub use distinct::Distinct;
pub use dummy::Dummy;
pub use fetch::{Fetch, TableFetch};
pub use filter::{Filter, FilterState, Filtering};
pub use join::{CrossProduct, DependentJoin, Join, LinkJoin};
pub use limit::{Limit, LimitPercent, LimitTies};
pub use project::{Project, ProjectState, Projecting};
pub use scan::{Scan, ScanState};
pub use set_op::SetOp;
pub use sort::{Sort, TopN};
pub use table_function::{LateralFunction, TableFunction};
pub use values::Values;
pub use window::Window;
