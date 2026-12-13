//! Shared physical operators and per-execution operator states covering all 27 logical operators.

pub(crate) mod aggregate;
pub(crate) mod cte;
pub(crate) mod distinct;
pub(crate) mod dummy;
pub(crate) mod explain;
pub(crate) mod fetch;
pub(crate) mod filter;
pub(crate) mod grouping_sets;
pub(crate) mod join;
pub(crate) mod limit;
pub(crate) mod project;
pub(crate) mod set_op;
pub(crate) mod sort;
pub(crate) mod table_function;
pub(crate) mod table_scan;
pub(crate) mod values;
pub(crate) mod window;

pub use aggregate::{Aggregate, Consistent};
pub use cte::{CteScan, MaterializedCte, RecursiveCte};
pub use distinct::Distinct;
pub use dummy::Dummy;
pub use explain::Explain;
pub use fetch::{Fetch, TableFetch};
pub use filter::{Filter, FilterState, Filtering};
pub use grouping_sets::GroupingSets;
pub use join::{CrossProduct, DependentJoin, Join, LinkJoin};
pub use limit::{Limit, LimitPercent, LimitTies};
pub use project::{Project, ProjectState, Projecting};
pub use set_op::SetOp;
pub use sort::{Sort, TopN};
pub use table_function::{LateralFunction, TableFunction};
pub use table_scan::{ScanArguments, ScanState, TableScan, TableScanSource};
pub use values::Values;
pub use window::Window;
