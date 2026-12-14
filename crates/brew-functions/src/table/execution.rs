//! Execution requirements carried by a bound plan. SQL names are resolved during binding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SeriesSpec {
    pub name: &'static str,
    pub inclusive: bool,
}

/// Input needed when building a session-dependent scan.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SystemInput {
    None,
    TableName,
    Constants,
    Strategies,
}

/// Physical operations shared by table functions with the same execution semantics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TableExecution {
    Storage { row_fetch: bool },
    Series(SeriesSpec),
    ExpandList,
    JsonWalk { recursive: bool },
    System(SystemInput),
}
impl TableExecution {
    #[must_use]
    pub const fn supports_lateral(self) -> bool {
        matches!(self, Self::Series(_) | Self::ExpandList | Self::JsonWalk { .. })
    }
    #[must_use]
    pub fn lookup(name: &str) -> Option<Self> {
        super::builtin_table_function_view()
            .resolve(name)?
            .descriptor()
            .declaration()
            .map(super::Builtin::execution)
    }
}
