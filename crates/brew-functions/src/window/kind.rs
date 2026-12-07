//! What a dedicated window reads, independent of sorting, row storage or frame scheduling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Position(Ranking),
    Picked(Picks),
    Shifted(Looks),
    Filled,
}
impl Kind {
    pub fn of(name: &str) -> Option<Self> {
        let name = crate::window::signature::ALIASES
            .iter()
            .find(|(alias, _)| alias.eq_ignore_ascii_case(name))
            .map_or(name, |(_, name)| *name);
        crate::window::signature::definitions()
            .iter()
            .find(|definition| definition.name.eq_ignore_ascii_case(name))
            .map(|definition| definition.shape)
    }
}
/// Which row of the frame a picking window answers with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Picks {
    First,
    Last,
    /// The one the second argument counts to, one-based and read off the current row.
    Nth,
}

/// Which way a shifting window counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Looks {
    Back,
    Forward,
}

/// The ranking windows, which count rather than aggregate.
///
/// Peer groups decide all of them. `row_number` is the only one that separates tied rows, `rank`
/// gives every row of a group the position of the group's first row, and `dense_rank` gives it the
/// number of the group. The two that divide are built out of those, and `ntile` is the one that
/// reads an argument, which is how many buckets to cut the partition into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ranking {
    RowNumber,
    Rank,
    DenseRank,
    PercentRank,
    CumeDist,
    Ntile,
}
