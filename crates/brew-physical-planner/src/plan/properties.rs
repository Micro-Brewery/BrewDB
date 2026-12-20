//! Properties with actual proofs in the initial physical families.

/// Whether this node can finish producing rows in finitely many steps,
/// assuming individual calls return. This says nothing about time or memory.
///
/// A row estimate or output cap cannot prove completion. A LIMIT may wait
/// for its first row and a scalar aggregate may need to exhaust its input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Boundedness {
    /// A finite source or a transformation preserving finite input.
    Finite,
    /// Completion is unproven, even if this particular execution finishes.
    Unknown,
}

/// Current provided properties; schema is the node's actual output layout.
///
/// Ordering, partitioning and representation proofs are added with their R20D/R21 consumers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Properties {
    /// Whether the node is proved to finish producing rows.
    pub boundedness: Boundedness,
}

impl Properties {
    pub(crate) fn combine(left: Properties, right: Properties) -> Properties {
        let boundedness = match (left.boundedness, right.boundedness) {
            (Boundedness::Finite, Boundedness::Finite) => Boundedness::Finite,
            _ => Boundedness::Unknown,
        };
        Properties { boundedness }
    }
}
