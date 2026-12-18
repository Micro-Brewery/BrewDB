//! Properties with actual proofs in the initial physical families.

/// Whether this node is proved to finish producing rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Boundedness {
    /// A finite source or a transformation preserving finite input.
    Finite,
    /// No finite-input proof is available.
    Unknown,
}

/// Current provided properties; schema is the node's actual output layout.
///
/// Ordering, partitioning and representation proofs are added with their R20D/R21 consumers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Properties {
    /// Whether the node is proved to have finite output.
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
