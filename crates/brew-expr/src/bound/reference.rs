//! Arena-local expression, constant, string and list references.

/// A reference to an expression in the owning arena's expression arena.
pub type ExprRef = u32;

/// A reference to an interned string in the owning arena's string table.
pub type StrRef = u32;

/// A reference to a constant in the owning arena's value table.
pub type ValueRef = u32;

/// A contiguous run in one of the owning arena's pools.
///
/// Which pool is decided by the field that holds the slice, the same way a `u32` reference is only
/// meaningful in the arena it came from. A slice is `Copy` and eight bytes, so a node holding four
/// of them is still a node that fits in a cache line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Slice {
    /// Index of the first element.
    pub start: u32,
    /// Number of elements.
    pub len: u32,
}

impl Slice {
    /// The empty slice.
    pub const EMPTY: Self = Self { start: 0, len: 0 };

    /// Whether the run has no elements.
    #[must_use]
    pub fn is_empty(self) -> bool {
        self.len == 0
    }

    /// The run as a range, for indexing the pool it belongs to.
    #[must_use]
    pub fn range(self) -> std::ops::Range<usize> {
        self.start as usize..(self.start as usize + self.len as usize)
    }
}
