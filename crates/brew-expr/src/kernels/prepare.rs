//! Prepared literals and dictionary memos shared by comparison consumers.
use crate::kernels::peel::{Lookup, Peel};
use crate::kernels::shape::single;
use brew_common::{LogicalType, Value};
use brew_vector::Vector;

/// A literal with the one row column a comparison reads it through already built.
///
/// The comparison loops read both sides through a slice, so the constant side is turned into a one
/// row column and read at position zero. That column is what carries a string's four byte prefix,
/// which is the thing the string comparison resolves almost every row from, and building it costs a
/// couple of allocations. Doing that once for the query rather than once per chunk is what this is.
///
/// It matters least where a chunk is full and most where it is not. A second conjunct handed the
/// eleven rows the first one kept pays the same setup as one handed two thousand, so on a selective
/// filter the setup was a real part of the call rather than a rounding error on it.
///
/// It is also where the memos live for a comparison against a dictionary, which is the other thing
/// that only works if it is built once for the query. The `peel` module has what those are and why
/// they belong to one comparison node rather than to the kernel.
#[derive(Debug)]
pub struct Held {
    value: Value,
    single: Vector,
    peel: Peel,
    lookup: Lookup,
}

impl Held {
    /// The one row column for `value` read as `ty`, or `None` for a type with no column layout.
    ///
    /// A nested type answers `None` and the comparison does what it always did, which is decide per
    /// chunk and fall through to the row at a time path if it has to.
    #[must_use]
    pub fn of(ty: &LogicalType, value: &Value) -> Option<Self> {
        Some(Self {
            value: value.clone(),
            single: single(ty, value)?,
            peel: Peel::default(),
            lookup: Lookup::default(),
        })
    }

    /// Whether this was built for the side a kernel is about to read.
    ///
    /// The type and the value are both checked, which costs one comparison of two literals per
    /// chunk against the allocations it saves. The caller that builds one of these takes it from the
    /// step it is going to hand it back with, so the answer is yes, and the check is here so that a
    /// caller which gets that wrong is slow rather than wrong.
    pub(crate) fn matches(&self, ty: &LogicalType, value: &Value) -> bool {
        self.single.logical_type() == ty && self.value == *value
    }

    /// The one row column.
    pub(crate) fn single(&self) -> &Vector {
        &self.single
    }

    /// The literal's bytes, when it is text, so a kernel can check it is the one it is comparing
    /// against without building a value per chunk to check with.
    pub(crate) fn text(&self) -> Option<&[u8]> {
        match &self.value {
            Value::Varchar(text) => Some(text.as_bytes()),
            _ => None,
        }
    }

    /// The per value memo for this comparison node.
    pub(crate) fn peel(&self) -> &Peel {
        &self.peel
    }

    /// Where this node's literal sits in the dictionary it is compared against, when the
    /// dictionary knows its own order.
    pub(crate) fn lookup(&self) -> &Lookup {
        &self.lookup
    }
}
