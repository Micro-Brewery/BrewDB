//! Shared value types for bound expressions: column bindings, comparison and
//! conjunction operators, `CASE` arms, sort keys, and generated-column helpers.

use super::ExprRef;

/// Which column, by identity rather than by name.
///
/// The binder gives every operator that introduces columns a table index, and a column is that
/// index plus a position. Two columns called `id` from two sides of a join are two bindings and
/// there is no ambiguity to resolve, which is the entire reason the bound plan has no names in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ColumnBinding {
    /// The index of the operator that produces the column.
    pub table: u32,
    /// The position of the column in that operator's output.
    pub column: u32,
}

impl ColumnBinding {
    /// A binding to the column at `column` of the operator numbered `table`.
    #[must_use]
    pub fn new(table: u32, column: u32) -> Self {
        Self { table, column }
    }
}

/// One `WHEN`/`THEN` pair of a [`CaseExpr`](super::CaseExpr).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Arm {
    /// The condition.
    pub when: ExprRef,
    /// The result if the condition is true.
    pub then: ExprRef,
}

/// One resolved ordering key, used by expressions and relational sort operators.
///
/// Both flags are always set to something concrete. SQL's defaults are a parser concern, and a
/// bound plan that still says "unstated" is a plan whose output order depends on who reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortKey {
    /// What to sort on.
    pub expr: ExprRef,
    /// Descending rather than ascending.
    pub descending: bool,
    /// Nulls before non-nulls rather than after.
    pub nulls_first: bool,
}

/// Which comparison a [`CompareExpr`](super::CompareExpr) performs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CompareOp {
    /// `=`, null in either operand yields null.
    Equal,
    /// `<>`.
    NotEqual,
    /// `<`.
    Less,
    /// `<=`.
    LessOrEqual,
    /// `>`.
    Greater,
    /// `>=`.
    GreaterOrEqual,
    /// `IS DISTINCT FROM`, which is total: two nulls are not distinct.
    DistinctFrom,
    /// `IS NOT DISTINCT FROM`, the null-safe equality.
    NotDistinctFrom,
}

impl CompareOp {
    /// The spelling used in the textual form.
    #[must_use]
    pub fn symbol(self) -> &'static str {
        match self {
            Self::Equal => "=",
            Self::NotEqual => "<>",
            Self::Less => "<",
            Self::LessOrEqual => "<=",
            Self::Greater => ">",
            Self::GreaterOrEqual => ">=",
            Self::DistinctFrom => "IS DISTINCT FROM",
            Self::NotDistinctFrom => "IS NOT DISTINCT FROM",
        }
    }

    /// Every comparison, in the order the reader tries them.
    ///
    /// A spelling that is a prefix of another has to come after it, or `<` matches the front of
    /// `<=` and the reader produces the wrong operator on text that was perfectly well formed.
    /// There is a test below that holds this list to that.
    pub const SPELLINGS: [Self; 8] = [
        Self::NotDistinctFrom,
        Self::DistinctFrom,
        Self::NotEqual,
        Self::LessOrEqual,
        Self::GreaterOrEqual,
        Self::Equal,
        Self::Less,
        Self::Greater,
    ];

    /// The comparison that holds exactly when this one does with the operands swapped.
    ///
    /// Used by comparison normalization, which wants the constant on one fixed side.
    #[must_use]
    pub fn flip(self) -> Self {
        match self {
            Self::Less => Self::Greater,
            Self::LessOrEqual => Self::GreaterOrEqual,
            Self::Greater => Self::Less,
            Self::GreaterOrEqual => Self::LessOrEqual,
            other => other,
        }
    }
}

/// Which connective a [`ConjunctionExpr`](super::ConjunctionExpr) uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConjunctionOp {
    /// `AND`.
    And,
    /// `OR`.
    Or,
}

impl ConjunctionOp {
    /// The spelling used in the textual form.
    #[must_use]
    pub fn keyword(self) -> &'static str {
        match self {
            Self::And => "AND",
            Self::Or => "OR",
        }
    }
}

/// The call a generated column's value is wrapped in where a write works it out. It answers its
/// first operand, and an error that operand raises comes out as [`incorrect_generated`] for the
/// column its second operand, a string constant, describes.
pub const GENERATED: &str = "generated_column";

/// The error a write raises when working out a generated column raised `error`. The pin names the
/// column with its type and expression, as `b INTEGER AS (CAST((a + 1) AS INTEGER))`, and keeps
/// the message of the error but not its kind. A cancel is passed on as it is.
#[must_use]
pub fn incorrect_generated(column: &str, error: brew_common::Error) -> brew_common::Error {
    if error.code() == brew_common::ErrorCode::Interrupt {
        return error;
    }
    brew_common::Error::constraint(format!(
        "Incorrect value for generated column '{column}' : {}",
        error.message()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flipping_a_comparison_twice_is_the_comparison() {
        for op in CompareOp::SPELLINGS {
            assert_eq!(op.flip().flip(), op, "{} does not flip back", op.symbol());
        }
    }

    #[test]
    fn the_equalities_are_their_own_flip() {
        for op in [CompareOp::Equal, CompareOp::NotEqual, CompareOp::NotDistinctFrom] {
            assert_eq!(op.flip(), op, "{} should not care about operand order", op.symbol());
        }
    }

    #[test]
    fn every_comparison_has_exactly_one_spelling() {
        let mut seen: Vec<&str> = CompareOp::SPELLINGS.iter().map(|op| op.symbol()).collect();
        seen.sort_unstable();
        let count = seen.len();
        seen.dedup();
        assert_eq!(seen.len(), count, "two comparisons print the same way");
    }

    /// The reader matches spellings in `SPELLINGS` order and stops at the first hit, so a spelling
    /// that is a prefix of a later one would never be reached. Without this, moving `Less` up the
    /// list would make every `<=` in every dump read back as `<` and the round trip would fail
    /// somewhere far away from the edit that caused it.
    #[test]
    fn no_spelling_is_reachable_only_after_a_prefix_of_it() {
        for (index, op) in CompareOp::SPELLINGS.iter().enumerate() {
            for earlier in &CompareOp::SPELLINGS[..index] {
                assert!(
                    !op.symbol().starts_with(earlier.symbol()),
                    "{} is tried after {}, which is a prefix of it",
                    op.symbol(),
                    earlier.symbol()
                );
            }
        }
    }
}
