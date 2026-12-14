//! Logical operators.
//!
//! One variant per operator, covering what the M0 binder can produce out of what the transformer
//! in `brew-parser` can produce. That is a smaller set than DuckDB's and it is smaller on purpose:
//! an operator here that nothing constructs is an operator whose textual form, whose validation
//! and whose rewrite rules have never been run, and the first thing that happens when the binder
//! finally emits one is that all three turn out to be wrong.
//!
//! Every operator that introduces new columns carries a table index, which is the left half of a
//! [`ColumnBinding`](crate::plan::ColumnBinding). [`crate::plan::Filter`], [`crate::plan::Sort`], [`crate::plan::Limit`],
//! [`crate::plan::TopN`], [`crate::plan::Distinct`] and [`crate::plan::Join`] do not have one, because they pass their
//! input's columns through unchanged and a binding that survives a filter should not have to be
//! rewritten by it.

use crate::plan::ExprRef;

/// How a window frame measures its bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowUnit {
    Rows,
    Range,
    Groups,
}

/// One end of a window frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowBound {
    UnboundedPreceding,
    Preceding(ExprRef),
    CurrentRow,
    Following(ExprRef),
    UnboundedFollowing,
}

/// Which peers a window frame removes after its bounds are applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowExclude {
    NoOthers,
    CurrentRow,
    Group,
    Ties,
}

/// The complete frame shared by a compatible run of window expressions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowFrame {
    pub unit: WindowUnit,
    pub start: WindowBound,
    pub end: WindowBound,
    pub exclude: WindowExclude,
}

/// One end of a [`crate::plan::Limit`], which is a row count or an offset.
///
/// Nearly every limit written is a number, and a number is what the binder writes down when it can
/// work one out. What it cannot work out is a subquery, which has to run before there is a value,
/// and a call that answers differently every time it is made, such as `RANDOM()` or `nextval`. The
/// pin takes both of those and so does this, by evaluating the expression while the query runs
/// rather than while it is planned.
///
/// [`Bound::Read`] is how. The binder joins the query or the call in underneath as a single row,
/// which puts its one value in a column of every row the limit sees, and the limit reads that
/// column off the first chunk that reaches it and uses the number for the rest of the query. The
/// column is a column the query did not ask for, so the binder puts a projection over the limit
/// that drops it again.
///
/// A [`Bound::Read`] count is why the rewrites that need a number have to check: a limit over a
/// sort only becomes a [`crate::plan::TopN`] when the count is known while the plan is built, and a limit
/// cannot move below the projection that produces the column it reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bound {
    /// Every row, which is what leaving a `LIMIT` off means. Never an offset.
    All,
    /// A number the binder worked out.
    Rows(u64),
    /// A column of the input holding the number, the same in every row.
    Read(ExprRef),
}

impl Bound {
    /// The number, when it is one already.
    #[must_use]
    pub fn rows(self) -> Option<u64> {
        match self {
            Self::Rows(rows) => Some(rows),
            Self::All | Self::Read(_) => None,
        }
    }

    /// The column this reads, when it reads one.
    #[must_use]
    pub fn read(self) -> Option<ExprRef> {
        match self {
            Self::Read(expr) => Some(expr),
            Self::All | Self::Rows(_) => None,
        }
    }
}

/// The share a `LIMIT` written as a percentage names.
///
/// The two arms are the two things somebody can write. `LIMIT 30 PERCENT` and `LIMIT 30%` are a
/// number the binder works out, and the check that it is between nought and a hundred happens while
/// the query is bound. `LIMIT (SELECT 30)%` is a number nobody has before the query runs, so it
/// arrives as a column of the input exactly the way a [`Bound::Read`] count does, and the range
/// check moves to where the value turns up.
///
/// A share the query wrote as a subquery is always written with the sign rather than the word,
/// because the grammar refuses `PERCENT` after a closing bracket, in both engines. That is a rule
/// about spelling and not about what the node can hold.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Share {
    /// A percentage the binder worked out, from nought to a hundred.
    Percent(f64),
    /// A column of the input holding the percentage, the same in every row.
    Read(ExprRef),
}

impl Share {
    /// The percentage, when it is one already.
    #[must_use]
    pub fn percent(self) -> Option<f64> {
        match self {
            Self::Percent(percent) => Some(percent),
            Self::Read(_) => None,
        }
    }

    /// The column this reads, when it reads one.
    #[must_use]
    pub fn read(self) -> Option<ExprRef> {
        match self {
            Self::Read(expr) => Some(expr),
            Self::Percent(_) => None,
        }
    }
}

/// Which join.
///
/// `Semi` and `Anti` are here because subquery unnesting produces them directly, per section 9.2,
/// and a semi join expressed as a join plus a distinct is a semi join the executor cannot
/// recognise.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JoinKind {
    /// Rows that match on both sides.
    Inner,
    /// Every left row, padded with nulls where the right does not match.
    Left,
    /// Every right row, padded with nulls where the left does not match.
    Right,
    /// Both of the above at once.
    Full,
    /// Left rows that have at least one match, each emitted once.
    Semi,
    /// Left rows that have no match.
    Anti,
    /// Left rows paired with their match, or with nulls, at most one right row each. What a
    /// correlated scalar subquery unnests to.
    Single,
    /// Every left row plus a nullable boolean saying whether its condition matched the right side.
    /// A null means no row matched and at least one comparison was unknown.
    Mark,
    /// The nth left row with the nth right row, which is DuckDB's `POSITIONAL JOIN`.
    Positional,
}

impl JoinKind {
    /// The spelling used in the textual form.
    #[must_use]
    pub fn keyword(self) -> &'static str {
        match self {
            Self::Inner => "INNER",
            Self::Left => "LEFT",
            Self::Right => "RIGHT",
            Self::Full => "FULL",
            Self::Semi => "SEMI",
            Self::Anti => "ANTI",
            Self::Single => "SINGLE",
            Self::Mark => "MARK",
            Self::Positional => "POSITIONAL",
        }
    }

    /// Every join kind, which is what the reader searches.
    pub(crate) const ALL: [Self; 9] = [
        Self::Inner,
        Self::Left,
        Self::Right,
        Self::Full,
        Self::Semi,
        Self::Anti,
        Self::Single,
        Self::Mark,
        Self::Positional,
    ];

    /// The same join with its two inputs the other way round, for the kinds where there is one.
    ///
    /// Swapping the inputs of a `LEFT` join makes a `RIGHT` join and the other way round, because
    /// the kind names a side. `INNER` and `FULL` name neither and are their own mirror. The rest
    /// return `None`: `SEMI`, `ANTI`, `SINGLE` and `MARK` produce the left side's rows, or a
    /// column about them, so their left input is not a side but the subject, and `POSITIONAL`
    /// pairs the nth with the nth, which no reordering of one input preserves.
    #[must_use]
    pub fn mirrored(self) -> Option<Self> {
        match self {
            Self::Inner => Some(Self::Inner),
            Self::Left => Some(Self::Right),
            Self::Right => Some(Self::Left),
            Self::Full => Some(Self::Full),
            Self::Semi | Self::Anti | Self::Single | Self::Mark | Self::Positional => None,
        }
    }
}

/// Which input of a join is gathered whole before the other one starts.
///
/// A join is two inputs and a dependency edge between them: one side is finished and held, and then
/// the other side's rows are matched against what was held. This says which side that is. It is
/// where the hash table goes when the hash join in #62 lands, and it is the side today's nested
/// loop turns into chunks and rescans once per row of the other one.
///
/// Which side that should be is not a property of the join and is not decided here. It is decided
/// by [`sides`](../../brew_optimizer/sides/index.html) from a cardinality estimate, and the rule it uses
/// belongs to whichever operator is reading this, not to the flag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum BuildSide {
    /// The right input, which is what the binder emits and what every join did before this existed.
    #[default]
    Right,
    /// The left input, which means the executor swaps the two and puts the answer back in order.
    Left,
}

impl BuildSide {
    /// The spelling used in the textual form.
    #[must_use]
    pub fn keyword(self) -> &'static str {
        match self {
            Self::Right => "right",
            Self::Left => "left",
        }
    }

    /// Both sides, which is what the reader searches.
    pub(crate) const ALL: [Self; 2] = [Self::Right, Self::Left];
}

/// Which set operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SetOpKind {
    /// Rows from either side.
    Union,
    /// Rows from the left that are not on the right.
    Except,
    /// Rows on both sides.
    Intersect,
}

impl SetOpKind {
    /// The spelling used in the textual form.
    #[must_use]
    pub fn keyword(self) -> &'static str {
        match self {
            Self::Union => "UNION",
            Self::Except => "EXCEPT",
            Self::Intersect => "INTERSECT",
        }
    }

    /// Every set operation, which is what the reader searches.
    pub(crate) const ALL: [Self; 3] = [Self::Union, Self::Except, Self::Intersect];
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate as logical;
    use crate::plan::Slice;

    /// Every node in one list, so that a variant added without a keyword, without a child slot or
    /// without an entry in the reader's dispatch table fails here rather than at the first dump
    /// that happens to contain one.
    fn one_of_each() -> Vec<Box<dyn crate::plan::LogicalOperator>> {
        vec![
            Box::new(logical::TableScan::Catalog(logical::CatalogScan {
                catalog: 0,
                schema: 0,
                table: 0,
                alias: 0,
                index: 0,
                columns: Slice::EMPTY,
            })) as Box<dyn crate::plan::LogicalOperator>,
            Box::new(logical::Dummy) as Box<dyn crate::plan::LogicalOperator>,
            Box::new(logical::Values { index: 0, columns: Slice::EMPTY, rows: Slice::EMPTY })
                as Box<dyn crate::plan::LogicalOperator>,
            Box::new(logical::TableScan::Function(logical::TableFunction {
                index: 0,
                function: 0,
                execution: None,
                args: Slice::EMPTY,
                options: Slice::EMPTY,
                settings: Slice::EMPTY,
                columns: Slice::EMPTY,
                ordinality: false,
            })) as Box<dyn crate::plan::LogicalOperator>,
            Box::new(logical::LateralFunction {
                input: 0,
                index: 0,
                function: 0,
                execution: None,
                args: Slice::EMPTY,
                options: Slice::EMPTY,
                settings: Slice::EMPTY,
                columns: Slice::EMPTY,
                ordinality: false,
            }) as Box<dyn crate::plan::LogicalOperator>,
            Box::new(logical::Filter { input: 0, predicate: 0 })
                as Box<dyn crate::plan::LogicalOperator>,
            Box::new(logical::Project {
                input: 0,
                index: 0,
                exprs: Slice::EMPTY,
                names: Slice::EMPTY,
            }) as Box<dyn crate::plan::LogicalOperator>,
            Box::new(logical::Aggregate {
                input: 0,
                index: 0,
                groups: Slice::EMPTY,
                aggregates: Slice::EMPTY,
            }) as Box<dyn crate::plan::LogicalOperator>,
            Box::new(logical::Sort { input: 0, keys: Slice::EMPTY })
                as Box<dyn crate::plan::LogicalOperator>,
            Box::new(logical::Limit { input: 0, count: Bound::All, offset: Bound::Rows(0) })
                as Box<dyn crate::plan::LogicalOperator>,
            Box::new(logical::LimitPercent {
                input: 0,
                percent: Share::Percent(50.0),
                offset: Bound::Rows(0),
            }) as Box<dyn crate::plan::LogicalOperator>,
            Box::new(logical::LimitTies {
                input: 0,
                keys: Slice::EMPTY,
                count: Bound::Rows(1),
                offset: Bound::Rows(0),
            }) as Box<dyn crate::plan::LogicalOperator>,
            Box::new(logical::Distinct { input: 0, on: Slice::EMPTY })
                as Box<dyn crate::plan::LogicalOperator>,
            Box::new(logical::Join {
                left: 0,
                right: 1,
                kind: JoinKind::Inner,
                conditions: Slice::EMPTY,
                build: BuildSide::default(),
            }) as Box<dyn crate::plan::LogicalOperator>,
            Box::new(logical::DependentJoin {
                left: 0,
                right: 1,
                kind: JoinKind::Single,
                conditions: Slice::EMPTY,
            }) as Box<dyn crate::plan::LogicalOperator>,
            Box::new(logical::CrossProduct { left: 0, right: 1 })
                as Box<dyn crate::plan::LogicalOperator>,
            Box::new(logical::SetOp {
                left: 0,
                right: 1,
                kind: SetOpKind::Union,
                all: true,
                index: 0,
            }) as Box<dyn crate::plan::LogicalOperator>,
            Box::new(logical::Consistent { index: 0, columns: Slice::EMPTY, reducer: 0 })
                as Box<dyn crate::plan::LogicalOperator>,
        ]
    }

    #[test]
    fn every_operator_has_its_own_keyword() {
        let mut keywords: Vec<&str> = one_of_each().iter().map(|value| value.keyword()).collect();
        let count = keywords.len();
        keywords.sort_unstable();
        keywords.dedup();
        assert_eq!(keywords.len(), count, "two operators print the same keyword");
    }

    #[test]
    fn arity_agrees_with_the_child_slots() {
        for node in one_of_each() {
            let counted = node.inputs().count();
            assert_eq!(node.arity(), counted, "{} disagrees with itself", node.keyword());
        }
    }

    /// A child slot that is `None` before a slot that is `Some` would make the printer emit the
    /// right input as the left one, and the reader would accept it.
    #[test]
    fn the_child_slots_are_filled_from_the_front() {
        for node in one_of_each() {
            let slots = [node.input(0), node.input(1)];
            assert!(
                !(slots[0].is_none() && slots[1].is_some()),
                "{} has a right input and no left one",
                node.keyword()
            );
        }
    }

    #[test]
    fn only_the_operators_that_introduce_columns_have_a_table_index() {
        for node in one_of_each() {
            let expected = {
                let matched_relation = node.as_ref();

                (matched_relation.catalog_scan().is_some()) || {
                    (matched_relation.is::<logical::Values>()) || {
                        (matched_relation.function_scan().is_some()) || {
                            (matched_relation.is::<logical::LateralFunction>()) || {
                                (matched_relation.is::<logical::Project>()) || {
                                    (matched_relation.is::<logical::Aggregate>()) || {
                                        (matched_relation.is::<logical::SetOp>()) || {
                                            matched_relation.is::<logical::Consistent>()
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            };
            assert_eq!(
                node.table_index().is_some(),
                expected,
                "{} is on the wrong side of the table index rule",
                node.keyword()
            );
        }
    }

    #[test]
    fn every_join_kind_and_set_operation_is_in_the_list_the_reader_searches() {
        assert_eq!(JoinKind::ALL.len(), 9);
        assert_eq!(SetOpKind::ALL.len(), 3);
        let mut names: Vec<&str> = JoinKind::ALL.iter().map(|k| k.keyword()).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), JoinKind::ALL.len(), "two join kinds print the same keyword");
    }
}
