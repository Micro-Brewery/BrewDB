//! The logical plan, its textual form, and the parser that reads that form back.
//!
//! Rank 9 in the layer rule. See `xtask/layers.toml` and `docs/specs/18-package-layout.md`.
//!
//! This is the bound logical plan: what the binder produces, what the optimizer rewrites, and what
//! the physical planner consumes. `docs/specs/04-architecture.md` calls it "a bound logical plan with
//! fully resolved types", and both halves of that are enforced here rather than assumed. Every
//! expression carries a [`LogicalType`](brew_common::LogicalType) that is stored next to it, and
//! every column reference is a [`ColumnBinding`] naming the operator that produced the column and
//! the position within that operator's output. There are no names in an expression and nothing in
//! this crate looks anything up in a catalog. Name resolution happened in the binder and a plan
//! that still needs it is a plan that is not bound.
//!
//! # The textual form
//!
//! `docs/specs/00-README.md` requires that every layer has a textual form and a round-trip parser, and
//! that requirement is the reason this crate exists before there is an optimizer to rewrite
//! anything. A plan prints as an indented tree, two spaces a level, parent before children:
//!
//! ```text
//! Project #2 [#1.0::VARCHAR AS SearchPhrase, #1.1::BIGINT AS c]
//!   Limit 10 offset 0
//!     Sort [#1.1::BIGINT DESC NULLS LAST]
//!       Aggregate #1 groups=[#0.0::VARCHAR] aggregates=[count_star()::BIGINT]
//!         Filter (#0.0::VARCHAR <> ''::VARCHAR)::BOOLEAN
//!           TableScan memory.main.hits AS hits #0 [SearchPhrase::VARCHAR]
//! ```
//!
//! [`Plan::parse`] reads that back, and printing the result produces the same text. That fixed
//! point is a test rather than a claim, and it is the thing that makes a plan diffable across a
//! rewrite, fuzzable on its own, and bisectable when a pass starts returning a wrong answer.
//!
//! Every expression is written `form::TYPE`. The annotation is on every node and not only on the
//! ones where a reader would need it, because the alternative is a parser that has to re-derive
//! types, and re-deriving types means consulting the function catalog, and a dump that cannot be
//! read without a catalog is not a dump. It is verbose. It is also exact, and exact is the whole
//! job here.
//!
//! # Why an arena
//!
//! Logical operators live in typed contiguous pools; expressions and lists live in flat vectors.
//! They refer to each other by `u32`
//! index, the same shape [`brew_parser::Ast`](https://docs.rs/brew-parser) uses. A plan is rewritten
//! many times by `docs/specs/history/09-optimizer.md`'s fixed pass sequence, and a rewrite of a boxed tree is a
//! traversal that allocates at every node. It also makes a plan one owned value that clones with
//! contiguous copies per operator type, which is what lets a pass be a pure function from plan to plan without that
//! being expensive.
//!
//! The cost is that a reference is a number and a number can point at the wrong thing.
//! [`Plan::validate`] is the answer to that, and it is what section 9.1 means by the invariant
//! every pass has to preserve.
//!
//! Concrete relations implement [`LogicalOperator`]. Common traversal, validation, output bindings,
//! expression access and EXPLAIN use that contract; semantic rules inspect concrete relation types.
//! Execution algorithms and mutable execution state belong to the physical layer.

mod annotations;
mod arena;
pub(crate) mod expressions;
mod parse;
pub(crate) mod print;
mod reducer;
mod rid;
pub mod rule;
pub(crate) mod schema;
mod seams;
mod shape;
#[path = "plan.rs"]
mod tree;
mod types;
mod unique;

pub use annotations::PlanAnnotations;
pub use brew_expr::{
    AggregateExpr, Arm, BoundExpr, BoundExprVisitor, CaseExpr, CastExpr, ColumnBinding, ColumnExpr,
    CompareExpr, CompareOp, ConjunctionExpr, ConjunctionOp, ConstantExpr, ExprRef, Expression,
    FunctionExpr, GENERATED, InputExpr, LambdaExpr, LambdaParamExpr, Slice, SortKey, StrRef,
    ValueRef, WindowExpr, incorrect_generated,
};
pub use reducer::{Edge, Extreme, Key, Leaf, LeafSchedule, Reducer};
pub use rid::{Carried, rids_of};
pub use seams::seams_of;
pub use shape::{ROOT, Shape};
pub use tree::{BoundTableScan, Plan, Watched};
pub use types::{
    Bound, BuildSide, JoinKind, SetOpKind, Share, WindowBound, WindowExclude, WindowFrame,
    WindowUnit,
};
pub use unique::{Keys, keys_of};

/// A reference to a node in [`Plan`]'s node arena.
pub type NodeRef = u32;

/// One operator of the tree a plan runs as, numbered from the root's outwards by [`Shape`].
pub type OperatorRef = u32;

/// One pipeline of a plan, numbered from the root's outwards by [`Shape`].
pub type PipelineRef = u32;

pub use crate::operators::{
    Aggregate, CatalogScan, ChunkScan, Consistent, CrossProduct, CteScan, DependentJoin, Distinct,
    Dummy, Explain, ExpressionRoot, ExpressionScope, Fetch, Filter, GroupingSets, Insert,
    InsertTarget, Join, LateralFunction, Limit, LimitPercent, LimitTies, LinkJoin, LogicalOperator,
    LogicalOperatorVisitor, MaterializedCte, Project, RecursiveCte, SetOp, Sort, TableFetch,
    TableFunction, TableScan, TableVisibility, TopN, Values, Window,
};
pub use arena::InsertOperator;
