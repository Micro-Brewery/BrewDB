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
//!           Get memory.main.hits AS hits #0 [SearchPhrase::VARCHAR]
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
//! many times by `docs/specs/09-optimizer.md`'s fixed pass sequence, and a rewrite of a boxed tree is a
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


mod aggregate;
mod annotations;
mod arena;
mod consistent;
mod cross_product;
mod cte_scan;
mod dependent_join;
mod distinct;
mod dummy;
pub mod explain;
mod expressions;
mod fetch;
mod filter;
mod get;
mod join;
mod lateral_function;
mod limit;
mod limit_percent;
mod limit_ties;
mod link_join;
mod materialized_cte;
mod operator;
mod parse;
mod plan;
mod print;
mod project;
mod recursive_cte;
mod reducer;
mod rid;
pub mod rule;
mod schema;
mod seams;
mod set_op;
mod shape;
mod sort;
mod table_fetch;
mod table_function;
mod top_n;
mod types;
mod unique;
mod values;
mod window;

pub use brew_expr::{
    Arm, ColumnBinding, CompareOp, ConjunctionOp, Expr, ExprRef, GENERATED, Slice, SortKey, StrRef,
    ValueRef, incorrect_generated,
};
pub use annotations::PlanAnnotations;
pub use plan::{Plan, Watched};
pub use reducer::{Edge, Extreme, Key, Leaf, Reducer};
pub use rid::{Carried, rids_of};
pub use seams::seams_of;
pub use shape::{ROOT, Shape};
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

pub use arena::InsertOperator;
pub use operator::{ExpressionRoot, ExpressionScope, LogicalOperator};

pub use aggregate::Aggregate;
pub use consistent::Consistent;
pub use cross_product::CrossProduct;
pub use cte_scan::CteScan;
pub use dependent_join::DependentJoin;
pub use distinct::Distinct;
pub use dummy::Dummy;
pub use fetch::Fetch;
pub use filter::Filter;
pub use get::Get;
pub use join::Join;
pub use lateral_function::LateralFunction;
pub use limit::Limit;
pub use limit_percent::LimitPercent;
pub use limit_ties::LimitTies;
pub use link_join::LinkJoin;
pub use materialized_cte::MaterializedCte;
pub use project::Project;
pub use recursive_cte::RecursiveCte;
pub use set_op::SetOp;
pub use sort::Sort;
pub use table_fetch::TableFetch;
pub use table_function::TableFunction;
pub use top_n::TopN;
pub use values::Values;
pub use window::Window;
