//! Name, type and overload resolution, subquery binding, and the bound logical plan.
//!
//! Rank 10 in the layer rule. See `xtask/layers.toml` and `docs/specs/18-package-layout.md`.
//!
//! The binder is the pass that turns what someone wrote into what it means. A parse tree says
//! `SELECT x FROM t`, and only the binder can say which table `t` is, which column `x` is, what
//! type it has, and therefore what the query does. Everything after this point works on the
//! answer rather than on the question: the optimizer never resolves a name and the executor never
//! decides a type.
//!
//! [`Binder::bind`] accepts one parsed [`brew_parser::statement::SqlStatement`] and returns a
//! [`Bound`]. Queries carry a logical [`crate::plan::Plan`], while catalog operations carry
//! their resolved targets and inputs. Call [`Bound::into_query`] when a query is required.
//!
//! What it does not do yet is every statement outside the implemented set. Each gap is an error naming what was written rather than a silently wrong plan, which is the rule the whole front end follows.

mod advisory;
mod all_types;
mod binder;
mod collate;
mod collation;
mod columns;
mod context;
mod copy;
mod counted;
mod expansion;
mod explain;
mod expr;
mod expr_dispatcher;
mod figure;
pub mod fold;
pub use expansion::register_table_macros;
mod host;
mod jsondatum;
mod kept;
mod lambda;
mod listaggr;
mod macros;
mod maps;
mod orderedset;
mod ordinality;
mod overcall;
mod parameters;
mod pgcalls;
mod pivot;
mod query_text;
mod registry;
mod scope;
mod scoped;
mod searchcycle;
mod state;
mod statement;
mod structs;
mod typed;
mod unnest;
mod vacuum;
mod value_source;
mod vector_types;
mod windoworder;

pub use binder::{Binder, missing_relation};
pub use collation::check_collation;
pub use context::{is_session_word, micros_now};
pub use copy::CopyTo;
pub use expr_dispatcher::{
    ExprBindContext, ExprBinderDispatcher, ExprBinderRule, default_expr_dispatcher,
    new_expr_dispatcher,
};
pub use host::{BindContext, default_dialect};
pub use kept::Kept;
pub use macros::kept_macro;
pub use parameters::{Capture, Caught, Described, Parameters, Placeholders, Written};
pub use registry::registration_name_conflict;
pub use statement::{
    Attach, BindDispatchContext, Bound, Call, Checks, Conflict, ConflictAction, CreateTable,
    CreateView, DropTable, IndexChange, Insert, MacroChange, SchemaChange, SequenceChange,
    StatementContext, TriggerChange, TypeChange, Write, bind_checks, bind_default_values,
    bind_insert_batches, cascading, default_statement_dispatcher, new_statement_dispatcher,
};
pub use vacuum::Vacuum;

#[cfg(test)]
pub(crate) mod tests;
