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
//! There are two entry points and the difference between them is what they can return. [`bind`]
//! takes a statement that produces rows and gives back a [`crate::plan::Plan`], which is what an
//! optimizer and an executor want. [`bind_statement`] takes any statement and gives back a
//! [`Bound`], which is a plan for a query and a resolved catalog operation for `CREATE TABLE`,
//! `DROP TABLE` and `INSERT`. DDL is not a plan node, for the reason `statement.rs` gives.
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
mod explain;
mod expr;
mod expr_dispatcher;
mod field_ids;
mod figure;
pub mod fold;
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
mod partition;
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

pub use binder::{bind, bind_sql, bind_sql_with, bind_with, missing_relation};
pub use collation::check_collation;
pub use context::{is_session_word, micros_now};
pub use copy::CopyTo;
pub use expr_dispatcher::{
    ExprBindContext, ExprBinderDispatcher, ExprBinderRule, default_expr_dispatcher,
    new_expr_dispatcher,
};
pub use host::{
    BinderHost, DefaultBinderHost, StatementBinder, default_dialect, default_format_inspector,
};
pub use kept::Kept;
pub use macros::kept_macro;
pub use parameters::{Capture, Caught, Described, Parameters, Placeholders, Written};
pub use partition::{Existing, NamePiece, Partitioned, Returns};
pub use registry::registration_name_conflict;
pub use statement::{
    Attach, BindDispatchContext, BindRequest, Bound, Call, Checks, Conflict, ConflictAction,
    CreateTable, CreateView, DropTable, Insert, MacroChange, SchemaChange, SequenceChange,
    TriggerChange, TypeChange, Write, bind_checks, bind_sql_statement,
    bind_sql_statement_functions, bind_sql_statement_with_dispatcher, bind_statement,
    bind_statement_functions, bind_statement_outlined, bind_statement_sql, bind_statement_with,
    cascading, default_statement_dispatcher, new_statement_dispatcher,
};
pub use vacuum::Vacuum;

#[cfg(test)]
mod tests;
