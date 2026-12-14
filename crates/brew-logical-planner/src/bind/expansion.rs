//! Built-in relation macros expand to a bound query and have no scan operator.
use super::binder::Binder;
use super::scope::Scope;
use crate::plan::NodeRef;
use brew_common::Result;
use brew_functions::registry::{FunctionRegistry, FunctionView};
use brew_functions::table::TableFunction;
use brew_parser::{Ast, ast};
use std::sync::{Arc, OnceLock};

type Expand =
    fn(&mut Binder<'_>, &Ast, ast::Slice, ast::StrRef, ast::Slice) -> Result<(NodeRef, Scope)>;

#[derive(Debug)]
pub(super) struct Expansion {
    name: &'static str,
    pub(super) expand: Expand,
}

impl TableFunction for Expansion {
    fn name(&self) -> &str {
        self.name
    }
    fn is_macro(&self) -> bool {
        true
    }
}

/// Install macros that must bind new syntax in the caller's scope.
pub fn register_table_macros(registry: &mut FunctionRegistry) -> Result<()> {
    for expansion in [
        Expansion {
            name: "query",
            expand: |binder, ast, args, alias, columns| {
                binder.query_function(ast, false, args, alias, columns)
            },
        },
        Expansion {
            name: "query_table",
            expand: |binder, ast, args, alias, columns| {
                binder.query_function(ast, true, args, alias, columns)
            },
        },
        Expansion {
            name: "test_all_types",
            expand: |binder, ast, args, alias, columns| binder.all_types(ast, args, alias, columns),
        },
        Expansion {
            name: "test_vector_types",
            expand: |binder, ast, args, alias, columns| {
                binder.vector_types(ast, args, alias, columns)
            },
        },
    ] {
        registry.register_table_definition(Arc::new(expansion))?;
    }
    Ok(())
}

pub(super) fn standalone() -> FunctionView {
    static VIEW: OnceLock<FunctionView> = OnceLock::new();
    FunctionView::builtin(&VIEW, |registry| {
        brew_functions::register_builtin_table_functions(registry)?;
        register_table_macros(registry)
    })
    .expect("unique standalone declarations")
}

/// Expression-only views have no relation namespace. Supply the standalone one at
/// the binder boundary, retaining any explicitly assembled table snapshot intact.
pub(super) fn tables(view: Option<&FunctionView>) -> brew_functions::table::TableFunctionView {
    match view.map(FunctionView::tables) {
        Some(tables) if !tables.is_empty() => tables.clone(),
        _ => standalone().tables().clone(),
    }
}
