//! Render the overloads registered in the statement's immutable function view.
use super::TableDeclaration;
use crate::catalog::functions::{FunctionEntry, positional};
use brew_common::LogicalType;
use brew_storage::system_table::TableFunctionMetadata;

impl TableDeclaration {
    pub(super) fn visit_signatures(
        &self,
        visit: &mut dyn FnMut(&'static str, Vec<String>, Vec<String>),
    ) {
        for overload in self.overloads {
            let mut names = positional(overload.len());
            let mut types = overload.iter().map(|ty| (*ty).to_owned()).collect::<Vec<_>>();
            let mut add = |name: &str, ty: Option<&LogicalType>| {
                names.push(name.to_owned());
                types.push(match ty {
                    None | Some(LogicalType::Null) => "ANY".to_owned(),
                    Some(ty) => ty.to_string(),
                });
            };
            if let Some(listed) = self.listed_parameters {
                for name in listed {
                    add(name, self.parameters.iter().find(|(p, _)| p == name).map(|(_, ty)| ty));
                }
            } else {
                for (name, ty) in self.parameters {
                    add(name, Some(ty));
                }
            }
            for alias in self.aliases {
                visit(alias, names.clone(), types.clone());
            }
            visit(self.name, names, types);
        }
    }
}
pub(crate) fn catalog_entries(view: &dyn TableFunctionMetadata) -> Vec<FunctionEntry> {
    let mut entries = Vec::new();
    view.visit_signatures(&mut |name, parameters, parameter_types| {
        entries.push(FunctionEntry {
            name,
            function_type: "table",
            alias_of: None,
            // Null, and upstream's is null too. A table function produces columns rather than a value,
            // so there is no one type to name, and the columns are in `duckdb_columns()` for a table and
            // in the file for a file reader.
            return_type: None,
            parameters,
            parameter_types,
            varargs: None,
            has_side_effects: None,
            stability: None,
        })
    });
    entries
}
