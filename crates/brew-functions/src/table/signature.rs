//! SQL binding information supplied by each table implementation.
use super::{TableExecution, TableFunction};
use brew_common::{Error, Field, LogicalType, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Describe {
    Columns,
    TableInfo,
}

/// Optional SQL rules for a function that binds expressions before evaluating them.
#[derive(Debug, Clone, Copy)]
pub struct TableDeclaration {
    pub name: &'static str,
    pub execution: TableExecution,
    pub aliases: &'static [&'static str],
    pub parameters: &'static [(&'static str, LogicalType)],
    pub overloads: &'static [&'static [&'static str]],
    pub listed_parameters: Option<&'static [&'static str]>,
    pub pragma_only: bool,
    pub describe: Option<Describe>,
    pub capture_catalog: bool,
}
impl TableDeclaration {
    pub(super) fn visit_signatures(
        &self,
        visit: &mut dyn FnMut(&'static str, Vec<String>, Vec<String>),
    ) {
        for overload in self.overloads {
            let mut names = super::functions::positional(overload.len());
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

    #[must_use]
    pub const fn new(name: &'static str, execution: TableExecution) -> Self {
        Self {
            name,
            execution,
            aliases: &[],
            parameters: &[],
            overloads: &[&[]],
            listed_parameters: None,
            pragma_only: false,
            describe: None,
            capture_catalog: false,
        }
    }
    #[must_use]
    pub const fn takes_a_name(self) -> bool {
        self.describe.is_some()
            || matches!(self.execution, TableExecution::System(super::SystemInput::TableName))
    }
    /// Resolve a SQL call using the implementation selected by the registry.
    pub fn resolve(
        self,
        implementation: &dyn TableFunction,
        name: &str,
        arguments: &[LogicalType],
        pragma: bool,
    ) -> Result<ResolvedTable> {
        if !pragma && self.pragma_only {
            return Err(Error::catalog(format!("Table Function with name {name} does not exist!")));
        }
        let result = implementation.resolve_sql(name, arguments);
        if !pragma || result.is_ok() {
            return result;
        }
        let spelled = name.strip_prefix("pragma_").unwrap_or(name);
        // A pragma that takes nothing prints no parentheses at all on the candidate line, where the
        // function spelling of the same complaint prints an empty pair. Measured on the pin, which
        // answers `PRAGMA version(1)` with a candidate reading `PRAGMA "version"` and stopping there.
        let takes = if self.takes_a_name() { "(VARCHAR)" } else { "" };
        let written: Vec<String> = arguments.iter().map(ToString::to_string).collect();
        Err(Error::binder(format!(
            "No function matches the given name and argument types '{spelled}({})'. You might need to \
             add explicit type casts.\n\tCandidate functions:\n\tPRAGMA \"{spelled}\"{takes}\n",
            written.join(", ")
        )))
    }
}

/// Columns may require inspecting the bound storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Columns {
    Fixed(Vec<Field>),
    Storage,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedTable {
    pub function: &'static str,
    pub arguments: Vec<LogicalType>,
    pub columns: Columns,
}
#[derive(Debug, Clone, Copy)]
pub struct NamedParameter {
    pub name: &'static str,
    pub wanted: &'static LogicalType,
}

impl NamedParameter {
    /// # Errors
    /// Reports an unknown name and the parameters accepted by this function.
    pub fn lookup(function: TableDeclaration, spelled: &str, name: &str) -> Result<Self> {
        // The JSON readers name the function as it was called, `_auto` and all, and list a
        // parameter that takes any value as `ANY`.
        let called = if function.listed_parameters.is_some() {
            spelled.to_ascii_lowercase()
        } else {
            function.name.to_string()
        };
        let known =
            function.parameters.iter().find(|(parameter, _)| parameter.eq_ignore_ascii_case(name));
        let Some((parameter, wanted)) = known else {
            let candidates: Vec<String> = function
                .parameters
                .iter()
                .map(|(parameter, ty)| {
                    if *ty == LogicalType::Null {
                        format!("    {parameter} ANY")
                    } else {
                        format!("    {parameter} {ty}")
                    }
                })
                .collect();
            // A function with no named parameters at all says so rather than listing none.
            if candidates.is_empty() {
                return Err(Error::binder(format!(
                    "Invalid named parameter \"{name}\" for function {called}\nFunction does not \
                     accept any named parameters."
                )));
            }
            return Err(Error::binder(format!(
                "Invalid named parameter \"{name}\" for function {called}\nCandidates:\n{}\n",
                candidates.join("\n")
            )));
        };
        Ok(Self { name: parameter, wanted })
    }
}
