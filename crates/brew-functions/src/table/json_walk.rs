use super::{Columns, ResolvedTable, TableDeclaration, TableExecution, TableFunction};
use brew_common::{Error, Field, LogicalType, Result};
#[derive(Debug)]
pub(super) struct JsonWalk {
    pub name: &'static str,
    pub recursive: bool,
}
impl TableFunction for JsonWalk {
    fn name(&self) -> &str {
        self.name
    }
    fn declaration(&self) -> Option<TableDeclaration> {
        Some(TableDeclaration {
            overloads: &[&["JSON"], &["VARCHAR"], &["JSON", "VARCHAR"], &["VARCHAR", "VARCHAR"]],
            ..TableDeclaration::new(
                self.name,
                TableExecution::JsonWalk { recursive: self.recursive },
            )
        })
    }
    fn resolve_sql(&self, _: &str, arguments: &[LogicalType]) -> Result<ResolvedTable> {
        json_walk(self.name, arguments)
    }
}
/// `json_each` or `json_tree`, a document and an optional path, which are the pin's eight columns.
///
/// The pin has a `VARCHAR` and a `JSON` overload of each, and a document of any other type goes to
/// the `JSON` one, since every type casts to `JSON` and that cast is the cheaper one. So a list is
/// walked as the array it is written out as, and a number as the scalar it is.
fn json_walk(function: &'static str, arguments: &[LogicalType]) -> Result<ResolvedTable> {
    let document = match arguments.first() {
        Some(LogicalType::Varchar | LogicalType::Null) => LogicalType::Varchar,
        Some(_) => LogicalType::Json,
        None => return Err(no_walk(function, arguments)),
    };
    let wanted = match arguments.len() {
        1 => vec![document],
        2 => vec![document, LogicalType::Varchar],
        _ => return Err(no_walk(function, arguments)),
    };
    Ok(ResolvedTable { function, arguments: wanted, columns: Columns::Fixed(json_walk_fields()) })
}

/// The columns `json_each` and `json_tree` produce.
#[must_use]
pub fn json_walk_fields() -> Vec<Field> {
    vec![
        Field::new("key", LogicalType::Varchar),
        Field::new("value", LogicalType::Json),
        Field::new("type", LogicalType::Varchar),
        Field::new("atom", LogicalType::Json),
        Field::new("id", LogicalType::UBigInt),
        Field::new("parent", LogicalType::UBigInt),
        Field::new("fullkey", LogicalType::Varchar),
        Field::new("path", LogicalType::Varchar),
    ]
}

/// The pin's refusal of a `json_each` or `json_tree` call with the wrong number of arguments, with
/// its four candidates.
fn no_walk(function: &'static str, arguments: &[LogicalType]) -> Error {
    let name = function;
    let written: Vec<String> = arguments.iter().map(ToString::to_string).collect();
    Error::binder(format!(
        "No function matches the given name and argument types '{name}({})'. You might need to \
         add explicit type casts.\n\tCandidate functions:\n\t\"{name}\"(VARCHAR)\n\t\"{name}\"(VARCHAR, \
         VARCHAR)\n\t\"{name}\"(JSON)\n\t\"{name}\"(JSON, VARCHAR)\n",
        written.join(", ")
    ))
}
