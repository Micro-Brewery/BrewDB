use super::{Columns, ResolvedTable, TableDeclaration, TableExecution, TableFunction};
use brew_common::{Error, Field, LogicalType, Result};
#[derive(Debug)]
pub(super) struct Unnest;
impl TableFunction for Unnest {
    fn name(&self) -> &str {
        "unnest"
    }
    fn declaration(&self) -> Option<TableDeclaration> {
        Some(TableDeclaration {
            overloads: &[&["ANY"]],
            ..TableDeclaration::new("unnest", TableExecution::ExpandList)
        })
    }
    fn resolve_sql(&self, _: &str, arguments: &[LogicalType]) -> Result<ResolvedTable> {
        unnest(arguments)
    }
}
/// `unnest(list)` where a table goes, which is one column of the list's elements.
///
/// The pin has one overload taking anything, so a second argument is a missing overload and a
/// single one that is not a list is the sentence below, a null and a struct included, which the
/// select list form would take.
fn unnest(arguments: &[LogicalType]) -> Result<ResolvedTable> {
    let function = "unnest";
    let [argument] = arguments else {
        let written: Vec<String> = arguments.iter().map(ToString::to_string).collect();
        return Err(Error::binder(format!(
            "No function matches the given name and argument types 'unnest({})'. You might need \
             to add explicit type casts.\n\tCandidate functions:\n\t\"unnest\"(ANY)\n",
            written.join(", ")
        )));
    };
    let element = match argument {
        LogicalType::List(element) | LogicalType::Array(element, _) => (**element).clone(),
        _ => return Err(Error::binder("UNNEST requires a single list or array as input")),
    };
    Ok(ResolvedTable {
        function,
        arguments: vec![argument.clone()],
        columns: Columns::Fixed(vec![Field::new("unnest", element)]),
    })
}
