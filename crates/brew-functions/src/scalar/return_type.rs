//! Literal-dependent JSON return typing, independent of a binder or catalog.
use brew_common::{Error, LogicalType, Result, Value};
use brew_expr::function::FunctionBindArgs;

pub fn json_path(
    name: &str,
    arguments: FunctionBindArgs<'_>,
    returns: LogicalType,
) -> Result<LogicalType> {
    arguments.validate()?;
    let listed = matches!(arguments.types.get(1), Some(LogicalType::List(_)));
    match arguments.literal(1).cloned() {
        Some(Value::List { values, .. }) if listed => {
            for path in &values {
                if path.is_null() {
                    return Err(Error::binder("JSON path cannot be NULL"));
                }
                if crate::scalar::json::wild_path(path)? {
                    return Err(Error::binder(
                        "Cannot have wildcards in JSON path when supplying multiple paths",
                    ));
                }
            }
            Ok(returns)
        }
        Some(_) if listed => Ok(returns),
        None if listed => {
            let parameter =
                if matches!(name, "json_keys" | "json_array_length") { "path" } else { "col1" };
            Err(Error::binder(format!(
                "The \"{parameter}\" argument in function \"{name}\" must be a constant expression"
            )))
        }
        Some(path) if crate::scalar::json::wild_path(&path)? => Ok(LogicalType::list(returns)),
        _ => Ok(returns),
    }
}
