//! `duckdb_settings()`, `duckdb_variables()`, and `duckdb_prepared_statements()`.
//!
//! Which settings exist, what each one is for, and what type it takes are static and live in
//! `brew_functions::table::settings`. What each one is now belongs to whoever ran `SET`, so it
//! arrives in the [`Session`] passed through [`brew_storage::SystemTableContext`].
//!
//! A session that has never been filled in reports null rather than a default. The embedding API
//! fills the session in, so every value read through `brew` is a real one.
//!
//! `value` and `typed_value` hold the same text, which is what the pin does on 191 of its 192 rows.
//! The pin's column is a `VARIANT` and this one is a `VARCHAR`, and `brew_functions::table::settings`
//! is where that is written down.

use crate::fields::{prepared_statement_fields, variable_fields};
use crate::text;
use brew_common::{Field, LogicalType, Result, Session, Value};
use brew_functions::{LOCAL, SETTINGS, UNSET, setting_fields};

/// Every setting and what this session has it at.
pub(crate) fn settings(session: &Session) -> Result<(Vec<Field>, Vec<Vec<Value>>)> {
    let mut rows = Vec::with_capacity(SETTINGS.len());
    for entry in SETTINGS {
        // A setting that is unset reads as null and not as the empty string, and so does a setting
        // in a session nobody filled in. Three of the rows are unset on a fresh connection.
        let value = match session.get(entry.name) {
            None | Some(UNSET) => Value::Null,
            Some(held) => text(held),
        };
        rows.push(vec![
            text(entry.name),
            value.clone(),
            text(entry.description),
            text(entry.input_type),
            text(if session.is_local(entry.name) { LOCAL } else { entry.scope }),
            aliases(entry.aliases),
            value,
        ]);
    }
    if let Some(config) = session.config() {
        for (name, names) in config.registry().extensions() {
            use brew_common::config::Scope;
            let local = matches!(config.source(name)?, Some(Scope::Session | Scope::Query));
            let value = text(config.text(name)?);
            let ty = config.sql_value(name).expect("registered extension").logical_type();
            rows.push(vec![
                text(name),
                value.clone(),
                text(""),
                text(&ty.to_string()),
                text(if local { LOCAL } else { "GLOBAL" }),
                Value::List {
                    element: LogicalType::Varchar,
                    values: names.iter().cloned().map(Value::Varchar).collect(),
                },
                value,
            ]);
        }
    }
    Ok((setting_fields(), rows))
}

/// `duckdb_variables()`, every variable this session holds, in the order they were first set.
pub(crate) fn variables(session: &Session) -> Result<(Vec<Field>, Vec<Vec<Value>>)> {
    let rows: Vec<Vec<Value>> = session
        .variables()
        .map(|held| {
            let value = match &held.value {
                Value::Null => Value::Null,
                value => text(&value.to_string()),
            };
            vec![text(&held.name), value, text(&held.ty.to_string())]
        })
        .collect();
    Ok((variable_fields(), rows))
}

/// `duckdb_prepared_statements()`, every statement this session holds by name, in the order of the
/// names.
pub(crate) fn prepared_statements(session: &Session) -> Result<(Vec<Field>, Vec<Vec<Value>>)> {
    let list = |names: Vec<String>| Value::List {
        element: LogicalType::Varchar,
        values: names.into_iter().map(Value::Varchar).collect(),
    };
    let rows: Vec<Vec<Value>> = session
        .prepared()
        .iter()
        .map(|held| {
            let parameters = match held.parameters {
                0 => Value::Null,
                count => list(vec!["UNKNOWN".to_string(); count]),
            };
            let results = held
                .results
                .as_ref()
                .map_or(Value::Null, |types| list(types.iter().map(ToString::to_string).collect()));
            vec![text(&held.name), text(&held.statement), parameters, results]
        })
        .collect();
    Ok((prepared_statement_fields(), rows))
}

/// The `VARCHAR[]` of other spellings, empty for a setting that has none.
fn aliases(names: &[&'static str]) -> Value {
    Value::List {
        element: LogicalType::Varchar,
        values: names.iter().map(|name| Value::Varchar((*name).to_string())).collect(),
    }
}
