//! Dialect selection depends on the installed parsers.
use brew_common::config::{ConfigKey, DATABASE, RegistryBuilder, text_of};
use brew_common::{Error, Result};

pub fn register(r: &mut RegistryBuilder) -> Result<()> {
    r.register(
        ConfigKey::new("current_dialect"),
        DATABASE,
        &[],
        "duckdb".to_string(),
        |v| {
            let name = text_of(v);
            if crate::dialect::dialect_named(&name).is_none() {
                return Err(Error::invalid_input(format!("Dialect \"{name}\" is not installed")));
            }
            Ok(name)
        },
        Clone::clone,
    )
}
