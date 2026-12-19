//! Optimizer switches and thresholds.
use crate::optimizer::link::{CACHE_BYTES, NARROW_BYTES};
use crate::optimizer::pass::Context;
use brew_common::config::{ALL, ConfigKey, RegistryBuilder, boolean_of, size_of, text_of};
use brew_common::{Error, Result, Rule, Value, human};

pub const CACHE: ConfigKey<u64> = ConfigKey::new("graph.cache_bytes");
pub const NARROW: ConfigKey<usize> = ConfigKey::new("graph.narrow_bytes");
pub const ENABLE_OPTIMIZER: ConfigKey<bool> = ConfigKey::new("enable_optimizer");

pub fn register(r: &mut RegistryBuilder) -> Result<()> {
    r.register(ENABLE_OPTIMIZER, ALL, &[], true, boolean_of, ToString::to_string)?;
    r.register(
        ConfigKey::new("disabled_optimizers"),
        ALL,
        &[],
        String::new(),
        |v| Context::tidy(&text_of(v)),
        Clone::clone,
    )?;
    r.register(
        ConfigKey::new("default_collation"),
        ALL,
        &[],
        String::new(),
        |v| {
            let name = text_of(v);
            crate::bind::check_collation(&name)?;
            Ok(name)
        },
        Clone::clone,
    )?;
    r.register(
        CACHE,
        ALL,
        &["graph_cache_bytes"],
        CACHE_BYTES,
        |v| size_of(v, CACHE.0),
        |bytes| human(*bytes),
    )?;
    r.register(
        NARROW,
        ALL,
        &["graph_narrow_bytes"],
        NARROW_BYTES,
        |v| {
            usize::try_from(size_of(v, NARROW.0)?)
                .map_err(|_| Error::invalid_input("graph.narrow_bytes is too large"))
        },
        ToString::to_string,
    )?;
    for rule in Rule::ALL {
        r.register(
            ConfigKey::new(rule.name()),
            ALL,
            &[],
            rule.starts_on(),
            |v| match v {
                Value::Varchar(s) if s.eq_ignore_ascii_case("off") => Ok(false),
                Value::Varchar(s) if s.eq_ignore_ascii_case("on") => Ok(true),
                _ => boolean_of(v),
            },
            ToString::to_string,
        )?;
    }
    Ok(())
}
