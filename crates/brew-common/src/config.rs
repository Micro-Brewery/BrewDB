//! Module registration, sparse scope values and immutable effective configuration.
//! Registration and conversion happen outside operator loops.

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

use crate::{Error, Result, Value, parse_size};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Scope {
    Global,
    Database,
    Session,
    Query,
}

pub const ALL: &[Scope] = &[Scope::Global, Scope::Database, Scope::Session, Scope::Query];
pub const DATABASE: &[Scope] = &[Scope::Global, Scope::Database];

// Options collected before a runtime, database, session or query is created.

macro_rules! options {
    ($name:ident) => {
        #[derive(Debug, Clone, Default, PartialEq, Eq)]
        pub struct $name(Vec<(String, String)>);

        impl $name {
            #[must_use]
            pub fn new() -> Self {
                Self::default()
            }

            /// Values are checked against the target registry when the layer is attached.
            #[must_use]
            pub fn with_setting(mut self, key: impl Into<String>, value: impl ToString) -> Self {
                self.0.push((key.into(), value.to_string()));
                self
            }

            pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
                self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
            }
        }
    };
}
options!(GlobalConfig);
options!(DatabaseConfig);
options!(SessionConfig);
options!(QueryConfig);

/// SQL routing is declared once at registration. Host input scopes can be broader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqlAccess {
    /// Bare SET writes the database. SET SESSION can override it.
    Database,
    /// Bare SET writes the connection. SET GLOBAL can change the database default.
    Session,
    /// Like Session, also accepts SET LOCAL for dialect compatibility.
    Local,
    DatabaseOnly,
    SessionOnly,
    Startup,
}

/// A typed handle. Names are resolved when a snapshot is projected to module options.
#[derive(Debug, PartialEq, Eq)]
pub struct ConfigKey<T>(pub &'static str, PhantomData<fn() -> T>);

impl<T> Copy for ConfigKey<T> {}
impl<T> Clone for ConfigKey<T> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<T> ConfigKey<T> {
    #[must_use]
    pub const fn new(name: &'static str) -> Self {
        Self(name, PhantomData)
    }
}

#[derive(Clone, Debug)]
struct Cell {
    text: String,
    data: Arc<dyn Any + Send + Sync>,
}

type Parser = dyn Fn(&Value) -> Result<Cell> + Send + Sync;

struct Definition {
    name: &'static str,
    scopes: &'static [Scope],
    default: Cell,
    sql: SqlAccess,
    aliases: Vec<String>,
    parse: Box<Parser>,
}

impl fmt::Debug for Definition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Definition").field(&self.name).finish()
    }
}

#[derive(Debug, Default)]
pub struct RegistryBuilder {
    names: BTreeMap<String, usize>,
    entries: Vec<Definition>,
    first_extension: Option<usize>,
}

impl RegistryBuilder {
    pub fn register<T: Send + Sync + 'static>(
        &mut self,
        key: ConfigKey<T>,
        scopes: &'static [Scope],
        aliases: &[&str],
        default: T,
        parse: impl Fn(&Value) -> Result<T> + Send + Sync + 'static,
        render: fn(&T) -> String,
    ) -> Result<()> {
        if scopes.is_empty() {
            return Err(Error::invalid_input(format!("{} has no scope", key.0)));
        }
        let mut names = Vec::new();
        for name in std::iter::once(key.0).chain(aliases.iter().copied()) {
            let name = name.to_ascii_lowercase();
            if name.is_empty() || self.names.contains_key(&name) || names.contains(&name) {
                return Err(Error::invalid_input(format!(
                    "invalid or duplicate configuration name: {name}"
                )));
            }
            names.push(name);
        }
        for name in names {
            self.names.insert(name, self.entries.len());
        }
        let cell = move |v: T| Cell { text: render(&v), data: Arc::new(v) };
        self.entries.push(Definition {
            name: key.0,
            scopes,
            default: cell(default),
            sql: match (scopes.contains(&Scope::Database), scopes.contains(&Scope::Session)) {
                (true, true) => SqlAccess::Database,
                (true, false) => SqlAccess::DatabaseOnly,
                (false, true) => SqlAccess::SessionOnly,
                (false, false) => SqlAccess::Startup,
            },
            aliases: aliases.iter().map(|a| a.to_string()).collect(),
            parse: Box::new(move |v| parse(v).map(cell)),
        });
        Ok(())
    }

    /// Apply the SQL dialect's restrictions before publishing the registry.
    pub fn sql_access(&mut self, name: &str, access: SqlAccess) -> Result<()> {
        let index = self
            .names
            .get(&name.to_ascii_lowercase())
            .ok_or_else(|| Error::internal(format!("unregistered configuration key {name}")))?;
        let def = &mut self.entries[*index];
        let required: &[Scope] = match access {
            SqlAccess::Database | SqlAccess::Session | SqlAccess::Local => {
                &[Scope::Database, Scope::Session]
            }
            SqlAccess::DatabaseOnly => &[Scope::Database],
            SqlAccess::SessionOnly => &[Scope::Session],
            SqlAccess::Startup => &[],
        };
        if !required.iter().all(|s| def.scopes.contains(s)) {
            return Err(Error::invalid_input(format!("invalid SQL access for {name}")));
        }
        def.sql = access;
        Ok(())
    }

    /// Definitions added by the embedding are also listed in SQL metadata.
    pub fn extensions(&mut self, register: impl FnOnce(&mut Self) -> Result<()>) -> Result<()> {
        self.first_extension.get_or_insert(self.entries.len());
        register(self)
    }

    #[must_use]
    pub fn freeze(self) -> ConfigRegistry {
        ConfigRegistry(Arc::new(self))
    }
}

#[derive(Clone, Debug)]
pub struct ConfigRegistry(Arc<RegistryBuilder>);

/// Only explicitly written slots are allocated. Layers from another runtime cannot be mixed.
#[derive(Debug, Clone)]
pub struct Layer {
    registry: ConfigRegistry,
    scope: Scope,
    values: BTreeMap<usize, Cell>,
}

impl Layer {
    fn writable(&self, name: &str) -> Result<usize> {
        let i = self.registry.index(name)?;
        let def = &self.registry.0.entries[i];
        if !def.scopes.contains(&self.scope) {
            return Err(Error::invalid_input(format!(
                "{} cannot be set at {:?} scope",
                def.name, self.scope
            )));
        }
        Ok(i)
    }
    pub fn set(&mut self, name: &str, value: &Value) -> Result<()> {
        let i = self.writable(name)?;
        let def = &self.registry.0.entries[i];
        self.values.insert(i, (def.parse)(value)?);
        Ok(())
    }

    pub fn reset(&mut self, name: &str) -> Result<()> {
        let i = self.writable(name)?;
        self.values.remove(&i);
        Ok(())
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

#[derive(Clone, Debug)]
pub struct ConfigSnapshot {
    registry: ConfigRegistry,
    layers: Vec<Arc<Layer>>,
    winners: Vec<Option<usize>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Explanation<'a> {
    pub name: &'static str,
    pub default: &'a str,
    pub inputs: Vec<(Scope, &'a str)>,
    pub source: Option<Scope>,
    pub value: &'a str,
}

impl ConfigRegistry {
    fn index(&self, name: &str) -> Result<usize> {
        self.0
            .names
            .get(name)
            .or_else(|| self.0.names.get(&name.to_ascii_lowercase()))
            .copied()
            .ok_or_else(|| Error::catalog(format!("unknown configuration key {name}")))
    }
    pub fn canonical(&self, name: &str) -> Option<&'static str> {
        self.index(name).ok().map(|i| self.0.entries[i].name)
    }
    pub fn sql_access(&self, name: &str) -> Result<SqlAccess> {
        Ok(self.0.entries[self.index(name)?].sql)
    }

    pub fn extensions(&self) -> impl Iterator<Item = (&'static str, &[String])> {
        let start = self.0.first_extension.unwrap_or(self.0.entries.len());
        self.0.entries[start..].iter().map(|d| (d.name, d.aliases.as_slice()))
    }

    #[must_use]
    pub fn layer(&self, scope: Scope) -> Layer {
        Layer { registry: self.clone(), scope, values: BTreeMap::new() }
    }
    /// A later layer of the same scope supplies runtime changes over startup defaults.
    pub fn resolve(&self, layers: &[Arc<Layer>]) -> Result<ConfigSnapshot> {
        let mut layers = layers.to_vec();
        layers.sort_by_key(|layer| layer.scope);
        let mut winners: Vec<Option<usize>> = vec![None; self.0.entries.len()];
        for (pos, layer) in layers.iter().enumerate() {
            if !Arc::ptr_eq(&layer.registry.0, &self.0) {
                return Err(Error::invalid_input("configuration belongs to another registry"));
            }
            for &i in layer.values.keys() {
                winners[i] = Some(pos);
            }
        }
        Ok(ConfigSnapshot { registry: self.clone(), layers, winners })
    }
}

impl ConfigSnapshot {
    fn cell(&self, i: usize) -> &Cell {
        match self.winners[i] {
            None => &self.registry.0.entries[i].default,
            Some(n) => &self.layers[n].values[&i],
        }
    }
    pub fn get<T: 'static>(&self, key: ConfigKey<T>) -> Result<&T> {
        self.cell(self.registry.index(key.0)?)
            .data
            .downcast_ref::<T>()
            .ok_or_else(|| Error::internal(format!("wrong configuration type for {}", key.0)))
    }
    pub fn text(&self, name: &str) -> Result<&str> {
        Ok(&self.cell(self.registry.index(name)?).text)
    }
    /// A key without a dialect-specific representation retains its native scalar type.
    /// Module-defined structures use their registered display function.
    pub fn sql_value(&self, name: &str) -> Option<Value> {
        let cell = self.cell(self.registry.index(name).ok()?);
        let data = cell.data.as_ref();
        macro_rules! scalar {
            ($ty:ty, $variant:ident) => {
                if let Some(v) = data.downcast_ref::<$ty>() {
                    return Some(Value::$variant(*v));
                }
            };
        }
        scalar!(bool, Boolean);
        scalar!(i8, TinyInt);
        scalar!(i16, SmallInt);
        scalar!(i32, Integer);
        scalar!(i64, BigInt);
        scalar!(i128, HugeInt);
        scalar!(u8, UTinyInt);
        scalar!(u16, USmallInt);
        scalar!(u32, UInteger);
        scalar!(u64, UBigInt);
        scalar!(f64, Double);
        if let Some(n) = data.downcast_ref::<usize>() {
            return Some(Value::UBigInt(*n as u64));
        }
        Some(Value::Varchar(cell.text.clone()))
    }

    pub fn source(&self, name: &str) -> Result<Option<Scope>> {
        Ok(self.winners[self.registry.index(name)?].map(|i| self.layers[i].scope))
    }
    pub fn explain(&self, name: &str) -> Result<Explanation<'_>> {
        let i = self.registry.index(name)?;
        let def = &self.registry.0.entries[i];
        Ok(Explanation {
            name: def.name,
            default: &def.default.text,
            inputs: self
                .layers
                .iter()
                .filter_map(|l| l.values.get(&i).map(|c| (l.scope, c.text.as_str())))
                .collect(),
            source: self.source(name)?,
            value: &self.cell(i).text,
        })
    }
    pub fn registry(&self) -> &ConfigRegistry {
        &self.registry
    }
    pub fn overlay(&self, layer: Arc<Layer>) -> Result<Self> {
        let mut layers = self.layers.clone();
        layers.push(layer);
        self.registry.resolve(&layers)
    }
}

/// SQL spelling of a literal passed to a setting.
pub fn text_of(value: &Value) -> String {
    match value {
        Value::Varchar(text) => text.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

/// A byte count a value names, in either of the two ways somebody writes one.
///
/// `8MB` goes through the same parser `memory_limit` uses, so a unit means here what it means
/// there. A plain number is a count of bytes, which is the spelling a test writes and the one a
/// number with no unit can only mean.
///
/// # Errors
///
/// For text that is neither, and for a negative number.
pub fn size_of(value: &Value, name: &str) -> Result<u64> {
    if let Value::Varchar(text) = value
        && text.contains(|character: char| character.is_ascii_alphabetic())
    {
        return parse_size(text.trim());
    }
    let count = integer_of(value, "UBIGINT")?;
    u64::try_from(count)
        .map_err(|_| Error::invalid_input(format!("{name} cannot be {count}, it is a byte count")))
}

/// A value cast to a boolean by the same spellings DuckDB's boolean cast accepts.
pub fn boolean_of(value: &Value) -> Result<bool> {
    let converted = match value {
        Value::Boolean(value) => Some(*value),
        Value::TinyInt(value) => Some(*value != 0),
        Value::SmallInt(value) => Some(*value != 0),
        Value::Integer(value) => Some(*value != 0),
        Value::BigInt(value) => Some(*value != 0),
        Value::HugeInt(value) => Some(*value != 0),
        Value::UTinyInt(value) => Some(*value != 0),
        Value::USmallInt(value) => Some(*value != 0),
        Value::UInteger(value) => Some(*value != 0),
        Value::UBigInt(value) => Some(*value != 0),
        Value::Varchar(text) => match text.to_ascii_lowercase().as_str() {
            "true" | "t" | "yes" | "y" | "1" => Some(true),
            "false" | "f" | "no" | "n" | "0" => Some(false),
            _ => None,
        },
        _ => None,
    };
    converted.ok_or_else(|| {
        Error::invalid_input(format!(
            "Failed to cast value: Could not convert string '{}' to BOOL",
            text_of(value)
        ))
    })
}

/// The whole number a value names, with the pin's type name in the sentence when it is not one.
pub fn integer_of(value: &Value, wanted: &str) -> Result<i128> {
    Ok(match value {
        Value::TinyInt(count) => i128::from(*count),
        Value::SmallInt(count) => i128::from(*count),
        Value::Integer(count) => i128::from(*count),
        Value::BigInt(count) => i128::from(*count),
        Value::HugeInt(count) => *count,
        Value::UTinyInt(count) => i128::from(*count),
        Value::USmallInt(count) => i128::from(*count),
        Value::UInteger(count) => i128::from(*count),
        Value::UBigInt(count) => i128::from(*count),
        Value::Varchar(text) => text.trim().parse::<i128>().map_err(|_| {
            Error::invalid_input(format!(
                "Failed to cast value: Could not convert string '{text}' to {wanted}"
            ))
        })?,
        other => {
            return Err(Error::invalid_input(format!(
                "Failed to cast value: Could not convert {} to {wanted}",
                other.logical_type()
            )));
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROWS: ConfigKey<u64> = ConfigKey::new("rows");

    fn registry() -> ConfigRegistry {
        let mut builder = RegistryBuilder::default();
        builder
            .register(ROWS, ALL, &["batch"], 10, |v| size_of(v, ROWS.0), ToString::to_string)
            .unwrap();
        builder.freeze()
    }

    #[test]
    fn the_most_specific_write_wins_in_either_direction() {
        let registry = registry();
        let mut layers = Vec::new();
        for (scope, value) in
            [(Scope::Session, 6), (Scope::Database, 18), (Scope::Global, 4), (Scope::Query, 12)]
        {
            let mut layer = registry.layer(scope);
            layer.set("Batch", &Value::Varchar(value.to_string())).unwrap();
            layers.push(Arc::new(layer));
        }
        let snapshot = registry.resolve(&layers).unwrap();
        assert_eq!(*snapshot.get(ROWS).unwrap(), 12);
        assert_eq!(snapshot.source("ROWS").unwrap(), Some(Scope::Query));
        Arc::make_mut(&mut layers[3]).reset("rows").unwrap();
        assert_eq!(registry.resolve(&layers).unwrap().text("batch").unwrap(), "6");
        assert_eq!(snapshot.text("rows").unwrap(), "12");
    }

    #[test]
    fn reject_foreign_registries_and_wrong_key_types() {
        let local = registry();
        let other = registry().layer(Scope::Database);
        assert!(local.resolve(&[Arc::new(other)]).is_err());
        let defaults = local.resolve(&[]).unwrap();
        assert!(defaults.get(ConfigKey::<String>::new("rows")).is_err());
        assert_eq!(defaults.source("rows").unwrap(), None);
    }
}
