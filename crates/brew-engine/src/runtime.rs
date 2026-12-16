//! One configuration registry per runtime. Each opened database gets its own mutable layer.
use std::sync::Arc;

use brew_common::config::{
    ALL, ConfigKey, ConfigRegistry, ConfigSnapshot, DatabaseConfig, GlobalConfig, Layer,
    RegistryBuilder, Scope, text_of,
};
use brew_common::seam::{SeamId, Settings as Seams};
use brew_common::{Error, Memory, Result, Session, Value, human, parse_size};

use crate::settings::{Settings, write_value};
use crate::{Config, Database};

pub(crate) const MEMORY: ConfigKey<Option<u64>> = ConfigKey::new("memory_limit");
pub(crate) const MEMORY_CAP: ConfigKey<Option<u64>> = ConfigKey::new("memory_cap");
pub(crate) const ENGINE: ConfigKey<String> = ConfigKey::new("engine");
pub(crate) const COMPILED_ENGINE: &str = "compiled";
const VECTORIZED_ENGINE: &str = "vectorized";

/// A registration boundary shared by databases in a server or embedding.
/// No mutable process-wide configuration is installed.
#[derive(Debug, Clone)]
pub struct Runtime {
    pub(crate) base: ConfigSnapshot,
    pub(crate) memory: Option<Memory>,
}

impl Runtime {
    pub fn new(global: GlobalConfig) -> Result<Self> {
        Self::with_registry(global, |_| Ok(()))
    }

    /// Register extension definitions before the registry is frozen.
    pub fn with_registry(
        global: GlobalConfig,
        register: impl FnOnce(&mut RegistryBuilder) -> Result<()>,
    ) -> Result<Self> {
        Self::build(Config::new(), global, register)
    }

    pub(crate) fn build(
        host: Config,
        global: GlobalConfig,
        register: impl FnOnce(&mut RegistryBuilder) -> Result<()>,
    ) -> Result<Self> {
        crate::ensure_runtime_registered();
        let mut builder = RegistryBuilder::default();
        brew_pipeline::config::register(&mut builder, host.threads())?;
        brew_storage::config::register(&mut builder)?;
        brew_logical_planner::config::register(&mut builder)?;
        brew_exec_compiled::config::register(&mut builder)?;
        brew_parser::config::register(&mut builder)?;
        brew_catalog::search::register(&mut builder)?;
        let zone = environment_time_zone()
            .or_else(|| iana_time_zone::get_timezone().ok())
            .filter(|z| Session::knows_time_zone(z))
            .unwrap_or_else(|| "UTC".to_string());
        host.register_open(&mut builder)?;
        register_engine(&mut builder, host)?;
        // Attach dialect metadata only after every implementation has been registered.
        brew_functions::config::register(&mut builder, &zone)?;
        builder.extensions(register)?;
        let registry = builder.freeze();
        let defaults = registry.resolve(&[])?;
        let layer = options(&defaults, Scope::Global, global.iter(), None)?;
        let base = defaults.overlay(Arc::new(layer))?;
        let memory = base.get(MEMORY_CAP)?.map(Memory::with_limit);
        Ok(Self { base, memory })
    }

    #[must_use]
    pub fn registry(&self) -> &ConfigRegistry {
        self.base.registry()
    }

    pub(crate) fn settings(&self, database: &DatabaseConfig) -> Result<Settings> {
        let layer = options(&self.base, Scope::Database, database.iter(), None)?;
        Settings::from_base(self.base.overlay(Arc::new(layer))?, self.clone())
    }

    /// Internal loads use the same registry and shared account. Copy only resource
    /// requests from the caller so its catalog path cannot affect internal SQL.
    pub(crate) fn open_internal(&self, path: &str, config: Config) -> Result<Database> {
        Database::open_configured(
            path,
            self.internal_settings(config)?,
            crate::functions::builtins()?,
        )
    }

    pub(crate) fn internal_settings(&self, config: Config) -> Result<Settings> {
        let limit = config.memory_limit().map_or_else(|| "-1".to_string(), |n| format!("{n}B"));
        self.settings(
            &DatabaseConfig::new()
                .with_setting("threads", config.threads())
                .with_setting("memory_limit", limit)
                .with_setting("yielding", config.yielding())
                .with_setting(
                    "query_timeout",
                    config.query_timeout().map_or_else(
                        || "none".to_string(),
                        |timeout| timeout.as_millis().to_string(),
                    ),
                )
                .with_setting("parquet_mirror", false)
                .with_setting("read_only", false),
        )
    }

    pub fn open(&self, path: &str, database: DatabaseConfig) -> Result<Database> {
        Database::open_configured(path, self.settings(&database)?, crate::functions::builtins()?)
    }
}

pub(crate) fn options<'a>(
    base: &ConfigSnapshot,
    scope: Scope,
    entries: impl Iterator<Item = (&'a str, &'a str)>,
    connection: Option<&crate::database::Shared>,
) -> Result<Layer> {
    let mut layer = base.registry().layer(scope);
    for (key, text) in entries {
        let inherited = base.overlay(Arc::new(layer.clone()))?;
        let value = Value::Varchar(text.to_string());
        if let Some(one) = crate::settings::search_setting(key)
            && let Some(connection) = connection
        {
            let state = connection.read();
            let names = brew_catalog::NameResolver::new(
                &state.catalog,
                inherited.get(brew_catalog::search::SEARCH_PATH)?,
            );
            crate::settings::write_search(names, &mut layer, one, Some(&value))?;
        } else {
            write_value(&inherited, &mut layer, key, Some(&value))?;
        }
    }
    Ok(layer)
}

fn register_engine(r: &mut RegistryBuilder, host: Config) -> Result<()> {
    for (key, scopes, aliases, default) in [
        (MEMORY, ALL, &["max_memory"][..], host.memory_limit()),
        (MEMORY_CAP, &[Scope::Global][..], &[][..], None),
    ] {
        r.register(
            key,
            scopes,
            aliases,
            default,
            |v| bytes_of(&text_of(v)),
            |v| v.map_or_else(|| "unlimited".to_string(), human),
        )?;
    }
    r.register(
        ENGINE,
        ALL,
        &[],
        VECTORIZED_ENGINE.to_string(),
        |value| {
            let written = text_of(value);
            let engine = written.trim().to_ascii_lowercase();
            if engine != VECTORIZED_ENGINE && engine != COMPILED_ENGINE {
                return Err(Error::invalid_input(format!(
                    "engine is {VECTORIZED_ENGINE} or {COMPILED_ENGINE}, not {written}"
                )));
            }
            Ok(engine)
        },
        Clone::clone,
    )?;
    for &seam in SeamId::ALL {
        let name = seam.name();
        r.register(
            ConfigKey::new(name),
            ALL,
            &[&format!("seam.{name}"), &format!("seam_{}", name.replace('.', "_"))],
            "default".to_string(),
            move |v| {
                let text = text_of(v);
                let mut pins = Seams::new();
                pins.set(name, text.trim())?;
                pins.get(name).ok_or_else(|| Error::catalog(format!("no seam called {name}")))
            },
            Clone::clone,
        )?;
    }
    Ok(())
}
/// The zone `TZ` names, if it names one exactly.
///
/// The pin reads `TZ` before it asks the system, so `TZ=UTC` opens a database in UTC on a machine
/// whose clock is in Berlin. That is how the upstream corpus runs, on CI machines that are in UTC,
/// and it is how a run here matches it. A leading colon is dropped the way the C library drops it.
/// The match is exact, so `TZ=utc` is not a zone and the system's zone is used, which is what the
/// pin does too.
fn environment_time_zone() -> Option<String> {
    zone_in(&std::env::var("TZ").ok()?)
}

/// The zone a `TZ` value names, split out so a test can ask without changing the environment.
pub(crate) fn zone_in(value: &str) -> Option<String> {
    let name = value.strip_prefix(':').unwrap_or(value);
    brew_common::SessionTimeZone::named(name)
        .filter(|zone| zone.name() == name)
        .map(|_| name.to_string())
}
/// The byte count a memory size names, or `None` for no limit.
///
/// [`parse_size`] with the one difference `SET memory_limit` has from the rest of brew: the unit is
/// required, because DuckDB requires it, and `-1` is how you say no limit at all. Everything else is
/// the same function, so the statement and the `Config` builder cannot drift apart on what `1GB`
/// means.
///
/// # Errors
///
/// [`brew_common::ErrorCode::Parser`], with the sentence the binary prints, for a number with no
/// unit, a unit that is not one of the nine and text that is not a number.
pub(crate) fn bytes_of(text: &str) -> Result<Option<u64>> {
    let trimmed = text.trim();
    if trimmed == "-1" {
        return Ok(None);
    }
    if !trimmed.contains(|character: char| character.is_ascii_alphabetic()) {
        return Err(Error::parser(
            "Unknown unit for memory: '' (expected: KB, MB, GB, TB for 1000^i units or KiB, MiB, GiB, TiB for 1024^i units)",
        ));
    }
    parse_size(trimmed).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn internal_databases_share_the_registry_and_runtime_memory() {
        let runtime = Runtime::new(
            GlobalConfig::new()
                .with_setting("memory_cap", "1MiB")
                .with_setting("thread_cap", 3)
                .with_setting("read_only", true),
        )
        .unwrap();
        let db = runtime
            .open(":memory:", DatabaseConfig::new().with_setting("query_timeout", 3000))
            .unwrap();
        let helper =
            runtime.open_internal(":memory:", db.config().with_threads(2).unwrap()).unwrap();
        assert!(!helper.config().parquet_mirror());
        assert!(!helper.config().read_only());
        assert_eq!(helper.config().threads(), 2);
        assert_eq!(helper.config().query_timeout(), db.config().query_timeout());
        assert_eq!(helper.config_snapshot().text("thread_cap").unwrap(), "3");
        let held = db.memory().reserve(900_000).unwrap();
        assert!(helper.memory().reserve(200_000).is_err());
        drop(held);
        assert!(helper.memory().reserve(200_000).is_ok());
        let layer = runtime.registry().layer(Scope::Query);
        assert!(helper.config_snapshot().overlay(Arc::new(layer)).is_ok());
    }

    #[test]
    fn the_same_path_keeps_its_stamp_until_the_path_or_metadata_changes() {
        let db = Database::new();
        db.execute("create schema s; use s").unwrap();
        let stamp = || {
            let snapshot = db.shared.entry_snapshot();
            let state = db.shared.read();
            snapshot.names(&state.catalog).naming()
        };
        let before = stamp();
        db.execute("set threads = 2").unwrap();
        assert_eq!(before, stamp());
        db.execute("reset schema").unwrap();
        let reset = stamp();
        assert_eq!(before.metadata, reset.metadata);
        assert_ne!(before.path, reset.path);
        db.execute("create table t(i int)").unwrap();
        assert_ne!(reset.metadata, stamp().metadata);
    }

    #[test]
    fn bound_resources_and_storage_options_stay_with_the_statement() {
        let db = Database::new();
        db.execute("set threads=3; set lock_timeout='2s'").unwrap();
        let before = db.shared.statement();
        db.execute("set threads=1; set lock_timeout='1s'").unwrap();
        assert_eq!(before.budget().pool.threads(), 3);
        assert_eq!(before.config_snapshot().lock_timeout().as_secs(), 2);
        assert_eq!(db.shared.statement().budget().pool.threads(), 1);
        assert_eq!(db.shared.statement().config_snapshot().lock_timeout().as_secs(), 1);
    }
}
