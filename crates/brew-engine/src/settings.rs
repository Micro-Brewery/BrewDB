//! SQL routing, immutable configuration publication and engine resource updates.
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use crate::Config;
pub(crate) use crate::runtime::COMPILED_ENGINE;
use crate::runtime::{ENGINE, Runtime};
use crate::state::DatabaseState;
use brew_catalog::{Catalog, QualifiedName};
use brew_common::config::{
    ConfigKey, ConfigSnapshot, Layer, Scope as LayerScope, SqlAccess, text_of,
};
use brew_common::memory::MemoryControl;
use brew_common::seam::{SeamId, Settings as Seams, seam_named};
use brew_common::{
    Clustering, Declared, Error, LogicalType, Parent, Result, Rule, Rules, Session, Value,
    Variable, looks_like_rule, parse_clustering, rule_names,
};
use brew_functions::config::{canonical, warn};
use brew_functions::{Kept, UNSET, kept, setting_named, unknown_setting};
use brew_logical_planner::bind::Call;
use brew_parser::ast::Scope;
use brew_pipeline::Pool;
use brew_storage::ReadMostly;
use brew_storage::config as storage;
pub(crate) use brew_storage::config::Visibility;
use brew_storage::txn::log::CommitSync;

pub(crate) use brew_common::is_clustering_setting as is_clustering;

/// Projection for hot paths. Operators never parse option names or downcast registry values.
#[derive(Debug)]
pub(crate) struct Snapshot {
    pub(crate) config: Arc<ConfigSnapshot>,
    pub(crate) open: Config,
    pub(crate) session: Session,
    pub(crate) local: bool,
    pub(crate) private_memory: bool,
    pub(crate) seams: Seams,
    pub(crate) rules: Rules,
    pub(crate) engine: String,
    pub(crate) qc: brew_exec_compiled::Options,
    pub(crate) sizes: brew_logical_planner::optimizer::link::Sizes,
    pub(crate) timeout: i64,
}

impl Snapshot {
    pub(crate) fn search(&self) -> &brew_catalog::SearchPath {
        brew_catalog::SearchPath::of(&self.session)
    }

    pub(crate) fn names<'a>(&'a self, catalog: &'a Catalog) -> brew_catalog::NameResolver<'a> {
        brew_catalog::NameResolver::new(catalog, self.search())
    }

    pub(crate) fn seams(&self) -> Seams {
        self.seams.clone()
    }
    pub(crate) fn links(&self) -> String {
        self.session.links().to_string()
    }
    pub(crate) fn checkpoint_threshold(&self) -> u64 {
        brew_common::parse_size(self.config.text("wal_autocheckpoint").expect("registered"))
            .unwrap_or(16 << 20)
    }

    fn storage<T: Copy + 'static>(&self, key: ConfigKey<T>) -> T {
        *self.config.get(key).expect("registered storage setting")
    }

    pub(crate) fn commit_sync(&self) -> CommitSync {
        self.storage(storage::COMMIT_SYNC)
    }
    pub(crate) fn lock_timeout(&self) -> Duration {
        self.storage(storage::LOCK_TIMEOUT)
    }
    pub(crate) fn log_lanes(&self) -> Option<usize> {
        self.storage(storage::LOG_LANES)
    }
    pub(crate) fn visibility(&self) -> Visibility {
        self.storage(storage::VISIBILITY)
    }
    pub(crate) fn recluster_depth(&self) -> f64 {
        self.storage(storage::RECLUSTER_DEPTH)
    }
    pub(crate) fn background_checkpoint(&self) -> bool {
        self.storage(storage::BACKGROUND_CHECKPOINT)
    }

    fn build(config: ConfigSnapshot, variables: &[Variable], local: bool) -> Result<Arc<Self>> {
        use brew_exec_compiled::config as qc;
        use brew_logical_planner::config as opt;
        let config = Arc::new(config);
        let mut session = brew_functions::config::session(&config)?;
        session.set_config(Arc::clone(&config));
        let mut rules = Rules::new();
        for rule in Rule::ALL {
            rules.set(rule, *config.get(ConfigKey::<bool>::new(rule.name()))?);
        }
        let mut seams = Seams::new();
        for &id in SeamId::ALL {
            if config.source(id.name())?.is_some() {
                seams.set(id.name(), config.text(id.name())?)?;
            }
        }
        session.set_rules(rules);
        session.set_links(config.text("graph_links")?.to_string());
        session.set_seams(seams.written());
        session.set_variables(variables.to_vec());

        let open = Config::from_snapshot(&config)?;
        Ok(Arc::new(Self {
            engine: config.get(ENGINE)?.clone(),
            private_memory: matches!(
                config.source(crate::runtime::MEMORY.0)?,
                Some(LayerScope::Session | LayerScope::Query)
            ),
            timeout: *config.get(ConfigKey::new("max_execution_time"))?,
            qc: brew_exec_compiled::Options {
                tier: *config.get(qc::TIER)?,
                switch: *config.get(qc::SWITCH)?,
                morsel: *config.get(qc::MORSEL)?,
                ablate: *config.get(qc::ABLATE)?,
                walks: rules.enabled(Rule::GraphReduction),
                ..Default::default()
            },
            sizes: brew_logical_planner::optimizer::link::Sizes {
                cache_bytes: *config.get(opt::CACHE)?,
                narrow_bytes: *config.get(opt::NARROW)?,
            },
            config,
            open,
            session,
            local,
            seams,
            rules,
        }))
    }

    pub(crate) fn overlay(&self, layer: Arc<Layer>) -> Result<Arc<Self>> {
        let vars: Vec<_> = self.session.variables().cloned().collect();
        Self::build(self.config.overlay(layer)?, &vars, true)
    }

    pub(crate) fn value(&self, name: &str) -> Result<String> {
        self.config.text(resolve(&self.config, name)?).map(str::to_string)
    }
}

fn resolve(base: &ConfigSnapshot, name: &str) -> Result<&'static str> {
    if let Some(key) = base.registry().canonical(name) {
        return Ok(key);
    }
    if let Some(seam) = seam_named(name) {
        return Ok(seam.name());
    }
    if let Some(name) = name.strip_prefix(brew_common::seam::SEAM_PREFIX) {
        return Err(Error::catalog(format!(
            "no seam called {name}, see brew_strategies() for the list"
        )));
    }
    if let Some(rule) = Rule::from_name(name) {
        return Ok(rule.name());
    }
    if looks_like_rule(name) {
        return Err(Error::catalog(format!(
            "no rule called {name}, the rules are {}",
            rule_names()
        )));
    }
    Err(Error::catalog(unknown_setting(name)))
}

/// Validate a private candidate fully before publishing any changes or invalidating caches.
pub(crate) fn write_value(
    base: &ConfigSnapshot,
    next: &mut Layer,
    name: &str,
    value: Option<&Value>,
) -> Result<()> {
    let key = resolve(base, name)?;
    if search_setting(key).is_some() {
        return Err(Error::invalid_input(format!("{key} requires a catalog")));
    }
    if let Some(entry) = setting_named(key) {
        warn(base.text("warnings_as_errors")? == "true", entry, value)?;
    }
    let Some(value) = value else {
        return next.reset(key);
    };
    next.set(key, value)?;
    if key == "warnings_as_errors"
        && brew_common::config::boolean_of(value)?
        && base.text("enable_logging")? != "1"
    {
        return Err(Error::settings(
            "Can not set 'warnings_as_errors=true'; no logger is available. To solve, run: 'SET enable_logging=true;'",
        ));
    }
    if key == "profiling_mode" && base.text("enable_profiling")? == UNSET {
        next.set("enable_profiling", &Value::Varchar("query_tree".to_string()))?;
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) struct Local {
    pub(crate) layer: Arc<Layer>,
    variables: Vec<Variable>,
    cache: Mutex<Option<(Weak<Snapshot>, Arc<Snapshot>)>>,
}

impl Local {
    pub(crate) fn new(layer: Layer) -> Self {
        Self { layer: Arc::new(layer), variables: Vec::new(), cache: Mutex::default() }
    }

    pub(crate) fn replace_layer(local: &mut Option<Box<Self>>, layer: Layer) {
        let variables = local.take().map_or_else(Vec::new, |l| l.variables);
        if !layer.is_empty() || !variables.is_empty() {
            *local = Some(Box::new(Self { variables, ..Self::new(layer) }));
        }
    }
}

/// A write replaces the layer and its derived snapshot together.
#[derive(Debug)]
struct Published {
    layer: Arc<Layer>,
    snapshot: Arc<Snapshot>,
}

#[derive(Debug)]
pub(crate) struct Settings {
    base: ConfigSnapshot,
    defaults: Config,
    current: ReadMostly<Published>,
    pub(crate) runtime: Runtime,
}

impl Settings {
    pub(crate) fn new(config: Config) -> Self {
        Runtime::build(config, Default::default(), |_| Ok(()))
            .and_then(|runtime| runtime.settings(&Default::default()))
            .expect("valid built-in configuration")
    }
    pub(crate) fn from_base(base: ConfigSnapshot, runtime: Runtime) -> Result<Self> {
        let layer = Arc::new(base.registry().layer(LayerScope::Database));
        let snapshot = Snapshot::build(base.clone(), &[], false)?;
        Ok(Self {
            base,
            defaults: snapshot.open,
            runtime,
            current: ReadMostly::new(Published { layer, snapshot }),
        })
    }

    pub(crate) fn current(&self) -> Arc<Snapshot> {
        Arc::clone(&self.current.read().snapshot)
    }
    pub(crate) fn config(&self) -> Config {
        self.current.read().snapshot.open
    }
    pub(crate) fn defaults(&self) -> Config {
        self.defaults
    }
    pub(crate) fn snapshot(&self, local: Option<&Local>) -> Arc<Snapshot> {
        let base = self.current();
        let Some(local) = local else { return base };
        let mut cache = local.cache.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((source, snapshot)) = cache.as_ref()
            && std::ptr::eq(source.as_ptr(), Arc::as_ptr(&base))
        {
            return Arc::clone(snapshot);
        }
        let config = base.config.overlay(Arc::clone(&local.layer)).expect("same session registry");
        let snapshot =
            Snapshot::build(config, &local.variables, true).expect("validated session layer");
        *cache = Some((Arc::downgrade(&base), Arc::clone(&snapshot)));
        snapshot
    }

    fn update(
        &self,
        resources: Option<(&MemoryControl, &Pool)>,
        change: impl FnOnce(&ConfigSnapshot, &mut Layer) -> Result<()>,
    ) -> Result<()> {
        let mut current = self.current.write();
        let mut layer = (*current.layer).clone();
        change(&current.snapshot.config, &mut layer)?;
        let layer = Arc::new(layer);
        let snapshot = Snapshot::build(self.base.overlay(Arc::clone(&layer))?, &[], false)?;
        if let Some((memory, pool)) = resources {
            if snapshot.open.memory_limit() != current.snapshot.open.memory_limit() {
                memory.set_limit(snapshot.open.memory_limit());
            }
            if snapshot.open.threads() != current.snapshot.open.threads() {
                pool.resize(snapshot.open.threads());
            }
        }
        *current = Published { layer, snapshot };
        Ok(())
    }

    pub(crate) fn call(&self, call: &Call) -> Result<()> {
        self.update(None, |base, layer| {
            let writes = if call.name.eq_ignore_ascii_case("disable_logging") {
                brew_functions::config::disable_logging(&call.positional, &call.named)?
            } else {
                brew_functions::config::enable_logging(
                    &call.positional,
                    &call.named,
                    base.text("logging_storage")?,
                )?
            };
            for (key, value) in writes {
                layer.set(key, &Value::Varchar(value))?;
            }
            Ok(())
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the connection layer and live resources of one SET"
    )]
    pub(crate) fn apply_from(
        &self,
        local: &mut Option<Box<Local>>,
        memory: &MemoryControl,
        pool: &Pool,
        state: &mut DatabaseState,
        name: &str,
        scope: Scope,
        value: Option<&Value>,
    ) -> Result<()> {
        if !connection_scope(&self.base, name, scope, value.is_some())? {
            if is_clustering(name) {
                let base = self.snapshot(local.as_deref());
                return declare(state, base.search(), &value.map_or_else(String::new, text_of));
            }
            return self
                .update(Some((memory, pool)), |base, next| write_value(base, next, name, value));
        }
        let base = self.snapshot(local.as_deref());
        let mut next = local.as_ref().map_or_else(
            || self.base.registry().layer(LayerScope::Session),
            |l| (*l.layer).clone(),
        );
        if let Some(one) = search_setting(name) {
            write_search(base.names(&state.catalog), &mut next, one, value)?;
        } else {
            write_value(&base.config, &mut next, name, value)?;
        }
        Local::replace_layer(local, next);
        Ok(())
    }

    #[cfg(test)]
    fn apply(
        &self,
        memory: &MemoryControl,
        pool: &Pool,
        state: &mut DatabaseState,
        name: &str,
        scope: Scope,
        value: Option<&Value>,
    ) -> Result<()> {
        self.apply_from(&mut None, memory, pool, state, name, scope, value)
    }

    /// SQL variables have dynamic names and types. They follow the connection's snapshot
    /// without creating registry keys or publishing their values to sibling connections.
    pub(crate) fn set_variable(
        &self,
        local: &mut Option<Box<Local>>,
        name: &str,
        value: Option<(Value, LogicalType)>,
    ) {
        let current = local.get_or_insert_with(|| {
            Box::new(Local::new(self.base.registry().layer(LayerScope::Session)))
        });
        let held = &mut current.variables;
        let at = held.iter().position(|variable| variable.name.eq_ignore_ascii_case(name));
        match (at, value) {
            (Some(at), Some((value, ty))) => {
                held[at].value = value;
                held[at].ty = ty;
            }
            (None, Some((value, ty))) => {
                held.push(Variable { name: name.to_string(), value, ty });
            }
            (Some(at), None) => {
                held.remove(at);
            }
            (None, None) => {}
        }
        if held.is_empty() && current.layer.is_empty() {
            *local = None;
        } else {
            current.cache = Mutex::default();
        }
    }
}
fn connection_scope(
    base: &ConfigSnapshot,
    name: &str,
    scope: Scope,
    setting: bool,
) -> Result<bool> {
    let word = if setting { "SET" } else { "RESET" };
    let verb = if setting { "set" } else { "reset" };
    let access = if is_clustering(name) {
        SqlAccess::DatabaseOnly
    } else {
        base.registry().sql_access(resolve(base, name)?)?
    };
    if access == SqlAccess::Startup {
        return Err(Error::invalid_input(format!(
            "{name} can only be set before opening a database"
        )));
    }
    match scope {
        Scope::Local if matches!(access, SqlAccess::Local | SqlAccess::SessionOnly) => Ok(true),
        Scope::Local => Err(Error::not_implemented(format!("{word} LOCAL is not implemented."))),
        Scope::Session if access == SqlAccess::DatabaseOnly => {
            if let Kept::Global(spelled) = kept(canonical(name)) {
                return Err(Error::invalid_input(format!(
                    "Setting \"{spelled}\" cannot be set as a session variable - it can only be set globally"
                )));
            }
            Err(Error::catalog(format!("option \"{name}\" cannot be {verb} locally")))
        }
        Scope::Global if access == SqlAccess::SessionOnly => {
            Err(Error::invalid_input(format!("{name} can only be set on a session")))
        }
        Scope::Session => Ok(true),
        Scope::Variable => Err(Error::internal("variable passed to configuration")),
        Scope::Global => Ok(false),
        Scope::Unwritten => {
            Ok(matches!(access, SqlAccess::Session | SqlAccess::Local | SqlAccess::SessionOnly))
        }
    }
}

/// Resolve the two settings together, borrowing the path that precedes this write.
pub(crate) fn write_search(
    names: brew_catalog::NameResolver<'_>,
    layer: &mut Layer,
    one: bool,
    value: Option<&Value>,
) -> Result<()> {
    if let Some(v) = value {
        store_search(&names.validate_path(&text_of(v), one)?, layer)
    } else {
        layer.reset("schema")?;
        layer.reset("search_path")
    }
}

pub(crate) fn store_search(entries: &[brew_catalog::SearchEntry], layer: &mut Layer) -> Result<()> {
    let schema = entries.first().map_or(brew_catalog::DEFAULT_SCHEMA, |e| e.schema.as_str());
    layer.set("schema", &Value::Varchar(schema.to_owned()))?;
    layer.set("search_path", &Value::Varchar(brew_catalog::SearchPath::text(entries)))
}

/// For `schema` and `search_path`, whether the setting takes one schema rather than a list, and
/// `None` for any other name.
pub(crate) fn search_setting(name: &str) -> Option<bool> {
    if name.eq_ignore_ascii_case("schema") {
        Some(true)
    } else if name.eq_ignore_ascii_case("search_path") {
        Some(false)
    } else {
        None
    }
}

/// Moves the catalog to exactly the declarations `written` names, and no others.
///
/// A write of the whole set rather than of one table, which is what makes it a setting rather than
/// a statement. `SET cluster_by = ''` and `RESET cluster_by` therefore take every declaration off
/// every table, which is what they look like they mean and is the only reading that leaves the
/// setting able to be read back as what it is.
///
/// Everything is resolved before anything is written. A setting naming three tables where the third
/// column name is a typo has to leave the catalog as it found it, because a partly applied
/// declaration is a layout nobody asked for and nothing left behind would say so.
fn declare(
    state: &mut DatabaseState,
    path: &brew_catalog::SearchPath,
    written: &str,
) -> Result<()> {
    let asked = parse_clustering(written)?;
    let mut wanted = Vec::with_capacity(asked.len());
    for declared in &asked {
        wanted.push(resolved(&brew_catalog::NameResolver::new(&state.catalog, path), declared)?);
    }
    let cleared = state
        .catalog
        .tables()
        .filter(|table| table.clustering().is_some())
        .map(|table| table.name().clone())
        .collect::<Vec<_>>();
    for name in cleared {
        state.set_clustering(&name, None)?;
    }
    for (name, clustering) in wanted {
        state.set_clustering(&name, Some(clustering))?;
    }
    Ok(())
}

/// One written declaration as the table it names and the clustering over that table's columns.
fn resolved(
    catalog: &brew_catalog::NameResolver<'_>,
    declared: &Declared,
) -> Result<(QualifiedName, Clustering)> {
    let name = catalog.resolve(&parts(declared.table()))?;
    let fields = catalog.table(&name)?.columns();
    let mut columns = Vec::with_capacity(declared.columns().len());
    for column in declared.columns() {
        let at = fields.iter().position(|field| field.name.eq_ignore_ascii_case(column));
        let at = at.ok_or_else(|| {
            Error::catalog(format!(
                "Table \"{}\" does not have a column named \"{column}\"",
                declared.table()
            ))
        })?;
        columns.push(u32::try_from(at).map_err(|_| Error::internal("a column past four billion"))?);
    }
    // A width the text named is taken as written and checked against the column's type, and a text
    // that named none leaves the width to the leading column, which is the whole of the difference
    // between the two constructors.
    let clustering = match (declared.parent(), declared.width()) {
        (Some(parent), _) => through(catalog, &name, columns, parent)?,
        (None, Some(width)) => Clustering::new(columns, width, fields)?,
        (None, None) => Clustering::over(columns, fields)?,
    };
    Ok((name, clustering))
}

/// A child ordered through its parent, with the parent's table and column names checked and
/// written the way the catalog spells them, so the checkpoint finds them without a second resolve.
///
/// The two sides have to have the same types, which is what lets the checkpoint match a child's
/// value to a parent's by equality alone, the way a foreign key does.
fn through(
    catalog: &brew_catalog::NameResolver<'_>,
    child: &QualifiedName,
    columns: Vec<u32>,
    parent: &Parent,
) -> Result<Clustering> {
    let name = catalog.resolve(&parts(parent.table()))?;
    if name == *child {
        return Err(Error::invalid_input(format!(
            "invalid brew clustering: \"{}\" cannot be ordered through itself",
            child.table
        )));
    }
    let own = catalog.table(child)?.columns();
    let theirs = catalog.table(&name)?.columns();
    let mut named = Vec::with_capacity(parent.columns().len());
    for (column, &at) in parent.columns().iter().zip(&columns) {
        let field = theirs.iter().find(|field| field.name.eq_ignore_ascii_case(column));
        let field = field.ok_or_else(|| {
            Error::catalog(format!(
                "Table \"{}\" does not have a column named \"{column}\"",
                parent.table()
            ))
        })?;
        let mine = &own[at as usize];
        if mine.ty != field.ty {
            return Err(Error::invalid_input(format!(
                "invalid brew clustering: \"{}\" is {} and \"{}\" is {}, and a row is matched \
                 to its parent by equal values",
                mine.name, mine.ty, field.name, field.ty
            )));
        }
        named.push(field.name.clone());
    }
    Clustering::through(columns, name.table.clone(), named, own)
}

/// A written table name cut at its dots, so a schema in front of it reaches the right table.
fn parts(table: &str) -> Vec<&str> {
    table.split('.').map(str::trim).collect()
}

#[cfg(test)]
mod tests {
    use super::{DatabaseState, Local, Settings};
    use crate::config::Config;
    use crate::runtime::{bytes_of, zone_in};
    use brew_common::{Value, memory::MemoryControl};
    use brew_parser::ast::Scope;
    use brew_pipeline::Pool;

    /// A settings object over a database opened with no limit at all.
    ///
    /// `Config::new()` has one now, eighty percent of the machine, so a test about what `RESET`
    /// goes back to has to say which "back" it means. Here it is no limit, because that is the
    /// state where a wrong reset is visible rather than being a different large number.
    fn settings() -> (Settings, MemoryControl) {
        (Settings::new(Config::new().with_no_memory_limit()), MemoryControl::new(None, None))
    }

    #[test]
    fn a_size_is_the_number_times_the_unit_and_the_unit_is_required() {
        assert_eq!(bytes_of("1GB").expect("a size"), Some(1_000_000_000));
        assert_eq!(bytes_of("1GiB").expect("a size"), Some(1 << 30));
        assert_eq!(bytes_of("1.5gb").expect("a lower case size"), Some(1_500_000_000));
        assert_eq!(bytes_of("100 MB").expect("a spaced size"), Some(100_000_000));
        assert_eq!(bytes_of("-1").expect("the way to say no limit"), None);
        let error = bytes_of("0").expect_err("a number with no unit");
        assert!(error.message().starts_with("Unknown unit for memory: ''"), "{}", error.message());
        let error = bytes_of("abc").expect_err("not a number at all");
        assert_eq!(error.message(), "Memory must have a number (e.g. 1GB)");
    }

    /// The session handed out is the one built last until something is set, and then it is not.
    #[test]
    fn a_session_built_before_a_set_is_not_handed_out_after_it() {
        let (settings, memory) = settings();
        let set = |name: &str, value: &str| {
            let value = Value::Varchar(value.into());
            settings
                .apply(
                    &memory,
                    &Pool::default(),
                    &mut DatabaseState::new(),
                    name,
                    Scope::Unwritten,
                    Some(&value),
                )
                .expect("a value the setting takes");
        };
        let before = settings.current().session.clone();
        assert_eq!(settings.current().session.clone(), before);
        set("threads", "3");
        assert_eq!(settings.current().session.clone().get("threads"), Some("3"));
        assert_eq!(settings.current().session.clone().get("threads"), Some("3"));
        set("default_order", "DESC");
        assert!(settings.current().session.clone().semantics().default_descending());
        assert_eq!(settings.current().session.clone().get("enable_optimizer"), Some("true"));
        let (key, value) =
            brew_functions::config::toggle(false, "disable_optimizer").unwrap().unwrap();
        set(key, value);
        assert_eq!(settings.current().session.clone().get("enable_optimizer"), Some("false"));
    }

    #[test]
    fn setting_the_memory_limit_moves_the_budget_every_query_is_held_to() {
        let (settings, memory) = settings();
        assert_eq!(memory.limit(), None);
        let value = Value::Varchar("1GiB".into());
        settings
            .apply(
                &memory,
                &Pool::default(),
                &mut DatabaseState::new(),
                "memory_limit",
                Scope::Unwritten,
                Some(&value),
            )
            .expect("a size");
        assert_eq!(memory.limit(), Some(1 << 30));
        assert_eq!(settings.current().value("memory_limit").expect("a setting"), "1.0 GiB");
        settings
            .apply(
                &memory,
                &Pool::default(),
                &mut DatabaseState::new(),
                "memory_limit",
                Scope::Unwritten,
                None,
            )
            .expect("a reset");
        assert_eq!(memory.limit(), None, "reset goes back to what the database was opened with");
    }

    #[test]
    fn a_pass_that_is_not_a_pass_is_refused_by_the_statement_that_named_it() {
        let (settings, memory) = settings();
        let value = Value::Varchar("bogus".into());
        let error = settings
            .apply(
                &memory,
                &Pool::default(),
                &mut DatabaseState::new(),
                "disabled_optimizers",
                Scope::Unwritten,
                Some(&value),
            )
            .expect_err("not a pass");
        assert_eq!(error.code().duckdb_name(), "Parser Error");
        assert_eq!(
            settings.current().config.text("disabled_optimizers").unwrap(),
            "",
            "a refused set changed nothing"
        );
    }

    #[test]
    fn a_name_that_is_not_a_setting_says_so_and_offers_the_nearest_ones() {
        let (settings, memory) = settings();
        let error = settings
            .apply(
                &memory,
                &Pool::default(),
                &mut DatabaseState::new(),
                "bogus",
                Scope::Unwritten,
                None,
            )
            .expect_err("not a setting");
        assert_eq!(error.code().duckdb_name(), "Catalog Error");
        assert_eq!(error.message(), "unrecognized configuration parameter \"bogus\"");
        let error = settings
            .apply(
                &memory,
                &Pool::default(),
                &mut DatabaseState::new(),
                "memory_limitt",
                Scope::Unwritten,
                None,
            )
            .expect_err("not a setting");
        assert!(error.message().contains("\"memory_limit\""), "{}", error.message());
    }

    #[test]
    fn the_two_scopes_this_database_does_not_have_are_two_different_sentences() {
        let (settings, memory) = settings();
        let value = Value::BigInt(2);
        let error = settings
            .apply(
                &memory,
                &Pool::default(),
                &mut DatabaseState::new(),
                "threads",
                Scope::Local,
                Some(&value),
            )
            .expect_err("no local scope");
        assert_eq!(error.message(), "SET LOCAL is not implemented.");
        let error = settings
            .apply(
                &memory,
                &Pool::default(),
                &mut DatabaseState::new(),
                "threads",
                Scope::Session,
                Some(&value),
            )
            .expect_err("no session copy");
        assert_eq!(error.message(), "option \"threads\" cannot be set locally");
        // The word changes with the statement, because a writer who wrote `RESET` should not read a
        // sentence about `SET`.
        let error = settings
            .apply(
                &memory,
                &Pool::default(),
                &mut DatabaseState::new(),
                "threads",
                Scope::Local,
                None,
            )
            .expect_err("no local scope");
        assert_eq!(error.message(), "RESET LOCAL is not implemented.");
        let error = settings
            .apply(
                &memory,
                &Pool::default(),
                &mut DatabaseState::new(),
                "threads",
                Scope::Session,
                None,
            )
            .expect_err("no session copy");
        assert_eq!(error.message(), "option \"threads\" cannot be reset locally");
    }

    /// A knob is taken, kept and handed back, and nothing under it runs differently for it. The
    /// point of taking it at all is that a script that sets one in its preamble gets to keep going.
    #[test]
    fn a_setting_the_engine_does_not_read_is_taken_and_read_back() {
        let (settings, memory) = settings();
        let pool = Pool::default();
        assert_eq!(
            settings.current().value("enable_http_metadata_cache").expect("a setting"),
            "false"
        );
        settings
            .apply(
                &memory,
                &pool,
                &mut DatabaseState::new(),
                "enable_http_metadata_cache",
                Scope::Global,
                Some(&Value::Boolean(true)),
            )
            .expect("a knob takes a value");
        assert_eq!(
            settings.current().value("enable_http_metadata_cache").expect("a setting"),
            "true"
        );
        // A `RESET` puts back the default, which here is forgetting rather than writing.
        settings
            .apply(
                &memory,
                &pool,
                &mut DatabaseState::new(),
                "enable_http_metadata_cache",
                Scope::Global,
                None,
            )
            .expect("a knob resets");
        assert_eq!(
            settings.current().value("enable_http_metadata_cache").expect("a setting"),
            "false"
        );
        // The type is checked even though nothing reads the value, so the mistake lands on the
        // statement that made it.
        let text = Value::Varchar("blue".to_string());
        let error = settings
            .apply(
                &memory,
                &pool,
                &mut DatabaseState::new(),
                "enable_http_metadata_cache",
                Scope::Global,
                Some(&text),
            )
            .expect_err("not a boolean");
        assert_eq!(
            error.message(),
            "Failed to cast value: Could not convert string 'blue' to BOOL"
        );
        let error = settings
            .apply(
                &memory,
                &pool,
                &mut DatabaseState::new(),
                "partitioned_write_max_open_files",
                Scope::Global,
                Some(&text),
            )
            .expect_err("not a number");
        assert_eq!(
            error.message(),
            "Failed to cast value: Could not convert string 'blue' to UINT64"
        );
    }

    /// The other half of the rule. A setting that would change an answer is taken at the value brew
    /// already behaves as and refused at every other, because taking it and doing nothing about it
    /// would turn one clear error into a wrong answer a statement later.
    #[test]
    fn a_setting_that_would_change_an_answer_is_taken_only_at_its_default() {
        let (settings, memory) = settings();
        let pool = Pool::default();
        settings
            .apply(
                &memory,
                &pool,
                &mut DatabaseState::new(),
                "binary_as_string",
                Scope::Global,
                Some(&Value::Boolean(false)),
            )
            .expect("the value it already behaves as");
        let error = settings
            .apply(
                &memory,
                &pool,
                &mut DatabaseState::new(),
                "binary_as_string",
                Scope::Global,
                Some(&Value::Boolean(true)),
            )
            .expect_err("brew cannot read a BLOB as a string");
        assert_eq!(error.code().duckdb_name(), "Not implemented Error");
        assert!(error.message().contains("brew behaves as if"), "{error}");
        // A reset is always fine, since it is asking for what it already is.
        settings
            .apply(
                &memory,
                &pool,
                &mut DatabaseState::new(),
                "binary_as_string",
                Scope::Global,
                None,
            )
            .expect("a reset asks for the default");
    }

    /// All compatible spellings route through the same session and database layers.
    #[test]
    fn a_setting_the_pin_keeps_per_connection_takes_all_three_scopes() {
        let (settings, memory) = settings();
        let pool = Pool::default();
        let mut local = None;
        let name = "profiling_renderer_settings";
        for (scope, value) in [
            (Scope::Global, "global"),
            (Scope::Session, "session"),
            (Scope::Local, "local"),
            (Scope::Unwritten, "json"),
        ] {
            settings
                .apply_from(
                    &mut local,
                    &memory,
                    &pool,
                    &mut DatabaseState::new(),
                    name,
                    scope,
                    Some(&Value::Varchar(value.to_string())),
                )
                .expect("a local setting takes every scope");
            assert_eq!(settings.snapshot(local.as_deref()).value(name).unwrap(), value);
            assert_eq!(settings.current().value(name).unwrap(), "global");
        }
    }

    /// `SET SESSION` writes the connection's own value and a bare `SET` writes the database's,
    /// except for a setting the pin keeps per connection, where a bare `SET` is the connection's.
    #[test]
    fn a_connection_lays_its_own_values_over_the_database() {
        let (settings, memory) = settings();
        let pool = Pool::default();
        let mut local = None;
        let set =
            |local: &mut Option<Box<Local>>, name: &str, scope: Scope, value: Option<&str>| {
                let value = value.map(|text| Value::Varchar(text.to_string()));
                settings.apply_from(
                    local,
                    &memory,
                    &pool,
                    &mut DatabaseState::new(),
                    name,
                    scope,
                    value.as_ref(),
                )
            };
        set(&mut local, "default_order", Scope::Session, Some("DESC")).expect("a session value");
        set(&mut local, "integer_division", Scope::Unwritten, Some("true")).expect("a bare set");
        set(&mut local, "default_null_order", Scope::Unwritten, Some("NULLS FIRST")).expect("set");
        let ours = settings.snapshot(local.as_deref());
        let theirs = settings.snapshot(None);
        assert!(ours.session.semantics().default_descending());
        assert!(!theirs.session.semantics().default_descending());
        assert_eq!(ours.session.get("integer_division"), Some("true"));
        assert_eq!(theirs.session.get("integer_division"), Some("false"));
        assert_eq!(ours.session.get("default_null_order"), Some("NULLS_FIRST"));
        assert_eq!(theirs.session.get("default_null_order"), Some("NULLS_FIRST"));
        assert!(
            ours.session.is_local("default_order") && ours.session.is_local("integer_division")
        );
        assert!(
            !ours.session.is_local("default_null_order")
                && !theirs.session.is_local("default_order")
        );
        // A `SET GLOBAL` does not move a value the connection set for itself, and a reset does.
        set(&mut local, "integer_division", Scope::Global, Some("false")).expect("a global set");
        assert_eq!(
            settings.snapshot(local.as_deref()).session.get("integer_division"),
            Some("true")
        );
        set(&mut local, "integer_division", Scope::Unwritten, None).expect("a bare reset");
        assert_eq!(
            settings.snapshot(local.as_deref()).session.get("integer_division"),
            Some("false")
        );
        let older = set(&mut local, "threads", Scope::Session, Some("2")).expect_err("older");
        assert_eq!(older.message(), "option \"threads\" cannot be set locally");
        let global =
            set(&mut local, "pin_threads", Scope::Session, Some("auto")).expect_err("only");
        assert_eq!(
            global.message(),
            "Setting \"pin_threads\" cannot be set as a session variable - it can only be set \
             globally"
        );
    }

    /// Seven settings have two spellings, and both spellings are one setting however they are mixed.
    #[test]
    fn either_spelling_of_an_alias_pair_writes_what_the_other_one_reads() {
        let (settings, memory) = settings();
        let pool = Pool::default();
        let pairs = [
            ("checkpoint_threshold", "wal_autocheckpoint", "32.0 MiB"),
            ("max_streaming_buffer_size", "streaming_buffer_size", "1.0 MiB"),
            ("profiling_output", "profile_output", "somewhere"),
            ("username", "user", "someone"),
        ];
        for (written, other, value) in pairs {
            let held = Value::Varchar(value.to_string());
            settings
                .apply(
                    &memory,
                    &pool,
                    &mut DatabaseState::new(),
                    written,
                    Scope::Global,
                    Some(&held),
                )
                .expect("a setting");
            assert_eq!(settings.current().value(other).expect("a setting"), value, "{written}");
            settings
                .apply(&memory, &pool, &mut DatabaseState::new(), other, Scope::Global, None)
                .expect("a setting");
            assert_eq!(
                settings.current().value(written).expect("a setting"),
                settings.current().value(other).expect("a setting"),
                "{written}"
            );
        }
    }

    #[test]
    fn a_thread_count_is_a_whole_number_of_at_least_one() {
        let (settings, memory) = settings();
        let pool = Pool::new(1);
        settings
            .apply(
                &memory,
                &pool,
                &mut DatabaseState::new(),
                "threads",
                Scope::Global,
                Some(&Value::BigInt(4)),
            )
            .expect("four threads");
        assert_eq!(settings.current().value("threads").expect("a setting"), "4");
        assert_eq!(pool.threads(), 4, "the setting reached the thing that hands out threads");
        let error = settings
            .apply(
                &memory,
                &Pool::default(),
                &mut DatabaseState::new(),
                "threads",
                Scope::Global,
                Some(&Value::BigInt(0)),
            )
            .expect_err("no threads at all");
        assert_eq!(error.message(), "Must have at least 1 thread!");
        let text = Value::Varchar("abc".into());
        let error = settings
            .apply(
                &memory,
                &Pool::default(),
                &mut DatabaseState::new(),
                "threads",
                Scope::Global,
                Some(&text),
            )
            .expect_err("not a number");
        assert_eq!(
            error.message(),
            "Failed to cast value: Could not convert string 'abc' to INT64"
        );
    }

    #[test]
    fn tz_names_the_zone_only_when_it_is_spelled_exactly() {
        assert_eq!(zone_in("UTC").as_deref(), Some("UTC"));
        assert_eq!(zone_in(":UTC").as_deref(), Some("UTC"));
        assert_eq!(zone_in("Asia/Tokyo").as_deref(), Some("Asia/Tokyo"));
        assert_eq!(zone_in("EST5EDT").as_deref(), Some("EST5EDT"));
        assert_eq!(zone_in("utc"), None);
        assert_eq!(zone_in(""), None);
        assert_eq!(zone_in("Nonsense/Zone"), None);
    }
}
