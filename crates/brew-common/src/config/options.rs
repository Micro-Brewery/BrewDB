//! Transactional [`ConfigOptions`], atomic [`ConfigStore`], 4-layer runtime snapshots
//! ([`SessionConfigOverrides`], [`QueryConfig`]), and table-level [`TableConfigOverrides`].

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, RwLock};

use crate::config::model::{
    ConfigEntry, ConfigExtension, ConfigSource, Extensions, env_var_to_dotted_key, valid_segment,
};
use crate::error::BrewError;

/// Top-level cross-extension validator invoked atomically after all per-extension `validate()`
/// hooks succeed (enforces cross-field invariants such as V1–V8).
pub type CrossValidatorFn = Arc<dyn Fn(&ConfigOptions) -> Result<(), BrewError> + Send + Sync>;

/// Modular dotted configuration container with 6-level source precedence tracking
/// (`Default < ConfigFile < Env < DynamicSystem < Cli < Session`) and transactional validation.
#[derive(Clone, Default)]
pub struct ConfigOptions {
    extensions: Extensions,
    /// Per-key values recorded at each explicit source layer (`ConfigSource > Default`).
    source_layers: BTreeMap<String, BTreeMap<ConfigSource, String>>,
    validators: Vec<CrossValidatorFn>,
}

impl fmt::Debug for ConfigOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConfigOptions")
            .field("extensions", &self.extensions)
            .field("overridden_keys", &self.source_layers.len())
            .field("cross_validators", &self.validators.len())
            .finish()
    }
}

impl ConfigOptions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a subsystem configuration namespace (`ConfigExtension`) and validates it.
    pub fn register_extension<T: ConfigExtension + Clone + 'static>(
        &mut self,
        ext: T,
    ) -> Result<(), BrewError> {
        ext.validate()?;
        self.extensions.insert(ext)
    }

    /// Registers a cross-extension invariant validator (e.g., V1–V8).
    pub fn add_cross_validator<F>(&mut self, validator: F)
    where
        F: Fn(&ConfigOptions) -> Result<(), BrewError> + Send + Sync + 'static,
    {
        self.validators.push(Arc::new(validator));
    }

    /// O(1) lock-free typed lookup of a registered subsystem extension.
    #[inline]
    pub fn extension<T: ConfigExtension + 'static>(&self) -> Option<&T> {
        self.extensions.get::<T>()
    }

    /// Mutable typed lookup of a registered subsystem extension (intended for boot setup/tests).
    #[inline]
    pub fn extension_mut<T: ConfigExtension + 'static>(&mut self) -> Option<&mut T> {
        self.extensions.get_mut::<T>()
    }

    /// Runs every registered `ConfigExtension::validate()` followed by every `CrossValidator`.
    pub fn validate(&self) -> Result<(), BrewError> {
        for ext in self.extensions.iter_by_prefix() {
            ext.validate_dyn()?;
        }
        for validator in &self.validators {
            validator(self)?;
        }
        Ok(())
    }

    /// Atomically applies a batch of `(dotted_key, value)` updates originating from `source`.
    ///
    /// Executes the full transactional pipeline:
    /// `clone -> mutability check -> record source layer -> resolve highest-precedence value
    /// -> ceiling_key check -> all Extension::validate() -> all CrossValidators -> publish`.
    /// On any error, `self` remains completely unmodified (zero side effects).
    pub fn apply_from_source(
        &mut self,
        source: ConfigSource,
        updates: &[(&str, &str)],
    ) -> Result<(), BrewError> {
        if updates.is_empty() {
            return Ok(());
        }

        let mut candidate = self.clone();
        let mut touched_keys = Vec::with_capacity(updates.len());

        for &(raw_key, value) in updates {
            let key = raw_key.trim();
            let entry = candidate.raw_entry(key)?;

            // Enforce runtime mutability boundaries for DynamicSystem and Session updates.
            match source {
                ConfigSource::DynamicSystem if !entry.mutability.allows_alter_system() => {
                    return Err(BrewError::invalid_input(format!(
                        "configuration key `{key}` (mutability `{}`) cannot be modified via ALTER SYSTEM",
                        entry.mutability
                    )));
                }
                ConfigSource::Session if !entry.mutability.allows_session_set() => {
                    return Err(BrewError::invalid_input(format!(
                        "configuration key `{key}` (mutability `{}`) cannot be modified via SET SESSION",
                        entry.mutability
                    )));
                }
                _ => {}
            }

            // Record value in its source layer (or validate immediately even if shadowed by a higher layer).
            if source == ConfigSource::Default {
                candidate.set_field_raw(key, value)?;
            } else {
                // Validate parseability even if a higher-precedence layer currently shadows this source.
                let mut probe = candidate.extensions.clone();
                set_field_on_extensions(&mut probe, key, value)?;

                candidate
                    .source_layers
                    .entry(key.to_owned())
                    .or_default()
                    .insert(source, value.to_owned());
                candidate.recompute_effective_key(key)?;
            }
            touched_keys.push((key.to_owned(), source));
        }

        // Verify ceiling bounds for any touched session-overridable or ceiling-referenced keys.
        candidate.validate_all_ceilings()?;
        candidate.validate()?;

        *self = candidate;
        Ok(())
    }

    /// Convenience helper applying a single key at [`ConfigSource::Cli`] precedence.
    pub fn set(&mut self, key: &str, value: &str) -> Result<(), BrewError> {
        self.apply_from_source(ConfigSource::Cli, &[(key, value)])
    }

    /// Maps `BREWDB_<PREFIX>__<FIELD>` environment variables and applies them transactionally
    /// at [`ConfigSource::Env`] precedence (ignoring non-`BREWDB_` variables).
    pub fn apply_env_vars<I, K, V>(&mut self, vars: I) -> Result<(), BrewError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: AsRef<str>,
    {
        let mut owned: Vec<(String, String)> = Vec::new();
        for (k, v) in vars {
            if let Some(dotted) = env_var_to_dotted_key(k.as_ref()) {
                owned.push((dotted, v.as_ref().to_owned()));
            }
        }
        let borrowed: Vec<(&str, &str)> = owned
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        self.apply_from_source(ConfigSource::Env, &borrowed)
    }

    /// Atomically removes the override for `key` at `source` (`RESET <k>` for `Session`,
    /// `ALTER SYSTEM RESET <k>` for `DynamicSystem`), falling back to the highest remaining
    /// lower-precedence source or the compiled default.
    pub fn reset_source_key(&mut self, source: ConfigSource, key: &str) -> Result<(), BrewError> {
        let key = key.trim();
        let entry = self.raw_entry(key)?;
        match source {
            ConfigSource::DynamicSystem if !entry.mutability.allows_alter_system() => {
                return Err(BrewError::invalid_input(format!(
                    "configuration key `{key}` (mutability `{}`) cannot be reset via ALTER SYSTEM RESET",
                    entry.mutability
                )));
            }
            ConfigSource::Session if !entry.mutability.allows_session_set() => {
                return Err(BrewError::invalid_input(format!(
                    "configuration key `{key}` (mutability `{}`) cannot be reset via RESET",
                    entry.mutability
                )));
            }
            _ => {}
        }

        let mut candidate = self.clone();
        if let Some(layers) = candidate.source_layers.get_mut(key) {
            layers.remove(&source);
            if layers.is_empty() {
                candidate.source_layers.remove(key);
            }
        }
        candidate.recompute_effective_key(key)?;
        candidate.validate_all_ceilings()?;
        candidate.validate()?;
        *self = candidate;
        Ok(())
    }

    /// Atomically removes all overrides at `source` (`RESET ALL` / `ALTER SYSTEM RESET ALL`).
    pub fn reset_source_all(&mut self, source: ConfigSource) -> Result<(), BrewError> {
        let mut candidate = self.clone();
        let affected_keys: Vec<String> = candidate
            .source_layers
            .iter()
            .filter_map(|(k, layers)| layers.contains_key(&source).then_some(k.clone()))
            .collect();
        for key in &affected_keys {
            if let Some(layers) = candidate.source_layers.get_mut(key) {
                layers.remove(&source);
                if layers.is_empty() {
                    candidate.source_layers.remove(key);
                }
            }
            candidate.recompute_effective_key(key)?;
        }
        candidate.validate_all_ceilings()?;
        candidate.validate()?;
        *self = candidate;
        Ok(())
    }

    /// Returns the redacted [`ConfigEntry`] for `key` (suitable for `SHOW <key>`).
    pub fn entry(&self, key: &str) -> Result<ConfigEntry, BrewError> {
        self.raw_entry(key.trim()).map(ConfigEntry::redacted)
    }

    /// Returns all registered [`ConfigEntry`] items sorted by dotted key, with sensitive values redacted
    /// (suitable for `SHOW ALL`, `system.settings`, and `pg_catalog.pg_settings`).
    pub fn entries(&self) -> Vec<ConfigEntry> {
        let mut out = Vec::new();
        for ext in self.extensions.iter_by_prefix() {
            out.extend(ext.entries_dyn().into_iter().map(ConfigEntry::redacted));
        }
        out.sort_by(|a, b| a.key.cmp(&b.key));
        out
    }

    /// Returns the highest-precedence [`ConfigSource`] currently supplying `key`.
    pub fn effective_source(&self, key: &str) -> ConfigSource {
        self.source_layers
            .get(key.trim())
            .and_then(|layers| layers.keys().next_back().copied())
            .unwrap_or(ConfigSource::Default)
    }

    /// Returns `true` if `key` has any non-default override active.
    pub fn is_overridden(&self, key: &str) -> bool {
        self.effective_source(key) != ConfigSource::Default
    }

    /// Exports all currently recorded overrides for a specific source (e.g. persisting
    /// `ConfigSource::DynamicSystem` into `catalog/` Head Log).
    pub fn export_source_overrides(&self, source: ConfigSource) -> BTreeMap<String, String> {
        self.source_layers
            .iter()
            .filter_map(|(k, layers)| layers.get(&source).map(|v| (k.clone(), v.clone())))
            .collect()
    }

    pub(crate) fn raw_entry(&self, key: &str) -> Result<ConfigEntry, BrewError> {
        let (prefix, _field) = split_dotted_key(key)?;
        let ext = self.extensions.get_by_prefix(prefix).ok_or_else(|| {
            BrewError::not_found(format!(
                "unknown configuration namespace `{prefix}` in `{key}`"
            ))
        })?;
        ext.entries_dyn()
            .into_iter()
            .find(|e| e.key == key)
            .ok_or_else(|| BrewError::not_found(format!("unknown configuration key `{key}`")))
    }

    pub(crate) fn field_numeric_u128(&self, key: &str) -> Option<u128> {
        let (prefix, field) = split_dotted_key(key).ok()?;
        self.extensions
            .get_by_prefix(prefix)
            .and_then(|ext| ext.field_numeric_u128_dyn(field))
    }

    fn set_field_raw(&mut self, key: &str, value: &str) -> Result<(), BrewError> {
        set_field_on_extensions(&mut self.extensions, key, value)
    }

    fn reset_field_raw(&mut self, key: &str) -> Result<(), BrewError> {
        let (prefix, field) = split_dotted_key(key)?;
        let ext = self.extensions.get_by_prefix_mut(prefix).ok_or_else(|| {
            BrewError::not_found(format!(
                "unknown configuration namespace `{prefix}` in `{key}`"
            ))
        })?;
        ext.reset_dyn(field)
    }

    fn recompute_effective_key(&mut self, key: &str) -> Result<(), BrewError> {
        let winning = self
            .source_layers
            .get(key)
            .and_then(|layers| layers.iter().next_back().map(|(_, v)| v.clone()));
        match winning {
            Some(val) => self.set_field_raw(key, &val),
            None => self.reset_field_raw(key),
        }
    }

    fn validate_all_ceilings(&self) -> Result<(), BrewError> {
        for ext in self.extensions.iter_by_prefix() {
            for entry in ext.entries_dyn() {
                if let Some(ceiling_key) = entry.ceiling_key
                    && self.effective_source(&entry.key) == ConfigSource::Session
                    && let (Some(val), Some(ceiling)) = (
                        self.field_numeric_u128(&entry.key),
                        self.field_numeric_u128(ceiling_key),
                    )
                    && ceiling > 0
                    && val > ceiling
                {
                    return Err(BrewError::invalid_input(format!(
                        "session setting `{}` ({val}) exceeds system ceiling `{ceiling_key}` ({ceiling})",
                        entry.key
                    )));
                }
            }
        }
        Ok(())
    }
}

fn split_dotted_key(key: &str) -> Result<(&str, &str), BrewError> {
    let Some((prefix, field)) = key.rsplit_once('.') else {
        return Err(BrewError::invalid_input(format!(
            "configuration key `{key}` must use dotted `<prefix>.<field>` format"
        )));
    };
    if !prefix.split('.').all(valid_segment) || !valid_segment(field) {
        return Err(BrewError::invalid_input(format!(
            "configuration key `{key}` must have dot-separated snake_case segments"
        )));
    }
    Ok((prefix, field))
}

fn set_field_on_extensions(
    extensions: &mut Extensions,
    key: &str,
    value: &str,
) -> Result<(), BrewError> {
    let (prefix, field) = split_dotted_key(key)?;
    let ext = extensions.get_by_prefix_mut(prefix).ok_or_else(|| {
        BrewError::not_found(format!(
            "unknown configuration namespace `{prefix}` in `{key}`"
        ))
    })?;
    ext.set_dyn(field, value)
        .map_err(|error| error.with_context(format!("setting {key}")))
}

/// Layer 2 runtime holder publishing immutable `Arc<ConfigOptions>` snapshots atomically
/// on `ALTER SYSTEM SET/RESET`.
#[derive(Debug)]
pub struct ConfigStore {
    current: RwLock<Arc<ConfigOptions>>,
}

impl ConfigStore {
    /// Creates a validated store from the startup-resolved [`ConfigOptions`].
    pub fn new(initial: ConfigOptions) -> Result<Self, BrewError> {
        initial.validate()?;
        Ok(Self {
            current: RwLock::new(Arc::new(initial)),
        })
    }

    /// Returns the current immutable system configuration snapshot.
    #[inline]
    pub fn snapshot(&self) -> Arc<ConfigOptions> {
        Arc::clone(
            &self
                .current
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        )
    }

    /// Atomically applies a batch of `ALTER SYSTEM SET` changes (`ConfigSource::DynamicSystem`).
    ///
    /// Clones the current snapshot, applies and validates all changes, and swaps the `Arc`
    /// atomically; on error, the published snapshot is untouched.
    pub fn apply_dynamic_system(
        &self,
        updates: &[(&str, &str)],
    ) -> Result<Arc<ConfigOptions>, BrewError> {
        let mut guard = self
            .current
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut candidate = (**guard).clone();
        candidate.apply_from_source(ConfigSource::DynamicSystem, updates)?;
        let published = Arc::new(candidate);
        *guard = Arc::clone(&published);
        Ok(published)
    }

    /// Atomically resets a key via `ALTER SYSTEM RESET <key>`.
    pub fn reset_dynamic_system(&self, key: &str) -> Result<Arc<ConfigOptions>, BrewError> {
        let mut guard = self
            .current
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut candidate = (**guard).clone();
        candidate.reset_source_key(ConfigSource::DynamicSystem, key)?;
        let published = Arc::new(candidate);
        *guard = Arc::clone(&published);
        Ok(published)
    }
}

/// Layer 3 sparse per-session overrides (`SET [SESSION] <k> = <v>` / `RESET`).
///
/// Validates mutability scope, `ceiling_key` bounds, and extension/cross invariants at write time.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionConfigOverrides {
    overrides: BTreeMap<String, String>,
}

impl SessionConfigOverrides {
    pub fn new() -> Self {
        Self::default()
    }

    /// Validates and records a session-level override against the current system snapshot.
    ///
    /// Rejects `StartupFrozen` and `DynamicSystem`-only keys, values exceeding `ceiling_key`,
    /// and any invariant violation with zero side effects.
    pub fn set(&mut self, system: &ConfigOptions, key: &str, value: &str) -> Result<(), BrewError> {
        let key = key.trim();
        let mut candidate_overrides = self.overrides.clone();
        candidate_overrides.insert(key.to_owned(), value.to_owned());

        // Dry-run materialize against `system` to validate mutability, ceiling_key, and invariants.
        let mut candidate = system.clone();
        let pairs: Vec<(&str, &str)> = candidate_overrides
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        candidate.apply_from_source(ConfigSource::Session, &pairs)?;

        self.overrides = candidate_overrides;
        Ok(())
    }

    /// Removes a single session override (`RESET <key>`), returning `true` if one was present.
    pub fn reset(&mut self, key: &str) -> bool {
        self.overrides.remove(key.trim()).is_some()
    }

    /// Clears all session overrides (`RESET ALL`).
    pub fn reset_all(&mut self) {
        self.overrides.clear();
    }

    #[inline]
    pub fn get(&self, key: &str) -> Option<&str> {
        self.overrides.get(key.trim()).map(String::as_str)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.overrides.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.overrides.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.overrides.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    /// Materializes a Layer 4 immutable [`QueryConfig`] snapshot by overlaying these sparse
    /// session overrides atop `system`.
    pub fn materialize(&self, system: &Arc<ConfigOptions>) -> Result<QueryConfig, BrewError> {
        if self.overrides.is_empty() {
            return Ok(QueryConfig::from_arc(Arc::clone(system)));
        }
        let mut merged = (**system).clone();
        let pairs: Vec<(&str, &str)> = self
            .overrides
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        merged.apply_from_source(ConfigSource::Session, &pairs)?;
        Ok(QueryConfig::from_arc(Arc::new(merged)))
    }
}

/// Layer 4 immutable per-query configuration snapshot shared across all pipeline tasks.
///
/// Provides O(1) lock-free typed access via [`Self::extension`] on hot execution paths.
#[derive(Debug, Clone)]
pub struct QueryConfig {
    options: Arc<ConfigOptions>,
}

impl QueryConfig {
    #[inline]
    pub fn from_arc(options: Arc<ConfigOptions>) -> Self {
        Self { options }
    }

    /// O(1) lock-free typed access to a subsystem's configuration extension.
    #[inline]
    pub fn extension<T: ConfigExtension + 'static>(&self) -> Option<&T> {
        self.options.extension::<T>()
    }

    #[inline]
    pub fn as_options(&self) -> &ConfigOptions {
        &self.options
    }
}

/// Sparse per-table configuration overrides for Cellar's `SetConfig` Action.
///
/// Strictly rejects any field whose [`ConfigEntry::table_overridable`] flag is `false`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableConfigOverrides {
    overrides: BTreeMap<String, String>,
}

impl TableConfigOverrides {
    pub fn new() -> Self {
        Self::default()
    }

    /// Restores a complete set of overrides, checking cross-field invariants
    /// only after applying every value to a copy of the registered baseline.
    pub fn try_from_map(
        baseline: &ConfigOptions,
        overrides: BTreeMap<String, String>,
    ) -> Result<Self, BrewError> {
        apply_table_overrides(baseline, &overrides)?;
        Ok(Self { overrides })
    }

    /// Validates and records a table-level override against `baseline`.
    ///
    /// Rejects unknown keys, keys with `table_overridable == false`, parse errors, and
    /// extension/cross-field invariant violations with zero side effects.
    pub fn set(
        &mut self,
        baseline: &ConfigOptions,
        key: &str,
        value: &str,
    ) -> Result<(), BrewError> {
        let key = key.trim();
        let entry = baseline.raw_entry(key)?;
        if !entry.table_overridable {
            return Err(BrewError::invalid_input(format!(
                "configuration key `{key}` is not table-overridable"
            )));
        }

        let mut candidate_overrides = self.overrides.clone();
        candidate_overrides.insert(key.to_owned(), value.to_owned());

        // Validate the merged table configuration atomically.
        let _ = apply_table_overrides(baseline, &candidate_overrides)?;
        self.overrides = candidate_overrides;
        Ok(())
    }

    /// Removes a table-level override, returning `true` if one was present.
    pub fn reset(&mut self, key: &str) -> bool {
        self.overrides.remove(key.trim()).is_some()
    }

    #[inline]
    pub fn get(&self, key: &str) -> Option<&str> {
        self.overrides.get(key.trim()).map(String::as_str)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.overrides.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.overrides.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.overrides.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    /// Materializes a validated [`ConfigOptions`] with these table-level overrides applied.
    pub fn apply_to(&self, baseline: &ConfigOptions) -> Result<ConfigOptions, BrewError> {
        apply_table_overrides(baseline, &self.overrides)
    }
}

fn apply_table_overrides(
    baseline: &ConfigOptions,
    overrides: &BTreeMap<String, String>,
) -> Result<ConfigOptions, BrewError> {
    let mut candidate = baseline.clone();
    for (k, v) in overrides {
        let entry = candidate.raw_entry(k)?;
        if !entry.table_overridable {
            return Err(BrewError::invalid_input(format!(
                "configuration key `{k}` is not table-overridable"
            )));
        }
        candidate.set_field_raw(k, v)?;
    }
    candidate.validate()?;
    Ok(candidate)
}
