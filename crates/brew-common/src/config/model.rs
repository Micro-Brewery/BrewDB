//! Core configuration traits, source precedence, mutability scopes, and TypeMap extensions.

use std::any::{Any, TypeId};
use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use crate::config::values::{ByteSize, Ratio, StorageLocation};
use crate::error::BrewError;

/// Prefix for BrewDB environment variables mapped to dotted config keys.
pub const ENV_VAR_PREFIX: &str = "BREWDB_";

/// Effective origin of a configuration value, strictly ordered by precedence (low → high):
///
/// `Default < ConfigFile < Env < DynamicSystem < Cli < Session`
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum ConfigSource {
    /// Compiled-in safe default value.
    #[default]
    Default = 0,
    /// Boot-time TOML configuration file.
    ConfigFile = 1,
    /// Boot-time `BREWDB_*` environment variable.
    Env = 2,
    /// Persisted cluster/node dynamic setting committed via `ALTER SYSTEM` into `catalog/`.
    DynamicSystem = 3,
    /// Boot-time CLI argument (outranks persisted `DynamicSystem` for emergency overrides).
    Cli = 4,
    /// Per-session runtime override set via `SET [SESSION]` or protocol startup parameters.
    Session = 5,
}

impl ConfigSource {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::ConfigFile => "config_file",
            Self::Env => "env",
            Self::DynamicSystem => "dynamic_system",
            Self::Cli => "cli",
            Self::Session => "session",
        }
    }
}

impl fmt::Display for ConfigSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

// Single underscores are data. Empty, leading/trailing or doubled underscores
// would make the environment spelling ambiguous at a namespace boundary.
pub(super) fn valid_segment(segment: &str) -> bool {
    !segment.is_empty()
        && !segment.starts_with('_')
        && !segment.ends_with('_')
        && !segment.contains("__")
        && segment
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// Converts a `BREWDB_<PREFIX>__<FIELD>` environment variable into its canonical dotted key
/// `<prefix>.<field>`.
///
/// Double underscore (`__`) separates namespace segments; single underscores remain part of
/// field names (e.g. `BREWDB_RUNTIME__MEMORY__SOFT_LIMIT_RATIO` → `"runtime.memory.soft_limit_ratio"`).
pub fn env_var_to_dotted_key(var_name: &str) -> Option<String> {
    let rest = var_name.strip_prefix(ENV_VAR_PREFIX)?;
    if rest.is_empty() || !rest.contains("__") {
        return None;
    }
    let lower = rest.to_ascii_lowercase();
    let segments: Vec<&str> = lower.split("__").collect();
    if segments.iter().any(|s| !valid_segment(s)) {
        return None;
    }
    Some(segments.join("."))
}

/// Converts a dotted configuration key `<prefix>.<field>` into its `BREWDB_<PREFIX>__<FIELD>`
/// environment variable name.
pub fn dotted_key_to_env_var(key: &str) -> String {
    format!(
        "{}{}",
        ENV_VAR_PREFIX,
        key.replace('.', "__").to_ascii_uppercase()
    )
}

/// Mutability and override boundary of a configuration parameter (`server.md` §7.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConfigMutability {
    /// Frozen at Engine startup; both `ALTER SYSTEM` and `SET` are rejected.
    StartupFrozen,
    /// Dynamically modifiable via `ALTER SYSTEM SET/RESET` (persisted in `catalog/` Head Log).
    DynamicSystem,
    /// Modifiable per session via `SET/RESET` only (non-persistent).
    SessionOnly,
    /// System default modifiable via `ALTER SYSTEM`; sessions may override via `SET`
    /// subject to an optional `ceiling_key` upper bound.
    DynamicSystemWithSessionOverride,
}

impl ConfigMutability {
    #[inline]
    pub const fn allows_alter_system(self) -> bool {
        matches!(
            self,
            Self::DynamicSystem | Self::DynamicSystemWithSessionOverride
        )
    }

    #[inline]
    pub const fn allows_session_set(self) -> bool {
        matches!(
            self,
            Self::SessionOnly | Self::DynamicSystemWithSessionOverride
        )
    }

    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StartupFrozen => "startup_frozen",
            Self::DynamicSystem => "dynamic_system",
            Self::SessionOnly => "session",
            Self::DynamicSystemWithSessionOverride => "dynamic_system_with_session_override",
        }
    }
}

impl fmt::Display for ConfigMutability {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Metadata entry for a single registered configuration parameter, powering
/// `SHOW`, `RESET`, `system.settings`, and `pg_catalog.pg_settings`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigEntry {
    /// Canonical dotted key `<prefix>.<field>`.
    pub key: String,
    /// Effective formatted value (`None` when an optional field is unset).
    pub value: Option<String>,
    /// Compiled-in default formatted value.
    pub default: Option<String>,
    /// Mutability & runtime override boundary.
    pub mutability: ConfigMutability,
    /// Optional dotted key naming the system upper-bound ceiling for session overrides.
    pub ceiling_key: Option<&'static str>,
    /// When `true`, `SHOW` / `system.settings` redact the value as `"<redacted>"`.
    pub sensitive: bool,
    /// When `true`, Cellar's table-level `SetConfig` Action may override this key per table.
    pub table_overridable: bool,
    /// Human-readable parameter description.
    pub description: &'static str,
}

impl ConfigEntry {
    /// Redacted placeholder emitted for sensitive configuration entries.
    pub const REDACTED_VALUE: &'static str = "<redacted>";

    /// Returns a copy of this entry with sensitive values masked.
    pub fn redacted(mut self) -> Self {
        if self.sensitive {
            if self.value.is_some() {
                self.value = Some(Self::REDACTED_VALUE.to_owned());
            }
            if self.default.is_some() {
                self.default = Some(Self::REDACTED_VALUE.to_owned());
            }
        }
        self
    }

    /// Returns the displayable value string (masked if `sensitive`).
    pub fn display_value(&self) -> String {
        match &self.value {
            Some(_) if self.sensitive => Self::REDACTED_VALUE.to_owned(),
            Some(v) => v.clone(),
            None => String::new(),
        }
    }
}

/// Typed leaf/composite field contract parsed from and formatted to configuration strings.
pub trait ConfigField: Sized {
    /// Parses `value` and assigns it to `self`.
    ///
    /// For leaf types, `key` must be empty; nested structs may dispatch further dotted segments.
    fn set(&mut self, key: &str, value: &str) -> Result<(), BrewError>;

    /// Formats the current value as a string (`None` for unset `Option`).
    fn format_value(&self) -> Option<String>;

    /// Optional non-negative numeric representation used for generic `ceiling_key` comparisons.
    fn numeric_u128(&self) -> Option<u128> {
        None
    }
}

fn ensure_leaf_key(key: &str) -> Result<(), BrewError> {
    if !key.is_empty() {
        return Err(BrewError::not_found(format!(
            "unexpected nested configuration key segment `{key}` on leaf field"
        )));
    }
    Ok(())
}

impl ConfigField for bool {
    fn set(&mut self, key: &str, value: &str) -> Result<(), BrewError> {
        ensure_leaf_key(key)?;
        match value.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "on" | "yes" => {
                *self = true;
                Ok(())
            }
            "false" | "0" | "off" | "no" => {
                *self = false;
                Ok(())
            }
            _ => Err(BrewError::invalid_input(format!(
                "invalid boolean configuration value `{value}`"
            ))),
        }
    }

    fn format_value(&self) -> Option<String> {
        Some(self.to_string())
    }
}

macro_rules! impl_unsigned_config_field {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl ConfigField for $ty {
                fn set(&mut self, key: &str, value: &str) -> Result<(), BrewError> {
                    ensure_leaf_key(key)?;
                    *self = value.trim().parse::<$ty>().map_err(|e| {
                        BrewError::invalid_input(format!(
                            "invalid {} configuration value `{value}`: {e}",
                            stringify!($ty)
                        ))
                    })?;
                    Ok(())
                }

                fn format_value(&self) -> Option<String> {
                    Some(self.to_string())
                }

                fn numeric_u128(&self) -> Option<u128> {
                    Some(*self as u128)
                }
            }
        )+
    };
}

impl_unsigned_config_field!(u8, u16, u32, u64, usize);

macro_rules! impl_signed_config_field {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl ConfigField for $ty {
                fn set(&mut self, key: &str, value: &str) -> Result<(), BrewError> {
                    ensure_leaf_key(key)?;
                    *self = value.trim().parse::<$ty>().map_err(|e| {
                        BrewError::invalid_input(format!(
                            "invalid {} configuration value `{value}`: {e}",
                            stringify!($ty)
                        ))
                    })?;
                    Ok(())
                }

                fn format_value(&self) -> Option<String> {
                    Some(self.to_string())
                }

                fn numeric_u128(&self) -> Option<u128> {
                    u128::try_from(*self).ok()
                }
            }
        )+
    };
}

impl_signed_config_field!(i32, i64);

impl ConfigField for f64 {
    fn set(&mut self, key: &str, value: &str) -> Result<(), BrewError> {
        ensure_leaf_key(key)?;
        let parsed = value.trim().parse::<f64>().map_err(|e| {
            BrewError::invalid_input(format!("invalid f64 configuration value `{value}`: {e}"))
        })?;
        if !parsed.is_finite() {
            return Err(BrewError::invalid_input(format!(
                "f64 configuration value must be finite, got `{value}`"
            )));
        }
        *self = parsed;
        Ok(())
    }

    fn format_value(&self) -> Option<String> {
        Some(self.to_string())
    }
}

impl ConfigField for String {
    fn set(&mut self, key: &str, value: &str) -> Result<(), BrewError> {
        ensure_leaf_key(key)?;
        *self = value.to_owned();
        Ok(())
    }

    fn format_value(&self) -> Option<String> {
        Some(self.clone())
    }
}

impl ConfigField for ByteSize {
    fn set(&mut self, key: &str, value: &str) -> Result<(), BrewError> {
        ensure_leaf_key(key)?;
        *self = value.parse()?;
        Ok(())
    }

    fn format_value(&self) -> Option<String> {
        Some(self.to_string())
    }

    fn numeric_u128(&self) -> Option<u128> {
        Some(u128::from(self.as_u64()))
    }
}

impl ConfigField for Ratio {
    fn set(&mut self, key: &str, value: &str) -> Result<(), BrewError> {
        ensure_leaf_key(key)?;
        *self = value.parse()?;
        Ok(())
    }

    fn format_value(&self) -> Option<String> {
        Some(self.to_string())
    }
}

impl ConfigField for StorageLocation {
    fn set(&mut self, key: &str, value: &str) -> Result<(), BrewError> {
        ensure_leaf_key(key)?;
        *self = StorageLocation::parse(value)?;
        Ok(())
    }

    fn format_value(&self) -> Option<String> {
        Some(self.to_string())
    }
}

impl ConfigField for Duration {
    fn set(&mut self, key: &str, value: &str) -> Result<(), BrewError> {
        ensure_leaf_key(key)?;
        let trimmed = value.trim();
        if trimmed.is_empty() {
            return Err(BrewError::invalid_input(
                "empty Duration configuration value",
            ));
        }
        let split_idx = trimmed
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(trimmed.len());
        let (num_str, unit_str) = trimmed.split_at(split_idx);
        let n: u64 = num_str
            .parse()
            .map_err(|e| BrewError::invalid_input(format!("invalid Duration `{value}`: {e}")))?;
        let millis = match unit_str.trim().to_ascii_lowercase().as_str() {
            "" | "ms" => n,
            "s" => n
                .checked_mul(1_000)
                .ok_or_else(|| BrewError::invalid_input(format!("Duration overflow `{value}`")))?,
            "m" => n
                .checked_mul(60_000)
                .ok_or_else(|| BrewError::invalid_input(format!("Duration overflow `{value}`")))?,
            "h" => n
                .checked_mul(3_600_000)
                .ok_or_else(|| BrewError::invalid_input(format!("Duration overflow `{value}`")))?,
            other => {
                return Err(BrewError::invalid_input(format!(
                    "unknown Duration unit `{other}` in `{value}` (expected ms/s/m/h)"
                )));
            }
        };
        *self = Duration::from_millis(millis);
        Ok(())
    }

    fn format_value(&self) -> Option<String> {
        Some(format!("{}ms", self.as_millis()))
    }

    fn numeric_u128(&self) -> Option<u128> {
        Some(self.as_millis())
    }
}

impl<T: ConfigField + Default> ConfigField for Option<T> {
    fn set(&mut self, key: &str, value: &str) -> Result<(), BrewError> {
        ensure_leaf_key(key)?;
        let trimmed = value.trim();
        if trimmed.is_empty()
            || trimmed.eq_ignore_ascii_case("none")
            || trimmed.eq_ignore_ascii_case("null")
        {
            *self = None;
            return Ok(());
        }
        let mut inner = T::default();
        inner.set("", value)?;
        *self = Some(inner);
        Ok(())
    }

    fn format_value(&self) -> Option<String> {
        self.as_ref().and_then(ConfigField::format_value)
    }

    fn numeric_u128(&self) -> Option<u128> {
        self.as_ref().and_then(ConfigField::numeric_u128)
    }
}

impl ConfigField for Vec<String> {
    fn set(&mut self, key: &str, value: &str) -> Result<(), BrewError> {
        ensure_leaf_key(key)?;
        let trimmed = value.trim();
        if trimmed.is_empty() {
            self.clear();
            return Ok(());
        }
        *self = trimmed
            .split(',')
            .map(|item| item.trim().to_owned())
            .filter(|item| !item.is_empty())
            .collect();
        Ok(())
    }

    fn format_value(&self) -> Option<String> {
        Some(self.join(","))
    }
}

/// Self-registering subsystem configuration namespace (DataFusion-style).
///
/// Typically derived via [`crate::config_namespace!`].
pub trait ConfigExtension: Any + Send + Sync + fmt::Debug {
    /// One or more dot-separated namespace segments (e.g. `"runtime.memory"`, `"vector"`, `"cellar"`, `"server"`).
    const PREFIX: &'static str;

    /// Sets a field within this namespace (`field` has `<prefix>.` stripped).
    fn set(&mut self, field: &str, value: &str) -> Result<(), BrewError>;

    /// Resets a field within this namespace back to its compiled default.
    fn reset(&mut self, field: &str) -> Result<(), BrewError>;

    /// Returns metadata entries for every field in this namespace (using `<prefix>.<field>` keys).
    fn entries(&self) -> Vec<ConfigEntry>;

    /// Validates single-field and intra-extension invariants.
    fn validate(&self) -> Result<(), BrewError> {
        Ok(())
    }

    /// Returns the non-negative numeric value of `field` if applicable for `ceiling_key` bounds.
    fn field_numeric_u128(&self, _field: &str) -> Option<u128> {
        None
    }
}

/// Object-safe dynamic wrapper over [`ConfigExtension`] supporting `TypeId` lookup and atomic cloning.
pub trait ConfigExtensionDyn: Any + Send + Sync + fmt::Debug {
    fn prefix(&self) -> &'static str;
    fn as_any(&self) -> &dyn Any;
    fn as_any_mut(&mut self) -> &mut dyn Any;
    fn set_dyn(&mut self, field: &str, value: &str) -> Result<(), BrewError>;
    fn reset_dyn(&mut self, field: &str) -> Result<(), BrewError>;
    fn entries_dyn(&self) -> Vec<ConfigEntry>;
    fn validate_dyn(&self) -> Result<(), BrewError>;
    fn field_numeric_u128_dyn(&self, field: &str) -> Option<u128>;
    fn clone_box(&self) -> Box<dyn ConfigExtensionDyn>;
}

impl<T: ConfigExtension + Clone + 'static> ConfigExtensionDyn for T {
    fn prefix(&self) -> &'static str {
        T::PREFIX
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn set_dyn(&mut self, field: &str, value: &str) -> Result<(), BrewError> {
        ConfigExtension::set(self, field, value)
    }

    fn reset_dyn(&mut self, field: &str) -> Result<(), BrewError> {
        ConfigExtension::reset(self, field)
    }

    fn entries_dyn(&self) -> Vec<ConfigEntry> {
        ConfigExtension::entries(self)
    }

    fn validate_dyn(&self) -> Result<(), BrewError> {
        ConfigExtension::validate(self)
    }

    fn field_numeric_u128_dyn(&self, field: &str) -> Option<u128> {
        ConfigExtension::field_numeric_u128(self, field)
    }

    fn clone_box(&self) -> Box<dyn ConfigExtensionDyn> {
        Box::new(self.clone())
    }
}

/// `TypeId`-keyed registry of subsystem [`ConfigExtension`] instances.
#[derive(Debug, Default)]
pub struct Extensions {
    by_type: BTreeMap<TypeId, Box<dyn ConfigExtensionDyn>>,
    by_prefix: BTreeMap<&'static str, TypeId>,
}

impl Clone for Extensions {
    fn clone(&self) -> Self {
        let by_type = self
            .by_type
            .iter()
            .map(|(&ty, ext)| (ty, ext.clone_box()))
            .collect();
        Self {
            by_type,
            by_prefix: self.by_prefix.clone(),
        }
    }
}

impl Extensions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a subsystem extension, rejecting duplicate prefixes or empty prefixes.
    pub fn insert<T: ConfigExtension + Clone + 'static>(
        &mut self,
        ext: T,
    ) -> Result<(), BrewError> {
        let prefix = T::PREFIX;
        if !prefix.split('.').all(valid_segment) {
            return Err(BrewError::invalid_input(format!(
                "invalid config namespace prefix `{prefix}`: expected dot-separated snake_case segments"
            )));
        }
        for entry in ext.entries() {
            if !matches!(entry.key.rsplit_once('.'), Some((owner, field)) if owner == prefix && valid_segment(field))
            {
                return Err(BrewError::invalid_input(format!(
                    "invalid configuration field in namespace {prefix}: {}",
                    entry.key
                )));
            }
        }
        let type_id = TypeId::of::<T>();
        if let Some(&existing_type) = self.by_prefix.get(prefix)
            && existing_type != type_id
        {
            return Err(BrewError::already_exists(format!(
                "config namespace prefix `{prefix}` is already registered by another extension"
            )));
        }
        self.by_prefix.insert(prefix, type_id);
        self.by_type.insert(type_id, Box::new(ext));
        Ok(())
    }

    /// Returns a typed reference to a registered extension (`O(1)` lookup by `TypeId`).
    #[inline]
    pub fn get<T: ConfigExtension + 'static>(&self) -> Option<&T> {
        self.by_type
            .get(&TypeId::of::<T>())
            .and_then(|ext| ext.as_any().downcast_ref::<T>())
    }

    /// Returns a mutable typed reference to a registered extension.
    #[inline]
    pub fn get_mut<T: ConfigExtension + 'static>(&mut self) -> Option<&mut T> {
        self.by_type
            .get_mut(&TypeId::of::<T>())
            .and_then(|ext| ext.as_any_mut().downcast_mut::<T>())
    }

    pub(crate) fn get_by_prefix(&self, prefix: &str) -> Option<&dyn ConfigExtensionDyn> {
        let type_id = self.by_prefix.get(prefix)?;
        self.by_type.get(type_id).map(Box::as_ref)
    }

    pub(crate) fn get_by_prefix_mut(
        &mut self,
        prefix: &str,
    ) -> Option<&mut (dyn ConfigExtensionDyn + 'static)> {
        let type_id = *self.by_prefix.get(prefix)?;
        self.by_type.get_mut(&type_id).map(Box::as_mut)
    }

    pub(crate) fn iter_by_prefix(&self) -> impl Iterator<Item = &dyn ConfigExtensionDyn> {
        self.by_prefix
            .values()
            .filter_map(|id| self.by_type.get(id).map(Box::as_ref))
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.by_type.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.by_type.is_empty()
    }
}
