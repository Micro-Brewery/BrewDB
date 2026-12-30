//! Modular dotted configuration framework for BrewDB (pure `std`, zero external deps).
//!
//! Aligned with `docs/zh/design/workspace.md` §4.3 and `docs/zh/design/server.md` §7:
//! - Subsystem crates self-register typed namespaces via [`crate::config_namespace!`] and
//!   [`ConfigExtension`] without hardcoding business keys in `brew-common` or adding
//!   proc-macro crates.
//! - Six-level source precedence:
//!   `Default < ConfigFile < Env < DynamicSystem < Cli < Session`.
//! - Atomic update pipeline:
//!   `clone -> batch apply -> Extension::validate() + CrossValidator -> atomic publish`.
//! - Four-layer runtime snapshots:
//!   `Static` → `Arc<ConfigOptions>` ([`ConfigStore`]) → [`SessionConfigOverrides`] → [`QueryConfig`].
//! - Table-level overrides: `table_overridable` metadata + sparse [`TableConfigOverrides`].

mod macros;
mod model;
mod options;
mod values;

pub use model::{
    ConfigEntry, ConfigExtension, ConfigExtensionDyn, ConfigField, ConfigMutability, ConfigSource,
    ENV_VAR_PREFIX, Extensions, dotted_key_to_env_var, env_var_to_dotted_key,
};
pub use options::{
    ConfigOptions, ConfigStore, CrossValidatorFn, QueryConfig, SessionConfigOverrides,
    TableConfigOverrides,
};
pub use values::{ByteSize, Ratio, StorageLocation};
