//! Declarative pure-`std` macro [`crate::config_namespace!`] for modular configuration namespaces.

/// Declares a typed configuration namespace implementing [`crate::ConfigExtension`] and `Default`
/// without any proc-macro crate dependency.
///
/// Automatically generates:
/// - `<prefix>.<field>` dotted-key `set`, `reset`, and `field_numeric_u128` dispatch;
/// - Full [`crate::ConfigEntry`] metadata table (`key`, `value`, `default`, `mutability`,
///   `ceiling_key`, `sensitive`, `table_overridable`, `description`);
/// - Optional intra-extension `validate = path::to::validator` hook.
///
/// # Example
/// ```rust
/// use brew_common::{ConfigMutability, ConfigOptions, Ratio, config_namespace};
///
/// config_namespace! {
///     /// Example subsystem namespace.
///     pub struct DemoConfig, prefix = "demo" {
///         pub max_workers: usize,
///             default = 8,
///             mutability = ConfigMutability::StartupFrozen,
///             description = "Worker thread count";
///         pub ratio: Ratio,
///             default = Ratio::new(0.5).unwrap(),
///             mutability = ConfigMutability::DynamicSystem,
///             table_overridable = true,
///             description = "Sample ratio";
///     }
/// }
///
/// let mut opts = ConfigOptions::new();
/// opts.register_extension(DemoConfig::default()).unwrap();
/// assert_eq!(opts.extension::<DemoConfig>().unwrap().max_workers, 8);
/// ```
#[macro_export]
macro_rules! config_namespace {
    // Entry with explicit validator function
    (
        $(#[$struct_meta:meta])*
        $vis:vis struct $name:ident,
        prefix = $prefix:literal,
        validate = $validator:path
        {
            $(
                $(#[$field_meta:meta])*
                $fvis:vis $field:ident : $fty:ty,
                    default = $default:expr,
                    mutability = $mutability:expr,
                    $(ceiling_key = $ceiling:expr,)?
                    $(sensitive = $sensitive:expr,)?
                    $(table_overridable = $table_overridable:expr,)?
                    description = $desc:expr
            );* $(;)?
        }
    ) => {
        $crate::config_namespace!(@emit
            $(#[$struct_meta])*
            $vis struct $name,
            prefix = $prefix,
            validate_body = |this: &Self| $validator(this),
            fields = [
                $(
                    {
                        meta = [$(#[$field_meta])*],
                        vis = $fvis,
                        ident = $field,
                        ty = $fty,
                        default = $default,
                        mutability = $mutability,
                        ceiling = [$($ceiling)?],
                        sensitive = [$($sensitive)?],
                        table_overridable = [$($table_overridable)?],
                        desc = $desc,
                    }
                ),*
            ]
        );
    };

    // Entry without explicit validator (defaults to Ok(()))
    (
        $(#[$struct_meta:meta])*
        $vis:vis struct $name:ident,
        prefix = $prefix:literal
        {
            $(
                $(#[$field_meta:meta])*
                $fvis:vis $field:ident : $fty:ty,
                    default = $default:expr,
                    mutability = $mutability:expr,
                    $(ceiling_key = $ceiling:expr,)?
                    $(sensitive = $sensitive:expr,)?
                    $(table_overridable = $table_overridable:expr,)?
                    description = $desc:expr
            );* $(;)?
        }
    ) => {
        $crate::config_namespace!(@emit
            $(#[$struct_meta])*
            $vis struct $name,
            prefix = $prefix,
            validate_body = |_this: &Self| Ok(()),
            fields = [
                $(
                    {
                        meta = [$(#[$field_meta])*],
                        vis = $fvis,
                        ident = $field,
                        ty = $fty,
                        default = $default,
                        mutability = $mutability,
                        ceiling = [$($ceiling)?],
                        sensitive = [$($sensitive)?],
                        table_overridable = [$($table_overridable)?],
                        desc = $desc,
                    }
                ),*
            ]
        );
    };

    (@opt_str) => { None };
    (@opt_str $v:expr) => { Some($v) };
    (@opt_bool) => { false };
    (@opt_bool $v:expr) => { $v };

    (@emit
        $(#[$struct_meta:meta])*
        $vis:vis struct $name:ident,
        prefix = $prefix:literal,
        validate_body = $validate_closure:expr,
        fields = [
            $(
                {
                    meta = [$(#[$field_meta:meta])*],
                    vis = $fvis:vis,
                    ident = $field:ident,
                    ty = $fty:ty,
                    default = $default:expr,
                    mutability = $mutability:expr,
                    ceiling = [$($ceiling:expr)?],
                    sensitive = [$($sensitive:expr)?],
                    table_overridable = [$($table_overridable:expr)?],
                    desc = $desc:expr,
                }
            ),*
        ]
    ) => {
        $(#[$struct_meta])*
        #[derive(Debug, Clone)]
        $vis struct $name {
            $(
                $(#[$field_meta])*
                $fvis $field: $fty,
            )*
        }

        impl Default for $name {
            fn default() -> Self {
                Self {
                    $(
                        $field: $default,
                    )*
                }
            }
        }

        impl $crate::ConfigExtension for $name {
            const PREFIX: &'static str = $prefix;

            fn set(&mut self, field: &str, value: &str) -> Result<(), $crate::BrewError> {
                match field {
                    $(
                        stringify!($field) => {
                            $crate::ConfigField::set(&mut self.$field, "", value)
                        }
                    )*
                    other => Err($crate::BrewError::not_found(format!(
                        "unknown configuration key `{}.{other}`",
                        Self::PREFIX
                    ))),
                }
            }

            fn reset(&mut self, field: &str) -> Result<(), $crate::BrewError> {
                match field {
                    $(
                        stringify!($field) => {
                            self.$field = $default;
                            Ok(())
                        }
                    )*
                    other => Err($crate::BrewError::not_found(format!(
                        "unknown configuration key `{}.{other}`",
                        Self::PREFIX
                    ))),
                }
            }

            fn entries(&self) -> Vec<$crate::ConfigEntry> {
                let defaults = Self::default();
                vec![
                    $(
                        $crate::ConfigEntry {
                            key: format!("{}.{}", Self::PREFIX, stringify!($field)),
                            value: $crate::ConfigField::format_value(&self.$field),
                            default: $crate::ConfigField::format_value(&defaults.$field),
                            mutability: $mutability,
                            ceiling_key: $crate::config_namespace!(@opt_str $($ceiling)?),
                            sensitive: $crate::config_namespace!(@opt_bool $($sensitive)?),
                            table_overridable: $crate::config_namespace!(@opt_bool $($table_overridable)?),
                            description: $desc,
                        }
                    ),*
                ]
            }

            fn validate(&self) -> Result<(), $crate::BrewError> {
                let validator: fn(&Self) -> Result<(), $crate::BrewError> = $validate_closure;
                validator(self)
            }

            fn field_numeric_u128(&self, field: &str) -> Option<u128> {
                match field {
                    $(
                        stringify!($field) => $crate::ConfigField::numeric_u128(&self.$field),
                    )*
                    _ => None,
                }
            }
        }
    };
}
