//! Aggregate family assembly. Registry storage and identities belong to brew-expr.
use brew_common::Result;
use brew_expr::function::{FunctionRegistry, FunctionView};
use std::sync::{Arc, OnceLock};

/// Strip only the native call decorations; keep the complete spelling in the bound lease.
pub fn base_name(name: &str) -> &str {
    let name = name.strip_suffix(crate::EXPORTED).unwrap_or(name);
    name.split_once(" ORDER BY ").map_or(name, |(base, _)| base)
}
/// Install aggregate factories, including dialect/lowering names selected by the binder.
pub fn register_all(registry: &mut FunctionRegistry) -> Result<()> {
    for definition in crate::signature::definitions() {
        let names = std::iter::once(definition.name)
            .chain(
                crate::signature::ALIASES
                    .iter()
                    .filter(|(_, canonical)| *canonical == definition.name)
                    .map(|(alias, _)| *alias),
            )
            .collect::<Vec<_>>();
        registry.register_aggregate_factory(
            &names,
            Arc::new(crate::definition::Definition { name: definition.name }),
        )?;
    }
    for &name in INTERNAL {
        registry.register_aggregate_factory(
            &[name],
            Arc::new(crate::definition::Definition { name }),
        )?;
    }
    Ok(())
}
/// Standalone binder use receives the same definitions as engine assembly, with no engine state.
pub fn builtin_functions() -> Result<FunctionView> {
    static VIEW: OnceLock<FunctionView> = OnceLock::new();
    if let Some(view) = VIEW.get() {
        return Ok(view.clone());
    }
    let mut registry = FunctionRegistry::default();
    register_all(&mut registry)?;
    let view = registry.view();
    let _ = VIEW.set(view.clone());
    Ok(VIEW.get().cloned().unwrap_or(view))
}
const INTERNAL: &[&str] = &[
    "min_top",
    "max_top",
    "numeric_var_pop",
    "numeric_var_samp",
    "numeric_stddev_pop",
    "numeric_stddev_samp",
    "float8_var_pop",
    "float8_var_samp",
    "float8_stddev_pop",
    "float8_stddev_samp",
    "float8_corr",
    "float8_covar_pop",
    "float8_covar_samp",
    "float8_regr_avgx",
    "float8_regr_avgy",
    "float8_regr_intercept",
    "float8_regr_r2",
    "float8_regr_slope",
    "float8_regr_sxx",
    "float8_regr_sxy",
    "float8_regr_syy",
    "string_agg_finalfn",
    "bytea_string_agg_finalfn",
    "percentile_cont_final",
    "percentile_disc_final",
    "mode_final",
    "hypothetical_rank_final",
    "hypothetical_dense_rank_final",
    "hypothetical_percent_rank_final",
    "hypothetical_cume_dist_final",
];
