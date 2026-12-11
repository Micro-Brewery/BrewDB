//! Aggregate family assembly. Registry storage and identities belong to brew-expr.
use brew_common::Result;
use brew_expr::function::{FunctionRegistry, FunctionView};
use std::sync::{Arc, OnceLock};

/// Strip only the native call decorations; keep the complete spelling in the bound lease.
pub fn base_name(name: &str) -> &str {
    let name = name.strip_suffix(crate::aggregate::EXPORTED).unwrap_or(name);
    name.split_once(" ORDER BY ").map_or(name, |(base, _)| base)
}
/// Decode the native spelling once at the binder boundary. No string options enter expr.
pub fn native_options(
    name: &str,
    argument_count: usize,
) -> Result<brew_expr::function::AggregateOptions> {
    let export_state = name.ends_with(crate::aggregate::EXPORTED);
    let name = name.strip_suffix(crate::aggregate::EXPORTED).unwrap_or(name);
    let (arguments, order) = match crate::aggregate::aggregate::split_ordered(name) {
        Some((_, arguments, order)) => (arguments, order),
        None if name.contains(" ORDER BY ") => {
            return Err(brew_common::Error::internal("invalid native aggregate ordering"));
        }
        None => (argument_count, Vec::new()),
    };
    if arguments > argument_count || order.iter().any(|key| key.column >= argument_count) {
        return Err(brew_common::Error::internal(
            "aggregate ordering references a missing argument",
        ));
    }
    Ok(brew_expr::function::AggregateOptions { arguments, order, export_state })
}
pub(crate) fn native_name(name: &str, options: &brew_expr::function::AggregateOptions) -> String {
    let mut name = if options.order.is_empty() {
        name.to_owned()
    } else {
        crate::aggregate::ordered_name(name, options.arguments, &options.order)
    };
    if options.export_state {
        name.push_str(crate::aggregate::EXPORTED);
    }
    name
}
/// Install aggregate factories, including dialect/lowering names selected by the binder.
pub fn register_all(registry: &mut FunctionRegistry) -> Result<()> {
    for definition in crate::aggregate::signature::definitions() {
        registry.register_aggregate_definition(
            definition.name,
            crate::aggregate::signature::ALIASES,
            Arc::new(crate::aggregate::definition::Definition { name: definition.name }),
        )?;
    }
    for &name in INTERNAL {
        registry.register_aggregate_factory(
            &[name],
            Arc::new(crate::aggregate::definition::Definition { name }),
        )?;
    }
    Ok(())
}
/// Standalone binder use receives the same definitions as engine assembly, with no engine state.
pub fn builtin_functions() -> Result<FunctionView> {
    static VIEW: OnceLock<FunctionView> = OnceLock::new();
    FunctionView::builtin(&VIEW, register_all)
}
const INTERNAL: &[&str] = &[
    "sum_no_overflow",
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
