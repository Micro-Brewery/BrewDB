//! Immutable properties of implementation sources from the pinned PostgreSQL declarations.
/// The strongest volatility among SQL functions sharing an implementation source.
pub fn source_volatility(source: &str) -> u8 {
    static SOURCES: std::sync::OnceLock<std::collections::HashMap<&'static str, u8>> =
        std::sync::OnceLock::new();
    SOURCES
        .get_or_init(|| {
            let mut sources = std::collections::HashMap::new();
            for procedure in crate::builtin_procs().iter().filter(|p| p.kind == b'f') {
                sources
                    .entry(procedure.src)
                    .and_modify(|previous| {
                        if procedure.volatility == b'v'
                            || (*previous == b'i' && procedure.volatility == b's')
                        {
                            *previous = procedure.volatility;
                        }
                    })
                    .or_insert(procedure.volatility);
            }
            sources
        })
        .get(source)
        .copied()
        .unwrap_or(b'i')
}
