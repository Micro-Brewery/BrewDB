# Scalar numeric functions

[brew_functions::scalar](../../../crates/brew-functions/src/scalar/mod.rs) owns numeric signatures and implementations. It uses the contracts in `brew_expr::function` and shared algorithms in `brew_functions::common`. [Registration](../../../crates/brew-functions/src/common/registration.rs) assembles the builtin families.

## Function ownership

The scalar module owns arithmetic, numeric math and rounding, integer and bit-string operators, encoding and digest functions, including `to_base` and PostgreSQL bytea bit access. [Numeric signatures](../../../crates/brew-functions/src/scalar/signature.rs) specify arities, aliases, catalog shapes, casts, return types and diagnostics. [Aggregate functions](27-aggregate-functions.md) own aggregate declarations and state.

execution.rs owns the original typed arithmetic, bitwise, sign and slash loops, widened decimal addition/subtraction, physical form pairings and scalar error text. math.rs, pg_math.rs, bits.rs, bit_string.rs, codec.rs, pg_codec.rs and hashing.rs contain the family computations. PostgreSQL math and encoding select the existing prosrc implementation and retain their own NULL, range, domain, SQLSTATE and error-placement rules. Duplicate numeric signature entries and computations are removed from the old mixed modules.

Text, date/time and interval arithmetic, date infinity checks, JSON and random/setseed/sleep now follow [the scalar context boundary](25-scalar-context-functions.md). Numeric/temporal operator assembly selects the final implementation during binding. Aggregate mean reconstruction, bitstring_agg state and TDigest remain with the aggregate implementation. See [nested overloads](26-nested-functions.md) for collection arguments.

## Binding and execution

ScalarFunctionFactory resolves family-owned types for registry callers and binds a final Signature to its descriptor and ScalarFunction. The binder completes its existing casts, PostgreSQL unknown-type handling, strict math spelling and literal-dependent decimal precision before specializing a factory. The PostgreSQL binder similarly attaches the implementation after resolving pg_proc.

FunctionView holds immutable registration snapshots. Each factory caches selected leases by complete argument and result types at binding time. Different signatures receive different FunctionIds; the same signature and alias share their lease. Factory and exact registrations publish one instance version. A retained view, plan or prepared evaluator keeps the selected implementation alive after the registry owner is dropped.

Plan::string exposes a trusted builtin lowering tag to existing arithmetic recognizers without replacing the plan's execution token. Vector preparation captures the implementation once and invokes its batch callback. Compiled lowering retains existing numeric intrinsics and vcall helpers. Guarded nonnull decimal range analysis follows the builtin lowering tag for registered arithmetic, preserving the original overflow-check elimination and source-column range guards; a same-named extension without that tag stays opaque. There is no registry lookup inside either execution loop. ScalarFunction.evaluate consumes borrowed ScalarFunctionArgs; Registration::evaluate_written supplies optional lazy diagnostics through that object. Shared FunctionDefinition and Arity own declaration mechanics, while the numeric Rule owns numeric typing.

## Physical behavior

Constant input batches evaluate once. Typed loops retain flat/constant/dictionary mappings, integer opening rules, validity masks, decimal storage, batch fusion and existing overflow checks. Null rows never evaluate masked operands. Unsupported forms retain the existing counted row fallback. SQL name dispatch in that fallback remains the original behavior; it is not a new row-level registry lookup.

Shared validity/output helpers and the static binary form macro live in `brew_functions::common`. They know neither SQL names nor the registry. Scalar adapters depend on common; common never depends on a concrete family. Kernels temporarily depends on scalar for forwarding, so its rank is 5; its downstream consumers retain strict ordering in xtask/layers.toml. The numeric rank values do not add runtime layers.

## Verification

Existing implementation and signature tests move with their owners. Public function-registry tests cover typed leases and aliases, post-binding decimal precision, owner lifetime, NULL behavior, both execution paths, retained temporal overloads and lazy division errors. Compiler regression tests compare the full generated IR and range guards for equivalent legacy and registered decimal arithmetic, and reject range assumptions for opaque extensions. Full CI and the existing compatibility corpus cover the remaining SQL consumers. Performance is measured with the existing Querybrew workloads. The [R06 measurement record](../perf/191-numeric-scalars.md) contains exact revisions and binary identities, full per-query results, original-prefix controls and paired profiles. Compiled q20/q21 retained positive control differences in that measurement; the R06 results were accepted before its merge.

[Shared function contracts](30-function-contracts.md) specify the current declaration, inference and batch interfaces.
