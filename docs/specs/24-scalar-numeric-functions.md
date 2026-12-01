# Scalar numeric functions

The numeric migration keeps signature rules and executable definitions in brew-functions-scalar. The implementation package depends on brew-expr contracts and brew-functions-common computation; neither depends on the implementation package. Engine assembles the builtin set through register_all.

## Function ownership

The scalar package owns arithmetic, numeric math and rounding, integer and bit-string operators, encoding and digest functions, including to_base and PostgreSQL bytea bit access. signature.rs holds 81 canonical scalar definitions with their arities, aliases, declared catalog shapes, resolved cast/return rules and mismatch candidates. It retains decimal carry/product scales, integer division, floating-point width, BIGNUM and PostgreSQL numeric rules. The old brew-functions signature module exposes a temporary facade over these definitions for existing binder and catalog consumers. It keeps temporal and aggregate overloads in their existing families.

execution.rs owns the original typed arithmetic, bitwise, sign and slash loops, widened decimal addition/subtraction, physical form pairings and scalar error text. math.rs, pgmath.rs, bits.rs, bitstring.rs, codec.rs, pgcodec.rs and hashing.rs contain the family computations. PostgreSQL math and encoding select the existing prosrc implementation and retain their own NULL, range, domain, SQLSTATE and error-placement rules. Duplicate numeric signature entries and computations are removed from the old mixed modules.

Date/time and interval arithmetic, date infinity checks, random/setseed/sleep, aggregate mean reconstruction and bitstring_agg state remain with their existing owners. A statistical TDigest is an aggregate algorithm and remains in kernels. Text and nested families still use the old entry points until their own migrations. Legacy consumers forward to the scalar implementation; this is not a second implementation or a permanent family facade.

## Binding and execution

ScalarFunctionFactory resolves family-owned types for registry callers and binds a final Signature to its descriptor and ScalarFunction. The binder completes its existing casts, PostgreSQL unknown-type handling, strict math spelling and literal-dependent decimal precision before specializing a factory. The PostgreSQL binder similarly attaches the implementation after resolving pg_proc.

FunctionView holds immutable registration snapshots. Each factory caches selected leases by complete argument and result types at binding time. Different signatures receive different FunctionIds; the same signature and alias share their lease. Factory and exact registrations publish one instance version. A retained view, plan or prepared evaluator keeps the selected implementation alive after the registry owner is dropped.

Plan::string exposes a trusted builtin lowering tag to existing arithmetic recognizers without replacing the plan's execution token. Vector preparation captures the implementation once and invokes its batch callback. Compiled lowering retains existing numeric intrinsics and vcall helpers. Guarded nonnull decimal range analysis follows the builtin lowering tag for registered arithmetic, preserving the original overflow-check elimination and source-column range guards; a same-named extension without that tag stays opaque. There is no registry lookup inside either execution loop. Existing extension ScalarFunction implementations retain their evaluate callback; evaluate_written adds optional lazy error text with a default adapter.

## Physical behavior

Constant input batches evaluate once. Typed loops retain flat/constant/dictionary mappings, integer opening rules, validity masks, decimal storage, batch fusion and existing overflow checks. Null rows never evaluate masked operands. Unsupported forms retain the existing counted row fallback. SQL name dispatch in that fallback remains the original behavior; it is not a new row-level registry lookup.

Shared validity/output helpers and the static binary form macro live in functions-common. They know neither SQL names nor the registry. Scalar adapters depend on common; common never depends on a concrete family. Kernels temporarily depends on scalar for forwarding, so its rank is 5; its downstream consumers retain strict ordering in xtask/layers.toml. The numeric rank values do not add runtime layers.

## Verification

Existing implementation and signature tests move with their owners. Public function-registry tests cover typed leases and aliases, post-binding decimal precision, owner lifetime, NULL behavior, both execution paths, retained temporal overloads and lazy division errors. Compiler regression tests compare the full generated IR and range guards for equivalent legacy and registered decimal arithmetic, and reject range assumptions for opaque extensions. Full CI and the existing compatibility corpus cover the remaining SQL consumers. Performance is measured with the existing Querybrew workloads. The [R06 measurement record](perf/191-numeric-scalars.md) contains exact revisions and binary identities, full per-query results, original-prefix controls and paired profiles. Compiled q20/q21 retain positive control differences and await performance acceptance.
