# Encoded execution and specialization

## 17.1 Current boundary

Specialization occurs in optimizer rewrites, physical construction, prepared expressions, form-aware vector kernels and compiler lowering. A plan-only property should be decided before hot execution when possible; a property of the actual chunk remains a runtime decision.

The current vector width is 8,192 rows. Old references to 1,024-row chunks and 122,880-row row groups must not be used as interchangeably current constants. Stored page, row-group and morsel sizes are separate quantities. [Vectors](../../../crates/brew-vector/src/vector.rs), [data plane](../engine/03-data-plane.md)

## 17.2 Encoded forms

Native and vector paths can retain packed values, dictionary-derived forms, runs and selections. Eligible comparisons, grouping and aggregate kernels can avoid full expansion. This is implemented selectively, not a claim that every SQL operator accepts every encoding. [Scan](../engine/05-scan.md), [aggregation](../engine/07-aggregate.md), [kernels](../../../crates/brew-functions/src/aggregate/aggregate.rs)

A dictionary-code path requires stable identity and equality semantics across all combined inputs. Local codes need reconciliation when dictionaries differ. Ordering on codes needs an order-preserving domain or an explicit mapping; equality support alone does not establish it.

A run aggregate must account for selected rows and validity within a run. A compressed-string comparison needs a proof for that operation and symbol table; compressed equality or prefix support does not imply arbitrary SQL string operations are safe on bytes.

When a form is unsupported, decode into the general path. Compare results, nulls and errors as well as speed. [Representation negotiation](10-physical-planning.md#104-layout-requirements)

## 17.3 Prepared and fused expressions

Prepared expressions retain setup and recipes so lookup or comparison work is not rebuilt per row. Fused paths cover eligible shapes while general evaluation remains available. These vectorized mechanisms are distinct from the compiled engine's QIR interpreter. [Expressions](../engine/04-expressions.md), [prepared](../../../crates/brew-expr/src/executor/program.rs), [fusion](../../../crates/brew-expr/src/executor/fused.rs)

Generalize a specialization by its semantic shape and supported types, not by a benchmark query's identity. Preserve numeric widths, rounding, overflow and volatile evaluation requirements.

## 17.4 Compiled tiers

The engine setting selects `vectorized` or `compiled`. The compiled route has `qc_tier` choices `auto`, `interp`, `clif` and `direct`. Direct requires x86-64; Cranelift requires its build feature. Auto chooses among available backends. Unsupported plan lowering returns to vectorized execution; backend-specific fallback also has its own coverage. [Settings](../../../crates/brew-engine/src/settings.rs), [tier admission](../../../crates/brew-exec-compiled/src/driver/tier.rs)

This replaces the September proposal that treated the single-pass backend as speculative and Cranelift as the only planned compiler. The compiled QIR interpreter, vectorized execution and fused vector kernels are separate paths, not interchangeable tier names.

Morsel-boundary switching uses the compiled engine's state ABI and controls. Do not claim an always-on asynchronous promotion policy from the existence of a switching test mode. [Tier implementation](../../../crates/brew-exec-compiled/src/driver/tier.rs), [compiler design](../compiler/00-README.md)

## 17.5 Runtime selection

Selection density, actual code width, validity, probe match density and partition size can select an instruction sequence without changing query semantics. Physical layout or completed build cardinality can also become known after planning, so the old list of exactly five legitimate runtime tests is not a universal restriction.

Compaction's gauge can measure copy cost per instance. The implemented registry does not thereby become a learned join-order selector or a complete automatic strategy tuner. [Runtime controls](09-runtime-filters-and-adaptivity.md), [compaction](../../../crates/brew-pipeline/src/compact.rs)

## 17.6 Verification and priority

Compare supported engines and backends, forms, strategies and worker counts with deliberate admission checks. Keep floating-point determinism qualifications explicit; do not allow reassociation or fused operations to change results merely because code is generated.

Measure compile and setup time as part of client latency. Encoded execution, fusion and compilation interact, so a fixed-layout paper ablation does not establish a universal ordering of their value. Prioritize measured bottlenecks and keep the before/after conditions. [Research limits](15-research-and-design.md), [verification](12-explain-and-testing.md)
