# Common physical operator contract

PhysicalOperator is the object-safe contract for shared physical descriptions. Scan, Filter and Project each implement it. Plans and replacement methods use `Arc<dyn PhysicalOperator>` directly. Operator retains the originating logical node identity. PhysicalPlan keeps a compact, topologically ordered arena; input indices belong to that plan, not to a global query namespace. Cloning a plan shares immutable descriptions, not mutable execution state.

The contract exposes name, input nodes, output Schema, provided Properties and expression roots, plus node-specific validation and input/expression replacement. Backend lookup uses the concrete Rust type identity; diagnostic names are not registration keys. Built-in and custom nodes use the same contract. The old closed PhysicalNode enum and its validation/explain/lowering matches are removed.

PhysicalPlan validates backwards-only input references, root reachability and each node's semantic invariants. Rewrites rebuild children before parents, rebind input slots against changed layouts and validate the result. Expressions remain in the original ExprAccess owner and retain their types, pools, function leases and parameter tracking. ExpressionBinder is only a coarse object-safe adapter for binding, types and slot validation because ExprAccess has generic visitors; it is not a second expression arena or evaluator.

A scan owns evaluation of its fused predicate. Its Filter marker exposes no independently evaluated expression roots, preventing a rewrite from applying twice. Replacing the scan predicate invalidates old zone bounds, LIKE needles, complete-predicate tests and conjunct proofs; the marker follows the new predicate. Stream filters and projections bind against their particular input layout. Expression replacements with wrong types or unchanged stale bindings are rejected.

Provided properties currently include proved finite output versus Unknown. Filters and projections inherit and verify this proof. Ordering, partitioning and richer required/provided rules remain with R20D/R21; Unknown does not promise a property.

Each backend has an OperatorRegistry of preparation handlers keyed by concrete node type. Duplicate registrations fail. The vectorized backend installs Scan, Filter and Project handlers once, validates handler coverage for the entire physical plan, then prepares inputs in topology order. An unregistered node fails before any runtime scan preparation. A shared input needing multiple consumers requires an explicit materialization operator and is conservatively rejected before preparation by the current backend. The plan representation itself permits acyclic multiple inputs; execution support is added with the corresponding families.

Preparation consumes the selected nodes into the existing Source/Stream/Sink and Prepared/Step implementation. Type lookup and trait calls are per physical node during planning/preparation, not per row. Scan resources stay in the temporary catalog adapter; SourceId stays preparation-context local. Public extension assembly remains R21, compiled consumption remains R22 and provider/snapshot ownership remains R12 onward.

Tests register a new TakeFirst node with a real existing Limit stream without modifying the core dispatcher. The same physical plan prepares and executes twice, each returning its own first row. Missing registration is rejected before the scan factory runs; duplicates fail. Other tests cover generic layout rewrites and slot rebinding, fused proof invalidation and predicate type checking, stale layouts, invalid topology and root reachability.

The complete local gate, all paired benchmark results and remaining timing uncertainty are recorded in [physical operator measurements](perf/199-physical-operator-contract.md). No new harness is introduced.

The generation-module layout, direct PhysicalOperator interfaces and current-candidate validation are recorded in [physical generation measurements](perf/200-physical-generation-modules.md).
