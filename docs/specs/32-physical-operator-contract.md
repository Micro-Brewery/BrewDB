# Executable physical operator contract

PhysicalOperator is the object-safe contract for reusable physical operators. Scan, Filter and Project implement both this contract and their pipeline execution roles. A PhysicalPlan holds Arc<dyn PhysicalOperator> in child-before-parent order. Operator retains the originating logical identity; input indices are local to the plan. Cloning the plan shares immutable configuration. Execution state is created separately for every run.

## Planning and replacement

The contract exposes name, input indices, output Schema, provided Properties, expression roots, node-specific validation and input/expression replacement. PhysicalPlan checks backwards-only references and root reachability. Rewrites rebuild children before parents, rebind inputs and validate each replacement. Expressions stay in the original ExprAccess owner with their types, pools, function leases and parameter tracking. InputBindings provides operator-scoped execution slots over that owner. ExpressionBinder adapts generic expression access for object-safe validation; it does not introduce another expression arena.

A Scan owns a fused predicate. The corresponding Filter marker exposes no independently evaluated expression roots and contributes no second stream. Replacing the scan predicate invalidates old bounds, LIKE needles, complete-predicate tests and conjunct proofs. Its marker follows that predicate. Stream filters and projects validate bindings against their actual input layouts. Finite output versus Unknown remains the currently implemented property; richer ordering and partitioning rules belong to later family migrations.

## Executing the same operator

execution_kind declares the supported pipeline role before any execution resources open. create_execution takes an Arc clone of the same operator and prepares its role with fresh state. The vectorized pipeline_builder admits the entire plan, then connects those roles in topology order. There is no concrete-type preparation registry or conversion into matching VectorizedScan, VectorizedFilter or VectorizedProject classes.

SourceOperator and StreamOperator in brew-pipeline express typed execution behavior with explicit state. SourceBinding and StreamBinding pair the existing operator Arc with that state and expose the existing driver protocols. They contain no relation inputs, algorithm selection or second operator tree. Source state may borrow a provider cursor; stream state holds a prepared program and session policy, while worker-local state holds scratch, compaction gauges and deferred errors. ExecutionKind and ExecutionRole enumerate protocols, not physical operator types.

Filter and Project contain their batch implementations in their own source modules. Prepared/Step and the private decimal-fusion, lambda and expression-evaluation implementations live in brew-physical-plan. Existing brew_exec public paths re-export the same implementations. Projection retains PostgreSQL rows-before-error behavior and Progress::Again. BoundExpr remains the common expression vocabulary; no public PhysicalExpr hierarchy is added.

Physical Scan implements the source role. A ScanProvider opens a fresh ScanCursor, whose native implementation owns decoding, stripe selection, cursor progress, fused predicate fast paths and late materialization. That native cursor implements storage access rather than a pipeline Source or a relation node. Native/catalog dependencies stay outside brew-physical-plan. SourceId remains local to resolution/preparation and is not a persistent snapshot identity. Lazy dictionary, probe and stripe initialization still occurs after pipeline dependencies finish.

## Pipeline construction and execution

brew-exec::build::pipeline_builder connects selected physical operators and preserves Shape/Counters identities, including absorbed predicates. The current supported plan contains a zero-input source and unary streams or fused markers. Shared inputs needing materialization are rejected before any cursor opens. The plan representation permits acyclic multi-input nodes; executable join/fetch, aggregate and sort/window families add their real roles and dependencies in R20B-R20E.

brew-pipeline::Executor owns one execution's ordered pipelines, driver counters and execution statistics. Construction checks that dependencies precede consumers and that every pipeline has a driver counter. run and run_loading retain the existing lease, width and finalization policies. run_on executes nested work on an existing Lease. Failure or cancellation stops successors. Query retains result/schema/streaming-reader responsibilities and delegates driving. The database still owns the existing Pool; this change adds no thread pool or resource root. Ready queues and Blocked park/wake remain R31.

Watched measures both concrete and erased roles. Its erased-stream adapter preserves worker state and resume accounting. Instrumentation stays outside the operator's batch algorithms.

## Remaining migration boundaries

The old logical builder remains for unmigrated families. Its legacy_execution adapter prepares the same concrete Filter and Project implementations for lambda and unsupported parent scopes. The compiled pruning-only scan handoff retains its deliberate pruning-without-predicate behavior. The temporary logical compaction-pass policy is shared until physical-family migration replaces it. These adapters do not contain a second set of Scan/Filter/Project batch algorithms.

Other physical families remain R20B-R20E, public extension assembly and richer properties R21, common compiled consumption R22, provider snapshots R12 and shared scan preparation R26A. The existing compiled representation and JIT ABI are retained. The generic preparation-handler registry is removed; an extension implements PhysicalOperator and its execution role directly, or returns an unsupported-role error during admission.

Validation covers the normal execution entry, repeated and concurrent execution of the same Scan/Project/stream-Filter plan, retention of the original operator Arcs, direct execution of a custom operator, rejection before cursor opening, resume metrics, dependency order, failure propagation and nested leases. Complete correctness and performance evidence is recorded in [the executable-operator measurements](perf/203-executable-physical-operators.md). Earlier [contract](perf/199-physical-operator-contract.md) and [generation-module](perf/200-physical-generation-modules.md) measurements describe their historical candidates.
