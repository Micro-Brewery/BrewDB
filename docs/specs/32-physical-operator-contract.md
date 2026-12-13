# Executable physical operator contract

PhysicalOperator is the object-safe contract for reusable physical operators in brew-execution-common. Physical planning, concrete operators, execution state and the common pipeline machinery have separate modules in this crate. PhysicalPlan holds Arc<dyn PhysicalOperator> in child-before-parent order. Operator retains the originating logical identity; input indices are local to the plan. Cloning the plan shares immutable configuration. Execution state is created separately for every run.

## Planning and replacement

The contract exposes name, input indices, output Schema, provided Properties, expression roots, node-specific validation and input/expression replacement. PhysicalPlan checks backwards-only references and root reachability. Rewrites rebuild children before parents, rebind inputs and validate each replacement. Expressions stay in the original ExprAccess owner with their types, pools, function leases and parameter tracking. InputBindings provides operator-scoped execution slots over that owner. ExpressionBinder adapts generic expression access for object-safe validation; it does not introduce another expression arena.

A Scan owns a fused predicate. The corresponding Filter marker exposes no independently evaluated expression roots and contributes no second stream. Replacing the scan predicate invalidates old bounds, LIKE needles, complete-predicate tests and conjunct proofs. Its marker follows that predicate. Stream filters and projects validate bindings against their actual input layouts. Finite output versus Unknown remains the currently implemented property; richer ordering and partitioning rules belong to later family migrations.

## Executing the same operator

execution_capabilities declares SOURCE, STREAM, SINK or PASS_THROUGH before resources open. Capabilities can be combined; the current builder rejects combinations requiring unsupported pipeline splitting during admission. OperatorStates describes the prepared shared source/operator/sink states and must match the declaration. The vectorized pipeline_builder admits the entire plan, then prepares states in topology order.

create_state receives an Arc clone of the original operator and a PrepareContext containing existing borrowed execution resources and session policy. FilterState and ProjectState retain that Arc and execute its concrete batch methods. Prepared programs belong to one execution; Filtering and Projecting contain worker-local scratch, compaction and deferred errors. OperatorState erases local state once per worker and records resume accounting. No state allocation or Arc cloning is added per batch. GlobalSourceState, GlobalOperatorState and GlobalSinkState are the driver's calls into one execution's shared state, without another relation tree. Global means shared within this execution, not across queries. The duplicate SourceOperator/StreamOperator and their operator-state binding adapters are removed. Typed Stream/Sink protocols for unmigrated families remain explicitly in legacy until those families migrate.

Filter and Project contain their batch implementations in their own source modules. Prepared/Step and private decimal fusion, lambda and expression evaluation live in common. Existing brew_exec public paths re-export the same implementations. Projection retains PostgreSQL rows-before-error behavior and Progress::Again. BoundExpr remains the common expression vocabulary; no public PhysicalExpr hierarchy is added.

ScanState retains the original TableScan Arc and a fresh ScanCursor with its actual borrowing lifetime. The vectorized builder prepares the cursor after admission. Catalog scans resolve the execution snapshot. Bound table functions open a scanner for the current execution. The Cask cursor owns decoding, stripe selection, progress, fused reads and late materialization. Dictionary and probe initialization stays lazy until dependencies finish. See [Table functions and scans](34-table-functions-and-scans.md) for source selection and cursor lifetimes.

`plan_physical` dispatches to separate modules for table scans, table functions, filters and projects. It consumes the logical optimizer's scan requests and reuses `optimizer::bounds` for physical pruning and fusion. Execution adapters supply the storage resources.

## Pipeline construction and execution

brew-exec::build::pipeline_builder connects selected physical operators and preserves Shape/Counters identities, including absorbed predicates. The current supported plan contains a zero-input source and unary streams or fused markers. Shared inputs needing materialization are rejected before any cursor opens. The plan representation permits acyclic multi-input nodes; executable join/fetch, aggregate and sort/window families add their real roles and dependencies in R20B-R20E.

brew_execution_common::Executor owns one execution's ordered pipelines, driver counters and execution statistics. Construction checks that dependencies precede consumers and that every pipeline has a driver counter. run and run_loading retain the existing lease, width and finalization policies. run_on executes nested work on an existing Lease. Failure or cancellation stops successors. Query retains result/schema/streaming-reader responsibilities and delegates driving. The database still owns Memory, Pool and PagePool; Budget/Execution are borrowed views. Ready queues and Blocked park/wake remain R31.

Watched measures typed legacy operators and source states. watch_stream instruments erased shared state directly, retaining its concrete worker state and resume accounting without a nested Any wrapper. Instrumentation stays outside batch algorithms.

## Remaining migration boundaries

The old logical builder remains for unmigrated families. Its legacy_execution adapter prepares the same concrete Filter and Project implementations for lambda and unsupported parent scopes. The compiled pruning-only scan handoff retains its deliberate pruning-without-predicate behavior. The temporary logical compaction-pass policy is shared until physical-family migration replaces it. These adapters do not contain a second set of Scan/Filter/Project batch algorithms.

Other physical families remain R20B-R20E, public extension assembly and richer properties R21, common compiled consumption R22, provider snapshots R12 and shared scan preparation R26A. Compiled consumers use common components at their existing fusion granularity; shared ownership does not impose a vectorized driver call per physical node. Compiled lowering still consumes its existing representation and scan bridge. The JIT ABI is unchanged. Extensions implement PhysicalOperator and their own execution state, or return an unsupported-capability error during admission.

Validation covers the normal execution entry, repeated and concurrent execution of the same plan, original operator Arc retention, custom operators, rejection before cursor opening, unsupported combined capabilities, state mismatch, resume metrics, dependency order, failure propagation and nested leases. Full regression and performance evidence is recorded in [shared execution measurements](perf/204-shared-execution-common.md), including q15 variability in both measured binaries. [Executable-operator measurements](perf/203-executable-physical-operators.md) describe the predecessor.
