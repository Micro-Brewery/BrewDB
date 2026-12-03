# Common logical operator contract

`brew-plan::LogicalOperator` represents one bound logical relation. The 26 built-in relation types live in `brew-plan::operators` and implement the same contract. `Plan::node` and `node_mut` return trait references; constructing a built-in relation supplies its concrete type. The former closed `Node` enum is removed. `brew-expr` still owns bound expressions and their arena.

The contract covers input arity and positions, the producer binding index, output bindings and logical types, expression roots and their evaluation scope, semantic validation, input/expression replacement, equality and EXPLAIN arguments. Concrete type identity is used for semantic rules. The printable keyword is a diagnostic name.

`NodeRef` identifies an entry in the plan's identity table. That entry resolves to a slot in a contiguous pool of one concrete operator type. Arena cloning copies the identity table and type pools. Owned snapshots are temporary trait objects used when a rewrite also needs the expression pools; insertion moves their concrete value into the relevant pool. Replacing an operator retains its identity and source span, drops the old value and reuses freed slots. Stored operators do not require one Box or Arc allocation per node.

`arity` and `input` permit relations with more than two inputs. The `inputs()` iterator snapshots the identities, allowing a recursive walk to modify the plan. Unary and binary relations use inline iterator storage; wider extension relations keep a tail list. Inputs retain semantic order and must point backwards in the arena.

Expression roots carry Scalar, Aggregate or Window scope. Operators supply roots to common column traversal, nested-call validation and expression rewrites. Unchanged list and sort-key slices are retained. The plan continues to own expression values, types, names, function leases and source ranges. A rewrite must preserve expression types and scope and validate its result.

`output_columns` describes every output binding and logical type in order. Semi and anti joins return the kept side; other join shapes retain the corresponding combined layout. Optimizer rules can retain stricter eligibility policies when reproducing an output as a projection. Such a policy does not redefine the schema contract.

Common optimization and diagnostics accept extension relations. Unknown relations form an opaque boundary for filter movement and input-layout pruning. Their expression roots can still be rewritten, their output bindings remain visible, and cardinality and uniqueness start unknown. Row identity is unproved. No optimizer may infer a property from a printable name. A semantic rule may establish an additional proof for a concrete type.

`Plan::validate` checks expression ownership, logical-stage references and backwards input topology, calls each operator's validator and checks aggregate/window placement through the expression contract. An extension supplies its own field and semantic checks. Built-in validators retain the pool, type and scope checks of their former enum variants.

The common printer asks each operator for its own arguments and walks its inputs. Built-in dumps retain their round-trip format; new textual syntax needs corresponding parser support. PostgreSQL-format EXPLAIN represents an extension as Custom Scan and records its operator name. Execution still requires a matching physical-planning and backend implementation; a logical trait implementation alone supplies no execution algorithm.

Tests exercise a relation outside the built-in type list through full optimization, constant folding, opaque filter/layout boundaries, idempotence and both EXPLAIN forms. Other tests cover arbitrary input arity, clone isolation, source ranges, validation failures, full join bindings and bounded slot reuse. The existing row-id gate discovers the 26 exported built-ins and requires an analysis and test for each.

The final runtime candidate passes the complete correctness gate. Both execution-request paths have paired ClickBench and TPC-H measurements, with all query medians, IQRs and remaining positive differences recorded in [the validation report](perf/201-logical-operator-contract.md). [Plan representation](planner/02-what-a-plan-is.md) describes the surrounding layers.
