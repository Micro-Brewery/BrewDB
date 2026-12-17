# Bound expressions

[brew-expr](../../../crates/brew-expr/src/bound/mod.rs) owns the expression types, arena, access traits, column bindings and `BoundSchema`. The [logical plan](../../../crates/brew-logical-planner/src/plan/plan.rs) embeds the arena and owns relational nodes, their output layouts, annotations and validation.

## Representation and ownership

Each built-in shape implements [Expression](../../../crates/brew-expr/src/bound/expression.rs) and calls the appropriate `BoundExprVisitor` method. Extension expressions use `visit_extension`. An `ExprRef` identifies an expression in the [arena](../../../crates/brew-expr/src/bound/arena.rs), which stores concrete types in separate pools. A `Slice` names a run in the list pool selected by its containing field.

The arena also retains logical types, source spans, constants, strings, expression and name lists, ordering keys, CASE arms, function leases and the selected registry version. Relational nodes share those pools.

Cloning preserves pool indices and clones the existing bound function leases. Constants remain mutable through `set_value`, as required by prepared parameter rebinding. Compiled expression representations and lowering remain in their existing compiler modules.

## Read access

`ExprAccess` borrows expression data, types, spans, constants, names, lists and bound functions from an owner. Its operand traversal, column and lambda parameter discovery, and structural comparison work without importing `Plan`. Both `ExprArena` and `Plan` implement it. Production callers through the retained Plan methods use these shared implementations with static dispatch.

The Plan adapter retains prepared parameter read tracking. Reading a parameter constant through `ExprAccess::value`, including during structural comparison, marks the watched plan as dependent on that value. Merely validating the constant's type does not consume its value. Consumers must read constants through their owner rather than bypassing that behavior.

`string` retains the existing builtin lowering spelling where a bound implementation supplies one; `function` retrieves the retained implementation lease. This extraction preserves existing identity and display behavior. Function definition, return-field inference and shared constant/property traversal use this access contract; [shared function contracts](../functions/30-function-contracts.md) specify their separate function namespace.

## Validation and relational boundaries

`ExprArena::validate` checks parallel pool alignment, constant types, backward expression references and expression-local list/type constraints. A typed NULL may take its type from context. `Plan::validate` invokes that validation and checks relational references, schemas and aggregate/window placement. Text parsing, printing and node traversal remain in the [logical plan module](../../../crates/brew-logical-planner/src/plan/mod.rs).

A standalone arena can therefore represent and inspect an expression without constructing a relational plan. It does not resolve column scopes or make a window function executable by itself; those decisions require the owning plan and executor.

## Physical input binding

A `ColumnExpr` names a producer and output column. An `InputExpr` names a slot in one operator’s input batch. `Plan::validate_logical_expressions` checks the arena flag in constant time and rejects any stored physical slot, including unreachable expressions.

[InputBindings](../../../crates/brew-expr/src/executor/expressions.rs) resolves column leaves against a [BoundSchema](../../../crates/brew-expr/src/bound/schema.rs). The resulting `InputExpressions` view delegates other reads to the original owner, retaining parameter tracking and function leases. Two operators can bind the same expression to different layouts without changing the logical plan. See [physical planning](../operators/31-physical-scan-filter-project.md) for layout validation and [expression execution](../engine/04-expressions.md) for worker-local state.

## Validation evidence

[Expression tests](../../../crates/brew-expr/tests/expression_contract.rs) exercise the expression contract. [Plan access tests](../../../crates/brew-logical-planner/tests/plan_expression_access.rs) cover plan-owned values and parameter tracking. [Ownership measurements](../perf/196-bound-expression-ownership.md) record the earlier migration and performance results.
