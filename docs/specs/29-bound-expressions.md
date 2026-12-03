# Bound expressions

`brew-expr::bound` owns the bound expression representation, its arena and the read contract used by expression consumers. `brew-plan` embeds that arena and owns relational nodes, schemas, statistics and node validation. The existing expression names remain available through `brew-plan` re-exports.

## Representation and ownership

`Expr`, `ColumnBinding`, comparison and conjunction operators, `Arm` and `SortKey` are defined below the relational plan. `ExprRef`, `StrRef` and `ValueRef` retain their `u32` representation. `Slice` names a contiguous run in a pool selected by its containing field.

`ExprArena` owns expressions, parallel logical types and source spans, constants, interned strings, expression and name lists, ordering keys, CASE arms, bound function leases and the selected registry version. Relational nodes use these same string and list pools. There is one representation and one set of indices; embedding an arena adds no tree conversion, reference renumbering or per-expression allocation.

Cloning preserves pool indices and clones the existing bound function leases. Constants remain mutable through `set_value`, as required by prepared parameter rebinding. Compiled expression representations and lowering remain in their existing compiler modules.

## Read access

`ExprAccess` borrows expression data, types, spans, constants, names, lists and bound functions from an owner. Its operand traversal, column and lambda parameter discovery, and structural comparison work without importing `Plan`. Both `ExprArena` and `Plan` implement it. Production callers through the retained Plan methods use these shared implementations with static dispatch.

The Plan adapter retains prepared parameter read tracking. Reading a parameter constant through `ExprAccess::value`, including during structural comparison, marks the watched plan as dependent on that value. Merely validating the constant's type does not consume its value. Consumers must read constants through their owner rather than bypassing that behavior.

`string` retains the existing builtin lowering spelling where a bound implementation supplies one; `function` retrieves the retained implementation lease. This extraction preserves existing identity and display behavior. Function definition, return-field inference and shared constant/property traversal use this access contract; [shared function contracts](30-function-contracts.md) specify their separate function namespace.

## Validation and relational boundaries

`ExprArena::validate` checks parallel pool alignment, constant types, backward expression references and expression-local list/type constraints. A typed NULL may take its type from context. `Plan::validate` invokes that validation and checks relational references, schemas and aggregate/window placement. Text parsing, printing and node traversal remain in `brew-plan`.

A standalone arena can therefore represent and inspect an expression without constructing a relational plan. It does not resolve column scopes or make a window function executable by itself; those decisions require the owning plan and executor.

## Physical input binding

The same Expr enum includes Input(u32), an operator-scoped column position in a physical input batch. Logical ColumnBinding references and executable slots are different stages of the same representation. Plan::validate_logical_expressions rejects stored physical slots in constant time, including in release optimization entry points; ExprArena alone does not establish an input scope.

The initial physical planner resolves column leaves through InputBindings/InputExpressions views. All other reads still pass through the original ExprAccess owner, preserving types, spans, pools, selected function leases and parameter-read tracking. The logical arena stays available for prepared statements, cache validation and EXPLAIN. Backend Prepared/Step and compiler IR remain private execution representations. [Physical planning](31-physical-scan-filter-project.md) specifies layout validation and migration coverage.

## Validation evidence

[Ownership measurements](perf/196-bound-expression-ownership.md) record the complete regression, both requested execution modes, original-prefix controls and remaining positive performance residuals.
