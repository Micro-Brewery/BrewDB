# Front end and query routing

## 01.1 Statement path

SQL passes through parsing, binding, mandatory correlation lowering, optimization and execution construction. `Database` also handles transaction state, settings, non-relational statements and result formatting. Syntax acceptance does not establish support for every bound or executable shape. [Database](../../../crates/brew-engine/src/embedding.rs), [parser](../../../crates/brew-parser/src/lib.rs)

The selected dialect affects parsing, names and functions. Reproductions include dialect and session settings. Record the [grammar pin](../../../crates/brew-parser-duckdb/grammar/VENDOR) and [compatibility harness configuration](../testing/14-brewdb-compat.md#current-harness-integration).

## 01.2 Binding

[Binder::bind](../../../crates/brew-logical-planner/src/bind/statement.rs) accepts a `StatementContext` and a parsed statement. The context borrows a [binding environment](../../../crates/brew-logical-planner/src/bind/host.rs) and statement parameters. The binder resolves names, types, [overloads](../functions/22-function-registry.md) and casts. It constructs [expressions](../../../crates/brew-logical-planner/src/bind/expr.rs) and [logical operators](../operators/33-logical-operator-contract.md).

A correlated subquery can introduce `DependentJoin`. Mandatory lowering must eliminate supported dependencies before execution. [Subquery lowering](05-subquery-unnesting.md)

`TableScan` carries its projected columns. The binder can initially expose columns that pruning later removes; a wide schema does not require decoding every base column. Bindings must be rewritten when outputs are narrowed. [Pruning](../../../crates/brew-logical-planner/src/optimizer/columns.rs)

## 01.3 Engine routing

The default `engine` setting is `vectorized`. The [builder](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs) connects prepared physical states into pipelines.

`SET engine = 'compiled'` requests compiled execution. The [engine](../../../crates/brew-engine/src/execution.rs) calls the same [physical planner](10-physical-planning.md) and passes the result to [compiled lowering](../../../crates/brew-exec-compiled/src/plan/mod.rs). A refusal before execution permits vectorized fallback.

## 01.4 Failure attribution

| Symptom | Evidence |
| --- | --- |
| Syntax rejection | Dialect, grammar revision, parser transform |
| Name, type or overload rejection | Binder and catalog |
| Unsupported correlated shape | Mandatory lowering and its refusal |
| Wrong answer after rewriting | Before/after plan, pass and rule controls |
| Slow accepted query | Estimates, order, filters, physical path and operator counters |
| Compiled setting uses vectorized execution | Compiler refusal and actual engine |

A pass must not conceal a binding error. Compiler fallback must not be counted as compiled support. Compatibility checks SQL behavior across the whole path; plan validation checks internal structure. Both are needed for a semantic change.
