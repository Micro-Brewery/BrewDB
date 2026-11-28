# Front end and query routing

## 01.1 Statement path

SQL passes through parsing, binding, mandatory correlation lowering, optimization and execution construction. `Database` also handles transaction state, settings, non-relational statements and result formatting. Syntax acceptance does not establish support for every bound or executable shape. [Database](../../../crates/brew-engine/src/embedding.rs), [parser](../../../crates/brew-parser/src/lib.rs)

The selected dialect affects parsing, names and functions. Reproductions include dialect and session settings. Use the repository's grammar pin and compatibility configuration instead of the September alpha reference formerly hardcoded here. [Compatibility](../12-duckdb-compat.md)

## 01.2 Binding

`brew-bind` resolves schemas, names, types, overloads and casts and constructs typed expressions and relational nodes. Subqueries, windows and CTEs are implemented; former claims that none bind are obsolete. Support remains shape-dependent. [Binder](../../../crates/brew-bind/src/binder.rs), [expressions](../../../crates/brew-bind/src/expr.rs)

A correlated subquery can introduce `DependentJoin`. Mandatory lowering must eliminate supported dependencies before execution. [Subquery lowering](05-subquery-unnesting.md)

`Get` carries its projected columns. The binder can initially expose columns that pruning later removes; a wide schema does not require decoding every base column. Bindings must be rewritten when outputs are narrowed. [Pruning](../../../crates/brew-optimizer/src/columns.rs)

## 01.3 Engine routing

The default `engine` setting is `vectorized`. This path builds `brew-pipeline` sources, streams, sinks and dependencies through `brew-exec`.

`SET engine = 'compiled'` selects the compiler for supported plans. Physical lowering and generation may decline unsupported nodes, types or expressions, and the router then uses vectorized execution. A successful result with this setting alone does not prove compiled coverage. [Settings](../../../crates/brew-engine/src/settings.rs), [compiler admission](../../../crates/brew-qc-plan/src/lib.rs), [driver](../../../crates/brew-qc/src/lib.rs)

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
