# Expressions

## 4.1 Execution boundaries

Binding produces typed expressions in the plan arena. `BoundSchema` pairs each output field with its query-local `ColumnBinding`. A downstream expression resolves that binding to a chunk position, even when both sides of a join use the same column name. The vectorized executor prepares expressions when it builds an operator, shares the prepared program across instances, and gives each instance its own scratch. [BoundSchema](../../../crates/brew-expr/src/bound/schema.rs), [prepared evaluation](../../../crates/brew-expr/src/executor/program.rs)

## 4.2 Prepared programs

`ExpressionExecutor` stores a postorder array of steps, resolved column positions, result types and prepared function recipes. Evaluation walks that array over a chunk. Constants and column references can be read directly, while computed steps retain intermediate vectors in `ExpressionState`. This removes repeated binding work from the batch loop. [ExpressionExecutor and ExpressionState](../../../crates/brew-expr/src/executor/program.rs)

The general evaluator in `executor/eval.rs` handles the plan's expression tree and supplies a correctness reference. The `predicate` module evaluates comparisons, boolean logic and membership, and turns boolean results into selected rows. Numeric conversion, vector layout and fallback counts live in `number`, `shape` and `fallback`. Unsupported combinations enter general value evaluation and increment fallback counters. [General evaluator](../../../crates/brew-expr/src/executor/eval.rs), [predicate evaluation](../../../crates/brew-expr/src/predicate/mod.rs)

## 4.3 Function preparation

The [execution input](../../../crates/brew-expr/src/executor/calls.rs) uses `FunctionProvider` to obtain cast, lambda and scalar implementations from the function library. Registered calls retain their bound implementations and batch checks. Internal calls use the same scalar step with a prepared implementation.

Function recipes retain expensive query-constant setup, including regular-expression compilation, membership lookup and prepared comparisons. A dictionary input may evaluate a function on distinct values before mapping through its codes when the function and representation permit it. Function binding and runtime dispatch are separate stages. [Recipes](../../../crates/brew-functions/src/scalar/prepare.rs), [regex kernels](../../../crates/brew-functions/src/scalar/regexp.rs), [function catalog](../../../crates/brew-functions/src/lib.rs)

## 4.4 Selected rows

Prepared predicates refine a selection and combine tests over the same input. Conjunction and disjunction respect SQL null and error behavior. `CASE` evaluates each branch over its selected rows and restricts gathered columns to the branch's dependencies. These rules matter for expressions whose unused rows would otherwise produce errors. [Prepared selections and branches](../../../crates/brew-expr/src/executor/program.rs), [row selection](../../../crates/brew-expr/src/predicate/select.rs)

## 4.5 Predicate order

The optimizer orders eligible filter conjuncts using selectivity and evaluation cost. The scan can apply native tests, graph-derived restrictions and prepared predicates at different points in a read. Runtime measurements also influence selected scan algorithms. [Conjunct ordering](../../../crates/brew-logical-planner/src/optimizer/reorder.rs), [scan predicates](../../../crates/brew-exec-vectorized/src/scan/source.rs), [adaptivity](12-adaptivity.md)

## 4.6 Fused arithmetic

`Fused` recognizes eligible signed and decimal arithmetic chains and evaluates them in a specialized loop. This reduces passes over intermediate vectors while retaining overflow, type and null rules. The prepared evaluator uses the general path when a chain falls outside the recognized shape. [Fused evaluator](../../../crates/brew-expr/src/executor/fused.rs), [prepared integration](../../../crates/brew-expr/src/executor/program.rs)

## 4.7 Query compilation

`SET engine = 'compiled'` invokes the query compiler for supported plans. Its stages are translation of the shared physical plan, pipeline construction, QIR generation, lowering and execution through a runtime ABI. A refusal at the planning boundary returns execution to the vectorized engine. Exact native summary paths can answer before compilation is needed. [Engine selection](../../../crates/brew-engine/src/query.rs), [compiler driver](../../../crates/brew-exec-compiled/src/lib.rs)

| `qc_tier` | Current behavior |
| --- | --- |
| `interp` | QIR interpreter |
| `direct` | Single-pass machine-code backend on x86-64, with interpreter fallback |
| `clif` | Cranelift backend when built with `qc-clif`, with interpreter fallback |
| `auto` | Available backend and input-size policy, with eligible promotion to Cranelift |

Compilation is deferred until a pipeline starts. Compiled and interpreted functions share runtime state, allowing test-directed switching at morsel boundaries through `qc_switch`. The vectorized engine is the default session choice. [Tier policy](../../../crates/brew-exec-compiled/src/driver/tier.rs), [settings defaults](../../../crates/brew-engine/src/settings.rs), [original compiler design](../compiler/00-README.md)

## 4.8 Verification

Expression tests exercise prepared and general evaluation, selected branches, casts, nulls and encoded inputs. Compiler tests compare backends and forced tier transitions. SQL compatibility uses the sibling corpus described in [measurement](13-measurement.md#139-compatibility). [Prepared tests](../../../crates/brew-physical-planner/tests/prepared.rs), [compiler tests](../../../crates/brew-exec-compiled/tests/driver.rs)
