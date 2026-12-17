# Changelog

## 0.12.17

### Breaking changes for Rust integrations

- `brew-parser` now provides the shared SQL AST and dialect interfaces. Use
  `brew-parser-duckdb` or `brew-parser-pg` for the corresponding SQL grammar.
- `brew-logical-planner` brings together binding, logical plans and optimization
  from `brew-bind`, `brew-plan` and `brew-optimizer`. Use `Binder::bind` for
  parsed statements and `brew-physical-planner` for physical planning.
- Import `BoundSchema` and `ColumnBinding` from `brew-expr`.
