# BrewDB

BrewDB 的目标是构建面向通用 OLAP 和 AI Agent 可观测性的实时列式分析数据库。第一阶段聚焦单机，以独立数据库服务运行。在持续写入的同时，用户应能用 SQL 对最新提交的数据做大规模聚合，也能按 trace 还原一次 Agent 运行的完整调用链。

**在相同硬件、数据和测试条件下，BrewDB 的单机查询性能目标是达到 DuckDB 的至少 10 倍（≥10×），尚未验证。** 相对 BrewDB 原 `main`，TPC-H 和 ClickBench 的任何单题都不允许出现可重复的性能回退。

分析 SQL 以固定版本的 DuckDB 为兼容性对照，首版只声明经验证的兼容范围。分布式执行留作后续扩展。

本分支的重写工作处于设计阶段，尚无可运行的实现。详见[产品定位与设计目标（L0）](docs/zh/arch/goal.md)（[English](docs/en/arch/goal.md)）和[总体架构（L1）](docs/zh/arch/architecture.md)（[English](docs/en/arch/architecture.md)）。

[Apache-2.0](LICENSE-APACHE)
