# BrewDB

BrewDB 面向通用 OLAP 和 AI Agent 可观测性，目标是构建支持单机和分布式部署的实时列式分析数据库。在持续写入的同时，用户应能用 SQL 对最新提交的数据做大规模聚合，也能按 trace 还原一次 Agent 运行的完整调用链。

**单机查询性能目标是达到 DuckDB 的至少 10 倍（≥10×），尚未验证。**

本分支的重写工作处于设计阶段，尚无可运行的实现。详见[产品定位与设计目标（L0）](docs/zh/arch/goal.md)（[English](docs/en/arch/goal.md)）。

[Apache-2.0](LICENSE-APACHE)
