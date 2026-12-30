# BrewDB 查询引擎、优化器、重算子执行与外部格式详细设计

中文 · [English](../../en/design/query-engine.md)

> **架构基线**　BrewDB 查询引擎全面运行在统一对象存储原生（Object-Native）Cellar 底座之上（对齐 Cayenne 设计）：零外部元数据数据库，无独立热写日志层，所有读路径直接对接每表确认的 Head Log 视图（`S`/`G`/`T`）、不可变 `.vortex` 文件、对象/内联 Deletion Vector、写节点 Mem-tier 与 Head Log 内联小写入，以及 4 KiB 对齐的全表主键 LSM-SST（`primary_key_lsm_v1`）。单表事务经单条原子 Head 记录满足读依赖写可串行化（不变量 I12）；跨表事务经 2PC 保证**写侧原子提交（全有或全无，不变量 I6）**，**不提供跨表原子快照隔离（No cross-table atomic snapshot isolation）**。

本文是 BrewDB 单机重写项目的第六份子系统详细设计文档，承接[产品定位与设计目标（L0）](../arch/goal.md)与[总体架构（L1）](../arch/architecture.md)第 2、3、4、5、6、9 节，并与[Cargo Workspace、Crate 拓扑与基础契约](workspace.md)、[Runtime 与 Pipeline](runtime.md)、[向量引擎与函数体系](vector-engine.md)、[MetaStore 与事务](metastore-txn.md)及[Cellar 存储引擎](cellar.md)保持严格契约一致，将 `brew-parser`、`brew-planner`、`brew-exec` 与 `brew-formats` 四个 Layer 3 Crate 落实为可直接指导编码的工程详细设计。

## 1. 模块边界、Crate 协作与端到端执行总览

### 1.1 Crate 职责划分与依赖护栏

严格遵循 [workspace.md](workspace.md) 定义的 5 层单向依赖 DAG（Layer 0 → Layer 4），查询引擎与外部格式互操作拆分为四个职责正交的 Layer 3 库 Crate：

| Crate | 层级 | 直接内部依赖 | 核心职责边界 | 严禁越界行为 |
| --- | --- | --- | --- | --- |
| `brew-parser` | Layer 3 | `brew-common` | 独立 SQL 词法分析、语法解析与不可变 AST（含 DDL、DML、查询、CTE、窗口、子查询、`COPY`、`REWRITE`、`EXPLAIN` 语法），隔离解析器编译开销 | 严禁依赖 Catalog、表达式求值器、优化器、Runtime 或存储 Crate |
| `brew-planner` | Layer 3 | `brew-common`, `brew-parser`, `brew-expr`, `brew-catalog`, `brew-cellar`, `brew-txn` | Binder（三级名与 `search_path` 解析、`ColumnId` 绑定、类型推导与隐式转换、`system` Catalog 内置函数绑定）、强类型逻辑计划 IR、阶段化逻辑优化器（规则改写 + 通用关联子查询去相关 + 有预算确定性 DPccp 连接重排）、统计消费与代价模型、Physical Planner（访问路径、连接算法与构建侧、列位重映射、Runtime Filter 与动态 Top-N 规划） | 严禁直接调度线程池、执行物理算子或引入外部重格式生态（`parquet`/`csv`/`arrow`） |
| `brew-exec` | Layer 3 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-cellar`, `brew-txn`, `brew-catalog`, `brew-expr`, `brew-functions`, `brew-planner` | 基于 `brew-pipeline` 的全量 SQL 向量化物理算子与统一 `SpillManager`：`PhysicalTableScan`（深度衔接 Cellar 快照/DV/Mem-tier/PK LSM-SST/3-gram）、Filter/Projection、Runtime Filter、分区 Grace Hash Join、两阶段 Hash Aggregation/`DISTINCT`、External Sort/Top-N、Window、Materialized CTE、SQL DML 与结构化批量流写算子、Read/Write Footprint 采集与 `EXPLAIN ANALYZE` 剖析汇总 | 不绕过 `brew-runtime` 的 `MemoryReservation`/`IoManager` 私自无界分配或做裸磁盘阻塞 I/O；不泄露 Cellar 物理坐标 `(FileSeq, RowIdx)` |
| `brew-formats` | Layer 3 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-vortex`, `brew-catalog`, `brew-functions` | 独立于 `brew-cellar` 的外部格式读写与导入导出层：在统一 `FileFormat`/`FileSource` 契约下提供 Parquet、CSV、JSON/NDJSON、Arrow IPC 及外部裸 `.vortex` 的扫描表函数与 `COPY TO` 写 Sink，以及独立标明为内存列式交换边界（非 File Source）的 Arrow 双向转换模块 | 严禁反向污染 `brew-cellar`、`brew-vortex` 或任何 Layer 0 Crate；外部裸文件扫描一律绕过 `BufferManager` 共享块缓存 |

关键解耦护栏：

1. **零独立 `FunctionRegistry`**：所有内置标量、聚合、专用窗口与表函数在 Engine 启动时由 `brew-functions` 一次性注册进保留库 `system` 的 Catalog（[vector-engine.md](vector-engine.md) 第 6.1 节）；`brew-planner` 的 Binder 直接通过 `brew-catalog` 查询 `system` Catalog 签名，全系统不存在第二份函数注册表。
2. **零 `brew-cellar` 重格式污染**：`parquet`、`csv`、`json` 与通用 `arrow` 生态严格收敛在 `brew-formats`；`brew-cellar` 仅依赖 Layer 0 与 Layer 1（`brew-metastore`、`brew-txn`、`brew-vortex`），保持零重格式依赖。
3. **无旁路 ShortCircuit 执行模型**：所有查询、主键点查、DML 与外部批量写入统一走 `brew-pipeline`（Layer 0）的 Morsel 驱动执行骨架，复用同一套 `WorkerPool`、取消、内存记账、`WaitCause` 挂起与 Query Profiler 链路。

### 1.2 端到端查询与写入数据流架构图

```text
Clients (BrewTap V1 / PG Wire: SQL + 可选外部批次流)
  |
  v
brew-parser (SQL Lexer / Parser -> AST)
  |
  v
brew-planner · Binder (在事务读视图内解析 Catalog/search_path/ColumnId/system 内置函数)
  |  -> 强类型 LogicalPlan IR (含 RelationId + ColumnId, CTE/Derived/View/Correlated)
  v
brew-planner · Logical Optimizer (确定性阶段化改写流水线)
  |  1. 规范化 & 常量折叠 -> 2. DelimJoin/DelimGet/MarkJoin 通用去相关
  |  3. 列裁剪 & 谓词下推 & 外连接化简 & 等价类传递 & CSE & Limit/TopN 下推
  |  4. Cellar 统计与基数估计 -> 5. 有预算确定性 DPccp 连接重排 (<=14 叶子保底贪心)
  v
brew-planner · Physical Planner
  |  - 访问路径 (Scan / PK LSM-SST Point Lookup / Metadata Exact Short-Circuit)
  |  - 算法与构建侧选择 + Runtime Bloom/Min-Max Filter + 动态 Top-N 规划
  |  - ColumnRef::Bound -> ColumnRef::Input(usize) 列位重映射 & validate_physical()
  v
brew-exec + brew-pipeline (MetaPipeline / PipelineSchedule / Event / PipelineTask)
  |  批次格式: brew-vector::Chunk (VECTOR_SIZE=8192) + Selection + 11 种受控 Form
  |  重算子: HashJoin / HashAgg / ExternalSort / TopN / Window / MaterializedCTE
  |  写算子: INSERT / UPDATE / DELETE / ON CONFLICT / COPY / REWRITE
  |         + Read/Write Footprint 采集 + SpillManager (IoManager + SpillHandle)
  +------------------------------+---------------------------------+
  |                              |                                 |
  v                              v                                 v
brew-cellar                    brew-formats                      brew-runtime
- 确认 Head 视图 (S/G/T)       - Parquet / CSV / JSON /          - WorkerPool (3 级优先级)
- .vortex + DV(seq) + Mem-tier   Arrow IPC / 外部 .vortex        - MemoryManager (QueryBudget)
- 4 KiB PK LSM-SST & 3-gram    - 绕过共享 BufferManager          - BufferManager (S3-FIFO Pin)
- Head CAS / 2PC / Compaction  - 受 QueryBudget & 流控约束       - IoManager (io_uring/O_DIRECT)
```

## 2. SQL 前端：Parser、Binder、函数解析与逻辑计划 IR

### 2.1 SQL Parser 与 AST 隔离（`brew-parser`）

`brew-parser` 仅依赖 `brew-common`，输出保留源位置（`Span`）、标识符大小写/引号属性、表别名与语法糖结构的不可变 AST：

- **语法覆盖面**：标准分析 SQL（`SELECT`、`WITH [RECURSIVE]` CTE、`FROM`/派生表/多类 `JOIN`、`WHERE`、`GROUP BY [GROUPING SETS | ROLLUP | CUBE]`、`HAVING`、`QUALIFY`、`WINDOW`、`ORDER BY ... NULLS FIRST/LAST`、`LIMIT/OFFSET`、集合运算 `UNION/INTERSECT/EXCEPT [ALL]`）、关联/非关联标量与集合子查询（`EXISTS`/`IN`/`ANY`/`ALL`）、DML（`INSERT`、`UPDATE`、`DELETE`、`INSERT ... ON CONFLICT DO NOTHING/UPDATE`）、DDL（`CREATE/ALTER/DROP TABLE/VIEW/SCHEMA/DATABASE`）、数据运维与导入导出（`COPY ... FROM/TO`、`REWRITE TABLE`）、事务控制（`BEGIN`/`COMMIT`/`ROLLBACK`）以及诊断语句（`EXPLAIN [ANALYZE] [FORMAT TEXT|JSON]`）。
- **编译隔离与复用**：解析阶段不接触任何 Catalog 或事务状态，AST 可被 Session 预备语句第 1 级缓存长期保留（[architecture.md](../arch/architecture.md) 第 2 节）。

### 2.2 Binder：名称解析、`ColumnId` 绑定、类型推导与统一函数查找

Binder 在当前事务已固定的读视图内消费 AST，一次性完成全部符号解析并直接产出强类型逻辑计划 IR：

1. **三级名称解析与搜索路径**：严格调用 `brew-catalog` 的 `NameResolver`，遵循 [metastore-txn.md](metastore-txn.md) 第 9 节与 L1 规则——一段名按 `temp` → `search_path` → 当前库默认 Schema → `system` 视图查找；二段名 `x.t` 若 `x` 同时匹配库名与 Schema 名则立即报 `ErrorKind::Binding` 歧义错误要求三段名；记录 `ResolutionFingerprint` 供预备语句校验路径遮蔽与临时表变化。
2. **基于 `RelationId` 与 `ColumnId` 的强绑定**：
   - 表扫描、派生表、CTE 与子查询的每一次出现均分配语句内唯一的 `RelationId(u32)`；
   - 物理表列直接绑定至 Cellar 不可变带版本 `TableDefinition` 中的稳定 **`ColumnId(u32)`**（`brew-expr::ColumnRef::Bound { relation, column }`），改名与调序不改变列身份，自连接两侧（如 `employees e JOIN employees m`）因 `RelationId` 不同而天然无歧义；
   - 逻辑阶段全程禁用物理下标 `ColumnRef::Input(usize)`，绑定结束强制调用 `ExprArena::validate_logical()`。
3. **统一 `system` Catalog 函数解析与确定性重载**：
   - Binder 从 `system` Catalog 的函数 `CatalogSet`（标量/聚合/专用窗口共享一组，表函数独立一组）按名与上下文检索候选 `FunctionDescriptor`；
   - 严格依据 `brew-common` 统一类型提升代价（精确匹配 < 无损宽化 < 受控隐式转换）选出全局唯一最优重载并显式插入 `ExprNode::Cast`，注册顺序不影响结果；无匹配或等价平局确定性报 `ErrorKind::Binding` / `ErrorKind::Type`；
   - 聚合函数调用在 `OVER (...)` 上下文中自动复用同一 `AggregateFunction` 定义；专用窗口函数（`rank`、`dense_rank`、`row_number`、`lag`、`lead` 等）在非 `OVER` 上下文中立即拒绝；表函数调用 `bind()` 在绑定期确定精确输出 `Schema` 与不可变 `BoundTableFunction`。
4. **预备语句三层失效校验**：
   - 执行前核对已绑定对象的 `(TableId, schema_version)` 与 `ResolutionFingerprint`；
   - 任何依赖失效触发重绑定：参数与输出契约不变时透明继续，契约变化则报错要求客户端重新 `Prepare`；
   - 绑定有效但统计或绑定参数选择率发生显著偏移时，允许从已绑定逻辑计划直接触发参数敏感重优化，无需重解析。

### 2.3 强类型逻辑计划 IR、CTE 与视图展开

`brew-planner` 的逻辑计划 IR 采用强类型代数算子与 `brew-expr::ExprArena` 表达式池组合表示：

```rust
#[derive(Debug, Clone)]
pub enum LogicalPlan {
    TableScan(LogicalTableScan),       // 携带 TableId, schema_version, projected ColumnIds, pushed_filters
    TableFuncScan(LogicalTableFunc),   // 内置生成表函数 / system 虚拟表 / brew-formats 外部文件源
    Values(LogicalValues),
    Filter { input: Box<LogicalPlan>, predicate: ExprId },
    Projection { input: Box<LogicalPlan>, exprs: Vec<(ColumnId, ExprId)>, relation_id: RelationId },
    Join(LogicalJoin),                 // Inner | Left | Right | Full | Semi | Anti | Mark | Single | Cross
    DelimJoin(LogicalDelimJoin),       // 通用关联子查询去相关核心算子（左去重键驱动右子树）
    DelimGet(LogicalDelimGet),         // 右子树内承接去重关联键的占位扫描
    Aggregate(LogicalAggregate),       // group_exprs, grouping_sets, aggr_exprs (含 DISTINCT/FILTER)
    Window(LogicalWindow),             // partition_by, order_by, window_exprs (含 ROWS/RANGE/GROUPS 帧)
    Sort { input: Box<LogicalPlan>, order_by: Vec<OrderSpec> },
    Limit { input: Box<LogicalPlan>, limit: Option<u64>, offset: u64 },
    TopN { input: Box<LogicalPlan>, order_by: Vec<OrderSpec>, limit: u64, offset: u64 },
    SetOp { op: SetOpKind, all: bool, inputs: Vec<LogicalPlan> },
    CteDefine { cte_id: CteId, hint: MaterializeHint, producer: Box<LogicalPlan>, consumer: Box<LogicalPlan> },
    CteRef { cte_id: CteId, relation_id: RelationId, output_columns: Vec<ColumnId> },
    Dml(LogicalDml),                   // Insert | Update | Delete | UpsertOnConflict | CopyFrom | Rewrite
    CopyTo(LogicalCopyTo),
    Explain { analyze: bool, format: ExplainFormat, inner: Box<LogicalPlan> },
}
```

关键绑定与展开语义：

- **视图与派生表展开**：视图在绑定期于当前事务读视图内展开为等价逻辑子树并保留内层列名隔离；若视图存在循环引用立即报 `ErrorKind::Binding`；
- **CTE 语义与受控共享物化**：
  - `WITH` 非递归 CTE 在 IR 中先以 `CteDefine` + `CteRef` 保留共享拓扑，供优化器统一决策：单次引用（且无 `MATERIALIZED` 强制提示）直接内联以便谓词与列裁剪穿透；多次引用或包含 `Volatility::Volatile` 函数时，按代价与 `MATERIALIZED`/`NOT MATERIALIZED` 提示决定共享物化（避免易变函数重复求值破坏 SQL 语义）；
  - 递归 CTE（`WITH RECURSIVE`）绑定为锚点分支 + 迭代分支的定点算子（带最大迭代深度与 `QueryBudget` 保护）；
- **关联子查询捕获**：Binder 在子查询内识别引用外层 `RelationId` 的列并登记至外层关联集合 `correlated_cols`，先生成携带 `SubqueryExpr` / `Apply` 边界的强类型逻辑计划，交由第 3.2 节的通用去相关阶段彻底消除。

## 3. 逻辑优化器、关联子查询去相关与有预算 DPccp 连接重排

逻辑优化器（`brew-planner`）与物理规划器保持清晰的职责划分：**逻辑优化器负责语义等价规则改写与选定单一逻辑连接树，物理规划器负责选定连接算法、构建/探测侧、列位重映射与动态加速通道**。

### 3.1 确定性阶段化规则改写流水线

逻辑优化器按严格确定性顺序执行以下 7 个阶段（同一输入计划与统计必产出 100% 相同的逻辑计划，绝不依赖哈希表随机遍历序或墙钟时间）：

| 阶段 | 核心改写规则 | 语义安全护栏 |
| --- | --- | --- |
| **1. 规范化与常量折叠** | 布尔代数化简（CNF/DNF 规整、德摩根、`NOT`/`IS NULL` 化简）、常量表达式折叠、空值短路、冗余 `CAST` 消除、`IN` 小列表规范化 | 仅对 `Volatility::Immutable` 且 `ErrorBehavior::Foldable` 的函数折叠；`CASE`/条件分支内禁止对 `ExecutionOnly`（如除零）做投机折叠 |
| **2. 通用关联子查询去相关** | 基于 `DelimJoin` / `DelimGet` / `MarkJoin` 彻底消除全部关联标量、集合、`EXISTS`/`NOT IN` 与关联聚合子查询（见第 3.2 节） | 严格保留 3 值 NULL 语义、空集聚合行为与单行基数断言（`SingleJoin`） |
| **3. 外连接化简与等价类构建** | Null-rejecting 谓词将 `LEFT`/`RIGHT`/`FULL OUTER JOIN` 降级为 `INNER` 或单侧外连接；基于内连接等值谓词构建并查集等价类，推导隐含传递谓词（如 `a=b AND b=c => a=c`）并下推常量等值 | 严禁越过外连接保留侧、Semi/Anti 边界传播非等价约束 |
| **4. 谓词下推与存储裁剪准备** | 过滤条件下推穿越投影、聚合分组键、外连接安全侧、内连接与 `UNION ALL`；抽取可下推至 Cellar 的静态裁剪谓词（分区列、Sort Key、Vortex File/Part Min/Max、`3-gram` 文本前缀/子串、PK 点查等值条件） | 遇 `Volatile` 函数、有副作用表达式或改变过滤语义的窗口/Limit 边界停止下推 |
| **5. 投影列裁剪与 CSE** | 自顶向下精确裁剪所有未引用 `ColumnId`（减少扫描列宽与中间物化宽度）；对同一算子内重复的纯子表达式合并共享 `ExprArena` 槽位 | `COUNT(*)` 等零列扫描保留行数语义；严禁合并 `Volatile` 函数调用 |
| **6. 基数估计与有预算 DPccp 连接重排** | 消费 Cellar 统计估计每个子树基数，对可安全重排的内连接区域执行有预算确定性 DPccp（超限降级贪心并与原树对比），并消除等价类蕴含的冗余连接等值条件（见第 3.3–3.4 节） | 外连接、Semi/Anti/Mark/Single/Delim 边界严格不可越过；不增加笛卡尔积数量 |
| **7. Limit/Top-N 下推与元数据直答识别** | 将 `Sort + Limit` 融合为 `TopN`；Limit 穿越外连接保留侧/`UNION ALL`；识别满足 `exact == true` 条件的纯元数据直答（`COUNT(*)`/`MIN`/`MAX`）；消除被下游完全覆盖的冗余排序与恒等投影；最终裁定 CTE 内联或物化 | 仅当 `exact` 严格成立且无未应用删除掩码、Mem-tier 差量或残余过滤时允许元数据直答 |

### 3.2 通用关联子查询去相关（`DelimJoin` / `DelimGet` / `MarkJoin`）

采用基于 Neumann & Kemper（HyPer / DuckDB）通用去相关算法，消除全部嵌套关联子查询，绝不退化为逐行嵌套循环：

```text
关联模式:  Outer(L) --[Apply / Correlated Subquery(R, corr_keys)]--> Result
                           |
                           v  (通用去相关改写)
                Join (Inner / Left / Semi / Anti / Mark / Single)
               /                                                 \
       Outer(L)                                              Right'(R')
                                                                  |
                                      将 R 中所有关联列引用替换为 DelimGet(corr_keys)
                                      由共享物化后的 DISTINCT(corr_keys(L)) 驱动求值
```

五类关键语义边界的精确改写规则：

| 子查询模式 | 去相关目标算子 | NULL、空集与边界语义保证 |
| --- | --- | --- |
| `EXISTS (SELECT ... WHERE r.k = l.k)` / `NOT EXISTS` | `LeftSemiJoin` / `LeftAntiJoin`（含关联列 `IS NOT DISTINCT FROM` 等值对齐） | 关联键为 `NULL` 时：`l.k = r.k` 在 SQL 中为 `UNKNOWN`（不匹配），而 `DelimGet` 去重键通过 **`IS NOT DISTINCT FROM`** 传递 `NULL` 键至子查询内部，再由原谓词精确判假，杜绝丢失或误匹配 |
| `l.x IN (SELECT r.y ...)` / `l.x NOT IN (SELECT r.y ...)` | **`MarkJoin`**（产出三值布尔标记列 `mark ∈ {TRUE, FALSE, NULL}`） | **`NOT IN` 三值 NULL 铁律**：若子查询对某外层行返回空集则 `NOT IN` 为 `TRUE`；若存在相等项为 `FALSE`；若无相等项但子查询结果含任意 `NULL`（或 `l.x IS NULL` 且子查询非空）则 `mark = NULL`，在 `WHERE` 中被过滤、在 `SELECT`/`OR` 中原样保留 `NULL` |
| 关联标量聚合 `SELECT (SELECT COUNT(*) FROM r WHERE r.k = l.k) FROM l` | `DelimJoin(LeftOuter)` + 右侧 `Aggregate(GROUP BY corr_keys)` + 外层 **`COALESCE` 缺省值补丁** | **空集聚合守卫（Count Bug 防护）**：当某外层行 `l` 在 `r` 中无匹配行时，`LeftOuter` 产出 `NULL`；对于 `COUNT(*)`/`COUNT(col)` 等空集非 `NULL` 聚合，优化器自动在 `LeftOuter` 之上插入 `COALESCE(agg_col, 0)`（而 `SUM`/`AVG`/`MIN`/`MAX` 空集本即为 `NULL`，无需转换）；若子查询内包含 `HAVING`，需在 `COALESCE` 之后按原 `HAVING` 条件过滤 |
| 关联非聚合标量 `SELECT (SELECT r.v FROM r WHERE r.k = l.k) FROM l` | `DelimJoin(Single)`（即 **`SingleJoin`**） | 对同一外层行若右表无匹配则产出 `NULL`；若右表匹配 `> 1` 行则在执行期确定性抛出 `ErrorKind::ConstraintViolation`（“标量子查询返回多于一行”），与标准 SQL 语义 100% 一致 |
| 多层嵌套关联 / 聚合下含 `LIMIT` | 逐层由外向内下推 `DelimJoin`（支持穿越 `Filter`/`Projection`/`Join`/`Aggregate`/`SetOp`/`Window`），对含 `LIMIT`/`OFFSET` 的关联子树改写为按 `corr_keys` 分区的 `ROW_NUMBER() OVER (PARTITION BY corr_keys ...)` 过滤 | 彻底消除任意深度嵌套关联，外层去重键 `DelimScan` 通过可 Spill 共享物化节点复用于外层与右子树，避免重复扫描外层大表 |

### 3.3 代价模型与 Cellar 分层统计衔接

优化器严格贯彻 L1 原则：**区分必须与当前读视图 100% 一致的“裁剪证据”与允许轻微滞后的“代价估算统计”**，消费 [cellar.md](cellar.md) 第 2.1 与第 6.1 节提供的多层统计：

1. **统计来源与优先级**：
   - **Per-Table Inline Stats（`<= 8 KiB` 内联于 Head Log / Checkpoint）**：表级存活行数估算、列级全局 Min/Max、Null 计数与 **`exact: bool`** 标记；
   - **Per-Table NDV HLL Sketch Blob（每列 4 KiB 12-bit HLL）**：10% 变化或 10 min 节流发布，提供各列精确度 ~1.6% 的 Distinct Count（NDV）估算；
   - **Per-File Vortex Footer Stats（`FileEntry.stats`）**：文件级及 Part 级精确 `row_count`、`null_count`、`min`/`max`、NaN、`sum`、未压缩字节数及可合并 12-bit HLL；当查询包含分区或范围谓词时，先按裁剪后存活文件集汇总局部统计与合并 HLL，而非盲目套用全表统计；
   - **`sketch_pending` 与统计缺失回退**：若表存在尚未收敛的 `sketch_pending` 文件或外部裸文件缺少统计，绝不阻塞规划；基数估计退回基于文件字节数/行宽推导的行数与保守默认选择率（等值 `1/max(NDV, 10)`、范围 `0.25`、非等值 `0.50`、通用表达式 `0.20`），且**自动将 `exact` 视为 `false`**。
2. **严格遵守 `exact` 标记语义（元数据直答铁律）**：
   - 仅当以下 **5 项条件同时满足**时，优化器才允许将无分组的 `SELECT COUNT(*) / COUNT(non_null_col) / MIN(c) / MAX(c) FROM t` 改写为 O(1) 元数据直答（`MetadataScan`），跳过全部数据文件扫描：
     1. 表级（或被完整分区/文件边界精确覆盖的存活文件集）统计标记 **`exact == true`**；
     2. 当前读视图中针对目标文件的 **未物化 Key/Position Deletion Vector 集合为空**（不存在未应用删除掩码干扰）；
     3. 当前读视图中 **写节点 Mem-tier 缓冲行与 Head Log 内联未刷盘行均为空**（或内联小表已全部纳入精确合并计算）；
     4. 查询不存在会改变可见行集的残余行级 `WHERE` 谓词（分区/全文件边界精确匹配除外）；
     5. 对 `MIN`/`MAX` 列，不存在可能导致顺序失真的 NaN/损坏统计标记且文件级 `min`/`max` 均标记精确。
   - **否则一律走正常表扫描**，并按 `(live_file_rows - estimated_dv_rows + mem_tier_rows).max(1)` 修正扫描基数估算，严禁以陈旧或带删除偏差的统计直接作答。
3. **连接基数估计（对齐 BrewDB `main` 过滤与键空间分离模型）**：
   - 每个子树携带两个基数：`filtered_rows`（经子树过滤后的估算行数）与 `base_rows`（未过滤前的基表/键空间行数），同时维护各列过滤后 `NDV`；
   - 对内连接等值条件 `L.a = R.b`，基数按键空间包含与过滤缩放联合估算：`|L ⋈ R| ≈ (|L_base| * |R_base| / max(NDV(L.a), NDV(R.b), 1)) * (|L_filt| / |L_base|) * (|R_filt| / |R_base|)`，避免仅用过滤后行数或纯包含假设导致的 100× 级误判（如 TPC-H Q5/Q9）；
   - 多列复合等值连接键按独立性带阻尼修正（次要键取 `sqrt(NDV)` 阻尼），防关联列连乘导致基数坍缩至 1 行。

### 3.4 有预算的确定性 DPccp 连接重排与演进接口

连接重排仅作用于**可安全重排的最大连通内连接子图（Inner-Join Region）**，严格遵守以下边界与确定性预算协议：

1. **语义边界绝对保留**：
   - `LEFT`/`RIGHT`/`FULL OUTER JOIN`、`Semi`/`Anti`/`Mark`/`Single`、`DelimJoin`、聚合、窗口、Limit 与关联引用边界**严格切分区域**，绝不跨边界重排；
   - 仅当区域内每个叶子均具备合法基数估算，且所有连接条件均引用区域内多个叶子（无未去相关外层引用、无漏下推的单表过滤）时执行重排。
2. **等价类隐含边与冗余等值消除**：
   - 依据区域内等值连接条件构建列等价类（如 `c.nationkey = s.nationkey AND s.nationkey = n.nationkey` 补充隐含边 `c.nationkey = n.nationkey`），使搜索能提前将高选择率维度表直接连接至多侧事实表；
   - 重排定型后，在连接树上自底向上追踪已成立的等价类，丢弃左右子树已蕴含的冗余等值连接条件（避免 Hash Join 在多列冗余键上做无谓哈希与探查开销）。
3. **首版确定性预算基线（100% 对齐 BrewDB `main` `order.rs`）**：
   - **最大叶子数**：`MAX_DPCCP_LEAVES = 14`（覆盖全部 TPC-H 与绝大多数 JOB 复杂多表查询）；
   - **最大搜索条件数（含等价类隐含边）**：`MAX_DPCCP_CONDITIONS = 64`（超出则不注入隐含边或直接降级贪心）；
   - **最大候选配对评估预算**：`MAX_DPCCP_PAIRS = 100_000`（严格基于离散配对计数，**严禁使用墙钟时间超时**，确保相同输入与统计在任何负载与机器上 100% 产出确定性计划）。
4. **保底贪心 + 确定性 DPccp（含 Bushy 树）+ 原树保护**：
   - **第一步（保底贪心与原树基准）**：始终先按统一代价函数评估**原始计划树**的代价 `(orig_cross_products, orig_cost)`，并保底生成一棵**完整贪心连接树**（优先合并存在连接条件且产出最小中间结果的配对，仅在图不连通时才取笛卡尔积）；
   - **第二步（有预算 DPccp 穷举连通子图及其补集）**：当叶子数 `<= 14` 且条件数 `<= 64` 时，运行 Moerkotte & Neumann 的 **DPccp**，自底向上枚举所有无笛卡尔积的连通子图对 `(S1, S2)`（天然覆盖左深、右深及 **Bushy** 任意左右子树形态），每次评估递增确定性计数器 `pairs_evaluated += 1`；一旦 `pairs_evaluated > MAX_DPCCP_PAIRS` 或区域无非笛卡尔积连通解，立即中止 DPccp 并回退使用第一步的保底贪心解；
   - **第三步（复合代价函数与原树保护）**：代价函数优先最小化累计中间结果行数与中间物化字节量：`cost(S1 ⋈ S2) = cost(S1) + cost(S2) + rows(S1 ⋈ S2) * (1.0 + alpha * avg_row_bytes(S1 ⋈ S2) / 64.0)`（保证两者的比较规则在 DPccp、贪心与原树评估中完全统一）；**严禁接受笛卡尔积数量多于原树的方案**；当且仅当新方案笛卡尔积更少，或笛卡尔积相等且总代价严格小于原树时才替换原树。
5. **面向大规模子图的演进扩展接口（Phase 2+ 预留）**：
   - 在 `brew-planner` 中将求解器抽象为统一 `JoinOrderSolver` Trait：

```rust
pub trait JoinOrderSolver: Send + Sync {
    fn name(&self) -> &'static str;
    /// 在严格确定性预算下求解内连接区域；返回 None 时外层保留保底贪心或原树。
    fn solve(
        &self,
        region: &JoinGraph,
        cost_model: &dyn JoinCostModel,
        budget: &JoinOrderBudget,
    ) -> Option<JoinOrderTree>;
}

pub struct JoinOrderBudget {
    pub max_dpccp_leaves: usize,     // 默认 14
    pub max_dpccp_conditions: usize, // 默认 64
    pub max_dpccp_pairs: usize,      // 默认 100_000（纯确定性计数，严禁墙钟超时）
    pub byte_weight_alpha: f64,      // 默认 0.25（行宽字节权重系数）
}
```

   - 首版内置 `DpccpWithGreedyFallbackSolver`；后续面对 `> 14` 叶子的超宽星型/链式子图，只需在不改变逻辑优化流水线与代价模型的前提下接入 `DPhyp`、区间 DP（`LinearizedDP`）或确定性迭代局部搜索（`DeterministicIkkbz`/`SimulatedAnnealing` 固定种子）实现即可平滑演进。

## 4. 物理规划、Morsel-Driven Pipeline 与 Cellar 深度扫描衔接

### 4.1 物理规划、列位重映射与 Runtime Filter / 动态 Top-N 规划

Physical Planner 将优化后的逻辑计划转为不可变物理计划 `PhysicalPlan`，完成四项关键决策：

1. **访问路径选择**：
   - **元数据直答（`PhysicalMetadataScan`）**：满足第 3.3 节 5 项 `exact` 铁律时直接返回精确聚合值；
   - **全表主键点查 / 批量键查（`PhysicalPkLookupScan`）**：当有主键表的 `WHERE` 精确绑定完整主键（单值 `pk = c` 或有限 `pk IN (...)` 列表，或小规模等值索引探测）时，规划直连 Cellar `batch_lookup` + `batch_fetch`（4 KiB 对齐 `primary_key_lsm_v1`）；
   - **统一列式表扫描（`PhysicalTableScan`）**：常规过滤、范围、分析全扫与模糊文本过滤（自动附带分区裁剪、Sort Key 区间、Vortex Footer 静态谓词与可选 `3-gram` 文本签名跳过条件）。
2. **连接算法与 Build/Probe 侧选择**：
   - 等值连接默认选择 **Partitioned Grace Hash Join**，以估算输出字节量（`rows * payload_bytes`）更小的一侧作为 **Build 侧**（遵循外连接方向约束：`LeftOuter` 优先以右表为 Build，若左表显著更小且满足标记规则可选 `RightOuter` 翻转并在探查后扫出未匹配 Build 行；`Semi`/`Anti`/`Mark` 遵循方向语义）；
   - 纯非等值连接、小表无条件连接或笛卡尔积选择 **Blockwise Nested Loop Join**（右侧构建受控分块，支持小侧广播与外连接标记）；
   - 若扫描侧已由 `TableStorage::prune` 严格证明全部候选存活文件按连接键顺序兼容且 `[min, max]` 区间两两互斥，可选 **Merge Join**（或省略 Sort）。
3. **动态加速通道规划（纯加速、可开关、零假阴性）**：
   - **Runtime Filter（Bloom + Min/Max）**：对选择率高且 Build 侧估算行数不超过 `runtime_filter_max_build_rows`（默认 `2_000_000` 行）的 Hash Join，规划器生成 `RuntimeFilterId`，绑定 Build 侧 `Finalize` 为生产者、Probe 侧底层的 `PhysicalTableScan`（可安全穿透内连接与外连接探测侧，**严禁穿透外连接保留侧或 `Anti` 侧误杀保留行**）为消费者；
   - **动态 Top-N 边界下推**：对 `PhysicalTopN`，向源扫描注册单调收紧的原子堆顶边界（`DynamicTopNBound`），凑满 `N` 条后扫描层直接跳过 `min/max` 不可能进入前 `N` 的 `.vortex` 文件或 Part；
   - **排序消除证明**：仅当 Cellar 严格证明所有存活文件（且无打乱顺序的未合并 Mem-tier/内联行）满足兼容 `SortOrder` 且键范围两两互斥时，物理规划才省略全局 `PhysicalSort` 改为有序文件流读取。
4. **列位重映射与强校验**：
   - 自底向上确定每个物理算子的精确输出 `Schema` 列下标，将 `brew-expr::ExprArena` 中全部 `ColumnRef::Bound { relation, column }` 重写为 `ColumnRef::Input(usize)`，并立即调用 `validate_physical(input_schema)` 校验下标范围与 `LogicalType` 精确一致；任何串位或类型错配在执行前即报 `ErrorKind::Internal`。

### 4.2 统一 Pipeline 拆分与并行度调度

所有物理算子通过 `brew-pipeline::PipelineBuilder` 拆分为 `Source -> [Operator...] -> Sink` 线性 Pipeline 及 `MetaPipeline` 阶段依赖图（`PipelineSchedule`），完全复用 [runtime.md](runtime.md) 第 2–3 节的调度基础设施：

- **Morsel 并行与批次契约**：扫描 `Source` 按默认 `scan_morsel_rows = 65536` 行派发独立 Morsel，每个 `PipelineTask` 内部流式输出标准无 Schema 热路径 `brew-vector::Chunk`（仅持 `columns`/`row_count`/`selection`，默认 `VECTOR_SIZE = 8192` 行，FastLanes 1024 整数倍；算子输出逻辑结构由 `brew-common::Schema` 描述，允许自连接/重复投影同名列及派生表达式列，并在边界按需调用 `validate_against(&brew_common::Schema)`）；
- **零不必要物化拷贝**：`Filter`、`Projection` 与表达式求值在热路径原样传递 `Chunk` 及其 11 种受控压缩 `Form` 和延迟 `Selection`（64 行字位图优先，`indices: OnceLock<Vec<u32>>` 延迟物化），不主动触发全列紧缩或拷贝；
- **优先级映射**：主键点查、元数据直答与预估极低代价的交互式查询以 `TaskPriority::Interactive` 调度；常规多表分析与聚合以 `TaskPriority::Analytical` 调度；`REWRITE` 与后台维护以 `TaskPriority::Background`（25% 核配额 + Chunk 边界让出）调度；
- **依赖推进与早期状态释放**：`PipelineSchedule` 经 `Event` 保证 Build 侧 `FinalizeEvent`（发布 Runtime Filter）先于 Probe 侧启动；最后一个消费方（含在途 I/O）释放 `GlobalState` 的 `Arc` 时立刻回收哈希表与内存预留，不拖延至整条查询结束。

### 4.3 Cellar 统一快照扫描与主键/辅助索引直连

`PhysicalTableScan` 与 `PhysicalPkLookupScan` 直接构建在 `brew-cellar::TableStorage` 之上，严格落实 [metastore-txn.md](metastore-txn.md) 与 [cellar.md](cellar.md) 的全部一致性与存储契约：

1. **会话一致性视图捕获、`commit` Pin 与读截止时间 `T`**：
   - 读路径按会话一致性策略捕获每张表已确认的 Head 版本 `(TableId, CommitNumber)`：写节点服务本地最新提交/缓冲态，只读副本通过条件 GET（`If-None-Match`，未变 304 零 body）满足视图滞后 `S`（默认 `1 s`）；**严格线性读与所有写语句的读路径强制采用 `S = 0`**；Head 确认严格受 `G = 10 s`（`HEAD_CONFIRM_DEADLINE`）约束，自发出 GET 时刻起算，超时返回 `ErrorKind::Timeout`；
   - 固定快照时在 Cellar 登记 RAII **`CommitPinGuard`**（`ReadView` 对每张表强制 **`pin_once`** 防止自连接与事务内重复扫描静默覆盖快照），一方面驱动本地 `BufferManager` 缓存中退役块的提前安全释放（无需等待物理删除 `T`），另一方面校验 `T > max(S, G)` 并以 `checked_add` 预计算该视图的绝对保留截止时刻 `deadline = confirm_start + T - max(S, G)`（`T = 1 h`），缓存多表 `earliest_deadline` 供每 Morsel O(1) 核验；
   - **严格超时与缺失对象语义（不变量 I4、I7）**：扫描每领取新 Morsel 或发起新对象读前核对截止时间，一旦 `now >= deadline` 立即中止并返回类型化错误 **`ErrorKind::QueryExpired`**；任何已提交 `TableState` 引用的 `.vortex`、Deletion Vector、主键 SST 或 Blob 缺失或校验失败（含 ETag `If-Match` 不匹配或 BLAKE3/CRC32C 损坏）必须立即返回 **`ErrorKind::DataFileMissing` / `ErrorKind::DataFileUnreadable` / `ErrorKind::Corruption`**，**绝不静默跳过或返回不完整结果**。
2. **统一三源快照合并扫描**：
   同一 `(TableId, CommitNumber)` 视图下的 `PhysicalTableScan` 无缝融合三类物理来源并保持严格一致的 `seq` 可见性（文件/Part 级先以 `RangeVisibility::{AllVisible, NoneVisible, Mixed}` 快速分类跳过无需逐行检查的区间）：
   - **已提交不可变 `.vortex` 文件**：由 `TableStorage::prune` 综合 `PartitionSpec`、文件级/Part 级 `FileEntry.stats`、静态谓词与就绪的 Runtime Bloom/Min-Max Filter 生成待扫 `ScanSplit` 列表；
   - **对象与内联 Deletion Vector**：针对每个存活文件先按 `0 < del_seq <= seq_high_water` 裁剪叠加的 Position DV 与 Key DV（含 `delete_<uuidv7>.arrow` 中带逐键 `delete_sequence` 的合并文件与 `<= 4 KiB` 的 `AddInlineDeleteFiles` 内联向量），取本快照内有效最大 `effective_del_seq`（防止快照外更新墓碑掩盖快照内删除），强制有效行 `row_seq > 0` 并构造 64-bit 初始存活 `Selection` 位图，统一隐藏所有 `row_seq <= effective_del_seq`（含 `row_seq == del_seq`，且无更高 `reinsert_seq`）的失效行；
   - **写节点 Mem-tier 与 Head Log 内联小写入**：若当前快照包含未下沉为 `.vortex` 的 Mem-tier 内存段或 Head Log 内联小记录（含当前显式事务的私有写缓冲，满足读己之写），按 `seq` 可见性（及覆盖它们的更高 `seq` 键墓碑）作为额外扫描 Split 产出标准 `Chunk`，对上层算子完全透明。
3. **Vortex Row Group / Part 裁剪与两层延迟物化**：
   - 先借 `VortexReader` 按静态谓词与 Runtime Filter 裁剪整个 Row Group 及 `8,192` 行 Part；
   - 仅加载谓词列与 Runtime Filter 列，直接在 `brew-vector` 压缩形态（`BitPacked`/`Rle`/`Dictionary`/`Fsst`/`StringView`）上求值并与 DV 掩码做 64-bit 字级 `&=` 合成 `Selection`；零存活行的 Part **零读取**其余投影列；
   - Cellar 托管块经 `BufferManager` 获取 `CachedBlockPin` 并由 `brew-vortex` / `brew-cellar` 零拷贝桥接进 `brew-vector::Buffer::Pinned`（`BufferPin`，受每查询去重 `max_query_pin_bytes` 约束），并在进入物化算子前强制 `detach_pin()`。
4. **4 KiB 全表主键 LSM-SST 点查与可选 `3-gram` 文本跳过**：
   - `PhysicalPkLookupScan` 将绑定后的主键批量送入 Cellar `TableStorage::batch_lookup`（依次探查事务私有缓冲 → Mem-tier → L0/L1+ 4 KiB 对齐 `primary_key_lsm_v1` SST，99%+ 缺失键被 10 bits/key Split-Block Bloom/Ribbon Filter 拦截，零 Data Block I/O）与 `batch_fetch`（按 `(FileSeq 升序, RowIdx 升序)` 归组顺序取列并还原输入顺序与重复键），物理坐标严格封装在 Cellar 内；
   - 对含 `LIKE '%substr%'` 或子串/正则的文本列过滤，若目标表在 `TableState` 挂载了可选 64-bit `3-gram` 辅助跳过段（`index/sec/<index_id>/<file_id>.idx`），扫描层先查询 `3-gram` 位图跳过不可能命中的文件/Row Group；若某新写文件尚未建段或表未启用该可选特性，透明回退至普通扫描。

### 4.4 字典身份与码空间安全契约（严格防误合并）

> **CRITICAL · 跨文件与混合批次字典直通安全铁律**
>
> Cellar 的 Vortex 单文件/Row Group 局部 `Dict` 以及单文件内跨列 **`SHARED_DICT` / `SHARED_TABLE`** 的码空间仅在所属文件或 Row Group 内部有效，**绝不构成跨文件全局稳定字典**！即使某单文件字典向量携带 `is_stable == true`，不同 `.vortex` 文件或不同 Row Group 中相同整数码 `code = 7` 仍可能对应完全不同的字符串值；同时，写节点 Mem-tier 内存段与 Head Log 内联行通常以 `Flat` / `StringView` 或局部字典形态产出。

为彻底杜绝跨文件或混合批次上的分组错并、连接错配与静默错误结果，查询引擎对所有字典编码直通算子（Hash Aggregation、Hash Join、`DISTINCT`、等价比较）强制执行以下 **`DictIdentity` 码空间安全契约**：

```rust
/// 字典码空间全局身份证明，随 Form::Dictionary 扫描元数据透传至执行算子。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DictIdentity {
    /// 局部/单文件/RowGroup 字典（含单文件内 SHARED_DICT）：严禁跨不同实例直接合并码值。
    Local { instance_id: u64 },
    /// 同一进程内共享同一不可变 Arc<Vector> 值向量指针（同一字典对象克隆/切片）。
    SharedValuesArc { values_ptr: usize },
    /// Cellar 表列级全局字典 (global_dictionary_v1)：仅在同一 (TableId, ColumnId, dict_gen)
    /// 且版本间严格只追加（append-only，前缀码完全同义）时跨文件码空间兼容。
    CellarGlobal {
        table_id: TableId,
        column_id: ColumnId,
        dict_generation: u64,
        append_only_version: u64,
    },
}

impl DictIdentity {
    /// 判定两个批次的字典向量是否允许直接按整数码分组/哈希/连接（零解码直通）。
    pub fn is_code_space_compatible(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::SharedValuesArc { values_ptr: a }, Self::SharedValuesArc { values_ptr: b }) => a == b,
            (
                Self::CellarGlobal { table_id: t1, column_id: c1, dict_generation: g1, .. },
                Self::CellarGlobal { table_id: t2, column_id: c2, dict_generation: g2, .. },
            ) => t1 == t2 && c1 == c2 && g1 == g2,
            _ => false,
        }
    }
}
```

执行层强制守卫规则（四条缺一不可）：

1. **严禁仅凭 `is_stable == true` 合并码值**：`brew-vector` 的 `Form::Dictionary { codes, values, is_stable }` 中 `is_stable` 仅保证单字典实例内部码值唯一且语义稳定，**禁止**任何算子仅凭 `is_stable == true` 跳过 `DictIdentity` 校验直接按码分组、哈希或连接；
2. **双条件同时满足方可直通**：跨多文件或多批次执行字典码直通分组/连接前，必须同时校验 ① `DictIdentity::is_code_space_compatible` 返回 `true`（共享同一不可变 `Arc<Vector>`，或由 Cellar 扫描层出具同一表列同代 `global_dictionary_v1` 且版本只追加的证明），且 ② SQL 相等性与码相等性严格一致（例如无不区分大小写/特殊排序规则破坏码唯一性，且 `NULL` 独立按算子语义处理）；
3. **异构或混合批次自动安全降级**：一旦遇到来自不同 `.vortex` 文件的局部 `Dict` / `SHARED_DICT`、跨不同 `dict_generation` 的全局字典、或混合了 Mem-tier / Head Log 内联行的 `StringView`/`Flat` 批次，算子必须在进入哈希表前**自动退化**为以下两种安全路径之一：
   - **标准值解码路径**：解码为 `StringView`/`Flat` 按实际值哈希与比对；
   - **统一重编码路径（Unified Re-encoding）**：针对高重复多文件局部字典，将每个新文件的局部字典值向量先批量查表映射为算子私有统一字典码表（每个唯一字符串仅查一次字典而非每行查一次），再按统一码分组/连接；
4. **有序算子禁用码序**：字典码分配顺序不代表值字典序，`ORDER BY`、`MIN`/`MAX`（除非验证字典值有序）与范围连接绝不可直接比较整数码值。

## 5. 核心重算子与可控落盘（Spillable Heavy Operators）

### 5.1 统一 `SpillManager`、预算记账与内存回收协同

为避免各重算子重复实现易出错的临时文件管理、对齐 I/O 与取消清理，同时严守 [workspace.md](workspace.md) 的依赖分层（`brew-runtime` 仅依赖 `brew-common`，不感知 `brew-vector::Chunk`），我们在 `brew-exec` 内构建统一的内部基础设施 **`SpillManager`**，直接建立在 `brew-runtime` 的四项底座之上：

- **内存记账与主动回收**：每个重算子通过 `QueryBudget` 持有 `MemoryReservation`，并向 `QueryBudget` 注册 `SpillHandle`；当单算子自身扩容触及 `QueryBudget` 上限，或 `MemoryManager` 在 `>= 85%` 溢出水位发来跨查询 `ReclaimRequest` 时，算子在安全点（Chunk 边界）将冷分区交给 `SpillManager` 落盘，随后调用 `reservation.shrink(freed_bytes)` 立即归还内存额度；
- **脱钩 `BufferPin`/`CachedBlockPin` 铁律**：任何数据进入重算子物化结构或 Spill 写出前，必须调用 `Buffer::detach_pin()` 脱离共享 `BufferManager` 缓存块固定，确保 Spill 与物化永不钉死共享缓存；
- **绕过缓存 + 4 KiB 对齐直通**：`SpillManager` 通过 `FileSystem::open(OpenPurpose::TempSpill)` 创建查询私有临时文件，经 `IoManager` 绕过 `BufferManager` 写出（Linux 默认 `O_DIRECT` + 4 KiB 对齐块），支持按块 LZ4 轻压缩与 CRC32C 校验，读回缓冲受 `QueryBudget` 严格约束；
- **确定性取消与清理**：若查询被取消或失败，`SpillManager` 等待 `inflight_io == 0` 后由 RAII `Drop` 确定性 `unlink` 全部临时文件并归零所有 `MemoryReservation`，**严禁静默 OOM**（若临时磁盘空间耗尽或不可落盘缓冲超过硬限，返回 `ErrorKind::ResourceExhausted`）。

### 5.2 分区 Grace Hash Join（含 Runtime Filter 与倾斜治理）

支持全部 8 种 SQL 连接语义：**`Inner`、`Left`、`Right`、`Full`、`Semi`、`Anti`、`Mark`、`Single`**，采用分区化并行与 Spill 同构架构：

1. **并行 Build 阶段与分区落盘**：
   - 每个 `PipelineTask` 在无锁 `LocalState` 中对 Build 侧 `Chunk` 计算 64-bit 键哈希（按逻辑类型统一哈希，确保 `INT32`/`INT64` 提升后同值同哈希，遵循第 4.4 节字典身份规则），按高 `B` 位哈希前缀将行切分为 `P = 2^B`（默认 `P = 64` 或按核数自适应 `32..=256`）个逻辑分区并紧凑存储为行布局（`[Hash(8B) | MatchBit/Flags | JoinKeys | BuildPayload]`）；
   - 内存充足时，Build 结束的 `FinalizeEvent` 并行构建各分区开放寻址/链式无锁哈希表（附带 16-bit 哈希指纹盐加速探查剪枝），同时收集并发布 **Runtime Filter（Split-Block Bloom Filter + 精确列 Min/Max）**，解除 Probe 侧依赖；
   - **触发 Spill**：当 `MemoryReservation` 受限或收到 `ReclaimRequest` 时，按分区字节量从大到小挑选受害者分区（保留分区 `0..k` 驻留内存，将冷分区 `k..P` 经 `SpillManager` 顺序落盘并立即释放内存）；若溢出分区数过多，保留已落盘分区的精确 Min/Max 统计，Bloom Filter 仅在全量 Build 键均已注入后方生效，否则自动停用 Bloom（绝不产生假阴性）。
2. **并行 Probe 阶段与外连接匹配追踪**：
   - 若 Build 零溢出，Probe 侧全并行无锁探查各分区内存哈希表；
   - 若 Build 存在溢出分区 `k..P`，Probe 侧对落入内存分区 `0..k` 的行立即完成探查并输出，对落入溢出分区 `k..P` 的行按相同哈希前缀路由写入对应的 Probe 溢出分区文件；首轮流式扫描结束后，再逐个（或按剩余内存成组）将成对的 `(BuildSpill[p], ProbeSpill[p])` 读回内存执行标准哈希连接；
   - **`Right`/`Full` 外连接**：每条 Build 行携带原子匹配位（`matched`），对应分区 Probe 全部完成后并发扫描输出 `matched == false` 的未匹配 Build 行（补 `NULL`）；
   - **`Semi`/`Anti`/`Mark`/`Single`**：`Semi` 命中即输出且置位防重复；`Anti` 仅输出未命中行（对 `NOT IN` 严格处理 `NULL` 键）；`Mark` 输出三值 `Bool` 标记列；`Single` 检测到同一 Probe 行匹配 `> 1` 条 Build 行立即报 `ErrorKind::ConstraintViolation`。
3. **数据倾斜（Skew）治理**：
   - Build 侧按分区采样监测单个分区行数占比：若某分区持续超过均值 `4×` 且溢出后仍超出单次重加载内存预算，自动触发**二次加盐重分区（Salted Recursive Partitioning，换用独立哈希种子拆分为子分区，最多递归 `MAX_SPILL_DEPTH = 3`）**；
   - 若检测到**单键极端倾斜（Heavy-Hitter Key，单键本身超过单个分区预算）**，将该热点键的 Build 行切分为固定内存上限的 **Blockwise 分片（Chunked Nested-Loop Fallback）**：依次加载该键的每个 Build 分片并对该键对应的 Probe 溢出分片做流式探查（外连接匹配位随 Probe 行持久化或合并追踪），彻底杜绝热点键引发的递归无限分裂与 OOM。

### 5.3 两阶段分区 Hash Aggregation 与 `DISTINCT`

统一承载普通 `GROUP BY`、无分组全局聚合、`DISTINCT`、`GROUPING SETS` / `ROLLUP` / `CUBE` 与 `DISTINCT` 聚合（如 `COUNT(DISTINCT x)`）：

1. **线程局部预聚合 + Radix 分区全局聚合**：
   - **Stage 1（Local Pre-Aggregation）**：每个 `PipelineTask` 持有固定小容量（默认 `1 MiB` 或 `4096` 槽）无锁局部哈希表，使用 `brew-functions::AggregateFunction` 的 **In-Place 紧凑字节状态布局**（[vector-engine.md](vector-engine.md) 第 6.3 节：`[Key | SumState | CountState | AvgState]` 连续平铺，零逐组堆装箱）；局部表支持经第 4.4 节验证通过的**字典编码直通分组**；
   - **自适应局部旁路（Adaptive Pre-Agg Bypass）**：每批监测局部表降维比（输出组数 / 输入行数）；若高基数输入导致降维率 `< 10%`（几乎全是不重复键），自动放弃局部合并，直接按 Radix 哈希高位将原始输入或单行状态切分送入 `P` 个分区缓冲，省去无意义的局部查表与复制；
   - **Stage 2（Partitioned Global Merge）**：各分区由独立任务并行合并（批量调用 `AggregateFunction::combine_batch`），无全局大锁。
2. **确定性 Radix 分区 Spill**：
   - 当全局分区表或局部缓冲触发内存压力或 `ReclaimRequest` 时，挑选占用最大的若干 Radix 分区，直接将其 In-Place 紧凑聚合状态块（POD 状态零逐组序列化；变长状态经配套序列化钩子）经 `SpillManager` 顺序写出为分区溢出 Run 并立刻释放内存；
   - 全部输入消费完毕后，逐个分区读回内存哈希表与对应溢出 Run，调用 `combine_batch` 完成最终聚合态归并并经 `finalize_batch` 批量产出输出 `Chunk`；若单个分区合并后仍超预算，按下一轮 Radix 哈希位递归拆分（最多 `MAX_SPILL_DEPTH = 3`）。
3. **复杂聚合扩展**：
   - **`GROUPING SETS` / `ROLLUP` / `CUBE`**：在逻辑/物理层展开为共享输入扫描的多组局部/全局聚合管道（复用同一扫描 `MetaPipeline`，并附带 `GROUPING(...)` 位掩码列）；
   - **`DISTINCT` 聚合（如 `COUNT(DISTINCT a), SUM(DISTINCT b)`）**：单列 `DISTINCT` 优先改写为两阶段去重聚合；多列不同 `DISTINCT` 键在分区内按 `(group_key, distinct_col_idx, distinct_val)` 去重后再喂给各聚合态；
   - **单键低基数快速数组路径**：当分组键为窄域整数（如 `0..65536`）或经 `DictIdentity` 校验通过的紧凑单字典码且域宽满足预算时，直接走无哈希冲突的连续定长数组直索引聚合。

### 5.4 外部多路归并排序（External Sort）与有界 Top-N

1. **二进制保序归一化比较键（Normalized Sort Keys）**：
   - 将多列 `ORDER BY k1 ASC NULLS FIRST, k2 DESC NULLS LAST, ...` 编码为紧凑连续的定长前缀字节串，使多列复合比较退化为单次无分支 `memcmp`（或 `u64`/`u128` 寄存器比较）：
     - 有符号整数翻转符号位转为无符号大端序；IEEE-754 浮点按符号位规范化并统一 `-0.0`/`+0.0` 与 `NaN` 序；
     - `DESC` 对编码字节按位取反；
     - 可空列前置 1 字节空值标志（`NULLS FIRST`: `0x00` = NULL, `0x01` = Valid；`NULLS LAST`: `0x01` = Valid, `0x00` = NULL）；
     - 字符串利用 `StringView::inline_key()`（`<= 12B` 精确序）与 `prefix_be()` 构造定长前缀（默认 `16B` 前缀 + 变长平铺回退指针），在绝大多数键比较中零 arena 解引用决胜。
2. **内存有序 Run 构建与多路归并（`SpillManager`）**：
   - 每个 `PipelineTask` 在 `LocalState` 积累受控内存块，达到单 Run 上限或收到 `ReclaimRequest` 时执行原地基数排序（Radix Sort，优先用于定长前缀）+ PDQSort 精排，生成有序 Run 经 `SpillManager` 顺序落盘并立即释放内存；
   - `Finalize` 后采用 **`k`-路败者树（Loser Tree）** 流式归并全部内存与磁盘 Run，其中归并读入缓冲区总大小严格受 `QueryBudget` 限制；若 Run 数量 `R` 超过单轮最大归并扇入 `k_max = floor(merge_budget / (2 * spill_block_bytes))`，自动执行多趟分批归并（Multi-Pass Merge）收敛至最终单流输出。
3. **有界 Top-N 早剪枝与大 `N` 退化**：
   - 当 `limit + offset <= topn_max_heap_rows`（默认 `100_000` 行，且估算堆内存低于预算上限）时，执行 `PhysicalTopN`：每个 Task 维护局部有界最大/最小堆，堆满后立刻以 O(1) 堆顶比较过滤绝大多数不入围行，并将单调收紧的堆顶阈值原子发布至 `DynamicTopNBound` 反馈给 Cellar / Parquet 扫描层跳过整个文件与 Part；最终归并各 Task 局部堆并裁去 `offset`；
   - 当 `limit + offset` 超过阈值时，物理规划器（或在执行期堆内存受限时动态降级）直接切换为 `PhysicalSort + PhysicalLimit`，无缝复用 External Sort 外部多路归并，杜绝大 `LIMIT` 导致无界堆内存膨胀。

### 5.5 窗口函数（Window Functions）与大分区落盘

窗口算子按 `(PARTITION BY, ORDER BY)` 将输入整理为严格有序的分区流，兼顾流式低内存与大分区可控 Spill：

1. **按 `(PARTITION BY, ORDER BY)` 外排分区与排序**：
   - 多个窗口表达式若具有相同（或前缀兼容）的 `(PARTITION BY, ORDER BY)`，物理规划器将其合并至同一窗口阶段仅排序一次；
   - 分区与排序直接复用第 5.4 节的 External Sort 基础设施，跨分区排序天然支持 Spill 落盘。
2. **三档执行策略（流式优先，缓冲分层）**：

| 窗口帧与函数类别 | 典型代表 | 内存与计算复杂度 | 执行策略 |
| --- | --- | --- | --- |
| **流式零缓冲（Streaming O(1)）** | `ROW_NUMBER()`、`RANK()`、`DENSE_RANK()`、`LAG(x, k)`、`LEAD(x, k)`（小常数偏移 `k`）、`ROWS/RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` 运行聚合 | O(1) 或 O(`k`) 常量内存 | 边读取排序流边产出结果，无需缓存整分区；`RANK`/`DENSE_RANK` 仅保留当前对等组（Peer Group）首值与计数 |
| **滑动帧增量/分段树（Sliding Frame）** | `ROWS/RANGE/GROUPS BETWEEN M PRECEDING AND N FOLLOWING`（含时间窗口移动平均/分位数/求和） | 仅驻留活跃窗口帧或分页帧窗口 | 对 `AggregateFunction::supports_retract() == true`（如整数 `SUM`/`COUNT`）采用 O(1) 滑入+`retract_batch` 滑出；对不可逆聚合（如 `MIN`/`MAX`/浮点高精度 `SUM`）在帧上构建固定分支因子（如 64 叉）分段树实现 O(log W) 区间查询 |
| **全分区或超大缓冲帧（Buffered / Spillable Partition）** | `UNBOUNDED FOLLOWING`、`NTILE`、`PERCENT_RANK`、`CUME_DIST`、超大 `RANGE`/`ROWS` 滑动帧 | 受 `QueryBudget` 严格约束 | 将分区行按固定大小页（如 `64 KiB`–`256 KiB` 分区页）组织，配合页索引表；**超出内存预算时将非当前活跃窗口页经 `SpillManager` 落盘，按双指针滑动窗口按需换入页** |

3. **大分区可控落盘与内存安全兜底**：
   - 分区缓冲采用“**活跃双页窗（头指针页 + 尾指针页）驻留内存 + 冷页经 `SpillManager` 落盘**”的页式布局：无论单分区达到数百万还是上亿行，只要开启 `window_spill_enabled = true`（默认开启），其峰值内存严格受控于 `QueryBudget`，确保排序、全分区聚合（先一遍流式算总量，再二遍流式写出）与超大滑动帧均不会静默 OOM；
   - 若用户显式禁用窗口落盘或单行/不可逆全排序帧聚合态（如超大精确 `STRING_AGG`/`ARRAY_AGG` 单帧）自身超限，仍经 `MemoryReservation` 精确拦截并返回 `ErrorKind::ResourceExhausted`。

### 5.6 受控共享物化（Materialized CTE & `DelimJoin` 缓冲）

多次引用的 CTE 与 `DelimJoin` 外层共享输入在物理层表现为受控可 Spill 的 **`PhysicalMaterialize` Sink + 多读游标 `Source`**：

- 生产者 Pipeline 将输出 `Chunk` 脱离 `BufferPin`/`CachedBlockPin` 后写入共享块链；触及内存预算或 `ReclaimRequest` 时由 `SpillManager` 将冷块落盘，保留块目录与字节偏移；
- 所有下游消费 Pipeline 并发独立持游标顺序读取（支持各自独立过滤与投影）；
- 最后一个消费 Pipeline 结束（或取消）释放 `GlobalState` 的 `Arc` 时，立即释放内存块并删除对应 Spill 临时文件，无跨查询结果缓存残留。

## 6. DML、写路径与事务执行衔接

### 6.1 统一写算子流水线（SQL DML、结构化批量流与 `REWRITE`）

所有数据变更统一经由 `brew-exec` 写算子与 `brew-pipeline` 执行，共享同一套目标表绑定、类型转换、非空/Check/主键唯一性约束检查、默认列填充（使用 `TableDefinition` 的 `write_default`，严禁混用 `initial_default`）与冲突处理逻辑：

| 写语句 / 入口 | 执行拓扑与关键语义 |
| --- | --- |
| `INSERT INTO t VALUES ...` / `INSERT ... SELECT` / 结构化批量流 | 上游产生规范化 `Chunk` → 类型转换与约束校验算子 → 若有主键则经 `TableStorage::batch_lookup` 校验全局主键唯一性（发现重复即按 `ConstraintViolation` 中止整条语句）→ 进入 Cellar 写入 Sink |
| `INSERT ... ON CONFLICT (pk) DO NOTHING / DO UPDATE` | 先对输入批按主键批内去重/冲突检查，再调用 `TableStorage::batch_lookup` + `batch_fetch` 获取冲突旧行；`DO NOTHING` 丢弃命中行，仅写入未命中行；`DO UPDATE` 对命中行求值 `SET` 表达式与可选 `WHERE` 守卫后同批生成旧行删除 + 新行写入，未命中行直接插入 |
| `UPDATE t SET ... WHERE ...` | 扫描端（`S = 0` 线性读）筛出可见目标行并计算新列值；对有主键表同步检测主键列是否被修改或是否触发跨分区迁移，在单条原子 Head 记录中完成旧行删除（Key/Position DV）+ 新行写入 + 主键 L0 SST 迁移（保证全局每键恰 1 行） |
| `DELETE FROM t WHERE ...` | 扫描端（`S = 0`）定位目标行；有主键表生成 Key Deletion Vector + 主键 `Delete` 墓碑 L0 SST，无主键表生成绑定目标文件 `FileSeq` 与行号的 Position Deletion Vector |
| `COPY t FROM ...` | 由 `brew-formats` 外部格式源并行解码并喂入与 `INSERT ... SELECT` 完全一致的校验与写入 Sink，整条 `COPY` 按单条语句原子提交或回滚 |
| `REWRITE TABLE t [...]` | **100% 复用 Cellar 的水平/垂直 Data Compaction `brew-pipeline` 流水线**（[cellar.md](cellar.md) 第 7.2 节），以 `Background` 优先级按最新 `Schema`/`PartitionSpec`/`SortOrderSpec`/全局字典重写存量文件，走 `ReplaceFiles` 或新快照单记录替换，不另设独立重写通道 |

### 6.2 读依赖写 Read/Write Footprint 采集与可串行化冲突重试（I12）

为满足 [metastore-txn.md](metastore-txn.md) 不变量 **I12（每次提交后的表状态等价于按提交序逐个串行执行全部已接受写，且每主键至多 1 条存活行）**，执行引擎在写语句与显式事务的读/写算子中自动采集两类 Footprint，随提交送入 Cellar Head CAS 校验：

1. **Read Footprint 自动采集**：
   - **主键点查与唯一性探查（含未命中键）**：`PhysicalPkLookupScan`、唯一性校验与 `ON CONFLICT` 记录**全部探查过的主键集合（包括在快照中不存在的未命中键）**——防止并发事务插入该原本不存在的键造成幻读或重复插入；
   - **非主键扫描谓词与范围**：`UPDATE`/`DELETE ... WHERE`、`INSERT ... SELECT` 与多语句显式事务的 `PhysicalTableScan` 记录扫描所涉 `(TableId, scan_predicate, projected_columns)`；若谓词包含非确定性函数（`Volatile`），保守标记为全表读冲突 Footprint。
2. **Write Footprint 自动采集**：
   - 写算子按 Cellar 分级 Key Footprint 规范（PK Hash Bucket → 文件键列 `min/max` → 有序 64-bit 键摘要，小列表内联、大列表存 Blob 仅以引用计入 `H = 128 KiB`）记录所有写入、更新与删除的键集或目标文件位置。
3. **Head CAS 可串行化校验与有界冲突重试**：
   - 提交时若 Head 版本自快照起已前移，Cellar 针对快照后**每一条**已提交记录校验：是否修改了 Read/Write Footprint 命中的主键，或修改了在前像（原快照）或后像（胜者新行）满足扫描谓词的行；
   - 若无相交冲突（`compatible`），经失竞 `seq` 恢复（Buffer Shift）原样重试 Head CAS；
   - 若存在读依赖写冲突（`retryable`）：对于自动提交单条语句（且满足无外部流式不可重放副作用），引擎在有界重试上限 `dml_conflict_max_retries`（默认 `3` 次，配合随机指数退避）内以最新 `S = 0` Head 重新绑定/重跑该语句；超过上限或处于显式事务中已暴露中间读结果给客户端时，确定性返回 **`ErrorKind::WriteConflict`**（严禁静默覆盖或破坏串行化语义）。

### 6.3 大小写入分流与物理发布

写算子按写入体量与事务特征将批次智能分流至 Cellar 的两条原生落盘路径（二者均走同一 Head CAS 原子提交，无外部热写日志）：

| 写入形态 | 判定条件 | Cellar 落盘与发布机制 |
| --- | --- | --- |
| **小写入 / 热键微批** | 单笔写入行数/字节数低于阈值（默认 `< mem_tier_direct_vortex_bytes = 4 MiB`），或高并发点写/Upsert | 写入写节点原生 **Mem-tier** 内存写缓冲（按表分配单调 `seq`，本地立即可见），到达 SQL `COMMIT` 等确认点时经 `Writer::prepare_group` 组提交：极小载荷直接**内联进 Head Log 记录**（受 `R = 32 KiB` / `16 KiB` 溢出边界约束，仅 1 次 Head CAS 零独立数据文件 PUT），随后由后台 Checkpoint 按不变量 I16 单记录刷成 L0 `.vortex` 并清除 Shadow；小删除集 `<= 4 KiB` 经 `AddInlineDeleteFiles` 内联 |
| **大批量写入** | `INSERT ... SELECT`、`COPY FROM` 或单批 `>= 4 MiB` 批量写入 | 绕过 Mem-tier 堆积，由写算子并行按当前 `PartitionSpec` 与 `SortOrderSpec` 直接流式编码写出不可变终态键文件 `data/<table_id>/<write_id>_<n>.vortex`（同步产出 Footer 统计与 HLL Sketch）、合并 `delete_<uuidv7>.arrow` 以及 4 KiB 对齐主键 L0 SST `index/pk/<file_id>.sst`；所有对象并发上传完毕后经单次 Head CAS 原子发布（仅在 CAS 成功后确认 `COMMIT`，严禁提前确认，不变量 I2） |

### 6.4 单表事务、跨表 2PC 事务与会话状态机

查询引擎严格遵守 `brew-txn` 与 [metastore-txn.md](metastore-txn.md) 第 7 节的全部事务边界与错误处理规则：

- **单表事务**：自动提交单表 DML 或显式 `BEGIN ... COMMIT` 仅修改单张表时，整笔变更折叠为目标表 Head Log 的**单条原子记录**，经 1 次 Head CAS 完成定序、Footprint 校验与发布，提供读己之写与可串行化（I12）；
- **跨表多表事务（2PC）**：同一持久化挂载库内涉及多张表修改（含跨表 DML 与 DDL+DML 组合）时，走 `transactions/<id>/{intent,decision}` 五步 2PC 协议（`intent` → 各表 `Prepare` 预留 Footprint 与 Cutoff Cap → `create-if-absent` `decision` → 各表 `Resolve` 拷贝写入表日志 → 先删 `intent` 后删 `decision`），保证**写侧原子提交（全有或全无，不变量 I6）**；
- **明确不提供跨表原子快照隔离**：跨多表查询时，各表独立按自身 Head 确认 `(table, commit)` 快照；并发读者在多表完成 `Resolve` 的短暂窗口内可能看到一表已更新而另一表仍为旧版本。查询引擎不提供、也不在任何 SQL 接口或文档中承诺跨表原子快照隔离；
- **跨挂载库边界与会话状态机**：`TransactionCoordinator` 强制**多库只读 / 单持久写库**边界（会话临时表不占持久写库槽位）；显式事务中任何 Engine 接受后的解析、绑定、优化、执行错误或取消立即使会话进入 `Failed` 并启动后台回滚释放快照与写预留，直至客户端发 `ROLLBACK` 或 `COMMIT`（后者明确回报未提交）后回到 `Idle`；若存储协议故障导致提交结果未决，返回 **`ErrorKind::CommitOutcomeUnknown`**，严禁伪报已回滚或盲目重跑。

## 7. 外部格式与数据导入导出（`brew-formats`）

### 7.1 `brew-formats` 隔离边界与统一 `FileFormat` / `FileSource` 接入

`brew-formats`（Layer 3）是全 Workspace 中**唯一允许以正式依赖引入 `parquet`、`csv`、`serde_json`/JSON 解析与通用 `arrow` 生态的 Crate**（[workspace.md](workspace.md) 护栏第 8 条），彻底保持 `brew-cellar`、`brew-vortex` 与全部 Layer 0 Crate 零重格式依赖：

- **统一数据源接入**：Parquet、CSV、JSON/NDJSON、Arrow IPC 文件与外部裸 `.vortex` 均在 `brew-common` 的统一 `FileFormat` / `FileSource` 契约下注册为表函数（`read_parquet`、`read_csv`、`read_json`/`read_ndjson`、`read_arrow`、`read_vortex`），通过 `PhysicalTableScan` 接入 `brew-pipeline` 执行骨架，无须构造完整挂载库或 Catalog；
- **绕过共享缓存 + 全程受 `QueryBudget` 约束**：所有外部裸文件 I/O 经 `FileSystem::open(OpenPurpose::ExternalScan)` 直达 `IoManager`，**一律绕过原生库共享 `BufferManager` 块缓存**（托管归属决定缓存路由，而非格式种类），全部解码缓冲、预读窗口与导出写缓冲严格通过 `MemoryReservation` 归属 `QueryBudget`，在压力下自动收缩预读并施加 `WaitCause::SlowIo` / `WaitCause::OutputBackpressure` 背压；
- **外部文件一致性声明**：外部裸文件不受 Cellar Head Log 或保留窗口 `T` 保护；若扫描期间文件被外部进程原地改写、截断或删除，不保证可重复读，检测到格式损坏、长度不符或校验失败立即报 `ErrorKind::Corruption` / `ErrorKind::DataFileUnreadable`。

### 7.2 五类外部格式读写能力与流式导出规范

| 外部格式 | 读取入口与关键优化 | 导出入口（`COPY (...) TO`） | 内存与流控契约 |
| --- | --- | --- | --- |
| **Parquet** | `read_parquet(path[, options])`：支持精确列裁剪、Row Group / Page 级 Min-Max 与 Bloom 统计静态裁剪、**Runtime Filter 动态下推裁剪**、按 Row Group 切分 Morsel 并行扫描、异步列块预读，以及将 Plain/Dictionary/RLE 页直接解码为 `brew-vector::Chunk`（减少中间 Arrow 双拷贝） | `COPY (...) TO '...parquet'`：流式按目标 `row_group_size` 写出，支持 Zstd/Snappy/LZ4/Uncompressed 压缩、统计生成与字典编码 | 预读深度与 Row Group 缓冲受 `QueryBudget` 严格封顶；压力下动态收缩预读窗口 |
| **CSV** | `read_csv(path[, options])`：支持多字节分隔符/引号/转义完整确定性状态机（RFC 4180 + 自定义选项）；对无跨行引号歧义的大文件执行**按字节块并行切分扫描**（首尾换行边界精确对齐），支持列裁剪、样本自动 Schema/类型推断（含日期/时间戳格式探测）与可配置错误行策略（`on_error = 'fail' | 'skip' | 'null'`，并汇报跳过行统计） | `COPY (...) TO '...csv'`：多线程分块并行格式化（保留顺序模式或无序高速模式），支持 `HEADER`、自定义分隔符/引号/`NULL` 字符串与 gzip/zstd 流式压缩 | 按固定块大小（默认 `4 MiB`）流式读入与格式化，绝不将整文件载入内存 |
| **JSON / NDJSON** | `read_json` / `read_ndjson(path[, options])`：流式行级（NDJSON）与顶层数组（JSON Array）解析，支持按行边界并行块切分、投影列下推（跳过未引用字段值解析）、嵌套 `Struct`/`List` 直译为 `brew-vector` 嵌套列、样本类型推断与 `on_error` 策略 | `COPY (...) TO '...ndjson'` / `...json`：流式序列化 `Chunk`（含嵌套 `Struct`/`List` 与规范时间戳/Decimal 格式） | 有界行缓冲 + 单对象最大字节防护（默认 `64 MiB` 防畸形超长行 OOM） |
| **Arrow IPC** | `read_arrow(path)`（支持 Arrow IPC File 与 Stream 格式）：按 RecordBatch 切分流式读取并经 `brew-formats::arrow` 边界转换为 `brew-vector::Chunk`；同时向外部 SDK/进程内桥接提供独立的内存列式 Arrow 双向转换模块（**明确为内存交换边界，不作为核心压缩布局约束**） | `COPY (...) TO '...arrow'`：流式写出标准 Arrow IPC File/Stream（支持 LZ4/Zstd 帧压缩），往返保持列定义、值与 NULL 语义一致 | 边界转换按单 `Chunk`（`8192` 行）流式推进，不累积全表 Arrow 表 |
| **外部裸 Vortex** | `read_vortex(path)`：复用 Layer 1 `brew-vortex` 解码器，支持 Row Group/Part 统计裁剪、Runtime Filter 裁剪与压缩态直映，但按外部裸文件策略绕过 `BufferManager` | `COPY (...) TO '...vortex'`：复用 `brew-vortex` Writer，默认支持 `interop_strict_standard = true` 写出 100% 官方标准 `.vortex` 供第三方生态读取 | 单 Row Group（`122,880` 行）流式编码与刷盘，计入 `QueryBudget` |

**`COPY TO` 事务语义边界（与 L1 第 2 节严格一致）**：

- 外部导出文件本身不纳入 Cellar Head Log 提交或崩溃恢复，不承诺与库内修改跨系统原子提交；
- 若 `COPY TO` 在执行中途失败或被取消，引擎尽力清理未完成的外部输出文件；且**若该已受理的 `COPY TO` 位于显式 SQL 事务（`InTransaction`）内，其失败或取消仍使该显式事务转入 `Failed` 状态并触发整笔库内事务回滚**。

## 8. 可观测性、`EXPLAIN` / `EXPLAIN ANALYZE`、参数表与验收矩阵

### 8.1 `EXPLAIN` 与 `EXPLAIN ANALYZE` 统一结构

`EXPLAIN`、`EXPLAIN ANALYZE` 与 `system` 历史详细 Profile **共用同一套结构化树模型（`ExplainNode`）与指标定义**（[architecture.md](../arch/architecture.md) 第 5、7 节），支持 `TEXT` 树状展示与机器可读 `JSON` 输出：

- **`EXPLAIN [LOGICAL | PHYSICAL]`**：纯静态输出逻辑计划或物理计划及 Pipeline 拓扑，**绝不触发真实执行**；展示绑定 `ColumnId`/物理列位、优化后连接树（含 DPccp 评估配对数与是否降级贪心）、估算行数/字节、访问路径、Runtime Filter 生产/消费绑定及静态下推谓词；
- **`EXPLAIN ANALYZE`**：触发单次真实执行，实时返回与写入 `system` 历史表完全一致的实际执行剖析树：

```text
ExplainAnalyzeReport (同源于 QueryProfiler & system.query_profiles)
├── QuerySummary: query_id, sql_digest, plan_time_us (parse/bind/opt/phys),
│                 exec_wall_us, total_cpu_us, peak_memory_bytes,
│                 dpccp_pairs_evaluated, dpccp_fallback_reason,
│                 wait_breakdown_us { slow_io, external_input, output_backpressure, mem_reclaim, sched }
├── Pipelines[]: pipeline_id, meta_pipeline_id, priority, max_parallelism,
│                morsels_processed, tasks_spawned, bg_yield_count
└── Operators[] (树形嵌套):
    ├── identity: operator_id, name, pipeline_id, extra_info (keys/filters/dict_mode)
    ├── cardinality: estimated_rows, actual_rows, estimated_bytes, actual_bytes, chunks_out
    ├── timing: wall_us, self_cpu_us (扣除子算子), wait_us_by_cause
    ├── memory_and_spill: peak_mem_bytes, spill_triggered, spill_partitions,
    │                     spill_bytes_written, spill_bytes_read, spill_files_count,
    │                     skew_heavy_hitters_handled
    ├── cellar_scan (仅 Scan/PK Lookup 算子):
    │   ├── snapshot_commit, view_lag_s, confirm_head_us
    │   ├── files_total, files_pruned_partition, files_pruned_stats, files_pruned_rf, files_pruned_3gram
    │   ├── parts_total, parts_pruned_stats, parts_pruned_rf, parts_late_skipped
    │   ├── dv_files_applied, dv_inline_applied, rows_filtered_by_dv, mem_tier_rows_read
    │   └── pk_sst_probes, pk_bloom_negatives, pk_data_blocks_read
    └── vector_telemetry: fallback_count, fallback_rows, dict_passthrough_batches, dict_fallback_batches
```

### 8.2 核心可配置参数与默认阈值

| 序号 | 参数名 | 默认值 | 生效级别 | 作用与调优边界 |
| --- | --- | --- | --- | --- |
| 1 | `optimizer_dpccp_max_leaves` | `14` | 运行可调 | 内连接子图启用 DPccp 穷举的最大关系叶子数（对齐 BrewDB `main` 基线，超出直接走保底贪心） |
| 2 | `optimizer_dpccp_max_conditions` | `64` | 运行可调 | DPccp 搜索允许的最大条件数（含等价类隐含边） |
| 3 | `optimizer_dpccp_max_pairs` | `100000` | 运行可调 | DPccp 确定性候选配对评估上限（严禁替换为墙钟时间，确保计划 100% 确定性） |
| 4 | `optimizer_join_byte_weight_alpha` | `0.25` | 运行可调 | 连接代价模型中中间行宽字节量相对行数的权重系数 |
| 5 | `optimizer_metadata_exact_enabled` | `true` | 运行可调 | 是否启用基于 `exact == true` 且无未应用删除掩码/Mem-tier 差量的元数据直答优化 |
| 6 | `runtime_filter_enabled` | `true` | 运行可调 | 是否启用 Hash Join Build→Probe 的 Runtime Bloom + Min/Max Filter 动态下推 |
| 7 | `runtime_filter_max_build_rows` | `2000000` | 运行可调 | 构造 Runtime Bloom Filter 的最大 Build 侧行数上限；超限自动停用 Bloom（保留低开销 Min/Max） |
| 8 | `hash_join_initial_partitions` | `64`（2 次幂） | 运行可调 | Partitioned Grace Hash Join 初始 Radix 分区数 |
| 9 | `hash_agg_local_bypass_ratio` | `0.10`（10%） | 运行可调 | 两阶段 Hash Aggregation 局部预聚合降维率低于该值时自动旁路直接分区 |
| 10 | `spill_max_recursion_depth` | `3` | 运行可调 | Hash Join / Hash Agg 遇到严重倾斜或超大溢出分区时的最大递归重分区深度，超深切换分片回退 |
| 11 | `topn_max_heap_rows` | `100000` | 运行可调 | `PhysicalTopN` 走局部有界堆的最大 `limit + offset` 阈值；超出自动退化为 `External Sort + Limit` |
| 12 | `window_spill_enabled` | `true` | 运行可调 | 是否允许 Window 大分区缓冲页经 `SpillManager` 确定性落盘 |
| 13 | `dml_conflict_max_retries` | `3` | 运行可调 | 自动提交读依赖写遇可重试 `WriteConflict` 时按新 `S = 0` Head 自动重规划重试的最大次数 |
| 14 | `mem_tier_direct_vortex_bytes` | `4194304`（`4 MiB`） | 运行可调 | 写入批次绕过 Mem-tier 直接流式写出不可变 `.vortex` 的字节分流阈值 |
| 15 | `external_csv_chunk_bytes` | `4194304`（`4 MiB`） | 运行可调 | `brew-formats` CSV/NDJSON 并行扫描分块大小与单批流控粒度 |
| 16 | `external_json_max_object_bytes` | `67108864`（`64 MiB`） | 运行可调 | 单条 JSON/NDJSON 对象解析体积上限，防止畸形大行耗尽 `QueryBudget` |

### 8.3 完整验收测试与基准矩阵

所有验收项均须在自动化回归与基准套件中独立通过（所有性能数字须按 L0/L1 口径在固定硬件、数据与完整查询集下实测验收）：

| 编号 | 验收类别 | 测试构造、工作负载与故障注入方法 | 通过判定标准 |
| --- | --- | --- | --- |
| **1** | **Join Ordering 基准与确定性预算校验** | 构造三类拓扑基准：**星型（Star，6–14 表，含 TPC-H & JOB 子集）**、**链式（Chain，6–16 表）**与**稠密图（Dense/Clique，8–14 表，含触发 `100,000` 配对上限与 `>14` 叶子场景）**，分别记录规划耗时、规划峰值内存、估算/实测中间行数、总执行耗时；重复运行 20 次并人为施加 CPU 噪声干扰 | ① 任意拓扑与预算耗尽场景下，20 次运行产出的逻辑/物理计划树 **100% 字节级一致**（零墙钟抖动）；② 绝不产生多于原树的笛卡尔积；③ 复杂星型/雪花（如 TPC-H Q5/Q9）生成最优 Bushy/维度优先连接树，中间行数与执行耗时较未重排显著下降；④ 超 `14` 叶子或超 `100,000` 配对平滑降级贪心且规划峰值内存严格有界 |
| **2** | **多文件异构字典 + Mem-tier 混合分组与连接正确性** | 构造同一张表的混合数据：① 文件 1 含局部 `Dict`（`"a"->0, "b"->1`）；② 文件 2 含局部 `Dict` / `SHARED_DICT`（`"b"->0, "a"->1`，同码异值且 `is_stable == true`）；③ 文件 3/4 共享同代 `global_dictionary_v1`（版本递增追加）；④ 写节点 Mem-tier 与 Head Log 内联行（`StringView`/`Flat` 含 `"a"`, `"c"`, `NULL`）。执行 `GROUP BY`、`DISTINCT`、多表 `INNER/LEFT/ANTI JOIN` 与 `COUNT(DISTINCT)`，对照全 `Flat` 基准 | ① 所有结果（行集、计数、NULL 分组）与全 `Flat` 基准 **100% 逐行等价**；② 异构单文件 `Dict`/`SHARED_DICT` 与 Mem-tier 混合批次自动退化为标准解码或统一重编码（`EXPLAIN ANALYZE` 中 `dict_fallback_batches > 0`，绝不按原始码误合并）；③ 同代只追加 `global_dictionary_v1` 多文件成功命中直通路径（`dict_passthrough_batches > 0`） |
| **3** | **紧缩 `QueryBudget` 重算子强制落盘等价性与内存上界** | 将单查询 `QueryBudget` 收紧至输入数据量的 `5%–15%`（强制触发多分区落盘与多趟归并），分别执行：① **Hash Join**（覆盖 8 种连接语义、外连接未匹配行与单键 50% 极端倾斜）；② **Hash Aggregation & `DISTINCT`**（高基数分组 + `GROUPING SETS` + `COUNT(DISTINCT)`）；③ **External Sort & 大 `N` Top-N**（多列 `ASC/DESC` + `NULLS FIRST/LAST` + 长短混合字符串）；④ **Window Functions**（超大单分区 `ROWS`/`RANGE`/`GROUPS` 滑动帧与 `UNBOUNDED FOLLOWING`）；⑤ **Materialized CTE**。同步运行取消与磁盘写错注入 | ① 全部算子输出与全内存执行结果 **100% 逐行/逐序等价**；② 全程 `QueryBudget` 峰值受控内存严格不越界，不触碰 `8% ReservedHeadroom`，零 OOM；③ `EXPLAIN ANALYZE` 精确上报 `spill_bytes_written`/`spill_bytes_read`/`spill_files_count`；④ 正常结束、出错或取消后临时 Spill 文件数与内存预留全部严格归零 |
| **4** | **关联子查询去相关边界矩阵** | 覆盖全部易错 SQL 语义：① `EXISTS`/`NOT EXISTS`（含外层关联列为 `NULL`）；② `IN`/`NOT IN`（子查询空集、含 `NULL`、外层列为 `NULL`、位于 `WHERE` vs `SELECT` vs `OR`）；③ 关联标量聚合（`COUNT(*)`/`COUNT(c)`/`SUM`/`AVG` 在外层无匹配行时的空集补丁，以及带 `HAVING` 子句）；④ 非聚合标量 `SingleJoin`（0 行返 `NULL`、1 行返值、2+ 行确定报 `ConstraintViolation`）；⑤ 3 层嵌套关联与带 `LIMIT` 关联子查询；以固定版本 DuckDB 做差分比对 | 所有边界用例的逻辑计划均彻底消除关联嵌套循环（经 `DelimJoin`/`DelimGet`/`MarkJoin`/`SingleJoin`），结果值、列名、类型与错误类别与参考基准 **100% 一致** |
| **5** | **Cellar Scan 一致性、DV、PK-LSM-SST 与读超期 `T` 故障注入** | ① 对比副本 `S = 1 s` 与线性读/写语句 `S = 0`，注入 Head 响应超 `G = 10 s`；② 构造 `.vortex` + 外部/内联 Key/Position DV + Mem-tier + Head Log 内联行混读与跨分区主键迁移，验证 `PhysicalTableScan`、`PhysicalPkLookupScan` 与可选 `3-gram` 裁剪等价；③ 验证 `exact == true` 元数据直答与存在未应用 DV/Mem-tier 时自动关闭直答；④ 推进模拟时钟令扫描越过保留期 `T = 1 h` 并注入数据/DV/SST 对象缺失与 ETag 不匹配；⑤ 并发执行两笔交叉 `UPDATE ... WHERE` 验证 I12 Read/Write Footprint 串行化冲突重试 | ① `G` 超时返 `Timeout`，越过 `T` 返 **`QueryExpired`**，缺对象/坏校验返 **`DataFileMissing`/`DataFileUnreadable`/`Corruption`**，**零静默不完整结果**；② 主键点查缺失键 Bloom 拦截率 `> 99%`，与全扫结果 100% 一致；③ `exact == false` 或存在 DV/Mem-tier 时绝不走元数据直答；④ 写偏斜反例被 Footprint 精确拦截并按 I12 串行化重试或报 `WriteConflict` |
| **6** | **外部格式（Parquet/CSV/JSON/Arrow/Vortex）往返与大文件流式内存上限** | ① 分别对 Parquet、CSV（含跨行引号/转义/异常行 `fail`/`skip`/`null`）、JSON/NDJSON（含嵌套 `Struct`/`List`）、Arrow IPC 与外部标准 `.vortex` 执行 `COPY TO -> read_* -> INSERT INTO -> COPY TO` 完整往返校验（覆盖全支持类型与 NULL）；② 对大于 `QueryBudget` 10 倍的单一大 Parquet / 大 CSV / 大 NDJSON 文件执行流式扫描与导出；③ 显式事务中取消已受理 `COPY TO` | ① 全部五类格式列定义、值与 NULL 往返 **100% 一致**，Parquet 列裁剪与 Runtime Filter 跳过有效，外部文件读取确认绕过 `BufferManager` 共享缓存；② 10× 预算大文件全程流式完成，峰值内存严格低于 `QueryBudget` 且 `brew-cellar` 静态依赖树零引入 `parquet`/`csv`/`arrow`；③ 取消 `COPY TO` 尽力清理未完成外部文件且所在显式事务进入 `Failed` 并整笔回滚 |
