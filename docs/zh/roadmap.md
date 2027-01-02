# BrewDB 第一阶段工程实施路线图（M0–M5）

中文 · [English](../en/roadmap.md)

> **交付顺序**　M0.4 统一文件访问，M1 验证 BrewDB Ledger 的事务与恢复，M2 先交付 `BrewCatalog`。M3–M5 默认在托管表上验收。独立模式 ON.1–ON.5 在托管契约验证后并行推进，单独验收。

## 1. 文档定位与推进原则

### 1.1 文档定位与设计基线映射

本路线图位于全仓设计文档的工程落地层，将架构与详细设计转化为可直接拆分派工、逐 PR 验收、并行推进的工程执行蓝图：

- **上游目标与总体架构**：[产品定位与设计目标（L0）](arch/goal.md)、[总体架构（L1）](arch/architecture.md)。
- **7 篇 L2 子系统详细设计**：[Workspace 与基础契约](design/workspace.md)、[Runtime 与 Pipeline](design/runtime.md)、[向量引擎与函数体系](design/vector-engine.md)、[Ledger、Cellar Catalog 与事务](design/ledger-txn.md)、[Cellar 表格式与存储引擎](design/cellar.md)、[查询引擎与外部格式](design/query-engine.md)、[服务层、协议栈与可观测性](design/server.md)。

### 1.2 四条工程推进硬准则

1. **体积可控（1–2 PR 闭环）**：每个 Slice 的代码改动与测试闭环严格控制在 1–2 个可独立审查、独立合入 `main` / 主开发分支的 PR 规模内，禁止跨数周堆积不可审查的巨型分支。
2. **显式依赖。** 遵守 [Workspace](design/workspace.md) 五层依赖，按第 3 节依赖图并行推进。
3. **门禁先行（正/负例自动化验收）**：每个 Slice 必须自带可执行自动化测试与确定性门禁（含存储契约 C1–C9 正/负例、协议不变量 I1–I16 模型检验、压缩态 vs 强制 `Flat` 差分对照、紧缩 `QueryBudget` 强制 Spill 零 OOM 等价验证），未达门禁不得合入。
4. **契约优先（Trait / Schema / Guardrail 先行）**：在 M0 一次性冻结 `brew-common` 基础契约（含纯逻辑 `Schema`/`Field` 与模块化点分配置框架）、`brew-vector` 核心数据面（`Vector` 11 种 `Form`/无 Schema 热路径 `Chunk`/`Selection`/`BufferPin` 借用/`DictIdentity`）、共享 Runtime/Pipeline 底座、Store Contract C1–C9 抽象与 CI 依赖图护栏，并在 M1–M5 各入口 Slice 落实「契约 PR 先行」，彻底杜绝临时占位与跨层返工。

### 1.3 第一阶段边界与 Phase 2 延后项

本路线图严格对齐 [产品定位与设计目标（L0）](arch/goal.md) 第 6 节的第一阶段边界（Non-Goals）与后续演进方向，以下能力不在 M0–M5 内交付或新增设计文档：

- **跨表物理 Graph Link 延至 Phase 2**：Phase 1 不落地 `graph-link.md`，也不在对象存储原生不可变文件与后台 Compaction 体系上引入跨表物理行指针（Predefined Joins / CSR 邻接连接索引）维护；首版连接加速聚焦常规向量化执行、压缩态穿透执行与强 Runtime Filter（Range / Bloom / Exact Key Bitmap）/ Predicate Transfer（`brew-vector` 已于 `M0.2` 预留 `Form::Gathered`，Cellar 于 Head Log 预留表级 `features` 扩展位）。
- **可选单表辅助索引按实测热点驱动**：待 M4（`M4.4` 达成正确性基线并启动 `querybrew` 追踪）与 M5（`M5.4` 完整基准验收）跑通 TPC-H / ClickBench / Agent 基准并与原 `main` 完成逐题剖析后，再按实测热点按需评估单表不可变辅助索引（如 Value Postings、Text-gram Sketches、Certified Exact Summaries）以及 Phase 2 跨表 Graph Link（Join Index / 因子化执行）。
- **其余 Phase 2+ 延后能力**：多节点分布式执行（MPP）与多副本共享读、旁路维护节点与多写者扩展、外部湖表挂载（如 Iceberg），以及不阻塞 Phase 1 交付的可选演进项 RBAC 方案 B（`M5.5`）。

## 2. 宏观阶段总览（M0–M5）

| 阶段 | 阶段名称与核心目标 | 核心 Slice 集合 | 阶段端到端能力 | 阶段出口门禁（Exit Gate） |
| --- | --- | --- | --- | --- |
| **M0** | **工程底座、数据面与存储契约**：建立 22 成员 Workspace、`brew-vector` 核心数据面、共享 Runtime / Pipeline 骨架与条件写存储底座 | `M0.1`–`M0.4`（4 个） | 可编译的 5 层 Workspace、冻结的 `brew-vector` 11 种 `Form` 数据面与 `DictIdentity` 契约、面向真实 `Chunk` 的无丢唤醒 Morsel 引擎、分层内存与 S3-FIFO 块缓存、跨 S3/`file://`/`mem://` 的条件写存储层 | 8 条架构依赖护栏 0 违例（含 `brew-vector` 零 `brew-runtime` 依赖）；`Buffer::Pinned` 对齐与 `DictIdentity` 门禁通过；10 万次挂起/唤醒竞态 0 丢唤醒；Store Contract **C1–C9** 正/负例全过；`file://` 随机 `SIGKILL` 恢复 100% 通过 |
| **M1** | **BrewDB Ledger 与事务** | `M1.1`–`M1.4`（4 个） | 通用元数据存储、条件事务、持久决议和恢复 | 并发冲突、幂等提交、进程崩溃及丢应答回放通过 |
| **M2** | **托管 Cellar、Vortex 与表存储** | `M2.1`–`M2.8` (8) | 通过 BrewCatalog 建表、读写、点查、更新、压缩、回收并在重启后恢复 | 托管契约测试通过。`brew-vortex` 纯标准模式与官方参考双向交叉读写 100% 一致；13 编码压缩率零回归；PK Bloom 缺失键过滤 >99%；**I16** 原子清 Shadow 与手动 `REWRITE` / 独立 Index Compaction 全通过 |
| **M3** | **向量引擎内核与最小 SQL 闭环（Walking Skeleton）**：补齐 `brew-vector` 完整算子原语、`brew-expr`、`brew-functions`、SQL 前端与基础执行 | `M3.1`–`M3.4`（4 个） | 进程内可通过 `brew-engine` 在 `file://` 与 S3 兼容存储双路径端到端执行基础建表、写入、扫描、主键点查与简单分析 SQL | 11 种 `Form` × `Selection` × `Validity` 与强制 `Flat` 100% 等价；零独立 `FunctionRegistry`；Cellar Scan `S`/`G`/`T` 与 `QueryExpired` 故障注入通过；双存储路径端到端 SQL 用例全绿 |
| **M4** | **完整优化器、可控 Spill 重算子与外部格式**：补齐去相关、DPccp、全套 Spill 重算子、I12 DML 与 `brew-formats` | `M4.1`–`M4.5`（5 个） | 具备完整分析 SQL 能力（TPC-H / ClickBench / 关联子查询 / 窗口）、紧缩内存稳定落盘、I12 可串行化 DML 与 5 类外部格式互操作 | DuckDB 差分测试核心分析集 100% 等价；DPccp 20 次重复规划字节一致；5%–15% `QueryBudget` 强制 Spill 零 OOM 等价；异构字典混合分组 0 错并；`brew-cellar` 静态依赖零重格式污染 |
| **M5** | **服务层、双协议与可观测性交付**：交付独立 `brewdb` 服务、BrewTap V1、`brewtap` CLI、PG Wire v3、安全治理与整机验收 | `M5.1`–`M5.4`（4 个）+ 可选 `M5.5` | 可独立部署的单机数据库服务，支持双协议接入、TLS/SCRAM/Token、两级授权、18 张 `system.*` 视图、Ops HTTP 与完整整机/基准验证 | BrewTap 单在途/TCP 背压/`< 100 ms` 取消释放达标；`psql`/`tokio-postgres`/`psycopg`/JDBC 全绿；冷启 Fail-Closed 与优雅停机 0 泄露；启动 L0/L1 DuckDB ≥10× 与 `main` 零回归基准实测验收 |
| **ON** | **Cellar 内置独立 Catalog** | `ON.1`–`ON.5`（5 个） | Head Log、Lease、检查点、2PC 与 GC | M2.3 轨迹对照、冷开 2 RTT、不确定写收敛和 I1–I16 正负例通过 |

## 3. 并行开发拓扑（DAG 与汇合点）

主线从 M0.4 进入 M1。M2.2c-1 提供内存中的 Vortex 文件读写，随后 M2.2c-2 的清单集成与 M2.4 的数据文件开发可以并行。M3.1 的向量内核可在 M0.2 后启动。M2.3 是首个可验收的托管元数据闭环。M2.8 汇合真实数据读写，M3.4 再通过 SQL 验收。图中的箭头表示前置依赖。

```mermaid
flowchart LR
    M01["M0.1 Workspace 骨架与依赖门禁"]
    M02["M0.2 brew-vector 核心数据面契约"]

    subgraph T1["主线 · 文件系统与托管元数据"]
        direction LR
        M03["M0.3 Runtime 与 Pipeline 骨架"]
        M04["M0.4 条件写原语与 Store C1–C9"]
        M11["M1.1 Ledger contract"]
        M12["M1.2 Durable Ledger"]
        M13["M1.3 Atomic decisions"]
        M14["M1.4 Transactions and recovery"]
        M21["M2.1 CellarCatalog and state"]
        M03 --> M03d["M0.3d 受管分配"] --> M03e["M0.3e 指标框架"] --> M03f["M0.3f 进程日志"] --> M04 --> M11 --> M12 --> M13 --> M14 --> M21
    end

    subgraph T2["工作流 2 · 列式文件与表存储线"]
        direction LR
        M24["M2.4 Vortex 数据文件与 13 种编码"]
        M25["M2.5 4 KiB 主键 LSM-SST (primary_key_lsm_v1)"]
        M26["M2.6 Mem-tier / 内联小写与 I16"]
        M27["M2.7 Deletion Vector 与 Coverage"]
        M28["M2.8 统计 / TTL / Compaction / REWRITE"]
        M22ab["M2.2a–b 表元数据与提交"]
        M22c1["M2.2c-1 Vortex 内存读写"]
        M22c2["M2.2c-2 清单根与叶"]
        M22def["M2.2d–f 检查点、Catalog 与 BrewCatalog"]
        M23["M2.3 Managed contract tests"]
        M21 --> M22ab --> M22c2 --> M22def --> M23 --> M25
        M22c1 --> M22c2
        M22c1 --> M24
        M24 --> M25
        M25 --> M26 --> M27 --> M28

    end

    subgraph T3["工作流 3 · 向量执行内核与 SQL 前端线"]
        direction LR
        M31["M3.1 brew-vector 算子原语与 brew-expr 融合内核"]
        M32["M3.2 Parser / Binder / system 函数注册"]
        M31 --> M32
    end

    subgraph T4["工作流 4 · 验证基建线"]
        direction LR
        H1["C1–C9 正/负例与 SIGKILL 测试框架"]
        H2["I1–I16 Stateright 模型检验与代理注入框架"]
        H1 --> H2
    end

    M01 --> M02
    M02 --> M03
    M02 --> M22c1
    M03 --> M22c1
    M02 --> M31
    M01 --> H1

    H1 -.->|"驱动验收"| M04
    H2 -.->|"驱动验收"| ON5
    M23 --> M32
    M23 --> ON1["ON.1 Head Log"] --> ON2["ON.2 Lease"] --> ON3["ON.3 Replay"] --> ON4["ON.4 2PC"] --> ON5["ON.5 GC + I1–I16"]
    M28 --> ON5

    G_M2(("汇合点 M2 · Cellar 存储闭环"))
    M28 --> G_M2

    subgraph S3["M3 · Walking Skeleton 汇合"]
        direction LR
        M33["M3.3 Pipeline 调度与 Cellar 深度扫描"]
        M34["M3.4 基础算子与 brew-engine 双存储 SQL 闭环"]
        M33 --> M34
    end

    G_M2 --> M33
    M32 --> M33

    G_M3(("汇合点 M3 · 最小 SQL 闭环"))
    M34 --> G_M3

    subgraph S4["M4 · 完整分析引擎与外部格式"]
        direction LR
        M41["M4.1 逻辑优化与 DelimJoin/MarkJoin 去相关"]
        M42["M4.2 代价模型与有预算 DPccp"]
        M43["M4.3 可控 Spill I (HashJoin / HashAgg)"]
        M44["M4.4 可控 Spill II (Sort / TopN / Window)"]
        M45["M4.5 I12 DML Footprint 与 brew-formats"]
        M41 --> M42
        M43 --> M44
    end

    G_M3 --> M41
    G_M3 --> M43
    G_M3 --> M45

    G_M4(("汇合点 M4 · 完整分析引擎"))
    M42 --> G_M4
    M44 --> G_M4
    M45 --> G_M4

    subgraph S5["M5 · 服务层、双协议与整机交付"]
        direction LR
        M51["M5.1 brew-server 启停 / 会话 / 取消 / 配置"]
        M52["M5.2 BrewTap V1 与 brewtap CLI"]
        M53["M5.3 PG Wire v3 与生态驱动"]
        M54["M5.4 两级授权 / system.* / Ops HTTP / 整机验收"]
        M55["M5.5 (可选演进) RBAC 方案 B"]
        M51 --> M52
        M51 --> M53
        M52 --> M54
        M53 --> M54
        M54 -.-> M55
    end

    G_M4 --> M51
```

## 4. 各模块核心接口冻结阶段与契约先行规范

为在并行开发中同时避免“因底层缺失被迫写临时占位类型导致大面积返工”和“在未触及真实约束前过早锁死高层签名导致僵化”，全仓 23 个成员实行**三层分阶段接口冻结策略**。

### 4.1 三层接口冻结策略

1. **设计基线。** 以 [Workspace](design/workspace.md) 的目标依赖图和 [Catalog 契约](design/ledger-txn.md) 为准。M1.2 选择存储后端。M2.2 先确定 Cellar 编码及 Catalog 语义，再设计 Ledger 映射。
2. **Layer 0/1 跨并行流共享代码接口（M0 冻结）**：凡被多条并行工作流直接引用的公共类型、数据面与底层 Trait，均在 M0 一次性冻结为真实可编译 Rust 代码，零临时占位：
   - **`M0.1`（`brew-common` 及 LCA 边界归位）**：冻结纯 `std` 零外部依赖的 `DatabaseId`、`QueryId`、`LogicalType`、纯逻辑 `Schema`/`Field`、`BrewError`/`ErrorKind`（统一 `Fenced`）、模块化点分配置框架（`config_namespace!` / `ConfigOptions` / 6 级优先级 / 原子校验 / 4 层快照 / `TableConfigOverrides`）、各目标 Crate 的 LCA 迁入契约与 8 条 CI 依赖护栏；
   - **`M0.2`（`brew-vector` 数据面）**：冻结 `VECTOR_SIZE = 8192`、三态 `Buffer<T>` 与 `BufferPin` 借用、`Validity`/`Live<'l>`、`Selection`、16B `StringView`、11 种 `#[non_exhaustive] Form`、物理 `Data`、无 Schema 热路径 `Chunk`（含 `validate_against(&brew_common::Schema)`）、`DictIdentity` 与最小构造，使 `brew-pipeline` 与 `brew-vortex` 自首日起直接面向真实类型编译；
   - **`M0.3`（`brew-runtime` / `brew-pipeline`）**：冻结 `WorkerPool`/`MemoryManager`/`BufferManager`/`IoManager` 资源底座 Trait 及 `Source`/`Operator`/`Sink`/`PipelineSchedule`/`TaskState`/`CancelToken` 执行骨架；
   - **`M0.4`（`brew-filesystem` Store C1–C9）**：冻结条件写存储原语 Trait（`put_immutable`/`If-Match` CAS/`probe_conditional_writes`）及 Store Contract（C1–C9）正/负例合规接口。
3. **子系统对外边界接口（按阶段入口 Slice「契约 PR 先行」冻结）**：M1–M5 的中高层子系统不在 M0 过早锁死签名，而是在进入对应阶段入口 Slice 时强制以**「契约 PR 先行」**方式分两步推进：
   - **第一步（契约 PR）**：首个小 PR 仅提交该子系统对外公开的 Rust Trait、核心结构体/枚举签名、二进制布局、Wire 帧结构与错误码映射，附最小编译桩与注释，经跨模块评审合入后即成为下游并行流的稳定编译基线；
   - **第二步（实现与门禁 PR）**：在冻结签名之上填充内部算法实现、故障注入与自动化验收门禁；若后续确需调整跨 Crate 公开签名，必须以显式变更 PR 同步更新全部受影响调用方与对应 L2 设计文档。

### 4.2 全仓 23 成员核心 Rust 接口冻结阶段对照表

| 序号 | 成员 | 层级/类型 | 冻结机制 | 冻结入口 Slice | 冻结的核心对外接口（Trait / 类型 / Schema / 协议） |
| --- | --- | --- | --- | --- | --- |
| 1 | `brew-common` | Layer 0 · `lib` | M0 冻结 | `M0.1` | `DatabaseId`、`QueryId`、`LogicalType`、纯逻辑 `Schema`/`Field`、`BrewError`/`ErrorKind`（统一 `Fenced`）、模块化点分配置框架（`config_namespace!` / `ConfigField` / `ConfigExtension` / `ConfigOptions` / `TableConfigOverrides`） |
| 2 | `brew-vector` | Layer 0 · `lib` | M0 冻结 + 契约扩展 | `M0.2`（数据面）、`M3.1`（原语内核） | `M0.2` 冻结 `Vector`、11 种 `Form`、`Data`、无 Schema 热路径 `Chunk`（含 `validate_against(&brew_common::Schema)`）、`Buffer<T>`、`BufferPin`、`validate_vector_chunk_size`、`Validity`/`Live<'l>`、`Selection`、`StringView`、`DictIdentity`；`M3.1` 冻结 `for_each_layout!` 算子原语与字典校验内核 |
| 3 | `brew-runtime` | Layer 0 · `lib` | M0 冻结 | `M0.3` | `WorkerPool`/`RunnableTask`/`WorkerLease`/`TaskPriority`、`MemoryManager`/`MemoryTracker`/`Allocator`/`Allocation`/`Arena`/`MemoryManagerConfig`/`MemoryScope`/`MemoryPool`/`MemoryReservation`/`SpillHandle`、`BufferManager`/`BlockId`/`CachedBlockPin`、`OpenPurpose`/`CachePolicy`/`IoManager`/`IoBackend` |
| 22 | `brew-filesystem` | Layer 0 · `lib` | M0.4 | `M0.4` | `FileSystem`, `FileId`、`FileHandle`, `FileSystemConfig`, `FileOpenOptions`, C1–C9 |
| 4 | `brew-pipeline` | Layer 0 · `lib` | M0 冻结 | `M0.3` | `Source`/`Operator`/`Sink`、`SourceResult`/`OperatorResult`/`SinkResult`/`FinalizeResult`、`Pipeline`/`MetaPipeline`/`PipelineBuilder`/`PipelineSchedule`/`Event`、`TaskState`/`WaitCause`/`CancelToken` |
| 5 | `brew-ledger` | Layer 1 · `lib` | 契约先行 | `M1.1`–`M1.4` | 版本化键值、快照、条件事务与决议查询，嵌入式后端采用 SlateDB |
| 23 | `brew-ledger-slate` | Layer 1 · `lib` | M1.2c | `M1.2c-2` | 持久化 Ledger 与私有文件系统适配器。 |
| 6 | `brew-txn` | Layer 1 · `lib` | 契约 PR 先行 | `M1.4` | `TransactionManager`、`Transaction`、`MetaTransaction`、`TransactionContext`（`Idle`/`InTransaction`/`Failed`）与 `TxnState` |
| 7 | `brew-vortex` | Layer 1 · `lib` | 契约 PR 先行 | `M2.2c-1`, `M2.4` | 内存中的完整 Vortex 文件读写与基础数组编码、`.vortex` Footer/Postscript 布局、`vortex_core_v1`/`vortex_brew_ext_v1` 编码 ID 注册、`VortexFileFormat`（实现 `FileFormat`）、`VortexReader`/`VortexWriter`、`Chooser`/`tally` 与 HLL/KMV 统计接口 |
| 8 | `brew-cellar` | Layer 2 · `lib` | 契约 PR 先行 | `M2.1`, `M2.2a`–`M2.2b`, `M2.2c-2`, `M2.2d`, `M2.5`–`M2.8`, `ON.1`–`ON.5` | `CellarCatalog`, `TableState`, `TableMetadata`, `ManifestRoot`, `ManifestLeaf`, `Action`, `Commit`, `apply`, `TableStorage`, `batch_lookup` / `batch_fetch`, Mem-tier, DV, `TtlSpec`, `ReplaceFiles`. ON → `ObjectNativeCatalog`, Head Log, Lease, 检查点, 2PC. |
| 9 | `brew-catalog` | Layer 2 · `lib` | 契约 PR 先行 | `M2.2e`–`M2.3`, `M3.2` | `BrewCatalog`, 库内 DDL 协调, `CatalogNamespace`, `TableEntry`, `ResolutionFingerprint`, 内置函数目录 |
| 10 | `brew-expr` | Layer 3 · `lib` | 契约 PR 先行 | `M3.1` | 共享 `ExprArena`/`ExprId`、分阶段 `ColumnRef::{Bound,Input}`、`ExprNode`、`validate_logical`/`validate_physical`、`ExpressionExecutor`/`ExpressionState` 与 `KernelKind`/`FormTag` `Fallback` 观测接口 |
| 11 | `brew-functions` | Layer 3 · `lib` | 契约 PR 先行 | `M3.2` | `FunctionDescriptor`（`Volatility`/`NullBehavior`/`ErrorBehavior`）、`ScalarFunction`、`AggregateFunction`（In-Place 紧凑字节态布局）、`WindowFunction`、`TableFunction`/`TableBatchResult` 与 `register_builtins` |
| 12 | `brew-parser` | Layer 3 · `lib` | 契约 PR 先行 | `M3.2` | SQL `Parser` 入口、不可变语句/表达式 `AST` 定义与词法/语法位置 `Span` 错误契约 |
| 13 | `brew-planner` | Layer 3 · `lib` | 契约 PR 先行 | `M3.2`（逻辑）、`M3.3`/`M4.2`（物理/代价） | `M3.2` 冻结 `Binder` 与强类型 `LogicalPlan` IR；`M3.3` 冻结 `PhysicalPlan` 与物理列位重映射接口；`M4.2` 冻结 `JoinOrderSolver` Trait 与确定性 `JoinOrderBudget` |
| 14 | `brew-exec` | Layer 3 · `lib` | 契约 PR 先行 | `M3.3`（扫描）、`M4.3`/`M4.5`（Spill/DML） | `M3.3` 冻结 `ExecutionContext`、三类扫描算子与 Runtime Filter 接口；`M4.3` 冻结 `SpillManager` 接口；`M4.4` 冻结 `ExplainAnalyzeReport`；`M4.5` 冻结 DML Read/Write Footprint 契约 |
| 15 | `brew-formats` | Layer 3 · `lib` | 契约 PR 先行 | `M4.5` | 基于 `FileFormat` 的 5 类外部格式表函数（`read_parquet`/`read_csv`/`read_json`/`read_ndjson`/`read_arrow`/`read_vortex`）、`COPY FROM/TO` 流式 Sink 与独立 `arrow` 内存双向转换接口 |
| 16 | `brew-engine` | Layer 4 · `lib` | 契约 PR 先行 | `M3.4`（引擎）、`M5.1`/`M5.4`（服务/鉴权） | `M3.4` 冻结 `Engine`/`DatabaseManager`/`Session` 与结果流接口；`M5.1` 冻结启停/配置/取消接口；`M5.4` 冻结 `Authenticator`、`Authorizer`（`AuthzObject`/`PrivilegeAction`）与 `system.*` 虚拟表接口 |
| 17 | `brew-tap` | Layer 4 · `lib` | 契约 PR 先行 | `M5.2` | `"BTAP"` 16B 帧头与 `Version = 1` Wire Schema、`brew_vec_v1`/`arrow_ipc_v1` 列式载荷编解码契约，以及默认编解码与 `client` feature（`Client`/`IngestWriter`）隔离边界 |
| 18 | `brew-pgwire` | Layer 4 · `lib` | 契约 PR 先行 | `M5.3` | PG Wire v3 帧编解码、Simple/Extended/Pipelining/`CancelRequest` 状态机、`BrewError::ErrorKind -> SQLSTATE` 确定性映射与类型 OID 编解码契约 |
| 19 | `brew-server` | Layer 4 · `lib` | 契约 PR 先行 | `M5.1` | `Server` 监听与优雅启停控制、`SessionRegistry`/`SessionState`、`CancelRegistry`、连接准入护栏与严格只读 Ops HTTP（`/healthz`/`/readyz`/`/metrics`）接口 |
| 20 | `brewdb` | Layer 4 · `bin` | 契约 PR 先行 | `M5.1` | 服务端 CLI 参数、4 层优先级配置加载、`SIGTERM`/`SIGINT` 优雅停机信号契约与退出码约定 |
| 21 | `brewtap` | Layer 4 · `bin` | 契约 PR 先行 | `M5.2` | 客户端 CLI 参数、REPL/脚本执行契约、`Ctrl-C` 跨连接 `Cancel` 语义、流式导入命令参数与 `EXPLAIN ANALYZE` 渲染约定 |

## 5. 实施清单（29 个主线 Slice、5 个独立模式 Slice、1 个可选演进 Slice）

> 工作区共有 21 个库、2 个二进制，共 23 个业务成员，另计工具 `xtask`。五层依赖保持单向，同层依赖也必须无环。

---

### 阶段 M0 · 工程底座、数据面与存储契约（4 个 Slice）

#### `M0.1` · Workspace 骨架、`brew-common` 基础契约与 CI 依赖门禁

- **涉及 Crate**：根 Workspace（`Cargo.toml`、`deny.toml`、`xtask`）、`brew-common` 及全部 21 个成员骨架（19 库 + `brewdb`/`brewtap` 2 二进制）。
- **前置依赖**：无（首期起点）。
- **核心交付内容**（依据 [workspace.md](design/workspace.md) 第 2–6 节）：
  - 初始化 `crates/`（19 个库）与 `bins/`（`brewdb`、`brewtap`）物理目录结构与根 `Cargo.toml` 共享依赖；
  - 在 `brew-common` 冻结纯 `std` 零外部依赖的 `DatabaseId`、`QueryId`、`LogicalType` 基础类型与语义规则、纯逻辑 `Schema`/`Field`（无 `ColumnId`、允许同名与派生列）、`BrewError`/`ErrorKind` 分类（统一 `Fenced`）及模块化点分配置框架（`config_namespace!` / `ConfigField` / `ConfigExtension` / `ConfigOptions` / 6 级优先级 / 原子校验 / 4 层快照 / `TableConfigOverrides`）；并在设计文档中明确局部契约的 LCA Crate 归属边界（`brew-vector::BufferPin`、`brew-runtime::{CachedBlockPin, OpenPurpose, CachePolicy, BlockId, MemoryManagerConfig}`、`brew-cellar::{Snapshot, GenerationId, Visibility, DeleteKind, WriteId, FileSeq}`、`brew-cellar::LeaseGeneration`、`brew-formats::{FileFormat, FileSource}`；未进入对应 Slice 的下游 Crate 仅保留最小骨架，待进入各自 Slice 时结合真实上下文落地）；
  - 在 `xtask` 与 `deny.toml` 落地 8 条架构依赖护栏自动化校验脚本（基于 `cargo metadata --format-version 1` 与 `cargo-deny`）。
- **强制自动化验收门禁**：
  - `cargo check --workspace --all-targets` 零警告通过；
  - 全部 6 项静态校验清单通过（[workspace.md](design/workspace.md) 第 6.2 节）：全图严格 DAG、`brew-vector` 与 `brew-runtime` 零互依赖、`brew-ledger` 零上层/外部 DB 依赖、`brew-cellar` 零 SQL/重格式依赖、`brewtap` 零服务端依赖、`brew-server` 禁用 `brew-tap/client`。

#### `M0.2` · `brew-vector` 核心数据面契约

- **涉及 Crate**：`brew-vector`（Layer 0，仅依赖 `brew-common`）。
- **前置依赖**：`M0.1`。
- **核心交付内容**（依据 [vector-engine.md](design/vector-engine.md) 第 2–4 节与 [query-engine.md](design/query-engine.md) 第 4.4 节）：
  - 冻结 `VECTOR_SIZE = 8192`、`'static + Send + Sync` 三态 `Buffer<T>`（`Owned`/`Shared`/`Pinned` + 对齐安全校验 + `detach_pin()` + `BufferPin` 只读借用与精确单次记账辅助）；
  - 冻结三态 `Validity` + `Copy` 视图 `Live<'l>` + `normalize(len)`、双态延迟 `Selection`（64 行字位图 + `OnceLock<Vec<u32>>`）、统一 16B `StringView`（单 arena `u64` 偏移布局）、11 种 `#[non_exhaustive] Form`（`Flat`/`Constant`/`Sequence`/`Dictionary`/`Gathered` 含 `fold_over_source = false`/`BitPacked`/`Rle`/`StringView`/`Fsst`/`List`/`Struct`）、物理存储 `Data` 与 `Chunk`；
  - 冻结 `DictIdentity` 码空间身份枚举（`Local`/`SharedValuesArc`/`Global` 与 `is_code_space_compatible`）及最小安全构造/切片/元数据访问方法；**严格不含复杂表达式求值器、压缩态融合内核与重算子原语**（归属 `M3.1`），让 `brew-pipeline` 与 `brew-vortex` 从第一天起零占位直连真实数据面。
- **强制自动化验收门禁**（[vector-engine.md](design/vector-engine.md) 第 1.1、2、3 节与 [workspace.md](design/workspace.md) 第 5 节）：
  - `cargo tree -p brew-vector --edges normal` 严格校验 `brew-vector` 零 `brew-runtime`/`arrow`/`parquet`/网络库依赖；
  - 单元测试全覆盖 11 种 `Form` 与 `Chunk` 构造、`Buffer::Pinned` 非对齐拒收与 `detach_pin()` 归零、`Validity::normalize(len)` 自动坍缩、`Selection` 位图态零索引分配及 `DictIdentity::is_code_space_compatible` 正/负例边界。

#### `M0.3` · 单机共享 Runtime 底座与无丢唤醒 Pipeline 执行骨架

- **涉及 Crate**：`brew-runtime`、`brew-pipeline`。
- **前置依赖**：`M0.1`、`M0.2`（`brew-pipeline` 直接面向 `M0.2` 真实 `brew-vector::Chunk` 编译，零临时占位；`brew-runtime` 部分可在 `M0.1` 后同步启动）。
- **核心交付内容**（依据 [runtime.md](design/runtime.md) 第 2–7 节）：
  - `brew-runtime`：`WorkerPool`（同步 OS 线程池、3 级优先级 `Interactive`/`Analytical`/`Background`、Chase-Lev Work-Stealing、后台 `25%` 配额与弹性借用、`WorkerLease` Morsel/Chunk 边界让出）；`MemoryManager`（`MemoryTracker`、`MemoryScope`、`MemoryPool`、`MemoryReservation`、`MemoryManagerConfig`、`ThreadLocalSlab = 512 KiB`、`transfer_to` 原子移交、4 段水位 `75%/85%/92%` + `8% ReservedHeadroom` + `SpillHandle`）；分片 S3-FIFO `BufferManager`（64–256 分片、`Small 10%`/`Main 90%`/`Ghost`、按 `QueryId` 去重 Pin 上限、`CachedBlockPin::as_bytes()` 零依赖 `brew-vector`）；`FileSystem` 与 `IoManager`（`OpenPurpose`/`CachePolicy`、`IoUringBackend` 默认 `O_DIRECT` + 4 KiB 对齐缓冲池 + 非对齐切片/尾块截断、`tmpfs` 自动降级、`PosixPoolBackend` 回退、双资源原子准入与 15% 提交保留槽位）；
  - `brew-pipeline`：`Source`/`Operator`/`Sink`、`Pipeline`/`MetaPipeline`/`PipelineBuilder`/`PipelineSchedule`、`Event` 依赖推进、7 态 `TaskState` 无丢唤醒原子状态机、`CancelToken` 与 `inflight_io == 0` 清理屏障。
- **强制自动化验收门禁**（[runtime.md](design/runtime.md) 第 8 节全部 10 项）：
  - 单核慢读不阻塞热读 + 10 万次同纳秒 `commit_suspend`/`wake` 竞态压测：**0 丢唤醒、0 双唤醒、0 重复消费**；
  - 取消与迟到 I/O 清理后预留/Pin/临时文件归零；Thread-Local Slab 与 `transfer_to` 零波动；4 段水位与 `8% ReservedHeadroom` 不可透支验证；S3-FIFO 抗 5× 冷扫污染对照 LRU；按 Query 去重 Pin 上限；`O_DIRECT` 非对齐读/尾块精确截断及 `tmpfs` 降级；后台任务在 Chunk 边界快速让出。

**M0.3d 排在 PR-0.3c 之后、M0.4 之前。** 按 [Runtime 第 4 节](design/runtime.md)冻结以 Engine 为根的 `MemoryTracker` 树、预留消费、受管 `realloc`、字节 Arena 和 I/O 复用。直接注册和消费 `WorkerPoolConfig`、`MemoryManagerConfig`、`BufferManagerConfig`、`IoManagerConfig`。验证压力更新一致性、祖先拒绝回滚、共享祖先零波动、管理器销毁后最终释放及 Pipeline 与 Vector 的 Pin 契约。Runtime 默认沿用宿主分配器，启用 `brew-runtime/keg` 可直调 `KegAllocator`。`brewdb` 不注册全局分配器，也不转发分配器特性。后续通过启动配置统一选型。通过[隔离实验](../perf/1-managed-allocation.md)对比两种构建。验证按页收缩、压力或准入失败时清理、共享缓存统计、物理清理不改变预留及并发清理时存活映射安全。

**M0.3e 排在 M0.3d 之后、M0.4 之前。** 冻结纯 `std` 的[指标框架](design/workspace.md#45-共享指标)和 [Runtime 注册](design/runtime.md#72-运行时指标)。验证共享计数器与仪表句柄、两位有效数字的原子 HDR 直方图、注册校验与整批回滚、弱引用生命周期，以及服务进程同一注册表与五个组件快照及启用时的进程级 Keg 快照一致。通过[并发写入与采集对照](../perf/2-histogram.md)比较互斥锁和每 Worker 本地合并。导出与性能剖析留在后续阶段。 验证[分片记账](../perf/3-memory-tracker.md)、跨线程释放、扩缩及归属移交，保持准入和预留峰值语义。

**M0.3f 排在 M0.3e 之后、M0.4 之前。** 冻结[进程日志](design/workspace.md#46-进程日志)、[CurrentThread 时间片身份归属](design/current-thread.md)与[当前事件](design/server.md#64-结构化运行日志与关键诊断事件)。在共享注册表核对队列过载、输出失败和关闭结果，验证迁移、异常展开、过滤与脱敏，[实测生产者和调度开销](../perf/4-logging.md)。

#### `M0.4` · 条件写存储原语与 Store Contract（C1–C9）合规套件

- **涉及 Crate**：`brew-runtime`, `brew-filesystem`（存储原语层）、`xtask`（故障注入/合规测试驱动）。
- **前置依赖**：`M0.1`、`M0.3`（含 `M0.3f`）。
- **核心交付内容**（依据 [ledger-txn.md](design/ledger-txn.md) 第 2 节）：
  - 从 Runtime 迁出文件系统，删除 `runtime::fs` 和全部转发入口，同步迁移调用方、配置、指标和测试。更新 Cargo 与 xtask 的成员和依赖规则，解除 Cellar 对 Ledger 的骨架依赖。
  - 抽象统一条件写对象存储接口：`put_immutable`（Create-if-absent：S3 `If-None-Match: *`、GCS `ifGenerationMatch=0`、本地 `file://` staged file + `sync_all` + `link` + 目录 sync）与 `If-Match` ETag CAS；打开期强制执行 `probe_conditional_writes`；
  - 实现三大后端：S3 兼容对象存储后端、耐久本地目录 `file://`（含时间戳 floor 防 ETag 复用与不确定写读回 fd/目录 sync 屏障，**明确仅进程崩溃/强杀安全，不承诺 OS 崩溃或掉电安全**）及内存 `mem://`；
  - 构建可复用的故障注入代理存储（丢应答、双投递、延迟 CAS、忽略条件、复发 ETag、丢同步、时钟偏移）。
- **强制自动化验收门禁**（[ledger-txn.md](design/ledger-txn.md) 第 2.3 节与第 10.2 节第 1 项）：
  - 验证旧句柄版本、能力不足无副作用、缓存路由、Direct I/O 降级、配置键及指标无重复注册。S3 兼容测试不能替代 GCS 或 Azure 实测。
  - S3 兼容存储（本地 MinIO/S3 mock）、耐久 `file://` 与 `mem://` 全部通过 **Store Contract C1–C9** 正向合规套件；
  - 忽略条件/复发 ETag/丢同步负例包装存储 100% 被 `probe_conditional_writes` 或 C1–C9 套件捕获失败；
  - `file://` 进程强杀套件（操作间随机 `SIGKILL` 100+ 轮）重开后 100% 保留全部已返回写入（C9）。

---

### M1 · BrewDB Ledger 与事务（4 个 Slice）

#### `M1.1` · 元数据契约

- **前置依赖**：`M0.4`。在 `brew-ledger` 提供版本化事务 KV，以系统和数据库命名空间隔离元数据。定义版本条件、原子写集、事务 ID、决议查询、持久确认边界及恢复范围。Cellar Action 的解释留给上层。
- **验收**：提供显式构造的 `MemoryLedger`，操作及决议驻留内存至实例销毁，不支持重启恢复。验证实例隔离、命名空间隔离、固定版本的有序前缀分页、条件写集的原子性、载荷与快照读取、重建后拒绝旧版本写入、幂等重试和并发写入。

- [M1.1 契约](design/ledger-txn.md#13-托管提交与恢复)的验证命令为 `cargo test -p brew-ledger --test contract`。

#### `M1.2` · 嵌入式后端选型与 Ledger 持久化

- 前置依赖为 `M1.1`。
- **M1.2a** 将 Ledger 操作异步化，支持 `Arc<dyn Ledger>`。执行 `cargo test -p brew-ledger` 验证 `Send`、未轮询取消及发布后丢应答。
- **M1.2b** 统一使用按 Revision 校验的条件 `Put`，分页从第一页起固定当前快照，验证读己写、条件冲突、写偏斜、幻读、回滚和重试。
- **M1.2c-1** 将 MSRV 升至 Rust 1.91，统一 `object_store` 0.14.2。仅在 `brew-ledger-slate` 集成测试中引入 SlateDB 0.19.0，关闭默认特性。验证本地事务、持久确认和重开读取。
- **M1.2c-2** 在 `brew-ledger-slate` 实现 `SlateLedger` 和私有 `SlateFileSystem`，通过 BrewDB `FileSystem` 访问存储。单独评审生产依赖边界。
- **M1.2c-3a** 默认拒绝第二写者，支持本地前缀独占锁和对象存储显式接管。验证原生隔离通知后旧视图失效、暂停写入、丢应答及 SIGKILL 恢复。
- **M1.2c-3b** 启用带元数据安全边界的原生 GC。验证压实、暂停写者恢复、回收中断及事务决议保留。
- **M1.2c-3c** 接入指标并测量本地和对象存储的延迟、吞吐、恢复与请求放大。见[性能报告](../perf/6-ledger.md)。
  - **TODO · WAL 刷盘与发布锁优化**。保留当前持久确认和发布锁。后续在本地与 S3 对比默认刷盘间隔、短间隔和主动刷盘，记录提交 p99、吞吐和请求放大。缩短持锁时间前，验证 `durable_seq` 推进时已有快照和事务的读视图保持稳定，未持久化写入不可见，丢应答和接管后的决议可恢复。
- **选型**：用同一组创建、条件更新、批量冲突、崩溃和重开轨迹评估候选后端，记录确认延迟、恢复时间、依赖和故障保证。评审后记录选型与限制。
- **验收**：重开后键值、命名空间、版本和持久决议一致。标识损坏或格式不支持时拒绝打开，禁止静默初始化空库。数据库注册及索引延至 M2.2f。

#### `M1.3` · 条件事务、幂等提交与决议查询

- **前置依赖**：`M1.2`。在同一事务内校验全部前置版本并发布写集和决议。相同事务 ID 绑定相同请求，结果未知时按原 ID 解析。
- **验收**：两个写者竞争同一版本最多一方成功。任一前置条件失败均无部分写入。分别在持久化前、持久化后应答前注入故障，核对恢复结果。重复提交只生效一次，同 ID 异载荷必须拒绝。
- 验证内存与本地 Slate 契约、三个提交边界的进程恢复和 MinIO 显式接管。见[决议恢复](design/ledger-txn.md#m13--条件事务与决议恢复)。

#### `M1.4` · 事务协调与恢复

- **前置依赖**：`M1.3`。在 `brew-txn` 定义事务参与方和会话状态边界，用 Ledger 集成测试验证事务生命周期，保持两个库的依赖独立。
  - 每个会话持有独立的 `TransactionContext`。每笔 `MetaTransaction` 按需向 `TransactionManager` 获取并复用库内 `Transaction`。用 `SessionState` 与 `TxnState` 分别描述会话和单笔事务。M2.2f 结合真实 DDL 提交路径再评估是否需要 `CommitParticipant`。
  - 执行 `cargo test -p brew-txn`。通过 `cargo tree -p brew-txn --edges normal` 确认 Ledger 仅用于测试。M3.4 再接入 Session。
- **M1 验收**：验证多库读、单库持久写、第二持久写库拒绝及完整回滚、失败会话清理。进程重启后从决议恢复，未知结果不得报告回滚。此阶段无需对象 Head、Lease 或 2PC 文件。

### M2 · 托管 Cellar 与表存储（8 个 Slice）

#### `M2.1` · Cellar 元数据模型与 Catalog 契约

- **前置依赖**为 `M1.4`。在 `brew-cellar` 内分步完成。
- **M2.1a · 表定义与文件元数据**。实现 [TableMetadata 与 DataFile](design/cellar.md#cellar-metadata)。验证格式与读写特性、稳定列身份、主键、TTL、分区和排序规则的历史引用及文件代际。运行 `cargo test -p brew-cellar`。
- **M2.1b-1 · 文件清单与号段**。实现 [ManifestRoot](design/cellar.md#manifest-root) 的内联文件、按分区聚簇的共享不可变叶与根上的条目失效位图。验证离散删除、重排、旧快照与分区过滤。实现表内非零 `FileSeq` 的路径推导和已确认号段并发分配，模拟冲突、确认丢失、重启弃号与耗尽。运行 `cargo test -p brew-cellar`。
- **M2.1b-2 · 状态与回放**。在 [commit.rs](../../crates/brew-cellar/src/commit.rs) 定义 `Action` 和 `Commit`，在 [table_state.rs](../../crates/brew-cellar/src/table_state.rs) 实现[不可变表状态与逻辑检查点](design/cellar.md#table-state)。提交号逐次加一，维护保留数据序列范围。写入特性检查与历史回放分离。
  - 运行 `cargo test --locked -p brew-cellar --test table_state`。用 10 万次变更对照参考模型，核对完整回放与检查点加后缀，覆盖旧版本隔离、跨 Schema 读取、批内失败、编号异常和按组替换。此处验证文件身份和元数据。PK SST 落地后在 M2.5 验证清单整理不改写索引。
- **M2.1c · 目录与快照**。定义 [CellarCatalog、Table、Snapshot 和 SnapshotSet](design/cellar.md#catalog-contract)。保留多级名称段，按稳定表 ID 加载当前或指定版本，按表预留文件号段。单表与多表提交共用条件发布和事务决议，接口不暴露后端路径或 ETag。 `CellarCatalog::resolve` 返回 `CommitStatus`。区分已提交、已中止、结果未知与查询失败。
  - 运行 `cargo test --locked -p brew-cellar --test catalog` 和 `cargo test --locked -p brew-cellar --lib snapshot`。验证层级枚举、改名与同名重建、历史版本、冲突与应答丢失、多表原子性、Pin 生命周期和过期边界。测试适配器验证接口行为，M2.3 与 ON.5 复验真实持久化。 依赖规则 4 禁止 Cellar 直接或间接引入 `brew-txn`。
- **验收**：完整回放与 Checkpoint 加后续 Action 回放得到相同状态。未知必需特性拒绝加载。Cellar 无需依赖 BrewDB Ledger 或 SQL Catalog。

#### `M2.2` · Cellar 编码、Catalog 逻辑模型与 BrewCatalog 持久化映射

- **M2.2a · 表元数据编码**。依赖 `M2.1`。在 `brew-cellar` 实现 [TableMetadata](design/cellar.md#cellar-metadata) 的原生二进制格式，使用固定对象头、CRC32C 和按序排列的标签、长度与载荷。运行 `cargo test --locked -p brew-cellar`，验证固定字节样例、确定性往返、兼容性与损坏输入。
- **M2.2b · 提交编码**。复用基础读写逻辑，为 Commit、Action 与批量 DataFile 设计专用布局。验证单文件和批量写入、动作顺序、替换分组和未知动作拒绝。 运行 `cargo test --locked -p brew-cellar --test commit_encoding --test table_state`，验证固定字节样例并对十万次提交的解码结果执行全量和后缀回放。
- **M2.2c-1 · Vortex 内存读写**。依赖 `M0.2` 和 `M0.3`。在 `brew-vortex` 自研完整 Vortex 文件的内存读写，支持清单所需的基础标准数组编码。保持接口通用，清单 Schema 归 Cellar。固定官方参考实现版本，对支持的子集双向交叉读写，核对类型、空值、行序和数据，拒绝截断文件和不支持的编码。
- **M2.2c-2 · 清单编码**。依赖 `M2.2b` 和 `M2.2c-1`。`brew-cellar` 用 Cellar 原生二进制编码 `ManifestRoot` 的目录、内联条目和删除掩码。每个不可变 `ManifestLeaf` 是一个完整的 Vortex 文件，每行对应一个 `DataFile`。M2.2f 将托管叶的文件字节直接存为 Ledger 值。验证随机定位、分区裁剪、按原始行号应用删除掩码及旧快照复用。针对不同叶规模，用相同条目与 M2.2b 批量 `AddFiles` 对比编码大小、读写耗时和内存占用。
- **M2.2d · 检查点恢复**。依赖 `M2.2c-2`。检查点内嵌表元数据和清单根，按 UUIDv7 引用独立的 Vortex 叶，验证长度、CRC32C 及恢复后的身份复用。比较完整回放与从检查点重放后缀的结果，拒绝损坏或缺失的引用。
- **M2.2e · 逻辑目录契约**。依赖 `M2.2d`。在 `brew-common::schema` 共享 `Column` 和 `ColumnId`。在 `brew-catalog` 定义注册、Schema、表、视图及事务级 `Catalog` 接口。用 `cargo test -p brew-catalog` 验证身份、冲突、依赖和可见性。[单实例接入设计](design/ledger-txn.md#sql-catalog)评审通过后进入 M2.2f。
- **M2.2f · 持久化映射**。依赖已评审的 M2.2e。用同一个 `BrewCatalog` 实例实现 `Catalog`、`CellarCatalog` 和 `TransactionManager`。设计注册记录、索引、编码、兼容性与条件更新。通过 Ledger 保存注册信息及托管 Namespace、表定义、Schema、Action、快照、Checkpoint、内联记录和事务决议。不可变数据文件仍由文件系统保存。测试直接注入适配器，M3.4 接入 Engine。
  - Ledger 事务推进号段上界。托管清单根和叶由 Ledger 保存，验证并发预留、响应丢失、旧快照引用和崩溃恢复。
- **注册验收**。重启后名称、ID 和版本一致。同名并发创建仅一方成功，删除重建获得新 ID，旧版本写入失败。拒绝损坏或不支持的注册格式。
- **验收**：不启动独立 Catalog 即可创建库内命名空间、建表、演进 Schema、重命名、按版本加载和删除重建。重启并清空缓存后可恢复，不创建平行的 Head Log。

#### `M2.3` · 首次托管验收与共用测试集

- **前置依赖**：`M2.2`。通过实际持久化后端执行 Catalog 契约测试。先用不可变测试文件验证引用发布，真实 Vortex 读写在 M2.5–M2.8 验收。
- **验收**：目录与表变更、多表写全成或全败，不承诺跨表快照隔离。覆盖同版本竞争、重复提交、应答丢失后重启、未知决议保护文件、Ledger 不可用时禁止读取对象 Head。记录预期结果供 ON.5 重放。无需等待独立模式实现。

#### `M2.4` · 自研 `brew-vortex`、13 种主线对等编码与官方互操作

- **涉及 Crate**：`brew-vortex`（Layer 1，零 `arrow`/`parquet`/`csv` 依赖）。
- **前置依赖**：`M2.2c-1`。复用内存读写与标准编码，扩展到数据文件 I/O 和高性能编解码。
- **核心交付内容**（依据 [cellar.md](design/cellar.md) 第 2 节）：
  - 实现 `.vortex` 4 KiB 块友好物理布局（Row Group `122,880` 行 = `15 × 8192`、Part `8,192` 行、`"VTXF"` 魔数，文件尾遵循官方规范）；
  - 支持稳定字段 ID、物理类型和通用 Footer 键值元数据，验证尾读与损坏检测。Cellar 负责解释 `cellar.file_seq` 和 `cellar.schema_id`。
  - 补齐 13 种 `main`-parity 编码：7 种整数（`Constant`、`BitPacked` FastLanes 1024、`Delta`、`Rle`、`Dict`、`Sparse`、`Strided`，`MAX_DEPTH = 3`）+ 6 种字符串（`Constant`、`Plain`、`Fsst`、`Dict`、`Front`、`Lz`，`MAX_DEPTH = 2`）+ 跨列 `SHARED_TABLE`/`SHARED_DICT` + `ALP`/`Struct`/`List`/`LZ4`/`Zstd`；
  - 严格隔离官方标准编码（`vortex_core_v1`）与 `brew.*` 扩展编码（`vortex_brew_ext_v1`）及 `vortex_interop_strict_standard = true` 纯标准模式；
  - 实现 `8,192` 行连续窗口采样 `Chooser`（`CODED_SLACK = 64`）、`tally` 观测门禁、同步 Footer 统计 + 12-bit HLL / KMV（`k = 4096`）Sketch、谓词/Runtime Filter 裁剪与两层延迟取列。
- **强制自动化验收门禁**（[cellar.md](design/cellar.md) 第 8.2 节第 1–2 项）：
  - `vortex_interop_strict_standard = true` 与官方 Vortex 参考实现双向交叉读写 100% 一致；
  - ClickBench 样本验证 13 编码压缩率零回归、`Sampled` 对比 `Exhaustive` 差距 `< 2%`、无编码耗时 `> 5%` 且采纳率 `< 1%`；零命中 Part 投影列读字节严格为 `0`。

#### `M2.5` · 4 KiB 全表主键 LSM-SST（`primary_key_lsm_v1`）与 BrewCatalog 集成

- **涉及 Crate**：`brew-cellar`。
- **前置依赖**：`M2.3`, `M2.4`。
- **核心交付内容**（依据 [cellar.md](design/cellar.md) 第 5.1 节）：
  - 实现自研 4 KiB 对齐不可变 SSTable 格式（`data/<table_id>/index/pk/<file_id>.sst`）：保序复合主键字节编码、16 键重启点前缀压缩、10 bits/key Split-Block Bloom / Ribbon Filter、两级稀疏索引、`"CPKS"` Footer 与 `PkLocatorValue(op, FileSeq, RowIdx, seq)`；
  - 将 L0/L1+ `SortedRun` 托管至 Cellar Action（`AddPkSst`/`ReplacePkSstRuns`/`RemovePkSst`）与托管 Checkpoint，有主键表在 `features` 声明 `primary_key_lsm_v1`；
  - 实现独立后台 Index Compaction（触发阈值 `pk_l0_compaction_trigger = 4`，全程 0 `.vortex` 重写、遵守安全墓碑消除规则）以及 `batch_lookup` / `batch_fetch`（支持重复键/缺失键、按 `(FileSeq, RowIdx)` 顺序聚合并还原输入序、跨分区单记录原子主键迁移）。
  - 点查按固定快照的 PK Put/Delete 判可见性，按 FileSeq 推导路径，以 Footer 和历史 Schema 按列 ID 投影。条件删除、TTL、文件替换与并发迁移须原子维护 PK。对照 DV 扫描验证新旧快照结果，断言原生点查不读取清单叶或 DV，文件身份错误必须报错。
- **强制自动化验收门禁**（[cellar.md](design/cellar.md) 第 8.2 节第 6 项核心）：
  - 百万级跨分区主键写入 + 多轮 Index Compaction：10,000 次缺失键点查 Data Block I/O 接近 0（Bloom 假阳性 `< 1%`）；
  - 跨天重复插入确定报 `ConstraintViolation`，跨天主键迁移单记录原子生效且新旧快照各见 1 行；Index Compaction `.vortex` 写字节为 `0`，旧 SST 经三段式 GC 满 `T` 回收。

#### `M2.6` · Mem-tier 热写、托管内联小写入与 I16 原子清 Shadow

- **涉及 Crate**：`brew-cellar`。
- **前置依赖**：`M2.5`。
- **核心交付内容**（依据 [cellar.md](design/cellar.md) 第 4.1 节与 [query-engine.md](design/query-engine.md) 第 6.3 节）：
  - 实现写节点原生 Mem-tier 内存写缓冲（按表分配单调 `seq`，本地立即可见）与确认点 Group Commit；
  - 将 `< 4 MiB` 小写入路由至 Mem-tier，验证微小提交通过 Ledger 内联且无需单独写数据文件。独立模式的 Head 大小限制单独验证。
  - 实现 Mem-tier Seal（捕获锁内预留 Shadow `seq` + 同记录提交 Shadow、键墓碑与流式源位点 I10）与 Checkpoint 下沉（**同一次 Ledger 事务中注册 `.vortex` 快照并清除 Shadow，不变量 I16**）。
- **强制自动化验收门禁**（[cellar.md](design/cellar.md) 第 8.2 节第 4 项）：
  - 在 Seal 后、Checkpoint 下沉前后注入进程 `SIGKILL`：正例重启每键精确 1 份（零重复、零丢失）；
  - 负例“拆分两次提交”确定性复现重复键，负例“捕获锁外预留 `seq`”确定性复现旧 Shadow 覆盖已确认删除。

#### `M2.7` · Deletion Vector（合并 + 内联）与 `seq` 可见性 / Coverage 清理

- **涉及 Crate**：`brew-cellar`。
- **前置依赖**：`M2.6`。
- **核心交付内容**（依据 [cellar.md](design/cellar.md) 第 4.2 节）：
  - 实现按 Checkpoint/Seal 合并的 `data/<table_id>/deletions/delete_<uuidv7>.arrow`（极简自包含 IPC 编解码、含 `row_key`/`deleted_at`/`delete_sequence`，零重 `parquet`/`csv` 依赖）；
  - 实现 `<= 4 KiB`（`INLINE_DELETES_MAX_BYTES`）小删除集经专用动作 `AddInlineDeleteFiles` 内联进 `DvEntry`（有序 varint 键 / varint-delta 位置，路径 `inline:<uuid>`，旧版本 Fail-Closed 拒绝未知 Action）；
  - 实现冷开并发加载外部 DV（对象存储 `64` / 本地 `8` 并发，缺文件硬报错）、`64` 个键 DV 触发全量 Rewrite（`DELETION_VECTOR_RECLAIM_TRIGGER`）及严格 Coverage 清理（覆盖 `inline_rows_floor`、Pruned Floor、冷层文件与未决事务保护边界）。
- **强制自动化验收门禁**（[cellar.md](design/cellar.md) 第 8.2 节第 5 项）：
  - 验证内联/合并双路径、冷开短读硬报错与 64 键 DV 全量重写触发；
  - 构造含内联行、已裁剪 floor 与未决事务 的清理用例，正例零误清，负例忽略 `inline_rows_floor` 确定性复现内联行复活。

#### `M2.8` · 表统计/HLL NDV、显式 `TtlSpec`、水平/垂直 Compaction 与手动 `REWRITE`

- **涉及 Crate**：`brew-cellar`、`brew-pipeline`。
- **前置依赖**：`M2.7`。
- **核心交付内容**（依据 [cellar.md](design/cellar.md) 第 5.2–5.3 节、第 6.1 节与第 7 节）：
  - 实现基于 `ColumnId(u32)` 的 Metadata-only Schema Evolution（冻结 `initial_default`、可变 `write_default`、改名保 ID、删后重建新 ID、无损保序扩宽）、单表 `PartitionSpec`（跨分区单记录原子提交）、`SortOrderSpec` 演进、可选 `global_dictionary_v1` 与 `3-gram` 辅助跳过段；
  - 实现 Per-File 同步统计录入 `DataFile.stats`、Per-Table `<= 8 KiB` 内联统计 + 10%/10 min 节流 NDV HLL Sketch Blob + `sketch_pending` 后台/重启收敛；
  - 实现显式时间列 `TtlSpec` 三级加速（分区/文件/行级 DV）分批原子清理（保护并发救回行与未选迟到行）；
  - 基于 `brew-pipeline`（`Background` 优先级 25% 配额）实现原地水平 `ReplaceFiles`（含 `ApplyError::Lost` 竞态处理、1 s Commit Joining、有主键表同步发 L0 位置迁移 SST）、垂直/全量 Compaction（单记录替换统计与 HLL）、旁路维护失竞四分类（[ledger-txn.md](design/ledger-txn.md) 第 8.1 节）及 100% 复用的手动 `REWRITE` 流水线。
- **强制自动化验收门禁**（[cellar.md](design/cellar.md) 第 8.2 节第 6、7、9 项）：
  - 并发运行原地 `ReplaceFiles` 与追加/位置删/键删/覆盖，竞态仅返 `ApplyError::Lost` 不停日志；手动 `REWRITE` 迁移旧 Schema/分区/排序通过；
  - TTL 并发救回行与迟到行零误删；`global_dictionary_v1` 混读局部字典/Mem-tier/DV 100% 等价；全表统计与 `sketch_pending` 跨重启收敛。
  - **M2 验收**：通过 BrewCatalog 在本地与 S3 兼容存储写入真实 Vortex、DV 和 SST，重启后验证扫描与点查。验证 GC 保留读视图、快照和未决提交引用的文件，安全期结束后只回收不可达文件。

---

### 阶段 M3 · 向量引擎与最小 SQL 闭环（4 个 Slice）

#### `M3.1` · `brew-vector` 完整算子原语、`brew-expr` 压缩态融合求值与跨文件字典身份校验内核

- **涉及 Crate**：`brew-vector`、`brew-expr`。
- **前置依赖**：`M0.2`（在 `M0.2` 冻结的数据面契约之上补齐完整算子原语与求值内核，可与 M1/M2 并行开发，持续保持 `brew-vector` 零依赖 `brew-runtime`）。
- **核心交付内容**（依据 [vector-engine.md](design/vector-engine.md) 第 3–5 节与 [query-engine.md](design/query-engine.md) 第 4.4 节）：
  - `brew-vector` 完整算子原语：基于 `M0.2` 数据面实现 `for_each_layout!` / `for_each_data!` 全量 `slice`/`take`/`compact`/`copy_rows`/`hash_batch`/`eq_batch` 原语、`StringView` `inline_key() -> Option<u128>`（含嵌入 `\0`/BLOB）与 `prefix_be()`/`known_order()` 加速内核、11 种 `Form` 规整回退及跨文件 `DictIdentity` 码空间安全校验内核（四条守卫规则与异构字典降级辅助）；
  - `brew-expr`：共享 `ExprArena` + 分阶段 `ColumnRef::{Bound,Input}` 与 `validate_logical`/`validate_physical`、`ExpressionExecutor`/`ExpressionState` + `last_use` 即时释放、多条件掩码融合（`MASK_FLOOR = 64`）、Tier-1 区间算术无溢出证明 `Fused` 融合内核（`BLOCK = 256`）、压缩穿透内核（`BitPacked`/`Dictionary`/`Rle`/`Fsst`/`Constant`）与双层 `Fallback` 慢路径观测。
- **强制自动化验收门禁**（[vector-engine.md](design/vector-engine.md) 第 8 节第 1–6 项）：
  - 全部 11 种 `Form` × 4 种 `Selection` × 3 种 `Validity` 矩阵与强制 `Flat` 100% 逐行等价；
  - 跨文件异构局部 `Dict`/`SHARED_DICT` 与同代 `Global` 字典校验内核 100% 拦截非法码值直通；`COUNT(*)` 下 `Selection.indices` 零分配；`StringView` 含嵌入 `\0` 与非 UTF-8 BLOB 100% 等价；`Fused` 溢出回退与非融合报错/NULL 100% 等价；快路径双层 `Fallback` 计数严格为 `0`。

#### `M3.2` · SQL Parser、Binder、逻辑计划 IR 与 `system` Catalog 统一函数注册

- **涉及 Crate**：`brew-parser`、`brew-catalog`、`brew-functions`、`brew-planner`（Binder 与 IR 层）。
- **前置依赖**：`M2.3`, `M3.1`。
- **核心交付内容**（依据 [vector-engine.md](design/vector-engine.md) 第 6 节、[ledger-txn.md](design/ledger-txn.md) 第 9 节与 [query-engine.md](design/query-engine.md) 第 2 节）：
  - `brew-parser`：完整分析 SQL、DML、DDL、`COPY`、`REWRITE`、`EXPLAIN` 词法/语法解析与不可变 AST；
  - `brew-catalog`：`CatalogNamespace` 6 组命名空间隔离、三级名与 `search_path` 解析、二段名 `x.t` 歧义检测、`ResolutionFingerprint` 预备语句失效指纹、反向依赖与库内 DDL 协调；
  - `brew-functions`：核心内置标量、聚合（In-Place 紧凑字节态契约 `AggregateFunction`）、专用窗口（`WindowFunction`）与生成表函数（`TableFunction`），通过 `register_builtins` 一次性注册进 `system` Catalog（**零独立 `FunctionRegistry`**）；
  - `brew-planner`：Binder（`RelationId` + `ColumnId` 绑定、确定性类型提升重载、视图与 CTE 展开、关联子查询捕获）与强类型 `LogicalPlan` IR。
- **强制自动化验收门禁**（[vector-engine.md](design/vector-engine.md) 第 8 节第 7 项与 [ledger-txn.md](design/ledger-txn.md) 第 10.2 节第 8 项）：
  - POD 聚合 10 万分组零逐组堆分配，`SUM` 分组与窗口定义 100% 一致；两种注册顺序下重载绑定结果 100% 确定；
  - `x.orders` 歧义确定报 `Binding`，删表重建新 `UUIDv7` 且旧依赖不转移，`search_path`/临时表遮蔽 100% 触发预备语句重绑定。

#### `M3.3` · Morsel-Driven Pipeline 调度与 Cellar 深度扫描衔接

- **涉及 Crate**：`brew-planner`（Physical Planner 扫描/列位重映射部分）、`brew-exec`（扫描算子）。
- **前置依赖**：`M2.8`（汇合点 M2）、`M3.2`。
- **核心交付内容**（依据 [query-engine.md](design/query-engine.md) 第 4 节）：
  - 实现 `PhysicalTableScan`、`PhysicalPkLookupScan` 与 `PhysicalMetadataScan`（严格 5 项 `exact == true` 铁律）以及物理列位重映射 + `validate_physical()`（防自连接列串位）；
  - 深度衔接 Cellar 读视图：按会话 `S`（写语句强 `S = 0`）/`G = 10 s`/`T = 1 h` 确认托管版本、登记 `commit` Pin、超期确定返回 `ErrorKind::QueryExpired`、缺对象/校验错返回 `DataFileMissing`/`DataFileUnreadable`/`Corruption`（I4、I7）；
  - 实现统一三源扫描（`.vortex` + 对象/内联 DV + 写节点 Mem-tier/内联小写入）、Vortex Row Group/Part 裁剪与两层延迟物化、PK LSM-SST 批量点查及可选 `3-gram` 文本跳过。
- **强制自动化验收门禁**（[query-engine.md](design/query-engine.md) 第 8.3 节第 5 项读路径部分）：
  - 混读 `.vortex` + 外部/内联 DV + Mem-tier + BrewCatalog 内联行，验证 `PhysicalTableScan` 与 `PhysicalPkLookupScan` 100% 一致；
  - 故障注入 Ledger 超时 `G`、时钟越过 `T` 与删除数据/DV/SST 对象，验证确定报错、零静默空结果；验证存在未应用 DV/Mem-tier 时绝不走元数据直答。

#### `M3.4` · 基础物理算子与 `brew-engine` 最小端到端 SQL 闭环（Walking Skeleton）

- **涉及 Crate**：`brew-exec`、`brew-engine`。
- **前置依赖**：`M3.3`。
- **核心交付内容**（依据 [architecture.md](arch/architecture.md) 第 1–3 节与 [query-engine.md](design/query-engine.md) 第 4–6 节）：
  - 在 `brew-exec` 实现基础物理算子（`Filter`、`Projection`、`Limit`、`Values`、`UnionAll`、基础内存版 `HashJoin`/`HashAgg`/`Sort` 与单表 `INSERT`/`UPDATE`/`DELETE` 写算子）；
  - 在 `brew-engine` 装配单机最小 `Engine`、`DatabaseManager`（根据数据库注册信息按需构造并复用 `AttachedDatabase`，管理保留库 `system`）与 `Session`（自动提交 + 显式 `BEGIN`/`COMMIT`/`ROLLBACK`）；
  - Engine 从 Ledger 恢复挂载并注入 `BrewCatalog`。以下两条路径只切换数据文件后端，均使用同一托管元数据协议。
  - 打通 `SQL -> Parser -> Binder -> PhysicalPlan -> Pipeline -> Cellar -> Chunk` 完整链路，同时覆盖 `file://` 本地目录与 S3 兼容对象存储。
- **强制自动化验收门禁**：
  - 在 `file://` 与 S3 兼容存储双路径上，全自动跑通单机订单看板读写场景（[architecture.md](arch/architecture.md) 第 3 节：快照隔离读 + 主键更正 + 追加 + 崩溃重启恢复验证 80/50/20 元共 150 元）；
  - 验证联合 DDL+DML 事务提交/回滚与崩溃恢复一致性；验证基础 `EXPLAIN` 静态输出与列位校验拦截人工注入的错误映射。

---

### 阶段 M4 · 完整优化器、可控 Spill 重算子与外部格式（5 个 Slice）

#### `M4.1` · 逻辑规则优化与 `DelimJoin` / `MarkJoin` 子查询去相关

- **涉及 Crate**：`brew-planner`、`brew-exec`（`DelimJoin`/`MarkJoin`/`SingleJoin`/`PhysicalMaterialize`）。
- **前置依赖**：`M3.4`（汇合点 M3）。
- **核心交付内容**（依据 [query-engine.md](design/query-engine.md) 第 3.1–3.2 节与第 5.6 节）：
  - 实现 7 阶段确定性逻辑优化流水线（规范化与常量折叠、外连接化简与并查集等价类传递、谓词/列裁剪、CSE、Limit/Top-N 融合与下推、CTE 内联/物化决策）；
  - 实现 Neumann-Kemper 通用关联子查询去相关（`DelimJoin`/`DelimGet`/`MarkJoin`/`SingleJoin`），完整覆盖 `EXISTS`/`NOT EXISTS` `NULL` 键、`NOT IN` 三值逻辑、`COUNT` 空集 `COALESCE` 补丁（防 Count Bug）、`SingleJoin` 多行报 `ConstraintViolation` 及多层嵌套/带 `LIMIT` 改写；
  - 实现可 Spill 共享物化算子 `PhysicalMaterialize`（多消费游标 + 末用方即释放 `GlobalState`）。
- **强制自动化验收门禁**（[query-engine.md](design/query-engine.md) 第 8.3 节第 4 项）：
  - 关联子查询 5 类边界矩阵全通过且逻辑计划零关联嵌套循环，以固定版本 DuckDB 差分校验结果值、类型、列名与错误类别 100% 一致；
  - 多次引用易变函数 CTE 仅求值一次且物化超预算可 Spill、末用方结束后提前释放。

#### `M4.2` · 代价模型、有预算确定性 DPccp 连接重排与动态加速通道

- **涉及 Crate**：`brew-planner`、`brew-exec`（Runtime Filter / 动态 Top-N 接线）。
- **前置依赖**：`M4.1`。
- **核心交付内容**（依据 [query-engine.md](design/query-engine.md) 第 3.3–3.4 节与第 4.1 节）：
  - 消费 Cellar 分层统计（内联表统计 + 12-bit HLL NDV + 裁剪后 File/Part Footer 统计），实现过滤/键空间分离（`filtered_rows`/`base_rows`）连接基数估计与 `sketch_pending` 保守回退；
  - 实现 `JoinOrderSolver` Trait 与 `DpccpWithGreedyFallbackSolver`（确定性预算 `MAX_DPCCP_LEAVES = 14`、`MAX_DPCCP_CONDITIONS = 64`、`MAX_DPCCP_PAIRS = 100_000`，**严禁墙钟超时**，保留 Bushy 树、等价类隐含边与冗余等值消除、保底贪心及原树笛卡尔积保护）；
  - 实现 Runtime Filter（Bloom + Min/Max，严禁穿透外连接保留侧或 `Anti` 侧）与 `DynamicTopNBound` 物理规划与扫描下推接线。
- **强制自动化验收门禁**（[query-engine.md](design/query-engine.md) 第 8.3 节第 1 项）：
  - 星型（6–14 表含 TPC-H/JOB）、链式（6–16 表）与稠密图（8–14 表含触发 `100,000` 配对上限与 `>14` 叶子）在施加 CPU 噪声下重复 20 次规划，产出计划 **100% 字节级一致**、零多余笛卡尔积；
  - 内/外连接开关 Runtime Filter 结果 100% 一致且文件/Part 跳过数显著提升，外连接零误杀保留行。

#### `M4.3` · 可控落盘重算子 I：`SpillManager`、Grace Hash Join 与 Hash Agg / `DISTINCT`

- **涉及 Crate**：`brew-exec`。
- **前置依赖**：`M3.4`（可与 `M4.1`/`M4.2` 并行推进）。
- **核心交付内容**（依据 [query-engine.md](design/query-engine.md) 第 4.4 节与第 5.1–5.3 节）：
  - 实现统一 `SpillManager`（对接 `QueryBudget`/`MemoryReservation`/`SpillHandle`、`FileSystem(TempSpill)` + `IoManager` 4 KiB 对齐绕过缓存、强制 `Buffer::detach_pin()`、LZ4 + CRC32C、取消等 `inflight_io == 0` 后 RAII 删临时文件）；
  - 实现分区 Grace Hash Join（全部 8 种连接语义 `Inner`/`Left`/`Right`/`Full`/`Semi`/`Anti`/`Mark`/`Single`、Build 结束发布 Runtime Filter、冷分区 Spill + 成对重加载、加盐递归重分区 `MAX_SPILL_DEPTH = 3` 与单键极端倾斜 Chunked Blockwise 回退）；
  - 实现两阶段分区 Hash Aggregation / `DISTINCT` / `GROUPING SETS` / `ROLLUP` / `CUBE` / `DISTINCT` 聚合（In-Place 紧凑字节态、自适应低降维旁路 `< 10%`、Radix 分区 Spill、严格执行 `DictIdentity` 码空间安全契约防跨文件局部字典/`SHARED_DICT`/Mem-tier 误合并）。
- **强制自动化验收门禁**（[query-engine.md](design/query-engine.md) 第 8.3 节第 2 项与第 3 项前半）：
  - 多文件异构局部 `Dict`/`SHARED_DICT` + 同代 `global_dictionary_v1` + Mem-tier 混合分组/连接与全 `Flat` 100% 等价（同代全局字典命中直通，异构批次自动降级零错并）；
  - 收紧 `QueryBudget` 至输入体积 `5%–15%`，8 种连接（含 50% 单键倾斜）与高基数聚合强制 Spill 结果 100% 等价、峰值内存不越界、零 OOM、退出临时文件归零。

#### `M4.4` · 可控落盘重算子 II：External Sort / Top-N、Window Functions 与强制 Spill 验收

- **涉及 Crate**：`brew-exec`。
- **前置依赖**：`M4.3`。
- **核心交付内容**（依据 [query-engine.md](design/query-engine.md) 第 5.4–5.5 节与第 8.1 节）：
  - 实现归一化二进制保序排序键（含 `ASC`/`DESC`、`NULLS FIRST`/`LAST`、`StringView::inline_key()`/`prefix_be()` 前缀）、局部 Radix+PDQSort 有序 Run 落盘与 `k`-路败者树多趟外部归并排序（External Sort）；
  - 实现有界 `PhysicalTopN`（默认 `topn_max_heap_rows = 100_000` + `DynamicTopNBound` 反馈）及大 `N`/低内存自动退化为 `External Sort + Limit`；
  - 实现三档 Window Functions（O(1) 流式零缓冲、可逆 `retract_batch` / 64 叉分段树滑动帧、`window_spill_enabled = true` 默认页式大分区 Spill，禁用或不可落盘单帧超限报 `ResourceExhausted`）；
  - 打通完整 `EXPLAIN ANALYZE` 剖析树（`ExplainAnalyzeReport` 含 Spill、裁剪、字典回退与 `WaitCause` 耗时分解）。
- **强制自动化验收门禁**（[query-engine.md](design/query-engine.md) 第 8.3 节第 3 项全量）：
  - 紧缩 `QueryBudget`（`5%–15%`）下全套重算子（Hash Join、Hash Agg/`DISTINCT`、External Sort、大 `N` Top-N、超大单分区 Window 滑动帧与 `UNBOUNDED FOLLOWING`、Materialized CTE）强制落盘等价性与零 OOM 验收 100% 通过，且取消/磁盘写错注入后临时文件与预留严格归零；
  - TPC-H 22 题与 ClickBench 43 题通过固定版本 DuckDB 结果差分验证（正确性基线达标）。

#### `M4.5` · DML Read/Write Footprint 可串行化（I12）与解耦外部格式层（`brew-formats`）

- **涉及 Crate**：`brew-exec`、`brew-formats`。
- **前置依赖**：`M3.4`（与 `M4.1`–`M4.4` 并行推进并在 M4 出口汇合）。
- **核心交付内容**（依据 [query-engine.md](design/query-engine.md) 第 6–7 节）：
  - 在 `brew-exec` 补齐全套 SQL DML（`INSERT ... ON CONFLICT DO NOTHING/UPDATE`、带谓词 `UPDATE`/`DELETE`、跨表 原子 DML、复用 Cellar 流水线的 `REWRITE TABLE`）及 Read/Write Footprint 采集（含未命中探查键与扫描谓词前/后像校验）、`dml_conflict_max_retries = 3` 自动重试与可串行化冲突检测（不变量 I12）；
  - 在 `brew-formats`（全仓唯一正式引入 `parquet`/`csv`/JSON/`arrow` 生态的 Crate）实现 5 类外部格式表函数（`read_parquet`、`read_csv`、`read_json`/`read_ndjson`、`read_arrow`、`read_vortex`）与 `COPY (...) FROM/TO` 流式导出，严格绕过 `BufferManager` 共享缓存、全程受 `QueryBudget` 约束（含 Parquet Runtime Filter 下推、CSV/NDJSON 并行切块、显式事务内 `COPY TO` 取消使事务进入 `Failed` 整笔回滚）以及独立 Arrow 内存列式双向转换边界。
- **强制自动化验收门禁**（[query-engine.md](design/query-engine.md) 第 8.3 节第 5 项写路径与第 6 项）：
  - 并发交叉 `UPDATE ... WHERE`（写偏斜反例）被 Read/Write Footprint 100% 拦截并按 I12 串行化；
  - 5 类外部格式全类型与 NULL 往返 100% 一致；10× `QueryBudget` 大文件流式扫描导出峰值内存不越界；`cargo tree -p brew-cellar --edges normal` 确认零引入 `parquet`/`csv`/`arrow`；显式事务取消 `COPY TO` 触发整笔回滚。

---

### 阶段 M5 · 服务层、双协议与可观测性交付（4 个核心 Slice + 1 个可选演进 Slice）

#### `M5.1` · `brew-server` 启停生命周期、会话治理、`< 100ms` 取消传播与分层配置

- **涉及 Crate**：`brew-engine`、`brew-server`、`brewdb`。
- **前置依赖**：`M4.2`、`M4.4`、`M4.5`（汇合点 M4）。
- **核心交付内容**（依据 [server.md](design/server.md) 第 1–2 节与第 7 节）：
  - 实现 `Engine::start` 确定性 8 步冷启动（含 `probe_conditional_writes`、Ledger Fail-Closed、托管决议恢复、按需开库与 `/readyz` 原子切换）与 6 步优雅停机（立即摘流、30 s 宽限排空、可中止任务取消、等待 `Committing` 完成判定且绝不伪报回滚、10 s 分片自中止、归零校验）；
  - 实现 `SessionRegistry`、3 级预备语句缓存复用与失效、基础并发准入护栏（未认证连接零 Engine 会话与预算占用）、5 类触发源全链路 `< 100 ms` 取消传播与 `CancelRegistry` 终态解耦；
  - 实现 6 级来源优先级（`Default < ConfigFile < Env < DynamicSystem < Cli < Session`）、4 种变更作用域（`StartupFrozen` / `DynamicSystem` 经 `ALTER SYSTEM SET/RESET` 写入 Ledger / `SessionOnly` / `DynamicSystemWithSessionOverride` 经 `SET`/`RESET` 覆盖）与点分配置体系及 `brewdb` 服务可执行入口。
- **强制自动化验收门禁**（[server.md](design/server.md) 第 8 节第 4 项）：
  - 非法条件写后端与损坏 Ledger 100% Fail-Closed 拒绝启动，单表损坏精准隔离零波及健康表；
  - 并发长读/未提交写/正在 `Committing` 事务期间注入 `SIGTERM`，验证 `/readyz` 立刻 `503`、已开始提交全部完成持久化后再退出、停机后 `MemoryReservation` 与 Spill 临时文件严格归零；
  - 注入 `CommitOutcomeUnknown` 确认返回 `txn_id`、`retryable = false` 且按原事务 ID 查询 Ledger 决议并收敛；取消传播释放延迟 `< 100 ms`。

#### `M5.2` · `brew-tap` V1 原生协议与 `brewtap` 命令行客户端

- **涉及 Crate**：`brew-tap`、`brew-server`、`brewtap`。
- **前置依赖**：`M5.1`（`brew-tap` 帧编解码单元可提前并行开发）。
- **核心交付内容**（依据 [server.md](design/server.md) 第 3 节）：
  - 实现 16 字节定长 `"BTAP"` 二进制帧头（`Version = 1`、`Flags` 压缩与 `END_OF_STREAM`、保留位 Fail-Closed、`brewtap_max_frame_bytes = 16 MiB`）、Direct TLS 1.3 / TCP / UDS 监听与默认非回环/Token 强制 TLS 策略；
  - 强制单会话单在途请求、单语句与单向业务数据流约束（前置拒绝多语句与流式输入 + `RETURNING`）、客户端/服务端 `QueryId` 与跨连接 `Cancel`/`CancelAck`；
  - 实现无协议 Credit / 逐块 ACK 的有界通道背压（`brewtap_outbound_max_bytes = 32 MiB` 计入预算并触发 `WaitCause::OutputBackpressure` 挂起 `PipelineTask`）、流式上传中断 `Cancel`/`StopInput` 限时限量排空（`8 MiB` / `2000 ms`），以及 `brew_vec_v1` 与 `arrow_ipc_v1` 双载荷编解码；
  - 交付 `brewtap` CLI（启用 `brew-tap/client` feature，支持交互 REPL、脚本、`Ctrl-C` 跨连接取消、流式批量 `IngestWriter` 与 `EXPLAIN ANALYZE` 树渲染）。
- **强制自动化验收门禁**（[server.md](design/server.md) 第 8 节第 1 项）：
  - 两套列式编码往返 100% 一致；同连接并发业务请求确定拒收；慢客户端读取 10 GiB 结果集内存受 `brewtap_outbound_max_bytes` 封顶零 OOM 且计算核让出；跨连接取消释放 `< 100 ms`；排空限额内复用会话、超限确定断连；
  - 静态校验 `brew-server` 未启 `brew-tap/client` 且 `brewtap` 零依赖服务端/引擎。

#### `M5.3` · `brew-pgwire` v3 协议栈与主流 PostgreSQL 驱动兼容

- **涉及 Crate**：`brew-pgwire`、`brew-server`、`brew-engine`（兼容目录视图）。
- **前置依赖**：`M5.1`（可与 `M5.2` 并行开发）。
- **核心交付内容**（依据 [server.md](design/server.md) 第 4 节）：
  - 实现 `SSLRequest` TLS 1.3 升级、`SASL`/`SCRAM-SHA-256`（及 TLS/UDS 下可选 Token）、`BackendKeyData` 与跨连接 `CancelRequest(pid, secret_key)` 路由；
  - 实现 Simple Query、Extended Query（`Parse`/`Bind`/`Describe`/`Execute`/`Flush`/`Close`/`Sync` 与 `PortalSuspended`）及严格 FIFO **有序 Pipelining**（中途出错跳过至下一个 `Sync`）；
  - 实现全类型文本/二进制 OID 编解码、`BrewError::ErrorKind` → 标准 `SQLSTATE` 确定性映射、显式事务 `Failed` 态 `COMMIT` 返回 `ROLLBACK` 标签、`pg_catalog` 与 `information_schema` 最小兼容视图；
  - **首版暂缓 PG Wire `COPY IN/OUT` 线协议流**（明确返回 `SQLSTATE 0A000`，保留 SQL `COPY FROM/TO` 经 `brew-formats` 执行）。
- **强制自动化验收门禁**（[server.md](design/server.md) 第 8 节第 2 项）：
  - 真实 `psql`、`tokio-postgres`、`psycopg` 与 PostgreSQL JDBC 驱动全套兼容测试通过；
  - 有序 Pipelining 100% 保序、`CancelRequest` 精准终止长查询、`Failed` 态 `COMMIT` 返 `ROLLBACK` 标签、PG `COPY` 线协议返 `0A000` 而 SQL `COPY FROM/TO` 通过。

#### `M5.4` · 首版两级认证授权、全套 `system.*` 系统表、可观测性与整机验收

- **涉及 Crate**：`brew-engine`、`brew-server`。
- **前置依赖**：`M5.2`、`M5.3`。
- **核心交付内容**（依据 [server.md](design/server.md) 第 5–6 节与 [architecture.md](arch/architecture.md) 第 7、9 节）：
  - 统一 `Authenticator`（SCRAM-SHA-256、API Token、mTLS、UDS Peer + 非回环/Token 默认强制 TLS）与可插拔 `Authorizer` Trait + Phase 1 默认 `TwoTierAuthorizer`（普通账号 vs 管理员，防直调底层表函数绕过）及独立结构化安全审计日志通道（零明文凭据泄露）；
  - 完整交付 18 张只读 `system.*` 视图（`databases`/`schemas`/`tables`/`columns`/`functions`/`sessions`/`running_queries`/`query_history`/`query_profiles`/`memory_pools`/`io_stats`/`cellar_tables`/`cellar_files`/`cellar_maintenance`/`settings`/`users`/`authz_grants`/`metrics`，全部复用 `PhysicalTableScan`）；
  - 交付异步有界 `System Log Writer`（过载优先保留慢/失败摘要 + `system_log_dropped_total` 缺口上报 + 容量清理先删旧 Profile 再删旧摘要 + 仅诊断历史损坏时降级启动）、8 类结构化内核诊断事件（含按需 `PERF_INTERVAL_TRACE`）及严格只读 Ops HTTP（`/healthz`/`/readyz`/`/metrics` 与 `system.metrics` 100% 同源）。
- **强制自动化验收门禁**（[server.md](design/server.md) 第 8 节第 3、5、6 项 + L0/L1 整机验收）：
  - 200 条未认证连接占 Engine 会话与预算恒为 `0`；两级权限防绕过 100% 生效；安全审计零明文泄露；
  - `system.*`、`EXPLAIN ANALYZE` 与 `/metrics` 实时账本 100% 一致；诊断缓冲过载与仅历史表损坏降级启动通过；
  - 完整单机整机验收：通用 OLAP + 持续写入混合公平性、AI Agent 可观测性全链路（Commit-to-Visible 延迟 + trace 还原 + 时间窗口聚合），并在固定硬件与完整套件上启动 L0/L1 正式性能基准验收（TPC-H / ClickBench / Agent 套件对标 DuckDB ≥10× 目标与相对原 `main` 单题零回归校验）。

#### `M5.5` · （可选延后 / Phase 1.5 演进）RBAC 方案 B 完整落地

- **涉及 Crate**：`brew-engine`、`brew-catalog`、`brew-planner`（授权 DDL/DCL 绑定）。
- **前置依赖**：`M5.4`（不阻塞 Phase 1 单机可信团队交付，可按多租户需求随时启用）。
- **核心交付内容**（依据 [server.md](design/server.md) 第 5.3 节）：
  - 在既有 `Authorizer` Trait 下实现 `RbacPlanBAuthorizer`（`authz_mode = "rbac_b"`），零修改协议层与执行层；
  - 支持双轨授权（直接 User Grant + Role Grant 与多级 Role 继承、`SET ROLE`）、Ledger 事务 串行化 DAG 无环校验（同步与并发交叉成环均返 `ConstraintViolation`）、6 级客体层次（`System` → `Database` → `Schema` → `Table` → `Column` / `Function`）及全部运维/诊断动作（`REWRITE`/`DIAGNOSE_READ`/`CANCEL_ANY`/`MANAGE_AUTH`/`MANAGE_CONFIG`）；
  - 实现按 `catalog_commit` 版本化的 `Arc<AuthzCatalogSnapshot>` 即时失效（`REVOKE` 对下一条语句立即可见）及 `two_tier -> rbac_b` 平滑迁移映射（`brew_admin` 与默认业务角色）。
- **强制自动化验收门禁**（[server.md](design/server.md) 第 8 节第 3 项 RBAC 矩阵）：
  - 验证 User 直授 + 4 层 Role 继承有效权限并集、自环/间接环/并发交叉 `GRANT ROLE` 100% 拒绝、Ledger 持久化跨重启一致、`REVOKE` 对跨会话下一条语句零延迟生效及审计日志完整覆盖。

### 独立模式 ON · Cellar 内置 ObjectNativeCatalog

M2.3 通过后可以启动。以下五项沿用原有的独立协议验收。ON.5 需要真实表存储，必须在独立模式发布前通过。M3–M5 的托管验收不等待 ON，也不能替代 ON 验收。两种实现用相同轨迹比较逻辑结果、冲突与恢复，不比较物理日志布局。

#### `ON.1` · Head Log 结构、写入路径、Copy Rule 与 Group Commit

- **涉及 Crate**：`brew-cellar`。
- **前置依赖**：`M0.4`、`M2.3`。
- **核心交付内容**（依据 [ledger-txn.md](design/ledger-txn.md) 第 3–4.4 节）：
  - 定义 `head`、Record、`wal/` Batch 的 二进制布局（条目有序、禁浮点、单次编码原字节拷贝、20 位零填充提交号、表级 `format` + `features` 含 `newest-payload`）；
  - 实现协议常量校验与预算约束：`H = 128 KiB`、`B = 64 KiB`、`K = 64`、`R = 32 KiB`（`> 16 KiB` 溢出至 `records/<commit>-<attempt>` + BLAKE3）、`newest_payload <= 4 MiB`、批索引上限 `1,024`、`R <= B` 且 `H >= B + R + M`；
  - 实现载荷透明的 `Writer`、`Reader`、`Writer::prepare_group` Group Commit、6 条 Copy Rule 确定性切分与后台封批（Sealer），确保绝不在 Head CAS 成功前确认提交（I1、I2）。
- **强制自动化验收门禁**（[ledger-txn.md](design/ledger-txn.md) 第 10.2 节第 2 项）：
  - 压测跨越 `H`/`B`/`K`/`16 KiB` 溢出与 `4 MiB` `newest_payload` 并发上传；多 Sealer 并发封同一 final 批产出逐字节一致对象；`newest_payload` 并发上传失败后由后续写者自动补写对象后再发布新 Head。

#### `ON.2` · 不确定写（Uncertain Writes）与租约 Fencing 协议

- **涉及 Crate**：`brew-cellar`。
- **前置依赖**：`ON.1`。
- **核心交付内容**（依据 [ledger-txn.md](design/ledger-txn.md) 第 4.5 节与第 5 节）：
  - `cas_nonce` 与 `PreparedAttempt` 三态裁决（`accepted`/`rejected`/`unresolved`）：覆盖 2 s 并行幂等重发（上限 3 份）、5 s Head 不可读判定、未确认 `rejected` 前严禁新 attempt（I5）、`1 h` Evidence Horizon、未知结果后台新代际接管收敛与写节点 `READ_BACK_WAIT = 1 min` 阻塞读守卫；
  - JSON 写单元租约（`leases/writer.json`、`leases/consumer-<slot>-<digest>.json`）与 `-request.json` 礼让交接；`30 s` 租期、每 `10 s`（`1/3`）持续续约（贯穿慢加载全过程）、基于休眠持续计时的单调时钟提前 `2.5 s`（`1/12`）关写者 Gate；Head `lease` generation 绝对 Fencing（I3）及同身份重启每进程每租约至多一次立即接管防抖。
- **强制自动化验收门禁**（[ledger-txn.md](design/ledger-txn.md) 第 10.2 节第 3–4 项）：
  - 代理在 CAS 已落地与未落地两种情形注入断连/5xx/`412`，验证零误判、零双应用（I5）及 `READ_BACK_WAIT` 行为；
  - 模拟慢加载 >30 s、同身份重启立即接管、同身份误配双活防抖及消费槽分组不一致防双写，全部通过。

#### `ON.3` · 表状态机、清单检查点与读路径

- **Crate** · `brew-cellar`
- **前置依赖**：`ON.2`。
- **核心交付内容**（依据 [ledger-txn.md](design/ledger-txn.md) 第 6 节与 [cellar.md](design/cellar.md) 第 3 节）：
  - 复用 M2.1 的 Action、`TableState`、确定性回放与双重编号，在对象原生日志上验证 I8 和 I9。
  - 使用带租约校验的 Head CAS 确认号段。每 `8` 个封批触发检查点（滞后 `32` 批反压），先写变更新叶 `manifests/<uuidv7>`，再写含清单根的 `checkpoints/<commit>`，最后 CAS 推进 floor。两轮冷开只恢复根与日志增量，按需加载叶。
  - 实现冷开 2 次依赖 RTT、热轮询条件 GET（`If-None-Match` 304 零 body、`S/2` 刷新）、以 GET 发出时刻计时的 `S`（默认 `1 s` / 线性读 `0`）/`G = 10 s`/`T = 1 h` 边界，以及缺失对象硬报错（I4）与未知 `format`/`features`/Action 的 Fail-Closed 拒绝（I11）。
- **强制自动化验收门禁**（[ledger-txn.md](design/ledger-txn.md) 第 10.2 节第 5 项与 [cellar.md](design/cellar.md) 第 8.2 节第 3 项）：
  - 数百轮更新验证未变叶复用、旧快照保护、孤儿回收、号段接管和重试。根或叶单比特损坏与引用缺失必须报错。
  - `S`/`G`/`T` 计时边界、缺失对象报错与未知 `format`/`features`/Action 拒绝 100% 通过。

#### `ON.4` · `catalog/` Name Registry、跨表 2PC 与独立模式协调器

- **Crates** · `brew-cellar`
- **前置依赖**：`ON.3`。
- **核心交付内容**（依据 [ledger-txn.md](design/ledger-txn.md) 第 7 节与第 9 节）：
  - 实现 `CellarCatalog` 的提交和决议契约，独立模式无需链接 `brew-catalog`、`brew-ledger` 或 `brew-txn`。
  - 在 `brew-cellar` 实现 `catalog/` Name Registry 同构 Head Log（表/库相对路径注册、删表重建新 `UUIDv7` 与新目录）与跨表 5 步 2PC（`transactions/<id>/intent` → 各表 `Prepare` 预留 Footprint 与 Cutoff Cap → `create-if-absent` `decision` 与 `60 s` 协调者截止 → 各表 `Resolve` 拷贝入表日志、读者永不读 `decision` → 严格先删 `intent` 后删 `decision`，`intent` 缺失返 `CommitOutcomeUnknown`）；
  - **显式固化一致性边界**：写侧原子提交（I6），**不提供跨表原子快照隔离**。
- **强制自动化验收门禁**（[ledger-txn.md](design/ledger-txn.md) 第 10.2 节第 6 项）：
  - 在 2PC 全部 5 步注入崩溃与接管（含 `60 s` 超时转 `Abort` 与删 `intent` 后晚到 `Commit`），核对两表全有或全无生效（I6）且绝不误报已提交；
  - 在独立模式下按原事务 ID 核实跨表决议。另跑 M1.4 的 `brew-txn` 回归，验证第二个持久写库被拒绝、完整回滚及失败事务及时释放预留。

#### `ON.5` · 三段式无读侧写入 GC 与 I1–I16 确定性模型检验

- **Crates** · `brew-cellar`, `xtask`
- **前置依赖**：`ON.4`、`M2.8`。
- **核心交付内容**（依据 [ledger-txn.md](design/ledger-txn.md) 第 10 节与 [cellar.md](design/cellar.md) 第 6.2 节）：
  - 实现读者全程零写入的三段式 GC：① 日志低于 `floor` 满 `10 min` 按名清理（两阶段存储时钟戳 + `floor_checkpoint` BLAKE3 防复生校验）；② 退役数据/DV/SST/Blob 满 `T + T/12` 按名批量删除（每批 `<= 250` 键）后 `ForgetRetired` + `ForgetGenerations`、`commit` Pin 提前释放本地缓存、`dropped` 标记跨重启清理；③ 孤儿扫描每表至多每 `15 min` `LIST` 一次，满 `1 h` 对象仅经租约保护的 `RetireFiles` 退役并中止未完成分片（停机最多等 `10 s` 自中止）；
  - 建立覆盖 **I1–I16** 的有限状态机模型检验与 Trace 回放框架。
- **强制自动化验收门禁**（[ledger-txn.md](design/ledger-txn.md) 第 10.2 节与 [cellar.md](design/cellar.md) 第 8.2 节第 8 项）：
  - **正例（`holds`）**：并发写者/读者/旁路维护/GC/崩溃/接管/丢应答/时钟偏移全交错下 I1–I16 零违例；
  - **负例对照（`rule-required`）**：分别移除 CAS、Copy Rule 先存后丢、`PreparedAttempt` 相同字节重发、Head `lease` Fencing、2PC `intent` 校验、`Prepare` Cutoff Cap、`floor_checkpoint` 校验、未知 Action 拒绝、I16 单记录清 Shadow，**每项必须确定性复现对应违例反例**，且 Trace 回放到真实代码 100% 复现。
  - 用 ON 实现重放 M2.3 与真实文件测试，比较两种 Catalog 的可见结果。验证独立模式微小写入在 `R = 32 KiB` 内仅一次 Head CAS，无数据文件 PUT。


## 6. M0 首期开工检查清单与风险控制

### 6.1 M0 可直接派工的 PR 级子项清单

| Slice | PR 子项 | 交付范围与目标文件 | 对应设计章节 |
| --- | --- | --- | --- |
| `M0.1` | `PR-0.1a` Workspace 与依赖图门禁 | 根 `Cargo.toml`、`deny.toml`、21 个成员骨架目录（`crates/*` + `bins/*`）、`xtask` 依赖图与 feature 校验命令 | [workspace.md](design/workspace.md) 第 2、5、6 节 |
| `M0.1` | `PR-0.1b` `brew-common` 核心契约与边界清理 | `DatabaseId`、`QueryId`、`LogicalType`、纯逻辑 `Schema`/`Field`、`BrewError`/`ErrorKind`（统一 `Fenced`）、模块化点分配置框架与各 LCA 迁出契约落位 | [workspace.md](design/workspace.md) 第 4 节 |
| `M0.2` | `PR-0.2a` `brew-vector` 缓冲区与基础布局 | `VECTOR_SIZE = 8192`、三态 `Buffer<T>`（对齐校验 + `detach_pin()` + `BufferPin` 借用）、三态 `Validity`/`Live<'l>`、`Selection` 与统一 16B `StringView` | [vector-engine.md](design/vector-engine.md) 第 2–4.1 节 |
| `M0.2` | `PR-0.2b` 11 种 `Form`、`Chunk` 与 `DictIdentity` | 11 种 `#[non_exhaustive] Form`、物理 `Data`、`Vector`/`Chunk` 最小构造、`DictIdentity` 码空间契约及零 `brew-runtime` 依赖与单元门禁 | [vector-engine.md](design/vector-engine.md) 第 4.2–4.3 节、[query-engine.md](design/query-engine.md) 第 4.4 节 |
| `M0.3` | `PR-0.3a` `WorkerPool` 与 `MemoryManager` | 同步 OS 线程池、3 级优先级与 Chase-Lev Deque、后台 25% 配额/让出；3 级预算树、`ThreadLocalSlab`、`transfer_to`、4 段水位 + 8% `ReservedHeadroom` | [runtime.md](design/runtime.md) 第 2、4 节 |
| `M0.3` | `PR-0.3b` `BufferManager`、`FileSystem` 与 `IoManager` | 分片 S3-FIFO、`CachedBlockPin`、按 Query 去重 Pin 上限；`IoUringBackend`（`O_DIRECT` + 4 KiB 池 + 尾块截断 + `tmpfs` 降级）、`PosixPoolBackend` 与双资源准入 | [runtime.md](design/runtime.md) 第 5、6 节 |
| `M0.3` | `PR-0.3c` `brew-pipeline` 执行骨架 | `Source`/`Operator`/`Sink`（直连 `M0.2` 真实 `brew-vector::Chunk`）、`PipelineSchedule`/`Event`、7 态 `TaskState` 无丢唤醒状态机、`CancelToken`、`inflight_io` 屏障与 10 万次竞态测试 | [runtime.md](design/runtime.md) 第 3、8 节 |
| `M0.3` | `PR-0.3d` 受管分配 | `MemoryTracker`、`MemoryReservation`、`Allocator`、`Allocation`、`Arena`、I/O 复用、Pin 生命周期与宿主方案对照 | [runtime.md](design/runtime.md) 第 4、6、8 节 |
| `M0.3` | `PR-0.3e` 指标框架 | `brew-common::metrics`、Runtime 注册、快照对账与并发直方图对照 | [workspace.md](design/workspace.md) §4.5、[runtime.md](design/runtime.md) §7.2 |
| `M0.3` | `PR-0.3f` 进程日志 | `brew-common::logging` 门面、`brew-runtime::logging` 后端、Runtime 的 CurrentThread 与队列指标 | [workspace.md](design/workspace.md) §4.6, [runtime.md](design/runtime.md) §2.4, [server.md](design/server.md) §6.4 |
| `M0.4` | `PR-0.4a` 文件系统迁移与三个后端 | `brew-runtime` → `brew-filesystem`, `FileSystemConfig`, `FileSystem`、`FileSystemRegistry`、异步范围读准入、`probe_conditional_writes`、S3 兼容 / 耐久 `file://`（staged + `sync_all` + `link`/rename + 目录 sync + 时间戳 floor）/ `mem://` | [ledger-txn.md](design/ledger-txn.md) 第 2.1–2.2 节 |
| `M0.4` | `PR-0.4b` C1–C9 正/负例与 `SIGKILL` 套件 | 故障注入代理包装存储（丢条件/复发 ETag/丢同步/延迟）、Store Contract **C1–C9** 自动化套件与 `file://` 进程强杀恢复压测 | [ledger-txn.md](design/ledger-txn.md) 第 2.3 节、第 10.2 节 |

### 6.2 M0 阶段 CI 强制门禁命令

以下门禁命令自 `M0.1` 起即接入仓库 CI，并在 `M0.2`、`M0.3`、`M0.4` 逐项累加，任一项失败直接阻断合并：

```sh
# 1. 全 Workspace 编译与零告警检查（M0.1 起强制）
RUSTFLAGS="-D warnings" cargo check --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings

# 2. 架构依赖护栏与 Feature 隔离静态门禁（M0.1 起强制）
cargo xtask check-deps                                        # 基于 cargo metadata 校验 5 层 DAG 与 8 条硬禁令
cargo deny check bans                                         # 拦截非法外部元数据 DB 与重格式依赖渗漏
cargo tree -p brew-cellar --edges normal                      # 断言零 SQL / brew-catalog / brew-formats / parquet / csv
cargo tree -p brew-ledger --edges normal                   # 断言零 brew-cellar / SQL / 外部元数据 DB
cargo +1.91.0 check --locked --workspace --all-targets --features brew-filesystem/s3
cargo test --locked -p brew-ledger-slate
cargo tree -p brewtap --edges normal,features                 # 断言启用 brew-tap/client 且零 brew-engine / brew-server / brew-runtime
cargo tree -p brew-server --edges normal,features             # 断言严禁启用 brew-tap/client
cargo tree -p brew-vector --edges normal                      # 断言零 brew-runtime / arrow / parquet / 网络库
cargo tree -p brew-runtime --edges normal                     # 零 brew-vector 或宿主分配器依赖

# 3. brew-vector 核心数据面契约、Pinned 对齐与 DictIdentity 单元测试（M0.2 起强制）
cargo test -p brew-vector -- --nocapture                      # 覆盖 11 种 Form、Pinned 对齐/detach_pin、Validity 坍缩、Selection 位图与 DictIdentity

# 4. Runtime & Pipeline 并发竞态、内存水位与 O_DIRECT 测试（M0.3 起强制）
cargo test -p brew-runtime -p brew-pipeline -- --nocapture    # 含 10 万次无丢唤醒压测、S3-FIFO、4 段水位、O_DIRECT 对齐与 tmpfs 降级
cargo test -p brew-common --lib metrics
cargo test -p brew-common --test metrics
cargo test -p brew-common --test logging
cargo test -p brew-runtime --test process_logging
cargo test -p brew-common -p brew-runtime -p brew-pipeline
cargo test -p brew-runtime --test logging
cargo test -p brew-runtime --features keg --test logging
cargo tree -p brew-common --edges normal
cargo test -p brew-runtime --test metrics
cargo test -p brew-runtime --features keg --test metrics
cargo test -p brew-runtime --no-default-features
cargo test -p brew-runtime --features keg
cargo test -p brew-runtime --features keg --test keg
cargo tree -p brew-runtime --features keg --edges normal,features
cargo test -p brewdb
cargo tree -p brewdb --edges normal,features
cargo tree -p brewdb -i brew-runtime --edges features         # 不启用 brew-runtime/keg

# 5. Store Contract C1–C9 正/负例合规与 file:// SIGKILL 恢复测试（M0.4 起强制）
cargo tree -p brew-filesystem --edges normal
cargo test -p brew-filesystem --test store_contract_c1_c9
# 为一次性 MinIO 测试桶设置 AWS_ENDPOINT、AWS_REGION、AWS_ACCESS_KEY_ID、AWS_SECRET_ACCESS_KEY 和 BREW_TEST_BUCKET。仅在本机 HTTP 测试时设置 AWS_ALLOW_HTTP=true。
cargo test --locked -p brew-ledger-slate --features s3 --lib gc::tests::s3_manifest_gc
cargo test --locked -p brew-ledger-slate --features s3 --test s3
cargo test -p brew-filesystem --features s3
cargo test -p brew-runtime --features s3 --test fs_and_io    # MinIO (BREW_TEST_BUCKET)
cargo test -p brew-filesystem --test local_sigkill_recovery    # 随机进程 SIGKILL 强杀重开恢复（C9）
```

### 6.3 核心架构风险与工程防控矩阵

| 风险类别 | 具体风险描述 | 工程防控策略与触发红线 |
| --- | --- | --- |
| **前置依赖误排** | 把独立模式的日志协议作为托管 SQL 的前置条件 | M2.3 与 M2.8 分别验收托管元数据和表存储，独立模式按 ON.5 验收 |
| **跨层耦合与依赖漂移风险** | 开发中随手在 `brew-cellar` 引入 `arrow`/`parquet`，或在 `brew-vector` 引入 `brew-runtime` 导致客户端膨胀 | `M0.1` 首日落地 `cargo xtask check-deps` 与 `cargo-deny` 硬门禁，PR 级阻断任何越界依赖或 feature 污染 |
| **双写和幽灵数据** | 同一表使用两个提交入口或分开提交 Shadow 清理与快照注册 | 托管模式重跑 M2.3 与 I16 故障用例，独立模式重跑 ON.5 的 I1–I16 模型。共用回放变更覆盖两种已实现的后端 |
| **跨文件字典静默错并风险** | 分组/连接算子误将单文件 Vortex `Dict`/`SHARED_DICT` 的 `is_stable == true` 当作全局字典直通合并 | `M0.2` 冻结 `DictIdentity` 契约、`M3.1` 落地校验内核并在 `M4.3` 强制执行双条件检验与异构字典混读回归测试，任何绕过 `DictIdentity` 的码值直通代码一律禁止合入 |
| **大查询 OOM 与 Spill 性能回退风险** | 重算子未脱钩 `BufferPin`/`CachedBlockPin` 钉死缓存，或新算子漏接 `QueryBudget`/`SpillManager` 触发 OOM Killer | 强制所有重算子在 `5%–15%` 紧缩 `QueryBudget` 下通过强制 Spill 等价验收，并在 `M0.3` 验证 `8% ReservedHeadroom` 不可被普通查询透支 |
| **性能目标脱离实测风险** | 直到项目末期才首次评测 TPC-H / ClickBench，发现压缩态回退率过高或单题回归 | 从 `M2.1`/`M3.1` 起即接入 `tally` 编码门禁与双层 `Fallback` 慢路径观测矩阵；`M4.4` 达成 SQL 正确性基线后即启用 `querybrew` 持续追踪 TPC-H / ClickBench 中位数与单题零回归 |
