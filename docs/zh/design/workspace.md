# BrewDB Cargo Workspace、Crate 拓扑与基础契约

中文 · [English](../../en/design/workspace.md)

> **架构基线**　BrewDB Cellar 全面采用统一的对象存储原生（Object-Native）Metastore 协议（对齐 Cayenne 设计）：单一协议覆盖对象存储（S3/GCS/Azure）、本地目录（`file://`）与内存（`mem://`），零外部元数据数据库，彻底移除旧本地 WAL 元数据引擎与独立热写层。热写与小写入由 Cellar 原生 Mem-tier（Seal/Checkpoint 原子协同）与 Head Log 内联小记录承载；跨表事务通过 2PC 保证写侧原子提交（全有或全无），不承诺跨表原子快照隔离。

本文是 BrewDB 重写项目的首份子系统详细设计文档，将[产品定位与设计目标（L0）](../arch/goal.md)与[总体架构（L1）](../arch/architecture.md)落实为可直接指导建库与编码的 Cargo Workspace 结构、Crate 划分、依赖分层规则、跨层基础契约与 CI 静态护栏。

## 1. 文档定位与详细设计索引

`docs/zh/arch/` 与 `docs/zh/design/` 承担不同层次的架构约束：

- **`docs/zh/arch/`** 记录产品定位与设计目标（L0）以及组件职责、执行路径、一致性和验收口径（L1），保持长期稳定，不绑定具体 Rust Crate 细节。
- **`docs/zh/design/`** 按子系统记录可直接指导编码的模块详细设计，覆盖 Crate 边界、核心 Trait 与数据结构、物理格式、算法与阈值以及模块级验收标准。
- **[`docs/zh/roadmap.md`](../roadmap.md)** 汇总第一阶段 6 阶段（M0–M5）/ 27 个核心 Slice（+ 可选演进 Slice `M5.5`）的并行 DAG、核心接口冻结规范、自动化验收门禁与 M0 首期开工清单。

第一阶段维护以下 7 份子系统详细设计文档与 1 份工程实施路线图（已全部定稿落盘）：

| 序号 | 目标文件 | 状态 | 覆盖范围 |
| --- | --- | --- | --- |
| 1 | `workspace.md` | 已定稿（本文） | Cargo Workspace Crate 划分、依赖拓扑与基础契约 |
| 2 | [runtime.md](runtime.md) | 已定稿 | Runtime、内存管理、块缓存、FileSystem 与 I/O 引擎 |
| 3 | [vector-engine.md](vector-engine.md) | 已定稿 | `brew-vector` 内存模型、压缩态执行内核与函数分派 |
| 4 | [metastore-txn.md](metastore-txn.md) | 已定稿 | 对象存储原生 MetaStore（Head Log / Lease / Store Contract C1–C9）、2PC 跨表事务、并发写者、协议不变量 I1–I16 与 Catalog |
| 5 | [cellar.md](cellar.md) | 已定稿 | Cellar `cellar/v1/` 布局、自研 `brew-vortex`、状态机与增量 Checkpoint Pack、Mem-tier、Deletion Vector、统计、TTL、Compaction 与三段式 GC |
| 6 | [query-engine.md](query-engine.md) | 已定稿 | SQL 前端、逻辑优化与有预算 DPccp、Cellar 深度扫描与字典安全、重算子并行与 Spill、DML/2PC 与外部格式（`brew-formats`） |
| 7 | [server.md](server.md) | 已定稿 | 服务层、BrewTap V1 / PG Wire、认证授权（两级策略与 RBAC 方案 B）与 `system` 可观测性 |
| 8 | [roadmap.md](../roadmap.md) | 已定稿 | 第一阶段 M0–M5 工程实施路线图、27 个核心 Slice（+ 可选 `M5.5`）、并行 DAG、接口冻结矩阵与 M0 开工门禁 |

## 2. Cargo Workspace 目录与完整 Crate 清单

BrewDB 重写 Workspace 由 **19 个库 Crate（`lib`）与 2 个二进制入口（`bin`）**（共 21 个成员）组成，严格按 **5 个单向依赖层级（Layer 0 → Layer 4）** 组织。高层级可依赖低层级及同层级中处于上游的 Crate，严禁任何低层级反向依赖高层级，也严禁环依赖。

### Layer 0 · 基础类型、内存数据面与执行骨架（零重生态依赖）

| 序号 | Crate | 类型 | 核心职责 | 直接内部依赖 |
| --- | --- | --- | --- | --- |
| 1 | `brew-common` | `lib` | 纯 `std` 零外部依赖基座：10 种跨层稳定 ID（`DatabaseId`、`SchemaId`、`TableId`、`ColumnId`、`UserId`、`QueryId`、`TxnId`、`AttemptId`、`CommitNumber`、`SequenceNumber`）与无锁 UUIDv7 原语、`LogicalType` 与逻辑比较/哈希/转换规则、纯逻辑 `Schema`/`Field`（无 `ColumnId`、允许自连接/重复投影同名列）、统一错误体系 `BrewError`/`ErrorKind`（统一 `Fenced`、SQLSTATE 与 BrewTap 映射、错误链）、模块化点分配置框架 `config`（`config_namespace!` / `ConfigField` / `ConfigExtension` / `Extensions` / `ConfigOptions` / `StorageLocation` / `ByteSize` / `Ratio` / 6 级优先级 / 原子校验 / 4 层快照 / `TableConfigOverrides`）、[共享指标](#45-共享指标) | 无 |
| 2 | `brew-vector` | `lib` | 进程内列式内存格式：多形态压缩 `Vector`（`Flat`/`Constant`/`Sequence`/`Dictionary`/`Gathered`/`BitPacked`/`Rle`/`StringView`/`Fsst`/`List`/`Struct`）、无 Schema 热路径 `Chunk`（仅持 `columns`/`row_count`/`selection`，按需 `validate_against(&brew_common::Schema)`）、`Selection`、缓冲区所有权与 `BufferPin`（`unsafe trait` / 所有权擦除只读借用）、`validate_vector_chunk_size`、规整与切片原语 | `brew-common` |
| 3 | `brew-runtime` | `lib` | 单机共享资源底座：`WorkerPool`（工作池与 Lease）、`MemoryManager`（分层预留/记账、`MemoryManagerConfig`、独占缓冲区移交、跨查询回收与 Spill Hook）、`BufferManager`（可重读块缓存、`FileId`/`BlockId`、按查询字节固定上限、安全淘汰、仅暴露 `as_bytes(&self) -> &[u8]` 的 `CachedBlockPin`）、`FileSystem`（`OpenPurpose`/`CachePolicy` 与能力校验）、`IoManager`（块/私有写/Spill 调度与背压）、共享指标接口，可选 `KegAllocator` 物理分配 | `brew-common` |
| 4 | `brew-pipeline` | `lib` | 独立 Morsel 驱动执行骨架：`Source`/`Operator`/`Sink` trait、`Pipeline`/`MetaPipeline`/`PipelineBuilder`/`PipelineSchedule`、`Event` 依赖推进、`PipelineTask`/`PipelineExecutor`（挂起/无丢唤醒、取消归还 Lease、末用方提前释放 Global State） | `brew-common`, `brew-vector`, `brew-runtime` |

### Layer 1 · 对象存储原生 Metastore 协议、事务协议与列式文件底座（零 SQL / Catalog / Planner 依赖）

| 序号 | Crate | 类型 | 核心职责 | 直接内部依赖 |
| --- | --- | --- | --- | --- |
| 5 | `brew-metastore` | `lib` | 统一对象存储原生 Metastore 底座（对齐 Cayenne `object_store_occ`）：实现 Store Contract（C1–C9）条件写抽象（`put_immutable` + `If-Match` CAS + 打开期 `probe_conditional_writes`），同一协议覆盖对象存储（S3/GCS/Azure）、耐久本地目录（`file://`，staged file + `sync_all` + `link`/rename + 目录 sync + 时间戳 floor，进程崩溃安全）与 `mem://`；通用 Head Log（`Writer`/`Reader`/`Collector`、Protobuf `prost` 单次编码原字节拷贝、Copy Rule、`PreparedAttempt` 不确定写收敛、增量 Checkpoint Pack 容器、`CommitNumber::format_20_digits()` 路径扩展）；JSON Lease、`LeaseGeneration` 与 `-request.json` 礼让交接。**对记录载荷保持字节透明，零 Cellar 动作语义、零 SQL/Catalog 依赖** | `brew-common`, `brew-runtime` |
| 6 | `brew-txn` | `lib` | 通用库级事务协议 Trait（`DatabaseTransaction`、`DatabaseTransactionManager`、`CommitParticipant`）、规范化读鲜度策略 `ViewLag`（`DEFAULT_VIEW_LAG`）、跨库 `TransactionCoordinator`（按需登记参与库，强制多库只读 / 单持久写库边界）与会话 `TransactionContext`（`Idle`/`InTransaction`/`Failed` + `TxnState` 双层状态机） | `brew-common`, `brew-runtime` |
| 7 | `brew-vortex` | `lib` | 自研 Vortex 编解码与 Reader/Writer：13 种 `main`-parity 整数/字符串编码（官方标准编码 + `brew.*` 扩展编码 ID）、采样 `Chooser` 与 `tally`、列裁剪与延迟取列、谓词与 Runtime Filter 下推、物理文件统计（`VortexFileStats`）与可合并 HLL/KMV Sketch 同步生成、将 `brew-runtime::CachedBlockPin` 桥接至 `brew-vector::Buffer::Pinned` 并映射物理编码至核心压缩形态，零第三方重依赖 | `brew-common`, `brew-vector`, `brew-runtime` |

### Layer 2 · 对象存储原生存储引擎（Cellar）与 SQL 目录层

| 序号 | Crate | 类型 | 核心职责 | 直接内部依赖 |
| --- | --- | --- | --- | --- |
| 8 | `brew-cellar` | `lib` | 对象存储原生表存储与 Catalog（对齐 Cayenne `cayenne-metastore-actions` + `ObjectNativeCatalog`）：基于 `brew-metastore` 构建 `catalog/` Name Registry Head Log、每表独立 Head Log 与 `transactions/<id>/{intent,decision}` 跨表 2PC；定义 `WriteId`/`FileSeq`、`TableReadView`/`ReadView`/`Visibility`/`DeleteKind`、含 DV 感知 `exact` 语义的表文件统计、Protobuf Action（表级 `SetConfig` 复用 `brew-common::config`）与确定性 `apply(state, record)`、内容切分增量 Checkpoint Pack、双重编号（`commit` vs `seq`）、原生 Mem-tier（Seal/Checkpoint 原子协同，不变量 I16）与小写入内联、键/位置 Deletion Vector（含 `delete_sequence` 合并文件与 `<= 4 KiB` 内联 `AddInlineDeleteFiles`）、自研 4 KiB 对齐全表主键 LSM-SST（`primary_key_lsm_v1`、`batch_lookup`/`batch_fetch`、L0/L1+ 与独立 Index Compaction）、表/文件统计与 NDV HLL Sketch、显式时间列 TTL（`TtlSpec`）、原地 `ReplaceFiles` 与水平/垂直 Data Compaction（兼供手动 `REWRITE`）、将 `CachedBlockPin` 桥接进 `Buffer::Pinned`、旁路维护与并发写者协调、三段式无读侧写入 GC | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-txn`, `brew-vortex` |
| 9 | `brew-catalog` | `lib` | SQL 命名空间与目录层：`CatalogSet`（按 DuckDB 命名空间分组）、不可变带版本表级元数据 `TableDefinition` / `TableSchema`（承载表内唯一 `ColumnId`、表内唯一列名、默认值、主键与约束）、对象稳定 `UUIDv7` 标识与依赖跟踪、三级命名空间与会话搜索路径解析、内置函数目录签名项；通过 `CommitParticipant` 将 SQL DDL 与目录元数据变更并入 `brew-cellar` 的 `catalog/` Name Registry 及对应表 Head Log 原子提交 | `brew-common`, `brew-metastore`, `brew-txn`, `brew-cellar` |

### Layer 3 · 表达式、函数、解析、优化、执行与文件格式互操作

| 序号 | Crate | 类型 | 核心职责 | 直接内部依赖 |
| --- | --- | --- | --- | --- |
| 10 | `brew-expr` | `lib` | 逻辑/物理共用表达式 IR（区分逻辑列绑定与物理列位并分阶段校验）、向量化表达式求值器与压缩态融合内核、`fallback` 慢路径观测计数器 | `brew-common`, `brew-vector` |
| 11 | `brew-functions` | `lib` | 全部内置标量、聚合、专用窗口（`rank`/`lag` 等）与表函数的定义、语义属性声明及向量化内核实现；Engine 启动时统一注册进系统 Catalog | `brew-common`, `brew-vector`, `brew-expr`, `brew-catalog` |
| 12 | `brew-parser` | `lib` | 独立 SQL 词法/语法解析与 AST（隔离解析器编译开销，保持优化器快速迭代） | `brew-common` |
| 13 | `brew-planner` | `lib` | Binder、逻辑/物理计划 IR、阶段化逻辑优化器（规范化、通用关联子查询去相关/`DelimJoin`、等价类、列与谓词裁剪、基数估计、Join Ordering、受控 CTE 物化）、Physical Planner（访问路径、Runtime Filter 与动态 TopN 规划、输入布局重映射） | `brew-common`, `brew-parser`, `brew-expr`, `brew-catalog`, `brew-cellar`, `brew-txn` |
| 14 | `brew-exec` | `lib` | 基于 `brew-pipeline` 的全量 SQL 向量化物理算子：`PhysicalTableScan`（通过 Cellar 读写事务视图、Mem-tier 与已提交文件）、Filter、Projection、Runtime Filter 构造与消费、分区并行与同构 Spill 重算子（Hash Join、Hash Aggregation/`DISTINCT`、Sort、TopN、Window、Materialized CTE）、SQL DML 与外部批次流统一写算子 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-cellar`, `brew-txn`, `brew-catalog`, `brew-expr`, `brew-functions`, `brew-planner` |
| 15 | `brew-formats` | `lib` | 定义并聚合统一 `FileFormat` / `FileSource` 与外部物理统计（`ExternalFileStats`）契约，覆盖 Parquet / CSV / JSON / NDJSON / Arrow IPC 实现、外部裸 Vortex 文件扫描封装（复用 `brew-vortex`）、外部文件表函数（`read_parquet`、`read_csv`、`read_json`、`read_ndjson`、`read_arrow`、`read_vortex`）、`COPY TO` 文件写 Sink，以及独立标明为内存列式交换边界（非 File Source）的 `arrow` 双向转换模块 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-vortex`, `brew-catalog`, `brew-functions` |

### Layer 4 · 单机引擎装配、协议、客户端与二进制入口

| 序号 | Crate | 类型 | 核心职责 | 直接内部依赖 |
| --- | --- | --- | --- | --- |
| 16 | `brew-engine` | `lib` | 单机 `Engine` 生命周期、按目标 `location`（`s3://`/`gs://`/`az://`/`file://`/`mem://`）装配统一对象原生 `brew-cellar`、`DatabaseManager`（多挂载库按需开库/复用与只读 `system` 库）、`Session` 与预备语句依赖失效校验、`system` 虚拟表与异步诊断日志写入、User（SCRAM-SHA-256）/ API Token 认证与可插拔授权钩子 | 装配 Layer 0–3 全部内核 crate（`brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-txn`, `brew-vortex`, `brew-cellar`, `brew-catalog`, `brew-expr`, `brew-functions`, `brew-parser`, `brew-planner`, `brew-exec`, `brew-formats`） |
| 17 | `brew-tap` | `lib` | BrewTap V1 帧与列式流编解码 + Rust 客户端连接 SDK；默认仅编译协议编解码，`client` Cargo feature 开启客户端连接能力（`brew-server` 仅启默认编解码，`brewtap` CLI 与外部 Rust 采集器开启 `client`） | `brew-common`, `brew-vector` |
| 18 | `brew-pgwire` | `lib` | PG Wire 协议编解码与 Simple/Extended/CancelRequest 状态机（仅服务端使用） | `brew-common`, `brew-vector` |
| 19 | `brew-server` | `lib` | 独立网络监听（BrewTap / PG Wire / 只读 Ops HTTP）、Direct TLS 与 PG `SSLRequest`、握手/连接/单帧防护与背压、请求总超时与优雅停机排空 | `brew-common`, `brew-engine`, `brew-tap`（默认编解码）, `brew-pgwire` |
| 20 | `brewdb` | `bin` | 单机数据库服务主可执行文件（CLI 参数、配置加载、日志初始化、信号处理与启动 `brew-server`） | `brew-server` |
| 21 | `brewtap` | `bin` | BrewTap 原生命令行客户端（交互式 SQL REPL、单条/脚本执行、Ctrl-C 发 BrewTap `Cancel`、批量流式导入、Profile 展示） | `brew-common`, `brew-vector`, `brew-tap`（开启 `client` feature） |

## 3. 依赖拓扑图与关键解耦决策

### 3.1 依赖拓扑图

下图展示 5 个层级之间的单向依赖主干（同层内仅按箭头方向构成严格有向无环图，省略可经传递到达的 `brew-common` 连线以保持清晰）：

```text
Layer 4 · 装配、协议与入口
  [brewdb (bin)]                                             [brewtap (bin)]
        |                                                           |
        v                                                           | (feature = "client")
  [brew-server] -----> [brew-pgwire] ----+                          v
        |          +-> [brew-tap (codec)]+-----------------> [brew-tap (+client)]
        v                                |                          |
  [brew-engine] (按 location 统一装配 Layer 0–3，零外部元数据 DB)   |
        |   \----------------------------+-------------------+      |
        |                                |                   |      |
========|================================|===================|======|=========
Layer 3 · SQL 引擎与外部格式             |                   |      |
   +----+-------+-----------+            |                   |      |
   |            |           |            |                   |      |
   v            v           v            |                   |      |
[brew-exec] [brew-formats]  |            |                   |      |
   |  |  \   (arrow/parquet |            |                   |      |
   |  |   \     /csv)       |            |                   |      |
   |  |    \    |           |            |                   |      |
   |  v     v   v           |            |                   |      |
   | [brew-planner] [brew-functions]     |                   |      |
   |     |     |         |               |                   |      |
   |     v     +----+----+               |                   |      |
   | [brew-parser]  v                    |                   |      |
   |           [brew-expr]               |                   |      |
===|================|====================|===================|======|=========
Layer 2 · 对象存储原生存储与目录         |                   |      |
   |                |                    |                   |      |
  [brew-catalog] -> [brew-cellar] (Head Log 状态机 / Mem-tier / DV / Compaction / 3-Part GC / 2PC)
     |     |         /   |    \          |                   |      |
=====|=====|========/====|=====\=========|===================|======|=========
Layer 1 · 对象原生协议、事务协议与文件底座                   |      |
     |     +-------+     |      |                            |      |
     v             v     v      v                            |      |
[brew-metastore] [brew-txn] [brew-vortex]                    |      |
  (HeadLog/Lease/   |         |  |                           |      |
   Store C1–C9)     |         |  +---------------------------+      |
=====|==============|=========|==============================|======|=========
Layer 0 · 基础数据面与执行骨架|                              |      |
     |              |         |     [brew-pipeline] <--------+------+
     |              |         |       /          \                  |
     v              v         v      v            v                 v
     +------> [brew-runtime] <------+      X   [brew-vector] <------+
                    \                      ^          /
                     v                 (互不依赖)    v
               [brew-common] (10 跨层 ID / LogicalType / Schema / BrewError / 模块化点分 Config 框架)
```

### 3.2 关键解耦决策

1. **`brew-vector` 与 `brew-runtime` 保持双向零依赖。**
   `brew-vector` 负责内存列式表示与压缩态数据结构，需要在扫描零拷贝路径上只读借用 `BufferManager` 固定的缓存块，但不应感知工作池、I/O 调度或缓存淘汰策略。二者保持严格双向零依赖：`brew-runtime::CachedBlockPin` 仅暴露 `as_bytes(&self) -> &[u8]`（及 `Drop` 自动解固定），`brew-vector` 自身持有 `BufferPin`（`unsafe trait` / 所有权擦除 Pin 契约）定义；由同时依赖二者的共同下游 `brew-vortex` / `brew-cellar` 以零额外堆分配的方式将 `CachedBlockPin` 桥接进 `Buffer::Pinned`。由此，`brew-tap`、`brew-pgwire`、`brew-expr` 和 `brewtap` 均可依赖 `brew-vector` 而零引入 `brew-runtime`，`brew-common` 也无需承载单生产-单消费的缓存 Pin 契约。
2. **`brew-pipeline` 独立于 SQL 与存储。**
   L1 架构要求查询、写入和后台 Data Compaction 共用 Morsel 驱动的 Pipeline 执行骨架，但 Data Compaction 属于 `brew-cellar` 的物理维护，不应经过 SQL 规划或反向依赖 `brew-exec`。将 `Source`/`Operator`/`Sink`、`PipelineSchedule`、`Event` 与 `PipelineExecutor` 下沉到 Layer 0 的 `brew-pipeline` 后，`brew-cellar` 与 `brew-exec` 分别面向 `brew-pipeline` 编程，彻底消除 `brew-cellar ↔ brew-exec` 循环依赖，同时使任务挂起、无丢唤醒、取消归还 Lease 与末用方状态回收可在无 SQL/存储依赖的单元测试中做确定性竞态验证。
3. **单一对象存储原生协议（移除双轨 Catalog 与本地 WAL 元数据引擎）。**
   旧架构中的独立本地 Commit WAL + 内存 BTree 元数据引擎与双轨 Catalog 已被统一取代。`brew-metastore` 提供与具体业务动作解耦的通用 Head Log（`Writer`/`Reader`/`Collector`）、Lease JSON 与 Store Contract（C1–C9）实现，同一协议透明覆盖对象存储（S3/GCS/Azure）、耐久本地目录（`file://`）与内存（`mem://`）。`brew-cellar` 直接基于 `brew-metastore` 构建状态机与 2PC，且仍完全独立于 `brew-catalog`、SQL 解析/优化/执行层及外部格式层。
4. **彻底移除独立热写层，由 Cellar 原生 Mem-tier 与 Head Log 内联小写入统一承载热写。**
   高频小事务与热键 Upsert 不再引入独立的外部热日志与跨日志水位对齐机制。小写入先在 Cellar 原生 **Mem-tier** 内存写缓冲聚合，按确认点（Group Commit）批量提交：极小提交可直接内联载荷进 Head Log 记录，由后续 Checkpoint 统一刷成 L0 `.vortex` 文件；Mem-tier 的 Seal（inline shadow）与 Checkpoint 下沉在**同一条原子 Head 记录**中注册快照并清除 shadow（不变量 I16），从协议根部杜绝双日志脑裂。
5. **统一 `FileFormat` 抽象归属 `brew-formats`，物理拆分 `brew-vortex` 与 `brew-formats`，缓存策略归属 `brew-runtime`。**
   - **语义统一与零反向命名**：外部文件格式清单（`FileFormat` / `FileSource`）归属 Layer 3 `brew-formats`，不把外部格式列表下沉到 Layer 0 `brew-common`。文件读取是否经过共享 `BufferManager` 块缓存由 `brew-runtime` 的 `OpenPurpose` / `CachePolicy`（`SharedCache` vs `BypassCache`）决定，严禁在 L0 使用指向高层的反向命名（如 `CellarManaged`）。
   - **统计职责清晰拆分与 Arrow 边界明确**：物理文件统计归 `brew-vortex` / `brew-formats`，含 DV 感知 `exact` 语义的表文件统计归 `brew-cellar`；Apache Arrow 通用互操作与 Parquet/CSV/JSON 生态集中在 `brew-formats`，绝不反向约束 `brew-vector` 的压缩内存形态，亦不污染 Layer 0 与 `brew-vortex`；`brew-cellar` 写出 `data/<table_id>/deletions/delete_<uuidv7>.arrow` 删除向量文件时采用极简自包含 IPC 编解码（不引入重型 `parquet`/`csv` 生态）。
6. **`brew-tap` / `brew-pgwire` / `brewtap` 协议与客户端隔离。**
   `brew-tap` 与 `brew-pgwire` 均仅依赖 `brew-common` 和 `brew-vector`，相互独立，且服务端通过 `brew-server` 桥接 `brew-engine`。客户端二进制 `brewtap` 与外部 Rust 采集器只需依赖 `brew-tap`（开启 `client` feature），完全零依赖 `brew-engine`、`brew-server` 和 `brew-pgwire`；`brew-server` 仅启用 `brew-tap` 的默认编解码能力。

## 4. `brew-common` 职责准则、跨层基础契约与类型归属

`brew-common` 位于 Layer 0 最底层，遵守**纯 `std` 零外部依赖**与 **LCA（最小公共祖先）归属原则**：

- **不限制模块数量，只限制跨层语义纯度**：后续可持续扩展真正跨层的基础能力与框架（如标识符、逻辑类型、统一错误体系、模块化点分配置框架等）；
- **LCA 归属原则**：凡所有消费方存在共同上层祖先 Crate 的专用类型，一律归属该 LCA，不得下沉到 `brew-common`；单生产-单消费接口不在 `brew-common` 搭桥；
- **严禁反向命名**：严禁在 Layer 0 出现指向高层的反向命名或策略枚举（例如 `CellarManaged`、具体外部文件格式清单、Cellar 保留窗 `G`/`T` 或子系统调参阈值）。

### 4.1 强类型稳定 ID、双重编号（`commit` vs `seq`）与局部 ID 归属

所有跨模块、跨快照或持久化传递的标识必须定义为强类型封装（单字段 ID 为零开销 `#[repr(transparent)]` Newtype，复合 ID 为专用结构体），严禁跨接口传递裸整数（`u32`/`u64`/`i64`/`u128`）混用。稳定标识不携带进程内内存地址，不依赖中心自增发号器。`brew-common::id` 采用无锁原子状态 + `thread_local!` 熵源生成 RFC 9562 `UUIDv7`（并对外公开轻量生成原语供上层局部 UUIDv7 ID 复用）。

- **`brew-common` 保留 10 个跨全栈/协议稳定 ID**：`DatabaseId`、`SchemaId`、`TableId`、`ColumnId`、`UserId`、`QueryId`、`TxnId`（禁止 `Ord`）、`AttemptId`（经 `BrewError` 透传协议层）以及成对严格隔离的 `CommitNumber`（`u64`）与 `SequenceNumber`（`i64`，强制有效行 `row_seq > 0` 守卫 `is_valid_row_seq()`）。
- **5 个局部存储/运行时 ID 归属各自 LCA**：`FileId` 与 `BlockId` → `brew-runtime`；`LeaseGeneration` 与 `CommitNumber::format_20_digits()`（经扩展 trait）→ `brew-metastore`；`WriteId` 与 `FileSeq` → `brew-cellar`。

| ID 类型 | 归属 Crate | 底层表示 | 作用域与不变量 |
| --- | --- | --- | --- |
| `DatabaseId` | `brew-common` | `u128`（UUIDv7） | 全局唯一稳定库标识，零中心协调；删库重建生成新 UUIDv7，不复用 |
| `SchemaId` | `brew-common` | `u128`（UUIDv7） | 全局唯一稳定 Schema 标识，零中心协调 |
| `TableId` | `brew-common` | `u128`（UUIDv7） | 全局唯一稳定表/视图标识，表目录命名 `<slug>-<uuidv7>`；删除后同名重建生成新 UUIDv7 |
| `UserId` | `brew-common` | `u128`（UUIDv7） | 全局唯一稳定账号标识，关联 SCRAM-SHA-256 凭据、API Token 与授权判断 |
| `QueryId` | `brew-common` | `u128`（UUIDv7） | 贯穿 Server、Session、Runtime、`system` 实时视图与诊断历史的全局查询标识（兼容 OpenTelemetry TraceID） |
| `TxnId` | `brew-common` | `u128`（UUIDv7） | 全局唯一事务身份，用于跨表 2PC 路径 `transactions/<id>/{intent,decision}` 与幂等核实；**严禁比较 `TxnId` 判定可见性** |
| `AttemptId` | `brew-common` | `u128`（UUIDv7） | Head CAS 尝试唯一标识（发送前固定），经 `BrewError` 透传协议层，用于 `records/<commit>-<attempt>` 溢出对象命名与不确定写幂等裁决 |
| `ColumnId` | `brew-common` | `u32` | 表内稳定列标识（对齐 Iceberg Field ID），仅在表元数据演进 Schema 时由 `next_column_id` 递增分配；改名与调序保留原 ID，删除后同名重建分配新 ID |
| `CommitNumber` | `brew-common` | `u64` | 单条 Head Log 内稠密单调递增的提交号（`commit`），命名日志状态、批对象、Checkpoint、Floor、不确定写解析与缓存释放 pin（20 位路径格式化扩展归 `brew-metastore`） |
| `SequenceNumber` | `brew-common` | `i64` | 按表独立分配的稀疏单调序列号（`seq`），有效数据行严格要求 `seq > 0`（`is_valid_row_seq()`），空表高水位为 `0`；用于行可见性、删除向量与维护 Cutoff；维护任务不抽取新 `seq` |
| `FileId` | `brew-runtime` | `u128`（UUIDv7） | 不可变物理文件/对象标识，供 `BufferManager` 缓存键与 `FileHandle` 物理身份使用 |
| `BlockId` | `brew-runtime` | `(DatabaseId, FileId, u64, u32)` | 联合库标识、文件标识、物理版本代号与文件内块序号构成共享块缓存全局唯一身份（与 [runtime.md](runtime.md) 第 5.1 节一致） |
| `LeaseGeneration` | `brew-metastore` | `u64` | 写单元/维护单元租约单调代际号，写入 Head（及状态内每单元表）作为唯一安全性 Fencing 依据 |
| `WriteId` | `brew-cellar` | `u128`（UUIDv7） | 单次数据文件写批次唯一标识，用于直接以终态键 `data/<table_id>/<write_id>_<n>.vortex` 落盘，重试生成新 `WriteId` |
| `FileSeq` | `brew-cellar` | `u64` | 文件随记录原子提交进入表状态时分配的表内紧凑文件序号，供 4 KiB 对齐主键 LSM-SST 定位值 `(FileSeq, RowIdx, seq)` 与 `TableState` 的 `FileSeq ↔ 相对路径` 映射使用 |

### 4.2 统一错误分类（`BrewError` / `ErrorKind`）

`BrewError` 由稳定的语义枚举 `ErrorKind`、诊断消息、可选错误链（`source: Option<Arc<dyn Error + Send + Sync>>`）与结构化元信息构成，供引擎状态机、协议层与差分测试共用：

- **语义分类（`ErrorKind`）**：按稳定故障语义归类，覆盖语法错误（`Syntax`）、绑定错误（`Binding`）、类型与转换错误（`Type`）、不支持特性（`Unsupported`）、非法输入（`InvalidInput`）、对象不存在（`NotFound`）、对象已存在（`AlreadyExists`）、约束冲突（`ConstraintViolation`）、写冲突（`WriteConflict`）、租约已被接管（统一命名为 **`Fenced`**，名称 `"FENCED"`，彻底消除 `LeaseFenced` / `"WRITER_FENCED"` 漂移）、提交结果未知（`CommitOutcomeUnknown`）、查询超出保留窗口（`QueryExpired`）、数据对象缺失或不可读（`DataFileMissing` / `DataFileUnreadable`）、底层存储 I/O 错误（`IoError`，保留 `std::io::ErrorKind` 与错误源链）、资源超限（`ResourceExhausted`）、认证与权限拒绝（`Authentication` / `PermissionDenied`）、取消与超时（`Cancelled` / `Timeout`）、存储损坏/Fail-Closed（`Corruption`）以及内部错误（`Internal`）。
- **确定性协议映射与严格校验**：`ErrorKind` 确定性映射至 5 位 ASCII 字母数字 PostgreSQL `SQLSTATE`（`with_sqlstate` 强制校验格式）与唯一 BrewTap V1 错误码（与 [server.md](server.md) 第 4.3.2 节完全一致）；`Display` 完整输出 `query_id`、`txn_id`、`attempt_id`、`table_ids` 与 `object_key`。
- **状态机与重试语义**：
  - 区分 **Engine 接受前错误**（`ErrorStage::PreEngine`，不将显式事务置为 `Failed`）与 **SQL 事务中止错误**（`ErrorStage::Execution`，显式事务中触发 `InTransaction -> Failed`）。
  - 仅可明确按新快照安全重试的冲突类错误（`WriteConflict` / `Fenced` / `QueryExpired`）标记为可重试；`CommitOutcomeUnknown` 恒不可盲目发起新 attempt（在 Head Log 层须先经 `PreparedAttempt` 从 Head 裁决或由后台收敛），严禁伪报已回滚。

### 4.3 模块化点分配置框架（`brew-common::config`）

`brew-common::config` 在纯 `std` 零外部依赖下提供 DataFusion 风格模块化自注册点分配置框架，不硬编码任何上层子系统业务参数，不新增第 22 个 proc-macro crate（保持 21 成员上限）：

- **核心 Trait 与声明式宏**：提供 `ConfigField`、`ConfigExtension`（声明 `const PREFIX: &'static str` 与 `validate(&self)`）、基于 `TypeId` 的 `Extensions` TypeMap、`ConfigOptions` 容器与声明式 **`macro_rules! config_namespace!`**，自动生成 `<prefix>.<field>` 点分键读写、完整元数据表（`ConfigEntry`：`key`/`value`/`default`/`mutability`/`ceiling_key`/`sensitive`/`table_overridable`/`description`）、`RESET` / `SHOW` 遍历与敏感字段脱敏输出。
- 命名空间可包含多段。按最后一个点切分完整前缀与字段，各段用小写蛇形命名，禁止空段、首尾下划线与连续下划线。环境变量用双下划线表示每个点，例如 `BREWDB_RUNTIME__MEMORY__SOFT_LIMIT_RATIO` 对应 `runtime.memory.soft_limit_ratio`。
- **通用叶子值原语**：提供规范化的 `StorageLocation`（结构化解析 `bucket`/`prefix`/`path`，校验空白/空 bucket/控制字符并规范化尾部 `/` 确保 `Eq`/`Hash` 一致）、`ByteSize`（明确 IEC/SI 单位解析语义并支持 `TiB` 展示与 `from_tib`）与 `Ratio`（归一化 `-0.0 -> 0.0`，实现 `Eq`/`Ord`/`Hash`/`Display`/`FromStr`）。
- **6 级来源优先级、变更边界与原子事务**：`ConfigSource` 严格按 `Default < ConfigFile < Env < DynamicSystem < Cli < Session` 合并（支持 `BREWDB_*` 环境变量点分映射与 `RESET` / `ALTER SYSTEM RESET` 回退语义）；`ConfigMutability` 精确区分 `StartupFrozen`、`DynamicSystem`、`SessionOnly` 与 `DynamicSystemWithSessionOverride`（辅以 `ceiling_key` 上限封顶与 `sensitive` 脱敏标记）；变更执行 **`clone -> batch apply -> 各 Extension::validate() + 顶层 CrossValidator（覆盖 V1–V8 跨字段不变量）-> 原子发布`**，任一步失败零副作用。
- **4 层运行期快照与表级覆盖原语**：支撑 `Static`（启动冻结）→ `Arc<ConfigOptions>`（动态系统原子替换）→ `SessionConfigOverrides`（稀疏会话覆盖，写时校验作用域与 `ceiling_key`）→ `QueryConfig`（单查询不可变 `Arc<ConfigOptions>`，热路径 O(1) 无锁 `extension::<T>()`）；同时提供 `table_overridable: bool` 与稀疏 `TableConfigOverrides`，供 Cellar `SetConfig` Action 直接复用并拒绝覆盖非表级字段。

### 4.4 `LogicalType`、纯逻辑 `Schema` 与迁出契约归属总表

- **`LogicalType` 与语义规则（保留于 `brew-common::types`）**：唯一权威逻辑类型定义以及统一的递归校验、真实 `is_orderable()` / `is_hashable()` 判定、无损隐式转换（禁止 `Int64`/`Int128`/`UInt64`/`Decimal128 -> Float64` 有损转换、修正 `Int128 -> Decimal128` 39 位边界、收紧 `Date32 -> TIMESTAMPTZ`、校验 `Struct` `nullable`）与包含 `Struct` 分支的 `common_supertype`。
- **纯逻辑 `Schema` 与执行批分离（路线 B，归属 `brew-common::schema`）**：仅保留轻量逻辑元数据 `Field { name, logical_type, nullable }` 与 `Schema { fields }`，**严禁要求表级 `ColumnId` 或强制全局列名唯一**（完整支持 `SELECT e.id, m.id` 自连接同名列、`SELECT a, a` 重复投影与无 `ColumnId` 表达式派生列）；`brew-vector::Chunk` 热路径不持有 `Schema`（仅持 `columns`/`row_count`/`selection`，按需经 `validate_against(&brew_common::Schema)` 边界校验）；表级唯一 `ColumnId`、表内唯一列名、默认值、主键与约束归属 `brew-catalog` / `brew-cellar` 的 `TableDefinition` / `TableSchema`。
- **迁出类型 LCA 归属总表**（彻底消除 `brew-common` 职责越界与反向命名）：

| 迁出类型 / 能力 | 目标归属 Crate | 归属依据与桥接说明 |
| --- | --- | --- |
| `BufferPin`（`unsafe trait` / 所有权擦除 Pin）、`validate_vector_chunk_size` | `brew-vector` | 消费方自持 Pin 契约（合入 `brew-vector::buffer`）；批大小校验与 `brew-vector` 根常量保持单一事实来源 |
| `CachedBlockPin`（仅暴露 `as_bytes(&self) -> &[u8]`）、`OpenPurpose` / `CachePolicy`、`FileId`、`BlockId`、`MemoryManagerConfig` | `brew-runtime` | 运行时缓存、I/O 路由与内存水位统一归口，消除 `CellarManaged` 反向命名；由共同下游 `brew-vortex` / `brew-cellar` 将 `CachedBlockPin` 桥接进 `Buffer::Pinned` |
| `LeaseGeneration`、`CommitNumber::format_20_digits()` | `brew-metastore` | 仅 Head Log 对象路径与租约 Fencing 消费 |
| `ViewLag`（规范化 `Duration::ZERO == Linearizable`）、`DEFAULT_VIEW_LAG` | `brew-txn` | 事务读鲜度边界 `S`，供 `brew-txn` / `brew-cellar` / `brew-planner` / `brew-exec` / `brew-engine` 无环共享 |
| `TableReadView`、`ReadView`、`Visibility`、`DeleteKind`、`WriteId`、`FileSeq`、表文件精确统计（DV 感知 `exact`） | `brew-cellar` | Cellar `S`/`G`/`T` 保留窗、RAII `CommitPinGuard`、64-bit 位图可见性核与多 DV 裁剪均属 Cellar 协议 |
| `FileFormat`、`FileSource`、外部物理文件统计（`ExternalFileStats`） | `brew-formats` | 外部格式清单与外部源描述符归属格式层；Vortex 物理统计（`VortexFileStats`）归 `brew-vortex` |

### 4.5 共享指标

[`brew-common::metrics`](../../../crates/brew-common/src/metrics/mod.rs) 是跨层共享的纯 `std` 契约。每个服务进程为唯一的 Engine 和共享 Runtime 创建一个 `MetricsRegistry`，所有会话和挂载库共用。`system.metrics` 和运维 HTTP `/metrics` 将读取同一实例。组件初始化时通过 `&mut self` 注册已有句柄、按需读取函数，或一组描述符和一个快照函数。注册表仍可独立构造，无需全局静态单例、后台采集线程或对 Runtime 的依赖。更新直接使用克隆句柄。枚举描述符与采集只需 `&self`。

`MetricDescriptor` 包含点分名称、描述、类型、单位和最多八对静态标签。名称至少两段，每段及标签键以小写 ASCII 字母开头，后续只允许小写字母、数字和下划线。标签按键规范排序。同名指标的类型、直方图上限、单位、描述和标签键必须一致。重复序列、重复键、空值、`query_id` 等身份标签以及非法名称都会导致整批拒绝。组件应在初始化时选用有限的标签取值，注册表无法自行判断任意值的基数。

`collect()` 记录一次开始时间，按注册顺序返回独立采样值。每个读取函数只调用一次。归属组件已销毁时整组省略，描述符仍保留。回调结果数量或类型错误会使本次采集失败，不发布部分结果。组件之间没有事务性快照。当前清单见 [Runtime 第 7.2 节](runtime.md#72-运行时指标)。

`Counter` 与 `Gauge` 共享 Relaxed 原子存储，累加分别在无符号和有符号 64 位边界饱和。Gauge 还可直接设置。采集结果将 Gauge 扩宽到有符号 128 位，同时无损容纳负数和无符号字节账本。单位有次数、字节、微秒和纳秒。

`Histogram::new(limit)` 按描述符单位指定包含端点的 `u64` 上限，采用[两位有效数字的 HDR 布局](../../../crates/brew-common/src/metrics/histogram.rs)。0 至 255 精确记录，之后数值范围每翻一倍增加 128 个槽。`record_n` 将超限值截到上限，按权重计入 `clamped`，零权重不产生影响。写入不分配内存。生产实现共享原子桶、极值和由两个原子字组成的无符号 128 位截断值总和。

独立的 `HistogramSnapshot` 从已复制的桶计算样本数。并发写入时，各桶、极值、截断数和总和的两个字可能对应不同时刻，进位也可能尚未完成。精确统计应在写入静止后采集。空分布各结果为零。分位按浮点数计算秩并向上取整，报告所在槽的闭区间上界，最高不超过实测最大值。槽量化误差小于截断值的 1%。分位参数非正或为 NaN 时返回最小值，大于等于一时返回最大值。`buckets()` 依次列出非空闭区间及各自计数。合并用于互不重叠的样本集，上限不符时在修改前拒绝，不能叠加同一来源的连续累计快照。计数在 `u64::MAX` 饱和，溢出时 `overflowed()` 为真，总和报告 `u128::MAX`，此时不应使用均值或分位。

### 4.6 进程日志

[`brew-common::logging`](../../../crates/brew-common/src/logging/mod.rs) 提供纯标准库门面。宏使用 `Level`、静态调用点元数据，以及带类型化 `LogField` 的通用 `LogRecord`。`Logger: Send + Sync` 提供 `enabled`、`log` 和 `flush`。common 无需了解任务、过滤规则、输出队列或指标。各调用方共用一次进程注册。

[`brew-runtime::logging`](../../../crates/brew-runtime/src/logging/mod.rs) 持有唯一后端。应用启动覆盖值前调用 `LogConfig::register(&mut options)`，通过 `config_namespace!` 原子注册两个启动冻结的命名空间。服务在创建工作线程前，用同一服务注册表和实现 `Write + Send + 'static` 的输出（标准错误或文件）调用一次 `RuntimeLogger::start(&options, &mut registry, output)`。启动预留失败后可重试，发布成功后进程内不能再次安装。持有返回的守卫直至工作线程退出，再调用 `shutdown()`。Drop 也排空，但忽略错误。服务入口的装配归 M5.1。

| 启动键 | 默认值 | 校验 |
| --- | --- | --- |
| `log.level` | `info` | 从静默到详细依次为 `off`、`error`、`warn`、`info`、`debug`、`trace` |
| `log.format` | `json` | `json` 或 `text` |
| `log.filter` | 空 | 逗号分隔的 `module=level` 规则，模块唯一，例如 `brew_runtime=warn,brew_runtime::io=debug`。按完整 `::` 段匹配，最长前缀优先。 |
| `log.queue.capacity` | 4096 | 1–65536 条。假设每秒 4 万条，可容纳约 102 ms 的输出停顿。按每条 512 字节估计，载荷约为 2 MiB。这些是选型假设，字符串实际长度可变，没有字节硬上限。 |

`error!`、`warn!`、`info!`、`debug!`、`trace!` 默认使用 `module_path!()`。模块顶部按需导入，例如 `use brew_common::{warn, error};`。调用示例为 `info!(target: "io", event_code: "READ", { bytes: n, cached: true }, "read {} blocks", count)`。

每个宏调用点只用一个原子标志缓存永久拒绝结果。首次检查的进程级上限包含所有模块覆盖与应急 WARN 阈值。Runtime 按顺序匹配一次规则。注册前、写线程防递归、队满与关闭阶段的临时判断均不进入缓存。禁用事件不加锁、不求值参数、不分配、不读取身份。通过检查后复用同一日志对象引用。字面量消息可以借用静态文本。Runtime 对敏感字段脱敏，去掉手填身份字段，读取一次 [CurrentThread](current-thread.md)。

队满时所有级别均丢弃新事件。为处理竞争，预留容量和调用 `sync_channel` 的 `try_send` 时短暂持读锁保护发送端生命周期。写线程逐行编码输出。显式调用 `brew_common::logging::flush()` 时，按 FIFO 发送请求并等待写线程确认。关闭时先停止接收，再排空、刷新并等待写线程结束。输出永久阻塞也会拖住显式刷新和关闭。

服务注册表只注册一批无标签指标。`log.written_total` 统计主输出写成功次数，`log.dropped_total` 统计队满和断连拒绝次数，`log.write_errors_total` 统计写入和刷新失败次数。`log.queue.depth` 包含预留槽位，排除正在写的记录。`log.queue.capacity` 固定。关闭后仍可读最终计数，尽力写入的应急标准错误不计入主输出。参见[事件与隐私规则](server.md#64-结构化运行日志与关键诊断事件)和[实测](../../perf/4-logging.md)。

## 5. 架构依赖护栏与自动化校验（CI 强制规则）

以下 8 条架构硬禁令须在 Workspace 建立之初即通过 `cargo metadata --format-version 1` 依赖图脚本与 `cargo-deny` 纳入 CI 强制门禁，任何违背均直接阻断合并：

| 编号 | 护栏规则 | 允许范围 | 严禁依赖 | 违背后果与 CI 处理 |
| --- | --- | --- | --- | --- |
| 1 | 严格无环（DAG）且禁止下层依赖上层 | 高层级依赖低层级，以及同层内严格按拓扑序依赖上游 Crate | 任意环依赖；任意低层级 Crate 依赖高层级 Crate | 破坏分层演化与增量编译边界；CI 依赖图校验直接失败 |
| 2 | `brew-vector` 与 `brew-runtime` 互不依赖 | 二者各自仅依赖 `brew-common`；`brew-runtime::CachedBlockPin` 仅暴露 `as_bytes()`，由共同下游 `brew-vortex` / `brew-cellar` 桥接至 `brew-vector::BufferPin` | `brew-vector -> brew-runtime` 或 `brew-runtime -> brew-vector`（含传递依赖） | 协议层与客户端被迫拉入单机 Runtime；CI 依赖图校验直接失败 |
| 3 | `brew-metastore` 保持载荷透明与零上层依赖 | 仅允许依赖 `brew-common`、`brew-runtime` 及条件写对象存储/Protobuf 基础 crate（`prost`、`blake3`、`object_store` 等） | 依赖 `brew-cellar`、`brew-catalog`、SQL 层、或外部元数据数据库（SQLite/RocksDB/LMDB 等） | 破坏通用 Head Log 协议纯净度与零外部 DB 原则；CI 依赖图与 `cargo-deny` 拒绝 |
| 4 | `brew-cellar` 独立于 SQL 层与重格式生态 | 允许 Layer 0、`brew-metastore`、`brew-txn` 和 `brew-vortex` | 直接或传递依赖 `brew-catalog`、SQL 解析/优化/执行层（Layer 3）、`brew-formats`（`parquet`/`csv`）或 Layer 4 crate | 独立 Cellar 存储测试与未来工具链被迫引入 SQL 服务依赖；CI 拒绝 |
| 5 | `brew-vortex` 与 Layer 0 全部 Crate 零重生态与零网络依赖 | 仅使用标准库及轻量无侵入基础设施 crate | `brew-common`、`brew-vector`、`brew-runtime`、`brew-pipeline`、`brew-vortex` 依赖 `arrow`、`parquet`、`csv` 或任何网络/协议库 | 污染最底层编译与运行面并引发 feature 扩散；CI 依赖图与 `cargo-deny` 直接失败 |
| 6 | `brew-tap` 与 `brewtap` 隔离服务端与内核 | 仅依赖 `brew-common`、`brew-vector`（及 `brewtap` 依赖 `brew-tap`） | `brew-tap` 或 `brewtap` 依赖 `brew-engine`、`brew-server`、`brew-pgwire`、`brew-runtime` | 客户端二进制膨胀并泄露服务端内部依赖；CI 依赖图校验直接失败 |
| 7 | `brew-server` 使用 `brew-tap` 默认不开启 `client` feature | `brew-server` 仅启用 `brew-tap` 的协议编解码默认 feature | `brew-server` 的依赖树中启用 `brew-tap/client` | 将客户端连接 SDK 依赖引入数据库服务端；CI `cargo metadata` / `cargo tree` feature 断言失败 |
| 8 | 第三方重格式互操作生态仅限 `brew-formats` | `parquet`、`csv`、外部 JSON 解析及通用 `arrow` 生态作为正式依赖仅允许出现在 `brew-formats`（测试辅助仅允许出现在 `dev-dependencies`） | 其他任意库或二进制的正常依赖树引入 `parquet`、`csv` 或外部元数据 DB 依赖 | 导致外部互操作依赖侵入内核或存储格式；CI 依赖图与 `cargo-deny` 直接失败 |

## 6. 落地目录布局与验收清单

### 6.1 推荐的 Cargo Workspace 物理目录布局

推荐将 **19 个库 Crate 统一放置在 `crates/` 下**，将 **2 个二进制入口放置在 `bins/` 下**，使库边界与可执行产物入口一目了然；根 `Cargo.toml` 统一声明 Workspace 成员、共享版本与依赖版本，辅以 `deny.toml` 和 `xtask/` 承载自动化依赖校验与协议模型检验入口。

```text
.
├── Cargo.toml                  # Workspace 根清单（members = ["crates/*", "bins/*", "xtask"]）
├── deny.toml                   # cargo-deny 依赖与禁令配置
├── crates/
│   ├── brew-common/            # Layer 0
│   ├── brew-vector/            # Layer 0
│   ├── brew-runtime/           # Layer 0
│   ├── brew-pipeline/          # Layer 0
│   ├── brew-metastore/         # Layer 1（对象存储原生 Head Log / Lease / Store Contract C1–C9）
│   ├── brew-txn/               # Layer 1
│   ├── brew-vortex/            # Layer 1
│   ├── brew-cellar/            # Layer 2（Cellar 状态机 / Mem-tier / DV / Compaction / 3-Part GC / 2PC）
│   ├── brew-catalog/           # Layer 2
│   ├── brew-expr/              # Layer 3
│   ├── brew-functions/         # Layer 3
│   ├── brew-parser/            # Layer 3
│   ├── brew-planner/           # Layer 3
│   ├── brew-exec/              # Layer 3
│   ├── brew-formats/           # Layer 3
│   ├── brew-engine/            # Layer 4
│   ├── brew-tap/               # Layer 4（默认仅编解码；feature = "client" 开启客户端 SDK）
│   ├── brew-pgwire/            # Layer 4
│   └── brew-server/            # Layer 4
├── bins/
│   ├── brewdb/                 # Layer 4（单机数据库服务主程序）
│   └── brewtap/                # Layer 4（BrewTap 原生 CLI 客户端）
└── xtask/                      # 依赖拓扑校验、CI、模型检验与基准封装脚本（非运行产物）
```

> 说明：若工程工具链要求全仓成员位于单一目录下，也可将 `brewdb` 与 `brewtap` 放入 `crates/` 并在各自的 `Cargo.toml` 中仅声明 `[[bin]]`；但优先采用 `crates/`（纯库）与 `bins/`（二进制入口）分离布局，以强化产物边界清晰度。

### 6.2 Workspace 建库静态校验验收清单

在初始化 Cargo Workspace 骨架并引入 CI 门禁时，必须逐项通过以下可执行静态验收：

1. **完整依赖图与层级护栏校验**：运行基于 `cargo metadata --format-version 1` 的依赖校验命令，断言全部 21 个成员（19 库 + 2 二进制）均归属既定层级、全图严格无环，且第 5 节全部 8 条硬禁令零违例。
2. **Cellar 独立性与零 SQL/重格式依赖校验**：执行 `cargo check -p brew-cellar` 编过，并通过 `cargo tree -p brew-cellar --edges normal` 验证依赖树仅包含 Layer 0 与 Layer 1（`brew-metastore`、`brew-txn`、`brew-vortex`），不包含 `brew-catalog`、`brew-parser`、`brew-planner`、`brew-expr`、`brew-functions`、`brew-exec`、`brew-formats`、`parquet`、`csv` 或 Layer 4 crate。
3. **`brew-metastore` 载荷透明性与零外部 DB 校验**：通过 `cargo tree -p brew-metastore --edges normal` 验证其零依赖 `brew-cellar`、`brew-catalog`、SQL 层及任何外部嵌入式/远程元数据数据库（如 SQLite/RocksDB）。
4. **客户端零服务端与引擎依赖校验**：执行 `cargo check -p brewtap` 编过，并通过 `cargo tree -p brewtap --edges normal` 验证依赖树中不包含 `brew-engine`、`brew-server`、`brew-pgwire` 及 `brew-runtime`。
5. **协议 Feature 隔离校验**：通过 `cargo tree -p brew-server --edges normal,features` 验证 `brew-tap` 未启用 `client` feature；通过 `cargo tree -p brewtap --edges normal,features` 验证 `brew-tap` 正常启用 `client` feature。
6. **Layer 0 双向解耦校验**：分别通过 `cargo tree -p brew-vector --edges normal` 与 `cargo tree -p brew-runtime --edges normal` 验证二者互不依赖，且所有 Layer 0 crate 与 `brew-vortex` 均未引入 `arrow`、`parquet`、`csv` 或网络协议库。
