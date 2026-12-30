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
| 1 | `brew-common` | `lib` | 强类型稳定 ID（`DatabaseId`、`SchemaId`、`TableId`、`ColumnId`、`WriteId`、`AttemptId`、`FileId`、`FileSeq`、`BlockId`、`TxnId`、`CommitNumber`、`SequenceNumber`、`LeaseGeneration`、`QueryId`、`UserId`）、`LogicalType` 与逻辑比较/哈希/转换规则、统一错误体系 `BrewError`（含 SQLSTATE 与 BrewTap 错误码分类映射）、极简 `RawBufferPin` 抽象、只读 `ReadView`/`Visibility` 契约、统一 `FileFormat`/`FileSource` 元信息与托管策略基础类型、配置基元 | 无 |
| 2 | `brew-vector` | `lib` | 进程内列式内存格式：`Schema`、多形态压缩 `Vector`（`Flat`/`Constant`/`Sequence`/`Dictionary`/`Gathered`/`BitPacked`/`Rle`/`StringView`/`Fsst`/`List`/`Struct`）、`Chunk`、`Selection`、缓冲区所有权与 `RawBufferPin` 只读借用、规整与切片原语 | `brew-common` |
| 3 | `brew-runtime` | `lib` | 单机共享资源底座：`WorkerPool`（工作池与 Lease）、`MemoryManager`（分层预留/记账、独占缓冲区移交、跨查询回收与 Spill Hook）、`BufferManager`（可重读块缓存、按查询字节固定上限、安全淘汰、提供 `RawBufferPin` 实现）、`FileSystem`（路径/URI 后端选择与能力校验）、`IoManager`（块/私有写/Spill 调度与背压）、共享指标接口 | `brew-common` |
| 4 | `brew-pipeline` | `lib` | 独立 Morsel 驱动执行骨架：`Source`/`Operator`/`Sink` trait、`Pipeline`/`MetaPipeline`/`PipelineBuilder`/`PipelineSchedule`、`Event` 依赖推进、`PipelineTask`/`PipelineExecutor`（挂起/无丢唤醒、取消归还 Lease、末用方提前释放 Global State） | `brew-common`, `brew-vector`, `brew-runtime` |

### Layer 1 · 对象存储原生 Metastore 协议、事务协议与列式文件底座（零 SQL / Catalog / Planner 依赖）

| 序号 | Crate | 类型 | 核心职责 | 直接内部依赖 |
| --- | --- | --- | --- | --- |
| 5 | `brew-metastore` | `lib` | 统一对象存储原生 Metastore 底座（对齐 Cayenne `object_store_occ`）：实现 Store Contract（C1–C9）条件写抽象（`put_immutable` + `If-Match` CAS + 打开期 `probe_conditional_writes`），同一协议覆盖对象存储（S3/GCS/Azure）、耐久本地目录（`file://`，staged file + `sync_all` + `link`/rename + 目录 sync + 时间戳 floor，进程崩溃安全）与 `mem://`；通用 Head Log（`Writer`/`Reader`/`Collector`、Protobuf `prost` 单次编码原字节拷贝、Copy Rule、`PreparedAttempt` 不确定写收敛、增量 Checkpoint Pack 容器）；JSON Lease 与 `-request.json` 礼让交接。**对记录载荷保持字节透明，零 Cellar 动作语义、零 SQL/Catalog 依赖** | `brew-common`, `brew-runtime` |
| 6 | `brew-txn` | `lib` | 通用库级事务协议 Trait（`DatabaseTransaction`、`DatabaseTransactionManager`、`CommitParticipant`）、跨库 `TransactionCoordinator`（按需登记参与库，强制多库只读 / 单持久写库边界）与会话 `TransactionContext`（`Idle`/`InTransaction`/`Failed` + `TxnState` 双层状态机） | `brew-common`, `brew-runtime` |
| 7 | `brew-vortex` | `lib` | 自研 Vortex 编解码与 Reader/Writer：13 种 `main`-parity 整数/字符串编码（官方标准编码 + `brew.*` 扩展编码 ID）、采样 `Chooser` 与 `tally`、列裁剪与延迟取列、谓词与 Runtime Filter 下推、文件/Part 级基础统计与可合并 HLL/KMV Sketch 同步生成、物理编码到 `brew-vector` 核心压缩形态映射；实现统一 `FileFormat` 契约，零第三方重依赖 | `brew-common`, `brew-vector`, `brew-runtime` |

### Layer 2 · 对象存储原生存储引擎（Cellar）与 SQL 目录层

| 序号 | Crate | 类型 | 核心职责 | 直接内部依赖 |
| --- | --- | --- | --- | --- |
| 8 | `brew-cellar` | `lib` | 对象存储原生表存储与 Catalog（对齐 Cayenne `cayenne-metastore-actions` + `ObjectNativeCatalog`）：基于 `brew-metastore` 构建 `catalog/` Name Registry Head Log、每表独立 Head Log 与 `transactions/<id>/{intent,decision}` 跨表 2PC；定义 Protobuf Action 与确定性 `apply(state, record)`、内容切分增量 Checkpoint Pack、双重编号（`commit` vs `seq`）、原生 Mem-tier（Seal/Checkpoint 原子协同，不变量 I16）与小写入内联、键/位置 Deletion Vector（含 `delete_sequence` 合并文件与 `<= 4 KiB` 内联 `AddInlineDeleteFiles`）、自研 4 KiB 对齐全表主键 LSM-SST（`primary_key_lsm_v1`、`batch_lookup`/`batch_fetch`、L0/L1+ 与独立 Index Compaction）、表/文件统计与 NDV HLL Sketch、显式时间列 TTL（`TtlSpec`）、原地 `ReplaceFiles` 与水平/垂直 Data Compaction（兼供手动 `REWRITE`）、旁路维护与并发写者协调、三段式无读侧写入 GC | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-txn`, `brew-vortex` |
| 9 | `brew-catalog` | `lib` | SQL 命名空间与目录层：`CatalogSet`（按 DuckDB 命名空间分组）、不可变带版本 `TableDefinition`、对象稳定 `UUIDv7` 标识与依赖跟踪、三级命名空间与会话搜索路径解析、内置函数目录签名项；通过 `CommitParticipant` 将 SQL DDL 与目录元数据变更并入 `brew-cellar` 的 `catalog/` Name Registry 及对应表 Head Log 原子提交 | `brew-common`, `brew-metastore`, `brew-txn`, `brew-cellar` |

### Layer 3 · 表达式、函数、解析、优化、执行与文件格式互操作

| 序号 | Crate | 类型 | 核心职责 | 直接内部依赖 |
| --- | --- | --- | --- | --- |
| 10 | `brew-expr` | `lib` | 逻辑/物理共用表达式 IR（区分逻辑列绑定与物理列位并分阶段校验）、向量化表达式求值器与压缩态融合内核、`fallback` 慢路径观测计数器 | `brew-common`, `brew-vector` |
| 11 | `brew-functions` | `lib` | 全部内置标量、聚合、专用窗口（`rank`/`lag` 等）与表函数的定义、语义属性声明及向量化内核实现；Engine 启动时统一注册进系统 Catalog | `brew-common`, `brew-vector`, `brew-expr`, `brew-catalog` |
| 12 | `brew-parser` | `lib` | 独立 SQL 词法/语法解析与 AST（隔离解析器编译开销，保持优化器快速迭代） | `brew-common` |
| 13 | `brew-planner` | `lib` | Binder、逻辑/物理计划 IR、阶段化逻辑优化器（规范化、通用关联子查询去相关/`DelimJoin`、等价类、列与谓词裁剪、基数估计、Join Ordering、受控 CTE 物化）、Physical Planner（访问路径、Runtime Filter 与动态 TopN 规划、输入布局重映射） | `brew-common`, `brew-parser`, `brew-expr`, `brew-catalog`, `brew-cellar`, `brew-txn` |
| 14 | `brew-exec` | `lib` | 基于 `brew-pipeline` 的全量 SQL 向量化物理算子：`PhysicalTableScan`（通过 Cellar 读写事务视图、Mem-tier 与已提交文件）、Filter、Projection、Runtime Filter 构造与消费、分区并行与同构 Spill 重算子（Hash Join、Hash Aggregation/`DISTINCT`、Sort、TopN、Window、Materialized CTE）、SQL DML 与外部批次流统一写算子 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-cellar`, `brew-txn`, `brew-catalog`, `brew-expr`, `brew-functions`, `brew-planner` |
| 15 | `brew-formats` | `lib` | 基于统一 `FileFormat` 契约聚合 Parquet / CSV / JSON / NDJSON / Arrow IPC 实现、外部裸 Vortex 文件扫描封装（复用 `brew-vortex`）、外部文件表函数（`read_parquet`、`read_csv`、`read_json`、`read_ndjson`、`read_arrow`、`read_vortex`）、`COPY TO` 文件写 Sink，以及独立标明为内存列式交换边界（非 File Source）的 `arrow` 双向转换模块 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-vortex`, `brew-catalog`, `brew-functions` |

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
               [brew-common] (强类型 ID / LogicalType / BrewError / RawBufferPin / ReadView / FileFormat)
```

### 3.2 关键解耦决策

1. **`brew-vector` 与 `brew-runtime` 互不依赖。**
   `brew-vector` 负责内存列式表示与压缩态数据结构，需要在扫描零拷贝路径上只读借用 `BufferManager` 固定的缓存块；但 `brew-vector` 不应感知工作池、I/O 调度或缓存淘汰策略。二者通过在 `brew-common` 中定义极简的 `RawBufferPin` 抽象彻底解耦：`brew-runtime` 的 `BufferManager` 提供 `RawBufferPin` 实现，`brew-vector` 仅持有该抽象以保障借用期固定与自动释放。由此，`brew-tap`、`brew-pgwire`、`brew-expr` 和 `brewtap` 均可依赖 `brew-vector` 而零引入 `brew-runtime`。
2. **`brew-pipeline` 独立于 SQL 与存储。**
   L1 架构要求查询、写入和后台 Data Compaction 共用 Morsel 驱动的 Pipeline 执行骨架，但 Data Compaction 属于 `brew-cellar` 的物理维护，不应经过 SQL 规划或反向依赖 `brew-exec`。将 `Source`/`Operator`/`Sink`、`PipelineSchedule`、`Event` 与 `PipelineExecutor` 下沉到 Layer 0 的 `brew-pipeline` 后，`brew-cellar` 与 `brew-exec` 分别面向 `brew-pipeline` 编程，彻底消除 `brew-cellar ↔ brew-exec` 循环依赖，同时使任务挂起、无丢唤醒、取消归还 Lease 与末用方状态回收可在无 SQL/存储依赖的单元测试中做确定性竞态验证。
3. **单一对象存储原生协议（移除双轨 Catalog 与本地 WAL 元数据引擎）。**
   旧架构中的独立本地 Commit WAL + 内存 BTree 元数据引擎与双轨 Catalog 已被统一取代。`brew-metastore` 提供与具体业务动作解耦的通用 Head Log（`Writer`/`Reader`/`Collector`）、Lease JSON 与 Store Contract（C1–C9）实现，同一协议透明覆盖对象存储（S3/GCS/Azure）、耐久本地目录（`file://`）与内存（`mem://`）。`brew-cellar` 直接基于 `brew-metastore` 构建状态机与 2PC，且仍完全独立于 `brew-catalog`、SQL 解析/优化/执行层及外部格式层。
4. **彻底移除独立热写层，由 Cellar 原生 Mem-tier 与 Head Log 内联小写入统一承载热写。**
   高频小事务与热键 Upsert 不再引入独立的外部热日志与跨日志水位对齐机制。小写入先在 Cellar 原生 **Mem-tier** 内存写缓冲聚合，按确认点（Group Commit）批量提交：极小提交可直接内联载荷进 Head Log 记录，由后续 Checkpoint 统一刷成 L0 `.vortex` 文件；Mem-tier 的 Seal（inline shadow）与 Checkpoint 下沉在**同一条原子 Head 记录**中注册快照并清除 shadow（不变量 I16），从协议根部杜绝双日志脑裂。
5. **统一 `FileFormat` 抽象 + 物理拆分 `brew-vortex` 与 `brew-formats`。**
   - **语义统一**：在 `brew-common` 的 `FileFormat` / `FileSource` 抽象下，Vortex、Parquet、CSV、JSON/NDJSON 与 Arrow IPC 同等作为 File Source 接入读写路径。文件读取是否经过共享 `BufferManager` 块缓存取决于**托管归属**（Cellar 托管文件经共享块缓存，外部裸文件一律绕过），而非按文件格式划分。
   - **Arrow 边界明确**：Apache Arrow 通用互操作与 Parquet/CSV/JSON 生态集中在 `brew-formats`，绝不反向约束 `brew-vector` 的压缩内存形态，亦不污染 Layer 0 与 `brew-vortex`；`brew-cellar` 写出 `data/<table_id>/deletions/delete_<uuidv7>.arrow` 删除向量文件时采用极简自包含 IPC 编解码（不引入重型 `parquet`/`csv` 生态）。
6. **`brew-tap` / `brew-pgwire` / `brewtap` 协议与客户端隔离。**
   `brew-tap` 与 `brew-pgwire` 均仅依赖 `brew-common` 和 `brew-vector`，相互独立，且服务端通过 `brew-server` 桥接 `brew-engine`。客户端二进制 `brewtap` 与外部 Rust 采集器只需依赖 `brew-tap`（开启 `client` feature），完全零依赖 `brew-engine`、`brew-server` 和 `brew-pgwire`；`brew-server` 仅启用 `brew-tap` 的默认编解码能力。

## 4. `brew-common` 跨层基础契约约定

`brew-common` 位于 Layer 0 最底层，所有上层 crate 通过它共享稳定语义而不互相耦合。编码落地必须遵守以下核心契约形态：

### 4.1 强类型稳定 ID 与双重编号（`commit` vs `seq`）

所有跨模块、跨快照或持久化传递的标识必须定义为强类型封装（单字段 ID 为零开销 `#[repr(transparent)]` Newtype，复合 ID 为专用结构体），严禁跨接口传递裸整数（`u32`/`u64`/`i64`/`u128`）混用。稳定标识不携带进程内内存地址，不依赖中心自增发号器。

- **全局实体与不可变对象采用 `UUIDv7`**：数据库、Schema、表、账号、查询、事务、写批次（`WriteId`）、不确定写尝试（`AttemptId`）以及数据/DV/Blob 文件统一采用 128-bit `UUIDv7`（或写路径前缀唯一键），消除跨节点并发命名冲突。
- **严格区分 Head 级稠密提交号 `CommitNumber`（`commit`）与表级稀疏序列号 `SequenceNumber`（`seq`）**：
  - `CommitNumber`（`u64`）由 Head CAS 在每条 Head Log 上严格按 `+1` 稠密递增，唯一命名日志状态、批对象 `wal/<first_commit>`、Checkpoint `checkpoints/<commit>`、不确定写恢复目标与本地缓存释放 pin；
  - `SequenceNumber`（`i64`）按表独立在缓冲期单调分配（崩溃丢失缓冲会留间隙，因此稀疏），专门用于行可见性、键/位置删除、Compaction/Bake Cutoff 与高水位校验；后台维护（Compaction / Bake / Cold Promotion）绝不抽取新 `seq`。严禁混用或跨域比较两者。

| ID 类型 | 底层表示 | 作用域与不变量 |
| --- | --- | --- |
| `DatabaseId` | `u128`（UUIDv7） | 全局唯一稳定库标识，零中心协调；删库重建生成新 UUIDv7，不复用 |
| `SchemaId` | `u128`（UUIDv7） | 全局唯一稳定 Schema 标识，零中心协调 |
| `TableId` | `u128`（UUIDv7） | 全局唯一稳定表/视图标识，表目录命名 `<slug>-<uuidv7>`；删除后同名重建生成新 UUIDv7 |
| `UserId` | `u128`（UUIDv7） | 全局唯一稳定账号标识，关联 SCRAM-SHA-256 凭据、API Token 与授权判断 |
| `QueryId` | `u128`（UUIDv7） | 贯穿 Server、Session、Runtime、`system` 实时视图与诊断历史的全局查询标识（兼容 OpenTelemetry TraceID） |
| `TxnId` | `u128`（UUIDv7） | 全局唯一事务身份，用于跨表 2PC 路径 `transactions/<id>/{intent,decision}` 与幂等核实；**严禁比较 `TxnId` 判定可见性** |
| `WriteId` | `u128`（UUIDv7） | 单次数据文件写批次唯一标识，用于直接以终态键 `data/<table_id>/<write_id>_<n>.vortex` 落盘，重试生成新 `WriteId` |
| `AttemptId` | `u128`（UUIDv7） | Head CAS 尝试唯一标识（发送前固定），用于 `records/<commit>-<attempt>` 溢出对象命名与不确定写幂等裁决 |
| `FileId` | `u128`（UUIDv7） | 删除向量（`delete_<uuidv7>.arrow`）、主键 LSM-SST（`index/pk/<file_id>.sst`）与元数据 Blob（`blobs/<uuidv7>`）的唯一上传标识 |
| `FileSeq` | `u64` | 文件随记录原子提交进入表状态时分配的表内紧凑文件序号，供 4 KiB 对齐主键 LSM-SST 定位值 `(FileSeq, RowIdx, seq)` 与 `TableState` 的 `FileSeq ↔ 相对路径` 映射使用 |
| `ColumnId` | `u32` | 表内稳定列标识（对齐 Iceberg Field ID），仅在表元数据演进 Schema 时由 `next_column_id` 递增分配；改名与调序保留原 ID，删除后同名重建分配新 ID |
| `CommitNumber` | `u64` | 单条 Head Log 内稠密单调递增的提交号（`commit`），命名日志状态、批对象、Checkpoint、Floor、不确定写解析与缓存释放 pin |
| `SequenceNumber` | `i64` | 按表独立分配的稀疏单调序列号（`seq`），表内新记录 `seq` 必须严格高于历史已提交 `seq`，用于行可见性、删除向量与维护 Cutoff；维护任务不抽取新 `seq` |
| `LeaseGeneration` | `u64` | 写单元/维护单元租约单调代际号，写入 Head（及状态内每单元表）作为唯一安全性 Fencing 依据 |
| `BlockId` | `(DatabaseId, FileId, u64, u32)` 或等价复合结构 | 联合库标识、文件标识、物理版本代号与文件内块序号构成共享块缓存全局唯一身份（与 [runtime.md](runtime.md) 第 5.1 节一致） |

### 4.2 统一错误分类（`BrewError` / `ErrorKind`）

`BrewError` 由稳定的语义枚举 `ErrorKind`、诊断消息与结构化元信息构成，供引擎状态机、协议层与差分测试共用：

- **语义分类（`ErrorKind`）**：按稳定故障语义归类，至少覆盖语法错误（`Syntax`）、绑定错误（`Binding`，含名称歧义与对象不存在）、类型与转换错误（`Type`）、约束冲突（`ConstraintViolation`）、写冲突/需按新快照重试（`WriteConflict`、含 `ApplyError::Lost` 与表定义版本冲突）、租约失效/已被接管（`Fenced`）、提交结果未知（`CommitOutcomeUnknown`）、查询超出保留窗口（`QueryExpired`）、被引用数据对象缺失或不可读（`DataFileMissing` / `DataFileUnreadable`）、资源/内存或 I/O 预算超限（`ResourceExhausted`）、认证与权限拒绝（`Authentication` / `PermissionDenied`）、取消与超时（`Cancelled` / `Timeout`，含 Head 确认超时 `G`）、存储损坏或校验失败/Fail-Closed（`Corruption`）、不支持的格式版本或特性/未知 Action（`Unsupported`）以及内部错误（`Internal`）。
- **确定性协议映射**：`brew-pgwire` 与 `brew-tap` 按 `ErrorKind` 确定性映射为标准 PostgreSQL `SQLSTATE` 与 BrewTap 错误码，不依赖自由文本解析。
- **状态机与重试语义**：
  - 区分 **Engine 接受前错误**（协议分帧、认证/权限前置拒绝，不将显式事务置为 `Failed`）与 **SQL 事务中止错误**（显式事务中触发 `InTransaction -> Failed`）。
  - 仅可明确按新快照安全重试的冲突类错误标记为可重试；`CommitOutcomeUnknown` 恒不可盲目发起新 attempt（在 Head Log 层须先经 `PreparedAttempt` 从 Head 裁决或由后台收敛），严禁伪报已回滚。

### 4.3 零拷贝借用契约（`RawBufferPin`）

`RawBufferPin` 是 `brew-vector` 零拷贝借用 `BufferManager` 缓存块的唯一跨层契约：

- 仅暴露只读字节切片访问（例如 `fn as_bytes(&self) -> &[u8]`）以及 `Drop` 自动解固定钩子。
- 约束为 `Send + Sync + 'static`，允许随 `Vector`/`Chunk` 在工作线程间安全移动或按引用计数共享。
- 不暴露任何 `BufferManager` 内部锁、LRU/S3-FIFO 状态、块句柄或内存池引用；缓存固定上限记账与解固定通知完全封装在 `brew-runtime` 实现侧。

### 4.4 其余共享基础契约

除上述三项核心契约外，`brew-common` 同时承载以下跨层基础定义，确保上层无重复定义：

- **`LogicalType` 与语义规则**：唯一权威逻辑类型定义以及统一的比较、哈希、隐式转换与 NULL 处理规则。
- **只读 `ReadView` / `Visibility` 契约**：由 `brew-cellar` 构造并传给 `brew-catalog`、存储读取与扫描路径，携带每张表确认的 `(TableId, CommitNumber)` 状态视图与 `seq` 可见性规则，支持批量可见性判定而不把内部实现泄露进通用执行接口。
- **统一 `FileFormat` / `FileSource` 元信息与托管策略**：描述文件格式种类、托管归属（Cellar 托管经共享缓存 vs 外部裸文件绕过共享缓存）以及文件级基础统计元数据结构。
- **配置基元**：目标 `location` URI、启动冻结配置、引擎运行配置与会话配置的基础类型及校验辅助。

## 5. 架构依赖护栏与自动化校验（CI 强制规则）

以下 8 条架构硬禁令须在 Workspace 建立之初即通过 `cargo metadata --format-version 1` 依赖图脚本与 `cargo-deny` 纳入 CI 强制门禁，任何违背均直接阻断合并：

| 编号 | 护栏规则 | 允许范围 | 严禁依赖 | 违背后果与 CI 处理 |
| --- | --- | --- | --- | --- |
| 1 | 严格无环（DAG）且禁止下层依赖上层 | 高层级依赖低层级，以及同层内严格按拓扑序依赖上游 Crate | 任意环依赖；任意低层级 Crate 依赖高层级 Crate | 破坏分层演化与增量编译边界；CI 依赖图校验直接失败 |
| 2 | `brew-vector` 与 `brew-runtime` 互不依赖 | 二者各自仅依赖 `brew-common`，通过 `RawBufferPin` 契约对接 | `brew-vector -> brew-runtime` 或 `brew-runtime -> brew-vector`（含传递依赖） | 协议层与客户端被迫拉入单机 Runtime；CI 依赖图校验直接失败 |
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
