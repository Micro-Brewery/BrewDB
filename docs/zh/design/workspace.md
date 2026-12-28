# BrewDB Cargo Workspace、Crate 拓扑与基础契约

中文 · [English](../../en/design/workspace.md)

> **范围更新（2026-12-28）**　暂停引入 `brew-vat`。首版原生表通过 Cellar 读写，事务由 MetaStore 原子发布。下文涉及 Vat 的依赖、协议和验收场景仅保留供评估，首版实现与验收以本说明为准。

本文是 BrewDB 单机重写项目的首份子系统详细设计文档，将[产品定位与设计目标（L0）](../arch/goal.md)与[总体架构（L1）](../arch/architecture.md)落实为可直接指导建库与编码的 Cargo Workspace 结构、Crate 划分、依赖分层规则、跨层基础契约与 CI 静态护栏。

## 1. 文档定位与详细设计索引

`docs/zh/arch/` 与 `docs/zh/design/` 承担不同层次的架构约束：

- **`docs/zh/arch/`** 记录产品定位与设计目标（L0）以及组件职责、执行路径、一致性和验收口径（L1），保持长期稳定，不绑定具体 Rust Crate 细节。
- **`docs/zh/design/`** 按子系统记录可直接指导编码的模块详细设计，覆盖 Crate 边界、核心 Trait 与数据结构、物理格式、算法与阈值以及模块级验收标准。

第一阶段计划维护以下 7 份子系统详细设计文档（除本文外，其余 6 篇将在后续设计阶段逐篇补充）：

| 序号 | 目标文件 | 状态 | 覆盖范围 |
| --- | --- | --- | --- |
| 1 | `workspace.md` | 已定稿（本文） | Cargo Workspace Crate 划分、依赖拓扑与基础契约 |
| 2 | [runtime.md](runtime.md) | 已定稿 | Runtime、内存管理、块缓存、FileSystem 与 I/O 引擎 |
| 3 | [vector-engine.md](vector-engine.md) | 已定稿 | `brew-vector` 内存模型、压缩态执行内核与函数分派 |
| 4 | [metastore-txn.md](metastore-txn.md) | 已定稿 | MetaStore 抽象框架与本地持久化实现、事务协议、OCC、Vat 热写协同与 Catalog |
| 5 | [cellar.md](cellar.md) | 已定稿 | Cellar Format V1、自研 Vortex 读写、Compaction/TTL/GC 与 `brew-vat` 热写层 Flush 协同 |
| 6 | `query-engine.md` | 待设计 | 优化器、统计与基数估计、重算子并行与 Spill、外部格式接入 |
| 7 | `server.md` | 待设计 | 服务层、BrewTap V1 / PG Wire、认证与 `system` 可观测性 |

## 2. Cargo Workspace 目录与完整 Crate 清单

BrewDB 重写 Workspace 由 **21 个库 Crate（`lib`）与 2 个二进制入口（`bin`）** 组成，严格按 **5 个单向依赖层级（Layer 0 → Layer 4）** 组织。高层级可依赖低层级及同层级中处于上游的 Crate，严禁任何低层级反向依赖高层级，也严禁环依赖。

### Layer 0 · 基础类型、内存数据面与执行骨架（零重生态依赖）

| 序号 | Crate | 类型 | 核心职责 | 直接内部依赖 |
| --- | --- | --- | --- | --- |
| 1 | `brew-common` | `lib` | 强类型稳定 ID（`DatabaseId`、`SchemaId`、`TableId`、`ColumnId`、`FileId`、`FileSeq`、`BlockId`、`TxnId`、`CommitVersion`、`QueryId`、`UserId`）、`LogicalType` 与逻辑比较/哈希/转换规则、统一错误体系 `BrewError`（含 SQLSTATE 与 BrewTap 错误码分类映射）、极简 `RawBufferPin` 抽象、只读 `ReadView`/`Visibility` 契约、统一 `FileFormat`/`FileSource` 元信息与托管策略基础类型、配置基元 | 无 |
| 2 | `brew-vector` | `lib` | 进程内列式内存格式：`Schema`、多形态压缩 `Vector`（`Flat`/`Constant`/`Sequence`/`Dictionary`/`Gathered`/`BitPacked`/`Rle`/`StringView`/`Fsst`/`List`/`Struct`）、`Chunk`、`Selection`、缓冲区所有权与 `RawBufferPin` 只读借用、规整与切片原语 | `brew-common` |
| 3 | `brew-runtime` | `lib` | 单机共享资源底座：`WorkerPool`（工作池与 Lease）、`MemoryManager`（分层预留/记账、独占缓冲区移交、跨查询回收与 Spill Hook）、`BufferManager`（可重读块缓存、按查询字节固定上限、安全淘汰、提供 `RawBufferPin` 实现）、`FileSystem`（路径/URI 后端选择与能力校验）、`IoManager`（块/私有写/Spill 调度与背压）、共享指标接口 | `brew-common` |
| 4 | `brew-pipeline` | `lib` | 独立 Morsel 驱动执行骨架：`Source`/`Operator`/`Sink` trait、`Pipeline`/`MetaPipeline`/`PipelineBuilder`/`PipelineSchedule`、`Event` 依赖推进、`PipelineTask`/`PipelineExecutor`（挂起/无丢唤醒、取消归还 Lease、末用方提前释放 Global State） | `brew-common`, `brew-vector`, `brew-runtime` |

### Layer 1 · 持久化、事务协议与列式文件底座（零 SQL / Catalog / Planner 依赖）

| 序号 | Crate | 类型 | 核心职责 | 直接内部依赖 |
| --- | --- | --- | --- | --- |
| 5 | `brew-metastore` | `lib` | 纯控制面抽象框架：定义 `MetaStore` 窄存储契约 Trait（前缀有序读、原子批量条件写、持久同步、安全检查点、独占锁抽象）、权威域/派生缓存域 Keyspace 编码规范、Fail-Closed 校验抽象与通用后端合规测试套件；**零具体持久化引擎依赖、零用户行数据** | `brew-common` |
| 6 | `brew-metastore-local` | `lib` | 首版单机内嵌原生 `MetaStore` 实现：自研纯 Rust 顺序 Commit WAL + 内存并发有序 BTree + CRC32C 原子切换 Checkpoint + 原生 Group Commit + 数据目录进程级独占锁 + 保留冷表基线的水位清理；未来分布式后端（如 Raft / FDB / PG / REST）平级作为独立 Crate 实现 `brew-metastore` | `brew-common`, `brew-runtime`, `brew-metastore` |
| 7 | `brew-txn` | `lib` | 通用库级事务协议 Trait（`DatabaseTransaction`、`DatabaseTransactionManager`、`CommitParticipant`）、跨库 `TransactionCoordinator`（按需登记参与库，强制多库只读 / 单持久写库边界）与会话 `TransactionContext`（`Idle`/`InTransaction`/`Failed` 状态机） | `brew-common`, `brew-runtime` |
| 8 | `brew-vortex` | `lib` | 自研 Vortex 编解码与 Reader/Writer、列裁剪与延迟取列、谓词与 Runtime Filter 下推、文件/Part 级基础统计（行数、Null、Min/Max、列宽、可合并 NDV Sketch）生成、物理编码到 `brew-vector` 核心压缩形态映射；实现统一 `FileFormat` 契约，零第三方重依赖 | `brew-common`, `brew-vector`, `brew-runtime` |

### Layer 2 · 原生多表事务型存储、实时热写层与目录层

| 序号 | Crate | 类型 | 核心职责 | 直接内部依赖 |
| --- | --- | --- | --- | --- |
| 9 | `brew-cellar` | `lib` | 100% 纯粹 Cellar Format V1 Open Format + 原生单库多表 ACID 事务核心：原生库内多表 `TransactionManager`（SI/OCC 多表快照、逻辑行级与唯一键 Fail-Fast 冲突校验与最终校验、以 `MetaStore` 作为唯一权威提交记录的原子多表提交、安全 GC 水位、Fail-Closed 恢复，以及供 `brew-vat` 与 `brew-catalog` 加入同一原子提交判定的 `CommitParticipant` 挂钩）；表元数据与 Format Version/Reader-Writer Feature Flags、Data Manifest（AMT）、Delete Vector、主键 LSM-SST、`TableStorage`、声明式分区/Sort Order/显式时间列 TTL、Metadata-only Schema Evolution、Data Compaction（复用 `brew-pipeline`）、Index/Metadata Compaction 与安全 GC；**零 MemTable、零私有数据 WAL、零 SQL / Catalog 依赖、零具体 MetaStore 后端依赖，可独立运行** | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-txn`, `brew-vortex` |
| 10 | `brew-vat` | `lib` | BrewDB 实时热写层（发酵槽）：管理按库隔离的顺序 Hot Log + 内存可见 MemTable（原地吸收高频小事务与热键 Upsert）、通过 `CommitParticipant` 将 `hot_log_lsn` 指针并入同一库级 `MetaStore` 原子提交、向上提供 `MemTable ∪ Cellar TableSnapshot` 联合读写视图、后台定量/定时批量 Flush 为标准大 `.vortex` 文件下沉至 `brew-cellar` 后截断旧 Hot Log；大批量写入直接透传 `brew-cellar` | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-txn`, `brew-cellar` |
| 11 | `brew-catalog` | `lib` | SQL 命名空间与目录层：`CatalogSet`（按 DuckDB 命名空间分组）、不可变带版本 `TableDefinition`、对象稳定标识与依赖跟踪、三级命名空间与会话搜索路径解析、内置函数目录签名项；通过 `CommitParticipant` 将 SQL DDL 与目录元数据变更并入 `brew-cellar` 在 `MetaStore` 中的同一原生原子提交判定，并构造 `brew-cellar` 的 `TableSnapshot`；仅依赖抽象框架 `brew-metastore` | `brew-common`, `brew-metastore`, `brew-txn`, `brew-cellar` |

### Layer 3 · 表达式、函数、解析、优化、执行与文件格式互操作

| 序号 | Crate | 类型 | 核心职责 | 直接内部依赖 |
| --- | --- | --- | --- | --- |
| 12 | `brew-expr` | `lib` | 逻辑/物理共用表达式 IR（区分逻辑列绑定与物理列位并分阶段校验）、向量化表达式求值器与压缩态融合内核、`fallback` 慢路径观测计数器 | `brew-common`, `brew-vector` |
| 13 | `brew-functions` | `lib` | 全部内置标量、聚合、专用窗口（`rank`/`lag` 等）与表函数的定义、语义属性声明及向量化内核实现；Engine 启动时统一注册进系统 Catalog | `brew-common`, `brew-vector`, `brew-expr`, `brew-catalog` |
| 14 | `brew-parser` | `lib` | 独立 SQL 词法/语法解析与 AST（隔离解析器编译开销，保持优化器快速迭代） | `brew-common` |
| 15 | `brew-planner` | `lib` | Binder、逻辑/物理计划 IR、阶段化逻辑优化器（规范化、通用关联子查询去相关/`DelimJoin`、等价类、列与谓词裁剪、基数估计、Join Ordering、受控 CTE 物化）、Physical Planner（访问路径、Runtime Filter 与动态 TopN 规划、输入布局重映射） | `brew-common`, `brew-parser`, `brew-expr`, `brew-catalog`, `brew-cellar`, `brew-txn` |
| 16 | `brew-exec` | `lib` | 基于 `brew-pipeline` 的全量 SQL 向量化物理算子：`PhysicalTableScan`（通过 `brew-vat` 统一读写实时热层 + Cellar 冷层）、Filter、Projection、Runtime Filter 构造与消费、分区并行与同构 Spill 重算子（Hash Join、Hash Aggregation/`DISTINCT`、Sort、TopN、Window、Materialized CTE）、SQL DML 与外部批次流统一写算子 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-cellar`, `brew-vat`, `brew-txn`, `brew-catalog`, `brew-expr`, `brew-functions`, `brew-planner` |
| 17 | `brew-formats` | `lib` | 基于统一 `FileFormat` 契约聚合 Parquet / CSV 实现、外部裸 Vortex 文件扫描封装（复用 `brew-vortex`）、外部文件表函数（`read_parquet`、`read_csv`、`read_vortex`）、`COPY TO` 文件写 Sink，以及独立标明为内存列式交换边界（非 File Source）的 `arrow` 双向转换模块 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-vortex`, `brew-catalog`, `brew-functions` |

### Layer 4 · 单机引擎装配、协议、客户端与二进制入口

| 序号 | Crate | 类型 | 核心职责 | 直接内部依赖 |
| --- | --- | --- | --- | --- |
| 18 | `brew-engine` | `lib` | 单机 `Engine` 生命周期、具体 `MetaStore` 后端（`brew-metastore-local`）装配与注入、`DatabaseManager`（多挂载库按需开库/复用与只读 `system` 库）、`Session` 与预备语句依赖失效校验、`system` 虚拟表与异步诊断日志写入、User（SCRAM-SHA-256）/ API Token 认证与可插拔授权钩子 | 装配 Layer 0–3 全部内核 crate（`brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-metastore-local`, `brew-txn`, `brew-vortex`, `brew-cellar`, `brew-vat`, `brew-catalog`, `brew-expr`, `brew-functions`, `brew-parser`, `brew-planner`, `brew-exec`, `brew-formats`） |
| 19 | `brew-tap` | `lib` | BrewTap V1 帧与列式流编解码 + Rust 客户端连接 SDK；默认仅编译协议编解码，`client` Cargo feature 开启客户端连接能力（`brew-server` 仅启默认编解码，`brewtap` CLI 与外部 Rust 采集器开启 `client`） | `brew-common`, `brew-vector` |
| 20 | `brew-pgwire` | `lib` | PG Wire 协议编解码与 Simple/Extended/CancelRequest 状态机（仅服务端使用） | `brew-common`, `brew-vector` |
| 21 | `brew-server` | `lib` | 独立网络监听（BrewTap / PG Wire / 只读 Ops HTTP）、Direct TLS 与 PG `SSLRequest`、握手/连接/单帧防护与背压、请求总超时与优雅停机排空 | `brew-common`, `brew-engine`, `brew-tap`（默认编解码）, `brew-pgwire` |
| 22 | `brewdb` | `bin` | 单机数据库服务主可执行文件（CLI 参数、配置加载、日志初始化、信号处理与启动 `brew-server`） | `brew-server` |
| 23 | `brewtap` | `bin` | BrewTap 原生命令行客户端（交互式 SQL REPL、单条/脚本执行、Ctrl-C 发 BrewTap `Cancel`、批量流式导入、Profile 展示） | `brew-common`, `brew-vector`, `brew-tap`（开启 `client` feature） |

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
  [brew-engine] (唯一装配具体后端 brew-metastore-local 及 Layer 0–3) |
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
Layer 2 · 原生事务型存储、热写层与目录   |                   |      |
   +--> [brew-vat] -----+                |                   |      |
        (实时热写层)    v                |                   |      |
  [brew-catalog] -> [brew-cellar] (纯 Open Format + 多表 ACID，零 Vat/SQL/后端依赖)
     |     |          /  |   |  \        |                   |      |
=====|=====|=========/===|===|===\=======|===================|======|=========
Layer 1 · 抽象框架、后端、事务协议与文件底座                 v      |
     |     +---+    /    |   |    |    [brew-metastore-local] (首版单机实现)
     v         v   v     v   v    |       /        |                |
[brew-metastore] [brew-txn] [brew-vortex]          |                |
  (纯抽象，仅依赖    |          | |   |            |                |
   brew-common)      |          | |   +------------+----------------+----+
=====|===============|==========|=|================|================|====|====
Layer 0 · 基础数据面与执行骨架  | |                |                |    |
     |               |          | |     [brew-pipeline] <-----------+----+
     |               |          | |       /          \              |
     |               v          v |      v            v             v
     |       +-> [brew-runtime] <-+-----+      X   [brew-vector] <--+
     |       |          \                     ^          /
     v       |           v               (互不依赖)     v
     +-------+--> [brew-common] (强类型 ID / LogicalType / BrewError / RawBufferPin / ReadView / FileFormat)
```

### 3.2 关键解耦决策

1. **`brew-vector` 与 `brew-runtime` 互不依赖。**
   `brew-vector` 负责内存列式表示与压缩态数据结构，需要在扫描零拷贝路径上只读借用 `BufferManager` 固定的缓存块；但 `brew-vector` 不应感知工作池、I/O 调度或缓存淘汰策略。二者通过在 `brew-common` 中定义极简的 `RawBufferPin` 抽象彻底解耦：`brew-runtime` 的 `BufferManager` 提供 `RawBufferPin` 实现，`brew-vector` 仅持有该抽象以保障借用期固定与自动释放。由此，`brew-tap`、`brew-pgwire`、`brew-expr` 和 `brewtap` 均可依赖 `brew-vector` 而零引入 `brew-runtime`。
2. **`brew-pipeline` 独立于 SQL 与存储。**
   L1 架构要求查询、写入和后台 Data Compaction 共用 Morsel 驱动的 Pipeline 执行骨架，但 Data Compaction 属于 `brew-cellar` 的物理维护，不应经过 SQL 规划或反向依赖 `brew-exec`。将 `Source`/`Operator`/`Sink`、`PipelineSchedule`、`Event` 与 `PipelineExecutor` 下沉到 Layer 0 的 `brew-pipeline` 后，`brew-cellar`、`brew-vat` 与 `brew-exec` 分别面向 `brew-pipeline` 编程，彻底消除 `brew-cellar ↔ brew-exec` 循环依赖，同时使任务挂起、无丢唤醒、取消归还 Lease 与末用方状态回收可在无 SQL/存储依赖的单元测试中做确定性竞态验证。
3. **`brew-metastore` 纯抽象框架与具体持久化后端（`brew-metastore-local`）彻底解耦。**
   `brew-metastore` 仅依赖 `brew-common`，专注定义 `MetaStore` 窄存储契约 Trait、权威域/派生缓存域 Keyspace 编码规范、Fail-Closed 校验抽象与通用后端合规测试套件，零具体持久化引擎依赖、零用户行数据。首版单机内嵌原生实现独立拆为 Layer 1 的 `brew-metastore-local`（纯 Rust 顺序 Commit WAL + 内存并发有序 BTree + CRC32C 原子 Checkpoint + 原生 Group Commit + 进程级目录独占锁），仅由 Layer 4 的 `brew-engine`（及集成测试）装配注入；`brew-cellar`、`brew-vat`、`brew-catalog` 等内核层全部只面向 `brew-metastore` 抽象编程，使未来分布式后端（Raft / FDB / PG / REST）平级实现 `brew-metastore` 即可无缝接入而零改动内核层。
4. **`brew-cellar` 保持 100% 纯 Open Format + 原生多表 ACID 事务核心，零 SQL / Catalog / Vat / 具体后端依赖。**
   Cellar 的定位是既可作为 BrewDB 原生存储底座、又可脱离 BrewDB 查询引擎、实时热写层与 SQL Catalog 独立运行的原生多表事务型开放湖表引擎。为此将通用事务协议 Trait 与跨库 `TransactionCoordinator`（维持跨库多读 / 单持久写库边界）下沉至 Layer 1 的 `brew-txn`，由 Layer 2 的 `brew-cellar` 依赖抽象框架 `brew-metastore` 与 `brew-txn` 原生实现库内多表 SI/OCC `TransactionManager`——以 `MetaStore` 作为唯一权威提交记录，完成多表快照、逻辑行级与唯一键 Fail-Fast 冲突校验、原子多表提交、安全 GC 水位与 Fail-Closed 崩溃恢复，并暴露 `CommitParticipant` 挂钩供上层 `brew-vat` 与 `brew-catalog` 并入同一原子提交判定。`brew-cellar` 内部零 MemTable、零私有数据 WAL，严禁依赖 `brew-vat`、`brew-metastore-local`、`brew-catalog`、`brew-parser`、`brew-planner`、`brew-expr`、`brew-functions`、`brew-exec` 或 `brew-formats`，完整守住开放湖表格式的独立边界。
5. **`brew-vat` 实时热写层与 `brew-cellar` 纯 Open Format 分离。**
   高频小事务写入与热键按主键更正若直接写出不可变 `.vortex` 文件会造成严重小文件风暴与写放大；而若将 MemTable 与 Hot Log 塞入 `brew-cellar` 又会污染开放表格式的纯粹性。因此将实时热写层独立为 Layer 2 的 `brew-vat`（发酵槽）：按库管理顺序 Hot Log + 内存可见 MemTable，原地吸收高频小事务与热键 Upsert，通过 `CommitParticipant` 将 `hot_log_lsn` 指针并入 `MetaStore` 同一库级原子提交（以 `MetaStore` 为唯一权威提交裁决者，杜绝双日志脑裂），向上提供 `MemTable ∪ Cellar TableSnapshot` 联合读写视图，后台按阈值批量 Flush 为标准大 `.vortex` 文件下沉至 `brew-cellar` 后再截断旧 Hot Log；大批量写入直接绕过 `brew-vat` 透传 `brew-cellar`。`brew-vat` 单向依赖 `brew-cellar`，`brew-cellar` 严禁反向依赖 `brew-vat`。
6. **统一 `FileFormat` 抽象 + 物理拆分 `brew-vortex` 与 `brew-formats`。**
   - **语义统一**：在 `brew-common` 的 `FileFormat` / `FileSource` 抽象下，Vortex、Parquet、CSV 同等作为 File Source 接入读写路径。文件读取是否经过共享 `BufferManager` 块缓存取决于**托管归属**（Cellar 托管文件经共享块缓存，外部裸文件一律绕过），而非按文件格式划分。
   - **Arrow 边界明确**：Apache Arrow 仅作为 `brew-formats` 内的内存列式交换边界模块，而非 File Source，也不反向约束 `brew-vector` 的压缩内存形态。
   - **物理拆分避坑**：Cargo Workspace 在同一构建图中会执行 feature unification。将零重依赖的自研 `brew-vortex` 独立留在 Layer 1、将依赖 `arrow`/`parquet`/`csv` 生态的 `brew-formats` 放在 Layer 3，可以彻底避免 `brew-cellar`、`brew-vortex` 或 Layer 0 crate 因 feature 合并而沾染重型第三方格式依赖。
7. **`brew-tap` / `brew-pgwire` / `brewtap` 协议与客户端隔离。**
   `brew-tap` 与 `brew-pgwire` 均仅依赖 `brew-common` 和 `brew-vector`，相互独立，且服务端通过 `brew-server` 桥接 `brew-engine`。客户端二进制 `brewtap` 与外部 Rust 采集器只需依赖 `brew-tap`（开启 `client` feature），完全零依赖 `brew-engine`、`brew-server` 和 `brew-pgwire`；与此同时，`brew-server` 仅使用 `brew-tap` 的默认编解码能力，避免把客户端连接池、终端交互或重连依赖拉入数据库服务端。

## 4. `brew-common` 跨层基础契约约定

`brew-common` 位于 Layer 0 最底层，所有上层 crate 通过它共享稳定语义而不互相耦合。编码落地必须遵守以下核心契约形态：

### 4.1 强类型稳定 ID

所有跨模块、跨快照或持久化传递的标识必须定义为强类型封装（单字段 ID 为零开销 `#[repr(transparent)]` Newtype，复合 ID 为专用结构体），严禁跨接口传递裸整数（`u32`/`u64`/`u128`）混用。稳定标识不携带进程内内存地址，为单机高效运行及后续分布式执行、独立 Cellar 湖表跨集群迁移保留清晰边界。

BrewDB 采用**面向单机高效与分布式演进的混合分层 ID 体系**，遵循以下核心设计原则：

- **禁止对跨节点/并发创建的实体依赖全局自增 ID**：数据库、Schema、表、账号、查询、事务及不可变物理文件对象统一使用 128-bit `UUIDv7`（高位时间戳有序 + 低位随机，兼具局部时间有序性与极低碰撞概率），彻底消除分布式多节点并发写对象存储、并发开事务以及独立 Cellar 湖表跨集群挂载/迁移时的中心发号器瓶颈。
- **外部身份 `UUIDv7` + 数据面热路径提交态紧凑序号 `FileSeq`**：物理文件落盘或写入对象存储时凭 `FileId`（UUIDv7）实现零协调全局唯一命名；文件随事务原子提交进入表 Data Manifest 时，由该表权威元数据在表级原子提交点零额外协调地分配表内紧凑序号 `FileSeq`（`u64`）并维护 `FileSeq ↔ FileId` 映射，兼顾去中心化零协调与主键索引、Delete Vector 及缓存/元数据热路径的空间效率。
- **提交顺序与事务身份彻底解耦**：`TxnId`（UUIDv7）仅标识事务本身，严禁通过比较 `TxnId` 大小判定 MVCC 可见性；逻辑提交顺序与快照可见性完全由库级提交协议在原子提交点赋予的严格单调 `CommitVersion` 决定。

| ID 类型 | 底层表示 | 作用域与分布式不变式 |
| --- | --- | --- |
| `DatabaseId` | `u128`（UUIDv7） | 全局唯一稳定库标识，零中心协调，支持跨集群挂载与迁移；删库重建生成新 UUIDv7，不复用 |
| `SchemaId` | `u128`（UUIDv7） | 全局唯一稳定 Schema 标识，零中心协调 |
| `TableId` | `u128`（UUIDv7） | 全局唯一稳定表/视图标识，支持独立 Cellar 湖表跨库/跨集群挂载与迁移；删除后同名重建生成新 UUIDv7 |
| `UserId` | `u128`（UUIDv7） | 全局唯一稳定账号标识，关联 SCRAM-SHA-256 凭据、API Token 与授权判断 |
| `QueryId` | `u128`（UUIDv7） | 贯穿 Server、Session、Runtime、`system` 实时视图与诊断历史的全局查询标识（128-bit，兼容 OpenTelemetry TraceID） |
| `TxnId` | `u128`（UUIDv7） | 任意节点零协调生成的全局唯一事务身份；**仅标识事务本身，与提交顺序彻底解耦，严禁比较 `TxnId` 大小判定 MVCC 可见性** |
| `FileId` | `u128`（UUIDv7） | 不可变物理文件对象身份（`.vortex`、SST 与共享 DV 对象的持久化命名）；任意写节点或外部引擎可零协调并发落盘或写入对象存储，绝不撞文件名 |
| `FileSeq` | `u64` | 文件随事务原子提交进入表 Data Manifest 时，由该表权威元数据单调分配的**表内紧凑文件序号**（提交本就是表级原子操作，零额外协调；采用 `u64` 避免高频摄取下 32-bit 回绕）。供主键 LSM 定位值 `(FileSeq, RowIdx)`、Delete Vector 与元数据热路径使用（磁盘索引编码可进一步压缩），并在 Data Manifest 中维护 `FileSeq ↔ FileId` 映射 |
| `ColumnId` | `u32` | 表内稳定列标识（对齐 Iceberg Field ID 范式），仅在表元数据原子演进 Schema 时由 `next_column_id` 递增分配；改名与调序保留原 ID，删除后同名重建分配新 ID |
| `CommitVersion` | `u64` | **逻辑提交版本号（非实体 ID）**，由库级提交协议（单机为 `MetaStore`，未来分布式为提交协调/共识层）在原子提交点赋予严格单调序号，作为 `ReadView` 快照与 MVCC 可见性判定的唯一基准 |
| `BlockId` | `(DatabaseId, FileId, u64, u32)` 或等价复合结构 | 联合库标识、文件标识（UUIDv7）、物理版本代号（`FileVersion`）与文件内块序号构成缓存块全局唯一身份；不可变原生文件凭 `FileId` 已天然全局唯一，`FileVersion` 额外兜底路径复用场景 |

### 4.2 统一错误分类（`BrewError` / `ErrorKind`）

`BrewError` 由稳定的语义枚举 `ErrorKind`、诊断消息与结构化元信息构成，供引擎状态机、协议层与差分测试共用：

- **语义分类（`ErrorKind`）**：按稳定故障语义归类，至少覆盖语法错误（`Syntax`）、绑定错误（`Binding`，含名称歧义与对象不存在）、类型与转换错误（`Type`）、约束冲突（`ConstraintViolation`）、写冲突/需按新快照重试（`WriteConflict`、含表定义版本冲突）、提交结果未知（`CommitOutcomeUnknown`）、资源/内存或 I/O 预算超限（`ResourceExhausted`）、认证与权限拒绝（`Authentication` / `PermissionDenied`）、取消与超时（`Cancelled` / `Timeout`）、存储损坏或校验失败/Fail-Closed（`Corruption`）、不支持的能力或格式版本（`Unsupported`）以及内部错误（`Internal`）。
- **确定性协议映射**：`brew-pgwire` 与 `brew-tap` 按 `ErrorKind` 确定性映射为标准 PostgreSQL `SQLSTATE` 与 BrewTap 错误码，不依赖自由文本解析。
- **状态机与重试语义**：
  - 区分 **Engine 接受前错误**（协议分帧、认证/权限前置拒绝，不将显式事务置为 `Failed`）与 **SQL 事务中止错误**（显式事务中触发 `InTransaction -> Failed`）。
  - 仅可明确按新快照安全重试的冲突类错误标记为可重试；`CommitOutcomeUnknown` 恒不可自动重试，严禁伪报已回滚或盲目重放。

### 4.3 零拷贝借用契约（`RawBufferPin`）

`RawBufferPin` 是 `brew-vector` 零拷贝借用 `BufferManager` 缓存块的唯一跨层契约：

- 仅暴露只读字节切片访问（例如 `fn as_bytes(&self) -> &[u8]`）以及 `Drop` 自动解固定钩子。
- 约束为 `Send + Sync + 'static`，允许随 `Vector`/`Chunk` 在工作线程间安全移动或按引用计数共享。
- 不暴露任何 `BufferManager` 内部锁、LRU/淘汰状态、块句柄或内存池引用；缓存固定上限记账与解固定通知完全封装在 `brew-runtime` 实现侧。

### 4.4 其余共享基础契约

除上述三项核心契约外，`brew-common` 同时承载以下跨层基础定义，确保上层无重复定义：

- **`LogicalType` 与语义规则**：唯一权威逻辑类型定义以及统一的比较、哈希、隐式转换与 NULL 处理规则。
- **只读 `ReadView` / `Visibility` 契约**：由库级事务协议（如 `brew-cellar` 原生多表 `TransactionManager` 及 `brew-txn` 协议接口）构造并传给 `brew-catalog`、存储读取与扫描路径，支持批量可见性判定而不把事务管理器实现泄露进通用执行接口。
- **统一 `FileFormat` / `FileSource` 元信息与托管策略**：描述文件格式种类、托管归属（Cellar 托管经共享缓存 vs 外部裸文件绕过共享缓存）以及文件级基础统计元数据结构。
- **配置基元**：启动冻结配置、引擎运行配置与会话配置的基础类型及校验辅助。

## 5. 架构依赖护栏与自动化校验（CI 强制规则）

以下 8 条架构硬禁令须在 Workspace 建立之初即通过 `cargo metadata --format-version 1` 依赖图脚本与 `cargo-deny` 纳入 CI 强制门禁，任何违背均直接阻断合并：

| 编号 | 护栏规则 | 允许范围 | 严禁依赖 | 违背后果与 CI 处理 |
| --- | --- | --- | --- | --- |
| 1 | 严格无环（DAG）且禁止下层依赖上层 | 高层级依赖低层级，以及同层内严格按拓扑序依赖上游 Crate | 任意环依赖；任意低层级 Crate 依赖高层级 Crate | 破坏分层演化与增量编译边界；CI 依赖图校验直接失败 |
| 2 | `brew-vector` 与 `brew-runtime` 互不依赖 | 二者各自仅依赖 `brew-common`，通过 `RawBufferPin` 契约对接 | `brew-vector -> brew-runtime` 或 `brew-runtime -> brew-vector`（含传递依赖） | 协议层与客户端被迫拉入单机 Runtime；CI 依赖图校验直接失败 |
| 3 | `brew-cellar` 隔离 SQL 引擎、目录与外部格式层 | `brew-cellar` 依赖 Layer 0 与 Layer 1 抽象（`brew-metastore`、`brew-txn`、`brew-vortex`，用于承载原生库内多表 ACID 事务） | `brew-cellar` 依赖 `brew-catalog`、`brew-parser`、`brew-planner`、`brew-expr`、`brew-functions`、`brew-exec`、`brew-formats` | 破坏 Cellar 脱离 SQL 引擎与 SQL Catalog 独立运行的边界；CI 依赖图校验直接失败 |
| 4 | `brew-vortex` 与 Layer 0 全部 Crate 零重生态与零网络依赖 | 仅使用标准库及轻量无侵入基础设施 crate | `brew-common`、`brew-vector`、`brew-runtime`、`brew-pipeline`、`brew-vortex` 依赖 `arrow`、`parquet` 或任何网络/协议库 | 污染最底层编译与运行面并引发 feature 扩散；CI 依赖图与 `cargo-deny` 直接失败 |
| 5 | `brew-tap` 与 `brewtap` 隔离服务端与内核 | 仅依赖 `brew-common`、`brew-vector`（及 `brewtap` 依赖 `brew-tap`） | `brew-tap` 或 `brewtap` 依赖 `brew-engine`、`brew-server`、`brew-pgwire` | 客户端二进制膨胀并泄露服务端内部依赖；CI 依赖图校验直接失败 |
| 6 | `brew-server` 使用 `brew-tap` 默认不开启 `client` feature | `brew-server` 仅启用 `brew-tap` 的协议编解码默认 feature | `brew-server` 的依赖树中启用 `brew-tap/client` | 将客户端连接 SDK 依赖引入数据库服务端；CI `cargo metadata` / `cargo tree` feature 断言失败 |
| 7 | 第三方重格式生态仅限 `brew-formats` | `arrow`、`parquet`、`csv` 作为正式依赖仅允许出现在 `brew-formats`（测试辅助仅允许出现在 `dev-dependencies`） | 其他任意库或二进制的正常依赖树引入 `arrow`、`parquet`、`csv` | 导致外部互操作依赖侵入内核或存储格式；CI 依赖图与 `cargo-deny` 直接失败 |
| 8 | 具体 MetaStore 后端仅限装配层，且 `brew-cellar` 严禁依赖 `brew-vat` | 仅 `brew-engine`（及集成测试 / `dev-dependencies`）允许依赖具体后端 `brew-metastore-local`；`brew-vat` 单向依赖 `brew-cellar` | `brew-cellar`、`brew-vat`、`brew-catalog`、`brew-txn`、`brew-planner`、`brew-exec` 等内核层依赖 `brew-metastore-local`（或任意具体 MetaStore 后端）；`brew-cellar` 依赖 `brew-vat` | 破坏控制面抽象可插拔性与 Cellar 纯 Open Format 边界；CI 依赖图校验直接失败 |

## 6. 落地目录布局与验收清单

### 6.1 推荐的 Cargo Workspace 物理目录布局

推荐将 **21 个库 Crate 统一放置在 `crates/` 下**，将 **2 个二进制入口放置在 `bins/` 下**，使库边界与可执行产物入口一目了然；根 `Cargo.toml` 统一声明 Workspace 成员、共享版本与依赖版本，辅以 `deny.toml` 和 `xtask/` 承载自动化依赖校验。

```text
.
├── Cargo.toml                  # Workspace 根清单（members = ["crates/*", "bins/*", "xtask"]）
├── deny.toml                   # cargo-deny 依赖与禁令配置
├── crates/
│   ├── brew-common/            # Layer 0
│   ├── brew-vector/            # Layer 0
│   ├── brew-runtime/           # Layer 0
│   ├── brew-pipeline/          # Layer 0
│   ├── brew-metastore/         # Layer 1（纯抽象控制面框架，仅依赖 brew-common）
│   ├── brew-metastore-local/   # Layer 1（首版单机内嵌实现，仅 brew-engine 装配）
│   ├── brew-txn/               # Layer 1
│   ├── brew-vortex/            # Layer 1
│   ├── brew-cellar/            # Layer 2（纯 Open Format + 多表 ACID，零 Vat/SQL/后端依赖）
│   ├── brew-vat/               # Layer 2（实时热写层：Hot Log + MemTable + 后台 Flush）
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
└── xtask/                      # 依赖拓扑校验、CI 与基准封装脚本（非运行产物）
```

> 说明：若工程工具链要求全仓成员位于单一目录下，也可将 `brewdb` 与 `brewtap` 放入 `crates/` 并在各自的 `Cargo.toml` 中仅声明 `[[bin]]`；但优先采用 `crates/`（纯库）与 `bins/`（二进制入口）分离布局，以强化产物边界清晰度。

### 6.2 Workspace 建库静态校验验收清单

在初始化 Cargo Workspace 骨架并引入 CI 门禁时，必须逐项通过以下可执行静态验收：

1. **完整依赖图与层级护栏校验**：运行基于 `cargo metadata --format-version 1` 的依赖校验命令，断言全部 23 个成员（21 库 + 2 二进制）均归属既定层级、全图严格无环，且第 5 节全部 8 条硬禁令零违例。
2. **Cellar 独立性与零热层/重格式/具体后端校验**：执行 `cargo check -p brew-cellar` 编过，并通过 `cargo tree -p brew-cellar --edges normal` 验证依赖树仅包含 Layer 0 与 Layer 1 抽象（`brew-metastore`、`brew-txn`、`brew-vortex`），不包含 `brew-metastore-local`、`brew-vat`、`arrow`、`parquet`、`csv`，也不包含 `brew-catalog`、`brew-parser`、`brew-planner`、`brew-expr`、`brew-functions`、`brew-exec`、`brew-formats` 或 Layer 4 crate。
3. **客户端零服务端与引擎依赖校验**：执行 `cargo check -p brewtap` 编过，并通过 `cargo tree -p brewtap --edges normal` 验证依赖树中不包含 `brew-engine`、`brew-server`、`brew-pgwire` 及 `brew-runtime`。
4. **协议 Feature 隔离校验**：通过 `cargo tree -p brew-server --edges normal,features` 验证 `brew-tap` 未启用 `client` feature；通过 `cargo tree -p brewtap --edges normal,features` 验证 `brew-tap` 正常启用 `client` feature。
5. **Layer 0 双向解耦校验**：分别通过 `cargo tree -p brew-vector --edges normal` 与 `cargo tree -p brew-runtime --edges normal` 验证二者互不依赖，且所有 Layer 0 crate 与 `brew-vortex` 均未引入 `arrow`、`parquet` 或网络协议库。
6. **MetaStore 框架纯净度与后端装配隔离校验**：通过 `cargo tree -p brew-metastore --edges normal` 验证其内部依赖仅包含 `brew-common`；通过 `cargo tree --edges normal -i brew-metastore-local` 验证正常依赖树中仅 `brew-engine`（及其上层服务入口）依赖 `brew-metastore-local`，`brew-cellar`、`brew-vat`、`brew-catalog` 等内核层零依赖具体后端。
