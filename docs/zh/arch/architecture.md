# BrewDB 总体架构（L1）

中文 · [English](../../en/arch/architecture.md)

> **架构基线**　BrewDB Cellar 全面采用统一的对象存储原生（Object-Native）Metastore 协议（对齐 Cayenne 设计）：单一协议覆盖对象存储（S3/GCS/Azure）、耐久本地目录（`file://`）与内存（`mem://`），零外部元数据数据库，彻底移除双轨 Catalog 与独立热写层。热写与小写入由 Cellar 原生 Mem-tier（Seal/Checkpoint 原子协同，不变量 I16）与 Head Log 内联小记录承载；主键索引维持自研 4 KiB 对齐的全表主键 LSM-SST（`primary_key_lsm_v1`），其元数据托管于 Head Log 与增量 Checkpoint。单表事务对应单条原子 Head Record；跨表事务通过 2PC 保证**写侧原子提交（全有或全无）**，**不提供跨表原子快照隔离**。

BrewDB 的目标是构建面向通用 OLAP 和 AI Agent 可观测性的实时列式分析数据库。第一阶段聚焦单机，以独立数据库服务运行。

本文将[产品定位与设计目标（L0）](goal.md)落实为组件职责、执行路径和验收条件。下文描述目标设计，尚未实现或验证。Cargo Workspace 划分、Crate 依赖分层与基础契约见[Cargo Workspace、Crate 拓扑与基础契约](../design/workspace.md)，各子系统接口、物理格式、阈值与算法见 `docs/zh/design/` 下的子系统详细设计，第一阶段 M0–M5 分阶段实施计划见[工程实施路线图](../roadmap.md)。

## 1. 部署、会话与挂载库

**BrewTap**（小写 `brewtap`）是 BrewDB 的原生客户端协议，用于返回列式查询结果和接收批量写入。服务同时保留 PG Wire 入口。

每个服务进程创建一个 Engine，通过 DatabaseManager 管理多个挂载库（AttachedDatabase）。每条客户端连接建立独立会话，维护自己的事务上下文。所有会话和挂载库共享 Engine 的一个 Runtime。

下图展开一个原生挂载库。细箭头表示请求和控制，粗箭头表示数据批次。

```text
Clients (SQL with optional external batch stream for writes)
  | BrewTap or PG Wire
  v
Engine (one per service process)
  Sessions (one per connection)
    |
    +--> DatabaseManager <---------> Cellar Name Registry (catalog/ Head Log)
    |         |                        ^
    |         +-- manage ----------> system (read-only for users)
    |         +-- open or reuse ---> AttachedDatabase (native)
    |                                  |
    +--> Transaction Coordinator ----> | Cellar (Object-Native Metastore: per-table Head Log,
    |      (protocol & cross-db)       |         Checkpoint Packs, Mem-tier, 2PC, 3-Part GC)
    |                                  |   ^   ^
    +--> Query Engine ---------------> | Catalog (SQL objects & CommitParticipant)
         |         |                   |   |   |
         |         | <== read/write => | Cellar TableStorage (.vortex / DV / PK LSM-SST)
         |                             | brew-metastore (CAS / put_immutable / Lease JSON)
         v                                 v
  Runtime (shared by all sessions, attached databases, and background maintenance)
    Worker Pool, Memory Manager, Buffer Manager, I/O Manager, Profiler
```

DatabaseManager 从 `cellar/v1/catalog/` Name Registry（同构 Head Log）查询库名、稳定标识和相对路径，按需打开或复用挂载库。启动时无需打开所有库，也无需部署独立的元数据数据库或协调服务。每张表拥有独立的 Head Log 与数据目录，跨表事务通过 `transactions/<id>/{intent,decision}` 协调。首版仍维持跨挂载库只读与单持久写库约束。

**三级名称 `database.schema.table`**。以 `sales.public.orders` 为例，DatabaseManager 打开或复用 `sales`，事务协调器与 Cellar 固定对应表已确认的 `(table, commit)` 视图，SQL Catalog 在该视图中解析 `public.orders`。执行算子直接向表存储读写批次。

| 组件 | 职责 |
| --- | --- |
| Object-Native MetaStore（`brew-metastore`） | 载荷透明的对象存储原生协议底座：提供仅依赖 `put_immutable` 与 `If-Match` CAS 的 Store Contract（C1–C9）、打开期 `probe_conditional_writes`、通用 Head Log（`Writer`/`Reader`/`Collector`、Copy Rule、不确定写 `PreparedAttempt`、增量 Checkpoint Pack 容器）与 JSON Lease Fencing，单一协议统一覆盖 S3/GCS/Azure、耐久本地目录（`file://`）与 `mem://`；零外部元数据数据库。 |
| DatabaseManager | 管理保留的 `system` 库及各挂载库，负责挂载、卸载、按需开库和句柄复用，解析库名并保证在用引用有效。 |
| Transaction Coordinator | 定义通用库级事务协议（`DatabaseTransaction`、`DatabaseTransactionManager`、`CommitParticipant`）与会话 `TransactionContext`，按需登记参与库，强制跨库多读与单持久写库约束，协调提交和回滚。 |
| Query Engine | 生成并执行查询和写入的物理计划，通过算子直接读写存储。 |
| Runtime | 调度各会话、挂载库和后台维护任务（含 Head Log 封批/Checkpoint、Mem-tier Seal/Checkpoint、Data/Index Compaction、TTL 与三段式 GC），管理共享 Worker Pool、内存与 I/O 预算及执行剖析事件。 |
| FileSystem（文件系统） | 通过统一的路径或 URI 入口选择后端，按用途校验能力，通过已绑定的文件句柄执行本地缓冲/直通 I/O 与缓存加速。 |
| Cellar（对象存储原生列式存储） | 基于 `brew-metastore` 托管 `catalog/` Name Registry、每表独立 Head Log 与跨表 2PC：定义 Protobuf Action 与确定性 `apply(state, record)`、内容切分增量 Checkpoint Pack、双重编号（`commit` vs `seq`）、原生 Mem-tier（Seal/Checkpoint 原子协同与小写入内联）、键/位置 Deletion Vector（含 `<= 4 KiB` 内联）、自研 4 KiB 对齐全表主键 LSM-SST（`primary_key_lsm_v1`）、显式时间列 TTL、水平/垂直及原地 `ReplaceFiles` Compaction 与三段式无读侧写入 GC。 |
| Catalog（SQL 目录） | 管理 SQL 命名空间（`CatalogSet`）、稳定 `UUIDv7` 对象标识、约束与依赖，构造带版本表定义，并通过 `CommitParticipant` 将 SQL DDL 与目录变更并入 Cellar 的 `catalog/` Name Registry 与表 Head Log 原子提交。 |

**挂载库是一级扩展单元。** 每个库拥有或委托自己的目录、事务协议和存储。共享 Runtime 不改变各库的提交边界。首版允许跨库读，每笔事务的持久写入限于一个挂载库。

[Cellar](../design/cellar.md) 定义统一的对象存储原生表格式与状态机协议，单一协议透明覆盖对象存储、本地目录与内存，彻底消除双轨 Catalog 维护成本。未来可将可写的 Iceberg 库作为独立的 AttachedDatabase 挂载到同一 Engine；外部写入方须遵循同一条件写提交协议，禁止绕过 Head Log 直接发布文件。只需扫描普通文件时，提供数据源即可，无须实现完整的挂载库。

### Catalog 与名称解析

**对象与命名空间。** 库内 Catalog 按 Schema 组织具有独立身份和生命周期的 `CatalogEntry`。同一 Schema 内按 DuckDB 的 `CatalogSet` 方式划分名称。表和视图共享命名空间，标量函数、聚合函数和专用窗口函数共享另一组，表函数单独成组。索引、序列、类型各自独立。列和约束随表定义管理，列保留稳定标识。分组只约定名称冲突规则，首版支持的对象种类另行界定。

**会话搜索路径。** Session 维护有序的 `database.schema` 列表，初始仅包含当前库的默认 Schema。用户可显式加入其他挂载库的 Schema。`USE` 将列表重置为指定的库和 Schema，省略 Schema 时使用该库默认值。`ATTACH` 不改变列表。首项决定当前库、当前 Schema 和未限定的普通 `CREATE TABLE` 的目标。`CREATE TEMP TABLE` 在会话私有的临时 Catalog 中建表，临时对象随会话结束释放，重启后不恢复。

Binder 在事务读视图内按下表解析已有表和视图。查询和 DML 采用相同的查找顺序，命中后即固定目标。即使目标不可写，也不能跳到后面的同名对象。

| 引用形式 | 解析规则 |
| --- | --- |
| `orders` | 依次查找会话临时对象、用户搜索路径、当前库默认 Schema、系统库的内置及兼容视图。隐式查找项不改变普通建表位置。 |
| `x.orders` | `x` 可指库或 Schema。若两种解释均成立，即使只有一侧存在目标表也须报告歧义，要求使用三段名。若指库，按顺序查找路径中该库的 Schema，路径未列出该库时才使用其默认 Schema。若指 Schema，按路径匹配该 Schema 所在的库，无匹配路径项时在当前库查找。 |
| `sales.public.orders` | 仅查指定库和 Schema，不受同名临时表或路径顺序影响。 |

例如，当路径为 `sales.reporting,archive.raw` 且仅 `archive.raw.orders` 存在时，`SELECT * FROM orders` 读取后者。此时执行 `CREATE TABLE orders(id INTEGER)` 会在 `sales.reporting` 建表。后续重新绑定的 `orders` 命中新表，`archive.orders` 仍指向 `archive.raw.orders`。

### 对象存储原生 Metastore、持久化与恢复边界

Cellar Metastore 仅依赖目标存储（S3/GCS/Azure、本地目录 `file://` 或 `mem://`）提供的两个条件写原语——`Create-if-absent`（`put_immutable`）与 `CAS`（`If-Match` on ETag），在打开时执行 `probe_conditional_writes` 验证 Store Contract（C1–C9），**无需外部元数据数据库或分布式协调服务**；完整协议与不变量（I1–I16）见[对象存储原生 MetaStore 与事务详细设计](../design/metastore-txn.md)。数据文件、Deletion Vector、主键 LSM-SST 与元数据统一存于目标 `location`，对象存储模式下本地磁盘仅作可丢弃缓存，严禁跨本地盘与远端对象存储提交。所有 Head Log、Checkpoint Pack 与后台同步的内存与 I/O 开销均计入 Runtime 统一预算与观测体系。

| 存储与数据域 | 内容 | 持久化、损坏与恢复语义 |
| --- | --- | --- |
| 权威存储面（`cellar/v1/`） | `catalog/` Name Registry Head Log（库/表注册、认证凭据、SQL 定义与依赖）、每表独立 Head Log（`head`/`wal/`/`records/`/`checkpoints/`）、`leases/*.json` 与 `transactions/<id>/{intent,decision}` | **Fail-Closed**：`catalog/` 损坏拒绝启动；单表引用对象缺失或校验失败（BLAKE3/CRC32C/未知 `format`/`features`/Action）精确拒绝该表，隔离其他健康表。对象存储下容忍节点及本地盘故障；本地目录（`file://`）经 staged file + `sync_all` + `link`/rename + 目录 sync + 时间戳 floor 承诺**进程崩溃/强杀安全，不承诺 OS 崩溃或掉电安全** |
| 本地加速缓存 | 内存 `TableState`、共享 `BufferManager` 块缓存（`.vortex` / 主键 LSM-SST / DV 块）与表定义派生缓存 | 仅用于加速，可随时清空并在打开或轮询时从已提交 Head Log 与增量 Checkpoint Pack 无损重建 |

每张表由写单元租约（`leases/writer.json` 或多表消费槽租约）协调写入权，安全性唯一依赖写入 `head.lease` 的单调 `generation`（绝不依赖主机时钟）。读者全程零写入，按三段式 GC 规则（日志 10 min、退役数据/DV/SST/Blob `T = 1 h + T/12`、孤儿 `RetireFiles`）回收空间。

### 服务接入、认证与停机边界

Server 独立推进异步网络 I/O、连接与握手限制、协议分帧和控制消息，重编解码与 SQL 规划执行交给 Engine Runtime。未通过认证的连接不得占用 Engine 会话或执行预算。首版延后复杂查询准入排队调度，保留基础资源上限、背压、取消与事务收尾。一条 TCP 长连接对应一个 Session，两者共用编号但生命周期分离（连接断开会触发未提交工作清理，而已进入提交阶段的事务继续完成判定）；每次请求与执行统一使用 `Query ID` 标识。

- **协议覆盖、并发模型与流控。**
  - **BrewTap V1** 采用独立于内存所有权的通用列式序列化边界，按协商版本与能力复用 `brew-vector` 的 Chunk/Vector 编解码。单会话严格**单在途请求**（不做 SQL Pipelining 或单连接多路复用，跨请求并发通过连接池实现）。`Query ID` 可由客户端指定，未指定时由服务端生成；支持跨连接按账号/管理员权限精确取消指定 `Query ID`，且**取消受理与原请求终态严格分离**（受理仅表示已投递取消信号，原请求仍按自身状态返回已取消、已完成、已提交或失败）。单次 `Query`/`Prepare` 限一条 SQL，`Query` 可附带外部输入 Schema，`Execute` 复用已准备的输入契约并最多返回一个结果集；每次请求仅允许单向业务数据流（外部流式输入与 `RETURNING` 组合在执行前拒绝），执行期间允许双向控制消息。流控通过单块大小上限、纳入全局内存预算的有界缓冲与 TCP 背压实现，不引入协议级 Credit 或逐块 ACK。流式上传中途取消或失败时，通过 `Cancel` / `StopInput` 限时限量清理在途输入，边界与事务状态明确后复用会话，否则关闭连接。
  - **PG Wire** 覆盖 Simple/Extended Query、**有序 Pipelining**、预备语句、`CancelRequest` 与经验证的最小兼容目录视图，首版暂缓 `COPY` 协议流。
  - **外部写入与观测接入。** AI Agent 可观测性写入经 BrewTap 客户端或外部采集器适配，首版不在 Server 内置 OTLP 协议端。原生 **REST Catalog** 定位为未来的外部写入方接口，必须遵循与库内相同的原子提交协议，不提供绕过提交协议的文件直写通道。
- **监听、安全与账号管理。** BrewTap、PG Wire 与只读 Ops HTTP 采用独立监听端口，按配置分别启停。BrewTap 支持直接 TLS 包装，PG Wire 遵循标准 `SSLRequest` 升级 TLS；**非回环地址接入或使用 API Token 时默认要求 TLS**。Ops HTTP 严格只读，仅提供 Liveness/Readiness 探针与和 `system` 同源的指标，所有管理操作统一走数据库 SQL 会话。首版按单一可信团队部署，采用**普通账号与管理员固定两级策略**，同时预留可插拔授权检查钩子（首版不提供逐项 `GRANT`、RBAC 或对象级权限过滤）：普通账号共享业务数据读写并查看/取消自身查询；账号与 Token 管理、跨账号诊断、查看他人敏感 SQL/参数/详细 Profile 及取消他人查询限管理员。
- **超时与优雅停机。** 请求总时限覆盖准入、执行与数据传输。收到停机信号后，Server 立即拒绝新连接并将 Readiness 置为不可服务，在停机宽限内排空在途请求，超时后取消仍可中止的工作，并等待已进入提交阶段的事务完成判定与持久化后再关闭 MetaStore 与句柄；提交结果未知时不得伪报已回滚。

## 2. 查询计划与写入路径

### 从 SQL 到物理计划

查询和 DML 共用以下中间表示（IR）与规划步骤。首版只支持向量化执行。

| 阶段 | 职责 |
| --- | --- |
| 解析 | Parser 生成抽象语法树（AST），保留名称、别名和表达式等语法信息。 |
| 绑定 | Binder 在事务读视图内解析名称、类型和函数，直接生成初始逻辑计划。逻辑列绑定标识关系实例及其输出列，区分自连接两侧。 |
| 逻辑优化 | 优化器在保持查询语义的前提下改写逻辑计划，选定连接树。 |
| 物理规划 | 物理规划器选择访问路径、算子算法、连接构建侧和各算子的输入布局，再将逻辑列绑定解析为相应算子的输入列位置。 |

例如，`employees e JOIN employees m ON e.manager_id = m.id` 中的 `e.id` 和 `m.id` 来自同一张表的同一列。若中间投影将下游输入从 `[e.id, m.id]` 改为 `[m.id, e.id]`，下游引用 `e.id` 就要改读第二列。**输入布局改变后，必须重新映射受影响的引用或验证原映射仍然正确。** 只核对类型无法发现两列串位。

逻辑阶段与物理阶段**共用一套表达式节点定义**，通过列引用区分逻辑列绑定与物理输入列位置，并在各自阶段校验合法性。所有查询与写入（含主键点查与批量写入）**统一走 Pipeline 执行**，不设独立的 ShortCircuit 执行模式；简单点查与批量写入直接组织为单条轻量 Pipeline，复用同一套调度、取消、内存记账与观测链路。

### 优化器、统计信息与运行时协同

**统计信息分层与生命周期。** 内核严格区分裁剪证据（必须与当前读视图一致，绝不过期）与代价估算统计（允许滞后，缺失时按保守默认值回退）。Cellar 在写出 `.vortex` 文件时由 Footer 同步生成文件级统计（行数、字节数、Null 计数、精确 Min/Max、NaN、Sum、未压缩大小及可合并 12-bit HLL/KMV Sketch）并直接写入 `FileEntry.stats`（读者永不回写）；表级聚合统计在 `<= 8 KiB` 时内联进 Head Log 记录，NDV HLL Sketch 存为 Blob 并按 10% 变化或 10 min 节流发布（配 `sketch_pending` 后台收敛与全量 Compaction 单记录替换）；高级统计（直方图/Top-K）按需异步生成。统计缺失不阻塞提交与查询。

**阶段化逻辑优化与受控共享物化。** 逻辑优化器采用确定性规则流水线加专用代价连接重排：先执行规范化、常量折叠与通用关联子查询去相关（将关联子查询改写为 Semi/Anti/Mark/Delim Join），再执行列裁剪、谓词下推、等价类传递与 Limit/TopN 下推，随后基于统计估算基数并选定单一逻辑连接树，最后做冗余排序与投影消除。单次引用的 CTE 默认内联以便裁剪穿透；多次引用的 CTE 及去相关共享子树（如 `DelimJoin`）采用**受控的共享物化边界**，优化器按代价或显式 `MATERIALIZED` / `NOT MATERIALIZED` 提示决定内联或物化。物化点在物理层表现为本次执行内的可 Spill 共享 Sink，最后消费方结束后即按第 5 节释放，不做跨查询结果缓存。

**运行时协同（Runtime Filter 与动态 TopN）。** Physical Planner 可规划两类纯加速、可开关的动态下推通道：

1. **Runtime Filter（Join 动态过滤）。** Hash Join 构建侧完成 Finalize 后发布紧凑过滤条件（如 Min/Max、小基数集合或 Bloom Filter），下推至探测侧扫描或过滤算子（可穿透内连接直达底层事实表扫描）。由于 PipelineSchedule 保证构建侧先于探测侧启动，过滤器在探测扫描前天然就绪，可直接参与 `TableStorage.prune` 与 Vortex Reader 的文件/Part 裁剪及行级前置过滤。
2. **动态 TopN 裁剪与顺序利用。** TopN 算子凑满 `N` 条后可将单调收紧的堆顶边界反馈给扫描层，跳过不可能进入前 `N` 的文件或 Part；Cellar 可按文件 Min/Max 调整扫描顺序以加速边界收紧。只有能严格证明所有候选文件顺序兼容且键范围互斥时，才可省略全局排序或改为有序归并。

动态过滤器必须是保守过近似（严禁假阴性），不得替代 Join 自身的精确匹配与 NULL/外连接语义；当构建侧基数过大、超内存预算或过滤率过低时自动停用，退回常规执行。

### 函数体系

**注册与查找。** 首版只提供内置函数。函数模块提供定义与实现，每个 Engine 在初始化时将其统一注册到系统 Catalog（保留的 `system` 库的目录），运行期间定义固定。所有会话和挂载库共享这些条目，挂载新库时不复制。注册不依赖 MetaStore 或诊断表的持久化，也不另设 `FunctionRegistry` 维护第二份索引。

**绑定与重载。** Catalog 按名称和调用上下文返回候选签名。函数可补充参数约束，Binder 依据统一的类型规则选择重载并插入必要的隐式转换。若没有匹配项或多个候选同等适用，绑定失败并报告原因，注册顺序不影响结果。函数可根据绑定后的参数推导返回类型或输出 Schema。执行时直接复用绑定结果，无须为每个 Chunk 重新查找函数名。

**向量化执行。** 函数提供计算逻辑，执行层按调用方式组织计算，并管理本次执行的并行工作和可变状态。

| 函数类别 | 函数职责 | 执行层职责 |
| --- | --- | --- |
| 标量函数 | 对输入 Vector 批量求值 | 表达式执行器安排求值顺序并管理临时 Vector。 |
| 聚合函数 | 定义聚合状态、初始化、更新、可选的合并操作和结果生成 | 聚合算子组织分组、哈希表、并行合并和 Spill。 |
| 专用窗口函数 | 单独注册 `rank`、`lag` 等函数，定义其窗口计算语义 | 窗口算子组织分区、排序和窗口帧，选择计算策略。 |
| 表函数 | 根据绑定的输出 Schema 读取或生成 Chunk | `PhysicalTableScan` 将批次送入 Pipeline，执行层负责调度与背压。 |

`SUM(x)` 和 `SUM(x) OVER (PARTITION BY k)` 共享聚合定义、类型推导和 NULL 语义。后者由窗口算子驱动，可使用专用算法，无须重复注册。

**优化。** 函数声明求值稳定性、NULL 处理、是否可能抛错和并行安全性等语义属性，也可提供统计信息推导、部分聚合合并或谓词下推等能力。优化器据此判断常量折叠、表达式复用和下推等改写能否保持语义。物理规划器选择执行算法和计算内核，执行时可按 Vector 编码进一步选择实现。缺少必要声明时，规划器不能假定相应优化安全。函数不直接改写关系计划。

### 预备语句与计划复用

Session 管理预备语句并支持**分层计划复用**：依次缓存解析结果（AST）、绑定逻辑计划与不可变物理计划。执行前，Query Engine 在当前读视图内严格区分**正确性失效**与**代价变化**：

- **正确性失效。** 当已绑定对象的稳定标识、表定义版本或影响名称解析的条件（会话搜索路径变化、同名临时表增删、较早路径项新增同名对象）发生变化时，原有绑定逻辑计划与物理计划均失效，须重新绑定并生成新计划。参数与输出契约均不变时可继续执行；任一契约改变时客户端必须重新准备该语句。
- **代价变化与参数敏感重优化。** 当绑定仍然有效，但表统计显著变化或本次绑定参数值导致选择率与最优连接/访问路径改变时，允许从已绑定的逻辑计划触发参数敏感重优化，重新生成物理计划而不必重新解析或要求客户端重新准备（前提是参数与输出契约不变）。

无论复用到哪一层，**每次执行都重新构建运行时 Pipeline 执行图**，并独立创建游标、聚合表、缓冲区及函数可变状态。物理计划可保存选定的重载和可安全共享的不可变绑定数据；内置函数定义在 Engine 运行期间固定，可省去针对函数定义变更的校验，但影响名称解析的其他依赖仍须核对。

### SQL 写入与外部批次流

客户端可直接提交 SQL，也可通过结构化批量 API 追加或按主键更新。批量请求在 Engine 内表示为**一条 SQL 写入语句及其外部批次流**。写算子既可接收查询结果（如 `INSERT ... SELECT`），也可接收外部批次。公共批次契约只规定列、类型、行数和数据生命周期，不暴露内部 Chunk 布局，也不承诺零拷贝。

**客户端结构化批量 API 与普通 SQL 会话显式事务边界清晰分离。** 结构化批量 API 的**单次请求对应一笔独立事务**：该请求携带的全部输入批次按单条语句原子提交或回滚，**不跨请求加入或复用显式 SQL 事务**。普通 SQL 会话则允许通过 `BEGIN` 开启跨多条请求的显式事务。两种写入入口沿用相同的目标表绑定、类型转换、约束检查和冲突处理规则；持久模式下，原生库将提交的写入持久化到目标 `location`（对象存储或本地目录）。首版不另设 Write Engine。

**查询引擎负责关系运算和表达式求值，Cellar 负责物理变更。** 通用条件更新可扫描数据，由查询引擎筛选目标行并计算新值。按主键更正时，写算子可直接传入一批主键和更正值，由 Cellar 批量定位并暂存变更，上层无须先取得物理位置。主键未命中时，普通更新不插入新行，Upsert 则按约束插入。

### 外部数据源与文件互操作

Vortex、Parquet、CSV、JSON/NDJSON 与 Arrow IPC 在统一 `FileFormat` / `FileSource` 契约下同等作为文件数据源接入。外部裸文件（包括外部裸 `.vortex`、Parquet、CSV、JSON/NDJSON 与 Arrow IPC）统一通过表函数与 `PhysicalTableScan` 接入 Pipeline，无须构造完整的挂载库或 Catalog。Schema 在绑定阶段由用户显式声明或从文件元数据/样本推断。Parquet 支持列裁剪、基于 Row Group 统计的谓词与 Runtime Filter 裁剪、按 Morsel 并行扫描并直接解码为 `brew-vector`；CSV 与 NDJSON 支持列裁剪及语义安全条件下的按块并行扫描。文件读取是否经过原生共享块缓存取决于**托管归属**而非格式种类：Cellar 托管文件经共享块缓存，外部裸文件一律经由第 5 节的 `FileSystem`、I/O Manager 和 Memory Manager 受统一预算与取消控制，但**绕过原生库的共享块缓存**。Apache Arrow 明确作为内存列式交换边界（非 File Source），必要时在边界转换，不反向约束内部压缩布局。

外部文件导入复用标准 `INSERT ... SELECT` 写入 Pipeline、类型转换、约束检查、Sort Order 与单库原子提交。外部导出（`COPY (...) TO`）通过文件写 Sink 写出外部文件，其外部文件本身不纳入 MetaStore 事务提交或崩溃恢复，失败或取消时尽力清理未完成的外部文件，不承诺与库内变更跨系统原子提交；但若在显式事务中执行已受理的 `COPY TO` 并发生失败或取消，仍按第 3 节规则使该显式事务进入 `Failed` 并整笔回滚，不承诺“不影响所在库内事务”。外部文件不受 BrewDB MVCC 保护；若读取期间被外部原地修改、截断或删除，不保证可重复读，检测到格式损坏或不一致时必须明确报错。

## 3. 事务管理、读视图与原子提交

Cellar 基于统一的对象存储原生 Head Log 协议承载事务语义：
- **单表事务**：折叠为目标表 Head Log 的**单条原子记录**，经单次 Head CAS 严格定序并本地校验守卫，提供读己之写与读依赖写可串行化（不变量 I12）。
- **跨表多表事务（2PC）**：跨表写入经 `transactions/<id>/{intent,decision}` 与各参与表 Head Log 的 `Prepare`/`Resolve` 两阶段提交保证**写侧原子提交（全有或全无，不变量 I6）**。
- **明确的一致性边界（No Cross-Table Atomic Snapshot Isolation）**：跨表事务**不提供跨表原子快照隔离**——各参与表随各自 Head Log 的 `Resolve` 独立生效，并发读者在多个表完成 `Resolve` 的短暂窗口内可能看到一表已更新而另一表仍为旧版本。本架构绝不承诺单库跨表快照隔离或跨表一致读快照（未来若需跨表一致读，可将“多表共享单 Head Log”或全局 `(table, commit)` 前沿向量作为显式取舍另行演进）。

在 SQL 引擎层，一笔事务仍可读多个挂载库，持久 DDL 与 DML 合计最多修改一个挂载库。

### 事务归属与跨库边界

| 对象 | 生命周期与职责 |
| --- | --- |
| Transaction Context | 随 Session 存在（`brew-txn`），记录自动提交或显式事务模式及当前会话事务状态（`Idle`/`InTransaction`/`Failed`）。 |
| Transaction Coordinator | 每笔事务一个（`brew-txn`），通过通用库级事务协议按需登记参与库，强制单持久写库边界，协调提交、回滚和资源释放。 |
| Database Transaction | 每笔事务首次访问某库时创建并复用。原生库由 Cellar 提供事务实现（管理每表 `(table, commit)` 读视图、Mem-tier/私有表变更、跨表 2PC 协调与注册的 `CommitParticipant`，如 SQL Catalog）。 |

自动提交时每条语句独立取得视图，执行成功后进入提交阶段，执行失败则整笔回滚。客户端结构化批量 API 的**单次请求固定为一笔独立事务**，该请求内全部批次原子提交或回滚，不跨请求复用显式事务；普通 SQL 会话则可通过 `BEGIN` 开启跨多条请求的显式事务。

跨库 Join、从库 A 读取并向库 B 执行 `INSERT ... SELECT` 或 `CREATE TABLE ... AS SELECT` 均可执行。写入库 B 后还可在 B 内跨 Schema 修改多张表（走 2PC 原子提交）。会话临时对象的变更随事务提交或回滚，不计入持久写入目标。

协调器在变更产生副作用前检查目标库。若一条语句需要修改两个持久库，直接拒绝。若后续语句才引入第二个持久写库，拒绝该语句并立即启动整笔回滚。首版即使两个库都使用 Cellar 也遵循此规则。

### 读视图、双重编号（`commit` vs `seq`）与副本新鲜度

每张表在 Head Log 上维护两个严格解耦的编号：**`commit`（Head 级稠密单调）** 唯一命名日志状态、批对象、Checkpoint、`floor`、不确定写裁决与缓存释放 pin；**`seq`（表级稀疏 `i64`）** 负责行可见性、Deletion Vector 与维护 Cutoff（表内新记录 `seq` 严格高于历史已提交 `seq`，维护任务绝不抽取新 `seq`）。

- **表级读视图**：访问某张表时，写节点默认服务本地最新状态（可按提交发布以屏蔽未提交缓冲），副本通过条件 GET（`If-None-Match`）确认该表 Head（未变 304 零 body），保证看到查询开始前至少 `S`（默认 `1 s`，`S = 0` 为严格线性读）已确认的所有提交，且受 Head 确认超时 `G = 10 s` 与保留窗口 `T = 1 h`（扣除 `max(S, G)`）约束（全部从发出 GET 时刻起算）。跨多表读取时，各表独立固定自身已确认的 `(table, commit)` 快照，**不保证跨表全局同一原子快照**。
- **表定义、状态与物理布局独立演进**：SQL Catalog 管理不可变带版本 `TableDefinition` 与稳定 `UUIDv7` 标识，依赖随 `catalog/` Name Registry Head Log 持久化，经 `CommitParticipant` 协同 DDL；删除后同名重建分配全新 `UUIDv7` 与新表目录，旧依赖绝不凭名转移。
- **点查与扫描一致**：同一 `(table, commit)` 读视图下，主键 LSM-SST `batch_lookup`/`batch_fetch` 与批量扫描必须返回完全一致的可见版本，不受后台 Compaction 干扰。

### 并发写入与冲突处理

独立 Cellar 写入、SQL DML 和结构化批量写入遵循相同的守卫与并发控制规则：

| 并发操作 | 处理规则 |
| --- | --- |
| 追加或写不同键/不同行 | 在单写者组提交或并发写者 Key Footprint（PK Hash Bucket → Min/Max → 64-bit 有序摘要）不相交时天然交换并发。 |
| 更新或删除同一行 / 相同主键 | 单表通过 Head CAS + Key Footprint 串行定序；两笔竞争同一键的读依赖写或并发 Upsert 至多一笔按原快照成功，败者按新 Head 重试或返回写冲突，不静默改写语义。 |
| 读依赖写（`UPDATE`/`DELETE ... WHERE`、`INSERT ... ON CONFLICT`、`INSERT ... SELECT`） | 验证读 Footprint（查找键与扫描谓词的前/后像），确保每次提交等价于按提交序串行执行（不变量 I12）。 |
| 跨表 2PC 并发 | 未决 `Prepare` 在参与表保留 Footprint 并封顶维护删除清理 Cutoff；相交写或相交 `Prepare` 在 CAS 前被拒绝并待 `Resolve` 后重试。 |
| DDL 与 DML / 旁路维护 | 破坏兼容的 DDL 使基于旧定义版本的写入失效；旁路维护（`ReplaceFiles`）通过失竞四分类（`compatible`/`rebasable`/`retryable`/`incompatible`）避让前台写，普通布局搬迁不导致用户写冲突。 |

### 提交决定、持久性与不确定写

1. **终态上传与守卫校验**：并发上传新 `.vortex`、Deletion Vector（`delete_<uuidv7>.arrow`）、主键 L0 SST（`index/pk/<file_id>.sst`）与 Blob 至目标 `location`；在本地针对 Head 版本 `V` 校验全部守卫与 `seq` 单调规则；若 `window` 超预算则先确保最老 final 批落盘（Copy Rule）。
2. **Head CAS（单表）或 2PC（跨表）**：
   - 单表执行 `PUT head (If-Match: V)`（支持 `Writer::prepare_group` 组提交）；**CAS 成功即为接受**。
   - 跨表依次写 `intent` → 各表 `Prepare` → `create-if-absent` `decision`（60 s 协调者截止时限）→ 各表 `Resolve`（将决策写入表日志，读者永不读 `decision`）→ 先删 `intent` 后删 `decision`。
3. **确认成功（I2）**：**仅在覆盖该变更的 Head CAS（或跨表 `intent` 尚存时确认的 `Commit` 决策）成功后**才向客户端确认 `COMMIT` 或确认流式源位点。后台异步封批并每 8 批写增量 Checkpoint Pack。

任何失败 CAS（含 `412`）均具歧义，必须经 `attempt_id` + `PreparedAttempt` 从 Head 裁决（`accepted`/`rejected`/`unresolved`），未确认 `rejected` 前严禁发送新 attempt；未知结果在后台以新租约代际接管收敛，并在写节点阻塞该表目录读最多 `READ_BACK_WAIT = 1 min`（详见 [metastore-txn.md](../design/metastore-txn.md) 第 4.5 节）。

### 会话状态与事务收尾

| 会话状态 | 事件与结果 |
| --- | --- |
| `Idle` | 普通语句使用自动提交。`BEGIN` 创建显式事务，进入 `InTransaction`。 |
| `InTransaction` | 普通语句成功后保留事务。正常提交或主动回滚完成后返回 `Idle`。提交阶段确认发生冲突时，整笔回滚后返回 `Idle` 并报告未提交。 |
| `Failed` | 拒绝普通 SQL。`ROLLBACK` 或 `COMMIT` 都须等到确认回滚后才返回 `Idle`，后者必须明确告知未提交。 |

显式事务中，Engine 接受普通 SQL 后，解析、绑定、优化、准入等待或执行失败，或取消在这些阶段生效，会话即进入 `Failed`。首版不做语句级回滚。协调器立即禁止提交，停止相关任务并启动整笔回滚。确认回滚清理、任务及在途 I/O 不再需要相关资源后，尽早释放快照、写入占用和私有状态，无需等待客户端结束失败状态。Engine 接受前的协议拒绝和控制消息错误由服务层单独处理。

底层事务从 `Active` 进入 `Committing` 或 `Aborting`，最终确认结果为 `Committed` 或 `Aborted`。提交阶段若校验失败，转入回滚。会话可以在底层事务已回滚后继续保持 `Failed`。

超时或断连时取消仍可中止的工作。断连后回滚尚未进入提交的事务，已开始的提交由引擎继续判定并收尾。提交结果未知时不得按已回滚处理。

### 单机订单看板的读写路径

报表、写入和看板通过同一 Engine 上的不同连接访问同一个挂载库。报表 A 先取得快照，按该视图绑定订单表 `sales.public.orders`。扫描算子从 Cellar 读取可见订单，将批次送给聚合算子。写入连接按主键更正第一笔订单，提交后再追加第三笔并单独提交。看板每次查询都取得新读视图。

| 时点 | 报表 A | 看板 | 看板可见的订单金额（按主键排列） |
| --- | --- | --- | --- |
| 初始 | 2 笔，150 元 | 2 笔，150 元 | 100、50 元 |
| 第一笔从 100 元更正为 80 元并提交 | 2 笔，150 元 | 2 笔，130 元 | 80、50 元 |
| 追加 20 元并提交 | 2 笔，150 元 | 3 笔，150 元 | 80、50、20 元 |

更正后的订单只能计入一次。初始和最终总额相同，验收时须同时核对笔数、总额和逐笔金额。

### 失败、取消与恢复

- **提交决定前失败或取消生效。** 例如第三笔订单违反主键约束，协调器中止本次写入事务，清理未发布的变更。新查询仍应得到 2 笔、130 元。
- **存储协议报错，无法判定是否已提交。** 返回“结果未知”（`CommitOutcomeUnknown`），严禁盲目发起新 attempt；受影响表暂停新写入并在后台通过新租约代际接管收敛结果，写节点目录读最多阻塞 `READ_BACK_WAIT = 1 min`。未受影响的表与库继续服务。
- **已提交，应答丢失。** 即使客户端超时或发出取消，已落地 Head CAS 的提交仍然有效。客户端须先核实业务状态，不能盲目重跑。
- **进程崩溃恢复。** 严格从 `catalog/` 与各表 Head Log（Checkpoint Pack + Batches + Window）及未决 `transactions/<id>/{intent,decision}` 确定性重放恢复，按需重建本地缓存。绝不以目录列表或修改时间判定提交。无法验证（缺失/损坏/未知 `format` 或 `features`）时 Fail-Closed 隔离受影响表。以上例最后一次确认后立即崩溃，恢复应得到 80、50、20 元三笔订单，共 150 元。

## 4. 类型与批次

BrewDB 统一逻辑类型、比较、哈希、转换和 NULL 处理规则。连接、分组和索引查找按各自的 SQL 语义使用一致的相等判断与哈希规则。尽量在绑定和生成物理计划时完成类型推导与计算内核选择，减少执行热路径上的重复判断。

内存格式以 BrewDB 主线自研的 `brew-vector` 为基础。

| 对象 | 含义 |
| --- | --- |
| Schema | 描述列名、逻辑类型和声明的可空性。允许为空的列在某一批中可以全部有效。 |
| Vector | 携带 LogicalType 和一列数据，标明各值的实际有效性。 |
| Chunk | 由等长 Vector、独立的行数和可选的行选择组成。即使没有输出列也能表达行数。 |

生产者须明确缓冲区的所有权和可借用期限。跨任务移交时应转移所有权、保留有效的共享引用或复制数据。借用缓存块时，须在整个借用期内保持该块固定。

Chunk 仅用于引擎内部交付数据。通用写入路径无需了解 Cellar 的物理布局或构造 Row Group。存储布局、进程内批次和跨进程传输格式独立演进。Arrow 严格定位为外部内存列式交换边界（非 File Source），必要时在边界转换拷贝，不反向约束内核压缩布局。

### 压缩态穿透执行与延迟物化

为支撑单机极致查询性能，执行引擎采用**受控的压缩态穿透执行**，以 `brew-vector` 拥有的一组可扩展物理形态承载内存压缩表示，包括 `Flat`、`Constant`、`Sequence`、`Dictionary`（区分局部/稳定字典与面向大源表的 `Gathered`，防止内核误对大源表全量折叠）、SIMD 对齐的 `BitPacked`、`Rle`（需要随机访问时可附带平铺视图）、共享 arena 的 `StringView`、`Fsst` 以及子列可独立压缩的嵌套 `List` / `Struct`。具体编码细节与阈值见后续子系统详细设计。

压缩态穿透执行遵守三条架构护栏：

1. **编码所有权归 `brew-vector`。** Vortex Reader 在扫描边界按实测收益把对齐的物理编码零拷贝或轻量映射为 `brew-vector` 核心压缩形态，将过深级联或非核心存储编码规整到核心形态或 `Flat`，不把任意文件编码树直接暴露给全部算子。
2. **通用 `Flat` 回退与慢路径观测驱动特化。** 所有算子与函数内核均须提供消费规范化 `Flat`（含 `Selection`）的通用正确回退路径；热点路径（压缩态过滤、RLE 按游程聚合、字典码值分组与正则/字符串求值、打包整数比较与排序等）按实测收益逐个特化。内核仅在慢路径回退时记录轻量观测计数（快路径零开销），以基准数据驱动热点特化，避免手写全组合导致代码膨胀；当 `Selection` 极稀疏或遇到多压缩列混合运算时，允许动态规范化回退。
3. **两层延迟物化与缓存固定脱钩。** 扫描层先读谓词与 Runtime Filter 列求出 `Selection` 再延迟取投影列，逐行算子默认传递 `Selection` 延迟紧缩；零拷贝借用共享缓存块的压缩 Vector 须遵守第 5 节的每查询固定上限，并在进入长期物化结构（Hash Table 载荷、排序/CTE 缓冲、Spill）前脱离缓存块借用。

## 5. 单机服务共享的 Runtime

Runtime 统一调度会话请求和后台工作。各会话和挂载库共享 Engine 的 Worker Pool、内存和 I/O 预算。

### 从物理计划到就绪任务

物理算子通过受限的 PipelineBuilder 构建执行图，只声明 Pipeline 的组成和依赖。每条 Pipeline 从 Source 读取批次，经算子处理后送入 Sink。MetaPipeline 组织共享同一 Sink 的 Pipeline，PipelineSchedule 描述执行阶段及其依赖。

1. **Query Executor** 按 PipelineSchedule 通过 Event 推进本次执行，依赖满足后向 Runtime 提交就绪 Task。例如，哈希连接的探测须等待构建侧完成。
2. **Runtime** 调度就绪 Task，各条 Pipeline 通过 Lease 从本地 Worker Pool 借用工作线程并受**活跃并行度上限**约束。PipelineTask 持有自己的 PipelineExecutor 和局部状态（Local State），按需领取 Morsel（可独立处理的一段工作）。首版原生支持 Task 阻塞、挂起让出工作线程、无丢失唤醒、恢复与取消，覆盖**慢 I/O、外部流式输入等待以及输出背压等待**三类阻塞场景；恢复后由 PipelineExecutor 从原进度继续处理。
3. **算子** 在本次执行内按需创建共享状态（Global State）。需要合并时，Combine 将局部结果汇入共享状态，所有输入完成后由 Finalize 收尾。最后一个使用方（包括在途 I/O）结束访问后即可回收对应状态，无须等到整条查询结束。

取消生效后，任务停止领取新工作并清理资源。Pipeline 无论正常结束还是取消都须归还 Lease。

Runtime 记录执行耗时、等待分类、内存占用与取消原因。即使后台任务使用独立线程（包括 Head Log 封批与增量 Checkpoint、Mem-tier Seal/Checkpoint、Data/Index Compaction、TTL 与三段式 GC），其资源消耗也须计入 Engine 的统一预算。

复杂查询准入排队、时间片抢占与动态公平调度留待后续阶段扩展。先用混合负载识别饥饿或资源争用，再据此演进高级调度策略。

### 内存预算与块缓存

**Runtime 中的一个 Memory Manager 统一管理整个 Engine 的内存预算。** 所有挂载库的块缓存、Cellar Metastore 内存状态与 Checkpoint Pack 编码缓冲、Cellar Mem-tier 写缓冲、查询执行和后台工作动态共享额度。Memory Manager 为提交、Mem-tier Seal/Checkpoint、Head CAS 同步和必要的回收操作保留工作空间。查询和算子的分层预算都受 Engine 总额度约束。该额度只覆盖受控内存，进程常驻内存（RSS）另行统计。

Memory Manager 统一预留和记账。组件在获批额度内自行分配，扩容前须先获批所缺的额度。预留会减少可用额度，分配时将相应的预留转为实际占用。未用的预留及时归还。多个引用共享同一缓冲区时，底层分配只计一次，实际释放后才归还相应额度。

**移交独占缓冲区前，Memory Manager 校验接收方额度。** 成功时，所有权和计费归属一起转给接收方，Engine 的总占用保持不变。移交失败时，两者仍归原持有方。

**Runtime 的共享 Buffer Manager 负责缓存、固定和淘汰原生库可重读的块。** Cellar 提供块标识、重读能力及安全淘汰条件，管理物理版本、写入缓冲和 Flush。回收时不得直接丢弃仍被固定的块或尚未刷出的写入。

布局兼容时，Vector 可以只读引用已固定的缓存块。固定共享块不转移所有权或计费归属。需要复制时，先预留执行内存，再复制数据，用完原块即解除固定。每个查询都有独立的缓存固定上限，按字节计算。同一查询多次引用同一块只计一次，直到该查询解除对该块的最后一次固定。所有使用者都解除固定后，满足安全条件的块才可淘汰。

### 内存压力与跨查询回收

没有竞争时，查询可以借用空闲额度。出现竞争时，若查询的占用超过当前份额，Memory Manager 会限制它继续扩容，并跨查询协调回收。各查询的分配比例和等待时限不作固定承诺。

Buffer Manager 可淘汰未固定且可安全重读的块，Cellar 可触发 Mem-tier Checkpoint 并释放可回收的写入缓冲。Runtime 也可请求其他查询中支持 Spill 的算子在安全点自行释放内存。算子自行管理 Spill 临时文件，将中间状态写入其中。文件只供本次执行使用，不参与提交或崩溃恢复。首版不要求所有算子支持 Spill。

Memory Manager 只能重新分配实际归还的额度。申请不得无限等待，回收不足时须限流或拒绝无法满足的申请。

### 重算子并行与 Spill 边界

重算子（Hash Join、Hash Aggregation、Sort、Materialized CTE 等）采用**分区化并行与 Spill 同构**的架构：PipelineTask 在 Local State 中按哈希或范围分区缓冲，避免高核数下的全局大锁；合并或构建阶段按分区并行执行；触发内存压力或超预算时，直接按分区粒度将冷分区 Spill 到算子私有临时文件（经 I/O Manager 写出，绕过共享块缓存），后续逐分区或多路归并完成计算。进入内部物化缓冲或 Spill 块时转为受控内存中的紧凑布局，同时释放共享缓存块固定。小构建侧、低基数直接数组聚合与有界 `TopN` 允许走无重型分区的轻量路径。

首版核心有状态算子的 Spill 覆盖边界如下：

| 算子 | 首版 Spill 边界 | 说明 |
| --- | --- | --- |
| Hash Join | 必须支持 | 按哈希分区溢出与分批探测，保留外连接匹配状态。 |
| Hash Aggregation（含 `DISTINCT`） | 必须支持 | 按哈希分区溢出中间聚合态，逐分区合并。 |
| Sort（全局 `ORDER BY`） | 必须支持 | 局部有序 Run 落盘与多路外排归并。 |
| Materialized CTE / Delim 缓冲 | 必须支持 | 顺序写读临时块，避免共享物化撑爆大查询预算。 |
| TopN（`ORDER BY ... LIMIT N`） | 无需独立 Spill | 有界小 `N` 走局部堆加全局归并；`N` 超阈值时规划器退化为 `Sort + Limit` 复用外排。 |
| Window | 必须支持（外排分区 + 大分区页式 Spill） | 通过外排完成分区与排序；超大单窗口分区缓冲默认按页经 `SpillManager` 落盘（`window_spill_enabled = true`），不可落盘单帧聚合态或禁用落盘超限时明确报 `ResourceExhausted`。 |

### 文件系统、对象存储与 I/O 路径

Cellar 的持久化层通过 `brew-metastore` 的统一条件写对象存储接口（Store Contract C1–C9）覆盖对象存储（S3/GCS/Azure）、耐久本地目录（`file://`）与内存（`mem://`）。本地 `FileSystem` 接受路径或 URI 并绑定句柄，按用途校验读/写/持久化与 `O_DIRECT` 能力，能力不足时在产生任何副作用前拒绝请求。本地磁盘在对象存储模式下仅承担块缓存与算子 Spill，严禁跨本地盘与远端提交。

**路径只用于定位文件。** 原生库的缓存块、文件句柄和在途请求都须绑定库标识、文件标识和物理版本。同一路径切换到新文件后，旧查询和在途 I/O 仍可访问旧版，新读视图使用新版。外部文件被任意原地修改时，不保证重复读取的结果一致。

下图展示本地块读取、文件写出与 Spill 的请求路径。Runtime 的 I/O Manager 统一管理所有实际文件 I/O 的预算、调度和完成通知，FileSystem 通过已绑定的句柄执行请求。

```text
Cellar block read --> Buffer Manager -- hit --> pin and return
                           |
                          miss
                           |
                           v
Cellar writes/syncs ---> I/O Manager --> FileSystem (bound handle)
                           ^
                           |
Operator Spill ------------+
```

Cellar 按物理布局定位可重读块，先查 Buffer Manager。命中时固定并返回，未命中才发起读取。Cellar 私有文件写出与同步、算子管理的 Spill 读写均绕过共享块缓存，仍受统一的 I/O 和内存预算约束。绕过共享块缓存不要求使用操作系统的 Direct I/O。

### I/O 调度与缓冲区生命周期

请求可以立即完成，也可以挂起等待。等待时，PipelineTask 保留 Local State 和当前批次内的处理进度。即使完成通知与挂起同时发生，也不能丢失唤醒。每次 I/O 就绪后，未取消的任务只恢复一次，每批数据只消费一次。取消生效后，迟到的通知只能触发清理，不能重新执行任务。

I/O 缓冲区与其他受控内存动态共享 Engine 的总预算。I/O Manager 限制排队请求数和并发量，只有在缓冲区内存和 I/O 并发额度都满足要求时才发起请求，避免长期占用一项等待另一项。压力下先收缩预读，若仍不足则向上游施加背压。调节并发度时须保障提交、Flush 和必要的回收操作既有工作内存，也有机会发起 I/O。

执行失败或取消生效时，归还未用的预留额度，并请求取消尚可中止的相关 I/O，保留提交判定与恢复所需的操作。只有底层停止访问后，才能释放相应的句柄引用、解除固定、释放或复用缓冲区，并按实际释放量归还额度。清理结束时，本次执行的内存和固定均已释放，临时文件已删除。

### I/O 观测

默认按库和用途汇总逻辑请求数与请求字节数、缓存命中数、后端实际传输字节数、排队和执行耗时、MetaStore 同步耗时、错误数与取消数。执行计划分析提供查询级汇总。仅在诊断时按需追踪单次请求。

### 执行上下文与查询剖析（Query Profiler）

每次查询或写入执行由独立的 **Query Context** 持有 **Query Profiler**，各组件与算子在本地状态低开销采集计数与耗时，并汇入 Runtime 调度与 I/O 事件：

- **默认摘要与按需详情。** 默认采集查询级摘要，按需开启详细剖析；统一记录查询与 Pipeline 的**墙钟耗时**、Task 的**分段 CPU 耗时**与**等待原因分类**（如慢 I/O 等待、外部输入等待、输出背压等待、调度/内存等待）以及**算子自身耗时**（扣除下游或子算子开销）。
- **`EXPLAIN`、`EXPLAIN ANALYZE` 与事后 Profile 同源。** `EXPLAIN` 静态输出逻辑或物理计划而不执行；`EXPLAIN ANALYZE` 触发单次真实执行并实时返回详细剖析结果，与写入 `system` 表的事后详细 Profile **共用同一套实际执行计划结构与指标定义**。
- **离线 `perf` 归因支持。** 支持按需记录 Task 与 OS 线程的运行区间（含 Query/Pipeline/Task 标识、线程 ID 与起止时间戳），供外部 `perf` 采样数据离线归因到具体查询与算子，无须在进程内嵌采样器。

### 原生存储与 Metastore 的写出和后台维护

Cellar 与 `brew-metastore` 制定各自的维护策略。Runtime 统一调度维护任务，将内存、I/O 与同步耗时计入与前台请求共享的预算与观测体系。维护职责清晰解耦：

| 操作 | 职责 |
| --- | --- |
| Mem-tier Seal / Checkpoint | Mem-tier 将热写行以未发布内联 Shadow 持久化（Seal），或写出 `.vortex` 并在**同一条原子记录**中注册快照并清除 Shadow（Checkpoint，不变量 I16）。 |
| Head Log 封批与增量 Checkpoint Pack | 后台按 Copy Rule 将 final 批封入 `wal/<first_commit>`，每 8 批生成内容切分增量 Checkpoint Pack（`checkpoints/<commit>`，`MAX_PACKS = 16`、利用率 `< 50%` 重写）并在下次 CAS 推进 `floor`。 |
| Data Compaction（水平/垂直与原地 `ReplaceFiles`） | 水平小文件合并走原地 `ReplaceFiles`；垂直/全量重写用于 64 个键 DV 回收、全局 Sort Order 聚类与死行消化；**同时承接手动 `REWRITE`**（按演进后的 Schema/分区/排序重写旧文件）。经 `brew-pipeline` 执行，无须经过 SQL 规划。 |
| Index Compaction（索引整理） | 独立分层合并 4 KiB 对齐主键 LSM-SST（L0 → L1+）并在安全覆盖水位下清理 `Delete` 墓碑，经 `ReplacePkSstRuns` 原子替换 Head Log 引用，**不重写 `.vortex` 数据文件**。 |
| TTL（过期清理） | 依据表显式时间列（`TtlSpec`）与保留时长定期判定到期行，经分区/文件/行级 DV 三级加速分批原子清理；独立于 Compaction 调度。 |
| 三段式 GC（无读侧写入） | ① 日志低于 `floor` 满 10 min 按名清理（配 `floor_checkpoint` BLAKE3 防复生校验）；② 退役数据/DV/SST/Blob 满 `T + T/12` 按名批量删后 `ForgetRetired`（配按 `commit` Pin 的提前本地缓存释放）；③ 孤儿扫描列举满 `1 h` 对象经 `RetireFiles` 进入退役流水线并中止未完成分片。作为 Runtime 普通后台任务运行。 |

**整理只改变物理布局。** 发布新布局时必须保留整理期间并发提交的变更；副本查询在保留窗口 `T = 1 h`（扣除 `max(S, G)`）内继续读取原引用文件，读者全程零写入。

## 6. Cellar 对象存储原生表格式与存储管理

### Head Log 状态机与表快照

每张表拥有独立目录 `cellar/v1/tables/<slug>-<uuidv7>/` 与独立 Head Log，无全库单一 Head 或 Database Manifest。表内存状态由确定性函数 `apply(state, record)` 折叠增量 Checkpoint Pack、已列批对象 `wal/` 与 `head.window` 得到。单表变更经 1 次 Head CAS 原子发布；跨表事务经 `transactions/<id>/{intent,decision}` 2PC 保证写侧原子性（不提供跨表原子快照隔离）。

```text
<location>/cellar/v1/
  +-- catalog/ (Name Registry Head Log: DB/table folder map, SQL definitions & deps)
  +-- leases/consumer-<slot>-<digest>.json (shared consumer-slot write unit lease)
  +-- transactions/<id>/{intent,decision} (cross-table 2PC records)
  +-- tables/<slug>-<uuidv7>/
      +-- head (CAS only: format, features, commit, window, batches, floor, floor_checkpoint, newest_payload, lease)
      +-- wal/<first_commit> (20-digit zero-padded immutable batches)
      +-- records/<commit>-<attempt> (> 16 KiB spilled payloads, BLAKE3)
      +-- checkpoints/<commit> (content-defined incremental Checkpoint Pack, MAX_PACKS = 16)
      +-- leases/writer.json (+ -request.json)
      +-- data/<table_id>/
          +-- <write_id>_<n>.vortex (flat immutable Vortex data files + footer stats in FileEntry)
          +-- deletions/delete_<uuidv7>.arrow (merged key/pos DVs; <= 4 KiB inline via AddInlineDeleteFiles)
          +-- index/pk/<file_id>.sst (4 KiB-aligned full-table PK LSM-SST, hosted in Head Log & Checkpoint)
          +-- blobs/<uuidv7> (schema, table stats > 8 KiB, NDV HLL sketches, global dict blocks)
```

数据文件、Deletion Vector 与主键 SST 一律直接写入终态键，零 `_staging/` 拷贝；已提交 `TableState` 是存活集的唯一权威，读/写/Compaction 严禁执行目录 `LIST`。统计信息由写者在写 `.vortex` 时同步提取自 Footer 并录入 `FileEntry.stats`；表级统计 `<= 8 KiB` 内联，NDV HLL Sketch 存 Blob 按 10% 变化或 10 min 节流发布，读者零写入。

### 文件、行身份、Mem-tier 与 Deletion Vector

Cellar 的每个数据对象对应单表的一个不可变 `.vortex` 文件。BrewDB 自研 `brew-vortex`（实现统一 `FileFormat` 契约，支持对齐 `main` 的 13 种整数/字符串编码与官方 Vortex 标准/扩展编码边界），在压缩数据与 `brew-vector` 间直接转换；Cellar 托管块经共享 `BufferManager` 缓存，外部裸 `.vortex` 绕过缓存。

**热写与小写入原生内置于 Cellar（无独立热写层）。** 写入在写者 Mem-tier 聚合后按确认点 Group Commit；极小提交直接内联进 Head Log 记录并由后续 Checkpoint 刷成 `.vortex`；Mem-tier 的 Seal（inline shadow）与 Checkpoint 下沉在**同一条原子 Head 记录**中注册快照并清除 Shadow（不变量 I16）。

**Deletion Vector** 按 Checkpoint/Seal 合并写出带 `delete_sequence` 列的 `delete_<uuidv7>.arrow`；`<= 4 KiB` 小删除集通过 `AddInlineDeleteFiles` 内联进 Record（有序 varint 键 / varint-delta 位置）；冷开并发读取（对象存储 64 / 本地 8）；键 DV 达 64 个触发全量 Rewrite；所有删除清理严格遵守含 `inline_rows_floor`、已裁剪 floor 与未决 `Prepare` Cutoff Cap 的 Coverage 规则。

| 访问路径 | 职责 |
| --- | --- |
| 扫描 | `TableStorage.prune` 基于已确认的 `(table, commit)` 状态（结合文件/Part 统计、静态谓词与 Runtime Filter）返回 ScanSplit，叠加 Mem-tier 与 Deletion Vector 屏蔽失效行，再经两层延迟物化读投影列。 |
| 主键定位 | `batch_lookup` 批量探测事务私有缓冲、Mem-tier 与 Head Log 托管的 4 KiB 对齐主键 LSM-SST（L0 → L1+，含 Split-Block Bloom/Ribbon Filter 零页读拦截），保留输入位置、重复键和未命中。 |
| 按需取列 | `batch_fetch` 按 `(FileSeq 升序, RowIdx 升序)` 归组顺序读取 `.vortex` 块并还原输入顺序，物理坐标严格封装在 Cellar 内。 |

### 全表主键 LSM-SST（`primary_key_lsm_v1`）与写入路径

Cellar 维持自研 **4 KiB 对齐全表主键 LSM-SST 索引（`primary_key_lsm_v1`）**（不替换为轻量主键集合 Blob 或可选 `_lookup_index`），其 L0/L1+ `SortedRun` 元数据托管于 Head Log Protobuf Action（`AddPkSst` / `ReplacePkSstRuns` / `RemovePkSst`）与增量 Checkpoint Pack 的 `TableState` 中。每层 L1+ SST 键范围严格互不重叠，按完整复合主键的保序字节编码切分，单 SST 内含 16 键重启点前缀压缩、10 bits/key Bloom/Ribbon Filter、两级稀疏索引与 `"CPKS"` 尾块；定位值记录 `(op, FileSeq, RowIdx, seq)` 并按表内 `seq` 判定可见性。可选二级加速段（如 `3-gram` 签名）存放在 `index/sec/` 并声明带回退路径的可选特性。

### 分区、排序与显式时间列 TTL

**单表分区（无分区子表）。** 声明 `PartitionSpec` 的表仍是单条 Head Log 中的单张表，写入按分区拆文件并标记 `FileEntry.partition`，**跨分区写入为单条原子 Head 记录**（零跨表 2PC 开销）。分区列独立于主键，全表维持主键唯一性；仅凭主键跨分区迁移在同一 Head 记录中屏蔽旧副本、写出新副本并追加主键 L0 SST。

**Sort Order 约束单个文件。** `TableState` 记录每文件实际的 `sort_order_id`；只有严格证明全部候选存活文件顺序兼容且 `[min, max]` 互斥时才可省略全局排序。

**显式时间列 TTL（`TtlSpec`）。** 零隐式时间列，表显式指定非空时间列与保留时长；支持分区/文件/行级 DV 三级加速与分批原子清理，发布前保护并发救回行与迟到有效行。

### Schema 演进、Compaction 与手动 `REWRITE`

基于稳定 `ColumnId(u32)` 支持 Metadata-only Schema Evolution（冻结 `initial_default`、可变 `write_default`、改名调序保 ID、删后重建新 ID、无损保序扩宽）。日常水平小文件合并走原地 `ReplaceFiles`（不切换快照、追加可交换、竞态返 `ApplyError::Lost`）；垂直/全量 Compaction 处理 64 个键 DV 回收、聚类排序与全量统计替换；**手动 `REWRITE` 100% 复用 Data Compaction 流水线**；**Index Compaction** 独立归并主键 LSM-SST（零 `.vortex` 重写），淘汰的旧 SST 自动进入三段式 GC 满 `T` 回收。

### Cellar 格式演进与 Fail-Closed 兼容性

`head.format` 与 `head.features`（包含 `newest-payload`、`vortex_core_v1`、`vortex_brew_ext_v1`、`primary_key_lsm_v1`、`global_dictionary_v1` 等）以及 Protobuf Action 严格执行 **Fail-Closed**：
1. 遇到不识别的 `format`、`features` 或 Action 必须立即拒绝打开该表，严禁静默跳过（I11）；
2. 新版本收紧的约束校验仅放 Writer 构建期，绝不放 `apply` 回放期，确保历史日志与 Checkpoint 平滑可读；
3. 升级软件不隐式改写存量表特性，表级特性升级按表原子提交并禁止隐式降级。

## 7. 系统表与诊断日志

每个 Engine 通过 DatabaseManager 管理一个保留的 `system` 库。Engine 控制其生命周期，用户只能读取。系统表沿用 `database.schema.table` 命名，通过内置视图提供稳定的 SQL Schema。首版只展示本 Engine 的数据，保留节点标识和 Query ID，便于以后跨节点汇总。

### 数据来源与访问权限

| 系统表内容 | 数据来源与读取方式 |
| --- | --- |
| 库与库内对象 | MetaStore 提供库注册信息，各库的 Catalog 提供对象元数据。 |
| 运行中的查询与资源使用 | 从 Engine 和 Runtime 取得实时快照，标明采样时点。 |
| 配置与指标 | 从管理配置或采集指标的组件读取当前值，包括按库和用途汇总的 I/O 指标。 |
| 查询历史与详细 Profile | 扫描内部原生表，按事务读视图读取已提交的记录。 |

虚拟对象通过 Table Function 从相应组件取得快照，无需另存一份源数据。虚拟对象和历史表都复用 PhysicalTableScan，支持普通 SQL 的过滤、投影、聚合和 Join，无需专用的 Virtual Table Provider 或扫描算子。

首版采用面向单一可信团队的**普通账号与管理员固定策略**，并预留可插拔授权检查钩子（首版不提供逐项 `GRANT`、RBAC 或对象级权限过滤）。普通账号共享业务表目录视图，并可跨会话查看自身运行中查询、历史摘要与取消自身查询；跨账号监控、查看他人敏感 SQL 与参数、查看他人详细 Profile 以及取消他人查询限管理员。直接访问底层函数或内部表也不得绕过这些隔离限制。

### 历史写入、恢复与保留

同一 Query ID 关联运行状态、历史摘要和详细 Profile，并与第 5 节的 Query Profiler 及 `EXPLAIN ANALYZE` 共用同一套实际执行计划与指标定义。默认只记录摘要，详细 Profile 按需采集。Engine 管理有界缓冲区，System Log Writer 在后台组批，通过通用 Table Writer 在独立的内部事务中提交。写日志和清理任务都不记录自身。

**用户事务提交无需等待诊断日志落盘。** 历史在内部事务提交后才对新读视图可见。缓冲区满时可丢弃记录，但须统计丢弃数，并优先保留慢查询和失败查询的摘要。异常退出可能丢失尚未提交的批次。诊断日志不承担事务恢复或可靠审计。

新建内部持久表时使用原生库默认的 TableStorage。重启时按已持久化的存储标识和位置恢复已有表，系统表不绑定特定的 Cellar 版本。保留期内未被清理的已提交历史可跨重启读取。仅当故障局限于诊断历史时，才允许降级启动，用户库和实时系统表仍可用。历史不可用或记录有缺口时须明确提示。

诊断日志按类别配置保留时间和容量预算。超预算时可提前清理，先清理旧明细，再从最早的摘要开始清理。清理复用原生表通用的保留与安全回收机制，物理资源仍须满足快照、引用和恢复等回收条件。用户表仅按显式配置的保留策略清理。

## 8. 后续扩展边界

单机查询、写入和恢复均不依赖分布式设施。为后续分布式执行保留以下边界。

- 物理计划与每次执行的运行状态分离。数据库和库内对象的稳定标识、表定义版本及读视图应能跨节点传递，不依赖进程内地址。
- 批次可经 Exchange 在节点间传输，传输格式独立于进程内布局。参与节点须使用一致的读视图，跨节点写入须有统一的提交或回滚结果。重试须保留原读视图，写入重试前须确认提交结果，避免重复发布。

Cellar 存储与元数据层从首版即采用对象存储原生协议（统一覆盖 `s3://`/`gs://`/`az://`、`file://` 与 `mem://`）；多节点 MPP 查询执行、多副本共享读与多写者扩展保留为后续演进阶段。若未来需要跨表一致读，可另行引入“多表共享单 Head Log”或全局 `(table, commit)` 前沿向量方案。

未来持久化的用户定义函数（UDF）归所属库的 Catalog 管理，复用第 2 节的查找、绑定、执行和计划失效机制。若允许动态增删重载，校验范围需覆盖可能改变绑定结果的候选集合。例如，原来 `INTEGER` 实参经隐式转换调用 `f(BIGINT)`，新增 `f(INTEGER)` 后，即使原定义未变，也须重新绑定。

## 9. 第一阶段单机验收

验收在一个独立服务进程上进行。首版不要求支持多表高并发交易或完整复刻旧版接口。

1. **正确性与恢复。** 用多个会话按三级名称访问同一张表，检查按需开库与句柄复用。覆盖不兼容的跨库写入、提交前取消和应答丢失，按事务决定核对所有受影响的表，确认没有部分发布。另按下列场景验证查询执行和原生库。
2. **通用 OLAP 与写入公平性。** 大规模扫描、连接和聚合须与交互式查询并发执行。分别在纯追加、纯主键更新和混合写入下，记录持续写入吞吐量、提交和各类查询延迟的 P95 与 P99、峰值内存和失败率。分时段检查写入、短查询和长查询的等待与完成进度，单列更新集中在少数主键时的结果。
3. **AI Agent 可观测性。** 持续摄取 trace、span 以及模型和工具调用事件，同时并发执行两类查询，按 trace 核对完整调用链，按时间窗口核对延迟分位数、错误率、token 用量和费用。记录从写入到可查询的延迟，核对新读视图能否看到刚提交的数据。

### 查询规划与执行验收场景

| 场景 | 操作与预期结果 |
| --- | --- |
| 命名空间与歧义 | 建表后在同一 Schema 中尝试创建同名视图，确认创建失败。让 `x` 同时指代库和 Schema，仅在一侧创建 `orders`。确认 `x.orders` 报歧义，三段名能精确访问目标。 |
| 跨库搜索与建表 | 按第 1 节的 `sales.reporting,archive.raw` 示例验证读写目标和建表位置。仅在 `archive` 的默认 Schema 中保留同名表，确认 `archive.orders` 不回退到该表。 |
| 临时表与计划复用 | 两个会话访问同一持久表。第一个会话准备查询后创建同名同结构的临时表，重新执行并用短名更新，确认只读写临时表。第二个会话和显式三段名仍访问持久表。删除临时表后再次执行，确认重新命中持久表。 |
| 目录依赖与重建 | 在一个事务中删除表再以原名重建。分别测试回滚和提交。回滚后原标识与依赖仍有效，提交后新表拥有新标识，旧计划不能直接复用原绑定。 |
| 自连接与投影重排 | 用[第 2 节的自连接](#从-sql-到物理计划)查询员工 7 及其经理 3，输出固定为 `e.id, m.id`。交换中间投影的两列，核对两次都得到 `(7, 3)`。注入过期的位置映射，确认即使类型相同也能在执行前修正或拒绝。 |
| [内置函数共享](#函数体系) | 在同一 Engine 中，两个会话分别使用挂载库 A 和 B，核对相同签名的调用绑定到同一内置函数定义。将第一个会话切换到 B，再卸载 A。每步后确认第二个会话仍能绑定到原定义，并在处理多个 Chunk 时没有按名称重复查找函数。 |
| 聚合与窗口 | 同一分区内输入 `2, NULL, 3`。核对 `SUM(x)` 返回 `5`，`SUM(x) OVER (PARTITION BY k)` 为三行各返回 `5`。检查两者使用同一聚合定义，`rank` 绑定到专用窗口函数。 |
| 重载与类型推导 | 用两种注册顺序构造相同的测试候选集，覆盖精确匹配、需隐式转换、歧义和无匹配。核对前两者选中的签名、转换和结果类型一致，后两者均在绑定时报告对应错误。 |
| 函数优化与状态隔离 | 在同一投影中两次调用同一个无参测试函数，声明每次调用结果可变。对同一预备语句多次执行，每次完整处理 3 行应共调用 6 次。中途取消一次，再执行时核对函数状态从初始值开始。 |
| 预备语句与分层复用 | 覆盖 Session 内 AST、绑定逻辑计划与物理计划三级复用。注入表统计或参数选择率变化，验证从绑定逻辑计划触发参数敏感重优化且无须客户端重新准备；使绑定依赖（表定义版本、搜索路径或临时表遮蔽）失效，验证触发重新绑定，契约不变时可继续、参数或输出契约改变时要求重新准备。重复执行与中途取消时，确认每次重建执行图且无运行状态泄漏。 |
| 执行依赖与回收 | 让两条 Pipeline 共用哈希连接的构建侧 Sink，延迟其中一条。确认两条都完成且构建侧完成 Finalize 后才开始探测。保留一次访问共享状态的在途 I/O，确认最后一次访问结束前状态有效，结束后即使查询仍在运行也可回收。 |

### 优化器、压缩执行与外部数据源验收场景

| 场景 | 操作与预期结果 |
| --- | --- |
| 统计增量维护与回退 | 写入或导入新数据后立即查询，核对基础统计与可合并 NDV 随文件生成即可用，不依赖手动 `ANALYZE`。模拟高级统计缺失或注入过期统计，确认查询与提交均不阻塞，结果完全正确，裁剪仅使用与读视图一致的证据。 |
| 去相关与受控 CTE 物化 | 执行含关联子查询的查询，核对改写为集合化 Join 并与参考结果一致。构造单次引用与多次引用 CTE（含易变函数），验证单次引用允许下推、多次引用按物化策略只求值一次，且物化缓冲超预算时可 Spill、最后消费方结束后可提前回收。 |
| Runtime Filter 与动态 TopN | 对事实表与高选择率维度表执行内连接和外连接，对比开关 Runtime Filter 时的结果一致、文件/Part 跳过数增加，且外连接未误过滤保留侧。执行按时间倒序 `LIMIT N`，核对动态阈值提前跳过后续文件且结果与全扫一致。 |
| 压缩态穿透与回退观测 | 覆盖 `BitPacked`、`Rle`、`Dictionary`、`StringView`、`Fsst`、`Constant`、`Gathered` 与 `Selection` 叠加及 NULL 边界，将压缩态路径与强制 `Flat` 路径逐行比对等价。核对慢路径回退计数器仅在未特化路径递增、快路径无回退，物化算子不长期持有共享缓存块 pin，并对照基准确认净收益。 |
| 重算子 Spill 与统一 Pipeline | 约束内存预算，分别验证 Hash Join、高基数 Hash Aggregation/`DISTINCT`、Sort、Window 大分区页式缓冲与 Materialized CTE 触发可控 Spill 且结果正确，大 `N` 的 TopN 退化为外排，禁用窗口落盘或不可落盘单帧超预算时明确报错。核对主键点查与外部批量写入均经统一 Pipeline 执行并完整记录取消、内存与指标。 |
| 外部文件与 Arrow 互操作 | 扫描外部裸 Vortex、Parquet、CSV、JSON/NDJSON 与 Arrow IPC 文件，验证 Parquet 列裁剪、Row Group 与 Runtime Filter 裁剪及并行扫描结果正确，且所有外部裸文件均绕过原生共享块缓存。通过 `INSERT ... SELECT` 导入原生表并原子提交；在显式事务中取消已受理的 `COPY TO` 导出，确认尽力清理未完成外部文件，且所在显式事务进入 `Failed` 并整笔回滚（不留部分库内修改）。模拟读取期间外部文件被截断或改坏，确认明确报错。对支持类型执行 Arrow 内存边界往返测试，核对定义、值与 NULL。 |

### Object-Native MetaStore 与服务层验收场景

| 场景 | 操作与预期结果 |
| --- | --- |
| Store Contract（C1–C9）、Fail-Closed 与缓存重建 | 在 S3 兼容存储、耐久 `file://` 与 `mem://` 上运行 C1–C9 正/负例测试（`probe_conditional_writes` 拦截忽略条件后端，`file://` 随机 `SIGKILL` 保持已返回写）。清空本地缓存后重开表，确认内存 `TableState` 与定义从 Head Log + Checkpoint Pack 无损重建。破坏单表对象或注入未知 `format`/`features`/Action，仅隔离该表而不影响健康表与 `system` 实时视图；破坏 `catalog/` 注册表则拒绝启动。 |
| 租约 Fencing、预算治理与三段式 GC | 验证 Head `lease` generation 绝对 Fencing 旧写者、慢加载持续续约与同身份重启防抖。验证 Head Log/Checkpoint/Mem-tier 内存与 I/O 计入 Runtime 预算。验证日志低于 `floor` 满 10 min 清理（配 `floor_checkpoint` BLAKE3 校验）、退役文件满 `T + T/12` 按名删（配 `commit` Pin 本地缓存提前释放）及孤儿经 `RetireFiles` 回收，且读者全程零写入。 |
| 跨协议一致、并发模型与流控 | 分别经 BrewTap 和 PG Wire 对相同初始状态执行相同查询、预备语句和事务，核对结果、错误类别与状态机一致。验证 PG Wire 有序 Pipelining 正确保序返回，BrewTap 严格单在途并拒绝同连接并发请求；核对客户端指定与服务端生成的 `Query ID`、连接/会话同号但生命周期分离、`Query` 输入 Schema 与 `Execute` 契约复用、多语句与外部流式输入加 `RETURNING` 前置拒绝，以及单块上限和有界缓冲 TCP 背压（无协议 Credit 或逐块 ACK）。 |
| 跨连接取消与失败事务提交 | 跨连接按权限精确取消指定 `Query ID`，确认取消受理与原请求终态分离。在 BrewTap 流式上传中途分别由客户端发 `Cancel` 和服务端发 `StopInput`，核对限时限量清理在途数据后保留连接与会话，边界不可判定时关闭连接。在显式事务 `Failed` 状态发送 `COMMIT`，核对 BrewTap 返回未提交错误与 `Idle`/`Aborted`，PG Wire 返回 `ROLLBACK` 标签。 |
| 认证、TLS 默认策略与优雅停机 | 验证 SCRAM-SHA-256 与 API Token 认证、非回环接入及 API Token 默认强制 TLS 策略、普通账号与管理员固定边界（无逐项 `GRANT`/RBAC）及未认证连接不占 Engine 会话。核对 Ops HTTP 严格只读且指标与 `system` 同源。在途查询与已进入提交的写入并发执行时发送停机信号，确认拒绝新连接、Readiness 立即失效、已开始提交完成判定与持久化后再退出。 |

### 事务管理验收场景

| 场景 | 操作与预期结果 |
| --- | --- |
| Cellar 单表原子性与跨表 2PC（不承诺跨表 SI） | 不启动 SQL 引擎直接通过 Cellar 验证单表 Head CAS 原子提交与读依赖写可串行化（I12）；对两张表执行跨表 2PC（`intent` → `Prepare` → `decision` → `Resolve` → 先删 `intent` 后删 `decision`），在各阶段注入崩溃与接管，核对两表严格全有或全无生效（I6），并确认接口与文档明确不承诺跨表原子快照隔离。 |
| SQL 联合 DDL 与 DML | 在同一 SQL 事务内组合执行 Catalog DDL 与 Cellar DML，经 `CommitParticipant` 协同提交、回滚或在提交前后注入崩溃，验证 `catalog/` 注册表与受影响表 Head Log 严格一致。 |
| 按库快照与读己之写 | 显式事务先读库 A。另一会话先后向 A 和 B 提交追加。原事务再次读 A 看不到新行，首次读 B 能看到新行。在 A 内更正已有行，点查与扫描均只返回更正后的版本，其他会话仍见旧值。提交后新快照看到更正。 |
| 批量 API 与显式事务隔离 | 验证客户端结构化批量 API 单次请求作为一笔独立事务跨多批原子提交或回滚，且不加入或跨请求复用普通 SQL 的 `BEGIN` 显式事务；普通 SQL 显式事务可跨多条请求共享同一快照与提交。 |
| 单一持久写库 | 从 A 读入 B 并修改 B 的另一 Schema，确认能原子提交。另起事务修改临时表并写入 B，再尝试在 A 执行 DDL。确认 DDL 未生效，B 和临时表的本次变更均回滚。 |
| 行级冲突与唯一键 | 两个会话分别用 SQL 和批量入口更新同一行的不同列。保持首笔写入占用，第二笔应立即报冲突。改写不同行时两笔均可提交。并发 Upsert 同一新键时最多一笔提交，冲突方不自动重放。 |
| 定义版本校验 | 分别在旧快照下读表或暂存写入，再由其他事务新增可空列并提交。旧读者可继续，旧定义写入须失败。换成仅执行 Compaction，确认布局变化本身不会导致写冲突。 |
| 失败与提前回收 | 显式事务写入后触发绑定错误或取消执行。保持连接空闲，确认引擎已启动回滚，并在安全时释放写入占用及快照，普通 SQL 仍被拒绝。分别以 `ROLLBACK` 和 `COMMIT` 结束，均回到 `Idle`，后者明确报告未提交。 |
| 提交与应答 | 在持久提交后、发布前暂停，新快照应看不到该笔变更。此时模拟崩溃，恢复后目录和数据完整生效一次。另在发布后丢弃应答并断连，确认没有撤销或重放提交。 |
| 组提交（`Writer::prepare_group`） | 空闲时单笔提交立即发出 Head CAS 不等凑批；在途 CAS 期间到达的多笔独立写入折叠进下一次 Head CAS，互斥写入由守卫准确拦截。 |

### 原生库验收场景

| 场景 | 操作与预期结果 |
| --- | --- |
| 批量主键写入 | 从相同初始状态分别用普通 SQL 和客户端批量 API（SQL 写入语句加外部批次流）执行相同的追加和按主键更正。更正批次混合已有和缺失的主键，不传物理位置。核对命中行的更正值，确认未命中时只有 Upsert 插入。比较类型转换结果、约束错误、冲突处理及提交或回滚后的表内容。让最后一批违反约束，确认先前批次也未发布。 |
| 快照与回收 | 保留报表 A 的初始快照，将金额列改名并更正第一笔订单，提交后运行 GC。报表 A 仍按原列名读到 100、50 元，新查询按新列名读到 80、50 元。检查旧资源只在全部回收条件满足后释放。 |
| 并发整理 | 在 Compaction 选定输入后、发布前，依次提交看板示例中的更正和追加。发布前后分别核对报表 A 和新查询。前者始终读到 100、50 元，后者均读到 80、50、20 元，每个主键只出现一次。 |
| 崩溃恢复与 Mem-tier I16 | 同一事务建表并写入。在数据文件或 Mem-tier 缓冲写出但 Head CAS 尚未落地时终止进程，重开表无未提交数据、孤儿文件由后续扫描经 `RetireFiles` 回收。确认后立即终止则从 Head Log + Checkpoint Pack 精确恢复全部定义与数据。在 Mem-tier Seal/Checkpoint 下沉（单记录注册快照 + 清除 Shadow，不变量 I16）、原地 Compaction 与 Checkpoint Pack 生成期间注入崩溃，确认每笔已确认写入恰好出现一次。 |
| 不确定写与提交结果未知 | 在 Head CAS 注入断连/5xx/`412` 故障（分别覆盖底层实际落地与未落地），核对经 `PreparedAttempt` 从 Head 裁决、未确认 `rejected` 前绝不发新 attempt；无法判定时返 `CommitOutcomeUnknown`，写节点阻塞目录读最多 `READ_BACK_WAIT = 1 min` 并在后台经新租约代际接管收敛，独立健康表继续服务。 |

### Cellar 表格式与演进验收场景

| 场景 | 操作与预期结果 |
| --- | --- |
| 版本入口与缓存 | 同库两表一起更新，清空缓存并注入过期统计，核对按库版本解析的结果与从受保护入口直接扫描一致。留下未提交文件，确认不影响最新版本选择。 |
| 事务私有写入 | 同一事务多次写入并提前 Flush，检查本事务可读、其他连接不可见。并行任务写入重复主键须触发约束检查。分别回滚、提交，核对整笔结果与文件归属。改变每次事务的批数和大小，记录吞吐、提交尾延迟、可查询时间和生成的文件数。 |
| Vortex 与可见性 | 对声明支持的布局和编码，用参考实现与自研 Reader、Writer 交叉读写。覆盖末尾不足一个 Part、整段与部分删除，核对谓词下推和延迟取列与完整可见行扫描等价。 |
| 批量定位和取列 | 混合重复键、缺失键、删除和私有更正，核对映射及列值。整理前后对新旧快照分别比较主键点查和扫描，删除的键不能因旧 SST 重新出现。 |
| 并发搬迁、原地 Compaction 与独立 Index Compaction | 无主键表写入两条相同的行，Data Compaction 期间只删除其中一条，确认剩余一条；验证水平原地 `ReplaceFiles`、垂直全量 Rewrite（64 个键 DV 触发）与手动 `REWRITE` 复用 Data Compaction。独立执行主键 LSM-SST Index Compaction（`ReplacePkSstRuns`），确认 `.vortex` 写字节为 `0`、旧视图在保留窗口 `T` 内仍可读、旧 SST 满 `T + T/12` 方经 GC 回收。 |
| 分区路由与全表主键 | 按事件日分区，用独立事件 ID 作主键，跨日重复插入须失败。只按 ID 更正时间跨日，验证新旧快照分别只见一行。将分区从天改为小时，比较裁剪与全扫结果。 |
| TTL 发布与回收 | 覆盖未分区表、整分区和部分行过期。分批清理期间并发追加已到期行并更正旧行至保留期内。验证清理前仍占用主键，每批发布后新快照的点查与扫描一致，未选中的追加和更正后的有效行不被误删。旧快照释放前保留所需对象。 |
| 列身份和类型 | 加列时补 1，将写入默认值改为 2。手动重写前后检查旧行仍为 1，新写入省略该列时为 2，显式 NULL 不变。改名后验证值不变，删除并同名重建不能读回旧值。验证普通整数安全扩宽和依赖不兼容时拒绝发布。 |
| 排序规则演进 | 更换排序键后保留原文件，验证所有新文件符合新顺序。选取部分旧文件整理，核对文件排序属性、全局排序查询和主键定位，确认未选文件无需改写。 |
| 格式兼容性与协议模型检验 | 模拟未知 `format`、未知 `features` 或未知 Protobuf Action，核对全部 Fail-Closed 拒绝；对 I1–I16 执行 Stateright 风格正例 + 负例对照模型检验与 Trace 回放，确认移除任一安全护栏均确定性触发对应违例。 |

### 内存、缓存与 I/O 验收场景

| 场景 | 操作与预期结果 |
| --- | --- |
| 预留、分配与扩容 | 预留 4 MiB 并全部分配，确认可用额度只减少 4 MiB。尝试扩至 6 MiB，先拒绝再批准补充的 2 MiB。核对拒绝后占用仍为 4 MiB，获批并扩容后为 6 MiB，释放后额度恢复。 |
| 独占缓冲区移交 | 将独占缓冲区从 A 移交给 B。先让 B 的额度不足，确认 A 仍持有缓冲区并承担全部占用。再让 B 的额度充足，确认所有权和计费一起转给 B。两次操作期间 Engine 总占用均保持不变。 |
| 后端能力 | 分别用路径和 URI 打开同一本地文件，核对读取结果。分别模拟缺少所需读、写或持久化能力，确认请求被拒绝，文件未创建、截断或改写。 |
| 块身份与同路径替换 | 在不同库、同库不同文件和同一文件不同物理版本中使用相同块号、不同内容。在旧读请求完成前，替换原生库同一路径下的文件。核对旧查询和迟到的读取结果仍属旧版，新读视图只读新版。分别检查缓存命中和淘汰重读，确认没有串库、串文件或串版本，旧文件满足全部回收条件后才释放。 |
| 冷热扫描与读放大 | 固定数据和查询，分别清空和预热共享块缓存。核对结果一致、命中时无对应后端读取。记录吞吐和延迟，按每次扫描计算读放大（后端实际读取字节数除以逻辑请求读取字节数）。另触发 Spill 和 Cellar 私有文件写出，确认这些操作均绕过共享块缓存，仍计入 I/O 和内存预算。 |
| 观测范围与开销 | 在可重复的负载下，对照按库和用途的统计、查询汇总与单次请求追踪。核对请求数与字节数、缓存命中、后端传输量、排队与执行耗时，并核对注入的错误与取消次数。比较关闭观测、默认汇总和开启追踪时的吞吐与延迟。 |
| 阻塞挂起、唤醒与并行度上限 | 仅用一个计算线程，分别制造慢 I/O 未命中读取、慢外部流式输入等待与慢客户端输出背压等待，确认阻塞 Task 挂起并让出工作线程使其他就绪查询优先完成；放行后各仅恢复一次且无遗漏或重复，完成与挂起竞态不丢唤醒。并发提交多条重查询，核对活跃工作线程不超过并行度上限。 |
| 共享缓存块 | 查询 A 对同一个 8 MiB 缓存块固定两次，查询 B 固定一次。该块在 Engine 只占 8 MiB，A、B 的固定量各为 8 MiB。A 依次解除固定，固定量先保持 8 MiB 再降至 0，B 仍可读取。B 解除固定后该块可淘汰，实际释放时才归还 8 MiB。 |
| 跨查询回收与持续提交 | 持续写入并分时段记录成功提交数。限制可用额度，让查询 A 的申请触发查询 B 的算子在安全点执行 Spill。记录 B 归还额度和 A 获批的时点，确认 B 实际归还的额度足以补足缺口后 A 才获批，两个查询结果正确，提交持续推进。再让回收量不足，确认申请在有限时间内受到限流或被拒绝，已提交数据完整。 |
| 空闲额度与查询竞争 | 让大查询单独运行，记录借用的空闲额度、等待时间和已处理行数。待其借用后，持续发起短查询并并发写入，形成内存竞争。确认大查询超出当前份额时扩容受限并参与回收。分时段核对两类查询的等待时间，检查大查询已处理行数、短查询完成数和成功提交数均持续增长。 |
| 内存与 I/O 竞争 | 在多个挂载库并发预读和写入，分别耗尽可用内存或 I/O 并发额度。核对两项均满足时才发起请求，等待期间没有长期占用另一项。持续施压，确认先收缩预读，再向上游施加背压，排队和并发量均有界。检查并发度得到调整，计入 I/O 缓冲区后受控内存仍在 Engine 总预算内，提交、Flush 和必要回收均持续推进。 |
| 取消与临时 I/O 失败 | 让底层延迟完成一次 Spill 写入，在写入期间取消查询。确认底层停止访问前文件句柄仍有效，缓冲区仍计费，未提前解除固定、释放或复用。确认迟到的完成通知不会重新执行已取消的任务。另一次注入临时文件写入错误。每次查询退出后，确认其预留、执行内存和固定量均归零，临时文件已删除，其他查询仍可读取共享块，后续申请可复用已归还的额度。 |

### 系统表与诊断日志验收场景

| 场景 | 操作与预期结果 |
| --- | --- |
| 统一查询 | 按三级名称查询 `system` 视图，核对目录项、配置值和指标，检查实时状态的采样时点。将实时快照与历史做 Join、过滤、投影和聚合，核对结果并检查计划复用 PhysicalTableScan。尝试改写或卸载 `system`，均应被拒绝。 |
| 跨会话与角色隔离 | 同一普通账号从另一会话取得运行中查询的 Query ID，完成后按该 ID 查到摘要。分别关闭和开启详细采集，核对只有后者生成 Profile。换用另一普通账号，确认无法查看前者的敏感 SQL、参数与详细 Profile，也无法取消其查询；管理员账号可跨账号查看并取消，直接访问底层函数和内部表均无法绕过该隔离。 |
| 查询剖析与 `EXPLAIN` 体系 | 核对 `EXPLAIN` 静态输出计划且不触发执行；执行 `EXPLAIN ANALYZE` 仅运行一次，并核对其实际执行计划及墙钟耗时、分段 CPU、等待分类和算子自身耗时指标与 `system` 事后详细 Profile 完全一致。开启按需区间记录时，核对导出的 Task 与 OS 线程运行区间可供外部 `perf` 离线归因。 |
| 诊断日志异步写入与过载 | 暂停 System Log Writer，提交用户写入并用新读视图确认数据可见、对应历史尚不可见。混合执行普通查询、慢查询和失败查询，直到缓冲区溢出。恢复日志写入后，按 Query ID 核对已提交历史和丢弃数，确认缺口有提示、慢查询与失败摘要优先保留，写日志和清理未递归产生日志。 |
| 重启与故障隔离 | 确认新建历史表使用原生库默认的 TableStorage。在一个批次已提交、另一个尚待写入时强制终止进程。模拟默认存储变化后重启，确认按原存储标识和位置读回已提交记录，待写入批次允许丢失。另模拟仅诊断历史无法打开，确认服务提示历史不可用，用户库可读写，实时系统表可查。 |
| 保留与安全回收 | 保持一个历史读视图，分别触发到期和超预算清理。核对新视图中到期记录已移除，提前清理时旧明细先于最早摘要移除。旧视图仍可读，满足回收条件后才释放空间，未配置保留策略的用户表不受影响。 |

### 单机性能目标与评测口径

**与[产品定位与设计目标（L0）](goal.md)一致，在相同硬件、数据和测试条件下，TPC-H、ClickBench 与 AI Agent 查询集三个完整套件各自对标固定版本 DuckDB 的单机查询性能几何平均达到至少 10 倍（≥10×）是正式设计目标（尚未实测验证）。**

- 固定双方版本、配置、数据和完整查询集。在同一台机器上使用相同的 CPU、内存和 I/O 预算，统一查询语义、计时边界、预热和重复次数。按冷热状态和并发度分别对照，先核验结果正确性。
- 每题用 DuckDB 耗时中位数除以 BrewDB 耗时中位数。TPC-H、ClickBench 和 Agent 查询集各自对全部逐题比值取几何平均，分别要求 ≥10×。保留逐题样本、中位数、四分位距和失败记录，不得挑题。任一题失败或结果不符，该套件不能判为达标。
- Agent 混合负载须固定写入压力和数据可见性要求，对照相同的可见数据。另报持续摄取吞吐量、写入和查询延迟的 P95 与 P99，吞吐量与延迟分别评价。

**相对原 `main` 的零回归约束独立生效。** 固定 BrewDB 原 `main` 基线提交和候选提交，使用默认生产配置，在相同硬件、数据和测试条件下分别进行单线程和多线程测试。对 TPC-H、ClickBench 的每道查询交替运行基线和候选版本，保留样本、失败记录、中位数和四分位距。任何单题可重复的性能回退都不能用总分或几何平均抵消，噪声尚未排除的结果标为待验证。
