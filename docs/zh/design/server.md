# BrewDB 服务层、协议栈（BrewTap V1 / PG Wire）、认证授权与 `system` 可观测性详细设计

中文 · [English](../../en/design/server.md)

> **架构基线**　BrewDB 第一阶段以单机独立数据库服务形态运行，底层统一运行在对象存储原生（Object-Native）Cellar 底座之上（零外部元数据数据库与外部协调服务）。服务层（Layer 4：`brew-engine`、`brew-tap`、`brew-pgwire`、`brew-server`、`brewdb`、`brewtap`）将异步网络 I/O 与同步计算执行严格隔离：BrewTap V1 坚持单会话单在途与有界缓冲 TCP 背压（不引入协议级 Credit 或逐块 ACK），PG Wire v3 覆盖 Simple/Extended Query 与有序 Pipelining（首版暂缓 PG `COPY` 线协议流，批量导入导出走 SQL `COPY FROM/TO`），授权层在统一可插拔 `Authorizer` 契约下默认落地 Phase 1 固定两级策略（普通账号 vs 管理员）并完整定义 **RBAC 方案 B** 目标模型与平滑切换路径。单表事务经单次 Head CAS 满足 ACID 与可串行化（I12）；跨表事务经 2PC 保证**写侧原子提交（全有或全无，I6）**，**不提供跨表原子快照隔离**。

本文是 BrewDB 重写项目的第七份、也是第一阶段最后一份子系统详细设计文档，承接[产品定位与设计目标（L0）](../arch/goal.md)与[总体架构（L1）](../arch/architecture.md)第 1、3、5、7、8、9 节，并与[Cargo Workspace、Crate 拓扑与基础契约](workspace.md)、[Runtime 与 Pipeline](runtime.md)、[向量引擎与函数体系](vector-engine.md)、[MetaStore 与事务](metastore-txn.md)、[Cellar 存储引擎](cellar.md)及[查询引擎与外部格式](query-engine.md)保持 100% 契约一致。

## 1. 服务层总体架构、Crate 边界与部署演进

### 1.1 Layer 4 Crate 职责划分与依赖护栏

严格沿用 [workspace.md](workspace.md) 已定稿的 Layer 4 Crate 划分（共 4 个库 Crate 与 2 个二进制入口，不再额外拆分协议通用库或独立 CLI 包装 Crate）：

| Crate | 类型 | 直接内部依赖 | 核心职责边界 | 严禁越界行为 |
| --- | --- | --- | --- | --- |
| `brew-engine` | `lib` | 装配 Layer 0–3 全部内核 Crate（`brew-common` 至 `brew-formats`） | 单机 `Engine` 生命周期、按目标 `location`（`s3://`/`gs://`/`az://`/`file://`/`mem://`）装配统一对象原生 Cellar、`DatabaseManager`（按需开库/复用与只读 `system` 库）、`Session` 与预备语句 3 级复用/失效、事务控制与取消传播、`Authenticator` 与可插拔 `Authorizer`（Phase 1 两级策略 + 目标 RBAC 方案 B）、`system` 虚拟表与异步 `System Log Writer`、审计事件分发 | 严禁依赖网络监听、TLS 传输或任何具体线协议（`brew-tap`、`brew-pgwire`、`brew-server`） |
| `brew-tap` | `lib` | `brew-common`, `brew-vector` | BrewTap V1 二进制帧编解码、列式批次序列化与 Rust 客户端 SDK；默认仅编译协议编解码，启用 Cargo feature `client` 后开启客户端连接与流式写入能力 | 严禁依赖 `brew-engine`、`brew-server`、`brew-pgwire` 或 `brew-runtime`（护栏第 6 条） |
| `brew-pgwire` | `lib` | `brew-common`, `brew-vector` | PostgreSQL Wire Protocol v3 编解码、Simple/Extended Query、有序 Pipelining、`CancelRequest` 状态机、OID 编解码与 `SQLSTATE` 映射（仅服务端使用） | 严禁依赖 `brew-engine`、`brew-server`、`brew-tap` 或 `brew-runtime` |
| `brew-server` | `lib` | `brew-common`, `brew-engine`, `brew-tap`（**仅默认编解码，严禁 `client` feature**）, `brew-pgwire` | 独立轻量 Tokio 网络 Runtime、独立监听端口（BrewTap / PG Wire / 只读 Ops HTTP）、Direct TLS / PG `SSLRequest` / Unix Socket、握手与连接数限流、单帧与有界缓冲背压、请求总时限、信号处理与优雅停机排空 | 严禁启用 `brew-tap/client` feature（护栏第 7 条）；严禁在网络线程中直接执行 SQL 规划、向量化计算或阻塞磁盘 I/O；Ops HTTP 严禁暴露 SQL 执行或写变更入口 |
| `brewdb` | `bin` | `brew-server` | 单机数据库服务主可执行文件：CLI 参数解析、TOML/环境变量配置加载、日志初始化、OS 信号捕获与启动 `brew-server` | 不承载业务状态机或存储/协议逻辑 |
| `brewtap` | `bin` | `brew-common`, `brew-vector`, `brew-tap`（启用 `client` feature） | BrewTap 原生命令行客户端：交互式 SQL REPL、单条/脚本执行、Ctrl-C 跨连接发 BrewTap `Cancel`、批量流式导入与 `EXPLAIN ANALYZE` Profile 渲染 | 严禁依赖 `brew-engine`、`brew-server`、`brew-pgwire` 或 `brew-runtime`（护栏第 6 条） |

### 1.2 单机进程内编排拓扑图

单机服务进程内维持一个 `Engine` 实例，通过有界通道将异步网络域（`brew-server`）与同步计算/I/O 域（`brew-runtime`）彻底解耦，避免长耗时分析算子阻塞网络心跳、连接握手或取消指令派发：

```text
+=============================================================================+
| brewdb (bin) · CLI / Config / Signal / Logger Bootstrap                     |
+======================================+======================================+
                                       v
+=============================================================================+
| brew-server (独立轻量 Tokio 网络域 · 默认 2–4 网络线程)                      |
|  +----------------------+  +----------------------+  +-------------------+  |
|  | BrewTap V1 Listener  |  | PG Wire v3 Listener  |  | Ops HTTP Listener |  |
|  | TCP / Direct TLS 1.3 |  | TCP / SSLRequest TLS |  | (严格只读)        |  |
|  | / Unix Domain Socket |  | Ordered Pipelining   |  | /healthz          |  |
|  | (单会话严格单在途)   |  | CancelRequest 路由   |  | /readyz           |  |
|  +----------+-----------+  +----------+-----------+  | /metrics          |  |
|             | brew-tap(codec)         | brew-pgwire  +---------+---------+  |
|             v                         v                        |            |
|  +----------------------------------------------------+        |            |
|  | Connection Guard / Auth Gate / Bounded Channels    |        |            |
|  | (未认证不占 Session · 通道缓冲计入 PoolBudget)      |        |            |
|  +-------------------------+--------------------------+        |            |
+============================|===================================|============+
                             | 有界请求 / 批次流通道              | 只读快照
                             v                                   v
+=============================================================================+
| brew-engine (单机核心编排层 · 单进程唯一 Engine)                             |
|  +------------------+  +-------------------+  +--------------------------+  |
|  | SessionRegistry  |  | Authenticator &   |  | DatabaseManager          |  |
|  | - SessionId/User |  | Authorizer Trait  |  | - system (只读虚表+历史) |  |
|  | - CancelRegistry |  |   Phase1: TwoTier |  | - AttachedDatabase (按需)|  |
|  | - Prepared Cache |  |   Target: RBAC-B  |  | - catalog/ Name Registry |  |
|  +--------+---------+  +---------+---------+  +------------+-------------+  |
|           |                      |                         |                |
|           +----------------------+-------------------------+                |
|                                  v                                          |
|  +-----------------------------------------------------------------------+  |
|  | Query Engine (brew-parser / brew-planner / brew-exec / brew-formats)  |  |
|  | Transaction Coordinator (brew-txn: 多库只读 / 单持久写库 / 2PC)       |  |
|  | Cellar & MetaStore (brew-cellar / brew-metastore / brew-vortex)       |  |
|  | Async System Log Writer (有界缓冲 · 异步内部事务) & Audit Sink        |  |
|  +----------------------------------+------------------------------------+  |
+=====================================|=======================================+
                                      v
+=============================================================================+
| brew-runtime & brew-pipeline (Layer 0 · 同步计算域 + 异步磁盘/对象存储域)   |
|  WorkerPool (3 级优先级) · MemoryManager (EngineBudget + 8% ReservedHeadroom)|
|  BufferManager (分片 S3-FIFO) · IoManager (io_uring/O_DIRECT) · Metrics     |
+=============================================================================+
```

### 1.3 多实例共享对象存储扩展路径（Phase 2+ 平滑演进）

虽然 Phase 1 聚焦单机服务，但控制面与存储面从首版即基于统一的对象存储原生 `cellar/v1/` 协议（[metastore-txn.md](metastore-txn.md)）构建，**零共享内存外部协调器（零 etcd/ZooKeeper/外部元数据 DB）**，为多实例共享同一 `<location>`（`s3://`/`gs://`/`az://`）奠定直接演进路径：

- **写单元租约单写多读**：每个表（`tables/<slug>-<uuidv7>/leases/writer.json`）或多表消费槽（`leases/consumer-<slot>-<digest>.json`）在同一时刻由唯一写实例持有；切换主写实例通过 `-request.json` 礼让交接与提升 `head.lease` generation 实现绝对 Fencing（不变量 I3），无需任何外部锁服务。
- **只读副本按视图滞后 `S`/`G`/`T` 服务**：只读实例全程对存储**零写入**，通过条件 GET（`If-None-Match`，未变更 304 零 body）以 `S/2` 周期刷新热表 Head，提供有界滞后读（默认 `S = 1 s`）或严格线性读（`S = 0`），并在 `T = 1 h`（扣除 `max(S, G)`）保留窗口内稳定读取历史快照（不变量 I7）。
- **跨节点稳定标识预留**：`system` 视图、诊断历史与审计事件从 Phase 1 即保留 `node_id`、`query_id`（UUIDv7）与稳定 `UUIDv7` 对象标识，所有物理计划与运行状态完全解耦，后续横向扩展为只读副本池、旁路维护节点或多节点 MPP 执行引擎时，上层协议与系统表契约无需破坏性变更。

## 2. Engine、DatabaseManager、Session 与生命周期治理

### 2.1 冷启动序列（确定性 8 步与 Fail-Closed 边界）

`Engine::start(config)` 按以下严格有序的 8 步推进启动；第 1–5 步任意步骤失败立即中止启动（Fail-Closed），进程以非零退出码退出且 `/readyz` 保持不可服务：

| 步骤 | 执行动作 | 失败策略（Fail-Closed / 降级边界） |
| --- | --- | --- |
| **1. 配置加载与静态校验** | 解析默认配置 → TOML 配置文件 → 环境变量 → CLI 参数，校验三级约束（内存水位 `soft < spill < hard <= 0.95`、`vector.chunk_size` 为 `1024` 整数倍、非回环/Token TLS 策略、端口冲突与路径合法性） | 任一校验失败直接拒绝启动并输出明确字段级错误 |
| **2. 初始化 `brew-runtime`** | 创建 `WorkerPool`（物理核数 + 25% 后台配额）、`MemoryManager`（`EngineBudget` 75%–80% 物理内存 + 8% `ReservedHeadroom`）、分片 S3-FIFO `BufferManager`、`FileSystem`、`IoManager`（探测 `O_DIRECT` 与 `io_uring`，受限文件系统告警降级）与进程唯一的 `MetricsRegistry`。发布注册表前，[为五个组件和启用的 Keg 各注册一次](runtime.md#72-运行时指标) | 注册失败、无法分配核心池或数据/Spill 目录能力校验失败直接拒绝启动 |
| **3. 初始化存储后端与 `probe_conditional_writes`** | 按目标 `location`（`s3://`/`gs://`/`az://`/`file://`/`mem://`）构造统一条件写存储后端，执行 **`probe_conditional_writes`** 强制验证 Store Contract C1–C3（拦截静默忽略 `If-None-Match` / `If-Match` 的伪兼容后端） | 探针失败或不可达立即拒绝启动，严禁绕过条件写护栏 |
| **4. 打开 `catalog/` Name Registry Head Log** | 冷开 `<location>/cellar/v1/catalog/`（若为全新空目录按配置初始化），校验 `head.format`/`head.features`、Checkpoint Pack BLAKE3 与日志完整性，重建库注册表、对象依赖与认证授权元数据 | **`catalog/` 损坏或遇未知 `format`/`features`/Action 严格 Fail-Closed 拒绝启动（I11）** |
| **5. 装配 `system` 库、内置函数、安全状态与诊断日志** | 由 `DatabaseManager` 初始化保留只读 `system` 库；调用 `brew_functions::register_builtins` 一次性将全部内置函数注册进 `system` Catalog（无独立 `FunctionRegistry`）；装载 `Authenticator` 凭据快照与 `Authorizer` 实例（Phase 1 `TwoTierAuthorizer` 或目标 `RbacPlanBAuthorizer`）；启动 `System Log Writer` 并按持久化 ID 重开诊断历史表 | 内置函数或认证状态加载失败拒绝启动；**仅当故障严格局限于 `system` 诊断历史表打开时允许降级启动**（明确告警标记历史不可用，用户库与实时 `system` 视图照常服务） |
| **6. 扫描并收敛未决跨表 2PC 事务** | 扫描 `<location>/cellar/v1/transactions/` 下残留的未决 `intent`/`decision`：已存在 `decision` 则驱动各参与表完成 `Resolve` 后先删 `intent` 再删 `decision`；已超 `60 s` 协调者截止时限或参与表租约已推进则以 `create-if-absent` 写 `Abort` 决策并推动清理 | 后台/启动收敛保护参与表免受永久 `Prepare` Cutoff Cap 阻塞；单表损坏仅隔离该表而不阻塞其他健康表 |
| **7. 按需开库与后台维护调度注册** | `DatabaseManager` 仅注册已发现挂载库元信息，**启动时不预开全部用户库与表**；按需打开或热表挂载后，启动表级写单元租约获取与每 `10 s`（`1/3` 租期）续约任务（同身份重启立即接管防抖）、后台 Head Log 封批/Checkpoint、Data/Index Compaction、TTL 与三段式 GC 调度 | 单表对象损坏、缺块或未知特性按表精准 Fail-Closed 隔离，不影响其他健康表与 `system` 实时查询 |
| **8. 启动协议监听与就绪切换** | 按配置依次绑定 BrewTap V1、PG Wire v3 与只读 Ops HTTP 监听端口（加载 TLS 证书与密钥），全部绑定成功后原子置 `readiness = Ready`，`/readyz` 返回 `200 OK` | 任一已启用端口绑定或 TLS 证书校验失败则回滚已开句柄并拒绝启动 |

### 2.2 优雅停机序列（确定性 6 步与零状态泄露）

收到 `SIGTERM` / `SIGINT`（或内部停机指令）后，`brew-server` 与 `brew-engine` 严格按以下 6 步顺序停机，确保**已进入提交阶段的事务绝不半途腰斩、活跃资源零残留**：

```mermaid
sequenceDiagram
    autonumber
    participant OS as OS Signal (SIGTERM/SIGINT)
    participant Srv as brew-server (Listeners & Ops)
    participant Eng as brew-engine (Session & Txn)
    participant Rt as brew-runtime & SpillManager
    participant Cel as brew-cellar & brew-metastore

    OS->>Srv: SIGTERM / SIGINT
    Srv->>Srv: 1. /readyz -> 503 Not Ready；停止 accept 新连接
    Srv->>Eng: 2. 进入 shutdown_grace_period_ms (默认 30 s) 排空在途请求
    Note over Eng: 拒绝新语句入队；已提交/可快速完成的读与写自然收尾
    alt 宽限期满仍有未进入 Committing 的活跃查询/未提交事务
        Eng->>Rt: 3. 广播 CancelToken 取消所有可中止任务并中止未提交事务
        Rt-->>Eng: 等待所有可中止任务 inflight_io == 0 并归还 WorkerLease
    end
    Eng->>Cel: 4. 等待全部已进入 Committing 的 Head CAS / 2PC 完成判定与持久化
    Note over Cel: 若遇 CommitOutcomeUnknown 记录结构化告警，绝不伪报已回滚
    Eng->>Cel: 5. 撤回未完成 -request.json；刷新已受理写并礼让移交/释放写单元租约；最多等 10 s 自中止取消的分片上传
    Eng->>Rt: 6. 冲刷 System Log & Audit 尾批；校验 MemoryReservation==0 & Spill 临时文件==0；关闭 WorkerPool / IoManager / Store 句柄
    Srv-->>OS: 进程退出 (exit 0)
```

六步停机硬不变量：
1. **立即摘除流量**：收到停机信号瞬间原子翻转 `/readyz` 为 `503 Service Unavailable` 并关闭监听 `accept`，使负载均衡器停止导流。
2. **在途排空与取消分界**：宽限期内允许活跃查询自然完成并拒绝同连接发起新查询；宽限期满后，对尚未进入 `Committing` 的查询与空闲/活跃显式事务触发 `CancelToken` 并执行回滚。
3. **提交不可中断与不伪报回滚**：已进入 `TxnState::Committing`（正在执行 Head CAS 或跨表 2PC `Decide`/`Resolve`）的事务不受普通取消打断，停机序列必须等待其完成判定与持久化（上限受 `shutdown_commit_wait_ms` 约束）；若因远端存储故障陷入 `CommitOutcomeUnknown`，明确写入日志与响应，**严禁将其按已回滚处理**。
4. **租约礼让与分片自中止**：所有已受理写落盘后，撤回本进程发出的 `-request.json`，对当前持有的表/消费槽写单元租约优先回应挂起的交接请求或优雅释放；同时按 [cellar.md](cellar.md) 第 6.2 节最多等待 **10 s** 让本进程已取消的分片上传完成自中止，减少孤儿残留。
5. **账本与临时文件零残留**：停机前冲刷有界审计与诊断缓冲，随后校验全部 `QueryBudget`、`MemoryReservation`、`BufferPin`/`CachedBlockPin` 计数归零且 `SpillManager` 私有临时目录无残留文件。

### 2.3 `Session` 状态模型、并发准入与全链路取消传播

一条客户端长连接对应一个 `Session`，**共用稳定编号（`SessionId: u64`）但生命周期分离**：连接断开立即触发未进入提交阶段的查询取消与未提交显式事务回滚，而已进入 `Committing` 的底层事务由 Engine 托管继续完成判定与收尾。

```rust
pub struct SessionState {
    pub session_id: SessionId,
    pub protocol: ProtocolKind,                    // BrewTapV1 | PgWireV3
    pub principal: AuthenticatedPrincipal,         // UserId, username, auth_method, peer_addr, authz_snapshot
    pub current_db: DatabaseId,
    pub search_path: Vec<(DatabaseId, SchemaId)>,  // 首项决定默认库/Schema 与未限定 CREATE TABLE 目标
    pub temp_catalog: TempCatalog,                 // 会话私有临时表，随会话销毁释放、不持久
    pub settings: SessionConfigOverrides,          // 会话级覆盖（view_lag_ms, query_timeout_ms, profile_mode 等）
    pub txn_ctx: TransactionContext,               // brew-txn: Idle | InTransaction | Failed
    pub prepared: PreparedStatementStore,          // 3 级计划缓存（AST / Bound LogicalPlan / PhysicalPlan）
    pub active_query: Option<ActiveQueryHandle>,   // 当前在途 QueryId + CancelToken + QueryBudget + CommitPin
    pub pg_backend_key: Option<(i32, i32)>,        // PG Wire CancelRequest 校验密钥
}
```

关键执行与资源治理契约：

1. **未认证零 Engine 资源占用**：TCP/TLS 握手与身份认证完全在 `brew-server` 的连接准入门控中推进；在 `Authenticator` 返回合法 `AuthenticatedPrincipal` 前，**严禁创建 `Session`、注册 `QueryBudget` 或占用 `WorkerPool` 线程**，以有限 `max_unauthenticated_connections` 与 `auth_handshake_timeout_ms` 抵御连接洪泛。
2. **基础并发准入与 `QueryBudget` 绑定**：Phase 1 按 L1 定位延后复杂多级排队调度器，实行确定性基础准入护栏：`max_sessions`（最大并发已认证会话）、`max_concurrent_queries`（全局并发执行查询上限）与 `query_memory_limit_bytes`（单查询 `QueryBudget` 软/硬上限，动态隶属 `EngineBudget`）。每条查询启动时创建独立 `QueryContext`，绑定唯一 `QueryId`、`QueryBudget`、`CancelToken`、`QueryProfiler` 及各访问表的 Cellar `commit` Pin。
3. **全链路 `< 100 ms` 取消传播**：取消来源包含 5 类——① BrewTap 同连接/跨连接 `Cancel(query_id)`；② PG Wire `CancelRequest(pid, secret_key)`；③ 客户端 TCP 断连（EOF/RST）；④ 请求总时限 `query_timeout_ms`（覆盖准入、执行与数据传输）；⑤ 服务优雅停机宽限到期。任一触发源原子置位对应 `QueryId` 的 `CancelToken`（`Relaxed` 读高频检查），并同步：
   - 唤醒挂起在 `WaitCause::{SlowIo, ExternalInput, OutputBackpressure}` 的全部 `PipelineTask` 使其直接收敛至 `Done`；
   - 对可中止的在途 I/O 调用 `IoManager::cancel_io(token)`；
   - 各 `PipelineTask` 退出并确认 `inflight_io == 0` 后，按 RAII 确定性归还 `WorkerLease`、释放 `BufferPin`/`CachedBlockPin`、归零 `MemoryReservation`、删除 `SpillManager` 临时文件并解除 Cellar `commit` Pin（目标端到端释放延迟 **`< 100 ms`**）。
4. **跨连接取消授权与终态解耦**：`CancelRegistry` 按 `QueryId` 索引活跃查询的 `(owner_user_id, CancelToken)`。发起跨连接取消前经 `Authorizer` 校验（普通用户仅可取消自身 `UserId` 的查询，具备 `CANCEL_ANY` / 管理员权限可取消任意查询）；**取消请求受理仅确认信号已投递，与原请求的终态严格解耦**（原请求仍在其原连接上按实际进展返回 `Cancelled`、`Completed`、`Committed` 或 `Error`）。

### 2.4 事务与一致性对外契约

服务层通过 BrewTap V1、PG Wire 与 SQL 文档向客户端显式暴露并严格执行以下四条一致性契约（与 [metastore-txn.md](metastore-txn.md) 第 7 节和 [query-engine.md](query-engine.md) 第 6.4 节 100% 一致）：

| 语义维度 | 对外正式契约 | 协议错误与行为约束 |
| --- | --- | --- |
| **单表事务** | 完整 ACID + 读己之写 + **读依赖写可串行化（不变量 I12）**；单表变更折叠为 1 条原子 Head Log 记录，单次 Head CAS 严格定序 | 读依赖写冲突按 `dml_conflict_max_retries` 自动重试（仅自动提交且无不可重放副作用），否则返回 `WriteConflict` |
| **跨表事务（`BEGIN ... COMMIT`）** | 经 `transactions/<id>/{intent,decision}` 2PC 保证**写侧原子提交（全有或全无，不变量 I6）**；**明确不提供跨表原子快照隔离（No cross-table atomic snapshot isolation）** | 并发读者可能短暂看到表 A 已 `Resolve` 而表 B 仍为旧版；严禁在任何 API 注释或错误文案中承诺跨表快照隔离；仍维持单持久写库 / 多库只读边界 |
| **批量 API vs 显式 SQL 事务** | BrewTap 结构化批量流单次请求固定对应**一笔独立原子事务**，不跨请求加入显式 `BEGIN` 事务；普通 SQL 会话可跨多条请求共享显式事务 | 显式事务下任一已受理 SQL（含 `COPY TO`）失败或取消即进入 `Failed`，拒绝后续普通 SQL 直至 `ROLLBACK` 或 `COMMIT`（后者明确回报未提交） |
| **提交结果未知（`CommitOutcomeUnknown`）** | 当 Head CAS 遇存储超时/断连陷入 `unresolved`，或跨表 2PC 读回 `decision` 时 `intent` 已消失，**严禁伪报已回滚或静默重发新 attempt** | 返回结构化错误：`ErrorKind::CommitOutcomeUnknown`（`retryable = false`），必须附带 **`txn_id`**、受影响 `table_ids`、`attempt_id` 与核查指引；写节点对受影响表目录读最多阻塞 **`READ_BACK_WAIT = 1 min`** 并在后台经新租约代际接管收敛，客户端必须通过业务主键/幂等查询核实后再决定是否重试 |

## 3. BrewTap V1 原生客户端协议（`brew-tap` 与 `brewtap` CLI）

> **命名与 L1 边界声明**：协议唯一正式名称为 **BrewTap**（小写 `brewtap`）。严格遵守 L1（[architecture.md](../arch/architecture.md) 第 1 节）已裁定边界：BrewTap V1 实行**单会话严格单在途请求**（不做 SQL Pipelining 或单连接多路复用），且流控采用**单块大小上限 + 纳入 `MemoryManager` 预算的有界缓冲 + TCP 背压**（**不引入协议级 Credit 或逐块 ACK**）。

### 3.1 传输安全、单在途并发模型与请求约束

1. **传输通道**：支持原生 TCP、**Direct TLS 1.3**（连接建立即直接 TLS 握手，无明文升级往返）以及同机 **Unix Domain Socket**（UDS）。**非回环地址监听或启用 API Token 认证时默认强制开启 TLS**（`require_tls_non_loopback = true`），仅允许在显式配置关闭时降级（供受控内网压测）。
2. **单会话严格单在途（Single In-Flight Request）**：一条 BrewTap 连接绑定一个 `Session`，同一时刻至多允许 **1 条在途业务请求**（`Query`、`Prepare`、`Execute`）；若客户端在当前请求尚未收到终态帧（`CommandComplete` 或 `ErrorResponse`）前在同一连接发送新的业务请求，服务端立即拒绝并返回协议状态错误（跨请求并发统一由客户端连接池承担）。**例外**：执行期间允许双向控制帧（客户端发 `Cancel`、`Ping`，服务端发 `StopInput`、`Pong`）。
3. **单语句与单向业务数据流约束**：
   - 单次 `Query` 或 `Prepare` 仅允许携带 **1 条 SQL 语句**（多语句在解析后、执行前拒绝）；
   - `Query` 可附带外部输入 `InputSchema` 供流式批量写入，`Execute` 复用 `Prepare` 锁定的输入契约并最多返回 1 个结果集；
   - 单次请求仅允许**单向业务数据流**：不允许同时存在客户端流式 `InputBatch` 上传与服务端流式 `DataBatch` 返回——例如外部流式写入搭配 `RETURNING` 子句在规划前即直接拒绝（`ErrorKind::Unsupported`）。
4. **`QueryId` 与跨连接取消**：请求消息允许客户端显式传入 `QueryId(UUIDv7)`（便于幂等追踪与链路串联），省略时由服务端生成并在首个响应帧中回传；支持从另一条已认证连接发送 `Cancel { target_query_id }`，服务端校验权限后立即返回 `CancelAck { accepted: bool }`，与原请求最终结果严格解耦。

### 3.2 长度前缀二进制帧格式（16 字节定长帧头）

所有 BrewTap V1 消息均封装为长度前缀二进制帧，采用 Big-Endian（网络字节序）定长 16 字节帧头，简洁零歧义且保留版本与标志扩展位：

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                Magic = "BTAP" (0x42 0x54 0x41 0x50)           |  bytes 0..4
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|  Version (1)  |     Flags     |          MsgType (u16)        |  bytes 4..8
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       PayloadLength (u32)                     |  bytes 8..12
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                ReservedExt (u32, V1 must be 0)                |  bytes 12..16
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                   Payload (0 .. PayloadLength)                |  bytes 16..
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

帧头字段与安全校验规则：
- **`Magic`（4B）**：固定 ASCII `"BTAP"`；首帧魔数不符立即关闭连接。
- **`Version`（1B）**：当前固定为 `1`；收到未知高版本在握手阶段返回 `HandshakeError(UnsupportedVersion)`。
- **`Flags`（1B）**：位掩码——`bit 0..1` 帧载荷压缩算法（`00` = None、`01` = LZ4、`10` = Zstd，仅在握手协商通过后允许）；`bit 2` = `END_OF_STREAM`；`bit 3..7` 保留必须为 `0`（收非零保留位 Fail-Closed 拒收）。
- **`MsgType`（2B）**：无符号消息类型码（见第 3.3 节）。
- **`PayloadLength`（4B）**：载荷字节长度，严格校验 `PayloadLength <= brewtap_max_frame_bytes`（默认 `16 MiB`），超限立即拒绝并关闭连接，杜绝超大帧分配攻击。
- **`ReservedExt`（4B）**：V1 强制恒为 `0`，**不作为多路复用 StreamId**；保留用于未来版本演进校验。

### 3.3 消息目录与会话状态机

| `MsgType` 范围 | 消息名 | 方向 | 载荷语义（控制消息采用轻量 `prost` Protobuf 编码） |
| --- | --- | --- | --- |
| `0x0001` / `0x0002` | `ClientHello` / `ServerHello` | C↔S | 协议版本、能力位（压缩算法 `LZ4`/`Zstd`、列式编码集 `brew_vec_v1`/`arrow_ipc_v1`、最大帧长）、服务端分配的 `session_id`、认证方式列表 |
| `0x0010`–`0x0013` | `AuthInit` / `AuthChallenge` / `AuthResponse` / `AuthOk` | C↔S | SCRAM-SHA-256 质询应答、API Token 校验或 UDS Peer 认证；`AuthOk` 返回 `user_id`、`default_db` 与初始参数 |
| `0x0020` | `Query` | C→S | `query_id`（可选）、单条 `sql`、可选 `params`、可选 `input_schema`（声明后续流式 `InputBatch` 结构）、请求级超时与剖析开关 |
| `0x0021` / `0x0022` | `Prepare` / `PrepareOk` | C↔S | 单条 `sql` + 可选 `input_schema`；返回 `stmt_id`、参数类型列表、输出 `Schema` |
| `0x0023` / `0x0024` | `Execute` / `ClosePrepared` | C→S | 复用 `stmt_id`（携带绑定参数与可选流式 `InputBatch` 标记）或释放预备语句 |
| `0x0030` / `0x0031` | `InputBatch` / `InputEnd` | C→S | 批量写入/流式摄取列式数据帧（直通 `brew-exec` 写算子与 Cellar 写路径）；`InputEnd` 标记输入结束进入提交 |
| `0x0040` / `0x0041` | `ResultMeta` / `DataBatch` | S→C | 输出 `Schema` + 确认后的 `query_id`；流式列式结果批次（单块大小上限 `brewtap_max_chunk_bytes`） |
| `0x0042` / `0x0043` | `CommandComplete` / `ErrorResponse` | S→C | 终态帧：`CommandComplete` 含 `query_id`、受影响行数 `rows_affected`、会话事务状态（`Idle`/`InTransaction`/`Failed`）与诊断摘要（耗时、警告、可选 `ExplainAnalyzeReport`）；`ErrorResponse` 含 `error_code`、`ErrorKind`、`sqlstate`、`retryable`、`message`、可选 `txn_id`/`attempt_id`/`table_ids` 与当前事务状态 |
| `0x0050`–`0x0053` | `Cancel` / `CancelAck` / `StopInput` / `Ping`·`Pong` | C↔S | 双向控制帧：`Cancel(target_query_id)` 支持同连接或跨连接取消；`StopInput(reason)` 通知客户端中止流式上传；`Close(0x00FF)` 优雅断连 |

会话状态机与流式上传中断排空规则：

```text
[Connected] --ClientHello/ServerHello--> [Authenticating] --AuthOk--> [Ready (Idle / InTxn / Failed)]
                                                                         |       ^
                                              Query / Execute / Prepare  |       | CommandComplete / ErrorResponse
                                                                         v       |
                                                                [InFlight (Querying / Ingesting)]
                                                                         |
                                      流式上传中途出错或 Cancel / StopInput v
                                                               [DrainingInput (限时/限量排空)]
                                                                 /                       \
                                              限时限量内收到 InputEnd                  超限或边界不明
                                              且帧与事务边界清晰 -> [Ready]            -> [Closed (强制断连)]
```

当客户端在流式批量写入（`Ingesting`）中途发送 `Cancel`，或服务端因约束冲突/类型错误提前发出 `StopInput` 时，服务端进入 `DrainingInput` 状态，在严格受限的 **`brewtap_drain_max_bytes`（默认 `8 MiB`）** 与 **`brewtap_drain_timeout_ms`（默认 `2000 ms`）** 内丢弃在途 `InputBatch` 直至观测到 `InputEnd`：若在限额内清晰对齐帧边界与事务状态，发送终态 `ErrorResponse` 并安全复用会话；否则立即发送最终错误并关闭 TCP 连接，杜绝半截帧污染下一条请求。

### 3.4 背压流控与列式批次编码边界

1. **无协议 Credit、严格有界内存背压**：
   - 每条 BrewTap 连接在 `brew-server` 与 `brew-engine` 之间配置**有界出站通道**（默认深度 `brewtap_outbound_channel_chunks = 4` 个批次，总字节上限 `brewtap_outbound_max_bytes = 32 MiB`，计入对应 `QueryBudget` 或 `PoolBudget::IoBuffer`）以及**有界入站通道**（用于流式 `InputBatch` 写入，默认 `4` 批 / `32 MiB`）；
   - 慢客户端停止从 TCP Socket 读取数据时，OS TCP 发送缓冲区填满导致 `brew-server` 异步写挂起，随即填满有界出站通道；
   - 上游 `brew-exec` 输出 Sink 尝试推送下一 `Chunk` 时通道满，立刻返回 `WaitToken(WaitCause::OutputBackpressure)`，驱动 `brew-pipeline` 按第 3.2 节无丢唤醒状态机挂起 `PipelineTask` 并归还 `WorkerLease`（**零阻塞计算线程、零无限堆叠结果集 OOM**）；
   - 当客户端恢复读取、出站通道腾出空位时，`brew-server` 唤醒 `TaskWaker` 续跑 Pipeline；若客户端停滞超过请求总时限 `query_timeout_ms`，触发 `CancelToken` 终止查询并释放全部资源。
2. **独立于内存所有权的列式批次编码（`brew_vec_v1` 与 `arrow_ipc_v1`）**：
   - 线协议编解码位于 `brew-tap`，通过 `brew-common::Schema` 一次下发逻辑结果列头（无表级 `ColumnId`、原生支持自连接/重复投影同名列与表达式派生列），再以只读视图流式序列化无 Schema 热路径 `brew-vector::Chunk`（按需经 `validate_against(&brew_common::Schema)` 边界校验，严禁把内部 `BufferPin`、内存地址或 arena 生命周期泄露到线格式），并按握手协商支持两种列式批次载荷：
     - **`brew_vec_v1`（默认紧凑原生态）**：直接序列化 `Chunk` 的行计数、压缩后 `Validity`（哨兵 `AllValid`/`AllInvalid` 仅占 1 字节，无需展开位图）以及核心列式物理形态（`Flat`、`Constant`、`Rle`、`BitPacked`、`Dictionary`、`StringView` 紧凑偏移+字节、嵌套 `List`/`Struct`；`Gathered`/`Fsst` 按协商能力直传或规整），配合帧级可选 LZ4/Zstd 压缩，最小化网络带宽与客户端解码开销；
     - **`arrow_ipc_v1`（生态直通模式）**：供 Python/Java/Go 等外部生态客户端在握手时协商选择标准 Arrow IPC `RecordBatch` 载荷（服务端经 `brew-formats::arrow` 边界按单 `Chunk` 流式转换，零整表累积）。
   - `brewtap` CLI 与外部 Rust 采集器仅依赖 `brew-tap`（开启 `client` feature），支持自动连接池、流式批量 `IngestWriter`、`Ctrl-C` 跨连接取消和 `EXPLAIN ANALYZE` 树形剖析展示。

## 4. PostgreSQL Wire Protocol v3 兼容层（`brew-pgwire`）

### 4.1 握手、TLS 升级与 `CancelRequest` 路由

`brew-pgwire` 完整实现 PostgreSQL Frontend/Backend Protocol v3.0 服务端状态机，保障 `psql`、`tokio-postgres`、`psycopg`、PostgreSQL JDBC 等主流生态驱动即插即用：

- **连接引导**：支持标准 `SSLRequest`（协议码 `80877103`）：启用 TLS 时回复 `'S'` 并升级至 TLS 1.3，随后读取 `StartupMessage`（协议版本 `3.0` = `196608`，提取 `user`、`database`、`application_name`、`search_path` 等参数）；非回环访问未发 `SSLRequest` 或使用 API Token 时按默认安全策略拒绝明文连接（返回 `FATAL` + `SQLSTATE 28000`）。
- **认证流程**：默认采用标准 **`SASL` / `SCRAM-SHA-256`**（可选 `SCRAM-SHA-256-PLUS` 通道绑定）；仅在配置允许且连接受 TLS/UDS 保护时支持 `CleartextPassword` 承载 API Token 认证。
- **后台密钥与 `CancelRequest`**：认证成功后生成每会话唯一随机 `BackendKeyData(pid: i32, secret_key: i32)` 登记进 `SessionRegistry`，发送 `ParameterStatus`（`server_version`、`client_encoding = UTF8`、`DateStyle = ISO, MDY`、`TimeZone = UTC`、`standard_conforming_strings = on`、`integer_datetimes = on`）与 `ReadyForQuery('I')`。收到新连接的 `CancelRequest`（协议码 `80877102`）时，核对 `(pid, secret_key)` 后精准触发目标会话当前在途 `QueryId` 的 `CancelToken` 并立即关闭取消连接（无需二次认证，且不泄漏会话是否存在）。

### 4.2 Simple Query、Extended Query 与有序 Pipelining

- **Simple Query（`Q`）**：支持单条 SQL 执行，依次输出 `RowDescription` → 流式 `DataRow`（同样经有界出站通道向 Pipeline 传导 `WaitCause::OutputBackpressure`）→ `CommandComplete` → `ReadyForQuery('I'|'T'|'E')`。
- **Extended Query（`P`/`B`/`D`/`E`/`H`/`C`/`S`）**：完整支持 `Parse`（复用 Session 预备语句 3 级缓存）、`Bind`（文本或二进制参数格式码，构造独立 Portal，Portal 绑定当前 `Execute` 的 `QueryBudget`）、`Describe`（Statement / Portal 返回 `ParameterDescription` 与 `RowDescription`）、`Execute`（支持 `max_rows` 分批拉取触发 `PortalSuspended`）、`Flush`、`Close` 与 `Sync`。
- **有序 Pipelining（Aligned with L1）**：与 BrewTap 的单在途不同，PG Wire v3 原生支持客户端在单个 `Sync` 边界前连续发送多个 `Parse`/`Bind`/`Describe`/`Execute` 管线帧。`brew-pgwire` 在连接内按严格 FIFO 队列顺序投递至同一 `Session` 逐条执行并保序返回响应；若管线中任一条消息出错，立即返回 `ErrorResponse` 并将同批次后续尚未执行的管线消息跳过直至下一个 `Sync`（显式事务同步转入 `Failed` 状态并返回 `ReadyForQuery('E')`）。
- **显式事务 `Failed` 态对齐**：在 `Failed` 状态下执行 `COMMIT` 时，按 PostgreSQL 语义确认底层事务已回滚，返回 `CommandComplete("ROLLBACK")` 标签与 `ReadyForQuery('I')`（BrewTap 侧则明确返回未提交错误并将状态重置为 `Idle`），两者底层语义完全一致。

### 4.3 类型 OID 映射与 `SQLSTATE` 确定性错误映射

#### 1. 核心类型 OID 与编解码映射表（支持文本与二进制格式码）

| BrewDB `LogicalType` | PG 类型名 | PG OID | 文本格式 | 二进制格式（Network Byte Order） |
| --- | --- | --- | --- | --- |
| `BOOLEAN` | `bool` | `16` | `'t'` / `'f'` | 1 字节 `0x01` / `0x00` |
| `INT16` / `INT32` / `INT64` | `int2` / `int4` / `int8` | `21` / `23` / `20` | 十进制 ASCII | Big-Endian 2B / 4B / 8B 有符号整数 |
| `FLOAT32` / `FLOAT64` | `float4` / `float8` | `700` / `701` | 最短往返十进制 / `NaN` / `Infinity` | Big-Endian IEEE-754 4B / 8B |
| `DECIMAL(p, s)` | `numeric` | `1700` | 精确十进制串 | PG base-10000 `numeric` 二进制结构 |
| `VARCHAR` / `BLOB` | `text` / `bytea` | `25` / `17` | UTF-8 / `\x...` hex | 原始 UTF-8 / 原始字节切片 |
| `DATE` | `date` | `1082` | `YYYY-MM-DD` | Big-Endian `i32`（自 `2000-01-01` 天数偏移） |
| `TIME` | `time` | `1083` | `HH:MM:SS.ffffff` | Big-Endian `i64`（微秒） |
| `TIMESTAMP` / `TIMESTAMPTZ` | `timestamp` / `timestamptz` | `1114` / `1184` | ISO-8601 | Big-Endian `i64`（自 `2000-01-01 00:00:00` 微秒偏移） |
| `UUID` | `uuid` | `2950` | 标准 36 字符连字符串 | 16 字节原始大端字节 |
| `INTERVAL` | `interval` | `1186` | ISO/PG interval 串 | `i64` 微秒 + `i32` 天 + `i32` 月 |
| `LIST<T>` / `STRUCT` | `_<elem>` / `json` 文本 | 对应数组 OID / `114` | PG 数组 `{...}` / 复合 JSON | 标准 PG 数组头+元素（`STRUCT` 文本优先） |

> 说明：无符号整数（`UINT8`/`UINT16`/`UINT32`/`UINT64`）与 `INT128` 在 PG Wire 输出时分别无损宽化映射至 `int2`/`int4`/`int8`/`numeric`（`1700`），避免精度截断；高精度无损原生类型推荐走 BrewTap V1。

#### 2. `BrewError::ErrorKind` → `SQLSTATE` 确定性映射表

| `BrewError::ErrorKind` | PostgreSQL `SQLSTATE` | BrewTap `ErrorCode` | `retryable` | 结构化 `DETAIL` / 附加语义 |
| --- | --- | --- | --- | --- |
| `Syntax` | `42601` | `1001` (`SYNTAX_ERROR`) | `false` | 词法/语法位置 `Span` |
| `Binding` | `42P01` / `42703` / `42702` | `1002` (`BINDING_ERROR`) | `false` | 区分对象不存在、列不存在、二段名歧义 |
| `Type` | `42804` / `22P02` | `1003` (`TYPE_ERROR`) | `false` | 类型不匹配或非法字面量转换 |
| `Unsupported` | `0A000` (`feature_not_supported`) | `1004` (`UNSUPPORTED`) | `false` | 未知 `format`/`features`、PG `COPY` 线协议流、流式输入+`RETURNING` 等 |
| `InvalidInput` | `22023` (`invalid_parameter_value`) | `1005` (`INVALID_INPUT`) | `false` | 非法配置键值、参数范围越界或 API 传参错误 |
| `NotFound` | `42704` (`undefined_object`) | `1006` (`NOT_FOUND`) | `false` | 目标资源、配置键或目录条目不存在（SQL 表不存在可在 Binder 覆写 `42P01`） |
| `AlreadyExists` | `42P07` (`duplicate_table`) | `1007` (`ALREADY_EXISTS`) | `false` | 目标对象或目录条目已存在 |
| `ConstraintViolation` | `23505` / `23502` / `23514` | `2001` (`CONSTRAINT_VIOLATION`) | `false` | 主键唯一冲突、NOT NULL、Check 或 `SingleJoin` 多行 |
| `WriteConflict` | `40001` (`serialization_failure`) | `2002` (`WRITE_CONFLICT`) | `true` | I12 读依赖写冲突或表定义版本冲突，可按新快照重试 |
| `Fenced` | `40001` / `57P01` | `2003` (`FENCED`) | `true` | 写单元/维护单元租约代际已过时，当前节点已被接管（全仓统一命名 `ErrorKind::Fenced`） |
| `CommitOutcomeUnknown` | `40000` (`transaction_rollback` 语义未知类) | `2004` (`COMMIT_OUTCOME_UNKNOWN`) | **`false`** | **必填 `DETAIL`: `txn_id=<uuidv7> attempt_id=<uuidv7> tables=<ids>`，严禁伪报回滚** |
| `QueryExpired` | `40001` / `57014` | `3001` (`QUERY_EXPIRED`) | `true` | 查询超出 Cellar 保留窗口 `T = 1 h`，需以新快照重跑 |
| `DataFileMissing` | `58P01` (`undefined_file`) | `3002` (`DATA_FILE_MISSING`) | `false` | 已提交引用对象缺失（不变量 I4，绝不返空集） |
| `DataFileUnreadable` | `58030` (`io_error`) | `3003` (`DATA_FILE_UNREADABLE`) | `false` | 已提交引用对象不可读或 ETag 校验失败 |
| `IoError` | `58030` (`io_error`) | `3004` (`STORAGE_IO_ERROR`) | `false` | 底层本地文件系统或对象存储 I/O 错误（保留 `io::ErrorKind` 与错误源链） |
| `ResourceExhausted` | `53200` (`out_of_memory`) / `53100` | `4001` (`RESOURCE_EXHAUSTED`) | `false` | 超 92% 内存硬限、`max_query_pin_bytes`、连接数或 Spill 空间不足 |
| `Cancelled` | `57014` (`query_canceled`) | `4002` (`CANCELLED`) | `false` | 主动取消或客户端断连 |
| `Timeout` | `57014` (`query_canceled`) | `4003` (`TIMEOUT`) | `false` | 请求总时限或 Head 确认超时 `G = 10 s` |
| `Authentication` | `28P01` / `28000` | `5001` (`AUTH_FAILED`) | `false` | 凭据错误或违反非回环/Token 强制 TLS 策略 |
| `PermissionDenied` | `42501` | `5002` (`PERMISSION_DENIED`) | `false` | 越权访问或修改只读 `system` 库 |
| `Internal` | `XX000` | `6000` (`INTERNAL_ERROR`) | `false` | 未预期内部不变量异常 |
| `Corruption` | `XX001` (`data_corrupted`) | `6001` (`DATA_CORRUPTION`) | `false` | Fail-Closed 校验失败（BLAKE3/CRC32C/Pack 损坏） |

### 4.4 最小兼容目录视图与首版明确非目标

1. **最小 `pg_catalog` 与 `information_schema` 兼容视图**：作为 `system` 库的内置只读视图映射到真实 `DatabaseManager` 与 `brew-catalog` 元数据，覆盖驱动启动、Schema 自省与 ORM 探测所需的核心集合：
   - `pg_catalog`：`pg_database`、`pg_namespace`、`pg_class`、`pg_attribute`、`pg_type`、`pg_tables`、`pg_views`、`pg_indexes`、`pg_settings`、`pg_stat_activity`（映射到 `system.sessions` + `system.running_queries`）、`pg_proc` 以及内置辅助函数 `version()`、`current_database()`、`current_schema()`、`current_schemas(bool)`、`pg_backend_pid()`、`pg_get_userbyid()`、`format_type()`、`pg_table_is_visible()`；
   - `information_schema`：`schemata`、`tables`、`views`、`columns`、`table_constraints`、`key_column_usage`。
   - 所有兼容视图均受同一 `Authorizer` 权限过滤约束，绝不绕过隔离规则。
2. **首版明确非目标（Aligned with L0 & L1）**：
   - **暂缓 PG Wire `COPY IN/OUT` 线协议流**（`CopyInResponse` / `CopyOutResponse` / `CopyData` 返回 `SQLSTATE 0A000` 明确提示；大批量文件导入导出走 SQL `COPY ... FROM/TO` 经 `brew-formats` 执行，流式客户端批写入走 BrewTap V1 `InputBatch`）；
   - 不支持 PL/pgSQL、服务端存储过程/触发器、`LISTEN`/`NOTIFY`、PG 逻辑/物理复制协议、两阶段外部 `PREPARE TRANSACTION`、大对象 `lo_*`、Server-side `DECLARE CURSOR` 跨事务持游标与用户自定义 PG 扩展 OID。

## 5. 认证、分阶段授权（Phase 1 两级策略 + RBAC 方案 B 目标设计）与安全审计

### 5.1 统一认证后端与传输安全策略

`brew-engine` 定义统一的 `Authenticator` Trait，屏蔽协议差异（BrewTap V1 与 PG Wire 复用完全一致的凭据验证逻辑与密码学原语）：

| 认证方式 | 凭据存储与校验机制 | 传输与适用边界 |
| --- | --- | --- |
| **SCRAM-SHA-256**（默认） | 遵循 RFC 5802 / RFC 7677：每账号独立 16B 随机盐、迭代次数 `>= 4096`（默认 `15,000`），`catalog/` 仅持久化 `(salt, iterations, stored_key, server_key)`，**严禁存储明文密码或可逆密文** | 同时支持 BrewTap V1 与 PG Wire；非回环访问默认要求 TLS 1.3 |
| **API Token / API Key** | 固定可识别前缀（如 `btk_<token_id>_<secret>`），服务端仅持久化 `token_id`、绑定 `user_id`、`BLAKE3`/`SHA-256(secret)` 摘要、创建时间、可选过期时间 `expires_at` 与吊销标记 | 专为采集器、BI 与自动化脚本设计；**默认强制 TLS 1.3（或 UDS）**，明文非回环连接直接拒收 |
| **TLS 1.3 / 可选 mTLS** | 配置客户端 CA 信任链开启 mTLS 时，按客户端证书 `SAN` / `CN` 映射至已注册账号（可叠加 SCRAM/Token 双因素） | 适用于零信任微服务与自动化数据管道 |
| **Unix Domain Socket Peer** | 通过内核 `SO_PEERCRED` 获取对端 OS `uid`/`pid`，按显式 `peer_user_map` 映射至本机维护账号 | 仅限本机同宿主机 UDS 连接，不可跨网络使用 |

### 5.2 统一可插拔 `Authorizer` 契约与 Phase 1 默认两级策略

严格遵循 L1（[architecture.md](../arch/architecture.md) 第 1、7 节）的分阶段边界：`brew-engine` 在 Binder、Session 取消、管理命令与 `system` 视图扫描入口统一调用单一可插拔 **`Authorizer`** Trait：

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthzObject {
    System,
    Database(DatabaseId),
    Schema(DatabaseId, SchemaId),
    Table(DatabaseId, SchemaId, TableId),
    Column(DatabaseId, SchemaId, TableId, ColumnId),
    Function { db_id: DatabaseId, schema_id: SchemaId, name: String },
    Query { owner_id: UserId, query_id: QueryId },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PrivilegeAction {
    Select, Insert, Update, Delete,
    Create, Alter, Drop, Usage, Execute,
    Rewrite,        // 手动 REWRITE TABLE / 维护触发
    DiagnoseRead,   // 跨账号只读 system 诊断、他人 SQL/参数/详细 Profile
    CancelAny,      // 跨账号取消他人查询
    ManageAuth,     // 管理账号、Token、角色与授权
    ManageConfig,   // 动态修改系统级配置
}

pub trait Authorizer: Send + Sync {
    /// 单次细粒度权限裁决；拒绝时返回 ErrorKind::PermissionDenied 并触发安全审计事件。
    fn authorize(
        &self,
        principal: &AuthenticatedPrincipal,
        action: PrivilegeAction,
        object: &AuthzObject,
        catalog_commit: CommitNumber,
    ) -> Result<(), BrewError>;

    /// 返回当前主体在 system 诊断视图中是否可见目标账号的敏感行（SQL 文本、参数、详细 Profile）。
    fn can_view_sensitive_diagnostics(
        &self,
        principal: &AuthenticatedPrincipal,
        target_owner: UserId,
        catalog_commit: CommitNumber,
    ) -> bool;
}
```

**Phase 1 默认实现（`TwoTierAuthorizer`，`authz_mode = "two_tier"`）**：
- 面向单一可信团队部署，将全部已注册账号划分为固定两级：**普通账号（`StandardUser`）** 与 **管理员（`Admin`）**。
- **普通账号**：共享全部用户业务库的 DDL/DML/查询与业务 Catalog 视图读取；可跨会话查看自身 `UserId` 的运行中查询、历史摘要、详细 Profile 并取消自身查询；**禁止**管理账号/Token、修改系统配置、跨账号查看他人敏感 SQL/参数/详细 Profile 或取消他人查询。
- **管理员**：拥有上述全部权限与系统维护权限（含 `REWRITE`、跨账号诊断与取消、账号/Token 生命周期管理）。
- **防绕过铁律**：无论通过顶层 `system.*` 视图还是直接调用底层表函数或扫描内部表，Binder 与扫描层均强制经 `Authorizer` 校验与行级脱敏，普通账号绝无法读取他人敏感诊断行。

### 5.3 目标授权模型：RBAC 方案 B 完整详细设计（平滑切换，零契约破坏）

当部署演进至多团队或多租户细粒度隔离时，在同一 `Authorizer` Trait 下启用 **`RbacPlanBAuthorizer`（`authz_mode = "rbac_b"`）**，无需改动任何 Binder、Session 或协议代码。**RBAC 方案 B** 核心规范如下：

1. **双轨授权模型（Direct User Grants + Role Grants & Inheritance）**：
   - **同时支持直接向 User 授权**（`GRANT <action> ON <object> TO USER <u_name>`）与**向 Role 授权**（`GRANT <action> ON <object> TO ROLE <r_name>`），并通过成员边（`GRANT ROLE <parent_role> TO USER <u_name> | ROLE <child_role>`）支持多级角色继承。
   - **有效权限并集计算**：用户 `U` 在当前激活角色集下的有效权限集合为：
     $$\text{EffectiveGrants}(U) = \text{DirectGrants}(U) \cup \bigcup_{R \in \text{ReachableActiveRoles}(U)} \text{RoleGrants}(R)$$
     其中 `ReachableActiveRoles(U)` 是从 `U` 的直接激活角色出发沿继承有向图可达的全部祖先角色集合（支持可选 `SET ROLE` 缩小当前会话激活集，默认激活全部已授予角色）。
2. **强制 DAG 无环校验（Cycle Prevention）**：
   - 角色继承关系构成有向图 $G = (V_{\text{roles}}, E_{\text{inherit}})$。每次执行 `GRANT ROLE parent TO ROLE child` 时，在提交至 `catalog/` Head Log 的守卫校验阶段先以 `child` 为起点遍历其现有祖先/后代闭包：若 `parent == child` 或 `child` 已可达 `parent`（引入任意长度环路），**立即拒绝提交并返回 `ErrorKind::ConstraintViolation`（`cyclic role inheritance detected`）**。
   - 通过 `catalog/` Head CAS 严格串行化角色拓扑变更，即使两个并发会话同时执行 `GRANT ROLE A TO ROLE B` 与 `GRANT ROLE B TO ROLE A`，至多一笔 CAS 落地，另一笔在新 Head 守卫复核时确定性检测成环并被拒绝，**100% 消除并发成环竞态**。
3. **6 级客体层次与权限继承/覆盖规则**：
   - 客体层次严格为 **`System` → `Database` → `Schema` → `Table` → `Column` / `Function`**；
   - 访问表级 `SELECT` 可由表级 `SELECT` 授权满足，或由被引用全部列的列级 `SELECT` 授权共同满足；访问某 Schema 下对象需具备对应 `Database`/`Schema` 的 `USAGE` 权限（或更高层通配管理权限）；`REWRITE`、`DIAGNOSE_READ`、`CANCEL_ANY`、`MANAGE_AUTH`、`MANAGE_CONFIG` 作为一等权限动作参与统一授权与角色继承。
4. **`catalog/` Head Log 原子持久化与版本化缓存即时失效**：
   - **统一持久化载体**：所有 User（`UserId` + SCRAM 凭据 + 状态）、API Token（摘要 + 过期时间）、Role（`RoleId`）、继承边 `(member_id, role_id, admin_option)` 与 Grant 记录 `(grantee_kind, grantee_id, object_ref, action, grant_option)` 均编码为强类型 Protobuf Action，持久化在 `<location>/cellar/v1/catalog/` Name Registry Head Log（通过 CAS 原子演进并随增量 Checkpoint Pack 保存，零外部权限 DB）。
   - **按 `catalog_commit` 版本化缓存失效**：每个服务节点在内存中维护不可变 `Arc<AuthzCatalogSnapshot>`，携带对应的 `catalog_commit: CommitNumber` 及预计算的每角色传递闭包与权限索引。当本地或远端提交了任意 `GRANT`/`REVOKE`/`DROP ROLE`/`DROP USER` 使 `catalog/` Head 的 `commit` 前进时（写节点 CAS 落地立即刷新，副本按 `catalog/` 轮询推进），引擎原子替换 `Arc<AuthzCatalogSnapshot>`。
   - **撤销即时生效保证**：每条新 SQL 语句在 Binder 阶段强制绑定当前最新 `catalog_commit` 的权限快照；任何 `REVOKE` 提交确认后，**对该会话及其他会话的下一条语句立即生效**（不依赖固定 TTL 过期等待）。对于已吊销的 API Token 或被禁用账号，下一次请求入口或跨连接操作立即返回 `ErrorKind::Authentication` / `PermissionDenied`。
5. **从 Phase 1 两级策略到 RBAC 方案 B 的平滑切换**：
   - `catalog/` 授权 Schema 从 Phase 1 起即统一预留 Role 与 Grant Action 定义；
   - 切换至 `authz_mode = "rbac_b"` 时，原 `Admin` 账号自动具备内置系统角色 `brew_admin`（拥有全量权限），原 `StandardUser` 账号可按迁移策略映射至内置默认业务角色（保持向后兼容，后续由管理员按需收紧）。

### 5.4 结构化安全审计日志（与诊断日志严格分离）

为避免与 L1 第 7 节“诊断日志允许过载丢弃、不承担可靠审计”的定位冲突，安全审计与性能诊断采用**两条完全隔离的管道**：

- **覆盖事件**：① 认证成功/失败（含对端 IP、协议、认证方式与失败原因）；② 越权拒绝（`PermissionDenied`，记录主体、目标客体与尝试动作）；③ 全部账号/Token/Role/继承边/`GRANT`/`REVOKE` 变更；④ 破坏性 DDL（`DROP`/`ALTER`）、`ATTACH`/`DETACH` 与 `REWRITE` 运维操作。
- **输出与安全脱敏**：写入独立配置的 `audit_log` 通道（支持独立本地轮转 JSONL 文件、syslog 或独立对象存储归档流），带单调序号、UTC 时间戳、`node_id`、`session_id`、`query_id`、`user_id`、`client_addr`、`event_type` 与 `outcome`；**严禁在审计日志、运行日志或诊断日志中记录明文密码、SCRAM 盐/密钥、明文 API Token 或 TLS 私钥**。

## 6. 系统表（`system`）、可观测性、诊断日志与只读运维 HTTP

### 6.1 `system` 保留库机制与读取路径

严格落实 L1（[architecture.md](../arch/architecture.md) 第 7 节）：

- **只读与生命周期隔离**：`DatabaseManager` 在 Engine 启动时自动挂载保留库 `system`，用户仅可按标准三段名（如 `system.main.running_queries` 或简写 `system.running_queries`）只读查询，任何针对 `system` 的 DDL、DML 或 `DETACH` 均在 Binder 层直接拒绝（`ErrorKind::PermissionDenied`）。
- **零额外副本、复用 `PhysicalTableScan`**：实时系统视图底层注册为内置 `TableFunction`，调用时直接从 `DatabaseManager`、`SessionRegistry`、`WorkerPool`、`MemoryManager`、`BufferManager`、`IoManager` 与 Cellar `TableState` 获取只读快照并标注 `sampled_at` 时间戳；历史诊断表直接作为内部 Cellar 原生表按事务读视图扫描。两类表均经标准 `PhysicalTableScan` 接入 `brew-pipeline`，支持任意 SQL 过滤、投影、聚合与跨表 Join（如将 `running_queries` 与 `memory_pools` 关联分析），不设专用 Virtual Table Provider。
- **未来多节点字段预留**：所有实时与历史视图均包含 `node_id` 列与统一 `query_id`，单机版填本节点标识，为后续多节点聚合查询保留稳定 Schema。

### 6.2 完整 `system` 系统表视图清单

下表给出 Phase 1 完整落地的 18 张只读 `system` 视图及其精确数据源与权限过滤规则：

| 分类 | 系统视图名 | 实现形态 | 数据来源 | 核心列摘要与隔离规则 |
| --- | --- | --- | --- | --- |
| **目录元数据** | `system.databases` | 虚表 | `DatabaseManager` + `catalog/` | `node_id`, `database_id`, `database_name`, `location`, `state`, `is_read_only`, `attached_at` |
| | `system.schemas` | 虚表 | 各库 `brew-catalog` | `database_name`, `schema_id`, `schema_name`, `is_default` |
| | `system.tables` | 虚表 | 各库 `brew-catalog` + Cellar | `database_name`, `schema_name`, `table_id`, `table_name`, `table_type`, `schema_version`, `has_primary_key`, `partition_spec`, `sort_order`, `ttl_spec`, `estimated_rows`, `exact_stats` |
| | `system.columns` | 虚表 | 各库 `brew-catalog` | `database_name`, `schema_name`, `table_name`, `column_id`, `column_name`, `ordinal_position`, `logical_type`, `nullable`, `has_initial_default`, `has_write_default` |
| | `system.functions` | 虚表 | `system` Catalog | `function_name`, `category` (`scalar`/`aggregate`/`window`/`table`), `signatures`, `volatility`, `null_behavior`, `parallel_safe` |
| **会话与查询** | `system.sessions` | 虚表 | `SessionRegistry` | `node_id`, `session_id`, `protocol`, `user_id`, `username`, `client_addr`, `current_db`, `txn_state`, `view_lag_ms`, `connected_at`, `active_query_id`, `sampled_at`（普通用户仅见自身或脱敏他人信息） |
| | `system.running_queries` | 虚表 | `SessionRegistry` + `QueryContext` | `node_id`, `query_id`, `session_id`, `user_id`, `username`, `state`, `priority`, `sql_text`（跨账号脱敏）, `started_at`, `elapsed_us`, `memory_used_bytes`, `memory_peak_bytes`, `pinned_bytes`, `spilled_bytes`, `wait_cause`, `sampled_at` |
| | `system.query_history` | 内部持久表 | Cellar 原生历史表 | `node_id`, `query_id`, `session_id`, `user_id`, `username`, `status`, `error_kind`, `sql_text`, `plan_time_us`, `exec_wall_us`, `total_cpu_us`, `rows_read`, `rows_returned`, `rows_written`, `peak_memory_bytes`, `spilled_bytes`, `wait_breakdown_json`, `started_at`, `finished_at`（按 `Authorizer` 隔离他人敏感 SQL/参数） |
| | `system.query_profiles` | 内部持久表 | Cellar 原生历史表（按需） | `node_id`, `query_id`, `user_id`, `profile_json`（与 `EXPLAIN ANALYZE` 的 `ExplainAnalyzeReport` 100% 同源结构）, `created_at`（普通用户仅可查看自身 `query_id`） |
| **内存与 I/O** | `system.memory_pools` | 虚表 | `MemoryManager` + `SpillManager` | `node_id`, `domain` (`engine`/`buffer_manager`/`metastore`/`io_buffer`/`background`/`query`), `query_id`, `used_bytes`, `reserved_bytes`, `limit_bytes`, `headroom_used_bytes`, `spill_triggers_total`, `spilled_bytes_total`, `reclaimed_bytes_total`, `sampled_at` |
| | `system.io_stats` | 虚表 | `BufferManager` + `IoManager` | `node_id`, `database_id`, `purpose`, `logical_requests`, `logical_bytes`, `backend_bytes`, `read_amplification`, `cache_hits`, `cache_misses`, `pinned_bytes`, `queue_latency_p99_us`, `exec_latency_p99_us`, `errors`, `cancellations`, `sampled_at` |
| **Cellar 状态** | `system.cellar_tables` | 虚表 | `brew-cellar` `TableState` | `node_id`, `database_name`, `table_id`, `table_name`, `head_commit`, `head_floor`, `batches_count`, `max_seq`, `live_data_files`, `live_data_bytes`, `dv_files`, `inline_dv_count`, `pk_sst_files`, `mem_tier_bytes`, `retired_files`, `retired_bytes`, `active_commit_pins`, `status`（`healthy`/`isolated`）, `sampled_at` |
| | `system.cellar_files` | 虚表 | `brew-cellar` `TableState` | `database_name`, `table_id`, `file_kind` (`vortex`/`dv`/`pk_sst`/`sec_idx`/`blob`), `file_seq`, `relative_path`, `row_count`, `byte_size`, `min_seq`, `max_seq`, `lsm_level`, `partition`, `sort_order_id`, `sketch_pending` |
| | `system.cellar_maintenance` | 虚表 | Cellar 租约/Compaction/GC/2PC | `node_id`, `table_id`, `lease_unit`, `lease_generation`, `lease_holder`, `lease_expires_at`, `compaction_state`, `last_compaction_at`, `last_gc_floor_commit`, `gc_retired_deleted_total`, `gc_orphans_retired_total`, `unresolved_prepares_count`, `sampled_at` |
| **配置与安全** | `system.settings` | 虚表 | Config Manager + Session | `name`, `value`, `default_value`, `scope` (`startup_frozen`/`dynamic_system`/`session`), `description`, `is_overridden` |
| | `system.users` | 虚表 | `catalog/` 安全快照 | `user_id`, `username`, `tier` (`admin`/`standard`), `is_disabled`, `auth_methods`, `created_at`（非管理员仅见自身行） |
| | `system.authz_grants` | 虚表 | `catalog/` 安全快照 | `grantee_kind` (`user`/`role`), `grantee_name`, `role_parent`, `object_type`, `object_name`, `privilege`, `with_grant_option`, `catalog_commit`（Phase 1 映射两级有效视图；RBAC 方案 B 暴露完整 User/Role 继承与授权图，非管理员仅见自身有效权限） |
| **健康指标** | `system.metrics` | 虚表 | `MetricsRegistry` | `node_id`, `metric_name`, `metric_type` (`counter`/`gauge`/`histogram`), `labels_json`, `value`, `sampled_at`（与 Ops HTTP `/metrics` 100% 同源） |

### 6.3 异步诊断日志写入（`System Log Writer`）、过载保护与保留清理

- **有界异步缓冲与零写提交阻塞**：查询结束时由 `QueryProfiler` 生成摘要记录（默认开启）及可选详细 Profile（仅在 `profile_mode` 或慢查询触发时采集），推入 `Engine` 托管的有界内存环形缓冲（默认 `diag_log_buffer_max_bytes = 32 MiB`，计入 `PoolBudget::Background`）。**用户事务提交绝不等待诊断日志落盘**；后台 `System Log Writer` 以 `Background` 优先级按时间（默认 `2 s`）或批次大小（默认 `1,024` 条）组批，经通用 Table Writer 在独立内部事务中提交至 `system.query_history` / `system.query_profiles`。写日志与清理任务强制标注 `skip_diagnostic_logging = true`，杜绝递归自产日志。
- **过载丢弃优先级与显式缺口提示**：当诊断缓冲区满时，严禁阻塞前台查询或无限扩容；新入队与队列淘汰严格执行优先级：**优先丢弃正常成功的普通快速查询摘要，优先保留失败查询（`status != 'ok'`）与慢查询（耗时超过 `slow_query_threshold_ms`）的摘要**；每次丢弃递增原子计数器 `system_log_dropped_total`（按类别细分）并记录最新缺口时间窗，在 `system.metrics` 与运维日志中显式暴露缺口提示。
- **持久化恢复与故障隔离**：新建内部历史表默认复用原生库标准 `TableStorage`（对象存储原生 Cellar）；服务重启时严格依据 `catalog/` 持久化的存储标识与位置重新打开既有历史表，跨版本演进解耦。异常崩溃可能丢失缓冲中尚未提交的尾批，符合非审计定位。**仅当故障严格局限于诊断历史表时允许降级启动**：服务明确标记 `diagnostic_history_degraded = true`，查询历史表返回明确提示错误，而全部用户库、实时 `system` 虚表与 `/metrics` 照常服务。
- **保留与容量预算清理**：按日志类别分别配置保留时间（`diag_history_retention_hours = 168 h` / `diag_profile_retention_hours = 72 h`）与容量上限（`diag_storage_budget_bytes`）；触发容量提前清理时**严格先清理最旧的详细 `system.query_profiles`，容量仍超标再从最早的 `system.query_history` 开始清理**。清理完全复用 Cellar 原生表的 TTL / 删除与三段式安全 GC 机制，受旧查询读视图保护；普通用户表仅在显式配置 `TtlSpec` 时清理，绝不受诊断保留策略影响。

### 6.4 结构化运行日志与关键诊断事件

M0.3f 实现[进程日志](workspace.md#46-进程日志)。每行 JSON 或文本均含 Unix 毫秒时间戳、级别、目标和消息。在有来源时附带稳定的 `event_code`、`query_id`、执行内的 `task_id` 和池内的 `worker_id`。JSON 的 `fields` 独立存放业务字段，保留布尔与数字类型，非有限浮点数记为 null。两种格式都对字符串换行和控制字符转义。

请求启用 io_uring 后启动降级到 POSIX 时记录 WARN `IO_URING_FALLBACK`，每个 FileSystem 首次直接 I/O 降级记录 WARN `DIRECT_IO_FALLBACK`。ERROR `WORKER_TASK_PANIC` 和 `PIPELINE_CALLBACK_PANIC` 标识已捕获异常。日志通过过滤后，生产者自动复制 [CurrentThread](current-thread.md)。片外省略全部三个 ID。查询 ID 为零或读取失败时只保留工作线程编号。有效查询下的无编号任务只省略任务编号。仅析构 panic 时，可在身份恢复后用 `failed_worker_id` 标明来源。释放组件锁后再记录，分配器内部禁止记日志。消息、目标、事件码与字段都应避免原始路径、SQL、凭据、错误文本和 panic 载荷。[字段脱敏](../../../crates/brew-runtime/src/logging/record.rs)在入队前替换匹配密码、令牌、SQL、密钥、路径等名称的敏感值。自由文本和任意字段名仍须调用方审查。Rust 的 panic hook 独立于该写线程。

服务通过 common 门面安装唯一的 `RuntimeLogger`。注册前 WARN 和 ERROR 只向标准错误输出转义后的简短消息，省略字段与身份。关闭后或主输出写失败时，Runtime 对这两个级别同步尽力向标准错误输出已脱敏的记录及其身份快照。写线程内禁用日志宏。刷新失败由关闭调用返回，不重放记录。进程日志不提供轮转、审计或历史表保证。

后续模块在任务具备真实绑定后补充 `session_id`、`txn_id`、`database_id` 和 `table_id`。下列慢查询与内核事件属于后续契约。

- **慢查询日志**：查询总墙钟耗时 `>= slow_query_threshold_ms`（默认 `1000 ms`）时自动输出结构化慢查询事件（含 `query_id`、`user_id`、截断/脱敏 SQL、计划/执行/等待耗时分解、峰值内存、Spill 字节数与扫描文件/裁剪数）。
- **关键内核诊断事件清单**（必须带稳定 `event_code` 结构化字段）：

| `event_code` | 日志级别 | 关键结构化字段 | 典型触发与诊断价值 |
| --- | --- | --- | --- |
| `HEAD_CAS_CONFLICT` | `INFO` / `WARN` | `table_id`, `head_commit`, `attempt_id`, `conflict_class`, `retry_count` | 观测单表并发写入争抢、失竞四分类与退避频率 |
| `LEASE_EVENT` | `INFO` / `WARN` | `lease_unit`, `action` (`acquire`/`handoff`/`takeover`/`fenced`), `old_gen`, `new_gen`, `holder` | 追踪写单元租约移交、重启立即接管与旧写者 Fencing |
| `TXN_OUTCOME_UNKNOWN` | `ERROR` | `txn_id`, `attempt_id`, `table_ids`, `read_back_wait_ms`, `reason` | 标记不确定写或 2PC `intent` 缺失后的后台收敛与告警 |
| `READ_DEADLINE_EXCEEDED` | `WARN` | `query_id`, `table_id`, `deadline_kind` (`head_confirm_G`/`retention_T`), `elapsed_ms` | 诊断副本 Head 确认超时 `G = 10 s` 或查询超保留期 `T = 1 h` |
| `MEMORY_SPILL_TRIGGERED` | `INFO` / `WARN` | `query_id`, `operator`, `reclaim_source`, `spilled_bytes`, `engine_used_ratio` | 归因 85% 溢出水位或单查询预算触发的算子落盘 |
| `MEMORY_HARD_LIMIT_REJECT` | `WARN` | `query_id`, `requested_bytes`, `engine_used_bytes`, `hard_limit_bytes`, `wait_ms` | 归因 92% 硬限 OOM 拒绝与 `ReservedHeadroom` 保护 |
| `TABLE_ISOLATED_FAIL_CLOSED` | `ERROR` | `database_id`, `table_id`, `error_kind`, `object_key` | 单表存储损坏或未知特性触发 Fail-Closed 隔离告警 |
| `PERF_INTERVAL_TRACE` | `DEBUG`（按需） | `query_id`, `pipeline_id`, `task_id`, `os_tid`, `start_ns`, `end_ns` | 导出 Task ↔ OS 线程运行区间供外部 `perf` 离线火焰图归因 |

### 6.5 轻量只读运维 HTTP 端点

Ops HTTP 由 `brew-server` 在独立端口监听（默认 `127.0.0.1:9100`，可配置关闭），**仅允许 `GET`/`HEAD` 方法且严禁暴露任何 SQL 执行、表读写或配置变更端点**（所有管理操作一律经认证 SQL 会话完成）：

| 端点 | HTTP 状态码与载荷语义 | 实现逻辑与数据源 |
| --- | --- | --- |
| `GET /healthz` | 进程存活且 Tokio/Runtime 主事件循环响应正常返回 `200 OK`（JSON `{ "status": "ok", "node_id": "..." }`）；致命死锁或核心退出返回 `503` | 轻量非阻塞探针，不访问远端存储 |
| `GET /readyz` | 启动完成全部 8 步、`catalog/` 可用、未进入停机排空且关键监听存活返回 `200 OK`；启动中、停机排空中或 `catalog/` 不可用立即返回 `503 Service Unavailable`（附 JSON 原因，含 `diagnostic_history_degraded` 告警位但不阻断就绪） | 读取 Engine 原子 `ReadinessState` |
| `GET /metrics` | 返回 Prometheus Text Exposition Format (`text/plain; version=0.0.4`) | 与 `system.metrics` 直接共享同一 `MetricsRegistry`，涵盖查询 QPS/延迟、连接与会话数、3 级内存水位与 Spill、S3-FIFO 命中率、I/O 读放大、Cellar Head CAS/Lease/GC/2PC 与诊断丢弃计数 |

## 7. 模块化点分配置体系（`brew-common::config`）

### 7.1 六级来源优先级、变更作用域与 `SHOW`/`RESET` 语义

全部配置统一基于 `brew-common::config` 的模块化点分框架（`<prefix>.<field>`，如 `server.location`、`runtime.memory.soft_limit_ratio`、`vector.chunk_size`、`cellar.compaction_interval_ms`、`session.view_lag_ms`），重启与运行期合并严格遵循**六级来源优先级（低 → 高）**：

`Default < ConfigFile (TOML) < Env (BREWDB_*) < DynamicSystem (catalog/ ALTER SYSTEM) < Cli < Session`

- **环境变量点分映射**：`BREWDB_<PREFIX>__<FIELD>`（每个点对应一个双下划线，单下划线保留，例如 `BREWDB_RUNTIME__WORKER__THREADS` 对应 `runtime.worker.threads`）；CLI 参数高于持久化的 `DynamicSystem`，便于运维在应急启动时临时覆写；
- **运行期四层快照**：① `Static`（启动冻结）；② `Arc<ConfigOptions>`（动态系统配置经 `clone -> batch apply -> Extension::validate() + CrossValidator -> 原子发布` 无锁替换）；③ `SessionConfigOverrides`（稀疏会话覆盖，写时校验作用域与 `ceiling_key` 上限）；④ `QueryConfig`（每条查询冻结的不可变 `Arc<ConfigOptions>`，热路径 O(1) 无锁 `extension::<T>()`）；
- **`SHOW` / `RESET` / `ALTER SYSTEM RESET` 语义**：
  - `SHOW <prefix>.<field>` / `SHOW ALL` 遍历注册表生成脱敏视图（`sensitive = true` 的密钥/路径凭证统一掩码输出，与 `system.settings` 和 `pg_catalog.pg_settings` 同源）；
  - `RESET <prefix>.<field>` / `RESET ALL` 清除当前会话 `SessionConfigOverrides` 中对应覆盖，立即回落至当前生效的系统配置（`Cli` / `DynamicSystem` / `Env` / `ConfigFile` / `Default`）；
  - `ALTER SYSTEM RESET <prefix>.<field>`（需 `PrivilegeAction::ManageConfig`）从 `catalog/` Head Log 移除对应 `DynamicSystem` 持久化覆盖，原子回退至启动基线（`Cli` / `Env` / `ConfigFile` / `Default`）。

| 变更作用域（`ConfigMutability`） | 变更方式 | 生效范围与持久化 | 典型点分键示例 |
| --- | --- | --- | --- |
| **启动冻结（`StartupFrozen`）** | 仅启动前通过 Default/TOML/Env/CLI 指定，运行期 `ALTER SYSTEM` 与 `SET` 均拒绝 | 整个 Engine 生命周期不可变 | `server.location`、`server.brewtap_listen_addr`、`runtime.worker.threads`、`runtime.memory.limit_ratio`、`vector.chunk_size`、`runtime.io.direct_enabled`、`server.authz_mode` |
| **动态系统（`DynamicSystem`）** | 管理员经 `ALTER SYSTEM SET / RESET` 原子提交至 `catalog/` Head Log | 持久化跨重启，提交后立即对新查询与后台任务生效（副本按 `catalog/` Head 同步） | `pipeline.chunks_per_slice`、`runtime.memory.soft_limit_ratio`、`runtime.memory.spill_limit_ratio`、`runtime.memory.hard_limit_ratio`、`server.slow_query_threshold_ms`、`server.max_concurrent_queries`、`cellar.compaction_interval_ms` |
| **仅会话（`SessionOnly`）** | 任意会话经 `SET` / `RESET` 或协议启动参数覆盖 | 仅作用于当前 `Session`，不持久化 | `session.search_path`、`session.profile_mode` |
| **动态默认 + 会话覆盖（`DynamicSystemWithSessionOverride`）** | 系统默认经 `ALTER SYSTEM` 调整；单会话经 `SET` 覆盖且受 `ceiling_key` 系统上限封顶 | 系统默认持久化，会话覆盖不持久化 | `session.view_lag_ms`（`S < T`）、`session.query_timeout_ms`（封顶 `server.max_query_timeout_ms`）、`session.query_memory_limit_bytes`（封顶 `server.max_query_memory_limit_bytes`） |

强校验规则（原子事务流水线在启动期、`ALTER SYSTEM` 与 `SET` 均强制执行，覆盖跨字段不变量 V1–V8）：
- 内存水位必须满足 `0.50 <= runtime.memory.soft_limit_ratio < runtime.memory.spill_limit_ratio < runtime.memory.hard_limit_ratio <= 0.95`（V1，保护末端至少 5%–8% `ReservedHeadroom`）；
- `vector.chunk_size` 必须为 `1024` 整数倍且在 `1024..=65536` 之间，且与 `cellar.vortex_part_rows` / `cellar.vortex_row_group_rows` 保持对齐（V3）；
- 监听非回环地址且 `server.require_tls_non_loopback == true` 时必须提供合法可解析的 TLS 证书与私钥，且启用端口不得冲突（V4）；
- 会话 `session.query_memory_limit_bytes` 与 `session.query_timeout_ms` 不得超过 `server.max_query_memory_limit_bytes` / `server.max_query_timeout_ms`（V5），且 `session.view_lag_ms < T`（V2）。

### 7.2 服务层核心点分配置参数表

（内核 `runtime.*`、`pipeline.*`、`vector.*`、`cellar.*`、`exec.*` 参数分别见对应子系统设计文档；下表汇总 `server.*` 与 `session.*` 核心配置键）：

| 序号 | 点分配置键（`<prefix>.<field>`） | 默认值 | 生效级别 | 作用与安全边界 |
| --- | --- | --- | --- | --- |
| 1 | `server.location` | 必填（如 `file://...` / `s3://...`） | `StartupFrozen` | Cellar 统一对象存储原生数据与元数据根位置 |
| 2 | `server.node_id` | 自动生成 UUIDv7（可显式配置） | `StartupFrozen` | 节点稳定标识，写入租约、诊断历史、系统表与审计日志 |
| 3 | `server.brewtap_listen_addr` | `127.0.0.1:5433`（可配 UDS） | `StartupFrozen` | BrewTap V1 监听地址（空值则禁用） |
| 4 | `server.pgwire_listen_addr` | `127.0.0.1:5432` | `StartupFrozen` | PG Wire v3 监听地址（空值则禁用） |
| 5 | `server.ops_http_listen_addr` | `127.0.0.1:9100` | `StartupFrozen` | 只读 Ops HTTP（`/healthz`/`/readyz`/`/metrics`）监听地址 |
| 6 | `server.io_threads` | `min(4, max(2, cores / 4))` | `StartupFrozen` | `brew-server` 独立轻量 Tokio 网络池工作线程数 |
| 7 | `server.require_tls_non_loopback` | `true` | `StartupFrozen` | 非回环接入或使用 API Token 时强制 TLS 1.3 |
| 8 | `server.authz_mode` | `two_tier`（可选 `rbac_b`） | `StartupFrozen` | 授权引擎模式：Phase 1 默认固定两级策略，可切换 RBAC 方案 B |
| 9 | `server.max_sessions` | `1024` | `DynamicSystem` | 全局最大已认证并发会话数（未认证连接另有独立上限 `128`） |
| 10 | `server.max_concurrent_queries` | `max(16, runtime.worker.threads * 2)` | `DynamicSystem` | 全局并发执行查询准入上限 |
| 11 | `server.brewtap_max_frame_bytes` | `16777216`（`16 MiB`） | `StartupFrozen` | BrewTap V1 单帧载荷硬上限 |
| 12 | `server.brewtap_outbound_max_bytes` | `33554432`（`32 MiB`） | `DynamicSystem` | 单连接有界出站通道字节上限（计入受控内存并驱动 TCP 背压） |
| 13 | `server.brewtap_drain_max_bytes` / `server.brewtap_drain_timeout_ms` | `8 MiB` / `2000 ms` | `DynamicSystem` | 流式上传中断后限时限量排空在途输入以安全复用连接的上限 |
| 14 | `session.view_lag_ms`（`S`） | `1000` ms（`0` 为严格线性读） | `DynamicSystemWithSessionOverride` | 副本读视图滞后边界 `S`（写语句内部强制 `S = 0`，须满足 `S < T`） |
| 15 | `session.query_timeout_ms` | `300000` ms（`5 min`） | `DynamicSystemWithSessionOverride` | 请求总时限（封顶于 `server.max_query_timeout_ms`；`0` 表示受系统上限封顶） |
| 16 | `server.shutdown_grace_period_ms` | `30000` ms（`30 s`） | `DynamicSystem` | 优雅停机排空在途请求的宽限时长 |
| 17 | `server.slow_query_threshold_ms` | `1000` ms | `DynamicSystem` | 慢查询结构化日志触发阈值与诊断缓冲区高优保留判定线 |
| 18 | `server.diag_log_buffer_max_bytes` | `33554432`（`32 MiB`） | `StartupFrozen` | `System Log Writer` 异步有界诊断缓冲区容量上限 |
| 19 | `server.diag_history_retention_hours` / `server.diag_profile_retention_hours` | `168` h / `72` h | `DynamicSystem` | `system.query_history` 与 `system.query_profiles` 保留时长 |
| 20 | `server.audit_log_path` | 按配置启用（独立路径） | `StartupFrozen` | 安全审计独立 JSONL 输出目标（严禁与可丢弃诊断缓冲混用） |

## 8. 验收测试矩阵与故障注入清单

所有服务层能力均须通过以下 6 大类自动化端到端验收与故障注入套件（逐项对齐 L1 第 9 节与本设计全部不变量）：

| 编号 | 验收类别 | 测试构造与故障注入方法 | 通过判定标准 |
| --- | --- | --- | --- |
| **1** | **BrewTap V1 协议往返、单在途、背压与 `< 100 ms` 取消释放** | ① 覆盖 `ClientHello`/TLS/UDS/SCRAM/Token、`Query`/`Prepare`/`Execute`、`brew_vec_v1` 与 `arrow_ipc_v1` 往返、多语句与流式输入+`RETURNING` 前置拒绝；② 在请求在途期间于同连接再发 `Query` 验证单在途拒绝；③ 用限速慢客户端暂停读取 10 GiB 大结果集，观测出站通道与 `QueryBudget` 内存；④ 跨连接按 `QueryId` 发 `Cancel` 并测算 `MemoryReservation`、`BufferPin`/`CachedBlockPin` 与 Cellar `commit` Pin 归零耗时；⑤ 在流式上传中途分别触发客户端 `Cancel` 与服务端 `StopInput`（含超排空上限用例） | ① 帧格式与两套编码往返 100% 一致，非法组合在执行前拒绝；② 同连接并发业务请求确定性拒收；③ 慢客户端受 `server.brewtap_outbound_max_bytes` 封顶零 OOM，`PipelineTask` 挂起于 `WaitCause::OutputBackpressure` 让出计算核；④ 取消受理与原请求终态严格分离，取消传播至内存/Pin 释放延迟 **`< 100 ms`**；⑤ 限额内排空安全复用会话，超限确定断连 |
| **2** | **PG Wire v3 生态驱动兼容矩阵** | 使用真实 `psql`、`tokio-postgres`、`psycopg` 与 PostgreSQL JDBC 驱动连接测试：① `SSLRequest` 升级 TLS 1.3 + SCRAM-SHA-256；② Simple Query 与 Extended Query（`Parse`/`Bind`/`Describe`/`Execute`/`Sync`/`Flush`/`Close`）文本与二进制类型全覆盖；③ 单 `Sync` 内发多条查询验证**有序 Pipelining** 及中途出错跳至 `Sync`；④ 新连接发 `CancelRequest(pid, secret_key)` 终止长查询；⑤ 在显式事务 `Failed` 态发 `COMMIT`；⑥ 查 `pg_catalog` 与 `information_schema` 兼容视图；⑦ 发 PG `COPY IN/OUT` 线协议流 vs 执行 SQL `COPY FROM/TO` | ① 四大驱动握手、类型编解码、元数据自省与预备语句全通过；② 有序 Pipelining 100% 保序返回；③ `CancelRequest` 精准终止目标查询；④ `Failed` 态 `COMMIT` 返回 `ROLLBACK` 标签与 `ReadyForQuery('I')`；⑤ PG `COPY` 线协议流返回明确 `SQLSTATE 0A000`，SQL `COPY FROM/TO` 经 `brew-formats` 正常完成 |
| **3** | **认证安全策略、Phase 1 两级授权与 RBAC 方案 B 全矩阵** | ① 测试 SCRAM-SHA-256、API Token、mTLS 与 UDS Peer 认证，验证非回环与 Token 默认强制 TLS，制造 200 条未认证挂起连接检验 Engine 会话与预算；② `authz_mode = two_tier` 验证普通用户 vs 管理员隔离（含直调底层表函数防绕过）；③ `authz_mode = rbac_b` 测试：User 直授、Role 授权与 4 层 Role 继承合并、构造自环/间接环与并发交叉 `GRANT ROLE`、6 级客体与 `REWRITE`/`DIAGNOSE_READ`/`CANCEL_ANY`、`catalog/` Head CAS 持久化跨重启验证、会话 A `REVOKE` 后会话 B 下一语句立即执行；④ 核查安全审计日志 | ① 未认证连接占用 Engine Session 与 `QueryBudget` 恒为 `0`，非回环明文/Token 被默认拒收；② 两级策略与底层表函数防绕过 100% 生效；③ RBAC 方案 B 所有直授与多级继承精确合集，所有同步/并发成环 100% 被 DAG 校验拒绝，撤销对下一条语句即时生效零缓存陈旧窗；④ 全部认证/越权/授权变更均落盘审计日志且零明文密码或明文 Token 泄露 |
| **4** | **冷启动 Fail-Closed、优雅停机与 2PC/`CommitOutcomeUnknown` 契约** | ① 注入忽略条件写的伪后端验证 `probe_conditional_writes` 拦停，注入损坏 `catalog/` 拒绝启动，注入单表损坏验证精准表隔离；② 并发运行长读查询、未提交写事务与正处于 `Committing` 的单表/跨表 2PC 写入时发送 `SIGTERM`，测算 `/readyz` 切换时间与收尾行为；③ 注入 `Committing` 阶段存储超时构造 `CommitOutcomeUnknown`，验证结构化错误含 `txn_id` 且写节点按 `READ_BACK_WAIT` 后台收敛；④ 停机前模拟未决 2PC 崩溃后重启 | ① 非法后端与损坏 `catalog/` 100% 拒绝启动，单表损坏零波及健康表；② `/readyz` 立即翻 `503`，新连接被拒，可中止查询在宽限后取消，已进入 `Committing` 事务全部完成判定与持久化后才礼让释放租约退出；③ `CommitOutcomeUnknown` 必含 `txn_id` 且 `retryable = false`，绝不伪报已回滚；④ 重启后未决 2PC 自动收敛，停机后 `MemoryReservation` 与 `SpillManager` 临时文件严格归零 |
| **5** | **系统表、`EXPLAIN ANALYZE` 与 `/metrics` 账本一致性** | ① 并发运行活跃查询（含触发 Spill 与缓存 Pin）与写入，交叉核对 `system.sessions`、`system.running_queries`、`system.memory_pools`、`system.io_stats`、`system.cellar_tables`、`system.cellar_maintenance` 与 Ops HTTP `/metrics` 的逐项数值；② 同一查询执行 `EXPLAIN ANALYZE` 并比对 `system.query_profiles`；③ 尝试向 `system.*` 执行 `INSERT`/`DROP` 与 `DETACH system`；④ 验证 Ops HTTP 对 `POST`/`PUT` 及非法路径一律拒绝 | ① `system.*` 与 `/metrics` 在活跃查询数、受控内存占用、Spill 字节、Cellar Head `commit`/`floor`/文件数/租约代际上与真实运行时账本 **100% 一致**；② `EXPLAIN ANALYZE` 与 `system.query_profiles` 树结构及指标逐项一致；③ 所有对 `system` 的写或卸载操作均报 `PermissionDenied`；④ Ops HTTP 严格只读 |
| **6** | **异步诊断日志过载保护与历史表故障降级** | ① 暂停 `System Log Writer`，提交用户写入并用新视图立即确认可见而 `system.query_history` 尚不可见；② 混合压入大量普通快查询、慢查询与失败查询直至诊断缓冲区溢出，恢复后对账；③ 触发诊断容量超限清理；④ 仅破坏 `system.query_history` 底层存储对象后重启服务 | ① 用户提交延迟不受诊断日志暂停影响，零递归自日志；② 缓冲区溢出时慢查询与失败摘要优先保留，`system_log_dropped_total` 精确记录缺口；③ 提前清理严格先删最旧 `query_profiles` 再删最旧 `query_history`，用户表零受影响；④ 仅诊断历史损坏时成功降级启动，`/readyz` 携带降级标记，用户库读写与实时 `system` 视图全正常 |
