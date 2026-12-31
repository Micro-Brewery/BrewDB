# BrewDB Runtime、内存、块缓存、I/O 与 Pipeline 执行骨架详细设计

中文 · [English](../../en/design/runtime.md)

本文是 BrewDB 单机重写项目的第二份子系统详细设计文档，将[产品定位与设计目标（L0）](../arch/goal.md)、[总体架构（L1）](../arch/architecture.md)第 5 节与[Cargo Workspace、Crate 拓扑与基础契约](workspace.md)落实为 `brew-runtime` 与 `brew-pipeline` 两个 Layer 0 基础 Crate 的工程级详细设计，覆盖线程与工作池调度、无丢唤醒 Pipeline 执行骨架、分层内存管理与跨查询回收、S3-FIFO 抗扫描块缓存、`FileSystem` 与 Linux `io_uring` + 默认 `O_DIRECT` 异步 I/O 引擎、默认参数与观测指标以及模块级验收清单。

## 1. 模块边界与总体协作图

### 1.1 Crate 职责划分与依赖护栏

按照 [workspace.md](workspace.md) 定义的 Layer 0 拓扑规则，单机共享资源底座与 Morsel 驱动执行骨架严格拆分为两个独立库 Crate，通过 `brew-common` 保持与列式内存格式 `brew-vector` 的单向/双向解耦：

| Crate | 层级 | 直接内部依赖 | 核心职责边界 | 严禁越界行为 |
| --- | --- | --- | --- | --- |
| `brew-common` | Layer 0 | 无 | 纯 `std` 零外部依赖基座：提供跨层稳定 ID（`DatabaseId`、`QueryId` 等）、`BrewError`/`ErrorKind` 与模块化点分配置框架 | 不包含线程池、内存分配器、缓存淘汰策略、业务水位参数或 I/O 实现 |
| `brew-filesystem` | Layer 0 | `brew-common` | 统一路径和 URI、文件句柄、能力探测、条件写与本地直通 I/O 降级。 | 不得反向依赖 Runtime |
| `brew-runtime` | Layer 0 | `brew-common`, `brew-filesystem` | 单机共享资源与调度底座：`WorkerPool`、`MemoryManager`（含 `MemoryManagerConfig`）、`BufferManager`（S3-FIFO、`BlockId` 与仅暴露 `as_bytes()` 的 `CachedBlockPin`）、I/O 路由（`OpenPurpose`/`CachePolicy`）、`IoManager`（`IoBackend`）与共享 `Metrics` 接口 | 不得依赖 Vector、SQL、Cellar 或具体网络协议实现。 |
| `brew-pipeline` | Layer 0 | `brew-common`, `brew-vector`, `brew-runtime` | 纯 Morsel 驱动数据流执行骨架：`Source`/`Operator`/`Sink`、`Pipeline`/`MetaPipeline`/`PipelineBuilder`/`PipelineSchedule`、`Event` 依赖推进与 `PipelineTask`/`PipelineExecutor`（挂起/无丢唤醒/取消/早期状态回收） | 严禁依赖 SQL 解析、Catalog、Planner、`brew-exec` 或 `brew-cellar` |

该拆分守住两条核心架构边界：

1. **`brew-runtime` 与 `brew-vector` 保持双向零依赖。** `brew-runtime` 的 `BufferManager` 返回值类型 `CachedBlockPin`（`Send + Sync + 'static`，仅暴露只读 `as_bytes(&self) -> &[u8]`、`AsRef<[u8]>` 与 `Drop` 解固定，零依赖 `brew-vector`）；`brew-vector` 自身持有 `BufferPin` 契约，由同时依赖二者的共同下游 `brew-vortex` / `brew-cellar` 将 `CachedBlockPin` 零拷贝桥接进 `Buffer::Pinned`，彻底避免客户端与协议 Crate 被迫拉入单机 Runtime。
2. **`brew-pipeline` 位于 Layer 0，供 `brew-cellar` 与 `brew-exec` 共同复用。** `brew-cellar` 的后台 Data Compaction（含手动 Rewrite）与 `brew-exec` 的全部 SQL 查询、主键点查、DML 及批量写入均面向同一套 `brew-pipeline` 执行骨架编程，共享同一套 Morsel 调度、无丢唤醒、取消、内存记账与剖析机制，且彻底消除 `brew-cellar ↔ brew-exec` 循环依赖。

### 1.2 总体协作架构图

下图展示服务层网络池、Pipeline 执行骨架与 `brew-runtime` 内部各资源子系统之间的控制流（细线）与数据/I/O 流（粗线）：

```text
+-----------------------------------------------------------------------------+
| brew-server (独立轻量 Tokio 网络池：TCP / TLS / 协议分帧 / 背压 / 取消转发) |
+--------------------------------------+--------------------------------------+
                                       | 有界请求通道 & 批次流通道（计入内存预算）
                                       v
+-----------------------------------------------------------------------------+
| brew-engine / brew-exec (SQL 查询与写入)    | brew-cellar (Data Compaction) |
+--------------------------------------+------+-------------------------------+
                                       | 构建 PipelineSchedule / Event / Task
                                       v
+-----------------------------------------------------------------------------+
| brew-pipeline (Layer 0 · 纯 Morsel 驱动执行骨架)                            |
|   Source / Operator / Sink  |  MetaPipeline / Event  |  PipelineTask/Exec   |
|   (LocalState 保留挂起进度 · GlobalState 末用方即回收 · 7 态无丢唤醒状态机) |
+---------+-----------------------+-----------------------+-------------------+
          | 提交就绪 Task &       | 预留/移交/Spill 回调  | 零拷贝借用 CachedBlockPin
          | 归还 WorkerLease      |                       | & 块读/私有写/Spill 请求
          v                       v                       v
+-----------------------------------------------------------------------------+
| brew-runtime (Layer 0 · brew-common + brew-filesystem)                     |
|                                                                             |
|  +-----------------------+   +-----------------------+   +---------------+  |
|  | WorkerPool            |   | MemoryManager         |   | Metrics &     |  |
|  | - 固定同步 OS 线程    |   | - Engine root tracker |   | Profiler Hook |  |
|  | - 3 级优先级队列      |   | - Pool/Query nodes    |   | (与 system 与 |  |
|  | - 每核 Chase-Lev Deque|   | - Thread-Local Slab   |   |  EXPLAIN 同源)|  |
|  | - 后台 25% 配额与让出 |   | - 4 段水位 + 8% 预留  |   +---------------+  |
|  +-----------------------+   +-----------+-----------+                      |
|                                          | 统一受控预算与回收通知           |
|  +---------------------------------------+-------------------------------+  |
|  | BufferManager (分片 S3-FIFO)          | IoManager (双资源准入调度)    |  |
|  | - 64–256 分片并发哈希表               | - 需同时获批 IoBuffer + Permit|  |
|  | - BlockId=(Db,File,Ver,Idx)           | - 4 KiB 对齐页缓冲池          |  |
|  | - Small(10%)/Main(90%)/Ghost          | - 预读窗口动态收缩与背压      |  |
|  | - 按 QueryId 去重 Pin 上限            | - 15% 高优槽位专供提交/Flush  |  |
|  | - 未命中 ========> 经 IoManager 加载  | - Cellar 私有写/Spill/外文件直达|
|  +---------------------------------------+---------------+---------------+  |
|                                                          |                  |
|                                                          v                  |
|  +-----------------------------------------------------------------------+  |
|  | IoManager -> brew-filesystem (capabilities and bound handles)          |  |
|  +-----------------------------------+-----------------------------------+  |
|                                      | 可插拔 IoBackend                     |
|             +------------------------+------------------------+             |
|             v                                                 v             |
|  +-----------------------------------+   +-------------------------------+  |
|  | IoUringBackend (Linux 生产默认)   |   | PosixPoolBackend (跨平台回退) |  |
|  | - io_uring 异步批量提交/收割      |   | - pread / pwrite / fdatasync  |  |
|  | - 默认 O_DIRECT (对齐读 & 尾块处理)|   | - 专用小 I/O 线程池           |  |
|  | - 可选固定缓冲/固定 FD · tmpfs 降级|   | - macOS / 非 Linux / 禁 uring |  |
|  +-----------------------------------+   +-------------------------------+  |
+-----------------------------------------------------------------------------+
```

## 2. 线程模型与 `WorkerPool` 调度（`brew-runtime`）

进程日志如何关联执行时间片，参见 [CurrentThread 设计](current-thread.md)。

### 2.1 计算与网络/磁盘彻底解耦

BrewDB 将单机服务划分为三类隔离的执行域，避免任一域的抖动跨界放大：

1. **网络域（`brew-server` 独立轻量 Tokio Runtime）**：专责 TCP 监听、TLS 握手与加解密、BrewTap / PG Wire / Ops HTTP 协议分帧、连接超时、取消消息转发与流控背压。网络池默认仅配置少量异步工作线程（例如 2–4 线程），绝不直接执行 SQL 规划、向量化计算或阻塞磁盘 I/O；其与 `brew-engine` 之间通过**有界通道**传递请求与列式批次流（通道内缓冲计入全局内存预算），确保长耗时分析算子不会阻塞网络 reactor 或心跳/取消指令响应。
2. **计算域（`brew-runtime::WorkerPool` 专用同步 OS 线程池）**：维护固定数量的专用同步操作系统线程（默认 `runtime.worker.threads` 取可用并行度，Linux 支持按配置开启 CPU 亲和性绑定）。计算线程运行全同步的向量化算子热路径，无 `async`/`Future` 状态机轮询、无 `Pin`/堆分配切换开销。
3. **I/O 域（`brew-runtime::IoManager`）**：Linux 下通过 `io_uring` 异步批量提交与完成收割（低 CPU 占用的专用收割线程或事件循环），跨平台回退下由独立的小型 `PosixPoolBackend` 阻塞线程池执行 `pread`/`pwrite`/`fdatasync`。任何慢磁盘读写均通过 `PipelineTask` 挂起立刻归还计算核，计算线程永不原地阻塞等待磁盘。

### 2.2 三级优先级与每核 Work-Stealing

`WorkerPool` 对全部计算任务实行严格的三级优先级调度，兼顾低尾延迟交互点查、高吞吐分析扫描与后台物理维护：

| 优先级 | 枚举值 | 典型工作负载 | 调度与抢占策略 |
| --- | --- | --- | --- |
| 高 | `TaskPriority::Interactive` | 主键点查、短耗时交互式查询、显式事务提交收尾、MetaStore 关键元数据读 | 最高出队权；入队即置位前台压力信号并唤醒空闲核，压制后台任务借用 |
| 中 | `TaskPriority::Analytical` | 大规模列式扫描、多表 Hash Join、高基数分组聚合、全局 Sort/Window 与长报表 | 优先于 `Background`，在 `Interactive` 队列空时全速利用计算核；受活跃并行度上限约束 |
| 低 | `TaskPriority::Background` | Cellar Data/Index Compaction、TTL 过期清理、三段式 GC、Head Log 封批与增量 Checkpoint Pack、System Log Writer | 默认并发受 `runtime.worker.background_max_workers_ratio`（25%）约束；前台空闲可弹性借用，前台到达时在 Morsel/Chunk 边界快速让出 |

调度队列采用**每核本地 Chase-Lev Work-Stealing Deque + 按优先级分桶的全局注入队列（Global Injection Queues）**混合结构：

- **本地无锁快路径**：每个工作线程 `i` 持有专属 `LocalDeque[i]`（单生产者多消费者 Chase-Lev 队列）。同 Pipeline 连续产生的后续工作优先推入本地队列，工作线程以 LIFO 方式弹出以最大化 L1/L2 Cache 局部性。
  - 私有模块 [`crate::deque`](../../../crates/brew-runtime/src/deque.rs) 包含泛型队列及其并发测试。[`WorkerPool`](../../../crates/brew-runtime/src/worker_pool.rs) 为每个工作线程配置 256 个槽位，负责调度、全局队列和溢出策略。队列满时，工作池尝试在一次持锁期间将最旧的 32 项移入全局 Analytical 队列，把新任务留在本地。若无法领取整批任务，则将新任务提交到全局队列。
- **按优先级全局注入队列**：跨线程提交（来自网络层新请求、I/O 完成回调唤醒、`Event` 解锁下游 Pipeline）投入 `GlobalQueues[Interactive | Analytical | Background]`。
- **确定性取任务顺序（`poll_next_task`）**：
  1. 若 `Interactive` 全局队列非空（或每连续执行 `K = 16` 个本地时间片执行一次强制轮询），优先从 `Interactive` 队列取任务，杜绝分析任务在本地队列自循环饿死交互请求；
  2. 尝试从当前核 `LocalDeque[i]` 弹出（LIFO）；
  3. 依次扫描全局队列：`Interactive` → `Analytical` → `Background`（取 `Background` 前校验后台配额或弹性借用条件）；
  4. 按伪随机受害者顺序从其他核的 `LocalDeque[j]` 尾部窃取（FIFO，取较早提交的粗粒度任务以减少窃取频次）；
  5. 全部为空则经短暂自旋退避（例如 32 次 `spin_loop`）后进入 `futex`/`Condvar` 休眠，待新任务入队精确唤醒。

### 2.3 后台核配额、弹性借用与快速让出

后台维护任务与前台查询共享同一 `WorkerPool`，通过以下双层原子计数实现**空闲吃满吞吐、繁忙零抖动让出**：

- **静态配额**：`bg_quota = max(1, floor(runtime.worker.threads * runtime.worker.background_max_workers_ratio))`（默认取工作线程数的 `25%`，最少保留 1 核以防 Compaction/GC 彻底饿死）。
- **弹性借用（Elastic Borrowing）**：当 `fg_pending == 0` 且当前有未使用的前台空闲核时，允许后台任务以 `LeaseKind::BackgroundBorrowed` 借用超出 `bg_quota` 的核心，加速静默期 Compaction 与 Checkpoint。
- **Morsel/Chunk 边界快速让出**：
  - `WorkerPool` 维护 `fg_waiting_tasks: AtomicUsize`（`Interactive` + `Analytical` 全局队列及活跃待调度计数）与 `active_bg_workers: AtomicUsize`；
  - 任意高优先级任务入队时递增 `fg_waiting_tasks`；
  - 后台 `PipelineTask` 在每处理完一个 `Chunk`（默认 `8192` 行，对齐 `brew-vector` 的 `VECTOR_SIZE = 8192`）或领取下一个 Morsel 前调用 `lease.should_yield()`：若 `fg_waiting_tasks > 0` 且当前 `active_bg_workers > bg_quota`（或处于 `BackgroundBorrowed` 租约且存在 `Interactive` 等待任务），后台任务立即保留 `LocalState` 进度、将自身重新投入 `Background` 队列并销毁 `WorkerLease` 归还计算核。

### 2.4 `WorkerLease` 机制与核心 Rust 轮廓

Runtime 持有 `current_thread` 与[进程日志后端](../../../crates/brew-runtime/src/logging/mod.rs)。M0.3f 只在 `worker_loop` 成功领取任务、建立租约后绑定 [CurrentThread](current-thread.md)。每个时间片至多读取一次查询和可选任务编号，使用实际执行线程的索引，覆盖窃取与恢复。调度器将任务 `Arc` 留在栈上，`CURRENT_WORKER` 只路由本地队列。PipelineTask 复用原有编号，重新入队时升级已有的自身弱引用。

作用域覆盖 `run_slice`、归还租约、正常返回后的 `after_slice` 和捕获回调 panic 后的报告。在释放调度引用和下次轮询前恢复原身份。[进程日志](workspace.md#46-进程日志)只在过滤通过后复制身份值。内存仍按预留令牌归属结算。

每条 `Pipeline` 在受控活跃并行度上限（`max_active_tasks`）内通过 RAII `WorkerLease` 借用工作线程执行单个 `PipelineTask` 时间片（按固定拉取或排空次数切分）。`WorkerLease` 通过显式归还及 `Drop` 兜底保证**无论正常结束、`Blocked` 挂起、取消退出还是异常展开，租约、活跃并行度计数与后台核计数均确定性归还**：

```rust
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use brew_common::{BrewError, QueryId};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum TaskPriority {
    Interactive = 0,
    Analytical = 1,
    Background = 2,
}

#[derive(Debug, Clone)]
pub struct WorkerPoolConfig {
    pub threads: usize,                       // 默认取可用并行度
    pub pin_cpu_affinity: bool,                // 默认：false（生产可开启亲和绑定）
    pub background_max_workers_ratio: Ratio,  // 默认：0.25
    pub allow_background_elastic_borrow: bool, // 默认：true
}

pub trait RunnableTask: Send + Sync + 'static {
    fn query_id(&self) -> QueryId;
    fn task_id(&self) -> Option<usize> { None }
    fn priority(&self) -> TaskPriority;
    /// 在持有 WorkerLease 期间执行一个时间片；返回后由调用方归还 Lease。
    fn run_slice(&self, lease: &WorkerLease);
    fn after_slice(&self) {}
}

pub struct WorkerLease {
    pool: Option<Arc<WorkerPoolInner>>,
    worker_id: usize,
    priority: TaskPriority,
    borrowed_for_bg: bool,
    pipeline_concurrency_slot: Option<Arc<AtomicU32>>,
    yield_recorded: AtomicBool,
}

impl WorkerLease {
    pub fn worker_id(&self) -> usize { self.worker_id }
    /// 后台任务在 Morsel 或 Chunk 边界轮询，向前台工作让出借用的核。
    pub fn should_yield(&self) -> bool;
    fn release(&mut self) -> Option<Arc<WorkerPoolInner>>;
}

impl Drop for WorkerLease {
    fn drop(&mut self) {
        self.release();
    }
}

pub struct WorkerPool {
    inner: Arc<WorkerPoolInner>,
}

impl WorkerPool {
    pub fn new(cfg: WorkerPoolConfig) -> Result<Self, BrewError>;
    pub fn submit(&self, task: Arc<dyn RunnableTask>) -> Result<(), BrewError>;
    pub fn submitter(&self) -> WorkerSubmitter;
    pub fn worker_count(&self) -> usize;
    pub fn shutdown_graceful(&self);
}
```

## 3. `brew-pipeline` 执行骨架与无丢唤醒状态机

### 3.1 核心 Trait 与执行图抽象

`brew-pipeline` 向上层（`brew-exec` 与 `brew-cellar`）提供精简正交的算子与执行图契约，彻底屏蔽底层线程池和异步 I/O 竞态细节：

```rust
use std::any::Any;
use std::sync::Arc;
use brew_common::{BrewError, QueryId};
use brew_vector::Chunk;

/// 阻塞原因分类（与 L1 第 5 节三类阻塞场景严格对应）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitCause {
    SlowIo(IoToken),
    ExternalInput,
    OutputBackpressure,
}

pub struct WaitToken {
    pub cause: WaitCause,
    pub waker_slot: Arc<TaskWaker>,
}

pub enum SourceResult {
    HaveMore(Chunk),
    Finished,
    Blocked(WaitToken),
}

pub enum OperatorResult {
    NeedMoreInput,          // 当前输入 Chunk 消费完毕，可拉取下一批
    HaveMoreOutput,         // 本次产出了输出 Chunk，且当前输入仍有未产出数据
    Finished,               // 算子提前终止（例如 Limit 满额）
    Blocked(WaitToken),
}

pub enum SinkResult {
    NeedMoreInput,
    Finished,
    Blocked(WaitToken),
}

pub enum FinalizeResult {
    Finished,
    Blocked(WaitToken),
}

pub trait Source: Send + Sync {
    fn name(&self) -> &'static str;
    fn init_global(&self, ctx: &ExecutionContext) -> Result<Arc<dyn Any + Send + Sync>, BrewError>;
    fn init_local(&self, ctx: &ExecutionContext, global: &dyn Any) -> Result<Box<dyn Any + Send>, BrewError>;
    fn next_chunk(
        &self,
        ctx: &TaskContext,
        global: &dyn Any,
        local: &mut dyn Any,
    ) -> Result<SourceResult, BrewError>;
}

pub trait Operator: Send + Sync {
    fn name(&self) -> &'static str;
    fn init_global(&self, ctx: &ExecutionContext) -> Result<Arc<dyn Any + Send + Sync>, BrewError>;
    fn init_local(&self, ctx: &ExecutionContext, global: &dyn Any) -> Result<Box<dyn Any + Send>, BrewError>;
    fn execute(
        &self,
        ctx: &TaskContext,
        global: &dyn Any,
        local: &mut dyn Any,
        input: &Chunk,
        output: &mut Chunk,
    ) -> Result<OperatorResult, BrewError>;
}

pub trait Sink: Send + Sync {
    fn name(&self) -> &'static str;
    fn init_global(&self, ctx: &ExecutionContext) -> Result<Arc<dyn Any + Send + Sync>, BrewError>;
    fn init_local(&self, ctx: &ExecutionContext, global: &dyn Any) -> Result<Box<dyn Any + Send>, BrewError>;
    fn sink(
        &self,
        ctx: &TaskContext,
        global: &dyn Any,
        local: &mut dyn Any,
        input: &Chunk,
    ) -> Result<SinkResult, BrewError>;
    fn combine(
        &self,
        ctx: &TaskContext,
        global: &dyn Any,
        local: Box<dyn Any + Send>,
    ) -> Result<(), BrewError>;
    fn finalize(
        &self,
        ctx: &ExecutionContext,
        global: Arc<dyn Any + Send + Sync>,
    ) -> Result<FinalizeResult, BrewError>;
}
```

执行图的核心调度对象与生命周期约束如下：

- **`Pipeline`**：由唯一 `Source`、有序 `Vec<Arc<dyn Operator>>` 与唯一 `Sink` 组成的线性执行链。单条 `Pipeline` 按并行度派生若干并发 `PipelineTask`（受活跃并行度上限控制），共同向 `Source` 领取独立 Morsel（默认 `scan_morsel_rows = 65536` 行，内部再按 `vector_chunk_size = 8192` 行流式切分，对齐 `brew-vector` 的 `VECTOR_SIZE = 8192`，摊薄批调度开销并适配 L2 Cache）。
- **`MetaPipeline`**：将共享同一 `Sink` 及其 `GlobalState` 的一组 `Pipeline` 归为一个逻辑阶段（例如 `UNION ALL` 多分支写入同一聚合/连接构建侧 Sink）。
- **`PipelineBuilder` & `PipelineSchedule`**：物理算子仅通过受限 `PipelineBuilder` 声明 Pipeline 组成与上游依赖关系，禁止直接操作线程池；构建产物 `PipelineSchedule` 为不可变有向无环阶段图（DAG）。
- **`Event` 依赖推进**：每个执行阶段封装为 `Event`（包括 `PipelineEvent`、`FinalizeEvent` 与 `CompleteEvent`），内部维护原子计数器 `pending_dependencies: AtomicU32` 与 `pending_pipelines: AtomicU32`：
  - 当某个 `MetaPipeline` 下的每条 `Pipeline` 完成全部 Task 并完成 `Sink::combine` 后，对 `pending_pipelines` 执行 `fetch_sub(1, AcqRel)`；
  - 计数归零的唯一线程触发该 `MetaPipeline` 的 `FinalizeEvent`（例如 Hash Join Build Finalize 构造并发布紧凑 Runtime Filter，或 Sort Finalize 完成局部 Run 目录封装）；
  - `FinalizeEvent` 完成后递减所有下游依赖 `Event` 的 `pending_dependencies`，归零即向 `WorkerPool` 提交下游 Probe/Merge `PipelineTask`，天然保证构建侧先于探测侧启动。
- **`LocalState` 与 `GlobalState` 的提前回收**：
  - 每个任务为 Source、每个中间算子位置和 Sink 各创建一份 `LocalState`（`Box<dyn Any + Send>`）。它随任务迁移，保存批内游标等私有数据。挂起时，`PipelineExecutor` 另行保留待处理的输入 `Chunk`。成功结束时，`Sink::combine` 接管 Sink 的局部状态，其余局部状态随任务释放。
  - 每次执行时，同一分支内的任务共享该分支的 Source 状态和各中间算子位置的共享状态。同一阶段的所有分支共享一份 Sink 状态。以 DuckDB 的中间算子为例，`OperatorState` 对应这里的 `LocalState`，`GlobalOperatorState` 对应 `GlobalState`。BrewDB 用这两个别名统一表示三种角色的状态，具体类型由各自的 `init_local` 和 `init_global` 决定。
  - `GlobalState` 由 `Arc<dyn Any + Send + Sync>` 管理。上游 `MetaPipeline`、`FinalizeEvent`、下游消费 Pipeline 及任意访问该状态的**在途 I/O 回调**各自持有 `Arc` 引用。当最后一个使用方（含在途 I/O）完成访问并释放 `Arc` 时，`GlobalState` 及其持有的哈希表、物化缓冲与内存预留立即释放回收，无需等待整条查询结束。

#### M0.3c 执行契约

`PipelineBuilder::add_stage` 将各分支绑定到阶段共享的 Sink，只接受已声明且互异的上游阶段 ID。`PipelineSchedule::execute` 每次创建独立的计数器与状态，每个分支最多派生 `min(max_active_tasks, worker_count)` 个任务。Source 分配 Morsel，执行器保留尚有输出的算子输入，优先排空最下游的输入。`NeedMoreInput` 与 `Finished` 可携带最后一批非空输出。返回阻塞时须保留尚未消费的输入。每个成功任务执行一次 Combine，最后一个分支触发 Finalize，Finalize 完成后才释放下游依赖。

`PipelineSchedule::execute_with_config` 提交任务前从 `QueryConfig` 读取一次 `PipelineConfig`，将 `pipeline.chunks_per_slice` 固定到本次执行，挂起、迁移、续算均沿用原值。`execute` 使用默认值 8。每个时间片开始时分别清零拉取和排空计数。Source 每次返回 `HaveMore`（含空批）计一次拉取，Sink 返回 `NeedMoreInput` 或算子产生空输出计一次排空。任一计数达到预算就让出，第 8 批可在送入 Sink 之前就触发让出。后台任务仍可因前台压力更早让出。预算独立于批大小和扫描单元行数，不计时也不自适应。向量批大小和扫描单元行数由各自模块负责，当前未注册相应的 Runtime 键。

`WorkerSubmitter` 仅弱引用线程池。Engine 持有线程池与 I/O 管理器直至执行结束。`RunnableTask::after_slice` 在归还租约后提交挂起或续算。每次等待通过 `prepare_suspend` 创建独立的一次性唤醒器，Finalize 也可使用。即使同步收到通知，也须通过 `Blocked` 返回本次令牌。旧唤醒器无法影响下一次等待。

`submit_io` 在提交前登记守卫。将守卫移入完成回调，发布结果后释放守卫，出错时调用 `fail`。可取消读传入管理器并使用 `IoManager::try_submit_read_async`，准入不足时立即返回错误。必须完成的独立操作使用 `track_io`，每个回调都需持有其访问的共享资源。`Execution::wait` 在计算线程池外调用，任务和 I/O 登记表均清空后才返回。丢弃执行句柄会请求取消。

### 3.2 无丢唤醒原子状态机（核心并发不变量）

`PipelineTask` 的生命周期在逻辑上分为 **4 个核心阶段**——`待命（Idle/Ready）`、`运行中（Running）`、`挂起与竞态过渡（Suspending / Suspended / WokenWhileSuspending）`、`终态（Done）`——并在底层精确编码为 **7 个原子 `TaskState` 状态值（`AtomicU8`）**，辅以独立 `CancelToken`（`Arc<AtomicBool>` + 取消原因）与在途 I/O 引用计数 `inflight_io: AtomicU32`，构成无锁且严格可证明的无丢唤醒控制块：

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum TaskState {
    Idle = 0,                 // 初始创建，尚未调度
    Ready = 1,                // 已入队等待工作线程认领执行
    Running = 2,              // 正在某工作线程上持有 WorkerLease 执行
    Suspending = 3,           // 即将挂起，正在注册/等待异步资源，尚未完全释放执行权
    Suspended = 4,            // 已完成挂起并归还 WorkerLease，等待唯一唤醒者重新入队
    WokenWhileSuspending = 5, // 处于 Suspending 窗口内已被完成回调抢先唤醒
    Done = 6,                 // 终态（正常完成、错误或取消），永不再入队
}

pub struct TaskControlBlock {
    pub state: AtomicU8,
    pub cancel: Arc<CancelToken>,
    pub inflight_io: AtomicU32, // 所有未完成异步 I/O 的在途计数（含已取消但内核未归还的 I/O）
}
```

#### 状态流转图

```text
                    submit()
  [Idle] -----------------------------> [Ready] <-----------------------------------+
                                          |                                         |
                                    worker pop                                      |
                                          v                                         |
                                      [Running] <---+                               |
                                      /   |   \     | (继续时间片/抢先唤醒自恢复)     |
               complete/error/cancel /    |    \    |                               |
                                    v     |     \   |                               |
                                 [Done]   |      +--+                               |
                                    ^     | prepare_suspend()                       |
                                    |     v                                         |
                                    | [Suspending] --- wake() 抢先抵达 ---> [WokenWhileSuspending]
                                    |     |                                         |
                                    |     | commit_suspend()                        | worker 检测到抢先唤醒
                                    |     v                                         | -> submit() 或自续跑
                                    | [Suspended] -------- wake() 正常抵达 ---------+
                                    |     |
                                    +-----+ (cancel() 生效时直接收敛至 Done)
```

#### 完整状态转换表与内存序要求

| 当前状态 | 触发事件 | 执行线程 | 原子操作与内存序 | 目标状态 | 后续动作与不变量 |
| --- | --- | --- | --- | --- | --- |
| `Idle` | `schedule()` | 调度器 | CAS `Idle -> Ready` (`AcqRel`) | `Ready` | 将 Task 提交进 `WorkerPool` |
| `Ready` | `begin_slice()` | 工作线程 | CAS `Ready -> Running` (`AcqRel`) | `Running` | 入口立即检查 `CancelToken`；若已取消则转清理并置 `Done` |
| `Running` | 时间片让出 / 后台让出 | 工作线程 | CAS `Running -> Ready` (`AcqRel`) | `Ready` | 保留 `LocalState`，先归还 `WorkerLease`，再重新入队 `WorkerPool` |
| `Running` | 正常完成 / 错误 / 取消 | 工作线程 | `store(Done, Release)` | `Done` | 触发清理逻辑（若 `inflight_io == 0` 则立即回收，否则交由最后归还的 I/O 回调回收） |
| `Running` | 发起阻塞操作前（`enter_suspending`） | 工作线程 | CAS `Running -> Suspending` (`AcqRel`) | `Suspending` | **必须在向 `IoManager`/通道暴露 `TaskWaker` 之前完成**，锁定竞态窗口 |
| `Suspending` | 异步回调抢先 `wake()` | I/O 或通道线程 | CAS `Suspending -> WokenWhileSuspending` (`AcqRel`) | `WokenWhileSuspending` | **回调不入队**，由仍持有执行权的工作线程接管恢复，杜绝双唤醒 |
| `Suspending` | 算子返回 `Blocked` 后提交挂起（`commit_suspend`） | 工作线程 | CAS `Suspending -> Suspended` (`AcqRel`) | `Suspended` | 提交挂起之前已归还 `WorkerLease` |
| `WokenWhileSuspending` | 工作线程尝试 `commit_suspend` 失败 | 工作线程 | CAS `WokenWhileSuspending -> Ready` (`AcqRel`) | `Ready` | 检测到 `CancelToken` 则转 `Done`；否则由已归还租约的工作线程唯一一次重新入队 |
| `Suspended` | 异步回调正常 `wake()` | I/O 或通道线程 | CAS `Suspended -> Ready` (`AcqRel`) | `Ready` | 若 `CancelToken` 已置位则改为 `Suspended -> Done` 并触发清理，**绝不重新入队**；未取消则唯一一次入队 `WorkerPool` |
| `Ready`/`Running`/`WokenWhileSuspending`/`Done` | 重复或迟到的 `wake()` | 任意回调线程 | CAS 失败读取现态 (`Acquire`) | 原状态不变 | 无副作用空操作（若已 `Done` 且为 I/O 回调，仅执行 `inflight_io.fetch_sub(1, AcqRel)`） |

#### 同纳秒并发竞态正确性证明（无丢唤醒、无双唤醒、无重复消费）

假设工作线程 `W` 在执行 `Source::next_chunk` 或 `Operator::execute` 时发起异步 I/O 并返回 `Blocked(WaitToken)`，而 I/O 完成线程 `C` 在同一纳秒调用 `wake()`：

1. **前置顺序约束**：`W` 在把 `TaskWaker` 注册到 `IoManager`（或外部输入/输出通道）**之前**，必须先完成 `Running -> Suspending`（`AcqRel`），涉及 I/O 时还须对 `inflight_io` 执行 `fetch_add(1, AcqRel)`。
2. **互斥全序线性化点**：`W` 的 `commit_suspend`（CAS `Suspending -> Suspended`）与 `C` 的 `wake`（循环尝试 CAS `Suspending -> WokenWhileSuspending` 或 `Suspended -> Ready`）均作用于同一原子变量 `TaskControlBlock::state` 的单次 RMW 操作，在硬件缓存一致性协议下必然形成严格的全局全序：
   - **情形 1（`W` 先于 `C` 完成线性化）**：`W` 归还 `WorkerLease` 后将 `state` 置为 `Suspended`；`C` 随后的 CAS 看到 `Suspended` 并唯一地将其置为 `Ready`，随后向 `WorkerPool` 提交 Task **恰好一次**。
   - **情形 2（`C` 先于 `W` 完成线性化）**：`C` 将 `state` 置为 `WokenWhileSuspending` 并直接返回（不提交）；`W` 随后的 `commit_suspend` CAS 必然失败并观察到 `WokenWhileSuspending`，由 `W` 将状态迁移至 `Ready`（或转回 `Running`）并提交 **恰好一次**。
3. **不变量结论**：
   - **绝不丢唤醒**：`C` 的通知要么由 `C` 自己在 `Suspended -> Ready` 入队，要么被记录在 `WokenWhileSuspending` 由 `W` 必然观测并接管；不存在双方同时退出的路径。
   - **绝不双唤醒**：任何时刻最多只有一个线程能把状态迁移到 `Ready` 或持有 `Running`，因此同一个 `PipelineTask` 绝不会被两个工作线程并发执行。
   - **绝不重复消费同一批数据**：由于 `PipelineTask` 全程单线程独占 `LocalState`，挂起前游标与输入 Chunk 状态已冻结，唤醒后恰好执行一次续算，任何迟到或重复的 `wake()` 均被状态机过滤。

### 3.3 协作式取消与资源安全清理

- **高频低开销取消检查**：`CancelToken` 为一次执行内共享的 `AtomicBool`，保留首个 `BrewError` 作为原因。`PipelineExecutor` 在以下三个安全点以 `Relaxed` 读检查取消标记（热点循环零锁）：
  1. 每处理完一个 `Chunk`（默认 `8192` 行，对齐 `brew-vector` 的 `VECTOR_SIZE = 8192`，兼顾 SIMD 吞吐与 L2 Cache 驻留）；
  2. 每次向 `Source` 领取新 Morsel 之前；
  3. 每次任务被唤醒（`Ready -> Running`）的入口处。
- **取消后的在途 I/O 与迟到回调处理**：
  - 任务检测到取消后，立即停止领取新 Morsel，对已登记的尚可中止 I/O 调用 `IoManager::cancel(token)`（保留提交判定与恢复所必需的操作），将任务状态收敛至 `Done` 并立刻归还 `WorkerLease`；
  - 已提交内核的 I/O 若未能被内核拦截并在取消后迟到完成，完成回调发现 `cancel.is_cancelled()` 或 `state == Done` 时，**严禁重新入队执行**，仅执行资源递减与清理。
- **确定性资源释放屏障（`inflight_io == 0`）**：
  - 每笔在途 I/O 的 `IoCompletionGuard` 持有对应 `FileHandle`、`CachedBlockPin`（若涉及）、对齐 I/O 缓冲区与 `GlobalState` 的 `Arc` 计数，并在 `Drop` 时对 `inflight_io` 执行 `fetch_sub(1, AcqRel)`；
  - 仅当底层内核确认停止访问缓冲区且 `inflight_io` 归零后，句柄引用才被释放、缓存块才解固定、缓冲区才归还池或 `MemoryManager` 扣减占用、算子私有 Spill 临时文件才执行 unlink 删除。

## 4. `MemoryManager` 分层记账、移交与跨查询回收

### 4.1 统一 Tracker 树与 RAII 预留

`Arc<MemoryManager>` 持有准入策略、配置、回收协调状态、Engine 根和五个池。所有节点均为 `MemoryTracker`，由 `MemoryScope` 标识根、`MemoryPool`、查询 ID 或可选的纯统计算子。子节点强持有父节点，弱引用管理器。管理器用弱引用索引活跃查询。

```text
Engine
├── BufferManager, MetaStore, IoBuffer, Background
└── Queries
    └── Query(QueryId)
        └── Operator（可选）
```

`MemoryMetricsSnapshot.root` 和其他层级使用同一种 `MemoryTrackerSnapshot`，包含可选限额、已占预算及峰值和受管 `AllocationStats`。根上限为 `min(limit_bytes, floor(available_bytes * limit_ratio))`。池和查询沿途检查限额，算子继承全部祖先限制。任一祖先拒绝时回滚此前的临时扣款。`MemoryReservation` 只持有一个 Tracker、字节数和优先级。`Allocation` 先释放存储，再归还凭证。通过 `Arc` 共享只计费一次。

Slab、凭证和分配对象使到根的路径保持有效。最后一个管理器引用释放后，即使线程尚有缓存额度也拒绝新增预留。缩容、跨线程最后析构和清空 slab 仍能正确归账。回收与 Spill 注册表只存弱引用，注册守卫强持有回调。分发时先取得强引用快照，释放注册表锁后再调用，允许回调持有凭证而不成环。

### 4.2 线程本地 Slab

普通请求不超过半个 slab 时可使用已预扣额度。补充时先尝试借一个完整 slab（默认 512 KiB），须严格低于回收阈值，否则按普通上限只申请差额。算子共享父节点 slab，只统计自身凭证字节。切换归属、退出 WorkerLease、调用 `flush_current_thread_slab()` 或线程退出会归还闲置额度。正常压力下释放可补充匹配的本地 slab，跨线程释放无需回到原工作线程。

### 4.3 独占移交

`transfer_to` 按节点身份找到最近共享祖先。先预扣目标到该祖先以下的路径，按需移交实际持有量，再归还源路径。共享祖先与根在整个过程中零波动。跨引擎或目标限额不足时保留原归属。`transfer_bytes_to` 可拆分预留，无需复制数据。

### 4.4 压力与回收

`MemoryManager::pressure()` 依据根已占预算（含 slab）分类。每次决策只读取一版 `MemoryManagerConfig`。`update_config` 整组校验，拒绝启动冻结项的变更，一次发布，失败保留旧值。三个比率满足 `0.50 <= soft < spill < hard <= 0.95`。达到向下取整的字节阈值即进入对应等级。

| `MemoryPressure` | 默认范围 | 行为 |
| --- | --- | --- |
| `Normal` | 低于 75% | 可在回收阈值以内补充 slab。 |
| `Reclaim` | 75% 至低于 85% | 依次收缩 I/O 预读、驱逐未固定缓存块、请求已注册写缓冲刷盘。 |
| `Spill` | 85% 至低于 92% | 按用量相对公平份额和可 Spill 字节排序，跨查询请求回收。只按实际归还量准入。 |
| `Critical` | 92% 及以上 | 普通准入可恰好达到 92%，最后 8% 仅供 `CriticalCommit` 提交、刷盘、同步和恢复。限时回收默认等待 5 秒，超时返回资源不足。 |

#### 核心 Rust 轮廓

```rust
use std::sync::Arc;
use std::time::Duration;
use brew_common::{BrewError, QueryId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryPool { Queries, BufferManager, MetaStore, IoBuffer, Background }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryScope {
    Engine,
    Pool(MemoryPool),
    Query(QueryId),
    Operator,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AllocationPriority {
    Normal,         // 受 92% HardLimit 约束
    CriticalCommit, // 专供事务提交、Flush、MetaStore 同步与恢复，可动用 8% ReservedHeadroom
}

pub struct ReclaimRequest {
    pub target_bytes: usize,
    pub urgency: u8,
}

/// 由可 Spill 算子向所属查询 Tracker 注册的异步回收挂钩
pub trait SpillHandle: Send + Sync {
    fn spillable_bytes(&self) -> usize;
    fn request_reclaim(&self, req: ReclaimRequest);
}

pub struct MemoryReservation {
    tracker: Arc<MemoryTracker>,
    reserved_bytes: usize,
    priority: AllocationPriority,
}

impl MemoryReservation {
    pub fn try_grow(&mut self, delta: usize) -> Result<(), BrewError>;
    pub fn grow_or_reclaim(&mut self, delta: usize, timeout: Duration) -> Result<(), BrewError>;
    pub fn shrink(&mut self, bytes: usize);
    /// 原子移交独占缓冲区所有权与计费；失败时原持有方保持不变。
    pub fn transfer_to(&mut self, target: &Arc<MemoryTracker>) -> Result<(), BrewError>;
}

impl Drop for MemoryReservation {
    fn drop(&mut self) { /* 经 Thread-Local Slab 或直接归还剩余 reserved_bytes */ }
}
```

### 4.5 受管分配（M0.3d）

`MemoryManager::pool_tracker` 与 `create_query_tracker` 返回 `Arc<MemoryTracker>`。将其交给 `Allocator::new`（普通优先级）或 `with_priority`。每个需统计的算子调用一次 `for_operator()`，跨任务克隆该分配器。叶节点只记录实际凭证字节数，拒绝设置本地限额，与父节点共享 slab。任务迁移无需在线程上绑定归属。

| 指标 | 含义 |
| --- | --- |
| `reserved_bytes`、`peak_reserved_bytes` | 已占预算，查询、池与引擎层包含 slab 未用余额。即使后续准入失败，临时预留也可能抬高峰值。 |
| `allocation_stats()` 或快照中的 `managed` | 当前持有的受管 Layout 容量，包含空闲池缓冲及 Arena 底层块，排除元数据、分配器内部余量和非受管内存。 |
| 累计字节数 | 静止时持有量 = 分配 + 转入 − 释放 − 转出。并发更新期间独立采样的原子字段可能存在时间差。移交不增加物理分配或释放总量。 |
| 进程 RSS | 操作系统独立观测的驻留量，含其他内存。释放底层块不保证 RSS 随之下降。 |

M0.3e 按线程分片累计字节数。Engine 和每个池各有 64 个按缓存行对齐的分片，Query 有 16 个，Operator 有 1 个。线程按固定序号取模选取分片。成功分配或释放时每层只更新一个原子计数，移交跳过共同祖先。释放可能发生在其他线程，因此采集时先对全部分片求和再相减。累计值按 2^64 回绕，并发采样出现的暂时负值按零展示，静止后精确。准入仍由预算控制。仅保留预留峰值 `peak_reserved_bytes`，各分片峰值可能发生在不同时刻，无法相加得到受管容量峰值。

`allocate(layout)` 自动预留。显式准入后，`allocate_reserved(layout, reservation)` 按值消费凭证，即使预算恰好用满也无需再扣款。归属节点身份与优先级必须完全一致。不匹配或空布局返回输入错误，额度不足或宿主返回空指针则返回资源不足。多余额度经 `shrink` 归还。所有错误均按 slab 策略归还整张凭证。调用者可提前拆分凭证以保留备用额度。

`Allocation` 持有清零的对齐存储和凭证，仅通过凭证获取归属。`resize(bytes)` 拒绝零长和布局溢出，保持对齐，调用宿主 `realloc`。增长先预批差额，再将新增尾部清零。缩小成功后才归还差额。准入失败或返回空指针时保留原地址、布局、数据、归属和受管统计。累计量仅记录成功的容量差额。宿主搬迁可能短时增加 RSS。显式另建替换块须同时获批两块完整额度。宿主或操作系统终止进程不在可恢复范围内。

`Arena::allocate(bytes, align)` 借出互不重叠的对齐字节切片，在地址稳定的底层块内检查并推进游标。只按底层块计费，超大请求单独分配足够大的块。独占 `reset` 至多保留首个常规块，复用时可能读到旧内容。独占 `clear` 或析构释放全部块。Rust 借用规则防止切片仍在使用时重置或释放。

对齐 I/O 池只消费一次准入凭证，空闲链表保留原分配对象供复用。回收、销毁池中空闲项或非缓存对象最后释放时才归还。独占移交成功后脱离回收池。下游可用地址稳定、只读的 `BufferPin` 封装分配对象。Pipeline 集成测试验证零拷贝切片、错位拒绝、解除 Pin 与跨线程最后释放，保持 Runtime 与 Vector 无依赖。

### 4.6 物理分配与宿主隔离

`brew-runtime/src/allocator.rs` 负责预算准入和 `Allocation` 生命周期。`arena.rs` 基于同一分配器提供字节 Arena。物理路径在编译期确定，凭证和内存块均不存后端标记，移交只改归属。未开启 `keg` 时，受管清零分配、扩缩和释放使用宿主的进程分配器。启用 `brew-runtime/keg` 后，三项操作均通过 `GlobalAlloc` 方法直接调用 `allocator/keg.rs` 中的 `KegAllocator`。库内不注册全局分配器，宿主可以让受管块使用 Keg、普通集合使用 System。

`brewdb` 保留进程默认分配器，直接依赖仅有 `brew-server`，不提供堆选择特性，也不开启 `brew-runtime/keg`。后续在启动流程中通过配置统一选择受管分配器。M0.3d 不增加分配器配置键或运行时切换逻辑。`brewtap` 不依赖 Runtime。

Keg 内部使用 mimalloc 2（`v2`、`no_thp`）和系统原语。工作区构建会合并 Cargo 特性，验证宿主和 Keg 两条路径时须分开调用 Cargo。

策略沿用 `63db6a1a` 的 `brew-cli`，去掉退出时的清理策略修改。1,025 至 131,072 字节向上归入二次幂尺寸，超对齐使用对齐接口。Linux x86_64 和 AArch64 上至少 256 KiB 且对齐不超过 4 KiB 的请求使用匿名映射。缓存上限为 256 段、256 MiB，按内核页边界切分，清零请求会擦除复用部分。扩容可原地使用相邻空闲段、移至其他缓存段、`mremap` 或复制。跨阈值时复制共同前缀，成功才释放旧块。见[实测报告](../../perf/1-managed-allocation.md)。

映射缓存由进程共享。`KegAllocator::cached_bytes()` 仅返回空闲映射字节。`trim(target)` 尝试释放指定字节数，按可用量截断后向上取整到内核页。`purge()` 摘出当时的全部空闲区间。两者均在缓存锁内按最旧优先顺序把区间摘到有界栈缓冲，解锁后执行 `munmap` 并返回成功解除映射的字节数。并发释放可能在调用返回前再次填充缓存。失败区间不再复用，可能仍占用映射。

`snapshot()` 返回 `cached_bytes`、`cached_ranges` 和饱和累积计数。新映射块能直接从足够长的空闲段取得时计为命中，需扩展较短区间也算未命中。两者都不统计 mimalloc 或映射块之间的扩缩。`trimmed_bytes_total` 只统计显式清理与压力清理成功解除映射的字节，`unmap_failures_total` 还统计超上限自动逐出时的失败次数。已摘出但尚未完成清理的页既不占缓存，也不计入已完成总量。这些指标不能推算 RSS 降幅或分配调用栈。

开启 `keg` 时，共享的 `MemoryManager` 可在同步回收和 Spill 回调后单向触发清理。Reclaim 按本次维护目标收缩，Spill 和 Critical 清空，根准入失败跳过水位时也可清空。仅 Slab 试探补充失败不会触发清空。管理器在一个回收等待步长（10 ms）内合并同级或降级的重复请求，压力升级或回调期间缓存净增加可立即再清理。清理为尽力而为，后续释放仍可重新填充。无后台任务，Keg 不反向调用 Runtime。物理清理不改变 Tracker 记账、逻辑回收量、准入结果或 Spill 目标。

## 5. `BufferManager` 抗扫描块缓存与 `CachedBlockPin` 契约

### 5.1 索引与并发分片

`BufferManager` 专责缓存原生库 Cellar 的可重读物理块（`.vortex` 数据块、4 KiB 对齐主键 LSM-SST 块、Deletion Vector 与元数据 Blob 块）。为在高核数并发扫描下消除全局哈希表锁竞争，同时严格防止跨库、跨文件与同路径替换引发的串读，索引采用以下设计：

- **全局唯一块键 `BlockId` 与物理文件标识 `FileId`（归属 `brew-filesystem`）**：严格遵循 [workspace.md](workspace.md) 第 4.1 节规范：
  ```rust
  #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
  pub struct BlockId {
      pub db_id: DatabaseId,    // u128 (UUIDv7)
      pub file_id: FileId,      // u128 (UUIDv7)
      pub file_version: u64,    // 物理版本代号，兜底同路径文件替换
      pub block_index: u32,     // 文件内逻辑块序号
  }
  ```
- **分片并发哈希表**：将索引与淘汰状态水平切分为 `runtime.buffer.shards` 个独立分片（默认 `64–256` 的 2 次幂，按 `next_pow2(runtime.worker.threads * 4).clamp(64, 256)` 自动配置），由 `mix64(hash(BlockId)) & (shards - 1)` 路由到目标分片。每个分片拥有独立的轻量 `RwLock`/`Mutex` 与独立 S3-FIFO 队列，将高核并发冲突降低两个数量级。
- **单飞加载合并（Single-Flight Coalescing）**：分片内每个槽位维护 `Loading` / `Resident` / `Evicting` 状态。多个并发扫描同时未命中同一 `BlockId` 时，仅首个未命中发起一次经 `IoManager` 的后端读取，其余请求挂起在同槽位等待列表中复用同一次加载结果，杜绝缓存击穿导致的重复 I/O 放大。

### 5.2 S3-FIFO 抗扫描污染淘汰策略

BrewDB 同时服务于“高频主键点查 / 热时间窗口指标”与“大规模全表扫描 OLAP”两类混合负载。传统 LRU 在高核下存在全局双向链表热点锁竞争，且单次大表全扫会迅速冲刷全部热点缓存块。为此，`BufferManager` 在每个分片内采用 **S3-FIFO** 淘汰算法：

```text
新加载块 (未命中 Ghost)                  未命中但命中 Ghost 指纹
        |                                         |
        v                                         v
+-------------------+   淘汰时 freq >= 1   +---------------------------+
| Small Queue (10%) | -------------------> | Main Queue (90%)          |
| FIFO 环形队列     |                      | FIFO + freq 递减二次机会  |
+---------+---------+                      +-------------+-------------+
          |                                              |
          | 淘汰时 freq == 0                             | 淘汰时 freq == 0 且
          | (且 pin_count == 0                           | pin_count == 0 且
          |  满足安全淘汰条件)                           | 满足安全淘汰条件
          v                                              v
+-------------------+                          释放底层缓冲并向
| Ghost Queue       |                          MemoryManager 归还额度
| (仅存 BlockId 指纹)|
+-------------------+
```

核心算法规则如下：

1. **三队列比例与无锁命中更新**：
   - **`Small Queue`**：占分片字节容量约 **10%**（`runtime.buffer.s3fifo_small_ratio = 0.10`）。所有常规未命中块以 `freq: AtomicU8 = 0` 进入 `Small` 队尾；
   - **`Main Queue`**：占分片字节容量约 **90%**。存放经验证的二次访问热点块；
   - **`Ghost Queue`**：纯元数据 FIFO 队列（不占用数据载荷内存，记录槽位数与 `Main` 容量相当），仅存储从 `Small` 无命中淘汰出来的 `BlockId` 指纹；
   - **命中快路径零链表移动**：缓存命中时无需获取分片写锁或挪动链表节点，仅对目标块的 `freq` 执行饱和原子加一（`min(freq + 1, 3)`，`Relaxed` 即可），极大提升多核只读吞吐。
2. **淘汰与晋升规则**：
   - 优先从 `Small` 队头扫描：跳过 `pin_count > 0` 或暂不满足安全淘汰条件的块（放回队尾或暂移固定集合）；若 `freq >= 1`，清零 `freq` 晋升至 `Main` 队尾；若 `freq == 0`，淘汰数据缓冲、归还内存额度，并将 `BlockId` 指纹记入 `Ghost`；
   - 当 `Main` 超容时从 `Main` 队头扫描：若 `freq > 0`，执行 `freq -= 1` 并重新插入 `Main` 队尾（提供二次机会）；若 `freq == 0` 且 `pin_count == 0` 且满足安全淘汰条件，直接淘汰并释放底层内存；
   - 当新加载块未命中主索引却命中 `Ghost` 时，表明该块属于“工作集略大于 `Small` 但存在复用的温热块”，直接晋升插入 `Main` 队尾。
3. **混合负载收益**：一次性 OLAP 全表顺序扫描的冷块只流经 10% 的 `Small Queue` 即被回收，完全不污染 90% `Main Queue` 中的主键 LSM 高层/热叶 SST、热表 Deletion Vector 与高频字典页。

### 5.3 按查询去重固定（Pin）与 `CachedBlockPin` 契约

为了兼顾 `brew-vector` 零拷贝扫描借用与防单查询钉死全部缓存（Pin Exhaustion），`BufferManager` 实现严格的**按查询去重固定**与极简只读 `CachedBlockPin` 契约（零依赖 `brew-vector`，由 `brew-vortex` / `brew-cellar` 桥接进 `Buffer::Pinned`）：

- **块级与查询级双层引用计数**：
  - 每个缓存块维护原子 `pin_count: AtomicU32`；
  - `BufferManager` 为每个活跃 `QueryId` 维护 `QueryPinTracker`（存储 `HashMap<BlockId, u32>` 本地引用计数与当前 `pinned_bytes: usize` 及 `max_query_pin_bytes` 上限）；
  - **去重计费语义**：同一查询对同一 `BlockId` 多次固定（例如同一块内多个列向量借用同一缓存页）时，仅首次固定将 `block.size` 计入 `QueryPinTracker.pinned_bytes`，后续重复固定只递增本地引用计数与 `block.pin_count`；直到该查询解除对该块的最后一次固定（本地引用计数归零）时，才从 `pinned_bytes` 扣除 `block.size`。
  - **超限拒绝**：若某查询首次固定一个新块将使 `pinned_bytes + block.size > max_query_pin_bytes`，拒绝固定并返回 `ErrorKind::ResourceExhausted`，阻止单查询钉死共享缓存。
- **`CachedBlockPin` 实现与安全淘汰**：
  - `CachedBlockPin`（`Send + Sync + 'static`）仅向外暴露只读 `as_bytes(&self) -> &[u8]`（及 `AsRef<[u8]>`），不泄露分片锁、S3-FIFO 状态或 `MemoryManager` 内部引用，也不依赖 `brew-vector`；
  - `Drop` 时原子递减 `QueryPinTracker` 与 `block.pin_count`，但**不立即释放内存**，该块仍保留在缓存中供后续复用；
  - 仅当 `pin_count == 0` **且**安全淘汰条件成立（例如非未刷盘写入缓冲）时，S3-FIFO 才允许淘汰该块；**只有淘汰并实际释放底层字节缓冲后**，才通过 `MemoryReservation` 向 `MemoryManager` 归还对应额度。

```rust
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU32};
use brew_common::{BrewError, QueryId};
use crate::id::BlockId;

pub struct CachedBlockPin {
    manager: Arc<BufferManagerInner>,
    shard_idx: usize,
    block_id: BlockId,
    query_id: QueryId,
    entry: Arc<BlockEntry>,
    offset: usize,
    len: usize,
}

impl CachedBlockPin {
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.entry.payload.as_slice()[self.offset..self.offset + self.len]
    }
}

impl Drop for CachedBlockPin {
    fn drop(&mut self) {
        self.manager.unpin_for_query(self.shard_idx, self.query_id, self.block_id, &self.entry);
    }
}
```

## 6. `FileSystem` 与 `IoManager`（Linux `io_uring` + 默认 `O_DIRECT`）

### 6.1 `FileSystem` 能力校验、`OpenPurpose`/`CachePolicy` 与句柄绑定

M0.4a 已将本地文件实现及物理文件标识迁入 `brew-filesystem`，Runtime 直接引用。`IoManagerConfig::filesystem_config()` 将已有的 `runtime.io.direct_enabled` 和 `runtime.io.align_bytes` 转为文件系统默认值，避免重复注册。

| 归属 | 类型与操作 |
| --- | --- |
| `brew-filesystem` | `FileSystem`、`FileId`、`FileHandle`、`FileIdentity`、`FsCapabilities`、`FileOpenOptions`、`DirectIoFallbackEvent`、URI 解析、能力探测、Direct I/O 降级与后端指标 |
| `brew-runtime` | `OpenPurpose` 的调度和缓存意图、`CachePolicy`、`BlockId`、`IoManager`、`BufferManager`、对齐缓冲池、提交保留槽位与背压 |

1. **打开与缓存。** Runtime 将用途映射为缓存策略及单次打开所需的访问选项。文件系统只处理后者，在产生副作用前检查能力。句柄绑定后端及物理版本，路径被替换后，旧句柄应继续读原版本或报版本失效，不能静默读入新版本。Runtime 用该身份构造缓存键。
2. **配置与依赖。** `FileSystemConfig` 管理文件系统默认值，`FileOpenOptions` 表达单次请求，`IoManagerConfig` 管理调度。移除文件系统对 `IoManagerConfig` 的引用，由装配方拆分配置并核对已有键和默认值。文件系统直接依赖 `brew-common`，Runtime 核心构建不引入 S3 客户端。
3. **后端差异。** Local、Memory 和 S3 共享范围读、元数据、列举、删除与条件写契约。只有本地句柄向 `io_uring` / POSIX 后端提供受生命周期保护的文件描述符。远端请求同样受 I/O 准入约束。禁止把 Copy + Delete 当作原子 rename，禁止将条件写降级为无条件覆盖。M0.4 验收见 [C1–C9](metastore-txn.md)。
4. **边界。** 本地后端封装暂存、文件同步、硬链接或替换、目录同步与版本防复用。Cellar 独立实现负责 Head CAS 的业务重试和不确定写判定。托管实现通过 Metastore 提交。对象存储模式下本地缓存和 Spill 不参与持久提交。

**统一文件系统。** `FileSystemRegistry` 在显式存储作用域内按 URI 最长完整挂载前缀解析。作用域包含端点及凭据身份，拒绝重复挂载，禁止跨作用域回退。`LocalFileSystem` 提供本地路径句柄，也可用 `at` 创建限定根目录的条件写挂载。后者拒绝直接打开描述符，避免绕过发布协议。`MemoryFileSystem`、`S3FileSystem` 共用异步键操作接口，调用前检查 `FsCapabilities`。描述符写入和同步保留在本地句柄路径，仅支持原生同文件系统的原子重命名。

**执行。** 可选 `brew-runtime/remote-io` 特性允许装配方用 `IoManager::enable_remote_io` 启动独立执行器，`s3` 特性额外启用 SDK。`try_submit_range` 在提交前一起取得槽位和受管缓冲区，本地阻塞键读取在阻塞工作线程上运行，S3 将响应分块写入已获批的缓冲区。`try_submit_remote` 按槽位准入客户端初始化、Head CAS 等非阻塞控制操作，调用方负责请求载荷预算。两个接口均返回 `IoToken`，可接入 `ExecutionContext::submit_io`。操作及槽位释放后仅通知一次。取消写入后仍需协议层核实结果，已执行的本地系统调用可能在取消后完成。HTTP 连接器统计请求尝试次数，保留 SDK 连接池和 TLS 设置。Engine 启动装配留待后续实现。

### 6.2 双路径路由

`IoManager` 按托管归属与操作类型实施清晰的双路径路由（逻辑路由与是否启用操作系统 `O_DIRECT` 解耦）：

| I/O 场景 | 路由路径 | 是否经共享 `BufferManager` | 预算与控制 |
| --- | --- | --- | --- |
| Cellar 可重读块读（`.vortex` 数据块、主键 LSM-SST 块、Deletion Vector/Blob 块） | `BufferManager` → 命中直接 Pin 返回；未命中 → `IoManager` → `brew-filesystem` | **是** | 共享缓存预算 + `IoManager` 双资源准入 + 按 QueryId Pin 上限 |
| Cellar 终态数据文件写出与 `fsync`/`fdatasync` | 直达 `IoManager` → `brew-filesystem` | **否（绕过）** | 计入 `IoBuffer` / 写缓冲预算 + 提交保留 I/O 槽位 |
| 独立 Cellar 元数据写与同步 | `IoManager` → `brew-filesystem` | **否（绕过）** | 计入 `MetaStore` 预算 + 提交保留 I/O 槽位 |
| 重算子 Spill 临时文件读写 | 直达 `IoManager` → `FileSystem` | **否（绕过）** | 计入 查询 Tracker / `IoBuffer` 预算 + 取消清理 |
| 外部裸文件扫描（外部裸 `.vortex`、Parquet、CSV）与 `COPY TO` 导出 | 直达 `IoManager` → `FileSystem` | **否（绕过）** | 计入 查询 Tracker / `IoBuffer` 预算 + 预读收缩与背压 |

### 6.3 可插拔 `IoBackend` 与 Linux 默认 `O_DIRECT` 工程设计

`IoManager` 通过可插拔的 `IoBackend` 抽象屏蔽操作系统异步 I/O 差异：

```rust
pub enum IoOp {
    Read { handle: Arc<FileHandle>, offset: u64, buf: AlignedIoBuf, len: usize },
    Write { handle: Arc<FileHandle>, offset: u64, buf: AlignedIoBuf, len: usize },
    Fdatasync { handle: Arc<FileHandle> },
    Fsync { handle: Arc<FileHandle> },
    Truncate { handle: Arc<FileHandle>, exact_len: u64 },
}

pub trait IoBackend: Send + Sync {
    fn backend_name(&self) -> &'static str;
    fn supports_direct_io(&self) -> bool;
    fn submit_batch(&self, ops: &[IoSubmission]) -> Result<usize, BrewError>;
    fn poll_completions(&self, out: &mut Vec<IoCompletion>, max_wait_us: u64) -> Result<usize, BrewError>;
    fn cancel(&self, token: IoToken) -> Result<(), BrewError>;
}
```

#### 1. Linux 生产后端（`IoUringBackend`）

- **异步批量提交与收割**：基于 Linux `io_uring` 维护提交队列（SQ）与完成队列（CQ）。`IoManager` 将并发抵达的多笔读/写/同步请求聚合成批，通过单次 `io_uring_enter` 提交并批量收割完成事件（CQE），显著摊薄系统调用开销并在 NVMe 队列深度上充分饱和设备带宽。
- **固定缓冲区与固定文件描述符优化**：在内核版本与 `RLIMIT_MEMLOCK` 允许时，将 `IoManager` 预先分配的 4 KiB 对齐页缓冲池大页区段注册为 `IORING_REGISTER_BUFFERS`（`READ_FIXED`/`WRITE_FIXED`），并对高频活跃的数据/SST 文件描述符槽位启用 `IORING_REGISTER_FILES`，消除每次 I/O 的内核页表固定（`get_user_pages`）与文件表引用计数开销；资源不足时自动透明回退至普通 `io_uring` `READ`/`WRITE`。

#### 2. Linux 默认 `O_DIRECT` 与 4 KiB 对齐缓冲池

尽管逻辑上绕过共享 `BufferManager` 并不强制要求操作系统 Direct I/O，但在 Linux 生产环境下，`IoUringBackend` **默认开启 `O_DIRECT`（`runtime.io.direct_enabled = true`）**，以实现三大工程目标：① 彻底消除 `BufferManager` 与 Linux OS Page Cache 之间的双重缓存浪费；② 使进程 RSS 紧密贴合 `MemoryManager` 受控预算，杜绝 OOM Killer 突袭；③ 释放 NVMe 直通 DMA 吞吐与可预测尾延迟。

配套的底层工程处理细化为三项确定性机制：

- **4 KiB 对齐页缓冲池（`AlignedBufferPool`）**：
  - `IoManager` 使用校验后的对齐值 `A`（默认 4096）。缓冲池每个底层块只消费一张 `MemoryPool::IoBuffer` 凭证，缓存容量继续计费。
- **任意非对齐读取的对齐扩展与精确切片**：
  - 上层请求任意逻辑区间 `[offset, offset + len)` 时，`IoManager` 计算：
    - `aligned_off = offset & !(A - 1)`（向下对齐至 `A` 边界）；
    - `aligned_end = (offset + len + A - 1) & !(A - 1)`（向上对齐至 `A` 边界）；
    - `aligned_len = aligned_end - aligned_off`；
  - 从对齐缓冲池申请 `aligned_len` 缓冲发起 `O_DIRECT` 读；完成后向调用方返回指向内部 `[offset - aligned_off .. offset - aligned_off + len]` 的零拷贝逻辑切片视图，并在指标中分别累加 `logical_read_bytes += len` 与 `backend_read_bytes += aligned_len` 以精确度量读放大。
- **顺序写 / Spill 对齐写与不足 4 KiB 尾块精确截断**：
  - Cellar 私有文件写出与算子 Spill 统一通过对齐写缓冲按 `N * A` 整块刷出，热路径全程保持 `O_DIRECT` 零额外拷贝；
  - 仅在文件关闭或最终 Flush 时出现长度 `tail_len` 非 `A` 整数倍的最后尾块时，执行精确长度收尾：
    1. **默认策略（补零直写 + `ftruncate` + `fdatasync`）**：将对齐缓冲尾部 `[tail_len .. align_up(tail_len, A)]` 置零，执行最后一次 `O_DIRECT` 写入完整对齐块，随即调用 `ftruncate(fd, exact_logical_file_len)` 精确裁剪文件逻辑长度，最后按需执行 `fdatasync` 持久化；
    2. **受限回退策略（短尾非 `O_DIRECT` 切换）**：若目标文件系统对 `O_DIRECT` 后立即 `ftruncate` 存在兼容限制或针对极小只写一次文件，通过临时清除 `O_DIRECT`（或使用预备的非直通句柄）精确写出 `tail_len` 字节并执行 `fdatasync`，保证最终文件长度与内容逐字节精确。

#### 3. 受限文件系统自动降级与跨平台回退

- **受限文件系统探测与降级**：在目录初始化或文件打开探测阶段，若操作系统返回 `EINVAL`（典型如内存盘 `tmpfs`、部分容器 `OverlayFS` 或不支持 Direct I/O 的挂载点）或用户显式设置 `runtime.io.direct_enabled = false`，`FileSystem` 与 `IoManager` 记录结构化告警日志并自动降级为 **Buffered I/O**；降级后对大顺序写出与 Spill 文件在 Flush/读完后调用 `posix_fadvise(fd, off, len, POSIX_FADV_DONTNEED)` 主动通知内核回收 Page Cache，抑制 RSS 膨胀。
- **跨平台透明回退（`PosixPoolBackend`）**：在 macOS、其他非 Linux 平台，或内核禁用 `io_uring`（如受限容器 `seccomp` 策略返回 `ENOSYS`/`EPERM`）的 Linux 环境上，自动透明回退至 `PosixPoolBackend`，由专用小型 I/O 线程池执行 `pread`/`pwrite`/`fdatasync` 并复用完全相同的 `IoManager` 准入、缓冲池与完成唤醒协议。

### 6.4 双资源准入、预读收缩与提交保护

`IoManager` 对全部后端请求实施三层流量治理，杜绝内存与 I/O 相互锁死以及分析风暴饿死写提交：

1. **双资源原子准入（杜绝占一项等另一项）**：
   - 发起任意 I/O 前必须同时获批 **① I/O 缓冲区 `MemoryReservation`** 与 **② 并发槽位 `IoPermit`**；
   - 准入器在单次尝试中依次请求两项资源：若任一项暂不可得，立即释放另一项已获资源并将请求置入有界等待队列（`PendingIoQueue`），绝不长期占着内存等待 I/O 槽位，也不占着 I/O 槽位等待内存。
2. **两级压力治理（先缩预读，再施背压）**：
   - 当 `MemoryManager` 进入 `>= 75% SoftLimit` 或 `IoManager` 排队深度超过高水位时，首先将所有扫描流的异步预读深度（`readahead_window`）指数级减半直至 `0`（仅保留当前按需读取），并累加 `io_readahead_shrink_total` 指标；
   - 若压力持续，暂停向普通扫描发放新的 `IoPermit`，返回 `WaitToken(WaitCause::SlowIo)` 挂起上游 `PipelineTask` 形成端到端背压。
3. **高优提交与恢复槽位隔离**：
   - 将总 I/O 并发槽位划分为通用池（默认 85%）与**提交/恢复保留池**（默认 `runtime.io.reserved_commit_ratio = 15%`，至少保留 2 个槽位）；
   - 事务提交持久同步（`fsync`/`fdatasync`）、Cellar 必要 Flush、MetaStore 同步及内存压力下的必要 Spill 回收优先使用保留槽位，并配合 `MemoryManager` 的 8% `ReservedHeadroom`，确保即便在全表扫描或重算子 Spill 风暴期间，前台持续写入与提交仍维持稳定低尾延迟。

## 7. 默认可配置参数与可观测指标清单

### 7.1 核心可配置参数默认值与调优边界

`RuntimeConfig::register` 一次注册 `WorkerPoolConfig`、`MemoryManagerConfig`、`BufferManagerConfig` 和 `IoManagerConfig` 四个命名空间。`brew-pipeline` 单独注册 `PipelineConfig`。两者共用 `config_namespace!` 和 `ConfigOptions`，遵循[配置来源与覆盖规则](server.md)。旧的扁平键没有别名。启动冻结项须重启，动态项更新后由调用方将新快照交给消费方。M0 未实现服务端热更新分发。

`MemoryManager::new(config, available_bytes)` 接收宿主提供的可用字节数，取显式字节上限和可用字节数乘比例向下取整的较小值。宿主负责确定容器或进程限制。`FileSystem::from_io_config` 与 `IoManager::new` 使用同一份已校验的直接 I/O 策略和对齐参数。 直接构造且只需字节上限时可传 `usize::MAX`。四份注册配置分别直接交给对应组件。默认查询限额用于新建 Tracker。

| 序号 | 键 | 默认值 | 生效范围 | 语义 |
| --- | --- | --- | --- | --- |
| 1 | `runtime.worker.threads` | `available_parallelism()` | `StartupFrozen` | 同步计算线程数，至少 1 |
| 2 | `runtime.worker.pin_cpu_affinity` | `false` | `StartupFrozen` | Linux 下按调用线程允许的 CPU 集合轮转绑定，失败则启动报错。其他系统拒绝开启 |
| 3 | `runtime.worker.background_max_workers_ratio` | `0.25` | `DynamicSystem` | 前台有压力时取线程数乘比例向下取整，最低 1 个 |
| 4 | `runtime.worker.allow_background_elastic_borrow` | `true` | `DynamicSystem` | 允许后台在前台空闲时借用工作线程 |
| 5 | `runtime.memory.limit_ratio` | `0.80` | `StartupFrozen` | 可用内存占比，范围 (0, 0.95] |
| 6 | `runtime.memory.limit_bytes` | `4 GiB` | `StartupFrozen` | 包括保留额度的引擎硬上限 |
| 7 | `runtime.memory.thread_slab_bytes` | `512 KiB` | `StartupFrozen` | 每线程的批量预留大小 |
| 8 | `runtime.memory.default_query_limit_bytes` | `512 MiB` | `DynamicSystem` | 默认单查询上限 |
| 9 | `runtime.memory.soft_limit_ratio` | `0.75` | `DynamicSystem` | 低成本回收起点，最低 0.50 |
| 10 | `runtime.memory.spill_limit_ratio` | `0.85` | `DynamicSystem` | 主动溢写水位，严格位于软限与硬限之间 |
| 11 | `runtime.memory.hard_limit_ratio` | `0.92` | `DynamicSystem` | 常规分配硬限，最高 0.95，余量保留给关键操作 |
| 12 | `runtime.memory.reclaim_timeout_ms` | `5000 ms` | `DynamicSystem` | 硬限下回收的总等待上限 |
| 13 | `runtime.buffer.capacity_bytes` | `1 GiB` | `StartupFrozen` | 共享缓存总容量 |
| 14 | `runtime.buffer.shards` | `64–256` | `StartupFrozen` | 根据可用并行度自动选择 2 的幂 |
| 15 | `runtime.buffer.s3fifo_small_ratio` | `0.10` | `StartupFrozen` | S3-FIFO 每分片 Small 队列的容量占比，范围 (0, 0.5] |
| 16 | `runtime.buffer.max_query_pin_bytes` | `256 MiB` | `DynamicSystem` | 每查询去重后的固定块上限 |
| 17 | `runtime.io.direct_enabled` | `cfg!(target_os = "linux")` | `StartupFrozen` | Linux 默认启用 O_DIRECT，受限文件系统回退到缓冲 I/O |
| 18 | `runtime.io.uring_enabled` | `cfg!(target_os = "linux")` | `StartupFrozen` | Linux 默认优先使用 io_uring，失败时回退到 POSIX |
| 19 | `runtime.io.align_bytes` | `4096 B` | `StartupFrozen` | 对齐下限，取 4096 至 65536 之间的 2 的幂 |
| 20 | `runtime.io.buffer_pool_bytes` | `128 MiB` | `StartupFrozen` | 对齐缓冲池上限，不小于对齐下限 |
| 21 | `runtime.io.max_concurrency` | `64` | `StartupFrozen` | 在途槽位数，至少 4 |
| 22 | `runtime.io.reserved_commit_ratio` | `0.15` | `DynamicSystem` | 提交和恢复保留比例，至少 2 个槽位 |
| 23 | `runtime.io.readahead_window_bytes` | `4 MiB` | `DynamicSystem` | 初始预读窗口，0 关闭 |
| 24 | `runtime.io.posix_pool_threads` | `4` | `StartupFrozen` | POSIX 后端线程数 |
| 25 | `runtime.io.uring_entries` | `256` | `StartupFrozen` | 提交队列深度，取 16 至 4096 之间的 2 的幂 |
| 26 | `runtime.io.admission_timeout_ms` | `5000 ms` | `DynamicSystem` | I/O 准入的总等待上限 |
| 27 | `pipeline.chunks_per_slice` | `8` | `DynamicSystem` | 正整数，每个执行时间片的拉取或排空上限 |

[内部常量](../../../crates/brew-runtime/src/constants.rs) 不参与注册和覆盖。WorkerPool 每线程本地环形队列容量为 256 项，满时溢出 32 项，每批最多窃取 32 项，连续本地出队 16 次后强制轮询全局队列，空闲时自旋 32 次。I/O 准入和内存回收的单次等待分别最多 5 ms 和 10 ms，均受剩余总超时限制。I/O 完成轮询最多 5000 µs，错误退避 1 ms。

### 7.2 运行时指标

独立服务进程只有一个 Engine。所有会话和挂载库共享 Runtime 和同一个[指标注册表](workspace.md#45-共享指标)。启动时各组件注册一次，创建会话或挂载数据库时无需再次注册。[Runtime 集成测试](../../../crates/brew-runtime/tests/metrics.rs)在两种构建下用真实组件验证以下组装方式。服务启动流程、`system.metrics` 和 HTTP `/metrics` 尚未接线。

```rust
let mut registry = MetricsRegistry::new();
let logger = RuntimeLogger::start(&options, &mut registry, std::io::stderr())?;
mm.register_metrics(&mut registry)?;
pool.register_metrics(&mut registry)?;
fs.register_metrics(&mut registry)?;
io.register_metrics(&mut registry)?;
cache.register_metrics(&mut registry)?;
#[cfg(feature = "keg")]
KegAllocator::register_metrics(&mut registry)?;
let snapshot = registry.collect()?;
```

每次注册先校验整批指标，全部通过才写入。发生冲突时已注册批次保持不变，启动流程应丢弃尚未对外发布的注册表。五个组件通过弱引用读取已有状态。组件状态销毁后，采集跳过该组样本，保留描述符。开启 `keg` 时，五个组件全部销毁后仍可采集进程映射缓存。关闭时没有 `keg.*` 描述符或样本。

指标采集在任务、分配和 I/O 路径不增加额外写入、字符串拼接或注册表查找。每组每轮只读一次所属组件快照。各字段加载之间状态仍可变化，采集面向管理操作，可能获取组件已有锁。

| 归属 | M0.3e–f 指标和维度 |
| --- | --- |
| RuntimeLogger | 单批进程指标覆盖写入、丢弃、输出失败、队列深度和容量，见 [§4.6](workspace.md#46-进程日志)。 |
| WorkerPool | `worker.*` 覆盖工作线程占用、配额、按 `priority` 分组的排队量、提交、完成、窃取、让出、异常与关闭状态。 |
| MemoryManager | `memory.*` 覆盖各水位、保留空间、压力等级（0 至 3）、活跃查询、回收、Spill 和拒绝次数。按 `domain` 列出 Engine 与五个池的限额、预留、预留峰值、受管容量、累计分配、释放和移交。根统计已包含子节点。 |
| BufferManager | `buffer.*` 覆盖缓存和队列占用、固定量、命中、未命中、S3-FIFO 变化、并发请求合并、压力回收和固定拒绝次数。 |
| FileSystem | `fs.*` 统计文件打开、直接与缓冲模式、回退、能力拒绝和缓存提示，不输出路径或事件文本。 |
| IoManager | `io.*` 覆盖对齐、并发、按 `lane` 分组的槽位与占用、内核环启用状态、预读、背压、同步、缓冲池缓存量及按 `operation` 分组的逻辑与后端总量。比率由对应总量派生。 |
| KegAllocator | 开启 `keg` 后，一次进程映射缓存快照提供 `keg.` 下的 `cached_bytes`、`cached_ranges`、`hits_total`、`misses_total`、`trimmed_bytes_total` 与 `unmap_failures_total`。空闲映射与 `memory.used_bytes`、`memory.reserved_bytes` 分开统计。 |

下表是后续消费端和扩展采集目标。按数据库与用途细分、I/O 计时、任务追踪、查询 Profile、历史持久化、系统表和 HTTP 导出仍在各自阶段交付。[直方图对照实验](../../perf/2-histogram.md)只测量指标本身的开销。

| 指标分组 | 核心指标项 | 维度标签 | 采集模式 |
| --- | --- | --- | --- |
| 逻辑与物理 I/O | `io_logical_requests_total`、`io_logical_bytes_total`、`io_backend_bytes_total`、派生**读放大比**（`backend_read_bytes / logical_read_bytes`） | `db_id`, `purpose` (`block_read`/`private_write`/`spill`/`metastore`/`external`) | 默认开启（汇总） |
| 缓存效率 | `buffer_hits_total`、`buffer_misses_total`、缓存命中率、`buffer_s3fifo_promotions_total`、`buffer_s3fifo_evictions_total`、`buffer_pinned_bytes` | `db_id`, `shard`（按需展开） | 默认开启（汇总） |
| I/O 延迟与治理 | `io_queue_latency_us`、`io_exec_latency_us`、`metastore_sync_latency_us`、`io_readahead_shrink_total`、`io_backpressure_wait_total` | `db_id`, `purpose`, `backend` | 默认开启（直方图/计数） |
| 内存与 Spill 回收 | `memory_used_bytes`、`memory_reserved_bytes`、`memory_headroom_used_bytes`、`memory_spill_triggers_total`、`memory_spilled_bytes_total`、`memory_reclaimed_bytes_total` | `domain`, `query_id`（活跃快照） | 默认开启（汇总） |
| 调度与取消/错误 | `worker_active_leases`、`worker_bg_yield_total`、`task_wait_duration_us`（按 `WaitCause` 分类）、`task_cancellations_total`（按 `CancelReason`）、`runtime_errors_total`（按 `ErrorKind`） | `priority`, `cause`/`kind` | 默认开启（汇总） |
| 单次 I/O 追踪与剖析 | 单笔 I/O 请求级时间线（提交/入队/完成时间戳、对齐扩展前后偏移长度、后端类型）、算子级详细 Profile、Task ↔ OS 线程运行区间（供离线 `perf` 归因） | `query_id`, `pipeline_id`, `task_id`, `os_tid` | 后续接入逐请求追踪后再注册开关 |

## 8. 模块级验收与故障注入清单

以下 10 项模块级验收测试直接落地在 `brew-common`、`brew-runtime` 与 `brew-pipeline` 的单元、并发压测与故障注入测试套件中（零 SQL 与存储引擎依赖即可确定性运行）：

| 编号 | 验收项 | 测试构造与故障注入方法 | 通过判定标准 |
| --- | --- | --- | --- |
| 1 | **单核慢读不阻塞热读 + 挂起/完成同瞬间无丢唤醒压测** | 将 `WorkerPool` 配置为 `runtime.worker.threads = 1`；注入可控延迟的模拟 `IoBackend` 构造慢未命中读（及慢外部输入/输出背压），同时提交热缓存命中读任务；另使用线程屏障在 100,000 次迭代中强制让 `commit_suspend` 与回调 `wake()` 同纳秒并发竞争 | 慢任务挂起立即让出唯一计算核，热读任务无阻塞率先完成；放行后慢任务准确续算；10 万次竞态压测结果：**0 次丢唤醒、0 次双唤醒、0 次同批数据重复消费** |
| 2 | **取消与迟到 I/O 安全清理** | 通过故障注入让一笔 Spill 写入与一笔缓存块加载延迟 200 ms 后才完成；在 I/O 在途期间触发 `CancelToken` 取消任务，并额外测试一次 I/O 返回写入错误 | 底层完成前 `inflight_io > 0`，文件句柄有效、`CachedBlockPin` 未提前解固定、对齐缓冲未提前释放复用；迟到完成回调**绝不重新入队**，仅递减 `inflight_io`；退出后内存预留、固定量与临时文件数全部严格归零 |
| 3 | **Thread-Local Slab 记账与 `transfer_to` 原子性** | 多线程并发在多个 查询 Tracker 间高频执行小额预留/释放并频繁切换 Task；构造独占缓冲 `A -> B` 移交，先使 `B` 预算不足再使 `B` 预算充足 | 所有任务结束后每 查询 Tracker 与 Engine 根 余额零漂移；`B` 额度不足时移交失败，`A` 仍保有所有权与计费；`B` 额度充足时所有权与计费同步切换；两次尝试期间 `root.reserved_bytes()` 均**零波动** |
| 4 | **四段水位触发跨查询 Spill 与 `ReservedHeadroom` 不可透支验证** | 设定受控小预算 Engine 根：依次压测至 75%（验证预读收缩 → S3-FIFO 淘汰 → Cellar Flush 回调顺序）、85%（查询 A 触发对超额查询 B 的 `ReclaimRequest`，记录 B 实际归还与 A 获批时序）、92%（持续施压超过 `runtime.memory.reclaim_timeout_ms`，同时并发发起 `CriticalCommit` 预留） | 75% 按序执行三步回收；85% 下仅在 B 实际归还足够字节后 A 才获批；92% 处普通查询在有限超时内返回 `ErrorKind::ResourceExhausted` 且绝不突破 92%；并发 `CriticalCommit` 在 8% `ReservedHeadroom` 内稳定获批 |
| 5 | **S3-FIFO 抗大表扫描污染对比测试** | 预热占缓存容量 60% 的热点工作集（模拟主键 SST 与高频字典页）进入 `Main Queue`，随后执行总量为缓存容量 5 倍的一次性顺序全表冷扫描，统计扫描期间及扫描后热点集的缓存命中率，并与同容量传统 LRU 对照 | S3-FIFO 将一次性冷扫块隔离在 10% `Small Queue` 内消化，热点工作集保留率与命中率显著高于传统 LRU（热点命中率无断崖式下跌），且无全局链表锁争抢 |
| 6 | **按 Query 去重 Pin 上限验证** | 设定单查询固定上限为 12 MiB；让 Query A 对同一个 8 MiB 缓存块固定两次、Query B 固定一次；随后 A 尝试额外固定另一个 8 MiB 块；接着 A 依次解除两次固定，最后 B 解除固定并触发淘汰 | 两次固定后 Engine 总缓存仅占 8 MiB，A 与 B 的 `pinned_bytes` 均为 8 MiB；A 申请第二个 8 MiB 块超过 12 MiB 上限被拒绝（`ErrorKind::ResourceExhausted`）；A 第一次解固定后仍计 8 MiB，第二次解固定后归零而 B 仍可读；B 解固定且块淘汰释放后 Engine 归还 8 MiB |
| 7 | **`O_DIRECT` 4 KiB 非对齐读/尾块截断精确性及 `tmpfs` 降级测试** | 在支持 `O_DIRECT` 的 Linux 本地文件系统上，对随机非对齐偏移与长度（如 `offset = 13, len = 5000`、`offset = 4095, len = 2`）执行读校验；执行结尾不足 4 KiB（如 `8192 + 37` B）的顺序写与最终 Flush/重开校验；再将目标路径指向 `tmpfs`（或关闭 `runtime.io.direct_enabled`）重复读写 | 非对齐读返回字节与源数据逐字节一致且准确上报 `backend_read_bytes >= logical_read_bytes`；尾块写入后磁盘精确文件长度为 `8229` B 且重开校验和通过；`tmpfs` 环境记录清晰降级告警并经 Buffered I/O + `posix_fadvise` 无报错通过 |
| 8 | **后台 Compaction 遇高优交互查询在 Morsel 边界快速让出测试** | 先仅运行后台 `Background` Compaction Pipeline 使其通过弹性借用占满 100% 计算核；稳定后突发注入一批 `Interactive` 点查任务，测量交互任务从提交到获取 `WorkerLease` 的排队尾延迟与后台活跃核数变化 | 后台任务在当前 Morsel/Chunk（默认 `8192` 行）边界立即检测到前台压力信号并归还借用的 `WorkerLease`，后台并发快速回落至 `<= 25%` 配额，`Interactive` 任务 P99 调度排队延迟受单 Chunk 计算耗时严格封顶 |
| 9 | 受管分配 | 准入后注入空指针，父级限额拒绝移交，临近限额扩缩，复用 I/O 缓冲，重置 Arena 并跨线程释放共享 Pin | 无重复计费，冲刷 slab 后无泄漏。失败保留原数据，仅统计底层块，移交全程引擎总量不变。 |
| 10 | 指标框架 | 注入重复序列和冲突批次，并发写入与采集，移交存活内存并销毁组件 | 批次注册失败不影响已注册的读取函数。在同一注册表核对五个组件及启用时的六项进程缓存指标。写入线程退出后总数精确，不重复计费。 |
