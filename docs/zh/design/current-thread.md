# BrewDB CurrentThread 与时间片身份归属设计

中文 · [English](../../en/design/current-thread.md)

**M0.3f 的 L2 实现与测量。** 在[单节点服务目标](../arch/goal.md)和[总体架构](../arch/architecture.md)下，每个进程只有一个 Engine，所有会话和数据库共用一个 Runtime。一个工作线程先后运行多个查询，同一个任务也能换线程继续执行。日志要回答的是“发出这条消息时，谁正在这个线程上执行？”

由 [WorkerPool](runtime.md) 在领取任务后，为一次同步时间片绑定一份可复制的身份。业务只写 `warn!("retrying read")`。Logger 过滤后在生产者线程读取副本，即使写线程延迟输出，消息仍归属于原时间片。

## 1. 版本演进与测量范围

| 版本 | 身份从哪里来 | 成本与边界 |
| --- | --- | --- |
| [重写基线 1e6d746f](https://github.com/Micro-Brewery/BrewDB/blob/1e6d746fc7cd3d3404f8d7f2f333c17013d0b117/crates/brew-runtime/src/worker_pool.rs) | `CURRENT_WORKER` 只保存池标识和本地双端队列。`RunnableTask` 有 `query_id()`，`after_slice(self: Arc<Self>)` 消费引用。 | [路线图](../roadmap.md) 已到 M0.3e。`brew-common` 有 metrics，尚无进程 Logger 或 CurrentThread。 |
| [PR #12](https://github.com/Micro-Brewery/BrewDB/pull/12) 的 M0.3f，固定在 `362f6249` | [worker_loop](https://github.com/Micro-Brewery/BrewDB/blob/362f624972cb24fab87ee71a5c2a3e013a538c1e/crates/brew-runtime/src/worker_pool.rs) 把调度已有的 `Arc` 移入 `CURRENT_WORKER` 的活动任务槽，两个回调借用任务。线程启动时安装 `TASK_READER` 函数指针，退出时移除。 | [日志模块](https://github.com/Micro-Brewery/BrewDB/blob/362f624972cb24fab87ee71a5c2a3e013a538c1e/crates/brew-common/src/logging/mod.rs) 只在事件通过过滤后回调任务读取查询和可选任务号，临时取走回调以防递归，并捕获 panic。派发时不复制身份，也不额外克隆任务。 |
| M0.3f 的 CurrentThread 实现 | 每次派发写入独立的 `ThreadStatus`。所有读者只复制值。 | 静默时间片也要取身份和恢复 TLS。每条启用的日志省去任务回调与借用，见[分项对照](../../perf/4-logging.md)与[归还租约的内联测量](../../perf/5-worker-lease-inlining.md)。 |

[PR #12 的性能报告](https://github.com/Micro-Brewery/BrewDB/blob/362f624972cb24fab87ee71a5c2a3e013a538c1e/docs/perf/4-logging.md) 比较 `1e6d746f`、`04ba1153` 和 `b3dd7fe3`。最新[实测](../../perf/4-logging.md)对照合并基线、`11b0d1d3` 与分层后的实现，覆盖定速和饱和生产者。

## 2. 借鉴 ClickHouse 的范围

| 源码 | 可借鉴的机制与限制 |
| --- | --- |
| [CurrentThread.h](https://github.com/ClickHouse/ClickHouse/blob/767a50c45b8222d1aa894d535531930fda4bd9d4/src/Common/CurrentThread.h) | 统一读取入口。该版本的 `current_thread` 是 `FiberLocal` 指针。BrewDB 同步工作线程只需标准库 TLS。 |
| [ThreadStatus.h](https://github.com/ClickHouse/ClickHouse/blob/767a50c45b8222d1aa894d535531930fda4bd9d4/src/Common/ThreadStatus.h) | 分开访问入口和状态。只取身份字段，省去查询上下文、计数器和内存跟踪器。 |
| [ThreadGroupSwitcher.cpp](https://github.com/ClickHouse/ClickHouse/blob/767a50c45b8222d1aa894d535531930fda4bd9d4/src/Common/ThreadGroupSwitcher.cpp) | 临时切换后恢复先前状态，考虑异常路径。这里只切换值。 |
| [ThreadStatusExt.cpp](https://github.com/ClickHouse/ClickHouse/blob/767a50c45b8222d1aa894d535531930fda4bd9d4/src/Interpreters/ThreadStatusExt.cpp) | 挂接时取得查询身份，解除时清理。其内存跟踪器换父节点和统计汇总超出本提案。 |
| [ExtendedLogMessage.cpp](https://github.com/ClickHouse/ClickHouse/blob/767a50c45b8222d1aa894d535531930fda4bd9d4/src/Loggers/ExtendedLogMessage.cpp) | 构造消息时复制可用的查询 ID。BrewDB 另取任务号和实际 worker 编号。 |

DuckDB 的 `parallel/thread_context.hpp` 将线程级分析器与 Logger 放在一起。BrewDB 已有独立的资源和观测接口，当前只需让它们能读取相同的身份。

## 3. 值与词法作用域

按[工作区约束](workspace.md)，`brew-runtime::current_thread` 仅依赖 `std` 和现有 `QueryId`。下例概括[现有实现](../../../crates/brew-runtime/src/current_thread.rs)。`TaskId`、`WorkerId` 只是封装现有 `usize` 编号的局部值类型，分别在一次执行和一个池内有效，不进入持久化或协议 ID 集合。两者定义在 `current_thread.rs`，跨层稳定的 `QueryId` 来自[稳定标识模块](../../../crates/brew-common/src/id.rs)。

例如，任务 7 在工作线程 0 上运行，随后由工作线程 2 恢复。两条记录的 `task_id` 都是 7，`worker_id` 从 0 变为 2。工作线程索引独立于操作系统线程 ID。类型封装能防止混用两个编号，无需生成新标识。

```rust
use brew_common::QueryId;
use std::{cell::Cell, marker::PhantomData, rc::Rc};

#[derive(Clone, Copy)]
pub struct TaskId(pub usize);
#[derive(Clone, Copy)]
pub struct WorkerId(pub usize);

#[derive(Clone, Copy)]
pub struct ThreadStatus {
    pub query_id: Option<QueryId>,
    pub task_id: Option<TaskId>,
    pub worker_id: Option<WorkerId>,
}

thread_local! {
    static STATUS: Cell<ThreadStatus> = const { Cell::new(ThreadStatus {
        query_id: None, task_id: None, worker_id: None,
    }) };
}

pub struct CurrentThread;

impl CurrentThread {
    pub fn status() -> ThreadStatus { STATUS.get() }

    pub fn scope<R>(next: ThreadStatus, f: impl FnOnce() -> R) -> R {
        struct Restore(ThreadStatus, PhantomData<Rc<()>>);
        impl Drop for Restore {
            fn drop(&mut self) { STATUS.set(self.0) }
        }
        let _restore = Restore(STATUS.get(), PhantomData);
        STATUS.set(next);
        f()
    }
}
```

`Cell` 按值读写，整份替换，缺失字段不继承外层。嵌套 A → B → A 在正常返回、提前返回、`Err` 与 panic 展开时都成立。RAII 守卫只存在于同步栈帧，调用者拿不到它，无法遗忘、乱序释放或跨线程转移。`PhantomData<Rc<()>>` 令其 `!Send + !Sync`，不分配 `Rc`。不暴露裸 setter 或 TLS 引用。进程 abort 没有恢复保证。

`!Send` 本身挡不住同线程挂起。`scope` 只覆盖闭包的同步调用。返回 Future 时先恢复，Future 在之后的 `poll` 中没有继承身份。禁止在作用域中运行可切换任务的嵌套执行器。未来如需异步归属，每次 `poll` 单独进入，在 `Pending`、`Ready` 或展开时立即退出。

## 4. 唯一绑定点与执行顺序

`worker_loop` 在 `poll_next_task` 成功、建立 `WorkerLease` 后才取身份。提交、入队、本地派生、唤醒和 Pipeline 算子都不绑定。无任务时，轮询、空转、停放和退出保持空状态。

```mermaid
sequenceDiagram
    participant W as WorkerPool
    participant C as CurrentThread
    participant T as RunnableTask
    participant L as RuntimeLogger
    W->>T: claim, read IDs once
    W->>C: scope(query, task, actual worker)
    W->>T: catch run_slice(&lease)
    opt enabled event
        T->>L: warn!(...)
        L->>C: status()
        C-->>L: copy into Record
    end
    W->>W: release lease once
    opt run_slice returned normally
        W->>T: catch after_slice()
    end
    opt caught task panic
        W->>L: WORKER_TASK_PANIC
    end
    W->>C: restore previous status
    W->>W: catch drop(task), count, poll again
```

1. **取身份。** 在无队列锁、无活动任务身份时，隔离调用只读、常数时间的 `query_id()` 和可选 `task_id()`，各至多一次。以当前 worker 编号为准。查询 ID 为 nil 时省略查询和任务号。查询有效但任务未编号时只省略任务号。若任一访问器 panic，`catch_unwind` 丢弃整对值，只绑定 worker，照常执行和归还 lease。取值期间的日志看到空状态，不会触发再次取值。禁止访问器阻塞、改变调度或依赖日志是否启用。
2. **执行。** 工作线程在作用域外持有调度已有的任务 `Arc`，在作用域内借用它。捕获 `run_slice` 的 panic 后也必须归还一次 lease，包括并行槽与后台配额。正常返回时才调用 `after_slice(&self)`，由它发布挂起或续调。取消、让出和业务错误沿用原状态机。`after_slice` 可使别的线程立即接手，当前线程仍持有自己的副本。
3. **退出。** 捕获任一回调的 panic 后，在作用域内写 `WORKER_TASK_PANIC`，不输出 panic 载荷。先恢复，再在外层单独捕获释放调度引用时的析构 panic。若仅析构失败，在空身份下报告，可用普通字段 `failed_worker_id` 标明来源。回调和析构都失败也只记一次 `panics_total`，每次派发只记一次 `completed_total`。取身份失败不计作执行失败。下一次轮询前不得残留身份。

## 5. 跨边界行为

| 场景 | 身份规则 |
| --- | --- |
| 窃取、挂起后恢复、子任务 | 每次领取都从任务重新取值。相同任务保留查询和任务号，worker 改为实际执行者。子任务用自己的编号，队列不携带提交者 TLS。 |
| I/O 与网络 | 提交时的同步代码仍在原片内。独立 I/O 线程、完成队列和网络执行器起始为空。唤醒只通知调度器。内联回调只能观察调用线程此刻的身份，不能据此推断被唤醒请求的归属。跨线程关联需由请求显式携带 ID。 |
| 后台工作 | 在池中执行的维护任务只绑定自己的有效身份。独立后台线程、日志写线程和新建线程默认全空。无查询时不生成虚构 ID。 |
| 内存与控制 | `Allocation` 始终按自身 `MemoryReservation` 的归属记账，只有已有的显式 `transfer_to` 成功才能改变归属。A 申请、B 释放仍冲减 A。TLS 不选择预算、修改 slab、授予权限或传播取消。 |

### 日志记录

沿用[服务设计](server.md)的进程日志初始化边界。服务在工作线程前安装 `RuntimeLogger`，执行作用域只由 Runtime 管理。停止接收并排空队列在工作线程退出之后。进程日志与 `system.query_history`、Profile 的后台持久化各自独立。

- 宏先按级别和 target 过滤并防止写线程递归。禁用时不计算字段或格式化参数，不读 `CurrentThread`，不为事件分配内存。每片绑定成本仍存在。
- 启用时，生产者在入队前调用一次 `CurrentThread::status()`，`Record` 按值持有身份。文本、JSON 和回退输出只消费记录。省略缺失字段，保留 `query_id`、`task_id`、`worker_id` 给自动归属，移除重复的手写字段。写线程不读生产者 TLS，也不持有任务。
- 保留有界非阻塞准入、丢弃统计、脱敏和输出失败处理。禁止在分配器、组件锁内或日志输出实现中记录。common 宏直接调用已注册的 `Logger` 接口。Runtime 无需身份回调，不引入 `LogContext` 或 Pipeline 显式绑定。

## 6. 迁移与后续范围

M0.3f 保留可选的 `RunnableTask::task_id()` 和借用式 `after_slice(&self)`。[PipelineTask](../../../crates/brew-pipeline/src/task.rs) 复用执行内编号，重新提交时升级现有弱引用。[WorkerPool](../../../crates/brew-runtime/src/worker_pool.rs) 持有调度引用，直至身份恢复后才释放。独立的 `CURRENT_WORKER` 只按池标识路由本地队列。Logger 无任务槽、身份回调或专用 TLS。

每次 poll 的绑定、共享 `ThreadGroup` 和资源汇总需另有真实消费者、生命周期规则与测量依据。本次保持内存治理策略不变。

## 7. 实现验收矩阵

运行 `cargo test -p brew-common -p brew-runtime -p brew-pipeline` 和 `cargo test -p brew-runtime --features keg`。[作用域探针](../../../crates/brew-runtime/src/current_thread.rs)单独统计状态读取次数，[派发与迁移测试](../../../crates/brew-runtime/tests/logging.rs)用通道控制窃取、续调重叠与写线程暂停。各[输出场景](../../../crates/brew-runtime/tests/process_logging.rs)隔离进程级 Logger。[Pipeline 唤醒竞争](../../../crates/brew-pipeline/src/task.rs)、[取消与让出](../../../crates/brew-pipeline/tests/execution.rs)、[内存结算](../../../crates/brew-runtime/tests/memory_manager.rs)均覆盖真实实现。

| 用例 | 操作 | 必须观察到 |
| --- | --- | --- |
| 作用域 | 从空状态进入 A，内层 B 清空任务号，分别返回成功、`Err`、捕获 panic。另起线程读取，并在退出后轮询作用域返回的 Future。 | 内层不继承 A 的任务号，每次恢复 A 再恢复空。新线程和之后的轮询均为空。 |
| 派发与过滤 | 同一 worker 依次运行 A、B。每片一次禁用 DEBUG、两次启用 INFO，另跑静默片。用探针分别记录取身份、日志读取、参数求值及分配。 | 每个正常片只取一组身份，两个 INFO 各读一次。禁用调用四项增量全零。静默片有绑定，无日志读取。 |
| 失败与复用 | 分别注入 nil、无编号、访问器中日志和 panic、执行 panic、续调 panic、析构 panic、执行与析构双失败。紧接成功任务。 | 缺失字段按第 4 节省略，访问器日志不递归。lease 归还一次，执行 panic 跳过续调。回调错误带本片身份，析构无身份，计数不重复，后继无污染。 |
| 挂起与迁移 | 强制两个 worker 窃取和恢复，记录归还 lease 与 `after_slice` 时的身份。重复 100,000 次唤醒竞争，加入取消与后台让出。 | 两处仍属当前片。原任务号稳定，worker 随实际执行者变化。无丢唤醒、重复执行或配额泄漏。 |
| 延迟输出 | 暂停写线程，A 发日志后换 B，独立 I/O 线程和后台线程也发日志。再恢复写入，另测队满、输出失败及回退。 | 文本和 JSON 中 A、B 不混淆，独立线程无身份。排空后深度为零，写入、丢弃与错误计数符合注入。 |
| 内存与依赖 | A 分配，在 B 中 resize、释放，另测转移成功和拒绝。刷新 slab，运行 `cargo xtask check-deps`、`cargo tree -p brew-common --edges normal`。 | 只按令牌归属结算，拒绝时原归属不变，静止后余额对齐。依赖检查通过且 common 无外部依赖。 |

### 性能对照

复用第 1 节报告的驱动并更新提交号、接口与计数探针。固定同一主机、CPU 集合、编译器、release 特性、队列和输入。正序、逆序交替运行重写基线、上一版日志实现和候选。首次绑定以 `362f6249` 回调版对照，拆分 Runtime 时以已内联租约释放的 `11b0d1d3` 对照。每进程每项 10 批，丢弃第一批预热。若合并基线已变化，另测实际 merge base。

| 负载 | 每批工作与判定 |
| --- | --- |
| 最短时间片 | Logger 启动前，单 worker 空任务本地自续调 500,000 次。核对完成数，比较三版 ns/片、分配与指令数，分别对照回调版的绑定开销和内联版的拆分开销。 |
| 禁用开销 | 同一片内分别用全局级别和模块规则过滤 5,000,000 次 DEBUG，另跑等量空循环。比较两种日志实现的原始耗时与相对空循环的差值。禁用路径必须零事件分配、零额外身份读取。无 Logger 的基线标为不适用。 |
| 启用开销 | 单片 4,000 次双字段 INFO，JSON 输出到 `io::sink()`，容量 4,096。比较两种日志实现的 ns/条、分配和写入数。排空后要求无丢弃、无错误。 |
| 并发生产者 | 对照四个生产者定速和全速发送，报告尝试吞吐、实际排空吞吐、p50 和 p99 延迟、分配及丢弃。每批核对 40,000 条。 |

在 `target/` 留存提交、二进制摘要、配置、原始结果与失败。分别报告中位数、四分位距、相对变化及不可用的计数器。任何可复现退化都需单独分析后再决定是否采用，不能用启用路径的收益抵消静默片退化。
