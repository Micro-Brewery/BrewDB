# BrewDB 列式内存格式、压缩态执行内核与函数体系详细设计

中文 · [English](../../en/design/vector-engine.md)

本文是 BrewDB 单机重写项目的第三份子系统详细设计文档，将[产品定位与设计目标（L0）](../arch/goal.md)、[总体架构（L1）](../arch/architecture.md)第 2 节与第 4 节以及[Cargo Workspace、Crate 拓扑与基础契约](workspace.md)落实为 `brew-vector`、`brew-expr` 与 `brew-functions` 三个核心 Crate 的工程级详细设计，覆盖进程内列式内存格式与 11 种受控压缩形态、`Buffer<T>` 三态所有权与精确单次记账、`Validity` 与延迟 `Selection`、统一 16B `StringView`、共享表达式 IR 与 Tier-1 算术融合内核、双层 `Fallback` 慢路径观测、内置函数注册与 In-Place 聚合态契约、可配置参数与模块级验收清单。

## 1. 模块边界与数据流总览

### 1.1 Crate 边界分工与依赖护栏

按照 [workspace.md](workspace.md) 定义的 5 层单向依赖拓扑，列式数据面、表达式求值与内置函数体系严格拆分为三个职责正交的库 Crate：

| Crate | 层级 | 直接内部依赖 | 核心职责边界 | 严禁越界行为 |
| --- | --- | --- | --- | --- |
| `brew-vector` | Layer 0 | `brew-common` | 进程内列式批格式：`Vector`、11 种受控 `Form`、无 Schema 热路径 `Chunk`（仅持 `columns`/`row_count`/`selection`，按需 `validate_against(&brew_common::Schema)`）、`Selection`、`Buffer<T>` 三态所有权与 `BufferPin`（`unsafe trait` / 所有权擦除零拷贝借用）、`validate_vector_chunk_size`、`Validity`、`StringView`、`Fsst`、规范化与切片原语 | **绝不依赖 `brew-runtime`**、任何 SQL/Catalog/Planner Crate、`arrow`/`parquet` 或网络协议库 |
| `brew-expr` | Layer 3 | `brew-common`, `brew-vector` | 逻辑与物理共用的表达式 IR（`ExprArena` 与分阶段 `ColumnRef`）、`ExpressionExecutor` / `ExpressionState`、多条件掩码融合、Tier-1 算术 `Fused` 融合内核、压缩态穿透求值与双层 `Fallback` 慢路径观测 | 严禁依赖 `brew-runtime`、`brew-catalog`、`brew-planner` 或 `brew-exec`；不直接调度线程池或执行磁盘 I/O |
| `brew-functions` | Layer 3 | `brew-common`, `brew-vector`, `brew-expr`, `brew-catalog` | 全部内置标量、聚合、专用窗口与表函数的 `FunctionDescriptor` 语义描述符、确定性重载元数据、In-Place 紧凑布局聚合态契约与向量化内核；Engine 启动时统一注册进 `system` Catalog | **不另设 `FunctionRegistry`**；不直接改写关系计划；严禁依赖 `brew-pipeline`、`brew-exec` 或 `brew-runtime` |

上述拆分守住三条核心工程边界：

1. **`brew-vector` 与 `brew-runtime` 保持双向零依赖。** `brew-vector` 自身持有 `BufferPin`（`unsafe trait` / 所有权擦除只读借用契约），由共同下游 `brew-vortex` / `brew-cellar` 将 `brew-runtime::CachedBlockPin` 零拷贝桥接进 `Buffer::Pinned`，无需感知线程池、缓存淘汰或 I/O 调度，因此 `brew-expr`、`brew-tap`、`brew-pgwire` 与 `brewtap` CLI 均可零成本复用 `brew-vector`。
2. **`brew-expr` 保持纯内存计算闭环。** 表达式执行器仅消费 `brew-vector::Chunk` / `Vector` 与预绑定函数句柄，不触碰 Catalog、存储或 Runtime 调度器，可在独立单测与微基准中直接压测全部融合内核与压缩态路径。
3. **`brew-functions` 统一注册进 `system` Catalog，不维护第二份注册表。** 所有内置函数在 Engine 启动时由 `brew_functions::register_builtins` 一次性注册到保留 `system` 库的 Catalog；表函数在 `brew-functions` 内仅产出与 `brew-pipeline` 无关的批次生产者契约，再由 `brew-exec` 的 `PhysicalTableScan`（或 `brew-formats` 外部文件表函数）适配为 `brew-pipeline::Source` 接入 Morsel 调度。

### 1.2 端到端数据流架构图

下图展示列式批次从存储扫描进入 `brew-vector`，经由 `brew-expr` / `brew-functions` 压缩穿透快路径或规范化兜底慢路径流向下游算子的完整数据流：

```text
+------------------------------------------------------------------------------+
| 扫描边界：Vortex (brew-vortex) / Cellar (brew-cellar) / Parquet & CSV        |
|  - Cellar 托管块：由 brew-vortex/brew-cellar 将 CachedBlockPin 桥接为 BufferPin |
|  - 私有缓冲 / 外部裸文件：经受控内存 Owned / Shared 缓冲直接解码             |
+--------------------------------------+---------------------------------------+
                                       | 产出 Chunk（默认 VECTOR_SIZE = 8192 行）
                                       v
+------------------------------------------------------------------------------+
| brew-vector (Layer 0 · 进程内列式批格式，仅依赖 brew-common)                  |
|                                                                              |
|  Chunk { row_count, columns: Vec<Vector>, selection: Option<Selection> }     |
|    +-- Buffer<T> 三态：Owned(Vec<T>) | Shared{Arc<Vec<T>>,from,len} | Pinned |
|    +-- Validity  三态：AllValid | AllInvalid | Mask(Bitmap) + Live<'l> Copy  |
|    +-- 11 种受控 #[non_exhaustive] Form：                                     |
|    |     Flat | Constant | Sequence | Dictionary | Gathered | BitPacked |    |
|    |     Rle  | StringView(16B) | Fsst | List(MAP/ARRAY) | Struct(UNION)     |
|    +-- 延迟 Selection：{ mask: Option<Box<[u64]>>, kept, OnceLock<Vec<u32>> }|
+--------------------------------------+---------------------------------------+
                                       | 零拷贝传递压缩 Vector + 延迟 Selection
                                       v
+------------------------------------------------------------------------------+
| brew-expr + brew-functions (Layer 3 · 向量化求值、融合内核与函数分派)        |
|                                                                              |
|   +------------------------------------+   +------------------------------+  |
|   | 压缩穿透 & 融合快路径（零 Fallback）|   | #[non_exhaustive] 规范化兜底 |  |
|   | - 64 行字级多条件掩码 (MASK_FLOOR)  |   | - canonicalize_to_flat()     |  |
|   | - Tier-1 Fused 算术 (BLOCK=256 +   |   | - 通用 Flat + Selection 执行 |  |
|   |   Chunk 级区间算术无溢出证明)       |   | - 双层 Fallback 慢路径观测：  |  |
|   | - BitPacked/Dict/Rle/Fsst/Const穿透|   |   ① 进程级原子表 record()    |  |
|   | - In-Place 紧凑字节态批聚合内核     |   |   ② 线程级差值归因到 Profile |  |
|   +-----------------+------------------+   +--------------+---------------+  |
|                     +------------------+------------------+                  |
+----------------------------------------+-------------------------------------+
                                         | 输出压缩/规范化 Chunk 与聚合状态
                                         v
+------------------------------------------------------------------------------+
| 下游消费者：brew-exec (Filter / Projection / HashJoin / HashAgg / Sort /     |
|             Window / Write) · brew-cellar (Compaction) · brew-tap / pgwire   |
+------------------------------------------------------------------------------+
```

### 1.3 默认执行批大小 `VECTOR_SIZE = 8192`

`brew-vector` 定义编译期默认执行批大小常量 **`pub const VECTOR_SIZE: usize = 8192;`**，并与 [runtime.md](runtime.md) 中的启动冻结配置项 `vector_chunk_size = 8192` 保持一致（支持通过配置调整，要求为 `1024` 的正整数倍且上限不超过 `65536`）：

1. **FastLanes 1024 整数倍对齐**：`8192 = 8 × 1024`，天然契合 `BitPacked` 与 Vortex 的 FastLanes 1024 行 SIMD Lane 块结构，零跨块碎片拼接；
2. **实测甜点平衡批开销与 L2 Cache**：源自原 `main` 分支在 ClickBench 与 TPC-H 上的实测甜点——相比 `2048` 行，批级算子调度、表达式步骤分派、取消检查与状态表查找开销摊薄至 1/4；同时单列定宽向量（`8192 × 8B = 64 KiB`）、`Validity` 位图（`1 KiB`）与 16B `StringView` 视图数组（`8192 × 16B = 128 KiB`）仍稳稳驻留在单核 L2 Cache（典型 256 KiB–1 MiB）内，避免长串与多列工作集溢出 L2；
3. **与 Morsel 整除契合**：默认 `scan_morsel_rows = 65536` 行恰好切分为 `8` 个标准 `8192` 行 Chunk；实际流转的单个 `Chunk` 允许携带 `0..=vector_chunk_size` 行（例如文件尾块或紧缩后批次）。

## 2. `Buffer<T>` 所有权、`BufferPin` 与精确记账（`brew-vector`）

### 2.1 为什么用 `'static` 句柄而非 Rust 生命周期 `'a`

在 Morsel 驱动的多线程列式执行引擎中，若 `Buffer<'a, T>` 携带借用生命周期 `'a`，会引发不可控的生命周期传染：

- `'a` 将沿 `Buffer<'a, T>` → `Vector<'a>` → `Chunk<'a>` → 算子 `LocalState` / `GlobalState` → 跨线程 `WorkerPool` 队列（`RunnableTask: Send + Sync + 'static`）全链路扩散；
- `PipelineTask` 在遭遇慢 I/O 或输出背压挂起期间必须把当前输入 `Chunk` 保存在 `LocalState` 中跨越线程边界恢复，Rust 借用检查器无法安全表达“跨挂起点借用缓存块切片”而不引入自引用 `unsafe` 结构体；
- 协议层（`brew-tap`）与外部批次流需要跨异步通道投递 `Chunk`。

因此，`brew-vector` 全链路采用 **`'static + Send + Sync` 句柄契约**：所有 `Buffer<T>`、`Vector`、`Chunk`、`Selection` 与 `BufferPin` 均满足 `Send + Sync + 'static`，彻底杜绝生命周期传染与自引用 `unsafe`。

### 2.2 三态存储 `Store<T>` 与所有权流转

`Buffer<T>`（其中 `T: Pod + Send + Sync + 'static`，确保定宽标量与 `StringView` 可安全对齐重解释）内部由三态 `Store<T>` 承载，在零拷贝共享、写时复制与缓存块只读借用之间自由切换：

```rust
use std::sync::Arc;
use brew_common::BrewError;
use crate::BufferPin; // `unsafe trait BufferPin`（保证 StableDeref 稳定性）或所有权擦除 Pin

/// 进程内列式底层缓冲，满足 Send + Sync + 'static，零生命周期传染。
#[derive(Clone)]
pub struct Buffer<T: Pod> {
    store: Store<T>,
}

#[derive(Clone)]
enum Store<T: Pod> {
    /// 1. 构建与可写态：独占 Vec<T>，由创建/持有算子的 MemoryReservation 精确记账。
    Owned(Vec<T>),
    /// 2. 不可变共享窗口：into_page() 一次零拷贝冻结，slice() 仅做偏移计算与原子计数递增。
    Shared {
        page: Arc<Vec<T>>,
        from: usize,
        len: usize,
    },
    /// 3. 零拷贝只读借用缓存块：经 unsafe trait BufferPin 或所有权擦除 Pin 满足稳定性、边界与对齐校验。
    Pinned {
        pin: Arc<dyn BufferPin>,
        byte_offset: usize,
        len: usize,
    },
}

impl<T: Pod> Buffer<T> {
    pub fn from_vec(vec: Vec<T>) -> Self;

    /// 从 BufferPin 零拷贝构造只读缓冲；
    /// 强制校验 byte_offset + len * size_of::<T>() 边界及对齐约束，不满足即报错。
    pub fn from_pin(
        pin: Arc<dyn BufferPin>,
        byte_offset: usize,
        len: usize,
    ) -> Result<Self, BrewError>;

    /// O(1) 获取连续只读切片（三态统一无分支或单次分支）。
    #[inline]
    pub fn as_slice(&self) -> &[T];

    /// 将 Owned 零拷贝一次性冻结为 Shared 窗口；Shared/Pinned 调用保持零拷贝。
    pub fn into_page(self) -> Self;

    /// O(1) 零拷贝切片：若为 Owned 则自动冻结或转为窗口；Shared/Pinned 仅调整偏移与长度。
    pub fn slice(&self, offset: usize, len: usize) -> Self;

    /// 写时复制获取可写切片：
    /// - Owned：直接原地返回 &mut Vec<T>；
    /// - Shared：若 Arc 独占且覆盖全页，零拷贝原地收回为 Owned；否则拷贝为新 Owned；
    /// - Pinned：必须拷贝到受控 Owned 缓冲并立刻释放 BufferPin 借用。
    pub fn to_mut(&mut self) -> &mut Vec<T>;

    /// 判断是否持有共享缓存块 Pin；进入 Hash Table / Sort / CTE / Spill 前必须脱钩。
    #[inline]
    pub fn is_pinned(&self) -> bool;

    /// 强制脱离 Pinned 借用，将只读视图转为受控 Owned 缓冲并解除 BufferPin。
    pub fn detach_pin(&mut self);
}
```

三态存储的关键行为与性能不变量如下：

| 状态 | 内存来源与所有权 | `slice()` 开销 | `to_mut()` 行为 | 长期物化 / 复用规则 |
| --- | --- | --- | --- | --- |
| `Owned(Vec<T>)` | 当前算子独占堆缓冲 | 调用 `into_page()` 一次冻结为 `Shared` 后 O(1) 切片 | 零拷贝原地可写 | 允许通过 `MemoryReservation::transfer_to` 原子移交独占所有权 |
| `Shared { page, from, len }` | 不可变共享 `Arc<Vec<T>>` 页 | O(1) 偏移调整 + 1 次 `Arc::clone` 原子递增 | 当 `Arc::strong_count == 1` 且可复用整页时零拷贝原地收回；否则 COW 拷贝新 `Owned` | Reader/Scanner 可凭 `Arc::get_mut` 复用已释放的大页，避免高频 `mmap`/`munmap` 与内核 page fault 抖动 |
| `Pinned { pin, byte_offset, len }` | `BufferManager` 缓存块只读借用 | O(1) `byte_offset` 调整 + 1 次 `Arc::clone` | **强制拷贝为受控 `Owned` 并立刻释放 `pin`** | 进入 Hash Table 载荷、Sort/CTE 缓冲或 Spill 前**必须**调用 `detach_pin()` 脱离借用，防止长期钉死缓存块或触发每查询 Pin 上限 |

> 对齐安全不变量：`Buffer::from_pin` 在将 `&[u8]` 重解释为 `&[T]` 前，必须校验 `pin.as_bytes().as_ptr().add(byte_offset) as usize % align_of::<T>() == 0` 以及 `byte_offset.checked_add(len.checked_mul(size_of::<T>())?) <= pin.as_bytes().len()`。Vortex 文件块与 `BufferManager` 4 KiB 对齐池保证自然对齐；若遇到非对齐外部页，调用方须显式退回对齐拷贝进入 `Owned`，严禁制造未对齐引用触发 UB。

### 2.3 精确单次内存记账

历史原型中曾采用 `capacity / strong_count` 的近似均摊方式估算共享缓冲内存，但该方式在多线程并发克隆/释放下会出现账目漂移、总和与实际物理分配脱节，且破坏 `MemoryManager` 的 `transfer_to` 零增量不变量。重写版彻底废除近似均摊，实行严格对应 [runtime.md](runtime.md) 第 4 节的**精确单次记账**：

1. **`Owned` 缓冲**：由当前持有该缓冲的算子通过自身 `MemoryReservation`（归属对应 `QueryBudget` 或 `PoolBudget`）按实际字节容量精确记账一次；扩容前 `try_grow`，收缩或 `Drop` 时归还，算子间移交独占所有权时走 `transfer_to` 保证 `EngineBudget.used` 零波动。
2. **`Shared` 底层页**：`Arc<Vec<T>>` 底层页在创建或移交时仅由创建方/归属预算**单次记账**，后续任意次 `slice()` 或跨任务克隆均不重复计费；直到最后一个 `Arc` 引用释放且底层页真正销毁（或被 `Arc::get_mut` 回收至池）时才归还对应额度。
3. **`Pinned` 缓存块**：底层物理块字节数唯一归属 `BufferManager` 的 `PoolBudget::BufferManager` 单次记账；查询侧借用仅计入该 `QueryId` 在 `BufferManager` 中的**按 `BlockId` 去重的固定字节上限**（`max_query_pin_bytes`），不向 `QueryBudget` 重复计费。
4. **层间隔离**：`brew-vector` 保持零 `brew-runtime` 依赖，提供字节估算原语（`owned_bytes()`、`shared_page_bytes()`、`pinned_bytes()`），由上层 `brew-exec` / `brew-vortex` / `brew-cellar` 驱动对应的 `MemoryReservation` 预留与移交。

## 3. `Validity`（NULL 位图）与延迟 `Selection`

### 3.1 三态 `Validity` 与 `normalize(len)` 自动坍缩

每列 `Vector` 的有效性（NULL 状态）由三态 `Validity` 表达，将最常见的全非空与全空批次从逐行位测试中彻底解放出来：

```rust
/// 列级有效性三态表示：1 bit/行（LSB-first：bit=1 表示有效，bit=0 表示 NULL）。
#[derive(Clone)]
pub enum Validity {
    /// 零分配哨兵：全列无 NULL，90%+ 非空批直接走无分支纯数据 SIMD 快路径。
    AllValid,
    /// 零分配哨兵：全列均为 NULL，Strict 标量/比较/聚合算子 O(1) 短路。
    AllInvalid,
    /// 按 u64 字对齐的 LSB-first 位图，底层采用三态 Buffer<u64>（支持零拷贝借用 Pinned 块）。
    Mask(Bitmap),
}

#[derive(Clone)]
pub struct Bitmap {
    words: Buffer<u64>,
    bit_offset: usize, // 支持 O(1) 任意偏移切片
    len: usize,
}
```

核心工程不变量：

- **LSB-first 编码与尾位归零规范**：第 `i` 行的有效位位于第 `(bit_offset + i) / 64` 个 `u64` 字的第 `(bit_offset + i) % 64` 比特（`1` = Valid，`0` = NULL）。对于 `bit_offset == 0` 的规范自建位图，最后一个 `u64` 字中超出 `len` 的高位 padding 比特必须规范清零，保证直接 `POPCNT`、`bitand` 与全字比较零越界掩码分支。
- **字级批量构造与位运算**：二元/多元 Strict 表达式的有效性合并直接按 64 行 `u64` 字执行 `dst[w] = lhs[w] & rhs[w]`（SIMD 一次处理 256/512 行），避免逐行分支读写。
- **末尾自动 `normalize(len)` 坍缩**：任何构造、合并或切片 `Mask(Bitmap)` 之后调用 `validity.normalize(len)`——通过硬件 `count_ones()` 累加有效行数 `valid_count`：若 `valid_count == len` 自动释放位图坍缩回 `Validity::AllValid`；若 `valid_count == 0` 坍缩回 `Validity::AllInvalid`。这保证经过 `WHERE col IS NOT NULL` 或过滤掉少量空值后，后续全部算子立刻恢复无分支 SIMD 快路径。

### 3.2 `Copy` 视图 `Live<'l>` 消除编译器别名重载

在行级热循环中，若直接传递 `&Validity` 并向输出缓冲区写入结果，LLVM 往往因无法排除外部写入指针与 `Validity` 判别式（discriminant）或内部 `Buffer` 指针的潜在别名（aliasing），而在每轮行迭代中重复从内存重载判别式并阻断循环向量化。

为此，`Validity` 暴露轻量 `Copy` 借用视图 `Live<'l>`，强制将三态分支彻底提到行循环之外：

```rust
#[derive(Clone, Copy)]
pub enum Live<'l> {
    AllValid,
    AllInvalid,
    /// 已对齐的字切片与起始位偏移，全值驻留寄存器（24 字节 Copy）。
    Mask { words: &'l [u64], bit_offset: usize },
}

impl Validity {
    #[inline]
    pub fn live(&self) -> Live<'_> {
        match self {
            Validity::AllValid => Live::AllValid,
            Validity::AllInvalid => Live::AllInvalid,
            Validity::Mask(bm) => Live::Mask {
                words: bm.words.as_slice(),
                bit_offset: bm.bit_offset,
            },
        }
    }
}
```

内核热路径统一遵循“**循环外 `match validity.live()`，循环内无判别式分支**”的写法：`AllValid` 分支执行纯数据 SIMD 循环，`AllInvalid` 分支 O(1) 退出，`Mask` 分支按 64 行 `u64` 字循环（全 1 字走无分支快路径、全 0 字整字跳过、混合字按位处理）。

### 3.3 双态延迟 `Selection` 与按算子紧缩策略

`Chunk` 通过 `selection: Option<Selection>` 精确表达过滤结果，**严格区分两种语义**：

- **`selection: None`**：无选择过滤，当前 Chunk 全部 `0..row_count` 行均存活；
- **`selection: Some(sel)` 且 `sel.kept() == 0`**：空选择（0 行存活），下游算子可 O(1) 跳过整批，绝不与“未过滤”混淆。

`Selection` 采用**位图优先 + 索引表延迟物化**的双态设计：

```rust
use std::sync::OnceLock;

pub struct Selection {
    /// 源 Chunk 的原始逻辑行数（位图有效位长度）
    source_rows: usize,
    /// 精确存活行数（始终 O(1) 可得）
    kept: usize,
    /// 过滤阶段按 64 行字直接产出的存活位图（LSB-first，1=存活，尾位归零）
    mask: Option<Box<[u64]>>,
    /// 按需延迟物化的紧凑存活行号表（仅当下游算子确实需要随机行号索引时才构造一次）
    indices: OnceLock<Vec<u32>>,
}

impl Selection {
    pub fn from_mask(source_rows: usize, mask: Box<[u64]>, kept: usize) -> Self;
    pub fn from_indices(source_rows: usize, indices: Vec<u32>) -> Self;

    #[inline]
    pub fn kept(&self) -> usize { self.kept }

    #[inline]
    pub fn is_empty(&self) -> bool { self.kept == 0 }

    #[inline]
    pub fn mask_words(&self) -> Option<&[u64]> { self.mask.as_deref() }

    /// 首次调用时使用 tzcnt / blsr 从 64-bit mask 零分支提取紧凑 u32 行号；后续调用 O(1) 复用。
    pub fn as_indices(&self) -> &[u32];
}
```

关键性能机制：

1. **零展开快路径**：对于 `SELECT COUNT(*) FROM t WHERE ...`、`EXISTS` 或无后续列读取的过滤流水线，算子仅读取 `sel.kept()` 或在 `mask` 上做字级 `&=` 组合，**`indices: OnceLock<Vec<u32>>` 永不触发分配与展开**。
2. **两层延迟物化**：
   - **扫描层延迟取列**：`PhysicalTableScan` 与 Vortex Reader 先读取谓词列与 Runtime Filter 列求出 `Selection`，仅针对存活行所在的块/区间延迟加载其余投影列；
   - **算子层延迟紧缩**：`Filter` 与 `Projection` 默认原地传递 `Selection` 而不急于拷贝紧缩（连续过滤直接按 64 行字做 `mask &= next_mask` 合并并重算 `kept`）。
3. **按算子显式紧缩（不硬编码单一全局魔数）**：不同算子与不同列宽下的紧缩盈亏点差异极大（例如宽表 30 列紧缩代价远高于 2 列窄表，随机访存密集的 Hash Join 探测比顺序扫描更早从紧缩受益）。因此仅在算子显式受益时调用 `chunk.compact()`：
   - 存活选择率跌破该算子实测的紧缩收益边界；
   - 批次即将脱离只读流进入长期物化结构（Hash Table 载荷、Sort Run、Materialized CTE、Spill 块、BrewTap 线协议帧）；
   - 持有 `Buffer::Pinned` 的高过滤率批次需尽早释放共享缓存块固定以腾出 `max_query_pin_bytes` 额度。

## 4. 统一 16B `StringView` 与 11 种受控 `Form`

### 4.1 统一 16 字节 `StringView`（消除自有/共享双分支）

历史实现中常将“自有变长串（offsets + bytes）”与“共享/切片视图串”分裂为两套独立类型，导致每个字符串函数都需要双倍分支。重写版在 `brew-vector` 中统一收敛为单一套 **16 字节 `StringView`**，底层 arena 直接复用第 2 节的三态 `Buffer<u8>`（写入时 `Owned`、切片/共享时 `Shared`、零拷贝借用缓存块时 `Pinned`）：

```text
16 字节 StringView 内存布局（#[repr(C, align(8))]，全 Safe Rust，Copy + Send + Sync + 'static）

Case A: 短串内联（length <= 12）
+-------------------+---------------------------------------------------+
|   length: u32     |            inline payload: [u8; 12]               |
|    (4 bytes)      |   [0..length] = 实际字节，[length..12] = 0x00     |
+-------------------+---------------------------------------------------+
 0                 4                                                  16

Case B: 长串外置（length > 12）
+-------------------+-------------------+-------------------------------+
|   length: u32     |  prefix: [u8; 4]  |      arena_offset: u64        |
|    (4 bytes)      |   (前 4 字节拷贝)  |   (单 arena 字节偏移，LE 存储) |
+-------------------+-------------------+-------------------------------+
 0                 4                   8                              16
```

设计优势与核心加速原语：

1. **单 arena `u64` 偏移优于 `buf_idx(4B) + offset(4B)`**：
   - 全 Safe Rust 实现，视图内不含裸指针，天然 `Copy + Send + Sync + 'static`；
   - 相比 DuckDB/Arrow 的 4B `buf_idx` + 4B `offset` 方案，每次解引用长串**少一次 `arenas[buf_idx]` 间接查表**，且彻底突破单 arena 4 GiB 寻址上限；
   - 底层 `arena: Buffer<u8>` 与 `views: Buffer<StringView>` 均走统一三态 `Buffer<T>`，天然支持扫描零拷贝 `Pinned` 借用与 O(1) `Shared` 切片。
2. **短串单指令比较与排序键 `inline_key() -> Option<u128>`**：
   - 当 `length <= 12` 时，因为尾部 `[length..12]` 严格零填充，将 12 字节 payload 按大端（Big-Endian）放入高 96 位、将 `length: u32` 放入低 32 位，拼装为单个 `u128`：
     - `key = (u128::from_be_bytes([0, 0, 0, 0, p0, p1, ..., p11]) << 32) | (length as u128)`；
   - **嵌入 `\0` 与非 UTF-8 `BLOB` 严格正确性**：若两串在第 `k` 字节首次相异，高 96 位大端字节序直接给出精确字典序；若短串是长串的前缀且长串后缀含非零字节，零填充位 `0 < b[m]` 同样在高 96 位直接给出 `短串 < 长串`；若长串后缀全为嵌入 `\0`（例如 `"a"` 与 `"a\0"`），高 96 位相等而低 32 位长度 `1 < 2` 精确决胜。因此**一条 `u128` 比较指令即可 100% 等价替代 `memcmp`**，覆盖 `VARCHAR` 与任意含 `\0` 的二进制 `BLOB`！
3. **长串无解引用前缀否决 `prefix()` / `known_order()`**：
   - `prefix(&self) -> u32` 直接按大端取 `payload[0..4]`（对 `< 4B` 短串其零填充位同样满足上述前缀序不变量）；
   - `known_order(&self, other: &Self) -> Option<Ordering>` 先比较 4B `prefix`：只要 `prefix_a != prefix_b`，无需访问 arena 即可 O(1) 确定精确顺序（或直接否决等值），在等值过滤、Hash Join 键比对与字符串排序中**无解引用否决 95%+ 不匹配长串**；仅当前 4 字节完全一致且长度 `> 12` 时才按 `arena_offset` 访问 arena 比较剩余字节。

```rust
use std::cmp::Ordering;

#[derive(Clone, Copy, Debug)]
#[repr(C, align(8))]
pub struct StringView {
    length: u32,
    payload: [u8; 12],
}

impl StringView {
    pub const MAX_INLINE_LEN: usize = 12;

    #[inline]
    pub fn len(&self) -> usize { self.length as usize }

    #[inline]
    pub fn is_inline(&self) -> bool { (self.length as usize) <= Self::MAX_INLINE_LEN }

    /// 仅当 length <= 12 时返回与字节字典序 100% 等价的大端 u128 键（含嵌入 \0 与非 UTF-8 BLOB）。
    #[inline]
    pub fn inline_key(&self) -> Option<u128> {
        if !self.is_inline() {
            return None;
        }
        let mut be = [0u8; 16];
        be[4..16].copy_from_slice(&self.payload);
        Some((u128::from_be_bytes(be) << 32) | (self.length as u128))
    }

    #[inline]
    pub fn prefix_be(&self) -> u32 {
        u32::from_be_bytes([
            self.payload[0],
            self.payload[1],
            self.payload[2],
            self.payload[3],
        ])
    }

    #[inline]
    pub fn arena_offset(&self) -> u64 {
        debug_assert!(!self.is_inline());
        u64::from_le_bytes(self.payload[4..12].try_into().unwrap())
    }

    /// 零 arena 解引用尝试确定两视图精确字节序；返回 None 时才需读 arena 比较。
    #[inline]
    pub fn known_order(&self, other: &Self) -> Option<Ordering> {
        if let (Some(a), Some(b)) = (self.inline_key(), other.inline_key()) {
            return Some(a.cmp(&b));
        }
        match self.prefix_be().cmp(&other.prefix_be()) {
            Ordering::Equal => None,
            ord => Some(ord),
        }
    }
}
```

### 4.2 `#[non_exhaustive] pub enum Form` 完整清单（11 种）

为守住 L1“编码所有权归 `brew-vector`、所有消费者必须具备 `Flat` 兜底”的架构护栏，`Form` 标记为 **`#[non_exhaustive]`**，受控收敛为以下 **11 种核心物理形态**（严禁把任意深度的文件编码树直接透传给全量算子）：

| 序号 | `Form` 变体 | 物理布局 | 典型适用场景 | 支持热点操作 | 规范化回退规则 |
| --- | --- | --- | --- | --- | --- |
| 1 | `Flat(Data)` | 连续定宽 `Buffer<T>` 或 `Data` 物理数组 | 通用基准形态、算子物化输出、高熵非压缩数值列 | 全部 SIMD 算术、比较、哈希、聚合、排序与写路径 | 已是规范基准形态；带 `Selection` 时按需 `compact` 为紧缩 `Flat` |
| 2 | `Constant(ScalarValue)` | 单值标量（不分配 `N` 行数组） | 字面量、常量折叠结果、分区常量列、补全默认列 | O(1) 常量折叠、标量-向量广播比较/算术/聚合、`Fused` 常量输入 | 仅在目标内核强制需要连续数组时按 `len` 展开为 `Flat` |
| 3 | `Sequence { base, step }` | 起点 `base` 与等差步长 `step`（`i64`/`u64`/`i128`） | 单调自增主键、行号序列、`generate_series`、有序时间戳 | O(1) 区间裁剪与范围谓词（直接解不等式求行区间）、`MIN`/`MAX`/等差 `SUM`、`Fused` 区间边界推导 | 遇非线性标量函数或复杂混算时按 `base + i * step` 展开为 `Flat` |
| 4 | `Dictionary { codes, values, is_stable }` | 紧凑整数码数组 `codes: Buffer<u16/u32>` + 局部/稳定共享字典 `values: Arc<Vector>` | 低中基数字符串/枚举/状态码/标签列（ClickBench & 可观测性高频） | **仅对字典项 `values` 求值一次**（过滤、正则、`LIKE`、标量变换），再映射码值；码值映射兼容时可直接按码分组和哈希 | 当字典基数过高或跨不兼容字典双列二元运算时，按 `codes` gather 规整为 `Flat` / `StringView` |
| 5 | `Gathered { indices, source, fold_over_source }` | 行号引用数组 `indices: Buffer<u32>` + 大源表列 `source: Arc<Vector>`（默认 `fold_over_source = false`） | 延迟物化 `take`、Join 探测输出、大源表子集投影 | 按需延迟切片、点取与二次过滤；**刻意与 `Dictionary` 拆分并通过 `fold_over_source = false` 阻止内核对大源表全量折叠求值** | 执行需要连续扫描的表达式或进入长期物化结构前，仅针对存活 `indices` 紧缩拷贝为 `Flat` |
| 6 | `BitPacked { base, bit_width, packed }` | Frame-of-Reference `base` + FastLanes 1024 行 SIMD Lane 对齐打包整数 `Buffer<u64>` | 窄值域整数、`DATE`、`DECIMAL` 差值、Vortex 直通扫描列 | 打包态比较/`BETWEEN`/`IN`（阈值减 `base` 直接在窄位宽比较）、打包态 `SUM`/`MIN`/`MAX`、Tier-1 `Fused` 算术源 | 遇非支持位宽或浮点/复杂函数时按 SIMD unpack 规整为 `Flat` |
| 7 | `Rle { values, run_ends, runs_laid_out }` | 游程值 `values: Box<Vector>` + 累计游程终点 `run_ends: Buffer<u32>` + 可选延迟构造的随机访问视图 `runs_laid_out` | 按排序键聚簇的分区列、重复率高的服务名/租户/日期列 | 按游程聚合（`SUM` 乘游程长度、`COUNT`/`MIN`/`MAX`）、游程级比较与逻辑运算、O(log R) 或平铺视图定位 | 当 `Selection` 极稀疏或与非同游程列做逐行二元运算时，展开为 `Flat` |
| 8 | `StringView { views, arena }` | 16B `Buffer<StringView>` + 统一三态 `Buffer<u8>` 单 arena | 全部 `VARCHAR` 与 `BLOB` 通用变长列（消除自有/共享双分支） | `inline_key()` 单指令短串比较/排序、`prefix()` 无解引用否决、`LIKE`/前缀/等值、零拷贝切片与 `Pinned` 借用 | 自身即为变长列规范形态；仅当需脱离 `Pinned` 或回收过多未引用 arena 空间时紧缩重建 `Owned` arena |
| 9 | `Fsst { symbols, codes, offsets }` | 单符号表 `Arc<FsstSymbolTable>` + 行级随机访问压缩码流 `codes: Buffer<u8>` + 行偏移 `offsets: Buffer<u32>` | 长 URL、Trace Payload、JSON 日志等高压缩比文本列 | **压缩码空间等值匹配**（常量经同符号表预编码后直接比对压缩字节，零解压过滤）、按存活行局部随机解压 | 遇跨列字符串拼接、子串/正则或常量无法被符号表完整编码时，仅对存活行解压为 `StringView` |
| 10 | `List { offsets, child, fixed_size }` | 行偏移 `offsets: Buffer<u32/u64>`（定长 `ARRAY` 可省略）+ 独立压缩的子列 `child: Box<Vector>` | SQL `LIST`、`MAP`（物理承载为 `List<Struct<K, V>>`）、定长 `ARRAY` | 按列表偏移投影、`cardinality`/元素索引访问、子列独立保持压缩形态（如 `List<Dictionary>` / `List<BitPacked>`） | 需逐行扁平序列化或跨嵌套重排时，按 `Selection` 规整偏移并紧缩子列 |
| 11 | `Struct { fields }` | 有序子列 `fields: Vec<Vector>`（每个子列独立选择最优 `Form`） | SQL `STRUCT`、多字段复合值、`UNION`（通过紧凑 `tag` 子列 + 成员子列承载） | O(1) 零拷贝字段抽取（`s.field` 直接返回子列克隆句柄）、按字段裁剪、子列独立压缩穿透 | 按需对被访问的子列分别执行规范化，绝不强制解包未访问字段 |

**字典码的比较范围。** `is_stable` 只保证本字典中的码值含义稳定。跨批次直接按码分组、哈希或等值连接，要求共享同一个不可变值向量，或由扫描层证明属于[同一表列的同一代全局字典](cellar.md)且版本间只追加。两种情形均须保证 SQL 相等性与码相等性一致，NULL 按算子语义处理。否则在构建哈希表前选定统一的值映射或按值计算，探测侧使用相同规则。码的分配顺序不代表排序顺序。

### 4.3 物理类型 `Data` 与 `LogicalType` 解耦及 `for_each_layout!` 宏

`Vector` 将**物理存储布局**与**逻辑 SQL 语义**彻底解耦：

```rust
pub struct Vector {
    logical_type: LogicalType,
    len: usize,
    validity: Validity,
    form: Form,
}

/// Flat 形态与压缩载荷共用的物理存储枚举（按位宽与物理表示组织，不按 SQL 类型重复膨胀）。
#[derive(Clone)]
pub enum Data {
    Bool(Bitmap),
    Int8(Buffer<i8>),
    Int16(Buffer<i16>),
    Int32(Buffer<i32>),     // 复用承载 INT32、DATE 等
    Int64(Buffer<i64>),     // 复用承载 INT64、TIMESTAMP*、TIME、DECIMAL64 等
    Int128(Buffer<i128>),   // 复用承载 INT128、DECIMAL128、UUID 等
    UInt8(Buffer<u8>),
    UInt16(Buffer<u16>),
    UInt32(Buffer<u32>),
    UInt64(Buffer<u64>),
    Float32(Buffer<f32>),
    Float64(Buffer<f64>),
    StringView { views: Buffer<StringView>, arena: Buffer<u8> }, // 承载 VARCHAR 与 BLOB
    List { offsets: Buffer<u64>, child: Box<Vector>, fixed_size: Option<u32> },
    Struct(Vec<Vector>),
}
```

- **物理复用、语义隔离**：`DATE` 与 `INT32` 共享 `Data::Int32(Buffer<i32>)` 全部 SIMD 比较、排序与哈希内核；`DECIMAL64` 与 `INT64` 共享 `Data::Int64`，仅在乘除标度调整、溢出边界、格式化显示与隐式转换时由 `LogicalType` 控制语义差异；`VARCHAR` 与 `BLOB` 共享 `StringView` 物理存储，由 `LogicalType` 区分 UTF-8 校验与字符集函数。
- **`for_each_layout!` 穷举宏保障编译期覆盖**：`brew-vector` 定义 `for_each_layout!`（覆盖全部定宽物理类型）及 `for_each_data!` 宏，统一生成 `slice`、`take`、`compact`、`copy_rows`、`hash_batch`、`eq_batch` 等基础原语；任何新增物理布局若遗漏任一基础实现，在编译期即直接报错。

## 5. `brew-expr`：共享表达式 IR、平铺求值与融合内核

### 5.1 逻辑/物理共用表达式 IR 与分阶段校验

严格落实 [architecture.md](../arch/architecture.md) 第 2 节要求，逻辑优化阶段与物理执行阶段**共用同一套表达式节点与紧凑 `ExprArena` 存储**（`Vec<ExprNode>` + `ExprId(u32)`，零堆树指针追逐，天然支持 DAG 公共子表达式共享）：

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ExprId(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ColumnRef {
    /// 逻辑阶段：绑定至具体关系实例与稳定列标识，杜绝自连接同名列歧义。
    Bound { relation: RelationId, column: ColumnId },
    /// 物理阶段：解析为当前算子输入 Chunk 的精确列下标。
    Input(usize),
}

pub enum ExprNode {
    Column { col: ColumnRef, ty: LogicalType },
    Literal(ScalarValue),
    BinaryOp { op: BinaryOp, lhs: ExprId, rhs: ExprId, ty: LogicalType },
    UnaryOp { op: UnaryOp, arg: ExprId, ty: LogicalType },
    Cast { arg: ExprId, target_ty: LogicalType, try_cast: bool },
    Case { branches: Vec<(ExprId, ExprId)>, else_expr: Option<ExprId>, ty: LogicalType },
    InList { expr: ExprId, list: Vec<ExprId>, negated: bool },
    IsNull { arg: ExprId, negated: bool },
    ScalarCall { func: BoundScalarId, args: Vec<ExprId>, ty: LogicalType },
}
```

- **分阶段强校验**：
  - 逻辑规划结束前校验 `validate_logical()`：所有 `ColumnRef` 必须为 `Bound`，禁止提前混入 `Input`；
  - 物理规划完成输入布局重映射后执行 `validate_physical(input_schema)`：所有 `ColumnRef` 必须已解析为 `Input(idx)`，校验 `idx < input_schema.len()` 且 `ty == input_schema.field(idx).logical_type()`，彻底杜绝自连接投影重排导致的列串位缺陷。

### 5.2 `ExpressionExecutor`（`Send + Sync`）与 `ExpressionState`（每线程 `LocalState`）分离

表达式求值严格划分为“**构建期一次编译（不可变共享）**”与“**执行期每线程无锁复用**”两个生命周期：

```rust
/// 不可变共享执行计划，Send + Sync，一次编译供整条 Pipeline 全部并发 Task 复用。
pub struct ExpressionExecutor {
    steps: Vec<EvalStep>,          // 后序平铺执行步骤（含融合步骤与预备回退步骤）
    root_slots: Vec<SlotId>,       // 每个输出表达式对应的结果槽位
    slot_count: usize,
    slot_last_use: Vec<u32>,       // 每个槽位最后一次被读取的 step 索引（用于即时释放）
    held_constants: Vec<HeldConst>,// 预构造常量（含 4B 前缀、inline_key、IN 哈希集合、FSST 预编码）
    prepared_funcs: Vec<Option<Arc<dyn PreparedState>>>,
}

/// 每线程独占的可变求值状态，驻留于 PipelineTask::LocalState 内，完全无锁。
pub struct ExpressionState {
    slots: Vec<Option<Vector>>,    // 复用的槽位容器，用毕即按 last_use 置 None 释放
    scratch_i64: Box<[i64; 256]>,  // Tier-1 Fused 算术 L1 分块复用缓冲
    scratch_i128: Box<[i128; 256]>,
    local_fallbacks: FallbackDelta,// 本线程慢路径计数差值，按批汇总至查询 Profile
}
```

构建期一次性完成的六项编译工作：

1. **后序平铺 `steps`**：将 DAG 拓扑排序为线性步骤数组，执行期纯循环推进，零递归调用栈开销；
2. **列位解析与 CSE 槽位共享**：相同子树在同一投影/过滤列表内绑定到同一 `SlotId`，仅求值一次；
3. **类型、函数句柄与错误模板预绑定**：运行期零 Catalog 查找与零动态类型分派；
4. **常量侧 `Held` 预构造**：提前构造常量标量、字符串 4B `prefix` 与 `inline_key()`、小基数 `IN` 列表的平坦/哈希查表结构以及编译期正则/`LIKE` 自动机；
5. **融合识别与双轨预备**：识别可走多条件掩码融合或 Tier-1 算术融合的子图，同时保留等价的非融合 `EvalStep` 作为无缝回退轨；
6. **`last_use` / `last_root` 槽位即时释放分析**：静态计算每个中间槽位最后一次被消费的步骤号 `last_use[slot]`（及根输出槽位 `last_root`）。执行器刚完成第 `s` 步，立即释放所有 `last_use[slot] == s` 的临时 `Vector`（立刻归还/解固定底层缓冲），将并发表达式求值的峰值临时内存压回 L1/L2 Cache。

### 5.3 三类核心执行优化（首版不做 JIT，保短查询 P99）

BrewDB 首版**刻意不引入 LLVM / Cranelift JIT 编译**，避免毫秒级乃至十毫秒级代码生成延迟破坏短查询与交互点查的 P99 尾延迟，而是通过以下三类确定性向量化优化在零编译开销下逼近手写 C++/Rust 吞吐：

#### 1. 多条件掩码融合（`MASK_FLOOR = 64`）

针对 `WHERE p1 AND p2 AND ... AND pk` 复合过滤链：

- **字级无分支掩码优先**：初始以全 1 的 `u64` 位图（每字覆盖 64 行）在压缩或打包列上直接产出 64-bit 比较结果并执行 `mask[w] &= pred_word`；
- **整字短路跳过**：若某 64 行字经前序谓词过滤后 `mask[w] == 0`，后续所有谓词直接跳过该字，完全不读取或解压对应 64 行；
- **稀疏行号切换阈值（`MASK_FLOOR = 64`）**：每完成一个廉价前置谓词后检测存活率——当 `kept * mask_selectivity_floor < row_count`（即存活率跌破 `1 / 64`，平均每 64 行字不足 1 条存活行）且后续存在较重谓词（如 `LIKE`、正则、长串解压、多步算术）时，延迟物化 `Selection::as_indices()` 切换为稀疏行号点算，避免对 98%+ 已淘汰行执行重计算。

#### 2. Tier-1 算术融合（`Fused`）

针对 OLAP / TPC-H 典型定点数与整数多步算术链（如 `l_extendedprice * (1 - l_discount) * (1 + l_tax)`）：

- **第一步：Chunk 级区间算术（Interval Arithmetic）无溢出证明**
  - 在进入融合循环前，按 O(1) 或单次轻量扫描获取输入列在当前 Chunk 的 `[min, max]` 值域（`Constant` 为 `[c, c]`，`BitPacked` 直接由 `[base, base + (1 << bit_width) - 1]` O(1) 得出，`Sequence` 由首尾值 O(1) 得出，`Flat` 在缺少元数据时执行一次轻量 SIMD min/max 扫描）；
  - 沿融合子图对每个中间节点以 `i128` 传播精确区间：`[a, b] + [c, d] -> [a+c, b+d]`、`[a, b] - [c, d] -> [a-d, b-c]`、`[a, b] * [c, d] -> [min(ac,ad,bc,bd), max(ac,ad,bc,bd)]`；
  - 若所有中间节点与结果节点的值域均严格落在该节点目标整型/定点类型的 `[TYPE_MIN, TYPE_MAX]` 闭区间内，则**数学证明本 Chunk 绝对无溢出**。
- **第二步：L1 分块纯寄存器循环（`BLOCK = 256` 行）**
  - 溢出证明通过、所有输入列满足无 NULL 约束（`AllValid`）且输入形态属于支持的快路径形态（`Flat` / `Constant` / `BitPacked`）时，以 `fused_block_rows = 256` 行分块执行（单块 `256 × 8B = 2 KiB`，整条算术链中间数组全部驻留 L1 Cache 与 SIMD 寄存器），**彻底消除全部中间 `Vector` 分配与主存写回**。
- **第三步：零误差无缝回退**
  - 若区间算术无法排除溢出、任意输入含 `Mask`/`AllInvalid`、或遇到暂不支持的压缩 `Form`，直接切换执行构建期预备好的非融合 `EvalStep` 序列（逐行带溢出检查与标准 SQL NULL 传播），保证**报错类型、溢出行为与 NULL 语义与非融合路径 100% 等价**。

#### 3. 压缩态直接穿透执行

| 目标 `Form` | 穿透执行策略 | 核心收益 |
| --- | --- | --- |
| `BitPacked` | 将右侧常量阈值减去 `base` 后直接在打包窄整数 Lane 上做 SIMD 比较、`BETWEEN`、`IN` 与分块聚合 | 零解压分配，内存带宽降低 2–8× |
| `Dictionary` | 仅对去重后的 `values`（基数 `D << N`）求值一次布尔/标量结果，再按 `codes` O(1) 映射结果；对 `Gathered` 因 `fold_over_source == false` 显式禁止对大源表全量折叠 | 字符串过滤、正则与 `LIKE` 提速可达 10–100×，同时杜绝大源表误折叠退化 |
| `Rle` | 比较与逻辑运算按游程一次计算输出新 `Rle` 或 64-bit 掩码；`SUM`/`COUNT`/`MIN`/`MAX` 按游程长度加权累加 | 计算量从行数 `N` 降至游程数 `R` |
| `Fsst` | 在 `Held` 常量预备或 Chunk 绑定符号表时将待匹配常量压缩为 FSST 码序列，等值比较（`=`/`!=`/`IN`）直接在压缩字节切片上执行 | 长文本等值过滤零解压、零 arena 分配 |
| `Constant` | 常量与常量构建期折叠；常量与向量走专用标量广播内核 | 零 `VECTOR_SIZE` 冗余物化 |

### 5.4 双层 `Fallback` 慢路径观测

为防止盲目手写 `11 × 11` 全组合特化内核导致代码膨胀，同时又能凭真实基准数据精准发现热点回退点，`brew-expr` 建立双层低开销 `Fallback` 观测体系：

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum KernelKind {
    Compare = 0,
    Scalar = 1,
    Logic = 2,
    Cast = 3,
    Aggregate = 4,
    Select = 5,
    Membership = 6,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum FormTag {
    None = 0, // 一元操作右操作数占位
    Flat = 1, Constant = 2, Sequence = 3, Dictionary = 4, Gathered = 5,
    BitPacked = 6, Rle = 7, StringView = 8, Fsst = 9, List = 10, Struct = 11,
}

/// 仅在规范化慢路径调用；快路径完全不触碰该函数，保证零开销。
#[cold]
#[inline(never)]
pub fn record(kernel: KernelKind, left: FormTag, right: FormTag) {
    if FALLBACK_TELEMETRY_ENABLED.load(Ordering::Relaxed) {
        let idx = (kernel as usize) * 144 + (left as usize) * 12 + (right as usize);
        GLOBAL_FALLBACK_MATRIX[idx].fetch_add(1, Ordering::Relaxed);
    }
}
```

1. **第一层（进程级静态原子矩阵）**：覆盖 `7 种 KernelKind × 12 × 12` 固定数组（共 `1008 × 8B ≈ 8 KiB`），标记 `#[cold] #[inline(never)]`，仅在触发 `canonicalize_to_flat` 规范化兜底时执行一次 `Relaxed` 原子加一；快路径**绝对零开销**。在 ClickBench / TPC-H 回归与线上 `system` 视图中可直接按热点降序导出最频繁的回退组合，数据驱动后续内核特化。
2. **第二层（线程级慢路径差值计数）**：每个 `ExpressionState` 与算子 `LocalState` 维护纯线程本地 `FallbackDelta`（普通 `u64` 计数，记录慢路径触发次数与被迫规范化的行数），按 Morsel 边界经 `brew-common` 指标钩子汇聚至当前 `QueryId` 的算子 Profile，支持 `EXPLAIN ANALYZE` 精确归因到具体物理算子与表达式。

## 6. `brew-functions`：内置函数注册、重载与向量化契约

### 6.1 统一注册到 `system` Catalog（无独立 `FunctionRegistry`）

严格遵循 [architecture.md](../arch/architecture.md) 第 2 节与 [workspace.md](workspace.md) 约束：

- **单一权威索引**：Engine 启动初始化时调用 `brew_functions::register_builtins(system_catalog)`，一次性将全部内置标量、聚合、专用窗口与表函数写入保留库 `system` 的 Catalog（标量、聚合与专用窗口函数共享一个 `CatalogSet` 命名空间，表函数独占另一个 `CatalogSet` 命名空间），**全系统不另设独立的 `FunctionRegistry`**。
- **运行期不可变与零复制共享**：所有内置函数条目在 Engine 整个生命周期内只读不可变，不依赖 MetaStore 持久化；所有会话与挂载库（`AttachedDatabase`）通过 `system` Catalog 共享同一组只读签名与内核引用，挂载新库时不复制。
- **预备语句免检优化**：由于内置函数定义在运行期永不变更，预备语句执行前可省去对内置函数定义版本的校验（仍照常校验搜索路径与对象遮蔽条件）。

### 6.2 语义描述符 `FunctionDescriptor` 与确定性重载

每个内置函数注册项必须提供完整的语义描述符 `FunctionDescriptor`；**缺失或未显式声明对应安全属性时，优化器一律按最保守语义处理，严禁假设对应改写安全**：

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Volatility {
    /// 纯函数：相同输入永远产出相同结果（可常量折叠、CSE 复用、谓词下推）
    Immutable,
    /// 单条语句/快照内稳定（如 current_timestamp；可语句内复用，不可跨语句折叠）
    Stable,
    /// 每次调用结果可变（如 random()；严禁常量折叠与 CSE 合并）
    Volatile,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NullBehavior {
    /// 任一输入为 NULL 即返回 NULL（默认由 brew-expr 框架短路处理）
    Strict,
    /// 自行处理 NULL 输入（如 COALESCE、IS DISTINCT FROM、COUNT(*)）
    CalledOnNull,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorBehavior {
    /// 对合法域内常量安全，允许优化期常量折叠
    Foldable,
    /// 求值可能抛错（如除零、越界转换），在条件分支中严禁提前投机折叠
    ExecutionOnly,
}

pub struct FunctionDescriptor {
    pub name: &'static str,
    pub category: FunctionCategory, // Scalar | Aggregate | DedicatedWindow | Table
    pub volatility: Volatility,
    pub null_behavior: NullBehavior,
    pub error_behavior: ErrorBehavior,
    pub side_effects: bool,
    pub parallel_safe: bool,
    pub retry_safe: bool,
    pub supports_partial_aggregate: bool,
    pub supports_predicate_pushdown: bool,
    pub stats_propagator: Option<StatsPropagatorFn>,
}
```

确定性重载解析规则：

1. **按名称与调用上下文查候选**：Binder 从 `system` Catalog 取出同名且类别匹配的候选重载集合（附带函数可选的参数域约束校验）。
2. **统一类型提升代价判定（与注册顺序完全无关）**：依据 `brew-common` 统一的类型提升代价模型对每个候选打分（精确类型匹配 < 无损宽化提升 < 受控隐式转换）；选出全局唯一最低代价候选，并由 Binder 插入显式 `Cast` 节点。
3. **无匹配或同等歧义明确报错**：若无合法候选，或存在两个及以上最低代价完全相同的候选，绑定期确定性返回 `ErrorKind::Binding` / `ErrorKind::Type` 错误，绝不依赖注册表遍历顺序打破平局。
4. **绑定期推导返回类型**：参数化返回类型（如 `DECIMAL(p, s)` 算术精度、`LIST<T>` 元素类型、`TableFunction` 输出 `Schema`）在绑定期一次性推导完毕并固化在 IR 节点中，执行热路径零重复查找。

### 6.3 四类函数向量化执行契约

#### 1. 标量函数（`ScalarFunction`）

```rust
pub struct ScalarArgs<'a> {
    pub inputs: &'a [&'a Vector],
    pub selection: Option<&'a Selection>,
    pub row_count: usize,
    pub output_type: &'a LogicalType,
}

pub trait ScalarFunction: Send + Sync {
    fn descriptor(&self) -> &FunctionDescriptor;

    /// 可选：在 ExpressionExecutor 构建期针对字面量参数预编译不可变状态（如正则 DFA、LIKE 匹配器）。
    fn prepare(&self, _literal_args: &[Option<ScalarValue>]) -> Result<Option<Arc<dyn PreparedState>>, BrewError> {
        Ok(None)
    }

    /// 默认返回 false：对 Strict 函数由 brew-expr 框架统一短路 AllInvalid 并合成输出 Validity；
    /// 仅当内核需要自行处理压缩态/特殊位图合并时覆写为 true。
    fn handles_strict_nulls(&self) -> bool { false }

    /// 批级向量化求值入口。
    fn evaluate(
        &self,
        args: &ScalarArgs<'_>,
        prepared: Option<&dyn PreparedState>,
    ) -> Result<Vector, BrewError>;
}
```

#### 2. 聚合函数（`AggregateFunction`）——In-Place 紧凑字节状态布局契约

为彻底消除高基数 Hash Aggregation 下逐组 `Box<dyn Accumulator>` 带来的数百万次堆分配、指针追逐与逐行虚函数调用，`AggregateFunction` 采用对齐 DuckDB / Velox 工程实践的 **In-Place 紧凑字节状态布局契约**：

```rust
/// 聚合函数不持有按组分配的堆对象，而是声明紧凑状态布局，由 Hash Aggregation
/// 将同一查询的多个聚合状态连续平铺在受控内存行内，批量操作对齐状态指针。
pub trait AggregateFunction: Send + Sync {
    fn descriptor(&self) -> &FunctionDescriptor;

    /// 单组聚合状态的字节大小与对齐要求（用于 Hash Table 行布局连续排布）。
    fn state_size(&self) -> usize;
    fn state_align(&self) -> usize;

    /// 是否包含需要显式析构的外部受控资源（POD 状态如 SUM/COUNT/AVG/MIN/MAX 为 false，释放零遍历）。
    fn needs_destroy(&self) -> bool { false }

    /// 批量初始化一组新创建的聚合状态内存槽。
    /// # Safety: 每个 ptr 必须指向满足 state_align 且长度 >= state_size 的可写内存。
    unsafe fn initialize_batch(&self, state_ptrs: &[*mut u8]);

    /// 向量化批量更新：group_ptrs[i] 为第 i 个活跃行对应的聚合状态起始地址。
    unsafe fn update_batch(
        &self,
        group_ptrs: &[*mut u8],
        args: &[&Vector],
        sel: Option<&Selection>,
        row_count: usize,
    ) -> Result<(), BrewError>;

    /// 向量化批量合并（并行局部表 Combine、分区聚合合并与 Spill 归并）。
    unsafe fn combine_batch(&self, src_ptrs: &[*mut u8], dst_ptrs: &[*mut u8]) -> Result<(), BrewError>;

    /// 向量化批量生成最终输出列向量。
    unsafe fn finalize_batch(
        &self,
        state_ptrs: &[*const u8],
        output_type: &LogicalType,
    ) -> Result<Vector, BrewError>;

    /// 仅在 needs_destroy() == true 时由算子在表销毁/取消时批量调用。
    unsafe fn destroy_batch(&self, _state_ptrs: &[*mut u8]) {}

    /// 可选：滑动窗口帧 O(1) 移出旧行（仅支持可逆聚合如 SUM/COUNT，否则窗口算子走分段树/重算）。
    fn supports_retract(&self) -> bool { false }
    unsafe fn retract_batch(
        &self,
        _group_ptrs: &[*mut u8],
        _args: &[&Vector],
        _sel: Option<&Selection>,
        _row_count: usize,
    ) -> Result<(), BrewError> {
        Err(BrewError::unsupported("aggregate does not support retract"))
    }
}
```

核心工程收益：

- **零逐组堆装箱与零逐行虚调用**：单条 `SELECT k, SUM(a), COUNT(b), AVG(c) FROM t GROUP BY k` 在哈希表每条分组行内连续排布 `[Key | SumState(16B) | CountState(8B) | AvgState(24B)]`，每批 8192 行仅发生 1 次 `update_batch` 虚派发，函数内直接走紧密 SIMD/标量循环。
- **天然同构支持分区 Spill**：`needs_destroy() == false` 的 POD 聚合态行区块可直接整块顺序写出至 Spill 临时文件并在读回后直接 `combine_batch`，无需逐组编解码；带变长缓冲的状态（如字符串 `MIN`/`MAX`、`APPROX_COUNT_DISTINCT`）通过配套紧凑序列化钩子随分区写出并即时释放堆内存。
- **普通聚合与窗口聚合共用同一定义**：`SUM(x)` 与 `SUM(x) OVER (PARTITION BY k ORDER BY t ...)` 共享完全一致的 `AggregateFunction` 定义、重载签名、返回类型推导与 NULL 语义，无需在 Catalog 中重复注册。

#### 3. 专用窗口函数（`WindowFunction`）

`row_number`、`rank`、`dense_rank`、`ntile`、`lag`、`lead`、`first_value`、`last_value`、`nth_value` 等非聚合窗口函数独立实现 `WindowFunction` 契约：

- 与标量/聚合函数共享 `system` Catalog 同一函数命名空间，但标记 `FunctionCategory::DedicatedWindow`（禁止在普通 `SELECT` / `GROUP BY` 脱离 `OVER (...)` 调用）；
- 执行契约接受窗口算子整理好的分区只读视图 `WindowPartitionView` 与当前批次窗口帧边界数组 `frame_bounds: &[(u32, u32)]`，按批直接产出目标 `Vector`，分区排序与内存预算完全由 `brew-exec` 窗口算子托管。

#### 4. 表函数（`TableFunction`）

为严格遵守 [workspace.md](workspace.md) 中 `brew-functions` **不依赖 `brew-pipeline`** 的层级边界，`TableFunction` 采用“绑定推导 + 纯批次生产器”契约：

```rust
pub enum TableBatchResult {
    HaveMore(Chunk),
    Finished,
}

pub trait TableFunction: Send + Sync {
    fn descriptor(&self) -> &FunctionDescriptor;

    /// 绑定阶段校验参数并推导精确输出 Schema，返回不可变绑定数据。
    fn bind(&self, args: &TableBindArgs) -> Result<BoundTableFunction, BrewError>;

    /// 构造与 brew-pipeline 解耦的纯内存/生成器批扫描状态（如 generate_series、range）；
    /// 由 brew-exec 的 PhysicalTableScan 封装为 brew-pipeline::Source 接入 Morsel 并行调度。
    fn create_producer(
        &self,
        bind_data: &dyn Any,
        projection: &[usize],
    ) -> Result<Box<dyn TableBatchProducer>, BrewError>;
}
```

说明：纯内存生成类表函数（如 `range`、`generate_series`）直接在 `brew-functions` 中提供 `TableBatchProducer`，由 `brew-exec` 的 `PhysicalTableScan` 包装为 `brew-pipeline::Source`；外部文件表函数（`read_parquet`、`read_csv`、`read_json`、`read_ndjson`、`read_arrow`、`read_vortex`）由同时依赖 `brew-pipeline` 与 `brew-functions` 的 `brew-formats` 注册绑定并直接构造支持异步 I/O 挂起与 Morsel 切分的 `brew-pipeline::Source`。

## 7. 核心可配置参数与默认阈值

下表汇总 `brew-vector`、`brew-expr` 与 `brew-functions` 的 7 项核心可配置参数与默认阈值（其中 `vector_chunk_size` 与 [runtime.md](runtime.md) 保持单一配置来源）：

| 序号 | 参数名 | 默认值 | 生效级别 | 作用与工程调优边界 |
| --- | --- | --- | --- | --- |
| 1 | `vector_chunk_size` | `8192` 行 | 启动冻结 | 全局默认执行批大小（对齐 `brew-vector::VECTOR_SIZE = 8192`，须为 FastLanes `1024` 整数倍，允许范围 `1024..=65536`）；摊薄批分派开销同时避免 `StringView` 与多列工作集溢出 L2 Cache |
| 2 | `fused_arithmetic_enabled` | `true` | 运行可调 | 是否启用 `brew-expr` Tier-1 定点/整数算术链融合；关闭时强制走非融合 `EvalStep`，便于差分验证与性能归因 |
| 3 | `fused_block_rows` | `256` 行 | 启动冻结 | Tier-1 `Fused` 算术融合内核的 L1 驻留分块行数（单中间列 `256 × 8B = 2 KiB`）；过小损失循环展开效率，过大易挤出 L1 Data Cache |
| 4 | `mask_selectivity_floor` | `64` | 运行可调 | 多条件掩码融合的稀疏切换阈值分母（`MASK_FLOOR = 64`）：当存活率 `< 1 / mask_selectivity_floor` 时，后续重谓词从 64 行字级掩码切换为稀疏行号表求值 |
| 5 | `fallback_telemetry_enabled` | `true` | 运行可调 | 是否启用进程级原子表与线程级慢路径 `Fallback` 观测计数；快路径始终零开销，生产环境建议默认开启以持续暴露热点规范化退化 |
| 6 | `dictionary_eval_max_ratio` | `0.50`（50%） | 运行可调 | `Dictionary` 字典穿透求值的最大字典基数与批行数比值阈值（且字典长度超过批大小时跳过折叠）；高于该比值直接按存活行求值以避免对大量未引用字典项做无用功 |
| 7 | `string_view_compact_dead_ratio` | `0.50`（50%） | 运行可调 | `StringView` 在进入长期物化结构前触发 arena 紧缩重建的死字节占比阈值；防止低选择率过滤后的切片长期拖带超大共享 `arena` 造成内存膨胀 |

## 8. 模块级验收与等价性测试清单

以下 7 项可执行单元测试、差分等价性测试与微基准校验直接落地在 `brew-vector`、`brew-expr` 与 `brew-functions` 各自测试套件中（零存储引擎与网络依赖即可独立运行）：

| 编号 | 验收项 | 测试构造与校验方法 | 通过判定标准 |
| --- | --- | --- | --- |
| 1 | **全部 11 种 `Form` × `Selection` × `Validity` 边界与强制 `Flat` 逐行等价性交叉校验** | 构造覆盖全部 11 种 `Form`（`Flat`/`Constant`/`Sequence`/`Dictionary`/`Gathered`/`BitPacked`/`Rle`/`StringView`/`Fsst`/`List`/`Struct`）× 4 种 `Selection`（`None`、全满、稀疏 `< 1/64`、空 `kept = 0`）× 3 种 `Validity`（`AllValid`、`AllInvalid`、`Mask` 含 `0/63/64/len-1` 边界位）的随机与边界输入，对比较、算术、逻辑、字符串、聚合与切片内核做输出比对，并与强制先调用 `canonicalize_to_flat()` 的基准路径逐行差分 | 所有组合下的输出逻辑值、NULL 位置、行数与错误 `ErrorKind` 与强制 `Flat` 基准路径 **100% 逐行一致**；额外验证 `Gathered`（`fold_over_source = false`）大源表场景下仅求值引用行，不触发源表全量求值 |
| 2 | **`Buffer::Pinned` 借用、`to_mut()` 脱钩与单次记账校验** | 使用模拟 `BufferPin`（带原子 `pin_count` 与精确偏移/对齐注入）构造 `Buffer::Pinned` 与 `StringView`；校验非对齐偏移拒绝报错、多次 `slice()` 不增加记账且保持 `pin_count`、调用 `to_mut()` 与 `detach_pin()` 拷贝为 `Owned` 并归零 `pin_count`；同步校验 `Owned::into_page()` 零拷贝冻结为 `Shared` 以及 `Arc` 独占时 `to_mut()` 零拷贝原地收回 | 非对齐 `from_pin` 确定性返回错误且无 UB；`to_mut()`/`detach_pin()` 后原 `BufferPin` 计数立即归零；多引用 `Shared` 底层页仅单次记账，所有缓冲释放后账目零漂移 |
| 3 | **`Selection` 延迟展开零分配与 `Validity` 坍缩测试** | 对 `VECTOR_SIZE = 8192` 行批次执行多条件 `WHERE p1 AND p2` 过滤并衔接 `COUNT(*)` 及无列读取聚合，检测 `Selection.indices: OnceLock<Vec<u32>>` 状态；构造“全 1 位图”与“全 0 位图”调用 `Validity::normalize(len)`；构造空选择（`kept = 0`）与 `None` 对照 | `COUNT(*)` 与纯掩码链全程 **`indices.get().is_none()`（零索引数组分配）**；`normalize(len)` 精确坍缩回 `AllValid`/`AllInvalid`；`None` 与空 `Selection` 语义零混淆，`Live<'l>` 三态结果完全正确 |
| 4 | **`StringView` `inline_key` / `prefix` 边界（含嵌入 `\0` 与非 UTF-8 `BLOB`）正确性** | 覆盖长度 `0, 1, 3, 4, 5, 11, 12, 13, 16, 4096` 的穷举边界用例，专门注入含嵌入 `\0` 串（`""`、`"\0"`、`"a"`、`"a\0"`、`"a\0\0"`、`"a\0b"`、`"a\0\x01"`）与任意高字节非 UTF-8 `BLOB`（`0x80..=0xFF`），交叉校验 `inline_key()`、`known_order()` 与标准字节切片 `Ord`/`Eq`；同时验证单 arena `u64` 偏移布局可安全表达 `> 4 GiB` 偏移值 | `inline_key()` 与 `known_order()` 在全部边界、嵌入 `\0` 与二进制 `BLOB` 用例上与标准 `&[u8]` 比较 **100% 一致**；长度 `> 12` 且前 4 字节不同的对比用例验证零 arena 内存访问 |
| 5 | **`Fused` 区间算术溢出回退与非融合路径报错/NULL 100% 等价** | 构造 TPC-H 风格算术链 `l_extendedprice * (1 - l_discount) * (1 + l_tax)` 与多种有符号整数/`DECIMAL` 边界数据：① 安全区间批次走 `BLOCK = 256` 融合快路径（断言零中间 `Vector` 槽位分配）；② 注入临界溢出值、含 `NULL` 行以及不支持的 `Form` 强制触发回退；③ 与关闭 `fused_arithmetic_enabled = false` 的非融合执行结果逐行对比 | 安全批次稳定命中 `Fused` 快路径且零中间 `Vector` 分配；临界溢出批次准确触发回退，与非融合路径在报错类型 `ErrorKind::Type`、溢出判定与 NULL 传播上 **100% 等价** |
| 6 | **双层 `Fallback` 快路径零触发与慢路径精确计数** | 清零进程级原子矩阵与线程级 `FallbackDelta` 后：① 执行全部已特化压缩快路径（`BitPacked` 比较、`Dictionary` 标量求值、`Fsst` 压缩等值、`Rle` 游程聚合、`Constant` 广播），断言双层计数器严格为 `0`；② 构造未特化的混合形态组合（如 `Fsst` 与 `Rle` 跨列拼接）触发规范化回退 | 快路径下双层 `Fallback` 计数严格为 **0**（验证零误报与零开销）；慢路径下进程级矩阵对应 `(KernelKind, left_form, right_form)` 槽位精确递增，且线程级 `FallbackDelta` 准确归因到当前查询算子 Profile |
| 7 | **In-Place `AggregateFunction` 批更新、并行合并、Spill 序列化与窗口复用一致性** | 构造多聚合组合（`SUM`, `COUNT`, `AVG`, `MIN`, `MAX` 含数值 POD 与变长字符串 `needs_destroy = true` 状态），连续平铺在受控对齐字节行内：① 断言 POD 聚合在 100,000 分组更新期间零逐组堆分配；② 验证多线程 `update_batch` → `combine_batch` 与分区 Spill 序列化/反序列化回环结果一致，且取消/销毁路径零内存泄漏；③ 对比 `SUM(x)` 普通分组聚合与 `SUM(x) OVER (PARTITION BY k ORDER BY t)` 窗口聚合 | POD 聚合全程零逐组堆装箱，对齐满足 `state_align` 约束；并行合并与 Spill 回环结果与单线程基准逐组一致，含 `needs_destroy = true` 状态在取消与正常释放路径下均零泄漏；普通 `SUM` 与窗口 `SUM` 在类型推导、全空组 NULL 语义与精度结果上 **100% 一致** |
