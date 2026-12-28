# BrewDB Cellar 表格式、自研 Vortex 编解码与 Vat 实时热写层详细设计

中文 · [English](../../en/design/cellar.md)

> **范围更新（2026-12-28）**　暂停引入 `brew-vat`。首版原生表通过 Cellar 读写，事务由 MetaStore 原子发布。下文涉及 Vat 的依赖、协议和验收场景仅保留供评估，首版实现与验收以本说明为准。

本文是 BrewDB 单机重写项目的第五份子系统详细设计文档，将[产品定位与设计目标（L0）](../arch/goal.md)、[总体架构（L1）](../arch/architecture.md)第 5、6 节、[Cargo Workspace、Crate 拓扑与基础契约](workspace.md)以及 [runtime.md](runtime.md)、[vector-engine.md](vector-engine.md)、[metastore-txn.md](metastore-txn.md) 中的资源、列式数据面与事务契约，落实为 `brew-vortex`、`brew-cellar` 与 `brew-vat` 三个核心存储 Crate 的工程级详细设计，覆盖三层存储协作与磁盘布局、对齐 `brewdb main` 的自研 Vortex 编码集与级联选择器、Cellar Table Metadata（JSON）与 AMT Data Manifest（紧凑二进制）、RoaringBitmap Delete Vector 与共享对象重打包、4 KiB 对齐主键 LSM-SST 与可选辅助索引边界、Schema/Partition/Sort 演进与显式时间列 TTL、三类独立 Compaction 与安全 GC、`brew-vat` 实时热写层与 Flush 状态机、可配置参数表及模块级验收与故障注入清单。

## 1. 存储三层协作总览与物理目录布局

### 1.1 模块职责边界与依赖护栏

按照 [workspace.md](workspace.md) 定义的 5 层单向依赖拓扑，BrewDB 原生存储严格坚持**控制面（`brew-metastore`）/ 开放列式数据底座（`brew-vortex` + `brew-cellar`）/ 实时热写层（`brew-vat`）三层严格解耦**。下表界定与本设计直接对应的三个存储 Crate 的职责与禁止越界边界：

| Crate | 层级 | 直接内部依赖 | 核心职责边界 | 严禁越界行为 |
| --- | --- | --- | --- | --- |
| `brew-vortex` | Layer 1 | `brew-common`, `brew-vector`, `brew-runtime` | 自研 Vortex 列式数据文件编解码器与 Reader/Writer：Row Group / Part 物理布局、13 种整数/字符串主线对等编码与受限深度级联、采样 `Chooser` 与 `tally` 耗时观测、文件/Part 级基础统计与可合并 HLL/KMV Sketch 同步生成、谓词/Runtime Filter 裁剪与延迟取列、扫描边界到 `brew-vector` 压缩态直映；实现统一 `FileFormat` 契约 | **零重第三方格式依赖（严禁引入 `arrow`/`parquet`/`csv`）**、零 SQL/Catalog/事务/网络依赖；不感知表快照、Manifest 或热写层 |
| `brew-cellar` | Layer 2 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-txn`, `brew-vortex` | 100% 纯粹 Cellar Format V1 Open Format + 原生单库多表 ACID 事务引擎：根 Table Metadata（JSON）与 Format Version/Reader-Writer Feature Flags、紧凑二进制 AMT Data Manifest、RoaringBitmap DV（内联/共享包）、4 KiB 对齐主键 LSM-SST 与可选辅助索引 `Index Section`、Metadata-only Schema/Partition/Sort 演进、显式时间列 TTL、三类独立 Compaction（Data 复用 `brew-pipeline`，Index/Metadata 独立）与安全物理 GC；原生单库多表 OCC 与 `MetaStore` 原子提交详见 [metastore-txn.md](metastore-txn.md) | **零 MemTable、零私有数据 WAL、零具体 `MetaStore` 后端依赖（严禁依赖 `brew-metastore-local`）、零 `brew-vat` 依赖、零 SQL/Catalog/Planner/Exec 依赖**；可脱离 SQL 引擎独立运行 |
| `brew-vat` | Layer 2 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-txn`, `brew-cellar` | 按库隔离的实时热写层（发酵槽）：顺序 Hot Log（`db/<db_id>/vat/hot.<seg>.log`）+ 内存可见投影 `VatMemTable`（原地吸收高频小事务与热键 Upsert）、通过 `CommitParticipant` 将每笔事务精确的 `(txn_id, vat_lsn_refs)` 帧引用并入 `brew-cellar` 的同一 `MetaStore` 原子提交、向上提供 `VatMemTable ∪ Cellar TableSnapshot` 联合读写视图、后台定量/定时批量 Flush 为标准大 `.vortex` 下沉至 `brew-cellar` 后按安全水位截断旧 Hot Log；大批量直接绕过透传 `brew-cellar` | 不得独立裁决提交（严格服从 `MetaStore` 权威提交集合与水位，杜绝双日志脑裂与回滚复活）；严禁依赖 `brew-metastore-local` 或 SQL/Catalog 层；`brew-cellar` 严禁反向依赖 `brew-vat` |

存储层全局遵循以下四条基础契约不变式（与 [workspace.md](workspace.md) 第 4.1 节、[runtime.md](runtime.md) 及 [vector-engine.md](vector-engine.md) 保持 100% 一致）：

1. **混合分层稳定 ID 规范**：物理文件持久化命名一律使用 128-bit **`FileId(UUIDv7)`** 实现零协调全球唯一命名；文件随事务原子提交进入表 Data Manifest 时，由表权威元数据零额外协调单调分配表内紧凑序号 **`FileSeq(u64)`** 供主键 LSM 值 `(FileSeq, RowIdx)`、Delete Vector 与 Manifest 热路径使用；表内列使用 **`ColumnId(u32)`** 递增分配；逻辑提交版本 **`CommitVersion(u64)`** 与事务身份 **`TxnId(UUIDv7)`** 彻底解耦。
2. **默认执行批大小与 SIMD 对齐**：`VECTOR_SIZE = 8192` 行（FastLanes 1024 行 SIMD Lane 的 8 倍），对齐 `.vortex` 的默认 `Part = 8,192` 行与 `Row Group = 122,880` 行（`15 × 8192`）。
3. **统一 I/O 与缓存契约**：Linux 生产环境默认经 `brew-runtime::IoManager` 的 **`io_uring + O_DIRECT`（4 KiB 块对齐）** 执行物理读写；Cellar 托管的可重读块（`.vortex` 数据/统计块、主键 SST 块、共享 DV 包、AMT Manifest 节点）统一经 **`BufferManager` 分片 S3-FIFO** 缓存并向 `brew-vector` 暴露只读零拷贝 `RawBufferPin`，而私有文件写出、Hot Log 追加、Spill 与外部裸 `.vortex` 文件扫描一律绕过共享块缓存。
4. **控制面与数据面绝对边界**：`MetaStore` 仅存库注册表、认证凭据、极小的库级提交指针（`TableMetaRef`、每笔事务的 `(txn_id, vat_lsn_refs)` 与刷盘水位）与可重建派生缓存，**零用户行数据**；全部列数据、DV、索引与 Manifest 本体均以不可变对象存储在库物理目录中。

### 1.2 存储全链路协作与物理磁盘目录布局图

下图展示查询/写入/后台维护穿越 `brew-vat`、`brew-cellar`、`brew-vortex` 与 `brew-runtime` 的全链路控制流（细线）与数据/I/O 流（粗线）：

```text
+------------------------------------------------------------------------------+
| brew-exec (PhysicalTableScan / Write Operators) 或 独立 Cellar / Vat 调用方  |
+-------------------+-----------------------------------+----------------------+
                    | 小事务 (<4 MiB) / 热键 Upsert     | 大批量 (>=4 MiB) 直写 /
                    | & 统一联合读视图 (Vat ∪ Cellar)   | 独立 Cellar API / Compaction
                    v                                   |
+---------------------------------------------------+   |
| brew-vat (Layer 2 · 实时热写层，按库隔离)         |   |
|  - 顺序 Hot Log (db/<db_id>/vat/hot.<seg>.log)    |   |
|  - ActiveMemTable + ImmutableMemTable[] (热键合并) |   |
|  - CommitParticipant -> 写 (txn_id, vat_lsn_refs) |   |
|  - 后台 Flush (64 MiB / 2s / 75% SoftLimit) ======+===+====+
+-------------------------+-------------------------+   |    |
                          | 联合读回落冷层快照          v    v
+------------------------------------------------------------------------------+
| brew-cellar (Layer 2 · 100% 纯 Open Format V1 + 原生多表 ACID 事务)          |
|  +---------------------------+  +-----------------------------------------+  |
|  | 元数据与可见性层          |  | 索引与物理维护层                        |  |
|  | - Root Table Metadata JSON|  | - PK LSM-SST (L0/L1+, 4 KiB 对齐)       |  |
|  | - Format Version & Flags  |  | - Optional Index Section (3-gram 等)    |  |
|  | - AMT Data Manifest (BIN) |  | - Data Compaction (走 brew-pipeline)    |  |
|  | - Roaring DV (内联/共享包)|  | - Index / Metadata Compaction / TTL / GC|  |
|  +-------------+-------------+  +--------------------+--------------------+  |
+----------------+-------------------------------------+-----------------------+
                 | 读写不可变 .vortex 列式文件         | 原子提交指针 (无用户行)
                 v                                     v
+------------------------------------+  +--------------------------------------+
| brew-vortex (Layer 1 · 自研编解码) |  | brew-metastore (Layer 1 · 纯抽象接口)|
| - RG=122,880 / Part=8,192 行       |  | - 0x01 权威提交指针 (TableMetaRef +  |
| - 13 种整数/串编码 + ALP + 级联    |  |   (txn_id, vat_lsn_refs) + 水位)     |
| - 采样 Chooser + tally + HLL/KMV   |  | - 0x02 可清空重建派生缓存            |
| - 压缩态直映 brew-vector + 延迟取列|  +--------------------------------------+
+----------------+-------------------+
                 | Cellar 托管块走 S3-FIFO 缓存 + RawBufferPin；私有写/外部文件直达
                 v
+------------------------------------------------------------------------------+
| brew-runtime (Layer 0 · BufferManager S3-FIFO + IoManager io_uring/O_DIRECT) |
+------------------------------------------------------------------------------+
```

单机引擎数据目录 `<data_dir>/` 下的物理磁盘目录布局如下（严格与 [metastore-txn.md](metastore-txn.md) 第 3.1 节和第 6 节保持路径一致）：

```text
<data_dir>/
├── metastore/                                  # 全局控制面（brew-metastore-local，零用户数据）
│   ├── LOCK                                    # 进程级独占目录锁 (flock)
│   ├── CURRENT                                 # 当前生效 Checkpoint 原子指针 + CRC32C
│   ├── checkpoint.<seq>.meta                   # 权威域快照 + CRC32C
│   └── wal.<seq>.log                           # 顺序 Commit WAL 段
└── db/
    └── <db_id>/                                # 按 DatabaseId(UUIDv7) 隔离的单库物理目录
        ├── vat/                                # brew-vat 按库隔离顺序 Hot Log（与 metastore-txn.md 对齐）
        │   ├── hot.00000001.log                # 已下沉并待截断回收的旧段 (max_lsn <= vat_flushed_lsn)
        │   └── hot.00000002.log                # 当前活跃顺序追加段 (4 KiB 对齐 + Group Commit fdatasync)
        └── tables/
            └── <table_id>/                     # 按 TableId(UUIDv7) 隔离的单表 Cellar Open Format 目录
                ├── metadata/
                │   └── meta.<file_id>.json     # 不可变版本化根 Table Metadata (JSON)
                ├── manifest/
                │   └── <file_id>.amt           # 不可变紧凑二进制 AMT Data Manifest / Index 清单 (+ CRC32C)
                ├── dictionary/
                │   └── <file_id>.dict          # 不可变表列字典值块与索引
                ├── data/
                │   └── <file_id>.vortex        # 不可变列式数据文件 (FileId = UUIDv7)
                ├── dv/
                │   └── <file_id>.dv            # 4 KiB 对齐不可变共享 RoaringBitmap DV 包 (+ 偏移表 + CRC32C)
                └── index/
                    ├── pk/
                    │   └── <file_id>.sst       # 4 KiB 对齐不可变主键 LSM-SST (Bloom/Ribbon + 2-Level Index)
                    └── sec/
                        └── <index_id>/
                            └── <file_id>.idx   # 可选辅助/跳过加速段（如 64-bit 3-gram 签名段、向量/倒排段）
```

> 路径与身份隔离不变量：目录路径仅用于对象定位；所有物理数据/元数据/索引文件均为**一次写入、永久不可变（Write-Once Immutable）**对象且以全局唯一 `FileId(UUIDv7)` 命名，提交前写入的孤立文件不被任何 `MetaStore` 提交指针引用，天然无覆盖写竞态，并可无缝平滑迁往对象存储。

## 2. 自研 `brew-vortex`：编码集、级联选择与 `brew-vector` 映射

`brew-vortex` 位于 Layer 1，零第三方重格式依赖，目标是在**完全兼容官方 Vortex 标准编码与线格式**的基础上，**100% 对齐甚至超越原 `brewdb main` 分支的列式压缩率与扫描性能**，杜绝重写后的压缩比或扫表回退。

### 2.1 物理分块布局与原生同步统计生成

1. **两级跨列对齐物理粒度**：
   - **Row Group（行组）**：默认 **`vortex_row_group_rows = 122,880` 行**（精确等于 `15 × 8192`，对齐 `brew-vector` 的 `VECTOR_SIZE = 8192`）。局部字典训练、FSST 符号表训练、跨列共享编码与级联决策均以 Row Group 为粒度执行，保证字典与符号表有充分统计样本同时单组编码内存可控；
   - **Part（分片）**：每个 Row Group 内各列严格按 **`vortex_part_rows = 8,192` 行/Part** 跨列对齐切分，文件末尾允许不足 `8,192` 行的尾段；超宽字符串/嵌套列允许在 Part 内进一步按字节上限（如 `1 MiB`）拆分子页以适配 `BufferManager` 缓存粒度；
   - **4 KiB 块边界友好**：每个列块、统计区与 Footer 尽量按 4 KiB 对齐落盘，最大限度消除 `O_DIRECT` 读放大。

```text
+------------------------------------------------------------------------------+
| .vortex 物理文件布局（Little-Endian，4 KiB 块友好对齐，Footer 尾校验 CRC32C）|
+------------------------------------------------------------------------------+
| File Header (8B): magic "VTXF" (4B) + format_ver (u16) + flags (u16)         |
+------------------------------------------------------------------------------+
| Row Group 0 (122,880 rows = 15 × 8,192 Parts)                                |
|   ├── Column 0 [Part 0..14]: Validity Bitmap + Encoded Payload (标准/扩展ID)  |
|   ├── Column 1 [Part 0..14]: Validity Bitmap + Encoded Payload               |
|   └── Multi-Column Group (可选 SHARED_TABLE / SHARED_DICT 共享段 + 列码流)    |
+------------------------------------------------------------------------------+
| Row Group 1 ... Row Group K-1 (末组允许 < 122,880 行及不足 8,192 行的尾 Part) |
+------------------------------------------------------------------------------+
| Inline Statistics & Sketches Section                                         |
|   ├── File-Level Stats: row_count, null_count, exact min/max, avg_byte_width |
|   ├── Part-Level Stats: per-col per-part [row_count, null_count, min, max]   |
|   └── Sketches: HyperLogLog (12-bit / 4 KiB) NDV + KMV Bottom-k (k=4096)     |
+------------------------------------------------------------------------------+
| Layout Metadata (Flat/Compact Binary): RG 偏移、列编码树描述、扩展编码清单    |
+------------------------------------------------------------------------------+
| Postscript (32B): layout_off, layout_len, stats_off, stats_len, crc32c, "VTXF"|
+------------------------------------------------------------------------------+
```

2. **写入期原生同步生成统计与 Sketch（零二次扫表）**：
   写出 `.vortex` 文件时，Writer 在单遍流式编码过程中**原生同步产出**两类统计，无需等待后台 `ANALYZE`：
   - **精确裁剪证据（与读视图严格一致）**：文件级与 Part 级 `row_count`、`null_count`、精确 `min` / `max`（遵循 `brew-common::LogicalType` 逻辑比较序；字符串保留精确边界而非截断近似，确保裁剪绝无假阴性）以及 `avg_byte_width`；
   - **可合并优化器与跨列检测 Sketch**：
     - **HyperLogLog（12-bit 精度，4,096 寄存器 / `4 KiB`）**：提供 `< 1.6%` 相对误差的可合并 NDV（去重基数）估计，供 Data Manifest 与优化器按分区/表无损按位取最大值合并；
     - **KMV（Bottom-k）采样 Sketch（默认 `vortex_kmv_sketch_k = 4096`，持久化统一 64-bit 哈希函数）**：单遍记录最小的 `k` 个去重哈希值，既能给出无偏基数估计，更能直接通过两个列 Sketch 的集合交集精确估算 **Jaccard 相似度**（避免 HLL 容斥差值在低重叠列上的噪声失效），在写入期以微秒级代价预筛跨列 `SHARED_DICT` 候选列对。

```rust
use brew_common::{ColumnId, LogicalType, ScalarValue};

#[derive(Debug, Clone)]
pub struct VortexWriteOptions {
    pub row_group_rows: usize,             // 默认 122_880 (15 * 8192)
    pub part_rows: usize,                  // 默认 8_192 (对齐 VECTOR_SIZE)
    pub chooser_mode: ChooserMode,         // 默认 ChooserMode::Sampled
    pub max_int_cascade_depth: u8,         // 默认 3
    pub max_str_cascade_depth: u8,         // 默认 2
    pub interop_strict_standard: bool,     // 默认 false（true 时仅写官方标准编码）
    pub kmv_sketch_k: usize,               // 默认 4096
    pub enable_hll_sketch: bool,           // 默认 true (12-bit / 4 KiB)
}

#[derive(Debug, Clone)]
pub struct PartStats {
    pub part_index: u32,
    pub row_count: u32,
    pub null_count: u32,
    pub min_value: Option<ScalarValue>,
    pub max_value: Option<ScalarValue>,
}

#[derive(Debug, Clone)]
pub struct ColumnFileStats {
    pub column_id: ColumnId,
    pub logical_type: LogicalType,
    pub row_count: u64,
    pub null_count: u64,
    pub min_value: Option<ScalarValue>,
    pub max_value: Option<ScalarValue>,
    pub avg_byte_width: f32,
    pub hll_registers: Option<Box<[u8; 4096]>>, // 12-bit HLL (4 KiB)
    pub kmv_hashes: Option<Vec<u64>>,           // Bottom-k 升序持久化哈希样本
    pub part_stats: Vec<PartStats>,
}
```

### 2.2 对齐 `brewdb main` 的完整编码家族与受限级联

所有标量编码采用**递归可组合的受限级联（Cascading）**设计：任何编码产出的子整数数组（如字典码、RLE 游程长度、Front 公共前缀长度、Delta 残差、Sparse 异常下标）均自动递归送入整数编码选择器；字典的字符串项数组自动递归送入字符串编码选择器。由此，组合形态（例如 `RLE(DICT(BITPACK))` 或 `DICT(FRONT(FSST))`）自然由构造涌现，无需穷举硬编码。

#### 1. 整数家族（7 种编码 + 受限级联深度 `MAX_DEPTH = 3`）

所有窄整数（`i8`/`i16`/`i32` 及 `DATE`/`TIMESTAMP`/`DECIMAL64`）在入口统一零损耗按值域编码（编码尺寸取决于实际值域跨度而非声明位宽）：

| 序号 | 编码名称 | 线格式与物理结构 | 级联行为与适用场景 |
| --- | --- | --- | --- |
| 1 | `Constant` | 单值 `v: i64` + 行数 `n`（零数组载荷） | 终止级联；全列常量、分区键常量列、零差值残差 |
| 2 | `BitPacked` | **FastLanes 1024-value** 块粒度 Frame-of-Reference `base` + 固定 `bit_width`（`0..=64`，`bit_width = 64` 即为无拷贝原始直通兜底） | 终止级联；追踪缓慢漂移的时间戳/自增 ID 块级基值，所有整数级联的通用基石 |
| 3 | `Delta` | 基准首值 `first` + 相邻差值 ZigZag 编码序列（递归进入整数级联） | `depth + 1`；单调或近似单调时间戳、有序序列与趋势指标 |
| 4 | `Rle` | 游程值序列 `values` + 游程长度序列 `run_lengths`（两者**各自独立**递归进入整数级联） | `depth + 1`；按排序键聚簇的分区列、重复状态码与低频变化属性 |
| 5 | `Dict` | 去重字典值数组 `dict` + 紧凑整数码数组 `codes`（两者均可递归进入整数级联） | `depth + 1`；低中基数整数枚举、ID 集合（结合 `Rle`/`BitPacked` 码数组获得极高压缩比） |
| 6 | `Sparse` | 主值 `dominant` + 异常位置数组 `patch_indices` + 异常值数组 `patch_values`（均递归级联） | `depth + 1`；95%+ 取默认/零值但夹杂少量离群值的稀疏指标或错误码列 |
| 7 | `Strided` | 基值 `base` + 固定公差 `stride` + 步数序列 `steps`（`steps` 递归进入整数级联，支持非单调倍数） | `depth + 1`；毫秒/秒整倍对齐的时间戳、定额价格档位、等步长编号序列 |

#### 2. 字符串家族（6 种编码 + 受限级联深度 `MAX_DEPTH = 2`）与跨列共享策略

| 序号 | 编码名称 / 策略 | 线格式与物理结构 | 级联行为、搜索能力与适用场景 |
| --- | --- | --- | --- |
| 1 | `Constant` | 单值字符串 + 行数 `n` | 终止级联；全同字符串列 |
| 2 | `Plain` | 长度整数序列（经整数级联）+ 原始连续字节流（对齐 `VarBinView` 布局，可零拷贝构 16B `StringView`） | 基线兜底；高熵短随机 ID 或极短列 |
| 3 | `Fsst` | 255-entry FSST 符号表（单列样本 `64 KiB` 训练）+ 压缩字节流 + 长度序列 | 支持**压缩码空间等值匹配**（常量预编码直比）及 **`Sequence` 字节自动机 `LIKE` 无解压匹配**（按符号表预计算每码状态转移，无需解压回原始字符串） |
| 4 | `Dict` | 去重字典字符串列（递归送入字符串 `Chooser`，自然涌现 **`DICT(FSST)`** 与 **`DICT(FRONT(FSST))`**）+ 整数码序列（送入整数级联，自然涌现游程字典） | `depth + 1`；ClickBench `URL`/`Referer`/`Title`、AI Agent `service_name`/`model_name` 等核心文本列 |
| 5 | `Front` | 相邻共享前缀长度序列（经整数级联）+ 剩余后缀字节流（可再经 `Fsst` 或 `Lz` 压缩） | `depth + 1`；排序字典或相邻高共前缀 URL/路径/Trace 树路径（彻底弥合 FSST 8B 单符号上限与块压缩的差距） |
| 6 | `Lz` | 仅当列总字节 `>= LZ_FLOOR`（`4096` 字节）时启用；滑动窗口重复片段 `(back_distance, match_len)` 回指令牌 + 残余字面量（令牌经整数级联） | `depth + 1`；长 JSON Payload、重复 HTML/Prompt 片段与多行日志文本 |
| 扩展 A | `SHARED_TABLE` | 多列联合训练单一 255-entry FSST 符号表（每列至少贡献 `FLOOR_SAMPLE_BYTES = 2 KiB` 样本，总样本 `64 KiB`），各列各自 Front/残余编码后共享该符号表 | 同表多个同语料文本列（如 `URL` + `Referer` + `Title`），显著提升小文本列的符号表压缩率 |
| 扩展 B | `SHARED_DICT` | 由 **KMV Sketch Jaccard 相似度**在表/Row Group 级预筛出高重叠列对，合并构造单一联合字典（该字典本身再走字符串 `Chooser`，自动叠加 `FRONT` + `FSST`），各参与列仅存指向联合字典的整数码 | 共享值域的列对（如 `URL` 与 `Referer`、`src_service` 与 `dst_service`），跨列值只存一份 |

#### 3. 浮点、嵌套与通用块兜底编码

| 编码类别 | 编码名称 | 物理布局与工程规则 |
| --- | --- | --- |
| 浮点家族 | `ALP`（Adaptive Lossless Floating-Point） | 将具备有限小数位的 IEEE-754 `f32`/`f64` 无损转为定点整数交由整数级联（如 `BitPacked`），异常浮点值存入轻量 Patch 列表；无损且解压达数 GB/s |
| 浮点兜底 | `Primitive` | 高熵科学浮点/Embedding 向量原始 IEEE-754 数组直通存储（可叠加字节重排或通用压缩） |
| 嵌套类型 | `Struct` / `List` | `Struct` 按子字段递归独立调用标量/嵌套编码器；`List` 将 `offsets`（或 `lengths`）送入整数级联、子列 `child` 递归独立编码（定长 `ARRAY` 省略偏移，SQL `MAP` 承载为 `List<Struct<K, V>>`） |
| 通用兜底 | `LZ4` / `Zstd` | 针对高熵非结构化长文本/二进制残差块，在满足净压缩收益阈值时作为块级通用压缩兜底，扫描边界解压进 `BufferManager` 或 `Owned` 缓冲 |

### 2.3 官方 Vortex 互操作标准边界与扩展编码注册

`brew-vortex` 在编码标识层面严格区分**官方 Vortex 标准编码**与 **`main`-parity 扩展编码**，同时支持“极致主线性能”与“零扩展第三方互操作”两种写出模式：

| 归属类别 | 编码集合 | 线格式与注册规则 | Cellar Feature 声明与互操作行为 |
| --- | --- | --- | --- |
| **官方 Vortex 标准编码** | `Constant`、`FastLanes BitPacked` / `FOR` / `Delta`、`RunEnd/RLE`、`Dict`、`FSST`、`ALP`、`Sparse`、`VarBinView`（对应 `Plain`）、`Struct` / `List`、`LZ4` / `Zstd` | **100% 采用官方 Vortex 标准 Encoding ID 与线格式规范**，零私有魔改 | 归属基础能力 `vortex_core_v1`；**支持与官方 Vortex 参考实现双向交叉读写**（官方 Writer 写的标准 `.vortex` 可直接被 `brew-vortex` 读取，`brew-vortex` 写出的标准段可被官方 Reader 直接读取） |
| **`main`-parity 扩展编码** | `brew.strided`（`Strided`）、`brew.front`（`Front`）、`brew.lz`（`Lz`）、`brew.shared_dict`（`SHARED_DICT`）、`brew.shared_table`（`SHARED_TABLE`） | 通过官方 Vortex 规范预留的 **Extension Encoding ID** 命名空间注册，编码树自描述 | 写入任何包含扩展编码的表时，Cellar 在根 Table Metadata 中显式声明 `reader_features` 与 `writer_features` 包含 `vortex_brew_ext_v1`；不支持该扩展的第三方 Reader 严格按 L1 兼容性矩阵拒绝读取，绝不静默误解 |
| **纯标准写出模式** | 当表配置或写出选项开启 **`vortex_interop_strict_standard = true`** 时 | `Chooser` 自动屏蔽 `brew.*` 扩展候选集，仅在官方 Vortex 标准编码子集中择优级联 | 写出 100% 零扩展标准 `.vortex` 文件（表仅需声明 `vortex_core_v1`），供 DuckDB / DataFusion / 官方 Vortex 生态无缝直读 |

### 2.4 编码选择器（`Chooser`）与 `tally` 观测门禁

在原 `brewdb main` 的 ClickBench 百万行实测中，若对每个 Row Group 都穷举编码全部候选，仅 `String::FRONT`、`String::FSST`、`Int::DELTA`、`String::PLAIN` 四项就会吞噬 **62.9%** 的编码 CPU 时间却在千余次试探中仅被采纳极少数次。为此 `brew-vortex` 将“编码器实现”与“搜索决策（`Chooser`）”彻底分离：

1. **默认连续窗口采样 `Chooser`（`ChooserMode::Sampled`）**：
   - 在 `122,880` 行的 Row Group 上，抽取 **`8,192` 行连续窗口样本**（可按单中段或 2–4 段等距连续子窗口组合共 `8,192` 行，**严禁纯随机逐行抽样**，以完整保留相邻局部性，从而准确评估 `Rle`、`Delta`、`Strided` 与 `Front` 的真实收益）；
   - 在样本上运行受限深度级联搜索（整型 `MAX_DEPTH = 3`、字符串 `MAX_DEPTH = 2`）选定最优编码树形态（`ChosenShape`），随后将胜出的编码树形态直接**重放（Replay）**到完整 `122,880` 行 Row Group 上执行单次真实编码；
   - **尾段防抖宽容度 `CODED_SLACK = 64` 字节**：比较候选字节数与 `Plain` 基线时设置 `CODED_SLACK = 64` 字节的宽容度，避免文件尾部小行数分片因几十字节字典/符号表头开销而无谓回退 `Plain` 并破坏同列编码一致性；
   - **`Exhaustive` 基准对照模式（`ChooserMode::Exhaustive`）**：保留完整穷举搜索模式用于离线压缩率基准评测与回归对比，持续度量 `Sampled` 模式相对理论最优的压缩比差距（目标差距 `< 2%`）。
2. **内置 `tally` 编码耗时/采纳率观测与门禁**：
   - 维护进程级极轻量原子计数表（每种整型/字符串顶级编码各占 1 槽：`offers: AtomicU64`、`kept: AtomicU64`、`nanos: AtomicU64`），每个 Row Group 仅耗 2 次时钟读取与 3 次 `Relaxed` 原子加，零热路径负担；
   - 统一导出至 `system` 可观测视图与写入诊断指标；工程门禁要求**任何在 `Sampled` 写入路径中消耗超过 `5%` 编码总耗时但采纳率低于 `1%` 的候选编码，必须收紧预筛条件或降级试探顺序**，防止低性价比编码拖垮实时写入吞吐。

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChooserMode {
    /// 默认生产模式：在 Row Group 上抽取 8,192 行连续窗口样本定型并整组重放。
    Sampled { sample_rows: usize },
    /// 离线对照与单测模式：穷举全部合法受限深度级联候选并取最小字节数。
    Exhaustive,
}

#[derive(Debug, Clone, Copy)]
pub struct CodecTallyEntry {
    pub family: CodecFamily, // Integer | String | MultiColumn | Float
    pub codec_name: &'static str,
    pub offers: u64,
    pub kept: u64,
    pub encode_nanos: u64,
}
```

### 2.5 扫描边界至 `brew-vector` 映射与两层延迟物化

严格遵循 [vector-engine.md](vector-engine.md) 第 4.2 节的编码所有权边界（11 种受控 `Form`，不把任意深度的物理级联树暴露给上层 SQL 算子），`brew-vortex` Reader 在扫描边界按以下确定性规则将 `.vortex` 物理编码直接映射为 `brew-vector::Vector`：

| `.vortex` 物理编码 | 映射判定条件 | 目标 `brew-vector::Form` | 缓冲区所有权与零拷贝规则 |
| --- | --- | --- | --- |
| `Constant` | 恒成立 | `Form::Constant` | 零数组分配，O(1) 构造 |
| `Rle` / `RunEnd` | 平均游程长度 `>= 3` 且子值可直映 | `Form::Rle`（平均游程 `< 3` 时边界解为 `Flat` 杜绝负优化） | `run_ends` 与 `values` 可借用 `Pinned` 或 `Owned` |
| `Strided` | 等差单步 `steps` 连续递增 | `Form::Sequence`（非连续步数按需解为 `BitPacked` 或 `Flat`） | 零数组分配，O(1) 表达区间 |
| `BitPacked`（FastLanes FOR+BitPack） | `bit_width < 64` 且下游支持打包穿透（比较/过滤/聚合/Tier-1 `Fused`） | `Form::BitPacked`（`bit_width == 64` 直出 `Form::Flat`） | Cellar 托管块直接借用 `Buffer::Pinned(RawBufferPin)` 零拷贝 |
| `Dict` / `SHARED_DICT` | 字典基数未超阈值 | `Form::Dictionary`（共享/跨 Part 稳定字典置 `is_stable = true`） | 字典值页以 `Arc<Vector>` 跨 Part 共享；码数组零拷贝借用或单次解包 |
| `brew.global_dict` | 由 Cellar 按快照解析第 3.4 节的字典引用 | `Form::Dictionary` 共享已解析的值向量 | 保留全局码，跨批次运算先验证字典身份和比较语义。完整值向量超出预算时，只解码选中行所需的值块 |
| `Fsst` / `SHARED_TABLE` | 下游存在等值/`LIKE` 谓词或需保持压缩态延迟解压 | `Form::Fsst`（透传符号表 + 压缩码流，直接支持等值与 `Sequence` 自动机 `LIKE`） | 符号表 `Arc<FsstSymbolTable>` 跨 Part 共享，压缩码流零拷贝 `Pinned` |
| `Plain` / `VarBinView` | 恒成立 | `Form::StringView`（16B `StringView` + 单 arena） | Cellar 托管块 arena 直接零拷贝借用 `Buffer::Pinned(RawBufferPin)`；外部裸文件走 `Owned` |
| `Struct` / `List` | 恒成立 | `Form::Struct` / `Form::List` | 子列独立按本表规则递归映射，未访问子字段零读取 |
| 过深级联或专用编码（`Delta(Rle)`、`Front(Fsst)`、`Lz`、`ALP`、`Sparse` 复杂混合、`LZ4`/`Zstd`） | 扫描边界按实测收益判定不透传 | 扫描边界向量化解码为 `Form::Flat` 或 `Form::StringView` | 解码到受 `MemoryManager` 记账的 `Owned` 缓冲，杜绝上层算子触发低效慢路径 |

**两层延迟物化与零命中跳过流程**：
1. **文件与 Part 级元数据裁剪**：`TableStorage::prune` 与 `VortexReader` 利用 Manifest 文件级统计与 `.vortex` Part 级精确 Min/Max 叠加静态谓词及 Hash Join 下推的 **Runtime Filter**（及动态 TopN 堆顶边界），直接剔除不可能命中的整文件与整 Part；
2. **先读谓词列求 `Selection`**：对存活 Part，仅向 `BufferManager`（或外部文件直读 `IoManager`）发起静态谓词列与 Runtime Filter 列的 I/O，在 `Form::BitPacked`/`Rle`/`Dict`/`Fsst` 压缩态上直接执行 64 行字级掩码过滤并结合该文件的 RoaringBitmap DV 屏蔽失效行，生成批内 `Selection`；
3. **零命中整 Part 跳过与按需延迟取投影列**：若 `sel.kept() == 0`，**直接跳过该 Part 全部其余投影列的磁盘读取与解码**；若 `sel.kept() > 0`，再按 `Selection` 延迟加载投影列（对高稀疏存活率优先走 `Fsst`/`StringView` 局部行号解压或按需点取），并严守 `BufferManager` 每查询固定字节上限 `max_query_pin_bytes`。

## 3. Cellar Table Metadata（版本化 JSON）与 AMT Data Manifest（紧凑二进制）

Cellar 将表元数据拆分为**极低频、人类与开放生态可读的根 Table Metadata（版本化 JSON）**与**高频、支持十万级文件微秒裁剪的 AMT Data Manifest（紧凑二进制）**两层结构，兼顾开放湖表可读性与极速扫描性能。

### 3.1 根 Table Metadata（版本化 JSON）结构

每次影响表的原子提交（或维护发布）生成一个不可变的根表元数据文件 `tables/<table_id>/metadata/meta.<file_id>.json`，由 `MetaStore` 权威提交记录中的 `TableMetaRef` 指向。核心结构如下：

```rust
use brew_common::{ColumnId, CommitVersion, FileId, FileSeq, TableId};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CellarTableMetadata {
    pub format_version: u32,                     // Cellar Format V1 固定为 1
    pub table_id: TableId,                       // 全局稳定 UUIDv7
    pub reader_features: Vec<String>,            // 正确读取必需能力清单（如 vortex_core_v1 等）
    pub writer_features: Vec<String>,            // 安全写入与维护必需能力清单
    pub optional_features: Vec<String>,          // 带回退路径的可选加速能力（如 optional_ngram_index_v1）
    pub commit_version: CommitVersion,           // 产出本元数据文件的库级提交版本
    pub current_schema_id: u32,
    pub schemas: Vec<SchemaSpec>,                // 历史多代 Schema，每列含稳定 ColumnId(u32)
    pub current_partition_spec_id: u32,
    pub partition_specs: Vec<PartitionSpec>,     // 历史多代分区规则
    pub current_sort_order_id: u32,
    pub sort_orders: Vec<SortOrderSpec>,         // 历史多代单文件排序规则
    pub ttl_spec: Option<TtlSpec>,               // 显式时间列 ColumnId + retention_ms
    pub index_definitions: Vec<IndexDefinition>, // 主键与可选辅助索引声明
    pub next_column_id: u32,                     // 严格单调递增列 ID 分配器
    pub next_file_seq: FileSeq,                  // 严格单调递增表内 FileSeq 分配器
    pub data_manifest_root: Option<FileId>,      // 指向 AMT Data Manifest 根节点的 FileId
    pub index_section_root: Option<FileId>,      // 指向 Index Section 根清单的 FileId
    pub dictionary_section_root: Option<FileId>, // Dictionary Section 清单，旧表缺省为 None
    pub table_stats_summary: TableStatsSummary,  // 行数、文件数、字节数与可合并 HLL 摘要指针
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnSpec {
    pub column_id: ColumnId,                     // 表内稳定 ID（改名/调序不变；删后重建分配新 ID）
    pub name: String,
    pub logical_type: LogicalType,
    pub nullable: bool,
    /// 新增列时永久冻结的缺列回填常量（仅补齐旧文件缺失列，绝不随 ALTER DEFAULT 变化）。
    pub initial_default: Option<ScalarValue>,
    /// 后续新写入省略该列时的写入默认值（可随 ALTER COLUMN SET DEFAULT 演进）。
    pub write_default: Option<ScalarValue>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TtlSpec {
    pub timestamp_column_id: ColumnId,           // 必须指向非空时间列，零隐藏时间列
    pub retention_ms: u64,
}
```

典型版本化 JSON 根元数据轮廓示例：

```json
{
  "format_version": 1,
  "table_id": "0194b7c0-7a10-7c21-9b34-1f0a2b3c4d5e",
  "reader_features": ["vortex_core_v1", "vortex_brew_ext_v1", "delete_vector_roaring_v1"],
  "writer_features": ["vortex_core_v1", "vortex_brew_ext_v1", "delete_vector_roaring_v1", "primary_key_lsm_v1", "explicit_ttl_v1"],
  "optional_features": ["optional_ngram_index_v1"],
  "commit_version": 4821,
  "current_schema_id": 3,
  "schemas": [ "...按 ColumnId 映射的历史 Schema 列表..." ],
  "current_partition_spec_id": 2,
  "partition_specs": [ "...历史 PartitionSpec 列表..." ],
  "current_sort_order_id": 1,
  "sort_orders": [ "...历史 SortOrderSpec 列表..." ],
  "ttl_spec": { "timestamp_column_id": 2, "retention_ms": 2592000000 },
  "index_definitions": [ "...主键与可选 3-gram 索引定义..." ],
  "next_column_id": 18,
  "next_file_seq": 9412,
  "data_manifest_root": "0194b7c0-7f99-7e12-8a11-0099aabbccdd",
  "index_section_root": "0194b7c0-7f9a-7e13-8a12-112233445566",
  "dictionary_section_root": null,
  "table_stats_summary": { "live_rows": 148209112, "data_files": 1240, "total_bytes": 19482716420 }
}
```

### 3.2 Format Version 与 Reader/Writer Feature Flags 四态兼容性矩阵

Cellar Format V1 通过细粒度 Feature Flags 将格式演进与普通 DML 彻底解耦（普通提交不提升 `format_version` 或 Feature 集）。下表列出 V1 核心 Feature Flags：

| Feature Flag 标识 | 归属类别 | 语义说明 | 未知/缺失时的回退或拦截行为 |
| --- | --- | --- | --- |
| `vortex_core_v1` | 必读 + 必写 | 官方 Vortex 标准编码与布局读/写能力 | 缺失则无法读取基础数据文件，直接拒绝读写 |
| `vortex_brew_ext_v1` | 必读 + 必写（按表启用） | `brew-vortex` 扩展编码（`Strided`/`Front`/`Lz`/`SHARED_DICT`/`SHARED_TABLE`）；纯标准互操作表不声明此项 | 不支持的 Reader 无法解码扩展列，直接拒绝读写 |
| `global_dictionary_v1` | 必读 + 必写（按表显式启用） | 允许 `brew.global_dict` 页用表列级字典解码，另需 `vortex_brew_ext_v1` | 缺少能力时拒绝读写。纯标准写出模式禁用此编码 |
| `delete_vector_roaring_v1` | 必读 + 必写 | RoaringBitmap 内联与共享包 Delete Vector 行可见性解释 | 缺失无法保证删除行屏蔽正确性，直接拒绝读写 |
| `primary_key_lsm_v1` | 必写（仅写/维护必需，纯冷扫可仅读数据与 DV） | 4 KiB 对齐主键 LSM-SST 维护、唯一性约束校验与原子定位更新 | 缺失时允许只读扫描（仍须满足必读项），严禁修改与后台维护 |
| `explicit_ttl_v1` | 必写 | 显式时间列 TTL 判定与分批原子过期清理协议 | 缺失时允许只读扫描，禁止修改与后台维护 |
| `optional_ngram_index_v1` | 可选加速（带回退路径） | 长文本 64-bit `3-gram` 跳过签名索引段（存于 `Index Section`） | 缺失时**安全忽略**该加速段，透明回退至常规 `.vortex` 扫描与 `Sequence`/字符串过滤 |

严格落实 [architecture.md](../arch/architecture.md) 第 6 节的 **L1 四态兼容性矩阵**：

| 兼容性场景 | 引擎/独立 Reader 判定条件 | 强制行为 | 保护不变量 |
| --- | --- | --- | --- |
| **状态 1：拒绝读写** | `format_version` 高于支持上限，或本地缺失 `reader_features` 中任意一项 | 立即返回 `ErrorKind::Unsupported`，拒绝一切读、写与维护 | 绝不产生静默错误可见性或解码乱码 |
| **状态 2：仅允许只读** | 支持 `format_version` 与全部 `reader_features`，但缺失 `writer_features` 中任意一项 | 允许普通 `SELECT` 扫描与点查；拒绝一切 DML、DDL、Compaction 与 TTL 写入 | 防止旧版本写入破坏新表约束、索引或清理不变量 |
| **状态 3：忽略加速并回退** | 全部必读/必写能力满足，仅缺失 `optional_features` 中声明了回退路径的加速项 | 读取时跳过该未知加速段，走基础 `.vortex` + DV 通用扫描路径；写入时按规范标记覆盖缺口或跳过增量构建 | 保证跨版本只读/查询平滑兼容与结果 100% 等价 |
| **状态 4：按表显式原子升级** | 管理员显式执行表特性/格式升级（软件升级绝不自动改表） | 在单表原子提交前复核全部数据/索引兼容性，通过 `MetaStore` CAS 守卫原子发布新要求；阻止并发旧写入覆盖新要求；受保护的旧 `ReadView` 仍读原版本 | **严禁隐式降级**；升级失败原表零副作用 |

### 3.3 AMT Data Manifest（紧凑二进制帧 + CRC32C）

为支撑十万级 `.vortex` 文件在微秒级完成元数据裁剪并彻底消除 JSON 重复解析与提交写放大，Data Manifest 采用参考 Iceberg v4 的**自适应元数据树（Adaptive Metadata Tree, AMT）**紧凑二进制格式（文件扩展名 `.amt`，节点块 4 KiB 友好，经 `BufferManager` 缓存）：

- **高扇出不可变路径复制（Persistent Tree）**：每个 Branch 节点默认扇出 **`64–256`** 个子节点（2–3 层即可覆盖百万级数据文件）。每次事务提交仅新写发生变更的 Leaf 节点及沿根路径的 1–2 个 Branch 节点，99%+ 未变更子树以不可变 `FileId` 零拷贝复用；
- **裁剪摘要前置**：每个 Branch 子槽位内联该子树聚合的分区值范围与关键列 Min/Max 摘要（`ChildPruningSummary`），扫描前可在纯内存/缓存中自顶向下微秒级整支剪枝，未命中的 Leaf 节点完全无需读盘；
- **逐节点强校验**：每个 `.amt` 节点头带魔数 `"CAMT"` 与节点版本号，尾部附带覆盖全节点的 `crc32c`；任意比特翻转立即 Fail-Closed 返回 `ErrorKind::Corruption`。

```text
+------------------------------------------------------------------------------+
| AMT Data Manifest 不可变树与紧凑二进制节点布局 (manifest/<file_id>.amt)      |
+------------------------------------------------------------------------------+
|  Commit V1 Root (Branch A)                 Commit V2 Root (Branch A')        |
|    ├── Child 0 -> Leaf L0 (未变，复用) <──────┼── Child 0 -> Leaf L0 (复用)  |
|    ├── Child 1 -> Leaf L1 (未变，复用) <──────┼── Child 1 -> Leaf L1 (复用)  |
|    └── Child 2 -> Leaf L2                     └── Child 2 -> Leaf L2' (新写) |
|                                                                              |
| 节点二进制帧:                                                                |
| +------------+---------+------------+------------+-------------------+------+|
| | magic "CAMT"| ver(2B) | kind(1B)   | count(2B)  | entries (紧凑定长 |crc32c||
| | (4B)       | +flags  | Branch/Leaf| (64..256)  | + 变长尾区)       | (4B) ||
| +------------+---------+------------+------------+-------------------+------+|
+------------------------------------------------------------------------------+
```

每个 AMT 叶子数据文件条目 `DataFileEntry` 精确包含以下字段：

```rust
use brew_common::{CommitVersion, FileId, FileSeq};

#[derive(Debug, Clone)]
pub struct DataFileEntry {
    pub file_seq: FileSeq,                  // 表内提交态分配的紧凑 u64 序号（热路径主键/DV 锚点）
    pub file_id: FileId,                    // 全局唯一 UUIDv7 物理文件名（data/<file_id>.vortex）
    pub schema_id: u32,                     // 写出该文件时生效的 Schema 版本
    pub partition_spec_id: u32,             // 写出该文件时生效的 PartitionSpec 版本
    pub partition_values: Vec<ScalarValue>, // 对应 partition_spec_id 的规范分区值
    pub sort_order_id: u32,                 // 0 表示无序；>0 表示文件内严格满足该 SortOrder
    pub row_count: u64,                     // 文件物理总行数（未扣 DV）
    pub live_row_count: u64,                // 扣除当前累计 DV 后的逻辑存活行数
    pub byte_size: u64,                     // .vortex 文件精确字节数
    pub origin_commit_version: CommitVersion, // 首次发布该文件的库级提交版本
    pub file_stats: FileStatsSummary,       // 列级精确 Min/Max、Null 计数与文件内 HLL 偏移引用
    pub dv_ref: DvRef,                      // 无 / 内联 Roaring (<= 4 KiB) / 外部共享 DV 块引用
}
```

### 3.4 表列级全局字典（Global Dictionary）

沿用 BrewDB `main` 的 Cask 语义（`63db6a1a`，`crates/brew-storage-cask/src/{prepare,writer,reader}.rs`）。同一张表的同一 `VARCHAR` 或 `BLOB` 列可跨文件复用稳定整数码。`SHARED_DICT` 解决同一行组内多列的值复用。两者作用域独立，每个列页只选择一种编码。

**构建与降级。** 前台写入和 Vat Flush 可直接生成局部编码文件，无需等待全表分配码值。Data Compaction（含手动 Rewrite）按 Row Group 并行构建局部字典，再按列把不同值合入全局字典。哈希命中后逐字节核等，已有值沿用原码，新值追加分配 `u32` 码，NULL 由有效位表达。每组只构建一次局部码到全局码的映射，再批量改写输出码流。

- 参考 `main` 的起始参数，单组至少 4,096 行时，首组不同值数超过行数的 90% 就放弃该列的全局编码。后续组以新增值数计算同一比例，超限后停止扩展。表内字典构建合计以 512 MiB 为起始上限，同时受 Runtime 预算约束，内存紧张时优先降级最近增长最快的列。这些参数供基准校准，不写入格式。
- 降级或码空间不足时，后续页使用局部字典或普通编码。已发布页继续引用原字典。覆盖范围以各页的编码和引用为准，禁止从字典大小推断全表可见行的 `COUNT(DISTINCT)`，也不能因字典未命中而跳过未覆盖的行。

**快照与物理引用。** `dictionary_section_root` 指向不可变的 `.amt` 清单。清单按 `ColumnId` 和字典首个对象的 `FileId` 标识一代字典，记录各版本的累计值数、码范围及对应的 `.dict` 对象。每个对象保存分块的值字节、偏移索引和块校验和。页头记录字典代、所需版本和列标识，页内仅存码流及有效位。Cellar 按当前表快照解析引用，把解码所需的值交给 `brew-vortex`。独立读取这类页需要表版本入口与相应字典文件。裸文件导出时将全局码还原为文件内可解码的列。引用缺失、码越界或校验失败均报错。

同一代只追加，旧码含义固定。重新编号须创建新一代。维护事务校验基准字典版本和输入文件，原子发布字典清单、数据文件和关联的 DV、索引变更。若并发扩展已改变基准，放弃失效的码映射并重新构建。只要仍有受保护快照或可达文件引用旧字典，就按第 7.4 节保留相关对象。

**联合读取。** 依照 Vat 与 Cellar 的读视图排除失效副本。按码分组或连接前，执行层按 [Vector Engine 第 4.2 节](vector-engine.md) 检查码值映射。混有 Vat 原值、局部码或其他代时，先统一映射或对相关值解码。

## 4. Delete Vector（RoaringBitmap）物理格式与共享对象重打包

### 4.1 RoaringBitmap 编码与两级存储形态

Cellar 采用行业标准的 **RoaringBitmap** 编码每个 `.vortex` 数据文件的失效行集合（键空间为文件内 32-bit 物理行号 `RowIdx`）：高 16 位索引 65,536 行分块（Chunk），低 16 位按密度自适应选用三类容器——**Array Container**（稀疏删除，`<= 4096` 项，有序 `u16` 数组）、**Bitmap Container**（稠密随机删除，固定 `8 KiB` 位图）与 **Run Container**（连续区间删除，如批量按时间段 TTL 或范围删除，仅存 `(start, len)` 游程对）。

为同时消除“少量更新产生海量小 DV 文件”与“频繁小删重刷大 Manifest”两类极端放大，Delete Vector 采用**两级存储形态**：

1. **内联 DV（`DvRef::Inline`）**：当某数据文件的累积 RoaringBitmap 序列化字节数 **`<= dv_inline_max_bytes`（默认 `4096` B / `4 KiB`）** 时，直接内联存储于 AMT Manifest 叶子节点条目 `DataFileEntry::dv_ref` 中，扫描与点查**零额外文件 I/O**。
2. **共享不可变 DV 对象（`DvRef::SharedPack`，文件位于 `dv/<file_id>.dv`）**：当单笔事务或 Compaction 更新了多个目标 `.vortex` 文件的大中型 DV（任一文件 DV `> 4 KiB` 或同事务批量修改多文件 DV）时，将本轮变动的所有 DV 块连续打包写入**单个 4 KiB 对齐的不可变共享对象 `dv/<file_id>.dv`**，经 `BufferManager` S3-FIFO 按块缓存读取。

```text
+------------------------------------------------------------------------------+
| 共享不可变 DV 包物理布局 (tables/<table_id>/dv/<file_id>.dv，4 KiB 对齐)     |
+------------------------------------------------------------------------------+
| Header (64B, 0 偏移):                                                        |
|   magic "CDVP"(4B) | fmt_ver(2B) | flags(2B) | entry_count(4B) |             |
|   dir_offset(8B)   | dir_len(4B) | reserved(36B) | header_crc32c(4B)         |
+------------------------------------------------------------------------------+
| Contiguous DV Payload Blocks (每个块按 4 KiB 边界对齐或顺序打包，块尾带校验): |
|   [DV Block 0: RoaringBitmap bytes + block_crc32c(4B)]                       |
|   [DV Block 1: RoaringBitmap bytes + block_crc32c(4B)]                       |
|   ...                                                                        |
+------------------------------------------------------------------------------+
| FileSeq-Sorted Offset Directory Table (按 FileSeq 严格升序排列，支持二分查找):|
|   Entry i: { file_seq: u64, block_offset: u64, block_len: u32,               |
|              deleted_rows: u32, block_crc32c: u32, reserved: u32 } (32B)     |
+------------------------------------------------------------------------------+
| Footer (32B, 4 KiB 对齐末尾): dir_offset(8B), dir_len(4B), dir_crc32c(4B),   |
|                               total_blocks(4B), reserved(8B), magic "CDVP"   |
+------------------------------------------------------------------------------+
```

```rust
use brew_common::{FileId, FileSeq};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DvRef {
    /// 该数据文件无任何失效行（扫描直通，零 DV 检查开销）。
    None,
    /// 序列化大小 <= dv_inline_max_bytes (默认 4 KiB) 的内联标准 RoaringBitmap。
    Inline {
        deleted_rows: u32,
        roaring_bytes: Box<[u8]>,
    },
    /// 指向共享不可变 DV 对象 dv/<file_id>.dv 中的单个块切片。
    SharedPack {
        pack_file_id: FileId,
        file_seq: FileSeq,
        block_offset: u64,
        block_len: u32,
        deleted_rows: u32,
        block_crc32c: u32,
    },
}
```

### 4.2 累积语义与共享对象重打包回收解耦

1. **单跳累积语义（零增量链合并）**：每个已提交表版本的 `DataFileEntry::dv_ref` 始终直接指向该文件在当前提交版本下的**完整累积 RoaringBitmap**。即便 `BufferManager` 缓存全空，读者加载对应单块即可精确获知该文件的全部失效行，无需沿多笔历史事务回溯拼装增量 DV 链。
2. **引用隔离与延迟释放**：由于一个共享 DV 对象 `dv/<file_id>.dv` 包含多个 `FileSeq` 的 DV 块，后续事务对其中某个文件生成新版 DV 块后，旧共享包内其他未变文件的块或历史快照仍可能引用该旧包。**只要旧共享对象中仍有哪怕 1 个块被当前活跃布局或任意受保护历史快照引用，GC 就绝不允许删除该旧共享对象**。
3. **Metadata Compaction 重打包解耦**：当旧共享 DV 包的活跃块存活率跌破阈值（例如 `< 50%`）或碎片包数过多时，后台 **Metadata Compaction** 仅提取当前活跃 Manifest 仍在引用的有效 DV 块，顺序拷贝生成新的紧凑共享包 `dv/<new_file_id>.dv`，通过维护事务原子替换 AMT Manifest 中的 `DvRef::SharedPack` 指针（**全程零重写 `.vortex` 数据文件**）。新布局发布并待最后一个引用旧共享包的历史快照退出后，普通 GC 任务即可安全整文件删除旧 `dv/<old_file_id>.dv`。

## 5. 主键 LSM-SST（4 KiB 对齐自研格式）与可选辅助索引边界

### 5.1 全表唯一主键语义与跨分区更新原子性

BrewDB 对有主键表实行严格清晰的**全表唯一主键不变量**：

- **分区列独立于主键**：表可以按事件日期/小时声明 `Partition Spec`，同时以独立业务键（如 `trace_id` / `order_id`）声明主键；**主键唯一性约束始终覆盖整张表，绝不因按时间分区而退化为“分区内唯一”**；
- **跨分区主键更新原子流**：当用户仅凭主键将一行记录的时间分区列从 `2026-12-27` 更新至 `2026-12-28` 时，单笔事务在内部原子完成三步动作：① 凭主键 LSM 定位旧位置 `(old_file_seq, old_row_idx)` 并在旧文件累积 DV 中标记该行失效；② 按新分区路由写出新行至新分区 `.vortex` 文件获得 `(new_file_seq, new_row_idx)`；③ 向主键 LSM 写入带新 `CommitVersion` 的 `Put -> (new_file_seq, new_row_idx)`。在 `MetaStore` 原子发布后，旧快照仅见旧分区旧行、新快照仅见新分区新行，任意时刻同一主键全局恰好可见一行。

### 5.2 4 KiB 对齐自研 SSTable 物理格式（`index/pk/<file_id>.sst`）

主键索引不引入 RocksDB 或任何外部 KV 引擎，而是由 `brew-cellar` 自研**严格 4 KiB 对齐的不可变 SSTable**（`tables/<table_id>/index/pk/<file_id>.sst`），天然适配 `IoManager` 的 `O_DIRECT` 与 `BufferManager` S3-FIFO 块缓存：

```text
+------------------------------------------------------------------------------+
| 主键 LSM-SST 物理格式 (tables/<table_id>/index/pk/<file_id>.sst，4 KiB 对齐) |
+------------------------------------------------------------------------------+
| Data Block 0 (4 KiB ~ 16 KiB，严格 4 KiB 边界对齐)                           |
|   ├── Entries: [shared_len(var) | unshared_len(var) | key_delta | PkValue] * |
|   ├── Restart Array: 每 16 键 1 个完整键重启点偏移 (u32[]) + num_restarts    |
|   └── Padding to 4 KiB - 4B + block_crc32c (4B)                              |
+------------------------------------------------------------------------------+
| Data Block 1 ... Data Block M-1 (各块严格 4 KiB 对齐)                        |
+------------------------------------------------------------------------------+
| Filter Block (4 KiB 对齐): Split-Block Bloom / Ribbon Filter (10 bits/key)   |
|   └── 覆盖全 SST 全部主键，假阳性率 < 1%，点查缺失键与判重零 Data Block I/O   |
+------------------------------------------------------------------------------+
| Two-Level Sparse Index Block (4 KiB 对齐):                                   |
|   ├── Level-1 Leaf Index Blocks: [(separator_key, data_block_off, len)]      |
|   └── Level-0 Root Index Block:  [(top_key, leaf_idx_off, len)] + crc32c     |
+------------------------------------------------------------------------------+
| Footer (4 KiB 对齐尾块，固定编码):                                           |
|   magic "CPKS"(4B) | fmt_ver(2B) | lsm_level(u16) | entry_count(u64) |       |
|   min_key / max_key | filter_off/len | root_index_off/len | footer_crc32c    |
+------------------------------------------------------------------------------+
```

核心编解码设计细节如下：

1. **保序复合主键编码（Order-Preserving Key Encoding）**：多列复合主键按声明顺序依次编码为可直接用原始字节切片字典序（`memcmp`）比较的定界字节串（有符号整数翻转最高符号位后大端存储；IEEE-754 浮点按正数翻符号位、负数全位取反映射为无符号大端；变长 `VARCHAR`/`BLOB` 采用无歧义转义终止符编码）。由此，SST 内二分查找、范围裁剪与多路归并全程无需反序列化 SQL 类型。
2. **重启点前缀压缩（每 16 键一重启点）**：相邻有序主键仅存共享前缀长度与差异后缀，每 `16` 个键插入一个 `shared_len = 0` 的重启点并在块尾记录偏移数组；块内查找先在重启点数组上二分定位 16 键小区间，再顺序扫描至多 16 键，兼顾高前缀压缩比与纳秒级内存定位。
3. **紧凑定位值 `PkLocatorValue`**：

```rust
use brew_common::{CommitVersion, FileSeq};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PkEntryOp {
    Put = 1,
    Delete = 2,
}

/// 写入 SST Data Block 的紧凑主键定位值（约 17~21 字节，可进一步变长压缩）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PkLocatorValue {
    pub op: PkEntryOp,
    pub file_seq: FileSeq,             // 表内紧凑 64-bit 文件序号（经 Manifest 映至 FileId）
    pub row_idx: u32,                  // 文件内 32-bit 物理行号
    pub commit_version: CommitVersion, // 该主键记录生效的逻辑提交版本号
}

#[derive(Debug, Clone)]
pub struct PkSstFooter {
    pub magic: [u8; 4],                // b"CPKS"
    pub format_version: u16,
    pub lsm_level: u16,                // 0 = L0, 1.. = L1+
    pub entry_count: u64,
    pub filter_offset: u64,
    pub filter_len: u32,
    pub root_index_offset: u64,
    pub root_index_len: u32,
    pub min_key: Box<[u8]>,
    pub max_key: Box<[u8]>,
    pub footer_crc32c: u32,
}
```

4. **Split-Block Bloom / Ribbon Filter 零页读拦截**：每个 SST 附带 **Split-Block Bloom Filter**（SIMD 友好，单缓存行 256-bit 8 探针，或针对静态深层 L1+ 可选更省内存的 **Ribbon Filter**），默认配置 **`pk_sst_bloom_bits_per_key = 10`**（假阳性率 `< 1%`）。点查缺失键或 `INSERT` 唯一性判重时，先在 `BufferManager` 驻留的 Filter Block 中快速探测，99%+ 未命中直接返回，**彻底免去 Data Block 磁盘读取**。

### 5.3 LSM 分层、批量定位（`batch_lookup`）与可选辅助索引边界

1. **LSM 分层结构（归口 `Index Section` 管理）**：
   - **L0 层**：允许多个键范围重叠的 `Sorted Run`（每次 `brew-vat` Flush 或大批量直写提交追加一个新的 L0 Sorted Run），按提交顺序从最新到最旧依次探测；当 L0 Run 数达到 `pk_l0_compaction_trigger`（默认 `4`）时触发后台 **Index Compaction**；
   - **L1+ 层（Leveled Compaction）**：每层至多 1 个 `Sorted Run`，由若干**键范围严格互不重叠**的 SST 组成。根据 `min_key`/`max_key` 二分定位，每个键在每个 L1+ 层至多探测 **1 个候选 SST**。
2. **批量主键定位（`batch_lookup`）与按物理坐标聚合取列（`batch_fetch`）**：
   - 接收一批原始主键（允许含重复键、乱序键与缺失键），先记录输入位置映射并去重排序；
   - 按优先级依次穿透探查：**本事务私有写缓冲 → `brew-vat` 热区 MemTable → Cellar L0（由新到旧）→ L1+（逐层）**；首个命中且 `commit_version <= read_view.commit_ver` 的条目即终结查找——`Put` 返回 `(FileSeq, RowIdx, CommitVersion)`，`Delete` 立即终止并返回未命中（绝不穿透至更旧 SST 导致已删键复活）；
   - 将全部命中的 `(FileSeq, RowIdx)` 按 **`(FileSeq 升序, RowIdx 升序)`** 聚合归组后批量交由 `VortexReader` 按 Part/块顺序取列，最后按原输入位置映射还原顺序与重复项。物理坐标 `(FileSeq, RowIdx)` 严格封装在 `brew-cellar` 内部，绝不泄露给上层 SQL 算子。
3. **可选辅助/跳过加速索引边界（`Index Section`）**：
   - 面向长文本 `LIKE '%foo%bar%'` 加速的逐行 **64-bit `3-gram` 签名段**（与 `brew-vortex` 的 `Sequence` 自动机协同：先以 `row_gram & pattern_needs == pattern_needs` 过滤掉 95%+ 不匹配行再走自动机）、未来的向量索引段或倒排索引段，一律存放在 `tables/<table_id>/index/sec/<index_id>/<file_id>.idx` 并由 `Index Section` 独立记录其覆盖的 `FileSeq` 集合；
   - 这些段全部通过表元数据 `optional_features` 声明为**带回退路径的可选加速能力**，**绝不污染基础 `.vortex` 文件格式**；读取时先验证可见性并对未覆盖的新文件自动补扫常规路径。

## 6. Schema Evolution、Partitioning、Sort Order 与显式时间列 TTL

### 6.1 Metadata-only Schema Evolution

同一快照下的不同 `.vortex` 文件可以由多代历史 Schema 写出。Cellar 严格基于表内稳定 **`ColumnId(u32)`** 在读取边界完成列映射与补全，兼容演进**仅发布元数据，零物理数据重写**：

| Schema 变更类型 | 元数据与 `ColumnId` 规则 | 存量旧文件读取行为 | 约束与拒绝边界 |
| --- | --- | --- | --- |
| **新增列（`ADD COLUMN`）** | 从 `next_column_id` 分配新 `ColumnId`；同时记录不可变 **`initial_default`**（新增时冻结的常量或 `NULL`）与可变 **`write_default`** | 旧 `.vortex` 文件缺少该 `ColumnId` 时，扫描器零盘读直出 `Form::Constant(initial_default)`；**旧文件中实际存储的显式 `NULL` 绝不视为缺列，绝不被 `initial_default` 覆盖** | 后续 `ALTER COLUMN SET DEFAULT` 仅更新 `write_default`，**绝不修改 `initial_default`**，确保历史旧行值永不漂移 |
| **改名 / 调序** | 保留原 `ColumnId`，仅更新 `SchemaSpec` 中列名或展示位序 | 零重写；旧快照仍按原列名读到相同数据，新快照按新列名无缝直读 | 同 Schema 内列名唯一性由 `brew-catalog` 在同一提交中校验 |
| **删列与同名重建** | 从当前 `SchemaSpec` 移除该 `ColumnId`；若后续以相同列名再次建列，**必须分配全新的 `ColumnId`** | 旧文件里残留的旧 `ColumnId` 列在新 Schema 下完全不可见；同名重建的新列对旧文件一律按缺列补其自身的 `initial_default`，**绝不读回被删旧列值** | 若被删列仍被主键、索引、分区、排序、TTL 或视图依赖，提交前拒绝或要求显式清理依赖 |
| **安全类型提升** | 保留 `ColumnId`，更新 `logical_type` 为兼容扩宽类型 | 仅接受无需扫描即可数学证明**无损且保持逻辑比较/排序语义**的扩宽（如 `INT16 -> INT32 -> INT64`、`FLOAT32 -> FLOAT64`、同标度 `DECIMAL` 精度扩宽），扫描边界零拷贝或轻量拓宽 | 凡需全量值校验、改变排序序、破坏主键/索引编码或有损转换（如 `VARCHAR -> INT`、`INT64 -> INT32`、改 `DECIMAL` 标度），**拒绝 Metadata-only 演进**，须执行显式重写迁移 |

### 6.2 Partition Evolution 与 Sort Order Evolution

1. **多代 Partition Spec 共存**：
   - 用户声明 `Partition Spec`（由格式标准变换组成，如 `identity(col)`、`year/month/day/hour(ts)`、`bucket(N, col)`、`truncate(W, col)`），Cellar 按值自动路由，无需手工维护命名分区对象；
   - 演进分区规则（例如按天分区平滑切换为按小时分区）仅递增 `current_partition_spec_id` 并写表元数据，**不触发自动全表重写**；
   - 每个 `DataFileEntry` 记录其自身的 `partition_spec_id` 与 `partition_values`。查询裁剪阶段，Cellar 逐文件依据该文件实际 `partition_spec_id` 将原始列谓词安全推导为分区裁剪条件，**仅在数学证明整文件不可能满足谓词时才跳过**。
2. **多代 Sort Order 共存与严格顺序利用**：
   - `Sort Order` 约束**单个新写出 `.vortex` 文件内部的行有序性**（文件间键范围允许重叠）；演进 `Sort Order` 同样仅发布元数据，新写入与后续 Data Compaction 遵循新排序规则，存量旧文件保留原 `sort_order_id`；
   - 优化器与执行器**严禁仅凭单文件有序假设全局有序**；只有当 `TableStorage::prune` 严格证明**全部候选存活文件均满足兼容 `sort_order_id` 且各文件在排序键上的 `[min, max]` 区间两两互斥无重叠**时，才允许省略全局 Sort 算子或降级为轻量有序归并。

### 6.3 显式时间列 TTL（三级加速与分批原子维护）

TTL 规则与分区完全解耦，严格遵守以下语义与并发安全协议：

1. **显式时间列语义（零隐藏时间列）**：表在 `TtlSpec` 中显式指定一个非空时间列 `timestamp_column_id` 与保留时长 `retention_ms`。某行在判定截止时刻 `cutoff_ts` 满足 **`row[ts_col] + retention_ms <= cutoff_ts`** 即逻辑到期。修改该时间列即改变到期时刻；更新其他列或执行 Compaction 永不续期。
2. **迟到写入规则**：即便一条迟到写入的事件时间已经早于当前 `cutoff_ts`，它仍按普通事务规则正常校验主键/唯一约束并提交入库，在被 TTL 维护清理发布前正常可见并占用主键，随后由后台 TTL 任务统一清理。
3. **三级加速清理路径**：
   - **第一级（Partition Pruning）**：若文件所属分区变换区间整体满足 `partition_max_ts + retention_ms <= cutoff_ts`，直接从 Manifest 批量摘除整分区文件；
   - **第二级（Manifest Pruning）**：未命中整分区但单文件精确统计满足 `file_max_ts + retention_ms <= cutoff_ts`，直接从 Manifest 整文件摘除（无需读 `.vortex` 行内容）；
   - **第三级（Row-Level DV Masking）**：仅对跨越截止边界的部分过期文件（`file_min_ts + retention_ms <= cutoff_ts < file_max_ts + retention_ms`），读取时间列与主键列，为到期行生成 RoaringBitmap DV 屏蔽。
4. **分批原子维护与并发更正保护**：
   - 每次 TTL 轮次固定统一判定时刻 `cutoff_ts`，按 **`ttl_batch_max_files`（默认 `64` 个文件/批）** 分批推进，避免单次大事务阻塞长快照或撑爆内存；
   - 每批维护事务在同一 `MetaStore` 原子提交中**同步发布 Manifest 文件摘除、部分过期 DV 更新以及对应主键 LSM `Delete` 墓碑**，确保新快照的点查与全表扫描 100% 一致；
   - 发布前在定序检查中扫描并发前台提交：若某到期行在 TTL 扫描后被用户并发更正时间列“拯救”回保留期内，或有新插入记录落入窗口，**必须保留这些有效行**，绝不误删；若无法安全合并则静默放弃本批并基于新快照重试。

## 7. 三类独立 Compaction（Data / Index / Metadata）与安全 GC

Cellar 将物理维护解耦为职责清晰、互不阻塞的**三类独立 Compaction** 与**安全物理 GC**，全部资源（Worker/Memory/I/O）统一纳入 [runtime.md](runtime.md) 的 `Background` 优先级配额（默认 25%，遇前台在 Chunk 边界快速让出）：

| 维护任务 | 执行载体 | 是否重写 `.vortex` | 核心目标 | 并发与用户写冲突策略 |
| --- | --- | --- | --- | --- |
| **1. Data Compaction**（含手动 Rewrite） | `brew-pipeline`（Morsel 并行） | **是** | 合并小 `.vortex`、消化 DV 死行、按当前 `Sort Order` 归并/重排、按当前 Schema/Partition 迁移重写 | 永不抢占 `active_intents`；并发改/删行给新输出补 DV 屏蔽，**用户零写冲突** |
| **2. Index Compaction** | `brew-runtime` 后台任务 | **否** | 主键 LSM L0 → L1+ 分层归并、安全水位下清理 `Delete` 墓碑、可选二级索引段独立合并 | 仅原子替换 `Index Section` 引用，不触碰数据文件 |
| **3. Metadata Compaction** | `brew-runtime` 后台任务 | **否** | 重打包碎片共享 DV 对象 `dv/<file_id>.dv`、平衡/合并 AMT Data Manifest 与 Index 清单 | 仅原子替换 Manifest 与 `DvRef` 引用，不触碰数据文件 |
| **4. 安全物理 GC** | `brew-runtime` 普通后台任务（**不走 Pipeline**） | **否** | 物理 unlink 已退出全部新快照、冷表基线、受保护历史快照、在途 I/O 与恢复点的孤立文件 | 严格遵守先逻辑后物理顺序，绝不凭目录时间推断 |

### 7.1 Data Compaction（走 `brew-pipeline`，与手动 Rewrite 共用）

1. **统一管道设计**：后台常规小文件合并、高删除率（如 DV 占比 `>= 20%`）死行消化，以及管理员显式发起的手动 `REWRITE`（按演进后的 Schema、Partition Spec 或 Sort Order 迁移存量旧文件），全部复用同一套基于 `brew-pipeline` 的 `DataCompactionPipeline`（`VortexScanSource` → Schema 适配/分区路由/有序归并或重排 `Operator` → `VortexFileSink` + PK 映射收集），无须经过 SQL 解析与优化器。
2. **无主键表稳定 `LogicalRowId` 保留**：对于无主键表，每个输出 `.vortex` 伴随维护压缩态的原始行身份继承（保留每行首次写入时赋予的 `LogicalRowId(origin_file_seq, origin_row_idx)`），既能在搬迁后继续精确区分值完全相同的多条重复行，又确保物理搬迁本身与用户并发 `UPDATE`/`DELETE` **完全免疫、零写冲突**。
3. **发布前条件校验与并发写入零冲突合并**：
   - Compaction 基于基线快照 `base_ver` 执行全程零锁重排；
   - 准备发布前进入极短无 I/O 定序检查，扫描 `committed_history` 中 `(base_ver .. current_seq_ver]`：
     - 若发生破坏兼容性的 DDL（如删除参与列或不兼容类型迁移），安静丢弃本轮输出并按新快照重调度；
     - **主键位置条件更新**：仅对仍严格匹配原行身份、原逻辑版本与原物理位置 `(old_file_seq, old_row_idx)` 的未变更行，向主键 LSM 写入指向新输出文件 `(new_file_seq, new_row_idx)` 的定位更新；
     - **并发更正/删除补 DV 屏蔽**：若某输入行在 Compaction 期间已被前台事务更新或删除，**直接在新生成的输出 `.vortex` 对应行号上补齐 RoaringBitmap DV 屏蔽**，完整保留前台事务的新副本与主键指向；
     - 同一 `MetaStore` 原子批同时切换新数据文件、新 DV 与主键 LSM 位置映射，旧快照继续无感知读取旧文件。

### 7.2 Index Compaction（不重写 `.vortex`）

- **主键 LSM Leveled Compaction**：当 L0 层重叠 Sorted Run 数量达到 `pk_l0_compaction_trigger`（默认 `4`）或某 L1+ 层字节数超层容预算时，后台任务将目标 L0 Run 与 L1 键范围重叠的 SST 执行多路保序归并，写出新的严格互不重叠的 4 KiB 对齐 SST（同步重建 Split-Block Bloom/Ribbon Filter 与两级稀疏索引），通过维护事务原子替换 `Index Section` 中的 Run 列表，**全程零重写 `.vortex`**。
- **墓碑安全清理不变量**：同一主键的多个历史版本仅保留对 `active_snapshots` 仍可见的必要版本；`PkEntryOp::Delete` 墓碑**仅当同时满足两个条件时才允许物理消除**：
  1. `tombstone.commit_version <= safe_watermark`（所有早于该删除的历史快照均已退出）；
  2. 目标合并输出位于 LSM 最底层（或严格验证更深层中没有任何 SST 的 `[min_key, max_key]` 与该键重叠），彻底杜绝旧层历史 `Put` 复活。
- **可选二级索引段独立合并**：如 `3-gram` 签名段或未来向量/倒排段按各自策略独立合并碎片段并原子切换 `Index Section` 覆盖清单。

### 7.3 Metadata Compaction（不重写 `.vortex`）

- **共享 DV 对象重打包**：遍历当前活跃 Manifest，将引用自高碎片率旧 `dv/<old_file_id>.dv` 包的存活 DV 块按 `FileSeq` 聚合并顺序写入新紧凑包 `dv/<new_file_id>.dv`，原子更新 AMT Manifest 节点中的 `DvRef`，彻底解除活跃布局对旧 DV 包的引用。
- **AMT Data Manifest 与 Index Section 树平衡**：合并高频小提交留下的稀疏 AMT 叶子节点、裁剪过深分支并重建顶部聚合裁剪摘要，将十万级文件的元数据树高稳定控制在 `2–3` 层，控制元数据内存与读放大。

### 7.4 安全物理 GC（普通 `brew-runtime` 后台任务，不走 Pipeline）

物理文件回收作为普通 `brew-runtime` 后台定时/事件驱动任务执行（不构建 `brew-pipeline`），遵循严苛的**四重安全门禁**：

1. **先逻辑退出**：目标物理文件（旧 `.vortex`、旧 `.sst`、旧共享 `.dv`、旧 `.dict`、旧 `.amt`、旧 `meta.<file_id>.json`）必须已从当前表元数据、所有 `MetaStore` 权威提交窗口与冷表 `baseline/<table_id>` 中彻底退出（即 `safe_watermark` 已严格越过其退役版本）；
2. **无活跃快照与在用引用**：确认不存在任何持有该版本 `ReadView` 的活跃事务、未结束扫描或 `BufferManager` 中 `pin_count > 0` 的固定块；
3. **无在途 I/O 与恢复依赖**：确认 `inflight_io == 0` 且该文件不再被任何崩溃恢复点（含 `MetaStore` Checkpoint/WAL 或 `Vat` 未刷盘重放区）引用；
4. **严禁目录枚举或时间推断**：绝不凭目录列表或文件修改时间猜测文件是否“孤立未提交”；回滚事务与异常崩溃遗留的未提交私有文件，一律由事务中止记录或启动恢复对比已提交权威集合后显式登记进安全 GC 待删队列再 unlink。

## 8. `brew-vat` 实时热写层详细设计与 Flush 状态机

`brew-vat`（发酵槽）位于 Layer 2，作为 `brew-cellar` 之上的按库隔离实时热写层，专门解决 OLAP 列式开放表格式在面对高频小事务（单行/微批 `INSERT`）与 AI Agent `traces`/`spans` 热键频繁 `UPSERT`/`UPDATE` 时的小文件风暴与 DV 碎片难题，同时保持 `brew-cellar` 本身 100% 纯粹。

### 8.1 按库隔离的顺序 Hot Log（`db/<db_id>/vat/hot.<seg>.log`）

每个原生挂载库在其物理目录 `<data_dir>/db/<db_id>/vat/` 下维护独立递增分段的顺序 Hot Log（`hot.00000001.log`、`hot.00000002.log` ...，与 [metastore-txn.md](metastore-txn.md) 第 6 节完全一致）：

- **写入与持久化路径**：经 `brew-runtime::IoManager` 保留的高优提交 I/O 槽位执行 4 KiB 对齐顺序追加写与独立 Group Commit `fdatasync`；单段达到 `vat_hot_log_segment_bytes`（默认 `64 MiB`）时在帧边界滚动切分新段，便于旧段随 Flush 推进整段删除。
- **单帧二进制格式（CRC32C 强校验）**：

```text
+------------------------------------------------------------------------------+
| Vat Hot Log Frame 二进制布局 (db/<db_id>/vat/hot.<seg>.log，Little-Endian)   |
+-----------+-----------+----------+-----------+----------+--------------------+
| magic(4B) | fmt_ver   | flags    | frame_len | lsn(8B)  | txn_id (UUIDv7)    |
| "BVHL"    | (u16)     | (u16)    | (u32)     | 单调递增 | (16B)              |
+-----------+-----------+----------+-----------+----------+--------------------+
| table_id (UUIDv7, 16B) | op_kind(1B) | row_count(4B) | compact columnar      |
|                        | Append(1)   |               | micro-batch payload   |
|                        | PkUpsert(2) |               | (列式微批/主键+列值/  |
|                        | PkDelete(3) |               |  删除主键列表)        |
+------------------------+-------------+---------------+-----------------------+
| frame_crc32c (4B，覆盖自 magic 起至载荷末尾全部字节)                         |
+------------------------------------------------------------------------------+
```

- **以 `MetaStore` 逐笔 `(txn_id, vat_lsn_refs)` 为唯一权威的过滤恢复与 `CommitVersion` 定序**（彻底杜绝并发交错写下的回滚事务复活）：
  - 在 `MetaStore` 的 `0x01 / db/<db_id>/commit/<ver>` 记录中，每笔经热层提交的事务必须持久化显式帧引用 **`(txn_id, vat_lsn_refs)`**（本笔事务提交的全部 Hot Log 帧 LSN 列表/区间，而非单一标量最大 LSN）；且 **`MetaStore` 水位裁剪（`safe_watermark`）严格钉扎全部尚未完成 Vat Flush 的 `commit/<ver>` 记录**（`safe_watermark <= vat_flushed_commit_ver`），在对应 Vat 数据持久化下沉至 `brew-cellar` 并推进水位前绝不提前裁剪；
  - 崩溃重启时，先由 `MetaStore` 读取 `head`（`head_commit_ver`、`vat_flushed_commit_ver`、`vat_flushed_lsn`）并扫描所有 `ver > vat_flushed_commit_ver` 的已提交 `commit/<ver>`，构造权威提交映射 `CommittedRefs: {(txn_id, lsn) -> CommitVersion}`；
  - `brew-vat` 从 `vat_flushed_lsn` 之后顺序扫描 Hot Log，**严格按 `CommittedRefs` 逐帧过滤**：任何不在 `CommittedRefs` 中的帧（例如并发事务 A 写入 `LSN 10` 后回滚而事务 B 在 `LSN 11` 提交、任意未提交帧或半写尾帧）一律无条件跳过/丢弃，**绝不按原始标量区间盲目重放复活已回滚事务**；若 `CommittedRefs` 中任一已提交帧缺失或 CRC32C 损坏，立即 Fail-Closed 拒绝打开该库（隔离同 Engine 其他健康库）；
  - 全部通过校验的已提交帧**严格按 `MetaStore` 赋予的 `CommitVersion` 升序**应用重建 `VatMemTable`（即使 LSN 写入顺序与 `CommitVersion` 提交顺序不同，也 100% 还原精确提交序），最后截断超出最大已引用 LSN 的未提交脏尾。

### 8.2 内存可见投影 `VatMemTable`、热键原地合并与联合读视图

每张活跃热写表在 `brew-vat` 内维护一个可写 **`ActiveMemTable`** 与一个按冻结顺序排列的只读 **`ImmutableMemTable`** 队列（对应 [metastore-txn.md](metastore-txn.md) 中的 `FrozenMemTable`），全部内存通过 `MemoryReservation` 严格受控于 `MemoryManager`：

```rust
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use brew_common::{CommitVersion, TableId, TxnId};
use brew_vector::Chunk;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum VatOpKind {
    Append = 1,
    PkUpsert = 2,
    PkDelete = 3,
}

/// 内存热键版本链条目：支持多版本快照可见性与 Flush 期最终态原地合并。
#[derive(Debug, Clone, Copy)]
pub struct HotRowVersion {
    pub commit_ver: CommitVersion,
    pub op: VatOpKind,
    pub chunk_idx: u32,
    pub row_idx: u32,
}

/// 单表内存热区投影（Active 或冻结后的 Immutable）。
pub struct VatMemTable {
    pub table_id: TableId,
    pub min_lsn: u64,
    pub max_lsn: u64,
    pub created_at_ms: u64,
    pub approx_bytes: usize,
    /// 列式微批存储（支持零转置直接向 brew-exec 输出 Chunk）。
    pub chunks: Vec<Chunk>,
    /// 每行对应的逻辑 CommitVersion 与有效状态，供无主键表快照过滤。
    pub chunk_commit_versions: Vec<CommitVersion>,
    /// 有主键表轻量内存主键索引：保序编码主键 -> 按 CommitVersion 降序排列的版本链表。
    pub pk_index: Option<BTreeMap<Box<[u8]>, Vec<HotRowVersion>>>,
}

/// 向上层 brew-exec 暴露的统一表联合读视图：VatMemTable(<= read_ver) ∪ Cellar TableSnapshot(read_ver)。
pub struct VatTableReadView {
    pub read_ver: CommitVersion,
    pub active_snapshot: Arc<VatMemTable>,
    pub immutables: Vec<Arc<VatMemTable>>, // 按冻结时间由新到旧排列
    pub cellar_snapshot: Arc<CellarTableSnapshot>,
}
```

两项核心性能机制：

1. **热键原地吸收与 Flush 期压缩合并（消除 90%+ 冷层 DV 碎片）**：
   - 在 AI Agent 可观测性等场景下，同一 `trace_id` / `span_id` 常在数秒内经历数十次状态、token 数与费用字段 `UPSERT`。这些热更新全部落入 `ActiveMemTable` 的 `pk_index` 版本链中（旧版本仅保留给仍未退出的极短历史快照）；
   - 当冻结 `ImmutableMemTable` 执行后台 Flush 时，按主键归并每个热键在本次冻结窗口内的**唯一最终生效版本**（若 50 次连续 `UPSERT` 后最终存活，则仅向 `.vortex` 写出 **1 行**、向冷层仅施加至多 1 次旧行 DV 屏蔽；若最终为 `PkDelete`，则无需向新 `.vortex` 写任何数据行，仅对冷层旧位置打 DV 并写主键墓碑），将热写放大降低一个数量级。
2. **统一联合读视图 `TableReadView = VatMemTable(<= read_ver) ∪ Cellar TableSnapshot(read_ver)`**：
   - **主键点查（热区优先短路）**：依次检索 `ActiveMemTable` → `ImmutableMemTable[]`（由新到旧）中首个 `commit_ver <= read_ver` 的版本——命中 `Put` 直接从内存 `Chunk` 取列返回（零磁盘 I/O），命中 `PkDelete` 立即返回未命中；仅在热区未命中时回落查 `Cellar` 主键 LSM；
   - **批量全表/范围扫描（无缝叠加去重）**：先将 `VatMemTable` 中满足 `commit_ver <= read_ver` 的热区最新可见行输出为标准 `brew-vector::Chunk`；同时提取热区中已覆写或删除的冷层键集合（轻量 Hash/Bloom 过滤集合）附加到 `Cellar` 扫描过滤链中，自动屏蔽冷层 `.vortex` 里已被热区新版本覆盖的旧副本，确保任意快照下**主键点查与全表扫描结果 100% 逐行一致**。

### 8.3 定量/定时批量 Flush 状态机与大批量旁路

1. **大批量直接旁路（零双写放大）**：
   写入算子依据单笔事务净写入载荷与 **`vat_small_txn_threshold_bytes`（默认 `4 MiB`）** 自动分流：
   - `< 4 MiB` 高频小事务与热键 `UPSERT`/`UPDATE`/`DELETE` → 走 `brew-vat`（顺序 Hot Log + `VatMemTable`）；
   - `>= 4 MiB` 大批量导入（`INSERT ... SELECT`、大批量 `COPY`、批量流式导入）→ **直接绕过 `brew-vat` 透传 `brew-cellar`**，并行写出标准大 `.vortex` 与 L0 SST，彻底避免热日志 + 冷文件双写放大（若目标表存在同主键热区记录，在提交协调中同步标记覆盖顺序以保证一致性）。
2. **三类 Flush 触发条件与完整状态机**：
   当单库/单表 `ActiveMemTable` 满足以下任一条件时，由 `brew-runtime` 调度后台 `VatFlushTask`：
   - **定量触发**：累计内存字节达到 **`vat_flush_bytes`**（默认 **`64 MiB`**）；
   - **定时触发**：最早未下沉已提交记录滞留时间超过 **`vat_flush_interval_ms`**（默认 **`2000 ms`**）；
   - **内存压力回收触发**：`MemoryManager` 触达 `75% SoftLimit` 主动调用写缓冲回收回调。

```text
+------------------------------------------------------------------------------+
| brew-vat 后台批量 Flush 确定性状态机（崩溃零丢失、零重复）                   |
+------------------------------------------------------------------------------+
|                                                                              |
|  [1. Active 吸收热写]                                                        |
|     触发条件: bytes >= vat_flush_bytes (64 MiB)                              |
|            OR age   >= vat_flush_interval_ms (2000 ms)                       |
|            OR MemoryManager 75% SoftLimit 回收信号                           |
|          |                                                                   |
|          v (极短原子切换，前台新写立切新 ActiveMemTable，零停顿)             |
|  [2. Freeze 冻结 -> ImmutableMemTable (锁定连续提交 target_flush_commit_ver)] |
|          |                                                                   |
|          v (后台纯数据写出，不持有提交定序锁)                                |
|  [3. Coalesce & Write Cellar + 计算安全截断屏障]                             |
|     - 按表归并同一热键连续多次 Upsert/Delete 为单条最终态                    |
|     - 调用 brew-cellar 写出高质量大 .vortex + 必要冷层旧行 DV + 新 L0 SST    |
|     - 计算 next_vat_flushed_lsn = min(flushed_max_lsn,                       |
|         min_active_committable_lsn - 1, min_unflushed_committed_lsn - 1)     |
|       (严禁跨越仍在途可提交事务的最小 LSN，如活跃 A 的 LSN 10)               |
|          |  (若此处崩溃: 未提交 .vortex 由 GC 清理，恢复继续重放未下沉提交)  |
|          v                                                                   |
|  [4. Atomic MetaStore Commit & 解钉旧 commit/<ver>]                          |
|     - 单笔 MetaStore::atomic_commit_batch 原子发布受影响表新 TableMetaRef，  |
|       推进 vat_flushed_commit_ver 与受屏障约束的 vat_flushed_lsn             |
|     - 普通 Flush 不递增表 schema_version；仅推进后才允许 MetaStore 裁剪对应  |
|       已下沉的旧 commit/<ver> 记录                                           |
|          |  (若此后崩溃: 恢复自动跳过 <= vat_flushed_commit_ver，零重复可见) |
|          v                                                                   |
|  [5. Drain & Truncate]                                                       |
|     - 等待所有 read_ver < flush_commit_ver 的历史读视图退出                  |
|     - 释放 ImmutableMemTable 内存归还 MemoryManager                          |
|     - 仅物理删除/截断最大 LSN <= head.vat_flushed_lsn 的旧 hot.<seg>.log 段  |
+------------------------------------------------------------------------------+
```

## 9. 可配置参数表与模块级验收/故障注入清单

### 9.1 核心可配置参数表

下表汇总 `brew-vortex`、`brew-cellar` 与 `brew-vat` 的 16 项核心可配置参数（其中 `brew-vat` 共享参数与 [metastore-txn.md](metastore-txn.md) 第 8.1 节保持 100% 一致）：

| 序号 | 参数名 | 默认值 | 生效级别 | 作用与工程调优边界 |
| --- | --- | --- | --- | --- |
| 1 | `vortex_row_group_rows` | `122880` 行（`15 × 8192`） | 表级/运行可调 | `.vortex` 单个 Row Group 默认行数，精确对齐 `VECTOR_SIZE = 8192`，平衡字典/符号表统计充分度与写缓冲内存 |
| 2 | `vortex_part_rows` | `8192` 行 | 启动冻结/表级 | `.vortex` 每列单个跨列对齐 Part 行数（对齐 `VECTOR_SIZE = 8192` 与 FastLanes 1024 块整数倍） |
| 3 | `vortex_codec_chooser` | `sampled`（可选 `exhaustive`） | 运行可调 | 编码搜索策略：默认连续 `8,192` 行窗口采样定型重放；`exhaustive` 仅用于离线压缩比对照基准 |
| 4 | `vortex_max_int_cascade_depth` | `3` | 表级/运行可调 | 整数家族编码级联最大递归深度（覆盖 `Dict -> Rle/BitPacked` 等绝大多数高收益组合并杜绝指数搜索） |
| 5 | `vortex_max_str_cascade_depth` | `2` | 表级/运行可调 | 字符串家族编码级联最大递归深度（覆盖 `Dict(Front(Fsst))`、`Dict(Fsst)` 等核心文本组合） |
| 6 | `vortex_interop_strict_standard` | `false` | 表级/运行可调 | 为 `true` 时禁用全部 `brew.*` 扩展编码，仅写出 100% 官方 Vortex 标准编码供第三方零扩展互操作 |
| 7 | `vortex_kmv_sketch_k` | `4096` | 运行可调 | 写入期列级 Bottom-k 持久化采样 Sketch 容量（相对误差 `< 2%`），用于跨列 `SHARED_DICT` Jaccard 预筛 |
| 8 | `dv_inline_max_bytes` | `4096`（`4 KiB`） | 运行可调 | RoaringBitmap DV 内联进 AMT Manifest 叶子条目的最大序列化字节数；超限自动打包进共享 `dv/<file_id>.dv` |
| 9 | `pk_sst_block_bytes` | `4096`（`4 KiB`，推荐 `4–16 KiB`） | 运行可调 | 主键 LSM-SST 单个 Data Block 目标大小（严格 4 KiB 对齐适配 `O_DIRECT` 与 S3-FIFO） |
| 10 | `pk_sst_bloom_bits_per_key` | `10` bits/key | 运行可调 | 主键 SST Split-Block Bloom / Ribbon Filter 密度（默认假阳性率 `< 1%`），控制缺失键零页读 |
| 11 | `pk_l0_compaction_trigger` | `4` 个 Sorted Run | 运行可调 | 主键 LSM L0 层触发后台 Index Compaction 归并至 L1+ 的重叠 Run 数阈值 |
| 12 | `ttl_batch_max_files` | `64` 个文件 | 运行可调 | 显式时间列 TTL 单批维护事务最多处理的过期/部分过期文件数，控制单批原子发布耗时与内存 |
| 13 | `vat_small_txn_threshold_bytes` | `4194304`（`4 MiB`） | 运行可调 | 热冷写路径分流阈值：`< 4 MiB` 走 `brew-vat`，`>= 4 MiB` 大批量直接旁路透传 `brew-cellar` |
| 14 | `vat_flush_bytes` | `67108864`（`64 MiB`，推荐 `32–64 MiB`） | 运行可调 | 单库/单表 `ActiveMemTable` 触发冻结并后台批量 Flush 至 `brew-cellar` 的字节阈值 |
| 15 | `vat_flush_interval_ms` | `2000` ms（推荐 `1000–5000` ms） | 运行可调 | `ActiveMemTable` 最早未下沉已提交记录触发后台 Flush 的最大滞留时间 |
| 16 | `vat_hot_log_segment_bytes` | `67108864`（`64 MiB`） | 运行可调 | `brew-vat` 按库顺序 `hot.<seg>.log` 单段滚动切分大小，便于随 `vat_flushed_lsn` 推进整段删除 |

### 9.2 模块级验收、交叉读写与故障注入清单

以下 12 项可执行单元测试、双向互操作检验、性能微基准与故障注入验收直接落地在 `brew-vortex`、`brew-cellar` 与 `brew-vat` 各自测试套件中：

| 编号 | 验收项 | 测试构造与故障注入方法 | 通过判定标准 |
| --- | --- | --- | --- |
| 1 | **官方 Vortex 双向交叉读写 + `main`-parity 13 种编码压缩率与扫描微基准** | ① 开启 `vortex_interop_strict_standard = true` 与官方 Vortex 参考实现（dev-dependency）双向互写互读覆盖全部官方标准编码、含 NULL 与不足 1 Part 尾段；② 开启扩展编码在 ClickBench 样本与合成整数/URL/长文本数据集上验证全部 7 种整型与 6 种字符串编码、`ALP` 及 `SHARED_TABLE`/`SHARED_DICT` | 官方标准双向交叉读写逐行逐 NULL 100% 一致；13 种主线编码在压缩率与解码/过滤扫描吞吐上达到或优于原 `brewdb main` 基线，零回归 |
| 2 | **`Chooser` 采样 vs. 穷举对比与 `tally` 耗时门禁** | 在 ClickBench 典型多列 Row Group 上分别运行 `ChooserMode::Sampled`（`8,192` 行连续窗口）与 `ChooserMode::Exhaustive`，采集压缩比、`tally` 各编码耗时占比与采纳率，并针对尾部 16–128 行小段校验 `CODED_SLACK = 64` 效果 | `Sampled` 压缩比落后 `Exhaustive` `< 2%` 且编码吞吐提升显著；`tally` 观测下无任何编码耗时占比 `> 5%` 且采纳率 `< 1%`；小尾段无异常回退 `Plain` |
| 3 | **`brew-vector` 压缩态直映与两层延迟取列等价校验** | 对含 `Rle`（游程 `>= 3` 与 `< 3`）、`BitPacked`、`Dictionary`、`Fsst`（含等值与 `Sequence` 自动机 `LIKE`）、`StringView`（`Pinned` 借用）及过深级联列的 `.vortex` 文件叠加静态谓词、Runtime Filter 与 DV，对比“压缩穿透 + 延迟取列”与“强制全列解 `Flat` 扫描” | 逐行结果与 NULL 100% 等价；命中率为 0 的 Part 其余投影列磁盘读字节严格为 `0`；Cellar 托管块正确经 `BufferManager` 零拷贝 `Pinned` 且退场无 Pin 泄漏 |
| 4 | **Format Version 与 Reader/Writer Feature Flags 四态矩阵及并发升级防覆盖** | 构造 4 类表元数据：① 未知 `format_version` 或缺必读项；② 缺必写项；③ 缺带回退的可选 `optional_ngram_index_v1`；④ 在表显式升级 Feature 期间并发发起基于旧元数据的写事务提交 | ① 拒绝读写报 `Unsupported`；② 只读成功、写与维护被拒；③ 自动忽略加速段透明走通用扫描结果一致；④ 旧写入被 CAS 守卫拒绝，绝不覆盖新表要求，旧快照仍可读原版本 |
| 5 | **AMT Data Manifest 10 万文件微秒裁剪与 CRC32C 损坏拦截** | 向单表 AMT Manifest 注入 `100,000` 个分区/统计分布的 `DataFileEntry`，执行高选择率分区与列 Min/Max 范围裁剪测时；随后对 Branch/Leaf `.amt` 节点随机翻转 1 bit 后重开读取 | 10 万文件裁剪耗时稳定在亚毫秒/微秒级，未命中 Leaf 零读盘；任意 1 bit 翻转确定性触发 Fail-Closed 返回 `ErrorKind::Corruption` |
| 6 | **内联/共享 RoaringBitmap DV 与 Metadata Compaction 重打包安全释放** | 构造单文件 `<= 4 KiB`（验证内联进 Manifest、零外部文件读）与多文件 `> 4 KiB` 打包进同一 `dv/<file_id>.dv` 的混合场景；保留历史快照 `S1` 后更新其中 80% 文件的 DV 并运行 Metadata Compaction 与 GC，再释放 `S1` 运行 GC | 小 DV 确为内联；Metadata Compaction 零重写 `.vortex` 生成紧凑新包；`S1` 存活期间旧共享 DV 包绝不被删且 `S1` 读结果精确；`S1` 释放后 GC 整文件回收旧包 |
| 7 | **主键 LSM 4 KiB `O_DIRECT` + Bloom Filter 零页读 + 跨分区主键更新** | 写入 `1,000,000` 条跨时间分区主键记录并触发多轮 Flush/L0-L1 整理：① 发起 `10,000` 次缺失键点查观测 Data Block 读次数；② 尝试跨天插入重复主键；③ 仅凭主键更新事件时间跨分区迁移并在新旧快照下比对点查与扫描 | 所有 SST 块严格 4 KiB 对齐适配 `O_DIRECT`；缺失键点查 Data Block I/O 接近 0（Bloom 误判率 `< 1%`）；跨分区重复插入报 `ConstraintViolation`；跨分区迁移后新旧快照各精确仅见 1 行且点查与扫描一致 |
| 8 | **Schema/Partition/Sort 演进与 TTL 并发更正/迟到写入验收** | ① `ADD COLUMN` 设 `initial_default = 1` 后 `ALTER DEFAULT = 2`，混合旧行、新行与显式 `NULL` 行，并测试删列同名重建与安全/不安全类型提升；② 分区从天改小时、更换 Sort Order；③ 分批 TTL 期间并发将到期行更正回保留期并插入迟到已到期行 | 旧行补 `1`、新行补 `2`、显式 `NULL` 保持 `NULL`、删后重建获新 `ColumnId` 绝不读回旧值；多代分区/排序混合裁剪与全局排序结果精确；TTL 绝不误删并发救回行与未选迟到行，清理后点查与扫描一致 |
| 9 | **三类独立 Compaction 与并发用户写零冲突验收** | ① 无主键表插入 2 条完全相同的行，Data Compaction 期间前台并发更新/删除其中 1 行；② 有主键表 Data Compaction 期间前台并发改/删多行；③ 独立触发 Index Compaction 与 Metadata Compaction，监控 `.vortex` 写字节数 | 前台用户事务 100% 零写冲突成功提交；无主键表精确剩余 1 行；有主键表新输出对并发变更行正确补 DV、未变更行正确迁新主键位置；Index/Metadata Compaction 的 `.vortex` 写入字节严格为 `0` |
| 10 | **`brew-vat` 热键 50 次连续 Upsert 合并成 1 行 Flush 与中途崩溃零丢失零重复恢复** | ① 对同一主键连续提交 50 笔 `< 4 MiB` 小事务 `UPSERT`，触发 Flush 后检查冷层 `.vortex` 产出物理行数与 DV；② 分别在 Flush 写完 `.vortex` 但 `MetaStore` 未推进 `vat_flushed_commit_ver`/`vat_flushed_lsn`、以及 `MetaStore` 已推进但旧 `hot.<seg>.log` 尚未截断、以及脏尾未提交帧 3 个点注入崩溃并重启恢复 | 50 次热键更新在冷层精确合并为 **1 行** `.vortex` 产出（零碎片风暴）；全部 3 类崩溃恢复后数据 100% 零丢失、零重复，未提交脏尾跳过并截断，联合读视图与冷层单查结果完全一致 |
| 11 | **`brew-vat` 并发交错回滚/提交崩溃过滤与 `CommitVersion` 乱序重放** | ① 事务 A 写入 Hot Log `LSN 10` 后回滚，事务 B 写入 Hot Log `LSN 11` 并在 `MetaStore` 提交后立即注入崩溃重启。② 事务 C 写键 `kc`（`LSN 20`），事务 D 随后写另一键 `kd`（`LSN 21`）。让 D 先提交、C 后提交，在两者均未 Flush 到 Cellar 时注入崩溃并重启 | ① 重启恢复**严格仅恢复 B，绝不复活已回滚的 A（LSN 10）**。② 检查恢复时的应用顺序，确认先 D 后 C，各应用一次。核对 `kd` 和 `kc` 的值与原写入一致，各自的 `CommitVersion` 与崩溃前的提交记录一致 |
| 12 | **在途活跃事务阻塞 `vat_flushed_lsn` 推进与 `MetaStore` 提交记录钉扎验收** | 事务 A 写入 Hot Log `LSN 10` 并保持活跃可提交态；事务 B 写入 `LSN 11`、提交并触发后台 `Vat` Flush 与 `MetaStore` 水位裁剪；核验水位与提交记录留存后，提交事务 A 并立即注入崩溃重启 | Flush 与水位裁剪后，`vat_flushed_lsn` 严格保持 `< 10`（不提前截断含 LSN 10 的热日志段），且所有恢复所需的未下沉 `MetaStore` `commit/<ver>` 记录均被钉扎保留未被提前裁剪；A 提交后崩溃重启，A 与 B 按精确 `CommitVersion` 顺序完整恢复、零丢失零重复 |
| 13 | **全局字典与混合覆盖** | 跨文件重复值、不同字典同码异值、同值异码、NULL、字典降级、Vat 更正与 DV 删除混读。交错执行两轮字典扩展，保留旧快照，再注入字典块缺失 | 与全量解码的过滤、分组、DISTINCT 和等值连接一致。并发扩展不复用冲突码，旧快照可读，缺少必需块时报错。比较构建内存、文件总大小和查询耗时 |
