# Cellar 对象存储原生表格式、状态机、Vortex、Mem-tier 与三段式 GC 详细设计

中文 · [English](../../en/design/cellar.md)

> **目标架构**　Cellar 定义统一的 [Catalog 契约](ledger-txn.md)。独立模式使用内置的 `ObjectNativeCatalog`，BrewDB 托管模式由 `BrewCatalog` 将全部表元数据交给 `brew-ledger`。下文涉及 Head Log、Lease、对象路径和对象存储 2PC 的具体步骤仅适用于独立模式。

本文承接[产品定位与设计目标（L0）](../arch/goal.md)与[总体架构（L1）](../arch/architecture.md)。Crate 边界见 [Workspace](workspace.md)，Head Log、Store Contract（C1–C9）、租约 Fencing、不确定写、跨表 2PC 与协议不变量（I1–I16）见 [Ledger 与事务](ledger-txn.md)，I/O 与向量契约见 [Runtime](runtime.md) 和[向量引擎](vector-engine.md)。

## 1. Cellar 模块边界、统一存储路径与终态键直写

<a id="catalog-contract"></a>
### 多级目录、表句柄与快照

M2.1c 在 [catalog.rs](../../../crates/brew-cellar/src/catalog.rs) 定义可动态分发的异步 `CellarCatalog`。测试使用私有内存适配器。真实持久化与崩溃恢复分别由后续托管和独立实现验收。

- **分段身份**。`NamespaceIdent` 是非空名称段序列。`["a.b"]` 与 `["a", "b"]` 不同。根枚举使用 `None`，每次只返回直接子级。`TableIdent` 另存表名。SQL 解析、大小写和托管层级限制归 BrewDB。首版仅允许重命名或删除空命名空间。
- **表句柄**。[Table](../../../crates/brew-cellar/src/table.rs) 保存打开时的名称、稳定 `TableId` 和共享 Catalog。创建和打开先解析身份，后续按 ID 访问。改名不会使句柄转向其他表。同名重建必须分配新 ID，按名删除和改名须同时匹配预期 ID。 托管模式由 `BrewCatalog` 显式映射 SQL 表和列身份到 Cellar。原生建表可以复用 UUID 值，两侧保留独立类型。
- **版本**。[Snapshot](../../../crates/brew-cellar/src/snapshot.rs) 固定一份 `Arc<TableState>`。最新读取按 Catalog 一致性策略选取版本，指定提交号只能返回该版本。不可用时返回错误。读取旧版本不能从当前时间重新开始计算保留期，后端须证明原文件仍受保护。克隆共享本地 Pin，最后一个引用释放时解除。远端 GC 仍由保留期约束。
- **事务读取**。`SnapshotSet` 按表固定一次，禁止覆盖第一次选择的版本。各表独立选取快照，共用一个单调时钟域。Linux 默认使用 `CLOCK_BOOTTIME`，其他平台须通过 `Snapshot::with_clock` 注入休眠时仍前进的共享时钟。同一次启动的计时值不能持久化后跨重启复用。缓存最早截止时间，读新 Morsel 前可常数时间检查。详见第 4 节。
- **提交**。`commit_many` 要求非空、每表一次、同一事务 ID。用每张表的下一提交号校验版本，在同一决议中发布所有变更，按输入顺序返回快照。单表提交复用这一入口。已确认冲突不得部分生效。应答丢失时保留原事务 ID，调用 `CellarCatalog::resolve` 获取 `CommitStatus`。目录按事务 ID 核实整批提交，表句柄不提供决议查询。`Committed` 表示已提交，只有 `Aborted` 允许换新事务 ID。`Unknown` 表示查询成功但结果未定，查询失败返回 `Err`。后两种情况都必须保留原 ID 与文件引用。相同事务 ID 不能绑定另一组变更。跨表原子写不提供跨表快照隔离。
- **文件号段**。`reserve_file_seq` 按表独立确认分配，不改变提交号和行序列。禁止根据历史快照回退分配上界。

### 1.1 Crate 职责与 Catalog 边界

| Crate | 层级 | 直接内部依赖 | 核心职责边界 | 严禁越界行为 |
| --- | --- | --- | --- | --- |
| `brew-vortex` | Layer 1 | `brew-common`, `brew-vector`, `brew-runtime` | 自研 Vortex 列式文件编解码器与 Reader/Writer：Row Group / Part 物理布局、13 种 `main`-parity 整数/字符串编码（官方标准编码 + `brew.*` 扩展编码 ID）、采样 `Chooser` 与 `tally`、同步 Footer 统计与 HLL/KMV Sketch、谓词/Runtime Filter 裁剪与延迟取列、到 `brew-vector` 压缩态直映；实现统一 `FileFormat` 契约 | **零重第三方格式依赖（严禁引入 `arrow`/`parquet`/`csv`）**、零 SQL/Catalog/事务/网络依赖；不感知 Head Log 或表状态 |
| `brew-cellar` | Layer 2 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-filesystem`, `brew-vortex` | 表引擎在独立模式构建 `catalog/` Name Registry 与每表 Head Log、确定性 `state.apply(&commit)`、清单根与共享叶、双重编号（`commit`/`seq`）、原生 Mem-tier（Seal & Checkpoint）、键/位置 Deletion Vector、自研 4 KiB 对齐全表主键 LSM-SST（`primary_key_lsm_v1`、`batch_lookup`/`batch_fetch`、L0/L1+ 与独立 Index Compaction）、表/文件统计、显式时间列 TTL、原地 `ReplaceFiles` 与水平/垂直 Data Compaction（兼供手动 `REWRITE`）、旁路维护、跨表 2PC 与三段式无读侧写入 GC | 禁止依赖 `brew-txn`, `brew-ledger`, `brew-catalog`、SQL 解析/优化/执行层（Layer 3）、`brew-formats`（`parquet`/`csv`）或 Layer 4 crate |

### Catalog 与表引擎

`brew-cellar` 自包含表格式、Action、`TableState`、快照、读写、主键索引与维护。内部 `catalog` 模块定义 `CellarCatalog`，后续 `object_native` 子模块将实现 `ObjectNativeCatalog`，包含 Registry、Head Log、Lease、Checkpoint 和跨表 2PC。它们随 Cellar 交付，不拆分额外的日志或原生 Catalog crate。

BrewDB 从外部注入 `BrewCatalog`。表读写及维护只消费已确认读视图、版本和提交结果。GC 以选定 Catalog 的可达集为准。托管模式不扫描独立模式的日志目录。两种模式的元数据归属及失败恢复见 [Catalog 契约](ledger-txn.md)。

核心存储契约如下。
1. **一表一作用域存储句柄（`TableStorage`）**：每张表绑定 `{filesystem, prefix, local_root}`，拒绝越界路径；所有数据文件、Deletion Vector、主键 LSM-SST 与 Blob 的读写删列全部经`brew-filesystem`执行（对象存储、耐久 `file://` 与 `mem://` 同码运行）。对象存储模式下本地磁盘仅作缓存（经 `BufferManager` S3-FIFO 与 Linux `io_uring + O_DIRECT` 加速），**严禁任何提交横跨本地盘与远端对象存储**。
2. **终态键直写**。在写入前取得表内唯一的 `FileSeq`，按第 3 节推导不可变文件路径并执行仅创建写入。提交时原子发布元数据引用。重写文件必须分配新号，提交结果不明时先按提交凭证消歧。
3. **已提交状态是存活集的唯一权威（严禁列表推断存活）**：扫描、Compaction 选文件、容量统计与写前校验**只能读取已提交表状态或本进程未提交文件登记表（`UncommittedFiles`）**。状态损坏或对象缺失必须直接报错，绝不回退 `LIST`（`LIST` 会错误采纳崩溃或被 Fence 写者的孤儿上传）。正常运行时**仅有孤儿清理（Orphan Sweep）执行 `LIST`**。
4. **表内相对路径**。各代际共享一个表根，迁移时保留表内布局和分配高水位。

### 1.2 `cellar/v1/` 物理布局速览

完整目录树定义见 [ledger-txn.md](ledger-txn.md) 第 3.1 节；单表视角下的对象引用关系如下：

```mermaid
flowchart LR
    HEAD["tables/&lt;slug&gt;-&lt;uuidv7&gt;/head<br/>format · features · commit · window · batches · floor · floor_checkpoint · file_seq_high_water · lease"]
    CKPT["checkpoints/&lt;commit&gt;<br/>Manifest root + table state + attempt evidence"]
    CKPT --> LEAF["manifests/&lt;uuidv7&gt;<br/>Shared immutable leaf"]
    WAL["wal/&lt;first_commit&gt;<br/>20 位零填充不可变批对象"]
    REC["records/&lt;commit&gt;-&lt;attempt&gt;<br/>&gt; 16 KiB 溢出记录载荷 (BLAKE3)"]
    VX["data/&lt;shard&gt;/&lt;file_seq&gt;.vortex"]
    DV["data/&lt;table_id&gt;/deletions/delete_&lt;uuidv7&gt;.arrow<br/>键/位置 Deletion Vector"]
    BLOB["data/&lt;table_id&gt;/blobs/&lt;uuidv7&gt;<br/>Schema · 统计 · NDV HLL · 全局字典"]
    PKSST["data/&lt;table_id&gt;/index/pk/&lt;file_id&gt;.sst<br/>4 KiB 对齐全表主键 LSM-SST (primary_key_lsm_v1)"]

    HEAD -->|"1 · GET head"| APPLY["确定性 state.apply(&commit)"]
    HEAD -->|"2 · 并发 GET"| CKPT
    HEAD -->|"2 · 并发 GET"| WAL
    WAL -.->|"溢出引用"| REC
    CKPT -->|"3 · root"| APPLY
    WAL -->|"3 · 批记录 + window"| APPLY
    APPLY -->|"4 · 内存 TableState"| MEM["只读查询 / 写前守卫"]
    MEM -.->|"按需加载"| BLOB
    MEM -.->|"batch_lookup / 缓存探测"| PKSST
    MEM -.->|"扫描 / batch_fetch"| VX
    MEM -.->|"冷开并发加载"| DV
```

## 2. 自研 `brew-vortex`：13 种主线对等编码、级联选择与 `brew-vector` 映射

`brew-vortex` 是 BrewDB 与 Cayenne 正交且已确认保留的核心列式文件底座（Layer 1，零重第三方依赖），目标是在兼容官方 Vortex 标准编码与线格式的前提下，100% 对齐甚至超越原 `brewdb main` 的列式压缩率与扫描吞吐。

### 2.1 物理分块布局与原生同步 Footer 统计

**M2.2c-1 · 内存文件**。[brew-vortex](../../../crates/brew-vortex/src/lib.rs) 在内存中读写完整文件。Writer 初始化时接收一次逻辑 `Schema`，逐批写入 `Chunk`。Reader 按列序号投影，按左闭右开的行区间读取并返回 `Chunk`。两端直接使用 `brew-vector` 的向量。数组描述符只描述磁盘字节布局。当编码缓冲区与向量物理表示不兼容时，解码器可物化向量。

容器遵循 [Vortex 文件规范](https://github.com/vortex-data/vortex/blob/0.99.0/docs/specs/file-format.md)。BrewDB 写入文件内嵌的 Schema，读者可独立打开文件。文件末尾 8 字节定位变长 Postscript，后者引用各元数据段。下图展示一种排列方式，读取以实际段引用为准。

```text
VTXF (4 bytes)
Data segments + optional padding
DType | Layout | optional Statistics | Footer
Postscript (variable size)
Version (u16 LE) | Postscript length (u16 LE) | VTXF (4 bytes)
```

**支持范围**。写入 `VortexWriter` 的每批数据必须已物化筛选结果。写入失败时回滚本批已追加的段。文件可跨多批，`VortexReader::read` 单次最多返回 `MAX_VECTOR_CHUNK_SIZE` 行。打开时验证目录，读取时只解码投影列中与范围相交的段，再按物理行号切片和拼接。文件结构校验无法识别所有载荷位翻转，Cellar 按清单目录中的校验和验证叶内容。

- 支持非空根 Struct 下的有符号和无符号 32/64 位整数、Bool、Binary、Utf8、List 和 Struct。逻辑 List 无元素可空性标志，因此文件中的元素类型统一声明为可空。保留空列表、空字节和 NULL 的区别。单个 Flat 段最多 65,536 行，每个 List 段最多 65,536 个子元素。暂不支持嵌套常量或内联数组树。
- 支持标准 Struct、Chunked、Flat 布局。无符号整数在整块填充后仍能节省载荷空间时使用无补丁 FastLanes BitPacked，可叠加 FOR。解码后返回 Flat。标准常量、布尔位图和 VarBin 等由同一套向量接口处理。
- [互操作测试](../../../crates/brew-vortex/tests/interop.rs) 使用 Vortex 0.99.0 的受支持子集。FlatBuffers 绑定和 Protobuf 消息只描述线格式。官方引擎仅用于工作区外的验证。

**兼容性验收**。[独立参考工程](../../../crates/brew-vortex/tests/reference/Cargo.toml) 固定 Vortex 0.99.0，显式启用 `core2026.08.3`，只验收上述支持子集。新增标准编码须同时覆盖实际编码命中和拒绝用例。升级参考版本时保留历史样例。

- [整数编解码](../../../crates/brew-vortex/src/encoding/integer.rs) 复用官方 Vortex 0.99.0 使用的 `fastlanes 0.8.3`，按 1,024 项打包和解包。BrewDB 负责 FOR 基值、位宽选择、尾块、字节序、切片和向量构造。M2.4 再评估 Delta 和 `fsst-rs`，并审计 ALP、RLE 与字典编码的复用边界。
- [官方 Schema](../../../crates/brew-vortex/flatbuffers/) 和生成的 Rust 绑定一起提交。升级时同步更新官方版本、Schema 和参考工程，使用 `flatc 26.12.11` 运行 `cargo xtask vortex-bindings`，再用 `cargo xtask vortex-bindings --check` 检查生成结果。可通过 `FLATC` 指定编译器。日常构建无需 flatc。
- `cargo test --locked -p brew-vortex` 校验[夹具清单](../../../crates/brew-vortex/tests/fixtures/manifest.json)、CRC32、逻辑字段、物理编码树、元数据字节和两列 7 位 FastLanes 载荷，无需编译官方工程。
- `cargo xtask vortex-compat` 在临时目录重新生成三份官方文件，逐字节核对固定夹具，双向读取 17 组固定种子的整数样例以及混合类型和可空数据。两端依据输入规则校验值。不同 Writer 可选择不同的合法布局。
- `cargo xtask vortex-compat --full` 扩展至 80 组，覆盖 UInt32 的 1–31 位和 UInt64 的 1–63 位无补丁编码。参考工程使用其支持的工具链，已验证 Rust 1.98.1。产物保存在 `target/vxinterop/`。

**M2.2c-2 · 清单**。[ManifestRoot::encode](../../../crates/brew-cellar/src/encoding/manifest.rs) 返回 `EncodedManifest`，包含二进制根和按目录顺序排列的不可变 Vortex 文件。调用方在内存中提供全部字节。M2.2d 定义持久引用，M2.2f 将托管叶写入 Ledger。

- 根使用 Cellar v1 封装（类型 3），记录表 ID、叶容量和叶数。每项包含文件字节数、整叶 CRC32C、首尾分区键（规则版本和可空标签字节，含两端）及删除掩码。无删除时掩码字数为零。否则，小端序第 `i / 64` 个字的第 `i % 64` 位屏蔽过滤前的物理行 `i`。全部屏蔽的叶移出目录。可选的内联尾部复用无标志位的 AddFiles 文件列表编码，条目数小于叶容量。
- 每个[清单叶](../../../crates/brew-cellar/src/encoding/manifest_leaf.rs)按物理文件一行排列。十列均非空，依次为 `file_seq`、`generation_id`、`row_count`、`byte_size`（UInt64），`min_seq`、`max_seq`（Int64），`schema_id`、`partition_spec_id`、`sort_order_id`（UInt32）和 `partition`（元素可空的 Binary 列表）。空列表、NULL 标签和空字节标签分别保留。根和每个叶各限 16 MiB，每个对象另有 16 MiB 的分区展开预算。叶容量和叶数各限 65,536。
- [封存后的叶](../../../crates/brew-cellar/src/manifest_leaf.rs)持有不可变的 `brew-vector` 列批次。封存时将已排序的条目转成列，批内相同的数值字段使用常量向量。首次编码缓存 Vortex 字节和 CRC32C。恢复后的叶同时保留原始字节和解码后的列。不同根通过 `Arc<ManifestLeaf>` 共享两者。更新掩码时只复制受影响的掩码，保留原始物理行号。
- `ManifestRoot::decode` 校验全部叶后才返回可用的根。校验覆盖校验和、Schema、行数、文件取值范围、布局定义、分区约束、排序及目录边界，包含已屏蔽的行。连续条目的 Schema、分区规则和排序规则相同时可复用布局检查结果。文件号在全部叶和内联尾部之间必须唯一。`VortexReader::segment_range` 将分区读取限制在单个 List 段内，以控制展开开销。
- 直接读取编码结果时，`read_file` 接受叶序号和原始行号。`files_for_partition` 跳过范围不相交的叶，在候选叶和内联尾部精确匹配标签。两者都验证所选叶的完整校验和，仅检查本次访问的范围。全局校验由完整恢复负责。
- [快照测试](../../../crates/brew-cellar/tests/data_file.rs)覆盖跨批次掩码位置、历史 Schema 和叶共享。[性能对比](../../perf/8-manifest.md)分别测量构建列、编码、恢复和物化独立文件描述的成本。

**M2.2d · 检查点**。[检查点编码](../../../crates/brew-cellar/src/encoding/checkpoint.rs)将一个已固定的表版本编码为根和按 `LeafId` 索引的叶字节。调用方可以从根列出 `LeafRef`，在读叶前取得 UUIDv7、文件长度和 CRC32C。

- 根使用 CLLR v1（类型 4）。正文依次为表 ID（16 字节）、提交号、序列高水位、代际（各 8 字节小端）、完整的 TableMetadata 和 ManifestRoot（各带 4 字节小端长度），最后是变长无符号叶数与按目录顺序排列的 UUIDv7（每个 16 字节，网络字节序）。长度和 CRC32C 取自类型 3 目录。根整体含头最多 16 MiB，独立叶沿用原上限。超限则编码失败。
- 新叶首次用于检查点时取得 ID。旧快照、仅改变删除掩码的根和恢复后的叶都沿用原 ID。重聚簇新建的叶获得新 ID。相同逻辑历史的独立回放可以产生不同的物理 ID。CRC32C 用于检测意外损坏，发布方仍需保护根的真实性与版本。
- 恢复时校验表、代际和引用，按 ID 取齐叶并验证全部物理行，再连续回放到调用方指定的提交号。表配置覆盖项使用调用方提供的注册基线。[回放测试](../../../crates/brew-cellar/tests/table_state.rs)按逻辑状态比较结果。此阶段只处理内存字节。Catalog 负责持久化、提交凭证、发布和文件号预留，恢复旧版本不能回退该预留。

**M2.4 · 数据文件**。以下对齐、统计与编码策略面向大型数据文件。小型内存文件无需为每列填充至 4 KiB。

1. **两级跨列对齐物理粒度**：
   - **Row Group（行组）**：默认 `vortex_row_group_rows = 122,880` 行（精确等于 `15 × 8192`，对齐 `brew-vector` 的 `VECTOR_SIZE = 8192`），作为局部字典训练、FSST 符号表训练、跨列共享编码与级联决策粒度；
   - **Part（分片）**：每个 Row Group 内各列按 `vortex_part_rows = 8,192` 行/Part 跨列对齐切分（文件末尾允许尾段；超宽列按字节上限拆分子页）；
   - **4 KiB 块友好对齐**：列块、统计区与 Footer 尽量按 4 KiB 边界落盘，消除 Linux `O_DIRECT` 读放大。

2. **单遍流式统计与 Sketch 生成**：Writer 写出 `.vortex` 时同步计算文件级与 Part 级精确统计（`row_count`、`null_count`、精确 `min`/`max`、NaN 标记、`sum`、未压缩字节数）以及 12-bit HLL（4 KiB）与 KMV Bottom-k（`k = 4096`，用于微秒级 Jaccard 相似度预筛 `SHARED_DICT`）。写完后直接将文件级 Footer 统计随 `DataFile.stats` 写入 Cellar 提交记录，**读者永不回写统计**。

### 2.2 13 种 `main`-parity 整数/字符串编码与受限深度级联

任意编码产出的子整数数组自动递归进入整数级联，字典字符串数组自动递归进入字符串级联，使 `RLE(DICT(BITPACK))` 与 `DICT(FRONT(FSST))` 等组合自然涌现：

#### 1. 整数家族（7 种编码，最大级联深度 `MAX_DEPTH = 3`）

| 序号 | 编码名称 | 线格式与物理结构 | 级联行为与适用场景 |
| --- | --- | --- | --- |
| 1 | `Constant` | 单值 `v: i64` + 行数 `n`（零数组载荷） | 终止级联；常量列、分区常量列、零残差 |
| 2 | `BitPacked` | **FastLanes 1024-value** 块粒度 FOR `base` + 固定 `bit_width`（`0..=64`） | 终止级联；通用整数级联基石，追踪慢漂移基值 |
| 3 | `Delta` | 首值 `first` + 相邻差值 ZigZag 序列（递归整数级联） | `depth + 1`；单调/近似单调时间戳与有序 ID |
| 4 | `Rle` | 游程值 `values` + 游程长度 `run_lengths`（各自递归整数级联） | `depth + 1`；聚簇排序列、重复状态码 |
| 5 | `Dict` | 去重字典值 `dict` + 紧凑整数码 `codes`（均可递归整数级联） | `depth + 1`；低中基数整数枚举与 ID 集合 |
| 6 | `Sparse` | 主值 `dominant` + 异常位置 `patch_indices` + 异常值 `patch_values` | `depth + 1`；95%+ 取默认值的稀疏指标/错误码 |
| 7 | `Strided` | 基值 `base` + 固定公差 `stride` + 步数 `steps`（递归整数级联） | `depth + 1`；毫秒/秒整倍时间戳与定额步长列 |

#### 2. 字符串家族（6 种编码，最大级联深度 `MAX_DEPTH = 2`）与跨列共享

| 序号 | 编码名称 / 策略 | 线格式与物理结构 | 级联行为、搜索能力与适用场景 |
| --- | --- | --- | --- |
| 1 | `Constant` | 单值字符串 + 行数 `n` | 终止级联；全同字符串列 |
| 2 | `Plain` | 长度整数序列 + 连续字节流（对齐 `VarBinView`，零拷贝构 16B `StringView`） | 基线兜底；高熵短随机 ID |
| 3 | `Fsst` | 255-entry FSST 符号表（64 KiB 样本）+ 压缩字节流 + 长度序列 | 支持压缩码等值直比与 `Sequence` 字节自动机 `LIKE` 无解压匹配 |
| 4 | `Dict` | 去重字典字符串（递归字符串 `Chooser`，涌现 `DICT(FSST)` / `DICT(FRONT(FSST))`）+ 整数码序列 | `depth + 1`；`URL`/`Referer`/`Title`/`service_name` 等核心文本列 |
| 5 | `Front` | 相邻共享前缀长度序列 + 剩余后缀字节流（可再经 `Fsst`/`Lz`） | `depth + 1`；排序字典与高共前缀路径/URL |
| 6 | `Lz` | 总字节 `>= LZ_FLOOR`（`4096` B）启用；滑动窗口 `(back_distance, match_len)` + 残余字面量 | `depth + 1`；长 JSON Payload、Prompt 与多行日志 |
| 扩展 A | `SHARED_TABLE` | 多列联合训练单 255-entry FSST 符号表（每列至少 `2 KiB`、总 `64 KiB`） | 同语料多文本列共享符号表 |
| 扩展 B | `SHARED_DICT` | 由 KMV Sketch Jaccard 预筛高重叠列对，合并构造联合字典（再叠 `FRONT`+`FSST`） | 共享值域列对（如 `URL`/`Referer`） |

浮点采用无损 **`ALP`**（回退 `Primitive`），嵌套采用递归 **`Struct`/`List`**，高熵残差块按净收益采用 **`LZ4`/`Zstd`** 块兜底。

### 2.3 官方 Vortex 标准边界与 Cellar `features` 声明

| 归属类别 | 编码集合 | 线格式与注册规则 | Cellar Head `features` 声明与互操作 |
| --- | --- | --- | --- |
| **官方 Vortex 标准编码** | `Constant`、`FastLanes BitPacked`/`FOR`/`Delta`、`RunEnd/RLE`、`Dict`、`FSST`、`ALP`、`Sparse`、`VarBinView`、`Struct`/`List`、`LZ4`/`Zstd` | 100% 遵循官方 Vortex 标准 Encoding ID 与线格式 | 基础能力 `vortex_core_v1`；支持与官方 Vortex 参考实现双向交叉读写 |
| **`main`-parity 扩展编码** | `brew.strided`、`brew.front`、`brew.lz`、`brew.shared_dict`、`brew.shared_table` | 官方规范预留的 **Extension Encoding ID** 命名空间 | 启用该扩展的表在 Cellar Head `features` 中声明 **`vortex_brew_ext_v1`**；不支持的读者严格 Fail-Closed 拒绝（I11） |
| **纯标准互操作模式** | 开启 `vortex_interop_strict_standard = true` | `Chooser` 自动屏蔽 `brew.*` 候选集 | 写出 100% 零扩展标准 `.vortex`，供第三方引擎直接读取 |

### 2.4 采样 `Chooser`、`tally` 门禁、`brew-vector` 映射与全局字典

1. **连续窗口采样 `Chooser`**：默认 `ChooserMode::Sampled` 在 `122,880` 行 Row Group 上抽取 **`8,192` 行连续窗口样本**（严禁纯随机逐行抽样以保留相邻局部性）定型最优编码树并整组重放；比较 `Plain` 时留 **`CODED_SLACK = 64` 字节**防尾段抖动；保留 `ChooserMode::Exhaustive` 离线对照（目标压缩比差距 `< 2%`）。
2. **`tally` 观测门禁**：轻原子统计各编码 `offers`/`kept`/`encode_nanos`，导出至 `system` 指标；门禁要求任何消耗 **`> 5%`** 总编码耗时且采纳率 **`< 1%`** 的候选编码必须收紧预筛。
3. **扫描边界至 `brew-vector` 11 种受控 `Form` 直映与两层延迟物化**：`Constant` → `Form::Constant`、`Rle`（平均游程 `>= 3`）→ `Form::Rle`、等差 `Strided` → `Form::Sequence`、`BitPacked` → `Form::BitPacked`、`Dict`/`SHARED_DICT` → `Form::Dictionary`、`Fsst`/`SHARED_TABLE` → `Form::Fsst`、`Plain` → `Form::StringView`、`Struct`/`List` → 同构嵌套，过深级联在扫描边界向量化规整为 `Form::Flat`/`StringView`。扫描时先凭 File/Part 统计叠加静态谓词与 Runtime Filter 裁剪，再仅读谓词列求 `Selection` 并叠加 Deletion Vector，零命中 Part 零读取其余投影列。
4. **可选表列级全局字典（`global_dictionary_v1`）**：沿用 `main` Cask 语义，允许在 Data Compaction 期间按列跨文件共享追加式 `u32` 全局字典（单组 `>= 4,096` 行时去重率 `> 90%` 自动降级，表内构建预算上限 `512 MiB` 且受 Runtime 约束）。字典值块作为不可变 Blob 存放在 `data/<table_id>/blobs/<uuidv7>`，其代际与版本范围记录在 Cellar 表状态中并声明 Head `features` 包含 `global_dictionary_v1` 与 `vortex_brew_ext_v1`；旧字典对象按第 6 节三段式 GC 保留 `T = 1 h`。 存储层为每个表列的字典代际分配并持久化独立的 `DictId`。只追加时保留 ID，重建、重编码或独立可写分叉时换新 ID。

## 3. 表状态机、确定性 `apply` 与清单快照

<a id="cellar-metadata"></a>
### 表定义、状态与快照

M2.1a 实现 [表定义](../../../crates/brew-cellar/src/table_metadata.rs) 与 [文件条目](../../../crates/brew-cellar/src/data_file.rs)。下文的回放、版本保护、文件统计和持久化布局属于后续阶段。

- `TableMetadata` 按稳定的 `TableId` 描述一版表定义。Catalog 维护命名空间和名称映射。运行时对象使用 `Table` 这个名称，负责后续读写操作。
- `TableMetadata::try_new` 校验一份完整的 `TableMetadataParts`。表内 Schema 版本号使用递增的 `u32`，与 SQL 命名空间的 `ObjectId` 分开。当前版本排在最后，主键列必须在各版本中存在且非空。类型演进先允许无损整数扩宽、`Float32` 到 `Float64` 及同类无损 Decimal 扩宽。时间和嵌套类型须保持一致。TTL 必须引用当前非空时间戳列，保留毫秒数必须为正。
- `TableSchema` 给每个逻辑 `Field` 配上表内稳定的 `ColumnId`。表内 Schema、分区规则和排序规则各有独立的版本号。读取旧文件时，按文件记录的版本解析，切换默认规则只影响新写入。保留历史定义，清理策略留到能证明所有引用已释放时再制定。
- `DataFile` 用 `FileSeq` 标识表内文件，用 `GenerationId` 标识物理文件代际。同一代际可以经历多次追加和小文件合并。分区值按规则字段顺序保存，编码由后续写入路径确定。
- `TableState` 持有共享的 `Arc<TableMetadata>`、提交号、序列号高水位和文件集合。查询持有的 `Snapshot` 固定一份 `Arc<TableState>`，按 `(TableId, CommitNumber)` 标识，可同时读取当前代际和受保护的文件组。跨表固定各表版本由事务协调。

### TableMetadata v1 编码

M2.2a 编码一份不可变表定义。[固定字节样例](../../../crates/brew-cellar/tests/encoding.rs) 独立校验编码结果。目录负责存储与原子发布。对象不携带快照、事务、路径或租约。

16 字节头依次保存 ASCII `CLLR`、对象类型 1 和编码版本 1（各一字节）、头长 16（u16）、正文长度（u32）及 CRC32C（u32）。校验覆盖第 0–11 字节及完整正文。定宽整数使用小端序，UUID 使用标准 UUID 顺序的 16 字节。表格式版本、特性要求和编码版本独立演进。

正文先写表 UUID，接着依次写入五个 u32，分别为格式版本、当前 Schema ID、已分配列 ID 高水位、默认分区规则 ID 和默认排序规则 ID。其后顺序读取各段直到正文精确结束。每段由 u16 标签、字节长度和载荷组成。标签最高位表示读取该段是必需的，低 15 位为严格递增的非零段号。v1 已知段均设置最高位。未设置 TTL 时省略第 6 段，其余段即使集合为空也保留。

长度与元素个数使用最短形式的无符号 LEB128（u32）。字符串先写字节长度再写 UTF-8，序列先写元素个数。布尔值为单字节 0 或 1。段内 ID 均为 u32。特性集合和属性键按 UTF-8 字节排序，禁止重复。

| 段号 | 载荷 |
| --- | --- |
| 1 | 读端特性字符串序列、写端特性字符串序列 |
| 2 | 按版本排列的 Schema 序列，每项写 ID 和列序列（列 ID、字段） |
| 3 | 按主键顺序排列的列 ID 序列 |
| 4 | 分区规则序列，每项写 ID 和分区字段序列（源列 ID、变换） |
| 5 | 排序规则序列，每项写 ID 和排序字段序列（源列 ID、降序、空值在前） |
| 6 | 时间列 ID 与保留毫秒数（u64） |
| 7 | 属性键值字符串对序列 |

```text
type 0..7    Null Bool Int8 Int16 Int32 Int64 Int128 UInt8
     8..15   UInt16 UInt32 UInt64 Float32 Float64 Decimal128 Date32 Time64
     16..23  Timestamp Interval Uuid Utf8 Binary FixedSizeBinary List Struct
time 0..3    Second Millisecond Microsecond Nanosecond
transform 0..6  Identity Year Month Day Hour Bucket Truncate
```

字段依次包含名称、可空标记和类型。类型、时间单位和变换各用一字节编号。Decimal128 追加精度（u8）和小数位数（i8）。Time64 追加单位，Timestamp 再写时区存在标记及可选时区字符串。FixedSizeBinary、Bucket 和 Truncate 追加一个 u32 参数。List 追加一个嵌套类型，Struct 追加字段序列。

存在表属性时使用 `TableMetadata::decode_with_config` 传入已注册的配置基线。所有覆盖项一起校验，允许恢复单独设置第一项时会失败的合法组合。普通 `decode` 使用空注册表。未知必需段阻止读取，未知可选段允许查看但禁止写入和重新编码。写入端须理解全部写端特性。长度非法、尾部多余数据或元数据语义不合法均须在返回对象前拒绝。

v1 限制完整对象最多 16 MiB，每个集合最多 65,536 项，嵌套类型含根节点最多 64 层。新增段使用大于 7 的编号。从已知字段派生新表定义之前，须先对原始元数据调用 `validate_write`。

<a id="manifest-root"></a>
### 文件号段与清单根

M2.1b-1 落地 [文件标识与号段](../../../crates/brew-cellar/src/data_file.rs) 和 [内存清单](../../../crates/brew-cellar/src/manifest.rs)。M2.2c-2 支持在内存中读取编码后的叶。M2.2d 实现检查点编码与恢复。Catalog 持久化、按需从存储读取和主键读取由后续阶段实现。

- **分配**。Catalog 为每张表保存已分配最大编号 `h`，初始为 0。`FileSeqRange::reserve` 先检查正数 `count` 和加法溢出，再由持久化回调以 `h` 为条件推进到 `h + count`。只有确认成功后，并发写者才能通过 `try_next()` 消费 `(h, h + count]` 中的非零 u64。4096 只是号段大小示例。冲突后重读并重试，结果不明时放弃该次号段，禁止靠读取新高水位猜测归属。
- **恢复**。托管表使用 Ledger 条件事务，独立表使用带写者租约校验的 Head CAS。号段预留独立于数据事务，不能随事务回滚、恢复旧 Snapshot 或切换代际回退。重启或接管时丢弃余号并重新申请，旧写者丧失发布权。编号允许空洞、乱序提交，永不复用。耗尽即报错。
- **路径**。`FileSeq::relative_path()` 按 `format!("data/{:04x}/{:016x}.vortex", id >> 16, id)` 从表根定位文件。分片宽度至少四位。文件号与行可见性 `seq`、提交号 `commit` 独立，无需持久化 FileDirectory。
- **清单**。`ManifestRoot` 借鉴 AMT 的两层结构。根可直接内联文件，也可引用按分区规则版本、分区值、文件号聚簇的不可变叶。各版本共享未变叶。根中的失效位图按原叶内位置屏蔽文件条目，行级 DV 仍按数据行或键生效。重聚簇只收集存活条目并重新确定位置，保留文件号、数据路径与主键 SST，旧根仍按原位图读取。
- **读取快照**。`ManifestRoot::files()` 和 `files_for_partition()` 逐项返回存活条目的借用视图 `DataFileRef`。数值方法只读所需字段，`partition()` 借用可空的字节切片。需要在快照生命周期外保留 `DataFile` 时调用 `to_owned()`。分区查询按规则版本和标签字节在有序批次内二分，另行检查内联尾部。该字节顺序不代表 SQL 顺序。
- **变更**。`with_changes` 合并增删。显式调用 `recluster` 按存活条目重建叶，重新分组超出叶预算时可返回错误，原快照保持有效。历史文件号不复用由号段分配协议保证。

<a id="table-state"></a>
### 3.1 单表提交与确定性回放

M2.1b-2 将 [Action 和 Commit](../../../crates/brew-cellar/src/commit.rs) 定义在同一个模块。`Action` 描述单项逻辑变更。`Commit` 将非空变更集合、表 ID、提交号、事务 ID 和数据序列高水位绑定为一个原子单元。事务 ID 由调用方提供，Catalog 负责消歧与去重。独立模式的日志 Record 还可携带租约和编码信息，托管模式直接使用 Ledger。

[TableState](../../../crates/brew-cellar/src/table_state.rs) 从已验证的表定义、初始代际和空清单开始，提交号与序列高水位均为零。每次 `state.apply(&commit)` 只接受同一张表的下一个提交号。它返回新状态，不执行 I/O。任一步失败都保留原状态。文件号预留上界由 Catalog 独立保存。

| Action | 规则 |
| --- | --- |
| `SetMetadata` | 至多一次且排在首位。保留表身份、主键、历史 Schema、分区与排序定义。后续文件按新定义校验。单独修改定义不推进数据序列。 |
| `AddFiles` | 新文件属于当前代际，行序列均高于旧水位，提交水位等于新增文件的最大序列。 |
| `RemoveFiles` | 逻辑删除存活文件，推进数据水位。不能以同一编号重新添加。 |
| `ReplaceFiles` | 每组独立替换存活输入，输出整体继承该组输入的最小和最大序列。允许多组，禁止混入逻辑增删。维护不推进水位（I9）。 |

写者通过 `apply_for_write` 检查原定义和目标定义的必需写特性，得到待发布状态。只有 Catalog 确认提交后才可对读者发布。历史 `apply` 和 `replay` 仍检查结构及状态转换规则，保留未知的仅写特性。解码层须拒绝未知格式、必需读特性和无法解释的 Action（I11）。

`checkpoint()` 返回同一提交号的 `TableState`，共享原定义和清单根。需要整理时显式调用 `recluster()`，仅重排存活文件的元数据。对合法历史，初始状态回放至 n 与在 k 处取逻辑检查点后回放 k+1 至 n 等价（I8）。按文件号比较元数据与存活集合，忽略叶边界、条目顺序与位图布局。独立模式的后缀来自已列批次和 Head 窗口。下节描述后续物理持久化协议。

#### Commit v1 编码

M2.2b 将单表提交编码为类型 2 的 `CLLR` 对象，沿用 TableMetadata 的 16 字节对象头、校验规则、UUID 字节序及定宽整数小端序。正文开头的 52 字节依次保存表 UUID、提交号（u64）、Cellar 事务 UUID、序列高水位（i64）和动作数（u32）。同一跨表事务的所有提交共享事务 UUID，原子决议由目录负责。

每个动作先写类型（u16）、版本（u8，值为 1）、标志（u8）和载荷字节数（u32）。保留动作与文件原始顺序。遇到未知类型、未知版本、保留标志或尾部多余字节时拒绝读取。即使能按长度定位下一项，也禁止跳过未知动作。

| 编号 | 动作 | 载荷 |
| --- | --- | --- |
| 1 | SetMetadata | 含独立校验的完整 TableMetadata 对象。有表属性时通过 `Commit::decode_with_config` 传入已注册的配置基线。 |
| 2 | AddFiles | 一个新增组 |
| 3 | RemoveFiles | 一个移除组 |
| 4 | ReplaceFiles | 一个移除组，随后是一个新增组。每组替换独占一个动作。 |

每组先写非零数量。组内整数采用最短形式的无符号 LEB128。数量、长度、Schema ID、分区规则 ID 和排序规则 ID 使用 u32，其余文件数值使用 u64。移除组在数量后只写文件号。新增组先写共享的四元组和分区（如有），再逐文件写入文件号、行数、字节数、最小和最大序列号，以及未共享的四元组和分区。四元组依次包含代际、Schema、分区规则和排序规则的 ID。分区先写字段数，每项写字节长度加一及原始字节。零表示 NULL，一表示长度为零的字节串。

满足条件时必须设置对应标志，否则必须清零。仅在组内至少有两个文件时使用标志。位 0 和位 1 分别用于严格递增的移除和新增文件号，首项写绝对值，后续写正差值，累加时禁止溢出。乱序组逐项写绝对值。位 2 和位 3 分别将整组相同的四元组和分区移到新增组开头。单文件组不使用这些优化。

对象上限为 16 MiB。每次提交最多 65,536 个动作，文件引用合计最多 65,536 个，替换的两侧都计入。所有动作展开后的分区另有 16 MiB 预算。每个文件的每个分区字段按 24 字节加实际数据长度计算，共享分区也逐文件计入，复制前检查预算。输入文件是否存活及其序列范围需要结合原状态判断，[回放测试](../../../crates/brew-cellar/tests/table_state.rs) 在解码后验证这些转换。

### 3.2 清单检查点与恢复

1. **增量来源**。已提交 Action 直接描述文件增删和替换。独立模式按 §3.1 回放，检查点之间的小提交只更新日志。托管模式由 BrewCatalog 在 Ledger 内发布同一逻辑状态，元数据不另写对象日志。
2. **发布**。独立写者固定已提交版本，将新增叶写入 `manifests/<uuidv7>`，复用该版本仍引用的旧叶。再写 `checkpoints/<commit>`，包含清单根、其他表状态和提交尝试凭证。根保存内联条目、叶引用、失效位图、分区摘要、长度和摘要校验值。最后以受租约保护的 Head CAS 发布 `floor` 和根摘要，保留之后的日志。失败候选不可见。离散删除可以只更新根位图。每次落盘仍需写根，重聚簇也会产生新叶。
3. **恢复**。独立模式冷开前两轮读取恢复根和增量。按需读叶之前，必须先把日志中的增删与根的失效位图合并到同一版本的可见性判断中。裁剪只能跳过确定不匹配的叶，摘要缺失时保守读取。验证根与所读叶的身份、长度、校验值和位图边界。缺失、损坏或引用不一致即报错。GC 做可达性判定时要遍历所有相关叶。

### 3.3 后续阶段的完整 `TableState` 目标模型

| 状态集合 | 关键字段与 Action | 语义与约束 |
| --- | --- | --- |
| **表定义与状态** | `table_id`、Schema Blob Ref、PK 与 `on_conflict` 配置、相对表根 `tables/<slug>-<uuidv7>`、当前代际 ID、`seq` 高水位、`PartitionSpec`、`SortOrder`、`TtlSpec`、全局字典清单（`CreateTable`/`SetSchema`/`SetConfig`/`SetCurrentGeneration`/`DropTable`/`AdvanceSeq`） | 每项变更均带守卫；`AdvanceSeq` 只增不减；表级 `SetConfig` 直接复用 `brew-common::config` 的 `ConfigField`/`ConfigExtension`（仅接受 `table_overridable == true` 字段并持久化稀疏 `TableConfigOverrides`） |
| **存活数据文件（Live Files）** | 清单中的 `DataFile`：表内紧凑序号 `FileSeq`、代际、行数、字节数、`min_seq`/`max_seq`、`partition` 标签、`partition_spec_id`、`sort_order_id`、`schema_id`、摘要、可选写入 **ETag**（读时默认携带 `If-Match` 校验完整性）、写者直接录自 Vortex Footer 的统计（`DataFile.stats`）及 `sketch_pending` 标志（`AddFiles`/`AddFilesFrom`/`RemoveFiles`/`ReplaceFiles`） | 统计随条目共存亡，读者不回写，路径由文件号推导 |
| **文件组（File Groups）** | 受保护代际及其各自的 delete fence（`SetGroup`/`RemoveGroups`） | 供键更新/Upsert 隔离，由 Bake 归并 |
| **Deletion Vectors** | 路径（对象路径或 `inline:<uuid>`）、类型（Key 或 Position）、位置删除目标文件、`seq`、`reinsert_seq`、行数与字节数（`AddDeleteFiles`/`AddInlineDeleteFiles`/`RemoveDeleteFiles`） | `AddInlineDeleteFiles` 专用于 `<= 4 KiB` 内联向量；有效行要求 `row_seq > 0`，多 DV 先按 `seq_high_water` 裁剪取最大有效 `del_seq`，`DeleteKind::Key`/`Position` 统一隐藏 `row_seq <= del_seq`（对齐 `query-engine.md`）；按覆盖率安全清理 |
| **表级统计（Table Stats）** | 聚合列 Min/Max/Null 计数（`<= 8 KiB` 内联 `ObjRef.inline`，超限存 Blob）、NDV HLL Sketch Blob Ref、存活行数与 `exact` 精确标志（`SetTableStats`/`ClearTableStats`）+ `unsketched` 文件集合（`MarkUnsketched`） | Schema 破坏兼容时在同一记录中清空 |
| **全表主键 LSM-SST（`primary_key_lsm_v1`）** | 托管于 Head Log 与增量 Checkpoint 的 L0/L1+ `SortedRun` 清单及各不可变 SST 元信息（`file_id`、路径 `index/pk/<file_id>.sst`、`lsm_level`、`min_key`/`max_key`、`entry_count`、字节数、`max_seq`），经 `AddPkSst` / `ReplacePkSstRuns` / `RemovePkSst` 原子演进 | **保留自研 4 KiB 对齐主键 LSM-SST**（不替换为轻量主键集合或 `_lookup_index`）；离开存活集的旧 SST 自动进入 `retired` 由三段式 GC 满 `T` 回收 |
| **可选辅助索引段** | `index/sec/<index_id>/<file_id>.idx` 及其覆盖 `FileSeq` 集合（如 64-bit `3-gram` 签名段，声明为带回退路径的加速能力，经 `AddSecIndexSegment`/`RemoveSecIndexSegment` 托管） | 缺失或不支持时透明回退全文件扫描 |
| **小写入内联状态** | Mem-tier Seal shadow（未发布内联行）、小提交内联行/删除及重插追踪记录 | 随 Checkpoint 单记录下沉并清除（I16） |
| **已退役文件（Retired Files）** | 离开存活集但尚未物理删除的数据文件、DV、主键 LSM-SST、辅助索引段与 Blob 键及其字节数（`apply` 自动退役 + 孤儿扫描 `RetireFiles` + 删后 `ForgetRetired`） | 严禁任何记录让已退役键重新存活 |
| **被替代代际增量（Replaced Generation Deltas）** | 已替代代际相对后续当前代际的差异链（`SetGenerationDelta`/`ForgetGenerations`），用于保护 `T = 1 h` 内仍在运行的扫描且避免 Checkpoint 随历史代际膨胀 | 遗忘退役文件时级联遗忘引用该文件的过期代际增量 |
| **未决 `Prepare`（Unresolved Prepares）** | 跨表 2PC 事务 `txn_id`、保留 Footprint、最小 `seq`（限制维护 Cutoff Cap）与引用文件根 | Checkpoint 持久化，防止 GC 回收准备文件 |
| **源位点（Source Positions）** | 按 `(source, partition)` 记录已提交位点（`AdvanceSourcePosition`） | 与其覆盖的数据变更在同一原子记录中提交（I10） |

## 4. 热写/小写入、Mem-tier（Seal & Checkpoint）与 Deletion Vector

**架构变更声明**：本设计**彻底移除旧版独立的外部热写层（及其独立热日志与双日志 LSN 对齐协议）**。高频小事务、流式变更与热键 Upsert 统一由 Cellar 原生 **Mem-tier + 确认点 Group Commit + Head Log 内联小记录 + Checkpoint 下沉** 承载，从协议根部消除双日志脑裂。

### 4.1 Mem-tier、小写入内联与 Seal / Checkpoint 单记录原子协同（不变量 I16）

1. **缓冲与确认点 Group Commit**：小写入与热键变更先在写者内存 **Mem-tier** 中聚合并在本地立即可查（按表分配单调 `seq`）；到达确认点（SQL `COMMIT`、流式源位点、新鲜度或缓冲阈值）时经单次 Head CAS 批量持久化，文件数量与提交频率成正比而非与单行写入速率成正比。
2. **极小提交直接内联进 Head Log**：单行 `INSERT; COMMIT` 或数 KiB 微批写入直接将行载荷内联进 Head Log 记录（处于单记录预算 `R` 之内），**仅需 1 次 Head CAS（零独立文件 PUT）**；下一次 Checkpoint 统一将内联行刷写为标准 L0 `.vortex` 文件。
3. **Seal（Inline Shadow）**：将 Mem-tier 中的未刷盘行作为未发布内联记录（**Shadow**，仅崩溃恢复读取）连同其键墓碑 Deletion Vector 及源位点在**同一条原子记录**中提交。关键时序：**Shadow 行的 `seq` 必须在持有 Mem-tier 捕获锁期间预留**，确保捕获之后的任意更新/删除均获得更高 `seq`，防止重启恢复时旧 Shadow 盖过后续已确认删除。
4. **Checkpoint 下沉（不变量 I16）**：将 Mem-tier 捕获行写出为不可变 `.vortex` 数据文件（有主键表进入新受保护代际 File Group，无主键表进入当前代际）后，**注册该代际数据文件的提交记录必须与清除同一批行 Seal Shadow 的动作位于同一条原子 Head 记录中**（同时携带所覆盖源位点）。若拆分为两次提交，中间崩溃会导致已确认行在 Shadow 与代际中双份存在而引发主键重复。

### 4.2 Deletion Vector：合并文件、`<= 4 KiB` 内联与严格覆盖清理

1. **按 Checkpoint / Seal 合并键删除文件**：每次 Checkpoint 或 Seal 将 Mem-tier 多个段的键删除合并写出为单一 Arrow IPC 文件 **`data/<table_id>/deletions/delete_<uuidv7>.arrow`**，包含 `row_key`、`deleted_at` 与 **`delete_sequence`** 三列（保留每个键各自的精确 `seq`，纯删除与重插键至多分 2 个文件），将对象数从数十个降至 1–2 个。
2. **`<= 4 KiB` 小删除集内联进 Record（`AddInlineDeleteFiles`）**：
   - 当序列化后的删除集 **`<= 4 KiB`（`INLINE_DELETES_MAX_BYTES`）** 时，不写外部对象，直接以 **`AddInlineDeleteFiles`** 动作内联进 `DvEntry`（严禁混入 `AddDeleteFiles`，使不支持内联向量的旧版本按未知 Action Fail-Closed 拒绝）；
   - 键删除编码为**严格升序去重的 `(varint_len, key_bytes)`**，位置删除编码为 **varint 差值（varint-delta）**（携带逐键独立 `delete_sequence` 的合并集仍存为对象）；
   - 内联向量路径固定为 `inline:<uuid>`，不对应真实存储对象，永不进入 `live_keys` 或 `retired` 集合，移除其条目即完成回收。
3. **冷开并发读取与 64 向量全量回收触发**：
   - 表冷开加载外部 Deletion Vector 时并发拉取：**对象存储最多 64 并发、本地目录最多 8 并发**，随后按 Catalog 顺序解码；返回文件数少于列表数立即报明确错误（绝不静默丢删除）；
   - 当有主键表的键 Deletion Vector 数量达到 **`64`（`DELETION_VECTOR_RECLAIM_TRIGGER`）** 时，触发节流式全量 Rewrite，将删除物化进新 `.vortex` 并在同一提交中清理 Cutoff 以下的键删除向量。
4. **删除清理的严格覆盖规则（Coverage）**：
   `RemoveDeleteFiles` 按 `seq` Cutoff 清理旧删除向量仅在满足完整 **Coverage** 时合法（由维护任务保证）：
   - **覆盖内联行（`inline_rows_floor`）**：按键列表删除（如 `pk IN (...)`）直接隐藏内联行而不重写内联条目，因此所有清理任务（Bake、孤儿向量清理、冷层清理）的 Cutoff 必须**封顶于最低内联行 `seq - 1`（`inline_rows_floor`）**，防止清掉隐藏 Shadow/内联旧行的删除向量；
   - **覆盖历史已裁剪边界（Pruned Floor）**：后续 Bake/合并的 Cutoff 起点不得低于此前已从内存索引裁剪出的最新删除 `seq`，防止重开后旧删除向量反杀已重新 Upsert 的新键；
   - **覆盖冷层文件**：所有可能包含被隐藏旧行的冷层文件均已应用该 Cutoff 以下的删除；
   - **受未决 `Prepare` 封顶（Cutoff Cap）**：只要该表存在未决跨表 2PC `Prepare`，所有维护清理的 Cutoff 必须严格低于该 `Prepare` 中动作的最小 `seq`。
5. **多 DV 快照裁剪、快速路径与 `Snapshot` 保留期不变量（`brew-cellar` 归属）**：
   - **行序与多 DV 可见性**：有效数据行序号严格要求 `row_seq > 0`（`SequenceNumber::is_valid_row_seq()`），空表快照 `seq_high_water == 0` 下零值或负数哨兵恒不可见；多 Deletion Vector 叠加时，必须先按当前快照 `0 < del_seq <= seq_high_water` 裁剪出本快照内有效的最大 `del_seq`，严禁让快照外的更新墓碑（`del_seq > seq_high_water`）掩盖快照内更早的删除而导致已删行复活；`DeleteKind::Key` 与 `DeleteKind::Position` 在相等边界 `row_seq == del_seq` 处语义统一与 [query-engine.md](query-engine.md) 第 4.3 节一致：均隐藏所有 `row_seq <= effective_del_seq` 的失效行（后续 Upsert 重插获得严格更高的 `row_seq > effective_del_seq` 而保持可见）；
   - **`RangeVisibility` 文件/Part 快速路径与事务 Overlay**：扫描层先基于文件/Part `[min_seq, max_seq]` 元数据执行 `RangeVisibility`（`AllVisible` / `NoneVisible` / `Mixed`）快速分类跳过整文件或整 Part 逐行判定；混合区间先评估当前事务私有写缓冲（RYOW）与未决跨表 2PC `Prepare` 的叠加可见性钩子（`OverlayVisibility`），再在热路径以 64-bit 字位图过滤核与 DV 掩码合成存活 `Selection`；
   - **`Snapshot` 保留期及 `pin_once` + `CommitPinGuard` 契约**：`Snapshot` 隐藏内部字段并强制校验非空 `TableId`、`seq_high_water >= 0`、`T > max(S, G)` 以及 RAII `CommitPinGuard` 与 `(table_id, commit)` 严格匹配；基于可注入的休眠持续计时单调时钟（生产 `CLOCK_BOOTTIME`、测试虚拟时钟）使用 `checked_add` 预计算 `deadline = confirmed_at + (T - max(S, G))`（溢出即拒收、绝不 panic），并在 `now >= deadline` 时确定性过期返回 `ErrorKind::QueryExpired`；事务对每张表强制执行 **`pin_once`**（拒绝静默覆盖同一 `TableId` 的已有快照，保障自连接与事务内可重复读），持有 RAII **`CommitPinGuard`**（作用域结束自动释放本地 `commit` Pin），并缓存全部已固定表的 **`earliest_deadline`** 实现每 Morsel O(1) 过期核验（明确不承诺跨表原子快照隔离）。

## 5. 自研全表主键 LSM-SST（`primary_key_lsm_v1`）、Schema/Partition/Sort 演进与显式时间列 TTL

### 5.1 全表主键 LSM-SST（4 KiB 对齐自研格式，Head Log 托管）

有主键表声明 `primary_key_lsm_v1`。Cellar 通过 `AddPkSst`、`ReplacePkSstRuns`、`RemovePkSst` 管理 4 KiB 对齐的全表主键 LSM-SST，遵循与文件清单和行级 DV 相同的原子发布及 GC 规则。

1. **全表唯一主键语义与跨分区更新原子性**：
   - 分区列完全独立于主键；主键唯一性约束始终覆盖整张表，绝不因按时间分区而退化为“分区内唯一”；
   - 跨分区主键更正（如仅凭 `trace_id`/`order_id` 修改事件时间跨天）在**同一条原子 Head Log 记录**中同步完成：① 凭主键 LSM 定位旧位置 `(old_file_seq, old_row_idx)` 并施加删除向量屏蔽旧行；② 按新分区路由写出新 `.vortex` 获得新 `FileSeq` 与行号；③ 写出新 L0 SST（`Put -> (new_file_seq, new_row_idx, seq)`）并随 `AddFiles` + `AddPkSst` 原子发布。任意时刻同一主键全局恰好可见 1 行。
2. **4 KiB 对齐自研不可变 SSTable 格式（`data/<table_id>/index/pk/<file_id>.sst`）**：
   不引入 RocksDB 或任何外部 KV 引擎，严格 4 KiB 对齐以天然适配 `IoManager` 的 `O_DIRECT` 与 `BufferManager` S3-FIFO 块缓存：

```text
+------------------------------------------------------------------------------+
| 主键 LSM-SST 物理格式 (data/<table_id>/index/pk/<file_id>.sst，4 KiB 对齐)   |
+------------------------------------------------------------------------------+
| Data Block 0..M-1 (每块 4 KiB ~ 16 KiB，严格 4 KiB 边界对齐):                |
|   ├── Entries: [shared_len(var) | unshared_len(var) | key_delta | PkLocator] |
|   ├── Restart Array: 每 16 键 1 个完整键重启点偏移 (u32[]) + num_restarts    |
|   └── Padding to 4 KiB - 4B + block_crc32c (4B)                              |
+------------------------------------------------------------------------------+
| Filter Block (4 KiB 对齐): Split-Block Bloom / Ribbon Filter (10 bits/key)   |
|   └── 假阳性率 < 1%，点查缺失键与写入唯一性判重零 Data Block 磁盘读取        |
+------------------------------------------------------------------------------+
| Two-Level Sparse Index Block (4 KiB 对齐):                                   |
|   ├── Level-1 Leaf Index Blocks: [(separator_key, data_block_off, len)]      |
|   └── Level-0 Root Index Block:  [(top_key, leaf_idx_off, len)] + crc32c     |
+------------------------------------------------------------------------------+
| Footer (4 KiB 对齐尾块):                                                     |
|   magic "CPKS"(4B) | fmt_ver(2B) | lsm_level(u16) | entry_count(u64) |       |
|   min_key / max_key | filter_off/len | root_index_off/len | footer_crc32c    |
+------------------------------------------------------------------------------+
```

   - **保序复合主键编码**：多列复合主键编码为可直接 `memcmp` 比较的字节串，SST 内二分查找与多路归并零 SQL 类型反序列化；
   - **重启点前缀压缩（每 16 键 1 重启点）** 与 **Split-Block Bloom / Ribbon Filter（默认 `pk_sst_bloom_bits_per_key = 10`）**：缺失键点查与判重 99%+ 在缓存驻留的 Filter Block 拦截，零 Data Block I/O；
   - **紧凑定位值 `PkLocatorValue`**：`{ op: Put(1) | Delete(2), file_seq: FileSeq(u64), row_idx: u32, seq: SequenceNumber(i64) }`，以表内 `seq` 驱动精确快照可见性判定。路径直接由文件号推导。
3. **L0 / L1+ 分层、独立 Index Compaction 与 `batch_lookup` / `batch_fetch`**：
   - **L0 / L1+ 结构**：L0 允许多个键范围重叠的 `SortedRun`（每次含主键变更的提交或 Mem-tier Checkpoint 追加 1 个 L0 SST，经 `AddPkSst` 与数据文件同记录发布）；当 L0 Run 数达到 `pk_l0_compaction_trigger`（默认 `4`）或 L1+ 层超容时触发独立 **Index Compaction**，将目标 SST 多路保序归并为 L1+ 严格互不重叠的新 SST，经 `ReplacePkSstRuns` 原子替换引用（**全程零重写 `.vortex` 数据文件**）。
   - **墓碑安全消除**：`PkEntryOp::Delete` 墓碑仅在同时满足 ① `tombstone.seq <= safe_prune_seq`（严格遵守 `inline_rows_floor`、已裁剪 floor 与未决 `Prepare` Cutoff Cap）且 ② 归并输出落入最底层（或证明更深层无 `[min_key, max_key]` 重叠 SST）时才可物理消除。
   - **批量定位（`batch_lookup`）与聚合取列（`batch_fetch`）**：接收乱序/含重复/含缺失键的批量主键，去重排序后先查事务私有写缓冲与 Mem-tier，再按 `TableState` 中 L0 → L1+ 顺序探测（每层 L1+ 凭 `min_key`/`max_key` 二分至多查 1 个 SST，取 `seq <= snapshot_seq` 的最新项；`Delete` 立即终止）；将命中坐标按 `(FileSeq 升序, RowIdx 升序)` 聚合交由 `VortexReader` 顺序取列，最后按输入映射还原顺序与重复项。物理坐标 `(FileSeq, RowIdx)` 严禁泄露给上层 SQL 算子。
   - **可选辅助跳过段**：如面向长文本 `LIKE` 的 64-bit `3-gram` 签名段，存放于 `data/<table_id>/index/sec/<index_id>/<file_id>.idx` 并作为带回退路径的可选加速能力托管于 `TableState`，缺失时透明回退全文件扫描。

#### 主键点查与扫描的一致性

- 完整主键点查固定同一个 Snapshot，先合并事务写集、Mem-tier 与相应删除标记，再使用该版本的权威 PK 索引。最新可见 `Delete` 返回不存在。`Put` 直接推导文件路径并按行号读取，跳过文件清单和行级 DV。普通扫描仍执行清单裁剪与 DV 过滤。只有索引完整且覆盖该版本才允许走此路径。
- 插入与更新写 `Put`，旧位置对扫描失效。按条件删除、TTL、整文件或整分区移除也必须枚举受影响的存活主键，复核并发变更，原子提交墓碑与扫描侧变更。无法维护时拒绝发布。数据合并仅迁移仍指向原位置的键，保留逻辑版本，在新快照内优先使用迁移后的定位。旧快照保留旧 SST 和数据文件。
- Vortex Footer 的通用元数据携带 `cellar.schema_id`、`cellar.file_seq`，物理 Schema 携带稳定字段编号。Cellar 按 Snapshot 中的历史 Schema 及目标 Schema 以 `ColumnId` 映射、补列和扩宽，遵循 §5.2。读取时校验文件身份、Footer 校验值、Schema 和行号边界。缺失、损坏或不匹配必须报错，禁止将错误当作主键缺失。

### 5.2 Metadata-only Schema、Partition 与 Sort Order 演进

1. **Metadata-only Schema Evolution**：基于表内稳定 `ColumnId(u32)`；`ADD COLUMN` 冻结不可变 `initial_default`（仅补齐旧文件缺列，绝不覆盖旧文件显式 `NULL`）与可变 `write_default`（仅作用于新写）；改名与调序保留 `ColumnId`；删列后同名重建必分配新 `ColumnId`；仅接受数学证明无损且保序的类型扩宽，破坏兼容的变更拒绝 Metadata-only 演进。
2. **单表分区演进（One Table, Tagged Files）**：声明 `partition_by` 的表在 Cellar 中仍是**单张表、单条 Head Log**（无分区子表概念）。写入按当前 `PartitionSpec` 拆文件并将分区键记在 `DataFile.partition`（内联小写入可在下沉文件时再拆分）。**跨分区写入天然是单条原子 Head 记录（零跨表 2PC 开销）**，流式源位点与其覆盖的多分区行同记录提交；分区演进仅更新 `PartitionSpec`，查询逐文件按其写出时的规则安全裁剪。
3. **Sort Order 演进**：约束单个新 `.vortex` 文件内部行序；只有当 `TableStorage::prune` 严格证明全部候选存活文件均满足兼容排序且排序键 `[min, max]` 区间两两互斥时，执行器才可省略全局排序或改走有序归并。

### 5.3 显式时间列 TTL（`TtlSpec`，保留 BrewDB 正交特性）

- **零隐式时间列**：表在 `TtlSpec` 中显式声明非空时间列 `timestamp_column_id` 与保留时长 `retention_ms`，判定条件为 `row[ts_col] + retention_ms <= cutoff_ts`。修改该时间列即改变到期时刻；更新其他列或 Compaction 永不续期。迟到数据按正常规则入库并占用主键，直至 TTL 清理发布。
- **三级加速与分批原子清理**：① 分区裁剪（整分区到期批量 `RemoveFiles`）；② 文件级统计裁剪（`file_max_ts + retention_ms <= cutoff_ts` 整文件 `RemoveFiles`）；③ 行级 DV 屏蔽（跨越截止边界的文件生成删除向量）。按 `ttl_batch_max_files`（默认 `64`）分批提交，发布前复核并发前台更新：凡被前台更新救回保留期内的行或新插入有效行严禁误删。

## 6. 统计信息与三段式无读侧写入 GC

### 6.1 分层统计与 NDV HLL Sketch 收敛

1. **Per-File 统计（零读侧写入）**：写 `.vortex` 时由 Footer 同步录入 `DataFile.stats`（行数、字节数、列 Min/Max、Null 计数、NaN、Sum、未压缩大小），随 `DataFile` 进出 Checkpoint；缺失统计的历史/外部文件直接读 Footer，读者永不回写。
2. **Per-Table 统计（`<= 8 KiB` 内联 + NDV HLL Sketch Blob）**：
   - 列 Min/Max、Null 计数、存活行数与 `exact` 精确标志随几乎每次提交变化，因此在 **`<= 8 KiB`（`INLINE_TABLE_STATS_MAX_BYTES`）** 时直接内联进记录（`ObjRef.inline`，不留 Blob 垃圾），宽表超限时存 Blob；
   - 每列 4 KiB 的 NDV HyperLogLog Sketch 存为不可变 Blob，按节流策略发布：当任一列估算值变化 **`>= 10%`** 或最老未发布写满 **`10 min`** 时发布新 Sketch Blob（未达阈值则复用已发布 Blob 引用）；
   - **`sketch_pending` 收敛机制**：新写文件标记 `DataFile.sketch_pending = true`，待发布包含其行的 `SetTableStats` 时清除；写者后台维护周期（默认 30 s）或下次重启重开自动补绘所有未 Sketch 文件的 HLL（并先将可疑 `exact` 标为非精确），直至稳态；
   - **全量 Compaction 单记录替换**：全量重写在提交新代际的**同一条记录**中原子替换表统计与 NDV Sketch，防止崩溃后遗留旧代际的陈旧统计；子集 Compaction 不重写表统计。

### 6.2 三段式 GC（Readers Write Nothing）

GC 在写者或独立 GC 单元中运行，**读者全程零写入（无读者租约、无读侧写权限需求）**，严格划分为三段独立流水线：

#### 第一段：低于 `floor` 的日志对象（Log Below Floor）

由 `brew-cellar` / `catalog::object_native::Collector` 伴随每次 Checkpoint 后台执行，**无需持久化待删清单**：
1. **两阶段存储时钟戳**：首次观测到新 `floor` 记下其 `commit`，并采用**更高 `commit` 的后续 Head 的 `LastModified`** 作为该 `floor` 的基准时间戳（确保该时刻一定晚于 `floor` 发布）；当更晚 Head 的 `LastModified` 超过基准时间 **`10 min`（Log Retention）** 后执行清理（重启后对当前 `floor` 重新打戳，仅延迟绝不提前）。
2. **保护共享叶**。回收前核对 `checkpoints/<floor>` 的 BLAKE3 与 `head.floor_checkpoint`。到达安全时限后才可删除已覆盖的批次与溢出记录。遍历当前根、保留版本、受保护代际及未决 Prepare。仅退休不可达的旧根与叶，复核并发发布，任一引用不明则停止清理。托管模式由 Ledger 依据相同的版本保留边界回收元数据。

#### 第二段：退役数据文件、Deletion Vector、Blob 与被替代代际增量

1. **按文件精确退役**：`apply` 自动将离开存活集的数据文件、DV、主键 LSM-SST（`index/pk/*.sst`）、辅助索引段与 Blob 记入 `state.retired`（携带字节大小）并随 Checkpoint 持久化；共享文件在被后续代际沿用时永不退役。
2. **定时按名批量删除（严禁前缀删除）**：扫描器首次观测到退役条目后在内存计时 **`T + T/12`**（`1 h + 5 min`，覆盖跨机时钟率差，保证副本在确认 GET 发出后 `T` 内不遇已删文件；副本查询满 `T` 主动停止并报 `QueryExpired`）。到期后确认无活引用、无未决 `Prepare`、无恢复点锁定，经批量删除（每批最多 **250 键**）按精确对象名删除，随后提交 `ForgetRetired` 记录（同步级联 `ForgetGenerations` 清理过期被替代代际增量）。
3. **按 `commit` Pin 提前释放本地缓存**：物理删除等待 `T`，但本地 `BufferManager` 缓存不必等到 `T`。每张表记录 `retired` 最后变更的 `commit = c`，每次扫描视图 Pin 其读取状态时的 `commit`；只要不再存在 `< c` 或未标戳的活跃扫描 Pin，即可立刻从本地缓存释放退役文件的块（绝不延迟物理删除 `T`）。
4. **删表清理**：删表在目录写入 `dropped` 标记并从 `catalog/` 注销名称（条件守卫注册表仍指向该目录），满 `T + T/12` 后分批删除整表目录；若发起实例中途退出，后续开库实例对比 `dropped` 与注册表 Head 的 `LastModified` 满 `1 h` 后代为清理。

#### 第三段：孤儿上传清理与未完成分片中止（Orphan Sweep）

1. **仅退休不直删（经 Head Log 授权）**：孤儿扫描定期（开表一次，此后每表至多每 **15 min** 一次）`LIST` 表数据与清单叶前缀——这是正常运行时唯一需要 `LIST` 的路径。对象同时满足：① 不在已提交存活集与 `retired` 中；② 不在本进程 `UncommittedFiles` 登记表中；③ 存储时钟年龄 **`head.LastModified - obj.LastModified > 1 h`**，即判定为孤儿。**孤儿扫描绝不直接删除对象**，而是提交一条受当前租约代际保护的 **`RetireFiles`** 记录（若本写者已被 Fence 则 CAS 拒绝、零误删），由第二段退役流水线满 `T` 后统一按名删除。
2. **中止未完成分片上传**：列举对象后继续分批枚举未完成上传（S3 `ListMultipartUploads`；本地目录枚举 `<key>#<n>` 临时文件，`n >= 1`，严禁触碰 `#0` 锁文件），对不在本进程活跃句柄表且存储时钟年龄超过 `1 h` 的上传执行 Abort（先验证写者 Gate 开启且重读 Head 仍为当前租约代际）；进程优雅停机最多等待 10 s 让自身取消的分片完成自中止。

## 7. Compaction（原地 `ReplaceFiles`、水平/垂直策略与手动 `REWRITE`）

Cellar 的 Compaction 统一基于 `brew-pipeline`（Layer 0）的 Morsel 并行骨架执行，按 `Background` 优先级（默认 25% 核配额、遇前台在 Chunk 边界快速让出）运行，并保留 BrewDB 水平/垂直策略与手动 `REWRITE` 复用设计：

### 7.1 原地小文件合并（In-Place `ReplaceFiles`）

日常小文件合并直接在当前代际上提交文件级 **`ReplaceFiles { table_id, generation_id, inputs, outputs, applied_deletes }`**（不切换代际 ID，不重写无关文件，不扰动未变更文件的 Checkpoint 页）：

- **四项提交守卫**：① `generation_id` 仍为当前代际；② 每个 `input` 均存活于当前代际且不属于任何受保护代际（File Group）；③ 针对 `inputs` 的位置删除集合精确等于 `applied_deletes`；④ `outputs` 均为新文件且不含已退役键。
- **竞态非损坏（`ApplyError::Lost`）**：若编码期间并发落地的删除或覆盖导致上述竞态守卫失败，`apply` 返回 `ApplyError::Lost` 而非损坏错误——写者安静丢弃未被引用的 `outputs`、保持日志健康运行并由后续轮次重挑；无主键表追加与原地 Compaction 天然可交换。
- **有主键表原地 Compaction 特性**：不持表写锁与列表 Fence 跨越存储 I/O（仅内存发布瞬间持 Fence），不退役键墓碑（留待 Bake 或全量重写），输出文件继承输入 `seq` 范围；若期间有写并行，可缓冲记录最多 1 s 搭车（Commit Joining）随下一笔写提交省去 1 次 Head CAS；输出同步写出对应的主键位置迁移 L0 SST（仅迁移仍匹配原 `(old_file_seq, old_row_idx)` 的未变更行，并发更新行对输出补 DV）并与 `ReplaceFiles` 在**同一条原子记录**中经 `AddPkSst` 注册。
- **独立 Index Compaction（不重写 `.vortex`）**：后台任务独立归并主键 LSM L0 → L1+ SST（见第 5.1 节），经 `ReplacePkSstRuns` 原子替换 `TableState` 中的 SST 引用，全程 `.vortex` 写字节为 `0`；被替换的旧 SST 自动进入 `state.retired` 由三段式 GC 满 `T` 回收。

### 7.2 水平/垂直 Compaction 策略与手动 `REWRITE` 复用

| 策略类别 | 典型触发条件 | 执行与提交方式 |
| --- | --- | --- |
| **水平 Compaction（Horizontal）** | 同分区/键范围内累积过多 L0 小文件（或文件尺寸碎片化） | 选取同分区相邻小文件走 `brew-pipeline` 归并写出目标大小 `.vortex`，提交原地 **`ReplaceFiles`**（不切换代际，无关 Checkpoint 页零重写） |
| **垂直 / 全量 Compaction（Vertical / Full Rewrite）** | ① 键 Deletion Vector 达 **`64`** 个（`DELETION_VECTOR_RECLAIM_TRIGGER`）或内存占比超查询池 `1/4`；② 有主键表含位置删除或需整表按新 `SortOrder` 全局聚类排序；③ 高死行率消化与 Bake 合并受保护代际 | 经 `brew-pipeline` 全量/整组重写数据文件、物化消除过期删除向量与墓碑、生成新代际并在**同一条原子记录**中替换表级统计与 NDV HLL Sketch |
| **手动 `REWRITE`** | 管理员显式触发按演进后的 Schema、Partition Spec、Sort Order 或全局字典迁移存量历史文件 | **100% 复用上述水平/垂直 Data Compaction 流水线**与并发避让机制，不另设旁路重写路径 |

并发维护节点（旁路维护）通过单元租约与表状态内 generation 竞争 Head CAS，失竞四分类（`compatible` / `rebasable` / `retryable` / `incompatible`）及位置删除行号重映射详见 [ledger-txn.md](ledger-txn.md) 第 8 节。

## 8. 核心参数表与模块级验收/故障注入清单

### 8.1 协议常量与可配置参数表

协议底层常量（`H = 128 KiB`、`B = 64 KiB`、`K = 64`、`R = 32 KiB` / `16 KiB` 溢出、`newest_payload <= 4 MiB`、批索引上限 `1,024`、Checkpoint 间隔 `8` 批 / 反压 `32` 批、Log 保留 `10 min`、`T = 1 h`、`S = 1 s`、`G = 10 s`、Evidence Horizon `1 h`、Lease `30 s`、`INLINE_DELETES_MAX_BYTES = 4 KiB`、`INLINE_TABLE_STATS_MAX_BYTES = 8 KiB`、`DELETION_VECTOR_RECLAIM_TRIGGER = 64`）为固定协议不变量，详见 [ledger-txn.md](ledger-txn.md) 第 4.2 节。下表汇总 `brew-vortex` 与 Cellar 维护层核心可调参数（其中标为表级的字段在 `brew-common::config` 中声明 `table_overridable = true`，供表级 `SetConfig` Action 以稀疏 `TableConfigOverrides` 直接复用并拒绝非表级字段）：

| 序号 | 参数名 | 默认值 | 生效级别 | 作用与调优边界 |
| --- | --- | --- | --- | --- |
| 1 | `vortex_row_group_rows` | `122880` 行（`15 × 8192`） | 表级/运行可调 | `.vortex` 单 Row Group 默认行数，对齐 `VECTOR_SIZE = 8192` |
| 2 | `vortex_part_rows` | `8192` 行 | 启动冻结/表级 | `.vortex` 跨列对齐 Part 行数（FastLanes 1024 整数倍） |
| 3 | `vortex_codec_chooser` | `sampled`（可选 `exhaustive`） | 运行可调 | 默认 `8,192` 行连续窗口采样定型重放；`exhaustive` 仅用于离线基准 |
| 4 | `vortex_max_int_cascade_depth` | `3` | 表级/运行可调 | 整数家族级联最大深度 |
| 5 | `vortex_max_str_cascade_depth` | `2` | 表级/运行可调 | 字符串家族级联最大深度 |
| 6 | `vortex_interop_strict_standard` | `false` | 表级/运行可调 | `true` 时禁用 `brew.*` 扩展编码，写出 100% 官方标准 `.vortex` |
| 7 | `vortex_kmv_sketch_k` | `4096` | 运行可调 | 写入期 KMV Bottom-k 采样容量，用于 `SHARED_DICT` Jaccard 预筛 |
| 8 | `mem_tier_flush_bytes` | `67108864`（`64 MiB`） | 运行可调 | Mem-tier 写缓冲触发后台 Checkpoint 下沉为 `.vortex` 的字节阈值 |
| 9 | `mem_tier_commit_interval_ms` | `2000` ms | 运行可调 | 持续流式写入的确认点提交节奏上限 |
| 10 | `compaction_interval_ms` | `30000` ms（`30 s`） | 运行可调 | 后台维护唤醒周期（触发水平/垂直 Data Compaction、Index Compaction 与 `sketch_pending` NDV 收敛） |
| 11 | `pk_sst_block_bytes` | `4096`（`4 KiB`，推荐 `4–16 KiB`） | 运行可调 | 主键 LSM-SST 单个 Data Block 目标大小（严格 4 KiB 对齐适配 `O_DIRECT` 与 S3-FIFO） |
| 12 | `pk_sst_bloom_bits_per_key` | `10` bits/key | 运行可调 | 主键 SST Split-Block Bloom / Ribbon Filter 密度（默认假阳性率 `< 1%`），控制缺失键零页读 |
| 13 | `pk_l0_compaction_trigger` | `4` 个 Sorted Run | 运行可调 | 主键 LSM L0 层触发后台独立 Index Compaction 归并至 L1+ 的重叠 Run 数阈值 |
| 14 | `ttl_batch_max_files` | `64` 个文件 | 运行可调 | 显式时间列 TTL 单批维护事务处理的最大文件数 |
| 15 | `orphan_sweep_interval_ms` | `900000` ms（`15 min`） | 运行可调 | 单表孤儿文件扫描与未完成分片中止的最小间隔 |

### 8.2 模块级验收与故障注入清单

| 编号 | 验收项 | 测试构造与故障注入方法 | 通过判定标准 |
| --- | --- | --- | --- |
| 1 | **官方 Vortex 双向交叉读写 + 13 种 `main`-parity 编码与 `Chooser`/`tally` 门禁** | 开启 `vortex_interop_strict_standard = true` 与官方 Vortex 参考实现交叉读写；开启扩展编码在 ClickBench 样本上验证全部 7 整型 + 6 字符串编码、`ALP`、`SHARED_TABLE`/`SHARED_DICT`、采样 vs. 穷举对比及 `tally` | 标准交叉读写 100% 一致；13 种编码压缩率与扫描吞吐零回归；`Sampled` 压缩比落后 `< 2%`；无编码耗时 `> 5%` 且采纳率 `< 1%`；Head `features` 正确声明 `vortex_brew_ext_v1` |
| 2 | **`brew-vector` 压缩态直映与两层延迟取列** | 对含 `Rle`/`BitPacked`/`Dictionary`/`Fsst`/`StringView` 与过深级联列的 `.vortex` 叠加静态谓词、Runtime Filter 与 Deletion Vector，对比压缩穿透与全解 `Flat` | 逐行与 NULL 100% 等价；零命中 Part 投影列读字节为 `0`；托管块正确经 `BufferManager` 零拷贝 `Pinned` 且零泄漏 |
| 3 | **号段和清单检查点** | 并发取号、冲突、未知结果、重启与接管、溢出，离散删除与重聚簇，损坏叶引用与共享叶 GC，主键点查对照扫描 | 无复用或覆盖，旧版本稳定，损坏报错。用 I/O 计数验证完整主键点查不读清单和 DV，覆盖 TTL、并发迁移和跨 Schema 读取 |
| 4 | **Mem-tier Seal 与 Checkpoint 原子协同（不变量 I16）** | 持续写入中在 Seal 提交后、Checkpoint 下沉前后注入进程强杀，验证负例“拆分为两次提交”与正例“单记录注册代际 + 清除 Shadow”；另测捕获锁外预留 `seq` 负例 | 正例重启后每键精确 1 份（零重复、零丢失）；负例拆分提交确定性复现重复键，负例捕获后预留 `seq` 确定性复现删除被旧 Shadow 覆盖 |
| 5 | **Deletion Vector 合并、内联（`<= 4 KiB`）、并发加载与 Coverage 保护** | 验证小删集走 `AddInlineDeleteFiles`（旧版本拒绝未知 Action）、多段键删合并为含 `delete_sequence` 的 `delete_<uuidv7>.arrow`、冷开并发读（64/8）、64 个 Key DV 触发全量 Rewrite；构造含内联行、已裁剪 floor 与未决 `Prepare` 的清理场景 | 满足全部 `inline_rows_floor` / Pruned Floor / `Prepare` Cutoff Cap 规则；删除返回文件数不足必报硬错误；负例忽略 `inline_rows_floor` 必复现内联行复活 |
| 6 | **全表主键 LSM-SST（4 KiB 对齐 + Bloom 零页读 + 跨分区更新 + 独立 Index Compaction）、Schema/Partition/Sort 演进与显式 TTL** | 写入百万级跨时间分区主键记录触发多轮 L0→L1+ Index Compaction：① 发起 10,000 次缺失键点查统计 Data Block I/O；② 跨天重复插入与仅凭主键跨天迁移；③ 验证 `batch_lookup`/`batch_fetch` 与全扫一致且旧 SST 经三段式 GC 满 `T` 回收；④ 测试 `initial_default`/`write_default`/删列重建/多代分区单表写入及分批 TTL 并发救回行与迟到行 | 所有 SST 严格 4 KiB 对齐；缺失键 Data Block I/O 接近 0（误判率 `< 1%`）；跨分区重复插入报 `ConstraintViolation`；跨分区迁移单记录原子提交且新旧视图精确各见 1 行；Index Compaction 的 `.vortex` 写字节为 `0`；TTL 绝不误删救回行与未选迟到行 |
| 7 | **原地 `ReplaceFiles`、水平/垂直 Compaction 与手动 `REWRITE`** | 并发运行原地 `ReplaceFiles` 与追加/位置删/键删/覆盖；验证手动 `REWRITE` 复用流水线迁移旧 Schema/分区/排序；触发全量 Compaction 单记录替换表统计与 NDV HLL Sketch | 竞态仅返 `ApplyError::Lost` 不停日志；有主键表不持写锁跨 I/O 且不丢墓碑；统计与 `sketch_pending` 在重启与后台唤醒后精确收敛 |
| 8 | **三段式无读侧写入 GC 与 `commit` Pin 本地缓存提前释放** | ① 日志低于 `floor` 满 `10 min` 清理并注入被 Fence 写者重造 Checkpoint（`floor_checkpoint` 拦截）；② 退役文件满 `T + T/12` 按名批量删 + `commit` Pin 驱动本地缓存提前释放；③ 孤儿文件经 `RetireFiles` 回收（含被 Fence 写者防误删）与未完成分片中止；④ 删表 `dropped` 标记跨重启清理 | 读者全程零写入；保留期 `T - max(S, G)` 内查询零缺文件；过期查询返 `QueryExpired`；孤儿与未完成分片零泄漏、零误删活跃上传 |
| 9 | **全局字典与混合覆盖** | 混读跨文件 `global_dictionary_v1`、局部字典、Mem-tier 未下沉行与 DV 删除；交错两轮字典扩展并保留旧快照 `T` 内可读；注入字典 Blob 缺失 | 过滤、分组、`DISTINCT` 与连接与全解一致；并发扩展不复用冲突码；旧字典 Blob 在 `T` 内可读；缺块确定报错 |
