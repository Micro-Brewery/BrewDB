# BrewDB MetaStore、事务协议、OCC、Vat 热写协同与 Catalog 详细设计

中文 · [English](../../en/design/metastore-txn.md)

> **范围更新（2026-12-28）**　暂停引入 `brew-vat`。首版原生表通过 Cellar 读写，事务由 MetaStore 原子发布。下文涉及 Vat 的依赖、协议和验收场景仅保留供评估，首版实现与验收以本说明为准。

本文是 BrewDB 单机重写项目的第四份子系统详细设计文档，将[产品定位与设计目标（L0）](../arch/goal.md)、[总体架构（L1）](../arch/architecture.md)第 1、3、5、6 节、[Cargo Workspace、Crate 拓扑与基础契约](workspace.md)以及 [runtime.md](runtime.md) 与 [vector-engine.md](vector-engine.md) 中的资源与数据面契约，落实为 `brew-metastore`、`brew-metastore-local`、`brew-txn`、`brew-cellar`（原生事务核心）、`brew-vat`（热写层提交协同）与 `brew-catalog` 的工程级详细设计，覆盖控制面/纯 Open Format/实时热写层三层解耦、`MetaStore` 窄契约与 Keyspace 规范、自研本地 Commit WAL/BTree/Checkpoint/Group Commit 实现、跨库事务协议与双层状态机、Cellar 原生多表 OCC 定序、Vat 崩溃恢复无脑裂协同、Catalog 命名空间与 DDL 原子发布、可配置参数表及模块级故障注入验收清单。

## 1. 模块边界与三层解耦总览

### 1.1 四组核心模块职责与禁止越界边界

BrewDB 原生库严格遵循**控制面（`MetaStore`）/ 纯开放表格式（`Cellar`）/ 实时热写层（`Vat`）三层解耦架构**，并与通用事务协议（`brew-txn`）及 SQL 目录（`brew-catalog`）清晰划分边界：

| Crate | 层级 | 直接内部依赖 | 核心职责边界 | 严禁越界行为 |
| --- | --- | --- | --- | --- |
| `brew-metastore` | Layer 1 | `brew-common` | 纯控制面抽象框架：定义 `MetaStore` 窄存储契约 Trait、`MetaStoreBackend` 工厂、权威域/派生缓存域 Keyspace 编解码、Fail-Closed 校验抽象与通用后端合规测试套件 | **零用户行数据、零行级冲突逻辑、零具体存储引擎依赖、零 `brew-runtime` 依赖** |
| `brew-metastore-local` | Layer 1 | `brew-common`, `brew-runtime`, `brew-metastore` | 首版单机内嵌原生 `MetaStore` 实现：自研纯 Rust 顺序 Commit WAL + 内存并发有序 BTree + CRC32C 原子切换 Checkpoint + 原生 Group Commit + 数据目录进程级独占锁 + 保留冷表基线的水位清理 | **仅允许由 Layer 4 `brew-engine`（及集成测试）装配注入**；不承载用户行数据、不理解 SQL 或行级 OCC 语义 |
| `brew-txn` | Layer 1 | `brew-common`, `brew-runtime` | 通用库级事务协议 Trait（`DatabaseTransactionManager`、`DatabaseTransaction`、`CommitParticipant`）、跨库 `TransactionCoordinator`（按需登记参与库，强制多库只读 / 单持久写库强约束）与会话 `TransactionContext` 状态机 | 不依赖具体存储格式（`brew-cellar`/`brew-vat`）、不依赖具体 `MetaStore` 后端、不含 SQL 解析或 Catalog 逻辑 |
| `brew-cellar`（原生多表事务核心） | Layer 2 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-txn`, `brew-vortex` | 100% 纯粹 Cellar Open Format + 原生单库多表 ACID `TransactionManager`（SI/OCC 快照、逻辑行级与唯一键 Fail-Fast 与提交前最终校验、以 `MetaStore` 为唯一权威提交记录的多表原子提交、安全水位推进、Fail-Closed 恢复、暴露 `CommitParticipant` 挂钩） | **零 MemTable、零私有数据 WAL、零 SQL/Catalog 依赖、零 `brew-vat` 依赖、零 `brew-metastore-local` 依赖** |
| `brew-vat`（热写层协同） | Layer 2 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-metastore`, `brew-txn`, `brew-cellar` | 按库隔离的实时热写层（发酵槽）：管理顺序 Hot Log + 内存可见 MemTable 原地吸收高频小事务与热键 Upsert，通过 `CommitParticipant` 将每笔事务精确的 `(txn_id, vat_lsn_refs)` 引用并入同一库级 `MetaStore` 原子提交，对外提供 `MemTable ∪ Cellar TableSnapshot` 联合视图，后台批量 Flush 为大 `.vortex` 下沉至 `brew-cellar` 后按安全水位截断旧 Hot Log | 不独立裁决提交（严格服从 `MetaStore` 权威提交集合与水位）；严禁依赖 `brew-metastore-local` 或 SQL/Catalog 层 |
| `brew-catalog`（SQL 目录协同） | Layer 2 | `brew-common`, `brew-metastore`, `brew-txn`, `brew-cellar` | SQL 命名空间（`CatalogSet`）、三级命名空间与会话搜索路径解析、稳定 `UUIDv7` 标识与对象依赖、预备语句绑定与路径遮蔽失效校验；通过 `CommitParticipant` 将 SQL DDL 目录变更并入 `brew-cellar` 的同一 `MetaStore` 原子提交 | 严禁绕过 `brew-cellar` 独立提交或依赖 `brew-metastore-local`；不持有物理数据文件所有权 |

上述拆分构成对称的提交协同模型：**`brew-cellar` 脱离 SQL 即可独立完成单库多表 OCC 事务**，而上层的 **`brew-vat`**（提交每笔事务精确的 Hot Log 帧引用 `(txn_id, vat_lsn_refs)`）与 **`brew-catalog`**（提交 SQL DDL 与目录元数据变更）完全对称地实现 `brew-txn::CommitParticipant`，在同一个 `MetaStore::atomic_commit_batch` 中同生共死。

### 1.2 三层解耦与交互架构图

下图展示会话事务协调、SQL Catalog、实时热写层 `brew-vat`、纯 Open Format 存储 `brew-cellar` 与控制面 `brew-metastore` / `brew-metastore-local` 之间的控制流（细线）与数据/持久化流（粗线）：

```text
+------------------------------------------------------------------------------+
| brew-engine (Layer 4 · 唯一装配 brew-metastore-local 并注入抽象 Arc<dyn MetaStore>)
|   Session ──> TransactionContext (Idle / InTransaction / Failed)             |
|                 |                                                            |
|                 v                                                            |
|               TransactionCoordinator (brew-txn · 按需登记参与库 · 单持久写库)|
+--------+-----------------------------------+---------------------------------+
         | 固定各库 ReadView & 协调提交/回滚 | 查询/DDL 绑定与联合读写
         v                                   v
+-----------------------------------+   +--------------------------------------+
| brew-catalog (Layer 2)            |   | brew-vat (Layer 2 · 实时热写层)      |
| - CatalogSet / 搜索路径 / 依赖表  |   | - 小事务 (<4 MiB) & 热键 Upsert      |
| - Prepared 路径遮蔽与版本失效校验 |   | - 按库顺序 Hot Log + 可见 MemTable   |
| - impl CommitParticipant (DDL)    |   | - 联合视图: MemTable ∪ CellarSnapshot|
+-----------------+-----------------+   | - CommitParticipant (vat_lsn_refs)   |
                  | 注册参与者           | - 后台 Flush (64 MiB / 2s) ===> Cellar
                  v                     +------------------+-------------------+
+----------------------------------------------------------+-------------------+
| brew-cellar (Layer 2 · 纯 Open Format + 原生多表 OCC，零 MemTable/数据WAL)  |
| - CellarDbTxnManager: active_snapshots / active_intents / committed_history  |
| - 冲突键: PK/UK 或 Compaction 免疫逻辑 RowId=(OriginFileSeq, OriginRowIdx)   |
| - 极短无 I/O 定序临界区 → 立即出锁 → 提交批交 MetaStore 组提交               |
| - 大批量 (>=4 MiB) 直写 .vortex / DV / PK SST / AMT Manifest                 |
+--------------------------------------+---------------------------------------+
                                       | 仅依赖抽象 Trait: Arc<dyn MetaStore>
                                       v
+------------------------------------------------------------------------------+
| brew-metastore (Layer 1 · 纯抽象框架，仅依赖 brew-common，零用户行数据)      |
|   MetaStore Trait | Keyspace 编码 (0x01 权威域 / 0x02 缓存域) | 合规测试套件 |
+--------------------------------------+---------------------------------------+
                                       ^ 运行期多态实现（未来可平级替换 Raft/FDB/PG）
+--------------------------------------+---------------------------------------+
| brew-metastore-local (Layer 1 · 首版单机内嵌实现，经 brew-runtime IoManager) |
|   LOCK(flock) | 内存有序 BTree | 顺序 Commit WAL(CRC32C) | Group Commit      |
|   CURRENT + checkpoint.<seq>.meta 原子切换 | 水位裁剪与冷表基线保留          |
+------------------------------------------------------------------------------+
```

## 2. `brew-metastore` 抽象框架与 Keyspace 规范

### 2.1 核心 Trait 契约与通用后端合规测试套件

`brew-metastore` 仅依赖 `brew-common`，定义最小化且足够表达控制面强一致语义的窄存储契约 `MetaStore` 及后端工厂 `MetaStoreBackend`：

```rust
use std::ops::RangeBounds;
use std::path::Path;
use std::sync::Arc;
use brew_common::{BrewError, DatabaseId};

/// 条件写守卫：在原子批提交前由后端在同一临界区内逐项校验，任一不满足则整批原子拒绝且零落盘。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VersionGuard {
    /// 键当前必须不存在（用于新建库、新建对象、防重复提交版本）。
    MustNotExist { key: Vec<u8> },
    /// 键当前必须存在且单调版本号精确等于 expected_version。
    ExactVersion { key: Vec<u8>, expected_version: u64 },
    /// 键当前值字节精确匹配 expected_value（用于 CAS 推进 head 指针）。
    ExactValue { key: Vec<u8>, expected_value: Vec<u8> },
}

/// 控制面原子批操作原语（总载荷严格限定为极小元数据指针，严禁写入用户行数据）。
#[derive(Debug, Clone)]
pub enum MetaOp {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

#[derive(Debug, Clone)]
pub struct MetaEntry {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub entry_version: u64,
}

#[derive(Debug, Clone)]
pub struct CommitBatchRequest {
    /// 可选关联库（用于局部统计与单库故障隔离；Engine 级注册变更时为 None）。
    pub database_id: Option<DatabaseId>,
    pub guards: Vec<VersionGuard>,
    pub ops: Vec<MetaOp>,
    /// 是否要求同步刷盘持久化（权威域写入恒为 true；派生缓存域可为 false）。
    pub durable: bool,
}

#[derive(Debug, Clone)]
pub struct CommitBatchOutcome {
    /// 后端分配的全局单调日志序号（可用于检查点与诊断观测）。
    pub metastore_lsn: u64,
    /// 本批生效后为写入键赋予的新条目版本号。
    pub applied_version: u64,
}

/// 数据目录进程级独占锁句柄；Drop 时释放底层操作系统锁。
pub trait ExclusiveDirLock: Send + Sync {
    fn lock_path(&self) -> &Path;
}

/// 纯控制面 MetaStore 窄存储契约（支持本地内嵌与未来 Raft/FDB/PG/REST 后端平级实现）。
pub trait MetaStore: Send + Sync {
    /// 精确点查。
    fn get(&self, key: &[u8]) -> Result<Option<MetaEntry>, BrewError>;

    /// 按字节序严格递增扫描前缀区间。
    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<MetaEntry>, BrewError>;

    /// 按字节序严格递增扫描 [start, end) 范围（含分页上限 limit）。
    fn scan_range(
        &self,
        start_inclusive: &[u8],
        end_exclusive: &[u8],
        limit: Option<usize>,
    ) -> Result<Vec<MetaEntry>, BrewError>;

    /// 原子批量条件写：全部 VersionGuard 满足时原子应用全部 ops 并按需持久同步；
    /// 任一守卫失败返回 ErrorKind::WriteConflict 且绝不产生任何部分落盘；
    /// 持久化结果不可判定时返回 ErrorKind::CommitOutcomeUnknown。
    fn atomic_commit_batch(
        &self,
        request: CommitBatchRequest,
    ) -> Result<CommitBatchOutcome, BrewError>;

    /// 显式将挂起的持久写同步至稳定介质。
    fn sync(&self) -> Result<(), BrewError>;

    /// 触发安全持久化 Checkpoint，并返回新 Checkpoint 覆盖的最大 metastore_lsn。
    fn checkpoint(&self) -> Result<u64, BrewError>;

    /// 获取或校验数据目录进程级独占锁（多进程可写打开立即拒绝）。
    fn acquire_exclusive_lock(&self, data_dir: &Path) -> Result<Box<dyn ExclusiveDirLock>, BrewError>;
}

/// 后端装配工厂 Trait：由 brew-engine 在启动期按配置实例化具体后端。
pub trait MetaStoreBackend: Send + Sync {
    fn backend_kind(&self) -> &'static str;
    fn open(&self, data_dir: &Path, config: &MetaStoreOpenConfig) -> Result<Arc<dyn MetaStore>, BrewError>;
}
```

**通用后端合规测试套件（`brew_metastore::conformance`）**：`brew-metastore` 内置与具体实现无关的合规测试入口 `run_metastore_conformance_suite<B: MetaStoreBackend>(factory: B)`，任何声称实现 `MetaStore` 的后端（包括首版 `brew-metastore-local` 与未来分布式后端）必须全部通过以下 5 项硬性契约验证：

1. **批原子性**：多键混合 `Put` + `Delete` 批提交要么全部可见、要么在故障/拒绝后全部不可见，重启恢复后仍严格保持原子边界；
2. **条件 CAS 失败零落盘**：并发线程竞争同一 `ExactVersion`/`MustNotExist`/`ExactValue` 守卫时，至多一方成功，失败方返回 `ErrorKind::WriteConflict` 且不向持久介质写出任何副作用；
3. **字节序前缀与范围有序性**：跨大端编码 `CommitVersion` 与 `DatabaseId` 前缀扫描严格按字典字节序递增，绝不跨库前缀越界泄漏；
4. **损坏帧 Fail-Closed**：篡改权威记录或校验和后重开，必须确定性返回 `ErrorKind::Corruption`，严禁静默跳过或返回半截状态；
5. **独占锁互斥**：对同一数据目录发起第二次可写打开必须立即被拒绝，首个持有者释放后才允许重新独占打开。

### 2.2 控制面 Keyspace 编码规范（零用户数据）

所有控制面键采用**定长二进制前缀 + 大端序无符号整数（Big-Endian `u64`）**编码，确保直接按原始字节字典序扫描即天然按 `DatabaseId` 隔离且按 `CommitVersion` 严格递增；单笔提交记录仅携带几十至几百字节的控制面指针，**严禁写入任何用户行数据、列块或大对象载荷**：

| 数据域 | 域前缀 | 完整键二进制编码格式 | 值载荷内容 | 损坏与恢复语义 |
| --- | --- | --- | --- | --- |
| 权威域 | `0x01` | `0x01 / "reg/db/" / <db_id:16B>` | `DbRegistryRecord`（库名、存储根位置、状态 `Active`/`Corrupted`/`Detached`、创建时间） | **Fail-Closed**：Engine 注册表损坏直接拒绝启动 |
| 权威域 | `0x01` | `0x01 / "reg/user/" / <user_id:16B>` | `UserAuthRecord`（用户名、角色 `User`/`Admin`、SCRAM-SHA-256 盐与校验值、状态） | **Fail-Closed**：认证凭据损坏直接拒绝启动 |
| 权威域 | `0x01` | `0x01 / "reg/token/" / <token_hash:32B>` | `ApiTokenRecord`（所属 `UserId`、SHA-256 哈希、过期与吊销状态） | **Fail-Closed**：Token 权威表损坏直接拒绝启动 |
| 权威域 | `0x01` | `0x01 / "db/" / <db_id:16B> / "/head"` | `DbHeadRecord`（当前权威 `head_commit_ver: u64 BE`、`vat_flushed_commit_ver: u64 BE`、`vat_flushed_lsn: u64 BE`、`safe_watermark: u64 BE`） | **Fail-Closed**：单库头损坏仅阻止打开该库，不影响其他健康库 |
| 权威域 | `0x01` | `0x01 / "db/" / <db_id:16B> / "/commit/" / <commit_ver:u64 BE>` | `DbCommitRecord`（`txn_id`、本笔变更的 Catalog 对象元信息、受影响表的 Cellar 表元数据入口指针 `TableMetaRef`、以及可选的精确热日志帧引用 `vat_lsn_refs: Option<VatCommitRefs>`（记录本笔事务已提交的帧 LSN 列表/区间，绝非单一标量最大 LSN）；总计几十～几百字节，**零用户行载荷**） | **Fail-Closed**：单库提交链损坏或引用校验失败拒绝重开该库，隔离健康库 |
| 权威域 | `0x01` | `0x01 / "db/" / <db_id:16B> / "/baseline/" / <object_id:16B>` | `ObjectBaselineRecord`（`object_kind: Table/Schema/Index/Dep`、生效版本 `effective_ver: u64`、最新生效 Cellar 表元数据入口或 Catalog 定义入口、墓碑标记） | **Fail-Closed**：保留水位之前长期未变更冷表与目录对象的权威基线 |
| 派生缓存域 | `0x02` | `0x02 / "cache/db/" / <db_id:16B> / "/table_def/" / <table_id:16B> / "/" / <schema_ver:u64 BE>` | 序列化带版本 `TableDefinition` 加速缓存 | **可清空无损重建**：损坏或缺失时直接丢弃，按已提交 Cellar 表元数据重建 |
| 派生缓存域 | `0x02` | `0x02 / "cache/db/" / <db_id:16B> / "/table_stats/" / <table_id:16B>` | 表/分区级粗粒度统计加速缓存（行数、文件数、可合并 NDV Sketch 摘要） | **可清空无损重建**：仅用于代价估算，绝不替代裁剪证据 |

**按 `(db_id, read_ver)` 解析表入口的确定性规则**：
查找对象 `object_id` 在快照 `read_ver` 下的生效入口时，顺序仅查两处内存有序区间：① 在 `commit/<safe_watermark + 1> ..= commit/<read_ver>` 逆序扫描找到最近一次变更该 `object_id` 的提交记录；② 若该窗口内无变更，则直接回落读取 `baseline/<object_id>`。整条路径纯内存微秒级完成，与表总数量及历史写入次数彻底解耦。

### 2.3 安全水位裁剪与冷表基线保留算法

长期运行中，若仅按时间删除旧 `commit/<ver>` 记录，数周未更新的冷表（或长期不变的 Schema/索引定义）会失去历史入口。BrewDB 通过**基线归并 + 条件原子替换**彻底杜绝冷表误清：

1. **计算安全回收水位（含 Vat 未刷盘提交记录钉扎约束）**：由 `brew-cellar` 的 `CellarDbTxnManager` 结合 `active_snapshots`、在途后台维护任务、崩溃恢复点以及 `brew-vat` 的持久化下沉水位计算 `new_safe_watermark = min(min_active_read_ver, head_commit_ver, vat_flushed_commit_ver)`（且严格单调不减，`new_safe_watermark > old_safe_watermark`）。**关键钉扎不变量**：凡 `commit/<ver>` 所引用的 `vat_lsn_refs` 尚未完整下沉落盘至 `brew-cellar` 并推进 `vat_flushed_commit_ver` 与 `vat_flushed_lsn` 的提交记录，其 `ver` 严格高于 `new_safe_watermark`，**绝不允许被 MetaStore 水位裁剪提前删除**，确保崩溃恢复始终可完整取回权威的 `(txn_id, vat_lsn_refs)` 集合。
2. **增量归并基线（纯内存计算）**：
   - 扫描 `0x01 / db/<db_id>/commit/<old_safe_watermark + 1> ..= <new_safe_watermark>` 区间；
   - 按对象稳定 `object_id: u128` 归并该窗口内每个对象的最后一次生效状态：
     - 若最新状态为存活（新建或更新），生成 `Put(baseline/<object_id>, latest_ref)`；
     - 若最新状态为已删除（`DROP TABLE`/`DROP SCHEMA` 且确认 `<= new_safe_watermark`），生成 `Delete(baseline/<object_id>)`，并将待物理回收的旧表元数据/文件清单送入 Cellar GC 候选队列；
     - **窗口内未出现过的冷表，其既有 `baseline/<object_id>` 原样不动**，天然永久保留。
3. **单笔原子推进与历史裁剪**：
   - 构造单一 `CommitBatchRequest`：
     - 守卫 `VersionGuard::ExactValue { key: head_key, expected_value: old_head_bytes }`（防止并发裁剪交错）；
     - 写入全部归并后的 `baseline/<object_id>` 更新；
     - 更新 `head.safe_watermark = new_safe_watermark`；
     - 删除 `commit/<ver>`（`old_safe_watermark < ver <= new_safe_watermark`）。
   - 调用 `MetaStore::atomic_commit_batch` 原子持久化。
4. **严格单向回收顺序（先逻辑、后物理）**：
   - **只有上述 MetaStore 裁剪批次持久化成功后**，逻辑入口才彻底退出新快照与过水位历史；
   - 随后 Cellar GC 才获准物理删除不再被任何受保护快照、有效布局、基线入口或恢复点引用的旧 `.vortex`、DV、SST 与 Manifest 文件，杜绝悬空引用。

## 3. `brew-metastore-local` 首版单机内嵌实现

为避免引入 RocksDB/LMDB/SQLite 等重型 C/C++ 外部依赖带来的编译负担、内存记账黑盒与跨平台风险，首版单机内嵌后端由 `brew-metastore-local` 采用纯 Rust 自研实现，全面复用 [runtime.md](runtime.md) 的 `MemoryManager`、`FileSystem` 与 `IoManager`。

### 3.1 物理文件布局与进程级目录独占锁

单个 Engine 的 MetaStore 控制面目录（默认 `<data_dir>/metastore/`）包含以下 4 类极简受控文件：

```text
<data_dir>/metastore/
├── LOCK                     # 进程级独占锁文件（Linux/macOS flock(LOCK_EX | LOCK_NB)）
├── CURRENT                  # 原子指针文件（记录当前生效 checkpoint.<seq>.meta 与最小必需 WAL 序号，带 CRC32C）
├── checkpoint.00000042.meta # 全量有序权威域快照文件（带头/尾魔数与全文件 CRC32C）
└── wal.00000043.log         # 顺序追加 Commit WAL 段文件（按 metastore_wal_segment_bytes 滚动切换）
```

**进程级独占锁规则**：
- 启动打开时以 `O_CREAT | O_RDWR` 打开 `LOCK` 并立即执行非阻塞独占锁 `flock(fd, LOCK_EX | LOCK_NB)`（Windows 对应 `LockFileEx` 独占锁），写入当前进程 PID 与启动时间戳用于诊断；
- 若锁已被另一可写 Engine 进程持有，立即返回 `ErrorKind::ResourceExhausted`（或携带清晰独占锁诊断信息的错误），**绝不等待、绝不覆盖或破坏现有文件**；
- 锁文件描述符在整个 `MetaStore` 生命周期内由 `ExclusiveDirLock` 持有，仅在优雅停机完成所有提交同步后释放（异常崩溃由操作系统内核自动回收）。

### 3.2 内存并发有序索引 + 顺序 Commit WAL

由于控制面严格零用户行数据，即便单机挂载数千张表、保留数万条活跃窗口提交记录，全量权威域内存占用也仅在几 MiB 至几十 MiB 量级：

- **读路径（全量权威域常驻受控内存）**：
  - 维护受 `MemoryManager`（`PoolBudget::MetaStore`）精确记账的并发有序索引 `RwLock<BTreeMap<Vec<u8>, VersionedValue>>`（按需支持分片或版本号快照），派生缓存域独立维护并可在内存压力达到 `75% SoftLimit` 时随时整域清空回收；
  - 前缀查表、`scan_prefix`/`scan_range` 及按 `(db_id, read_ver)` 解析表入口全部在纯内存 BTree 中微秒级完成，彻底消除目录枚举型 FS Catalog 的 `stat`/`readdir` 性能瓶颈。
- **写路径（顺序 Commit WAL 帧二进制格式）**：
  - 每笔通过内存 `VersionGuard` 校验的批提交序列化为自包含定界 WAL 帧，经 `brew-runtime::IoManager` 预留的高优提交槽位（`io_reserved_commit_ratio = 15%`）顺序追加写入当前 `wal.<seq>.log`：

```text
+-----------------------------------------------------------------------------+
| Commit WAL Frame 二进制布局（Little-Endian，CRC32C 覆盖全帧头与载荷）        |
+-----------+------------+---------+-----------+---------+------------+-------+
| magic(4B) | fmt_ver(2B)| flags(2B)| frame_len | lsn(8B) | payload    |crc32c |
| "BMWL"    | 0x0001     | bitmask | (4B)      | 单调序号 | (N bytes)  | (4B)  |
+-----------+------------+---------+-----------+---------+------------+-------+
  payload = [db_id_opt(1B + 0/16B) | op_count(4B) | (op_tag(1B), klen(4B), k, vlen(4B), v)*]
```

  - WAL 段文件达到 `metastore_wal_segment_bytes`（默认 `64 MiB`）时在组提交边界滚动切分至 `wal.<seq + 1>.log`，确保段文件大小有界且易于随 Checkpoint 回收。

### 3.3 原生 Group Commit 状态机

`brew-metastore-local` 原生内置无人工等待的 Leader-Follower Group Commit 状态机，在低并发下保持零额外延迟、在高并发下将多次 `fdatasync` 摊薄为单次顺序写 + 单次 `fdatasync`：

```text
  提交线程到达
       |
       v
  [1. 极短内存互斥区] 校验本批 VersionGuard + 序列化 WAL 帧 + 分配单调 lsn + 入待刷盘队列
       |
       +--- 当前无在途刷盘 (flushing == false) ---> 成为 Leader，立即出锁，【零等待】直接刷盘
       |
       +--- 已有在途刷盘 (flushing == true) ------> 成为 Follower，等待条件变量唤醒
                                                       |
  Leader 完成当前批顺序 write + fdatasync              | (若期间队列已积攒新批次，
       |                                               |  唤醒下一批 Leader 合并全部就绪帧
       +--- 成功: 逐一将本组批次应用到内存 BTree 并通知所有等待者成功
       |
       +--- 写/fdatasync 报错且无法判定是否落盘:
            将受影响库标为 OutcomeUnknown，返回 ErrorKind::CommitOutcomeUnknown，保留恢复材料
```

三条核心工程不变式：
1. **空闲零凑批延迟**：当 `flushing == false` 时，单笔到达的提交立刻成为 Leader 执行 `write + fdatasync`，绝不 `sleep` 等待后续请求凑批；
2. **跨库零校验耦合**：同组合批仅共享一次磁盘 `write` 与 `fdatasync`；每笔提交的 `VersionGuard` 校验与单库持久写边界完全独立，且同组内针对同一键的互斥条件写在第 1 步入队时即按预演状态严格串行校验，绝不允许两笔互斥写入同时进入同一组提交；
3. **`CommitOutcomeUnknown` 严密防护**：若 `write` 或 `fdatasync` 返回硬件/文件系统 I/O 错误导致无法判定帧是否已持久化，严禁静默回滚或允许重试；立即将该提交关联的数据库标记为 `OutcomeUnknown` 冻结写入与新事务，返回 `ErrorKind::CommitOutcomeUnknown` 并完整保留当前 WAL 与 Checkpoint 恢复材料等待人工/重开校验恢复。

### 3.4 安全 Checkpoint 与 Fail-Closed 崩溃恢复

**安全 Checkpoint 原子切换协议**（当自上次 Checkpoint 以来累计 WAL 写入字节超过 `metastore_checkpoint_interval_bytes`（默认 `256 MiB`）或显式调用 `checkpoint()` 时后台触发）：

1. 在极短读锁下对当前权威域 BTree 取逻辑一致快照，记录精确截断点 `checkpoint_lsn`（所有内存缓冲均计入 `MemoryManager::MetaStore`）；
2. 顺序写出临时文件 `checkpoint.<new_seq>.tmp`（格式：`magic "BMCP"` + `fmt_ver` + `checkpoint_lsn` + 有序 KV 条目流 + 全文件尾部 `crc32c` 校验和）；
3. 对 `checkpoint.<new_seq>.tmp` 执行 `fdatasync`，然后原子 `rename` 为 `checkpoint.<new_seq>.meta`；
4. 写出 `CURRENT.tmp`（指向 `checkpoint.<new_seq>.meta` 与 `min_wal_seq`，附带 `crc32c`），执行 `fdatasync` 后原子 `rename` 覆盖 `CURRENT`；
5. 对 `<data_dir>/metastore/` 目录句柄执行 `fsync(dir_fd)` 确保目录项持久化；
6. **仅在第 5 步成功且新 Checkpoint 验证可完整读取后**，才安全删除 `max_lsn <= checkpoint_lsn` 的旧 `wal.<old_seq>.log` 段及旧 `checkpoint.<old_seq>.meta` 文件。任何步骤中途崩溃，重启均自动回退到原 `CURRENT` 指向的完好旧 Checkpoint + 完整旧 WAL 段，零数据丢失。

**启动 Fail-Closed 崩溃恢复流程**：

1. 获取目录独占锁 `LOCK`；读取并校验 `CURRENT` 文件的魔数与 `crc32c`（损坏则直接 Fail-Closed 拒绝启动）；
2. 加载并校验 `checkpoint.<seq>.meta` 全文件 `crc32c`，恢复 `checkpoint_lsn` 时刻的内存有序 BTree；
3. 按段序号升序扫描所有 `wal.<seg>.log` 文件，跳过 `lsn <= checkpoint_lsn` 的已覆盖帧，逐帧校验 `magic`、`format_ver`、`lsn` 严格递增与 `crc32c`：
   - **文件绝对末尾的半写尾帧（Torn Tail at Final EOF）**：仅当不完整帧位于最后一个 WAL 段的绝对文件末尾（确认属于进程崩溃瞬间尚未完成 `fdatasync`、绝未向客户端确认的在途写）时，记录结构化告警并将尾偏移截断至上一完整帧末尾；
   - **任何非预期中间损坏帧（Mid-Stream Corruption / CRC32C 不匹配 / LSN 断号）**：严禁跳过或截断后续已确认提交！立即 Fail-Closed——若损坏落在 Engine 级注册表（`0x01 / reg/*`）或无法判定所属库边界，直接拒绝启动 Engine；若可精确隔离至单个用户库前缀且其余库校验完整，将该损坏库标记为 `DatabaseStatus::Corrupted` 禁止打开，同时保证同 Engine 中其他健康库与 `system` 实时视图正常可用。
4. 清空或校验 `0x02 / cache/*` 派生缓存域（任何缓存损坏无条件清空，按需由已提交 Cellar 元数据重建）。

## 4. `brew-txn` 通用事务协议、跨库协调与会话状态机

### 4.1 通用库级事务协议 Trait

`brew-txn` 位于 Layer 1，为原生 `brew-cellar` 库与未来外部挂载库（如可写 Iceberg REST Catalog 库）提供统一事务接入契约，不绑定具体存储引擎：

```rust
use std::sync::Arc;
use brew_common::{BrewError, CommitVersion, DatabaseId, ReadView, TxnId};

/// 参与同一库级原子提交判定的扩展钩子（brew-vat 与 brew-catalog 对称实现）。
pub trait CommitParticipant: Send + Sync {
    /// 参与者唯一标识（如 "brew-vat"、"brew-catalog"）。
    fn participant_id(&self) -> &'static str;

    /// 提交前校验（仍在定序临界区内调用，必须纯内存无磁盘 I/O）：
    /// 校验对象依赖、表定义版本或热日志水位一致性。
    fn prepare(&self, target_ver: CommitVersion) -> Result<(), BrewError>;

    /// 生成须与 Cellar 表入口打包进同一次 MetaStore 原子批写的控制面变更操作。
    fn build_meta_ops(
        &self,
        target_ver: CommitVersion,
    ) -> Result<Vec<ParticipantMetaOp>, BrewError>;

    /// MetaStore 原子落盘成功后回调：推进内存可见状态（如发布 Vat MemTable 或 Catalog 视图）。
    fn on_committed(&self, committed_ver: CommitVersion);

    /// 事务回滚或提交校验失败后回调：丢弃私有暂存与内存写意图。
    fn on_aborted(&self);
}

/// 单个挂载库在一笔事务中的句柄（首次访问该库时由 TransactionCoordinator 按需创建并复用）。
pub trait DatabaseTransaction: Send + Sync {
    fn txn_id(&self) -> TxnId;
    fn database_id(&self) -> DatabaseId;
    fn read_view(&self) -> ReadView;
    fn has_persistent_writes(&self) -> bool;

    /// 注册同库提交参与者（例如 SQL DDL 注册 CatalogParticipant，热写路径注册 VatParticipant）。
    fn register_participant(&self, participant: Arc<dyn CommitParticipant>) -> Result<(), BrewError>;

    /// 执行库级准备、最终校验、MetaStore 原子落盘与可见性发布。
    fn prepare_and_commit(&self) -> Result<CommitVersion, BrewError>;

    /// 触发全量回滚并尽早释放快照、活跃写意图与私有状态。
    fn abort(&self) -> Result<(), BrewError>;
}

/// 每个挂载库持有的事务管理器抽象。
pub trait DatabaseTransactionManager: Send + Sync {
    fn database_id(&self) -> DatabaseId;
    fn begin_txn(&self, txn_id: TxnId) -> Result<Arc<dyn DatabaseTransaction>, BrewError>;
    fn safe_watermark(&self) -> CommitVersion;
    fn health_status(&self) -> DatabaseTxnHealth;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatabaseTxnHealth {
    Healthy,
    /// 发生 CommitOutcomeUnknown，冻结该库全部写入与新事务。
    FrozenOutcomeUnknown,
    /// 恢复校验失败（Fail-Closed），拒绝打开该库。
    Corrupted,
}
```

### 4.2 `TransactionCoordinator` 跨库边界强约束

每笔事务（无论是自动提交语句、显式 `BEGIN` 事务还是单请求结构化批量 API）拥有一个 `TransactionCoordinator`，强制实施**多库只读 / 单持久写库**硬边界：

```rust
pub struct TransactionCoordinator {
    pub txn_id: TxnId,
    /// 按需登记的参与库：BEGIN 时为空，仅在首次访问某库时开快照并复用至事务结束。
    participants: HashMap<DatabaseId, Arc<dyn DatabaseTransaction>>,
    /// 单持久写库槽位：整笔事务至多绑定一个持久写库；会话临时对象不计入该槽位。
    durable_write_db: Option<DatabaseId>,
    /// 底层事务生命周期状态。
    state: TxnState,
}
```

关键边界规则：
1. **按需开库与独立读视图**：`BEGIN` 绝不预打开全部挂载库。事务首次访问库 A 时调用 `db_a.txn_manager.begin_txn(txn_id)` 固定库 A 的 `ReadView`，后续访问库 B 时才固定库 B 的 `ReadView`；跨库查询不承诺全局同一物理时刻快照。
2. **副作用前拦截双持久写库**：执行任何持久 DDL/DML 产生副作用前，必须先调用 `coordinator.enlist_durable_write(target_db_id)`：
   - 若 `durable_write_db == None`，记录 `Some(target_db_id)` 并放行；
   - 若 `durable_write_db == Some(existing)` 且 `existing == target_db_id`，允许在同库跨 Schema 修改多张表；
   - 若单条语句同时声明修改两个持久库，直接拒绝；
   - 若显式事务的后续语句引入第二个持久写库（`existing != target_db_id`），立即拒绝该语句，禁止提交并**立刻触发整笔事务回滚**（包括此前已在第一个库与临时表中暂存的全部变更）。
3. **临时对象豁免**：`CREATE TEMP TABLE` 及对会话私有临时表的 DML 随事务一起提交或回滚，但**不占用 `durable_write_db` 槽位**。

### 4.3 双层状态机：会话 `TransactionContext` 与底层 `TxnState`

BrewDB 严格区分**会话协议态（`SessionTxnState`）**与**底层资源态（`TxnState`）**，防止客户端在 `Failed` 状态下长时间空闲不发 `ROLLBACK` 导致快照水位卡死或行写意图泄漏：

```text
[会话层 TransactionContext]
  +------+  BEGIN   +---------------+  Engine接受后报错/取消  +--------+
  | Idle | -------> | InTransaction | ----------------------> | Failed |
  +------+ <------- +---------------+                         +--------+
     ^     COMMIT成功 / ROLLBACK /                                 |
     |     提交期冲突确认回滚后                                     | 仅接受 ROLLBACK 或 COMMIT
     +-------------------------------------------------------------+
           (均须等待底层 Aborted 确认后回 Idle；COMMIT 必须明确报告未提交)

[底层事务层 TxnState]
  +--------+  开始提交   +------------+  MetaStore落盘成功   +-----------+
  | Active | ----------> | Committing | -------------------> | Committed |
  +--------+             +------------+                      +-----------+
     |                         |   \
     | 失败/取消/主动回滚       |    +-- 刷盘报错无法判定 ---> +----------------+
     |                         | 校验失败                      | OutcomeUnknown | (冻结该库)
     v                         v                               +----------------+
  +----------+  任务与在途I/O清完 +---------+
  | Aborting | -----------------> | Aborted | (立即释放快照、active_intents与私有缓冲)
  +----------+                    +---------+
```

| 层级 | 状态 | 允许事件与确定性行为 |
| --- | --- | --- |
| 会话层 | `Idle` | 普通 SQL 以自动提交运行；结构化批量 API 单次请求独立成事务；`BEGIN` 创建显式事务转入 `InTransaction`。 |
| 会话层 | `InTransaction` | 普通 SQL 成功后保留事务；正常 `COMMIT` 或 `ROLLBACK` 完成后回 `Idle`；`COMMIT` 期间发生冲突确认回滚后回 `Idle` 并返回 `ErrorKind::WriteConflict`。Engine 接受普通 SQL 后发生解析、绑定、优化、执行失败或取消生效，立即转入 `Failed`（首版无语句级回滚）。Engine 接受前的协议分帧、认证或权限前置拒绝**不改变** `InTransaction` 状态。 |
| 会话层 | `Failed` | 拒绝所有普通 SQL；收到 `ROLLBACK` 或 `COMMIT` 时均须等待底层达到 `Aborted` 后再回 `Idle`，其中 `COMMIT` 必须明确报告未提交（BrewTap 返回未提交错误与 `Idle`/`Aborted`，PG Wire 返回 `ROLLBACK` 标签）。 |
| 底层层 | `Active` → `Aborting` → `Aborted` | 一旦触发回滚，协调器立刻禁止提交、取消关联任务并等待在途 I/O 排空，**随即释放 `active_snapshots`、`active_intents` 与私有缓冲**进入 `Aborted`，无需等待客户端从 `Failed` 退出。 |
| 底层层 | `Committing` → `OutcomeUnknown` | 严禁伪报已回滚或自动重放；保留全部恢复材料，冻结受影响库的全部写入与新事务（健康库继续服务），待恢复校验通过后方可重开。 |

## 5. `brew-cellar` 原生多表 OCC 冲突检测与提交定序（与 `MetaStore` 解耦）

所有行级、唯一键级与表定义版本级并发冲突检测全部由 Layer 2 的 `brew-cellar` 原生在内存完成，**完全不依赖 `MetaStore` 后端提供锁或行级事务能力**，从而保持 `MetaStore` 控制面极简与后端可插拔。

### 5.1 免疫 Compaction 搬迁的冲突键 `ConflictKey`

Cellar 严格将逻辑冲突身份与物理存储位置 `(FileSeq, RowIdx)` 彻底解耦，确保后台 Data Compaction 搬迁行数据对用户事务**零写冲突**：

```rust
use brew_common::{FileSeq, IndexId, TableId};

/// 逻辑冲突键：严格独立于物理重写后的当前位置，彻底免疫 Compaction 搬迁。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ConflictKey {
    /// 有主键表的主键保序字节编码。
    PrimaryKey(Box<[u8]>),
    /// 唯一索引键（包含索引稳定标识与保序编码键字节）。
    UniqueKey { index_id: IndexId, encoded_key: Box<[u8]> },
    /// 无主键表的稳定逻辑行身份：首次写入时分配，Data Compaction 搬迁时原样继承，
    /// 既可区分值完全相同的多条重复行，又确保搬迁本身零写冲突。
    LogicalRowId { origin_file_seq: FileSeq, origin_row_idx: u32 },
}

/// 超阈值升粗后的保守写意图范围。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CoarseScope {
    Table(TableId),
    Partition { table_id: TableId, partition_hash: u64 },
}
```

### 5.2 按 `TableId` 分片的纯内存 OCC 结构

每个原生挂载库的 `CellarDbTxnManager` 维护三类受控内存结构（核心结构按 `TableId` 分片避免跨表锁竞争）：

```rust
pub struct CellarDbTxnManager {
    db_id: DatabaseId,
    metastore: Arc<dyn MetaStore>,

    /// 1. 活跃快照集合：追踪全部未结束读视图的 read_ver -> 引用计数，
    ///    用于单调推进 min_active_read_ver 安全水位。
    active_snapshots: RwLock<BTreeMap<CommitVersion, usize>>,

    /// 2. 按 TableId 分片的活跃写意图与历史写集窗口。
    table_occ: DashMap<TableId, Arc<TableOccShard>>,

    /// 3. 极短无 I/O 提交定序临界区锁（严禁在持有此锁期间执行任何磁盘 I/O 或 fsync）。
    commit_order_lock: Mutex<CommitOrderState>,
}

pub struct TableOccShard {
    /// 活跃事务已占用的逻辑冲突键 -> 持有者 TxnId（用于执行期 Fail-Fast）。
    active_intents: RwLock<HashMap<ConflictKey, TxnId>>,
    /// 超过 occ_coarse_escalation_threshold 后升粗登记的保守写意图。
    coarse_writers: RwLock<HashMap<CoarseScope, TxnId>>,
    /// 有界环形/双端历史窗口：仅保留 (min_active_read_ver .. current_seq_ver] 内
    /// 已提交及在途 Committing 事务的写集摘要与 DDL schema_version 变更。
    committed_history: RwLock<VecDeque<CommittedTableDelta>>,
}

pub struct CommittedTableDelta {
    pub commit_ver: CommitVersion,
    pub txn_id: TxnId,
    pub status: DeltaCommitStatus, // Committing | Committed | Aborted
    pub ddl_bumped_schema_ver: Option<u64>,
    pub write_summary: WriteSetSummary, // FineKeys(HashSet<ConflictKey>) | Coarse(CoarseScope)
}
```

当 `active_snapshots` 中的最小 `read_ver` 向前推进后，各 `TableOccShard::committed_history` 头部所有 `commit_ver <= min_active_read_ver` 的条目立即出队释放内存，保证内存占用严格受活跃事务窗口有界约束。

### 5.3 四步完整冲突检测与提交定序流程

#### 步骤 1：执行期 Fail-Fast 冲突检测

| 写入形态 | 冲突检测与登记规则 |
| --- | --- |
| 无主键表纯 `INSERT` 追加 | 零行级冲突登记（仅在表存在 `coarse_writers` 冲突或 DDL 冲突时拦截）。 |
| 有主键 / 唯一键 `INSERT` 或 `UPSERT` | ① 先在当前 `read_view` 快照 + 本事务私有写缓冲中查重：普通 `INSERT` 命中已可见键直接报 `ErrorKind::ConstraintViolation`；`UPSERT` 命中则转为更新逻辑、未命中则走新键插入；② 立即在 `active_intents` 尝试原子占位 `ConflictKey`：若已被其他活跃事务占用（含两笔并发 `UPSERT` 同时判定同一新键不存在），**立即返回 `ErrorKind::WriteConflict`，绝不等待对方，也绝不将新键插入静默改写为对新版本的更新**。 |
| `UPDATE` / `DELETE` | 无论修改哪一列，均获取目标行的 `ConflictKey`（主键或稳定 `LogicalRowId`）及受影响的唯一键：① 检查 `active_intents` 与 `coarse_writers`，遇占用立即 Fail-Fast 返回 `ErrorKind::WriteConflict`；② 可提前探测 `committed_history` 中 `(read_ver .. current_seq_ver]` 是否已被更新/删除，提前终止注定失败的长事务。 |

#### 步骤 2：超大写集内存保护（保守升粗）

当单事务在单张表上累计登记的细粒度 `ConflictKey` 数量超过 **`occ_coarse_escalation_threshold`（默认 `100_000` 键）**时：
1. 释放该事务在该表 `active_intents` 中已占用的全部细粒度键，回收受控内存；
2. 校验当前是否与该表或目标分区的其他活跃写意图及 `(read_ver .. current_seq_ver]` 历史写集相交（相交则立即返回 `ErrorKind::WriteConflict`）；
3. 原子将自身登记为 `coarse_writers` 中的保守分区级或表级排他写意图（`CoarseScope::Partition` 或 `CoarseScope::Table`），后续与该范围重叠的并发写均直接触发 `WriteConflict`，在严守内存上限的同时做到**零漏报冲突**。

#### 步骤 3：极短无 I/O 提交定序临界区 + 出锁组提交

1. **先落数据（无锁）**：直写 Cellar 的大批量事务先刷出不可变 `.vortex`/DV/SST；走热写层的小事务先由 `brew-vat` 将增量记录顺序追加并同步至 `Hot Log`。此步全程不持有 `commit_order_lock`。
2. **极短无 I/O 临界区（微秒级）**：获取 `commit_order_lock`：
   - **DDL 版本校验**：校验本事务依赖的所有表 `schema_version` 在 `(read_ver .. current_seq_ver]` 内无已提交或在途 `Committing` 的 DDL 变更（即使对方仅新增可空列也拒绝旧定义上的写入，返回 `ErrorKind::WriteConflict`）；
   - **写集交集校验**：扫描每张受影响表 `committed_history` 中 `(read_ver .. current_seq_ver]`（**严格覆盖已提交与同组在途 `Committing` 事务**），确认本事务写集（细粒度键或升粗范围）与窗口内所有未回滚条目无交集；
   - **参与者校验与构造**：依次调用所有注册的 `CommitParticipant::prepare(target_ver)` 与 `build_meta_ops(target_ver)`（覆盖 `brew-catalog` 依赖校验与 `brew-vat` LSN 水位打包）；
   - **定序占位并立即出锁**：分配严格单调 `target_ver = current_seq_ver + 1`，将本事务以 `DeltaCommitStatus::Committing` 占位写入 `committed_history`，构造 `CommitBatchRequest`（携带 `head` 守卫），**立即释放 `commit_order_lock`**。
3. **出锁持久落盘与可见性推进**：
   - 在完全无 `commit_order_lock` 状态下调用 `metastore.atomic_commit_batch(batch)`（天然进入 `brew-metastore-local` Group Commit）；
   - **落盘成功**：将占位状态更新为 `Committed`，调用所有 `CommitParticipant::on_committed(target_ver)`，推进库级可见 `head_commit_ver`，并释放 `active_intents` / `coarse_writers`；
   - **落盘明确失败**：将占位标为 `Aborted`，调用 `CommitParticipant::on_aborted()`，释放写意图；
   - **返回 `CommitOutcomeUnknown`**：保留恢复材料并立刻将库置为 `DatabaseTxnHealth::FrozenOutcomeUnknown`。

#### 步骤 4：后台维护单向避让（用户零冲突）

Data Compaction、Index Compaction、Metadata Compaction 与 TTL 维护**永远不抢占 `active_intents` 或 `coarse_writers`**：
- 后台任务基于基线快照 `base_ver` 执行重写，前台用户读写完全无感知、绝不会因后台整理报错；
- 发布前进入短暂定序检查：扫描 `committed_history` 中 `(base_ver .. current_seq_ver]` 的前台提交：
  - 若存在破坏兼容性的 DDL（如不兼容类型或删除列），安静丢弃本轮输出并按新快照重试；
  - 若前台并发更正或删除了本轮已重写输出中的部分行，直接为输出新文件中的对应物理位置补齐 Delete Vector（DV）屏蔽并仅更新仍匹配的未变更主键位置，保留全部前台提交结果；无主键表凭稳定 `LogicalRowId` 精确区分重复行，确保搬迁对用户事务**零写冲突**。

## 6. `brew-vat` 热写层与 `MetaStore` / `Cellar` 的协同协议

本节界定 `brew-vat`（实时热写层）与控制面 `MetaStore` 及冷层 `Cellar` 之间的提交、可见性、Flush 与恢复闭环（`.vortex`/DV/SST 与 `VatMemTable` 物理细节详见 [cellar.md](cellar.md)）。

### 6.1 大小事务自动路由边界

写算子（`brew-exec`）根据单笔事务的预估写入载荷与写入模式自动选择路径，由统一参数 **`vat_small_txn_threshold_bytes`（默认 `4 MiB`）** 划分：

- **热路径（经 `brew-vat`）**：载荷 `< 4 MiB` 的高频小事务（单条/小批 `INSERT`、按主键 `UPDATE`/`DELETE`/`UPSERT`、低延迟 AI Agent Trace/Span 增量写入）。数据顺序写入按库隔离的 `Vat Hot Log` 并更新按表/按版本组织的内存可见 `MemTable`，短窗口内对同一热键的多次更正在内存中原地合并，彻底消除 `.vortex` 小文件风暴与主键 SST 写放大。
- **冷路径（大批量直写 `brew-cellar`）**：载荷 `>= 4 MiB` 的大批量导入（`INSERT ... SELECT`、大批量 `COPY` 或外部流式导入）。直接绕过 `brew-vat`，由 `brew-cellar` 复用 `brew-pipeline` 并行写出标准不可变 `.vortex` 文件与主键 SST 增量。

### 6.2 通过 `CommitParticipant` 接入同一库级原子提交

`brew-vat` 为每笔命中热路径的事务注册 `VatCommitParticipant`，确保 `Hot Log` 绝不另起炉灶成为第二权威，同时防止并发交错写入下的回滚事务复活：

1. **阶段 1（热日志顺序持久化与活跃最小 LSN 登记）**：事务进入热写准备前先在 `brew-vat` 登记为活跃可提交热事务；`brew-vat` 将本事务在该库全部热表增量（行数据、主键值或删除墓碑）打包为带 `txn_id`、`lsn` 与 `crc32c` 的顺序 `HotLogRecord`，经 `brew-runtime::IoManager`（支持热日志独立组提交 `fdatasync`）持久化至按库隔离的 `<db_dir>/vat/hot.<seg>.log`，记录本事务占用的精确帧 LSN 列表/区间 `vat_lsn_refs`（并在活跃表登记本事务的最小 LSN `min_txn_lsn` 以保护后续 Flush 不得提前截断）。
2. **阶段 2（并入 `MetaStore` 权威提交）**：在 `brew-cellar` 的提交定序临界区内，`VatCommitParticipant::build_meta_ops(target_ver)` 将本事务精确的 `(txn_id, vat_lsn_refs)` 写入 `0x01 / db/<db_id>/commit/<target_ver>` 记录（**绝不只写一个全局标量最大 LSN**），随同一次 `MetaStore::atomic_commit_batch` 原子持久化。
3. **阶段 3（联合读视图立即可见）**：`MetaStore` 落盘确认后，`VatCommitParticipant::on_committed(target_ver)` 将本事务暂存增量标记为 `commit_ver = target_ver` 发布进内存 `MemTable` 并解除其“未提交活跃热事务”登记。后续新读视图通过 **`MemTable(<= read_ver) ∪ Cellar TableSnapshot(read_ver)`** 联合扫描与点查立刻读到最新变更（按 `(CommitVersion, ConflictKey)` 新版覆盖旧版）。若事务在阶段 2 之前失败或冲突回滚，`on_aborted()` 立即丢弃内存暂存并注销活跃登记；即便其已写入 `Hot Log` 的帧（如 LSN 10）夹在后续已提交事务（如 LSN 11）之前，因该 `(txn_id, LSN 10)` 未出现在任何已提交的 `MetaStore` 记录中，崩溃恢复时会被**精确过滤跳过**，绝不复活。

### 6.3 唯一权威裁决、精确帧过滤与按 `CommitVersion` 恢复

在多事务并发写 `Hot Log` 的场景下，事务 A 可能先写 `LSN 10` 后回滚（或延迟提交），而事务 B 写入 `LSN 11` 并先于 A 在 `MetaStore` 提交。因此**严禁按单一标量区间 `(flushed_lsn .. max_lsn]` 盲目重放 Hot Log**，必须严格以 `MetaStore` 中持久化的逐笔 `(txn_id, vat_lsn_refs)` 为权威过滤集，并按 **`CommitVersion` 顺序**重放：

```text
崩溃恢复严格单向顺序（MetaStore 逐笔引用过滤 + CommitVersion 定序，彻底杜绝回滚事务复活）：

  Step 1: MetaStore 恢复权威提交集 ──> 读取 head (head_commit_ver, vat_flushed_commit_ver, vat_flushed_lsn)
                                       扫描所有 commit/<ver> (ver > vat_flushed_commit_ver) 构造权威表:
                                       CommittedRefs = {(txn_id, lsn) -> CommitVersion}（按 CommitVersion 升序）
  Step 2: Cellar 恢复冷层快照      ──> 按 head_commit_ver 校验所有已提交 .vortex / DV / SST 引用
  Step 3: Vat 精确过滤并按序重放   ──> 从 vat_flushed_lsn 之后扫描 Hot Log:
                                       - 若帧 (txn_id, lsn) ∈ CommittedRefs: 校验 CRC32C 并收集载荷
                                       - 若帧不在 CommittedRefs (如已回滚 A 的 LSN 10/未提交/半写尾帧): 一律跳过丢弃
                                       - 若 CommittedRefs 中任一已提交引用缺失或 CRC32C 损坏: Fail-Closed 拒绝开库
                                       - 最终将全部已提交帧严格按 【CommitVersion 升序】应用重建 MemTable
  Step 4: 清理未提交脏尾           ──> 截断超过最大已引用 LSN 的未提交尾段（历史段待后续 Flush 推进 vat_flushed_lsn 后删除）
```

五类崩溃窗口的确定性结果：
- **交错回滚与提交（A 写 LSN 10 后回滚，B 写 LSN 11 提交后立刻崩溃）**：`CommittedRefs` 仅含 `(B, LSN 11)`，Step 3 扫描时直接跳过未引用的 `(A, LSN 10)`，仅恢复 B，**绝不复活已回滚的 A**；
- **LSN 顺序与 `CommitVersion` 顺序不一致（A 先写 LSN 10 但晚于 B 的 LSN 11 提交）**：Step 3 严格按 `MetaStore` 赋予的 **`CommitVersion` 升序**（先 B 后 A）应用至 `MemTable`，与崩溃前提交定序 100% 一致；
- **崩溃于 Hot Log 已同步、MetaStore 未落盘**：该事务不在 `CommittedRefs` 中，Step 3/4 直接跳过并截断脏尾，事务原子未生效；
- **崩溃于 MetaStore 已落盘、内存 `MemTable` 未发布**：该事务的 `(txn_id, vat_lsn_refs)` 已在 `CommittedRefs` 中，Step 3 精确校验重放重建 `MemTable`，事务原子生效一次；
- **崩溃于后台 Flush 写出 `.vortex` 前后**：`MetaStore` 未推进 `vat_flushed_commit_ver` 前，未引用 `.vortex` 被 GC 忽略且 Step 3 继续重放未下沉提交；`MetaStore` 已原子推进 `vat_flushed_commit_ver` 后，Step 1 自动排除 `<= vat_flushed_commit_ver` 的已下沉提交，旧 `Hot Log` 段待 `vat_flushed_lsn` 越过后由后台删除，数据零丢失且零重复。

### 6.4 后台定量/定时批量 Flush、`vat_flushed_lsn` 屏障与旧 Hot Log 截断

当某库的 `MemTable` 满足以下任一条件时，由 `brew-runtime` 调度后台 `VatFlushTask`：
- 内存累计字节达到 **`vat_flush_bytes`**（默认 **`64 MiB`**，推荐范围 `32–64 MiB`）；
- 最早未刷出已提交记录驻留时间超过 **`vat_flush_interval_ms`**（默认 **`2000 ms`**，推荐范围 `1000–5000 ms`）；
- `MemoryManager` 触达 `75% SoftLimit` 主动触发写缓冲回收回调。

Flush 执行流程与两项安全屏障：
1. **原子冻结与双水位计算**：原子冻结当前活跃已提交 `MemTable` 为不可变 `FrozenMemTable`（记录本次下沉覆盖的最大连续已提交版本 `target_flush_commit_ver` 与覆盖的最大已刷盘 LSN `flushed_max_lsn`），前台新写入立刻切入新 `ActiveMemTable` 零停顿；
2. **热键归并与冷层写出**：在内存中对 `FrozenMemTable` 按表归并同一热键的多次覆盖更新（消除短窗口写放大），调用 `brew-cellar` 写出高质量大 `.vortex` 数据文件、对应 DV 与主键 SST 增量；
3. **计算安全截断屏障 `next_vat_flushed_lsn`（严禁跨越活跃可提交事务）**：
   - 在提交 Flush 前，查询当前库中所有**仍在途且仍可能提交的活跃热事务**占用的最小 Hot Log LSN（`min_active_committable_lsn`）以及所有已提交但未包含在本轮冻结中的最小 LSN（`min_unflushed_committed_lsn`）；
   - 计算 **`next_vat_flushed_lsn = min(flushed_max_lsn, min_active_committable_lsn - 1, min_unflushed_committed_lsn - 1)`**（仅单调前进，无在途或未刷盘阻塞时取 `flushed_max_lsn`）；
   - **屏障语义**：例如事务 A 已写 `LSN 10` 且仍处于活跃可提交态，而事务 B 写入 `LSN 11` 并提交触发 Flush 时，B 的数据安全下沉至 Cellar 并推进 `vat_flushed_commit_ver`，但 **`head.vat_flushed_lsn` 严格保持 `< 10`**，绝不提前截断包含 LSN 10 的热日志段，直至 A 回滚或提交并完成下沉。
4. **原子发布与 MetaStore 钉扎解除**：通过单一 `MetaStore::atomic_commit_batch` 原子发布受影响表的新 Cellar 表元数据入口，推进 `head.vat_flushed_commit_ver = target_flush_commit_ver` 与 `head.vat_flushed_lsn = max(old, next_vat_flushed_lsn)`（普通 Flush 不改变表 `schema_version`，绝不干扰用户 DDL/DML）。此后 `MetaStore` 安全水位裁剪方可解钉并按 `safe_watermark <= vat_flushed_commit_ver` 清理已下沉的旧 `commit/<ver>` 记录；
5. **旧快照排空与物理截断**：等待所有 `read_ver < flush_commit_ver` 的旧读视图退出后释放 `FrozenMemTable` 内存，并仅物理删除/截断最大 LSN **`<= head.vat_flushed_lsn`** 的旧 `hot.<seg>.log` 段文件。

## 7. `brew-catalog` 命名空间、依赖与 DDL 原子发布

### 7.1 `CatalogSet` 命名空间分组与稳定 `UUIDv7` 标识

`brew-catalog` 在每个 Schema 内严格按 DuckDB 分组模型维护独立的 `CatalogSet`，明确同类对象互斥、异类对象互不干扰：

| 命名空间分组 | 包含对象类型 | 名称冲突规则与说明 |
| --- | --- | --- |
| 表与视图组 | 普通表、临时表（位于会话私有临时 Catalog）、视图 | 同 Schema 内表与视图禁止同名 |
| 函数组 | 标量函数、聚合函数、专用窗口函数 | 共享名称与重载签名集合（支持按参数类型重载，禁止与同名不同类函数语义冲突）；内置函数在 `system` Catalog 共享注册 |
| 表函数组 | 表函数（如 `range`、`read_parquet`、`system` 虚拟表函数） | 独立于标量/聚合/窗口函数命名空间 |
| 索引组 | 主键/唯一索引及未来二级索引 | 独立命名空间 |
| 序列组 | `SEQUENCE` | 独立命名空间 |
| 类型组 | 自定义/别名类型 | 独立命名空间 |

**稳定 `UUIDv7` 标识不变式**：所有目录对象（`DatabaseId`、`SchemaId`、`TableId`、`IndexId`、`SequenceId`、`TypeId`）均采用 128-bit `UUIDv7` 全局稳定标识。**删除对象后以原名重建必须分配全新 `UUIDv7`**，严禁复用旧标识，确保旧依赖、旧快照及缓存预备语句绝不会凭名称错误绑定到新对象。

### 7.2 三级命名空间与会话搜索路径解析

Session 维护有序的 `search_path: Vec<(DatabaseName, SchemaName)>`（初始仅含当前库默认 Schema；`USE` 重置列表；`ATTACH` 不修改列表）。Binder 在当前事务 `ReadView` 内严格落实如下确定性解析算法：

| 引用形式 | 确定性解析顺序与硬规则 |
| --- | --- |
| 一段名 `orders` | 1. 会话私有临时表（`temp` Catalog）→ 2. 用户 `search_path` 逐项按序查找 → 3. 当前库默认 Schema → 4. `system` 库的内置及兼容视图。命中首个对象即固定目标（即便只读也不可跳过继续向后查找）。**隐式查找项（3、4）绝不改变普通 `CREATE TABLE` 的落点**：未限定 `CREATE TABLE orders` 永远固定落于 `search_path[0]`。 |
| 二段名 `x.orders` | **严格歧义检测**：同时检查 `x` 是否匹配一个已挂载库名（`is_db`）以及是否匹配当前解析范围内的 Schema 名（`is_schema`）。**若 `is_db && is_schema` 同时成立，即使仅有一侧存在 `orders`，也必须立即报 `ErrorKind::Binding`（歧义错误），要求改用三段名**。若仅 `is_db`：按 `search_path` 顺序查找属于库 `x` 的 Schema，仅当 `search_path` 未列出库 `x` 时才回退查 `x` 的默认 Schema。若仅 `is_schema`：按 `search_path` 顺序查找 Schema 名为 `x` 的项，无匹配项时才在当前库查找 Schema `x`。 |
| 三段名 `sales.public.orders` | 精确直达目标库 `sales` 的目标 Schema `public`，完全不受同名临时表或 `search_path` 顺序影响。 |

### 7.3 对象依赖持久化与预备语句失效校验

1. **有向依赖图持久化**：目录对象间依赖（例如视图依赖基表列、索引依赖表与列）按 `(dependent_id: u128, target_id: u128, DependencyKind, target_column_ids: Vec<ColumnId>)` 随目录提交记录持久化在 MetaStore 权威域内，并在内存中维护正向与反向邻接索引。执行 `DROP`/`ALTER` 前必检反向依赖，默认拒绝破坏性变更，级联清理时须在同一原子事务内同步处理全部受影响对象，绝不留悬空引用。
2. **预备语句双维度正确性失效校验**：Session 每次执行缓存的预备语句前，除校验全部已绑定对象的 **`(TableId, schema_version)`** 未发生变化外，还必须按当前 `ReadView` 校验**名称解析路径指纹（`ResolutionFingerprint`）**：
   - 核对语句中每一个一段名与二段名在当前 `search_path` 与会话临时 Catalog 下是否**仍然解析命中原 `TableId`**；
   - 一旦发生 `USE`/搜索路径变更、同名临时表新建或删除、或在更靠前 `search_path` Schema 中新增同名遮蔽对象，立即判定原绑定逻辑计划与物理计划失效并触发重新绑定（参数与输出契约未变则透明续跑，任一契约变化则要求客户端重新 `Prepare`）。

### 7.4 通过 `CommitParticipant` 实现 DDL 原子发布

执行任何 SQL DDL（`CREATE`/`ALTER`/`DROP TABLE`、`CREATE`/`DROP INDEX`、`CREATE`/`DROP SCHEMA` 等）时，`brew-catalog` 构造 `CatalogCommitParticipant` 并注册进当前库的 `brew-cellar` `DatabaseTransaction`：

1. 在 `prepare(target_ver)` 阶段（定序临界区内，纯内存无 I/O）：复核受影响对象的名称唯一性、目标 `TableId` 版本未被并发 DDL 修改、所有反向依赖约束仍满足；
2. 在 `build_meta_ops(target_ver)` 阶段：生成本笔 DDL 的全部目录变更载荷（新增/修改/删除的 `CatalogEntry`、更新后的 `Dependency` 边与递增后的 `schema_version`），连同 `brew-cellar` 生成的新建/演进表元数据入口（及可能的 `brew-vat` 水位指针），**一次性打包进同一个 `MetaStore::atomic_commit_batch`**；
3. 在 `on_committed(target_ver)` 阶段：发布新的内存 `CatalogSet` 版本快照，并惰性刷新或失效 `0x02 / cache/db/<db_id>/table_def/*` 派生缓存；
4. 在 `on_aborted()` 阶段：完全回滚内存暂存，不留下任何半成品目录或孤立物理表元数据，保证逻辑定义与物理变更同生共死。

## 8. 可配置参数表与模块级验收/故障注入清单

### 8.1 核心可配置参数表

下表汇总 `brew-metastore-local`、`brew-cellar`（OCC）、`brew-vat` 与水位裁剪的 11 项核心可配置参数：

| 序号 | 参数名 | 默认值 | 生效级别 | 作用与工程调优边界 |
| --- | --- | --- | --- | --- |
| 1 | `metastore_wal_segment_bytes` | `67108864`（`64 MiB`） | 运行可调 | `brew-metastore-local` 单个 Commit WAL 段滚动切分阈值；过小增加文件切换开销，过大延长旧段回收粒度 |
| 2 | `metastore_checkpoint_interval_bytes` | `268435456`（`256 MiB`） | 运行可调 | 累计 Commit WAL 写入字节达此阈值触发后台安全 Checkpoint；决定启动崩溃恢复最大 WAL 回放量 |
| 3 | `metastore_group_commit_max_batch` | `64` 笔事务 | 运行可调 | Group Commit 单次合批刷盘的最大事务数上限，平衡高并发吞吐与尾延迟 |
| 4 | `metastore_group_commit_max_bytes` | `4194304`（`4 MiB`） | 运行可调 | Group Commit 单次合并写出 WAL 的最大字节上限，防止单次顺序写阻塞后续组 |
| 5 | `metastore_memory_budget_ratio` | `0.05`（5%） | 运行可调 | `MemoryManager` 中控制面权威索引与派生缓存的默认建议配额上限（派生缓存超限时优先清空） |
| 6 | `occ_coarse_escalation_threshold` | `100_000` 键 | 运行可调 | 单事务单表在 `active_intents` 中允许登记的最大细粒度 `ConflictKey` 数量；超限自动升粗为分区/表级排他写意图，防内存爆炸且零漏冲突 |
| 7 | `vat_small_txn_threshold_bytes` | `4194304`（`4 MiB`） | 运行可调 | 写路径分流阈值：`< 4 MiB` 走 `brew-vat` 实时热写层，`>= 4 MiB` 直接透传 `brew-cellar` 并行写 `.vortex` |
| 8 | `vat_flush_bytes` | `67108864`（`64 MiB`，推荐 `32–64 MiB`） | 运行可调 | 单库 `Vat MemTable` 累计字节达此阈值触发后台批量 Flush 为大 `.vortex` 下沉 Cellar |
| 9 | `vat_flush_interval_ms` | `2000` ms（推荐 `1000–5000` ms） | 运行可调 | 单库 `Vat MemTable` 最早未下沉已提交记录驻留超时触发后台 Flush，控制恢复重放窗口与冷层新鲜度 |
| 10 | `vat_hot_log_segment_bytes` | `67108864`（`64 MiB`） | 运行可调 | `brew-vat` 按库隔离的顺序 `Hot Log` 单段滚动切分大小，便于随 `vat_flushed_lsn` 推进整段截断删除 |
| 11 | `watermark_prune_interval_ms` | `5000` ms | 运行可调 | 后台扫描各库安全回收水位并执行基线归并 + 历史裁剪的周期 |

### 8.2 模块级验收与故障注入清单

以下 11 项可执行单元测试、并发压测与故障注入验收直接落地在 `brew-metastore`、`brew-metastore-local`、`brew-txn`、`brew-cellar`、`brew-vat` 与 `brew-catalog` 各自测试套件中：

| 编号 | 验收项 | 测试构造与故障注入方法 | 通过判定标准 |
| --- | --- | --- | --- |
| 1 | **`MetaStore` 合规套件与 `brew-metastore-local` 独占锁 / CRC32C Fail-Closed / 单库损坏隔离** | 对 `brew-metastore-local` 运行 `brew_metastore::conformance` 全部 5 项测试；对同一目录并发启动第二个可写打开实例；分别注入 ① 仅篡改单个用户库 WAL 帧 CRC32C、② 篡改 Engine 注册表帧、③ 仅破坏 `0x02` 派生缓存域后重启 | 合规套件 100% 通过；二次打开立即被独占锁拒绝；单库损坏仅拒绝打开该库（`DatabaseStatus::Corrupted`）而同 Engine 健康库正常读写；注册表损坏直接拒绝启动；派生缓存损坏自动清空并无损重建 |
| 2 | **原生 Group Commit：空闲零等待 + 繁忙合批 + 同组互斥写校验** | ① 单线程空闲提交 100 次测量单次同步延迟与合批大小；② 注入可控钩子短暂挂起首笔 `fdatasync`，同时并发提交 16 笔无冲突事务与 2 笔竞争同一 `VersionGuard` 的互斥事务，随后放行 | 空闲期单笔提交合批数恒为 `1`（零人工等待）；繁忙期 16 笔就绪事务合并为单次顺序写 + 单次 `fdatasync`；同组 2 笔互斥写入至多 1 笔成功，另一笔精确返回 `ErrorKind::WriteConflict` 且未落盘 |
| 3 | **Checkpoint 原子切换中途崩溃注入** | 在 `checkpoint()` 执行流中设 3 个故障注入点触发模拟崩溃并重启恢复：① `checkpoint.<new>.tmp` 写入一半；② `checkpoint.<new>.meta` 已 `rename` 但 `CURRENT` 尚未切换；③ `CURRENT` 已切换并 `fsync(dir)` 但旧 `wal.<old>.log` 尚未删除 | 3 个注入点重启恢复后所有已确认提交 **100% 精确保留且零重复**，未完成 `.tmp` 文件被安全忽略/清理，恢复后可继续正常写入与下次 Checkpoint |
| 4 | **安全水位推进与冷表基线保留** | 保持长事务快照 `S1` 固定在版本 `V1`，持续对热表 A 提交 500 次更新，同时保持冷表 B 与其索引定义全程未变更；在 `S1` 释放前后分别触发水位裁剪与 Cellar GC | `S1` 未释放前不裁剪 `V1` 所需历史且不删物理文件；`S1` 释放并推进水位后，旧 `commit/<ver>` 被批量清理，冷表 B 的 `baseline/<table_b>` 完好保留，重开库并清空派生缓存后表 A/B 均精确可读，且 GC 严格遵循先逻辑后物理顺序 |
| 5 | **OCC 核心冲突矩阵（同行不同列、并发 Upsert、无主键搬迁零冲突）** | ① 事务 T1 与 T2 基于同快照分别更新同一行的列 `c1` 与 `c2`；② T1 与 T2 并发对不存在的新主键 `k` 执行 `UPSERT`；③ 无主键表插入 2 条完全相同的行，在后台 Data Compaction 搬迁期间并发删除其中 1 条并提交 | ① T1 占位后 T2 立即 Fail-Fast 返回 `ErrorKind::WriteConflict`；② 并发 `UPSERT` 至多 1 笔成功，败者报 `WriteConflict` 绝不静默改写；③ 搬迁期间用户删除零冲突，最终表内精确剩余 1 条行，无复活或误删 |
| 6 | **超大写集保守升粗（`> 100_000` 键）内存保护与冲突零漏报** | 将 `occ_coarse_escalation_threshold` 设为默认 `100_000`（单测可配缩比值 + 全量 120,000 键压测），让大事务更新 120,000 行，观测 `active_intents` 内存释放与 `coarse_writers` 登记；同时并发发起针对重叠分区/表与非重叠表的读写事务 | 超阈值后细粒度键集立即释放、总 OCC 内存有界不膨胀；与升粗范围重叠的并发写全部确定性触发 `WriteConflict`（零漏冲突），无关表并发写不受阻塞 |
| 7 | **`Vat` Hot Log + `MetaStore` 精确引用无脑裂崩溃恢复** | 对热路径小事务依次注入 4 类崩溃并重启恢复：① `Hot Log` 已 `fdatasync` 但 `MetaStore` 未提交；② `MetaStore` 已落盘 `(txn_id, vat_lsn_refs)` 但内存 `MemTable` 未发布；③ 后台 `Vat` Flush 已写出 `.vortex` 但 `MetaStore` 未推进 `vat_flushed_commit_ver`/`vat_flushed_lsn`；④ `MetaStore` 已推进但旧 `Hot Log` 尚未截断 | ① 未引用脏尾被跳过并截断，未提交事务不可见；② 按 `MetaStore` 权威 `(txn_id, vat_lsn_refs)` 过滤并按 `CommitVersion` 重放完整恢复可见；③④ 既不丢行也不重复计行，联合视图 `MemTable ∪ Cellar` 与冷层单查结果完全一致 |
| 8 | **`CommitOutcomeUnknown` 冻结单库与健康库隔离** | 挂载两个独立原生库 `db_a` 与 `db_b`；在 `db_a` 提交的 `MetaStore` `fdatasync` 点注入模拟硬件 I/O 错误（分别覆盖底层实际已落盘与实际未落盘两种物理结果） | 返回 `ErrorKind::CommitOutcomeUnknown`、绝不自动重试、保留全部 WAL/Checkpoint 材料；`db_a` 立即冻结一切新事务与写入（`FrozenOutcomeUnknown`），而 `db_b` 的读写与提交全程不受影响；模拟修复后重开校验，`db_a` 中该笔事务精确呈现“完整生效一次”或“完全未生效” |
| 9 | **`brew-catalog` 歧义检测、重建新 `UUIDv7` 与预备语句路径遮蔽失效** | ① 构造名称 `x` 同时命中已挂载库名与 Schema 名，仅在一侧建表 `orders` 后解析 `x.orders`；② 同一事务内 `DROP TABLE t` 后重建同名 `t` 并提交/回滚，检查 `TableId` 与旧索引/视图依赖；③ Session 预备 `SELECT * FROM t` 后依次执行：新建同名 `TEMP TABLE t`、变更 `search_path` 并在前序 Schema 新建同名 `t` | ① `x.orders` 确定性报 `ErrorKind::Binding` 歧义，三段名精确命中；② 回滚保留原 `TableId` 与依赖，提交后新表获全新 `UUIDv7` 且旧依赖绝不凭名转移；③ 三种遮蔽/路径变化均触发 `ResolutionFingerprint` 失效并重新绑定命中正确目标 |
| 10 | **并发交错回滚/提交崩溃过滤与 `CommitVersion` 乱序重放** | ① 事务 A 写 Hot Log `LSN 10` 后主动回滚，事务 B 写 Hot Log `LSN 11` 并在 `MetaStore` 提交后立即注入崩溃重启。② 事务 C 写键 `kc`（`LSN 20`），事务 D 随后写另一键 `kd`（`LSN 21`）。让 D 先提交、C 后提交，在两者均未 Flush 到 Cellar 时注入崩溃并重启 | ① 重启后**仅恢复 B，绝不复活已回滚的 A（LSN 10）**。② 检查恢复时的应用顺序，确认先 D 后 C，各应用一次。核对 `kd` 和 `kc` 的值与原写入一致，各自的 `CommitVersion` 与崩溃前的提交记录一致 |
| 11 | **在途活跃事务阻塞 `vat_flushed_lsn` 推进与 `MetaStore` 提交记录钉扎** | 事务 A 写入 Hot Log `LSN 10` 并保持活跃可提交态；事务 B 写入 `LSN 11`、提交并触发后台 `Vat` Flush 与 `MetaStore` 水位裁剪；核验水位与提交记录状态后，让事务 A 完成提交并立即注入崩溃重启 | Flush 与水位裁剪后，`head.vat_flushed_lsn` 严格保持 `< 10`（未提前截断含 LSN 10 的热日志段），且所有恢复所需的未下沉 `MetaStore` `commit/<ver>` 记录均被钉扎保留未被提前裁剪；A 提交后崩溃重启，A 与 B 按精确 `CommitVersion` 顺序完整恢复、零丢失零重复 |
