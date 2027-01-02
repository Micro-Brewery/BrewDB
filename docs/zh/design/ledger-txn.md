# BrewDB Ledger、Cellar Catalog 与事务协议

中文 · [English](../../en/design/ledger-txn.md)

> **目标架构**　Cellar 定义统一的 Catalog 契约。独立模式使用内置的 `ObjectNativeCatalog`，BrewDB 托管模式由 `BrewCatalog` 将全部表元数据交给 `brew-ledger`。下文涉及 Head Log、Lease、对象路径和对象存储 2PC 的具体步骤仅适用于独立模式。

本文是 BrewDB 重写项目的第四份子系统详细设计文档，将[产品定位与设计目标（L0）](../arch/goal.md)、[总体架构（L1）](../arch/architecture.md)第 1、3、5、6 节、[Cargo Workspace、Crate 拓扑与基础契约](workspace.md)以及 [runtime.md](runtime.md) 与 [vector-engine.md](vector-engine.md) 中的资源与数据面契约，落实为 `brew-ledger`、`brew-txn`、`brew-cellar`（事务与并发协议面）与 `brew-catalog` 的工程级详细设计，完整覆盖 Store Contract（C1–C9）、`cellar/v1/` 存储布局与 Cellar 原生二进制 编码、Head/Window/Batch/Copy Rule、不确定写、租约 Fencing、读路径与双重编号（`commit` vs `seq`）、跨表 2PC 事务与一致性边界、并发写者与旁路维护、SQL Catalog 协同、协议不变量（I1–I16）以及模型检验与故障注入验收清单。

## 1. 元数据权属与提交边界

### 1.1 模块职责

独立模式下，Cellar 的数据文件与元数据统一存放在目标 `location`（`s3://`、`gs://`、`az://`、`file://` 或 `mem://`）下；对象存储模式下本地磁盘仅作为只读/加速缓存，**严禁任何提交横跨本地磁盘与远端对象存储**。

| Crate | 层级 | 直接内部依赖 | 核心职责边界 | 严禁越界行为 |
| --- | --- | --- | --- | --- |
| `brew-filesystem` | Layer 0 | `brew-common` | 统一路径和 URI、文件句柄、能力探测、条件写与本地直通 I/O 降级。 | `brew-runtime` |
| `brew-ledger` | Layer 1 | `brew-common` | BrewDB 级持久化元数据中心。为系统对象与托管表提供版本化键值存储、原子提交和恢复。嵌入式后端为 SlateDB。 | 不依赖 Cellar、SQL 或外部元数据数据库 |
| `brew-txn` | Layer 1 | `brew-common`, `brew-runtime` | 通用库级事务协议 Trait（`TransactionManager`、`Transaction`）、跨库 `MetaTransaction`（按需登记参与库，强制多库只读 / 单持久写库边界）与会话 `TransactionContext`（`Idle`/`InTransaction`/`Failed` + `TxnState` 双层状态机） | 不依赖具体存储格式或对象存储后端、不含 SQL 解析或 Catalog 逻辑 |
| `brew-cellar` | Layer 2 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-filesystem`, `brew-vortex` | 定义 `CellarCatalog`、表元数据模型、状态回放和读写语义。内置对象原生实现及其事务协议。 | 不依赖 `brew-ledger`、 `brew-catalog`、SQL 解析/优化/执行层或重型第三方格式生态 |
| `brew-catalog` | Layer 2 | `brew-common`, `brew-ledger`, `brew-txn`, `brew-cellar` | 统一 SQL 目录、名称解析、对象依赖与 DDL 协调。实现 `BrewCatalog`，由 Engine 注入 Cellar。 | 严禁绕过 `brew-cellar` 独立发布表定义；不持有物理数据文件所有权 |

### 1.2 一个表契约，两种元数据权威来源

`brew-catalog` 解析 SQL 对象名、检查依赖并路由请求。Engine 根据数据库注册信息选择实现。以 `warehouse.sales.orders` 为例，BrewDB 记录 `warehouse` 的注册信息。选定的 Cellar Catalog 负责 `sales.orders` 的稳定身份、版本与提交。SQL 目录缓存可以丢弃并重建。

| 持久化内容 | 独立模式 · `ObjectNativeCatalog` | 完全托管模式 · `BrewCatalog` |
| --- | --- | --- |
| Namespace、表名到 UUID 的映射、Schema、约束与属性 | Cellar 目录和表日志 | BrewDB Ledger |
| Action、快照、Checkpoint、内联记录和事务决议 | Head Log、Batch、根检查点、清单叶与事务对象 | BrewDB Ledger，包含完整恢复所需的历史 |
| 表内 FileSeq 预留上界 | 校验租约代际后通过 Head CAS 推进 | 按 TableId 以 Ledger 事务条件推进 |
| 数据文件、外置 DV、索引和 Blob | 表位置下的不可变文件 | 同一文件格式，文件仍在表位置，引用由 Ledger 管理 |
| 提交生效点 | 单表 Head CAS，跨表按下文 2PC 决议 | Ledger 持久化的原子提交决议 |

`CellarCatalog` 由 `brew-cellar` 定义，覆盖命名空间和表的创建、枚举、加载、重命名与删除，按版本加载读视图、校验预期版本、提交变更和查询不确定写的结果。调用方提交逻辑变更，无需持有 ETag 或拼装 Head 路径。两种实现共享 Action 语义、确定性回放、冲突规则和快照可见性。跨表写必须全成或全败，不承诺跨表快照隔离。

M2.1c 的 [CellarCatalog 契约](cellar.md#catalog-contract) 在同一 Catalog 内对一组表提交提供单一决议。表的名称仅在打开时解析，后续访问使用稳定 ID。按提交号读取历史由 Catalog 的保留历史支持，不能把表提交号转换成 Ledger Revision。 托管模式下，`brew-catalog` 中的 `BrewCatalog` 负责对接库级事务协议。对同一事务，`CommitStatus::Committed` 和 `Aborted` 分别对应 `Some(Decision::Committed)` 和 `Some(Decision::Aborted)`，`Unknown` 对应 `None`，查询错误独立传播。独立模式在 Cellar 内完成决议查询。

引擎、Cellar 和 Ledger 各自定义不可排序的 `TxnId`。一对一提交时，适配器可按相同 UUID 显式构造目标类型。独立的子事务必须分配各自的 ID，恢复时需要保留对应关系。SlateLedger v1 决议键仍为 `0x01` 加原 16 字节 UUID。升级前的未决提交使用原尝试 UUID 查询。

### 1.3 托管提交与恢复

1. 先写入不可变文件并确认可读。提交携带稳定表 ID、预期版本、事务 ID、Action 及新文件引用。
2. `brew-catalog` 的 `BrewCatalog` 将变更映射到 Ledger。对涉及目录和表的 DDL 或多表写，必须校验所有前置条件并原子发布。冲突不得部分生效。持久化决议后才返回成功。
3. 应答丢失时按原事务 ID 查决议。结果未知期间保留引用候选，禁止重新生成一次逻辑提交或提前 GC。重启从 Ledger 恢复目录、快照和事务决议。不可用时报告错误，禁止回退读取对象 Head。
4. 每张表同一时刻只有一个写入权威。托管路径不生成第二套 Head Log。切换模式必须显式迁移、隔离旧写者并核对版本和文件可达性。首版不假设支持在线迁移。

嵌入式后端使用 SlateDB，分布式部署方案待定。验收须覆盖两种实现的同一操作序列、并发版本冲突、提交后丢应答、重启、失败回滚、多表原子性及无双写。仅通过对象存储 C1–C9 无法证明托管实现达标。

#### M1.2b · Ledger 事务契约

`Arc<dyn Ledger>` 的异步方法均返回借用实现和输入的装箱 `Send` Future。当前内存后端每次调用为 Future 分配一次内存。契约仅依赖 `brew-common`，不暴露执行器和后端类型。在计算 Worker 外等待操作。`MemoryLedger` 在一次轮询内持互斥锁同步完成操作，持锁期间不挂起。锁竞争可能阻塞轮询线程。

未轮询的提交没有副作用。轮询后取消、超时或丢失应答时保留原操作及文件引用，优先按原 TxnId 查决议。未知时仅可用同一 ID 和相同操作重试，禁止推断回滚或释放文件。

成功发布的 Revision 严格递增，允许跳号。持久化后端重启后不得复用版本。活跃读视图依托后端 MVCC，长期业务历史和时间旅行归 Cellar 管理。

[Ledger 契约](../../../crates/brew-ledger/src/lib.rs) 通过 `System` 与 `Database(DatabaseId)` 隔离非空字节键。业务身份和键值编码归调用方管理。一次提交的全部变更共享同一 Revision，同名键删除重建后即使内容相同，旧版本条件也会失败。

通过 `LedgerRead` 点读和扫描。直接读取最新状态，分页从第一页起持有同一 `Ledger::snapshot()` 视图，初始空快照始终为空，不支持按任意历史版本创建快照。扫描按命名空间内键字节升序，空前缀匹配全部，页长必须为正。仅当还有可见记录时返回排他的续页键。直接扫描拒绝续页。事务分页期间保持暂存集不变。

通过 `Ledger::begin(txn_id)` 创建短期 `LedgerTransaction`，读取起始快照及暂存变更。未提交记录没有 Revision。同步 `apply` 每键仅暂存一个操作。`Put` 与 `Check` 的 `None` 要求键不存在，`Some` 要求精确匹配 Revision。`Delete` 要求精确版本。暂存出错或没有变更时拒绝提交，回滚或放弃不登记决议。

提交时原子检查所有条件。任一读取或写入的键、扫描的整个命名空间内前缀自开始后有变更均冲突，包括读取缺失、分页范围内幻读及创建后删除。将按键排序的操作（含条件和载荷）、读取键集合及命名空间与前缀集合绑定到事务 ID，隐式读取不绑定读值或起始版本。需要固定依赖版本时使用显式 Check。先匹配已有决议再检查冲突，同 ID 异操作报错，完全相同则返回原决议。成功原子发布所有变更及决议，冲突仅记录操作及终态 Conflict。

[`MemoryLedger`](../../../crates/brew-ledger/src/memory.rs) 显式创建独立内存实例。视图共享有序索引，首次写共享索引需复制键及记录指针，旧索引随最后一个视图释放。仅为活跃事务保留必要的删除版本，检测并发插入后删除。为支持幂等重试，实例保留原始操作及载荷、成功和冲突决议，内存随事务数增长。[契约测试](../../../crates/brew-ledger/tests/contract.rs) 覆盖公开实现。

持久化后端仍须在应答前持久化决议及对应变更。M1.2 使用 SlateDB，需明确格式校验、写者独占、持久初始化、恢复开销上界以及损坏和缺失数据的处理。M1.3 验证原子提交与决议恢复。

#### M1.2c-1 · SlateDB 接入验证

`brew-ledger-slate` 在此阶段仅提供[本地集成测试](../../../crates/brew-ledger-slate/tests/slate_contract.rs)，执行 `cargo test -p brew-ledger-slate --test slate_contract`。测试使用 Rust 1.91、SlateDB 0.19.0 和 object_store 0.14.2 的 `LocalFileSystem`，开启 `with_fsync(true)`，禁用定时刷新和 GC。Engine 尚未接入持久化 Ledger。

- 同一个 `SerializableSnapshot` 事务写入示例记录和决议。提交后默认读取已可见，`DurabilityLevel::Remote` 在显式刷新前仍不可见。写者调用 `flush` 并等待 `await_durable()`，确认两条记录具有同一提交序号后直接退出，跳过关闭流程。另一进程重开后核对载荷和原序号。该测试覆盖进程退出，断电恢复及 SlateDB 序号到 Ledger Revision 的映射仍待验证。
- 读取缺失键、扫描空前缀范围或只读取前缀第一页的第一条记录后，另一事务在对应范围内插入记录。原事务必须检测到冲突，读取不相交前缀的事务仍可提交。后续适配器需要单独处理冲突决议的持久化、同一 TxnId 重试和仅发布已持久化数据的读视图。
- object_store 原生本地后端不支持条件覆盖（If-Match），原生语义探针关闭 GC。生产路径使用 BrewDB 的条件写挂载，见 M1.2c-3b。

**存储适配边界。** BrewDB 对本地目录和对象存储统一使用 `brew_filesystem::FileSystem`。宿主按存储作用域解析挂载，将 `Arc<dyn FileSystem>` 交给持久化 Ledger 后端。仅 `brew-ledger-slate` 内部的 `SlateFileSystem` 为 SlateDB 实现 Arrow `ObjectStore`，将请求转发给该挂载。通用 Ledger 接口和文件系统公共 API 均不暴露 Arrow 类型。当前 S3 后端在内部使用 `object_store` SDK，后续可独立替换 SDK 和 HTTP 客户端。

适配器必须限定 Ledger 的键前缀，保留版本条件、错误分类与持久化保证。禁止用先读后写模拟 CAS。对无法保证的操作显式返回不支持，启用依赖这些操作的功能前先验证后端能力。当前直接使用 SlateDB 本地后端的测试只验证原生语义。

#### M1.2c-2 · SlateLedger 持久化后端

宿主在 Tokio 运行时中将独立的挂载和专用非空前缀传给 [SlateLedger](../../../crates/brew-ledger-slate/src/lib.rs)。`create` 仅初始化空目录，在前缀下条件创建 `IDENTITY`，并在 `db/` 中持久化相同标识。`open` 校验格式、Manifest 和库内标识。初始化中断留下的目录需显式处理。一个前缀只允许一个活跃写者，交接前调用 `close`。当前不接入 Engine，断电恢复仍需单独验证。

[编码](../../../crates/brew-ledger-slate/src/codec.rs)使用单字节标签隔离内部元数据、事务决议、系统记录及数据库记录。数据库记录的键包含固定宽度数据库 ID，业务键保留原始字节顺序。编码后的键最长 65535 字节。记录和成功决议取 SlateDB 原生提交序号作为 Revision。成功事务同时写入最新成功标记，只有该盲写标记通过 `unmark_write` 排除写冲突。初始标记缺失表示从未成功提交。冲突仅登记终态，不能推进 Revision。决议保留规范化的完整操作、载荷及读取依赖，空间随事务数增长。

[事务](../../../crates/brew-ledger-slate/src/transaction.rs)使用 `SerializableSnapshot` 及原生 MVCC。分页注册完整前缀读范围。并发提交共享发布屏障直到 `await_durable` 完成，SlateDB 按自身周期批量刷盘。新读视图在固定序号时短暂独占屏障，可能等待正在刷盘的提交。已固定的快照仍可读取。提交首次轮询后由后台任务继续处理，调用方取消等待不撤销提交。持久化结果未知时拒绝新视图，重开后按原 TxnId 查询。并发重试必须解析获胜决议。

[文件系统适配](../../../crates/brew-ledger-slate/src/fs.rs)仅在本 crate 内实现。阻塞目录操作交给 Tokio 阻塞线程。分段上传暂存各段直到完整发布，大对象会产生内存开销。资源准入和性能仍需评估。

#### M1.2c-3a · 写者独占和显式接管

`open` 拒绝第二个写者。正常交接先等待 `close` 成功，再打开同一前缀。每个 Ledger 使用独立、互不嵌套的专用前缀。只允许可信宿主管理该目录或对象集。

- 支持 `PREFIX_LOCK` 的本地挂载在阻塞线程上非阻塞独占锁定目录 inode。锁冲突立即失败，`takeover` 也不能抢锁。不得从外部移动、替换目录或混用不同挂载机制。进程退出释放锁。以 `ExpectCurrent` 校验 SlateDB Manifest 的写者代次。
- 对象后端通过条件创建或 CAS 发布 `OWNER`。记录包含格式版本、预留的 SlateDB 写者代次、空闲/占用/初始化状态和随机标识，避免相同内容复用 ETag。初始化未完成时拒绝打开和接管。正常关闭先停库，再按原 ETag 释放所有权，保留代次。没有超时或心跳。异常退出、丢失关闭应答或仅丢弃句柄都不能证明所有权已释放。
- 确认需要接管后显式调用 `SlateLedger::takeover(fs, prefix)`。从预留代次和 Manifest 当前代次的较大值递增，用 `AssignIfGreater` 交给 SlateDB 隔离旧写者及其 WAL。延迟的旧打开请求不能自动递增重抢。首次迁移没有 OWNER 的历史对象库前必须停掉所有旧版本写者，禁止新旧版本混跑。损坏的 OWNER 或未完成初始化需要人工恢复，禁止直接删除控制对象解锁。
- OWNER 协调前缀的打开和释放，连接初始化结束前执行最后一次所有权校验。预留 OWNER 不代表交接完成。在 SlateDB 隔离旧代次和 WAL 前，旧写者仍可能确认已持久化的事务，新写者必须恢复该事务和决议。以接管成功返回新句柄为交接完成点。提交结果不确定时，按原 TxnId 向新写者查询。
- 常规读取、扫描、事务操作和提交均不访问 OWNER。操作检查本地 Ledger 状态和 SlateDB 原生关闭通知。SlateDB 后台刷新写者 Manifest，默认周期为 1 秒，发布 WAL 时也可发现隔离。无额外心跳。新写入需通过原生隔离和持久化确认。重放已有决议不产生新写入。
- 在观察到隔离前，旧实例可能返回过期元数据，包括尚未看到的决议。进程暂停或网络故障期间，此窗口没有确定上限。使用新实例前须将客户端流量从旧实例切走。观察到关闭后，已固定的快照及事务本地写集也拒绝新读取。在途调用可能与交接重叠。

#### M1.2c-3b · 原生 GC 与压实

`SlateLedger` 在创建、打开和显式接管时均启动 SlateDB 自带的[后台回收器](../../../crates/brew-ledger-slate/src/gc.rs)。沿用 0.19 的目录默认值，每 600 秒检查一次，文件至少保留 300 秒。压实检查点默认保留 15 分钟，可能继续保护输入 SST。达到年龄仅代表有资格进入检查，实际删除取决于对应资源的引用和安全边界。生产路径不开放缩短保留时间的参数，不运行克隆分离任务。

| 资源 | 处理方式 |
|---|---|
| Manifest、压实任务元数据 | 启用 `boundary_files_enabled`。先通过条件写推进各自的持久边界，再删除过期文件。边界更新失败时跳过对应删除。 |
| 普通 WAL、SST | 由 SlateDB 结合恢复范围、活跃引用和压实进度选择可回收文件。 |
| 零字节 WAL 隔离标记 | 设置 `wal_fence_options = None`，不删除，防止旧写者恢复后重新占用已隔离的位置。 |
| `OWNER`、`IDENTITY`、事务决议 | 所有权和身份对象在数据库目录外。成功及冲突决议仍是活跃 KV，不按年龄过期。重试期限明确前，决议和隔离标记会持续占用空间。 |

故障测试暂停旧写者，允许它在旧 Manifest 删除后恢复。底层条件创建可以再次成功，SlateDB 写后校验持久边界并拒绝该写者。下一轮清除孤立对象。单次管理命令返回成功不能证明每项任务成功，验收需要核对边界、实际对象与重开结果。

后端测试在独立前缀上缩短回收等待，验证本地目录和 MinIO 的 Manifest 回收与第二轮边界 CAS。本地子进程在首次实际删除后退出，父进程重开并继续回收。测试中的零最小年龄仅用于隔离的受控场景。此验证不涵盖断电、真实云服务或 Cellar 表数据 GC。

#### M1.2c-3c · Ledger 可观测性

启动时将服务注册表传给 `MemoryLedger::with_metrics` 或 `SlateLedger` 的 `create_with_metrics`、`open_with_metrics`、`takeover_with_metrics`。原入口默认关闭指标。同一注册表中每种后端注册一次，由宿主共享句柄。Slate 打开失败不会发布描述符。替换已注册实例时需更换注册表，当前不支持在原注册表中热替换。

- 两个后端直接使用 [LedgerMetrics](../../../crates/brew-ledger/src/metrics.rs)。`ledger.operations`、`errors`、`duration` 按后端和操作统计已完成调用。耗时取整到微秒，上限 60 秒。失败同时计入完成和错误。活跃视图统计客户端持有的快照和事务。未轮询的提交没有结果。Slate 后台任务从开始执行时计时，调用方放弃等待后仍记录结果。`ledger.transactions` 区分提交、冲突、已验证的重放和错误，冲突属于正常决议。
- `ledger.fenced` 在每个已注册句柄首次观察到原生 `Closed(Fenced)` 时记一次。空闲句柄可能直到下次操作或关闭时才记录。`ledger.durable_wait` 记录发布时等待原生持久化的时间。不同调用的时间可能重叠。[Slate 适配层](../../../crates/brew-ledger-slate/src/metrics.rs) 每轮采集读取一次原生快照，跨压实 Worker 汇总。仅以固定标签区分缓存结果、条目类型和 GC 资源，不导出键、前缀、事务 ID 或 Worker ID。
- 本地、内存和 S3 挂载在共享前通过 `with_metrics` 启用[键操作指标](../../../crates/brew-filesystem/src/metrics.rs)。统计完成的原语、包含条件失败在内的错误、纳秒耗时及成功载荷字节。组合调用可能触发多次原语。S3 HTTP 计数包含探测和重试。在独立挂载上用区间差值估算放大，后台维护也可能计入同一窗口。见[性能报告](../../perf/6-ledger.md)。

#### M2.2 · Cellar 编码与 Catalog 持久化

M1 的 Ledger 提供通用键值、命名空间、快照、条件事务和决议查询。`DatabaseId` 用于隔离存储作用域。M1 不定义数据库注册记录、业务索引或编码。

M2.2a–d 在 `brew-cellar` 依次定义[表元数据](cellar.md#cellar-metadata)、提交、清单与检查点编码，验证恢复后再接入托管目录。Ledger 只保存字节。

M2.2e 在 `brew-catalog` 先评审数据库、Schema、表和视图的逻辑模型，明确身份、名称冲突域、对象依赖、生命周期和事务可见性。区分 SQL 目录对象、恢复所需的注册信息与运行时挂载。

M2.2f 根据已确认的语义设计持久化映射。逐项区分需保存的事实与可重建状态，再确定记录、索引、版本兼容和原子更新条件。由映射需求决定是否需要独立的持久化类型。通用 Ledger 接口保持对 SQL 模型无感知。

**M3.4 装配边界**。`brew-engine` 的 `DatabaseManager` 按需打开并复用 `AttachedDatabase`，卸载仅释放运行时挂载。私有构造方法按引擎名分派。Cellar 先接入托管 `BrewCatalog`，独立模式接入后按属性选择 `ObjectNativeCatalog`。两种模式共享 Cellar 引擎。未知引擎打开失败。暂不引入独立工厂或扩展注册接口。

#### M1.3 · 条件事务与决议恢复

[SlateLedger 提交路径](../../../crates/brew-ledger-slate/src/transaction.rs)把用户写集、最新成功版本标记和成功决议放进同一笔原生事务。条件不满足或原生事务冲突时，先放弃数据事务，再以独立事务有条件地登记冲突决议。若另一提交已抢先登记同一尝试，等待发布完成并核对原操作。只有成功写入推进 Ledger 的业务版本。

| 观察结果 | 调用方处理 |
| --- | --- |
| `Some(Committed(r))` | 采用原版本 r，不再次发布。 |
| `Some(Conflict)` | 该事务已结束。重新读取并改变计划时分配新 ID。 |
| `None` 或查询失败 | 保留原事务 ID 及相关文件。恢复可用后查询，必要时用相同 ID、条件、载荷和读依赖重试。不能推断回滚。 |

Unix 本地进程测试在下列位置暂停子进程，由父进程终止后重开同一目录。F1 在原生提交前，写集和决议都应缺失。F2 在原生提交后、等待持久化前，测试关闭定时刷盘并检查持久化序号尚未覆盖本次提交。F3 在持久化成功后、返回应答前，必须恢复全部写入和原决议。一般情况下，等待持久化期间崩溃可能发生在存储已生效后，恢复只能看到完整提交或完全未提交。进程终止不覆盖物理掉电。MinIO 单独验证显式接管后的决议恢复。

本地复现命令

```sh
cargo test --locked -p brew-ledger-slate --test ledger mixed_transactions_match_memory_and_local_slate
cargo test --locked -p brew-ledger-slate --lib transaction::recovery::crash_boundaries
```

**TODO · 决议回收**。当前保留完整事务记录。确定重试期限、调用方恢复进度和过期事务的拒绝语义后，再设计清理机制。保持现有 WAL 刷盘和发布锁策略。

### 1.4 独立模式的协议范围

第 2 节定义 `brew-filesystem` 的条件写要求。其后涉及 Head Log、租约、目录布局、检查点、2PC 文件和 GC 的协议与故障用例归 `brew-cellar` 内置的 `catalog::object_native`。独立调用方无需启动 BrewDB 或依赖其 Ledger。

## 2. 存储原语、本地耐久边界与 Store Contract（C1–C9）

### 2.1 仅依赖两个条件写原语

整个 Metastore 与数据提交协议不依赖外部数据库、ZooKeeper/etcd 或分布式锁服务，仅要求目标存储提供两个条件写原语：

1. **Create-if-absent（`put_immutable`）**：用于日志不可变对象（`wal/` 批、`checkpoints/`、`records/` 溢出载荷）、跨表事务决策（`transactions/<id>/decision`）以及新建数据文件、Deletion Vector 和 Blob。S3 使用 `If-None-Match: *`，GCS 使用 `ifGenerationMatch=0`，本地目录通过临时 staged file 落盘后 `link` 到目标路径。当创建失败（含传输错误）时，读回目标对象并在字节完全一致时视为成功（本地路径同时确认文件与目录刷盘完成后再返回成功）。
2. **Compare-and-Swap on version（`CAS` / `If-Match` on ETag）**：仅用于两种可变对象——每条 Head Log 的 `head` 与 `leases/*.json`。打开位置时必须执行 **`probe_conditional_writes`**，拒绝接受条件参数却静默忽略它们的存储后端（若连接中断，探针重发并读回独占探针对象判定是否已落地）。

关键行为约束：
- **版本永不复现**：一旦 `head` 从版本 `V` 前进，后续任何写入都不得重新产出 `V` 的 ETag（否则延迟抵达的条件为 `V` 的旧 CAS 会误命中）。`head` 内的 `commit`、租约 `lease` generation 与 `floor` 单调增长，确保 `head` 字节永不重复。
- **上传与 Head CAS 并发独立**：数据文件、Blob 与溢出载荷上传完全并发执行，绝不经单线程串行漏斗，仅对同一对象路径保序。

### 2.2 本地目录（`file://`）耐久机制与承诺边界

本地目录与对象存储运行**完全相同的 Head Log、Lease Fencing、Copy Rule 与恢复协议**，专供开发、测试与单机部署，**仅承诺进程崩溃或强杀（`SIGKILL`）安全，明确不承诺操作系统崩溃或掉电安全**：

- **不可变创建（`put_immutable`）**：写入临时 staged file → `sync_all`（macOS 下为 `F_FULLFSYNC`）→ `link` 至最终路径 → 对父目录执行 `sync_all`。绕过可变对象发布锁；字节相等的重试仍须先确保文件与目录持久后再返回。
- **可变写与 CAS（`head` / `lease`）**在发布锁外依次持久化目录时间戳下界并同步暂存文件。在分片锁内复核版本并原子替换文件，发布后同步父目录及其祖先。
- **不确定写读回屏障**：本地目录在解决不确定写而读回可见 `head` 时，先同步返回的文件描述符及其目录祖先后再采信结果。
- **无跨介质提交**：当目标 `location` 为对象存储时，所有被 Head 或 Record 引用的数据文件、DV、Blob 必须在提交前上传至目标 `location`，本地磁盘仅作可随时丢弃的缓存。

### 2.3 Store Contract（C1–C9）

以下 9 条存储契约对所有后端（S3/GCS/Azure、`file://`、`mem://`）统一生效；每条契约须配备正向合规测试与移除/破坏对应保障的负例对照测试（如忽略条件的包装存储必须令 C1–C3 失败）：

M0.4a 在 `FileSystem` 上统一异步键操作。`LocalFileSystem::at` 要求独占管理的 Unix 目录支持 flock、硬链接与纳秒级修改时间。每个父目录在 `.brew-fs` 下保留时间戳下界及分片锁。进程中断可能留下隐藏暂存文件。阻塞操作由 I/O 工作线程执行，`S3FileSystem` 不持有执行器。S3 兼容性仅在 MinIO 验证。

| 编号 | 存储后端必须满足 | 协议依赖原因 | 合规验证方法 |
| --- | --- | --- | --- |
| **C1** | 对同一对象名的并发创建至多接受一个，并永久保留首个写入的字节 | 不可变对象永不改变，多方安全并发封批（Sealer）与 2PC Decision 唯一性 | 多客户端多轮并发创建同名对象：每轮恰好 1 成功、其余报冲突，读回必为胜者字节 |
| **C2** | 条件为版本 `V` 的写入仅当对象仍处于 `V` 时生效，并发竞争 `V` 至多 1 胜者，并返回新版本 | Head CAS 是唯一提交与定序点 | 多轮并发 CAS 同一版本 `V`：每轮恰 1 胜者；旧版本 CAS 被拒；返回版本可条件化下一次 CAS |
| **C3** | 严格强制条件写，绝不接受却静默忽略条件 | 否则静默丢失已确认提交 | 打开期 `probe_conditional_writes`，以及丢弃条件的负例包装必须触发 C1/C2 失败 |
| **C4** | 绝不为不同字节重新签发已出现过的版本（ETag） | 防止延迟抵达的旧版本 `V` CAS 覆盖新 Head | 改写对象为不同字节后再以首个版本做 CAS：必须拒绝 |
| **C5** | 对延迟或重试到达的条件写按其实际生效时刻的当前版本校验 | 丢失应答会遗留在途 CAS 副本 | 代理截留 CAS 待竞争写入落地后释放：旧 CAS 必须被拒 |
| **C6** | 写入一旦成功返回，后续任意客户端的 GET 必须返回该版本或更新版本 | 缺失被引用对象是硬错误，绝非空集（I4） | 每次写成功后由另一客户端立即 GET，必见该版本或更新版本 |
| **C7** | 携带当前版本的 `If-None-Match` 返回 `304`（零 body），旧版本返回完整对象体 | 单请求热轮询 | 分别以当前版本与旧版本发起条件 GET 验证 `304` 与 `200` |
| **C8** | `LastModified` 由存储端时钟设置，存储节点间时钟偏差处于安全裕量内 | GC 在存储端时钟上比较 Head 与对象年龄，不跨机比对本机时钟 | 多客户端顺序写入，`LastModified` 不回退超过容忍裕量 |
| **C9** | 本地目录：每个已返回的写入在进程崩溃后仍存在 | 已确认状态经重启不丢失 | 进程强杀测试套件：操作间随机 `SIGKILL` 后重开，全部已返回写入均存在 |

> 注：GC 仅对 `LIST` 要求最终完备性（某次遗漏的对象只会导致延迟回收，在下一轮扫描清理，永不影响正确性）。

## 3. 存储布局（`cellar/v1/`）与编码规范

### 3.1 `cellar/v1/` 统一存储布局

所有数据库与表均在同一 `location` 根路径 `<location>/cellar/v1/` 下按前缀隔离、名称永不复用的规则组织：

```text
<location>/cellar/v1/
├── catalog/                                   # Name Registry：同构 Head Log（命名空间、库/表目录映射、SQL 对象定义与依赖）
│   ├── head                                   # 可变，仅 CAS 替换
│   ├── wal/<first_commit>                     # 20 位零填充不可变批对象
│   └── checkpoints/<commit>                   # 20 位零填充检查点
├── leases/
│   └── consumer-<slot>-<digest>.json          # 多表共享消费槽写单元租约（及其 -request.json 礼让交接请求）
├── transactions/
│   └── <txn_id>/
│       ├── intent                             # 跨表 2PC 意图（Cellar 原生二进制）：参与表列表、各自租约 generation、截止时间
│       └── decision                           # 跨表 2PC 唯一决策（Cellar 原生二进制，create-if-absent：Commit | Abort）
└── tables/
    └── <slug>-<uuidv7>/                       # 每表独立目录与独立 Head Log（删表重建必铸新目录）
        ├── head                               # 可变，仅 CAS：format, features, incarnation, commit, window, batches, floor, floor_checkpoint, newest_payload, lease
        ├── wal/<first_commit>                 # 不可变批对象（20 位零填充，如 00000000000000000041），按序存放原始记录字节
        ├── records/<commit>-<attempt>         # 超过溢出阈值（16 KiB）的记录载荷对象，带 BLAKE3 校验
        ├── checkpoints/<commit>               # 含完整清单根的检查点
        ├── manifests/<uuidv7>                 # 共享不可变叶
        ├── objects/blobs/<blake3>             # 非 location 数据路径表的按内容哈希 Blob（兼容外置数据路径）
        ├── leases/
        │   ├── writer.json                    # 单表写者租约（JSON）
        │   └── writer.json-request.json       # 礼让交接请求（JSON）
        ├── dropped                            # 删表标记（写入时刻作为保留计时起点）
        └── data/
            ├── <shard>/<file_seq>.vortex      # 由 FileSeq 推导的不可变文件
            └── <table_id>/
                ├── deletions/
                │   └── delete_<uuidv7>.arrow  # 键/位置 Deletion Vector（含 delete_sequence 合并文件）
                ├── blobs/
                │   └── <uuidv7>               # Schema、表级统计、NDV HLL Sketch、冷层统计/Bloom、全局字典块
                └── index/
                    ├── pk/
                    │   └── <file_id>.sst      # 自研 4 KiB 对齐不可变全表主键 LSM-SST（primary_key_lsm_v1，元数据托管于 Head Log 与 Checkpoint）
                    └── sec/
                        └── <index_id>/
                            └── <file_id>.idx  # 可选辅助/跳过加速段（如 64-bit 3-gram 签名段）
```

命名不变量：
- **20 位零填充提交号**：`wal/<first_commit>` 与 `checkpoints/<commit>` 中提交号统一零填充为 20 位十进制数，使字典序与数值序完全一致。
- **名称永不复用、不含节点标识**：每个路径名由提交号、`cas_nonce`、`FileSeq` 或 `uuidv7` 唯一决定，永不嵌入主机名、进程号或盘符。
- **未来多写者所有者前缀**：多写者并发向同一表创建对象时，对象名携带 `<kind><unit>.<generation>` 归属标识，确保不同写单元或不同代际永不撞名。
- **相对路径定位**：表条目在 `location` 内以相对路径 `tables/<slug>-<uuidv7>/data` 记录数据目录，打开时相对当前 `location` 解析，保证复制或迁移后的 `location` 完全自包含。

### 3.2 编码规范（Cellar 原生二进制 + JSON Lease）

| 对象类别 | 编码格式 | 演进与校验硬规则 |
| --- | --- | --- |
| `head`、Record、`wal/` Batch、Checkpoint、`transactions/<id>/{intent,decision}` | **Cellar 原生二进制** | 各对象共享基础编码规则，按访问方式选择布局。Head 和 Batch 保留记录原始字节，封批直接复制。映射条目排序，协议字段禁用浮点数，区分零值与缺省。遇到未知格式、必需读特性或 Action 时拒绝打开（I11）。新写入约束在构造记录时执行，保证 `apply` 能回放历史日志和检查点。 |
| `leases/*.json`、`<lease>-request.json` | **JSON** | 人类可读、便于运维诊断；包含实例身份、进程 ID、租约代际 `generation`、交接目标与请求 ID |

**表级格式演进（`format` + `features`）**：
- `head.format` 标识 Head、Record 与 Batch 的基础编码版本；
- `head.features` 列出超越基础 `format` 的必需特性清单：协议内置 **`newest-payload`**（表示该 Head 可内联最新溢出记录的载荷），同时承载 BrewDB 特性（如 **`vortex_brew_ext_v1`**、**`primary_key_lsm_v1`**、**`global_dictionary_v1`** 等，详见 [cellar.md](cellar.md) 第 2–5 节）。任何不识别清单中某项特性的读者或写者必须 Fail-Closed 拒绝操作，防止旧版本在下次 CAS 中静默丢弃字段导致引用悬空。

## 4. Head、写路径、Copy Rule 与不确定写

### 4.1 Head 结构定义

`head` 是单条 Head Log 唯一被 CAS 替换的元数据对象，其体积（不含 `newest_payload`）严格受预算 `H = 128 KiB` 约束：

| 字段 | 含义 | 设计目的 |
| --- | --- | --- |
| `format` | Head、Record 与 Batch 的编码版本号 | 不识别该版本的读者立即拒绝（I11），并保证所有 Sealer 产出逐字节一致的批对象 |
| `features` | 除 `format` 隐含能力外所需的具名特性清单（如 `newest-payload`、`vortex_brew_ext_v1`） | 语义演进无需升级大 `format` 即可 Fail-Closed 拦截旧节点（I11） |
| `incarnation` | 日志创建时生成的 16 字节随机标识 | 同名删表重建绝不与旧表的对象、批或 attempt 混淆 |
| `commit` | 最新已接受记录的稠密提交号（`CommitNumber`） | 唯一命名当前状态；读者轮询、恢复与 GC 均以 `commit` 比较 |
| `window` | 截止 `commit` 的最新已接受记录列表（按旧到新排列，保存原始编码字节） | 热读 1 次 GET 获最新变更；写入仅需上传 + 1 次 CAS；受预算 `H` 约束 |
| `batches` | 已封批列表（仅存每批最后提交号，严格递增，覆盖 `floor + 1` 至 `window` 首提交 `- 1`） | 变长批无法算术推导；冷开直接按列表并发 GET，无需慢速且可能暴露未提交对象的 `LIST` |
| `floor` | 最新已发布 Checkpoint 的提交号 | 读者冷开起点与 GC 日志清理边界，随提交原子发布 |
| `floor_checkpoint` | `checkpoints/<floor>` 对象的 BLAKE3 摘要 | 防止旧 Checkpoint 被 GC 清理后，被 Fence 写者的延迟上传重新创建出不同字节 |
| `newest_payload` | 最新记录溢出载荷的内联副本（当载荷 `<= 4 MiB` 时设置，计于 `H` 之外） | 允许最新溢出记录的 `records/<commit>-<attempt>` 与 Head CAS 并发上传省去 1 次 RTT；下一次 Head CAS 前必须确保对象已落盘 |
| `file_seq_high_water` | 表级 Head 已预留的最大文件号，初始为 0 | 校验租约并以当前值为条件执行 CAS。单独预留只改变 Head 版本和上界，不推进 commit 或 seq。后续写入必须保留最新上界。 |
| `lease` | 本日志主写者的租约代际号（`LeaseGeneration`） | 接管时单次 CAS 提升 `lease` 立即使全部旧写者后续 CAS 失败并停止；旁路维护/多写者子单元代际存于表状态内 |

每条 Record 携带 `cas_nonce`、写者 `lease` generation 及载荷（Cellar Actions、Guards、以及所引用每个 Blob 的相对键、长度与 BLAKE3 摘要）。每表 `seq` 高水位、未决 `Prepare` 预留与源位点均存于表状态而非 Head 顶层字段，避免 Head 随分区或事务数膨胀。

`cas_nonce` 仅在独立后端标识一次物理条件写，原样重发时保持不变。同一 Cellar 事务的 Prepare 和 Resolve 各自核实写入结果，共用逻辑 `txn_id`。

### 4.2 完整协议常量表

以下常量均为协议内部常量（非用户调优开关）：

| 常量 | 含义 | 固定值 |
| --- | --- | --- |
| `H` | Head 字节预算（不含 `newest_payload`） | **128 KiB** |
| `B`, `K` | 单个 Batch 的字节预算与记录条数上限 | **64 KiB**、**64 records** |
| `R` | 单条记录内联/溢出边界 | 上限 **32 KiB**；**`> 16 KiB`** 的载荷溢出至 `records/<commit>-<attempt>` 并附 BLAKE3 摘要 |
| `Newest payload bound` | 溢出载荷允许随当前 Head 内联以并发上传的最大体积 | **4 MiB** |
| `M` | `window` 之外的 Head 固定与批索引开销（批索引上限 **1,024** 条） | 由上述参数推导，必须满足 **`R <= B`** 且 **`H >= B + R + M`** |
| `Checkpoint cadence` | 超过 `floor` 多少个已封批后触发后台 Checkpoint | **8 batches**（或批索引上限的一半取较小者）；最多滞后 **32 batches** 触发写反压 |
| 清单叶上传 | 发布根前并发写入新叶 | 对象存储 **32**，本地目录 **2** |
| `Log retention` | `floor` 越过后日志对象（Batch / 溢出载荷 / 旧 Checkpoint）保留时长 | **10 min**（基于存储端 `LastModified`） |
| `T` | 已退役数据文件、Deletion Vector 与 Blob 保留时长 | **1 h**（GC 实际等待 **`T + T/12`** 覆盖跨机时钟率差） |
| `S` | 副本视图滞后（View Lag）：副本查询必见开始前至少 `S` 已确认的所有提交 | 默认 **1 s**（`S = 0` 为严格线性读），自发出确认 GET 起算 |
| `G` | Head 确认读超时（`HEAD_CONFIRM_DEADLINE`） | **10 s**，自发出确认 GET 起算 |
| `Evidence horizon` | Checkpoint 保留已接受 `cas_nonce` 证据的时间地平线 | **1 h**（按首次承载该记录的批的存储时间计时） |
| `Lease duration` | 写者租约有效期与续约周期 | **30 s**，每 **`1/3`**（**10 s**）续约；写者 Gate 提前 **`1/12`**（**2.5 s**）关闭 |
| `READ_BACK_WAIT` | 提交结果未知时，写节点阻塞该表目录读等待后台收敛的上限 | **1 min** |
| `2PC Coordinator deadline` | 跨表 2PC 协调者尝试写入 `commit` 决策的截止时限 | **60 s** |

### 4.3 写路径与 Group Commit

写入先在写者本地 Mem-tier 缓冲聚合并在确认点（SQL `COMMIT`、流式源位点确认、新鲜度或缓冲阈值）通过单次远端提交落盘；`Writer::prepare_group` 支持将等待同一 Head 版本的多个待提交载荷合并进单条记录（Group Commit），单次提交至多等待前方 1 个在途 CAS。

```mermaid
sequenceDiagram
    autonumber
    participant C as SQL Client / Source
    participant W as Writer (Cellar)
    participant M as In-Memory State / Mem-tier
    participant S as Target Location

    C->>W: DML bursts / INSERT / UPSERT
    loop buffer until acknowledgement point
        W->>W: allocate per-table seq
        W->>M: publish locally (Mem-tier, deletion index, PK index)
    end
    Note over W: Acknowledgement point (SQL COMMIT / source checkpoint / threshold)
    opt Insufficient reserved file numbers
        W->>S: Fenced Head CAS to reserve a fresh FileSeq range
        S-->>W: Confirm new Head version before issuing IDs
    end
    W->>S: Parallel PUT data/<shard>/<file_seq>.vortex, deletions/delete_<uuidv7>.arrow, blobs/<uuidv7>
    W->>W: Evaluate guards locally against state at Head version V (incl. seq monotonicity)
    opt window exceeds H or count budget
        W->>S: Ensure oldest final batch wal/<first_commit> exists (put_immutable)
    end
    W->>S: CAS PUT head (If-Match: V) with window + new record (+ concurrent newest_payload object if spilled <= 4 MiB)
    alt 200 OK (Accepted)
        S-->>W: new ETag
        W->>M: state.apply(&commit) & mark committed
        W->>C: Acknowledge SQL COMMIT / source position
    else 412 or transport error (Ambiguous!)
        W->>S: GET head & resolve cas_nonce via PreparedAttempt
        Note over W: Single writer: fenced or resolve/resend<br/>Concurrent writers: check guards/footprints & retry
    end
    W-->>S: Background: seal final batch wal/<first_commit>, stage checkpoints/<commit> (published on next CAS)
    Note over W,S: NEVER acknowledge client or source before Head CAS succeeds (I2)
```

关键写路径规则：
- **严禁 CAS 前确认（I2）**：任何已上传的数据文件或本地缓冲均不构成提交依据；仅当覆盖该记录的 Head CAS 返回成功后方可确认 SQL `COMMIT` 或流式源位点。
- **`newest_payload` 并发上传守卫**：当记录载荷 `> 16 KiB` 且 `<= 4 MiB` 时，将其内联进本次提交的 `head.newest_payload`，并与 `records/<commit>-<attempt>` 对象上传并发执行，省去 1 个串行 RTT；下一次 Head CAS（无论原写者还是新接管写者）必须先确认该溢出对象已存在（必要时直接从 `head.newest_payload` 补写），随后才能发出不含 `newest_payload` 的新 Head。

### 4.4 Copy Rule（批切分与窗口截断铁律）

每一条高于 `floor` 且已离开 `window` 的记录，都必须存在于 `head.batches` 列出的某个不可变批对象中，且该批对象在 `head` 丢弃对应记录前就已存在。六个子规则缺一不可（每一条均须在模型检验中配备移除后的负例对照）：

1. **确定性切分（Deterministic cut）**：从 `window` 首提交 `a` 开始的批，其结束提交固定为 `c = min(a + K - 1, 使 records[a..=c] 总编码字节 <= B 的最大 c)`。切分仅依赖不可变记录序列 `a..`，与 Sealer 读到哪一版 Head 无关。
2. **仅对已观测 Head 中的 final 批封批**：只有当某个已观测到的 Head 满足 `window` 已内联包含 `c + 1` 或已达 `c = a + K - 1` 时，批 `a..=c` 才成为 **final**。**严禁从尚未发布的拟议 Head 封批**，否则并发竞争写者可能把落选提案写入同一批名导致读者读到脏记录。
3. **任意节点均可封批**：任何观测到 final 批的写者或维护者均可经 `put_immutable` 写出 `wal/<a>`；所有合法 Sealer 必然产出逐字节完全相同的对象。
4. **先存在后丢弃，且精确登记范围**：仅在确认 `wal/<a>` 已存在后，Head CAS 方可从 `window` 丢弃 `a..=c` 并将 `c` 追加至 `batches`；否则滞后读者将既找不到内联记录也找不到批对象。
5. **原始字节计数不重编码**：`B` 与 `H` 按记录原始编码字节计，Sealer 直接拷贝原始字节。
6. **`floor` 仅推进至批边界，Checkpoint 约束批索引**：`floor` 只能落在某个已封批的末尾 `c`，使每个批要么整体保留要么整体可回收；每积累 8 个已封批（最多允许滞后 32 批后写反压）即在后台生成 Checkpoint 并在下次 CAS 推进 `floor` 并裁剪 `batches`，确保 `batches` 远未达到 1,024 上限。

### 4.5 不确定写（Uncertain Writes）处理协议

任何失败的 Head CAS（**包括 `412 Precondition Failed`**，因为底层 HTTP/对象存储客户端可能在 5xx 后自动重发条件 PUT 导致二次请求自冲突）均具有歧义。每条记录在发送前固定唯一 `cas_nonce` 并保留 `PreparedAttempt`（原始字节 + 原条件 ETag `V`）。所有失败 CAS 必须先从 Head 裁决为 **`accepted`**、**`rejected`** 或 **`unresolved`** 三态之一：

| 读回 Head 发现的状态 | 裁决结果与必须执行的动作 |
| --- | --- |
| `head.commit > n`，且提交 `n + 1`（位于 `window` 或已列批）为本 `cas_nonce` | **`accepted`**：提交已落地，应用本地状态并确认 |
| `head.commit > n`，且提交 `n + 1` 为其他 `cas_nonce` | **`rejected`**：本次尝试确定落败，允许重新规划新 attempt |
| `head.commit == n` 且 ETag 仍为 `V` | **仅允许原样重发（Resend）**同一 `PreparedAttempt`（同字节、同条件 `If-Match: V`）；若不持有 `PreparedAttempt` 则判为 `unresolved`；重发失败同样具歧义，须再次读 Head 裁决 |
| `head.commit == n` 但 ETag 不为 `V`（例如租约接管提升了 `lease`） | **`rejected`**：版本 `V` 永不再现，原在途请求必被拒绝 |
| 提交 `n + 1` 已被 `floor` 越过 | 若 `floor` Checkpoint 的 Attempt Evidence 仍含本 `cas_nonce` 则 **`accepted`**，否则 **`unresolved`**（绝不判 `rejected`） |
| Head 不可读（超时或存储错误） | **`unresolved`**：继续稍后重读 Head，期间严禁重发或发送新 attempt |

五条铁律：
1. **并行幂等重发**：首次 CAS 等待 **2 s** 无应答时，读回 Head 若仍为 `V` 则在保留原请求在途的同时并行重发同一 `PreparedAttempt`（最多 **3 份**并发在途）；读 Head 超过 **5 s** 视为不可读。至多 1 份命中 `V`，其余被存储条件拒绝。
2. **未确认 `rejected` 前严禁发送新 attempt**：在 Head 不可读、重发失败或状态为 `unresolved` 时发送带新 `cas_nonce` 的新尝试，可能导致同一写入被应用两次（违反 I5）。
3. **Evidence Horizon（1 h）**：Checkpoint 记录各已接受 `cas_nonce` 及其首次所在不可变批的存储时间，剔除超过 **1 h** 的旧证据以界定体积；超过地平线后查无记录一律判 `unresolved` 而非 `rejected`，确保任何地平线长度都绝对安全。
4. **未知结果后台收敛与 `READ_BACK_WAIT`**：一旦进入 `unresolved`，立即记录 **`commit outcome unknown`** 日志、停止该表新写入、不确认客户端/源位点，并转入后台收敛：若读回显示已接受且代际未变则恢复日志；否则（含仍停留在 `V`）**以新租约代际重新接管并推进 Head**，从而彻底 Fence 任何仍在途的旧 CAS 副本再重放已提交状态。收敛期间，写节点上对该表的目录读最多阻塞 **`READ_BACK_WAIT = 1 min`**（超时报错），防止写者读回旧状态误判未落盘而重复提交。
5. **不丢数据**：`unresolved` 的尝试从未向客户端或源位点确认，新主节点从 Head 恢复后由源端或客户端核验后重放。

## 5. Ownership、租约 Fencing 与共享位置协作

### 5.1 写单元租约与 `-request.json` 礼让交接

- **写单元（Write Unit）**：单张独立表使用 `tables/<slug>-<uuidv7>/leases/writer.json`；共享同一复制消费槽的多表使用 `<location>/cellar/v1/leases/consumer-<slot>-<digest>.json` 联合租约，且该槽位持有者必须同时持有各成员表各自的 `leases/writer.json`（全拿或全不拿，防止对分组视图不一致的两个实例同时写入同一表）。
- **接管顺序**：新写者先以 `generation = g + 1`（高于其观测到的全部成员 Head 的 `lease`）CAS 更新租约 JSON，再对写单元内每张成员表的 `head` 执行 CAS 将 `head.lease` 提升至 `g + 1`；全部成员完成 Head 接管后才开放数据写入。
- **礼让交接（`<lease>-request.json`）**：请求接管的实例在租约旁写入带请求 ID 与目标持有者身份的 `-request.json`；持有者在每个租约代际首次检查时忽略残留旧请求，仅对新请求在提交边界主动礼让移交租约并写入交接目标。取消等待或优雅停机时撤回已写请求。

### 5.2 安全性唯一依赖 Head `lease` Generation（绝不依赖时钟）

- **Head Generation 才是 Fencing 权威**：租约 JSON 仅协调“谁应该写”（影响可用性与避免无谓争抢）；所有旧写者（含后台统计、Compaction、冷迁移任务）的每次提交都受限于旧 Head 版本与 `lease` generation，接管 CAS 落地后旧写者下一次提交必败并在重读 Head 时立即停写、丢弃未确认缓冲。
- **同身份重启立即接管（每进程每租约至多一次防抖动）**：租约记录实例身份与进程 ID。进程首次对某租约做决策时，若发现该租约被同实例身份的另一进程持有且未指定其他交接目标，则不等待 30 s 租期过期而立即接管并提升 Head generation（加速 Pod 重启恢复）。若原进程实为误配同身份的活副本，原进程在下次续约发现变更且“已见过该租约”，只能退为备用并告警，**每进程每租约路径至多执行一次立即接管**，彻底杜绝双活来回抢租抖动。
- **写者 Gate 与慢加载续约**：
  - 租约有效期 **30 s**，自获取瞬间起即按每 **`1/3`（10 s）** 续约，**贯穿启动加载与慢重放全过程**，避免慢加载耗尽租约触发误接管；
  - 写者仅在 Gate 开启期间接受写入并服务自身状态；Gate 基于**休眠期间持续计时的单调时钟**自续约发出时刻起算，并**提前 `1/12`（2.5 s）关闭**以覆盖宿主机时钟率差。超过 Gate 立即拒绝写入并报告当前写者。
- **多写者/旁路维护子单元 Fencing**：主 ingest 写者使用 `head.lease`；旁路维护单元或并发源分区写单元各自持有独立租约，并将其当前 `generation` 记录在表状态中，交接通过一次提升该单元 `generation` 的 Head 提交完成，仅 Fence 该子单元的旧持有者而不影响其他写单元。
- **`catalog/` Name Registry 协调**：Name Registry 是独立写单元，新表注册条件校验“该名称尚未绑定任何表目录”且“仅注册本次新建日志”。因切换主节点被 Fence 的建表操作自动在新目录重试，未注册的孤立目录由后续打开按年龄清理。

## 6. 读路径、一致性模型与双重编号（`commit` vs `seq`）

### 6.1 冷开、热轮询与严格失败语义

- **冷开两轮依赖 RTT**。先读取 Head，再并发读取 floor 检查点与列出的批。回放批与窗口得到根和增量，查询按需读取叶与 Blob。
- **热轮询（条件 GET）**：副本通过 `If-None-Match` 轮询 `head`；未变更返回 `304` 零 body，变更返回 `200` 及新 `window`（若落后超过 `window` 则并发拉取缺失批）。被查询表在后台每 **`S/2`** 自动刷新，使每张热表每 `S` 仅耗约 2 次 Head 读，与查询 QPS 无关。写者自身不轮询自己持有的表。
- **严格以发出时刻计时**：副本视图滞后 `S`（`std::time::Duration`，默认 `1 s`，`Duration::ZERO` 规范化等价于 `Linearizable`；写语句读路径强制 `S = 0`）、Head 确认超时 `G = 10 s` 以及查询数据保留上限 `T = 1 h`（`brew-cellar::Snapshot` 强制校验 `T > max(S, G)` 且 `now >= deadline` 即过期），**全部自确认 `GET head` 发出时刻起算（绝不以收到应答时刻起算）**，防止阻塞应答把陈旧 Head 伪装成新鲜状态。
- **主键 LSM-SST 切换与 Schema 演进**：
  - 副本跟进新版本时直接从 `TableState` 获取已提交的 L0/L1+ 主键 LSM-SST 列表（经 Head Log 的 `AddPkSst`/`ReplacePkSstRuns` 与 Checkpoint 原子切换），连同文件列表、Schema 与统计一起生效；SST 块按需经共享 `BufferManager` S3-FIFO 缓存与 Filter Block 探测，无需全量阻塞加载独立索引文件。
  - 副本自动接受 Schema 拓宽（新增列、安全类型扩宽、放宽可空性），对破坏兼容变更拒绝查询直至重载；已规划查询按列名与受检转换回答。
- **缺失对象严格报错（I4）**：凡已提交状态引用的 Batch、Checkpoint、清单叶、溢出载荷、Data File、Deletion Vector 或 Blob 无法读取，必须返回明确类型错误（`DataFileError::Missing` / `DataFileError::Unreadable` / `Corruption`），**严禁静默返回空集或部分行**；冷开遇 `floor` 前移导致旧批被清时，整表从最新 Head 重开，绝不混拼两代状态。

### 6.2 双重编号分离（`commit` vs `seq`）

| 维度 | 提交号 `commit`（`CommitNumber: u64`） | 序列号 `seq`（`SequenceNumber: i64`） |
| --- | --- | --- |
| 计数对象 | 每条被接受的 Head Log 记录（数据、维护、Schema 变更、`Resolve`） | 数据逻辑变更（Append 抽 1 个；Upsert 抽 1 个删除 `seq` 与更高的插入 `seq`） |
| 稠密性 | **稠密**（每次接受 CAS 精确 `+1`） | **稀疏**（缓冲崩溃丢弃会留间隙） |
| 作用域 | 每条 Head Log（单表或 `catalog/`） | 每张表独立分配器（含各自高水位） |
| 分配时机 | 接受该记录的 Head CAS | 写者在缓冲期由表内分配器抽取 |
| 核心用途 | 命名日志状态、批对象 `wal/`、Checkpoint、`floor`、轮询、不确定写精确查 `n + 1`、本地缓存释放 pin | 行级可见性、Deletion Vector、Compaction/Bake Cutoff 与高水位校验 |

核心不变量：
- **表内严格递增规则**：单表内任意新记录携带的每个 `seq` 必须严格大于该表此前已提交记录中的最大 `seq`（`AdvanceSeq` 只能单调前进）；因此表内跨键 Cutoff 与提交序严格等价。
- **维护任务绝不抽取新 `seq`**：Compaction、Bake 与 Cold Promotion 的输出文件继承输入文件的 `seq` 范围并记录其已应用的提交态 Cutoff，绝不抽取新 `seq`（否则会与缓冲中尚未提交的低 `seq` 冲突，亦避免多个维护/Schema 状态共享同一 `seq` 无法区分）。

## 7. 跨表多表事务（2PC）、一致性边界与 `brew-txn`

### 7.1 单表与跨表两阶段提交协议（2PC）

- **单表内事务**：折叠为该表 Head Log 的**单条原子记录**，1 次 Head CAS 即完成原子定序与发布。
- **跨表多表事务**：通过 `transactions/<id>/{intent,decision}` 与各参与表 Head Log 执行标准 5 步 2PC：

1. **写入 Intent**：协调者先写 `transactions/<id>/intent`（Cellar 原生二进制），列出每个参与表、协调者在该表持有的租约 `generation` 以及截止时间（内部常量 **`60 s`**）。
2. **各表 `Prepare`**：协调者凭 Intent 声明的租约代际向每个参与表 Head CAS 写入 `Prepare` 记录。接收条件为本记录全部守卫成立且**不存在任何与本写集 Footprint 相交的未决 `Prepare`**。`Prepare` 生效后：① 其写集 Footprint 在该表保持**预留**，阻断后续任意相交写或相交 `Prepare`（`Resolve` 不重跑可变守卫）；② 其动作对读者不可见；③ 限制该表维护任务删除清理 Cutoff 不得越过该 `Prepare` 的最小 `seq`（Cutoff Cap）；④ 其引用的数据/DV/Blob 对象受保护，阻断孤儿清理与退役删除，且 Checkpoint 持久化未决 `Prepare`。
3. **唯一 `Decide`（`create-if-absent`）**：所有参与表均接受 `Prepare` 后，协调者以 `put_immutable` 写入 `transactions/<id>/decision = Commit`。若 `60 s` 截止前未能确认 `Commit`，协调者放弃在途尝试并转写 `Abort`；截止后或当所有参与表 Head `lease` 均已超过 Intent 代际（再无 `Prepare` 能落地）时，任意恢复者也可写 `Abort`。`create-if-absent` 保证唯一决策。
4. **各表 `Resolve`**：协调者或任意恢复者读取 `decision`，向各参与表写入 `Resolve` 记录（**不带租约代际守卫**，仅要求当前状态存在同 `txn_id` 与同 Footprint 的未决 `Prepare`，并豁免该 `Prepare` 自身预留）。**`Resolve` 将决策拷贝写入表日志，读者永不直接读取 `decision` 对象**，保证任意 `(table, commit)` 的状态纯粹是该表日志前缀的确定性函数（I6、I8）。
5. **先删 Intent 后删 Decision（防晚到决策误报）**：全部参与表 `Resolve` 完成且无在途 `Prepare` 后，**严格先删除 `intent` 再删除 `decision`**。协调者**仅在确认 `intent` 仍存在时才可向客户端报告读到的 `decision`**——若 `intent` 已消失，说明其他进程已收尾该事务，晚到 `Commit` 写入的孤立 `decision` 绝不可误报为已提交，必须返回 **`outcome unknown`**（提示客户端核对业务数据后再决定是否重试）。

> **CRITICAL · 一致性边界声明（严禁跨表快照隔离承诺）**
> - 跨表 2PC 严格保证**写侧原子提交（全有或全无，不变量 I6）**，并保证跨表修改的每张表内部状态严格一致；
> - **本架构明确不提供跨表原子快照隔离（No cross-table atomic snapshot isolation）**——各参与表的变更随各自 Head Log 的 `Resolve` 独立生效，并发读者在多个表完成 `Resolve` 之间的极短窗口内，可能看到表 A 已更新而表 B 仍为旧版本。
> - 禁止在任何文档、接口或验收标准中承诺单库跨表快照隔离或跨表一致读快照。若未来某些强关联表确需跨表原子快照读，可作为显式架构取舍评估**“多表共享单 Head Log”**（以多表共享单 Head 约 20–数百次/秒 CAS 吞吐为代价）或全局 `(table, commit)` 一致前沿向量。

### 7.2 `brew-txn` 通用协议与双层会话状态机

`TransactionContext` 是会话持有的独立对象。每笔事务由一个 `MetaTransaction` 管理，分配一个稳定的 `brew_txn::TxnId`。M1.4 实现 `brew-txn` 的协调逻辑和库级契约，M3.4 将其接入 Session。后台任务可以直接使用库级协议。

- **库级协议**。首次访问时向对应的 `TransactionManager` 请求库内事务，后续按 `DatabaseId` 复用。库内 `Transaction` 的异步提交和回滚消费所有权。事务管理器按原 `TxnId` 查询决议，可在重启后重新创建。Ledger 仅作为集成测试后端。是否需要通用 DDL 参与者接口留到 M2.2f 评估。
- **写入边界**。可读多个库，不保证跨库一致快照。引擎在产生变更前声明访问模式。第二个持久写库触发整笔回滚。会话临时库不占持久写槽位。库内多表原子性由库内实现保证。
- **会话状态**。`SessionState` 包含 `Idle`、`InTransaction` 和 `Failed`。自动提交语句单独结束。显式事务中，Engine 接受普通 SQL 后发现解析、绑定、执行错误或取消，应立即中止并清理资源，保留失败状态。仅允许回滚或提交确认，后者必须报告未提交。协议分帧和认证拒绝发生在语句开始前，不改变会话状态。
- **事务状态**。`TxnState` 从 `Active` 进入 `Committing`，成功进入 `Committed`。回滚经 `Aborting` 进入 `Aborted`。确定的写冲突或约束拒绝从 `Committing` 直接进入 `Aborted`。仅凭写者失去资格无法确认提交遭拒。无法确认的提交进入 `OutcomeUnknown`。丢失应答时保留写库和事务标识，按原 ID 查询决议。查无决议或查询失败都不能解释为回滚。

**提交与清理**。先提交唯一的持久写库，确认成功后才提交会话临时库。每笔事务至多写一个临时库。只读事务通过回滚释放视图。持久提交确认后，临时提交或清理错误单独报告，不能改写持久决议。跨库没有原子提交保证。

**取消与恢复**。放弃等待不会撤销已经开始的提交。会话保留进行中的操作，调用方须继续等待以完成清理。已提交给存储的操作由后端保证执行或提供决议查询。调用方在开启下一笔事务前保存写库和事务 ID。进程重启测试通过外部测试文件传递事务 ID，在新进程重新打开本地 SlateLedger，分别验证成功、冲突和无决议三种结果。M1.4 不提供独立的会话恢复日志。

## 8. 并发写者与旁路维护协调

单写者路径之外，协议原生支持**旁路维护（Maintenance beside the writer）**与**并发写者（Concurrent writers）**，无需用户预先声明分区布局即可证明写独立性：

### 8.1 旁路维护与失竞四分类

后台 Compaction、Bake 与 Cold Promotion 持有文件集单元租约（generation 存于表状态内），通过文件级 `ReplaceFiles` 与主写者并发竞争 Head CAS（维护不抽新 `seq`，不会破坏主写者缓冲的 `seq` 序）。失竞者读取胜者记录，按四分类裁决：

- **`compatible`**（原样重试）、**`rebasable`**（变换后重试，如将位置删除按行号映射重映射至 Compaction 新输出）、**`retryable`**（按新 Head 重规划）、**`incompatible`**（上报冲突）。

| 我的操作 \ 胜者操作 | Append | Keyed Write | 旁路维护（替换文件） | Position Delete |
| --- | --- | --- | --- | --- |
| **Append** | 交换（compatible） | 交换 | 交换 | 交换 |
| **Keyed Write** | 交换 | 盲写 Upsert 交换（后提交 `seq` 胜出）；读依赖写为 retryable | 交换（输出继承输入 `seq` 范围） | 交换 |
| **旁路维护** | 交换 | 交换 | 仅输入文件相交时冲突 | retryable（`applied_deletes` 守卫拦截重规划）；后续可 rebasable（重映射行号） |
| **Position Delete** | 交换 | 交换 | retryable（目标存活检查拦截重规划）；后续可 rebasable（按 `(input, row) -> (output, row)` 映射保留原 `seq`） | 交换 |

### 8.2 并发写者 Key Footprint、读依赖写可串行化（I12）与失竞 `seq` 恢复

1. **分级 Key Footprint（低成本优先）**：① PK Hash Bucket → ② 每文件键列 `min/max` → ③ 有序 **64-bit 键摘要**（`O(n + m)` 线性归并；小列表内联进 Record，大列表存 Blob 仅以引用计入 `H`；摘要碰撞仅产生假冲突绝不漏冲突）。
2. **读依赖写可串行化（不变量 I12）**：`UPDATE ... WHERE`、`DELETE ... WHERE`、`INSERT ... ON CONFLICT`、`INSERT ... SELECT` 及多语句 `BEGIN ... COMMIT` 记录读 Footprint（查找过的键含不存在键 + 扫描谓词与聚合）。失竞时针对快照后**每一条**已提交记录校验：是否改写了写/查键，或改写了在变更前像（原快照）或后像（胜者新行）满足谓词的行；无冲突则复用动作按 `seq` 规则重试，有冲突则在有界重试次数内按新 Head 重跑（无法求值的非确定谓词保守与任意表变更冲突）。
3. **失竞 `seq` 顺序恢复（两选一方案）**：
   - **方案 A（Buffer Shift，默认优先）**：对与胜者共享的表，将本地缓冲窗口内所有 `seq`（Mem-tier 段、PK OCC 戳、Deletion Index 墓碑、待编码记录元数据）统一平移至胜者最高 `seq` 之上，在本地发布锁下原子完成，保持窗口内相对序不变（严禁非均匀重编号）。
   - **方案 B（Eager Coalesce & Stamp-at-Commit）**：窗口仅维护受影响键集与最新插入行（本地读叠于已提交态之上），待 CAS 成功后一次性盖入最终 `seq` 戳（当压测显示大窗口 Buffer Shift 耗时接近一次远端重试 RTT 时启用）。
4. **防饥饿退避与 Group Commit**：多写者共享单 Head 时必须结合**随机退避（Randomized Backoff）**与 **Group Commit**，防止无退避下的极端尾延迟与活锁饥饿。

<a id="sql-catalog"></a>

## 9. `brew-catalog` 命名空间、依赖与 DDL 原子发布

### M2.2e · 逻辑目录

[目录对象](../../../crates/brew-catalog/src/entry.rs)以库为边界。`DatabaseEntry` 保存注册名、`DatabaseId`、注册版本、引擎名和属性。引擎在打开时验证配置。卸载释放运行时实例，保留持久注册。删除重建必须获得新 ID。库内 Schema、表、视图使用 `CatalogEntry` 保存 `ObjectId`、名称和定义版本。版本从 1 开始，替换或改名保持身份并递增一次。禁止版本回绕。Ledger Revision、SQL 定义版本、Cellar 表提交号和表内 Schema 号分别演进。

原生托管表的 `ObjectId` 和 Cellar `TableId` 使用同一 UUIDv7 的字节。加载时从固定版本的 `TableMetadata` 派生 `TableEntry` 的列与主键。双方共享 [Column 和 ColumnId](../../../crates/brew-common/src/schema.rs)，Cellar 维护历史和分配上界。列改名和调序保留身份，删后重建必须用新列号。普通写入和文件重组不改变 SQL 定义版本。运行时共享不可变条目，提交可见性由事务决定。SQL 写入默认值以后按列 ID 绑定，历史文件缺列由 Cellar 的初始默认值补齐。

[Catalog](../../../crates/brew-catalog/src/catalog.rs) 继承 `TransactionManager`。调用方先向 `TransactionContext` 声明访问模式，再将同一库的事务句柄传给目录方法。接口接收已解析的单个名称分量，保留原始拼写，按 ASCII 小写键查找。点号在分量内是普通字符。Cellar 允许按原始拼写区分的列名若在 SQL 中冲突，则拒绝映射。Schema 在库内唯一，表和视图共享 Schema 内的名称域。单次 `get_relation` 同时覆盖表和视图。替换校验原绑定、ID、类型、父级和版本。改名需要目标空闲。当前仅允许改名或删除空 Schema。

`ViewEntry` 保存 SQL 文本与去重的库内关系 ID。创建和替换检查缺失引用和依赖环，删除被引用对象前先移除依赖。改名不改变依赖 ID。绑定器后续重绑定时须核实身份，无法确认时拒绝执行，禁止将同名新对象当作旧依赖。M2.2e 的[契约测试](../../../crates/brew-catalog/tests/catalog.rs)使用进程内事务夹具，覆盖读己之写、回滚、旧读者及竞争提交。该夹具仅用于验证接口语义。

### M2.2f · 托管接入

同一个 `Arc<BrewCatalog>` 实现 SQL `Catalog`、存储 `CellarCatalog` 和库级 `TransactionManager`。Engine 将同一实例按调用方需要转换为不同的 trait 对象。其他 SQL 目录无需实现 Cellar 接口。独立模式下 Name Registry 仅管理自身目录。

SQL DDL 在已登记事务中暂存目录、依赖和 Cellar 变更。禁止在外层事务中调用会独立发布的 Cellar 方法。直接 Cellar 写入与 SQL 写入复用底层条件校验与提交路径。单个键的多次修改先合并，保留原始读依赖和版本条件，最终向 Ledger 暂存一次。库内提交同时发布目录和表变更。提交结果未知时按原事务身份查决议。该设计不承诺跨表数据快照隔离。

### 后续名称解析与发布规则

1. **`CatalogNamespace` 分组与稳定 `UUIDv7`**：同 Schema 内按“表与视图 / 标量·聚合·专用窗口函数 / 表函数 / 索引 / 序列 / 类型”六组隔离冲突；删除后同名重建必铸新 `UUIDv7`，绝不凭名称继承旧依赖。
2. **三级名称与 `search_path` 解析**：一段名依次查会话 `temp` → `search_path` → 当前库默认 Schema → `system` 视图（未限定 `CREATE TABLE` 永落 `search_path[0]`）；二段名 `x.orders` 严格执行库名/Schema 名歧义检测（同时匹配二者即立即报 `ErrorKind::Binding` 要求三段名）；三段名精确直达目标。
3. **对象依赖与预备语句失效（`ResolutionFingerprint`）**：反向依赖由 Ledger 持久化，破坏性 DDL 须在同一事务中原子校验或级联处理；预备语句每次执行前校验已绑定 `(ObjectId, entry_version)` 及所有一/二段名解析指纹，遇路径变更或同名临时表遮蔽立即重绑定。
4. **DDL 原子发布**。托管模式用同一个 Ledger 事务校验名称占用、预期对象身份和表版本，原子发布 SQL 目录及 Cellar 状态。独立模式按前述 Registry、表日志及跨表 2PC 协议发布。

## 10. 协议不变量（I1–I16）与模型检验 / 故障注入验收

### 10.1 协议核心不变量（I1–I16）

协议模型、确定性仿真与故障注入测试统一按编号引用以下 16 条核心不变量：

| 编号 | 协议不变量 |
| --- | --- |
| **I1** | 每个 Head 版本至多被 1 条已接受记录替代，因此每个 `commit` 号恰好对应 1 条记录 |
| **I2** | 除非覆盖该变更的记录已被接受（Head CAS 成功），否则绝不向客户端或源端确认任何 SQL `COMMIT` 或源位点 |
| **I3** | 任何租约 `generation` 低于 Head 当前 `lease` 的记录均不被接受 |
| **I4** | 当前状态、未决 `Prepare` 或保留窗口 `T` 内状态所引用的任何对象均不被删除；缺失被引用对象必须返回明确错误，绝不返回空结果 |
| **I5** | 不确定写裁决绝不对已拒绝尝试报告 `accepted`，也绝不对已接受尝试报告 `rejected`；允许报告 `unresolved` |
| **I6** | 跨表 2PC 事务在全部参与表同时生效或同时不生效，且每个 `(table, commit)` 的状态仅取决于截止该 `commit` 的本表日志记录 |
| **I7** | 从滞后边界 `S` 内确认的 Head 启动的查询，在至少 `T - max(S, G)` 内稳定读到该状态；超过保留期后要么返回正确行要么返回明确错误，绝不返回错误行 |
| **I8** | 回放严格确定性：应用相同记录序列产出完全相同状态，每个 `commit` 唯一命名一个状态，且 `commit = n` 的 Checkpoint 与从零回放至 `n`（含 PK 索引等派生集合）完全等价 |
| **I9** | 单表内按主键可见性严格遵循提交序：有效行满足 `row_seq > 0`，较晚被接受的写覆盖较早写，经快照裁剪后的删除精确隐藏 `row_seq <= effective_del_seq` 的版本 |
| **I10** | 流式源位点仅与其覆盖的数据状态在同一原子记录中共同持久化 |
| **I11** | 遇到不识别的 `format`、必需读特性或 Action 时拒绝读取。写入还要求支持全部必需写特性 |
| **I12** | 每次提交后的表状态等价于按提交序逐个串行执行全部已接受写（含读依赖写），且每个主键至多存在 1 条存活行 |
| **I13** | 已提交状态命名的每个数据文件均存在于存储中；记录只能命名上传已返回的文件 |
| **I14** | 读者仅见其 Head 版本已提交的数据文件，中止或放弃的上传永不可见；未知结果严格全有或全无收敛 |
| **I15** | 数据文件或 Deletion Vector 仅在将其移出存活集的记录提交之后、且 GC 观测到移除满 `T`（加时钟裕量 `T/12`）后按名删除，恢复点保留期间不删，遗忘后不留残余 |
| **I16** | Mem-tier Seal 持久化的每一行在任意提交点只处于**唯一一处**持久化位置：注册 Checkpoint 快照的提交必须与清除同一批行 Seal Shadow 的动作处于**同一条原子记录**中 |

### 10.2 模型检验（Stateright 风格正例 + 负例对照）与故障注入验收清单

除常规单元测试与端到端 SQL 回归外，Metastore 与事务协议层采用**有限状态机模型检验 + 负例对照 + Trace 回放 + 故障注入**四重验证体系：

- **正例运行（`holds`）**：在有界并发模型中穷举/仿真写者、读者、旁路维护、GC、崩溃、接管、丢应答、重复投递与存储时钟偏移交错，验证 I1–I16 在全部可达状态成立；
- **负例对照（`rule-required`）**：针对每条关键护栏（如移除 CAS、移除 Copy Rule 的“先存在后丢弃”、移除 `PreparedAttempt` 相同字节重发、移除 Head `lease` generation 仅凭租约文件、移除 2PC `intent` 存在检查、移除 `Prepare` Cutoff Cap、移除 `floor_checkpoint` BLAKE3 校验、移除未知动作 Fail-Closed 拒绝、拆分 Seal Shadow 清除与 Checkpoint 注册），模型检验**必须确定性复现对应违例反例**，证明每条规则均属安全必需；
- **Trace 回放与故障注入**：将模型生成的正例见证与负例反例 Trace 直接回放到真实 `brew-filesystem` / `brew-cellar` 代码与故障注入存储代理（丢应答、双投递、阻塞读、时钟偏移、进程强杀）中验证。

| 编号 | 验收项 | 测试构造与故障注入方法 | 通过判定标准 |
| --- | --- | --- | --- |
| 1 | **Store Contract C1–C9 正/负例套件** | 对 S3 兼容存储、耐久 `file://` 与 `mem://` 运行 C1–C9 合规测试；套上忽略条件/复发 ETag/丢同步的负例包装存储重跑；在 `file://` 写流中随机 `SIGKILL` | 真实后端 C1–C9 全过；负例包装 100% 被 `probe_conditional_writes` 或对应测试捕获；强杀重开全部已返回写均存在 |
| 2 | **Head / Window / Copy Rule 与 `newest_payload`** | 压测跨越 `H = 128 KiB`、`B = 64 KiB`、`K = 64`、`> 16 KiB` 溢出与 `<= 4 MiB` `newest_payload` 并发上传；在 `newest_payload` 对象上传失败后由接管写者执行下一次 CAS | 所有 Sealer 产出批逐字节一致；无记录在批落盘前被截断；接管写者自动由 `head.newest_payload` 补写对象后再发布新 Head；负例移除任一 Copy Rule 必触发违例 |
| 3 | **不确定写与 Evidence Horizon** | 代理在 CAS 实际落地与未落地两种情形下注入断连/5xx/`412`；覆盖 2 s 并行重发（上限 3 份）、Head 不可读、跨 `floor` 后 1 h 内/外裁决与 `READ_BACK_WAIT` | 满足 I5（零误判、零双应用）；未知结果触发 `READ_BACK_WAIT` 并在后台经新代际接管收敛，绝不在未确认 `rejected` 前发新 attempt |
| 4 | **Lease Fencing、慢加载续约与同身份重启防抖** | 模拟租约过期接管、提前抢占、慢加载超 30 s、同身份重启立即接管与同身份误配双活、多表消费槽分组不一致 | 全部安全依赖 Head `lease` generation（I3）；慢加载持续续约不丢租；双活仅 1 方可提交且无抢租抖动；分组不一致时不产生双写 |
| 5 | **副本新鲜度（`S`/`G`/`T`）与 Fail-Closed** | 验证 `S = 1 s` 有界读、`S = 0` 线性读、`If-None-Match` 304 零 body、慢响应超时 `G = 10 s`、删除引用对象触发 `Missing`/`Unreadable`、未知 `format`/`features`/Action | 以 GET 发出时刻计时的所有边界成立；缺失或未知特性确定性报错，零静默空结果 |
| 6 | **跨表 2PC 原子性与无跨表 SI 边界核验** | 在 `intent`、`Prepare`、`decision`（含 60 s 超时转 `Abort`）、`Resolve`、删 `intent` 后晚到 `Commit` 等全部故障点注入崩溃与接管 | 全有或全无满足 I6；读回 `decision` 受 `intent` 存在守卫绝不误报已提交；读者永不读 `decision`；文档与接口明确不承诺跨表快照隔离 |
| 7 | **并发写者、旁路维护与读依赖写可串行化（I12）** | 并发运行 `ReplaceFiles` 与追加/键删/位置删；并发执行两个交叉读写的 `UPDATE ... WHERE`（写偏斜反例）；测试 Buffer Shift 失竞 `seq` 恢复与随机退避 | 失竞四分类精确触发；写偏斜反例被读 Footprint 拦截并串行化（I12）；`seq` 严格保持表内提交序（I9） |
| 8 | **`brew-catalog` 歧义检测、重建新 `UUIDv7` 与 `ResolutionFingerprint`** | 测试 `x.orders` 库/Schema 歧义、删表重建新 `UUIDv7` 与新目录、预备语句遇 `search_path`/临时表遮蔽失效 | 歧义确定报 `Binding`；重建绝不复用目录或旧依赖；遮蔽变化 100% 触发重绑定 |
