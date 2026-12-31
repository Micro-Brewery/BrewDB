# BrewDB 产品定位与设计目标（L0）

中文 · [English](../../en/arch/goal.md)

BrewDB 是面向**实时分析与持续写入更正**的高性能列式数据库服务。传统批式 OLAP 引擎擅长只追加大扫描，却难以支撑高频行级更正与提交即见；传统行存 OLTP 引擎擅长点写，却在宽表聚合与存储成本上存在数量级瓶颈。BrewDB 旨在弥合这一技术断层：以独立数据库服务形态提供强一致的持续写入与主键更正能力，同时通过存储-执行深度协同，在单机分析查询上逼近硬件带宽与计算极限。

Phase 1 聚焦单节点独立数据库服务。原生存储引擎 Cellar 支持 BrewDB 完全托管和独立对象原生两种元数据管理方式，统一访问本地目录、内存与对象存储。分布式并行执行、共享只读副本与多写者扩展留待后续阶段。性能与兼容性目标均需独立验证。

## 1. 系统定位与核心工作负载

BrewDB 围绕两类核心工作负载进行系统级优化，而非面向高并发多表事务型交易（OLTP）：

| 核心负载 | 典型访问特征 | 系统级设计要求 |
| --- | --- | --- |
| **通用 OLAP** | 大规模列式扫描、多表星型/雪花连接、高基数分组聚合、全局排序/TopN、窗口函数与复杂关联子查询 | 在多核并行与受控内存预算下提供极高扫描与聚合吞吐；大查询支持可控 Spill 稳定推进，同时保障并发交互式查询的低尾延迟 |
| **AI Agent 可观测性**（高频实时混合负载） | 持续高频流式/微批追加 trace、span、模型与工具调用事件；允许迟到写入及按主键状态更正（Upsert/Update/Delete）；并发执行按 `trace_id` 等高选择率键的调用链还原，以及按时间窗口计算延迟分位数、错误率、Token 用量与费用 | 持续写入下保持高摄取吞吐与提交即见（确认点 Group Commit）；点查与范围回溯低延迟、免全表扫；结合声明式时间分区与显式时间列 TTL 实现自动化冷热生命周期治理 |

## 2. 核心技术路线

BrewDB 不以“通用向量化引擎 + 封闭黑盒存储”为终点，而是围绕四条核心技术支柱构建端到端性能与工程确定性：

1. **存储-执行协同的压缩态穿透执行。** 基于自研 `brew-vector` 受控多形态压缩内存表示（如 `BitPacked`、`Rle`、`Dictionary`、`StringView`、`Fsst`、`Constant` 与 `Gathered`）以及自研 `brew-vortex` 13 种主线对等物理编码映射，将过滤、聚合、字典/字符串计算与打包整数运算尽量留在压缩态完成；配合扫描层与执行层两层延迟物化、运行时动态过滤（Runtime Filter）和动态 TopN 裁剪，直接削减内存带宽压力与无效 I/O，并以慢路径回退观测数据驱动热点内核特化。
2. **统一 Pipeline 与共享 Runtime 资源治理。** 全部查询、主键点查与批量写入统一经 Morsel 驱动的向量化 Pipeline 执行，不设旁路执行模型；单机进程内单 Engine 统一管理多会话与多挂载库，共享 Worker Pool、受控 Memory Manager、共享 Buffer Manager 与 I/O Manager，通过分区化并行与重算子同构 Spill（Hash Join、Hash Aggregation、Sort、Materialized CTE）及跨查询内存回收，杜绝无界内存增长并隔离前台请求与后台维护任务。
3. **原生列式存储（Cellar）。** 两种 Catalog 共享表格式和可见性语义。基于不可变 `.vortex` 数据文件、原生 Mem-tier 内存写缓冲（Seal/Checkpoint 原子协同与小写入内联）、键/位置 Deletion Vector（含 `<= 4 KiB` 内联）、自研 4 KiB 对齐全表主键 LSM-SST 索引（`primary_key_lsm_v1`）、Metadata-only Schema Evolution、声明式分区、Sort Order、显式时间列 TTL、旁路水平/垂直及原地 `ReplaceFiles` Data Compaction（兼供手动 `REWRITE`）、独立 Index Compaction 以及无读侧写入的三段式安全 GC。
4. **清晰的一致性边界与白盒可观测性。** 仅凭目标存储的 `Create-if-absent` 与 `CAS`（`If-Match`）两个条件写原语实现单表严格定序、租约代际 Fencing、不确定写收敛与 Fail-Closed 恢复（严禁通过目录枚举或文件时间推断已提交状态）；内置只读 `system` 系统表与只读运维指标，统一暴露目录元数据、实时执行状态、内存/I/O 统计、查询历史与 Profile，支撑性能归因与线上诊断。

## 3. 事务、一致性与持久化目标

- **单表事务与可串行化提交。** 单表内事务对应单条原子 Head Log Record，由单次 Head CAS 严格定序并原位校验守卫；支持读己之写（Read-Your-Writes）与读依赖写可串行化（`UPDATE`/`DELETE ... WHERE`、`INSERT ... ON CONFLICT`、`INSERT ... SELECT` 与单表 `BEGIN ... COMMIT` 满足提交序可串行化，不变量 I12）。
- **跨表事务边界（写侧原子提交，不承诺跨表原子快照隔离）。** 跨表多表事务通过基于 `transactions/<id>/{intent,decision}` 的两阶段提交（2PC）保证**写侧原子提交（全有或全无）**，但**不提供跨表原子快照隔离（No cross-table atomic snapshot isolation）**——各表可见性随各自 Head 的 `Resolve` 独立生效，并发读者可能短暂看到一表已更新而另一表仍为旧版本。禁止在任何接口或文档中承诺单库跨表快照隔离或跨表一致读快照（未来如业务需要，可将“多表共享单 Head Log”或全局 `(table, commit)` 前沿向量作为可选取舍另行演进）。
- **读视图新鲜度与稳定性。** 写节点默认服务本地已提交及已缓冲态（或按提交发布）；副本通过条件 GET（`If-None-Match`）按视图滞后 `S`（默认 `1 s`，`S = 0` 为严格线性读）确认 Head，且确认超时受 `G = 10 s` 约束。每次查询固定已确认的 `(table, commit)` 快照，在保留窗口 `T = 1 h`（扣除 `max(S, G)`）内稳定读取，不受并发写入、Schema 变更或后台 Compaction 干扰；超时或缺失被引用对象时明确报错，绝不静默返回空集或混读状态。
- **提交确认、持久化边界与崩溃恢复。** 任何 SQL `COMMIT` 或流式源位点均须在覆盖该变更的 Head CAS 成功后方可确认，严禁“接收或异步入队即返回成功”。数据文件与元数据统一写入目标 `location`，本地磁盘在对象存储模式下仅作缓存（严禁跨本地盘与远端提交）。持久化承诺等价于目标 `location`：对象存储模式下经确认提交可容忍任意节点及本地盘故障；本地目录（`file://`）面向开发、测试与单机部署，通过 staged file + `sync_all` + `link`/rename + 目录 sync + 时间戳 floor 实现**进程崩溃与强杀安全，但不承诺操作系统崩溃或掉电安全**。恢复严格依据 Head Log、Checkpoint 与事务 Decision（Fail-Closed）。

## 4. 性能目标与评测边界

所有性能目标均须在固定硬件、软件版本、数据集、资源预算和完整查询集下验证；**以下指标均为设计目标，尚未实测验证**。

| 评估维度 | 目标与验收约束 |
| --- | --- |
| **单机分析性能（对标 DuckDB）** | 在相同硬件、数据与测试条件下，单机查询性能达到固定版本 DuckDB 的**至少 10 倍（≥10×，尚未验证）**。TPC-H、ClickBench 与 Agent 查询集**分别独立验收**：每题取双方耗时中位数比值，按套件内全部查询计算几何平均均须 ≥10×；严禁挑题，任一题失败或结果不符即整套不达标。 |
| **相对原 `main` 零回归** | 以 BrewDB 原 `main` 为基线，在默认生产配置下分别进行单线程与多线程对比。TPC-H 与 ClickBench 的**任何单题均不允许出现可重复的性能回退**，且不得用总分或几何平均抵消单题退化；该约束独立于 DuckDB 目标生效。 |
| **持续写入与混合负载** | 在纯追加、纯按主键更新及混合写入压力下，同时运行交互式短查询与长报表。分别度量持续写入吞吐、提交到可查询延迟（Commit-to-Visible Latency）、提交与各类查询的 P95/P99 尾延迟、读/写放大，以及受控内存下的 Spill 稳定性，确保写入、短查询与长查询持续公平推进。 |

## 5. 接口、兼容性与生态互操作

- **干净重写策略。** 本次重写优先保证架构一致性与性能上限，不以二进制兼容旧版原生存储文件或无条件复用旧版内部 API 为前提；首版对外声明的每一项兼容能力均须有独立自动化测试证据。
- **分析 SQL 兼容基线。** 重点覆盖过滤、多表连接、分组聚合、排序、窗口函数、CTE 与关联子查询；以固定版本 DuckDB 作为分析 SQL 差分测试基准，逐项核对结果值、列名、逻辑类型、显式行序与错误类别，并明确列出已知差异与未覆盖范围。
- **双协议接入与统一写语义。** 提供原生列式协议 **BrewTap**（面向列式结果流与结构化批量写入）和 **PostgreSQL Wire Protocol**（覆盖主流 SQL 客户端与驱动）。SQL DML 与结构化批量写入共享同一套类型转换、约束检查、冲突检测与事务语义，等价写入在结果、错误与提交/回滚行为上必须严格一致。
- **开放数据互操作。** 原生支持 Parquet、CSV、JSON/NDJSON、Arrow IPC 与外部裸 `.vortex` 文件的直接扫描、导入与导出；`brew-vortex` 纯标准模式下支持与官方 Vortex 参考实现双向交叉读写；通过 Apache Arrow 在外部边界交换列式数据，对支持类型执行列定义、值与 NULL 的往返校验（边界允许转换拷贝，不承诺零拷贝，亦不反向约束内核压缩布局）。

## 6. 第一阶段边界（Non-Goals）与演进路线

### 第一阶段明确不做（Non-Goals）

- **不做嵌入式进程内库模式**，专注独立单机数据库服务与统一 Runtime 资源治理。
- **不提供跨表原子快照隔离（No cross-table atomic snapshot isolation）**，不面向高争用热点键 OLTP 交易，不提供跨区域（Cross-Region）原子提交；跨挂载库事务仍保持多库只读与单持久写库边界。
- **Phase 1 保持单进程查询规划与执行**，不内置 MPP，也不要求外部协调服务。
- **首版不在服务端内嵌专用采集协议（如 OTLP/HTTP）或 PG `COPY` 协议流**，观测数据经 BrewTap 客户端或外部采集器适配写入，保持协议面精简正交。
- **不承诺本地目录（`file://`）下的 OS 崩溃或掉电安全**，亦不承诺对旧版原生存储文件的隐式原地打开或自动迁移。
- **首版暂缓跨表物理 Graph Link（Predefined Joins / CSR 邻接连接索引）**，避免在对象存储原生不可变文件与后台 Compaction 体系上过早引入跨表物理行指针维护复杂度；首版连接加速聚焦强 Runtime Filter（Range / Bloom / Exact Key Bitmap）/ Predicate Transfer 与压缩态向量执行（`brew-vector` 已预留 `Form::Gathered`，Cellar 预留表级 `features` 扩展位）。

### 后续演进方向（Phase 2+）

- **分布式并行执行（MPP）与多副本共享读**：基于物理计划与运行状态解耦、跨节点稳定标识、独立于内存布局的 Exchange 传输边界，以及 Cellar 原生只读副本轮询与租约故障接管，演进为多节点存算分离部署。
- **旁路维护与多写者扩展**：基于 Cellar 的每表 Head Log、文件级 `ReplaceFiles`、单元租约 Fencing、Key Footprint 与读依赖写验证，演进至独立维护节点与并发写者；若后续需要跨表一致读，可另行引入“多表共享单 Head Log”或全局 `(table, commit)` 前沿向量方案。
- **湖仓生态互操作**：支持将外部湖表（如 Iceberg）作为独立挂载库接入同一 Engine。
- **跨表 Graph Link 与可选单表加速结构演进**：在 Phase 1 跑通 TPC-H / ClickBench / Agent 基准并与原 `main` 逐题对比后，按实测热点定向演进单表不可变可选加速结构（如 Value Postings、Text-gram Sketches、Certified Exact Summaries）以及 Phase 2 跨表 Graph Link（Join Index / 因子化执行）。

具体组件职责、执行路径、存储格式与验收场景详见[总体架构（L1）](architecture.md)，第一阶段分里程碑工程实施计划详见[工程实施路线图](../roadmap.md)。
