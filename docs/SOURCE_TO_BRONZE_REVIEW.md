# Source-to-Bronze 设计审查与推进清单

审查日期为 2026-12-12。初次审查基于当时的工作区。后续验证记录见各项，尚未进行平台验收。行号用于定位审查时的实现，后续以函数名为准。

**第 08 项 PostgreSQL 双模板已通过本地验收。** 下一步 06.1 等待真实工作区，保留原编号。
每项先通过公开入口复现，再修复并附验收记录。只勾选已验证的工作。

| 顺序 | 任务 | 验收重点 |
|---|---|---|
| 1 | 01.4 对账与提交资格（P0） | 入口和 SQL 都能拒绝矛盾证据 |
| 2 | 04.1–04.4 三段式交接与汇总（P0） | 子任务恢复冻结配置，缺表或终态不符时无法写成功 |
| 3 | 04.5 staging 身份与版本（P1） | 登记和恢复都能识别错批 |
| 4 | 03.5–03.9、03.12–03.13 类型与依赖核查 | 先核对调用方及证据大小，再决定删减范围。03.10–03.11 按需触发 |
| 5 | 02.8、07、05 本地验收 | 四项全开、源端变化、重复启动和串行恢复均有验证记录 |
| 6 | 08 PostgreSQL 双模板 | 本地 Docker 验证单入口和独立 Activity |
| 7 | 06 平台验收 | 工作区就绪后验证调度、凭证、存储和故障恢复 |

文中的新方法名和伪代码是建议。已支持的范围以[使用模型](USAGE_MODEL.md)为准，
实现时只更新对应的[规范文档](README.md)，未决契约只记入 [OPEN.md](decisions/OPEN.md)。

## 本地 CDC 命令验收 · 2026-12-14

在隔离 Docker 项目中运行[两种数据源的八个命令](../README.md#inspect-local-customer-changes)。
空库直接运行 `step`，核对客户 1 更新、客户 3 新增，以及客户 2 的物理删除与软删除。
两次单步和两次连续变化后，PostgreSQL 逻辑复制槽和 SQL Server CDC 均记录 4 次物理删除。
发送中断信号后再次检查，两库都停止写入。重复初始化和 `show` 保留了原数据。

首次重启复现 SQL Server 错误 904。增加目标库就绪检查后，连续两轮停止、重启并执行
`show`，输出与停机前一致。在旧服务 `sql` 执行一次 `step` 后，使用新服务 `mssql` 挂载同一个
`sql-data` 卷，两张表的输出与改名前一致。再次执行 `step` 成功，控制库初始化与两套配置注册
通过，共 6 项配置。非集成测试通过 486 项及 4 个子测试。未重跑 Spark 采集集成套件，
下一步仍为 06.1 平台验收。

控制库初始化服务改名为 `mssql-control-plane-init` 后，对比 Compose 解析结果，确认仅服务名
及其引用变化。`make -n` 验证控制库和两套开发入口，未重新启动容器。

## 本地开发目录调整 · 2026-12-14

[本地开发入口](../README.md#local-development-with-docker-compose)统一使用根目录 Makefile。
对比迁移前后两套 Compose 解析结果，除目录路径外配置一致。以 `make -n` 核对默认启动、
控制库、两种 CDC 读取和独立连接测试命令，实际执行 `make -C dev/source_connections sources`
得到相同的数据源列表。非集成测试结果同下。未重建镜像或启动数据库，下一步仍为 06.1。

## 03 · 清理独立快照适配器 · 2026-12-14 · 基线 `dd7842f`

删除[独立快照适配器](architecture/SOURCE_TO_BRONZE_PIPELINE.md#standalone-source-tools)、专用协议和对应测试。
[JDBC 与 Delta Sharing 全量读取](../tests/producer/readers/test_capture_composition.py)通过。
非集成套件通过 485 项和 4 个子测试，缺少可选依赖 `delta_sharing`，跳过 1 项连接健康检查。
Ruff、两个修改模块的 mypy 和 Git 差异检查通过。未重跑数据库集成，下一步仍为 06.1 平台验收。

## 03 · JSON 版本复审 · 2026-12-14 · 基线 `39215f7`

核对 [JSON 校验与重放](architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md#json-contract-versions)、
[父入口摘要](architecture/SOURCE_TO_BRONZE_PIPELINE.md#compact-parent-output)和
[追加标记](architecture/SOURCE_TO_BRONZE_PIPELINE.md#bronze-commit-evidence)。检查了 33 个公开模型，
其中 4 个没有独立的版本消费方。检查自定义 SQL 时需留意分配请求外层字段的变化。

**回归验证**　先用公开入口复现多余字段及未拒绝未知版本的问题。基线与修改后各生成 16 份
模型 JSON 和哈希、2 份计划与捕获 SQL 调用记录，逐字节比较一致。逐个将完整父结果中
14 个版本字段改为 2，全部被拒绝。[冻结配置回读](../tests/control_plane/test_sql_bronze_manager.py)
另测嵌套列版本错误。无需改表或重写历史记录。

**本地验证**　隔离 Docker 的 SQL Server、PostgreSQL、Spark/Delta 集成测试 68 项通过。
从 Delta 日志读到的 9 个追加标记均唯一，且没有版本字段。首轮有 6 项预检测试仍要求
SQL 分配请求与公开模型逐字段相同。改为验证分配内容能还原原执行后，6 项复测全部通过。
最终非集成套件 488 项和 4 个子测试通过。Ruff、Git 差异检查、7 个修改模块的 mypy
和 98 个文件的 mypy（`--ignore-missing-imports`）通过。下一步仍为 06.1，06.1–06.4 待平台验收。

## 双模板故障复审 · 2026-12-13 · 基线 `1106315`

首次运行 19 个回归用例，18 个复现异常。进程内模式原本就拒绝空列表。以下项目对应已完成阶段中发现的缺口。

| 阶段 | 回归验证 |
|---|---|
| 08.9 选表 | [两种模式](../tests/examples/test_postgresql_activities.py)都在分派前拒绝显式空列表。 |
| 08.3、08.6 检查证据 | [SQL Server](../tests/control_plane/test_checkpoint_sql_server.py) 拒绝启动前和捕获前的首次写入。[回读](../tests/control_plane/test_sql_bronze_manager.py)拒绝缺失规则、错误严重性和矛盾行数。 |
| 01.4 对账 | [两条公开入口](../tests/orchestration/test_runtime_builder.py)拒绝漏报、重复、错配和隐瞒阻断失败的明细。SQL Server 另测直接提交矛盾结果。 |
| 01.4 Schema | 测试仅大小写不同的策略引用，分别验证首次写入和旧证据的提交资格。 |
| 05.2 提交恢复 | 注入提交后断连、未提交和确认不可用三种情形，验证已提交的表不会被迟到的失败结果覆盖。 |
| 08.7、08.8 追加后故障 | 在追加后注入 manifest 写入故障，核对实际行数和失败终态保留的完整证据，另测 B6 独立进程参数。 |

**本地验证**　隔离 Docker 使用 PostgreSQL、SQL Server 与 Spark/Delta，全量 541 项和 4 个子测试通过
（213.19 秒，无跳过）。随后补充的 8 项回读和失败交接测试单独通过。另用自定义 SQL profile 在独立进程
模式下令 B4 记录失败，B6 保存两行发布证据，C 返回 `PARTIAL_FAILURE`，游标未推进。告警结果和相同
证据重放均通过。Ruff、Git 差异检查和 98 个文件的 mypy（`--ignore-missing-imports`）通过。
默认 mypy 仍有下节所列 5 条依赖诊断。本地首次建表的 Delta history 可能缺少 userMetadata，
此时保留原 manifest 的 `UNAVAILABLE`，恢复时仍需核实物理追加。

升级自定义 SQL profile 见[控制面脚本清单](architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md#table-completion)。
下一步仍为 06.1。06.1–06.4 保留待验收，真实平台的调度、SQL 身份和 Delta 历史访问尚未验证。

## 复审 · 2026-12-13

通过通用入口、PostgreSQL 示例和 SQL Server manager 新增 19 个回归用例，修复前均能复现问题。

| 复审范围 | 复现与修复 |
|---|---|
| 01、02 冻结配置 | reader 在计划或读取阶段修改嵌套选项后仍能继续。两个入口均在保存计划和写 staging 前复核配置。 |
| 04、05 启动与重入 | 重复启动时，预检失败可能覆盖运行中的表。SQL 拒绝此类写入，并核对启动参数与冻结读取模式。 |
| 01.4 增量提交 | 键比较或截断可能误认其他执行或批次，已启用的 Schema 或 DQ 证据缺失也能推进 checkpoint。SQL 收紧身份和提交资格校验。 |
| 04 全量终态 | 错配的读取证据、清单、对账结果或被忽略的告警可能写成成功。SQL 对照执行记录和已保存的阶段结果校验终态。 |

**本地验证**　隔离 Docker 环境使用 PostgreSQL、SQL Server 和 Spark/Delta，完整套件 **485 项及 4 个子测试通过**
（122.49 秒）。Ruff 和本次修改的两个运行入口的 mypy 检查通过。默认全量 mypy 仍有 5 条依赖诊断，
涉及本地缺少 `notebookutils` 以及 `delta_sharing`、`msal_extensions.persistence` 缺少类型信息。
使用 `--ignore-missing-imports` 检查 `src` 和 `examples` 的 82 个文件通过。

自定义 SQL 配置需同步[控制面规范](architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md#table-completion)列出的四份脚本。
复审时的下一步为 06.1。后续明确了本地独立 Activity 需求，见第 08 项。

## 阶段审计 · 2026-12-12 · 基线 `536fc7f`（历史记录）

**单会话 PostgreSQL 主流程基本达标。** 01、01B、02 和 03.1–03.4 已有本地验证。
独立 Task 恢复和完整汇总仍待第 04 项。平台串行化前提与保留的 SQL 一致性检查见第 05 项。

隔离 Docker 环境使用 PostgreSQL、SQL Server 控制库和 Spark/Delta，完整套件 **362 项通过**
（67.71 秒，无排除模块）。另外三项手工异常验证均复现问题，尚未纳入回归套件。

| 验证路径 | 实际观察 | 修复与验收 |
|---|---|---|
| 公开 runner 注入矛盾插件结果，另用真实 SQL 验证提交 | `status=FAILED, passed=True` 时组成功，提交调用 1 次。独立 SQL 测试中 `row_version` 从 0 升至 1 | 01.4 |
| 通过 manager 准备两张表，仅提交一份构造的成功结果 | SQL 将组写为 `SUCCEEDED`，两张表仍为 `RUNNING`、`PREPARED` | 04.3 |
| 通过 manager 首次登记同一根目录下其他执行的路径 | 冻结根目录为 `/tmp/stage`，SQL 接受了 `/tmp/stage/another/other/` 和版本 42 | 04.5 |

后两项直接构造错误交接输入。当前 PostgreSQL 示例正常路径会遍历所有表并验证 staging 提交，
跨任务时仍需独立检查外部输入。第 07 项的源端并发变化属于代码审查发现的风险，尚未实测。
真实 API、版本源、SQL Server CDC、Delta Sharing 和平台工作区的验证范围见 01B、06。

**进度纠正**　撤销 03.10–03.13 的误勾。前两项按需求引入，后两项缺少依赖分析和量化记录。

## 原始需求与判断标准

| 需求 | 验收时要能回答的问题 | 对应步骤 |
|---|---|---|
| 只支持有界批处理，新数据源优先复用模板 | 选好 reader 和游标策略后，接入同类新表能否只改配置？ | 01B、07 |
| 新组员能顺着一个 PostgreSQL 示例读完整流程 | 每一步何时读源、写 SQL、追加 Delta、停止或继续其他表？ | 01、02 |
| 能直接拆成 Fabric activities 或 Databricks tasks | 每段收什么、交什么、保存在哪里、失败后从哪里核实？ | 04、06、08 |
| 减少内部包装，变更尽量局部 | 哪些对象确实跨进程、写 SQL 或服务插件？新增复合游标要改谁？ | 03、07 |
| 平台负责串行化 | 哪些检查保护同一执行、过期提交和原子写入？哪些调度职责交给平台？ | 05、06 |
| Pipeline 可独立开关四项功能 | 传入 false 后具体跳过哪些工作？快速测试是否仍写 Bronze？ | 02、06 |
| 显式指定 staging 位置，生产环境可逐表追踪 | 能否从任务输出直接复制每张表的路径，并核对实际使用的版本与 SQL 证据？ | 02、04、06、08 |

本轮只覆盖有界 Source-to-Bronze。业务行处理留在 Spark/Delta，测试走公开运行入口，
不引入 Python 列表或 pandas 业务引擎与测试判定逻辑。平台工作区配置由部署侧管理。
Silver preparation 作为开发原型隔离，Silver 处理、领域 Gold 和工作区项目不纳入本轮。

## 01 · 确立显式入口的编排职责，统一执行顺序，消除重复编排（P0，收益很高，成本中）

### 入口可读性的三条验收约束

1. 新组员只读 PostgreSQL 示例中的组流程和单表函数，就能追踪从加载配置到汇总的完整顺序，
   指出每个可选步骤、失败停止点、控制表写入点和可拆分的任务边界。
2. 禁止用一次 `runtime.run()` 或其他整段调用隐藏单表流程。入口逐步调用组件，
   将证据写入和阻断判断放在对应步骤旁边。
3. 消除重复编排时优先保留入口可读性。允许少量显式调用重复，优先复用校验、计数、
   证据构造和异常分类等内部实现，避免为了减少几行代码引入额外的流程抽象。

**原问题**　通用入口先在内存中完成发布和对账，随后集中写 SQL。相同的 schema 证据故障在
PostgreSQL 示例中会阻止追加，在通用入口中可能发生在追加之后。对账中断也可能导致 SQL 缺失 manifest。

- [x] 01.1 给 PostgreSQL 和通用公开入口补[相同的顺序与故障测试](../tests/orchestration/test_runtime_builder.py)。
  改动前通用路径的 6 个顺序用例均失败，PostgreSQL 路径通过。
- [x] 01.2 移除 `ProducerRuntime` 类及其 `run()`。公开
  [run_bronze_table](../src/enterprise_fabric_framework/orchestration/bronze.py#L170)，调用方保存表终态。
- [x] 01.3 [PostgreSQL 示例](../examples/source_to_bronze/postgresql_single_activity/ingest_postgresql_to_bronze.py#L165)和通用入口
  复用 preflight、各阶段函数、错误分类与结果构造，保留可读的调用顺序和相邻的 SQL 写入。

- [x] 01.4 修复对账失败仍能推进 checkpoint 的问题。见[提交资格规范](architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md#control-bronze-reconciliation-result)。

**2026-12-13 本地验收**　修复前，新增的[两条公开入口测试](../tests/orchestration/test_runtime_builder.py)
和 [SQL Server 提交测试](../tests/control_plane/test_checkpoint_sql_server.py)共 15 项，7 项复现误放行。
修复后 15 项全部通过。矛盾结果和违规跳过均保留完整 manifest，表为 `FAILED`，组为
`PARTIAL_FAILURE`，入口没有调用提交。独立 SQL 测试确认拒绝后版本保持 1、游标不变。
正常通过、非阻断告警和显式关闭对账均可提交。[结果模型测试](../tests/reconciliation/test_evaluation.py)
覆盖四种状态的 JSON 往返、矛盾标志和跳过时携带规则的情况。
隔离 Docker（PostgreSQL、SQL Server、Spark/Delta）完整套件 377 项通过（88.28 秒，无跳过）。
随后加入的 2 项模型测试随专项回归通过（30 项、4 个子测试）。Ruff 和改动生产模块的 mypy 检查通过。
平台验收仍见 06。

**可读性复核**　保留示例与通用入口的显式阶段顺序。
[组级预检分支](../examples/source_to_bronze/postgresql_single_activity/ingest_postgresql_to_bronze.py#L142)已注明预检失败表标记为 `FAILED`，
同组其余表推迟执行（`DEFERRED`）。

### 已完成的接口迁移

[preflight_bronze_group](../src/enterprise_fabric_framework/orchestration/bronze.py#L65)
按表绑定具体组件并校验目标和策略，启动前核对组件与执行一致。
[producer/runtime.py](../src/enterprise_fabric_framework/producer/runtime.py)
保留无状态的 Spark 函数、错误类型和结果辅助函数。旧调用方按以下方式迁移。

| 旧调用 | 当前阶段函数与职责 |
|---|---|
| `runtime.validate_schema` | `validate_schema(execution, df, validator)` 校验数据和结果身份 |
| `runtime.evaluate_quality` | `evaluate_quality(execution, df, evaluator)` 校验身份、补齐计数并返回批准的数据帧 |
| `runtime.prepare_publication` | `prepare_publication(df, ...)` 选择数据帧并校验行数平衡 |
| `runtime.publish` | `publish_bronze(execution, publication, writer=..., ...)` 关联 Delta 提交证据并构造 manifest |
| `runtime.reconcile` | `reconcile(execution, manifest, evaluator)` 核对 manifest 身份与完成状态，构造计数输入并检查结果 |

**验证记录**　Python 3.13 Docker 中，跳过 10 个已知无法收集的旧测试模块后，157 个测试通过。
另在临时 SQL Server 与 Spark/Delta 上运行了[三个集成测试](../tests/control_plane/test_checkpoint_sql_server.py)，
覆盖提交冲突、重放、证据门槛和复合游标。旧模块已在 03.3 迁移。

**验收**　Schema 或 DQ 证据写失败时 writer 调用次数为零。对账开始前 SQL 已有 manifest。
对账失败不提交 checkpoint。提交失败时表结果保留 manifest 和已产生的检查证据。
普通表失败后其他表继续，组结果为 `PARTIAL_FAILURE`。本步不改 DDL。

## 01B · 一次性迁移批量 reader 和配置（P0，本地验收完成）

当前接口见[批量 reader 规范](architecture/SOURCE_TO_BRONZE_PIPELINE.md#managed-batch-readers)，
接新数据先查[模板与参数示例](architecture/SOURCE_TO_BRONZE_PIPELINE.md#batch-reader-templates)。
开发库需重跑对应控制面 seed。自定义 metadata 需手动更新，旧模式在加载配置时直接拒绝。

| 原 managed 配置 | 当前配置 | 主要影响 |
|---|---|---|
| JDBC、Delta Sharing 的 FULL | FULL，无游标策略 | 快照选择与源版本固定 |
| JDBC、Delta Sharing 的 WATERMARK | INCREMENTAL + TIMESTAMP | 原 watermark 列、初始值迁入模板参数，保留 UTC 区间及 lookback |
| SQL Server 的 CDC | INCREMENTAL + LSN | 保留 capture instance、保留期及位置回退检查 |
| 测试 reader 的 keyset 模式 | INCREMENTAL + COMPOSITE | 将测试专用模式改为可复用的复合键参数 |

- [x] 01B.1 用公开入口先写验收测试，覆盖合法组合、缺失参数、错误组合及旧模式拒绝。
  PostgreSQL 是本轮端到端业务测试源，按[切换验收](operations/FABRIC_UAT.md#batch-reader-cutover-acceptance)执行。
- [x] 01B.2 同一变更内更新 [ReadMode](../src/enterprise_fabric_framework/producer/contracts.py#L36)、
  managed reader、preflight、配置样例、PostgreSQL 与 MSSQL seed、现有测试和启动说明。
  不保留旧模式别名、双读分支或旧字段转换。核查 seed 的条件插入，确保开发库已有配置不会继续使用旧值。
- [x] 01B.3 交付可直接绑定的 JDBC 表读取模板，复用已有 FULL 和时间戳能力，补 NUMERIC 与 COMPOSITE。
  先以 PostgreSQL 实测。再换一张同类表，只改 metadata 和必要的连接绑定，验证不必复制入口或新建 reader 类。
- [x] 01B.4 在同一轮交付六种策略的可复用 reader 示例和参数样例。LSN 复用现有 SQL Server 实现。
  TOKEN 和 VERSION 明确标出需要接入的源端调用、批次结束判断和失效处理。提供可替换的适配示例，
  未绑定源端时在预检拒绝执行。PostgreSQL 测试不能代替外部 API 或版本变更源的真实验证。
- [x] 01B.5 核对冻结配置、计划和候选位置贯通 SQL。移除当前配置说明并更新已实现能力清单前，
  分别记录可直接使用、仅有模板、已通过真实源验证的范围。保留独立开发脚本与 managed 接口的区别。

**验证记录**　[公开入口测试](../tests/orchestration/test_configuration_preflight.py)覆盖模式切换、
不兼容 checkpoint 和禁用 schema 时的时间戳列类型检查。旧模式、缺参数和非法策略的测试先失败再通过。
[Docker 集成测试](../tests/control_plane/test_checkpoint_sql_server.py)在临时 PostgreSQL、SQL Server
控制库及 Spark/Delta 上通过 4 项。重复应用开发 seed 两遍。PostgreSQL 入口连续执行三轮，
覆盖 FULL、TIMESTAMP 边界、NUMERIC 跳号及空批、COMPOSITE 同时间戳分页，并通过第二张表
`(changed_at, event_id)` 验证仅改配置即可复用。SQL 同时验证提交冲突、证据门槛和重放。
JDBC 的读区间依赖源端稳定可见，第 07 项继续验证源表变化。

[Feed 测试](../tests/producer/readers/test_feed_reader.py)用模拟源经公开 runner 通过 14 项。
TOKEN、VERSION 需要部署方绑定回调。LSN 和 Delta Sharing 本轮只测了模拟源。
待验收项包括真实 API、版本变更源、SQL Server CDC、Delta Sharing 和平台工作区。

**验收**　每次 Run 有固定结束条件，完成后退出。通用入口只根据预检结果决定是否读取和提交 checkpoint。
新增一种源端位置格式无需增加通用 manager 分支、SQL 业务列或全局策略注册框架。
本次不引入 streaming、持续消费进程或流式状态目录。第 07 项复用本轮模板做扩展验收。

## 02 · 显式控制可选步骤、staging 位置和生产日志（P1，收益高，成本中）

**原问题**　[入口](../examples/source_to_bronze/postgresql_single_activity/ingest_postgresql_to_bronze.py#L105) 在 SQL 健康检查前
调用了[启动 Spark 的函数](../src/enterprise_fabric_framework/orchestration/postgresql.py)。
第 01 项已显式展示 [DQ 阻断](../examples/source_to_bronze/postgresql_single_activity/ingest_postgresql_to_bronze.py#L278)，并区分检查和写证据的阶段。
表终态与组终态写入在单表异常处理之外，写失败会中断当前循环或汇总。

- [x] 02.1 先校验选择、检查 SQL、加载配置，再绑定 Spark 和 reader。让组级 preflight 失败分支直接可见。
  [两个失败测试](../tests/orchestration/test_configuration_preflight.py)先复现了提前启动 Spark，
  调整后 SQL 不健康或配置加载失败都不会启动 Spark 或分配 Run。Python 3.13 Docker 回归通过
  184 项，另 4 项需集成环境。当时未能收集的 10 个模块已在 03.3 迁移。
- [x] 02.2 显式展示 schema、critical DQ 和 reconciliation 的阻断条件。先写检查结果再阻断。
  分开标注计算和 SQL 写入的 stage，保留 warning、禁用开关和对账 `SKIPPED` 的行为。
- [x] 02.3 将 [CLI 与 Silver 原型路由](../examples/run_postgresql_pipeline.py)
  从教学主线分离，复用 [run_parent](../src/enterprise_fabric_framework/orchestration/parent.py#L46)。
  同步调整 notebook、CLI 示例和[父入口测试](../tests/orchestration/test_parent_pipeline.py)。

### Pipeline 参数与默认行为

**已有能力**　[BronzeFeatures L91–97](../src/enterprise_fabric_framework/producer/contracts.py#L91)
已有前三个开关。[配置加载 L149–167](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/base.py#L149)
可跳过禁用模块的查询。[环境变量](../src/enterprise_fabric_framework/orchestration/postgresql.py)
和 [CLI](../examples/run_postgresql_pipeline.py) 已有入口。下表为父入口支持的 pipeline 参数。

| 参数 | 默认值 | 行为 |
|---|---|---|
| `enable_schema` | `true` | 关闭后跳过 schema 策略加载、校验器构造、校验和结果写入 |
| `enable_dq` | `true` | 关闭后跳过 DQ 规则加载、评估器构造、评估和结果写入 |
| `enable_reconciliation` | `true` | 关闭后不加载规则或执行对账计算，仍写同批次 `SKIPPED`、`passed=true`，满足提交条件 |
| `enable_staging` | `false` | 关闭时不访问 staging 存储，使用当前会话的缓存。开启时先写 Delta，再按固定版本读取 |
| `staging_root` | 空 | 开启 staging 时由父 pipeline 显式传入无凭证的根路径；关闭时忽略该值 |

例如，快速测试时将四个开关全部设为 `false`。**仍会追加 Bronze，增量表仍会提交 checkpoint**，
请选用测试配置和目标表。若 reader 未提供行数，生成 manifest 仍可能触发 Spark 计数。
下面的父入口参数示例保留 staging，跳过 DQ 和对账计算。路径相对于本例绑定的 Lakehouse。

```json
{
  "execution_group_id": "local_postgresql",
  "enable_schema": true,
  "enable_dq": false,
  "enable_reconciliation": false,
  "enable_staging": true,
  "staging_root": "Files/_staging/source_to_bronze"
}
```

### 各环境如何指定 staging_root

由部署侧传入 Spark 可访问的路径，框架统一按路径读写 Delta，无需根据平台名称切换读写逻辑。
Docker 已实测，Fabric 和 Databricks 待平台验证。上面的 JSON 用于 Fabric，本地运行时只需替换根路径。

| 运行环境 | 建议传给 pipeline 的 `staging_root` | 部署时检查 |
|---|---|---|
| 本地 Docker 的 `dev` 容器 | `/home/developer/spark-data/_staging/source_to_bronze` | 容器用户对挂载目录有读写权限 |
| Fabric | `Files/_staging/source_to_bronze` | 所有任务绑定同一默认 Lakehouse，否则使用完整 OneLake 路径 |
| Azure Databricks | `abfss://<container>@<account>.dfs.core.windows.net/_staging/source_to_bronze` | 替换存储标识，验证计算环境对该外部位置的 Delta 读写权限 |

**本地 Docker**　[Compose 挂载定义](../compose.yaml#L5)和 [dev 服务](../compose.yaml#L118)
已将 `spark-data` 命名卷挂到 `/home/developer/spark-data`。将 `_staging/` 与
[Spark warehouse](../dev/Dockerfile#L35) 并列，默认无需新增挂载。
容器的[工作目录](../dev/Dockerfile#L21)是映射到宿主机仓库的 `/workspace`。
直接照搬 Fabric 的相对路径可能把数据写进仓库下的 `Files/`。

需要在宿主机直接查看文件时，可参照 [.env.docker.example](../.env.docker.example#L6)
在仓库根目录的 Compose `.env` 中指定宿主机绝对目录，例如
`FABRIC_SPARK_VOLUME_SOURCE=/mnt/d/enterprise-fabric/spark-data`。pipeline 仍传容器内路径。
该设置会切换整个 Spark 数据目录，包括 warehouse 和 metastore，原命名卷内容不会自动迁移。
重建容器后要保留并重新挂载原卷或同一宿主机目录，避免删除数据卷。

### 参数与 staging 实施任务

- [x] 02.4 将显式参数映射到现有 features。显式 `false` 优先于环境变量和默认值。
  平台传字符串时严格解析 `"true"` 和 `"false"`，非法值在读源前报错。冻结本次实际开关和有效根路径。
- [x] 02.5 开启 staging 时，根路径缺失或包含签名参数等非法内容时在读源前明确失败。
  按 `<staging_root>/<config_id>/<pipeline_run_id>/` 为每表生成独立目录，安全处理路径段。
  对已存在的批次禁止盲目覆盖，先核实关联证据。写入失败或无法确认版本时不登记候选位置、不发布。
- [x] 02.6 在同一 Spark 会话实现可选 staging。成功后登记批次、实际路径和版本，
  后续校验与发布使用该版本。跨会话交接见第 08 项。
- [x] 02.7 通过公开入口参数化覆盖 16 种开关组合。检查禁用组件没有多余查询、初始化或计算，
  两表路径互不覆盖，同一配置的不同 Run 分开存放，缺失路径和写入失败均在预期阶段停止。
- [x] 02.7a 在本地 Docker 通过公开入口启用 staging。以 `orders` 和 `pipeline-001` 为例，
  核对日志中的实际路径为 `/home/developer/spark-data/_staging/source_to_bronze/orders/pipeline-001/`，
  目录包含 `_delta_log/`，仓库内没有新增 staging 文件。保留挂载重建 Spark 容器后，
  在新 Spark 会话按日志与 SQL 核对过的版本读回该批次，验证持久化。

**本地验证**　Python 3.13 Docker 回归通过 221 项，另 5 项集成测试在独立数据库上通过。
当时排除的 10 个历史测试模块已在 03.3 迁移。重跑 002 可补齐已有运行表的列，
SQL 拒绝缺失或冲突的 staging 证据，接受完全相同的重放。
[父入口](../tests/orchestration/test_parent_pipeline.py)保留三种路由。
[公开流程测试](../tests/orchestration/test_runtime_builder.py)覆盖 16 种开关组合及写入、版本核验、
回读失败时的阻断。[配置加载测试](../tests/orchestration/test_configuration_preflight.py)覆盖 8 种策略查询组合。
有效根路径随 features 冻结，关闭时为 null。已有开发库请先重跑
[002](../init/control_plane/002_source_to_bronze_control.sql)，同步部署 SQL 文件。

[集成测试](../tests/control_plane/test_checkpoint_sql_server.py)使用独立 PostgreSQL 和 SQL Server，
以真实生成的配置 ID 和 Run ID 在 Docker 命名卷中写入 staging。新建 Spark 容器重新挂载同一卷，
按 SQL 中的路径和版本 0 检查 `_delta_log`、提交元数据中的 batch_ref 和两条 FULL 记录。
没有使用工作区现有数据卷，仓库内没有新增 staging 文件。仍需平台验收和部署侧清理策略。

- [x] 02.8 通过 [PostgreSQL 公开父入口](../tests/control_plane/test_checkpoint_sql_server.py#L260)在真实
  Spark/Delta 和 SQL Server 中同时开启 staging、schema、DQ、对账。复现命令见[本地验收](operations/FABRIC_UAT.md#local-tests)。

  **2026-12-13 本地验收**　两批均按执行键回读冻结配置、SQL 终态、阶段证据及对应 staging 版本 0。
  首批严格 schema、必填规则和行数对账通过，manifest 记录发布 2 行，checkpoint 提交键 2、版本 1。
  次批新增键 3 的空标签行，schema 通过，DQ 记录 1 行失败并阻断发布。无 manifest 或对账记录，
  Bronze 的 Delta 版本和两条记录不变，checkpoint 未前移。首次建表提交引用为 `UNAVAILABLE`，
  通过 Delta history 独立核对版本，提交标记匹配仍见 06.3。
  隔离 Docker 完整套件 449 项及 4 个子测试通过（94.50 秒，无跳过），Ruff 和 Git 差异检查通过。
  当前仅验收 PostgreSQL，[Delta Sharing 示例](../examples/ingest_delta_sharing.py#L72)仍缺同等 staging 参数入口。
  下一步为 07.1，平台验收仍见 06。

### 每表输出与审计

- [x] 02.8 生产环境默认将完整阶段日志输出到 notebook 或任务控制台。使用现有 logger，
  每个阶段打印开始、成功、跳过原因或失败，包含 UTC 时间、Run、配置 ID、阶段和耗时。
  固定计划后附 batch_ref，有现成计数或版本时一并输出。覆盖组准备、表启动、读取、各检查、
  证据落库、发布、对账、checkpoint 和最终汇总。失败时保留错误代码和脱敏诊断。
- [x] 02.9 **每张表写 staging 前打印完整目标路径，成功后打印实际路径和 staging Delta 版本**。
  写失败时保留尝试路径，明确标记失败或结果未知。关闭时输出跳过原因。不要仅在 DEBUG 级别打印路径。
  不打印凭证、连接串、签名参数、业务行或完整游标，不为日志额外触发 Spark action。

**02.8 本地验证**　[运行日志说明](architecture/SOURCE_TO_BRONZE_PIPELINE.md#following-a-run-in-the-logs)。
[两个公开入口](../tests/orchestration/test_runtime_builder.py)新增的 6 个日志测试先失败再通过。
覆盖跳过原因、零行、未增加计数、表和组终态写失败继续向上抛出、异常消息脱敏。
检查阻断时先记录 BLOCKED，再写证据，最后记录失败。证据写失败时保留实际 SQL 阶段。
工作区日志采集、权限和保留期仍由部署侧验证。

[stage_batch](../src/enterprise_fabric_framework/producer/staging.py) 已覆盖路径、版本、失败和跳过输出。
以下为控制台输出示意，时间和批次引用已简写。写入开始只表示计划位置，成功后才能据此核对版本。

```text
INFO run=pipeline-001 config=orders batch=batch://…a1 stage=STAGING status=STARTED path=Files/_staging/source_to_bronze/orders/pipeline-001/
INFO run=pipeline-001 config=orders batch=batch://…a1 stage=STAGING status=SUCCEEDED path=Files/_staging/source_to_bronze/orders/pipeline-001/ staging_delta_version=0 elapsed_ms=842
INFO run=pipeline-001 config=orders batch=batch://…a1 stage=DQ status=SKIPPED reason=enable_dq_false
ERROR run=pipeline-001 config=customers batch=batch://…b2 stage=STAGING status=FAILED path=Files/_staging/source_to_bronze/customers/pipeline-001/ code=STAGING_WRITE_FAILED
```

### 目标入口示意

以下只展示调用顺序。单表异常转成带已有证据的失败结果，重复启动和结果不确定的控制面故障交给外层核实。
示意中的短方法名、执行对象参数和读取接口尚未全部实现。

```python
# A 组准备。解析上面的 pipeline 参数，校验 staging_root
features, staging_root = parse_run_options(params)
manager.health_check()
configs = manager.load_configurations(selection, features=features)
readers = build_postgres_readers()
group = manager.prepare_execution(configurations=configs, staging_root=staging_root)
components, failures = preflight_bronze_group(group, resolve_reader=readers.resolve)
if failures:
    for execution in group.executions:
        manager.record_bronze_run_result(preflight_blocked_result(execution, failures))
    return finalize_group(group)

# B 每表一个任务。拆进独立进程时，按冻结配置重新绑定本地组件
for execution in group.executions:
    table = components[execution.source_to_bronze_config_id]
    table.validate_execution(execution)
    reader, incremental = table.reader, table.requires_checkpoint
    spec = execution.execution_spec
    features = spec.features
    source = spec.source_config
    manager.start_table(execution, requires_checkpoint=incremental)
    try:
        checkpoint = manager.fetch_source_checkpoint(execution) if incremental else None
        plan = reader.plan_read(source, position=checkpoint.position if checkpoint else None,
                                started_at=utc_now())
        pinned = manager.pin_read_plan(execution, plan=plan, checkpoint=checkpoint)
        batch = reader.read_batch(source, plan=pinned.plan)
        staging = None
        if features.enable_staging:
            path = staging_path(spec.staging_root, execution)
            log_stage(execution, pinned.batch_ref, "STAGING", "STARTED", path=path)
            staging = write_staging_batch(batch.dataframe, path)
            log_stage(execution, pinned.batch_ref, "STAGING", "SUCCEEDED",
                      path=staging.path, staging_delta_version=staging.delta_version)
        else:
            log_stage(execution, pinned.batch_ref, "STAGING", "SKIPPED", reason="disabled")
        manager.record_captured_batch(execution, pinned.batch_ref, batch.next_position,
                                      staging=staging)
        frame = read_staging_batch(staging) if staging else batch.dataframe
        with cached_dataframe(frame) as df:
            if features.enable_schema:
                schema = validate_schema(execution, df, table.schema_validator)
                manager.record_schema_result(schema)
                if not schema.passed:
                    raise SchemaFailure()
            dq = None
            if features.enable_dq:
                dq = evaluate_quality(execution, df, table.quality_evaluator)
                manager.record_quality_result(dq.result)
                if dq.result.has_critical_failure:
                    raise QualityFailure()
            publication = prepare_publication(
                df, quality=dq, source_row_count=batch.source_row_count)
            manifest = publish_bronze(execution, publication, batch_ref=pinned.batch_ref,
                writer=table.writer, commit_evidence_resolver=table.commit_evidence_resolver,
                user_metadata=manager.build_commit_metadata(execution, batch_ref=pinned.batch_ref))
            manager.record_bronze_manifest_result(execution, manifest)
        if features.enable_reconciliation:
            recon = reconcile(execution, manifest, table.reconciliation_evaluator)
        else:
            recon = reconcile(execution, manifest, None)  # SKIPPED
        manager.record_reconciliation_result(recon, batch_ref=pinned.batch_ref)
        if not recon.passed:
            raise ReconciliationFailure()
        if incremental:
            manager.commit_checkpoint(execution, batch_ref=pinned.batch_ref)
    except Exception as error:
        result = failed_result_with_evidence(execution, error)
    else:
        result = completed_result_with_evidence(execution)
    manager.record_bronze_run_result(result)

# C 汇总
results = manager.load_table_results(group.pipeline_run_id)
validate_all_tables_finished(group, results)
outcome = aggregate(results)
manager.record_execution_group_result(outcome)
return outcome
```

**验收**　新组员只看示例即可指出所有写入点、FULL 跳过的步骤、preflight 失败表的
`FAILED` 和同组其他表的 `DEFERRED`。组件内部保留参数解析、游标语义、计划防篡改、
候选位置校验、Spark 表达式及计数、Delta 版本关联、哈希与事务细节。

## 03 · 精简内部类型，让字段变化留在负责的组件（P1，收益高，成本中）

### 从 ProducerRunResult 判断改动范围

保留 [`_ingest_table() -> ProducerRunResult`](../examples/source_to_bronze/postgresql_single_activity/ingest_postgresql_to_bronze.py#L165)。
增加一个可选字段通常无需修改函数返回标注。实际成本在于同一字段要经过多少次构造、转换和持久化。
例如，[表结果](../src/enterprise_fabric_framework/producer/contracts.py#L221)包含各阶段证据，
[组结果](../src/enterprise_fabric_framework/producer/contracts.py#L246)又包含所有表结果。
[结果构造函数](../src/enterprise_fabric_framework/producer/runtime.py#L237)还从部分证据提取 `evidence_refs`。
新增一个调试指标时，优先避免逐层添加同名字段。

| 典型变化 | 预期频率 | 建议由谁处理 |
|---|---|---|
| 读取耗时、staging 字节数、调试上下文 | 高 | 仅用于排障时留在局部变量或日志。需要随结果返回时使用有大小限制的 `metrics` 字典 |
| JDBC 选项、复合游标字段、读计划边界 | 高 | reader 解释并校验现有 `reader_options`、`CursorPosition.payload`、`ReadPlan.payload`。凭证留在部署绑定 |
| Writer 存储选项、DQ 范围或正则参数、对账容差 | 高 | 具体插件校验自己的参数。新增需求时再扩展配置，保留通用规则身份、顺序、严重性和失败动作 |
| 功能开关、平台运行信息 | 中 | 影响分支的开关保留具名布尔字段。通用运行身份由 `OrchestrationContext` 表达，平台特有诊断留在部署侧 |
| 执行键、状态、批次引用、checkpoint 版本 | 低 | 保留明确字段及边界校验。用于恢复的 staging 路径与版本按 04.5 持久化，不能只存于日志或指标 |

频率是基于当前扩展计划的估计。近期已有一次类似调整，提交 `b588a4d` 将通用执行配置中的
watermark 专属字段移入 reader 配置。第 07 项继续用复合游标验证这种改动能否局限在 reader 内。

### 类型取舍

| 场景 | 建议 |
|---|---|
| 公开函数和插件 | 保留参数与返回类型，便于查找调用方。简单输入优先用具名参数，单值结果可直接返回基础类型 |
| 临时计算 | 由 Python 和 IDE 推断明显的局部变量类型。只在函数内使用的计数、计时和日志上下文无需专用模型 |
| 本地 Spark 对象 | 保留关联紧密的 `CapturedBatch`、`QualityEvaluation`、`PublicationInput`。组件绑定只在进程内使用 |
| 跨 task 或写 SQL | 保留冻结配置、执行身份、游标与计划、manifest、检查结果、错误和终态的校验。扩展字段也须限制大小并验证 JSON |
| 复杂插件参数 | 可在插件内部保留专用模型，例如 [watermark 参数与计划](../src/enterprise_fabric_framework/producer/readers/timestamp_table_reader.py#L17)，由对应组件检查边界和格式 |

### 第一批 · 简化读取与计数，保留现有任务编号

**01B 前的调用链**　[TimestampTableReader L102–127](../src/enterprise_fabric_framework/producer/readers/timestamp_table_reader.py#L102)
将固定计划还原成内部模型，再经 [read(mode) L72–102](../src/enterprise_fabric_framework/producer/readers/reader.py#L72)
包装为 `SourceReadResult`，随后转成 `CapturedBatch`。另有两个含义不同的
[`SourceReadEvidence`（读取参数）](../src/enterprise_fabric_framework/producer/readers/reader.py#L33)
和 [`SourceReadEvidence`（执行证据）](../src/enterprise_fabric_framework/producer/contracts.py#L182)。

- [x] 03.1 managed reader 直接调用物理读取方法并返回 `CapturedBatch`，保留源端提供的行数。
  01B 的直接调用对带行数的子类返回值处理有误。本轮在 [TimestampTableReader](../src/enterprise_fabric_framework/producer/readers/timestamp_table_reader.py)
  修复。普通 Spark 帧直接返回到批次，只有子类显式提供读取结果时才提取行数。独立脚本保留 `read(mode)`。
- [x] 03.2 将[示例中的计数更新](../examples/source_to_bronze/postgresql_single_activity/ingest_postgresql_to_bronze.py#L287)和
  [通用入口的同类更新](../src/enterprise_fabric_framework/orchestration/bronze.py#L215)收拢到结果构造处。
  用局部变量保留最后已知行数，避免反复 `model_copy()`。验证 DQ 阻断或发布失败时仍有已取得的计数，零行与未知行数可区分。
  由 [build_run_result](../src/enterprise_fabric_framework/producer/runtime.py) 最后一次构造执行证据。
  [公开路径](../tests/orchestration/test_runtime_builder.py)的 8 个子类测试先失败再通过，覆盖两种 reader、
  FULL 与 TIMESTAMP、零行和非零行。验证 DQ 阻断、计数失败、追加失败时仍保留最后已知计数。
- [x] 03.3 迁移 10 个旧接口测试模块，恢复[完整测试收集与运行](operations/FABRIC_UAT.md#local-tests)。
  - [多源入口](../tests/examples/test_ingest_delta_sharing.py)走当前 `main()`，验证按需绑定、混合读取、参数和执行结果。
    [选表](../tests/examples/test_bronze_selection.py)和[冻结配置](../tests/examples/test_prepared_configuration.py)
    覆盖组、显式 ID、子集、修改后准备及非法参数。未注册配置不再作为可运行场景。
  - [JDBC](../tests/connector/test_jdbc_connector.py)和[Fabric SQL](../tests/connector/test_fabric_sqldatabase_connector.py)
    改用 reader 和公开控制面健康检查。Fabric 使用模拟 notebook 身份。
  - [SQL 执行器](../tests/control_plane/test_sql.py)和[管理器](../tests/control_plane/test_sql_bronze_manager.py)
    验证绑定、事务、分配校验、自定义 SQL 与审计写入。真实 SQL Server 补测禁用项、跨组选表和外键失败整笔回滚。
  - [组流程](../tests/orchestration/test_producer.py)、[交付契约](../tests/producer/test_delivery.py)
    和[单表流程](../tests/producer/test_runtime.py)覆盖失败隔离、重复启动、证据身份、质量警告、追加后故障和 checkpoint 冲突。
    删除退役的 worker、租约和心跳假设。重复场景沿用现有公开入口测试。
  - 验证记录　迁移前 246 项可收集、10 个模块导入失败。Python 3.13 Docker 迁移后无排除参数，
    收集 353 项。默认环境 347 项通过，6 项需要数据库或 Spark。独立 PostgreSQL、SQL Server 与 Spark/Delta
    环境下整套一次运行 353 项全部通过，零跳过。测试目录 Ruff 检查通过。
- [x] 03.4 移除 Bronze 的四个旧字段别名和三处 SQL 重放时的兼容哈希。
  [字段映射和切换说明](architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md#bronze-field-names-and-replay)
  包含自定义 SQL 的调整方法。Silver 原型与 03.9 的平台运行标识保持原样。
  [真实 SQL 重放测试](../tests/control_plane/test_checkpoint_sql_server.py)从公开入口生成一批证据，
  验证 manifest、表、组均可重放相同内容，拒绝不同内容及历史字段格式的哈希，
  核对审计事件、checkpoint 版本和 Bronze 行数均未重复增加。
  Docker 集成环境一次运行 360 项通过。随后新增 2 项嵌套证据旧字段测试，默认环境 355 项通过，
  7 项需要集成环境，均已在前述集成运行通过。Ruff 与改动的 Python 源文件类型检查通过。

### 第二批 · 逐个精简插件接口和重复字段

以下类型已被调用方引用。每次只改一组接口，先查包级导出、部署插件和测试，再同步修改实现与调用方。

- [x] 03.5 移除 `ReadCapabilities` 和包级导出，[reader 校验](architecture/SOURCE_TO_BRONZE_PIPELINE.md#reader-interface)
  直接返回是否需要 checkpoint。同步 JDBC、Delta Sharing 共用的时间戳实现、JDBC 键集、SQL Server CDC、
  TOKEN、VERSION 和单表绑定逻辑。

  **2026-12-13 本地验收**　改动前 [公开组入口](../tests/orchestration/test_producer.py)新增的 5 项测试均失败。
  迁移后，混合组仅为增量表查询和提交 checkpoint。模式不符、整数、空值和字符串均在整组启动前被拒绝。
  reader、组入口和预检专项 120 项通过。Ruff 和 7 个改动生产模块的 mypy 检查通过。
  隔离 Docker 完整套件 419 项及 4 个子测试通过（87.84 秒，无跳过）。
  仓库外的自定义 reader 需同步升级，平台验证仍见 06。

- [x] 03.6 移除 `DeltaCommitEvidence` 和包级导出，[提交证据 resolver](architecture/SOURCE_TO_BRONZE_PIPELINE.md#bronze-commit-evidence)
  直接返回 Delta 版本号。仓库内仅 Spark 实现、发布函数和测试依赖该包装。

  **2026-12-13 本地验收**　[公开组入口](../tests/producer/test_runtime.py)和
  [resolver](../tests/producer/writers/test_bronze_writer_resolver.py)专项 10 项，迁移前 8 项失败，迁移后全部通过。
  版本 0 和 9 均保留提交引用。未请求、查询异常或返回无效版本时核对 manifest 状态、空引用及单次追加。
  无匹配和多条匹配均拒绝关联。仓库外自定义 resolver 需同步升级，首次建表的历史匹配仍按 06.3 验证。
  隔离 Docker 完整套件 425 项及 4 个子测试通过（90.69 秒，无跳过），Ruff 和 3 个改动生产模块的 mypy 检查通过。

- [x] 03.7 [Bronze writer](architecture/SOURCE_TO_BRONZE_PIPELINE.md#bronze-writer-interface)
  直接接收 DataFrame 和具名参数。移除 `BronzeWriteRequest`、`write_bronze()` 及其包级导出。

  **2026-12-13 本地验收**　核查本地项目和 GitHub 账号下可见仓库的默认分支，未发现外部转发函数调用或自定义实现。
  [两条公开入口](../tests/orchestration/test_runtime_builder.py)、[显式发布](../tests/producer/test_explicit_runtime_inputs.py)
  与[内置 writer](../tests/producer/writers/test_bronze_writer_resolver.py)专项 7 项迁移前均失败，迁移后全部通过。
  自定义 writer 只收到一次调用，目标表和提交标记保持原值。未纳入检索的部署代码需按接口说明同步迁移。
  隔离 Docker 完整套件 427 项及 4 个子测试通过（88.24 秒，无跳过），Ruff 和 3 个改动生产模块的 mypy 检查通过。

- [x] 03.8 [源配置和执行规格](../src/enterprise_fabric_framework/producer/contracts.py#L67)共用源字段定义。
  每次绑定提取一份独立的 [SourceReadConfig](architecture/SOURCE_TO_BRONZE_PIPELINE.md#reader-interface)，
  预检、计划和读取复用。源和目标引用的 512 字符限制在构造执行规格时校验。

  **2026-12-13 本地验收**　[两条公开入口](../tests/orchestration/test_runtime_builder.py)先复现重复构造，
  修复后均通过。预检期间将嵌套数字 1 改为布尔值 true、绑定后改写游标列均被拒绝。
  保留版本 1 扁平 JSON 和[分配 SQL 路径](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/allocate_execution_group.sql#L24)。
  [SQL Server 回读](../tests/control_plane/test_checkpoint_sql_server.py)核对分配列、冻结参数和元数据变更前后的执行配置。
  隔离 Docker 完整套件 430 项及 4 个子测试通过（86.05 秒，无跳过），Ruff 和 4 个改动模块的 mypy 检查通过。

- [x] 03.9 [PreparedExecutionGroup](../src/enterprise_fabric_framework/producer/contracts.py#L173)
  统一通过 [OrchestrationContext](architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md#prepared-execution-contract)
  表达外部运行标识。[分配载荷](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/core.py#L137)
  仍为自定义 SQL 提供旧键。直接读取组上两个 Fabric 属性的调用方需改读上下文。

  **2026-12-13 本地验收**　[公开准备入口](../tests/orchestration/test_configuration_preflight.py)先复现 6 项组 JSON 重复字段。
  修复后专项 11 项通过，覆盖旧 JSON 读取、冲突拒绝、[分配前参数校验](../tests/examples/test_prepared_configuration.py)
  及 [SQL Server 回查](../tests/control_plane/test_checkpoint_sql_server.py)。使用 Fabric 和 Databricks 的模拟运行标识均能查回对应 Run。
  隔离 Docker 完整套件 437 项及 4 个子测试通过（87.40 秒，无跳过），Ruff 和两个改动生产模块的 mypy 检查通过。
  03.10–03.11 暂无触发需求，下一步为 03.12。真实平台验证仍见 06。

### 第三批 · 按实际扩展需求调整持久化契约

- [ ] 03.10 首次需要返回动态指标时，在表结果增加可选、有大小限制的 `metrics`。
  保留现有 `result.manifest`、`result.quality` 等访问方式。用 `staging_duration_ms` 和
  `source_size_bytes` 验证新增指标无需修改组模型或 SQL 列。重放复用首次保存的指标，避免重新计时改变载荷哈希。
- [ ] 03.11 新增带参数的 DQ 或对账规则时，沿 [FrozenQualityRule](../src/enterprise_fabric_framework/quality/rules.py#L24)
  和 [SQL 规则投影](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/load_quality_rules.sql#L1)
  核对改动范围。首次引入 `parameters_json` 需要配套 metadata、查询和冻结配置测试。
  后续例如调整取值范围的上下限，应只涉及规则配置与具体插件校验。
- [x] 03.12 [对账 evaluator 和规则](components/reconciliation.md#contracts)改用具名行数参数，移除
  `ReconciliationEvidence`。批次与提交引用保留在 manifest 上。

  **2026-12-13 本地验收**　检索本地项目和 GitHub 账号可检索仓库默认分支，未发现依赖输入输出引用的插件。
  检索范围外的自定义插件需同步升级。[两条公开入口](../tests/orchestration/test_runtime_builder.py)
  迁移前 8 项启用对账的参数断言失败，迁移后专项 19 项通过，含[错误 manifest 拦截](../tests/producer/test_explicit_runtime_inputs.py)
  和[规则与组合 evaluator 的非负校验](../tests/reconciliation/test_evaluation.py)。
  隔离 Docker 完整套件 446 项及 4 个子测试通过（89.80 秒，无跳过），Ruff 和 5 个改动生产模块的 mypy 检查通过。
  下一步为 03.13，平台验证仍见 06。

- [x] 03.13 [父入口](architecture/SOURCE_TO_BRONZE_PIPELINE.md#compact-parent-output)提供可选组摘要。
  Notebook 和测试读取完整 `run_results`，父入口路由使用组状态和 Run ID。SQL 汇总核对每表完整 JSON 和哈希，
  保留默认输出和持久化格式。`evidence_refs` 汇集源读取、manifest、对账引用，未发现独立业务读取方，
  但[修改引用会使 SQL 汇总失败](../tests/control_plane/test_checkpoint_sql_server.py)，保留该字段。

  **2026-12-13 本地验收**　[CLI](../tests/orchestration/test_parent_pipeline.py)新增参数用例先失败后通过。
  [PostgreSQL 三轮](../tests/control_plane/test_checkpoint_sql_server.py)关闭 schema、DQ、对账，前两轮开启 staging。
  从 SQL 取回完整表和组结果，按规范化 JSON 的 UTF-8 字节数测量，父入口仅含 Bronze，12 个表结果的引用列表均为空。

  | 表数 | 各表合计 | 完整组 | 完整父入口 | 父入口摘要 |
  |---|---:|---:|---:|---:|
  | 5 | 7010 | 7134 | 7190 | 654 |
  | 4 | 5770 | 5893 | 5949 | 555 |
  | 3 | 4264 | 4386 | 4442 | 454 |

  按摘要的 Run ID 加载整组，再按配置 ID 核对每张表。版本 1 完整父结果可读回并重放，摘要不用于重放。
  03.4 已退役的字段和历史无序载荷仍按原限制处理。隔离 Docker 完整套件 448 项及 4 个子测试通过
  （88.90 秒，无跳过），Ruff 和两个改动模块的 mypy 通过。下一步为 02.8 四项全开，平台验证仍见 06。

**验收**　可从 `validate_config → plan_read → read_batch` 直接追到具体读取方法。
用一项临时计时、一项 reader 参数和一项提交必需字段分别演练。前两项只改负责的组件，
第三项在相应边界校验并可回查。独立脚本和公开执行路径均有测试，SQL 中没有 DataFrame 或凭证。

## 04 · 补齐三段式部署的交接与汇总（P0，收益很高，成本中）

**原问题**　[分配 SQL](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/allocate_execution_group.sql)
已保存冻结配置和预期表集合，原汇总仅检查传入的结果。首次写入错误成功结果后，修正的载荷还会触发重放哈希冲突。

- [x] 04.1 增加 [load_prepared_execution](architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md#restore-a-prepared-table-execution)，复用现有模型重建冻结 execution。
  小规模也可传 `PreparedBronzeExecution.to_json()`。子任务不可重新选择当前 metadata 或分配新 Run。

  **2026-12-13 本地验收**　[SQL Server 集成测试](../tests/control_plane/test_checkpoint_sql_server.py)
  先复现公开 manager 缺少读取接口。修改同一配置的源和目标、准备第二个 Run、停用配置后，
  独立 manager 按键读回两份原始 execution，序列化内容分别一致，读取后仍能正常首次启动。
  [自定义 SQL profile 测试](../tests/control_plane/test_sql_bronze_manager.py)验证参数绑定、
  冻结策略与规则、错误身份及无效 JSON。专项 9 项通过。
  隔离 Docker（PostgreSQL、SQL Server、Spark/Delta）完整套件 388 项及 4 个子测试通过
  （78.55 秒，无跳过）。Ruff、manager 的 mypy 检查通过，wheel 包含新增 SQL 文件。
  部署自定义 profile 需同步增加该操作。平台验收仍见 06。

- [x] 04.2 从组 preflight 提取 [bind_bronze_table](../src/enterprise_fabric_framework/orchestration/bronze.py)，供子任务在本地重建 reader 和 Spark 组件。
  组级检查仍须在任何表启动前完成。

  **2026-12-13 本地验收**　[公开接口测试](../tests/orchestration/test_runtime_builder.py)
  先复现 3 项缺少绑定接口的失败。提取后编排测试 149 项通过，覆盖冻结 JSON、开关、子任务绑定失败和整组阻断。
  [跨会话测试](../tests/control_plane/test_checkpoint_sql_server.py)通过父任务组预检后，用独立 manager
  和同一 Spark 应用的新会话恢复配置并绑定组件。从 PostgreSQL 读取 2 行，完成 schema、DQ、对账，
  追加至预建 Delta 表，核对版本 1、表终态写入和 checkpoint 版本 1。
  首次追加自动建表的单独试跑未能通过 `userMetadata` 匹配提交，manifest 的版本为空，
  提交证据为 `UNAVAILABLE`。06.3 仍需分别验证首次建表和后续追加，独立平台任务尚未验收。
  隔离 Docker 完整套件 392 项及 4 个子测试通过（80.02 秒，无跳过），Ruff 和编排模块 mypy 通过。

- [x] 04.3 增加 [load_table_results](architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md#group-finalization)
  和 [finalize_bronze_group](architecture/SOURCE_TO_BRONZE_PIPELINE.md#passing-one-table-execution-to-pipeline-activities)，按 Run ID 收集终态，校验后稳定汇总。

  **2026-12-13 本地验收**　[SQL Server 两表回归](../tests/control_plane/test_checkpoint_sql_server.py)
  修复前复现 `RUNNING`、`PREPARED` 两表仅提交一份成功结果仍被接受。修复后缺失、额外、重复、
  未完成、内容或组状态不符均被拒绝，组仍为 `PREPARED`，结果和哈希为空。补齐失败和推迟表的终态后，
  逆序提交与按键汇总可重放。PostgreSQL 子任务追加后、落表终态前汇总被拒，补写终态后两次汇总，
  Delta 仍为 2 行，checkpoint 版本仍为 1。SQL Server 集成模块 15 项通过。
  隔离 Docker 完整套件 399 项及 4 个子测试通过（77.08 秒，无跳过），Ruff 和改动生产模块 mypy 通过。
  平台验收仍见 06。

- [x] 04.4 验证 common 与自定义 SQL profile 的三段式交接，补齐 manager 与公开入口测试。

  **2026-12-13 本地验收**　[manager 测试](../tests/control_plane/test_sql_bronze_manager.py)
  验证缺少任一交接操作时拒绝加载，按自定义语句读取乱序终态并写入有告警的组结果。
  [集成测试](../tests/control_plane/test_checkpoint_sql_server.py)使用 common 和临时自定义 profile，
  分别由三个 manager 完成准备、跨会话表执行与汇总。自定义查询调整参数及投影顺序，增加公司字段。
  额外审计命令失败后，组结果和审计记录一起回滚。重试并重放后，每表仅一条匹配组哈希的审计记录。
  隔离 Docker 完整套件 404 项及 4 个子测试通过（90.35 秒，无跳过）。补充告警用例及强化审计断言后，
  重跑其余模块 388 项及 4 个子测试、自定义 profile 集成 2 项，均通过。Ruff 检查通过。
  仓库没有实际部署的公司 profile，外部 SQL 和平台验收仍按 [UAT](operations/FABRIC_UAT.md) 与 06 跟进。

- [x] 04.5 按执行键和批次核实 [staging 登记证据](architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md#staging-evidence)，
  支持在新会话[只读恢复指定版本](architecture/SOURCE_TO_BRONZE_PIPELINE.md#reopen-a-captured-staging-batch)。

  **2026-12-13 本地验收**　[SQL Server 测试](../tests/control_plane/test_checkpoint_sql_server.py)
  修复前分别复现错路径和版本 42 被接受。修复后两者及大小写、尾部空格、过长批次引用均被拒绝。
  正确证据可重放，回查时可识别被篡改的路径或版本。[两条入口](../tests/orchestration/test_runtime_builder.py)
  验证含路径分隔符和中文的配置 ID 使用相同哈希目录。
  PostgreSQL 公开入口完成后修改源表，再向首次 FULL 的 staging 追加另一批次。新 Spark 会话恢复冻结开关和根路径，
  拒绝错批，按登记版本 0 读回原 2 行。最新 staging 为 3 行，Bronze 仍为 2 行。
  隔离 Docker 完整套件 414 项及 4 个子测试通过（87.53 秒，无跳过），Ruff 和改动生产模块 mypy 通过。
  wheel 已含登记和回查 SQL。自定义 profile 需同步升级，实际平台权限及版本保留仍见 06。
  独立任务的本地验证见第 08 项。

**验收**　准备后修改 metadata 不影响本次执行。表 C 被取消、缺失、仍在 RUNNING 或结果不一致时，
汇总明确报告对应执行键，禁止写成功。重跑汇总不触发业务读取或追加。

## 05 · 由平台串行调度，保留必要的一致性检查（P2，成本低至中）

**部署前提**　定时和手动使用同一父入口，父及相关子 pipeline/job 最大并发实例数设为 1，
父入口等待子任务完成，同一配置没有旁路写入。当前 Bronze 生产路径未发现长期配置锁、租约、心跳或接管。

| 现有机制及证据 | 解决的问题 | 建议 |
|---|---|---|
| [PREPARED → RUNNING](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/start_table.sql#L8) | 同一 Run/config 只能启动一次，冻结 requires_checkpoint。不同 Run 仍可分别启动 | 已改为条件 UPDATE 和行数检查，公开接口为 start_table |
| [checkpoint row_version](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/commit_checkpoint.sql#L10) | 旧执行即使稍后串行恢复，也不能覆盖新进度。相同已提交批次重放直接成功 | 保留版本检查，manager 从 checkpoint 提取版本，首次按 0 处理 |
| [短事务锁](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/record_bronze_manifest_result.sql#L16) 和 [提交回滚](../src/enterprise_fabric_framework/control_plane/sql_executor.py#L126) | 保护证据检查、写入与审计，或 checkpoint 更新与提交标志的原子性 | 保留短事务，逐条评估锁提示，避免跨 Spark 操作持锁 |

- [x] 05.1 两条入口统一使用 [start_table](architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md#starting-a-table)。
  保留 `claimed_at`，无需 DDL 迁移。外部调用方和自定义 SQL profile 需按迁移说明同步更新。

  **2026-12-13 本地验收**　[默认与自定义 SQL profile](../tests/control_plane/test_checkpoint_sql_server.py#L133)
  的两个用例先复现接口缺失，迁移后专项 15 项通过。并发启动仅一次成功，重复启动不改写时间、
  checkpoint 要求和已有终态。缺失执行键单独报错。两条入口均记录重复启动诊断且不写覆盖性失败结果。
  隔离 Docker 完整套件 464 项及 4 个子测试通过（122.47 秒，无跳过），Ruff、6 个生产文件的 mypy
  和 Git 差异检查通过。下一步为 05.2，平台串行调度验证仍见 06。

- [x] 05.2 [串行恢复测试](../tests/control_plane/test_checkpoint_sql_server.py#L209)验证 A 读取版本 7 后中断，
  B 读取同一版本并提交版本 8，A 经新建 manager 恢复时收到 `CheckpointVersionConflictError`。

  **2026-12-13 本地验收**　默认和自定义 SQL profile 均通过。重放 B 的同批提交成功，
  换成 A 的批次引用则拒绝。每次核对版本 8、游标 ID 9、所属 Run、更新时间及 A、B 提交标志均未改变。
  [提交专项](operations/FABRIC_UAT.md#serial-checkpoint-recovery)共 9 项通过，覆盖首次提交竞争及发布、对账资格。
  隔离 Docker 完整套件 466 项及 4 个子测试通过（122.98 秒，无跳过），Ruff 和 Git 差异检查通过。
  现有提交逻辑无需调整。下一步为 06.1，尚未在目标平台部署或验证调度行为。

**验收**　重复启动不写覆盖性的失败终态。相同证据可重放，冲突内容被拒绝。未完成发布或对账未通过
不得推进 checkpoint。无需 worker、租约、心跳或自动接管。

## 06 · 部署三段式流程并演练失败（部署侧，平台待验证）

按[平台映射](architecture/SOURCE_TO_BRONZE_PIPELINE.md#passing-one-table-execution-to-pipeline-activities)
先部署每表一个 Spark 会话。表执行键为 `pipeline_run_id` 与 `source_to_bronze_config_id`。

| 阶段 | 输入 | 输出和持久化 | 失败处理 |
|---|---|---|---|
| A 准备与整组检查 | 选择范围、开关、平台 lineage | SQL pipeline_run、source_to_bronze_run 与冻结配置，输出执行键列表 | 选择无效不分配 Run。preflight 失败写各表及组结果，跳过 B |
| B 逐表执行 | 执行键或冻结 JSON、本地连接 | Bronze Delta、SQL 检查证据、manifest、checkpoint、表终态 | 普通失败落表终态，继续其他表。进程中断由 C 识别缺失 |
| C 汇总 | Run ID、预期集合、表终态 | SQL pipeline_run.result_json 和平台状态 | 核对所有预期表，缺失则报警。仅重放相同汇总，不重新执行 B |

- [ ] 06.1 Fabric 用准备活动、ForEach 内 Notebook 和汇总活动。Databricks 用准备 task、For each
  与汇总 task。部署侧配置凭证、依赖、参数、失败分支和重试。当前 preflight 构造 reader，准备任务可先用 notebook。
- [ ] 06.2 在目标平台实测定时与手动重叠、子任务排队、循环并发、父任务取消和手工重试。
  核实前一批子任务退出后下一批才会启动，失败迭代仍可汇总。记录排队或跳过的实际行为。
- [ ] 06.3 验证平台对 Delta userMetadata、历史访问、SQL 身份、事务和 JDBC 隔离的支持。
  在 append 前后、manifest 写入前后、checkpoint 提交响应丢失时分别注入故障。
- [ ] 06.4 在目标平台直接传入布尔值和字符串 false，确认参数生效。验证单会话开关两条路径。
  按 Run/config 从任务输出定位每表路径、失败或跳过原因，并与 SQL 和实际 Delta 版本交叉核对。
  部署侧配置日志采集、访问权限及保留期，确认不依赖临时 notebook 输出进行长期审计。

### 恢复演练的判断依据

[Writer L43–47](../src/enterprise_fabric_framework/producer/writers/base.py#L43) 使用普通 append。
[每次物理写入有新标记](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/base.py#L253)，
[runtime L134–162](../src/enterprise_fabric_framework/producer/runtime.py#L134) 即使没有确切 Delta 版本也可能生成
`COMPLETE` manifest。当前对账比较 manifest 计数，无法独立证明 Delta 没有重复行。

| 故障位置 | 演练期望 |
|---|---|
| 确认发布前失败 | 修复后按选择范围发起新 Run |
| 可能已追加，SQL manifest 缺失 | 暂停自动发布重试，核实 SQL 与 Delta history 的 Run、配置、批次和物理标记。证据不足时人工核实 |
| Manifest 已写，对账失败 | 保留证据，不提交 checkpoint。禁止直接重跑 append |
| 提交响应丢失 | 使用原 Run/config/batch 核实和重放提交，确认版本只推进一次 |
| 表或组结果响应丢失 | 核实已存结果，以相同内容重放。终态 Run 暂不支持任意阶段恢复 |

**验收**　完成三段式端到端试运行，保留平台运行链接、SQL 结果和 Delta 版本证据。
明确记录平台串行化无法消除重复物理追加的风险。

## 07 · 用第二张表验证复合游标模板的复用范围

**切换前基线**　[集成测试](../tests/control_plane/test_checkpoint_sql_server.py)原有 `_KeysetReader`，通过公开 `run_bronze_group()` 连读同一时间戳下的 420、421。
它仅使用字符串时间、每批一行和 `first()`，空批次时没有可调用 `asDict()` 的行。
[游标与计划模型 L29–88](../src/enterprise_fabric_framework/producer/contracts.py#L29)、
[配置 DDL L24–35](../init/control_plane/001_source_to_bronze_metadata.sql#L24)
和[进度 DDL L168–177](../init/control_plane/002_source_to_bronze_control.sql#L168) 已支持 reader 自定义计划和有界 JSON。
01B 已用实际 JDBC 模板替换测试专用 reader，第二张表已通过。以下保留完整扩展验收范围。

**源端条件**　[JDBC 读取约束](architecture/SOURCE_TO_BRONZE_PIPELINE.md#batch-reader-templates)
说明稳定可见性要求。07.2 核对实际捕获的数据与进度。捕获前删除的数据和落后于已提交键的迟到记录仍可能丢失。

- [x] 07.1 [第二张 PostgreSQL 表](../tests/control_plane/test_checkpoint_sql_server.py#L359)复用
  `local_postgres_jdbc` 和 `COMPOSITE`，通过 metadata 指定独立的源、目标和 `changed_at, event_id`。
  无需新增 factory 或修改运行时。

  **2026-12-13 本地验收**　原 events 样本只有一条整秒记录。改用乱序数据和两行批次，
  核对 SQL 固定计划、`cursor.composite@1` 的源及列顺序、已提交位置和 Spark 读取的 Bronze 行。
  初始位置从 +11:00 转为 UTC，排除同一微秒的 ID 7。首批包含 9、12，次批包含 15 和下一微秒的 1，
  第三批为空且保留原键。两项[空键测试](../tests/control_plane/test_checkpoint_sql_server.py#L495)
  分别验证空时间戳和空 ID 在计划阶段失败，无发布或 checkpoint。
  专项 3 项通过，隔离 Docker 完整套件 451 项及 4 个子测试通过（96.16 秒，无跳过），Ruff 和 Git 差异检查通过。
  本次批内源数据稳定，计划后修改源表的风险留给 07.2，平台验证仍见 06。

- [x] 07.2 [JDBC 范围读取](../src/enterprise_fabric_framework/producer/readers/jdbc_keyset.py#L139)
  在计划下界和上界之间用 Spark 固定实际批次，从同一份数据取得行数和最大键，空批沿用下界。

  **2026-12-13 本地验收**　[PostgreSQL 公开入口](../tests/control_plane/test_checkpoint_sql_server.py#L523)
  5 个场景分别先失败再通过。计划上界为 2，删除边界行后，复合键和数值键均只提交到 1。
  把 2 移到 4、读取返回后再删除 1，staging 和 Bronze 流程仍发布 1。删除整个范围后提交初始位置。
  计划后改为空键在读取阶段失败，无发布或 checkpoint。核对 SQL 计划、候选位置、checkpoint 和实际 Delta 行。
  隔离 Docker 完整套件 456 项及 4 个子测试通过（114.06 秒，无跳过），Ruff、JDBC 模块 mypy 和 Git 差异检查通过。
  下一步为 07.3。Spark 本地检查点依赖执行器存储，实际平台资源与故障恢复仍待 06 验证。

- [x] 07.3 通过 PostgreSQL 公开入口补齐[初始游标错误](../tests/control_plane/test_checkpoint_sql_server.py#L615)和
  [首次空批及后续失败](../tests/control_plane/test_checkpoint_sql_server.py#L638)。同时间戳、多行批次、
  第三轮空批、时区精度和源表变化见 07.1–07.2。

  **2026-12-13 本地验收**　初始元组缺项、无时区和布尔 ID 均在预检失败。首次空表发布 0 行，
  SQL 保存初始键并提交版本 1。已存游标缺时区时，计划失败，Delta 版本不变。
  临时 SQL profile 在更新 checkpoint 和提交标志后抛错，两项写入一起回滚，原 Run、位置和版本不变。
  失败 Run 保留候选 ID 42 与完整 manifest，Delta 已追加 1 行，重跑前须核对发布证据。
  [验收说明](operations/FABRIC_UAT.md#local-tests)已更新。隔离 Docker 完整套件 461 项及 4 个子测试通过
  （122.98 秒，无跳过），Ruff 和 Git 差异检查通过。下一步为 05.1，平台验收仍见 06。

**验收**　接入第二张同类表只改配置及测试数据，通用 manager、SQL 和其他 reader 中没有游标特例。
当 reader 需要源端快照时，在 reader 或 staging 层满足，避免通用控制面解释业务键。

## 08 · PostgreSQL 单入口与多 Activity 模板

[模板选择](../examples/source_to_bronze/README.md) · [交接契约](architecture/SOURCE_TO_BRONZE_PIPELINE.md#independent-postgresql-activities) · [SQL 升级](architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md#stage-result-reads)

用户已明确需要独立调度 Schema、DQ 和对账。原 08.1–08.3 的 staging、证据回读与版本验证
分别归入 08.4、08.3、08.10。计划和读取仍在同一入口，无需单独回读计划。

- [x] 08.1 迁移单入口，保留旧模块公开导入和父 Pipeline 启动方式。
- [x] 08.2 共享 SQL 连接配置、Spark、Reader 和 Feature 解析，按开关预检。
- [x] 08.3 Manager 回读 Schema、DQ、Manifest 和对账证据，验证身份和批次。
- [x] 08.4 多入口分配前要求共享 staging，恢复 SQL 登记的初始 Delta 版本。
- [x] 08.5 A 整组预检，B1 只启动一次，固定计划并登记捕获结果。
- [x] 08.6 B2 和 B3 独立检查，关闭时不启动对应任务。失败先保存证据。
- [x] 08.7 B4 检查发布资格，B5 仅依赖 Manifest 计数对账。
- [x] 08.8 B6 处理成功和失败终态，C 核对所有预期表，拒绝缺失终态。
- [x] 08.9 本地支持进程内调试与独立进程调度。默认按表串行。
- [x] 08.10 双模板结果对照和跨进程故障验收。
- [x] 08.11 两套模板的 README、架构契约和部署映射。新增数据源示例按[双入口与共享后端规范](architecture/SOURCE_TO_BRONZE_PIPELINE.md#paired-examples-and-shared-backend)验收。

**Docker 验证 · 2026-12-13**　使用 PostgreSQL、SQL Server 和 Spark/Delta。通过
[入口测试](../tests/examples/test_postgresql_activities.py)覆盖八种开关组合、整组预检失败、
缺少阶段结果和提交版本冲突。[集成测试](../tests/control_plane/test_checkpoint_sql_server.py)
对单入口和拆分入口执行相同的两批断言。首批两行成功，次批 DQ 失败，Bronze 版本与游标不变。
多表组的第一张表读取失败后，第二张表仍完成全量发布。重复调用已有 Manifest 的发布步骤没有重复追加。

在独立子进程完成 B1 后，另一个 Spark 会话向 PostgreSQL 和 staging 分别追加不同记录。
后续进程仍发布原版本两行，按原批次完成对账和提交。完整 Docker 套件 **512 项和 4 个子测试通过**
（260.09 秒，无跳过）。Ruff、Git 差异检查和 19 个相关文件的常规 mypy 通过。
全量 98 个文件使用 `--ignore-missing-imports` 通过，默认全量依赖限制见复审记录。

使用仓库自带的 `local_postgresql` 组运行多入口 CLI。进程内模式两表均通过。
独立进程模式关闭三项检查后，`local_postgresql_full` 成功，日志中未启动三个可选任务。
升级自定义 SQL profile 需要补齐四份回读脚本，本次无 DDL 变更。

**范围**　支持当前告警和阻断型 DQ。改变待发布行集的规则需要独立批准版本，暂未支持。
单表发布仍要求串行。发布结果不确定时先核对 SQL 和 Delta history，禁止自动重试追加。
平台的身份权限、版本保留、清理和调度行为仍待 06.1–06.4 验收。
