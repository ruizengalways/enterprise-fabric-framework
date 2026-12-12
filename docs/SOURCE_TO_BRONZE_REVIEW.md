# Source-to-Bronze 设计审查与推进清单

审查日期为 2026-12-12。初次审查基于当时的工作区。后续验证记录见各项，尚未进行平台验收。行号用于定位审查时的实现，后续以函数名为准。

**从第 01 项开始，每次完成一项就勾选并附上 PR 或验收记录。** 当前下一步为 **03.5 简化 ReadCapabilities**。
第 02 项包含单会话可选 staging，第 01–06 项交付三段式部署，
第 07 项用复合游标验证扩展性，第 08 项只在需要跨 Spark 会话拆表时推进。
文中的新方法名和伪代码是建议。已支持的范围以[使用模型](USAGE_MODEL.md)为准，
实现时只更新对应的[规范文档](README.md)，未决契约只记入 [OPEN.md](decisions/OPEN.md)。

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
- [x] 01.3 [PostgreSQL 示例](../examples/ingest_postgresql_to_bronze.py#L162)和通用入口
  复用 preflight、各阶段函数、错误分类与结果构造，保留可读的调用顺序和相邻的 SQL 写入。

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

**原问题**　[入口](../examples/ingest_postgresql_to_bronze.py#L105) 在 SQL 健康检查前
调用了[启动 Spark 的函数 L302–329](../examples/ingest_postgresql_to_bronze.py#L302)。
第 01 项已显式展示 [DQ 阻断](../examples/ingest_postgresql_to_bronze.py#L237)，并区分检查和写证据的阶段。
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
可跳过禁用模块的查询。[环境变量 L294–299](../examples/ingest_postgresql_to_bronze.py#L294)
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
[Spark warehouse](../scripts/dev/Spark.Dockerfile#L35) 并列，默认无需新增挂载。
容器的[工作目录](../scripts/dev/Spark.Dockerfile#L21)是映射到宿主机仓库的 `/workspace`。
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
  后续校验与发布使用该版本。第 08 项再将这些调用拆到不同会话。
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

保留 [`_ingest_table() -> ProducerRunResult`](../examples/ingest_postgresql_to_bronze.py#L166)。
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
- [x] 03.2 将[示例中的计数更新](../examples/ingest_postgresql_to_bronze.py#L226)和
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

- [ ] 03.5 [ReadCapabilities](../src/enterprise_fabric_framework/producer/readers/reader.py#L54)
  仅返回 `requires_checkpoint`。改为具名变量接收 `bool`，同步 timestamp、CDC、自定义测试 reader 与 preflight。
  验证 FULL 跳过 checkpoint，增量模式仍读取和提交。
- [ ] 03.6 [DeltaCommitEvidence](../src/enterprise_fabric_framework/producer/writers/commit_evidence.py#L17)
  仅携带版本。让 resolver 直接返回 `int`，同步发布函数，保留版本 0、未请求和无法取得证据三种情况的区分。
- [ ] 03.7 将 [BronzeWriteRequest](../src/enterprise_fabric_framework/producer/writers/base.py#L17)
  简化为 `writer.write(df, target_table=..., user_metadata=...)`。核对自定义 writer 与测试。
  确认没有外部依赖后再删除只转发请求的 `write_bronze()`。
- [ ] 03.8 消除 [SourceReadConfig](../src/enterprise_fabric_framework/producer/contracts.py#L66)
  与 [ProducerExecutionSpec.source_config](../src/enterprise_fabric_framework/producer/contracts.py#L125)
  的重复字段和重复构造。若改为嵌套 `source`，同步核对[分配 SQL 的 JSON 路径](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/allocate_execution_group.sql#L24)
  和已冻结配置的读取，确保 reader 只依赖源配置。
- [ ] 03.9 将 [PreparedExecutionGroup](../src/enterprise_fabric_framework/producer/contracts.py#L159)
  内重复的 Fabric ID 归并到 `OrchestrationContext`。核查[兼容转换和分配载荷](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/core.py#L97)，
  保证两种平台的运行标识均可回查。

### 第三批 · 按实际扩展需求调整持久化契约

- [x] 03.10 首次需要返回动态指标时，在表结果增加可选、有大小限制的 `metrics`。
  保留现有 `result.manifest`、`result.quality` 等访问方式。用 `staging_duration_ms` 和
  `source_size_bytes` 验证新增指标无需修改组模型或 SQL 列。重放复用首次保存的指标，避免重新计时改变载荷哈希。
- [x] 03.11 新增带参数的 DQ 或对账规则时，沿 [FrozenQualityRule](../src/enterprise_fabric_framework/quality/rules.py#L24)
  和 [SQL 规则投影](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/load_quality_rules.sql#L1)
  核对改动范围。首次引入 `parameters_json` 需要配套 metadata、查询和冻结配置测试。
  后续例如调整取值范围的上下限，应只涉及规则配置与具体插件校验。
- [x] 03.12 核查 [ReconciliationEvidence](../src/enterprise_fabric_framework/reconciliation/evidence.py#L24)
  的输入输出引用是否有插件依赖，再评估改用具名计数参数。保留 manifest 身份检查和行数非负校验。
- [x] 03.13 对照表、组、父入口的实际消费者，量化重复证据的 JSON 大小，核对 `evidence_refs` 的使用。
  仅在可按执行键取回完整证据且旧结果可读取、可重放后，精简重复的组级输出。

**验收**　可从 `validate_config → plan_read → read_batch` 直接追到具体读取方法。
用一项临时计时、一项 reader 参数和一项提交必需字段分别演练。前两项只改负责的组件，
第三项在相应边界校验并可回查。独立脚本和公开执行路径均有测试，SQL 中没有 DataFrame 或凭证。

## 04 · 补齐三段式部署的交接与汇总（P0，收益很高，成本中）

**代码发现**　[分配 SQL L17–31](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/allocate_execution_group.sql#L17)
已保存冻结的 `execution_spec_json`。[Manager L265–381](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/base.py#L265)
具备阶段写入方法，缺少按执行键恢复配置和收集表终态的公开接口。
[组模型 L246–262](../src/enterprise_fabric_framework/producer/contracts.py#L246) 和
[组结果 SQL L16–35](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/record_execution_group_result.sql#L16)
未比对完整预期集合。准备 A、B、C 后只收到 A、B 时，可能错误汇总成功。

- [ ] 04.1 增加 `load_prepared_execution(run_id, config_id)`，复用现有模型重建冻结 execution。
  小规模也可传 `PreparedBronzeExecution.to_json()`。子任务不可重新选择当前 metadata 或分配新 Run。
- [ ] 04.2 从现有组 preflight 中提取单表组件绑定逻辑，供子任务在本地重建 reader 和 Spark 组件。
  组级检查仍须在任何表启动前完成。
- [ ] 04.3 增加 `load_table_results(run_id)`，同时取得预期配置集合。组写入前核对 SQL 已准备集合、
  已持久化终态及传入结果，按稳定顺序聚合，保证相同结果可重放。
- [ ] 04.4 更新 common 和部署自定义 SQL profile、manager 测试及公开入口集成测试。
- [ ] 04.5 核对 SQL 读取接口能恢复冻结的开关和根路径。启用 staging 时，按 Run/config/batch
  回查第 02 项登记的实际路径和版本。日志用于排障，持久化证据用于核实批次，不能从控制台文本推断提交成功。

**验收**　准备后修改 metadata 不影响本次执行。表 C 被取消、缺失、仍在 RUNNING 或结果不一致时，
汇总明确报告对应执行键，禁止写成功。重跑汇总不触发业务读取或追加。

## 05 · 由平台串行调度，保留必要的一致性检查（P2，成本低至中）

**部署前提**　定时和手动使用同一父入口，父及相关子 pipeline/job 最大并发实例数设为 1，
父入口等待子任务完成，同一配置没有旁路写入。当前 Bronze 生产路径未发现长期配置锁、租约、心跳或接管。

| 现有机制及证据 | 解决的问题 | 建议 |
|---|---|---|
| [PREPARED → RUNNING](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/mark_bronze_run_running.sql#L9) | 同一 Run/config 只能启动一次，冻结 requires_checkpoint。不同 Run 仍可分别启动 | 保留状态，改为条件 UPDATE 和行数检查。对外可简化为 start_table |
| [checkpoint row_version](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/commit_checkpoint.sql#L10) | 旧执行即使稍后串行恢复，也不能覆盖新进度。相同已提交批次重放直接成功 | 保留版本检查，manager 从 checkpoint 提取版本，首次按 0 处理 |
| [短事务锁](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/record_bronze_manifest_result.sql#L16) 和 [提交回滚](../src/enterprise_fabric_framework/control_plane/sql_executor.py#L126) | 保护证据检查、写入与审计，或 checkpoint 更新与提交标志的原子性 | 保留短事务，逐条评估锁提示，避免跨 Spark 操作持锁 |

- [ ] 05.1 简化启动接口和诊断名称，同步两条入口、manager、SQL profile 和重复启动测试。
  若重命名 claimed_at，同步 DDL 及已有数据库迁移。
- [ ] 05.2 用[现有提交测试 L85–123](../tests/control_plane/test_checkpoint_sql_server.py#L85)
  验证同批重放、版本冲突和提交资格。补串行场景，A 读取版本 7 后中断，B 提交为 8，A 再提交须被拒绝。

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

- [ ] 07.1 复用 01B 的 JDBC 复合游标模板，通过另一份 PostgreSQL metadata 指定源表、目标表、
  有序游标列和初始位置。核对 schema_ref、UTC 精度、非空键和稳定排序。同一连接不增加 factory。
- [ ] 07.2 使用 Spark 按 `updated_at > t OR (updated_at = t AND order_id > id)` 过滤，
  固定本批上界。对实际选中数据取最大复合键，空批保留合法候选位置。验证数据与游标来自同一快照。
- [ ] 07.3 通过公开路径覆盖相同时间戳、多行批次、首次为空、第三轮为空、错误游标格式、时区精度、
  源表变化和 checkpoint 失败。按 SQL checkpoint 与实际 Bronze Delta 结果验收。

**验收**　接入第二张同类表只改配置及测试数据，通用 manager、SQL 和其他 reader 中没有游标特例。
当 reader 需要源端快照时，在 reader 或 staging 层满足，避免通用控制面解释业务键。

## 08 · 按需拆分单表任务（可选）

**触发条件**　只有明确需要独立调度、权限隔离或跨会话检查时才推进。单会话可独立启用第 02 项的 staging。
[当前示例 L207–226](../examples/ingest_postgresql_to_bronze.py#L207) 先登记候选位置，
[缓存函数 L279–290](../src/enterprise_fabric_framework/producer/runtime.py#L279) 只调用 persist。
两者都不能证明业务数据已持久化。[JDBC L81–84](../src/enterprise_fabric_framework/producer/readers/jdbc_reader.py#L81)
不提供源版本，重读相同上下界仍可能看到不同内容。

| 子任务 | 输入 | 输出和持久化 | 失败处理 |
|---|---|---|---|
| B1 启动、计划、读取 | 冻结 execution、checkpoint | SQL plan/batch_ref，写 staging Delta 并固定版本后登记候选位置及引用 | 落表未确认不放行，核查孤立 staging |
| B2 Schema 和 DQ | 同一 staging relation/version | SQL 检查证据及发布计数。批准后的数据改变时写新 Delta 版本 | 阻断则不发布。仅校验时复用原版本 |
| B3 发布 | 批准后的固定版本、计数、batch_ref | Bronze Delta，SQL manifest 和可用的 Bronze 版本 | 结果不确定走第 06 项核查流程 |
| B4 对账、提交、表终态 | 同批 manifest、执行键和 batch_ref | SQL reconciliation、checkpoint、表结果 | 对账失败保留 manifest；提交重放使用原身份 |

- [ ] 08.1 跨会话传递业务数据时要求开启 staging。下游按 Run/config/batch 读取已登记的路径和版本，
  多个会话需将根路径解析到同一存储位置，优先由 pipeline 传入跨会话可访问的完整路径。
  下游按 versionAsOf 读取，验证权限、版本保留和清理时间。staging 与 Bronze 版本分别记录。
- [ ] 08.2 需要分开计划和读取时再加 `load_pinned_read_plan`。需要独立对账时再加
  `load_bronze_manifest`。核对[对账持久化额外写入的 batch_ref](../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/base.py#L373)
  与[严格 JSON 契约](../src/enterprise_fabric_framework/contracts/common.py#L19)，补往返测试。
- [ ] 08.3 两个独立 Spark 会话间修改源表并写入较新 staging 版本，验证下游仍处理原批准版本。
  发布后用 manifest 完成对账与提交，无需再次物化业务行。

**验收**　跨 task 只传有界元数据。相同计划、候选位置与 staging 版本能关联到同一批次，
发布前后故障均能定位到明确的证据和恢复动作。
