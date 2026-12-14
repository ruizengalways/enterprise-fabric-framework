# Source-to-Bronze producer

The [PostgreSQL entry point](../../examples/source_to_bronze/postgresql_single_activity/ingest_postgresql_to_bronze.py) shows the full JDBC to
Bronze flow. It loads enabled configurations, starts Spark, allocates the Run, and preflights every
selected table. It then starts and processes each table in an explicit loop and records the group
result. The entry point chooses its SQL backend using `CONTROL_PLANE_MODE`. Selection and allocation follow the
[Bronze control-plane contract](SOURCE_TO_BRONZE_CONTROL_PLANE.md).

## Paired examples and shared backend

Provide two versions of each Source-to-Bronze ingestion example under
`examples/source_to_bronze/`. Use the [PostgreSQL pair](../../examples/source_to_bronze/README.md)
as the reference for new sources.

| Directory | Entry point | Data handoff |
|---|---|---|
| `<source>_single_activity/` | Show the entire workflow in one session, including checks, SQL writes and failure gates. | Share the Spark frame within the session. Staging is optional. |
| `<source>_multi_activity/` | Show each independently runnable stage and the order in which the scheduler invokes it. | Pass execution keys and the batch reference. Restore SQL evidence and the pinned staging Delta version. |

Both versions must use the same backend in `src/enterprise_fabric_framework/`. Share the
reader, writer, validators, evaluators, control-plane manager, SQL profile, evidence contracts
and checkpoint rules. Keep orchestration and session setup visible in each template. Implement
business rules once in the backend and keep the two entry points independent of each other.

Verify both public entry points against equivalent source data, initial checkpoints and
feature settings, using isolated targets and control state. Compare published rows, check
outcomes, failure gates and checkpoint progress. Run IDs, task timings and storage paths
may differ. See the [local verification steps](../operations/FABRIC_UAT.md#batch-reader-cutover-acceptance).

## Run the PostgreSQL entry point

Use the [parent launcher](../../examples/run_postgresql_pipeline.py) for scheduled and manual
invocations. It owns CLI parsing and delegates routing to `run_parent`. The Bronze module
contains the workflow. From the Spark development container, run the registered group or one table.
These configuration IDs are installed by `make dev-local-postgres`.

```bash
python -m examples.run_postgresql_pipeline --run-mode bronze_only --execution-group-id local_postgresql
python -m examples.run_postgresql_pipeline --run-mode bronze_only --bronze-config-ids '["local_postgresql_watermark"]'
```

A group supplied through `EXECUTION_GROUP_ID` or the CLI also restricts explicit IDs to that group.
A notebook can invoke the same workflow using the public entry point.

```python
from examples.run_postgresql_pipeline import PipelineRequest, run_pipeline

result = run_pipeline(PipelineRequest(
    run_mode="bronze_only",
    bronze_config_ids=("local_postgresql_watermark",),
), enable_schema=True, enable_dq=False, enable_reconciliation=True,
   enable_staging=True, staging_root="/home/developer/spark-data/_staging/source_to_bronze")
print(result.to_json())
```

The notebook example uses the Docker volume. Replace the root for your environment.
The CLI defaults to `bronze_only`. It prints JSON and exits unsuccessfully for a partial failure
or deferred Bronze outcome. The notebook caller uses the returned Bronze group status to route
success or failure. The optional CLI switches `--no-schema`, `--no-data-quality` and
`--no-reconciliation` disable their respective modules.

### Compact parent output

Use `--summary` on the parent CLI or `result.summary_json()` in a notebook when the next
activity only needs routing information. The default CLI output and `result.to_json()`
retain the full version 1 result. Both modes use the same exit codes and leave any Silver
preparation unchanged. The CLI and notebook input model `PipelineRequest` and the summary
omit the top-level `schema_version`. Only the full output supports `PipelineResult.from_json()`.

The summary contains `bronze.pipeline_run_id`, the group status and `bronze.tables` in
execution order. Each entry includes the configuration ID, status and, on error, the stage,
code and retry flag. Use the run and configuration IDs to retrieve the full results from the
[control manager](SOURCE_TO_BRONZE_CONTROL_PLANE.md#group-finalization) after finalization.

```python
import json

group = json.loads(result.summary_json())["bronze"]
if group is not None:
    rows = manager.load_table_results(group["pipeline_run_id"])
    by_id = {row.source_to_bronze_config_id: row for row in rows}
    for table in group["tables"]:
        full_result = by_id[table["source_to_bronze_config_id"]]
```

Keep the full document for `PipelineResult.from_json()` and replay. The summary omits stage
evidence and is only an operator view. SQL continues to verify the full group payload.

## Launcher settings

| Setting | Purpose |
|---|---|
| `CONTROL_PLANE_MODE` | [SQL backend](SOURCE_TO_BRONZE_CONTROL_PLANE.md#sql-backends), default `DEV_LOCAL_SQL` |
| `CONTROL_PLANE_CONNECTION_STRING` | Native SQL Server driver connection string |
| `EXECUTION_GROUP_ID` | Optional existing group |
| `SOURCE_TO_BRONZE_CONFIG_IDS` | Optional JSON array of configuration IDs |
| `LOCAL_POSTGRES_JDBC_URL`, `LOCAL_POSTGRES_JDBC_USERNAME`, `LOCAL_POSTGRES_JDBC_PASSWORD` | PostgreSQL JDBC connection settings |
| `SQL_STATEMENTS_DIRECTORY` | Required directory containing the [complete Bronze SQL profile](SOURCE_TO_BRONZE_CONTROL_PLANE.md#python-sql-operations) |
| `ENABLE_SCHEMA` | Load the policy, check it in preflight and validate the source DataFrame |
| `ENABLE_DATA_QUALITY` | Resolve and evaluate configured data-quality rules |
| `ENABLE_RECONCILIATION` | Resolve and evaluate configured reconciliation rules |
| `ENABLE_STAGING` | Materialize a Delta batch before checks, default false |
| `STAGING_ROOT` | Required when staging is enabled |
| `VERBOSE` | Enable informational logging, default true |
| `EFB_ENV_FILE` | Optional dotenv file path, default `.env` in the working directory when present |

Spark's launch environment sets the master and supplies the JARs. The
[development image](../../dev/Dockerfile) passes `--master local[2]` and the bundled
JDBC and Delta JARs through `PYSPARK_SUBMIT_ARGS`. In Fabric, use the runtime and attached Environment
to supply dependencies. For other local deployments, configure `spark.master` and add any required
JARs with `--jars` or Maven dependencies with `--packages` at Spark startup.

The schema, data quality and reconciliation switches default to true. Explicit notebook or CLI
values override environment settings, including explicit false. Pass booleans or the strings
`true` and `false` (case insensitive) for the four notebook switches. The frozen execution
spec stores the three checks and the effective staging root. A null root disables staging.
Turning off all checks still publishes Bronze and commits incremental progress.
Disabled modules skip metadata reads, evaluator resolution and execution. Older configurations
with no feature settings enable all three. When migrating a launcher that disabled either
schema check, set `ENABLE_SCHEMA=false` to disable the module.
Schema and DQ produce no result when disabled. Publication still needs a count for the manifest.
Disabled reconciliation records a non-blocking `SKIPPED` result with zero rules.

### Optional Delta staging

```bash
python -m examples.run_postgresql_pipeline --execution-group-id local_postgresql \
  --staging --staging-root /home/developer/spark-data/_staging/source_to_bronze
```

Use `--no-staging` to ignore the root and cache the source frame directly. Choose a root that
Spark can read and write. The Docker example uses the mounted volume. Fabric can use
`Files/_staging/source_to_bronze` with a default Lakehouse. For shared Azure storage use
`abfss://container@account.dfs.core.windows.net/_staging/source_to_bronze` with deployment
credentials. Verify access on the target platform. Absolute paths, `file:///` and `dbfs:/`
paths are also accepted. Use letters, digits, underscores, dots and hyphens in path segments.
Signed URLs, inline credentials, traversal and missing roots fail before source access.

[stage_batch](../../src/enterprise_fabric_framework/producer/staging.py) writes one new Delta table
at `<root>/<config_id>/<pipeline_run_id>/`. Unsafe ID segments become a tilde and a SHA-256 digest.
It logs the path before writing, verifies the initial commit against the batch reference and
opens the recorded version with `versionAsOf`. Downstream checks and publication use that frame.
The capture write saves the path and version with the candidate. This version is independent
of the Bronze publication version and source cursor.

An existing path, write failure or unverified commit stops capture and publication. Check
the logged path, Delta history and SQL evidence before retrying. A staging table can remain
after failure. Deployment owns retention and cleanup. Preserve versions needed for recovery.
Staging freezes the captured batch for downstream work. JDBC planning still requires the
[table reader guarantees](#table-reader-guarantees).

### Reopen a captured staging batch

For a read-only inspection in another Spark session, use the execution keys and the original
`batch_ref` from capture or the manifest. The session needs access to the same storage.

```python
from enterprise_fabric_framework.producer.staging import read_staged_batch

execution = manager.load_prepared_execution(pipeline_run_id, source_to_bronze_config_id)
path, version = manager.load_staging_evidence(execution, batch_ref=batch_ref)
frame = read_staged_batch(
    spark, execution, batch_ref=batch_ref, staging_path=path, staging_delta_version=version,
)
```

The manager checks the [registered staging evidence](SOURCE_TO_BRONZE_CONTROL_PLANE.md#staging-evidence).
Spark verifies `userMetadata` on the registered commit and opens that version with `versionAsOf`,
even when a newer commit exists. If evidence, history or files are missing or inconsistent,
stop and investigate. These calls never replace staging, read the source again, append to Bronze
or advance a checkpoint.

### Fabric dotenv settings

[`.env.example`](../../.env.example) lists the settings for a Fabric entry point. A deployment
can use it when moving the local stages into a Fabric Activity. Install the `local-env` extra or
`python-dotenv` to load a dotenv file. Existing environment variables take precedence.

## Public runtime

Read `ingest_postgresql()` in the [PostgreSQL example](../../examples/source_to_bronze/postgresql_single_activity/ingest_postgresql_to_bronze.py)
for the group loop, then read `_ingest_table()` for the calls in execution order.
Group preflight validates every table before any table starts. When it fails, the launcher records
the failing configurations as `FAILED` and their peers as `DEFERRED`.

The example and [run_bronze_group](../../src/enterprise_fabric_framework/orchestration/bronze.py)
call the same [Spark stage functions](../../src/enterprise_fabric_framework/producer/runtime.py).
Preflight binds the reader, writer, enabled validators and evaluators to each prepared execution.
Both paths record schema and quality evidence before checking blocking outcomes. A failed
evidence write stops publication. After `publish_bronze`, they save the manifest before
`reconcile` and persist its result before any incremental checkpoint commit.

For a single preflighted table, call `run_bronze_table(manager, execution, components[config_id])`.
The caller records the returned table result and collects it for group finalization. A duplicate
start raises without replacing the original result. Callers migrating from `ProducerRuntime.run`
can also invoke the individual stage functions directly with their bound components.

### Bronze writer interface

`publish_bronze` calls the bound writer once with the Spark DataFrame approved for publication.

```python
writer.write(df, target_table=target, user_metadata=marker)
```

Custom writers implement `write(self, df, *, target_table: str, user_metadata: str | None = None) -> None`.
Validate the target during preflight with `validate_target(target_table)`. Append to the supplied
table and pass any marker unchanged to Delta as `userMetadata`. Return only after the append
completes. Propagate write failures to the caller.

When upgrading, replace calls that construct `BronzeWriteRequest` or use `write_bronze()` with
the direct call above. Both names have been removed from the package.

### Bronze commit evidence

After the append, `SparkDeltaCommitEvidenceResolver` matches the writer's `userMetadata`
against exactly one Delta history entry. Use the original marker string for the lookup.
New markers omit `schema_version`. Older markers remain valid as written. Custom implementations of
`DeltaCommitEvidenceResolver.resolve(dataframe, target_table, user_metadata)` now return the
version directly as a Python `int`. Remove imports of `DeltaCommitEvidence` and raise an
exception if the commit cannot be identified.

The [manifest](SOURCE_TO_BRONZE_CONTROL_PLANE.md#control-bronze-manifest) records
`commit_evidence_status` in its JSON. A nonnegative version that fits SQL `bigint`, including
zero, records `AVAILABLE` with the version and commit reference. Without a metadata marker,
the runtime skips lookup and records `NOT_REQUESTED`. With a marker, a missing resolver,
failed lookup or invalid version records `UNAVAILABLE`. In the latter two states the version
and commit reference remain null. An evidence lookup failure never repeats the append.

### Following a run in the logs

The PostgreSQL launcher enables INFO logging by default. Use `VERBOSE=false` for warnings
and errors only. For the standalone group runner, configure the application's Python log handlers
to accept INFO from `enterprise_fabric_framework`. Keep the same handlers when running in a notebook.

Filter on `run` and `config`, then on `batch` after the plan is pinned. A dash means the ID is
unavailable or the event applies to the group. Each stage records UTC time and elapsed milliseconds.
A skipped operation includes its reason. The initial SQL check, configuration load and Spark binding
precede run allocation. A source read can return a lazy Spark frame. Its elapsed time excludes work
performed later by staging, validation or publication.

For example, a blocking quality rule produces these events in order, with identity fields omitted.

```text
stage=EVALUATE_QUALITY status=BLOCKED outcome=FAILED evaluated_rows=12
stage=RECORD_QUALITY_RESULT status=SUCCEEDED
stage=EVALUATE_QUALITY status=FAILED code=QUALITY_CRITICAL_FAILURE
stage=RECORD_TABLE_RESULT status=SUCCEEDED outcome=FAILED
```

`status` describes the logged operation. `outcome` describes its check, table or group result.
If the evidence write itself fails, the error identifies the SQL write stage. Check the
[control records](SOURCE_TO_BRONZE_CONTROL_PLANE.md#cursor-and-delivery-invariants) and Delta history
before retrying an uncertain write. Counts and versions come from existing results. The logger
runs no Spark actions. Give adapters stable uppercase error codes and keep credentials, tokens and
business values out of IDs, codes and staging paths.

## Passing one table execution to pipeline activities

The table below maps the visible example to an optional deployment split. Start with one
per-table notebook or task that performs the whole table workflow. Split stages into separate
tasks where the deployment needs independent scheduling, permissions, or inspection.

| Boundary | Calls in the example | Handoff in a split deployment |
|---|---|---|
| Prepare and preflight once | `load_configurations`, `prepare_execution`, `preflight_bronze_group` | Pass one item per prepared table into the loop after the entire group passes. If preflight fails, record the group and table outcomes and skip the loop. |
| Start and capture | [`start_table`](SOURCE_TO_BRONZE_CONTROL_PLANE.md#starting-a-table), `fetch_source_checkpoint` when required, `plan_read`, `pin_read_plan`, `read_batch`, `stage_batch`, `record_captured_batch` | Materialize the captured Spark frame in run-scoped staging Delta. Record the candidate position after staging succeeds. Pass the `batch_ref`, staging relation, and Delta version. |
| Schema and quality | `validate_schema`, `record_schema_result`, `evaluate_quality`, `record_quality_result`, `prepare_publication` | Read the fixed staging version. Stop on blocking checks. Pass the publication counts and the relation/version of the approved frame. Stage a new frame if quality changes it. |
| Publish | `publish_bronze`, `record_bronze_manifest_result` | Append to Bronze and save the manifest under the same `batch_ref`. |
| Reconcile | `reconcile`, `record_reconciliation_result` | Load the saved manifest. Persist the outcome against the same batch and block commit if it fails. |
| Commit and finalize | `commit_checkpoint` when required, `record_bronze_run_result`, `record_execution_group_result` | Use the original run and batch identity to commit progress. Record terminal table results on success or failure. Finalize the group after table outcomes are collected. |

Each item carries `pipeline_run_id` and `source_to_bronze_config_id`. The activity can call
[load_prepared_execution](SOURCE_TO_BRONZE_CONTROL_PLANE.md#restore-a-prepared-table-execution)
with those keys or receive a bounded serialized `PreparedBronzeExecution`.
After the parent preflights the whole group, each child task builds a reader resolver with its
own Spark session and deployment connections. Keep the bound components local to that task.

```python
from enterprise_fabric_framework.orchestration.bronze import bind_bronze_table, run_bronze_table
from enterprise_fabric_framework.producer.writers import SparkDeltaCommitEvidenceResolver

execution = manager.load_prepared_execution(pipeline_run_id, source_to_bronze_config_id)
components = bind_bronze_table(
    execution, resolve_reader=resolver.resolve,
    commit_evidence_resolver=SparkDeltaCommitEvidenceResolver(),
)
result = run_bronze_table(manager, execution, components)
manager.record_bronze_run_result(result)
```

`bind_bronze_table` runs the same component checks as group preflight. It resolves the reader,
writer and enabled checks without starting the table or reading source data. If local binding
fails, it raises `ProducerRuntimeError` at `VALIDATE_CAPABILITIES`. Route the failure before
starting the table. A successful local binding cannot establish whether peers passed preflight.
The parent must dispatch tasks only after the group passes.

Use a durable staging relation and its version to hand off Spark data across sessions.
The example optionally stages the input in one session. The deployment adapter supplies evidence lookups, any additional output staging, failure routing,
and platform task definitions for a split workflow.

After the loop, the final task needs only the control manager and the original Run ID.

```python
from enterprise_fabric_framework.orchestration.bronze import finalize_bronze_group

outcome = finalize_bronze_group(manager, pipeline_run_id)
```

This task [checks the persisted table results](SOURCE_TO_BRONZE_CONTROL_PLANE.md#group-finalization)
and records the group outcome. If a child was cancelled or left a table unfinished, inspect
the reported execution key and resolve the missing evidence before retrying finalization.
The finalizer performs no source reads, Spark actions or Bronze appends.

### Independent PostgreSQL activities

The [split template](../../examples/source_to_bronze/postgresql_multi_activity/README.md)
runs the table stages in separate processes. Its prepare step requires a shared staging root
before allocation. It returns a run ID, status and `execution_keys` containing the two IDs
and routing flags `schema_enabled`, `data_quality` and `reconciliation`. Failed preflight
persists all table and group results and returns no work items.

| Activity | Input and execution boundary |
|---|---|
| A Prepare | Select the configurations, freeze the switches, check the whole group and return the routing keys. |
| B1 Read | Pass both IDs. Pin and capture together, register staging and return the batch reference. |
| B2 Schema | Pass both IDs and the batch reference to B2–B6. Check the registered version if enabled. |
| B3 Quality | Require any enabled schema check to have passed. Save the result before blocking. |
| B4 Publish | Require every enabled check. Reopen the initial staged version. Reuse a complete manifest on replay. |
| B5 Reconcile | When enabled, compare counts from the stored manifest without Spark. |
| B6 Finalize table | Restore SQL evidence, record disabled reconciliation as skipped, commit eligible incremental progress and record the terminal result. |
| C Finalize group | Pass only the run ID. Collect all expected outcomes, including failures. |

The frozen SQL configuration controls execution even if the deployment environment changes.
Only the supported report and fail rules can reuse the captured data. Publication rejects
filtered output. A future filtering rule would require its own approved Delta reference.
Route ordinary stage failures to B6 with a bounded `BronzeRunError`. A failure before
capture has no batch reference. If B4 finishes the append but the manifest write raises,
pass the `RECORD_MANIFEST` error and its `unconfirmed_manifest` to B6. B6 checks the execution,
target, batch, completion state and any stored copy before preserving the manifest in a
failed terminal result. This handoff cannot authorize publication or checkpoint advancement.
Interrupted children without an outcome leave a missing terminal result for C to report.
For an interrupted checkpoint response, follow the
[confirmation procedure](SOURCE_TO_BRONZE_CONTROL_PLANE.md#confirming-a-checkpoint-after-an-interrupted-response).
Keep publication serialized for each execution. A manifest
check cannot exclude two concurrent appends or prove that an interrupted append never ran.

### Fabric

Use a pipeline-level prepare/preflight activity before a `ForEach`. Pass each execution key to
the Notebook activity with Base parameters `@item().pipeline_run_id` and
`@item().source_to_bronze_config_id`. Match those names in the notebook's parameter cell.
For a split workflow, put the per-table activities inside the iteration and wire their success
and failure dependencies. Finalize table results on both paths and collect them outside the loop.
[Fabric ForEach](https://learn.microsoft.com/en-us/fabric/data-factory/foreach-activity) ·
[Fabric Notebook activity](https://learn.microsoft.com/en-us/fabric/data-factory/notebook-activity)

### Databricks

In a Lakeflow Job, let the prepare/preflight task publish the prepared items as a task value.
Point the `For each` task's inputs at that value. Bind `{{input.pipeline_run_id}}` and
`{{input.source_to_bronze_config_id}}` in the nested task. For a multi-task table workflow,
use a nested `Run Job` task to pass the same keys as job parameters to a per-table job.
Configure group finalization to collect the terminal table results, including failed iterations.
[Databricks For each](https://docs.databricks.com/aws/en/jobs/tasks/for-each) ·
[Databricks Run Job](https://docs.databricks.com/aws/en/jobs/tasks/run-job)

### Concurrency and reruns

Route scheduled and manual writes for the same configuration through one parent with a maximum
of one active run. The parent waits for its table activities or tasks to finish. Use the
[control-plane retry contract](SOURCE_TO_BRONZE_CONTROL_PLANE.md#cursor-and-delivery-invariants)
when configuring retry behavior. Before retrying a publish step with an uncertain outcome,
check the manifest and available Delta history for the batch.

## Managed batch readers

Managed configurations accept only the two modes below. Reapply the local development seeds
to update existing fixture modes and options. Update custom metadata explicitly. A configuration
ID ending in `_watermark` is a stable identifier, independent of its managed mode.

```text
Source-to-Bronze (batch only)
├── Read mode              FULL | INCREMENTAL
├── Cursor policy          reader_options.cursor_policy
│   └── TIMESTAMP | NUMERIC | COMPOSITE | TOKEN | LSN | VERSION
├── Read plan              reader-defined JSON for one finite batch
└── Committed position     managed by the control plane
    ├── cursor_schema_ref
    └── cursor_payload
```

| Managed mode | Configuration | Start and completion |
|---|---|---|
| `FULL` | Omit `cursor_policy`. Reader-specific snapshot options are allowed. | Pin a finite snapshot plan. Skip checkpoint lookup, return no candidate and skip commit. |
| `INCREMENTAL` | Require one supported `cursor_policy` in `reader_options_json`. | Start from the committed position or an explicit first-run rule. Return a candidate even for an empty batch. |

A reader supports only the combinations it can implement. Reject unsupported combinations and
missing required options in group preflight before source I/O. Keep policy names in reader
configuration. The orchestration layer uses the validated checkpoint requirement and never
switches on provider, column type or token format. A new policy needs no global policy class,
resolver or per-policy SQL columns.

### Batch reader templates

Pick the row matching the source guarantee.
For an existing binding, configure a new table by changing the source, target, policy options
and table-specific checks. For a new protocol, implement only its physical read and position
semantics behind the [reader interface](#reader-interface). Keep credentials in the binding.

| Template | First run and pinned plan | Candidate after a complete read | Reuse and limits |
|---|---|---|---|
| `FULL` | Select the whole relation or a finite snapshot. Pin the source version when available. | None | Reuse the configured JDBC or Delta Sharing snapshot read. |
| `TIMESTAMP` | Start at `initial_value` in UTC. Use the interval below, with optional lookback. | Exclusive upper time, including an empty interval | JDBC or Delta Sharing timestamp selection. Late commits require a source-specific overlap or recovery strategy. |
| `NUMERIC` | Use an exclusive initial or committed ID. Pin a visible maximum ID and read `(after, max_id]`. | Last fully covered ID. Keep the previous or initial ID when empty. | Append-only records with unique, ordered IDs and visibility guarantees. Updates to older IDs are missed. |
| `COMPOSITE` | Use an exclusive initial or committed tuple. Pin an upper tuple and read in lexicographic order with a unique tie-breaker. | Greatest tuple actually covered, or the previous or initial tuple when empty | Use a consistent source view for selection and progress. For limited batches advance only through the last selected key. |
| `TOKEN` | Start with the provider's initial request or a committed sync token. Pin the request scope and finite completion rule. | Provider-issued durable resume position, possibly known only on the final page | Delta tokens and change-feed continuation tokens use this template when the provider supports cross-run resume. |
| `LSN` | Start at the retained minimum or the successor of the committed LSN. Pin capture identity and inclusive maximum. | Fully covered maximum LSN, unchanged when caught up | Use the SQL Server CDC reader. Fail on retention gaps, changed capture identity or regression. |
| `VERSION` | Start at the configured first version or committed version plus one. Pin the latest readable version. | Last fully covered version, unchanged when caught up | Requires a source that exposes changes by version. Pinning a snapshot version alone does not provide a change feed. |

Start with this PostgreSQL metadata fragment. The manager projects `reader_options_json`
as `reader_options` in the frozen spec. Supply the normal configuration ID, enabled policies and
connection binding through the existing deployment setup.

```json
{
  "source_reader": "local_postgres_jdbc",
  "source_ref": "public.customer_soft_delete",
  "read_mode": "INCREMENTAL",
  "reader_options": {
    "cursor_policy": "TIMESTAMP",
    "cursor_column": "updated_at",
    "initial_value": "2000-01-01T00:00:00Z",
    "lookback_seconds": 0
  },
  "bronze_target": "bronze_local_postgresql_watermark",
  "bronze_writer": "delta_event_log@1"
}
```

For other datasets, select a matching reader and use the corresponding options below.
The numeric examples assume positive IDs. Choose an initial bound that precedes the first
wanted key. The token and version examples require deployment-supplied callbacks.

| Mode or policy | Example `reader_options_json` |
|---|---|
| `FULL` | `{}` |
| `NUMERIC` | `{"cursor_policy":"NUMERIC","cursor_column":"order_id","initial_value":0}` |
| `COMPOSITE` | `{"cursor_policy":"COMPOSITE","cursor_columns":["updated_at","order_id"],"initial_value":["2000-01-01T00:00:00Z",0]}` |
| `TOKEN` | `{"cursor_policy":"TOKEN","page_size":1000,"max_pages":100}` |
| `LSN` | `{"cursor_policy":"LSN"}` with the capture instance in `source_ref` |
| `VERSION` | `{"cursor_policy":"VERSION","first_version":0}` |

### Reader interface

Each table binding projects the frozen spec into one independent `SourceReadConfig`.
The reader receives that same object for validation, planning and capture. Treat its
`reader_options` as read-only, including nested values. The runners check for changes after
validation, planning and capture, before persisting the plan or captured batch.
The execution spec enforces the 512-character limit for both `source_ref` and `bronze_target`
before allocation. The frozen version 1 JSON keeps `source_ref`, `read_mode` and `reader_options`
at the top level of the execution spec.

`validate_config(config, schema_policy=...) -> bool` validates the mode and settings without
source I/O. Return `False` for a valid `FULL` read and `True` for a valid `INCREMENTAL` read.
Raise an exception for unsupported or invalid settings. Preflight rejects non-boolean values
and any flag that disagrees with the frozen mode before the group starts.

When upgrading a custom reader, remove the `ReadCapabilities` import and return the checkpoint
flag directly. Callers use `requires_checkpoint = reader.validate_config(config, schema_policy=policy)`.

A registered reader implements
`plan_read(config, position=..., started_at=...)` and `read_batch(config, plan=...)`.
The deployment binds the configured name to the reader through the group runner's
`resolve_reader` argument.

The read plan is reader-owned metadata pinned before the batch is read. The batch contains a
Spark DataFrame, an optional source-native row count and an optional next position. Incremental
readers must return a candidate position even when there are no rows. A candidate may equal the
last committed position. Snapshot readers return no position. Each plan and position payload
is limited to 16 KiB of canonical UTF-8 JSON. Only bounded metadata crosses into the control
plane. Readers keep credentials in their deployment bindings.

JDBC and Delta Sharing call `read_full` or `read_watermark` directly for snapshots and timestamp
intervals. A physical override may return a Spark frame or a `SourceReadResult` carrying a native
count. A new managed reader can supply `CapturedBatch.source_row_count` directly. With quality
disabled a known count, including zero, avoids the publication count action. Once capture is
registered, the terminal result retains the latest available selected count even if a later
stage fails. A null count means unknown.

1. `validate_config` checks policy options and the declared schema when enabled. Validate cursor
   keys even when optional business schema checks are off, using the actual source schema at read time.
2. `plan_read` validates the cursor format, source identity where required, and position bounds.
   Pin the known selection before reading business rows. A token plan can fix the starting point
   and stopping rule without knowing the final token. A pinned request alone cannot freeze mutable data.
3. `read_batch` executes that plan once for a finite batch. Return a Spark DataFrame and a
   `CursorPosition(schema_ref=..., payload=...)` for incremental reads. Keep paging state local.
   A page limit is a safety stop. If the run cannot finish and the provider supplies no durable
   resume point covering the completed pages, fail without advancing. On an empty first batch
   require a valid initial or provider-issued position. Fail explicitly on token expiry.
4. The caller records the candidate and follows the [commit rules](SOURCE_TO_BRONZE_CONTROL_PLANE.md#cursor-and-delivery-invariants).
   A reader never commits progress itself. Keep sensitive tokens out of plans, SQL and logs by
   storing a protected reference that the deployment can resolve.

For `TIMESTAMP`, use the same interval on the first and subsequent runs.

```text
previous = committed_time if present else initial_value
lower = max(initial_value, previous - lookback_seconds)
upper = fixed table invocation start time in UTC
lower <= source_timestamp < upper
```

### Table reader guarantees

JDBC and Delta Sharing require a Spark timestamp column for `TIMESTAMP`. The default lookback
is zero. Delta Sharing pins the provider version for snapshots and timestamp reads.
SQL Server CDC includes both update images and physical deletes.

For JDBC `NUMERIC` and `COMPOSITE`, use non-null, unique, monotonically visible keys.
IDs must be signed integral values up to 64 bits. Composite keys require a Spark timestamp
and a UTC Spark session. Optional `batch_size` pins the upper key among the first N eligible
rows. Spark compares the complete key, so equal timestamps can span batches.

JDBC planning and capture issue separate queries. The pinned upper key limits the read.
The reader materializes the selected range with Spark `localCheckpoint(eager=True)` before
returning the batch. Spark computes the row count and greatest key from that same frame.
If the upper row disappears before capture, the candidate follows the greatest remaining
key. An empty range retains its lower bound. Subsequent validation, optional Delta staging
and publication use the captured rows even if the JDBC source changes again.

Allow executor storage for the local checkpoint. It lasts within the Spark application and
can be lost with an executor. Use verified Delta staging for cross-session recovery.
The local checkpoint cannot preserve rows deleted before capture or recover late commits
behind an advanced key. Use a stable source view through capture, or a source-specific
snapshot or change feed when these changes must be retained.

### Binding feed adapters

Supply the callbacks in deployment code and pass `resolver.resolve` to `run_bronze_group`.
Missing callbacks fail group preflight. The [feed tests](../../tests/producer/readers/test_feed_reader.py)
exercise these contracts with simulated sources.

```python
from enterprise_fabric_framework.producer.readers import SourceReaderResolver, TokenReader, VersionReader

resolver = SourceReaderResolver({
    "orders_api": lambda: TokenReader(fetch_page=api.fetch_page),
    "orders_history": lambda: VersionReader(bounds=history.bounds, read_changes=history.read_changes),
})
```

- `fetch_page(source, start_ref, page_token, page_size)` returns a Spark frame, the next page
  token and a durable sync reference. Start with a null page token. Return a null page token
  and nonempty protected reference on the final page. Raise `SourceReaderError("TOKEN_EXPIRED")`
  on expiry. Reaching `max_pages` while another page remains fails the batch.
- `bounds(source)` returns the earliest retained and latest readable versions.
  `read_changes(source, first, last)` reads both endpoints inclusively and returns a typed
  empty Spark frame when caught up (`first == last + 1`). Fail on internal gaps or source reset.

### Standalone source tools

The standalone `SnapshotSourceReader` adapter has been removed. For a source that already
provides `read(table_name)`, call it directly. For managed snapshots, use the
[batch reader interface](#managed-batch-readers).

The managed mode change applies to pipeline metadata. Standalone methods such as `read("CDC", ...)`
are development tools and do not define additional managed modes.

Readers expose `read(mode, **args)`. The `supported_capture_modes` mapping associates lowercase
mode names with methods, for example `{"full": "read_full", "watermark": "read_watermark"}`.
The call matches the mode case-insensitively and invokes the method on the configured reader,
including any subclass override. Each method declares and validates its own keyword arguments.

```python
args = {"table_name": "share.schema.bike_trips", "version": 17}
result = reader.read("FULL", **args)
```

The standalone `validate_read(mode, **args)` binds those arguments to the concrete method
and its validation hook. See the managed batch interface above for group execution.

Source readers can implement `health()` independently of reading. JDBC runs `SELECT 1` through
Spark. Delta Sharing uses the provider's metadata
API with the configured bearer-token profile. `ApiClient` supplies reusable HTTP requests and
authentication. A source-specific API integration implements `SourceReader` in deployment code
and can use the client for its provider's health endpoint and requests. See the
[manual source connection checks](../../dev/source_connections/README.md) for how to run reader health checks.

The USGS reader also expands its GeoJSON features into event rows in Spark. The other public API
readers currently provide a connection check through their respective protocols.

`PostgresCdcReader` provides standalone development reads from a dedicated PostgreSQL
`test_decoding` slot. Its standalone `read("CDC", table_name=..., until_lsn=..., after_lsn=...)`
returns row changes for a `schema.table` through a fixed flushed WAL position, optionally excluding
transactions through a previous position. The pair `commit_position`, `change_sequence` orders and
identifies events within the source. The decoded row images remain in their native text form. Reads
peek at the slot without acknowledging changes. The
[local PostgreSQL fixture](../../README.md#local-postgresql-cdc) creates the slot.
Its Make commands display current table rows directly through SQL.

| Owner | Stable references |
|---|---|
| Bronze writer | `delta_event_log@1`, `delta_snapshot@1` |
| Quality | `not_null@1` |
| Reconciliation | `row_count_balance@1` |

`SparkSchemaValidator` supports `STRICT` and `ADDITIVE_NULLABLE`. Reader names are deployment keys,
and multiple configurations can share a reader.

Register custom readers by deployment name. Each reader defines the modes and options it accepts.

## Lifecycle

1. Start the prepared table execution and load the committed position when required.
2. Pin the reader's batch plan. Read the batch into Spark and record the candidate position.
3. Run enabled schema and DQ checks. Stop on blocking failures.
4. Append to Bronze with batch metadata and record the manifest and reconciliation for the batch.
5. Commit incremental progress after publication and non-blocking reconciliation.
6. Persist the terminal table result and aggregate the group.

A pre-publication failure can be followed by a fresh selected run. For a failure after a
possible append, inspect the Delta history for the run/config metadata and the SQL manifest
before retrying. A repeated physical append can add duplicates. The entry point supports
fresh runs; resuming an arbitrary stage of a terminal run requires a separate recovery contract.
