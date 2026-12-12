# Source-to-Bronze producer

The [PostgreSQL entry point](../../examples/ingest_postgresql_to_bronze.py) shows the full JDBC to
Bronze flow. It loads enabled configurations, starts Spark, allocates the Run, and preflights every
selected table. It then claims and processes each table in an explicit loop and records the group
result. The entry point chooses its SQL backend using `CONTROL_PLANE_MODE`. Selection and allocation follow the
[Bronze control-plane contract](SOURCE_TO_BRONZE_CONTROL_PLANE.md).

## Parent entry point and targeted runs

The production schedule and manual operators invoke the same parent pipeline. Set its concurrency
to one and wait for each child to finish. Give development runs separate checkpoint configurations.
Independent tables in a single run can still execute in parallel in a deployment adapter.

The PostgreSQL example exposes `run_pipeline(request, features=...)` for a Notebook and a CLI for
a Spark Job Definition. A Fabric parent with separate child activities can forward the same
request fields. The framework allocates its own Bronze run ID. Pass that ID to Silver after
Bronze finalization, including a finalized partial failure so independent consumers can be prepared.

| Operation | Parent arguments |
|---|---|
| Scheduled group, both layers | `--run-mode all --execution-group-id crm_daily` |
| Fresh Bronze run for one table | `--run-mode bronze_only --bronze-config-ids '["pg_orders"]'` |
| Prepare one Silver consumer against a completed run | `--run-mode silver_only --silver-config-ids '["orders_scd2"]' --upstream-bronze-run-id B104` |
| Refresh one producer and prepare one consumer | `--run-mode all --bronze-config-ids '["pg_orders"]' --silver-config-ids '["orders_scd2"]'` |

Use `RUN_MODE`, `EXECUTION_GROUP_ID`, `SOURCE_TO_BRONZE_CONFIG_IDS`, `BRONZE_TO_SILVER_CONFIG_IDS`
and `UPSTREAM_BRONZE_RUN_ID` for environment-based deployment. The file's default mode is
`bronze_only` for existing PostgreSQL jobs. A supplied group restricts explicit IDs to that group.
Without a group, a targeted `all` request requires IDs for both layers. With a group,
a layer without explicit IDs selects its enabled configurations in that group. Silver currently returns **preparation**
(`READY` or `SKIPPED` per consumer). A dependency requires a successful matching table in the
specified completed Bronze run. See the [Silver contract](BRONZE_TO_SILVER_CONTROL_PLANE.md).

SJD arguments `--no-schema`, `--no-data-quality` and `--no-reconciliation` disable modules for
that invocation. Their positive forms enable them. A notebook can load the template in a cell
and call it explicitly from the next cell.

```python
request = PipelineRequest(run_mode="bronze_only", bronze_config_ids=("pg_orders",))
result = run_pipeline(request, features=BronzeFeatures(
    schema_enabled=False, data_quality=True, reconciliation=False,
))
```

The standalone CLI prints the result as JSON and exits unsuccessfully for partial or deferred
Bronze outcomes. A notebook orchestration adapter should inspect the returned result when
selecting its success and failure branches.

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
| `VERBOSE` | Enable informational logging, default true |
| `EFB_ENV_FILE` | Optional dotenv file path, default `.env` in the working directory when present |

Spark's launch environment sets the master and supplies the JARs. The
[development image](../../scripts/dev/Spark.Dockerfile) passes `--master local[2]` and the bundled
JDBC and Delta JARs through `PYSPARK_SUBMIT_ARGS`. In Fabric, use the runtime and attached Environment
to supply dependencies. For other local deployments, configure `spark.master` and add any required
JARs with `--jars` or Maven dependencies with `--packages` at Spark startup.

The three switches default to true and are frozen into each selected table's execution spec.
Disabled modules skip metadata reads, evaluator resolution and execution. Older configurations
with no feature settings enable all three. When migrating a launcher that disabled either
schema check, set `ENABLE_SCHEMA=false` to disable the module.
Schema and DQ produce no result when disabled. Publication still needs a count for the manifest.
Disabled reconciliation records a non-blocking `SKIPPED` result with zero rules.

### Fabric dotenv settings

[`.env.example`](../../.env.example) lists the settings for a Fabric entry point. A deployment
can use it when moving the local stages into a Fabric Activity. Install the `local-env` extra or
`python-dotenv` to load a dotenv file. Existing environment variables take precedence.

## Public runtime

The [PostgreSQL launcher](../../examples/ingest_postgresql_to_bronze.py) shows the per-table
workflow in order, including each Spark stage and the adjacent SQL write. It shares preflight
and the Spark stage implementations with the managed group runner used by the Delta Sharing
launcher. Preflight checks all readers, writers, and enabled policies before any source read or
claim. A failing configuration is recorded as `FAILED`. Its peers are recorded as `DEFERRED`
with `GROUP_PREFLIGHT_FAILED`.

`ProducerRuntime` exposes `validate_schema`, `evaluate_quality`, `prepare_publication`,
`publish`, and `reconcile` as individual calls. `ProducerRuntime.run` composes those same stages
for callers that execute them together.

## Passing one table execution to pipeline activities

When adapting the entry point, prepare once before the loop. Use `PreparedExecutionGroup.executions`
to produce one item per table. The item carries the framework's `pipeline_run_id` and
`source_to_bronze_config_id`. The pair identifies the prepared table execution, including its source
table, Bronze target, schema and rules. An activity can receive the serialized `PreparedBronzeExecution`
when it fits the parameter limits, or a deployment adapter can look up the saved `execution_spec_json`
in `control.source_to_bronze_run` by that pair.

- **Fabric** passes the two keys to each Notebook activity through Base parameters. Use
  `@item().pipeline_run_id` and `@item().source_to_bronze_config_id` inside the ForEach.
  [ForEach activity](https://learn.microsoft.com/en-us/fabric/data-factory/foreach-activity)
  · [Notebook activity](https://learn.microsoft.com/en-us/fabric/data-factory/notebook-activity)
- **Databricks** uses `{{input.pipeline_run_id}}` and `{{input.source_to_bronze_config_id}}`
  in the nested task's parameters. A `Run Job` task can pass the two values to a per-table job
  that contains the dependent stages. [For each task](https://docs.databricks.com/aws/en/jobs/tasks/for-each)
  · [Task parameters](https://docs.databricks.com/aws/en/jobs/task-parameters)

In a split workflow, use the following activity boundaries after group preflight.

| Activity | Inputs and outputs |
|---|---|
| Start, plan and capture | Read the committed checkpoint when needed, pin the read plan, and materialize one Spark batch into a run-scoped staging Delta relation. Record the candidate position. Pass the two execution keys, `batch_ref`, and the staging table reference and version. |
| Validate schema and evaluate quality | Read the fixed staging version and persist each enabled check's evidence. If quality produces a different frame, stage that frame and pass its reference, version and counts to publication. |
| Publish | Append the checked Spark data and persist the manifest with its `batch_ref`. |
| Reconcile | Load the manifest by execution key and record reconciliation with the same `batch_ref`. |
| Commit and finalize | Commit incremental progress after publication and reconciliation succeed. Persist the table outcome, then aggregate the group after all table outcomes are recorded. |

The PostgreSQL example runs these stages in one Spark session and caches the batch there.
Separate Spark activities pass Delta references and bounded evidence across activity boundaries.

## Managed batch readers

`validate_config(config, schema_policy=...)` validates the reader's mode and settings without
source I/O. It returns whether the mode requires a checkpoint. A registered reader implements
`plan_read(config, position=..., started_at=...)` and `read_batch(config, plan=...)`.
The deployment binds the configured name to the reader through the group runner's
`resolve_reader` argument.

The read plan is reader-owned metadata pinned before the batch is read. The batch contains a
Spark DataFrame, an optional source-native row count and an optional next position. Incremental
readers must return a candidate position even when there are no rows. A candidate may equal the
last committed position. Snapshot readers return no position. Each plan and position payload
is limited to 16 KiB of canonical UTF-8 JSON. Only bounded metadata crosses into the control
plane. Readers keep credentials in their deployment bindings.

For JDBC and Delta Sharing `WATERMARK`, set `watermark_column`, `initial_watermark_utc`
and optionally `lookback_seconds` in `reader_options_json`. The default lookback is zero. For example:

```json
{"watermark_column":"updated_at","initial_watermark_utc":"2026-01-01T00:00:00Z","lookback_seconds":300}
```

The reader computes a half-open interval in UTC.

```text
lower = max(initial_watermark, committed_watermark - lookback)
upper = fixed table invocation start time
lower <= source_timestamp < upper
```

The first run uses the initial watermark. Delta Sharing pins the provider's table version for
snapshot and watermark reads. JDBC uses the deployment's source isolation guarantees.

The SQL Server CDC reader uses a committed LSN and checks the capture instance identity. It
starts at the retained minimum on the first run and after the committed LSN thereafter. The
pinned maximum is inclusive. A caught-up reader returns an empty batch. It reports retention
gaps, capture instance changes, and position regression as source failures. Change rows include
both update images and physical deletes.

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
[manual source connection checks](../../scripts/dev/source_connections/README.md) for how to run reader health checks.

The USGS reader also expands its GeoJSON features into event rows in Spark. The other public API
readers currently provide a connection check through their respective protocols.

`PostgresCdcReader` provides standalone development reads from a dedicated PostgreSQL
`test_decoding` slot. Its standalone `read("CDC", table_name=..., until_lsn=..., after_lsn=...)`
returns row changes for a `schema.table` through a fixed flushed WAL position, optionally excluding
transactions through a previous position. The pair `commit_position`, `change_sequence` orders and
identifies events within the source. The decoded row images remain in their native text form. Reads
peek at the slot without acknowledging changes. This method is used by the
[standalone PostgreSQL fixture](../../README.md#local-postgresql-cdc).

| Owner | Stable references |
|---|---|
| Bronze writer | `delta_event_log@1`, `delta_snapshot@1` |
| Quality | `not_null@1` |
| Reconciliation | `row_count_balance@1` |

`SparkSchemaValidator` supports `STRICT` and `ADDITIVE_NULLABLE`. Reader names are deployment keys,
and multiple configurations can share a reader.

The launcher selects the default capture policy by `read_mode`. For a source-specific full
read, register a reader subclass under its deployment name and configure `FULL`.
`DeltaSharingReader.read_full(table_name, version=...)` receives the pinned provider version.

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

Bronze remains independently consumable through the
[Bronze-to-Silver lifecycle](BRONZE_TO_SILVER_LIFE_CYCLE.md).
