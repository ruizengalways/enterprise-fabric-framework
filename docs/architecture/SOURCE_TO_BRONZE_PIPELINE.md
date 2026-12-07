# Source-to-Bronze producer

The [PostgreSQL entry point](../../examples/ingest_postgresql_to_bronze.py) shows the full JDBC to
Bronze flow. It loads enabled configurations, starts Spark, allocates the Run, and preflights every
selected table. It then claims and processes each table in an explicit loop and records the group
result. The entry point chooses its SQL backend using `CONTROL_PLANE_MODE`. Selection and allocation follow the
[Bronze control-plane contract](SOURCE_TO_BRONZE_CONTROL_PLANE.md).

## Launcher settings

| Setting | Purpose |
|---|---|
| `CONTROL_PLANE_MODE` | [SQL backend](SOURCE_TO_BRONZE_CONTROL_PLANE.md#sql-backends), default `DEV_LOCAL_SQL` |
| `CONTROL_PLANE_CONNECTION_STRING` | Native SQL Server driver connection string |
| `EXECUTION_GROUP_ID` | Optional existing group |
| `SOURCE_TO_BRONZE_CONFIG_IDS` | Optional JSON array of configuration IDs |
| `LOCAL_POSTGRES_JDBC_URL`, `LOCAL_POSTGRES_JDBC_USERNAME`, `LOCAL_POSTGRES_JDBC_PASSWORD` | PostgreSQL JDBC connection settings |
| `SQL_STATEMENTS_DIRECTORY` | Required directory containing the [complete Bronze SQL profile](SOURCE_TO_BRONZE_CONTROL_PLANE.md#python-sql-operations) |
| `VERBOSE`, `LEASE_RENEWAL_INTERVAL_SECONDS` | Startup and heartbeat settings, default true and 120 seconds |
| `SPARK_MASTER`, `SPARK_JARS_PACKAGES` | Local Spark master and optional deployment-provided Maven artifacts |
| `EFB_ENV_FILE` | Optional dotenv file path, default `.env` in the working directory when present |

### Fabric dotenv settings

[`.env.example`](../../.env.example) lists the settings for a Fabric entry point. A deployment
can use it when moving the local stages into a Fabric Activity. Install the `local-env` extra or
`python-dotenv` to load a dotenv file. Existing environment variables take precedence.

## Public runtime

The PostgreSQL entry point resolves each selected table's reader, writer and rule evaluators in its
preflight loop. It checks source and target identifiers, reader support for the requested mode, and
the watermark column against a `STRICT` schema. Source reads begin in the execution loop, using
the components checked in preflight.

If a table fails preflight, the entry point records it as `FAILED` and the other tables as `DEFERRED`
with `GROUP_PREFLIGHT_FAILED`. The entry point persists and returns the `PARTIAL_FAILURE` group
result before any claim. After successful preflight, a failed or deferred table has its own result
and the remaining tables can proceed.

`ProducerRuntime` remains available for callers that supply concrete reader, capture, writer and
validation components. It accepts `prepare_source_boundary(execution, cursor=..., run_started_at=...)`
and `run(execution, source_boundary=..., user_metadata=None, before_publish=None)` and returns bounded
results for the caller to persist. The PostgreSQL entry point calls the individual components directly.

## Capture policies and readers

`CaptureRequest` projects the capture settings from the prepared spec. Capture policies
calculate a boundary independently of source transport. FULL selects the entire source.
WATERMARK reads the half-open interval below, with timezone-aware values normalized to UTC.

```text
lower = max(initial_watermark, cursor_watermark - lookback)
upper = fixed table invocation start time
lower <= source_timestamp < upper
```

A first Run uses the configured initial watermark. A persisted cursor before the initial value
or after the invocation start is invalid. Readers may enrich the selection with physical
metadata while preserving the interval. `DeltaSharingReader` pins the provider's table version
and supplies it to Spark's versioned read. `JdbcReader` uses dotted table identifiers and
deployment-configured JDBC options. Its retry stability depends on source isolation.

`SqlServerCdcReader` reads a named SQL Server capture instance over Spark JDBC. The
`CDC` capture policy supplies the committed LSN. The reader pins the retained
minimum for a first run, or the next LSN after the committed LSN for a resumed run, and captures
the current maximum as an inclusive upper bound. The first run starts with available change
history. Seed a separate baseline when pre-capture table state is needed. The reader requires
permissions to read CDC metadata and the selected capture instance.

The reader returns SQL Server change metadata and captured columns for the complete interval,
including both update images and physical deletes. The Bronze schema declares those fields.
Within a capture instance, use `__$start_lsn`, `__$seqval` and `__$operation` to identify
event images and their replays. An already caught-up capture produces an empty batch. An expired
interval fails with `CDC_RETENTION_GAP` and requires a reconciled backfill or baseline. A replaced
capture instance fails with `CDC_CAPTURE_INSTANCE_CHANGED`.

Readers expose `read(mode, **args)`. The `supported_capture_modes` mapping associates lowercase
mode names with methods, for example `{"full": "read_full", "watermark": "read_watermark"}`.
The call matches the mode case-insensitively and invokes the method on the configured reader,
including any subclass override. Each method declares and validates its own keyword arguments.

```python
args = {"table_name": "share.schema.bike_trips", "version": 17}
result = reader.read("FULL", **args)
```

`validate_read(mode, **args)` binds the arguments to the same method signature and calls its
`_validate_<method_name>` hook when defined. The launcher passes `table_name` and `version` to
managed readers, plus `lower_bound` and `upper_bound` for incremental reads and `watermark_column`
for `WATERMARK`. Preflight can pass `None` for a version or bounds that will be pinned after the
claim. The read itself validates the pinned values before source I/O. The result exposes the
Spark DataFrame through `result.dataframe`.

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

1. Claim the execution and obtain its cursor. Start heartbeat renewal for incremental runs using
   the [checkpoint lease contract](SOURCE_TO_BRONZE_CONTROL_PLANE.md#cursor-delivery-and-lease-invariants).
2. Calculate and source-pin the proposed boundary. Persist the boundary or retrieve the first
   boundary recorded for this execution.
3. Read through Spark and evaluate schema and quality. Validate ownership before publication.
   Append to Delta with the manager's opaque invocation metadata.
4. Preserve the append manifest and optionally associate the exact Delta history version. A
   missing or ambiguous commit association leaves the manifest complete.
5. Reconcile the publication. On success, WATERMARK and CDC advance to the interval's upper bound using
   the lease and compare-and-swap contract. FULL records reconciliation evidence.
6. Stop the heartbeat and release any remaining checkpoint lease. Persist terminal and diagnostic evidence through the
   control plane. Aggregate the group as `SUCCEEDED`, `SUCCEEDED_WITH_WARNINGS`,
   `DEFERRED` or `PARTIAL_FAILURE`.

A renewal failure surfaces as a coordinated failure. Lease loss before publication can defer
a table, and loss after append preserves the publication evidence in a failed result. The
writer uses ordinary Delta append, so repeated invocations may append duplicates. A failed
post-append stage may need operator inspection of Delta and SQL evidence.

Bronze remains independently consumable through the
[Bronze-to-Silver lifecycle](BRONZE_TO_SILVER_LIFE_CYCLE.md).
