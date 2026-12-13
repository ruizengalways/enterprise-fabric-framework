# Source-to-Bronze control plane

The manager owns configuration reads, execution allocation, checkpoint state, manifests, evidence,
and outcomes. See [Python SQL operations](#python-sql-operations) for deployment SQL overrides.

## Clean database setup

1. Apply [001_source_to_bronze_metadata.sql](../../init/control_plane/001_source_to_bronze_metadata.sql).
2. Apply [002_source_to_bronze_control.sql](../../init/control_plane/002_source_to_bronze_control.sql).
3. Apply [003_bronze_schema_evidence.sql](../../init/control_plane/003_bronze_schema_evidence.sql).
4. Register configurations, their Bronze policies and optional rules in the deployment's metadata.
5. Run the [PostgreSQL Bronze entry point](../../examples/source_to_bronze/postgresql_single_activity/ingest_postgresql_to_bronze.py) and verify the
   [Fabric UAT checklist](../operations/FABRIC_UAT.md).

For an existing development database with the current reader schema, reapply script 002
before deploying the staging-aware SQL profile, even when staging is disabled. It adds the
two nullable staging columns if absent.

Run the setup scripts against a fresh control database. The reader-owned checkpoint schema uses
new initialization DDL and a matching SQL profile. Re-register source configurations with their
reader options before connecting a launcher to the new database. Deployments own provisioning,
permissions, metadata seeds and scheduling.

## SQL backends

| Mode | Class | Identity |
|---|---|---|
| `FABRIC` | `FabricNotebookSqlBronzeControlPlaneManager` | Fabric notebook runtime token |
| `DEV_FABRIC_SQL` | `FabricLocalDevSqlBronzeControlPlaneManager` | Azure Identity device code |
| `DEV_LOCAL_SQL` | `LocalDevSqlBronzeControlPlaneManager` | Local SQL Server connection string |

Build with `build_source_to_bronze_control_manager(name, connection_string, sql_statements_directory=...)`.
Use a native SQL Server connection string. Fabric token modes use a server/database string and obtain credentials
from their token provider. Device-code authentication uses an encrypted Azure Identity cache where
available and stores its non-secret account record under `~/.enterprise-fabric-framework`.
If encryption is unavailable, it uses in-memory caching. All managers expose a read-only
`health_check(verbose=False)` and propagate connection, authentication and SQL failures.

## Bronze execution selection

`BronzeControlPlaneManager.load_configurations` and the producer coordinator accept optional
`execution_group_id` and `source_to_bronze_config_ids`. Settings belong to orchestration; the
manager accepts validated Python values and never reads environment variables. This supports
scheduled whole-group runs, production debugging of a subset, and teams without group metadata.

| Selection | Behavior |
|---|---|
| Group only | All enabled configurations in the enabled group. |
| IDs only | Exactly the enabled configurations named by ID; no group lookup or membership requirement. |
| Group plus IDs | Exactly those IDs within that enabled group. |
| Neither | Error before querying or allocating a Run. |

Explicit IDs must be a nonempty sequence of unique, nonblank strings of at most 128 characters.
Unknown, disabled, or wrong-group IDs raise before allocation; no partial selection is silently
accepted. Group/ID selection happens before execution-spec validation, so unselected configurations
cannot block the selected tasks. Only selected tables receive execution rows. A direct-ID selection
can cross named groups and does not consult their enable flags; each configuration must itself be
enabled. Group selection requires both the group and its configurations to be enabled.

Default SQL reads use `load_execution_group_configuration` for named groups, or
`load_configuration_by_ids` for explicit IDs without a group. ID arrays use bound
`:config_ids_json` and `OPENJSON`; they are not interpolated into SQL. Group queries also apply the
optional ID filter.

Direct-ID Run rows and returned `PreparedExecutionGroup` have `execution_group_id=None`.
`metadata.source_to_bronze_config.execution_group_id` and `control.pipeline_run.execution_group_id`
are nullable FKs; existing non-null assignments must still reference a group. No synthetic or
ad-hoc group row is created. All selected tables share one fresh `pipeline_run_id`, including
when they belong to different groups.

The clean-install schema still provides its group table for teams that use it. Teams with different
or absent group tables supply a complete company SQL profile.

For the new SQL profile, both core selection queries project source, capture and target fields.
The manager calls `load_schema_policies`, `load_quality_rules` and `load_reconciliation_rules`
only for enabled modules, passing the selected configuration IDs to each query. These reads share
one short serializable SQL transaction. The resulting policies and switches are saved with the run.
A deployment profile supplies the same selection projections and the table start, batch evidence,
and checkpoint commit operations.

## Prepared execution contract

`prepare_execution(configurations=..., execution_group_id=None, orchestration_context=None,
verbose=True, source_reader_names=None)` validates a mapping of
configuration IDs to typed `ProducerExecutionSpec` values. It checks reader names when supplied,
then uses the supplied selection and specs to allocate a fresh parent Run and its table rows in
one transaction. Each table row retains its frozen `execution_spec_json`. The parent
records optional external lineage from `OrchestrationContext(orchestrator=..., run_id=...,
step_run_id=...)` in the [pipeline run columns](#control-pipeline-run). The public result
contains the context, one shared `pipeline_run_id` and a tuple of `PreparedBronzeExecution` values.
Existing callers can supply either or both of `fabric_pipeline_run_id` and `fabric_operation_id`
as an alternative to the context. The manager maps them to the corresponding fields for `fabric`
and rejects mixed inputs before allocation.

Read external IDs from `group.orchestration_context.run_id` and `.step_run_id` when the context
is present. New prepared groups serialize external IDs only inside `orchestration_context`.
The version 1 reader accepts older groups with top-level Fabric IDs and rejects conflicting
copies. Custom allocation SQL can still read the two legacy keys from the allocation payload.
The manager derives them from the Fabric context and sends nulls for other orchestrators.

The SQL allocation request is a projection of the prepared group. Custom SQL profiles must
allow the group and each execution in this request to omit `schema_version`. The nested
`execution_spec` still carries its version and SQL stores the complete object.

`load_configurations()` determines selection eligibility and reads the parameters for the Run.
Changes to enabled flags, group membership, or configured parameters after that load take effect
on subsequent loads. The current Run uses its loaded selection and the specs supplied to
`prepare_execution()`. Database constraints on Run records still apply.

```python
from enterprise_fabric_framework.control_plane import build_source_to_bronze_control_manager
from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.sql_statements import (
    COMMON_SQL_STATEMENTS_DIRECTORY,
)

manager = build_source_to_bronze_control_manager(
    "DEV_LOCAL_SQL", connection_string, sql_statements_directory=COMMON_SQL_STATEMENTS_DIRECTORY,
)
manager.health_check()
specs = manager.load_configurations(source_to_bronze_config_ids=["crm_customer"])
group = manager.prepare_execution(configurations=specs, source_reader_names={"crm_jdbc"})
assert group.execution_group_id is None
assert group.executions[0].source_to_bronze_config_id == "crm_customer"
assert group.executions[0].pipeline_run_id == group.pipeline_run_id
```

An invalid selection or spec raises `ValueError`; a missing selection result raises
`LookupError`. Prepared specs contain references and bounded policies. Deployment bindings,
credentials and Spark objects stay with their respective reader or deployment component.

### Restore a prepared table execution

A child task can use its own manager to recover the original `PreparedBronzeExecution` by key.

```python
execution = manager.load_prepared_execution(pipeline_run_id, source_to_bronze_config_id)
```

The read uses the stored specification, including reader options, policies, feature settings
and staging root. It works after metadata changes or a configuration is disabled. It neither
allocates a Run nor starts the table. Reading a running or terminal execution does not authorize
another start. The [start rules](#starting-a-table) still apply.

Custom SQL profiles must add [load_prepared_execution.sql](../../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/load_prepared_execution.sql)
before upgrading the manager. Bind `:pipeline_run_id` and `:source_to_bronze_config_id` and
return those two columns plus `execution_spec_json` from the matching execution row.
A missing row raises `LookupError`. Duplicate rows or a mismatched key raise `RuntimeError`.
Invalid identifiers or a malformed specification raise `ValueError`.

### Starting a table

Call `manager.start_table(pipeline_run_id=..., source_to_bronze_config_id=..., requires_checkpoint=...)`
after preflight. The [start statement](../../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/start_table.sql)
updates only the matching `PREPARED` row. One updated row freezes the checkpoint requirement
and records the UTC start time in the existing `claimed_at` column. The flag must match
the frozen read mode. Only incremental tables require checkpoints. No DDL change is needed.

Custom SQL profiles must replace `mark_bronze_run_running.sql` with `start_table.sql`.
Keep the same three bound parameters. Return one row with `start_status` set to `STARTED`
on success or `ALREADY_STARTED` for an existing execution outside `PREPARED`. Raise a SQL
error for a missing execution. A duplicate start leaves the original row untouched.

Update callers of `mark_bronze_run_running` to use `start_table` and catch
`BronzeTableAlreadyStartedError` in place of `BronzeRunAlreadyClaimedError`. Both runners
log the duplicate as `START_TABLE` with code `ALREADY_STARTED` and propagate the exception
before reading the source or writing a replacement table or group result.

### Table completion

The terminal write locks the execution row and checks replay first. Once a table is running,
a preflight failure, deferred peer or failed start from another launcher cannot replace its
outcome. For a successful table, the source evidence must match the run ID, configuration ID,
source reference, read mode and batch reference. The stored complete manifest and
reconciliation result must agree with the canonical JSON of the submitted
evidence. The reconciliation storage document carries an additional batch reference, which
SQL checks separately. Enabled schema and quality checks must also match the saved results.
A quality or reconciliation warning requires `SUCCEEDED_WITH_WARNINGS`. Once the table's
checkpoint has committed, SQL rejects a late `FAILED` or `DEFERRED` result.

For custom SQL profiles, deploy `record_schema_result.sql`, `record_quality_result.sql`,
`record_reconciliation_result.sql`, `commit_checkpoint.sql` and `record_bronze_run_result.sql`
together with the new `load_checkpoint_commit.sql` read. Keep the existing write bindings
and replay hashes. No DDL change is needed.

### Group finalization

`load_table_results(pipeline_run_id)` reads every table allocated to the Run, including
unfinished executions. These rows define the expected configuration IDs independently of
current metadata and child task outputs. It returns a tuple of validated `ProducerRunResult`
values sorted by configuration ID. An empty selection raises `LookupError`. A missing terminal
result, duplicate row or mismatch between the row and the result raises `RuntimeError`.
Malformed result JSON raises `ValueError`. The error identifies the affected run or table.
A recorded `DEFERRED` result counts as terminal even when `completed_at` is null.

The first group write locks the parent and its prepared table rows in one transaction.
Every prepared key must occur exactly once in the submission. Each submitted table must match
the stored terminal status, canonical JSON and digest. SQL verifies the aggregate using the
same precedence as `execution_group_status`. A failed table yields `PARTIAL_FAILURE`, followed
in priority by `DEFERRED`, `SUCCEEDED_WITH_WARNINGS` and `SUCCEEDED`.
A rejected write leaves the group available for a corrected submission.

The manager sorts table results by configuration ID before storing group JSON. In-process
runners still return results in execution order. Retrying finalization in a different completion
order produces the same persisted digest. Finish pending replays of older unsorted group JSON
with the original profile and client before upgrading.

Custom SQL profiles must add [load_table_results.sql](../../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/load_table_results.sql)
and update [record_execution_group_result.sql](../../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/record_execution_group_result.sql)
together. Bind `:pipeline_run_id` for the read and return `pipeline_run_id`,
`source_to_bronze_config_id`, `status` and `result_json` for every allocated table.
The write binds `:payload_json` and must enforce the same checks even for direct submissions.

## Python SQL operations

Bronze managers require `sql_statements_directory` at construction and load the immediate SQL
files from that directory. Pass the packaged `COMMON_SQL_STATEMENTS_DIRECTORY` or a complete
deployment-owned profile. Filename stems identify operations. The SQL execution layer binds
`:name` values, opens one connection per operation, returns detached projected rows, and commits
writes after successful execution and result collection. Ordered commands from
`write_list(statement, data)` share one transaction. Driver writes have no framework retry.
For a deployment-specific profile, start from the [packaged SQL files](../../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common).
Keep each operation name, bound parameter and returned field expected by the manager. Map your
physical table names to those projections and preserve the state and transaction rules below.

### Recording and restoring checks

First writes of schema, quality and reconciliation results require a running table with a
registered capture. The execution key identifies its only capture. Identical replays remain
valid after completion. Schema evidence must match the frozen schema reference exactly,
including case. SQL checks that reference again at checkpoint commit and successful completion.

For each enabled check with frozen rules, each rule ID must occur exactly once, with its
frozen severity. A failed `FAIL` rule determines a failed outcome. Otherwise a failed
`REPORT` rule produces a warning. All passing rules require a passing outcome. Quality rule
counts must account for the evaluated rows. The runtime checks plugin results and restored
evidence, and the SQL profile validates first writes. Review unfinished executions from
earlier profiles before resuming them. The upgrade does not rewrite past evidence.

### Stage result reads

Every SQL profile must include `load_schema_result.sql`, `load_quality_result.sql`,
`load_bronze_manifest.sql` and `load_reconciliation_result.sql`. Upgrade these files
together with the package, including for single-activity deployments. No DDL changes
are required for these operations.

Each manager method takes a prepared execution and keyword `batch_ref`. Bind
`:pipeline_run_id`, `:source_to_bronze_config_id` and `:batch_ref`. Return the three keys,
the table execution's `status` and the stage's nullable `result_json`. Start from a registered
capture and left join its evidence by execution key. Only one batch can be registered for
that key. An absent stage returns `None`. An unknown or mismatched capture raises
`LookupError`. With `running=True` a terminal execution is rejected before further work.

Validate the embedded execution IDs, frozen schema reference, manifest target and batch
where applicable. Check and remove the extra stored reconciliation batch reference before
validating the strict result contract. Terminal evidence remains readable for inspection.

### Staging evidence

Deploy [record_captured_batch.sql](../../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/record_captured_batch.sql)
and [load_staging_evidence.sql](../../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/load_staging_evidence.sql)
together, including in custom profiles with staging disabled. No new columns are needed.

- The capture write binds `:payload_json` and `:staging_suffix`. The manager derives the suffix
  from both execution IDs using the [writer's path rules](SOURCE_TO_BRONZE_PIPELINE.md#optional-delta-staging).
  It includes the leading and trailing slash. Keep this derived parameter outside the payload
  so identical capture replays retain their digest. With staging enabled the stored path must
  exactly equal the frozen root plus this suffix, including case. Each capture creates a new
  Delta table and requires version 0. With staging disabled both path and version must be null.
- The read binds `:pipeline_run_id`, `:source_to_bronze_config_id` and `:batch_ref`.
  Return all three keys, the frozen `staging_root`, `staging_path` and `staging_delta_version`
  only for a matching registered capture with staging evidence. Missing evidence raises
  `LookupError`. The manager checks the returned keys, root, exact path and initial version
  before [reopening the batch](SOURCE_TO_BRONZE_PIPELINE.md#reopen-a-captured-staging-batch).

### Bronze field names and replay

Use the current field names in custom SQL projections, prepared configurations and serialized
Bronze evidence. If your physical columns use the previous names, alias them in the query.

| Previous Bronze name | Current field |
|---|---|
| `source_reader_name` | `source_reader` |
| `source_object_ref` | `source_ref` |
| `bronze_writer_ref` | `bronze_writer` |
| `bronze_relation_ref` | `bronze_target` |

Deploy the Python contracts and the manifest, table and group result SQL files together.
Each operation compares one SHA-256 digest of its canonical JSON against the stored digest.
An identical replay returns without a second write. Different content under the same key
raises a conflict, including payloads that differ only in a previous field name.
The change leaves historical rows untouched. Finish any pending evidence replay with its
original profile before switching. Verify the existing SQL and Delta evidence before any
new physical append. The Silver prototype has its own field names.

## JSON contract versions

`JsonContract` provides deterministic serialization. Custom subclasses that require a
version must declare the field explicitly.

The Python models for prepared executions, frozen configuration, reader plans, cursor
positions and results accept version 1 and default a missing `schema_version` to 1.
Validation also applies to nested objects such as schema columns and rule results.
An unsupported version fails when the model reads the document. This check is independent
of Spark validation of the source columns and the SQL checkpoint `row_version` comparison.

Preserve version fields when replaying saved JSON. The plan contributes to `batch_ref`,
the candidate position contributes to the captured batch hash, and SQL compares canonical
evidence on replay. Changing only a nested version field can change those values.
The in-process `SourceReadConfig`, `Checkpoint` and `PinnedReadPlan` wrappers omit their
own version. Callers that serialized these wrappers should remove the old top-level
`schema_version` before validation and leave the nested position or plan intact.

## Cursor and delivery invariants

The [batch reader contract](SOURCE_TO_BRONZE_PIPELINE.md#managed-batch-readers) owns the mode and policy vocabulary.
Store the selected policy in the existing `reader_options_json` and freeze it in
`execution_spec_json`. The manager stores the reader's `CursorPosition.schema_ref` and `payload`
as `cursor_schema_ref` and `cursor_payload`. SQL `row_version` remains internal commit metadata.
It is independent of a reader's source version or position. Give an incompatible cursor or source
a fresh configuration ID and initialize it explicitly. Never reinterpret an old checkpoint.

- A pipeline outcome uses `pipeline_run_id`. A table execution and its evidence use
  `(pipeline_run_id, source_to_bronze_config_id)`.
- A table transitions from `PREPARED` to `RUNNING` once. The transition freezes the reader's
  `requires_checkpoint` capability. Restarting a table through the public launcher allocates a
  fresh run ID. The deployment serializes writers through the parent entry point.
- The first pinned plan identifies one batch and the observed checkpoint version. Identical plan
  and captured batch writes can be replayed. Conflicting content is rejected. Repeating a
  successful checkpoint commit for that batch returns success without advancing it again.
- The [staging path and version](#staging-evidence) participate in captured batch replay checks.
- Checkpoint lookup is read-only. An absent row means there is no committed position and the
  expected version is zero. The first successful commit inserts version one.
- Checkpoint commit looks up the stored candidate for the matching batch. Its manifest must be
  complete, and the [reconciliation gate](#control-bronze-reconciliation-result) must pass.
  The SQL transaction compares the version, writes the position, and marks the execution's
  checkpoint committed.
- SQL validates batch identity and commit eligibility. Reader-specific position semantics belong
  to the selected reader. Snapshot runs skip checkpoint lookup and commit.
- After a completed append, later failures preserve known
  publication evidence. A fresh Run or repeated physical append can add duplicate rows.

### Confirming a checkpoint after an interrupted response

The runners use `commit_bronze_checkpoint`. A version conflict stops the commit. On another
commit exception, the runner calls `manager.checkpoint_committed` on a separate connection.
The [confirmation query](../../src/enterprise_fabric_framework/control_plane/source_to_bronze_control_plane/sql_statements/common/load_checkpoint_commit.sql)
binds and returns `pipeline_run_id`, `source_to_bronze_config_id` and `batch_ref`, plus the
execution's integer `checkpoint_committed` flag. It waits for any in-flight write to that
execution. A later owner of the current checkpoint does not change this answer.

A confirmed commit continues to successful completion. A confirmed zero propagates the
original commit error. If the read fails or returns an invalid record,
`CheckpointOutcomeUnknownError` leaves the table unfinished. Inspect the original execution
and confirm or replay that exact commit before finalization. Do not append again.

## Table catalog

These names are the exact installed names. DDL owns executable SQL types and constraints; the
dictionary below explains their meaning. New columns or changed allowed values must update the
DDL/model and this canonical section together.

| Table | Grain / purpose |
|---|---|
| [`metadata.execution_group`](#metadata-execution-group) | One logical selection group for fresh execution preparation. |
| [`metadata.source_to_bronze_config`](#metadata-source-to-bronze-config) | One registered producer configuration. |
| [`metadata.source_to_bronze_schema_policy`](#metadata-bronze-policy) | Schema policy for one producer configuration. |
| [`metadata.source_to_bronze_dq_rule`](#metadata-bronze-dq-rule) | One DQ rule per producer and stable rule ID. |
| [`metadata.source_to_bronze_reconciliation_rule`](#metadata-bronze-reconciliation-rule) | One reconciliation rule per producer and stable rule ID. |
| [`control.pipeline_run`](#control-pipeline-run) | One prepared execution-group invocation. |
| [`control.source_to_bronze_run`](#control-bronze-run) | One table execution per pipeline Run and source configuration. |
| [`control.source_to_bronze_manifest`](#control-bronze-manifest) | One publication manifest per composite table-execution key. |
| [`control.source_to_bronze_quality_result`](#control-bronze-quality-result) | One aggregate DQ result per table execution. |
| [`control.source_to_bronze_quality_rule_result`](#control-bronze-quality-rule-result) | One DQ result per table execution and rule. |
| [`control.source_to_bronze_quality_violation_ref`](#control-bronze-quality-violation-ref) | One bounded violation per table execution and violation ID. |
| [`control.source_to_bronze_reconciliation_result`](#control-bronze-reconciliation-result) | One aggregate reconciliation result per table execution. |
| [`control.source_to_bronze_reconciliation_rule_result`](#control-bronze-reconciliation-rule-result) | One reconciliation result per table execution and rule. |
| [`control.source_to_bronze_checkpoint`](#control-source-cursor) | One versioned incremental checkpoint per configuration. |
| [`control.source_to_bronze_audit_event`](#control-audit-event) | One append-only bounded stage-evidence event. |
| [`control.source_to_bronze_schema_result`](#control-bronze-schema-result) | One schema-validation result per table execution. |

### Entity relationships

```mermaid
erDiagram
    EXECUTION_GROUP ||--o{ SOURCE_CONFIG : groups
    EXECUTION_GROUP ||--o{ PIPELINE_RUN : prepares
    SOURCE_CONFIG ||--o| BRONZE_SCHEMA_POLICY : configures
    SOURCE_CONFIG ||--o{ BRONZE_DQ_RULE : checks
    SOURCE_CONFIG ||--o{ BRONZE_RECON_RULE : reconciles
    SOURCE_CONFIG ||--o{ BRONZE_RUN : prepares
    SOURCE_CONFIG ||--o| CHECKPOINT : tracks
    PIPELINE_RUN ||--o{ BRONZE_RUN : contains
    BRONZE_RUN ||--o| BRONZE_MANIFEST : publishes
    BRONZE_RUN ||--o| SCHEMA_RESULT : validates
    BRONZE_RUN ||--o| QUALITY_RESULT : evaluates
    QUALITY_RESULT ||--o{ QUALITY_RULE_RESULT : contains
    QUALITY_RESULT ||--o{ QUALITY_VIOLATION_REF : references
    BRONZE_RUN ||--o| RECON_RESULT : reconciles
    RECON_RESULT ||--o{ RECON_RULE_RESULT : contains
```

Diagram labels abbreviate the physical names in the catalog. Table execution and its bounded
evidence share the key `(pipeline_run_id, source_to_bronze_config_id)`.

## Installed table dictionary

`Required` describes SQL nullability. `Nullable` allows SQL NULL, which is distinct from an empty
JSON array/object or numeric zero. Semantic value restrictions also come from public Python
contracts and procedures; not every restriction has a SQL CHECK. Timestamps are UTC. SQL bit
values are 0/1; serialized typed booleans use false/true. Unless stated otherwise, NOT NULL fields
have no SQL default. Examples identify shape and relationships, not production seed values.

SQL `payload_hash` fields hash the exact canonical text as SQL nvarchar bytes. Do not compare these
replay hashes with hashes over normalized fields.

<a id="metadata-execution-group"></a>

### metadata.execution_group

One logical selection group for fresh execution preparation.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `execution_group_id` | `nvarchar(128)` | Required | `crm_daily` | Stable key used for group selection and configuration membership. |
| `execution_group_name` | `nvarchar(256)` | Required | `CRM daily ingestion` | Human-readable label for operators. Group selection uses `execution_group_id`. |
| `enabled` | `bit` | Required; default `(1)` | `0` or `1`; default `1` | Allows group selection during configuration loading. |
| `updated_at` | `datetime2(6)` | Required; default `SYSUTCDATETIME()` | UTC timestamp | Initialized at insert. Set explicitly when editing the row. |

```sql
PRIMARY KEY (execution_group_id)
```

<a id="metadata-source-to-bronze-config"></a>

<a id="source-to-bronze-configuration"></a>

### metadata.source_to_bronze_config

One registered producer configuration.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `local_mssql_full` | Stable ID of one ingestion configuration. Its policy, rules, per-table runs and cursor use this ID. |
| `source_to_bronze_config_name` | `nvarchar(256)` | Required | `Local MSSQL full` | Human-readable label for the configuration. |
| `execution_group_id` | `nvarchar(128)` | Nullable | `crm_daily` or NULL | Optional named selection group. |
| `source_reader` | `nvarchar(128)` | Required | `crm_jdbc`, `partner_share` | Key of a configured reader in the deployment mapping. Starts with a letter and can contain digits, underscores, dots and hyphens. |
| `source_ref` | `nvarchar(512)` | Required | `share.crm.customer`, `dbo_customer` | Identifier passed to the selected reader. Use a table name for snapshots and watermarks or a capture instance name for SQL Server CDC. |
| `read_mode` | `nvarchar(32)` | Required | `FULL`, `INCREMENTAL` | Managed mode validated when loading configuration. |
| `reader_options_json` | `nvarchar(max)` | Required; default `{}` | JSON object | Reader-specific non-secret options. |
| `bronze_target` | `nvarchar(512)` | Required | `bronze.crm_customer_v1` | Destination Delta table name. |
| `bronze_writer` | `nvarchar(128)` | Required | `delta_event_log@1`, `delta_snapshot@1` | Registered writer used to publish to `bronze_target`. Both built-in writers append to Delta. |
| `enabled` | `bit` | Required; default `(1)` | `0` or `1`; default `1` | Allows this configuration to be selected during configuration loading. |
| `updated_at` | `datetime2(6)` | Required; default `SYSUTCDATETIME()` | UTC timestamp | Initialized at insert. Set explicitly when editing the row. |

```sql
PRIMARY KEY (source_to_bronze_config_id)
FOREIGN KEY (execution_group_id) REFERENCES metadata.execution_group(execution_group_id)
CHECK (ISJSON(reader_options_json, OBJECT) = 1)
```

Producers execute bounded batch reads. Source and writer references are independent selections;
changing one does not select the other automatically.
Multiple configurations can read the same `source_ref`. For example, `local_mssql_full` and
`local_mssql_watermark` both read `dbo.local_mssql_records`. Each has its own configuration ID
and Bronze target. The timestamp cursor belongs to `local_mssql_watermark`.

<a id="metadata-bronze-policy"></a>

### metadata.source_to_bronze_schema_policy

One schema policy per producer configuration.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Opaque producer configuration identity; owns its policy, rules, deliveries and cursor. |
| `schema_ref` | `nvarchar(256)` | Required | `schema.crm_customer@1` | Logical schema identity matched against the prepared schema policy. |
| `schema_mode` | `nvarchar(32)` | Required | `STRICT`, `ADDITIVE_NULLABLE` | Exact expected schema, or compatible declared columns plus additional nullable source columns. |
| `schema_columns_json` | `nvarchar(max)` | Required | Array of schema-column objects | Objects use `name`, `data_type`, `nullable` and schema_version (default 1); see nested contracts. |

```sql
PRIMARY KEY (source_to_bronze_config_id)
FOREIGN KEY (source_to_bronze_config_id) REFERENCES metadata.source_to_bronze_config(source_to_bronze_config_id)
CHECK ( schema_mode IN (N'STRICT', N'ADDITIVE_NULLABLE') )
CHECK (ISJSON(schema_columns_json) = 1)
```

Schema evolution semantics are defined in [Schema management](../components/schema-management.md).

<a id="metadata-bronze-dq-rule"></a>

### metadata.source_to_bronze_dq_rule

One DQ rule per producer and stable rule ID.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Opaque producer configuration identity; owns its policy, rules, deliveries and cursor. |
| `rule_id` | `nvarchar(128)` | Required | `customer-id-not-null` | Stable rule identity, unique within its owner and rule family. |
| `rule_order` | `int` | Required | Integer >= 0; e.g. `10` | Frozen rules are ordered by `(rule_order, rule_id)`; duplicate rule IDs are rejected. |
| `capability_ref` | `nvarchar(128)` | Required | `not_null@1` | Current bundled DQ implementation reference. |
| `column_names_json` | `nvarchar(max)` | Required | `["customer_id"]` | Nonempty array of nonblank column names for the rule. |
| `severity` | `nvarchar(16)` | Required | `CRITICAL`, `WARNING` | Impact classification from the frozen rule; see rule combinations below. |
| `failure_action` | `nvarchar(16)` | Required | `FAIL`, `REPORT` | `FAIL` pairs with `CRITICAL`; `REPORT` pairs with `WARNING`. Bronze does not support `QUARANTINE`. |
| `enabled` | `bit` | Required; default `(1)` | `0` or `1`; default `1` | Selects this rule for fresh preparation. Disabling it does not alter prepared contexts. |

```sql
PRIMARY KEY (source_to_bronze_config_id, rule_id)
FOREIGN KEY (source_to_bronze_config_id) REFERENCES metadata.source_to_bronze_config(source_to_bronze_config_id)
CHECK (ISJSON(column_names_json) = 1)
CHECK (failure_action IN (N'FAIL', N'REPORT'))
```

Only `(CRITICAL, FAIL)` and `(WARNING, REPORT)` are supported Bronze severity/action pairs.
The shared Python enum also names QUARANTINE, but Bronze execution-spec validation and the default
SQL profile reject it. Runtime behavior is defined in [Data quality](../components/data-quality.md).

<a id="metadata-bronze-reconciliation-rule"></a>

### metadata.source_to_bronze_reconciliation_rule

One reconciliation rule per producer and stable rule ID.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Opaque producer configuration identity; owns its policy, rules, deliveries and cursor. |
| `rule_id` | `nvarchar(128)` | Required | `source-target-count` | Stable rule identity, unique within its owner and rule family. |
| `rule_order` | `int` | Required | Integer >= 0; e.g. `10` | Frozen rules are ordered by `(rule_order, rule_id)`; duplicate rule IDs are rejected. |
| `capability_ref` | `nvarchar(128)` | Required | `row_count_balance@1` | Checks input_rows = output_rows + rejected_rows. |
| `severity` | `nvarchar(16)` | Required | `CRITICAL`, `WARNING` | Impact classification from the frozen rule; see rule combinations below. |
| `failure_action` | `nvarchar(16)` | Required | `FAIL`, `REPORT` | `FAIL` pairs with `CRITICAL`; `REPORT` pairs with `WARNING`. Bronze does not support `QUARANTINE`. |
| `enabled` | `bit` | Required; default `(1)` | `0` or `1`; default `1` | Selects this rule for fresh preparation. Disabling it does not alter prepared contexts. |

```sql
PRIMARY KEY (source_to_bronze_config_id, rule_id)
FOREIGN KEY (source_to_bronze_config_id) REFERENCES metadata.source_to_bronze_config(source_to_bronze_config_id)
CHECK (failure_action IN (N'FAIL', N'REPORT'))
```

Only `(CRITICAL, FAIL)` and `(WARNING, REPORT)` are supported pairs. No reconciliation rule
quarantines rows. See [Reconciliation](../components/reconciliation.md) for evaluation semantics.

<a id="control-pipeline-run"></a>

### control.pipeline_run

One freshly prepared execution-group invocation.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `pipeline_run_id` | `nvarchar(128)` | Required | `pipeline-001` | Fresh identity for one prepared execution group; retained across retries of that context. |
| `execution_group_id` | `nvarchar(128)` | Nullable | `crm_daily` or NULL | Optional named selection group. |
| `orchestrator` | `nvarchar(32)` | Nullable | `fabric`, `databricks` | External orchestrator name when supplied. |
| `orchestrator_run_id` | `nvarchar(128)` | Nullable | Fabric Pipeline run ID, Databricks Job run ID | External parent run ID when supplied. |
| `orchestrator_step_run_id` | `nvarchar(128)` | Nullable | Fabric activity or notebook run ID, Databricks task run ID | External step run ID when supplied. |
| `status` | `nvarchar(32)` | Required | `PREPARED`; then group outcome | Group outcomes: SUCCEEDED, SUCCEEDED_WITH_WARNINGS, DEFERRED, PARTIAL_FAILURE. The current group runner does not write a RUNNING transition. |
| `result_json` | `nvarchar(max)` | Nullable | Canonical versioned JSON object | Full typed result. Normalized columns are projections of this document; bounded evidence only. |
| `result_payload_hash` | `char(64)` | Nullable | 64 hexadecimal characters | SQL SHA-256 of the exact persisted result payload, used to detect conflicting replay. |
| `created_at` | `datetime2(6)` | Required; default `SYSUTCDATETIME()` | UTC timestamp; default `SYSUTCDATETIME()` | Time the execution group was prepared. |
| `completed_at` | `datetime2(6)` | Nullable | UTC timestamp | Terminal evidence time; nullable before completion. `DEFERRED` run rows retain NULL. |

```sql
PRIMARY KEY (pipeline_run_id)
FOREIGN KEY (execution_group_id) REFERENCES metadata.execution_group(execution_group_id)
```

<a id="control-bronze-run"></a>

### control.source_to_bronze_run

One registered configuration within one pipeline Run, including its start time and outcome.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `pipeline_run_id` | `nvarchar(128)` | Required | `pipeline-001` | One identity allocated per explicit execution-group Run and reused by all its table executions. |
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Configuration identity; paired with pipeline_run_id to identify this table execution. |
| `source_ref` | `nvarchar(512)` | Required | `share.crm.customer` | Descriptive source reference from the prepared configuration. |
| `source_reader` | `nvarchar(128)` | Required | `partner_share` | Configured reader name selected during preparation, retained for audit. |
| `bronze_target` | `nvarchar(512)` | Required | `bronze.crm_customer_v1` | Descriptive append target from the prepared configuration. |
| `read_mode` | `nvarchar(32)` | Required | `FULL`, `INCREMENTAL` | Managed mode copied from the frozen configuration for audit. |
| `execution_spec_json` | `nvarchar(max)` | Required; valid JSON | Actual ProducerExecutionSpec | Frozen table parameters for task handoff and audit. |
| `status` | `nvarchar(32)` | Required | `PREPARED`, `RUNNING`; then Bronze outcome | Bronze outcomes: SUCCEEDED, SUCCEEDED_WITH_WARNINGS, DEFERRED, FAILED. |
| `requires_checkpoint` | `bit` | Nullable | `0` or `1` | Reader capability recorded when the run starts. |
| `batch_ref` | `nvarchar(72)` | Nullable | `batch://` followed by a SHA-256 digest | Identity of the run's pinned batch. |
| `read_plan_json` | `nvarchar(max)` | Nullable | JSON object | Canonical pinned reader plan. |
| `read_plan_hash` | `binary(32)` | Nullable | SHA-256 | Replay identity of the plan write. |
| `checkpoint_read_version` | `bigint` | Nullable | `0` or positive | Version used by the pinned plan. Zero for a snapshot or a missing checkpoint. |
| `captured_batch_hash` | `binary(32)` | Nullable | SHA-256 | Replay identity of the captured batch evidence. |
| `staging_path` | `nvarchar(2048)` | Nullable | `Files/stage/orders/run-1/` | Captured input Delta path. |
| `staging_delta_version` | `bigint` | Nullable | 0 | Verified version to reopen at the staging path. |
| `next_cursor_schema_ref` | `nvarchar(128)` | Nullable | `cursor.timestamp_watermark@1` | Format of the position proposed by an incremental reader. |
| `next_cursor_payload` | `nvarchar(max)` | Nullable | JSON object | Candidate position associated with the captured batch. |
| `result_json` | `nvarchar(max)` | Nullable | Canonical versioned JSON object | Full typed result. Normalized columns are projections of this document; bounded evidence only. |
| `result_payload_hash` | `char(64)` | Nullable | 64 hexadecimal characters | SQL SHA-256 of the exact persisted result payload, used to detect conflicting replay. |
| `checkpoint_committed` | `bit` | Required; default `(0)` | `0` or `1` | Set after a successful checkpoint commit for this batch. |
| `created_at` | `datetime2(6)` | Required; default `SYSUTCDATETIME()` | UTC timestamp; default `SYSUTCDATETIME()` | Time the run was prepared. |
| `claimed_at` | `datetime2(6)` | Nullable | UTC timestamp | Time of the transition to `RUNNING`. May be null for historical records or executions that never started. |
| `completed_at` | `datetime2(6)` | Nullable | UTC timestamp | Terminal evidence time; nullable before completion. `DEFERRED` run rows retain NULL. |

```sql
PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id)
FOREIGN KEY (pipeline_run_id) REFERENCES control.pipeline_run(pipeline_run_id)
FOREIGN KEY (source_to_bronze_config_id) REFERENCES metadata.source_to_bronze_config(source_to_bronze_config_id)
```

Each selected configuration has its own row under the shared `pipeline_run_id`.

<a id="control-bronze-manifest"></a>

### control.source_to_bronze_manifest

One publication manifest per pipeline Run and source configuration.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `pipeline_run_id` | `nvarchar(128)` | Required | `pipeline-001` | Shared identity of the explicit execution-group Run. |
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Identifies this table execution within the pipeline Run. |
| `bronze_target` | `nvarchar(512)` | Required | `bronze.crm_customer_v1` | Destination Delta table name. |
| `completion_state` | `nvarchar(32)` | Required | `PENDING`, `COMPLETE`, `FAILED` | Current successful writers return COMPLETE; only complete publication can advance a cursor. |
| `batch_ref` | `nvarchar(72)` | Required | Pinned batch reference | Identifies the captured batch used for this manifest. |
| `delta_version` | `bigint` | Nullable | Integer >= 0; e.g. `9` | Committed destination Delta table version, not the source version. |
| `selected_rows` | `bigint` | Nullable | Integer >= 0, or NULL | Bounded source selection count; NULL means unavailable, not zero. |
| `published_rows` | `bigint` | Nullable | Integer >= 0, or NULL | Count associated with the evidenced Delta publication. |
| `rejected_rows` | `bigint` | Nullable | Integer >= 0, or NULL | Publication rejection count; the current append writers emit zero. |
| `target_commit_ref` | `nvarchar(1024)` | Nullable | `delta://bronze.crm_customer_v1#9` | Reference to the destination commit used to prove publication. |
| `evidence_ref` | `nvarchar(1024)` | Nullable | `evidence://delivery-001` | Optional bounded reference to diagnostics; never business rows or credentials. |
| `result_json` | `nvarchar(max)` | Required | Canonical versioned JSON object | Full typed result. Normalized columns are projections of this document; bounded evidence only. |
| `payload_hash` | `char(64)` | Required | 64 hexadecimal characters | SQL SHA-256 of the exact canonical payload. This is not the prefixed Python plan hash. |
| `recorded_at` | `datetime2(6)` | Required; default `SYSUTCDATETIME()` | UTC timestamp; default `SYSUTCDATETIME()` | Time evidence was first persisted; identical replay does not create a second evidence row. |

```sql
PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id)
FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
  REFERENCES control.source_to_bronze_run(pipeline_run_id, source_to_bronze_config_id)
```

The manifest is recorded before reconciliation. A COMPLETE
manifest alone does not imply cursor completion or a successful terminal run.

<a id="control-bronze-quality-result"></a>

### control.source_to_bronze_quality_result

One aggregate DQ result per table execution.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `pipeline_run_id` | `nvarchar(128)` | Required | `pipeline-001` | Shared identity of the explicit execution-group Run. |
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Identifies this table execution within the pipeline Run. |
| `overall_status` | `nvarchar(32)` | Required | `PASSED`, `WARNING`, `FAILED` | Aggregate DQ outcome; FAILED blocks publication, WARNING is non-blocking. |
| `evaluated_rows` | `bigint` | Nullable | Integer >= 0, or NULL | Number of rows evaluated by DQ. |
| `accepted_rows` | `bigint` | Nullable | Integer >= 0, or NULL | Rows accepted by DQ; cannot exceed evaluated rows when both are known. |
| `quarantined_rows` | `bigint` | Nullable | `0` for supported Bronze execution | Shared evidence field; any positive quarantine count stops Bronze publication. |
| `result_json` | `nvarchar(max)` | Required | Canonical versioned JSON object | Full typed result. Normalized columns are projections of this document; bounded evidence only. |
| `payload_hash` | `char(64)` | Required | 64 hexadecimal characters | SQL SHA-256 of the exact canonical payload. This is not the prefixed Python plan hash. |
| `recorded_at` | `datetime2(6)` | Required; default `SYSUTCDATETIME()` | UTC timestamp; default `SYSUTCDATETIME()` | Time evidence was first persisted; identical replay does not create a second evidence row. |

```sql
PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id)
FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
  REFERENCES control.source_to_bronze_run(pipeline_run_id, source_to_bronze_config_id)
```

<a id="control-bronze-quality-rule-result"></a>

### control.source_to_bronze_quality_rule_result

One DQ result per table execution and rule.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `pipeline_run_id` | `nvarchar(128)` | Required | `pipeline-001` | Shared identity of the explicit execution-group Run. |
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Identifies this table execution within the pipeline Run. |
| `rule_id` | `nvarchar(128)` | Required | `customer-id-not-null` | Stable rule identity, unique within its owner and rule family. |
| `status` | `nvarchar(32)` | Required | `PASSED`, `WARNING`, `FAILED` | Outcome of one frozen DQ rule. |
| `passed_rows` | `bigint` | Required | Integer >= 0 | Count passing this rule. |
| `failed_rows` | `bigint` | Required | Integer >= 0 | Count failing this rule. |
| `severity` | `nvarchar(16)` | Required | `CRITICAL`, `WARNING` | Impact classification from the frozen rule; see rule combinations below. |
| `evidence_ref` | `nvarchar(1024)` | Nullable | `evidence://delivery-001` | Optional bounded reference to diagnostics; never business rows or credentials. |

```sql
PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id, rule_id)
FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
  REFERENCES control.source_to_bronze_quality_result(pipeline_run_id, source_to_bronze_config_id)
```

<a id="control-bronze-quality-violation-ref"></a>

### control.source_to_bronze_quality_violation_ref

One bounded violation reference per table execution and violation ID.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `pipeline_run_id` | `nvarchar(128)` | Required | `pipeline-001` | Shared identity of the explicit execution-group Run. |
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Identifies this table execution within the pipeline Run. |
| `violation_id` | `nvarchar(128)` | Required | `violation-001` | Stable bounded violation identity for replay. |
| `rule_id` | `nvarchar(128)` | Required | `customer-id-not-null` | Stable rule identity, unique within its owner and rule family. |
| `violation_code` | `nvarchar(128)` | Required | `NULL_VALUE` | Stable failure reason from the selected evaluator; not arbitrary executable text. |
| `record_identity_ref` | `nvarchar(1024)` | Nullable | `evidence://record-001` | Optional reference to record identity; does not embed the failed business row. |
| `evidence_ref` | `nvarchar(1024)` | Nullable | `evidence://delivery-001` | Optional bounded reference to diagnostics; never business rows or credentials. |

```sql
PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id, violation_id)
FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
  REFERENCES control.source_to_bronze_quality_result(pipeline_run_id, source_to_bronze_config_id)
```

The public result bounds violations to at most 100 references per run. There is no additional
FK to a rule-result row; rule identity comes from the frozen rule/result contract.

<a id="control-bronze-reconciliation-result"></a>

### control.source_to_bronze_reconciliation_result

One aggregate reconciliation result per table execution.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `pipeline_run_id` | `nvarchar(128)` | Required | `pipeline-001` | Shared identity of the explicit execution-group Run. |
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Identifies this table execution within the pipeline Run. |
| `status` | `nvarchar(32)` | Required | `PASSED`, `WARNING`, `FAILED`, `SKIPPED` | Aggregate reconciliation outcome. `SKIPPED` records an explicit bypass with no rule results. |
| `batch_ref` | `nvarchar(72)` | Required | Pinned batch reference | Identifies the published batch checked by reconciliation. |
| `passed` | `bit` | Required | `0` or `1` | Derived from status. Only `FAILED` produces `0`. |
| `evidence_ref` | `nvarchar(1024)` | Nullable | `evidence://delivery-001` | Optional bounded reference to diagnostics; never business rows or credentials. |
| `result_json` | `nvarchar(max)` | Required | Canonical versioned JSON object | Full typed result. Normalized columns are projections of this document; bounded evidence only. |
| `payload_hash` | `char(64)` | Required | 64 hexadecimal characters | SQL SHA-256 of the exact canonical payload. This is not the prefixed Python plan hash. |
| `recorded_at` | `datetime2(6)` | Required; default `SYSUTCDATETIME()` | UTC timestamp; default `SYSUTCDATETIME()` | Time evidence was first persisted; identical replay does not create a second evidence row. |

```sql
PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id)
FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
  REFERENCES control.source_to_bronze_run(pipeline_run_id, source_to_bronze_config_id)
```

The runtime validates plugin results before recording them. A conflicting `passed` value or a
plugin returning `SKIPPED` fails the table at reconciliation and preserves the complete manifest.
A valid `FAILED` result is recorded before the table stops. Evidence, normalized rule rows and
the audit event are persisted in one transaction.

Checkpoint SQL matches the execution key and batch reference exactly, including case and length,
before accepting a commit or replay. For a new commit it requires a passing schema result and
a passing or warning quality result when those checks are enabled. Both checkpoint commit and
successful table completion require `passed = 1` and check the reconciliation status against the frozen
`execution_spec_json` for this table. With reconciliation enabled (the default for older specs),
only `PASSED` and `WARNING` qualify. With reconciliation explicitly disabled, only the
runtime-generated `SKIPPED` outcome qualifies.

<a id="control-bronze-reconciliation-rule-result"></a>

### control.source_to_bronze_reconciliation_rule_result

One reconciliation result per table execution and rule.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `pipeline_run_id` | `nvarchar(128)` | Required | `pipeline-001` | Shared identity of the explicit execution-group Run. |
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Identifies this table execution within the pipeline Run. |
| `rule_id` | `nvarchar(128)` | Required | `customer-id-not-null` | Stable rule identity, unique within its owner and rule family. |
| `passed` | `bit` | Required | `0` or `1` | Boolean comparison outcome; interpret alongside severity and aggregate status. |
| `expected_rows` | `bigint` | Nullable | Integer >= 0, or NULL | Expected count from bounded input evidence. |
| `actual_rows` | `bigint` | Nullable | Integer >= 0, or NULL | Observed count from bounded output evidence. |
| `detail` | `nvarchar(1024)` | Nullable | Bounded text, <= 1024 characters | Optional diagnostic summary; full stack traces remain in job logs. |
| `severity` | `nvarchar(16)` | Required | `CRITICAL`, `WARNING` | Impact classification from the frozen rule; see rule combinations below. |

```sql
PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id, rule_id)
FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
  REFERENCES control.source_to_bronze_reconciliation_result(pipeline_run_id, source_to_bronze_config_id)
```

<a id="control-source-cursor"></a>

### control.source_to_bronze_checkpoint

One committed position per incremental configuration. The row exists after the first successful commit.

| Column | SQL type | Meaning |
|---|---|---|
| `source_to_bronze_config_id` | `nvarchar(128)` | Primary key. |
| `cursor_schema_ref` | `nvarchar(128)` | Required position format chosen by the reader. |
| `cursor_payload` | `nvarchar(max)` | Required reader-owned JSON object. |
| `last_pipeline_run_id` | `nvarchar(128)` | Last committing run. With the configuration ID, references the table execution. |
| `row_version` | `bigint` | Starts at one and increments on each successful commit. |
| `updated_at` | `datetime2(6)` | UTC time of the latest commit. |

<a id="control-audit-event"></a>

### control.source_to_bronze_audit_event

One append-only bounded stage-evidence event.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `audit_event_id` | `bigint` | Required; generated identity | SQL IDENTITY(1,1) | Append-only surrogate audit identity; allocated by SQL. |
| `pipeline_run_id` | `nvarchar(128)` | Nullable | `pipeline-001`, or NULL | Shared pipeline Run identity for a table-specific event. |
| `source_to_bronze_config_id` | `nvarchar(128)` | Nullable | `producer-101`, or NULL | Configuration identity for a table-specific event; both identity fields are NULL for non-table events. |
| `event_type` | `nvarchar(128)` | Required | Bounded stage code | Current codes are listed after the dictionary. |
| `payload_hash` | `char(64)` | Required | 64 hexadecimal characters | SQL SHA-256 of the exact canonical payload. This is not the prefixed Python plan hash. |
| `event_at` | `datetime2(6)` | Required; default `SYSUTCDATETIME()` | UTC timestamp; default `SYSUTCDATETIME()` | Time the audit event was inserted with its evidence. |

```sql
PRIMARY KEY (audit_event_id)
FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
  REFERENCES control.source_to_bronze_run(pipeline_run_id, source_to_bronze_config_id)
```

<a id="control-bronze-schema-result"></a>

### control.source_to_bronze_schema_result

One schema-validation result per table execution.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `pipeline_run_id` | `nvarchar(128)` | Required | `pipeline-001` | Shared identity of the explicit execution-group Run. |
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Identifies this table execution within the pipeline Run. |
| `schema_ref` | `nvarchar(256)` | Required | `schema.crm_customer@1` | Logical schema identity matched against the frozen schema policy. |
| `status` | `nvarchar(32)` | Required | `PASSED`, `FAILED` | Schema validation outcome, persisted before DQ even when validation fails. |
| `actual_columns_json` | `nvarchar(max)` | Required | Array of schema-column objects | Observed source schema using name/data_type/nullable fields. |
| `detail` | `nvarchar(1024)` | Nullable | Bounded text, <= 1024 characters | Optional diagnostic summary; full stack traces remain in job logs. |
| `result_json` | `nvarchar(max)` | Required | Canonical versioned JSON object | Full typed result. Normalized columns are projections of this document; bounded evidence only. |
| `payload_hash` | `char(64)` | Required | 64 hexadecimal characters | SQL SHA-256 of the exact canonical payload. This is not the prefixed Python plan hash. |
| `recorded_at` | `datetime2(6)` | Required; default `SYSUTCDATETIME()` | UTC timestamp; default `SYSUTCDATETIME()` | Time evidence was first persisted; identical replay does not create a second evidence row. |

```sql
PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id)
FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
  REFERENCES control.source_to_bronze_run(pipeline_run_id, source_to_bronze_config_id)
CHECK (status IN (N'PASSED', N'FAILED'))
CHECK (ISJSON(result_json) = 1)
CHECK (ISJSON(actual_columns_json) = 1)
```

Current audit event types are `BRONZE_SCHEMA_RECORDED`, `BRONZE_QUALITY_RECORDED`,
`BRONZE_MANIFEST_RECORDED`, `BRONZE_RECONCILIATION_RECORDED` and
`BRONZE_RUN_TERMINAL`.

### Status values and meanings

The scope column distinguishes run lifecycle from component evidence. A value being valid for
one scope does not make it valid for another; the installed dictionaries specify each column's
allowed subset. For example, PARTIAL_FAILURE is a group outcome, not a Bronze table-run outcome.

| Value | Scope | Meaning |
|---|---|---|
| `PREPARED` | Pipeline/Bronze run | Configuration and execution IDs are ready for the first start. |
| `RUNNING` | Bronze run | The table has started and its terminal result is pending. |
| `SUCCEEDED` | Bronze/group outcome | All required work completed without warning outcomes. |
| `SUCCEEDED_WITH_WARNINGS` | Bronze/group outcome | Required work completed with non-blocking DQ or reconciliation warnings. |
| `DEFERRED` | Bronze/group outcome | A table skipped before execution, for example when a peer fails group preflight. A group is deferred when at least one table is deferred and none failed. |
| `FAILED` | Bronze outcome | This delivery failed at a recorded stage. |
| `PARTIAL_FAILURE` | Group outcome | At least one table failed. Peers may have succeeded, failed, or been deferred. |
| `PASSED` | Schema/DQ/reconciliation result | The evaluated checks passed. |
| `WARNING` | DQ/reconciliation result | A non-blocking rule failed. |
| `FAILED` | Schema/DQ/reconciliation result | Validation or a critical rule failed. |
| `PENDING` | Manifest | Publication is not yet proven complete. |
| `COMPLETE` | Manifest | Required publication evidence is present; reconciliation and cursor advancement still follow. |
| `FAILED` | Manifest | Publication failed; cursor advancement is prohibited. |

### Example related rows

These are projections of illustrative rows; the dictionaries above list every required column.

| Table | Identity | Related identity / selected values |
|---|---|---|
| metadata.execution_group | crm_daily | execution_group_name = CRM daily ingestion |
| metadata.source_to_bronze_config | producer-101 | group = crm_daily; source_ref = share.crm.customer |
| metadata.source_to_bronze_schema_policy | producer-101 | STRICT, schema.crm_customer@1 |
| metadata.source_to_bronze_dq_rule | producer-101, customer-id-not-null | not_null@1; CRITICAL; FAIL |
| metadata.source_to_bronze_reconciliation_rule | producer-101, source-target-count | row_count_balance@1; CRITICAL; FAIL |
| control.pipeline_run | pipeline-001 | group = crm_daily; PREPARED |
| control.source_to_bronze_run | pipeline-001, producer-101 | RUNNING; source = share.crm.customer; target = bronze.crm_customer_v1; read plan pinned at checkpoint_read_version = 3 |
| control.source_to_bronze_manifest | pipeline-001, producer-101 | COMPLETE; delta_version = 9 |
| control.source_to_bronze_checkpoint | producer-101 | last_pipeline_run_id = pipeline-001, row_version = 4 |
