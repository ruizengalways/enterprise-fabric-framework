# Source-to-Bronze control plane

The manager owns configuration reads, execution allocation, checkpoint state, manifests, evidence,
and outcomes. [Company control-plane mapping](../operations/CONTROL_PLANE_MAPPING.md) describes deployment
SQL overrides. [Bronze-to-Silver control plane](BRONZE_TO_SILVER_CONTROL_PLANE.md) owns Silver preparation.

## Clean database setup

1. Apply [001_source_to_bronze_metadata.sql](../../init/control_plane/001_source_to_bronze_metadata.sql).
2. Apply [002_source_to_bronze_control.sql](../../init/control_plane/002_source_to_bronze_control.sql).
3. Apply [003_bronze_schema_evidence.sql](../../init/control_plane/003_bronze_schema_evidence.sql).
4. Register configurations, their Bronze policies and optional rules in the deployment's metadata.
5. Run the [PostgreSQL Bronze entry point](../../examples/ingest_postgresql_to_bronze.py) and verify the
   [Fabric UAT checklist](../operations/FABRIC_UAT.md).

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
one short serializable SQL transaction. The resulting policies and switches are saved with the run. Company profiles
must supply these projections and the version-checked claim/advance operations. Drain existing
writers before switching a deployment to the single-writer profile.

## Prepared execution contract

`prepare_execution(configurations=..., execution_group_id=None, orchestration_context=None,
verbose=True, source_reader_names=None)` validates a mapping of
configuration IDs to typed `ProducerExecutionSpec` values. It checks reader names when supplied,
then uses the supplied selection and specs to allocate a fresh parent Run and its table rows in
one transaction. Each table row retains its prepared `execution_spec_json` for audit. The parent
records optional external lineage from `OrchestrationContext(orchestrator=..., run_id=...,
step_run_id=...)` in the [pipeline run columns](#control-pipeline-run). The public result
contains the context, one shared `pipeline_run_id` and a tuple of `PreparedBronzeExecution` values.
Existing callers can supply either or both of `fabric_pipeline_run_id` and `fabric_operation_id`
as an alternative to the context. The manager maps them to the corresponding fields for `fabric`.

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

## Python SQL operations

Bronze managers require `sql_statements_directory` at construction and load the immediate SQL
files from that directory. Pass the packaged `COMMON_SQL_STATEMENTS_DIRECTORY` or a complete
deployment-owned profile. Filename stems identify operations. The SQL execution layer binds
`:name` values, opens one connection per operation, returns detached projected rows, and commits
writes after successful execution and result collection. Ordered commands from
`write_list(statement, data)` share one transaction. Driver writes have no framework retry.
Company profiles alias columns to the semantic fields in the standard operation projections.

## Cursor and delivery invariants

- A pipeline outcome uses `pipeline_run_id`. A table execution and its evidence use
  `(pipeline_run_id, source_to_bronze_config_id)`.
- A table transitions from `PREPARED` to `RUNNING` once. The transition freezes the reader's
  `requires_checkpoint` capability. A retry allocates a fresh Run ID. The deployment serializes
  writers through the parent entry point.
- The first pinned plan identifies one batch and the observed checkpoint version. Identical plan
  and captured batch writes can be replayed. Conflicting content is rejected.
- Checkpoint lookup is read-only. An absent row means there is no committed position and the
  expected version is zero. The first successful commit inserts version one.
- Checkpoint commit looks up the stored candidate for the matching batch. Its manifest must be
  complete, and reconciliation must pass or be explicitly skipped. The SQL transaction compares
  the version, writes the position, and marks the execution's checkpoint committed.
- SQL validates batch identity and commit eligibility. Reader-specific position semantics belong
  to the selected reader. Snapshot runs skip checkpoint lookup and commit.
- After a completed append, later failures preserve known
  publication evidence. A fresh Run or repeated physical append can add duplicate rows.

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
| `read_mode` | `nvarchar(32)` | Required | `FULL`, `WATERMARK`, `CDC` | Mode interpreted by the configured reader. |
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
`local_mssql_watermark` both read `dbo.local_mssql_records`. Each has its own configuration ID,
capture policy and Bronze target. The watermark cursor belongs to `local_mssql_watermark`.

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

One registered configuration within one pipeline Run, including its claim time and outcome.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `pipeline_run_id` | `nvarchar(128)` | Required | `pipeline-001` | One identity allocated per explicit execution-group Run and reused by all its table executions. |
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Configuration identity; paired with pipeline_run_id to identify this table execution. |
| `source_ref` | `nvarchar(512)` | Required | `share.crm.customer` | Descriptive source reference from the prepared configuration. |
| `source_reader` | `nvarchar(128)` | Required | `partner_share` | Configured reader name selected during preparation, retained for audit. |
| `bronze_target` | `nvarchar(512)` | Required | `bronze.crm_customer_v1` | Descriptive append target from the prepared configuration. |
| `read_mode` | `nvarchar(32)` | Required | `FULL`, `WATERMARK`, `CDC` | Reader mode captured for audit. |
| `execution_spec_json` | `nvarchar(max)` | Required; valid JSON | Actual ProducerExecutionSpec | Validated table parameters retained for audit. |
| `status` | `nvarchar(32)` | Required | `PREPARED`, `RUNNING`; then Bronze outcome | Bronze outcomes: SUCCEEDED, SUCCEEDED_WITH_WARNINGS, DEFERRED, FAILED. |
| `requires_checkpoint` | `bit` | Nullable | `0` or `1` | Reader capability recorded when the run starts. |
| `batch_ref` | `nvarchar(72)` | Nullable | `batch://` followed by a SHA-256 digest | Identity of the run's pinned batch. |
| `read_plan_json` | `nvarchar(max)` | Nullable | JSON object | Canonical pinned reader plan. |
| `read_plan_hash` | `binary(32)` | Nullable | SHA-256 | Replay identity of the plan write. |
| `checkpoint_read_version` | `bigint` | Nullable | `0` or positive | Version used by the pinned plan. Zero for a snapshot or a missing checkpoint. |
| `captured_batch_hash` | `binary(32)` | Nullable | SHA-256 | Replay identity of the captured batch evidence. |
| `next_cursor_schema_ref` | `nvarchar(128)` | Nullable | `cursor.timestamp_watermark@1` | Format of the position proposed by an incremental reader. |
| `next_cursor_payload` | `nvarchar(max)` | Nullable | JSON object | Candidate position associated with the captured batch. |
| `result_json` | `nvarchar(max)` | Nullable | Canonical versioned JSON object | Full typed result. Normalized columns are projections of this document; bounded evidence only. |
| `result_payload_hash` | `char(64)` | Nullable | 64 hexadecimal characters | SQL SHA-256 of the exact persisted result payload, used to detect conflicting replay. |
| `checkpoint_committed` | `bit` | Required; default `(0)` | `0` or `1` | Set after a successful checkpoint commit for this batch. |
| `created_at` | `datetime2(6)` | Required; default `SYSUTCDATETIME()` | UTC timestamp; default `SYSUTCDATETIME()` | Time the run was prepared. |
| `claimed_at` | `datetime2(6)` | Nullable | UTC timestamp | Time the execution transitioned to `RUNNING`; nullable for unclaimed or historical executions. |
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
| `passed` | `bit` | Required | `0` or `1` | Whether reconciliation permits completion. `SKIPPED` is non-blocking. |
| `evidence_ref` | `nvarchar(1024)` | Nullable | `evidence://delivery-001` | Optional bounded reference to diagnostics; never business rows or credentials. |
| `result_json` | `nvarchar(max)` | Required | Canonical versioned JSON object | Full typed result. Normalized columns are projections of this document; bounded evidence only. |
| `payload_hash` | `char(64)` | Required | 64 hexadecimal characters | SQL SHA-256 of the exact canonical payload. This is not the prefixed Python plan hash. |
| `recorded_at` | `datetime2(6)` | Required; default `SYSUTCDATETIME()` | UTC timestamp; default `SYSUTCDATETIME()` | Time evidence was first persisted; identical replay does not create a second evidence row. |

```sql
PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id)
FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
  REFERENCES control.source_to_bronze_run(pipeline_run_id, source_to_bronze_config_id)
```

The runtime gates on critical failure. The cursor SQL batch additionally requires
`passed = 1`; callers must preserve the result contract rather than infer passed from a status
string. Evidence and its normalized rule rows/audit event are persisted in one transaction.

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
`BRONZE_RUN_TERMINAL`. The bundled audit table does not yet implement the wider
configuration-change/operator audit shape retained in the deferred contracts.

### Status values and meanings

The scope column distinguishes run lifecycle from component evidence. A value being valid for
one scope does not make it valid for another; the installed dictionaries specify each column's
allowed subset. For example, PARTIAL_FAILURE is a group outcome, not a Bronze table-run outcome.

| Value | Scope | Meaning |
|---|---|---|
| `PREPARED` | Pipeline/Bronze run | Current configuration and fresh identities have been prepared; execution has not claimed the Bronze run. |
| `RUNNING` | Bronze run | The execution has been claimed and its terminal result is pending. |
| `SUCCEEDED` | Bronze/group outcome | All required work completed without warning outcomes. |
| `SUCCEEDED_WITH_WARNINGS` | Bronze/group outcome | Required work completed with non-blocking DQ or reconciliation warnings. |
| `DEFERRED` | Bronze/group outcome | Execution is incomplete because ownership could not be claimed, or a group contains deferred work and no failure. |
| `FAILED` | Bronze outcome | This delivery failed at a recorded stage. |
| `PARTIAL_FAILURE` | Group outcome | At least one table failed; other tables were still attempted. This also covers a group where every table failed. |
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
| control.source_to_bronze_run | pipeline-001, producer-101 | RUNNING; source = share.crm.customer; target = bronze.crm_customer_v1; boundary captured at cursor row_version = 3 |
| control.source_to_bronze_manifest | pipeline-001, producer-101 | COMPLETE; delta_version = 9 |
| control.source_to_bronze_checkpoint | producer-101 | last_pipeline_run_id = pipeline-001, row_version = 4 |

## Deferred Bronze control metadata

These logical designs are outside the installed schema.

### Bronze reconciliation violations

**Status: deferred logical contract; no current SQL/runtime implementation.**

**Purpose:** Records one bounded source-to-publication reconciliation mismatch; it does not
quarantine or replace the source evidence.

| Column | Description |
|---|---|
| `bronze_run_id`, `rule_id`, `violation_id` | Required composite identity; `rule_id` resolves to the frozen Bronze reconciliation rule. |
| `expected_value`, `actual_value` | Optional canonical bounded comparison values. |
| `evidence_ref` | Optional detailed reconciliation evidence reference. |

```text
PRIMARY KEY (bronze_run_id, rule_id, violation_id)
FOREIGN KEY (bronze_run_id) REFERENCES control.source_to_bronze_run(bronze_run_id)
```

**Sample rows**

| bronze_run_id | rule_id | violation_id | expected_value | actual_value |
|---|---|---|---|---|
| `bronze_20260920_02` | `selected_matches_published` | `rv-001` | `1000` | `998` |
| `bronze_20260920_03` | `snapshot_manifest_matches` | `rv-002` | `12 files` | `11 files` |

### Deferred extensions to installed tables

The earlier specification also described additional fields on existing table families. The
following field dictionaries preserve that design context. Their names/values are logical design
examples, not supported additions to the installed tables above. Overlapping current fields use
the installed dictionary as their executable contract.

#### execution-group

Deferred additions to `metadata.execution_group` or its earlier logical projection.

| Column | Value | Description |
|---|---|---|
| `description` | CRM daily ingestion and ownership | Optional operational purpose and ownership notes; never parsed as executable configuration or a source selector. |
| `source_concurrency_key` | crm_provider | Optional logical provider-capacity key shared by groups that must observe one provider limit through bounded leases. |

#### Source to bronze configuration

Deferred additions to `metadata.source_to_bronze_config` or its earlier logical projection.

| Column | Value | Description |
|---|---|---|
| `source_profile_description` | CRM / dbo.Customer | Optional descriptive text; never executable source configuration and never contains credentials. |

Native Copy/Dataflow ingress and optional reader references were part of the earlier design;
the installed package-ingress configuration requires both reader and connection references.

#### Bronze policy

Deferred additions to `metadata.source_to_bronze_schema_policy` or its earlier logical projection.

| Column | Value | Description |
|---|---|---|
| `policy_schema_version` | 1 | Required positive version of the policy-field contract, independent of dataset contract version. |
| `source_fidelity` | **OBSERVATIONS** | Reader exposes observed source facts without a complete-state or change-feed guarantee. |
|  | **COMPLETE_STATE** | Reader exposes complete state for the declared source selection. |
|  | **ALL_CHANGES** | Reader exposes the declared source change history. |
|  | **IMMUTABLE_EVENTS** | Reader exposes immutable, independently identifiable events. |
| `record_identity_columns` | ["delivery_id", "customer_id"] | Required retained-record identity list used for replay and conflict checks. |
| `ordering_columns` | ["lsn", "event_id"] | Required source-position and tie-breaker list for deterministic ordering. |
| `source_operation_column` | operation | Optional retained source-action column; required when source operations are declared facts. |
| `source_boundary_ref` | frozen_watermark_upper@1 | Optional registered capability that selects and proves an extraction upper boundary. |
| `bootstrap_ref` | full_then_watermark@1 | Optional registered baseline/handoff capability; required for an initial baseline before incremental capture. |
| `content_hash_ref` | canonical_sha256@1 | Optional canonical comparison capability; required when content equality or conflict detection is selected. |
| `content_columns` | ["customer_id", "name", "modified_at"] | Optional compared business columns; excludes technical delivery columns. |
| `watermark_tie_breaker_columns` | ["change_id"] | Optional composite-cursor tie breakers; required when the watermark column is not unique. |
| `watermark_timezone` | UTC | Optional timezone for temporal boundaries; `NULL` for sequence or non-temporal cursors. |
| `watermark_lookback_seconds` | 7200 | Required non-negative temporal overlap; `0` does not move the committed cursor backwards. |
| `snapshot_identity_column` | capture_id | Optional delivery identity; required when a snapshot uses a source or provider token. |
| `snapshot_scope_columns` | ["region"] | Optional snapshot-scope keys; `[]` means the complete selection has one scope. |
| `snapshot_completeness_ref` | provider_snapshot_token@1 | Optional registered completeness-proof capability; required before `SNAPSHOT` publication completes. |
| `reader_options_schema_ref` | options.api_paging@1 | Optional versioned schema defining permitted connector-option names and types. |
| `reader_options` | {"page_size": 1000} | Optional validated bounded connector options; never credentials or executable code. |

#### Bronze DQ rules

Deferred additions to `metadata.source_to_bronze_dq_rule` or its earlier logical projection.

| Column | Value | Description |
|---|---|---|
| `reference_relation_ref` | bronze.customer_baseline | Optional declared comparison relation; required when the rule compares against a relation. |
| `reference_metric_ref` | source.selected_rows | Optional bounded evidence metric; required when the rule compares a recorded metric. |
| `comparison` | **EQ** | Equal-to comparison for threshold-based checks. |
|  | **GE** | Greater-than-or-equal comparison for threshold-based checks. |
|  | **LE** | Less-than-or-equal comparison for threshold-based checks. |
| `threshold` | 0 | Optional numeric threshold interpreted only by the registered rule capability. |

The earlier Bronze reconciliation-rule design uses the same reference_relation_ref,
reference_metric_ref, comparison and threshold fields. These comparison extensions are deferred
for both rule families; they are not parameters accepted by the current not_null@1 or
row_count_balance@1 implementations. Reconciliation failure actions remain FAIL/REPORT.

#### pipeline run

Deferred additions to `control.pipeline_run` or its earlier logical projection.

| Column | Value | Description |
|---|---|---|
| `environment_ref` | prod | Required deployment environment and Workspace-bound runtime scope. |
| `execution_request_id` | request_01 | Optional FK to the approved one-time operation that caused this invocation. |
| `plan_hash` | sha256:... | Required frozen identity of selected configs, policies, rules and bindings. |
| `requested_at` | 2026-09-18T10:00:00Z | Required planning acceptance time. |
| `started_at` | 2026-09-18T10:01:00Z | Optional execution start time; `NULL` before work begins. |
| `error_code` | SOURCE_UNAVAILABLE | Optional bounded terminal failure category; never a stack trace. |
| `evidence_ref` | evidence://run_01 | Optional bounded reference to detailed diagnostics. |

#### bronze run

Deferred additions to `control.source_to_bronze_run` or its earlier logical projection.

| Column | Value | Description |
|---|---|---|
| `execution_request_id` | request_01 | Optional FK to an approved one-time operation. |
| `bronze_target` | bronze.crm_customer_v1 | Required frozen Bronze target relation. |
| `source_boundary_ref` | boundary://crm/42 | Optional frozen source boundary required by bounded capture capabilities. |
| `started_at` | 2026-09-18T10:01:00Z | Optional start time; `NULL` until claimed. |
| `error_code` | SOURCE_UNAVAILABLE | Optional bounded failed-stage category. |
| `evidence_ref` | evidence://bronze_run_01 | Optional reference to Bronze manifest or detailed Delta evidence. |

#### Bronze manifests

Deferred additions to `control.source_to_bronze_manifest` or its earlier logical projection.

| Column | Value | Description |
|---|---|---|
| `source_to_bronze_config_id` | 101 | Required FK to the producer contract that owns the delivery. |
| `snapshot_identity_ref` | snapshot://crm/2026-09-18 | Optional provider or source snapshot identity; required when completeness depends on an external token. |
| `completed_at` | 2026-09-18T10:10:00Z | Required when `completion_state` is `COMPLETE`. |

#### Bronze DQ results

Deferred additions to `control.source_to_bronze_quality_rule_result` or its earlier logical projection.

| Column | Description |
|---|---|
| `delivery_id` | Optional FK to the delivery evaluated by the rule. |
| `metrics`, `evidence_ref` | Optional bounded typed metrics and Delta evidence reference. |

#### Bronze reconciliation results

Deferred additions to `control.source_to_bronze_reconciliation_result` or its earlier logical projection.

| Column | Description |
|---|---|
| `delivery_id` | Optional published delivery FK. |
| `metrics`, `evidence_ref` | Optional bounded reconciliation metrics and aggregate evidence reference. |

#### Source Cursor

Deferred additions to `control.source_to_bronze_checkpoint` or its earlier logical projection.

| Column | Value | Description |
|---|---|---|
| `source_boundary_ref` | boundary://crm/42 | Optional last proven source boundary; updated only after the related Bronze delivery is complete. |
| `last_bronze_delta_version` | 42 | Optional published Bronze Delta version associated with cursor advancement. |

#### audit event

Deferred additions to `control.source_to_bronze_audit_event` or its earlier logical projection.

| Column | Value | Description |
|---|---|---|
| `actor_id` | worker_01 | Required actor or service identity that caused or reported the event. |
| `occurred_at` | 2026-09-18T10:10:00Z | Required event time supplied by the recording boundary. |
| `config_ref` | source.crm_customer:1 | Optional producer or consumer configuration for a metadata-scoped event. |
| `run_id` | run_01 | Optional generic run identity when a specific run column is not used. |
| `pipeline_run_id` | run_01 | Optional FK to the parent pipeline invocation. |
| `silver_run_id` | silver_run_01 | Optional FK to the associated consumer execution. |
| `execution_request_id` | request_01 | Optional FK to the associated governed request. |
| `attempt_id` | attempt_01 | Optional stable callback-attempt identity shared by its started and terminal events. |
| `owner_id` | worker_01 | Optional lease or fencing owner that held execution ownership. |
| `fencing_token` | 42 | Optional ownership proof used by a protected transition. |
| `target_commit_ref` | delta://silver/customer#42 | Optional target Delta commit evidence; identifies a mutation without duplicating metrics. |
| `error_code` | TARGET_WRITE_FAILED | Optional bounded error category; detailed stack traces remain in execution evidence. |
| `evidence_ref` | evidence://event_01 | Optional bounded diagnostics, reconciliation or outcome evidence reference. |
