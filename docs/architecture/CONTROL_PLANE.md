---
id: architecture.control-plane
status: current
source_of_truth_for:
  - control-plane-table-catalog
  - default-sql-columns-and-values
  - prepared-executions-and-runtime-state
  - control-plane-sql-operations
  - deferred-silver-control-contracts
last_reviewed: 2026-10-07
---

# Control plane

This is the canonical control-plane data dictionary and default database contract. Use it when
building the framework control plane in a fresh database. It defines the standard tables,
columns, values, identities, relationships and public operations; company mappings do not replace
this contract. Company-specific tables, Python mapping constants and manager subclasses belong in
[Company control-plane mapping](../operations/CONTROL_PLANE_MAPPING.md).

The installed Source-to-Bronze slice contains **19 tables: 5 metadata and 14 runtime/audit tables**.
Silver preparation optionally adds **3 tables** through `003_silver_preparation.sql`;
Silver data processing remains unimplemented. The earlier wider design is retained below as
explicitly **deferred** contracts for Silver execution, advanced capture and governed operations. Those sections are not additional tables to create for
the current release and do not advertise executable capabilities.

## Clean database setup

1. Apply [001_source_to_bronze.sql](../../sql/control_plane/001_source_to_bronze.sql).
2. Apply [002_bronze_schema_evidence.sql](../../sql/control_plane/002_bronze_schema_evidence.sql).
   Both are required by the current default SQL manager. They create the metadata/control schemas,
  tables documented here; they do not create procedures, provision a database or create Fabric
  items. These scripts are DDL-only.
3. Register execution groups and producer configurations through the deployment's Python metadata
  adapter using bound DML; metadata provisioning remains deployment-owned.
4. Invoke the [example launcher](../../examples/ingest_delta_sharing_execution_group_to_bronze.py)
  with an execution-group ID, worker ID, and runtime bindings. The manager prepares and runs a fresh context. Perform the [Fabric UAT checks](../operations/FABRIC_UAT.md).

These clean-install scripts do not provide an upgrade path for unreleased development schemas and
do not supply metadata provisioning, deployment role permissions, or a schedule. Previously created development databases are unsupported; use a fresh database
for this schema. Each explicit Run reads current enabled configuration and gets one fresh
`pipeline_run_id`. Each configured table execution is identified by
`(pipeline_run_id, source_to_bronze_config_id)`; retries reuse that returned prepared context. A
subsequent Run gets a fresh pipeline ID and may append overlapping rows. Configuration snapshots are
optional diagnostics only. Source credentials are supplied by runtime bindings, never by metadata
or execution context.

For Silver preparation, additionally apply
[003_silver_preparation.sql](../../sql/control_plane/003_silver_preparation.sql) and register
Silver configurations and optional dependency rows. The
[Silver example](../../examples/prepare_bronze_to_silver_execution_group.py) prepares executions
only; it does not refresh Silver data.

<a id="bronze-execution-selection"></a>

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
optional ID filter. Allocation atomically rechecks selected configurations' enabled state and,
when specified, their group membership. A group's enabled state is checked only for group selections.

Direct-ID Run rows and returned `PreparedExecutionGroup` have `execution_group_id=None`.
`metadata.source_to_bronze_config.execution_group_id` and `control.pipeline_run.execution_group_id`
are nullable FKs; existing non-null assignments must still reference a group. No synthetic or
ad-hoc group row is created. All selected tables share one fresh `pipeline_run_id`, including
when they belong to different groups. Silver group selection is unchanged.

The clean-install schema still provides its group table for teams that use it. Teams with different
or absent group tables supply company SQL read/allocation mappings or a manager subclass; no
framework group table is required by the storage-independent manager API.

## Explicit configuration preparation

`prepare_execution(configurations=..., execution_group_id=None, config_source="inline", ...)`
accepts a nonempty ID-to-spec mapping (typed `ProducerExecutionSpec` values or equivalent dicts).
It validates the supplied parameters and registered reader names before allocating state; it does
not invoke configuration loading. All references must fit default SQL storage sizes. The
`config_source` is `control_table` when the launcher explicitly loaded parameters, or `inline`
when the caller supplied them. Inline mode cannot supply a group selection.

Control-table allocation rechecks enabled IDs/group membership. Inline allocation inserts exactly
the supplied executions without reading or creating metadata configurations. Previously
unregistered IDs are supported: runtime execution/cursor rows no longer require a metadata FK.
Their pipeline, composite execution, evidence and cursor-last-execution FKs remain enforced.
Manual IDs must be stable for cursor ownership; use separate development IDs/targets to avoid
sharing production progress accidentally. Silver dependency metadata still references registered
producer configurations; this change does not add ephemeral Silver dependency configuration.

Every execution stores its actual `execution_spec_json` for audit. Parent Runs record
`config_source`. `save_snapshot=False` disables only the optional parent diagnostic snapshot;
actual per-table parameters remain recorded. Neither field is read to execute/replay a saved plan.
No inline parameters or registered metadata are automatically merged or written back to metadata.
The launcher source switch and Python development profile are specified in Source-to-Bronze pipeline.

## Boundary

The manager inheritance is one linear, phase-specific chain:
`ControlPlaneManager -> BronzeControlPlaneManager -> SqlBronzeControlPlaneManager`.
`ControlPlaneManager` owns storage-independent responsibilities and optional schema, quality, and
reconciliation evidence hooks. `BronzeControlPlaneManager` owns Bronze preparation, lifecycle
contracts, persistence and metadata policies, and result handling. The SQL implementation owns
Bronze statements, row mapping, payload construction, and persistence decisions. `SqlExecutor` is
a standalone DB-API component composed into the SQL Bronze manager; it owns binding, queries,
transactions, result collection, and cleanup and is not a control manager. The connector continues
to own physical connection creation.

The controlled single-table path is `ProducerExecutionGroupRunner.run_execution(execution, worker_id=...)`.
`ProducerRuntime.run` receives explicit source boundary, optional metadata/check callback and data
components; it never calls a manager. The prepared child owns
the pipeline/configuration identity and execution spec; the worker ID is only the attempt identity.
Targeted and group execution use this same method.

`BronzePersistencePolicy` controls post-run diagnostic persistence. The default policy stores
schema, quality, reconciliation, and terminal evidence in detail. Its `minimal()` profile omits
those optional diagnostic writes and strips component evidence from the stored terminal summary;
the complete result returned by `ProducerRuntime` is unchanged. This policy does not disable
pipeline/configuration identity, source-boundary protection, manifest evidence, or reconciliation
evidence. Cursor state is required for WATERMARK advancement. Cursor leases are enabled by default but
may be explicitly disabled by a project with external mutual exclusion.

Only a manager reads or changes control-plane state. Readers, validators, evaluators and writers
never receive control-plane connections. Business rows remain in Spark/Delta. Evaluators return
bounded typed results; schema or quality failures stop publication independently of persistence.
The result handler runs after lease cleanup, so an optional evidence-routing failure is logged and
does not rewrite the producer's execution outcome. Cursor advancement remains correctness-critical:
the default SQL adapter persists reconciliation evidence as part of that operation because its
cursor SQL batch requires a successful persisted result.

## Table catalog

These names are the exact installed names. DDL owns executable SQL types and constraints; the
dictionary below explains their meaning. New columns or changed allowed values must update the
DDL/model and this canonical section together.

| Table | Grain / purpose |
|---|---|
| [`metadata.execution_group`](#metadata-execution-group) | One logical selection group for fresh execution preparation. |
| [`metadata.source_to_bronze_config`](#metadata-source-to-bronze-config) | One independent producer dataset/contract version. |
| [`metadata.bronze_policy`](#metadata-bronze-policy) | One schema/capture/publication policy per producer. |
| [`metadata.bronze_dq_rule`](#metadata-bronze-dq-rule) | One DQ rule per producer and stable rule ID. |
| [`metadata.bronze_reconciliation_rule`](#metadata-bronze-reconciliation-rule) | One reconciliation rule per producer and stable rule ID. |
| [`control.pipeline_run`](#control-pipeline-run) | One prepared execution-group invocation. |
| [`control.bronze_run`](#control-bronze-run) | One table execution per pipeline Run and source configuration. |
| [`control.bronze_manifest`](#control-bronze-manifest) | One publication manifest per composite table-execution key. |
| [`control.bronze_run_attempt`](#control-bronze-run-attempt) | One terminal/claim record per composite key and worker. |
| [`control.pipeline_run_attempt`](#control-pipeline-run-attempt) | One aggregate result per pipeline run and worker. |
| [`control.bronze_quality_result`](#control-bronze-quality-result) | One aggregate DQ result per table execution. |
| [`control.bronze_quality_rule_result`](#control-bronze-quality-rule-result) | One DQ result per table execution and rule. |
| [`control.bronze_quality_violation_ref`](#control-bronze-quality-violation-ref) | One bounded violation per table execution and violation ID. |
| [`control.bronze_reconciliation_result`](#control-bronze-reconciliation-result) | One aggregate reconciliation result per table execution. |
| [`control.bronze_reconciliation_rule_result`](#control-bronze-reconciliation-rule-result) | One reconciliation result per table execution and rule. |
| [`control.source_cursor`](#control-source-cursor) | One committed producer cursor per configuration. |
| [`control.lease`](#control-lease) | One persistent fencing record per coordination resource. |
| [`control.audit_event`](#control-audit-event) | One append-only bounded stage-evidence event. |
| [`control.bronze_schema_result`](#control-bronze-schema-result) | One schema-validation result per table execution. |

### Entity relationships

```mermaid
erDiagram
    EXECUTION_GROUP ||--o{ SOURCE_CONFIG : groups
    EXECUTION_GROUP ||--o{ PIPELINE_RUN : prepares
    SOURCE_CONFIG ||--o| BRONZE_POLICY : configures
    SOURCE_CONFIG ||--o{ BRONZE_DQ_RULE : checks
    SOURCE_CONFIG ||--o{ BRONZE_RECON_RULE : reconciles
    SOURCE_CONFIG ||--o{ BRONZE_RUN : prepares
    SOURCE_CONFIG ||--o| SOURCE_CURSOR : advances
    PIPELINE_RUN ||--o{ BRONZE_RUN : contains
    PIPELINE_RUN ||--o{ PIPELINE_ATTEMPT : attempts
    BRONZE_RUN ||--o{ BRONZE_ATTEMPT : attempts
    BRONZE_RUN ||--o| BRONZE_MANIFEST : publishes
    BRONZE_RUN ||--o| SCHEMA_RESULT : validates
    BRONZE_RUN ||--o| QUALITY_RESULT : evaluates
    QUALITY_RESULT ||--o{ QUALITY_RULE_RESULT : contains
    QUALITY_RESULT ||--o{ QUALITY_VIOLATION_REF : references
    BRONZE_RUN ||--o| RECON_RESULT : reconciles
    RECON_RESULT ||--o{ RECON_RULE_RESULT : contains
```

Diagram labels abbreviate the physical names in the catalog. A table execution is identified by
`(pipeline_run_id, source_to_bronze_config_id)`; source/target table names are descriptive values,
not keys. Bounded evidence and attempt rows carry that same composite identity.

## Installed table dictionary

`Required` describes SQL nullability. `Nullable` allows SQL NULL, which is distinct from an empty
JSON array/object or numeric zero. Semantic value restrictions also come from public Python
contracts and procedures; not every restriction has a SQL CHECK. Timestamps are UTC. SQL bit
values are 0/1; serialized typed booleans use false/true. Unless stated otherwise, NOT NULL fields
have no SQL default. Examples identify shape and relationships, not production seed values.

SQL `payload_hash` fields hash the exact canonical text as SQL nvarchar bytes. Do not compare these
replay hashes with hashes over normalized fields or optional configuration snapshots.

<a id="metadata-execution-group"></a>

### metadata.execution_group

One logical selection group for fresh execution preparation.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `execution_group_id` | `nvarchar(128)` | Required | `crm_daily` | Stable logical group identifier. Fabric owns schedules and triggers. |
| `group_name` | `nvarchar(256)` | Required | `CRM daily ingestion` | Operator-facing group name. |
| `enabled` | `bit` | Required; default `(1)` | `0` or `1`; default `1` | Selects the group for fresh preparation. Disabling it does not cancel already prepared contexts. |
| `updated_at` | `datetime2(6)` | Required; default `SYSUTCDATETIME()` | UTC timestamp | Time the metadata or coordination row was last changed. |

```sql
PRIMARY KEY (execution_group_id)
```

<a id="metadata-source-to-bronze-config"></a>

<a id="source-to-bronze-configuration"></a>

### metadata.source_to_bronze_config

One independent producer dataset/contract version.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Opaque producer configuration identity; owns its policy, rules, deliveries and cursor. |
| `execution_group_id` | `nvarchar(128)` | Nullable | `crm_daily` or NULL | Optional named selection group; direct configuration-ID runs do not require one. |
| `dataset_id` | `nvarchar(256)` | Required | `crm_customer` | Logical producer dataset identity; unique together with contract_version. |
| `contract_version` | `int` | Required | Positive integer; e.g. `1` | Version of the retained-fact contract; not the JSON schema version. |
| `source_reader_name` | `nvarchar(128)` | Required | `crm_jdbc`, `partner_share` | Exact name of an already configured reader in the deployment mapping; starts with a letter, followed by letters, digits, underscores, dots or hyphens. No implicit type/version parsing. |
| `bronze_writer_ref` | `nvarchar(128)` | Required | `delta_event_log@1`, `delta_snapshot@1` | Must agree with the Bronze representation in the policy. |
| `source_object_ref` | `nvarchar(512)` | Required | `share.crm.customer` | Source table identifier. JDBC requires a dotted identifier; arbitrary queries are unsupported. |
| `bronze_relation_ref` | `nvarchar(512)` | Required | `bronze.crm_customer_v1` | Append-only Delta destination relation; it does not name a SQL business-data table. |
| `capture_mode` | `nvarchar(32)` | Required | `FULL`, `WATERMARK` | Complete selection or inclusive-lower/exclusive-upper extraction range. CDC is deferred. |
| `capture_method_ref` | `nvarchar(128)` | Required | `full@1`, `watermark@1`, or a released company reference | Selects the algorithm through the capture-method resolver; built-in references must match capture_mode. No implicit fallback. |
| `enabled` | `bit` | Required; default `(1)` | `0` or `1`; default `1` | Selects this configuration for fresh preparation. Disabling it does not cancel already prepared contexts. |
| `updated_at` | `datetime2(6)` | Required; default `SYSUTCDATETIME()` | UTC timestamp | Time the metadata or coordination row was last changed. |

```sql
PRIMARY KEY (source_to_bronze_config_id)
FOREIGN KEY (execution_group_id) REFERENCES metadata.execution_group(execution_group_id)
UNIQUE (dataset_id, contract_version)
CHECK (capture_mode IN (N'FULL', N'WATERMARK'))
```

All currently executable producers are bounded; no producer checkpoint column exists in this
schema. Future Silver consumers own distinct targets and checkpoints as specified under
[Bronze-to-Silver configuration](#bronze-to-silver-configuration). Metadata edits affect future
preparations only. Source and writer references are independent selections; changing one does not select
the other automatically.

<a id="metadata-bronze-policy"></a>

### metadata.bronze_policy

One schema/capture/publication policy per producer.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Opaque producer configuration identity; owns its policy, rules, deliveries and cursor. |
| `bronze_representation` | `nvarchar(32)` | Required | `EVENT_LOG`, `SNAPSHOT` | Append-only events/observations or append-only snapshot deliveries. |
| `schema_ref` | `nvarchar(256)` | Required | `schema.crm_customer@1` | Logical schema identity matched against the prepared schema policy. |
| `schema_mode` | `nvarchar(32)` | Required | `STRICT`, `ADDITIVE_NULLABLE` | Exact expected schema, or compatible declared columns plus additional nullable source columns. |
| `schema_columns_json` | `nvarchar(max)` | Required | Array of schema-column objects | Objects use `name`, `data_type`, `nullable` and schema_version (default 1); see nested contracts. |
| `watermark_column` | `nvarchar(256)` | Nullable | `modified_at`, or NULL | Required in a WATERMARK execution spec; NULL for FULL. |
| `watermark_initial_value` | `nvarchar(64)` | Nullable | `2026-09-01T00:00:00Z` | Initial timestamp baseline with an explicit timezone; required for a prepared WATERMARK configuration; NULL for FULL. |
| `watermark_lookback_seconds` | `int` | Required, default 0 | `7200` | Non-negative timestamp overlap; zero for FULL. |

```sql
PRIMARY KEY (source_to_bronze_config_id)
FOREIGN KEY (source_to_bronze_config_id) REFERENCES metadata.source_to_bronze_config(source_to_bronze_config_id)
CHECK ( bronze_representation IN (N'EVENT_LOG', N'SNAPSHOT') )
CHECK ( schema_mode IN (N'STRICT', N'ADDITIVE_NULLABLE') )
CHECK (ISJSON(schema_columns_json) = 1)
```

`load_configurations` loads this policy and enabled rule lists in control-table mode. Omitted/empty rule
arrays represent an empty family. Policy changes do not rewrite already prepared contexts or
retained Bronze data. A switch back to STRICT must name the approved schema to enforce.
Schema evolution semantics remain in [Schema management](../components/schema-management.md).

<a id="metadata-bronze-dq-rule"></a>

### metadata.bronze_dq_rule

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

### metadata.bronze_reconciliation_rule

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
| `execution_group_id` | `nvarchar(128)` | Nullable | `crm_daily` or NULL | Optional named selection group; direct configuration-ID runs do not require one. |
| `config_source` | `nvarchar(32)` | Required; default control_table | `control_table`, `inline` | Audit origin of supplied parameters; also used by allocation eligibility checks. |
| `status` | `nvarchar(32)` | Required | `PREPARED`; then group outcome | Group outcomes: SUCCEEDED, SUCCEEDED_WITH_WARNINGS, DEFERRED, PARTIAL_FAILURE. The current group runner does not write a RUNNING transition. |
| `configuration_snapshot_json` | `nvarchar(max)` | Nullable | Versioned JSON snapshot or NULL | Optional diagnostic snapshot. Runtime never reads it; NULL does not affect execution. |
| `result_json` | `nvarchar(max)` | Nullable | Canonical versioned JSON object | Full typed result. Normalized columns are projections of this document; bounded evidence only. |
| `result_payload_hash` | `char(64)` | Nullable | 64 hexadecimal characters | SQL SHA-256 of the exact persisted result payload, used to detect conflicting replay. |
| `created_at` | `datetime2(6)` | Required; default `SYSUTCDATETIME()` | UTC timestamp; default `SYSUTCDATETIME()` | Time the execution group was prepared. |
| `completed_at` | `datetime2(6)` | Nullable | UTC timestamp | Terminal evidence time; nullable before completion. `DEFERRED` run rows retain NULL. |

```sql
PRIMARY KEY (pipeline_run_id)
FOREIGN KEY (execution_group_id) REFERENCES metadata.execution_group(execution_group_id)
```

<a id="control-bronze-run"></a>

### control.bronze_run

One table execution from registered metadata or explicit inline parameters within one pipeline Run;
worker attempts are separate. Its configuration ID need not exist in metadata.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `pipeline_run_id` | `nvarchar(128)` | Required | `pipeline-001` | One identity allocated per explicit execution-group Run and reused by all its table executions. |
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Configuration identity; paired with pipeline_run_id to identify this table execution. |
| `source_object_ref` | `nvarchar(512)` | Required | `share.crm.customer` | Descriptive source reference from the prepared configuration. |
| `bronze_relation_ref` | `nvarchar(512)` | Required | `bronze.crm_customer_v1` | Descriptive append target from the prepared configuration. |
| `source_reader_name` | `nvarchar(128)` | Required | `partner_share` | Configured reader name selected during preparation, retained even when snapshots are disabled. |
| `capture_mode` | `nvarchar(32)` | Required | `FULL`, `WATERMARK` | Controls whether this execution requires cursor leasing and advancement. |
| `capture_method_ref` | `nvarchar(128)` | Required | `watermark@1` | Capture algorithm selected during preparation, retained independently of optional configuration snapshots. |
| `execution_spec_json` | `nvarchar(max)` | Required; valid JSON | Actual ProducerExecutionSpec | Complete explicitly supplied table parameters for audit; retained when parent snapshots are disabled and never used for saved-plan execution. |
| `status` | `nvarchar(32)` | Required | `PREPARED`, `RUNNING`; then Bronze outcome | Bronze outcomes: SUCCEEDED, SUCCEEDED_WITH_WARNINGS, DEFERRED, FAILED. |
| `worker_id` | `nvarchar(256)` | Nullable | `fabric-attempt-001` | Worker-attempt identity. Public requests accept 1–80 characters even though SQL permits 256. |
| `source_boundary_json` | `nvarchar(max)` | Nullable | SourceBoundary JSON, or NULL | First provider-supported boundary recorded for the run; replay is accepted only for the captured cursor row version. |
| `source_boundary_payload_hash` | `char(64)` | Nullable | 64 hexadecimal characters, or NULL | Hash of the first source-boundary recording payload, including run identity. |
| `source_boundary_cursor_row_version` | `bigint` | Nullable | Captured WATERMARK cursor version, zero for FULL, or NULL when boundary version evidence is unavailable | WATERMARK row version loaded under lease when the boundary was first persisted. FULL has no cursor state and uses zero. |
| `result_json` | `nvarchar(max)` | Nullable | Canonical versioned JSON object | Full typed result. Normalized columns are projections of this document; bounded evidence only. |
| `result_payload_hash` | `char(64)` | Nullable | 64 hexadecimal characters | SQL SHA-256 of the exact persisted result payload, used to detect conflicting replay. |
| `cursor_lease_enabled` | `bit` | Required; default 1 | 0 or 1 | SQL manager policy audited at claim; disabling lease checks retains cursor version CAS. |
| `cursor_completed` | `bit` | Required; default `(0)` | `0`, `1`; default `0` | Set only after successful WATERMARK cursor advancement; FULL success does not require it. |
| `created_at` | `datetime2(6)` | Required; default `SYSUTCDATETIME()` | UTC timestamp; default `SYSUTCDATETIME()` | Time the run was prepared. |
| `completed_at` | `datetime2(6)` | Nullable | UTC timestamp | Terminal evidence time; nullable before completion. `DEFERRED` run rows retain NULL. |

```sql
PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id)
FOREIGN KEY (pipeline_run_id) REFERENCES control.pipeline_run(pipeline_run_id)
```

The composite key is stable across retries of one prepared context. A new worker is an attempt for
that same table execution; another configuration in the group has its own row under the shared
pipeline_run_id. A later explicit Run receives a fresh pipeline ID. There is no delivery ID,
per-table Bronze-run ID, transaction sequence, or append deduplication key. Historical sequence and
plan columns.

<a id="control-bronze-manifest"></a>

### control.bronze_manifest

One publication manifest per pipeline Run and source configuration.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `pipeline_run_id` | `nvarchar(128)` | Required | `pipeline-001` | Shared identity of the explicit execution-group Run. |
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Identifies this table execution within the pipeline Run. |
| `bronze_relation_ref` | `nvarchar(512)` | Required | `bronze.crm_customer_v1` | Append-only Delta destination relation; it does not name a SQL business-data table. |
| `completion_state` | `nvarchar(32)` | Required | `PENDING`, `COMPLETE`, `FAILED` | Current successful writers return COMPLETE; only complete publication can advance a cursor. |
| `source_boundary_ref` | `nvarchar(512)` | Required | `delta-sharing://share.crm.customer#17` | Evidence identity for the exact frozen source version and/or extraction range. |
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
  REFERENCES control.bronze_run(pipeline_run_id, source_to_bronze_config_id)
```

The manifest is recorded before reconciliation. A COMPLETE
manifest alone does not imply cursor completion or a successful terminal run.

<a id="control-bronze-run-attempt"></a>

### control.bronze_run_attempt

One terminal/claim record per table execution and worker.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `pipeline_run_id` | `nvarchar(128)` | Required | `pipeline-001` | Shared identity of the explicit execution-group Run. |
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Identifies this table execution within the pipeline Run. |
| `worker_id` | `nvarchar(256)` | Required | `fabric-attempt-001` | Worker-attempt identity. Public requests accept 1–80 characters even though SQL permits 256. |
| `status` | `nvarchar(32)` | Required | `RUNNING`; then Bronze outcome | Per-worker outcome: SUCCEEDED, SUCCEEDED_WITH_WARNINGS, DEFERRED, FAILED. |
| `result_json` | `nvarchar(max)` | Nullable | Canonical versioned JSON object | Full typed result. Normalized columns are projections of this document; bounded evidence only. |
| `result_payload_hash` | `char(64)` | Nullable | 64 hexadecimal characters | SQL SHA-256 of the exact persisted result payload, used to detect conflicting replay. |
| `claimed_at` | `datetime2(6)` | Required | UTC timestamp | Creation time for this worker attempt. |
| `completed_at` | `datetime2(6)` | Nullable | UTC timestamp | Time this attempt's terminal result was recorded, including a DEFERRED result; NULL before that result. |

```sql
PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id, worker_id)
FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
  REFERENCES control.bronze_run(pipeline_run_id, source_to_bronze_config_id)
```

<a id="control-pipeline-run-attempt"></a>

### control.pipeline_run_attempt

One aggregate result per pipeline run and worker.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `pipeline_run_id` | `nvarchar(128)` | Required | `pipeline-001` | Identity of one freshly prepared execution group; retained across worker retries. |
| `worker_id` | `nvarchar(256)` | Required | `fabric-attempt-001` | Worker-attempt identity. Public requests accept 1–80 characters even though SQL permits 256. |
| `status` | `nvarchar(32)` | Required | `SUCCEEDED`, `SUCCEEDED_WITH_WARNINGS`, `DEFERRED`, `PARTIAL_FAILURE` | Aggregate outcome for this worker attempt. |
| `result_json` | `nvarchar(max)` | Required | Canonical versioned JSON object | Full typed result. Normalized columns are projections of this document; bounded evidence only. |
| `result_payload_hash` | `char(64)` | Required | 64 hexadecimal characters | SQL SHA-256 of the exact persisted result payload, used to detect conflicting replay. |
| `completed_at` | `datetime2(6)` | Required | UTC timestamp | Time this aggregate attempt result was recorded, including a DEFERRED outcome. |

```sql
PRIMARY KEY (pipeline_run_id, worker_id)
FOREIGN KEY (pipeline_run_id) REFERENCES control.pipeline_run(pipeline_run_id)
```

<a id="control-bronze-quality-result"></a>

### control.bronze_quality_result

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
  REFERENCES control.bronze_run(pipeline_run_id, source_to_bronze_config_id)
```

<a id="control-bronze-quality-rule-result"></a>

### control.bronze_quality_rule_result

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
  REFERENCES control.bronze_quality_result(pipeline_run_id, source_to_bronze_config_id)
```

<a id="control-bronze-quality-violation-ref"></a>

### control.bronze_quality_violation_ref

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
  REFERENCES control.bronze_quality_result(pipeline_run_id, source_to_bronze_config_id)
```

The public result bounds violations to at most 100 references per run. There is no additional
FK to a rule-result row; rule identity comes from the frozen rule/result contract.

<a id="control-bronze-reconciliation-result"></a>

### control.bronze_reconciliation_result

One aggregate reconciliation result per table execution.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `pipeline_run_id` | `nvarchar(128)` | Required | `pipeline-001` | Shared identity of the explicit execution-group Run. |
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Identifies this table execution within the pipeline Run. |
| `status` | `nvarchar(32)` | Required | `PASSED`, `WARNING`, `FAILED` | Aggregate reconciliation outcome; FAILED blocks cursor advancement. |
| `passed` | `bit` | Required | `0` or `1` | Boolean comparison outcome; interpret alongside severity and aggregate status. |
| `evidence_ref` | `nvarchar(1024)` | Nullable | `evidence://delivery-001` | Optional bounded reference to diagnostics; never business rows or credentials. |
| `result_json` | `nvarchar(max)` | Required | Canonical versioned JSON object | Full typed result. Normalized columns are projections of this document; bounded evidence only. |
| `payload_hash` | `char(64)` | Required | 64 hexadecimal characters | SQL SHA-256 of the exact canonical payload. This is not the prefixed Python plan hash. |
| `recorded_at` | `datetime2(6)` | Required; default `SYSUTCDATETIME()` | UTC timestamp; default `SYSUTCDATETIME()` | Time evidence was first persisted; identical replay does not create a second evidence row. |

```sql
PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id)
FOREIGN KEY (pipeline_run_id, source_to_bronze_config_id)
  REFERENCES control.bronze_run(pipeline_run_id, source_to_bronze_config_id)
```

The runtime gates on critical failure. The cursor SQL batch additionally requires
`passed = 1`; callers must preserve the result contract rather than infer passed from a status
string. Evidence and its normalized rule rows/audit event are persisted in one transaction.

<a id="control-bronze-reconciliation-rule-result"></a>

### control.bronze_reconciliation_rule_result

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
  REFERENCES control.bronze_reconciliation_result(pipeline_run_id, source_to_bronze_config_id)
```

<a id="control-source-cursor"></a>

### control.source_cursor

One committed producer cursor per configuration.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `source_to_bronze_config_id` | `nvarchar(128)` | Required | `producer-101` | Opaque producer configuration identity; owns its policy, rules, deliveries and cursor. |
| `cursor_schema_ref` | `nvarchar(256)` | Required | `cursor.source_version@1` | Versioned schema identity for the producer cursor payload. |
| `cursor_payload` | `nvarchar(max)` | Required | `{"source_version":17,"watermark":null}` | Bounded producer progress; never a Silver or Spark streaming checkpoint. |
| `last_pipeline_run_id` | `nvarchar(128)` | Required | `pipeline-001` | Pipeline Run that last advanced this configuration's cursor. |
| `row_version` | `bigint` | Required | Positive integer after first advance | Compare-and-swap version; a prepared execution uses expected version zero when no cursor row exists. |
| `updated_at` | `datetime2(6)` | Required | UTC timestamp | Time the metadata or coordination row was last changed. |

```sql
PRIMARY KEY (source_to_bronze_config_id)
FOREIGN KEY (last_pipeline_run_id, source_to_bronze_config_id)
  REFERENCES control.bronze_run(pipeline_run_id, source_to_bronze_config_id)
CHECK (ISJSON(cursor_payload) = 1)
```

The default manager records `source_version` and `watermark` (the resolved upper bound) in
cursor_payload. WATERMARK executions load the cursor only after acquiring and validating its lease;
the captured row_version is associated with the source boundary and used for compare-and-swap
advancement. FULL executions do not read, lease, or advance cursor state. A WATERMARK mismatch fails
the transition rather than overwriting another run's progress. No Silver offsets belong here.

<a id="control-lease"></a>

### control.lease

One persistent fencing record per coordination resource.

| Column | SQL type | Required / default | Allowed values / example | Meaning |
|---|---|---|---|---|
| `resource_key` | `nvarchar(512)` | Required | `cursor:producer-101` | Unique coordination resource, including cursor/provider resources selected by the plan. |
| `lease_id` | `nvarchar(128)` | Required | Opaque generated UUID | Identity of the current lease acquisition. |
| `owner_run_id` | `nvarchar(128)` | Required | `pipeline-001` | Shared pipeline Run holding this resource lease; checked together with worker and fence. |
| `owner_id` | `nvarchar(256)` | Required | `fabric-attempt-001` | Worker identity holding this lease. |
| `fencing_token` | `bigint` | Required | Positive, monotonically increasing integer | Incremented on each acquisition, including reacquisition after release. |
| `expires_at` | `datetime2(6)` | Required | UTC timestamp | Expiry checked before protected transitions. Default SQL claims/renews for ten minutes. |
| `updated_at` | `datetime2(6)` | Required | UTC timestamp | Time the metadata or coordination row was last changed. |

```sql
PRIMARY KEY (resource_key)
```

Release expires a matching lease rather than deleting it, preserving fencing history. Claim,
renewal, validation and release use resource, lease ID, run, owner and fence together. The default
outer runner renews every 120 seconds, with synchronous checks before publication and cursor advance.

<a id="control-audit-event"></a>

### control.audit_event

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
  REFERENCES control.bronze_run(pipeline_run_id, source_to_bronze_config_id)
```

<a id="control-bronze-schema-result"></a>

### control.bronze_schema_result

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
  REFERENCES control.bronze_run(pipeline_run_id, source_to_bronze_config_id)
CHECK (status IN (N'PASSED', N'FAILED'))
CHECK (ISJSON(result_json) = 1)
CHECK (ISJSON(actual_columns_json) = 1)
```

Current audit event types are `BRONZE_SCHEMA_RECORDED`, `BRONZE_QUALITY_RECORDED`,
`BRONZE_MANIFEST_RECORDED`, `BRONZE_RECONCILIATION_RECORDED` and
`BRONZE_ATTEMPT_TERMINAL:<worker_id>`. The bundled audit table does not yet implement the wider
configuration-change/operator audit shape retained in the deferred contracts.

### Status values and meanings

The scope column distinguishes run lifecycle from component evidence. A value being valid for
one scope does not make it valid for another; the installed dictionaries specify each column's
allowed subset. For example, PARTIAL_FAILURE is a group outcome, not a Bronze table-run outcome.

| Value | Scope | Meaning |
|---|---|---|
| `PREPARED` | Pipeline/Bronze run | Current configuration and fresh identities have been prepared; execution has not claimed the Bronze run. |
| `RUNNING` | Bronze run/attempt | A worker has claimed the run and its required leases. |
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
| metadata.execution_group | crm_daily | group_name = CRM daily ingestion |
| metadata.source_to_bronze_config | producer-101 | group = crm_daily; dataset = crm_customer; contract_version = 1 |
| metadata.bronze_policy | producer-101 | EVENT_LOG; STRICT; schema.crm_customer@1 |
| metadata.bronze_dq_rule | producer-101, customer-id-not-null | not_null@1; CRITICAL; FAIL |
| metadata.bronze_reconciliation_rule | producer-101, source-target-count | row_count_balance@1; CRITICAL; FAIL |
| control.pipeline_run | pipeline-001 | group = crm_daily; PREPARED |
| control.bronze_run | pipeline-001, producer-101 | source = share.crm.customer; target = bronze.crm_customer_v1; boundary captured at cursor row_version = 3 |
| control.bronze_run_attempt | pipeline-001, producer-101, fabric-attempt-001 | RUNNING |
| control.bronze_manifest | pipeline-001, producer-101 | COMPLETE; delta_version = 9 |
| control.source_cursor | producer-101 | last_pipeline_run_id = pipeline-001; row_version = 4 |
| control.lease | cursor:producer-101 | owner_run_id = pipeline-001; owner_id = fabric-attempt-001 |

## Prepared execution contract

Editable metadata is desired configuration. `load_configurations` reads enabled parameters;
`BronzeControlPlaneManager.prepare_execution` receives explicit parameters and returns a `PreparedExecutionGroup` containing one fresh
`pipeline_run_id` plus a `PreparedBronzeExecution` for each configuration. Each child is keyed by
`(pipeline_run_id, source_to_bronze_config_id)` and contains a `ProducerExecutionSpec` with selected
configured reader names, writer references, capture configuration, schema/rules, and lease keys.
When `source_reader_names` is supplied, preparation validates all selected names against that set
before allocating persistent state. The standard launcher supplies this set from its dependencies.
Duplicate configuration IDs and mixed pipeline IDs are rejected. Cursor state is deliberately
absent from preparation; only WATERMARK reads it under the acquired cursor lease. FULL executions
use an empty cursor and no cursor lease. The public models live in
[`producer_api/contracts.py`](../../src/enterprise_fabric_framework/producer_api/contracts.py).

The returned context is the explicit input to the public runtime and group runner. Retrying the same
logical context reuses its identity and recorded source boundary. WATERMARK accepts that boundary
only if its captured cursor version still matches the current cursor loaded under lease; FULL has no
cursor version to compare. A later Run uses newly loaded or explicitly supplied parameters and allocates fresh logical identities. Every physical writer invocation is an ordinary
append and can duplicate rows, including a retry. Configuration snapshots are optional diagnostics
and are never loaded to execute a delivery; they do not enable commit metadata.

Capture policies calculate selections and readers obtain source metadata; their contracts and
timestamp boundary algorithm are specified in [Source-to-Bronze pipeline](SOURCE_TO_BRONZE_PIPELINE.md). WATERMARK loads the current cursor after
lease acquisition and stores the resolved boundary with that cursor's row version. FULL resolves
from an empty cursor and stores its boundary without cursor coordination. WATERMARK retries reject a
boundary when the currently leased cursor has a different version. This prevents a stale boundary
from being paired with a newer CAS version; it does not make the physical append idempotent or a
mutable JDBC source repeatable without provider isolation.

Prepared context contains no SQL, Python import paths, implementation class names, source credentials
or Spark DataFrames. Owner-local resolvers validate supported references before leases are claimed.
Reader objects and connection parameters remain in runtime dependencies; secret values are never
included in prepared context.

Public source-read, schema, quality, reconciliation, manifest, and terminal evidence use
`pipeline_run_id` and `source_to_bronze_config_id`. SQL persists that composite identity directly;
the complete result JSON preserves schema version, rule arrays, and bounded optional evidence not
represented by separate SQL columns. Quality evidence includes rule results and at most 100
violation references.

## Python SQL operations

`SqlBronzeControlPlaneManager` reads and writes the control tables directly with bound SQL
parameters; bootstrap scripts install no procedures. It loads current enabled configuration,
allocates fresh logical identities, and records boundaries/evidence, manifests, and run/group
outcomes. WATERMARK executions additionally claim/fence cursor leases, read the cursor under lease,
and advance it by compare-and-swap. FULL executions use no cursor lease or cursor read/advance.
Multi-command writes returned by `write_list(operation, data)` run in one executor transaction.
Override `write_list` to replace or append writes for a company's layout; override the corresponding
manager lifecycle method when its query or result projection differs. Bind values instead of
interpolating them. For a non-qmark DB-API paramstyle, inject a `SqlExecutor` subclass through
`sql_executor_factory` and override its `_bind_parameters` method. The executor obtains a fresh
connection for each operation, so the connection factory must support concurrent calls such as
lease renewal.

The cursor-advance payload has schema_version, pipeline_run_id, source_to_bronze_config_id,
delta_version, source_boundary_ref, cursor_schema_ref, cursor_payload,
expected_row_version, cursor_lease_enabled and leases. Each lease contains schema_version, resource_key, lease_id,
owner_run_id, owner_id, fencing_token and expires_at. The SQL manager builds these payloads from
typed runtime evidence and the cursor loaded by outer coordination; callers do not calculate new progress
independently of runtime state.

### Metadata and preparation boundary

Metadata provisioning is deployment-owned. A deployment's Python adapter writes its metadata with
bound SQL parameters; the framework does not bundle metadata CRUD or infer runtime state from those
tables. The SQL manager resolves current enabled configurations, policies, rules, lease keys and
identities into a prepared context. Preparation does not load cursor state or allocate a Delta
transaction sequence. WATERMARK coordination reads the cursor after claiming execution state and, when enabled,
validating its lease; FULL uses an empty cursor. Capture parameters belong to the prepared spec; connector-specific
source metadata is obtained by readers before the manager persists the boundary.

## Cursor, delivery, and lease invariants

- A prepared context is immutable for its retry; configuration edits affect only later preparations.
  An incomplete table execution keeps its boundary keyed by pipeline/configuration. WATERMARK binds
  it to the captured cursor row version; FULL does not coordinate through cursor state.
- Writers use ordinary append semantics with no `txnAppId` or `txnVersion`. Repeating a physical
  writer invocation may append duplicates. Optional opaque commit metadata and exact commit evidence
  provide association only, not deduplication.
- WATERMARK cursors advance only after complete publication and required reconciliation, with current
  lease fencing and the row version loaded under lease. FULL does not advance a cursor. Producer
  cursors never store Silver progress.
- If publication succeeds but manifest/audit persistence or a later stage fails, the result preserves
  known publication evidence and is not safe to retry as an exactly-once operation. Runtime does not
  issue a compensating append.
- Claims conflict with active owners and return DEFERRED. Stale owners cannot legitimately publish
  or advance progress. Released leases retain monotonically increasing fences.
- Identical evidence replay succeeds; changed evidence for the same identity is rejected.
  Normalized evidence and its audit record commit together where the procedure records an audit.
- Terminal table results are per (pipeline_run_id, source_to_bronze_config_id, worker_id), with a
  separate group result per (pipeline_run_id, worker_id). Error documents contain bounded
  code/stage/retryability/references.

These are the required adapter semantics. Current group execution attempts all stored run IDs;
there is no completed-run skip. The cursor SQL batch performs a single compare-and-swap
and has no already-completed-delivery replay branch. Therefore a repeated completed group, or a
retry after cursor advancement but before terminal recording, must not be advertised as a fully
implemented resume workflow. This document does not change that runtime behavior.

## Independent future Silver consumers

One producer can feed zero or more independently versioned Silver consumers:

```text
source_to_bronze_config producer-101 -> bronze.crm_customer_v1
  -> bronze_to_silver_config customer-v1 -> silver.customer_v1 + checkpoint-v1
  -> bronze_to_silver_config customer-v2 -> silver.customer_v2 + checkpoint-v2
```

Each consumer owns its own policy, rules, target, checkpoint and progress. The producer never
fans out Silver runs or stores Silver progress. Future checkpoint identities remain stable across
consumer runs; deletion is a separate permanent-decommissioning operation after scheduling and
query execution stop. See [Silver lifecycle](BRONZE_TO_SILVER_LIFE_CYCLE.md).

## Silver preparation and deferred table contracts

Silver configuration, dependency mapping and preparation audit are installed by optional script
003, as documented below. The remaining detailed logical designs preserve the intended wider
architecture and examples; they are **deferred and not installed by scripts 001/002/003**. Examples of capability names here do not mean a
current resolver supports them. Do not create tables from sections marked deferred. Silver execution, advanced capture and governed operations remain outside this release.
The current Python consumer models are scaffolding, not an implementation of this entire catalog.

| Silver preparation or deferred logical table | Purpose |
|---|---|
| metadata.bronze_to_silver_config | Implemented preparation; processing remains deferred. |
| metadata.bronze_to_silver_dependency | Implemented optional upstream execution dependencies. |
| metadata.silver_policy | Consumer schema, keys, ordering, delete/history/publication policy. |
| metadata.silver_dq_rule | Consumer-owned DQ rules. |
| metadata.silver_recon_rule | Consumer-owned reconciliation rules. |
| control.silver_run | Implemented preparation audit; processing remains deferred. |
| control.silver_manifest | Logical micro-batch publication and completion evidence. |
| control.silver_dq_results | Consumer rule outcomes. |
| control.silver_dq_violation | Bounded consumer violation references. |
| control.silver_recon_violation | Bounded consumer reconciliation mismatches. |
| control.silver_recon_results | Consumer reconciliation aggregate. |
| control.execution_request | Governed one-time recovery/rebuild operation. |
| control.bronze_recon_violation | Earlier detailed mismatch-reference design; current Bronze uses reconciliation rule-result rows. |

### Bronze-to-Silver configuration

**Status: implemented preparation contract; Silver data execution remains deferred.**

`metadata.bronze_to_silver_config` stores one enabled consumer configuration per dataset/version.
`BronzeToSilverConfig` holds its bounded preparation values. Input references are independent of
upstream execution dependencies: `bronze_relation_ref` can describe an externally managed S3
input without registering a framework producer. Preparation does not validate or read that input;
this does not advertise a built-in S3 reader or Silver writer.

| Column | Meaning |
|---|---|
| `bronze_to_silver_config_id` | Required `nvarchar(128)` primary key. |
| `execution_group_id` | Required FK to `metadata.execution_group`; enabled group selects enabled configurations. |
| `dataset_id`, `contract_version` | Required logical dataset and positive contract version; unique together. |
| `bronze_relation_ref` | Required input reference, up to 512 characters. |
| `silver_relation_ref` | Required unique target reference, up to 512 characters; differs from input. |
| `checkpoint_ref` | Required unique future consumer checkpoint reference, up to 512 characters. Preparation never opens it. |
| `load_strategy` | Required `APPEND`, `SCD1`, `SCD2`, or `REPLACE`; recorded only, not executed yet. |
| `enabled` | Required bit, default 1. Disabled configurations are excluded from future preparations. |

`metadata.bronze_to_silver_dependency` contains one row per required framework upstream task:

| Column | Meaning |
|---|---|
| `bronze_to_silver_config_id` | FK to the Silver configuration. |
| `source_to_bronze_config_id` | FK to the Bronze configuration. |

These fields form the composite primary key. A Silver configuration can require multiple Bronze
configurations. No dependency rows means no upstream execution check. Dependency rows do not
specify joins, input data boundaries, or business transformations.

`SilverControlPlaneManager` extends `ControlPlaneManager`; `SqlSilverControlPlaneManager` extends
only `SilverControlPlaneManager` and composes `SqlExecutor`. Its public interface is:

```python
prepare_execution(
    execution_group_id,
    upstream_bronze_run_id=None,
    ignore_dependencies=False,
    verbose=True,
    save_snapshot=True,
) -> PreparedSilverExecutionGroup
```

- Each preparation gets one fresh Silver `pipeline_run_id`, shared by its selected configurations.
- Dependencies require an explicit completed Bronze Run; a missing ID or nonexistent/unfinished
  Run raises before allocation. The manager never selects a latest Run implicitly.
- Within that Run, every required configuration must be `SUCCEEDED` or
  `SUCCEEDED_WITH_WARNINGS`. Failed, missing, deferred, or unconfirmed tasks block the consumer.
- A consumer is `READY` when all checks pass, otherwise `SKIPPED` with
  `blocked_dependency_ids`. Independent consumers continue to be prepared.
- `ignore_dependencies=True` bypasses the check while retaining the override and dependency
  identities in the returned preparation. A supplied upstream ID remains an audited reference
  and must exist to satisfy the SQL foreign key.
- Allocation atomically inserts a `PREPARED` row into shared `control.pipeline_run` and the
  per-configuration rows into `control.silver_run`. Optional diagnostic snapshots contain
  preparation values; disabling snapshots never disables dependency decision auditing.
- Preparation never executes business processing, advances producer cursors, or treats readiness
  as successful Silver publication. Its parent Run remains `PREPARED` with no completion time.
- `SilverSqlStatements` permits company SQL projections and allocation mapping without a resolver.

### Silver policy

**Status: deferred logical contract; no current SQL/runtime implementation.**

**Purpose:** Declares target schema, mutation, delete, history and snapshot-consumption policy;
scope: one Bronze-to-Silver configuration.

**Description:** Common identity, ordering, schema and delete settings serve several strategies;
SCD2 and snapshot publication use conditional fields instead of separate policy tables.

| Column | Value | Description |
|---|---|---|
| `bronze_to_silver_config_id` | 201 | Required PK/FK to the consumer configuration that owns this policy. |
| `policy_schema_version` | 1 | Required positive version of the policy-field contract, independent of dataset contract version. |
| `entity_key_columns` | ["customer_id"] | Optional ordered entity keys; required for keyed strategies such as `UPSERT`, `SCD1` and `SCD2`. |
| `event_identity_columns` | ["event_id"] | Optional APPEND event identity; required for append conflict and replay protection. |
| `ordering_columns` | ["source_version", "event_id"] | Required deterministic winner and ordering columns, including all tie breakers. |
| `content_hash_ref` | canonical_sha256@1 | Optional canonical comparison capability; required when change detection compares content. |
| `content_columns` | ["customer_id", "name"] | Optional business columns included in content equality. |
| `schema_ref` | schemas.customer@1 | Required expected Silver-schema identity for the consumer-facing contract. |
| `schema_columns` | [{"name":"customer_id","data_type":"bigint","nullable":false}] | Required typed schema used to validate projected target data. |
| `schema_mode` | **STRICT** | Only the declared target schema shape is accepted. |
| `source_operation_column` | operation | Optional supplied input action column. |
| `delete_operation_values` | ["D"] | Optional typed source action values interpreted as deletes by the registered capability. |
| `delete_marker_column` | is_deleted | Optional input marker used when a boolean or status represents deletion. |
| `delete_marker_values` | [true] | Optional typed marker values; values are not parsed from text. |
| `delete_action` | IGNORE | Declared delete facts do not mutate the target. |
|  | HARD_DELETE | Declared delete facts remove matching target entities. |
|  | SCD2_CLOSE | Declared delete facts close the active SCD2 interval. |
| `effective_time_column` | effective_at | Optional history time; required for strategies that maintain effective intervals. |
| `tracked_columns` | ["name", "status"] | Optional change-tracked columns that create a new history version. |
| `late_arrival_policy` | REJECT_AND_REBUILD | Late data is rejected and requires a governed rebuild to correct history. |
|  | CORRECT_WITHIN_WINDOW | Late data may correct history within `correction_window_seconds`. |
| `correction_window_seconds` | 604800 | Required non-negative correction window for `CORRECT_WITHIN_WINDOW`; otherwise `NULL`. |
| `snapshot_selection_ref` | latest_complete_snapshot@1 | Optional complete-snapshot selection capability; required for snapshot-diff consumers. |
| `snapshot_diff_apply_ref` | snapshot_diff_to_scd1@1 | Optional capability that converts snapshot differences to mutations. |
| `replace_publication_ref` | validated_stable_target@1 | Optional candidate-cutover capability; required for `REPLACE` publication. |

```text
PRIMARY KEY (bronze_to_silver_config_id)
FOREIGN KEY (bronze_to_silver_config_id) REFERENCES metadata.bronze_to_silver_config(bronze_to_silver_config_id)
```

`metadata.silver_policy` MUST use `STRICT`; `ADDITIVE_NULLABLE` is a Bronze-only source-schema
mode. A Silver schema change of any kind requires a new `bronze_to_silver_config` contract version
with its own target relation and checkpoint. The existing Silver version MUST NOT evolve in place.

**Sample rows**

| bronze_to_silver_config_id | entity_key_columns | ordering_columns | delete_action | schema_mode |
|---:|---|---|---|---|
| `201` | `[customer_id]` | `[modified_at, change_id]` | `IGNORE` | `STRICT` |
| `202` | `[country_code]` | `[]` | `IGNORE` | `STRICT` |

Delete values are typed arrays, not text that the executor guesses how to interpret. When using
both operation and marker evidence, the capability MUST declare precedence/conflict behavior.
Setting HARD_DELETE without supported delete facts MUST fail planning. Source operation columns in
the two stage policies may name the same field, but only Silver declares target delete behavior.

`ordering_columns` includes all required tie breakers; `effective_time_column` retains its distinct
history-interval role even when it is also an ordering column. Snapshot selection capabilities MUST
use complete, comparable declared scopes. REPLACE publication guards and APPEND conflict/replay
behavior remain those of the selected registered strategy.

### Silver DQ rules

**Status: deferred logical contract; no current SQL/runtime implementation.**

**Purpose:** Registers consumer-side data-quality checks; scope: one
Bronze-to-Silver configuration and its stable rule IDs.

**Description:** The consumer owns these checks independently of other Silver versions, even when
they consume the same Source-to-Bronze configuration.

| Column | Value | Description |
|---|---|---|
| `bronze_to_silver_config_id` | 201 | Required FK to the consumer configuration that owns this rule. |
| `rule_id` | customer_key_not_null | Required stable local rule ID, unique within its owning configuration. |
| `rule_ref` | not_null@1 | Required registered check capability and version. |
| `rule_order` | 10 | Required non-negative order within the registered execution phase. |
| `column_names` | ["customer_id"] | Optional validated input columns; required when the check operates on named columns. |
| `reference_relation_ref` | silver.customer_previous | Optional declared comparison relation; required when the rule compares against a relation. |
| `reference_metric_ref` | batch.accepted_rows | Optional bounded evidence metric; required when the rule compares a recorded metric. |
| `comparison` | **EQ**, **GE** or **LE** | Optional typed comparator required by threshold-based checks. |
| `threshold` | 0 | Optional numeric threshold interpreted only by the registered rule capability. |
| `severity` | **CRITICAL** | Required impact classification for a failed rule. `CRITICAL` can block its table delivery; `WARNING` records bounded evidence but does not block other tables. |
| `failure_action` | **FAIL** | Stops the governed operation when the rule fails. |
|  | **REPORT** | Records the failure without stopping when the rule contract permits it. |
|  | **QUARANTINE** | Diverts failing rows only for supported row-level quality checks. |

```text
PRIMARY KEY (bronze_to_silver_config_id, rule_id)
FOREIGN KEY (bronze_to_silver_config_id) REFERENCES metadata.bronze_to_silver_config(bronze_to_silver_config_id)
```

**Sample rows**

| bronze_to_silver_config_id | rule_id | rule_ref | column_names | failure_action |
|---:|---|---|---|---|
| `201` | `customer_key_not_null` | `not_null@1` | `[customer_id]` | `QUARANTINE` |
| `202` | `country_name_not_null` | `not_null@1` | `[country_name]` | `FAIL` |

### Silver reconciliation rules

**Status: deferred logical contract; no current SQL/runtime implementation.**

**Purpose:** Registers consumer-side Bronze-to-target evidence comparisons; scope: one
Bronze-to-Silver configuration and its stable rule IDs.

The table uses the same owner, stable `rule_id`, registered `rule_ref`, phase, ordering, severity and typed
comparison fields as Silver DQ rules. Its capability compares bounded Bronze input and target
mutation evidence. Its `failure_action` is only `FAIL` or `REPORT`; reconciliation never
quarantines records.

```text
PRIMARY KEY (bronze_to_silver_config_id, rule_id)
FOREIGN KEY (bronze_to_silver_config_id) REFERENCES metadata.bronze_to_silver_config(bronze_to_silver_config_id)
```

**Sample rows**

| bronze_to_silver_config_id | rule_id | rule_ref | reference_metric_ref | failure_action |
|---:|---|---|---|---|
| `201` | `accepted_matches_mutations` | `mutation_count_matches@1` | `batch.accepted_rows` | `FAIL` |
| `202` | `replace_count_matches_candidate` | `row_count_matches@1` | `candidate.accepted_rows` | `FAIL` |

### Silver run

**Status: implemented preparation audit only; processing/terminal lifecycle remains deferred.**

`control.silver_run` records the decision for each selected consumer:

| Column | Meaning |
|---|---|
| `pipeline_run_id` | FK to shared `control.pipeline_run`; fresh Silver invocation identity. |
| `bronze_to_silver_config_id` | FK to Silver configuration; together with Run ID forms the primary key. |
| `status` | `READY` or `SKIPPED`; neither denotes completed Silver processing. |
| `upstream_bronze_run_id` | Optional FK to the explicitly supplied parent Bronze Run. |
| `ignore_dependencies` | Required bit auditing the explicit check override. |
| `dependency_config_ids_json` | Required JSON array auditing all configured dependencies, even without snapshots. |
| `blocked_dependency_ids_json` | Required JSON array of missing/unsuccessful dependencies; empty when ready. |
| `created_at` | UTC preparation time. |

No per-table `silver_run_id`, processing leases, terminal results, or query execution state are
allocated by this preparation manager. Future execution contracts will extend this lifecycle
when the public Silver runtime is implemented.

### Silver manifests

**Status: deferred logical contract; no current SQL/runtime implementation.**

**Purpose:** Records Silver micro-batch effects, reconciliation and completion evidence; scope: one
query identity and micro-batch ID.

**Description:** Each row is the idempotent logical record for `(query_identity, batch_id)`, even when a batch is
retried. `COMMITTED` proves the target mutation effects; `COMPLETE` additionally proves all
required reconciliation and completion evidence.

| Column | Value | Description |
|---|---|---|
| `query_identity` | customer_v1_generation_1 | Required stable checkpoint-generation identity for one Silver query contract in the environment. |
| `batch_id` | 42 | Required non-negative Spark micro-batch ID, unique with `query_identity`. |
| `silver_run_id` | silver_run_01 | Optional FK to the completing run; `NULL` until the batch is `COMPLETE`. |
| `input_rows` | 1000 | Optional bounded count observed by the batch. |
| `accepted_rows` | 995 | Optional bounded count admitted to the mutation path. |
| `quarantined_rows` | 5 | Optional bounded count diverted by supported row-level quality handling. |
| `inserted_rows` | 700 | Optional target insertion operations, not distinct business entities. |
| `updated_rows` | 295 | Optional target update operations, not distinct business entities. |
| `deleted_rows` | 0 | Optional target deletion operations, not distinct business entities. |
| `target_commit_ref` | delta://silver/customer#42 | Optional committed-operation evidence; required before `COMPLETE` when a target mutation occurred. |
| `reconciliation_ref` | evidence://reconciliation/42 | Optional persisted reconciliation evidence; required before `COMPLETE` when reconciliation is selected. |
| `completion_state` | **PENDING** | Logical batch identity exists; effects are not yet proven. |
|  | **COMMITTED** | Target mutation effects are proven. |
|  | **COMPLETE** | Required reconciliation and completion evidence are proven. |
| `completed_at` | 2026-09-18T10:10:00Z | Required only when `completion_state` is `COMPLETE`. |

```text
PRIMARY KEY (query_identity, batch_id)
FOREIGN KEY (silver_run_id) REFERENCES control.silver_run(silver_run_id)
```

**Sample rows**

| query_identity | batch_id | silver_run_id | input_rows | accepted_rows | quarantined_rows | completion_state |
|---|---:|---|---:|---:|---:|---|
| `customer_v1_generation_1` | `42` | `silver_20260921_01` | `1,000` | `998` | `2` | `COMPLETE` |
| `country_v1_generation_1` | `7` | `silver_20260921_02` | `195` | `195` | `0` | `COMPLETE` |

### Silver DQ results

**Status: deferred logical contract; no current SQL/runtime implementation.**

**Purpose:** Records the bounded aggregate result of one Silver DQ rule for a run and optional
micro-batch. A rule result is idempotent for its run, rule and batch.

| Column | Description |
|---|---|
| `silver_run_id`, `rule_id`, `batch_id` | Required composite identity; `rule_id` resolves to the frozen Silver DQ rule. |
| `status`, `passed_rows`, `failed_rows` | Required outcome and optional bounded aggregate counts. |
| `metrics`, `evidence_ref` | Optional bounded typed metrics and Delta evidence reference. |

```text
PRIMARY KEY (silver_run_id, rule_id, batch_id)
FOREIGN KEY (silver_run_id) REFERENCES control.silver_run(silver_run_id)
```

**Sample rows**

| silver_run_id | rule_id | batch_id | status | passed_rows | failed_rows |
|---|---|---:|---|---:|---:|
| `silver_20260921_01` | `customer_key_not_null` | `42` | `FAILED` | `998` | `2` |
| `silver_20260921_02` | `country_name_not_null` | `7` | `PASSED` | `195` | `0` |

### Silver DQ violations

**Status: deferred logical contract; no current SQL/runtime implementation.**

**Purpose:** Records a bounded reference to one row-level Silver DQ failure, including a row
diverted by a supported `QUARANTINE` rule. Detailed rows remain in governed Delta evidence.

| Column | Description |
|---|---|
| `silver_run_id`, `rule_id`, `batch_id`, `violation_id` | Required composite retry-stable identity. |
| `record_identity_ref`, `violation_code` | Optional record identity reference and required registered failure reason. |
| `evidence_ref` | Optional reference to detailed governed evidence. |

```text
PRIMARY KEY (silver_run_id, rule_id, batch_id, violation_id)
FOREIGN KEY (silver_run_id, rule_id, batch_id) REFERENCES control.silver_dq_results(silver_run_id, rule_id, batch_id)
```

**Sample rows**

| silver_run_id | rule_id | batch_id | violation_id | violation_code |
|---|---|---:|---|---|
| `silver_20260921_01` | `customer_key_not_null` | `42` | `sv-001` | `NULL_VALUE` |
| `silver_20260921_01` | `customer_key_not_null` | `42` | `sv-002` | `NULL_VALUE` |

### Silver reconciliation violations

**Status: deferred logical contract; no current SQL/runtime implementation.**

**Purpose:** Records one bounded Bronze-input-to-target reconciliation mismatch; it cannot make a
target batch complete when a required reconciliation rule fails.

| Column | Description |
|---|---|
| `silver_run_id`, `rule_id`, `batch_id`, `violation_id` | Required composite identity; `rule_id` resolves to the frozen Silver reconciliation rule. |
| `expected_value`, `actual_value` | Optional canonical bounded comparison values. |
| `evidence_ref` | Optional detailed reconciliation evidence reference. |

```text
PRIMARY KEY (silver_run_id, rule_id, batch_id, violation_id)
FOREIGN KEY (silver_run_id) REFERENCES control.silver_run(silver_run_id)
```

**Sample rows**

| silver_run_id | rule_id | batch_id | violation_id | expected_value | actual_value |
|---|---|---:|---|---|---|
| `silver_20260920_01` | `accepted_matches_mutations` | `41` | `srv-001` | `998` | `997` |
| `silver_20260920_02` | `replace_count_matches_candidate` | `6` | `srv-002` | `195` | `194` |

### Silver reconciliation results

**Status: deferred logical contract; no current SQL/runtime implementation.**

**Purpose:** Records the aggregate outcome of Silver reconciliation processing per run and
micro-batch after target mutation and DQ processing.

| Column | Description |
|---|---|
| `silver_run_id`, `batch_id` | Required composite primary key. |
| `status` | `PENDING`, `PASSED` or `FAILED`. |
| `metrics`, `evidence_ref` | Optional bounded reconciliation metrics and aggregate evidence reference. |

```text
PRIMARY KEY (silver_run_id, batch_id)
FOREIGN KEY (silver_run_id) REFERENCES control.silver_run(silver_run_id)
```

**Sample rows**

| silver_run_id | batch_id | status | metrics | evidence_ref |
|---|---:|---|---|---|
| `silver_20260921_01` | `42` | `PASSED` | `{accepted_rows:998, mutations:998}` | `evidence://silver-recon/42` |
| `silver_20260921_02` | `7` | `PASSED` | `{candidate_rows:195, target_rows:195}` | `evidence://silver-recon/07` |

### Execution request

**Status: deferred logical contract; no current SQL/runtime implementation.**

**Purpose:** Governs one approved, claimable and terminal one-time operation; scope: one rebuild or
recovery request.

**Description:** The request freezes typed operation parameters and authorization evidence; it is
not durable dataset configuration and an approved request can be claimed only once.

| Column | Value | Description |
|---|---|---|
| `execution_request_id` | request_01 | Required immutable primary key supplied to a governed one-time operation. |
| `operation_type` | REBUILD | Required registered operation handler that selects typed validation and execution behavior. |
| `target_config_ref` | silver.customer:1 | Required logical producer or consumer configuration being operated on. |
| `target_dataset_id` | customer | Required logical dataset identity retained for review and evidence. |
| `contract_version` | 1 | Required positive target contract version. |
| `environment_ref` | prod | Required environment; the request cannot execute in another Workspace environment. |
| `plan_ref` | plan://request_01 | Required frozen operation plan containing approved typed parameters, source boundary and selection. |
| `artifact_ref` | framework@0.1.0 | Required approved framework or domain artifact identity. |
| `configuration_hash` | sha256:... | Required selected metadata and configuration hash; detects changes after approval. |
| `binding_hash` | sha256:... | Required resolved environment-binding hash; detects topology or connection changes after approval. |
| `requested_by` | operator@example.com | Required identity of the request creator. |
| `requested_at` | 2026-09-18T10:00:00Z | Required request creation time that starts its lifecycle. |
| `approved_by` | approver@example.com | Optional approver identity; required before `APPROVED` can transition to `CLAIMED`. |
| `approved_at` | 2026-09-18T10:05:00Z | Optional approval time; `NULL` until a decision is recorded. |
| `reason_ref` | INC-12345 | Required bounded reason or ticket reference. |
| `expires_at` | 2026-09-19T10:00:00Z | Required request or approval expiry time; expired requests cannot be claimed. |
| `status` | **PLANNED** | Typed plan is frozen but not yet approved. |
|  | **APPROVED** | Governed approval is recorded and the request is eligible for a single claim. |
|  | **CLAIMED** | One production worker or Pipeline has atomically claimed the request. |
|  | **RUNNING** | The claimed operation is executing. |
|  | **SUCCEEDED** | The operation completed successfully with terminal evidence. |
|  | **FAILED** | The operation ended unsuccessfully with terminal evidence. |
|  | **CANCELLED** | The operation was intentionally stopped. |
|  | **REJECTED** | Approval was denied. |
|  | **EXPIRED** | The request or approval expired before a valid claim completed. |
| `claimed_by` | fabric_pipeline_01 | Optional worker or Pipeline identity set atomically on claim. |
| `claimed_at` | 2026-09-18T10:06:00Z | Optional claim time; `NULL` before `CLAIMED`. |
| `completed_at` | 2026-09-18T10:20:00Z | Required for terminal statuses. |
| `outcome_ref` | evidence://request_01 | Optional bounded reference to resulting run or evidence records. |

```text
PRIMARY KEY (execution_request_id)
```

**Sample rows**

| execution_request_id | operation_type | target_config_ref | status | requested_by | reason_ref |
|---|---|---|---|---|---|
| `request-301` | `REBUILD` | `silver.customer:1` | `APPROVED` | `operator@example.com` | `INC-12345` |
| `request-302` | `RECOVER` | `source.crm_customer:1` | `SUCCEEDED` | `operator@example.com` | `INC-12346` |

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
FOREIGN KEY (bronze_run_id) REFERENCES control.bronze_run(bronze_run_id)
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
| `checkpoint_ref` | checkpoints.crm_customer | Required for `STRUCTURED_STREAMING` readers and `NULL` for `BOUNDED` producers; stable across runs and deleted only after permanent decommissioning stops the query and scheduling. |
| `capture_mode` (additional value) | **CDC** | Deferred change-feed capture requiring declared identity, ordering and source fidelity; rejected by the installed v1 schema. |

The earlier placement of bronze_representation on this configuration has been superseded by
metadata.bronze_policy; EVENT_LOG and SNAPSHOT are already current values there. Native
Copy/Dataflow ingress and optional reader references were also part of the earlier design;
the installed package-ingress configuration requires both reader and connection references.

#### Bronze policy

Deferred additions to `metadata.bronze_policy` or its earlier logical projection.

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

Deferred additions to `metadata.bronze_dq_rule` or its earlier logical projection.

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
| `fabric_pipeline_run_id` | fabric_123 | Optional external Fabric Pipeline run identity for monitoring correlation. |
| `execution_request_id` | request_01 | Optional FK to the approved one-time operation that caused this invocation. |
| `plan_hash` | sha256:... | Required frozen identity of selected configs, policies, rules and bindings. |
| `requested_at` | 2026-09-18T10:00:00Z | Required planning acceptance time. |
| `started_at` | 2026-09-18T10:01:00Z | Optional execution start time; `NULL` before work begins. |
| `error_code` | SOURCE_UNAVAILABLE | Optional bounded terminal failure category; never a stack trace. |
| `evidence_ref` | evidence://run_01 | Optional bounded reference to detailed diagnostics. |

#### bronze run

Deferred additions to `control.bronze_run` or its earlier logical projection.

| Column | Value | Description |
|---|---|---|
| `execution_request_id` | request_01 | Optional FK to an approved one-time operation. |
| `attempt_number` | 2 | Earlier per-attempt run-row design; superseded for current Bronze by bronze_run_attempt, which retains the logical run identity. |
| `source_execution_mode` | **BOUNDED** | Reads a bounded source; `checkpoint_ref` is `NULL`. |
|  | **STRUCTURED_STREAMING** | Runs a streaming reader; `checkpoint_ref` is required. |
| `bronze_relation_ref` | bronze.crm_customer_v1 | Required frozen Bronze target relation. |
| `checkpoint_ref` | checkpoints.crm_customer | Optional frozen producer checkpoint; required only for `STRUCTURED_STREAMING`. |
| `source_boundary_ref` | boundary://crm/42 | Optional frozen source boundary required by bounded capture capabilities. |
| `started_at` | 2026-09-18T10:01:00Z | Optional start time; `NULL` until claimed. |
| `error_code` | SOURCE_UNAVAILABLE | Optional bounded failed-stage category. |
| `evidence_ref` | evidence://bronze_run_01 | Optional reference to Bronze manifest or detailed Delta evidence. |

#### Bronze manifests

Deferred additions to `control.bronze_manifest` or its earlier logical projection.

| Column | Value | Description |
|---|---|---|
| `source_to_bronze_config_id` | 101 | Required FK to the producer contract that owns the delivery. |
| `snapshot_identity_ref` | snapshot://crm/2026-09-18 | Optional provider or source snapshot identity; required when completeness depends on an external token. |
| `completed_at` | 2026-09-18T10:10:00Z | Required when `completion_state` is `COMPLETE`. |

#### Bronze DQ results

Deferred additions to `control.bronze_quality_rule_result` or its earlier logical projection.

| Column | Description |
|---|---|
| `delivery_id` | Optional FK to the delivery evaluated by the rule. |
| `metrics`, `evidence_ref` | Optional bounded typed metrics and Delta evidence reference. |

#### Bronze reconciliation results

Deferred additions to `control.bronze_reconciliation_result` or its earlier logical projection.

| Column | Description |
|---|---|
| `delivery_id` | Optional published delivery FK. |
| `metrics`, `evidence_ref` | Optional bounded reconciliation metrics and aggregate evidence reference. |

#### Source Cursor

Deferred additions to `control.source_cursor` or its earlier logical projection.

| Column | Value | Description |
|---|---|---|
| `source_boundary_ref` | boundary://crm/42 | Optional last proven source boundary; updated only after the related Bronze delivery is complete. |
| `last_bronze_delta_version` | 42 | Optional published Bronze Delta version associated with cursor advancement. |

#### Lease

Deferred additions to `control.lease` or its earlier logical projection.

| Column | Value | Description |
|---|---|---|
| `state` | **ACTIVE** | Current owner may mutate the resource with the matching fencing token. |
|  | **RELEASED** | Ownership ended intentionally; no owner may mutate until a new lease is acquired. |
|  | **EXPIRED** | Ownership elapsed without valid renewal; the former worker must stop mutating. |
| `acquired_at` | 2026-09-18T10:00:00Z | Required start time of the current ownership interval. |
| `renewed_at` | 2026-09-18T10:05:00Z | Optional last successful renewal time; `NULL` before first renewal. |
| `row_version` | 7 | Required optimistic-concurrency value for acquire, renew and release. |

#### audit event

Deferred additions to `control.audit_event` or its earlier logical projection.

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
| `query_identity` | customer_v1_generation_1 | Optional Silver checkpoint-generation identity; required for batch or callback events. |
| `batch_id` | 42 | Optional Spark micro-batch ID; required with `query_identity` for batch or callback events. |
| `owner_id` | worker_01 | Optional lease or fencing owner that held execution ownership. |
| `fencing_token` | 42 | Optional ownership proof used by a protected transition. |
| `target_commit_ref` | delta://silver/customer#42 | Optional target Delta commit evidence; identifies a mutation without duplicating metrics. |
| `error_code` | TARGET_WRITE_FAILED | Optional bounded error category; detailed stack traces remain in execution evidence. |
| `evidence_ref` | evidence://event_01 | Optional bounded diagnostics, reconciliation or outcome evidence reference. |

### Earlier names and current equivalents

| Earlier logical name / field | Current installed equivalent |
|---|---|
| metadata.bronze_recon_rule | metadata.bronze_reconciliation_rule |
| control.bronze_dq_results | control.bronze_quality_result plus control.bronze_quality_rule_result |
| control.bronze_dq_violation | control.bronze_quality_violation_ref |
| control.bronze_recon_results | control.bronze_reconciliation_result plus control.bronze_reconciliation_rule_result |
| display_name | group_name |
| is_enabled | enabled |
| rule_ref | capability_ref for current Bronze rules |
| schema_columns | schema_columns_json in SQL; schema_policy.columns in a plan |
| column_names | column_names_json in SQL; column_names in a frozen rule |
| source_object_ref on bronze_policy | source_object_ref on source_to_bronze_config |
| bronze_representation on source_to_bronze_config | bronze_representation on bronze_policy |
| error_code / evidence_ref on a Bronze run | Bounded error/evidence inside result_json; no separate current columns |
| attempt_number on bronze_run | Separate bronze_run_attempt keyed by run and worker; retries retain the logical run ID |
| event_id on audit_event | audit_event_id |

Earlier illustrative procedure names are superseded by the installed public procedure catalog
above. This restoration does not reintroduce the removed reader-only/group-manager classes or
change the public controlled `ProducerExecutionGroupRunner.run_execution(execution, worker_id=...)` path.
