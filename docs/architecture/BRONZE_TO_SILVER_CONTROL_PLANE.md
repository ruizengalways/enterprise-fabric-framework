# Bronze-to-Silver control plane

## Independent future Silver consumers

One producer can feed zero or more independently versioned Silver consumers:

```text
source_to_bronze_config producer-101 -> bronze.crm_customer_v1
  -> bronze_to_silver_config customer-v1 -> silver.customer_v1
  -> bronze_to_silver_config customer-v2 -> silver.customer_v2
```

Each consumer owns its own policy, rules, target and batch progress. The producer never fans out
Silver runs or stores Silver progress. See [Silver lifecycle](BRONZE_TO_SILVER_LIFE_CYCLE.md).

## Silver preparation and deferred table contracts

Apply [004_silver_preparation.sql](../../init/control_plane/004_silver_preparation.sql) after the [Bronze schema](SOURCE_TO_BRONZE_CONTROL_PLANE.md#clean-database-setup). The [Silver preparation example](../../examples/prepare_bronze_to_silver_execution_group.py) uses these three tables. The remaining detailed logical designs preserve the intended wider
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
| control.silver_manifest | Batch publication and completion evidence. |
| control.silver_dq_results | Consumer rule outcomes. |
| control.silver_dq_violation | Bounded consumer violation references. |
| control.silver_recon_violation | Bounded consumer reconciliation mismatches. |
| control.silver_recon_results | Consumer reconciliation aggregate. |
| control.execution_request | Governed one-time recovery/rebuild operation. |

### Bronze-to-Silver configuration

**Status: implemented preparation contract; Silver data execution remains deferred.**

`metadata.bronze_to_silver_config` stores one registered Silver consumer configuration.
`BronzeToSilverConfig` holds its bounded preparation values. Input references are independent of
upstream execution dependencies: `bronze_relation_ref` can describe an externally managed S3
input without registering a framework producer. Preparation does not validate or read that input;
this does not advertise a built-in S3 reader or Silver writer.

| Column | Meaning |
|---|---|
| `bronze_to_silver_config_id` | Required `nvarchar(128)` primary key. |
| `execution_group_id` | Required FK to `metadata.execution_group`; enabled group selects enabled configurations. |
| `bronze_relation_ref` | Required input reference, up to 512 characters. |
| `silver_relation_ref` | Required unique target reference, up to 512 characters; differs from input. |
| `checkpoint_ref` | Required unique reference retained by the installed preparation schema, up to 512 characters. Preparation records the value for compatibility. |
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

`SilverControlPlaneManager` owns Silver preparation and composes `SqlExecutor`. Its public interface is:

```python
prepare_execution(
    execution_group_id=None,
    *,
    bronze_to_silver_config_ids=None,
    upstream_bronze_run_id=None,
    ignore_dependencies=False,
    verbose=True,
) -> PreparedSilverExecutionGroup
```

- Select a group, explicit enabled consumer IDs, or IDs within an enabled group. The complete
  requested selection must exist. Only selected consumers and their dependencies participate.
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
  per-configuration rows into `control.silver_run`. Each row retains the prepared configuration and dependency decision.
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
with its own target relation and progress. The existing Silver version MUST NOT evolve in place.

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
| `execution_spec_json` | Required JSON object auditing the selected Silver configuration. |
| `dependency_config_ids_json` | Required JSON array auditing all configured dependencies. |
| `blocked_dependency_ids_json` | Required JSON array of missing/unsuccessful dependencies; empty when ready. |
| `created_at` | UTC preparation time. |

No per-table `silver_run_id`, processing leases, terminal results, or query execution state are
allocated by this preparation manager. Future execution contracts will extend this lifecycle
when the public Silver runtime is implemented.

### Silver manifests

**Status: deferred logical contract; no current SQL/runtime implementation.**

**Purpose:** Records publication, reconciliation and completion evidence for a bounded Silver
execution. Evidence can include bounded input, accepted, quarantined and mutation counts, a
Delta commit reference, and a persisted reconciliation reference. `COMMITTED` proves the target
mutation effects. `COMPLETE` additionally proves all required reconciliation and completion evidence.

### Silver DQ results

**Status: deferred logical contract; no current SQL/runtime implementation.**

**Purpose:** Records the bounded aggregate result of one Silver DQ rule for a processed batch.
A rule result is idempotent for its run, rule and batch.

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

**Purpose:** Records the aggregate outcome of Silver reconciliation processing per run and batch
after target mutation and DQ processing.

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
