# Verification strategy

The repository uses bounded verification to protect contracts and orchestration; authoritative
Spark, Delta Sharing, JDBC-driver, Entra SQL, and concurrency validation occurs in the enterprise
Fabric UAT environment.

Repository checks cover:

- canonical JSON, schema-version and unknown-field rejection;
- explicit load then prepare, inline unregistered configurations through the scheduled workflow,
  Python/JSON development inputs, source-mode conflict rejection and actual parameter audit;
- group-only, ID-only and group-subset selection through the public launcher/runtime, invalid
  selection rejection before allocation, dict/JSON environment settings and group-free Runs;
- manager-owned fresh shared pipeline identity, composite table-execution keys, duplicate/mixed-group
    rejection, optional snapshots, and SQL allocation payloads;
- the linear `ControlPlaneManager -> BronzeControlPlaneManager -> SqlBronzeControlPlaneManager`
    hierarchy and standalone `SqlExecutor` composition;
- per-table runtime construction and prepared-context validation, concrete component selection,
  configured-reader reuse, binding mismatch rejection and builder-failure isolation before claims;
- pinned Delta Sharing requests, JDBC factory selection, and watermark predicate bounds;
- schema, warning/critical DQ, and Bronze quarantine behavior;
- controlled `run_execution(prepared_execution, worker_id=...)`, invalid-worker rejection before claims,
  targeted/group signature parity, stage ordering, cursor-free FULL execution, lease-time WATERMARK cursor reads,
  compare-and-swap gating, failure isolation,
  optional commit metadata/evidence, and group aggregation;
- manager-free runtime with explicit boundary/metadata/check inputs, outer heartbeat failure,
  optional cursor leases and retained CAS/post-append failure evidence;
- ordinary writer append options, metadata passthrough, and post-publication failure semantics;
- DB-API parameter binding (including SQL-like values), atomic write lists, commit/rollback,
  resource cleanup, executor-level binding customization, capture-mode allocation, and composite
  evidence/lease/cursor payloads;
- clean-install DDL checks for current table keys, required fields, and runtime evidence columns;
- company-specific SQL mappings and manager subclasses through the public runner and data runtime; and
- Silver public preparation through the example and SQL manager: fresh identities, multi-input
  dependency checks, missing/failed upstream exclusion, warning success, audited overrides,
  optional snapshots and allocation errors; Silver business processing is not implemented; and
- package imports, wheel construction, and thin-launcher composition.

Tests must exercise the public runtime path. They may use bounded fakes for control-plane and Spark
interfaces, but must not introduce a pandas/list business-data engine or use one as a correctness
oracle. Repository DDL checks do not execute T-SQL or verify database installation. Real DDL
execution, Spark/Delta behavior, SQL-driver binding, and Fabric concurrency belong in Fabric UAT.
