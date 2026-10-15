# System architecture

## Current vertical slice

```text
Fabric launcher
  -> manager.load_configurations OR explicit development configuration
  -> manager.prepare_execution(configurations=...) (validate parameters and fresh shared Run)
  -> ProducerExecutionGroupRunner.run (table loop and group result)
    -> ProducerExecutionGroupRunner.run_execution (single-table control lifecycle)
      -> manager: claim, leases, cursor, persisted boundary, audit metadata
      -> ProducerRuntime: explicit data components and inputs
        -> capture selection and reader source pinning
        -> read -> schema -> DQ -> ordinary append -> reconciliation
      -> manager: manifest, progress CAS, lease cleanup and result routing
```

`build_runtime(config, dependencies)` is the per-table composition function in orchestration.
It validates implementation references and reader registration, resolves concrete capture/writer/
quality/reconciliation components, and returns a fresh lightweight `ProducerRuntime` before
control claims. It never creates a SparkSession or queries control SQL. Configured reader instances
and other resources may be reused according to their own lifecycle contracts; fresh runtime objects
do not imply that shared components are automatically safe for concurrent use.

`ProducerRuntime` receives a fixed execution spec, reader, capture method, writer, validator and
evaluators as explicit constructor arguments. It has no component-selection resolver, reader
mapping, control manager, result handler, SQL connection or lease timer. The optional commit-evidence
lookup remains a data operation, not an implementation registry. The runtime rejects use with a
different configuration; boundary pinning within the same configuration is permitted.
`prepare_source_boundary` receives an explicit cursor and start time, and uses its bound capture
method and reader. `run(execution, worker_id=..., source_boundary=..., user_metadata=None,
before_publish=None)` returns complete bounded results without persisting them.

`ProducerExecutionGroupRunner.run_execution(execution, worker_id=...)` is the standard public
single-table control workflow. Its constructor receives a `runtime_builder` callable, not a
group-wide runtime. It invokes that builder once per table attempt, then gets current manager data and passes it explicitly to runtime,
maintains lease renewal around Spark processing, persists publication evidence, advances cursor
progress only after successful required checks, and routes results after cleanup. `run(group, ...)`
uses that same method for every table and isolates failures. Pure data execution can also run
without control tables by supplying its boundary and data components directly.

`ProducerExecutionDependencies` belongs to orchestration and contains only data components:
configured readers, schema validation, capture/writer/quality/reconciliation resolvers and optional
commit-evidence lookup. It contains no control manager, result handler or lease settings and is
never passed to the runtime constructor. The launcher constructs the manager separately and passes
`execution_coordinator` and `result_handler` services explicitly to the runner. Runner timing comes from
invocation settings. The control manager owns each fresh shared Run,
and only bounded metadata/evidence crosses its interface. Spark DataFrames stay inside data execution.

## Ownership rules

- The control manager alone reads or mutates metadata, audit state, cursors, and leases; it owns
  audit content and may create opaque per-invocation commit metadata.
- Readers, validators, DQ evaluators, writers, and reconcilers never receive SQL connections.
- Source bindings and credentials are resolved at runtime and do not enter execution context or evidence.
- The writer alone mutates Bronze using ordinary append semantics. It receives a target table and
  optional opaque `userMetadata`; it has no control-plane identity or audit-layout dependency.
- Orchestration coordinates control state and persistence. Runtime owns physical publication and
  optional exact commit-evidence resolution. Missing commit evidence never negates a completed append.
- Business-data calculations remain in Spark/Delta; Python holds only bounded evidence.
- Silver is a separate future consumer runtime. It does not change producer progress.

## Package boundary

Place each model with the subsystem that owns its meaning. Sharing a model between a runtime and
its control manager does not make it a cross-phase contract.

| Location | Owns |
|---|---|
| `contracts/common.py` | Phase-independent JSON serialization, hashing, references, and generic run results |
| `producer_api/` | Prepared execution and result contracts, plus coordinator/result-handler ports |
| `producer_api/contracts.py` | Public prepared execution, run-result, and group-result contracts |
| `orchestration/producer.py` | Launcher dependencies, per-table runtime construction, table/group coordination and lease heartbeat |
| `orchestration/settings.py` | Bronze invocation settings parsed from deployment dicts or environment values |
| `producer/capture/` | Connection-independent read-boundary policies |
| `consumer/delivery.py` | Silver configuration/preparation plus deferred processing requests and batch evidence |
| `control_plane/leases.py` | Lease ownership and fencing evidence |
| `quality/rules.py` | Frozen DQ rules, severity, and failure actions |
| `quality/evidence.py` | DQ statuses, rule/run outcomes, and violation references |
| `reconciliation/rules.py` | Frozen reconciliation rules, severity, and failure actions |
| `reconciliation/evidence.py` | Bounded reconciliation inputs, statuses, and outcomes |
| `schema/policy.py` | Frozen columns and schema compatibility modes/policies |
| `schema/evidence.py` | Schema validation status and outcomes |

`contracts` contains only primitives usable by both phases; it does not import or re-export
phase-specific or component-specific models. `quality`, `reconciliation`, and `schema` remain
independent of `producer`, `consumer`, and `control_plane`. Prepared producer specs and deferred
consumer plans compose their models without redefining them. Consumer-plan normalization belongs in
`consumer/normalization.py`.

The control-manager inheritance is phase-specific and linear:
`ControlPlaneManager -> BronzeControlPlaneManager -> SqlBronzeControlPlaneManager`. The parallel Silver chain is
`ControlPlaneManager -> SilverControlPlaneManager -> SqlSilverControlPlaneManager` and currently
owns preparation only. The base owns
storage-independent evidence hooks; the Bronze manager owns preparation and lifecycle contracts;
the SQL Bronze manager owns SQL mapping and persistence. `SqlExecutor` is a standalone DB-API
infrastructure component composed into the SQL Bronze manager, not another manager branch.
The `control_plane` package owns these manager contracts, SQL statement profiles, and the default
SQL manager. [Control plane](CONTROL_PLANE.md) defines canonical tables, fields, and runtime
contracts; [Company control-plane mapping](../operations/CONTROL_PLANE_MAPPING.md) documents
deployment statement profiles, executor customization, and manager subclasses.
The `connector` package owns physical connection creation and health checks. `orchestration` owns
the execution-group loop, aggregate metadata, and validated startup selection settings.
Environment parsing belongs to the launcher/settings boundary; managers receive Python values. Domain-specific transformations and Fabric
workspace artifacts live outside this package.

Stable implementation references are advertised and resolved by the package that owns the
executable implementation. The orchestration `build_runtime` function is the composition point; no global registry or
control-plane implementation locator exists. Schema validation is a direct dependency. Capture algorithms are selected through their owner-local
resolver using versioned per-table references, with lifecycle mode validated before claims.
Readers enrich selections with physical
source metadata; capture policies never select connection-specific implementations.

Deployment code constructs source readers with connection parameters and registers them in a
name-to-instance mapping. Tables select a configured reader by name; many tables may reuse one
instance. Source readers have no separate implementation/binding resolver. Constructors validate
connection parameters, and internal connectors provide physical Spark operations. Credentials stay
with reader instances, never in manager-facing execution context. Custom readers register directly.
