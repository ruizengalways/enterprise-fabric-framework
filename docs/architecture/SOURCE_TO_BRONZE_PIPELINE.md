---
id: architecture.source-to-bronze-pipeline
status: current
last_reviewed: 2026-10-08
---

# Source-to-Bronze producer

## Public runtime

`ProducerRuntime` is a data executor bound to one configuration and concrete reader, capture,
writer, validator and evaluator constructor arguments. It does not receive a manager or a result handler. Its public data method is:

```python
runtime.run(
    execution=execution,
    worker_id=worker_id,
    source_boundary=boundary,
    user_metadata=None,
    before_publish=None,
) -> ProducerRunResult
```

Runtime reads, validates, appends, reconciles and returns evidence. The boundary is explicit;
optional metadata is opaque. An optional `before_publish()` check lets orchestration enforce
ownership immediately before writing without introducing manager access into data components.

The standard controlled path is `ProducerExecutionGroupRunner.run_execution(execution, worker_id=...)`.
It owns the single-table lease/cursor/result lifecycle. Group `run(prepared_group, worker_id=...)`
calls it sequentially and continues after failures. Both share the same Run/configuration identity;
there are no per-table identities. A direct runtime call deliberately has no automatic control
persistence or cursor advancement.

Configuration loading and execution preparation are separate public operations:
`manager.load_configurations(execution_group_id=None, source_to_bronze_config_ids=None)` returns
normalized ID-to-`ProducerExecutionSpec` parameters. `manager.prepare_execution(configurations=...,
execution_group_id=None, config_source="inline", verbose=..., save_snapshot=...)` validates explicit
parameters and allocates one fresh shared Run, without loading parameters itself.
Group membership is optional; selection semantics are defined in
[Control plane](CONTROL_PLANE.md#bronze-execution-selection). It does not
read the cursor or allocate per-table identities or transaction sequences. It returns a
`PreparedExecutionGroup`;
no global plan service, hidden cache, or saved-plan reload is involved. A new Run uses current
configuration and fresh logical identities. Every physical writer invocation is an ordinary Delta
append: repeating an operation may append duplicate rows and is accepted behavior. The SQL manager
may save an optional configuration snapshot for diagnostics, but execution does not read or require
it. Snapshot storage does not enable commit tagging. Source boundaries, manifests, audit/evidence,
run outcomes, and group outcomes retain their existing control-plane requirements. FULL executions
do not claim or read cursor state; WATERMARK executions retain their configuration-specific cursor
lease and progress state.

## Launcher settings

`orchestration/settings.py` owns `BronzeExecutionSettings` and `SqlBronzeExecutionSettings`,
exported by `orchestration`. `from_mapping()` accepts environment-style keys or Python field names.
It parses `SOURCE_TO_BRONZE_CONFIG_IDS` as a JSON array when supplied as an environment string,
or accepts a Python list/tuple from a dict. Each ID and optional group ID must be nonblank strings
of at most 128 characters; worker IDs remain limited to 80. Empty/duplicate ID selections and
missing control-table selections fail before Spark or dependency construction. Unknown environment keys are
ignored. `LEASE_RENEWAL_INTERVAL_SECONDS` defaults to 120; it must be a positive, finite number
and is passed explicitly to the runner. Invalid intervals fail before Spark startup.
See the canonical selection rules in Control plane.

The default `main()` validates `SqlBronzeExecutionSettings`, which additionally requires a nonblank
`CONTROL_PLANE_CONNECTION_STRING`. This field is a Pydantic secret, redacted in model
representations and JSON serialization; formatted settings-validation errors omit input values.
The connector receives the original string. A company launcher can construct base
`BronzeExecutionSettings` and its own dependencies in its startup code, without requiring the
default SQL connection setting.

The launcher uses the built-in capture methods from `producer/capture/`; `main()` can be
scheduled without Python arguments. The runtime combines a connection-independent
capture policy with the configured connection-specific reader. The outer runner claims and validates the optional WATERMARK cursor lease before loading current progress. FULL uses an empty cursor without a cursor lease.
The selected reader validates or enriches the capture boundary with source metadata before the
manager records it. WATERMARK replay remains bound to the captured cursor row version.
The example creates configured reader instances at startup and registers them in
`ProducerExecutionDependencies.source_readers`. Each table selects an instance by `source_reader_name`.

## Configuration source

`CONFIG_SOURCE` defaults to `control_table`. The launcher visibly calls `load_configurations`, then
passes its result into `prepare_execution` with `config_source="control_table"`. Allocation rechecks
metadata eligibility, without reloading table parameters. Team metadata adapters override
`load_configurations` or its SQL projections independently of allocation.

With `CONFIG_SOURCE=inline`, the launcher uses `settings.inline_configurations` when supplied;
otherwise it calls the example's `development_configurations()` function. Edit that one function
for development source/target/schema/capture parameters. The result is a nonempty mapping from
configuration IDs to execution specs. Python dict values are accepted and validated as the same
contracts. Optional `INLINE_CONFIGURATIONS` accepts a JSON object through environment settings or
an actual dict through `from_mapping`. Empty objects, duplicate JSON keys, invalid specs, and
mixed inline/group/ID selections fail rather than falling back to another configuration source.

Inline parameters do not query or populate metadata tables and can use previously unregistered
IDs. They still use SQL Run/cursor/lease/result state when the SQL manager is selected. The manager
adds the configuration-specific cursor lease key when WATERMARK parameters omit lease keys.
Use separate development IDs and Bronze targets. Keep an ID's cursor semantics stable; changing
source/capture meaning requires a fresh ID or deliberate state management, not accidental reuse
of a production cursor. Existing metadata values are never changed by inline preparation.

Each SQL table execution stores `execution_spec_json`, the actual parameters supplied, and the
parent Run stores `config_source`. These required audit fields remain even when the optional group
configuration snapshot is disabled. They are not a saved-plan/reload mechanism and do not provide
idempotent data replay. See the canonical table dictionary in Control plane.

## Capture policies and readers

`CaptureMethod.build_boundary(config, cursor, run_started_at)` calculates a bounded selection.
`FullCapture` selects the complete source. `WatermarkCapture` uses timestamp watermarks:

- Initial run: lower bound is `watermark_initial_value`.
- Subsequent runs: lower bound is the greater of the initial value and the current cursor's
  watermark minus `watermark_lookback_seconds`.
- Upper bound is the fixed UTC start time of this table's runtime invocation, captured before claims.
- The reader applies `lower <= watermark_column < upper`; successful reconciliation advances the
  cursor to upper, rather than to the lookback-adjusted lower bound.

Initial values and persisted timestamp cursors require explicit timezone offsets and are normalized
to UTC. Configure source watermark timestamps and the Spark session with UTC semantics. Missing or
invalid persisted watermark values, progress earlier than the configured baseline, and progress
later than run start fail before reading or appending; they never reset the cursor silently.
Lookback intentionally re-reads overlapping rows. Late changes older than the window require a
separate deliberate reload or a larger window; this method cannot guarantee capture of those changes.

Capture classes do not access control tables, source connectors, or business rows, and contain no
connection-type branches. Readers execute the selection through Spark. `SourceReader.prepare_boundary`
may add connector-specific metadata but cannot change the capture interval. `DeltaSharingReader`
queries the provider's actual table version through its connector and pins the Spark read to that
version. Install the `delta-sharing` package extra in that runtime; the provider must support version
reads. JDBC leaves source version unavailable and relies on deployment-owned source isolation.
Neither reader creates or advances a cursor.

Each table's control configuration declares a versioned `capture_method_ref`. The manager
copies it into the execution spec. `CaptureMethodResolver.resolve(reference)` selects the algorithm;
the default resolver supports `full@1` and `watermark@1`. `capture_mode` remains the lifecycle
category used for cursor leasing and advancement. The selected `CaptureMethod` declares its mode.
The per-table `build_runtime` function validates references, resolves implementations and checks
capture mode before the runner claims execution state; an unknown reference or mode mismatch prevents source reads and publication.
Preparation also rejects incompatible built-in mode/reference pairs before allocating run state.
The selected reference is retained in the run row even when configuration snapshots are disabled.

For a different lookback or upper-bound algorithm, subclass `WatermarkCapture` or `CaptureMethod`
and override `build_boundary`. A direct `CaptureMethod` subclass must declare its `capture_mode`.
Extend or replace the owner-local resolver and inject it as
`ProducerExecutionDependencies.capture_method_resolver` in `build_dependencies`. Metadata selects
stable released references, never Python module or class names. Different WATERMARK tables can
select different algorithms while reusing the same reader and writer implementations. For example:

| Table | capture_mode | capture_method_ref |
|---|---|---|
| customers | WATERMARK | watermark@1 |
| orders | WATERMARK | watermark_squared@1 (company implementation) |

The custom resolver advertises both references and may delegate built-in references to
`DefaultCaptureMethodResolver`. `watermark_squared@1` is illustrative, not a built-in algorithm.
An explicitly supplied boundary is honored by the built-in policies.

`COMMIT_METADATA_ENABLED` is a SQL-launcher setting independent of `SAVE_SNAPSHOT`, and defaults to
false. The manager hook returns `None` by default. When enabled, it creates a fresh opaque
`operation_marker` for each physical append and tags the Delta commit with canonical JSON containing
`schema_version`, `operation_marker`, `pipeline_run_id`, and
`source_to_bronze_config_id`. This is audit association only: it does not deduplicate appends. A
deployment may inject `SparkDeltaCommitEvidenceResolver` to associate exactly one Delta history row
with that exact metadata value. Without the resolver, the append still succeeds and exact commit
version remains unavailable.

## Public example

The supported example is
[`ingest_delta_sharing_execution_group_to_bronze.py`](../../examples/ingest_delta_sharing_execution_group_to_bronze.py).
`main()` has no parameters and visibly performs the complete scheduled workflow:

1. validate environment settings before starting Spark;
2. obtain Spark, create the manager through explicit `build_control_manager` arguments, and
   separately assemble data components through `build_dependencies(spark, environment)`;
3. choose control-table loading or explicit inline development parameters;
4. pass those parameters and registered reader names to `manager.prepare_execution`, so unknown
   names fail before persistent Run allocation;
5. construct `ProducerExecutionGroupRunner` with the coordinator, result handler and
   `partial(build_runtime, dependencies=dependencies)`;
6. run the prepared group with the worker identity, print bounded result JSON, and return the result.

There is no additional `ingest_execution_group` wrapper or duplicate launcher workflow. The file's
`__main__` block calls `main()`; a notebook can call it directly. For dictionary-based development,
replace the settings input in `main()` with `SqlBronzeExecutionSettings.from_mapping({...})`.
For team-specific startup, a company launcher can use base `BronzeExecutionSettings` and its own
component builder while retaining the same public manager and runner operations.

`build_control_manager` accepts only the explicit keyword arguments `connection_string`,
`commit_metadata_enabled` and `cursor_lease_enabled`. It selects the team's control-table
implementation without receiving the invocation settings object. The example passes `execution_coordinator=manager` and
`result_handler=manager.result_handler` to the runner. The Bronze manager's `result_handler`
property returns itself by default, preserving overrides of `handle_run_result`. Teams can override
the property to return a separate `ExecutionResultHandler` without editing the scheduled workflow.
That handler routes per-table results; aggregate Run persistence remains the coordinator's
`record_execution_group_result` responsibility. Replacing the handler does not disable lifecycle
state, manifest, reconciliation or cursor writes.

`build_dependencies(spark, environment)` selects data components independently: configured readers,
writer/capture resolvers, schema validator, quality/reconciliation resolvers and optional
commit-evidence lookup. Reader constructors receive connection parameters directly; credentials
and team-specific data implementations are configured here. See
[the dependency boundary](SYSTEM.md#current-vertical-slice).

The runner constructs a fresh lightweight runtime for each selected table. Lease renewal,
cursor advancement, per-table failure isolation and result persistence stay in orchestration;
Spark reading, validation, append and reconciliation stay in runtime. These details are not copied
into the scheduled entry point.

For a targeted controlled job, pass the manager-returned child to the outer runner:

```python
configurations = manager.load_configurations(execution_group_id)
prepared = manager.prepare_execution(
    configurations=configurations, execution_group_id=execution_group_id,
    config_source="control_table",
)
execution = prepared.executions[0]
result = runner.run_execution(execution, worker_id=worker_id)
```

The group loop uses this same single-table coordination method for every prepared child. Do not mint a per-table run or
delivery ID.

## Per-table runtime composition

`orchestration.build_runtime(config, dependencies)` uses owner-local resolvers and the configured
reader mapping. It returns `ProducerRuntime(execution_spec=config, reader=..., capture_method=...,
writer=..., schema_validator=..., quality_evaluator=..., reconciliation_evaluator=...)`.
The optional exact commit-evidence lookup is injected separately. Runtime does not interpret string
implementation references or resolve another table's components.

The runner accepts `runtime_builder: Callable[[ProducerExecutionSpec], ProducerRuntime]`.
Deployment code can supply a custom ordinary function for component composition without changing
its lease/cursor lifecycle or adding a factory class. Builders must not read/write business data.
Unsupported references, unknown reader names or capture-mode mismatches fail before claim; a
builder failure for one table is recorded without suppressing later tables.

Default construction creates a fresh runtime for every table attempt, while reusing configured
readers and infrastructure. It does not create Spark sessions. Components carrying mutable state
must be scoped or synchronized explicitly if concurrent execution is introduced. A runtime rejects
another configuration with `RUNTIME_CONFIGURATION_MISMATCH` before reading; changing only the
same configuration's resolved boundary is supported for the existing pinned-boundary lifecycle.

## Lifecycle

For one table, `ProducerExecutionGroupRunner.run_execution`:

1. validates worker ID and calls its `runtime_builder` with the table execution spec. Default
   `build_runtime` checks all references and resolves all data components before claims;
2. claims execution state and optional cursor leases, starts outer lease renewal, and loads current
   WATERMARK cursor through `manager.load_source_cursor`; FULL uses an empty cursor;
3. explicitly passes `cursor` and `run_started_at` to
   `runtime.prepare_source_boundary`, which calculates selection and source version pinning;
4. passes that boundary to `manager.resolve_source_boundary`, then obtains opaque metadata through
   `manager.build_commit_metadata`;
5. calls `runtime.run` with the explicit saved `source_boundary`, `user_metadata` and optional
   `before_publish` ownership check;
6. persists any returned publication manifest, including after a failed post-append data stage;
7. on success, rechecks ownership and advances WATERMARK cursor by version CAS, or records FULL
   reconciliation. No cursor advances after a failed data stage;
8. stops the heartbeat, releases owned leases in `finally`, then routes the complete result.

Runtime uses its fixed data components, reads the supplied boundary, validates schema and DQ,
calculates Spark row counts, checks `before_publish`, appends once, optionally obtains commit
history evidence, and reconciles. It returns complete evidence including known publication facts
on failure. DataFrame cleanup is internal; cleanup errors are logged without discarding append
facts. No business DataFrame is passed to the manager.

Manifest, cursor or result persistence failures after append preserve publication evidence and
are non-retryable; neither layer appends again to repair them. The result handler controls optional
diagnostic evidence persistence. SQL cursor advancement records successful reconciliation before
its CAS; FULL records it before terminal success. Lease conflict before publication is `DEFERRED`;
loss after publication is `FAILED` and non-retryable.

`SqlBronzeControlPlaneManager(cursor_lease_enabled=True)` protects WATERMARK by default.
`CURSOR_LEASE_ENABLED=false` in SQL launcher settings explicitly disables cursor lease acquisition,
renewal and release. Cursor reads, boundary version checks and progress CAS remain in place.
The project must provide external mutual exclusion if it disables leases; CAS prevents overwriting
progress but cannot undo an append. FULL does not acquire a cursor lease in either mode.
The selected policy is audited in `control.bronze_run.cursor_lease_enabled` at claim time.

Group results remain `PARTIAL_FAILURE` when any table fails, or `DEFERRED` when the incomplete work
is deferred and no table failed. Stack traces remain in job logs; typed results contain bounded codes.

## Supported implementations

Capture, writer, quality, and reconciliation packages publish references supported by their default
resolvers. Source readers are configured instances selected by deployment-owned names:

| Owner | References | Contract |
|---|---|---|
| `producer.capture` | `full@1`, `watermark@1` | complete selection or timestamp watermark with lookback |
| `producer.writers` | `delta_event_log@1`, `delta_snapshot@1` | append-only Delta |
| `quality` | `not_null@1` | warning/report or critical/fail; no Bronze quarantine |
| `reconciliation` | `row_count_balance@1` | input equals output plus rejected |

`SparkSchemaValidator` is wired directly and supports `STRICT` and `ADDITIVE_NULLABLE`; the
execution spec does not contain an artificial schema-validator reference. HTTP remains scaffolding and is not
selectable. Custom implementations subclass the published abstract boundary and extend or replace the
relevant owner-local resolver in a released framework build.

## Configured source readers

Each producer configuration selects one `source_reader_name`, such as `crm_jdbc` or `partner_share`.
This is an exact lookup key, not a versioned capability reference, implementation class name, or
connection-type hint. Runtime does not parse the name. There is no separate table-level reader
implementation reference or connection reference, reader resolver, or binding resolver.

`build_dependencies` constructs the reader and its connection together:

```python
readers = {
    "crm_jdbc": JdbcReader(
        spark,
        url="jdbc:sqlserver://crm.example:1433;databaseName=crm",
        username="bronze_reader",
        password=environment["CRM_JDBC_PASSWORD"],
        options={"driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"},
    ),
    "partner_share": DeltaSharingReader(spark, profile_path="/path/to/partner.share"),
}
# Pass source_readers=readers when constructing ProducerExecutionDependencies.
```

The example URL/user and profile path are deployment placeholders. Edit the reader names and
parameters in `build_dependencies` to match the control-table configurations. One configured reader
can serve many tables; multiple registered readers can use the same implementation with different
connections. A single-source pipeline needs only one entry. The two-reader sample constructs both
at startup and therefore requires `CRM_JDBC_PASSWORD` even for a group selecting only Delta Sharing;
a single-source deployment can remove the unused reader construction.

`JdbcReader` accepts URL, username, password, and optional string-valued Spark JDBC options directly.
Reserved options (`url`, `dbtable`, `query`, `user`, `password`) cannot replace owned connection
parameters. Source objects must be dotted identifiers rather than queries. JDBC does not expose a
source version here; deployment-owned isolation is needed for repeatable source reads.
`DeltaSharingReader` accepts a profile path and queries/pins an actual provider version for FULL or
WATERMARK reads. Construction validates parameters without making network requests. These readers
execute capture selections using Spark, and never read control tables or advance cursors.

The per-table builder selects the concrete reader from the deployment mapping before claim.
Runtime receives that reader directly and never performs reader-name lookup. Unknown names fail with `UNKNOWN_SOURCE_READER`; there is no default-reader
fallback. The scheduled launcher passes `source_reader_names` to manager preparation so the
SQL manager rejects unknown names before allocating a persisted Run. Direct preparation callers
may provide the same name set; custom managers implementing this argument must validate it before
allocation. Neither preparation nor snapshots receive reader objects or credentials.

Credentials are supplied explicitly by deployment code and never stored in metadata or evidence.
Credential rotation takes effect when dependencies and readers are rebuilt. To change implementation,
replace the instance registered under a name, or register another name when both implementations are
needed simultaneously. Custom readers subclass `SourceReader` and are registered directly; they
require no reader or binding resolver.

## Failure and retry behavior

The default writer calls `.format("delta").mode("append").saveAsTable(...)` without `txnAppId` or
`txnVersion`. When audit tagging is disabled no `userMetadata` is supplied; when enabled the
manager-generated metadata is passed unchanged. Neither the writer nor the
runtime changes Spark session configuration. No framework transaction sequence or append
deduplication is used. A repeated physical write may append duplicates. If a write may have
published before a later manifest/audit failure, do not retry it as a repair; the returned result
marks the failed stage and preserves known publication facts. A deliberate later Run is a new
append under a fresh pipeline identity, not an exactly-once recovery.

For an incomplete same-Run attempt, the manager returns the persisted boundary only while its
recorded cursor version still matches the current leased cursor. If another Run advanced the cursor,
the old boundary is rejected before another append; start a fresh Run. Repeating a write against the
same boundary/version can still append duplicate rows. Evidence procedures remain idempotent for
identical canonical JSON; that evidence policy does not make the Delta append idempotent.

## Shared Bronze handoff

Bronze is the durable boundary. Silver v1 and v2 may both reference the same append-only relation,
but each owns its target, checkpoint, DQ/reconciliation policy, schedule, and progress. No Silver
checkpoint or progress is stored in producer execution context, manifests, cursors, or leases.
