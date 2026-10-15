# Fabric UAT checklist

- Confirm the target job uses Fabric Runtime 2.0 and imports the built wheel.
- Apply `001_source_to_bronze.sql` followed by `002_bronze_schema_evidence.sql` to a fresh
  database. These are clean-install DDL scripts, not an upgrade path; unreleased development
  database schemas are unsupported. Do not modify or migrate an existing database as part of this
  UAT.
- Prepare the same execution group twice and confirm each preparation observes current enabled
  configuration and allocates one distinct pipeline ID per explicit Run, shared by every table in
  that group. Verify table executions and their evidence use
  `(pipeline_run_id, source_to_bronze_config_id)`, and worker attempts add `worker_id`. Duplicate
  configuration entries and mixed pipeline IDs must be rejected before execution. Confirm
  configuration edits affect a later Run, not a context already prepared for retry. Preparation
  must not read cursor state or allocate a Delta transaction sequence.
- Exercise both a targeted job and the group runner with the same
  `ProducerExecutionGroupRunner.run_execution(execution, worker_id=...)` method. Confirm blank and overlength worker IDs fail
  before claims or result writes.
- Run with `SAVE_SNAPSHOT=false` and confirm execution still records source boundary, manifests,
  evidence, terminal results, and group results. WATERMARK still records leases and cursor progress;
  FULL does not claim a cursor lease or read/write cursor state. Confirm no optional
  configuration snapshot is written. Confirm this setting does not enable commit metadata.
- Run with `COMMIT_METADATA_ENABLED=false` (default) and confirm the Delta append has no
  `userMetadata`. Then enable it and confirm each physical append receives fresh canonical metadata
  with `schema_version`, `operation_marker`, `pipeline_run_id`, and
  `source_to_bronze_config_id`, without adding `txnAppId` or `txnVersion`; repeat a physical write
  and verify it may append duplicate rows.
- Use the configured capture policy. With Delta Sharing history enabled, prove
  it obtains a provider-supported version. For WATERMARK, confirm the outer runner reads the cursor
  after acquiring and validating its lease, and persists the source boundary with that exact cursor
  row version. A retry against the same row version returns the persisted boundary; after another
  Run advances the cursor, the stale boundary is rejected before source read or append. For FULL,
  confirm FULL capture uses an empty cursor and no cursor lease/read/advance occurs.
- Select the configured `JdbcReader` by name, load a dotted table
  identifier with the deployed JDBC driver, and prove inclusive-lower/exclusive-upper watermark
  behavior. Confirm the reader rejects any JDBC source-version claim, and document the deployed
  source isolation/consistency guarantees for retries; do not invent a version or upper bound.
- Resolve a logical connection reference from the Fabric Environment/Variable Library and confirm
  no profile path, token, or credential appears in plan/result/audit JSON.
- Connect to Fabric SQL through `mssql-python` with the selected Microsoft Entra authentication
  mode. Exercise identity allocation, lease-time cursor reads, version-bound source-boundary
  persistence, evidence writes, cursor compare-and-swap, and terminal/group result persistence.
- Record passed and failed schema results for two configurations in one pipeline Run and verify each
  evidence row and audit event carries the matching composite identity and commits atomically.
  Retry identical evidence and confirm it creates no duplicate audit event; retry different evidence
  for the same table execution and confirm it fails. Reject unknown executions and mismatched schema
  references.
- Configure the SQL manager for a company's ops/audit layout and exercise the same public runtime,
  including lease fencing, evidence replay, cursor comparison, and terminal-result recovery.
  Confirm company parameter binding is supplied by `SqlExecutor` through `sql_executor_factory`,
  statement changes use `BronzeSqlStatements`/`write_list`, and each DB-API operation opens a fresh
  connection, including concurrent lease renewal.
- Inject a failure after the Delta commit but before manifest recording. Confirm the result records a
  non-retryable post-publication failure and preserves known publication evidence. Do not retry the
  append as a repair; independently inspect Delta to determine whether rows were committed.
- If `SparkDeltaCommitEvidenceResolver` is configured, confirm it accepts exactly one exact
  `userMetadata` match. Missing or ambiguous history must leave commit version unavailable and must
  not cause a second append. Confirm an unavailable resolver does not fail an otherwise completed
  append.
- Force reconciliation failure and confirm the source cursor remains unchanged.
- Expire or replace a lease before write and cursor advance; confirm fencing fails closed. If the
  lease is lost after publication, confirm the manifest is retained and the result is failed and
  non-retryable; do not reappend.
- Force a cursor compare-and-swap conflict and confirm no cursor advance occurs. Any already
  published rows and manifest remain visible, and the outcome does not advertise exactly-once retry.
- Prepare a later Run with overlapping source data and confirm it is a separate ordinary append.
  Confirm repeated writer invocations can create duplicate rows; no delivery sequence or transaction
  identity suppresses them.
- Prepare two tables where one fails and confirm the later table is attempted and the group result is
  `PARTIAL_FAILURE`.

## Capture composition checks

- Launch `main()` without arguments. Configure explicit `full@1` or `watermark@1` references.
  Test FULL and timestamp WATERMARK against
  JDBC and Delta Sharing using the same capture policy per mode.
- With a UTC Spark session and explicitly zoned initial timestamp, prove first-run baseline,
  cursor-minus-lookback overlap, initial-baseline clamping, and inclusive/exclusive filtering.
  Confirm that cursor advancement uses the upper bound, and invalid cursor state prevents append.
- Install the Delta Sharing Python client extra. Confirm the provider version query and Spark
  `versionAsOf` read use the same real version; version/query failures must prevent publication.

- Configure two WATERMARK tables with different released capture-method references and verify each
  uses its selected algorithm and own leased cursor. Check that unknown references and mismatched
  lifecycle modes stop before claim/read/append and that run rows retain the selected reference.

- Verify the configured JDBC and Delta Sharing reader names select the intended physical sources.
  Confirm unknown names fail before Run allocation in the standard launcher.
  Rotate the declared credential source and rebuild dependencies; confirm the next Run uses the new
  credential and control-plane snapshots/evidence contain no credential values.

- Verify `CURSOR_LEASE_ENABLED=false` in an externally serialized deployment: no cursor lease
  acquisition/renewal/release, successful cursor read and version CAS, audited policy bit, and
  a deliberately induced CAS conflict returning failed evidence without a second append.
- Run data-only `ProducerRuntime` with explicit boundary and components, confirming it makes no
  control-plane connections and does not persist results or advance cursors.

- Use two configurations with different reader/capture/writer choices. Confirm the per-table
  builder creates distinct lightweight runtimes with the expected concrete components, reuses the
  existing Spark session/readers, and a builder failure prevents that table's claim/data work while
  later selected tables still execute.

- Run `CONFIG_SOURCE=inline` using a previously unregistered development ID and isolated Bronze
  target. Confirm no metadata configuration reads/inserts, parent origin `inline`, actual table
  parameters in `execution_spec_json` even with `SAVE_SNAPSHOT=false`, and successful FULL plus
  WATERMARK lease/cursor/result handling. Confirm registered metadata remains unchanged.
- Load control-table parameters explicitly, change a development target before preparation, and
  verify the exact supplied parameters are executed/audited without being loaded again. Verify
  enabled/membership rechecks still reject disabled control-table configurations at allocation.
