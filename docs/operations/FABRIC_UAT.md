# Bronze verification

## Local tests

Install the development extras with `python -m pip install -e '.[dev,local-env]'` under Python 3.13.
Run the complete suite from the repository root.

```bash
python -m pytest --collect-only -q
python -m pytest -q
```

The default run includes the public PostgreSQL and multi-source examples, group runner,
SQL adapter and Spark stage contracts. Tests that require live services skip when their
fixture settings are absent. To exercise the whole suite including the
[integration module](../../tests/control_plane/test_checkpoint_sql_server.py),
configure the isolated fixtures below and repeat the same command.

## Batch reader cutover acceptance

Run `python -m pytest tests/control_plane/test_checkpoint_sql_server.py` in an isolated
environment with Delta and the PostgreSQL JDBC driver on the Spark classpath. Set
`EFB_TEST_CONTROL_SQL` to a fresh control database with Bronze DDL applied and
`EFB_TEST_SPARK_DELTA=1`. For the PostgreSQL entry-point test also set `EFB_TEST_POSTGRES=1`,
`LOCAL_POSTGRES_JDBC_URL`, `LOCAL_POSTGRES_JDBC_USERNAME` and `LOCAL_POSTGRES_JDBC_PASSWORD`.
Use disposable databases. The suite creates two PostgreSQL tables, inserts test groups and
configurations into SQL Server, and writes run evidence and checkpoints. Apply the
[Bronze setup scripts](../architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md#clean-database-setup)
before running it. The registered selection test checks enabled group membership, direct ID
selection across groups and rollback of an allocation containing an unregistered ID.
Set `EFB_TEST_STAGING_ROOT` to an isolated Docker volume path to keep staged Delta tables
between containers. Otherwise the test uses a temporary directory.

Use PostgreSQL as the reference business source and the existing SQL control database and Spark/Delta
stack. These checks target the [new templates](../architecture/SOURCE_TO_BRONZE_PIPELINE.md#batch-reader-templates).
Run the public PostgreSQL entry point. Inspect persisted plans, candidate positions, Bronze Delta
and committed checkpoints across separate invocations.

- Exercise a full snapshot and confirm there is no checkpoint lookup, candidate or commit.
- Run the timestamp template twice with a record exactly on the upper boundary. With zero lookback
  it must first appear on the second run. Verify deliberate overlap separately.
- Seed an append-only table with positive IDs and a gap. Advance through a fixed maximum, add a
  higher ID and verify only the new range is read. Exercise an empty third run.
- Use a dedicated orders fixture with equal timestamps and distinct order IDs. Split the keys across
  two batches, then verify an empty run retains the position. Check the actual Delta rows in Spark.
- Reject the old managed modes, a cursor policy on a full read, a missing incremental policy,
  unsupported reader/policy pairs and invalid options before any table starts. An incompatible stored
  cursor must fail during planning before the source batch is read.
- Inject a failure before commit and confirm that the candidate does not become committed progress.
  An empty batch can retain the same position while the SQL commit version advances.

PostgreSQL acceptance covers table reads. For other templates, test the public group runner with
source-specific fixtures when available. Cover token expiry and incomplete pagination, LSN retention
gaps, and missing source versions. Record each adapter's live verification separately.

## Fabric UAT checklist

- Check [stage logs](../architecture/SOURCE_TO_BRONZE_PIPELINE.md#following-a-run-in-the-logs)
  in the task console. Trace one incremental batch from pinned plan to group result, including
  skipped stages. Verify that a blocking check saves evidence and stops publication or commit.
  Check both normal and reduced verbosity with the workspace log handlers.

- Enable [staging](../architecture/SOURCE_TO_BRONZE_PIPELINE.md#optional-delta-staging) for
  two tables and run twice. Match each logged path and version with the SQL run row. Reopen
  the version in a fresh session and compare its Delta commit metadata with `batch_ref`.
  Verify a failed write leaves no candidate, manifest or checkpoint advancement. Disable staging
  and confirm no staging path is accessed.

- Install the built wheel and apply the [clean Bronze DDL](../architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md#clean-database-setup).
  Test the selected SQL identity with `health_check()` before starting Spark.
- Prepare two Runs with the same group. Verify each Run has its own `pipeline_run_id`, shared
  across its selected tables, and records the expected external Fabric lineage. Verify group-only,
  direct IDs, and group/ID intersection. Disable a selected configuration between load and prepare,
  then verify the current Run and a fresh load follow the
  [prepared execution contract](../architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md#prepared-execution-contract).
- Run a two-table group with one invalid configuration. Check the group outcome and verify that
  neither table claimed work, following the [preflight contract](../architecture/SOURCE_TO_BRONZE_PIPELINE.md#public-runtime).
- Run a two-table group where one table fails during processing. Confirm the other proceeds and
  the aggregate records `PARTIAL_FAILURE`.
- Exercise the full and timestamp reads through the PostgreSQL JDBC entry point using the settings for the installed reader. Confirm only selected
  reader bindings are required and inspect prepared specs for credential-free source references.
- With a UTC Spark session, verify the watermark baseline, lookback overlap, half-open range,
  advancement to the fixed invocation start, and rejection of invalid cursor state. Verify
  JDBC rejects a source-version claim.
- Confirm FULL bypasses checkpoint state. Submit two production requests to the parent and
  verify only one proceeds at a time. Verify a second claim of the same prepared execution fails,
  and stale versions cannot commit a checkpoint. Confirm the first successful incremental commit
  creates one row in `control.source_to_bronze_checkpoint`.
- Exercise schema rejection, quality reporting and reconciliation failure. Confirm table
  identities agree across schema, quality, manifest, reconciliation and terminal evidence. Confirm
  the manifest and reconciliation use the same `batch_ref` as the stored candidate cursor.
  Replay identical manifest, table and group results. Verify unchanged stored JSON and audit
  counts, then change a result field and confirm a conflict at each boundary. See
  [Bronze field names and replay](../architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md#bronze-field-names-and-replay).
- Perform a later deliberate overlapping Run and verify the ordinary append can add duplicate rows.
- Induce failures before manifest recording and after manifest recording. Use available Delta
  history to investigate an uncertain append. Verify that a recorded manifest survives subsequent
  failure and that the checkpoint advances only after successful reconciliation.
- For a company SQL profile, exercise the same entry point, identities and evidence.
  Verify related writes commit atomically.
