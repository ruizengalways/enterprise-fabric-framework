# Fabric UAT checklist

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
- Exercise FULL and WATERMARK through the PostgreSQL JDBC entry point. Confirm only selected
  reader bindings are required and inspect prepared specs for credential-free source references.
- With a UTC Spark session, verify the watermark baseline, lookback overlap, half-open range,
  advancement to the fixed invocation start, and rejection of invalid cursor state. Verify
  JDBC rejects a source-version claim.
- Confirm FULL bypasses checkpoint state. Start two WATERMARK Runs for the same configuration,
  including one with no existing checkpoint. Verify one acquires the lease and the other defers.
  Let the lease expire, then verify a new Run can take over and the prior owner cannot renew,
  advance or release that lease. Verify a second claim under the same table Run is rejected.
- Exercise schema rejection, quality reporting and reconciliation failure. Confirm table
  identities agree across schema, quality, manifest, reconciliation and terminal evidence.
  Compare replay of equal evidence with a conflicting replay.
- Perform a later deliberate overlapping Run and verify the ordinary append can add duplicate rows.
- Induce failures after a Delta commit and before manifest recording or cursor CAS. Verify
  available publication evidence survives and the cursor advances only after durable success.
- For a company SQL profile, exercise the same entry point, identities and evidence.
  Verify related writes commit atomically and lease renewal opens its own connection.
- If preparing Silver, apply the
  [Silver preparation DDL](../architecture/BRONZE_TO_SILVER_CONTROL_PLANE.md#silver-preparation-and-deferred-table-contracts)
  and exercise ready and skipped consumers with and without explicit upstream dependencies.
