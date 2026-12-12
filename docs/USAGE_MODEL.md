# Usage model

## Repository scope

The supported workflow is bounded Source-to-Bronze batch ingestion in Spark and Delta.
Deployment code owns platform scheduling and workspace items. Streaming ingestion and its
control state belong in a separate repository.

## Batch reader design

Every scheduled or manual invocation processes a finite selection and exits. A team onboarding
a new dataset should be able to choose a [batch reader template](architecture/SOURCE_TO_BRONZE_PIPELINE.md#batch-reader-templates),
bind a connection, and supply metadata. Use the same pipeline for a full snapshot or incremental
progress. Source-specific cursor semantics stay with the reader. PostgreSQL is the reference
source for end-to-end acceptance of the new design.

## Implemented batch workflow

The framework runs metadata-configured, Spark-native Source-to-Bronze deliveries. Runs select an optional named group, explicit configuration IDs, or a subset within a group.
This supports targeted development/debugging and teams without named execution groups.
The launcher loads enabled parameters before preparation. Direct ID selection supports targeted
development and debugging against registered configurations.
The control manager prepares a fresh execution group from supplied configuration,
allocating one `pipeline_run_id` for every explicit Run. Each configured table execution is keyed by
`(pipeline_run_id, source_to_bronze_config_id)`; the pipeline ID is shared by all tables in the
group. There are no per-table Bronze-run or delivery IDs. Each physical write invocation is an
ordinary append; repeating it may append duplicates, which is accepted behavior. Business rows
remain in Spark/Delta. Only bounded, versioned evidence crosses the SQL control-plane boundary.

The current implementation supports:

- Delta Sharing snapshots and timestamp intervals with a pinned source version
- JDBC snapshots, timestamp intervals, integral IDs and composite timestamp/ID keys
- SQL Server CDC via bounded LSN ranges
- TOKEN and VERSION templates with deployment-supplied source adapters
- optional run-scoped [Delta staging](architecture/SOURCE_TO_BRONZE_PIPELINE.md#optional-delta-staging) before validation
- strict or additive-nullable schema validation;
- ordinary append-only Delta event-log or snapshot deliveries without framework deduplication;
- `not_null@1` data quality with warning or publication-failing behavior; and
- `row_count_balance@1` reconciliation.

The package supplies no managed HTTP client or version-change service binding.
Bronze quarantine and Gold logic are outside the scope.
Metadata selects registered components by name. Silver processing is future work, with an
[experimental preparation prototype](architecture/BRONZE_TO_SILVER_CONTROL_PLANE.md) for development.

## Extension model

Each source reader interprets its configured mode, validates the reader options, plans a bounded
batch, and returns a Spark DataFrame with any candidate checkpoint position. Runtime handles
Spark validation and publication. Orchestration persists the run evidence and committed position.
Deployment code binds registered reader names to configured reader instances. Credentials stay
in the runtime connection bindings. See the [managed reader contract](architecture/SOURCE_TO_BRONZE_PIPELINE.md#managed-batch-readers).
