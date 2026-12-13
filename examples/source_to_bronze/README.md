# Source-to-Bronze templates

Use the [paired examples and shared backend requirements](../../docs/architecture/SOURCE_TO_BRONZE_PIPELINE.md#paired-examples-and-shared-backend)
when adding a source. The PostgreSQL examples below show both execution styles.

## PostgreSQL

Start from the repository root with `make dev-local-postgres`. This starts the development
environment and installs the PostgreSQL fixture. Use separate configurations or a fresh
fixture when comparing the two templates. Both write real Bronze data and advance the same
SQL checkpoints for a given configuration. Run only one parent at a time.

| Template | Start reading here | Choose it when |
|---|---|---|
| [Single activity](postgresql_single_activity/) | [ingest_postgresql](postgresql_single_activity/ingest_postgresql_to_bronze.py) | You want to follow every operation in one session. |
| [Multiple activities](postgresql_multi_activity/) | [run_local](postgresql_multi_activity/run_local.py) | You want independent Python processes or a template for notebook tasks. |

Both use the same [framework runtime](../../docs/architecture/SOURCE_TO_BRONZE_PIPELINE.md)
and [control plane](../../docs/architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md).
Only routing metadata crosses process boundaries. Keep deployment credentials local to each task.
