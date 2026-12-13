# PostgreSQL in one activity

After [local setup](../README.md), read [ingest_postgresql](ingest_postgresql_to_bronze.py)
for selection, group preflight and finalization. Follow `_ingest_table` for the SQL evidence
writes, optional checks, Delta append and checkpoint gates.

Run from the repository root. The optional staging flag materializes the capture.

```bash
docker compose exec dev python -m examples.run_postgresql_pipeline \
  --execution-group-id local_postgresql --staging \
  --staging-root /home/developer/spark-data/staging
```

For a notebook, import `ingest_postgresql` from
`examples.source_to_bronze.postgresql_single_activity.ingest_postgresql_to_bronze`.
The original `examples.ingest_postgresql_to_bronze` import remains available.
See [selection, switches and failure handling](../../../docs/architecture/SOURCE_TO_BRONZE_PIPELINE.md#run-the-postgresql-entry-point).
