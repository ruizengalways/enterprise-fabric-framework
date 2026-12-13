# PostgreSQL as independent activities

Start with [local setup](../README.md). Run the following commands from the repository root.
The default launcher starts an interpreter per task and runs tables serially. Use
`--mode in-process` for debugging. The shared staging root is required in both modes.
Use the Compose Spark volume for staging, the warehouse and the local Hive metastore.

```bash
prefix=examples.source_to_bronze.postgresql_multi_activity
docker compose exec dev python -m "$prefix.run_local" \
  --execution-group-id local_postgresql \
  --staging-root /home/developer/spark-data/staging
```

For an explicit selection, repeat `--config-id`. With no CLI selection the launcher uses
`EXECUTION_GROUP_ID` and `SOURCE_TO_BRONZE_CONFIG_IDS`. Supply `--staging-root` or set
`ENABLE_STAGING=true` and `STAGING_ROOT`. Use `--no-schema`, `--no-data-quality` and
`--no-reconciliation` at preparation time to skip checks.

## Follow one table manually

The following Bash example creates a fresh run for one configuration. It uses Python on
the host to extract routing values. Run it in a new shell after setting `prefix` as above.
The example assumes all checks are enabled. Stop on any failure and follow the recovery
instructions below.

```bash
set -e
task() { docker compose exec -T dev python -m "$prefix.$1" "${@:2}"; }
config=local_postgresql_watermark
task prepare --config-id "$config" --staging-root /home/developer/spark-data/staging \
  --schema --data-quality --reconciliation --output-file /tmp/prepare.json
run=$(docker compose exec -T dev cat /tmp/prepare.json | python3 -c 'import json,sys; print(json.load(sys.stdin)["pipeline_run_id"])')
key=(--pipeline-run-id "$run" --config-id "$config")
task read_source "${key[@]}" --output-file /tmp/capture.json
batch=$(docker compose exec -T dev cat /tmp/capture.json | python3 -c 'import json,sys; print(json.load(sys.stdin)["batch_ref"])')
key+=(--batch-ref "$batch")
task validate_schema "${key[@]}"
task evaluate_quality "${key[@]}"
task publish_bronze "${key[@]}"
task reconcile "${key[@]}"
task finalize_table "${key[@]}"
task finalize_group --pipeline-run-id "$run"
```

Each module also exposes a Python function for a notebook. Follow [run_local.py](run_local.py)
for the exact order, conditions and error routing. A task prints a JSON summary or writes
it to `--output-file`. Use a different output path per invocation when running concurrent tasks.

## Recover a failed activity

An ordinary B1–B5 CLI failure returns a nonzero exit code and a JSON `error` object.
Pass that object as JSON via `--error` to `finalize_table` with the table key and, after
capture, the batch reference. If B4 returns `unconfirmed_manifest`, pass that JSON object
as `--unconfirmed-manifest` alongside `--error`. In Python, catch `ManifestRecordError`
and pass `error=exc.as_contract(), unconfirmed_manifest=exc.manifest` to `finalize_table`.
The failed terminal result also exits nonzero. Continue with
the remaining tables and run `finalize_group` once they finish. The local launcher handles
these branches automatically. If a process disappears, inspect the missing execution in SQL.
Never automatically retry an uncertain append. Check the manifest and Delta history first.

See [handoffs and platform mapping](../../../docs/architecture/SOURCE_TO_BRONZE_PIPELINE.md#independent-postgresql-activities)
and [SQL profile requirements](../../../docs/architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md#stage-result-reads).
