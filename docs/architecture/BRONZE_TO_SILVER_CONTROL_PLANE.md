# Bronze-to-Silver control plane

**Status: Future design and implementation.**

The repository contains an experimental preparation prototype under
[`consumer`](../../src/enterprise_fabric_framework/consumer) and a
[Silver preparation example](../../examples/prepare_bronze_to_silver_execution_group.py).
Development can use it to explore which consumers are ready after a Bronze run. Silver processing,
checkpoint advancement, publication, and recovery remain future work. The supported deployment
path ends with the [Bronze group result](SOURCE_TO_BRONZE_PIPELINE.md#public-runtime).

## Preparation prototype

The optional [prototype DDL](../../init/control_plane/004_silver_preparation.sql) creates
`metadata.bronze_to_silver_config`, `metadata.bronze_to_silver_dependency`, and
`control.silver_run` after the Bronze schema is installed. The configuration requires
`bronze_to_silver_config_id`, `execution_group_id`, `dataset_id`, `bronze_relation_ref`,
`silver_relation_ref`, `checkpoint_ref`, and `load_strategy`.
The selectable strategy names in the prototype are `APPEND`, `SCD1`, `SCD2`, and `REPLACE`.

The prototype accepts a group, consumer IDs, or both. Each preparation gets a fresh pipeline run
ID and records one `READY` or `SKIPPED` decision per selected consumer. Explicit dependencies
are checked against the supplied completed Bronze run. The prototype also records an explicit
`ignore_dependencies` override for development. The decisions describe preparation only.

The SQL allocation request omits `schema_version` on the group and execution wrappers.
Each stored `config` keeps its version. The full preparation output retains version 1 on
both wrappers for the parent pipeline.

The PostgreSQL example's `all` mode invokes this prototype after Bronze. Its `silver_only` mode
invokes the prototype directly. Both are development paths.

## Future processing contracts

Design consumer-owned progress, bounded input selection, publication evidence, and recovery
together with the [Silver lifecycle](BRONZE_TO_SILVER_LIFE_CYCLE.md). Keep each consumer's
configuration and execution independent so multiple consumers can read the same Bronze relation.
