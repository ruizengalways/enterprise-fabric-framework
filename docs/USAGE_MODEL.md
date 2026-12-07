# Usage model

## Repository scope

This repository owns bounded batch processing from Source to Bronze and from Bronze to Silver in
Microsoft Fabric. Streaming ingestion, processing, and their control state belong in a separate
repository. A batch Silver consumer may read a compatible Bronze Delta relation published by an
external streaming job.

## Current production use case

The framework runs metadata-configured, Spark-native Source-to-Bronze deliveries in Microsoft
Fabric. Runs select an optional named group, explicit configuration IDs, or a subset within a group.
This supports targeted development/debugging and teams without named execution groups.
The launcher loads enabled parameters before preparation. Direct ID selection supports targeted
development and debugging against registered configurations.
The control manager prepares a fresh execution group from supplied configuration,
allocating one `pipeline_run_id` for every explicit Run. Each configured table execution is keyed by
`(pipeline_run_id, source_to_bronze_config_id)`; the pipeline ID is shared by all tables in the
group. There are no per-table Bronze-run or delivery IDs. Each physical write invocation is an
ordinary append; repeating it may append duplicates, which is accepted behavior. Business rows
remain in Spark/Delta. Only bounded, versioned evidence crosses the SQL control-plane boundary.

The certified first slice supports:

- Delta Sharing `FULL` and inclusive-lower/exclusive-upper `WATERMARK` reads with the reader obtaining a provider-supported
  source version;
- JDBC `FULL` and inclusive-lower/exclusive-upper `WATERMARK` reads from a dotted table identifier,
  with connection settings supplied to configured reader instances; retry stability depends on source
  snapshot/isolation guarantees because JDBC does not expose a source version here;
- bounded SQL Server native `CDC` reads with a committed LSN cursor and append-only Bronze
  change history for deployments that schedule incremental loads;
- strict or additive-nullable schema validation;
- ordinary append-only Delta event-log or snapshot deliveries without framework deduplication;
- `not_null@1` data quality with warning or publication-failing behavior; and
- `row_count_balance@1` reconciliation.

Silver control-plane preparation additionally supports optional explicit Bronze-Run dependency
checks, independent ready/skipped decisions, and an audited dependency override. This serves
partial upstream failure and externally managed Bronze input use cases. See
[the canonical control-plane contract](architecture/BRONZE_TO_SILVER_CONTROL_PLANE.md#bronze-to-silver-configuration).
It does not execute Silver processing.

HTTP ingestion, Bronze quarantine, Silver execution, Gold logic, and Fabric
workspace items are outside this milestone. Metadata cannot select arbitrary Python or SQL.

## Shared Bronze use case

One retained append-only Bronze relation may feed independent Silver v1 and v2 configurations.
Each consumer owns a distinct target and may progress independently. Producer
plans, manifests, cursors, and leases never contain Silver progress and the producer does not fan
out or coordinate Silver versions.

## Extension model

A per-table composition function resolves concrete components and constructs a lightweight runtime
for each table attempt. The data runtime receives those fixed components and control-derived
values, not a manager, component-selection resolver or reader mapping.
Outer orchestration owns leases, cursor reads/updates and result persistence. Team control-table
adaptation stays in individual manager methods or SQL mappings returning standard contracts.


Company-specific implementations subclass the published abstract boundaries and extend or replace
the resolver in the package that owns that implementation type. Each package publishes its own
stable, business-neutral implementation references. Credentials are
resolved at runtime from Fabric Environment or Variable Library bindings and are never frozen in
execution context. Metadata cannot name Python modules or implementation classes. Capture policies calculate read selections independently of transport; readers obtain source
metadata and execute those selections. The default timestamp watermark policy uses a configured
initial value, configurable lookback, and UTC run start as its ceiling. The launcher selects
the default capture algorithm by mode. Deployments can compose custom policies through the
runtime builder. `SourceReaderResolver` uses an explicit mapping of source reader names to classes
in `producer/readers/reader_resolver.py`. Add new resolver-supported readers to that mapping. The
deployment supplies connection parameters. The resolver validates the read mode and lazily reuses
one instance per reader name. Launchers can also provide reader instances directly.
