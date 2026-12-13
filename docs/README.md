# Documentation index

Start with the [explicit PostgreSQL entry point](../examples/source_to_bronze/postgresql_single_activity/ingest_postgresql_to_bronze.py).
It runs Source-to-Bronze from configuration selection through the final table and group results.

Compare the [two PostgreSQL templates](../examples/source_to_bronze/README.md). When adding a
source, follow the [paired examples and shared backend requirements](architecture/SOURCE_TO_BRONZE_PIPELINE.md#paired-examples-and-shared-backend).

## Current Source-to-Bronze documentation

1. [Usage model](USAGE_MODEL.md) defines the supported scope.
2. [Source-to-Bronze pipeline](architecture/SOURCE_TO_BRONZE_PIPELINE.md) follows the entry point
   and maps its calls to Fabric activities and Databricks tasks. See the
   [batch reader templates](architecture/SOURCE_TO_BRONZE_PIPELINE.md#batch-reader-templates)
   for configuration examples and adapter requirements.
3. [Source-to-Bronze control plane](architecture/SOURCE_TO_BRONZE_CONTROL_PLANE.md) defines the
   SQL profile, persisted state and checkpoint commit rules.
4. [Source-to-Bronze lifecycle](architecture/SOURCE_TO_BRONZE_LIFE_CYCLE.md) describes source fidelity.
5. [Bronze verification](operations/FABRIC_UAT.md) covers local tests and deployment acceptance.

Component references cover [schema validation](components/schema-management.md),
[data quality](components/data-quality.md), and [reconciliation](components/reconciliation.md).
Record unresolved contract choices in [Open decisions](decisions/OPEN.md).

## Implementation planning

The [Source-to-Bronze review and checklist](SOURCE_TO_BRONZE_REVIEW.md) tracks findings,
proposed changes and acceptance checks in implementation order (Chinese).

## Future design and implementation

Silver is outside the supported workflow. The
[control-plane notes](architecture/BRONZE_TO_SILVER_CONTROL_PLANE.md) describe the experimental
preparation prototype. The [Silver lifecycle](architecture/BRONZE_TO_SILVER_LIFE_CYCLE.md)
retains the design questions for a future processing implementation.
