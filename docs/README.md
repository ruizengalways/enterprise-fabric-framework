# Documentation index

Read these documents in order before changing architecture or runtime behavior:

1. [Usage model](USAGE_MODEL.md) — supported use cases and repository boundary.
2. [System architecture](architecture/SYSTEM.md) — components and dependency rules.
3. [Source-to-Bronze pipeline](architecture/SOURCE_TO_BRONZE_PIPELINE.md) — current runtime.
4. [Control plane](architecture/CONTROL_PLANE.md) — canonical table/field dictionary, allowed
   values, relationships, clean-database setup, prepared executions, and SQL API; deferred contracts are
   explicitly marked.
5. [Source-to-Bronze lifecycle](architecture/SOURCE_TO_BRONZE_LIFE_CYCLE.md) — data semantics.
6. [Bronze-to-Silver lifecycle](architecture/BRONZE_TO_SILVER_LIFE_CYCLE.md) — future consumer
   processing contract; preparation is documented in Control plane, data execution remains deferred.
7. [Testing](architecture/TESTING.md) and [Fabric UAT](operations/FABRIC_UAT.md).

Deployment adaptation:

- [Company control-plane mapping](operations/CONTROL_PLANE_MAPPING.md) — company-owned Python
  mappings, SQL statement profiles, and manager overrides for existing control tables.

Component references:

- [Data quality](components/data-quality.md)
- [Reconciliation](components/reconciliation.md)
- [Schema management](components/schema-management.md)

Unresolved contract choices belong only in [Open decisions](decisions/OPEN.md).
