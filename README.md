# Enterprise Fabric Framework

A Spark-first Microsoft Fabric framework for:

```text
enterprise source -> Bronze -> Silver
```

The current production slice prepares fresh Delta Sharing or JDBC ingestion runs from enabled
metadata and writes append-only Bronze Delta tables. Each retry reuses its prepared context; a new
Run receives a fresh pipeline identity and may append overlapping data. Business-data semantics run only in Spark/Delta; the project does not maintain
an in-memory Python implementation or test oracle. Silver control-plane preparation supports optional upstream dependency checks; Silver data
execution remains deferred. Gold models remain in domain repositories.

## Start here

- [Documentation index](docs/README.md)
- [Expected usage model](docs/USAGE_MODEL.md)
- [System architecture](docs/architecture/SYSTEM.md)

Coding agents must also follow [AGENTS.md](AGENTS.md).

## Repository areas

```text
docs/                       canonical architecture, decisions and runbooks
src/enterprise_fabric_framework/
  contracts/                shared JSON primitives and references
  producer_api/             canonical producer execution and result contracts
  metadata/                 metadata ownership boundary
  connector/                physical connection creation and health checks
  control_plane/            abstract managers, leases and configurable SQL adapter
  orchestration/            execution-group loop
  producer/                 Source-to-Bronze boundaries, readers, writers and runtime
  consumer/                 deferred Bronze-to-Silver models and execution scaffolding
  quality/                  shared DQ rules, evidence and distributed evaluation
  reconciliation/           shared reconciliation rules, evidence and evaluation
  schema/                   shared schema policies, evidence, validation and hashing
  utils/                    bounded deterministic utilities
sql/control_plane/          clean-install SQL schema artifacts
tests/                      bounded contract and orchestration verification
```

Detailed ownership and the target package tree are canonical in
[SYSTEM.md](docs/architecture/SYSTEM.md). Test layout is canonical in
[TESTING.md](docs/architecture/TESTING.md).

## Repository boundary

This is the reusable framework repository. A production domain has its own repository, isolated
Dev/UAT/Prod workspaces and a control-plane implementation. The framework supplies a default SQL
adapter, while a deployment may provide another adapter that satisfies the same typed port.
Domain repositories own Fabric items, idempotent metadata desired state and Gold logic. Stable
implementation references are resolved by released code in the package that owns each type; SQL
metadata never selects Python modules or classes.

## License

Copyright (c) 2026 Rui Zeng. Licensed under the [MIT License](LICENSE).
Copies or substantial portions of this software must retain the copyright and permission
notices, including copies used internally.
