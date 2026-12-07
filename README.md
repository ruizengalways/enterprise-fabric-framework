# Enterprise Fabric Framework

A Spark-first Microsoft Fabric framework for [batch data processing](docs/USAGE_MODEL.md#repository-scope).

```text
enterprise source -> Bronze -> Silver
```

The current production slice prepares fresh Delta Sharing, JDBC, or bounded SQL Server CDC runs from enabled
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
  metadata/                 metadata ownership boundary
  control_plane/            Bronze and Silver managers, SQL execution and authentication
  orchestration/            table and group lifecycle, ports and lineage
  producer/                 Source-to-Bronze boundaries, readers, writers and runtime
  consumer/                 deferred Bronze-to-Silver models and execution scaffolding
  quality/                  shared DQ rules, evidence and distributed evaluation
  reconciliation/           shared reconciliation rules, evidence and evaluation
  schema/                   shared schema policies, evidence, validation and hashing
  utils/                    bounded deterministic utilities
init/control_plane/         clean-install SQL schemas
init/seeds/                 local dataset configuration and source fixtures
scripts/dev/                local SQL Server Docker and Make support
tests/                      bounded contract and orchestration verification
```

Detailed ownership and the target package tree are canonical in
[SYSTEM.md](docs/architecture/SYSTEM.md). Test layout is canonical in
[TESTING.md](docs/architecture/TESTING.md).

## Local development with Docker Compose

On an x86-64 development machine with Docker, Compose v2 and Make, run from the repository root:

```bash
make dev
```

This builds the development image when needed, waits for SQL Server, applies the control-plane
DDL, and seeds the `local_mssql` group with FULL and WATERMARK configurations. Python 3.13,
Java 17, PySpark, and the JDBC and Delta JARs come from the image. The first build downloads
dependencies.

For local Compose overrides, copy [`.env.docker.example`](.env.docker.example) to `.env` in the
repository root. Both `make` and direct Compose commands use this file when run from the root.
For a Fabric deployment, see [Fabric dotenv settings](docs/architecture/SOURCE_TO_BRONZE_PIPELINE.md#fabric-dotenv-settings).

In VS Code, choose **Dev Containers: Reopen in Container**. To run PostgreSQL to Bronze, register
the PostgreSQL configurations and supply the [launcher settings](docs/architecture/SOURCE_TO_BRONZE_PIPELINE.md#launcher-settings),
then use **Ingest registered PostgreSQL tables to Bronze** or run
`python -m examples.ingest_postgresql_to_bronze`. From a terminal, `docker compose exec dev bash`
opens a shell in the running development container.

| Command | Effect |
|---|---|
| `make dev` | Start development and reuse existing SQL and Spark state. |
| `make control-db` | Start only SQL Server and initialize the control database. |
| `make purge-control-db` | Drop the local `fabric_control` database and keep the SQL Server instance running. |
| `make stop` | Stop and remove project containers while retaining data and images. |
| `make clean` | Stop development and remove project-built images while retaining data. |
| `make reset` | Delete the project's named volumes, then start and seed development. |
| `make purge` | Delete the project's named volumes and project-built images, leaving development stopped. |

The default named volumes hold SQL metadata, cursors, run history, the Spark catalog, Bronze Delta
tables and the optional local PostgreSQL data. `reset` and `purge` permanently delete those named
volumes. Host directories set up as bind mounts retain their files. Docker manages shared base
images and its build cache separately.

For an existing host Spark environment, see the [Conda manifest](dev_conda_environment.yml),
[SQL Server Makefile](scripts/dev/Makefile), and
[launcher settings](docs/architecture/SOURCE_TO_BRONZE_PIPELINE.md#launcher-settings).

### Local control database

Run `make control-db` to create `fabric_control` and install the `metadata` and `control` schemas
from [`init/control_plane`](init/control_plane). The Compose volume `sql-data` persists the database
across stops and container recreation.

`sql-init` runs as a one-shot service. Repeating `make control-db` reapplies the creation scripts
and preserves existing rows. To wipe the local control database, run `make purge-control-db`,
then `make control-db` to create it again. The purge deletes all tables and data in `fabric_control`.
SQL Server can drop the database after active sessions using it are closed.

Connect from a local SQL client to `127.0.0.1,1433` with database `fabric_control`, user `sa`,
and the local password in [`compose.yaml`](compose.yaml). Set `FABRIC_CONTROL_SQL_PORT` if port
1433 is in use. From the Compose network the SQL address is `sql,1433`.

### Development dataset seeds

Use `init/seeds/<dataset>/control_plane/` for registered configurations and
`init/seeds/<dataset>/content/` for mock source tables, sample rows and scripts that simulate
changes. Public sources with live data need no content seed.

| Dataset | Control plane | Content |
|---|---|---|
| `local_mssql` | [FULL and WATERMARK configurations](init/seeds/local_mssql/control_plane/source_to_bronze.sql) and [managed customer CDC and watermark configurations](init/seeds/local_mssql/control_plane/cdc.sql) | [Sample records](init/seeds/local_mssql/content/records.sql) and [customer CDC fixtures](init/seeds/local_mssql/content/cdc) |
| `local_postgresql` | — | [Customer fixtures and change simulation](init/seeds/local_postgresql/content) |

`make dev` loads the MSSQL configurations and sample records into `fabric_control`. Existing
development volumes can be reused.

### Local MSSQL CDC

Run one paired change transaction, then inspect the two source reads with Spark.

```bash
make mssql-cdc-step
make mssql-cdc-read
```

`make mssql-cdc` initializes the `local_mssql_cdc` source database on the local SQL Server.
`make mssql-cdc-changes` applies a transaction every three seconds until interrupted. Each
transaction flips customer 1's status, inserts a customer and removes the oldest other active
customer. The same keys and UTC timestamps are used across both fixtures.

| Read | Source and result |
|---|---|
| Native CDC | `dbo.customer` physically deletes the row. The reader exposes its change images in the selected LSN interval. |
| JDBC watermark | `dbo.customer_soft_delete` retains the deleted row and updates `updated_at`. The reader exposes matching rows and their `is_deleted` flags. |

Managed MSSQL CDC ingestion shares the development Delta Sharing launcher. Native CDC capture is
asynchronous. The inspection command displays retained CDC images and inferred watermark change
types in Spark. Its default
JDBC interval runs from 2000-01-01 UTC to the start of the read. To try a narrower interval, run
`docker compose exec dev python scripts/dev/mssql_cdc/read.py --since 2026-01-01T00:00:00Z`,
substituting the UTC timestamp from which to read.

### Local PostgreSQL CDC

Start a PostgreSQL source and open its SQL prompt from the repository root.

```bash
make postgres-cdc
docker compose exec postgres-cdc psql -U source_test -d source_fixture
```

Run `TABLE public.customer;` to see the table with hard deletes, or query
`SELECT * FROM public.customer_soft_delete ORDER BY customer_id;` to see rows retained with
`is_deleted = true`. Enter `\watch 2` in `psql` to repeat the previous query every two seconds.
A desktop SQL client can connect to `127.0.0.1:5432`, database
`source_fixture`, using `source_test` and `source_test_local_only`. Set `FABRIC_POSTGRES_CDC_PORT`
in the Docker `.env` to use a different host port.

In another terminal, start automatic changes with `make postgres-cdc-changes` and press Ctrl+C
to stop. Every three seconds, the [mutation SQL](init/seeds/local_postgresql/content/mutate.sql) flips customer
1's status, inserts a new customer and removes the oldest other active customer in each table.
`public.customer` physically deletes that row. `public.customer_soft_delete` keeps it, sets
`is_deleted = true`, and updates `updated_at` so the marker is visible to a JDBC watermark read.
Use `updated_at` as the watermark for both tables. `make postgres-cdc` also adds the soft-delete
table to existing fixture databases.

Run `make postgres-cdc-read` to show the latest changes within a fixed WAL boundary through
the Spark reader. You can also inspect the raw decoded events directly in `psql`.

```sql
SELECT lsn, xid, data
FROM pg_logical_slot_peek_changes('customer_cdc', pg_current_wal_flush_lsn(), NULL);
```

Both development reads preserve the slot position for replay. The slot retains WAL, so use this
fixture for short local runs. See the [reader contract](docs/architecture/SOURCE_TO_BRONZE_PIPELINE.md#capture-policies-and-readers).

### Compose data storage

The top of [`compose.yaml`](compose.yaml) defines the SQL and Spark mounts. Set
`FABRIC_SQL_VOLUME_SOURCE` or `FABRIC_SPARK_VOLUME_SOURCE` in `.env` to use an absolute host
directory. For example, when running Compose from WSL, set
`FABRIC_SPARK_VOLUME_SOURCE=/mnt/d/enterprise-fabric/spark-data` to use a folder on D. Create the
directory and make it writable by the container user before starting Compose. Compose uses the
new path when it recreates the service. Existing contents stay in the previous volume.

For SQL Server, use a named volume or an ext4/XFS directory. To put the existing Docker named
volumes on D under Docker Desktop with WSL 2, change **Settings → Resources → Advanced → Disk image
location**. This is a Docker Desktop setting for its data disk, which includes images and volumes.
[Docker Desktop WSL storage](https://docs.docker.com/desktop/features/wsl/)
· [SQL Server Linux storage requirements](https://learn.microsoft.com/en-us/sql/linux/sql-server-linux-release-notes-2022)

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
