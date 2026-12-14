# Enterprise Fabric Framework

A Spark-first framework for bounded Source-to-Bronze ingestion. The current workflow reads
configured JDBC, Delta Sharing, or SQL Server CDC sources and appends to Bronze Delta.
[Silver design and implementation](docs/architecture/BRONZE_TO_SILVER_LIFE_CYCLE.md) is future work.

## Start here

1. Open the [PostgreSQL entry point](examples/source_to_bronze/postgresql_single_activity/ingest_postgresql_to_bronze.py) and read
   `ingest_postgresql()` for the group flow, then `_ingest_table()` for the table stages.
2. Run the PostgreSQL fixture using the local setup below.
3. Use the [stage handoff guide](docs/architecture/SOURCE_TO_BRONZE_PIPELINE.md#passing-one-table-execution-to-pipeline-activities)
   to move the same calls into Fabric activities or Databricks tasks.

The [documentation index](docs/README.md) lists the current contracts. Coding agents also
follow [AGENTS.md](AGENTS.md).

For independent task examples, compare the [two PostgreSQL templates](examples/source_to_bronze/README.md).

## Local development with Docker Compose

On an x86-64 development machine with Docker, Compose v2 and Make, run from the repository root:

```bash
make dev-local-mssql     # Also the default for make dev
make dev-local-postgres  # Choose this for PostgreSQL development
```

Choose the target for the source you want to develop against. Both targets initialize the SQL
Server control database, prepare JDBC and CDC fixtures for the selected source, and start the
Spark development container with the matching execution group. Run the change simulation or
ingestion commands separately when you want to exercise reads and writes. Existing data volumes
are reused. Python 3.13, Java 17, PySpark, and the JDBC and Delta JARs come from the development image.

For local Compose overrides, copy [`.env.docker.example`](.env.docker.example) to `.env` in the
repository root. Both `make` and direct Compose commands use this file when run from the root.
For a Fabric deployment, see [Fabric dotenv settings](docs/architecture/SOURCE_TO_BRONZE_PIPELINE.md#fabric-dotenv-settings).

After starting a target, open a shell with `docker compose exec dev bash` or connect VS Code
with **Dev Containers: Attach to Running Container** and open `/workspace`. After
`make dev-local-postgres`, use **Ingest registered PostgreSQL tables to Bronze** in VS Code or run
`python -m examples.run_postgresql_pipeline` in the container to exercise both JDBC configurations.

| Command | Effect |
|---|---|
| `make dev` or `make dev-local-mssql` | Start SQL Server and Spark with the `local_mssql` execution group. |
| `make dev-local-postgres` | Start PostgreSQL, SQL Server and Spark with the `local_postgresql` execution group. |
| `make control-db` | Start only SQL Server and initialize the control database. |
| `make purge-control-db` | Drop the local `fabric_control` database and keep the SQL Server instance running. |
| `make stop` | Stop and remove project containers while retaining data and images. |
| `make clean` | Stop development and remove project-built images while retaining data. |
| `make reset` | Delete the project's named volumes, then start the default MSSQL environment. |
| `make purge` | Delete the project's named volumes and project-built images, leaving development stopped. |

The default named volumes hold SQL metadata, cursors, run history, the Spark catalog, Bronze Delta
tables and the optional local PostgreSQL data. `reset` and `purge` permanently delete those named
volumes. Host directories set up as bind mounts retain their files. Docker manages shared base
images and its build cache separately.

If Spark already runs on your host, use `make control-db` from the repository root and follow
the [launcher settings](docs/architecture/SOURCE_TO_BRONZE_PIPELINE.md#launcher-settings).
Compose uses its own SQL volume and credentials. It leaves the previous standalone
`enterprise-fabric-sql-dev` volume untouched. If the old container still uses port 1433,
stop it or set `FABRIC_CONTROL_SQL_PORT` to a free port before starting Compose.

For independent reader health checks, see the [source connection tools](dev/source_connections/README.md).

### Local control database

Run `make control-db` to create `fabric_control` and install the `metadata` and `control` schemas
from [`init/control_plane`](init/control_plane). The Compose volume `sql-data` persists the database
across stops and container recreation.

`mssql-control-plane-init` runs as a one-shot service. Its creation scripts preserve existing tables and rows.
For a changed development schema, use a fresh control database. To recreate a disposable
`fabric_control`, first close active sessions and run `make purge-control-db`, then
`make control-db`. The purge deletes all tables and data in that database.

Connect from a local SQL client to `127.0.0.1,1433` with database `fabric_control`, user `sa`,
and the local password in [`compose.yaml`](compose.yaml). Set `FABRIC_CONTROL_SQL_PORT` if port
1433 is in use. From the Compose network the SQL address is `mssql,1433`.

When upgrading from the old `sql` service, stop its container before starting `mssql`.
Both services use the same `sql-data` volume. Keep the volume to retain existing databases.

### Development dataset seeds

Use `init/seeds/<dataset>/control_plane/` for registered configurations and
`init/seeds/<dataset>/content/` for mock source tables, sample rows and scripts that simulate
changes. Public sources with live data need no content seed.

| Dataset | Control plane | Content |
|---|---|---|
| `local_mssql` | [FULL and INCREMENTAL (TIMESTAMP) configurations](init/seeds/local_mssql/control_plane/source_to_bronze.sql) and [customer LSN and TIMESTAMP configurations](init/seeds/local_mssql/control_plane/cdc.sql) | [Sample records](init/seeds/local_mssql/content/records.sql) and [customer CDC fixtures](init/seeds/local_mssql/content/cdc) |
| `local_postgresql` | [FULL and INCREMENTAL (TIMESTAMP) configurations](init/seeds/local_postgresql/control_plane/source_to_bronze.sql) | [Customer fixtures and change simulation](init/seeds/local_postgresql/content/cdc) |

### Inspect local customer changes

Run these targets from the repository root. Each target starts the selected database if
needed and runs its setup script. Repeating setup preserves existing customer changes.
The commands use `sqlcmd` or `psql` inside the database container. They need no Spark session
and do not publish to Bronze or advance checkpoints.

| Operation | SQL Server | PostgreSQL |
|---|---|---|
| Start and initialize | `make mssql-cdc` | `make postgres-cdc` |
| Show current rows | `make mssql-cdc-show` | `make postgres-cdc-show` |
| Show before, apply one transaction, show after | `make mssql-cdc-step` | `make postgres-cdc-step` |
| Apply a transaction every three seconds until Ctrl+C | `make mssql-cdc-changes` | `make postgres-cdc-changes` |

For a quick comparison, run either `step` command on its own. The first step on fresh
tables changes customer 1 from `active` to `paused`, inserts customer 3 and deletes customer 2.
Compare the two tables in the `AFTER` output. Customer 2 disappears from `customer`.
In `customer_soft_delete` the row remains with `is_deleted` set and a new `updated_at`.
Subsequent steps toggle customer 1, insert a new ID and remove the oldest other active customer.

For continuous changes, run `changes` in one terminal and `show` in another. Stop the loop
before using `step` to isolate a single change. The SQL commands replace the previous
Spark inspection scripts and display current rows in customer ID order with UTC timestamps.

### Local MSSQL CDC

`make dev-local-mssql` also prepares the `local_mssql_cdc` database and registers both
customer configurations. Run `make mssql-cdc-ingest` for managed ingestion.
Native CDC capture on `dbo.customer` is asynchronous, so new events can appear after the
source rows have changed. The JDBC watermark read uses `dbo.customer_soft_delete.updated_at`.

### Local PostgreSQL CDC

`make dev-local-postgres` also prepares the `source_fixture` database and registers the
PostgreSQL configurations. To open a source SQL prompt, run the following command.

```bash
docker compose exec postgres-cdc psql -U source_test -d source_fixture
```

A desktop SQL client can connect to `127.0.0.1:5432`, database `source_fixture`, using
`source_test` and `source_test_local_only`. Set `FABRIC_POSTGRES_CDC_PORT` in the Docker
`.env` to use a different host port. To inspect decoded events without advancing the
`customer_cdc` slot, run the query in `psql`.

```sql
SELECT lsn, xid, data
FROM pg_logical_slot_peek_changes('customer_cdc', pg_current_wal_flush_lsn(), NULL);
```

The slot retains WAL, so use this fixture for short local runs. See the
[reader contract](docs/architecture/SOURCE_TO_BRONZE_PIPELINE.md#standalone-source-tools).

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
