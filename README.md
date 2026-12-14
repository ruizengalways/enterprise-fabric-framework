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

`sql-init` runs as a one-shot service. Its creation scripts preserve existing tables and rows.
For a changed development schema, use a fresh control database. To recreate a disposable
`fabric_control`, first close active sessions and run `make purge-control-db`, then
`make control-db`. The purge deletes all tables and data in that database.

Connect from a local SQL client to `127.0.0.1,1433` with database `fabric_control`, user `sa`,
and the local password in [`compose.yaml`](compose.yaml). Set `FABRIC_CONTROL_SQL_PORT` if port
1433 is in use. From the Compose network the SQL address is `sql,1433`.

### Development dataset seeds

Use `init/seeds/<dataset>/control_plane/` for registered configurations and
`init/seeds/<dataset>/content/` for mock source tables, sample rows and scripts that simulate
changes. Public sources with live data need no content seed.

| Dataset | Control plane | Content |
|---|---|---|
| `local_mssql` | [FULL and INCREMENTAL (TIMESTAMP) configurations](init/seeds/local_mssql/control_plane/source_to_bronze.sql) and [customer LSN and TIMESTAMP configurations](init/seeds/local_mssql/control_plane/cdc.sql) | [Sample records](init/seeds/local_mssql/content/records.sql) and [customer CDC fixtures](init/seeds/local_mssql/content/cdc) |
| `local_postgresql` | [FULL and INCREMENTAL (TIMESTAMP) configurations](init/seeds/local_postgresql/control_plane/source_to_bronze.sql) | [Customer fixtures and change simulation](init/seeds/local_postgresql/content) |

### Local MSSQL CDC

Run one paired change transaction, then inspect the two source reads with Spark.

```bash
make mssql-cdc-step
make mssql-cdc-read
```

`make dev-local-mssql` initializes the `local_mssql_cdc` source database. Use `make mssql-cdc`
to initialize that source by itself.
`make mssql-cdc-changes` applies a transaction every three seconds until interrupted. Each
transaction flips customer 1's status, inserts a customer and removes the oldest other active
customer. The same keys and UTC timestamps are used across both fixtures.

| Read | Source and result |
|---|---|
| Native CDC | `dbo.customer` physically deletes the row. The reader exposes its change images in the selected LSN interval. |
| JDBC watermark | `dbo.customer_soft_delete` retains the deleted row and updates `updated_at`. The reader exposes matching rows and their `is_deleted` flags. |

Run `make mssql-cdc-ingest` to ingest the local CDC and watermark fixtures through the
managed launcher. Native CDC capture is asynchronous. The inspection command displays retained CDC images and inferred watermark change
types in Spark. Its default
JDBC interval runs from 2000-01-01 UTC to the start of the read. To try a narrower interval, run
`docker compose exec dev python dev/mssql_cdc/read.py --since 2026-01-01T00:00:00Z`,
substituting the UTC timestamp from which to read.

### Local PostgreSQL CDC

Start the PostgreSQL development environment and open its source SQL prompt from the repository root.

```bash
make dev-local-postgres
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
Use `updated_at` as the watermark for both tables. `make postgres-cdc` starts the PostgreSQL
fixture by itself and applies the fixture scripts to existing databases as well.

Run `make postgres-cdc-read` to show the latest changes within a fixed WAL boundary through
the Spark reader. You can also inspect the raw decoded events directly in `psql`.

```sql
SELECT lsn, xid, data
FROM pg_logical_slot_peek_changes('customer_cdc', pg_current_wal_flush_lsn(), NULL);
```

Both development reads preserve the slot position for replay. The slot retains WAL, so use this
fixture for short local runs. See the [reader contract](docs/architecture/SOURCE_TO_BRONZE_PIPELINE.md#managed-batch-readers).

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
