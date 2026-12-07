# Resolve Compose relative to this Makefile so all targets use the same project file.
COMPOSE := docker compose -f "$(abspath $(dir $(lastword $(MAKEFILE_LIST)))/compose.yaml)"
START_DEV := $(COMPOSE) up --wait dev

.PHONY: dev control-db purge-control-db mssql-cdc mssql-cdc-step mssql-cdc-changes mssql-cdc-ingest mssql-cdc-read \
        postgres-cdc postgres-cdc-changes postgres-cdc-read reset stop clean purge

# Start development, wait for SQL initialization, and reuse existing data volumes.
dev:
	$(START_DEV)

# Start SQL Server and wait for the control-plane schemas to be installed.
control-db:
	$(COMPOSE) up -d sql-init
	$(COMPOSE) wait sql-init

# Drop only the local control database. Recreate it with make control-db.
purge-control-db:
	$(COMPOSE) up --wait sql
	$(COMPOSE) exec -T sql sh -ec 'export SQLCMDPASSWORD="$$MSSQL_SA_PASSWORD"; \
		exec /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b -d master \
		-Q "DROP DATABASE IF EXISTS [fabric_control]"'

# Initialize the SQL Server CDC source database and its two customer tables.
mssql-cdc:
	$(COMPOSE) up --wait sql
	$(COMPOSE) exec -T sql sh -ec 'export SQLCMDPASSWORD="$$MSSQL_SA_PASSWORD"; \
		exec /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b -d master -i /fixtures/cdc/setup.sql'

# Apply one paired native/soft-delete transaction.
mssql-cdc-step: mssql-cdc
	$(COMPOSE) exec -T sql sh -ec 'export SQLCMDPASSWORD="$$MSSQL_SA_PASSWORD"; \
		exec /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b -d local_mssql_cdc -i /fixtures/cdc/mutate.sql'

# Apply the same transaction every three seconds until interrupted.
mssql-cdc-changes: mssql-cdc
	$(COMPOSE) exec sql sh -ec 'export SQLCMDPASSWORD="$$MSSQL_SA_PASSWORD"; \
		while :; do \
			/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b -d local_mssql_cdc -i /fixtures/cdc/mutate.sql; \
			sleep 3; \
		done'

# Managed MSSQL CDC ingestion uses the development launcher.
mssql-cdc-ingest:
	@printf '%s\n' 'The managed MSSQL CDC launcher is under development. Use make mssql-cdc-read to inspect the source.' >&2
	@exit 1

# Inspect retained native CDC and current-row watermark results through Spark.
mssql-cdc-read: mssql-cdc
	$(START_DEV)
	$(COMPOSE) exec -T dev python scripts/dev/mssql_cdc/read.py

# Start the optional PostgreSQL source with a local logical decoding slot.
postgres-cdc:
	$(COMPOSE) up --wait postgres-cdc
	$(COMPOSE) exec -T postgres-cdc psql -X -v ON_ERROR_STOP=1 -U source_test -d source_fixture -f /docker-entrypoint-initdb.d/soft_delete.sql

# Apply one transaction every three seconds until interrupted.
postgres-cdc-changes: postgres-cdc
	$(COMPOSE) exec postgres-cdc psql -X -v ON_ERROR_STOP=1 -U source_test -d source_fixture -f /fixtures/mutate.sql

# Display a bounded batch from the PostgreSQL slot in Spark.
postgres-cdc-read: postgres-cdc
	$(COMPOSE) up --build --wait dev
	$(COMPOSE) exec -T dev python scripts/dev/postgres_cdc/read.py

# Delete local data volumes, then start and seed a fresh environment.
reset:
	$(COMPOSE) --profile postgres-cdc down --volumes
	$(START_DEV)

# Stop and remove project containers while retaining data volumes and images.
stop:
	$(COMPOSE) --profile postgres-cdc down

# Remove project-built images while keeping SQL data and Spark/Delta state.
clean:
	$(COMPOSE) --profile postgres-cdc down --rmi local

# Delete project data volumes and built images and leave development stopped.
# Docker manages shared base images and build cache separately.
purge:
	$(COMPOSE) --profile postgres-cdc down --volumes --rmi local
