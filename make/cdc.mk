.PHONY: mssql-cdc mssql-cdc-show mssql-cdc-step mssql-cdc-changes mssql-cdc-ingest
.PHONY: postgres-cdc postgres-cdc-show postgres-cdc-step postgres-cdc-changes

SQLCMD = $(COMPOSE) exec -T mssql sh -ec 'export SQLCMDPASSWORD="$$MSSQL_SA_PASSWORD"; \
    exec /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b -s "|" "$$@"' sqlcmd
PSQL = $(COMPOSE) exec -T postgres-cdc psql -X -q -v ON_ERROR_STOP=1 -U source_test -d source_fixture

# Reapply the setup scripts on existing volumes without resetting the sample rows.
mssql-cdc:
	@$(COMPOSE) --progress quiet up --wait mssql
	@$(SQLCMD) -d master -r0 -i /fixtures/cdc/setup.sql > /dev/null
	@echo 'SQL Server ready: local_mssql_cdc'

postgres-cdc:
	@$(COMPOSE) --progress quiet up --wait postgres-cdc
	@$(PSQL) -o /dev/null -f /fixtures/cdc/setup.sql
	@echo 'PostgreSQL ready: source_fixture'

mssql-cdc-show mssql-cdc-step mssql-cdc-changes: mssql-cdc
mssql-cdc-show mssql-cdc-step mssql-cdc-changes: CDC_RUN = $(SQLCMD) -d local_mssql_cdc -i
postgres-cdc-show postgres-cdc-step postgres-cdc-changes: postgres-cdc
postgres-cdc-show postgres-cdc-step postgres-cdc-changes: CDC_RUN = $(PSQL) -f

mssql-cdc-show postgres-cdc-show:
	@$(CDC_RUN) /fixtures/cdc/show.sql

mssql-cdc-step postgres-cdc-step:
	@echo '========== BEFORE =========='
	@$(CDC_RUN) /fixtures/cdc/show.sql
	@echo '========== CHANGES =========='
	@$(CDC_RUN) /fixtures/cdc/mutate.sql
	@echo '========== AFTER =========='
	@$(CDC_RUN) /fixtures/cdc/show.sql

# Keep the loop on the host so Ctrl+C cannot leave a background writer in the container.
mssql-cdc-changes postgres-cdc-changes:
	@echo 'Applying changes every 3 seconds. Press Ctrl+C to stop.'
	@set -e; while :; do \
		$(CDC_RUN) /fixtures/cdc/mutate.sql; \
		sleep 3; \
	done

# Managed MSSQL CDC ingestion uses the development launcher.
mssql-cdc-ingest: dev-local-mssql
	$(COMPOSE) exec -T -e EXECUTION_GROUP_ID=local_mssql_cdc dev python examples/ingest_delta_sharing.py
