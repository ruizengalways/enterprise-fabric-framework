.PHONY: mssql-cdc mssql-cdc-step mssql-cdc-changes mssql-cdc-read mssql-cdc-ingest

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

# Inspect retained native CDC and current-row watermark results through Spark.
mssql-cdc-read: dev-local-mssql
	$(COMPOSE) exec -T dev python scripts/dev/mssql_cdc/read.py

# Managed MSSQL CDC ingestion uses the development launcher.
mssql-cdc-ingest: dev-local-mssql
	$(COMPOSE) exec -T -e EXECUTION_GROUP_ID=local_mssql_cdc dev python examples/ingest_delta_sharing.py
