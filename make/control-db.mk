.PHONY: control-db purge-control-db

# Start SQL Server and wait for the control-plane schemas to be installed.
control-db:
	$(COMPOSE) up -d mssql-control-plane-init
	$(COMPOSE) wait mssql-control-plane-init

# Drop only the local control database. Recreate it with make control-db.
purge-control-db:
	$(COMPOSE) up --wait mssql
	$(COMPOSE) exec -T mssql sh -ec 'export SQLCMDPASSWORD="$$MSSQL_SA_PASSWORD"; \
		exec /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b -d master \
		-Q "DROP DATABASE IF EXISTS [fabric_control]"'
