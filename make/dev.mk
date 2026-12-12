.PHONY: dev dev-local-mssql dev-local-postgres stop clean reset purge

# Start the selected source, register its configurations, and start the Spark container.
dev: dev-local-mssql

dev-local-mssql: mssql-cdc
	$(COMPOSE) up -d local-mssql-seed
	$(COMPOSE) wait local-mssql-seed
	FABRIC_DEV_EXECUTION_GROUP=local_mssql $(START_DEV)

dev-local-postgres: postgres-cdc
	$(COMPOSE) up -d local-postgres-seed
	$(COMPOSE) wait local-postgres-seed
	FABRIC_DEV_EXECUTION_GROUP=local_postgresql $(START_DEV)

# Stop and remove project containers while retaining data volumes and images.
stop:
	$(ALL_DEV) down

# Remove project-built images while keeping SQL data and Spark/Delta state.
clean:
	$(ALL_DEV) down --rmi local

# Delete local data volumes, then start and seed a fresh environment.
reset:
	$(ALL_DEV) down --volumes
	$(MAKE) -C "$(PROJECT_DIR)" dev

# Delete project data volumes and built images and leave development stopped.
# Docker manages shared base images and build cache separately.
purge:
	$(ALL_DEV) down --volumes --rmi local
