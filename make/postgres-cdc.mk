.PHONY: postgres-cdc postgres-cdc-changes postgres-cdc-read

# Start the optional PostgreSQL source with a local logical decoding slot.
postgres-cdc:
	$(COMPOSE) up --wait postgres-cdc
	$(COMPOSE) exec -T postgres-cdc psql -X -v ON_ERROR_STOP=1 -U source_test -d source_fixture \
		-f /docker-entrypoint-initdb.d/customer.sql -f /docker-entrypoint-initdb.d/soft_delete.sql

# Apply one transaction every three seconds until interrupted.
postgres-cdc-changes: postgres-cdc
	$(COMPOSE) exec postgres-cdc psql -X -v ON_ERROR_STOP=1 -U source_test -d source_fixture -f /fixtures/mutate.sql

# Display a bounded batch from the PostgreSQL slot in Spark.
postgres-cdc-read: START_DEV := $(COMPOSE) up --build --wait dev
postgres-cdc-read: dev-local-postgres
	$(COMPOSE) exec -T dev python scripts/dev/postgres_cdc/read.py
