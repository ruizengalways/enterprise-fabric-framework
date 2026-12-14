SUITE := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))
COMPOSE := SOURCE_TEST_UID=$$(id -u) SOURCE_TEST_GID=$$(id -g) docker compose -f "$(SUITE)compose.yaml"
RUN := $(COMPOSE) run --rm --no-deps runner
SOURCE ?= public
PYTHON ?= python3

.PHONY: build sources postgres delta-sharing smoke stop reset-postgres

# Build one shared Spark image for the connection tests.
build:
	mkdir -p "$(SUITE)runs"
	$(COMPOSE) build runner

# List the data sources and their websites without starting Docker.
sources:
	@$(PYTHON) "$(SUITE)run.py" list

# Start the bundled database when no custom target is configured.
postgres: build
ifeq ($(strip $(SOURCE_TEST_POSTGRES_JDBC_URL)),)
	$(COMPOSE) up -d --wait postgres
endif
	$(RUN) postgres

# Check the configured or public Delta Sharing provider.
delta-sharing: build
	$(RUN) delta-sharing

# Run read-only checks using the existing image and the bind-mounted source.
# Start the bundled PostgreSQL only when selected without a custom URL.
smoke:
	mkdir -p "$(SUITE)runs"
	@docker image inspect efb-source-tests:local >/dev/null 2>&1 || $(COMPOSE) build runner
ifeq ($(strip $(SOURCE_TEST_POSTGRES_JDBC_URL)),)
ifneq ($(filter local-postgres postgres all,$(SOURCE)),)
	$(COMPOSE) up -d --wait postgres
endif
endif
	$(RUN) smoke "$(SOURCE)"

# Stop the isolated suite while keeping its database and saved reports.
stop:
	$(COMPOSE) --profile postgres down

# Remove just the isolated PostgreSQL service and database volume. Keep saved reports.
reset-postgres: stop
	$(COMPOSE) --profile postgres down --volumes
