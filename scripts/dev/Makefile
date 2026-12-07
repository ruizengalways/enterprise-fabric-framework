SHELL := /bin/sh
ROOT := $(abspath $(dir $(lastword $(MAKEFILE_LIST)))/../..)
IMAGE ?= enterprise-fabric-sql-dev
CONTAINER ?= enterprise-fabric-sql-dev
PORT ?= 1433
VOLUME ?= enterprise-fabric-sql-dev
SQLCMD := /opt/mssql-tools18/bin/sqlcmd
CONNECT := export SQLCMDPASSWORD="$$MSSQL_SA_PASSWORD"; $(SQLCMD) -S localhost -U sa -C -b

.PHONY: build up init down logs
build:
	docker build -t "$(IMAGE)" "$(ROOT)/scripts/dev"

up: build
	@test -n "$$MSSQL_SA_PASSWORD" || { printf '%s\n' 'Export MSSQL_SA_PASSWORD before starting SQL Server.'; exit 1; }
	docker run -d --name "$(CONTAINER)" -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD \
		-p 127.0.0.1:$(PORT):1433 --mount "source=$(VOLUME),target=/var/opt/mssql" \
		--mount "type=bind,source=$(ROOT)/init/control_plane,target=/init,readonly" "$(IMAGE)"

init:
	@for attempt in $$(seq 1 60); do \
		if docker exec "$(CONTAINER)" sh -c '$(CONNECT) -Q "SELECT 1"' >/dev/null 2>&1; then break; fi; \
		if [ "$$attempt" -eq 60 ]; then printf '%s\n' 'SQL Server did not become ready.'; exit 1; fi; \
		sleep 1; \
	done
	docker exec "$(CONTAINER)" sh -c '$(CONNECT) -Q "$$1"' sh "IF DB_ID(N'fabric_control') IS NULL CREATE DATABASE fabric_control"
	docker exec "$(CONTAINER)" sh -ec 'export SQLCMDPASSWORD="$$MSSQL_SA_PASSWORD"; \
		for script in /init/*.sql; do $(SQLCMD) -S localhost -U sa -C -b -d fabric_control -i "$$script"; done'

down:
	docker rm -f "$(CONTAINER)"

logs:
	docker logs "$(CONTAINER)"
