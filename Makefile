.DEFAULT_GOAL := dev

# Resolve the project directory before loading the included makefiles.
PROJECT_DIR := $(abspath $(dir $(lastword $(MAKEFILE_LIST))))
COMPOSE := docker compose -f "$(PROJECT_DIR)/compose.yaml"
ALL_DEV := $(COMPOSE) --profile local-mssql --profile postgres-cdc
START_DEV := $(COMPOSE) up --wait dev

include $(PROJECT_DIR)/make/dev.mk
include $(PROJECT_DIR)/make/control-db.mk
include $(PROJECT_DIR)/make/mssql-cdc.mk
include $(PROJECT_DIR)/make/postgres-cdc.mk
