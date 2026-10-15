"""Thin Fabric launcher for a fresh Source-to-Bronze execution group.

Required environment values:

* ``CONTROL_PLANE_CONNECTION_STRING``: mssql-python connection string using an Entra mode;
  required by the default control-manager builder.
* ``EXECUTION_GROUP_ID`` and/or ``SOURCE_TO_BRONZE_CONFIG_IDS``: required in control-table mode.
  IDs use a JSON array, e.g. ["crm_customers", "crm_orders"]. With both, IDs must belong
  to the enabled group. IDs alone need no group. Neither may select disabled configurations.
* ``WORKER_ID``: stable identity for this Fabric job attempt.
* ``CRM_JDBC_PASSWORD``: password for the explicitly configured CRM JDBC connection.

``CONFIG_SOURCE`` defaults to ``control_table``. Set ``CONFIG_SOURCE=inline`` and edit
``development_configurations()`` to supply parameters without metadata loading. Optionally supply
``INLINE_CONFIGURATIONS`` as a JSON object (or dict via settings). Inline mode forbids group/ID
selectors. SQL state/lease/cursor/result persistence still occurs.

Edit ``build_dependencies`` to set the JDBC URL/user, Delta Sharing profile path, and reader
names for your deployment. This example registers ``crm_jdbc`` and ``partner_share`` explicitly;
it creates both readers at startup. Optional ``CURSOR_LEASE_ENABLED`` defaults to true;
set false only when the project provides external cursor mutual exclusion.
``LEASE_RENEWAL_INTERVAL_SECONDS`` defaults to 120 and must be positive and finite.

Schedule ``main()`` directly. Its body shows the complete launcher workflow. For development,
replace its settings input with ``SqlBronzeExecutionSettings.from_mapping({...})``.
Capture parameters come from the control table; source metadata and credentials are obtained
by the selected reader at runtime. The runner invokes ``build_runtime`` for each table;
component selection happens there, and each data runtime receives fixed concrete implementations.
"""

from __future__ import annotations

import os
from functools import partial
from collections.abc import Mapping
from typing import Any

from pydantic import Secret

from enterprise_fabric_framework.connector import FabricSqlDatabase
from enterprise_fabric_framework.control_plane import (
    SqlBronzeControlPlaneManager,
)
from enterprise_fabric_framework.orchestration import (
    SqlBronzeExecutionSettings,
    ProducerExecutionGroupRunner,
    ProducerExecutionDependencies,
    build_runtime,
)
from enterprise_fabric_framework.producer.capture import DefaultCaptureMethodResolver
from enterprise_fabric_framework.producer.readers import JdbcReader, DeltaSharingReader
from enterprise_fabric_framework.producer_api import ExecutionGroupResult, ProducerExecutionSpec
from enterprise_fabric_framework.producer.writers import DefaultBronzeWriterResolver
from enterprise_fabric_framework.quality import DefaultQualityEvaluatorResolver
from enterprise_fabric_framework.reconciliation import (
    DefaultReconciliationEvaluatorResolver,
    FrozenReconciliationRule,
)
from enterprise_fabric_framework.schema import FrozenSchemaColumn, FrozenSchemaPolicy, SparkSchemaValidator


def build_control_manager(
    *,
    connection_string: Secret[str],
    commit_metadata_enabled: bool,
    cursor_lease_enabled: bool,
) -> SqlBronzeControlPlaneManager:
    """Choose the team's control-table implementation independently of data components."""

    return SqlBronzeControlPlaneManager(
        FabricSqlDatabase(connection_string.get_secret_value()).connect,
        commit_metadata_enabled=commit_metadata_enabled,
        cursor_lease_enabled=cursor_lease_enabled,
    )


def build_dependencies(
    spark: Any,
    environment: Mapping[str, str],
) -> ProducerExecutionDependencies:
    """Choose concrete components here when developing team-specific implementations."""

    readers = {
        "crm_jdbc": JdbcReader(
            spark,
            url="jdbc:sqlserver://crm.example:1433;databaseName=crm",
            username="bronze_reader",
            # Replace this explicit lookup with your team's secret-provider call if needed.
            password=environment["CRM_JDBC_PASSWORD"],
            options={
                "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
                "fetchsize": "1000",
            },
        ),
        "partner_share": DeltaSharingReader(spark, profile_path="/path/to/partner.share"),
    }

    return ProducerExecutionDependencies(
        source_readers=readers,
        bronze_writer_resolver=DefaultBronzeWriterResolver(),
        schema_validator=SparkSchemaValidator(),
        capture_method_resolver=DefaultCaptureMethodResolver(),
        quality_evaluator_resolver=DefaultQualityEvaluatorResolver(),
        reconciliation_evaluator_resolver=DefaultReconciliationEvaluatorResolver(),
        # Set optional commit_evidence_resolver here if needed.
    )


def development_configurations() -> dict[str, ProducerExecutionSpec]:
    """Edit this one place for inline development; use separate IDs/targets from production."""

    return {
        "dev_customers": ProducerExecutionSpec(
            source_reader_name="crm_jdbc",
            source_object_ref="dbo.customers",
            bronze_relation_ref="bronze_dev.customers",
            capture_mode="FULL",
            capture_method_ref="full@1",
            bronze_representation="SNAPSHOT",
            bronze_writer_ref="delta_snapshot@1",
            schema_policy=FrozenSchemaPolicy(
                schema_ref="schema.dev_customers@1",
                mode="STRICT",
                columns=(FrozenSchemaColumn(name="customer_id", data_type="bigint", nullable=False),),
            ),
            reconciliation_rules=(FrozenReconciliationRule(
                rule_id="source-target-count", capability_ref="row_count_balance@1", rule_order=1,
            ),),
        ),
    }


def main() -> ExecutionGroupResult:
    """Show the scheduled workflow; keep table lifecycle and data processing in the package."""

    # Validate invocation settings before starting Spark or constructing components.
    settings = SqlBronzeExecutionSettings.from_mapping(os.environ)

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()

    # 1. Create control and data components.
    manager = build_control_manager(
        connection_string=settings.control_plane_connection_string,
        commit_metadata_enabled=settings.commit_metadata_enabled,
        cursor_lease_enabled=settings.cursor_lease_enabled,
    )
    dependencies = build_dependencies(spark, os.environ)

    # 2. Obtain this Run's table configurations.
    if settings.config_source == "control_table":
        configurations = manager.load_configurations(
            execution_group_id=settings.execution_group_id,
            source_to_bronze_config_ids=settings.source_to_bronze_config_ids,
        )
    else:
        configurations = (
            settings.inline_configurations
            if settings.inline_configurations is not None else development_configurations()
        )

    # 3. Prepare a fresh Run from the explicit configurations.
    execution_group = manager.prepare_execution(
        configurations=configurations,
        execution_group_id=settings.execution_group_id,
        config_source=settings.config_source,
        verbose=settings.verbose,
        save_snapshot=settings.save_snapshot,
        source_reader_names=frozenset(dependencies.source_readers),
    )

    # 4. Build the executor and run; the runner owns each table's control lifecycle.
    runner = ProducerExecutionGroupRunner(
        execution_coordinator=manager,
        result_handler=manager.result_handler,
        runtime_builder=partial(build_runtime, dependencies=dependencies),
        lease_renewal_interval_seconds=settings.lease_renewal_interval_seconds,
    )
    result = runner.run(
        execution_group,
        worker_id=settings.worker_id,
    )

    print(result.to_json())
    return result


if __name__ == "__main__":
    main()
