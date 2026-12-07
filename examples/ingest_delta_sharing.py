"""Development example for Delta Sharing, JDBC, and SQL Server CDC into Bronze Delta."""

from __future__ import annotations

import logging
import os
from collections.abc import Callable, Mapping
from math import isfinite

from enterprise_fabric_framework.control_plane import build_source_to_bronze_control_manager
from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.core import validate_selection
from enterprise_fabric_framework.orchestration.fabric_runtime import resolve_fabric_activity_ids
from enterprise_fabric_framework.producer.capture import DefaultCaptureMethodResolver
from enterprise_fabric_framework.producer.contracts import (
    ExecutionGroupResult,
    ExecutionGroupStatus,
    ProducerExecutionSpec,
)
from enterprise_fabric_framework.producer.readers import (
    DeltaSharingReader,
    JdbcReader,
    SourceReader,
    SqlServerCdcReader,
)
from enterprise_fabric_framework.producer.runtime import ProducerRuntime
from enterprise_fabric_framework.producer.writers import (
    DefaultBronzeWriterResolver,
    SparkDeltaCommitEvidenceResolver,
)
from enterprise_fabric_framework.quality import DefaultQualityEvaluatorResolver
from enterprise_fabric_framework.reconciliation import DefaultReconciliationEvaluatorResolver
from enterprise_fabric_framework.schema import SparkSchemaValidator
from enterprise_fabric_framework.utils.environment import (
    load_environment,
    read_env_bool,
    read_env_json_array,
)


def _required(environment: Mapping[str, str], name: str) -> str:
    value = environment.get(name)
    if value is None or not value.strip():
        raise ValueError(f"{name} must be set for the selected source reader")
    return value


def main() -> ExecutionGroupResult:
    try:
        from enterprise_fabric_framework.orchestration import (
            ProducerExecutionDependencies,
            ProducerExecutionGroupRunner,
            build_runtime,
        )
    except ImportError:
        raise SystemExit("The Delta Sharing launcher is under development.") from None

    env = os.environ
    load_environment(env.get("EFB_ENV_FILE"))

    control_plane_mode = env.get("CONTROL_PLANE_MODE", "")
    connection_string = env.get("CONTROL_PLANE_CONNECTION_STRING", "")
    sql_statements_directory = env.get("SQL_STATEMENTS_DIRECTORY", "")
    execution_group_id = env.get("EXECUTION_GROUP_ID")
    source_to_bronze_config_ids = validate_selection(
        execution_group_id, read_env_json_array(env, "SOURCE_TO_BRONZE_CONFIG_IDS"),
    )
    verbose = read_env_bool(env, "VERBOSE", default=True)
    lease_renewal_interval_seconds = float(env.get("LEASE_RENEWAL_INTERVAL_SECONDS", "120"))
    fabric_pipeline_run_id = env.get("FABRIC_PIPELINE_RUN_ID")
    fabric_operation_id = env.get("FABRIC_OPERATION_ID")
    spark_master = env.get("SPARK_MASTER", "local[*]")
    spark_jars_packages = env.get("SPARK_JARS_PACKAGES")

    if not connection_string.strip():
        raise ValueError("CONTROL_PLANE_CONNECTION_STRING must be set")
    if not sql_statements_directory.strip():
        raise ValueError("SQL_STATEMENTS_DIRECTORY must be set")
    if not isfinite(lease_renewal_interval_seconds) or lease_renewal_interval_seconds <= 0:
        raise ValueError("LEASE_RENEWAL_INTERVAL_SECONDS must be positive and finite")

    logging.basicConfig(level=logging.INFO if verbose else logging.WARNING)
    manager = build_source_to_bronze_control_manager(
        control_plane_mode,
        connection_string,
        sql_statements_directory=sql_statements_directory,
    )
    fabric_pipeline_run_id, fabric_operation_id = resolve_fabric_activity_ids(
        control_plane_mode,
        pipeline_run_id=fabric_pipeline_run_id,
        operation_id=fabric_operation_id,
    )
    if not manager.health_check(verbose=verbose):
        raise RuntimeError("the control-plane health check returned no row")

    configurations = manager.load_configurations(
        execution_group_id,
        source_to_bronze_config_ids=source_to_bronze_config_ids,
    )

    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName("Enterprise Fabric Bronze").config(
        "spark.sql.session.timeZone",
        "UTC",
    )
    if control_plane_mode != "FABRIC":
        builder = (
            builder.master(spark_master)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
            )
        )
    if spark_jars_packages:
        builder = builder.config("spark.jars.packages", spark_jars_packages)
    spark = builder.getOrCreate()

    required_readers = {spec.source_reader for spec in configurations.values()}
    reader_factories: dict[str, Callable[[], SourceReader]] = {
        "partner_share": lambda: DeltaSharingReader(
            spark,
            profile_path=_required(env, "DELTA_SHARING_PROFILE"),
        ),
        "crm_jdbc": lambda: JdbcReader(
            spark,
            url=_required(env, "CRM_JDBC_URL"),
            username=_required(env, "CRM_JDBC_USERNAME"),
            password=_required(env, "CRM_JDBC_PASSWORD"),
            options={"driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"},
        ),
        "local_mssql_jdbc": lambda: JdbcReader(
            spark,
            url=_required(env, "LOCAL_MSSQL_JDBC_URL"),
            username=_required(env, "LOCAL_MSSQL_JDBC_USERNAME"),
            password=_required(env, "LOCAL_MSSQL_JDBC_PASSWORD"),
            options={"driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"},
        ),
        "sql_server_cdc": lambda: SqlServerCdcReader(
            spark,
            url=_required(env, "SQL_SERVER_CDC_JDBC_URL"),
            username=_required(env, "SQL_SERVER_CDC_JDBC_USERNAME"),
            password=_required(env, "SQL_SERVER_CDC_JDBC_PASSWORD"),
        ),
        "local_mssql_cdc_jdbc": lambda: JdbcReader(
            spark,
            url=_required(env, "SQL_SERVER_CDC_JDBC_URL"),
            username=_required(env, "SQL_SERVER_CDC_JDBC_USERNAME"),
            password=_required(env, "SQL_SERVER_CDC_JDBC_PASSWORD"),
            options={"driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"},
        ),
    }
    configured_reader_names = required_readers & reader_factories.keys()
    readers: dict[str, SourceReader] = {}
    reader_errors: dict[str, Exception] = {}
    for reader_name in sorted(configured_reader_names):
        try:
            readers[reader_name] = reader_factories[reader_name]()
        except Exception as error:
            reader_errors[reader_name] = error
    execution_group = manager.prepare_execution(
        configurations=configurations,
        execution_group_id=execution_group_id,
        fabric_pipeline_run_id=fabric_pipeline_run_id,
        fabric_operation_id=fabric_operation_id,
        verbose=verbose,
        source_reader_names=configured_reader_names,
    )

    dependencies = ProducerExecutionDependencies(
        source_readers=readers,
        schema_validator=SparkSchemaValidator(),
        quality_evaluator_resolver=DefaultQualityEvaluatorResolver(),
        bronze_writer_resolver=DefaultBronzeWriterResolver(),
        reconciliation_evaluator_resolver=DefaultReconciliationEvaluatorResolver(),
        capture_method_resolver=DefaultCaptureMethodResolver(),
        commit_evidence_resolver=SparkDeltaCommitEvidenceResolver(),
    )

    def runtime_builder(spec: ProducerExecutionSpec) -> ProducerRuntime:
        if reader_error := reader_errors.get(spec.source_reader):
            raise reader_error
        return build_runtime(spec, dependencies)

    runner = ProducerExecutionGroupRunner(
        manager, manager.result_handler, runtime_builder,
        lease_renewal_interval_seconds=lease_renewal_interval_seconds,
    )
    outcome = runner.run(execution_group)
    print(f"Bronze Run {outcome.pipeline_run_id} finished with {outcome.status.value}.")
    return outcome


if __name__ == "__main__":
    if main().status is ExecutionGroupStatus.PARTIAL_FAILURE:
        raise SystemExit(1)
