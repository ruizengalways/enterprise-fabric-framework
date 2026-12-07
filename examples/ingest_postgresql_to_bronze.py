"""Read PostgreSQL into Bronze Delta with a visible per-table workflow.

Register FULL or WATERMARK configurations with source_reader=local_postgres_jdbc.
Use EXECUTION_GROUP_ID or SOURCE_TO_BRONZE_CONFIG_IDS to select the tables.
Supply CONTROL_PLANE_CONNECTION_STRING, SQL_STATEMENTS_DIRECTORY, and LOCAL_POSTGRES_JDBC_PASSWORD.
Set CONTROL_PLANE_MODE to select the control-plane backend. It defaults to DEV_LOCAL_SQL.
The default JDBC endpoint is the repository's source_fixture on localhost.

WATERMARK renews its checkpoint lease using a heartbeat.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from functools import partial
from math import isfinite
from time import monotonic

from enterprise_fabric_framework.control_plane import (
    BronzeRunAlreadyClaimedError,
    BronzeControlPlaneManager,
    LeaseConflictError,
    build_source_to_bronze_control_manager,
)
from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.core import validate_selection
from enterprise_fabric_framework.orchestration.checkpoint_lease import (
    CheckpointLeaseHeartbeat,
    CheckpointLeaseRenewalError,
)
from enterprise_fabric_framework.producer.capture import CaptureRequest, WatermarkCapture
from enterprise_fabric_framework.producer.capture.base import boundary_reference
from enterprise_fabric_framework.producer.contracts import (
    BronzeManifestResult,
    BronzeRunError,
    BronzeRunStatus,
    ExecutionGroupResult,
    ManifestCompletionState,
    ProducerRunResult,
    SourceBoundary,
    SourceReadEvidence,
    execution_group_status,
)
from enterprise_fabric_framework.producer.readers import (
    JdbcReader,
    ReaderResolutionError,
    SourceReaderResolver,
)
from enterprise_fabric_framework.producer.runtime import ProducerRuntimeError
from enterprise_fabric_framework.producer.writers import (
    BronzeWriteRequest,
    DefaultBronzeWriterResolver,
)
from enterprise_fabric_framework.quality import (
    DataQualityStatus,
    DefaultQualityEvaluatorResolver,
    QualityRunResult,
)
from enterprise_fabric_framework.reconciliation import (
    DefaultReconciliationEvaluatorResolver,
    ReconciliationEvidence,
)
from enterprise_fabric_framework.schema import SchemaMode, SparkSchemaValidator
from enterprise_fabric_framework.utils.environment import (
    load_environment,
    read_env_bool,
    read_env_json_array,
)

LOGGER = logging.getLogger(__name__)
POSTGRES_READER = "local_postgres_jdbc"


def main() -> ExecutionGroupResult:
    """Run the configured PostgreSQL tables and return their group result."""

    # -------------------------------------------------------------------------
    # Load the environment variables for this run
    # Read deployment values once before connecting to SQL or starting Spark.
    # -------------------------------------------------------------------------
    env = os.environ
    load_environment(env.get("EFB_ENV_FILE"))

    control_plane_mode = env.get("CONTROL_PLANE_MODE", "DEV_LOCAL_SQL")
    connection_string = env.get("CONTROL_PLANE_CONNECTION_STRING", "")
    sql_statements_directory = env.get("SQL_STATEMENTS_DIRECTORY", "")
    execution_group_id = env.get("EXECUTION_GROUP_ID")
    source_to_bronze_config_ids = validate_selection(
        execution_group_id, read_env_json_array(env, "SOURCE_TO_BRONZE_CONFIG_IDS"),
    )
    verbose = read_env_bool(env, "VERBOSE", default=True)
    lease_renewal_interval_seconds = float(env.get("LEASE_RENEWAL_INTERVAL_SECONDS", "120"))

    spark_master = env.get("SPARK_MASTER", "local[*]")
    spark_jars_packages = env.get("SPARK_JARS_PACKAGES")
    postgres_jdbc_url = env.get(
        "LOCAL_POSTGRES_JDBC_URL", "jdbc:postgresql://127.0.0.1:5432/source_fixture",
    )
    postgres_jdbc_username = env.get("LOCAL_POSTGRES_JDBC_USERNAME", "source_test")
    postgres_jdbc_password = env.get("LOCAL_POSTGRES_JDBC_PASSWORD", "")

    if not connection_string.strip():
        raise ValueError("CONTROL_PLANE_CONNECTION_STRING must be set")
    if not sql_statements_directory.strip():
        raise ValueError("SQL_STATEMENTS_DIRECTORY must be set")
    if not isfinite(lease_renewal_interval_seconds) or lease_renewal_interval_seconds <= 0:
        raise ValueError("LEASE_RENEWAL_INTERVAL_SECONDS must be positive and finite")

    log_level = logging.INFO if verbose else logging.WARNING
    logging.basicConfig(level=log_level)
    LOGGER.setLevel(log_level)

    # -------------------------------------------------------------------------
    # Load the selected configurations from the control plane
    # Build the configured SQL manager, check its connection, and read `configs`.
    # Reuse the manager's executor and loaded statements for evidence writes.
    # -------------------------------------------------------------------------
    manager = build_source_to_bronze_control_manager(
        control_plane_mode,
        connection_string,
        sql_statements_directory=sql_statements_directory,
    )
    if not manager.health_check(verbose=verbose):
        raise RuntimeError("The control-plane health check returned no row")
    configs = manager.load_configurations(
        execution_group_id,
        source_to_bronze_config_ids=source_to_bronze_config_ids,
    )
    LOGGER.info("Loaded %d Source-to-Bronze configurations: %s", len(configs), ", ".join(configs))
    sql = manager._sql
    statements = manager._statements

    # -------------------------------------------------------------------------
    # Start Spark and supply the PostgreSQL reader settings
    # Configure UTC timestamps and apply local Delta settings for development.
    # The reader resolver uses the JDBC settings when preflight resolves a reader.
    # -------------------------------------------------------------------------
    from pyspark.sql import SparkSession

    spark_builder = SparkSession.builder.appName("PostgreSQL to Bronze").config(
        "spark.sql.session.timeZone", "UTC",
    )
    if control_plane_mode != "FABRIC":
        spark_builder = (
            spark_builder.master(spark_master)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
            )
        )
    if spark_jars_packages:
        spark_builder.config("spark.jars.packages", spark_jars_packages)
    spark = spark_builder.getOrCreate()

    reader_resolver = SourceReaderResolver(
        {
            POSTGRES_READER: {
                "spark": spark,
                "url": postgres_jdbc_url,
                "username": postgres_jdbc_username,
                "password": postgres_jdbc_password,
                "options": {"driver": "org.postgresql.Driver"},
            },
        }
    )

    # -------------------------------------------------------------------------
    # Register this run in the control plane
    # Insert one control.pipeline_run row and one PREPARED row in
    # control.source_to_bronze_run per selected table. Each table row captures
    # the specification this run will use.
    # -------------------------------------------------------------------------
    prepared_run = manager.prepare_execution(
        configurations=configs,
        execution_group_id=execution_group_id,
        verbose=verbose,
    )

    # -------------------------------------------------------------------------
    # Preflight the whole group
    # Resolve the reader, writer, and rule evaluators for each table. Validate
    # the configured read mode, read arguments, and Bronze target identifier.
    # Collect ready components and validation errors in memory as
    # `table_components` and `preflight_failures`.
    # The next section records failures or claims tables to begin execution.
    # -------------------------------------------------------------------------
    schema_validator = SparkSchemaValidator()
    writer_resolver = DefaultBronzeWriterResolver()
    quality_resolver = DefaultQualityEvaluatorResolver()
    reconciliation_resolver = DefaultReconciliationEvaluatorResolver()

    preflight_failures: dict[str, BronzeRunError] = {}
    table_components = {}
    for execution in prepared_run.executions:
        config_id = execution.source_to_bronze_config_id
        spec = execution.execution_spec
        error_code = "INVALID_SOURCE_PARAMETERS"
        try:
            reader = reader_resolver.resolve(spec.read_mode, spec.source_reader)
            if not isinstance(reader, JdbcReader):
                raise TypeError("The PostgreSQL launcher requires a JDBC reader")
            read_args: dict[str, object] = {
                "table_name": spec.source_ref,
                "version": spec.boundary.source_version if spec.boundary else None,
            }
            if spec.watermark_column is not None:
                if spec.schema_policy.mode is SchemaMode.STRICT and not any(
                    column.name.casefold() == spec.watermark_column.casefold()
                    for column in spec.schema_policy.columns
                ):
                    raise ValueError(
                        f"watermark_column {spec.watermark_column!r} is missing from the schema"
                    )
                read_args.update(
                    watermark_column=spec.watermark_column,
                    lower_bound=spec.boundary.lower_bound if spec.boundary else None,
                    upper_bound=spec.boundary.upper_bound if spec.boundary else None,
                )
            reader.validate_read(spec.read_mode, **read_args)
            error_code = "UNSUPPORTED_CAPABILITY"
            writer = writer_resolver.resolve(spec.bronze_writer)
            error_code = "INVALID_BRONZE_TARGET"
            writer.validate_target(spec.bronze_target)
            error_code = "UNSUPPORTED_CAPABILITY"
            quality = quality_resolver.resolve(spec.quality_rules) if spec.quality_rules else None
            reconciler = reconciliation_resolver.resolve(spec.reconciliation_rules)
            table_components[config_id] = (reader, writer, quality, reconciler)
            LOGGER.info(
                "config=%s stage=PREFLIGHT source=%s mode=%s target=%s",
                config_id,
                spec.source_ref,
                spec.read_mode,
                spec.bronze_target,
            )
        except Exception as error:
            if isinstance(error, ReaderResolutionError):
                error_code = error.code
            LOGGER.error(
                "Bronze preflight failed for %s: %s",
                config_id, str(error) if isinstance(error, ValueError) else type(error).__name__,
            )
            preflight_failures[config_id] = BronzeRunError(
                code=error_code, stage="VALIDATE_CAPABILITIES",
            )

    # -------------------------------------------------------------------------
    # Execute tables and record their outcomes
    # A preflight error blocks the whole group. Once preflight passes, each
    # table has its own claim, data processing, and terminal result.
    # -------------------------------------------------------------------------
    results: list[ProducerRunResult] = []
    for execution in prepared_run.executions:
        run_id = execution.pipeline_run_id
        config_id = execution.source_to_bronze_config_id
        spec = execution.execution_spec

        # Persist group preflight failures before any table can be claimed.
        # Mark the invalid tables FAILED and the other tables DEFERRED.
        if preflight_failures:
            error = preflight_failures.get(config_id)
            result = ProducerRunResult(
                pipeline_run_id=run_id,
                source_to_bronze_config_id=config_id,
                status=BronzeRunStatus.FAILED if error else BronzeRunStatus.DEFERRED,
                error=error or BronzeRunError(
                    code="GROUP_PREFLIGHT_FAILED", stage="VALIDATE_CAPABILITIES",
                ),
            )
            results.append(_record_table_result(manager, result))
            continue

        started = monotonic()
        run_started_at = datetime.now(timezone.utc)
        table = f"run={run_id} config={config_id}"
        dataframe = source_read = schema_result = dq_result = manifest = reconciliation = None
        holds_checkpoint_lease = False
        heartbeat: CheckpointLeaseHeartbeat | None = None
        run_error = None
        status = BronzeRunStatus.SUCCEEDED
        stage = "CLAIM"
        reader, writer, quality, reconciler = table_components[config_id]
        try:
            # Claim this table. Move its control record to RUNNING and, for
            # WATERMARK, obtain its checkpoint and start lease renewal.
            cursor = manager.claim_bronze_run(execution)
            holds_checkpoint_lease = spec.uses_cursor
            if holds_checkpoint_lease:
                heartbeat = CheckpointLeaseHeartbeat(
                    partial(manager.renew_checkpoint_lease, execution),
                    lease_renewal_interval_seconds,
                )

            # Define the source read. FULL selects the whole table. WATERMARK
            # saves a fixed read interval based on the committed checkpoint.
            if spec.read_mode == "FULL":
                stage = "READ_SOURCE"
                dataframe = reader.read_full(spec.source_ref).persist()
                # The manifest still needs an audit reference for an unbounded read.
                boundary = spec.boundary or SourceBoundary(
                    source_boundary_ref=boundary_reference(CaptureRequest.from_spec(spec)),
                )
            else:
                stage = "PIN_BOUNDARY"
                selection = WatermarkCapture().build_boundary(
                    CaptureRequest.from_spec(spec),
                    cursor,
                    run_started_at,
                )
                boundary = manager.resolve_source_boundary(execution, cursor, selection)
                LOGGER.info(
                    "%s stage=BOUNDARY lower=%s upper=%s checkpoint_version=%s",
                    table,
                    boundary.lower_bound,
                    boundary.upper_bound,
                    cursor.row_version,
                )
                stage = "READ_SOURCE"
                assert spec.watermark_column is not None
                dataframe = reader.read_watermark(
                    spec.source_ref,
                    watermark_column=spec.watermark_column,
                    lower_bound=boundary.lower_bound,
                    upper_bound=boundary.upper_bound,
                    version=boundary.source_version,
                ).persist()

            source_read = SourceReadEvidence(
                pipeline_run_id=run_id,
                source_to_bronze_config_id=config_id,
                source_ref=spec.source_ref,
                capture_mode=spec.read_mode,
                boundary=boundary,
            )

            # Validate the source schema and record the outcome in control SQL.
            stage = "VALIDATE_SCHEMA"
            schema_result = schema_validator.validate(dataframe, spec.schema_policy, run_id=run_id)
            schema_result = schema_result.model_copy(
                update={"source_to_bronze_config_id": config_id}
            )
            sql.execute(
                statements["record_schema_result"], {"payload_json": schema_result.to_json()}
            )
            LOGGER.info("%s stage=SCHEMA passed=%s", table, schema_result.passed)
            if not schema_result.passed:
                raise ProducerRuntimeError("SCHEMA_VALIDATION_FAILED", stage, retryable=False)

            # Evaluate data quality. The accepted DataFrame becomes the input
            # to the Bronze write after the quality checks pass.
            stage = "EVALUATE_QUALITY"
            publish_frame = dataframe
            if quality is not None:
                evaluation = quality.evaluate(dataframe, run_id=run_id)
                dq_result = evaluation.result.model_copy(
                    update={"source_to_bronze_config_id": config_id}
                )
                publish_frame = evaluation.valid_dataframe
            else:
                row_count = dataframe.count()
                dq_result = QualityRunResult(
                    pipeline_run_id=run_id,
                    source_to_bronze_config_id=config_id,
                    overall_status=DataQualityStatus.PASSED,
                    rule_results=(),
                    evaluated_rows=row_count,
                    accepted_rows=row_count,
                )
                LOGGER.info("%s stage=DQ status=SKIPPED", table)
            input_rows, output_rows = dq_result.evaluated_rows, dq_result.accepted_rows
            source_read = source_read.model_copy(update={"selected_rows": input_rows})
            sql.execute(statements["record_quality_result"], {"payload_json": dq_result.to_json()})
            for rule in dq_result.rule_results:
                LOGGER.info(
                    "%s stage=DQ rule=%s status=%s failed_rows=%d",
                    table,
                    rule.rule_id,
                    rule.status,
                    rule.failed_rows,
                )
            if dq_result.has_critical_failure:
                raise ProducerRuntimeError("QUALITY_CRITICAL_FAILURE", stage, retryable=False)
            if input_rows is None or input_rows != output_rows or dq_result.quarantined_rows:
                raise ProducerRuntimeError("QUALITY_ROW_COUNT_MISMATCH", stage, retryable=False)

            # Append to Bronze and record a manifest for the published data.
            stage = "PUBLISH_BRONZE"
            if holds_checkpoint_lease:
                if heartbeat is not None:
                    heartbeat.raise_if_failed()
                manager.renew_checkpoint_lease(execution)
            writer.write(BronzeWriteRequest(publish_frame, spec.bronze_target))
            manifest = BronzeManifestResult(
                pipeline_run_id=run_id,
                source_to_bronze_config_id=config_id,
                bronze_target=spec.bronze_target,
                completion_state=ManifestCompletionState.COMPLETE,
                source_boundary_ref=boundary.source_boundary_ref,
                selected_rows=input_rows,
                published_rows=output_rows,
            )
            sql.execute(
                statements["record_bronze_manifest_result"],
                {"payload_json": manifest.to_json()},
            )
            LOGGER.info(
                "%s stage=PUBLISH target=%s rows=%s", table, spec.bronze_target, output_rows
            )

            # Reconcile the published data against the source read evidence.
            stage = "RECONCILE"
            if not spec.reconciliation_rules:
                LOGGER.info("%s stage=RECONCILE status=SKIPPED", table)
            reconciliation = reconciler.evaluate(
                ReconciliationEvidence(
                    input_rows=input_rows,
                    output_rows=output_rows,
                    input_ref=boundary.source_boundary_ref,
                ),
                run_id=run_id,
            ).model_copy(update={"source_to_bronze_config_id": config_id})
            if not spec.uses_cursor or not reconciliation.passed:
                sql.execute(
                    statements["record_reconciliation_result"],
                    {"payload_json": reconciliation.to_json()},
                )
            for rule in reconciliation.rule_results:
                LOGGER.info(
                    "%s stage=RECONCILE rule=%s passed=%s expected=%s actual=%s",
                    table,
                    rule.rule_id,
                    rule.passed,
                    rule.expected_rows,
                    rule.actual_rows,
                )
            if not reconciliation.passed:
                raise ProducerRuntimeError(
                    "RECONCILIATION_CRITICAL_FAILURE", stage, retryable=False
                )

            # After successful publication and reconciliation, advance the
            # WATERMARK checkpoint and release its lease in control SQL.
            if holds_checkpoint_lease:
                stage = "ADVANCE_CHECKPOINT"
                if heartbeat is not None:
                    try:
                        heartbeat.stop_and_check()
                    finally:
                        heartbeat = None
                manager.renew_checkpoint_lease(execution)
                manager.advance_source_cursor(
                    execution,
                    cursor,
                    boundary,
                    manifest,
                    reconciliation,
                )
                holds_checkpoint_lease = False
                LOGGER.info("%s stage=CHECKPOINT watermark=%s", table, boundary.upper_bound)
            if dq_result.has_warnings or reconciliation.has_warnings:
                status = BronzeRunStatus.SUCCEEDED_WITH_WARNINGS
        except BronzeRunAlreadyClaimedError:
            raise
        except Exception as error:
            status = BronzeRunStatus.FAILED
            if isinstance(error, LeaseConflictError):
                if manifest is None:
                    status = BronzeRunStatus.DEFERRED
                run_error = BronzeRunError(
                    code="LEASE_CONFLICT" if manifest is None else "LEASE_LOST_AFTER_PUBLICATION",
                    stage=stage,
                    retryable=manifest is None,
                )
            elif isinstance(error, ProducerRuntimeError):
                run_error = error.as_contract()
            elif isinstance(error, CheckpointLeaseRenewalError):
                run_error = BronzeRunError(
                    code="LEASE_RENEWAL_FAILED", stage="VALIDATE_FENCING", retryable=True,
                )
            else:
                run_error = BronzeRunError(code=f"{stage}_FAILED", stage=stage)
            LOGGER.error(
                "%s stage=%s status=%s code=%s error_type=%s",
                table,
                stage,
                status,
                run_error.code,
                type(error).__name__,
            )
        finally:
            # Stop renewal, release any remaining lease, and unpersist the
            # Spark DataFrame before moving to the next table.
            if heartbeat is not None:
                try:
                    heartbeat.stop_and_check()
                except Exception as error:
                    LOGGER.error(
                        "%s stage=LEASE_RENEWAL error_type=%s", table, type(error).__name__
                    )
                    if run_error is None:
                        status = BronzeRunStatus.FAILED
                        run_error = BronzeRunError(
                            code="LEASE_RENEWAL_FAILED", stage="LEASE_RENEWAL"
                        )
            if holds_checkpoint_lease:
                try:
                    manager.release_checkpoint_lease(execution)
                except Exception as error:
                    LOGGER.warning("%s Could not release checkpoint lease (%s)", table, type(error).__name__)
            if dataframe is not None:
                try:
                    dataframe.unpersist()
                except Exception as error:
                    LOGGER.warning("%s DataFrame cleanup failed (%s)", table, type(error).__name__)

        # Save this table's final status and evidence for the current run.
        result = ProducerRunResult(
            pipeline_run_id=run_id,
            source_to_bronze_config_id=config_id,
            status=status,
            source_read=source_read,
            schema_validation=schema_result,
            quality=dq_result,
            manifest=manifest,
            reconciliation=reconciliation,
            error=run_error,
        )
        result = _record_table_result(manager, result)
        results.append(result)
        LOGGER.info(
            "%s stage=FINISH status=%s elapsed_seconds=%.2f",
            table,
            result.status,
            monotonic() - started,
        )

    # -------------------------------------------------------------------------
    # Finalize the pipeline run
    # Summarize the table results, persist the group outcome, and return it to
    # the caller so an outer job can decide how to handle partial failure.
    # -------------------------------------------------------------------------
    group_result = ExecutionGroupResult(
        pipeline_run_id=prepared_run.pipeline_run_id,
        status=execution_group_status(results),
        run_results=tuple(results),
    )
    manager.record_execution_group_result(group_result)
    return group_result


def _record_table_result(
    manager: BronzeControlPlaneManager, result: ProducerRunResult,
) -> ProducerRunResult:
    try:
        manager.record_bronze_run_result(result)
    except Exception as error:
        LOGGER.error(
            "run=%s config=%s stage=PERSIST_RESULT error_type=%s",
            result.pipeline_run_id, result.source_to_bronze_config_id, type(error).__name__,
        )
        return result.model_copy(update={
            "status": BronzeRunStatus.FAILED,
            "error": BronzeRunError(code="RESULT_PERSISTENCE_FAILED", stage="PERSIST_RESULT"),
        })
    return result


if __name__ == "__main__":
    main()
