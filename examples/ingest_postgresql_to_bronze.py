"""Read PostgreSQL into Bronze Delta with a visible per-table workflow.

Register FULL or INCREMENTAL (TIMESTAMP, NUMERIC, COMPOSITE) configurations with source_reader=local_postgres_jdbc.
Use EXECUTION_GROUP_ID or SOURCE_TO_BRONZE_CONFIG_IDS to select the tables.
Supply CONTROL_PLANE_CONNECTION_STRING, SQL_STATEMENTS_DIRECTORY, and LOCAL_POSTGRES_JDBC_PASSWORD.
Set CONTROL_PLANE_MODE to select the control-plane backend. It defaults to DEV_LOCAL_SQL.
The default JDBC endpoint is the repository's source_fixture on localhost.

Use examples.run_postgresql_pipeline for notebook and CLI routing.
Serialize production invocations through the parent pipeline.
"""

from __future__ import annotations

import logging
import os
from datetime import UTC, datetime
from collections.abc import Mapping, Sequence

from enterprise_fabric_framework.control_plane import (
    BronzeControlPlaneManager,
    BronzeRunAlreadyClaimedError,
    build_source_to_bronze_control_manager,
)
from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.core import validate_selection
from enterprise_fabric_framework.orchestration.bronze import (
    BronzeTableComponents,
    describe_bronze_failure,
    preflight_blocked_result,
    preflight_bronze_group,
)
from enterprise_fabric_framework.producer.contracts import (
    BronzeFeatures,
    ExecutionGroupResult,
    PreparedBronzeExecution,
    ProducerRunResult,
    execution_group_status,
)
from enterprise_fabric_framework.producer.readers import JdbcReader, SourceReaderResolver
from enterprise_fabric_framework.producer.stage_log import StageLog
from enterprise_fabric_framework.producer.staging import stage_batch
from enterprise_fabric_framework.producer.runtime import (
    ProducerRuntimeError,
    build_run_result,
    cached_dataframe,
    evaluate_quality,
    prepare_publication,
    publish_bronze,
    reconcile,
    validate_schema,
)
from enterprise_fabric_framework.producer.writers import SparkDeltaCommitEvidenceResolver
from enterprise_fabric_framework.utils.environment import (
    load_environment,
    read_env_bool,
    read_env_json_array,
)

LOGGER = logging.getLogger(__name__)
POSTGRES_READER = "local_postgres_jdbc"


def main() -> ExecutionGroupResult:
    """Run the configured PostgreSQL tables and return their group result."""

    # Load the environment variables for this run
    # Read deployment values once before connecting to SQL or starting Spark.
    env = os.environ
    load_environment(env.get("EFB_ENV_FILE"))

    return ingest_postgresql(
        execution_group_id=env.get("EXECUTION_GROUP_ID"),
        source_to_bronze_config_ids=read_env_json_array(env, "SOURCE_TO_BRONZE_CONFIG_IDS"),
    )


def ingest_postgresql(
    *,
    execution_group_id: str | None,
    source_to_bronze_config_ids: Sequence[str] | None,
    features: BronzeFeatures | None = None,
) -> ExecutionGroupResult:
    """Preflight all selected tables, then read, check, publish and commit each one."""
    env = os.environ
    control_plane_mode = env.get("CONTROL_PLANE_MODE", "DEV_LOCAL_SQL")
    connection_string = env.get("CONTROL_PLANE_CONNECTION_STRING", "")
    sql_statements_directory = env.get("SQL_STATEMENTS_DIRECTORY", "")
    source_to_bronze_config_ids = validate_selection(execution_group_id, source_to_bronze_config_ids)
    features = features or bronze_features(env)
    verbose = read_env_bool(env, "VERBOSE", default=True)

    if not connection_string.strip():
        raise ValueError("CONTROL_PLANE_CONNECTION_STRING must be set")
    if not sql_statements_directory.strip():
        raise ValueError("SQL_STATEMENTS_DIRECTORY must be set")
    log_level = logging.INFO if verbose else logging.WARNING
    logging.basicConfig(level=log_level)
    LOGGER.setLevel(log_level)
    logging.getLogger(stage_batch.__module__).setLevel(log_level)
    logging.getLogger(preflight_bronze_group.__module__).setLevel(log_level)
    group_log = StageLog(LOGGER)

    # Check SQL and load the selection before starting Spark.
    with group_log.step("CHECK_SQL"):
        manager = build_source_to_bronze_control_manager(
            control_plane_mode,
            connection_string,
            sql_statements_directory=sql_statements_directory,
        )

        if not manager.health_check(verbose=verbose):
            raise RuntimeError("The control-plane health check returned no row")

    with group_log.step("LOAD_CONFIGURATIONS"):
        configs = manager.load_configurations(
            execution_group_id,
            source_to_bronze_config_ids=source_to_bronze_config_ids,
            features=features,
        )

    with group_log.step("BIND_SPARK"):
        reader_resolver = _postgres_reader(control_plane_mode, env)

    # 1. Freeze the selected configurations under a fresh framework run ID.
    with group_log.step("PREPARE_GROUP"):
        prepared_run = manager.prepare_execution(
            configurations=configs,
            fabric_pipeline_run_id=env.get("FABRIC_PIPELINE_RUN_ID"),
            fabric_operation_id=env.get("FABRIC_OPERATION_ID"),
            execution_group_id=execution_group_id,
            verbose=verbose,
        )
        group_log.run_id = prepared_run.pipeline_run_id

    # 2. Preflight the whole group before any table opens a source read.
    components, failures = preflight_bronze_group(
        prepared_run, resolve_reader=reader_resolver.resolve,
        commit_evidence_resolver=SparkDeltaCommitEvidenceResolver(),
    )

    # 3. Run and finalize each prepared table in order.
    results: list[ProducerRunResult] = []
    for execution in prepared_run.executions:
        config_id = execution.source_to_bronze_config_id
        table_log = StageLog(LOGGER, execution.pipeline_run_id, config_id)
        if failures:
            table_log.skip("CLAIM", "group_preflight_failed")
            result = preflight_blocked_result(execution, failures)
        else:
            result = _ingest_table(manager, execution, components[config_id])
        if result.source_read:
            table_log.batch_ref = result.source_read.batch_ref
        with table_log.step("RECORD_TABLE_RESULT", outcome=result.status):
            manager.record_bronze_run_result(result)
        results.append(result)

    # 4. Finalize the group and return its run ID to the parent.
    outcome = ExecutionGroupResult(
        pipeline_run_id=prepared_run.pipeline_run_id,
        status=execution_group_status(results),
        run_results=tuple(results),
    )
    with group_log.step("RECORD_GROUP_RESULT", tables=len(results), outcome=outcome.status):
        manager.record_execution_group_result(outcome)
    return outcome


def _ingest_table(
    manager: BronzeControlPlaneManager,
    execution: PreparedBronzeExecution,
    components: BronzeTableComponents,
) -> ProducerRunResult:
    """Show the table workflow as explicit calls in the order activities would use them."""
    run_id = execution.pipeline_run_id
    config_id = execution.source_to_bronze_config_id
    started_at = datetime.now(UTC)
    components.validate_execution(execution)
    reader = components.reader
    requires_checkpoint = components.requires_checkpoint
    spec = execution.execution_spec
    source = spec.source_config
    schema = quality = manifest = reconciliation = diagnostic = None
    captured_batch_ref = selected_rows = None
    log = StageLog(LOGGER, run_id, config_id)
    try:
        # Start the prepared table and load its last committed position for incremental reads.
        log.start("CLAIM")
        manager.mark_bronze_run_running(
            pipeline_run_id=run_id,
            source_to_bronze_config_id=config_id,
            requires_checkpoint=requires_checkpoint,
        )
        log.done()
        checkpoint = None
        if requires_checkpoint:
            log.start("FETCH_CHECKPOINT")
            checkpoint = manager.fetch_source_checkpoint(source_to_bronze_config_id=config_id)
            log.done(checkpoint_version=checkpoint.row_version if checkpoint else 0)
        else:
            log.skip("FETCH_CHECKPOINT", "full_snapshot")

        # Plan and pin this read before reading any business rows.
        log.start("PLAN_READ")
        plan = reader.plan_read(
            source, position=checkpoint.position if checkpoint else None, started_at=started_at,
        )
        log.done()
        log.start("PIN_READ_PLAN")
        version = checkpoint.row_version if checkpoint else 0
        pinned = manager.pin_read_plan(
            pipeline_run_id=run_id,
            source_to_bronze_config_id=config_id,
            plan=plan,
            expected_row_version=version,
        )
        batch_ref = pinned.batch_ref
        log.batch_ref = batch_ref
        log.done(checkpoint_version=version)

        # Capture the Spark batch and register its candidate position.
        log.start("READ_SOURCE")
        original_plan = pinned.plan.canonical_hash()
        batch = reader.read_batch(source, plan=pinned.plan)
        if pinned.plan.canonical_hash() != original_plan:
            raise ValueError("reader modified the pinned plan")
        if (batch.next_position is not None) != requires_checkpoint:
            raise ValueError("captured batch position does not match reader capabilities")
        log.done(source_rows=batch.source_row_count)
        log.stage = "STAGING"
        frame, staging_path, staging_version = stage_batch(execution, batch_ref, batch.dataframe)
        log.start("RECORD_CAPTURED_BATCH")
        manager.record_captured_batch(
            pipeline_run_id=run_id,
            source_to_bronze_config_id=config_id,
            batch_ref=batch_ref,
            next_position=batch.next_position,
            staging_path=staging_path, staging_delta_version=staging_version,
        )
        captured_batch_ref = batch_ref
        selected_rows = batch.source_row_count
        log.done(staging_delta_version=staging_version)

        # All downstream checks and publication use the same frame or pinned staging version.
        log.start("PREPARE_BATCH")
        with cached_dataframe(frame) as dataframe:
            log.done()

            # Validate schema and persist the result before acting on a blocking failure.
            if spec.features.schema_enabled:
                log.start("VALIDATE_SCHEMA")
                schema = validate_schema(execution, dataframe, components.schema_validator)
                if schema is None:
                    raise RuntimeError("enabled schema validation returned no result")
                log.checked(schema.status, blocked=not schema.passed)
                log.start("RECORD_SCHEMA_RESULT")
                manager.record_schema_result(schema)
                log.done()
                if not schema.passed:
                    raise ProducerRuntimeError("SCHEMA_VALIDATION_FAILED", "VALIDATE_SCHEMA", retryable=False)
            else:
                log.skip("VALIDATE_SCHEMA", "enable_schema_false")

            # Evaluate quality, persist diagnostics and determine which frame to publish.
            evaluation = None
            if spec.features.data_quality:
                log.start("EVALUATE_QUALITY")
                evaluation = evaluate_quality(execution, dataframe, components.quality_evaluator)
                if evaluation is None:
                    raise RuntimeError("enabled data quality returned no result")
                quality = evaluation.result
                log.checked(
                    quality.overall_status, blocked=quality.has_critical_failure, evaluated_rows=quality.evaluated_rows,
                )
                if quality.evaluated_rows is not None:
                    selected_rows = quality.evaluated_rows
                log.start("RECORD_QUALITY_RESULT")
                manager.record_quality_result(quality)
                log.done()
                if quality.has_critical_failure:
                    raise ProducerRuntimeError("QUALITY_CRITICAL_FAILURE", "EVALUATE_QUALITY", retryable=False)
                log.start("PREPARE_PUBLICATION")
            else:
                log.skip("EVALUATE_QUALITY", "enable_dq_false")
                log.start("COUNT_SOURCE_ROWS" if selected_rows is None else "PREPARE_PUBLICATION")
            publication = prepare_publication(
                dataframe, source_row_count=batch.source_row_count, quality=evaluation,
            )
            selected_rows = publication.selected_rows
            log.done(selected_rows=selected_rows)

            # Append to Bronze and save publication evidence before reconciliation.
            log.start("PUBLISH_BRONZE")
            manifest = publish_bronze(
                execution, publication, batch_ref=batch_ref, writer=components.writer,
                commit_evidence_resolver=components.commit_evidence_resolver,
                user_metadata=manager.build_commit_metadata(execution, batch_ref=batch_ref),
            )
            log.done(
                published_rows=manifest.published_rows, rejected_rows=manifest.rejected_rows,
                delta_version=manifest.delta_version, commit_evidence=manifest.commit_evidence_status,
            )
            log.start("RECORD_MANIFEST")
            manager.record_bronze_manifest_result(execution, manifest)
            log.done()

        # Reconcile using the manifest counts and batch reference.
        if spec.features.reconciliation:
            log.start("RECONCILE")
        else:
            log.skip("RECONCILE", "enable_reconciliation_false")
        reconciliation = reconcile(execution, manifest, components.reconciliation_evaluator)
        if spec.features.reconciliation:
            log.checked(reconciliation.status, blocked=not reconciliation.passed)
        log.start("RECORD_RECONCILIATION_RESULT")
        manager.record_reconciliation_result(reconciliation, batch_ref=batch_ref)
        log.done(outcome=reconciliation.status)
        if not reconciliation.passed:
            raise ProducerRuntimeError("RECONCILIATION_CRITICAL_FAILURE", "RECONCILE", retryable=False)

        # Commit incremental progress after the batch has been published and reconciled.
        if requires_checkpoint:
            log.start("COMMIT_CHECKPOINT")
            manager.commit_checkpoint(
                pipeline_run_id=run_id,
                source_to_bronze_config_id=config_id,
                batch_ref=batch_ref,
            )
            log.done(checkpoint_committed="true")
        else:
            log.skip("COMMIT_CHECKPOINT", "full_snapshot")
    except BronzeRunAlreadyClaimedError as error:
        log.fail(error, "ALREADY_CLAIMED")
        raise
    except Exception as error:
        diagnostic = describe_bronze_failure(log.stage, error)
        if log.stage != "STAGING":  # staging already logged the attempted path
            log.fail(error, diagnostic.code, stage=diagnostic.stage)

    return build_run_result(
        execution, captured_batch_ref=captured_batch_ref, selected_rows=selected_rows,
        schema_validation=schema, quality=quality,
        manifest=manifest, reconciliation=reconciliation, error=diagnostic,
    )


def bronze_features(
    env: Mapping[str, str], *, enable_schema: bool | str | None = None,
    enable_dq: bool | str | None = None, enable_reconciliation: bool | str | None = None,
    enable_staging: bool | str | None = None, staging_root: str | None = None,
) -> BronzeFeatures:
    """Explicit pipeline values take precedence over environment settings."""
    def flag(value: bool | str | None, name: str, default: bool = True) -> bool:
        if value is None:
            value = env.get(name, default)
        if isinstance(value, bool):
            return value
        if isinstance(value, str) and value.strip().lower() in ("true", "false"):
            return value.strip().lower() == "true"
        raise ValueError(f"{name} must be a boolean (true or false)")

    root = None
    if flag(enable_staging, "ENABLE_STAGING", False):
        root = staging_root if staging_root is not None else env.get("STAGING_ROOT")
        if not isinstance(root, str) or not root.strip():
            raise ValueError("staging_root is required when staging is enabled")
        root = root.rstrip("/")
    return BronzeFeatures(
        schema_enabled=flag(enable_schema, "ENABLE_SCHEMA"),
        data_quality=flag(enable_dq, "ENABLE_DATA_QUALITY"),
        reconciliation=flag(enable_reconciliation, "ENABLE_RECONCILIATION"),
        staging_root=root,
    )


def _postgres_reader(control_plane_mode: str, env: Mapping[str, str]) -> SourceReaderResolver:
    postgres_jdbc_url = env.get(
        "LOCAL_POSTGRES_JDBC_URL", "jdbc:postgresql://127.0.0.1:5432/source_fixture",
    )
    postgres_jdbc_username = env.get("LOCAL_POSTGRES_JDBC_USERNAME", "source_test")
    postgres_jdbc_password = env.get("LOCAL_POSTGRES_JDBC_PASSWORD", "")

    from pyspark.sql import SparkSession

    spark_builder = SparkSession.builder.appName("PostgreSQL to Bronze").config(
        "spark.sql.session.timeZone", "UTC",
    )
    if control_plane_mode != "FABRIC":
        spark_builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        spark_builder.config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    spark = spark_builder.getOrCreate()

    return SourceReaderResolver({
        POSTGRES_READER: lambda: JdbcReader(
            spark,
            url=postgres_jdbc_url,
            username=postgres_jdbc_username,
            password=postgres_jdbc_password,
            options={"driver": "org.postgresql.Driver"},
        ),
    })



if __name__ == "__main__" and "__file__" in globals():
    raise SystemExit("Launch PostgreSQL with python -m examples.run_postgresql_pipeline")
