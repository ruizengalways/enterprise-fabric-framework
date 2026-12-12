"""Read PostgreSQL into Bronze Delta with a visible per-table workflow.

Register FULL or WATERMARK configurations with source_reader=local_postgres_jdbc.
Use EXECUTION_GROUP_ID or SOURCE_TO_BRONZE_CONFIG_IDS to select the tables.
Supply CONTROL_PLANE_CONNECTION_STRING, SQL_STATEMENTS_DIRECTORY, and LOCAL_POSTGRES_JDBC_PASSWORD.
Set CONTROL_PLANE_MODE to select the control-plane backend. It defaults to DEV_LOCAL_SQL.
The default JDBC endpoint is the repository's source_fixture on localhost.

Use run_pipeline() in a notebook or the command-line arguments in a Spark Job Definition.
Serialize production invocations through the parent pipeline.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from dataclasses import replace
from datetime import UTC, datetime
from collections.abc import Mapping, Sequence
from functools import partial

from enterprise_fabric_framework.control_plane import (
    BronzeControlPlaneManager,
    BronzeRunAlreadyClaimedError,
    SilverControlPlaneManager,
    build_source_to_bronze_control_manager,
)
from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.core import validate_selection
from enterprise_fabric_framework.orchestration.bronze import (
    BronzeTableComponents,
    describe_bronze_failure,
    preflight_blocked_result,
    preflight_bronze_group,
)
from enterprise_fabric_framework.orchestration.parent import PipelineRequest, PipelineResult, run_parent
from enterprise_fabric_framework.producer.contracts import (
    BronzeFeatures,
    ExecutionGroupResult,
    PreparedBronzeExecution,
    ProducerRunResult,
    execution_group_status,
)
from enterprise_fabric_framework.producer.readers import JdbcReader, SourceReaderResolver
from enterprise_fabric_framework.producer.runtime import (
    ProducerRuntimeError,
    build_run_result,
    cached_dataframe,
    source_read_evidence,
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
    features = features or _bronze_features(env)
    verbose = read_env_bool(env, "VERBOSE", default=True)

    if not connection_string.strip():
        raise ValueError("CONTROL_PLANE_CONNECTION_STRING must be set")
    if not sql_statements_directory.strip():
        raise ValueError("SQL_STATEMENTS_DIRECTORY must be set")
    log_level = logging.INFO if verbose else logging.WARNING
    logging.basicConfig(level=log_level)
    LOGGER.setLevel(log_level)

    reader_resolver = _postgres_reader(control_plane_mode, env)

    # Load the selected configurations from the control plane
    # Build the configured SQL manager, check its connection, and read `configs`.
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
        features=features,
    )

    LOGGER.info("Loaded %d Source-to-Bronze configurations: %s", len(configs), ", ".join(configs))

    # 1. Freeze the selected configurations under a fresh framework run ID.
    prepared_run = manager.prepare_execution(
        configurations=configs,
        fabric_pipeline_run_id=env.get("FABRIC_PIPELINE_RUN_ID"),
        fabric_operation_id=env.get("FABRIC_OPERATION_ID"),
        execution_group_id=execution_group_id,
        verbose=verbose,
    )

    # 2. Preflight the whole group before any table opens a source read.
    components, failures = preflight_bronze_group(
        prepared_run, resolve_reader=reader_resolver.resolve,
        commit_evidence_resolver=SparkDeltaCommitEvidenceResolver(),
    )

    # 3. Run and finalize each prepared table in order.
    results: list[ProducerRunResult] = []
    for execution in prepared_run.executions:
        config_id = execution.source_to_bronze_config_id
        result = (
            preflight_blocked_result(execution, failures) if failures
            else _ingest_table(manager, execution, components[config_id])
        )
        manager.record_bronze_run_result(result)
        results.append(result)

    # 4. Finalize the group so the parent can pass its run ID to Silver preparation.
    outcome = ExecutionGroupResult(
        pipeline_run_id=prepared_run.pipeline_run_id,
        status=execution_group_status(results),
        run_results=tuple(results),
    )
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
    reader, runtime = components.reader, components.runtime
    requires_checkpoint = components.requires_checkpoint
    source = execution.execution_spec.source_config
    batch_ref = source_read = schema = quality = manifest = reconciliation = diagnostic = None

    stage = "CLAIM"
    try:
        # Start the prepared table and load its last committed position for incremental reads.
        manager.mark_bronze_run_running(
            pipeline_run_id=run_id,
            source_to_bronze_config_id=config_id,
            requires_checkpoint=requires_checkpoint,
        )
        stage = "FETCH_CHECKPOINT"
        checkpoint = (
            manager.fetch_source_checkpoint(source_to_bronze_config_id=config_id)
            if requires_checkpoint else None
        )

        # Plan and pin this read before reading any business rows.
        stage = "PLAN_READ"
        plan = reader.plan_read(
            source, position=checkpoint.position if checkpoint else None, started_at=started_at,
        )
        stage = "PIN_READ_PLAN"
        version = checkpoint.row_version if checkpoint else 0
        pinned = manager.pin_read_plan(
            pipeline_run_id=run_id,
            source_to_bronze_config_id=config_id,
            plan=plan,
            expected_row_version=version,
        )
        batch_ref = pinned.batch_ref
        LOGGER.info("run=%s config=%s batch=%s checkpoint_version=%s", run_id, config_id, batch_ref, version)

        # Capture the Spark batch and register its candidate position.
        stage = "READ_SOURCE"
        original_plan = pinned.plan.canonical_hash()
        batch = reader.read_batch(source, plan=pinned.plan)
        if pinned.plan.canonical_hash() != original_plan:
            raise ValueError("reader modified the pinned plan")
        stage = "RECORD_CAPTURED_BATCH"
        if (batch.next_position is not None) != requires_checkpoint:
            raise ValueError("captured batch position does not match reader capabilities")
        manager.record_captured_batch(
            pipeline_run_id=run_id,
            source_to_bronze_config_id=config_id,
            batch_ref=batch_ref,
            next_position=batch.next_position,
        )

        # This notebook shares a Spark frame. Separate Spark activities use a staged Delta batch.
        stage = "PREPARE_BATCH"
        with cached_dataframe(batch.dataframe) as dataframe:
            source_read = source_read_evidence(execution, batch_ref, batch.source_row_count)

            # Validate schema and persist the result before acting on a blocking failure.
            stage = "VALIDATE_SCHEMA"
            schema = runtime.validate_schema(execution, dataframe)
            if schema is not None:
                manager.record_schema_result(schema)
                if not schema.passed:
                    raise ProducerRuntimeError("SCHEMA_VALIDATION_FAILED", stage, retryable=False)

            # Evaluate quality, persist diagnostics and determine which frame to publish.
            stage = "EVALUATE_QUALITY"
            evaluation = runtime.evaluate_quality(execution, dataframe)
            if evaluation is not None:
                quality = evaluation.result
                if quality.evaluated_rows is not None:
                    source_read = source_read.model_copy(update={"selected_rows": quality.evaluated_rows})
                manager.record_quality_result(quality)
            else:
                stage = "COUNT_SOURCE_ROWS"
            publication = runtime.prepare_publication(
                dataframe, source_row_count=batch.source_row_count, quality=evaluation,
            )
            source_read = source_read.model_copy(update={"selected_rows": publication.selected_rows})

            # Append to Bronze and save publication evidence before reconciliation.
            stage = "PUBLISH_BRONZE"
            manifest = runtime.publish(
                execution, publication, batch_ref=batch_ref,
                user_metadata=manager.build_commit_metadata(execution, batch_ref=batch_ref),
            )
            stage = "RECORD_MANIFEST"
            manager.record_bronze_manifest_result(execution, manifest)

        # Reconcile using the manifest counts and batch reference.
        stage = "RECONCILE"
        reconciliation = runtime.reconcile(execution, manifest)
        manager.record_reconciliation_result(reconciliation, batch_ref=batch_ref)
        if not reconciliation.passed:
            raise ProducerRuntimeError("RECONCILIATION_CRITICAL_FAILURE", stage, retryable=False)

        # Commit incremental progress after the batch has been published and reconciled.
        if requires_checkpoint:
            stage = "COMMIT_CHECKPOINT"
            manager.commit_checkpoint(
                pipeline_run_id=run_id,
                source_to_bronze_config_id=config_id,
                batch_ref=batch_ref,
            )
            LOGGER.info("run=%s config=%s batch=%s checkpoint_committed=true", run_id, config_id, batch_ref)
    except BronzeRunAlreadyClaimedError:
        raise
    except Exception as error:
        diagnostic = describe_bronze_failure(execution, batch_ref=batch_ref, stage=stage, error=error)

    return build_run_result(
        execution, source_read=source_read, schema_validation=schema, quality=quality,
        manifest=manifest, reconciliation=reconciliation, error=diagnostic,
    )


def _bronze_features(env: Mapping[str, str]) -> BronzeFeatures:
    return BronzeFeatures(
        schema_enabled=read_env_bool(env, "ENABLE_SCHEMA", default=True),
        data_quality=read_env_bool(env, "ENABLE_DATA_QUALITY", default=True),
        reconciliation=read_env_bool(env, "ENABLE_RECONCILIATION", default=True),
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


def run_pipeline(request: PipelineRequest, *, features: BronzeFeatures | None = None) -> PipelineResult:
    """Notebook entry point. Only a selected child opens its connections."""
    load_environment(os.environ.get("EFB_ENV_FILE"))

    def prepare_silver(**selection):
        manager = SilverControlPlaneManager.from_connection_string(
            os.environ.get("CONTROL_PLANE_MODE", "DEV_LOCAL_SQL"),
            os.environ.get("CONTROL_PLANE_CONNECTION_STRING", ""),
        )
        return manager.prepare_execution(**selection)

    return run_parent(
        request,
        run_bronze=partial(ingest_postgresql, features=features),
        prepare_silver=prepare_silver,
    )


def cli() -> None:
    load_environment(os.environ.get("EFB_ENV_FILE"))
    env = os.environ

    def config_ids(value: str):
        ids = json.loads(value)
        if not isinstance(ids, list):
            raise argparse.ArgumentTypeError("config IDs must be a JSON array")
        return ids

    parser = argparse.ArgumentParser(description=__doc__)
    feature_flags = {
        "--schema": "schema_enabled",
        "--data-quality": "data_quality",
        "--reconciliation": "reconciliation",
    }
    for option, field in feature_flags.items():
        parser.add_argument(
            option, dest=field, action=argparse.BooleanOptionalAction, default=argparse.SUPPRESS,
            help="override the module setting for this Bronze run",
        )
    parser.add_argument("--run-mode", choices=("all", "bronze_only", "silver_only"),
                        default=env.get("RUN_MODE", "bronze_only"))
    parser.add_argument("--execution-group-id", default=env.get("EXECUTION_GROUP_ID"))
    parser.add_argument("--bronze-config-ids", type=config_ids, default=env.get("SOURCE_TO_BRONZE_CONFIG_IDS"))
    parser.add_argument("--silver-config-ids", type=config_ids, default=env.get("BRONZE_TO_SILVER_CONFIG_IDS"))
    parser.add_argument("--upstream-bronze-run-id", default=env.get("UPSTREAM_BRONZE_RUN_ID"))
    args = vars(parser.parse_args())
    overrides = {field: args.pop(field) for field in feature_flags.values() if field in args}
    request = PipelineRequest.model_validate(args)
    features = None
    if request.run_mode != "silver_only":
        features = replace(_bronze_features(env), **overrides)
    result = run_pipeline(request, features=features)
    print(result.to_json())
    if result.bronze and result.bronze.status in ("PARTIAL_FAILURE", "DEFERRED"):
        raise SystemExit(1)


if __name__ == "__main__" and "__file__" in globals():
    cli()
