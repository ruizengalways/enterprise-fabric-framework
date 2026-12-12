import json
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, call, patch

import pytest

from examples import ingest_postgresql_to_bronze as launcher
from enterprise_fabric_framework.orchestration import bronze as runner
from enterprise_fabric_framework.control_plane import (
    BronzeControlPlaneManager,
    BronzeRunAlreadyClaimedError,
    LocalDevSqlBronzeControlPlaneManager,
    build_source_to_bronze_control_manager,
)
from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.sql_statements import (
    COMMON_SQL_STATEMENTS_DIRECTORY,
    load_sql_statements,
)
from enterprise_fabric_framework.producer.contracts import (
    BronzeFeatures,
    BronzeRunStatus,
    ExecutionGroupStatus,
    OrchestrationContext,
    PreparedBronzeExecution,
    PreparedExecutionGroup,
    ProducerExecutionSpec,
    PinnedReadPlan,
)
from enterprise_fabric_framework.producer.readers import CapturedBatch, JdbcReader
from enterprise_fabric_framework.schema import SchemaValidationResult


@pytest.fixture
def configuration_row():
    return {
        "source_to_bronze_config_id": "customer",
        "source_reader": "local_jdbc",
        "bronze_writer": "delta_event_log@1",
        "source_ref": "dbo.customer",
        "bronze_target": "bronze.customer",
        "read_mode": "FULL",
        "reader_options_json": "{}",
        "schema_ref": "customer",
        "schema_mode": "STRICT",
        "schema_columns_json": '[{"name":"customer_id","data_type":"bigint","nullable":false}]',
        "quality_rules_json": "[]",
        "reconciliation_rules_json": "[]",
    }


def test_metadata_loading_defers_mode_validation_to_the_configured_reader(configuration_row):
    manager = build_source_to_bronze_control_manager(
        "DEV_LOCAL_SQL",
        "Server=localhost",
        sql_statements_directory=COMMON_SQL_STATEMENTS_DIRECTORY,
    )
    rows = [
        configuration_row,
        dict(configuration_row, source_to_bronze_config_id="address", read_mode="FUL"),
        dict(configuration_row, source_to_bronze_config_id="orders", read_mode="WATERMAKR"),
    ]

    features = BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False)
    with patch.object(manager._sql, "read_consistently", side_effect=lambda load: load(Mock(return_value=rows))):
        loaded = manager.load_configurations("daily", features=features)
    assert [spec.read_mode for spec in loaded.values()] == ["FULL", "FUL", "WATERMAKR"]


def test_preparation_rejects_empty_configurations_before_connecting():
    connect = Mock()
    with patch.object(
        LocalDevSqlBronzeControlPlaneManager, "_connection_factory", return_value=connect,
    ):
        manager = build_source_to_bronze_control_manager(
            "DEV_LOCAL_SQL",
            "Server=localhost",
            sql_statements_directory=COMMON_SQL_STATEMENTS_DIRECTORY,
        )

    with pytest.raises(ValueError, match="configurations must be a nonempty mapping"):
        manager.prepare_execution({}, execution_group_id="daily", verbose=False)

    connect.assert_not_called()


@pytest.mark.parametrize(
    ("lineage", "expected"),
    [
        ({}, (None, None, None)),
        (
            {"fabric_pipeline_run_id": "pipeline-123", "fabric_operation_id": "activity-456"},
            ("fabric", "pipeline-123", "activity-456"),
        ),
        (
            {"fabric_operation_id": "notebook-456"},
            ("fabric", None, "notebook-456"),
        ),
        (
            {
                "orchestration_context": OrchestrationContext(
                    orchestrator="databricks", run_id="123", step_run_id="456",
                ),
            },
            ("databricks", "123", "456"),
        ),
    ],
)
def test_preparation_keeps_loaded_selection_and_parameters(configuration_row, lineage, expected):
    orders = dict(
        configuration_row,
        source_to_bronze_config_id="orders",
        source_ref="dbo.orders",
        bronze_target="bronze.orders",
    )
    load_cursor = Mock(spec=["execute", "description", "fetchall", "close"])
    load_cursor.description = tuple((name,) for name in configuration_row)
    load_cursor.fetchall.return_value = [tuple(configuration_row.values()), tuple(orders.values())]
    allocation_cursor = Mock(spec=["execute", "description", "fetchall", "close"])
    allocation_cursor.description = (("source_to_bronze_config_id",),)
    allocation_cursor.fetchall.return_value = [("orders",), ("customer",)]
    connection = Mock()
    connection.cursor.side_effect = [load_cursor, allocation_cursor, load_cursor]

    with patch.object(
        LocalDevSqlBronzeControlPlaneManager, "_connection_factory", return_value=lambda: connection,
    ):
        manager = build_source_to_bronze_control_manager(
            "DEV_LOCAL_SQL",
            "Server=localhost",
            sql_statements_directory=COMMON_SQL_STATEMENTS_DIRECTORY,
        )

    loaded = manager.load_configurations("daily")
    # A fresh metadata query would now omit orders and return the changed customer target.
    updated_customer = dict(configuration_row, bronze_target="bronze.customer_v2")
    load_cursor.fetchall.return_value = [tuple(updated_customer.values())]
    prepared = manager.prepare_execution(
        loaded, execution_group_id="daily", verbose=False, **lineage,
    )
    current = manager.load_configurations("daily")

    allocation_cursor.execute.assert_called_once()
    statement, (payload_json,) = allocation_cursor.execute.call_args.args
    payload = json.loads(payload_json)
    assert "metadata." not in statement.lower()
    assert "OUTPUT inserted.source_to_bronze_config_id" in statement
    assert payload["execution_group_id"] == "daily"
    orchestrator_columns = ("orchestrator", "orchestrator_run_id", "orchestrator_step_run_id")
    assert tuple(payload[column] for column in orchestrator_columns) == expected
    for column in orchestrator_columns:
        assert f"JSON_VALUE(@payload_json, '$.{column}')" in statement
    if expected[0] is None:
        assert prepared.orchestration_context is None
    else:
        assert prepared.orchestration_context == OrchestrationContext(
            orchestrator=expected[0], run_id=expected[1], step_run_id=expected[2],
        )
    assert payload["fabric_pipeline_run_id"] == lineage.get("fabric_pipeline_run_id")
    assert payload["fabric_operation_id"] == lineage.get("fabric_operation_id")
    assert payload["executions"] == [item.model_dump(mode="json") for item in prepared.executions]
    assert {
        item.source_to_bronze_config_id: item.execution_spec.bronze_target
        for item in prepared.executions
    } == {"customer": "bronze.customer", "orders": "bronze.orders"}
    assert list(current) == ["customer"]
    assert current["customer"].bronze_target == "bronze.customer_v2"
    assert connection.commit.call_count == 3  # Two metadata transactions and one allocation.
    connection.rollback.assert_not_called()


def test_pipeline_run_orchestration_columns_are_installed_by_control_script():
    init = Path(__file__).resolve().parents[2] / "init/control_plane"
    table_marker = "CREATE TABLE control.pipeline_run ("
    scripts = [path for path in init.glob("*.sql") if table_marker in path.read_text()]
    assert [path.name for path in scripts] == ["002_source_to_bronze_control.sql"]
    table = scripts[0].read_text().split(table_marker, 1)[1].split("\n);", 1)[0]
    assert "orchestrator nvarchar(32) NULL" in table
    assert "orchestrator_run_id nvarchar(128) NULL" in table
    assert "orchestrator_step_run_id nvarchar(128) NULL" in table
    assert "fabric_pipeline_run_id" not in table
    assert "fabric_operation_id" not in table


@pytest.fixture
def postgres_launcher(monkeypatch):
    environment = {
        "CONTROL_PLANE_CONNECTION_STRING": "Server=localhost",
        "SQL_STATEMENTS_DIRECTORY": str(COMMON_SQL_STATEMENTS_DIRECTORY),
        "EXECUTION_GROUP_ID": "daily",
        "LOCAL_POSTGRES_JDBC_PASSWORD": "fixture",
    }
    monkeypatch.setattr(launcher, "os", SimpleNamespace(environ=environment))
    monkeypatch.setattr(launcher, "load_environment", Mock())
    manager = Mock(spec=BronzeControlPlaneManager)
    manager.health_check.return_value = True
    manager.fetch_source_checkpoint.return_value = None
    manager.build_commit_metadata.return_value = "{}"
    manager.pin_read_plan.side_effect = lambda *, plan, **_: PinnedReadPlan(
        batch_ref="batch://" + "a" * 64, plan=plan,
    )
    monkeypatch.setattr(launcher, "build_source_to_bronze_control_manager", Mock(return_value=manager))
    manager._sql = Mock()
    manager._statements = load_sql_statements(COMMON_SQL_STATEMENTS_DIRECTORY)

    spark = Mock()
    builder = Mock()
    for method in (builder.appName, builder.master, builder.config):
        method.return_value = builder
    builder.getOrCreate.return_value = spark
    pyspark = ModuleType("pyspark")
    spark_sql = ModuleType("pyspark.sql")
    spark_sql.SparkSession = SimpleNamespace(builder=builder)
    pyspark.sql = spark_sql
    monkeypatch.setitem(sys.modules, "pyspark", pyspark)
    monkeypatch.setitem(sys.modules, "pyspark.sql", spark_sql)
    return manager, manager._sql, spark


def postgres_execution(config_id, **overrides):
    spec = {
        "source_reader": "local_postgres_jdbc",
        "bronze_writer": "delta_event_log@1",
        "source_ref": f"public.{config_id}",
        "bronze_target": f"bronze.{config_id}",
        "read_mode": "FULL",
        "schema_policy": {
            "schema_ref": config_id,
            "mode": "STRICT",
            "columns": [{"name": "modified_at", "data_type": "timestamp", "nullable": False}],
        },
    }
    if "watermark_column" in overrides:
        overrides["reader_options"] = {
            "watermark_column": overrides.pop("watermark_column"),
            "initial_watermark_utc": overrides.pop("watermark_initial_value"),
        }
    return PreparedBronzeExecution(
        pipeline_run_id="run-1",
        source_to_bronze_config_id=config_id,
        execution_spec=ProducerExecutionSpec.model_validate(spec | overrides),
    )


def configure_group(manager, *executions):
    manager.load_configurations.return_value = {
        execution.source_to_bronze_config_id: execution.execution_spec for execution in executions
    }
    manager.prepare_execution.return_value = PreparedExecutionGroup(
        pipeline_run_id="run-1", execution_group_id="daily", executions=executions,
    )


@pytest.mark.parametrize(
    ("name", "value", "error"),
    [
        ("SQL_STATEMENTS_DIRECTORY", None, "SQL_STATEMENTS_DIRECTORY"),
        ("SOURCE_TO_BRONZE_CONFIG_IDS", "null", "must be a JSON array"),
        ("SOURCE_TO_BRONZE_CONFIG_IDS", "orders,customer", "must be a JSON array"),
        ("SOURCE_TO_BRONZE_CONFIG_IDS", '["orders", "orders"]', "must be unique"),
        ("VERBOSE", "maybe", "VERBOSE must be a boolean"),
        ("ENABLE_SCHEMA", "maybe", "must be a boolean"),
    ],
)
def test_postgres_entrypoint_rejects_invalid_environment_before_sql(
    postgres_launcher, monkeypatch, name, value, error,
):
    if value is None:
        monkeypatch.delitem(launcher.os.environ, name)
    else:
        monkeypatch.setitem(launcher.os.environ, name, value)

    with pytest.raises(ValueError, match=error):
        launcher.main()

    launcher.build_source_to_bronze_control_manager.assert_not_called()


@pytest.mark.parametrize("mode", ["DEV_LOCAL_SQL", "DEV_FABRIC_SQL", "FABRIC"])
def test_postgres_entrypoint_uses_the_configured_sql_backend(postgres_launcher, monkeypatch, mode):
    manager, _, _ = postgres_launcher
    monkeypatch.setitem(launcher.os.environ, "CONTROL_PLANE_MODE", mode)
    monkeypatch.setitem(launcher.os.environ, "SOURCE_TO_BRONZE_CONFIG_IDS", '["orders"]')
    monkeypatch.setitem(launcher.os.environ, "VERBOSE", "off")
    monkeypatch.setitem(launcher.os.environ, "SPARK_JARS_PACKAGES", "example:legacy:1")
    configure_group(manager, postgres_execution("orders", read_mode="CDC"))

    launcher.main()

    launcher.build_source_to_bronze_control_manager.assert_called_once_with(
        mode, "Server=localhost", sql_statements_directory=str(COMMON_SQL_STATEMENTS_DIRECTORY),
    )
    manager.load_configurations.assert_called_once_with("daily", source_to_bronze_config_ids=("orders",), features=BronzeFeatures())
    manager.health_check.assert_called_once_with(verbose=False)
    builder = sys.modules["pyspark.sql"].SparkSession.builder
    builder.master.assert_not_called()
    expected_spark_config = [call("spark.sql.session.timeZone", "UTC")]
    if mode != "FABRIC":
        expected_spark_config.extend([
            call("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"),
            call("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"),
        ])
    assert builder.config.call_args_list == expected_spark_config


@pytest.mark.parametrize(
    ("invalid_config", "error_code", "detail"),
    [
        ({"read_mode": "CDC"}, "READER_CAPTURE_MODE_UNSUPPORTED", "CDC"),
        ({"source_ref": "public.invalid table"}, "INVALID_SOURCE_PARAMETERS", "dotted identifier"),
        ({"bronze_target": "bronze.invalid table"}, "INVALID_BRONZE_TARGET", "relation"),
        ({"source_reader": "unknown"}, "UNKNOWN_SOURCE_READER", "unknown"),
        (
            {
                "read_mode": "WATERMARK",
                "watermark_column": "modifed_at",
                "watermark_initial_value": "2025-01-01T00:00:00Z",
            },
            "INVALID_SOURCE_PARAMETERS",
            "watermark_column 'modifed_at'",
        ),
    ],
)
def test_group_preflight_blocks_all_claims_when_second_table_is_misconfigured(
    postgres_launcher, invalid_config, error_code, detail, caplog,
):
    manager, sql, spark = postgres_launcher
    configure_group(manager, postgres_execution("customer"), postgres_execution("orders", **invalid_config))

    outcome = launcher.main()

    assert outcome.status is ExecutionGroupStatus.PARTIAL_FAILURE
    deferred, failed = outcome.run_results
    assert deferred.status is BronzeRunStatus.DEFERRED
    assert deferred.error.code == "GROUP_PREFLIGHT_FAILED"
    assert failed.status is BronzeRunStatus.FAILED
    assert failed.error.code == error_code
    assert f"config=orders stage=PREFLIGHT code={error_code}" in caplog.text
    assert "source_reader_names" not in manager.prepare_execution.call_args.kwargs
    launcher.build_source_to_bronze_control_manager.assert_called_once_with(
        "DEV_LOCAL_SQL", "Server=localhost",
        sql_statements_directory=str(COMMON_SQL_STATEMENTS_DIRECTORY),
    )
    manager.mark_bronze_run_running.assert_not_called()
    manager.fetch_source_checkpoint.assert_not_called()
    manager.record_execution_group_result.assert_called_once_with(outcome)
    assert [call.args[0] for call in manager.record_bronze_run_result.call_args_list] == [deferred, failed]
    assert spark.mock_calls == []
    sql.execute.assert_not_called()


@pytest.mark.parametrize(("mode", "switch_value"), [("FULL", "false"), ("WATERMARK", " FaLsE ")])
def test_postgres_entrypoint_skips_configured_checks_with_environment_switches(
    postgres_launcher, monkeypatch, mode, switch_value,
):
    manager, sql, _ = postgres_launcher
    for name in (
        "ENABLE_SCHEMA", "ENABLE_DATA_QUALITY",
        "ENABLE_RECONCILIATION",
    ):
        monkeypatch.setitem(launcher.os.environ, name, switch_value)

    watermark = {
        "watermark_column": "updated_at",
        "watermark_initial_value": "2025-01-01T00:00:00Z",
    } if mode == "WATERMARK" else {}
    execution = postgres_execution(
        "orders", read_mode=mode, **watermark,
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
        schema_policy=None,
    )
    configure_group(manager, execution)
    dataframe = Mock()
    dataframe.persist.return_value = dataframe
    dataframe.count.return_value = 3
    reader_method = "read_watermark" if mode == "WATERMARK" else "read_full"

    with (
        patch.object(JdbcReader, reader_method, return_value=dataframe),
        patch.object(runner.SparkSchemaValidator, "validate") as validate_schema,
        patch.object(runner.DefaultQualityEvaluatorResolver, "resolve") as resolve_quality,
        patch.object(runner.DefaultReconciliationEvaluatorResolver, "resolve") as resolve_recon,
        patch.object(runner.DefaultBronzeWriterResolver, "resolve") as resolve_writer,
    ):
        result, = launcher.main().run_results

    assert result.status is BronzeRunStatus.SUCCEEDED
    validate_schema.assert_not_called()
    resolve_quality.assert_not_called()
    resolve_recon.assert_not_called()
    assert result.schema_validation is None
    assert result.quality is None
    assert result.source_read.selected_rows == result.manifest.published_rows == 3
    assert result.reconciliation.status == "SKIPPED"
    assert result.reconciliation.passed
    assert result.reconciliation.rule_results == ()
    assert resolve_writer.return_value.write.call_args.args[0].dataframe is dataframe
    dataframe.count.assert_called_once_with()
    dataframe.unpersist.assert_called_once_with(blocking=False)

    manager.record_bronze_manifest_result.assert_called_once_with(execution, result.manifest)
    started = call.mark_bronze_run_running(
        pipeline_run_id="run-1", source_to_bronze_config_id="orders", requires_checkpoint=mode == "WATERMARK",
    )
    assert started in manager.mock_calls
    if mode == "WATERMARK":
        fetch = call.fetch_source_checkpoint(source_to_bronze_config_id="orders")
        assert manager.mock_calls.index(started) < manager.mock_calls.index(fetch)
        manager.commit_checkpoint.assert_called_once_with(
            pipeline_run_id="run-1", source_to_bronze_config_id="orders", batch_ref=result.manifest.batch_ref,
        )
    else:
        manager.fetch_source_checkpoint.assert_not_called()
        manager.commit_checkpoint.assert_not_called()
    manager.record_reconciliation_result.assert_called_once_with(result.reconciliation, batch_ref=result.manifest.batch_ref)
    sql.execute.assert_not_called()
    manager.record_bronze_run_result.assert_called_once_with(result)


@pytest.mark.parametrize("failure", [None, "advance"])
def test_watermark_records_checks_and_preserves_publication_on_checkpoint_failure(
    postgres_launcher, monkeypatch, failure,
):
    from enterprise_fabric_framework.quality import QualityEvaluation, QualityRunResult

    manager, _, _ = postgres_launcher
    execution = postgres_execution(
        "orders", read_mode="WATERMARK", watermark_column="modified_at",
        watermark_initial_value="2025-01-01T00:00:00Z",
    )
    configure_group(manager, execution)
    if failure == "advance":
        manager.commit_checkpoint.side_effect = RuntimeError("could not advance")
    dataframe = Mock()
    dataframe.persist.return_value = dataframe
    dataframe.count.return_value = 3
    validator = Mock()
    validator.validate.return_value = SchemaValidationResult(
        pipeline_run_id="run-1", schema_ref="orders", status="PASSED", actual_columns=(),
    )
    monkeypatch.setattr(runner, "SparkSchemaValidator", lambda: validator)
    evaluator = Mock()
    evaluator.evaluate.return_value = QualityEvaluation(
        valid_dataframe=dataframe, quarantine_dataframe=None,
        result=QualityRunResult(
            pipeline_run_id="run-1", overall_status="PASSED", rule_results=(),
            evaluated_rows=3, accepted_rows=3,
        ),
    )
    monkeypatch.setattr("enterprise_fabric_framework.producer.runtime.NotNullDataQualityEvaluator", lambda _: evaluator)
    writer = Mock()
    writer_resolver = Mock()
    writer_resolver.resolve.return_value = writer
    monkeypatch.setattr(runner, "DefaultBronzeWriterResolver", lambda: writer_resolver)

    with patch.object(JdbcReader, "read_watermark", autospec=True, return_value=dataframe):
        outcome = launcher.main()

    result, = outcome.run_results
    manager.record_schema_result.assert_called_once_with(result.schema_validation)
    assert result.status is (BronzeRunStatus.FAILED if failure else BronzeRunStatus.SUCCEEDED)
    assert result.manifest is not None
    assert result.quality.overall_status == "PASSED"
    assert result.reconciliation.status == "PASSED"
    assert manager.commit_checkpoint.call_args.kwargs["batch_ref"] == result.manifest.batch_ref
    writer.write.assert_called_once()
    dataframe.unpersist.assert_called_once()
    manager.mark_bronze_run_running.assert_called_once_with(
        pipeline_run_id=execution.pipeline_run_id, source_to_bronze_config_id="orders", requires_checkpoint=True,
    )
    manager.record_bronze_run_result.assert_called_once_with(result)


def test_postgres_entrypoint_does_not_persist_a_duplicate_claim(postgres_launcher):
    manager, sql, spark = postgres_launcher
    configure_group(manager, postgres_execution("orders"))
    manager.mark_bronze_run_running.side_effect = BronzeRunAlreadyClaimedError()

    with pytest.raises(BronzeRunAlreadyClaimedError):
        launcher.main()

    manager.fetch_source_checkpoint.assert_not_called()
    manager.record_bronze_run_result.assert_not_called()
    manager.record_execution_group_result.assert_not_called()
    assert spark.mock_calls == []
    sql.execute.assert_not_called()


def test_postgres_entrypoint_records_checkpoint_fetch_failure_before_source_read(postgres_launcher):
    manager, _, _ = postgres_launcher
    execution = postgres_execution(
        "orders", read_mode="WATERMARK", watermark_column="modified_at",
        watermark_initial_value="2025-01-01T00:00:00Z",
    )
    configure_group(manager, execution)
    manager.fetch_source_checkpoint.side_effect = RuntimeError("checkpoint unavailable")

    with patch.object(JdbcReader, "read_watermark") as read:
        result, = launcher.main().run_results

    assert result.status is BronzeRunStatus.FAILED
    assert result.error.code == "FETCH_CHECKPOINT_FAILED"
    manager.record_bronze_run_result.assert_called_once_with(result)
    manager.pin_read_plan.assert_not_called()
    read.assert_not_called()


def test_load_freezes_only_enabled_modules_for_watermark(configuration_row):
    manager = build_source_to_bronze_control_manager(
        "DEV_LOCAL_SQL", "Server=localhost", sql_statements_directory=COMMON_SQL_STATEMENTS_DIRECTORY,
    )
    core = {name: value for name, value in configuration_row.items()
            if not name.startswith(("schema_", "quality_", "reconciliation_"))}
    core.update(read_mode="WATERMARK", reader_options_json=json.dumps({
        "watermark_column": "updated_at", "initial_watermark_utc": "2026-01-01T00:00:00Z",
    }))
    rule = {"rule_id": "key", "capability_ref": "not_null@1", "column_names": ["id"], "rule_order": 1}
    features = BronzeFeatures(schema_enabled=False, reconciliation=False)
    read = Mock(side_effect=[
        [core], [{"source_to_bronze_config_id": "customer", "quality_rules_json": json.dumps([rule])}],
    ])
    with patch.object(manager._sql, "read_consistently", side_effect=lambda load: load(read)):
        spec = manager.load_configurations("daily", features=features)["customer"]
    assert read.call_count == 2
    assert "metadata.source_to_bronze_dq_rule" in read.call_args_list[1].args[0]
    for sql_call in read.call_args_list:
        assert "metadata.source_to_bronze_schema_policy" not in sql_call.args[0]
        assert "metadata.source_to_bronze_reconciliation_rule" not in sql_call.args[0]
    frozen = ProducerExecutionSpec.from_json(spec.to_json())
    assert frozen.schema_policy is None
    assert frozen.features == features
    assert frozen.quality_rules[0].rule_id == "key"
    saved = json.loads(spec.to_json())
    assert saved["features"] == {
        "schema_enabled": False, "data_quality": True, "reconciliation": False,
    }
    assert saved["reader_options"]["watermark_column"] == "updated_at"


def test_missing_enabled_schema_fails_whole_group_before_claim(postgres_launcher):
    manager, _, _ = postgres_launcher
    configure_group(manager, postgres_execution("valid"), postgres_execution("missing", schema_policy=None))
    result = launcher.main()
    assert [table.status for table in result.run_results] == ["DEFERRED", "FAILED"]
    manager.mark_bronze_run_running.assert_not_called()
    manager.fetch_source_checkpoint.assert_not_called()


def test_watermark_with_only_dq_consumes_checked_frame_and_reuses_counts(postgres_launcher):
    from enterprise_fabric_framework.quality import QualityEvaluation, QualityRunResult

    manager, _, _ = postgres_launcher
    features = BronzeFeatures(schema_enabled=False, reconciliation=False)
    execution = postgres_execution(
        "orders", features=features, schema_policy=None, read_mode="WATERMARK",
        watermark_column="updated_at", watermark_initial_value="2026-01-01T00:00:00Z",
        quality_rules=[dict(rule_id="key", capability_ref="not_null@1", rule_order=0, column_names=["id"])],
    )
    configure_group(manager, execution)
    frame = Mock()
    frame.persist.return_value = frame
    evaluation = QualityEvaluation(valid_dataframe=Mock(), quarantine_dataframe=None, result=QualityRunResult(
        pipeline_run_id="run-1", overall_status="PASSED", rule_results=(), evaluated_rows=3, accepted_rows=3,
    ))
    with (
        patch.object(JdbcReader, "read_watermark", return_value=frame),
        patch.object(runner, "SparkSchemaValidator") as schema,
        patch.object(runner.DefaultQualityEvaluatorResolver, "resolve") as quality,
        patch.object(runner, "DefaultReconciliationEvaluatorResolver") as recon,
        patch.object(runner.DefaultBronzeWriterResolver, "resolve") as writer,
    ):
        quality.return_value.evaluate.return_value = evaluation
        result, = launcher.ingest_postgresql(
            execution_group_id=None, source_to_bronze_config_ids=["orders"], features=features,
        ).run_results
    assert result.status == "SUCCEEDED"
    assert result.manifest.published_rows == 3
    assert result.reconciliation.status == "SKIPPED"
    assert writer.return_value.write.call_args.args[0].dataframe is evaluation.valid_dataframe
    frame.count.assert_not_called()
    schema.assert_not_called()
    recon.assert_not_called()
    manager.commit_checkpoint.assert_called_once()


def test_public_producer_runtime_skips_disabled_modules():
    from enterprise_fabric_framework.producer.runtime import ProducerRuntime

    execution = postgres_execution(
        "orders", schema_policy=None,
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
    )
    frame = Mock()
    frame.persist.return_value = frame
    frame.count.return_value = 7
    schema, dq, recon, writer = Mock(), Mock(), Mock(), Mock()
    runtime = ProducerRuntime(
        execution_spec=execution.execution_spec,
        schema_validator=schema, quality_evaluator=dq, reconciliation_evaluator=recon, writer=writer,
    )
    result = runtime.run(execution, batch=CapturedBatch(frame), batch_ref="batch://" + "a" * 64)
    assert result.status == "SUCCEEDED"
    assert result.schema_validation is result.quality is None
    assert result.reconciliation.status == "SKIPPED"
    assert result.manifest.published_rows == 7
    assert writer.write.call_args.args[0].dataframe is frame
    schema.validate.assert_not_called()
    dq.evaluate.assert_not_called()
    recon.evaluate.assert_not_called()


def test_postgres_records_manifest_before_reconciliation_and_keeps_it_on_failure(postgres_launcher):
    manager, _, _ = postgres_launcher
    features = BronzeFeatures(schema_enabled=False, data_quality=False)
    execution = postgres_execution(
        "orders", features=features, schema_policy=None, read_mode="WATERMARK",
        watermark_column="modified_at", watermark_initial_value="2025-01-01T00:00:00Z",
    )
    configure_group(manager, execution)
    frame = Mock()
    frame.persist.return_value = frame
    frame.count.return_value = 3

    def reconcile(_runtime, _execution, manifest):
        manager.record_bronze_manifest_result.assert_called_once_with(execution, manifest)
        manager.commit_checkpoint.assert_not_called()
        raise RuntimeError("reconciliation unavailable")

    with (
        patch.object(JdbcReader, "read_watermark", return_value=frame),
        patch.object(runner.DefaultBronzeWriterResolver, "resolve"),
        patch.object(runner.ProducerRuntime, "reconcile", autospec=True, side_effect=reconcile),
    ):
        result, = launcher.ingest_postgresql(
            execution_group_id=None, source_to_bronze_config_ids=["orders"], features=features,
        ).run_results

    assert result.status is BronzeRunStatus.FAILED
    assert result.error.code == "RECONCILE_FAILED"
    assert result.manifest.published_rows == 3
    manager.record_bronze_manifest_result.assert_called_once_with(execution, result.manifest)
    manager.record_reconciliation_result.assert_not_called()
    manager.commit_checkpoint.assert_not_called()
    manager.record_bronze_run_result.assert_called_once_with(result)
