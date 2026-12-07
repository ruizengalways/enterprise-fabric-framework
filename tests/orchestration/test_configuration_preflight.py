import json
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from examples import ingest_postgresql_to_bronze as launcher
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
    BronzeRunStatus,
    ExecutionGroupStatus,
    PreparedBronzeExecution,
    PreparedExecutionGroup,
    ProducerExecutionSpec,
    SourceCursor,
)
from enterprise_fabric_framework.producer.readers import JdbcReader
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
        "schema_ref": "customer",
        "schema_mode": "STRICT",
        "schema_columns_json": '[{"name":"customer_id","data_type":"bigint","nullable":false}]',
        "quality_rules_json": "[]",
        "reconciliation_rules_json": "[]",
    }


def test_metadata_loading_reports_every_capture_mode_typo(configuration_row):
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

    with patch.object(manager._sql, "fetch_all", return_value=rows):
        with pytest.raises(ValueError) as raised:
            manager.load_configurations("daily")

    assert "address: invalid read_mode 'FUL'; expected FULL, WATERMARK, CDC" in str(raised.value)
    assert "orders: invalid read_mode 'WATERMAKR'" in str(raised.value)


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


def test_preparation_keeps_loaded_selection_and_parameters(configuration_row):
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
    prepared = manager.prepare_execution(loaded, execution_group_id="daily", verbose=False)
    current = manager.load_configurations("daily")

    allocation_cursor.execute.assert_called_once()
    statement, (payload_json,) = allocation_cursor.execute.call_args.args
    payload = json.loads(payload_json)
    assert "metadata." not in statement.lower()
    assert "OUTPUT inserted.source_to_bronze_config_id" in statement
    assert payload["execution_group_id"] == "daily"
    assert payload["executions"] == [item.model_dump(mode="json") for item in prepared.executions]
    assert {
        item.source_to_bronze_config_id: item.execution_spec.bronze_target
        for item in prepared.executions
    } == {"customer": "bronze.customer", "orders": "bronze.orders"}
    assert list(current) == ["customer"]
    assert current["customer"].bronze_target == "bronze.customer_v2"
    connection.commit.assert_called_once()
    connection.rollback.assert_not_called()


@pytest.fixture
def postgres_launcher(monkeypatch):
    environment = {
        "CONTROL_PLANE_CONNECTION_STRING": "Server=localhost",
        "SQL_STATEMENTS_DIRECTORY": str(COMMON_SQL_STATEMENTS_DIRECTORY),
        "EXECUTION_GROUP_ID": "daily",
        "LOCAL_POSTGRES_JDBC_PASSWORD": "fixture",
        "LEASE_RENEWAL_INTERVAL_SECONDS": "360",
    }
    monkeypatch.setattr(launcher, "os", SimpleNamespace(environ=environment))
    monkeypatch.setattr(launcher, "load_environment", Mock())
    manager = Mock(spec=BronzeControlPlaneManager)
    manager.health_check.return_value = True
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
        ("LEASE_RENEWAL_INTERVAL_SECONDS", "nan", "must be positive and finite"),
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


@pytest.mark.parametrize("mode", ["DEV_FABRIC_SQL", "FABRIC"])
def test_postgres_entrypoint_uses_the_configured_sql_backend(postgres_launcher, monkeypatch, mode):
    manager, _, _ = postgres_launcher
    monkeypatch.setitem(launcher.os.environ, "CONTROL_PLANE_MODE", mode)
    monkeypatch.setitem(launcher.os.environ, "SOURCE_TO_BRONZE_CONFIG_IDS", '["orders"]')
    monkeypatch.setitem(launcher.os.environ, "VERBOSE", "off")
    configure_group(manager, postgres_execution("orders", read_mode="CDC"))

    launcher.main()

    launcher.build_source_to_bronze_control_manager.assert_called_once_with(
        mode, "Server=localhost", sql_statements_directory=str(COMMON_SQL_STATEMENTS_DIRECTORY),
    )
    manager.load_configurations.assert_called_once_with("daily", source_to_bronze_config_ids=("orders",))
    manager.health_check.assert_called_once_with(verbose=False)
    builder = sys.modules["pyspark.sql"].SparkSession.builder
    if mode == "FABRIC":
        builder.master.assert_not_called()
        builder.config.assert_called_once_with("spark.sql.session.timeZone", "UTC")
    else:
        builder.master.assert_called_once_with("local[*]")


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
    assert "Bronze preflight failed for orders" in caplog.text
    assert detail in caplog.text
    assert "source_reader_names" not in manager.prepare_execution.call_args.kwargs
    launcher.build_source_to_bronze_control_manager.assert_called_once_with(
        "DEV_LOCAL_SQL", "Server=localhost",
        sql_statements_directory=str(COMMON_SQL_STATEMENTS_DIRECTORY),
    )
    manager.claim_bronze_run.assert_not_called()
    manager.record_execution_group_result.assert_called_once_with(outcome)
    assert [call.args[0] for call in manager.record_bronze_run_result.call_args_list] == [deferred, failed]
    assert spark.mock_calls == []
    sql.execute.assert_not_called()


@pytest.mark.parametrize("failure", [None, "advance", "heartbeat"])
def test_postgres_entrypoint_renews_before_publish_and_cleans_up_failed_runs(
    postgres_launcher, monkeypatch, failure,
):
    manager, sql, _ = postgres_launcher
    schema_statement = "-- manager's schema statement"
    manager._statements["record_schema_result"] = schema_statement
    execution = postgres_execution(
        "orders", read_mode="WATERMARK", watermark_column="modified_at",
        watermark_initial_value="2025-01-01T00:00:00Z",
    )
    configure_group(manager, execution)
    manager.claim_bronze_run.return_value = SourceCursor()
    manager.resolve_source_boundary.side_effect = lambda execution, cursor, boundary: boundary
    if failure == "advance":
        manager.advance_source_cursor.side_effect = RuntimeError("could not advance")
    if failure == "heartbeat":
        heartbeat = Mock(spec=launcher.CheckpointLeaseHeartbeat)
        heartbeat.raise_if_failed.side_effect = launcher.CheckpointLeaseRenewalError()
        monkeypatch.setattr(launcher, "CheckpointLeaseHeartbeat", Mock(return_value=heartbeat))

    dataframe = Mock()
    dataframe.persist.return_value = dataframe
    dataframe.count.return_value = 3
    validator = Mock()
    validator.validate.return_value = SchemaValidationResult(
        pipeline_run_id="run-1", schema_ref="orders", status="PASSED", actual_columns=(),
    )
    monkeypatch.setattr(launcher, "SparkSchemaValidator", lambda: validator)
    writer = Mock()
    writer.write.side_effect = lambda request: manager.renew_checkpoint_lease.assert_called_once()
    writer_resolver = Mock()
    writer_resolver.resolve.return_value = writer
    monkeypatch.setattr(launcher, "DefaultBronzeWriterResolver", lambda: writer_resolver)

    with patch.object(JdbcReader, "read_watermark", autospec=True, return_value=dataframe):
        outcome = launcher.main()

    result, = outcome.run_results
    assert sql.execute.call_args_list[0].args[0] == schema_statement
    assert result.status is (BronzeRunStatus.FAILED if failure else BronzeRunStatus.SUCCEEDED)
    if failure == "heartbeat":
        assert result.manifest is None
        assert result.error.code == "LEASE_RENEWAL_FAILED"
        assert result.error.stage == "VALIDATE_FENCING"
        assert result.error.retryable
        heartbeat.stop_and_check.assert_called_once()
        writer.write.assert_not_called()
        manager.renew_checkpoint_lease.assert_not_called()
        manager.advance_source_cursor.assert_not_called()
    else:
        assert result.manifest is not None
        assert manager.renew_checkpoint_lease.call_count == 2
        assert manager.advance_source_cursor.call_args.args[:2] == (execution, SourceCursor())
    manager.claim_bronze_run.assert_called_once_with(execution)
    assert manager.release_checkpoint_lease.call_count == int(failure is not None)
    manager.record_bronze_run_result.assert_called_once_with(result)


def test_postgres_entrypoint_does_not_persist_or_release_a_duplicate_claim(postgres_launcher):
    manager, sql, spark = postgres_launcher
    configure_group(manager, postgres_execution("orders"))
    manager.claim_bronze_run.side_effect = BronzeRunAlreadyClaimedError()

    with pytest.raises(BronzeRunAlreadyClaimedError):
        launcher.main()

    manager.release_checkpoint_lease.assert_not_called()
    manager.record_bronze_run_result.assert_not_called()
    manager.record_execution_group_result.assert_not_called()
    assert spark.mock_calls == []
    sql.execute.assert_not_called()
