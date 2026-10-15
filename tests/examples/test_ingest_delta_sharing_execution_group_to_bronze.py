from __future__ import annotations

import json
import sys
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from examples import ingest_delta_sharing_execution_group_to_bronze as launcher
from enterprise_fabric_framework.control_plane import SqlBronzeControlPlaneManager
from enterprise_fabric_framework.producer.capture import DefaultCaptureMethodResolver
from enterprise_fabric_framework.orchestration import BronzeExecutionSettings, ProducerExecutionDependencies
from enterprise_fabric_framework.producer_api import ExecutionGroupStatus
from tests.control_plane.test_sql_bronze_manager import _Database
from tests.producer.test_runtime import _DataFrame, _Resolvers


def _spark_module(monkeypatch, get_or_create):
    monkeypatch.setitem(
        sys.modules,
        "pyspark.sql",
        SimpleNamespace(
            SparkSession=SimpleNamespace(builder=SimpleNamespace(getOrCreate=get_or_create)),
        ),
    )


def _run_launcher(monkeypatch, settings, dependencies, manager):
    """Replace startup inputs only; exercise main, real orchestration and data runtime."""
    _spark_module(monkeypatch, lambda: object())
    # The scheduled example validates SQL startup settings, even with a substituted manager.
    if not isinstance(settings, launcher.SqlBronzeExecutionSettings):
        settings = launcher.SqlBronzeExecutionSettings.model_validate({
            **settings.model_dump(), "CONTROL_PLANE_CONNECTION_STRING": "test",
        })
    monkeypatch.setattr(
        launcher.SqlBronzeExecutionSettings, "from_mapping", lambda values: settings,
    )
    monkeypatch.setattr(launcher, "build_control_manager", lambda **kwargs: manager)
    monkeypatch.setattr(launcher, "build_dependencies", lambda *args: dependencies)
    return launcher.main()


def _custom_dependencies(plan):
    resolvers = _Resolvers(plan, _DataFrame(), [])
    return ProducerExecutionDependencies(
        source_readers={"partner_share": resolvers.source_reader},
        schema_validator=resolvers.schema,
        capture_method_resolver=DefaultCaptureMethodResolver(),
        quality_evaluator_resolver=resolvers.quality,
        bronze_writer_resolver=resolvers.writer,
        reconciliation_evaluator_resolver=resolvers.reconciliation,
    ), resolvers


def test_standard_ingest_uses_custom_dependencies_through_public_runtime(monkeypatch) -> None:
    database = _Database()
    routed_results = []

    class RecordingManager(SqlBronzeControlPlaneManager):
        def handle_run_result(self, result, execution):
            routed_results.append(result)
            super().handle_run_result(result, execution)

    manager = RecordingManager(database.connect)
    dependencies, resolvers = _custom_dependencies(database.plan)

    def unexpected(*args, **kwargs):
        pytest.fail("standard ingestion must use the supplied components")

    for name in (
        "build_dependencies",
        "DefaultCaptureMethodResolver",
        "FabricSqlDatabase",
        "JdbcReader",
        "DeltaSharingReader",
        "DefaultBronzeWriterResolver",
        "SparkSchemaValidator",
        "DefaultQualityEvaluatorResolver",
        "DefaultReconciliationEvaluatorResolver",
    ):
        monkeypatch.setattr(launcher, name, unexpected)

    # A company composition needs no default SQL-launcher setting.
    settings = BronzeExecutionSettings.model_validate(
        {
            "EXECUTION_GROUP_ID": "crm_daily",
            "WORKER_ID": "fabric-job-7",
            "VERBOSE": False,
            "SAVE_SNAPSHOT": False,
        }
    )
    result = _run_launcher(monkeypatch, settings, dependencies, manager)

    assert result.status is ExecutionGroupStatus.SUCCEEDED
    assert result.worker_id == "fabric-job-7"
    assert tuple(routed_results) == result.run_results
    assert resolvers.source_reader.read_count == 1
    assert len(resolvers.writer.writer.requests) == 1
    assert database.saved_snapshots == []
    assert any("pipeline_run_attempt" in statement for statement, _ in database.calls)


@pytest.mark.parametrize("use_sql_settings", [False, True])
def test_settings_report_missing_values_together(use_sql_settings) -> None:
    settings_type = (
        launcher.SqlBronzeExecutionSettings if use_sql_settings else BronzeExecutionSettings
    )
    with pytest.raises(ValidationError) as caught:
        settings_type.model_validate({})

    expected = {"WORKER_ID"}
    if use_sql_settings:
        expected.add("CONTROL_PLANE_CONNECTION_STRING")
    assert {error["loc"][0] for error in caught.value.errors()} == expected


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("EXECUTION_GROUP_ID", ""),
        ("EXECUTION_GROUP_ID", " \t\n"),
        ("EXECUTION_GROUP_ID", None),
        ("WORKER_ID", "   "),
        ("WORKER_ID", "w" * 81),
        ("CONTROL_PLANE_CONNECTION_STRING", " \t"),
        ("LEASE_RENEWAL_INTERVAL_SECONDS", "0"),
        ("LEASE_RENEWAL_INTERVAL_SECONDS", "-1"),
        ("LEASE_RENEWAL_INTERVAL_SECONDS", "nan"),
        ("LEASE_RENEWAL_INTERVAL_SECONDS", "inf"),
        ("LEASE_RENEWAL_INTERVAL_SECONDS", "invalid"),
    ],
)
def test_main_rejects_invalid_settings_before_spark_or_composition(monkeypatch, field, value):
    def unexpected(*args, **kwargs):
        pytest.fail("invalid settings must fail before Spark or component construction")

    _spark_module(monkeypatch, unexpected)
    monkeypatch.setattr(launcher, "build_control_manager", unexpected)
    monkeypatch.setattr(launcher, "build_dependencies", unexpected)
    monkeypatch.setattr(
        launcher,
        "os",
        SimpleNamespace(
            environ={
                "EXECUTION_GROUP_ID": "crm_daily",
                "WORKER_ID": "fabric-job-7",
                "CONTROL_PLANE_CONNECTION_STRING": "Server=example;Password=private-test-value",
                field: value,
            }
        ),
    )

    with pytest.raises(ValidationError) as caught:
        launcher.main()
    assert {error["loc"][0] if error["loc"] else "EXECUTION_GROUP_ID"
            for error in caught.value.errors()} == {field}
    assert "private-test-value" not in str(caught.value)


def test_control_manager_builder_preserves_secret_and_enables_optional_metadata(monkeypatch):
    connection_string = " Server=example;Password=private-test-value; "
    seen = []
    manager = object()

    class Database:
        def __init__(self, value):
            seen.append(value)

        def connect(self):
            pytest.fail("building dependencies must not open the database")

    def sql_manager(connect, *, commit_metadata_enabled, cursor_lease_enabled):
        assert cursor_lease_enabled is True
        assert callable(connect)
        assert commit_metadata_enabled is True
        return manager

    monkeypatch.setattr(launcher, "FabricSqlDatabase", Database)
    monkeypatch.setattr(launcher, "SqlBronzeControlPlaneManager", sql_manager)
    environment = {
        "EXECUTION_GROUP_ID": "crm_daily",
        "WORKER_ID": "fabric-job-7",
        "CONTROL_PLANE_CONNECTION_STRING": connection_string,
        "COMMIT_METADATA_ENABLED": "true",
        "CRM_JDBC_PASSWORD": "test-password",
    }
    settings = launcher.SqlBronzeExecutionSettings.model_validate(environment)
    built_manager = launcher.build_control_manager(
        connection_string=settings.control_plane_connection_string,
        commit_metadata_enabled=settings.commit_metadata_enabled,
        cursor_lease_enabled=settings.cursor_lease_enabled,
    )

    assert seen == [connection_string]
    assert built_manager is manager
    assert "private-test-value" not in repr(settings)
    assert "private-test-value" not in settings.model_dump_json()


def test_main_without_arguments_runs_custom_composition_through_public_runtime(monkeypatch, capsys):
    database = _Database()
    manager = SqlBronzeControlPlaneManager(database.connect)
    dependencies, resolvers = _custom_dependencies(database.plan)
    spark = object()
    environment = {
        "EXECUTION_GROUP_ID": "crm_daily",
        "WORKER_ID": "fabric-job-7",
        "CONTROL_PLANE_CONNECTION_STRING": "Server=example",
        "SAVE_SNAPSHOT": "false",
        "LEASE_RENEWAL_INTERVAL_SECONDS": "15",
    }
    _spark_module(monkeypatch, lambda: spark)
    monkeypatch.setattr(launcher, "os", SimpleNamespace(environ=environment))

    def build(received_spark, received_environment):
        assert received_spark is spark
        assert received_environment is environment
        return dependencies

    monkeypatch.setattr(launcher, "build_control_manager", lambda **kwargs: manager)
    monkeypatch.setattr(launcher, "build_dependencies", build)
    real_runner = launcher.ProducerExecutionGroupRunner

    def construct_runner(**kwargs):
        assert kwargs["execution_coordinator"] is manager
        assert kwargs["result_handler"] is manager.result_handler
        assert kwargs["lease_renewal_interval_seconds"] == 15.0
        return real_runner(**kwargs)

    monkeypatch.setattr(launcher, "ProducerExecutionGroupRunner", construct_runner)
    result = launcher.main()

    assert json.loads(capsys.readouterr().out) == result.model_dump(mode="json")
    assert result.status is ExecutionGroupStatus.SUCCEEDED
    assert len(resolvers.writer.writer.requests) == 1
    assert any("pipeline_run_attempt" in statement for statement, _ in database.calls)


def test_named_readers_run_jdbc_and_delta_sharing_through_public_runtime(monkeypatch):
    from dataclasses import replace

    from tests.producer.readers.test_reader import _DataFrame as SourceDataFrame, _SparkReader

    database = _Database()
    database.configuration_row.update(
        source_reader_name="crm_jdbc",
        source_object_ref="crm.customer",
    )
    database.configuration_rows = [
        database.configuration_row,
        {
            **database.configuration_row,
            "source_to_bronze_config_id": "producer-102",
            "dataset_id": "partner_products",
            "source_reader_name": "partner_share",
            "source_object_ref": "share.partner.products",
            "bronze_relation_ref": "bronze.partner_products",
        },
    ]

    class Spark:
        def __init__(self):
            self.readers = []

        @property
        def read(self):
            reader = _SparkReader(SourceDataFrame())
            self.readers.append(reader)
            return reader

    spark = Spark()
    monkeypatch.setattr(
        launcher, "FabricSqlDatabase", lambda _: SimpleNamespace(connect=database.connect)
    )
    version_queries = []
    monkeypatch.setitem(
        sys.modules,
        "delta_sharing",
        SimpleNamespace(
            get_table_version=lambda path: version_queries.append(path) or 17,
        ),
    )
    environment = {
        "EXECUTION_GROUP_ID": "crm_daily",
        "WORKER_ID": "fabric-job-7",
        "CONTROL_PLANE_CONNECTION_STRING": "Server=example",
        "CRM_JDBC_PASSWORD": "rotated-test-password",
        "SAVE_SNAPSHOT": "false",
    }
    settings = launcher.SqlBronzeExecutionSettings.model_validate(environment)
    dependencies = launcher.build_dependencies(spark, environment)
    manager = launcher.build_control_manager(
        connection_string=settings.control_plane_connection_string,
        commit_metadata_enabled=settings.commit_metadata_enabled,
        cursor_lease_enabled=settings.cursor_lease_enabled,
    )
    resolvers = _Resolvers(database.plan, _DataFrame(), [])
    dependencies = replace(
        dependencies,
        schema_validator=resolvers.schema,
        quality_evaluator_resolver=resolvers.quality,
        bronze_writer_resolver=resolvers.writer,
        reconciliation_evaluator_resolver=resolvers.reconciliation,
    )

    result = _run_launcher(monkeypatch, settings, dependencies, manager)

    assert result.status is ExecutionGroupStatus.SUCCEEDED
    jdbc, sharing = spark.readers
    assert jdbc.format_name == "jdbc"
    assert jdbc.option_values["dbtable"] == "crm.customer"
    assert jdbc.option_values["url"] == "jdbc:sqlserver://crm.example:1433;databaseName=crm"
    assert jdbc.option_values["user"] == "bronze_reader"
    assert jdbc.option_values["password"] == "rotated-test-password"
    assert sharing.format_name == "deltaSharing"
    assert sharing.loaded_path == "/path/to/partner.share#share.partner.products"
    assert sharing.option_values["versionAsOf"] == 17
    assert version_queries == [sharing.loaded_path]
    assert len(resolvers.writer.writer.requests) == 2
    assert "rotated-test-password" not in repr(database.calls)


def test_data_dependencies_can_be_built_without_control_settings_or_sql(monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("data composition must not construct control-plane services")

    monkeypatch.setattr(launcher, "FabricSqlDatabase", unexpected)
    monkeypatch.setattr(launcher, "SqlBronzeControlPlaneManager", unexpected)
    dependencies = launcher.build_dependencies(object(), {"CRM_JDBC_PASSWORD": "test-password"})
    assert set(dependencies.source_readers) == {"crm_jdbc", "partner_share"}
    assert isinstance(dependencies.capture_method_resolver, DefaultCaptureMethodResolver)
    assert dependencies.commit_evidence_resolver is None


def test_manager_can_override_result_handler_through_scheduled_workflow(monkeypatch):
    database = _Database()
    routed = []

    class Handler:
        def handle_run_result(self, result, execution):
            routed.append((result, execution))
            # This team's handler chooses to retain the standard SQL result writes.
            manager.handle_run_result(result, execution)

    handler = Handler()

    class TeamManager(SqlBronzeControlPlaneManager):
        @property
        def result_handler(self):
            return handler

    manager = TeamManager(database.connect)
    dependencies, components = _custom_dependencies(database.plan)
    result = _run_launcher(
        monkeypatch, BronzeExecutionSettings(execution_group_id="crm_daily", worker_id="dev"),
        dependencies, manager,
    )
    assert result.status is ExecutionGroupStatus.SUCCEEDED
    assert [item[0] for item in routed] == list(result.run_results)
    assert routed[0][1].pipeline_run_id == result.pipeline_run_id
    assert len(components.writer.writer.requests) == 1
    assert any("pipeline_run_attempt" in statement for statement, _ in database.calls)
