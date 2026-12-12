"""Run the multi-source launcher with isolated Spark and SQL bindings."""

import sys
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from examples import ingest_delta_sharing as entry
from tests.helpers import NO_CHECKS, execution, group, manager_for, spark_frame


@pytest.fixture
def launcher(monkeypatch):
    env = {
        "CONTROL_PLANE_MODE": "FABRIC", "CONTROL_PLANE_CONNECTION_STRING": "Server=fixture",
        "SQL_STATEMENTS_DIRECTORY": "/profile", "FABRIC_PIPELINE_RUN_ID": "external",
        "FABRIC_OPERATION_ID": "step", "EXECUTION_GROUP_ID": "daily",
        "ENABLE_SCHEMA": "false", "ENABLE_DATA_QUALITY": "false", "ENABLE_RECONCILIATION": "false",
    }
    monkeypatch.setattr(entry, "os", SimpleNamespace(environ=env))
    monkeypatch.setattr(entry, "load_environment", Mock())
    factory = Mock()
    monkeypatch.setattr(entry, "build_source_to_bronze_control_manager", factory)
    builder = Mock()
    for method in (builder.appName, builder.master, builder.config):
        method.return_value = builder
    monkeypatch.setitem(sys.modules, "pyspark.sql", SimpleNamespace(SparkSession=SimpleNamespace(builder=builder)))
    return env, factory, builder


@pytest.mark.parametrize("changes", [
    {"CONTROL_PLANE_CONNECTION_STRING": ""}, {"SQL_STATEMENTS_DIRECTORY": " "},
    {"EXECUTION_GROUP_ID": None}, {"SOURCE_TO_BRONZE_CONFIG_IDS": "null"},
    {"SOURCE_TO_BRONZE_CONFIG_IDS": "[]"}, {"SOURCE_TO_BRONZE_CONFIG_IDS": "orders"},
    {"SOURCE_TO_BRONZE_CONFIG_IDS": '["orders","orders"]'}, {"ENABLE_SCHEMA": "maybe", "VERBOSE": "bad"},
])
def test_invalid_environment_stops_before_sql_and_spark(launcher, changes):
    env, factory, builder = launcher
    env.update(changes)
    with pytest.raises(ValueError):
        entry.main()
    factory.assert_not_called()
    builder.appName.assert_not_called()


@pytest.mark.parametrize("mixed", [True, False])
def test_selected_readers_run_through_main(launcher, monkeypatch, mixed, capsys):
    env, factory, builder = launcher
    env.pop("EXECUTION_GROUP_ID")
    env.update(DELTA_SHARING_PROFILE="/runtime/share")
    tables = [execution("customer", source_reader="partner_share", source_ref="share.crm.customer")]
    if mixed:
        env.update(CRM_JDBC_URL="jdbc:test", CRM_JDBC_USERNAME="user", CRM_JDBC_PASSWORD="private")
        tables.append(execution())
    env["SOURCE_TO_BRONZE_CONFIG_IDS"] = '["customer","orders"]' if mixed else '["customer"]'
    manager = factory.return_value = manager_for(group(*tables))
    version = Mock(return_value=17)
    monkeypatch.setitem(sys.modules, "delta_sharing", SimpleNamespace(get_table_version=version))
    with (
        patch.object(entry.DeltaSharingReader, "read_full", return_value=spark_frame(2)) as share,
        patch.object(entry.JdbcReader, "read_full", return_value=spark_frame(4)) as jdbc,
        patch("enterprise_fabric_framework.orchestration.bronze.DefaultBronzeWriterResolver.resolve") as writer,
    ):
        result = entry.main()
    assert result.status == "SUCCEEDED", result.to_json()
    factory.assert_called_once_with("FABRIC", "Server=fixture", sql_statements_directory="/profile")
    manager.load_configurations.assert_called_once_with(
        None, source_to_bronze_config_ids=tuple(t.source_to_bronze_config_id for t in tables), features=NO_CHECKS,
    )
    manager.prepare_execution.assert_called_once_with(
        configurations=manager.load_configurations.return_value, execution_group_id=None,
        fabric_pipeline_run_id="external", fabric_operation_id="step", verbose=True,
    )
    builder.master.assert_not_called()
    version.assert_called_once_with("/runtime/share#share.crm.customer")
    share.assert_called_once_with("share.crm.customer", version=17)
    assert jdbc.called == mixed
    assert [r.manifest.published_rows for r in result.run_results] == ([2, 4] if mixed else [2])
    assert writer.return_value.write.call_count == len(tables)
    manager.record_execution_group_result.assert_called_once_with(result)
    assert "private" not in result.to_json() + capsys.readouterr().out


def test_missing_selected_binding_blocks_all_claims(launcher):
    env, factory, _ = launcher
    env["DELTA_SHARING_PROFILE"] = "/profile"
    manager = factory.return_value = manager_for(group(
        execution("customer", source_reader="partner_share", source_ref="share.crm.customer"), execution(),
    ))
    result = entry.main()
    assert [r.status for r in result.run_results] == ["DEFERRED", "FAILED"]
    manager.mark_bronze_run_running.assert_not_called()
    manager.record_execution_group_result.assert_called_once_with(result)
