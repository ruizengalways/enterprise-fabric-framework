"""Exercise invocation selection through the public launcher and producer runtime."""

from dataclasses import replace
import json
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from examples import ingest_delta_sharing_execution_group_to_bronze as launcher
from enterprise_fabric_framework.control_plane import SqlBronzeControlPlaneManager
from enterprise_fabric_framework.orchestration import (
    BronzeExecutionSettings,
    SqlBronzeExecutionSettings,
)
from enterprise_fabric_framework.producer_api import ExecutionGroupStatus
from tests.control_plane.test_sql_bronze_manager import _Database, _prepare_group
from tests.examples.test_ingest_delta_sharing_execution_group_to_bronze import (
    _custom_dependencies, _run_launcher,
    _spark_module,
)


def database_with_configs():
    database = _Database()
    database.configuration_row.update(execution_group_id="crm_daily")
    database.configuration_rows = [database.configuration_row, {
        **database.configuration_row,
        "source_to_bronze_config_id": "producer-102",
        "dataset_id": "other",
        "execution_group_id": "other_group",
        "source_reader_name": "unregistered",
    }]
    return database


def test_mapping_accepts_python_names_and_environment_json_equivalently():
    dictionary = BronzeExecutionSettings.from_mapping({
        "worker_id": "dev", "source_to_bronze_config_ids": ["producer-101"],
    })
    environment = BronzeExecutionSettings.from_mapping({
        "WORKER_ID": "dev", "SOURCE_TO_BRONZE_CONFIG_IDS": '["producer-101"]',
    })
    assert dictionary == environment
    assert dictionary.execution_group_id is None


@pytest.mark.parametrize("ids", [
    [], '[ ]', '["a", "a"]', ["a", "a"], '[""]', ["   "], [1],
    "a,b", '"a"', '{}', 'null', '[true]', [["a"]], ["a" * 129],
])
def test_invalid_explicit_selection_never_becomes_all_tables(ids):
    with pytest.raises(ValidationError):
        BronzeExecutionSettings.from_mapping({
            "WORKER_ID": "dev", "SOURCE_TO_BRONZE_CONFIG_IDS": ids,
            "EXECUTION_GROUP_ID": "crm_daily",
        })


def test_settings_reject_no_selection():
    with pytest.raises(ValidationError, match="provide EXECUTION_GROUP_ID"):
        BronzeExecutionSettings.from_mapping({"WORKER_ID": "dev"})


def test_ids_only_executes_selected_table_with_no_group_through_public_runtime(monkeypatch):
    database = database_with_configs()
    database.configuration_row["execution_group_id"] = None
    manager = SqlBronzeControlPlaneManager(database.connect)
    dependencies, resolvers = _custom_dependencies(database.plan)
    settings = BronzeExecutionSettings.from_mapping({
        "worker_id": "dev", "source_to_bronze_config_ids": ["producer-101"],
    })
    result = _run_launcher(monkeypatch, settings, dependencies, manager)
    assert result.status is ExecutionGroupStatus.SUCCEEDED
    assert [item.source_to_bronze_config_id for item in result.run_results] == ["producer-101"]
    assert len(resolvers.writer.writer.requests) == 1
    query, values = database.calls[0]
    assert "metadata.execution_group" not in query
    assert json.loads(values[0]) == ["producer-101"]
    allocation = next(json.loads(values[0]) for statement, values in database.calls
                      if "DECLARE @inputs TABLE" in statement)
    assert allocation["execution_group_id"] is None
    assert len(allocation["executions"]) == 1
    assert database.saved_snapshots[0]["execution_group_id"] is None


def test_group_subset_excludes_invalid_unselected_config_before_runtime_validation(monkeypatch):
    database = database_with_configs()
    database.configuration_rows[1]["execution_group_id"] = "crm_daily"
    # This unselected row would fail configuration validation if preparation loaded it.
    database.configuration_rows[1]["capture_mode"] = "INVALID"
    manager = SqlBronzeControlPlaneManager(database.connect)
    dependencies, resolvers = _custom_dependencies(database.plan)
    settings = BronzeExecutionSettings.from_mapping({
        "WORKER_ID": "dev", "EXECUTION_GROUP_ID": "crm_daily",
        "SOURCE_TO_BRONZE_CONFIG_IDS": '["producer-101"]',
    })
    result = _run_launcher(monkeypatch, settings, dependencies, manager)
    assert result.status is ExecutionGroupStatus.SUCCEEDED
    assert len(result.run_results) == len(resolvers.writer.writer.requests) == 1


@pytest.mark.parametrize("selection", [
    {"source_to_bronze_config_ids": ["missing"]},
    {"execution_group_id": "crm_daily", "source_to_bronze_config_ids": ["producer-102"]},
    {"source_to_bronze_config_ids": ["producer-101", "missing"]},
])
def test_missing_or_wrong_group_selection_fails_before_allocation(selection):
    database = database_with_configs()
    with pytest.raises(LookupError, match="missing, disabled, or outside"):
        _prepare_group(SqlBronzeControlPlaneManager(database.connect), **selection)
    assert not any("DECLARE @inputs TABLE" in statement for statement, _ in database.calls)


def test_disabled_config_cannot_be_explicitly_selected():
    database = database_with_configs()
    database.configuration_row["enabled"] = False
    with pytest.raises(LookupError):
        _prepare_group(SqlBronzeControlPlaneManager(database.connect),
            source_to_bronze_config_ids=["producer-101"],
        )
    assert not any("DECLARE @inputs TABLE" in statement for statement, _ in database.calls)


@pytest.mark.parametrize("selection", [
    {}, {"source_to_bronze_config_ids": []}, {"source_to_bronze_config_ids": "a"},
    {"source_to_bronze_config_ids": ["a", "a"]}, {"source_to_bronze_config_ids": [1]},
    {"source_to_bronze_config_ids": [" "]}, {"execution_group_id": " "},
])
def test_direct_manager_calls_validate_selection_before_database_access(selection):
    database = _Database()
    with pytest.raises(ValueError):
        _prepare_group(SqlBronzeControlPlaneManager(database.connect), **selection)
    assert database.calls == []


def test_company_ids_projection_needs_no_group_mapping():
    database = _Database()
    database.statements = replace(database.statements, load_configuration_by_ids=(
        "SELECT company_projection WHERE config_key IN "
        "(SELECT value FROM OPENJSON(:config_ids_json))"
    ))
    prepared = _prepare_group(SqlBronzeControlPlaneManager(
        database.connect, statements=database.statements,
    ), source_to_bronze_config_ids=["producer-101"])
    assert prepared.execution_group_id is None
    assert len(prepared.executions) == 1
    assert "company_projection" in database.calls[0][0]


def test_main_accepts_ids_from_environment_without_group(monkeypatch, capsys):
    database = _Database()
    manager = SqlBronzeControlPlaneManager(database.connect)
    dependencies, resolvers = _custom_dependencies(database.plan)
    environment = {
        "SOURCE_TO_BRONZE_CONFIG_IDS": '["producer-101"]',
        "WORKER_ID": "dev", "CONTROL_PLANE_CONNECTION_STRING": "secret",
    }
    _spark_module(monkeypatch, lambda: object())
    monkeypatch.setattr(launcher, "os", SimpleNamespace(environ=environment))
    monkeypatch.setattr(launcher, "build_control_manager", lambda **kwargs: manager)
    monkeypatch.setattr(launcher, "build_dependencies", lambda *args: dependencies)
    launcher.main()
    assert "SUCCEEDED" in capsys.readouterr().out
    assert len(resolvers.writer.writer.requests) == 1
    settings = SqlBronzeExecutionSettings.from_mapping(environment)
    assert "secret" not in repr(settings)


def test_explicit_multi_group_selection_shares_one_fresh_run_and_ignores_group_enable(monkeypatch):
    database = database_with_configs()
    database.configuration_rows[0]["group_enabled"] = True
    database.configuration_rows[1].update(
        source_reader_name="partner_share", group_enabled=False,
    )
    manager = SqlBronzeControlPlaneManager(database.connect)
    dependencies, resolvers = _custom_dependencies(database.plan)
    settings = BronzeExecutionSettings.from_mapping({
        "worker_id": "dev",
        "source_to_bronze_config_ids": ["producer-101", "producer-102"],
        "save_snapshot": False,
    })
    first = _run_launcher(monkeypatch, settings, dependencies, manager)
    second = _run_launcher(monkeypatch, settings, dependencies, manager)
    assert first.status is second.status is ExecutionGroupStatus.SUCCEEDED
    assert first.pipeline_run_id != second.pipeline_run_id
    assert len(first.run_results) == 2
    assert all(item.pipeline_run_id == first.pipeline_run_id for item in first.run_results)
    assert len(resolvers.writer.writer.requests) == 4
    assert database.saved_snapshots == []
