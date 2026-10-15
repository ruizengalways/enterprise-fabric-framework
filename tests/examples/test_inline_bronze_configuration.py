"""Manual parameters use the same public workflow without metadata queries."""

import json
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from examples import ingest_delta_sharing_execution_group_to_bronze as launcher
from enterprise_fabric_framework.control_plane import SqlBronzeControlPlaneManager
from enterprise_fabric_framework.orchestration import BronzeExecutionSettings
from enterprise_fabric_framework.producer_api import ExecutionGroupStatus, SourceCaptureMode
from tests.control_plane.test_sql_bronze_manager import _Database
from tests.examples.test_ingest_delta_sharing_execution_group_to_bronze import (
    _custom_dependencies, _run_launcher, _spark_module,
)
from tests.helpers import execution_template, prepared_execution


def configuration(database):
    return prepared_execution(database.plan).execution_spec.model_copy(update={
        "source_object_ref": "share.dev.customers", "bronze_relation_ref": "bronze_dev.customers",
    })


def test_inline_unregistered_config_runs_and_audits_parameters_without_metadata_loading(monkeypatch):
    database = _Database()
    manager = SqlBronzeControlPlaneManager(database.connect)
    dependencies, components = _custom_dependencies(database.plan)
    spec = configuration(database)
    settings = BronzeExecutionSettings.from_mapping({
        "CONFIG_SOURCE": "inline", "INLINE_CONFIGURATIONS": {"dev_customers": spec},
        "WORKER_ID": "dev", "SAVE_SNAPSHOT": False,
    })
    result = _run_launcher(monkeypatch, settings, dependencies, manager)
    assert result.status is ExecutionGroupStatus.SUCCEEDED
    assert result.run_results[0].source_to_bronze_config_id == "dev_customers"
    assert components.source_reader.request.plan.source_object == "share.dev.customers"
    assert components.writer.writer.requests[0].target_table == "bronze_dev.customers"
    assert database.saved_snapshots == []
    allocation = json.loads(database.calls[0][1][0])
    assert allocation["config_source"] == "inline"
    assert allocation["execution_group_id"] is None
    assert allocation["executions"][0]["execution_spec"] == spec.model_dump(mode="json")
    assert all("SELECT c.source_to_bronze_config_id, c.dataset_id" not in query
               for query, _ in database.calls)
    assert not any("INSERT metadata." in query for query, _ in database.calls)


def test_explicit_load_and_prepare_accept_changed_parameters_without_reloading():
    database = _Database()
    manager = SqlBronzeControlPlaneManager(database.connect)
    loaded = manager.load_configurations("crm_daily")
    assert len(database.calls) == 1
    overridden = loaded["producer-101"].model_copy(update={"bronze_relation_ref": "bronze_dev.customers"})
    prepared = manager.prepare_execution(
        configurations={"producer-101": overridden}, execution_group_id="crm_daily",
        config_source="control_table", save_snapshot=False,
    )
    assert len(database.calls) == 2  # One load, one allocation; no hidden parameter reload.
    assert prepared.executions[0].execution_spec.bronze_relation_ref == "bronze_dev.customers"
    assert prepared.config_source == "control_table"


def test_inline_json_and_python_dict_produce_same_settings():
    spec = configuration(_Database())
    values = {"config_source": "inline", "worker_id": "dev"}
    dictionary = BronzeExecutionSettings.from_mapping({**values, "inline_configurations": {
        "dev_customers": spec.model_dump(mode="json"),
    }})
    environment = BronzeExecutionSettings.from_mapping({
        "CONFIG_SOURCE": "inline", "WORKER_ID": "dev",
        "INLINE_CONFIGURATIONS": json.dumps({"dev_customers": spec.model_dump(mode="json")}),
    })
    assert dictionary == environment


def test_main_inline_mode_uses_development_function_and_never_loads_metadata(monkeypatch, capsys):
    database = _Database()
    manager = SqlBronzeControlPlaneManager(database.connect)
    dependencies, components = _custom_dependencies(database.plan)
    monkeypatch.setattr(launcher, "development_configurations", lambda: {
        "dev_customers": configuration(database),
    })
    monkeypatch.setattr(manager, "load_configurations", lambda *args, **kwargs: pytest.fail(
        "inline mode must not load metadata",
    ))
    monkeypatch.setattr(launcher, "build_control_manager", lambda **kwargs: manager)
    monkeypatch.setattr(launcher, "build_dependencies", lambda *args: dependencies)
    monkeypatch.setattr(launcher, "os", SimpleNamespace(environ={
        "CONFIG_SOURCE": "inline", "WORKER_ID": "dev",
        "CONTROL_PLANE_CONNECTION_STRING": "test",
    }))
    _spark_module(monkeypatch, lambda: object())
    launcher.main()
    assert "SUCCEEDED" in capsys.readouterr().out
    assert len(components.writer.writer.requests) == 1


@pytest.mark.parametrize("values", [
    {"CONFIG_SOURCE": "other"},
    {"CONFIG_SOURCE": "inline", "EXECUTION_GROUP_ID": "crm_daily"},
    {"CONFIG_SOURCE": "inline", "SOURCE_TO_BRONZE_CONFIG_IDS": '["a"]'},
    {"CONFIG_SOURCE": "inline", "INLINE_CONFIGURATIONS": '{}'},
    {"CONFIG_SOURCE": "inline", "INLINE_CONFIGURATIONS": '[]'},
    {"CONFIG_SOURCE": "inline", "INLINE_CONFIGURATIONS": '{"a": {}, "a": {}}'},
    {"CONFIG_SOURCE": "inline", "INLINE_CONFIGURATIONS": {"": {}}},
    {"CONFIG_SOURCE": "control_table", "EXECUTION_GROUP_ID": "crm_daily",
     "INLINE_CONFIGURATIONS": {"dev": {}}},
])
def test_invalid_or_conflicting_modes_fail_in_settings(values):
    with pytest.raises(ValidationError):
        BronzeExecutionSettings.from_mapping({"WORKER_ID": "dev", **values})


def test_direct_inline_validation_rejects_empty_parameters_and_unknown_reader_before_sql():
    database = _Database()
    manager = SqlBronzeControlPlaneManager(database.connect)
    for configs in ({}, {"": configuration(database)}):
        with pytest.raises(ValueError):
            manager.prepare_execution(configurations=configs)
    with pytest.raises(ValueError, match="not registered"):
        manager.prepare_execution(
            configurations={"dev": configuration(database)}, source_reader_names=frozenset(),
        )
    assert database.calls == []


def test_unregistered_watermark_config_gets_cursor_lease_and_advances_progress(monkeypatch):
    database = _Database()
    database.cursor_state = None
    manager = SqlBronzeControlPlaneManager(database.connect)
    dependencies, components = _custom_dependencies(database.plan)
    plan = execution_template(capture_mode=SourceCaptureMode.WATERMARK)
    plan.lease_resource_keys = ()
    spec = prepared_execution(plan).execution_spec
    result = _run_launcher(monkeypatch, BronzeExecutionSettings(
        config_source="inline", inline_configurations={"dev_watermark": spec}, worker_id="dev",
    ), dependencies, manager)
    assert result.status is ExecutionGroupStatus.SUCCEEDED
    claim = next(json.loads(values[0]) for query, values in database.calls
                 if "DECLARE @required TABLE" in query)
    assert claim["lease_resource_keys"] == ["cursor:dev_watermark"]
    assert database.cursor_advances[0]["source_to_bronze_config_id"] == "dev_watermark"
    assert len(components.writer.writer.requests) == 1
