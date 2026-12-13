"""The caller can edit a loaded spec before preparation. SQL still requires a registered ID."""

import json
from unittest.mock import Mock, patch

import pytest

from enterprise_fabric_framework.producer.contracts import OrchestrationContext, ProducerExecutionSpec
from tests.helpers import NO_CHECKS, execution, sql_manager


def test_prepare_freezes_changed_parameters_and_does_not_reload():
    manager = sql_manager()
    row = dict(source_to_bronze_config_id="orders", source_ref="dbo.orders", source_reader="crm_jdbc",
               read_mode="FULL", bronze_target="bronze.orders", bronze_writer="delta_event_log@1",
               reader_options_json="{}")
    with (
        patch.object(manager._sql, "read_consistently", side_effect=lambda load: load(Mock(return_value=[row]))) as read,
        patch.object(manager._sql, "execute_fetch_all") as allocate,
    ):
        loaded = manager.load_configurations(source_to_bronze_config_ids=["orders"], features=NO_CHECKS)
        changed = loaded["orders"].model_dump(mode="json")
        changed.update(read_mode="INCREMENTAL", reader_options={
            "cursor_policy": "NUMERIC", "cursor_column": "order_id", "initial_value": 0,
        })
        prepared = manager.prepare_execution({"orders": changed})
        changed["reader_options"]["initial_value"] = 99
    read.assert_called_once()
    saved = json.loads(allocate.call_args.args[1]["payload_json"])
    frozen = prepared.executions[0].execution_spec
    assert frozen == ProducerExecutionSpec.model_validate(saved["executions"][0]["execution_spec"])
    assert frozen.reader_options["initial_value"] == 0
    assert loaded["orders"].read_mode == "FULL"
    assert saved["execution_group_id"] is None


@pytest.mark.parametrize("config", [
    {}, {"orders": {}}, {" ": execution().execution_spec},
    {"orders": execution(source_reader="unknown").execution_spec},
    {"orders": execution().execution_spec.model_dump() | {"source_ref": "x" * 513}},
    {"orders": execution().execution_spec.model_dump() | {"bronze_target": "x" * 513}},
    {"orders": execution().execution_spec.model_dump() | {"password": "invalid"}},
])
def test_invalid_explicit_parameters_fail_before_allocation(config):
    manager = sql_manager()
    with patch.object(manager._sql, "execute_fetch_all") as allocate, pytest.raises(ValueError):
        manager.prepare_execution(config, source_reader_names={"crm_jdbc"})
    allocate.assert_not_called()


@pytest.mark.parametrize("lineage", [
    {"fabric_pipeline_run_id": " "},
    {"fabric_operation_id": "x" * 129},
    {"fabric_operation_id": "step", "orchestration_context": OrchestrationContext(orchestrator="fabric")},
])
def test_invalid_or_mixed_lineage_fails_before_allocation(lineage):
    manager = sql_manager()
    with patch.object(manager._sql, "execute_fetch_all") as allocate, pytest.raises(ValueError):
        manager.prepare_execution({"orders": execution().execution_spec}, **lineage)
    allocate.assert_not_called()
