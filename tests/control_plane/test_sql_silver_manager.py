import json

import pytest

from enterprise_fabric_framework.control_plane import (
    ControlPlaneManager,
    SilverControlPlaneManager,
    SqlSilverControlPlaneManager,
    default_silver_sql,
)
from examples.prepare_bronze_to_silver_execution_group import (
    SilverExecutionGroupSettings,
    prepare_execution_group,
)


def config(name):
    return {
        "bronze_to_silver_config_id": name,
        "dataset_id": name,
        "contract_version": 1,
        "bronze_relation_ref": f"bronze.{name}",
        "silver_relation_ref": f"silver.{name}",
        "checkpoint_ref": f"checkpoints/{name}",
        "load_strategy": "SCD1",
    }


class Executor:
    def __init__(self, configs, dependencies=(), results=()):
        self.configs = configs
        self.dependencies = dependencies
        self.results = results
        self.reads = []
        self.writes = []
        self.fail_write = False

    def _fetch_all(self, statement, parameters):
        self.reads.append(parameters)
        profile = default_silver_sql()
        if statement == profile.load_configuration:
            return self.configs
        if statement == profile.load_dependencies:
            return self.dependencies
        assert statement == profile.load_upstream_results
        return self.results

    def _execute(self, statement, parameters):
        assert statement == default_silver_sql().allocate_execution
        if self.fail_write:
            raise RuntimeError("SQL unavailable")
        self.writes.append(parameters)
        return 1


def manager(executor):
    return SqlSilverControlPlaneManager(
        lambda: None, sql_executor_factory=lambda factory: executor,
    )


def dependency(silver, bronze):
    return {"bronze_to_silver_config_id": silver, "source_to_bronze_config_id": bronze}


def test_example_public_preparation_path_external_bronze_and_fresh_runs():
    row = config("external")
    row["bronze_relation_ref"] = "s3a://partner/bronze/"
    executor = Executor([row])
    settings = SilverExecutionGroupSettings.model_validate({
        "EXECUTION_GROUP_ID": "external_silver", "CONTROL_PLANE_CONNECTION_STRING": "secret",
    })
    first = prepare_execution_group(settings, manager(executor))
    second = prepare_execution_group(settings, manager(executor))
    assert first.pipeline_run_id != second.pipeline_run_id
    assert first.executions[0].status == "READY"
    assert len(executor.reads) == 4  # No upstream lookup.
    assert "secret" not in first.to_json()


def test_partial_failure_blocks_all_required_inputs_and_missing_table():
    executor = Executor(
        [config("customers"), config("orders"), config("products"), config("missing")],
        [dependency("customers", "c"), dependency("orders", "c"), dependency("orders", "o"),
         dependency("products", "p"), dependency("missing", "absent")],
        [{"source_to_bronze_config_id": "c", "status": "FAILED"},
         {"source_to_bronze_config_id": "o", "status": "SUCCEEDED"},
         {"source_to_bronze_config_id": "p", "status": "SUCCEEDED_WITH_WARNINGS"}],
    )
    prepared = manager(executor).prepare_execution("silver", upstream_bronze_run_id="bronze-42")
    assert [item.status for item in prepared.executions] == ["SKIPPED", "SKIPPED", "READY", "SKIPPED"]
    assert prepared.executions[1].blocked_dependency_ids == ("c",)
    assert executor.reads[-1] == {"pipeline_run_id": "bronze-42"}
    payload = json.loads(executor.writes[0]["payload_json"])
    assert payload["upstream_bronze_run_id"] == "bronze-42"
    assert len(payload["executions"]) == 4


def test_missing_upstream_id_rejected_before_allocation():
    executor = Executor([config("a")], [dependency("a", "b")])
    with pytest.raises(ValueError, match="upstream_bronze_run_id is required"):
        manager(executor).prepare_execution("silver")
    assert not executor.writes


def test_nonexistent_or_unfinished_upstream_rejected_before_allocation():
    executor = Executor([config("a")], [dependency("a", "b")])
    with pytest.raises(LookupError, match="does not exist or has not completed"):
        manager(executor).prepare_execution("silver", upstream_bronze_run_id="unknown")
    assert not executor.writes


def test_explicit_override_is_audited_without_upstream_lookup_or_snapshot():
    executor = Executor([config("a")], [dependency("a", "b")])
    prepared = manager(executor).prepare_execution(
        "silver", ignore_dependencies=True, save_snapshot=False,
    )
    assert prepared.ignore_dependencies
    assert prepared.executions[0].status == "READY"
    assert prepared.executions[0].config.dependency_config_ids == ("b",)
    assert len(executor.reads) == 2
    assert executor.writes[0]["snapshot_json"] is None
    assert json.loads(executor.writes[0]["payload_json"])["ignore_dependencies"] == 1


@pytest.mark.parametrize("status", ["RUNNING", "DEFERRED", "PREPARED", "FAILED"])
def test_only_terminal_success_satisfies_dependency(status):
    executor = Executor([config("a")], [dependency("a", "b")], [
        {"source_to_bronze_config_id": "b", "status": status},
    ])
    prepared = manager(executor).prepare_execution("silver", upstream_bronze_run_id="bronze-42")
    assert prepared.executions[0].status == "SKIPPED"


def test_invalid_config_and_empty_group_fail_before_allocation():
    for rows, exception in (([], LookupError), ([config("a"), config("a")], ValueError)):
        executor = Executor(rows)
        with pytest.raises(exception):
            manager(executor).prepare_execution("silver")
        assert not executor.writes


def test_persistence_failure_is_not_reported_as_success():
    executor = Executor([config("a")])
    executor.fail_write = True
    with pytest.raises(RuntimeError, match="SQL unavailable"):
        manager(executor).prepare_execution("silver")


def test_linear_manager_inheritance():
    assert SilverControlPlaneManager.__bases__ == (ControlPlaneManager,)
    assert SqlSilverControlPlaneManager.__bases__ == (SilverControlPlaneManager,)
