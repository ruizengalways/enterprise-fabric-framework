from __future__ import annotations

import importlib

import pytest
from pydantic import ValidationError

import enterprise_fabric_framework.contracts as common_contracts
from enterprise_fabric_framework.quality import (
    DataQualitySeverity,
    FrozenQualityRule,
    QualityFailureAction,
)
from enterprise_fabric_framework.reconciliation import FrozenReconciliationRule
from enterprise_fabric_framework.schema import FrozenSchemaPolicy
from enterprise_fabric_framework.producer.contracts import (
    BronzeRunError,
    BronzeRunStatus,
    Checkpoint,
    CursorPosition,
    PreparedBronzeExecution,
    PreparedExecutionGroup,
    ProducerExecutionSpec,
    ProducerRunResult,
    ReadPlan,
)
from tests.helpers import execution as prepared_execution


def test_reader_settings_and_checkpoint_only_version_the_persisted_position():
    spec = prepared_execution(incremental=True).execution_spec
    assert "schema_version" not in spec.source_config.model_dump()
    assert spec.source_config.matches(spec)
    checkpoint = Checkpoint(
        position=CursorPosition(schema_ref="orders@1", payload={"id": 8}), row_version=7,
    )
    assert set(checkpoint.model_dump()) == {"position", "row_version"}
    assert checkpoint.row_version == 7 and checkpoint.position.schema_version == 1


@pytest.mark.parametrize("contract, fields", [
    (ReadPlan, {"payload": {}}),
    (CursorPosition, {"schema_ref": "orders@1", "payload": {}}),
    (ProducerExecutionSpec, prepared_execution().execution_spec.model_dump(mode="json")),
])
def test_replay_contracts_default_to_v1_and_reject_unknown_versions(contract, fields):
    data = {key: value for key, value in fields.items() if key != "schema_version"}
    assert contract.model_validate(data).schema_version == 1
    with pytest.raises(ValidationError, match="schema_version"):
        contract.model_validate(data | {"schema_version": 2})


def test_table_execution_key_lives_on_prepared_context() -> None:
    execution = prepared_execution()
    spec = execution.execution_spec

    assert "pipeline_run_id" not in ProducerExecutionSpec.model_fields
    assert "source_to_bronze_config_id" not in ProducerExecutionSpec.model_fields
    assert "dataset_id" not in ProducerExecutionSpec.model_fields
    assert "contract_version" not in ProducerExecutionSpec.model_fields
    assert "worker_id" not in PreparedBronzeExecution.model_fields
    assert "delivery_id" not in ProducerExecutionSpec.model_fields
    assert execution.pipeline_run_id == "pipeline-42"
    assert execution.source_to_bronze_config_id == "orders"
    assert set(PreparedBronzeExecution.model_fields) >= {
        "pipeline_run_id",
        "source_to_bronze_config_id",
    }
    with pytest.raises(ValidationError):
        ProducerExecutionSpec.model_validate(
            {**spec.model_dump(), "pipeline_run_id": "pipeline-42"}
        )


def test_producer_run_result_uses_the_canonical_versioned_contract() -> None:
    result = ProducerRunResult(
        pipeline_run_id="pipeline-42",
        source_to_bronze_config_id="producer-101",
        status=BronzeRunStatus.FAILED,
        error=BronzeRunError(code="TEST_FAILURE", stage="TEST"),
    )

    assert result.model_dump(mode="json")["schema_version"] == 1
    assert "bronze_run_id" not in ProducerRunResult.model_fields


def test_prepared_group_rejects_duplicate_configurations_and_mixed_pipeline_ids() -> None:
    execution = prepared_execution()

    with pytest.raises(ValidationError, match="unique within the execution group"):
        PreparedExecutionGroup(
            execution_group_id="crm_daily",
            pipeline_run_id=execution.pipeline_run_id,
            executions=(execution, execution),
        )

    other_pipeline = execution.model_copy(update={"pipeline_run_id": "pipeline-other"})
    with pytest.raises(ValidationError, match="belong to the pipeline run"):
        PreparedExecutionGroup(
            execution_group_id="crm_daily",
            pipeline_run_id=execution.pipeline_run_id,
            executions=(execution, other_pipeline),
        )


def test_shared_contracts_are_exported_only_by_their_owning_packages() -> None:
    assert FrozenSchemaPolicy.__module__ == "enterprise_fabric_framework.schema.policy"
    assert FrozenQualityRule.__module__ == "enterprise_fabric_framework.quality.rules"
    assert FrozenReconciliationRule.__module__ == "enterprise_fabric_framework.reconciliation.rules"
    assert not hasattr(common_contracts, "FrozenSchemaPolicy")
    assert not hasattr(common_contracts, "FrozenQualityRule")
    assert not hasattr(common_contracts, "FrozenReconciliationRule")


def test_public_control_plane_has_no_separate_planning_service() -> None:
    control_plane = importlib.import_module("enterprise_fabric_framework.control_plane")

    assert not hasattr(control_plane, "PlanningService")
    assert not hasattr(control_plane, "PlannedGroupStore")


def test_execution_spec_rejects_unsupported_bronze_quarantine_action() -> None:
    execution = prepared_execution()
    rules = (
        FrozenQualityRule(
            rule_id="quarantine-invalid-customer",
            capability_ref="not_null@1",
            rule_order=1,
            column_names=("customer_id",),
            severity=DataQualitySeverity.WARNING,
            failure_action=QualityFailureAction.QUARANTINE,
        ),
    )

    with pytest.raises(ValidationError, match="QUARANTINE"):
        ProducerExecutionSpec.model_validate(
            {**execution.execution_spec.model_dump(), "quality_rules": rules}
        )


@pytest.mark.parametrize("current,retired", [
    ("source_reader", "source_reader_name"),
    ("source_ref", "source_object_ref"),
    ("bronze_writer", "bronze_writer_ref"),
    ("bronze_target", "bronze_relation_ref"),
])
def test_frozen_spec_requires_current_field_names(current, retired):
    spec = prepared_execution().execution_spec
    assert ProducerExecutionSpec.from_json(spec.to_json()) == spec
    payload = spec.model_dump()
    payload[retired] = payload.pop(current)
    with pytest.raises(ValidationError, match=current):
        ProducerExecutionSpec.model_validate(payload)


@pytest.mark.parametrize("current,retired", [
    ("source_ref", "source_object_ref"),
    ("bronze_target", "bronze_relation_ref"),
])
def test_table_evidence_rejects_retired_nested_keys(current, retired):
    identity = dict(pipeline_run_id="run", source_to_bronze_config_id="orders", batch_ref="batch://" + "a"*64)
    result = ProducerRunResult.model_validate({
        "pipeline_run_id": "run", "source_to_bronze_config_id": "orders", "status": "SUCCEEDED",
        "source_read": dict(**identity, source_ref="dbo.orders", read_mode="FULL"),
        "manifest": dict(**identity, bronze_target="bronze.orders", completion_state="COMPLETE"),
    })
    assert ProducerRunResult.from_json(result.to_json()) == result
    legacy = result.to_json().replace(f'"{current}":', f'"{retired}":')
    with pytest.raises(ValidationError, match=current):
        ProducerRunResult.from_json(legacy)
