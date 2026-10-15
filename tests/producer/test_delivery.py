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
from enterprise_fabric_framework.producer_api import (
    BronzeRunError,
    BronzeRunStatus,
    PreparedBronzeExecution,
    PreparedExecutionGroup,
    ProducerExecutionSpec,
    ProducerRunResult,
)
from tests.helpers import execution_template, prepared_execution


def test_table_execution_key_lives_on_prepared_context() -> None:
    plan = execution_template()
    execution = prepared_execution(plan)
    spec = execution.execution_spec

    assert "pipeline_run_id" not in ProducerExecutionSpec.model_fields
    assert "source_to_bronze_config_id" not in ProducerExecutionSpec.model_fields
    assert "dataset_id" not in ProducerExecutionSpec.model_fields
    assert "contract_version" not in ProducerExecutionSpec.model_fields
    assert "worker_id" not in PreparedBronzeExecution.model_fields
    assert "delivery_id" not in ProducerExecutionSpec.model_fields
    assert execution.pipeline_run_id == plan.pipeline_run_id
    assert execution.source_to_bronze_config_id == plan.source_to_bronze_config_id
    assert set(PreparedBronzeExecution.model_fields) >= {
        "pipeline_run_id",
        "source_to_bronze_config_id",
    }
    with pytest.raises(ValidationError):
        ProducerExecutionSpec.model_validate(
            {**spec.model_dump(), "pipeline_run_id": plan.pipeline_run_id}
        )


def test_producer_run_result_uses_the_canonical_versioned_contract() -> None:
    result = ProducerRunResult(
        pipeline_run_id="pipeline-42",
        source_to_bronze_config_id="producer-101",
        worker_id="worker-1",
        status=BronzeRunStatus.FAILED,
        error=BronzeRunError(code="TEST_FAILURE", stage="TEST"),
    )

    assert result.model_dump(mode="json")["schema_version"] == 1
    assert "bronze_run_id" not in ProducerRunResult.model_fields


def test_prepared_group_rejects_duplicate_configurations_and_mixed_pipeline_ids() -> None:
    execution = prepared_execution(execution_template())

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
    plan = execution_template()
    execution = prepared_execution(plan)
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
