"""Explicit Spark stages accept concrete dependencies without a SQL manager."""

from unittest.mock import Mock

import pytest

from enterprise_fabric_framework.producer.contracts import BronzeFeatures
from enterprise_fabric_framework.producer.runtime import (
    ProducerRuntimeError,
    evaluate_quality,
    prepare_publication,
    publish_bronze,
    reconcile,
    validate_schema,
)
from enterprise_fabric_framework.quality import QualityEvaluation, QualityRunResult
from tests.orchestration.test_configuration_preflight import postgres_execution


@pytest.mark.parametrize("metadata", [None, "team-owned opaque audit value"])
def test_disabled_checks_and_explicit_commit_metadata(metadata):
    execution = postgres_execution(
        "orders", schema_policy=None,
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
    )
    frame, writer = Mock(), Mock()
    frame.count.return_value = 7
    assert validate_schema(execution, frame, None) is None
    assert evaluate_quality(execution, frame, None) is None
    publication = prepare_publication(frame, source_row_count=None, quality=None)
    manifest = publish_bronze(
        execution, publication, writer=writer, batch_ref="batch://" + "a" * 64,
        user_metadata=metadata,
    )
    writer.write.assert_called_once_with(frame, target_table="bronze.orders", user_metadata=metadata)
    assert manifest.published_rows == 7
    assert reconcile(execution, manifest, None).status == "SKIPPED"
    with pytest.raises(ProducerRuntimeError, match="MANIFEST_IDENTITY_MISMATCH"):
        reconcile(postgres_execution("other"), manifest, None)


def test_quality_evidence_from_another_run_is_rejected():
    evaluator = Mock()
    evaluator.evaluate.return_value = QualityEvaluation(
        valid_dataframe=Mock(), quarantine_dataframe=None,
        result=QualityRunResult(pipeline_run_id="another-run", overall_status="PASSED", rule_results=()),
    )
    with pytest.raises(ProducerRuntimeError, match="QUALITY_EVIDENCE_IDENTITY_MISMATCH"):
        evaluate_quality(postgres_execution("orders"), Mock(), evaluator)


@pytest.mark.parametrize("field,value", [
    ("pipeline_run_id", "other"), ("source_to_bronze_config_id", "other"),
    ("bronze_target", "bronze.other"), ("completion_state", "PENDING"),
    ("selected_rows", -1), ("published_rows", -1), ("rejected_rows", -1),
])
def test_invalid_manifest_never_reaches_reconciliation_plugin(field, value):
    execution = postgres_execution("orders")
    publication = prepare_publication(Mock(), source_row_count=7, quality=None)
    manifest = publish_bronze(execution, publication, writer=Mock(), batch_ref="batch://" + "a" * 64)
    evaluator = Mock()
    invalid = manifest.model_copy(update={field: value})
    if field.endswith("_rows"):
        with pytest.raises(ValueError, match=field):
            reconcile(execution, invalid, evaluator)
    else:
        with pytest.raises(ProducerRuntimeError, match="MANIFEST_IDENTITY_MISMATCH"):
            reconcile(execution, invalid, evaluator)
    evaluator.evaluate.assert_not_called()
