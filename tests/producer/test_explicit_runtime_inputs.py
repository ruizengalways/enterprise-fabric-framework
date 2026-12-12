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
    request = writer.write.call_args.args[0]
    assert request.dataframe is frame
    assert request.user_metadata == metadata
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
