"""Public Spark workflow with injected provider, SQL and plugin responses."""

from unittest.mock import Mock, patch

import pytest

from enterprise_fabric_framework.control_plane import CheckpointVersionConflictError
from enterprise_fabric_framework.orchestration import bronze
from enterprise_fabric_framework.producer.contracts import BronzeFeatures, Checkpoint, CursorPosition
from enterprise_fabric_framework.producer.readers import JdbcReader
from enterprise_fabric_framework.producer.readers.reader import SourceReaderError
from enterprise_fabric_framework.quality import QualityEvaluation, QualityRunResult
from enterprise_fabric_framework.reconciliation import ReconciliationResult
from enterprise_fabric_framework.schema import SchemaValidationResult
from tests.helpers import execution, group, manager_for, spark_frame


@pytest.fixture
def reader():
    return JdbcReader(Mock(), url="jdbc:test", username="user", password="private")


@pytest.mark.parametrize("failure", [None, "plan", "pin", "read", "capture", "manifest", "commit"])
def test_incremental_progress_and_failure_boundaries(reader, failure, caplog):
    prepared = group(execution(incremental=True))
    manager = manager_for(prepared)
    manager.fetch_source_checkpoint.return_value = Checkpoint(
        row_version=7, position=CursorPosition(schema_ref="cursor.timestamp_watermark@1",
                                              payload={"watermark": "2022-01-01T00:00:00Z"}),
    )
    stages = {
        "plan": "PLAN_READ", "pin": "PIN_READ_PLAN", "read": "READ_SOURCE",
        "capture": "RECORD_CAPTURED_BATCH", "manifest": "RECORD_MANIFEST", "commit": "COMMIT_CHECKPOINT",
    }
    if failure == "plan":
        manager.fetch_source_checkpoint.return_value = Checkpoint(
            row_version=7, position=CursorPosition(schema_ref="cursor.numeric@1", payload={"key": 1}),
        )
    elif failure == "commit":
        manager.commit_checkpoint.side_effect = CheckpointVersionConflictError("secret-detail")
    elif failure in ("pin", "capture", "manifest"):
        method = {"pin": manager.pin_read_plan, "capture": manager.record_captured_batch,
                  "manifest": manager.record_bronze_manifest_result}[failure]
        method.side_effect = RuntimeError("secret-detail")
    frame = spark_frame()
    with (
        patch.object(reader, "read_watermark", return_value=frame) as read,
        patch.object(bronze.DefaultBronzeWriterResolver, "resolve") as writer,
    ):
        if failure == "read":
            read.side_effect = SourceReaderError("SOURCE_UNAVAILABLE", retryable=True)
        result, = bronze.run_bronze_group(manager, prepared, resolve_reader=lambda _: reader).run_results

    assert result.status == ("FAILED" if failure else "SUCCEEDED")
    assert "secret-detail" not in caplog.text + result.to_json()
    assert read.call_count == int(failure not in ("plan", "pin"))
    assert writer.return_value.write.call_count == int(failure in (None, "manifest", "commit"))
    assert manager.commit_checkpoint.call_count == int(failure in (None, "commit"))
    manager.record_bronze_run_result.assert_called_once_with(result)
    if failure:
        assert result.error.stage == stages[failure]
        assert result.error.retryable == (failure == "read")
    if failure == "commit":
        assert result.error.code == "CHECKPOINT_VERSION_CONFLICT"
    if failure in (None, "manifest", "commit"):
        assert result.manifest.published_rows == 3
        assert manager.pin_read_plan.call_args.kwargs["expected_row_version"] == 7
        assert read.call_args.kwargs["lower_bound"] == "2022-01-01T00:00:00+00:00"
        capture = manager.record_captured_batch.call_args.kwargs
        assert capture["next_position"].payload["watermark"] == read.call_args.kwargs["upper_bound"]
        assert capture["batch_ref"] == result.manifest.batch_ref
        frame.unpersist.assert_called_once()
    if failure is None:
        manager.commit_checkpoint.assert_called_once_with(
            pipeline_run_id="pipeline-42", source_to_bronze_config_id="orders", batch_ref=result.manifest.batch_ref,
        )


@pytest.mark.parametrize("resolved,status,version", [
    (0, "AVAILABLE", 0),
    (9, "AVAILABLE", 9),
    (LookupError("private driver message"), "UNAVAILABLE", None),
    (None, "UNAVAILABLE", None),
    (False, "UNAVAILABLE", None),
    ("0", "UNAVAILABLE", None),
    (-1, "UNAVAILABLE", None),
    (2**63, "UNAVAILABLE", None),
    (None, "NOT_REQUESTED", None),
])
def test_append_is_never_retried_for_missing_commit_evidence(reader, resolved, status, version, caplog):
    prepared = group(execution())
    manager = manager_for(prepared)
    resolver = Mock()
    if status == "NOT_REQUESTED":
        manager.build_commit_metadata.return_value = None
    if isinstance(resolved, Exception):
        resolver.resolve.side_effect = resolved
    else:
        resolver.resolve.return_value = resolved
    frame = spark_frame()
    with (
        patch.object(reader, "read_full", return_value=frame),
        patch.object(bronze.DefaultBronzeWriterResolver, "resolve") as writer,
    ):
        result, = bronze.run_bronze_group(
            manager, prepared, resolve_reader=lambda _: reader, commit_evidence_resolver=resolver,
        ).run_results
    assert result.status == "SUCCEEDED"
    writer.return_value.write.assert_called_once()
    assert writer.return_value.write.call_args.kwargs["user_metadata"] == manager.build_commit_metadata.return_value
    if status == "NOT_REQUESTED":
        resolver.resolve.assert_not_called()
    else:
        resolver.resolve.assert_called_once_with(frame, "bronze.orders", "fixture-marker")
    manager.record_bronze_manifest_result.assert_called_once_with(prepared.executions[0], result.manifest)
    assert result.manifest.commit_evidence_status == status
    assert result.manifest.delta_version == version
    expected_ref = f"delta://bronze.orders#{version}" if version is not None else None
    assert result.manifest.target_commit_ref == expected_ref
    assert "private driver message" not in caplog.text


@pytest.mark.parametrize("stage", ["schema", "quality", "reconciliation"])
@pytest.mark.parametrize("identity", ["pipeline_run_id", "source_to_bronze_config_id"])
def test_mismatched_check_identity_is_never_persisted(reader, stage, identity):
    features = BronzeFeatures(schema_enabled=stage == "schema", data_quality=stage == "quality",
                              reconciliation=stage == "reconciliation")
    prepared = group(execution(
        incremental=True, features=features,
        schema_policy={"schema_ref": "orders", "mode": "STRICT",
                       "columns": [{"name": "modified_at", "data_type": "timestamp", "nullable": False}]},
    ))
    manager = manager_for(prepared)
    wrong = {"pipeline_run_id": "pipeline-42", "source_to_bronze_config_id": "orders", identity: "other"}
    frame = spark_frame()
    with (
        patch.object(reader, "read_watermark", return_value=frame),
        patch.object(bronze.SparkSchemaValidator, "validate") as schema,
        patch.object(bronze.DefaultQualityEvaluatorResolver, "resolve") as dq,
        patch.object(bronze.DefaultReconciliationEvaluatorResolver, "resolve") as recon,
        patch.object(bronze.DefaultBronzeWriterResolver, "resolve") as writer,
    ):
        schema.return_value = SchemaValidationResult(**wrong, schema_ref="orders", actual_columns=(), status="PASSED")
        dq.return_value.evaluate.return_value = QualityEvaluation(
            valid_dataframe=frame, quarantine_dataframe=None,
            result=QualityRunResult(**wrong, overall_status="PASSED", rule_results=()),
        )
        recon.return_value.evaluate.return_value = ReconciliationResult(
            **wrong, passed=True, status="PASSED", rule_results=(),
        )
        result, = bronze.run_bronze_group(manager, prepared, resolve_reader=lambda _: reader).run_results
    assert result.error.code == f"{stage.upper()}_EVIDENCE_IDENTITY_MISMATCH"
    assert writer.return_value.write.call_count == int(stage == "reconciliation")
    getattr(manager, f"record_{stage}_result").assert_not_called()
    manager.commit_checkpoint.assert_not_called()


@pytest.mark.parametrize("case", ["warning", "quarantine", "unbalanced"])
def test_quality_counts_and_publication_gate(reader, case):
    features = BronzeFeatures(schema_enabled=False, data_quality=True, reconciliation=False)
    prepared = group(execution(incremental=True, features=features))
    manager = manager_for(prepared)
    source, approved = spark_frame(5), spark_frame(4 if case == "unbalanced" else 5)
    with (
        patch.object(reader, "read_watermark", return_value=source),
        patch.object(bronze.DefaultQualityEvaluatorResolver, "resolve") as dq,
        patch.object(bronze.DefaultBronzeWriterResolver, "resolve") as writer,
    ):
        dq.return_value.evaluate.return_value = QualityEvaluation(
            valid_dataframe=approved, quarantine_dataframe=Mock() if case == "quarantine" else None,
            result=QualityRunResult(pipeline_run_id="pipeline-42", overall_status="WARNING", rule_results=()),
        )
        outcome = bronze.run_bronze_group(manager, prepared, resolve_reader=lambda _: reader)
    result, = outcome.run_results
    assert result.source_read.selected_rows == 5
    source.count.assert_called_once()
    if case == "warning":
        assert outcome.status == result.status == "SUCCEEDED_WITH_WARNINGS"
        assert result.manifest.published_rows == 5
        approved.count.assert_called_once()
        assert writer.return_value.write.call_args.args[0] is approved
        manager.commit_checkpoint.assert_called_once()
    else:
        assert result.error.code == ("BRONZE_QUARANTINE_UNSUPPORTED" if case == "quarantine"
                                     else "QUALITY_ROW_COUNT_MISMATCH")
        writer.return_value.write.assert_not_called()
        manager.commit_checkpoint.assert_not_called()
