"""Failure boundaries of the public group runner and parent."""

from unittest.mock import Mock, call, patch

import pytest

from enterprise_fabric_framework.control_plane import BronzeRunAlreadyClaimedError
from enterprise_fabric_framework.orchestration.bronze import run_bronze_group
from enterprise_fabric_framework.orchestration.parent import PipelineRequest, run_parent
from enterprise_fabric_framework.producer.contracts import BronzeRunError, ExecutionGroupResult, ProducerRunResult
from enterprise_fabric_framework.producer.readers import JdbcReader, SourceReaderResolver
from enterprise_fabric_framework.producer.writers import DefaultBronzeWriterResolver
from tests.helpers import execution, group, manager_for, spark_frame


def test_one_reader_is_reused_and_one_failed_table_does_not_stop_peers():
    prepared = group(execution("first"), execution("second"), execution("third"))
    manager = manager_for(prepared)
    reader = JdbcReader(Mock(), url="jdbc:test", username="user", password="fixture")
    factory = Mock(return_value=reader)
    resolver = SourceReaderResolver({"crm_jdbc": factory})
    with (
        patch.object(reader, "read_full", side_effect=[spark_frame(1), RuntimeError("private"), spark_frame(3)]) as read,
        patch.object(DefaultBronzeWriterResolver, "resolve") as writer,
    ):
        result = run_bronze_group(manager, prepared, resolve_reader=resolver.resolve)
    factory.assert_called_once_with()
    assert read.call_args_list == [call(f"dbo.{name}", version=None) for name in ("first", "second", "third")]
    assert result.status == "PARTIAL_FAILURE"
    first, second, third = result.run_results
    assert first.manifest.published_rows == 1 and third.manifest.published_rows == 3
    assert first.manifest.batch_ref != third.manifest.batch_ref
    assert first.manifest.bronze_target == "bronze.first" and third.manifest.bronze_target == "bronze.third"
    assert second.error.stage == "READ_SOURCE" and "private" not in result.to_json()
    assert [r.source_to_bronze_config_id for r in result.run_results] == ["first", "second", "third"]
    assert writer.return_value.write.call_count == 2
    assert manager.record_bronze_run_result.call_args_list == [call(r) for r in result.run_results]
    manager.record_execution_group_result.assert_called_once_with(result)
    manager.fetch_source_checkpoint.assert_not_called()
    manager.commit_checkpoint.assert_not_called()


def test_duplicate_claim_never_replaces_the_first_result():
    prepared = group(execution(incremental=True))
    manager = manager_for(prepared)
    manager.mark_bronze_run_running.side_effect = BronzeRunAlreadyClaimedError("already running")
    reader = JdbcReader(Mock(), url="jdbc:test", username="user", password="fixture")
    with patch.object(reader, "read_batch") as read, pytest.raises(BronzeRunAlreadyClaimedError):
        run_bronze_group(manager, prepared, resolve_reader=lambda _: reader)
    read.assert_not_called()
    manager.fetch_source_checkpoint.assert_not_called()
    manager.record_bronze_run_result.assert_not_called()
    manager.record_execution_group_result.assert_not_called()


def test_deferred_group_does_not_launch_silver():
    result = ExecutionGroupResult(
        pipeline_run_id="run", status="DEFERRED", run_results=(
            ProducerRunResult(pipeline_run_id="run", source_to_bronze_config_id="first", status="SUCCEEDED"),
            ProducerRunResult(pipeline_run_id="run", source_to_bronze_config_id="second", status="DEFERRED",
                              error=BronzeRunError(code="GROUP_PREFLIGHT_FAILED", stage="VALIDATE_CAPABILITIES")),
        ),
    )
    silver = Mock()
    outcome = run_parent(PipelineRequest(run_mode="all", execution_group_id="daily"),
                         run_bronze=Mock(return_value=result), prepare_silver=silver)
    assert outcome.bronze == result
    silver.assert_not_called()
