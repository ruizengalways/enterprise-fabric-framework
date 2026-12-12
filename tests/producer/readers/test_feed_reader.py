"""Test the finite feed adapters through the public group runner and pinned plan."""

from unittest.mock import Mock, call, patch

import pytest

from enterprise_fabric_framework.control_plane import BronzeControlPlaneManager
from enterprise_fabric_framework.orchestration.bronze import run_bronze_group
from enterprise_fabric_framework.producer.contracts import (
    BronzeFeatures, Checkpoint, CursorPosition, PinnedReadPlan, PreparedBronzeExecution,
    PreparedExecutionGroup, ProducerExecutionSpec,
)
from enterprise_fabric_framework.producer.readers import TokenReader, VersionReader
from enterprise_fabric_framework.producer.readers.reader import SourceReaderError
from enterprise_fabric_framework.producer.writers import DefaultBronzeWriterResolver

TOKEN = {"cursor_policy": "TOKEN", "page_size": 50, "max_pages": 2}
VERSION = {"cursor_policy": "VERSION", "first_version": 0}


def run_feed(reader, options, position=None):
    spec = ProducerExecutionSpec(
        source_reader="feed", source_ref="orders", read_mode="INCREMENTAL", reader_options=options,
        bronze_target="bronze.orders", bronze_writer="delta_event_log@1",
        features=BronzeFeatures(schema_enabled=False, data_quality=False, reconciliation=False),
    )
    execution = PreparedBronzeExecution(
        pipeline_run_id="run", source_to_bronze_config_id="orders", execution_spec=spec,
    )
    group = PreparedExecutionGroup(pipeline_run_id="run", executions=(execution,))
    manager = Mock(spec=BronzeControlPlaneManager)
    manager.fetch_source_checkpoint.return_value = Checkpoint(position=position, row_version=5) if position else None
    manager.pin_read_plan.side_effect = lambda plan, **kw: PinnedReadPlan(batch_ref="batch://" + "b"*64, plan=plan)
    manager.build_commit_metadata.return_value = "{}"
    with patch.object(DefaultBronzeWriterResolver, "resolve") as writer:
        result, = run_bronze_group(manager, group, resolve_reader=lambda name: reader).run_results
        if result.error:
            writer.return_value.write.assert_not_called()
            manager.commit_checkpoint.assert_not_called()
    return result, manager


def empty_frame():
    frame = Mock()
    frame.persist.return_value = frame
    frame.count.return_value = 0
    return frame


@pytest.mark.parametrize("reader,options", [
    (TokenReader(), TOKEN), (VersionReader(), VERSION), (TokenReader(Mock()), VERSION),
    (VersionReader(Mock(), Mock()), TOKEN), (TokenReader(Mock()), TOKEN | {"page_size": 0}),
])
def test_unbound_or_invalid_feeds_fail_preflight(reader, options):
    result, manager = run_feed(reader, options)
    assert result.error.stage == "VALIDATE_CAPABILITIES"
    manager.mark_bronze_run_running.assert_not_called()


def test_token_only_advances_on_complete_batch():
    initial = CursorPosition(schema_ref="cursor.token@1", payload={"source": "orders", "token_ref": "previous"})
    first, last = empty_frame(), empty_frame()
    first.unionByName.return_value = empty_frame()
    fetch = Mock(side_effect=[(first, "temporary", None), (last, None, "new-reference")])
    result, manager = run_feed(TokenReader(fetch), TOKEN, initial)
    assert result.status == "SUCCEEDED"
    assert fetch.call_args_list == [call("orders", "previous", None, 50), call("orders", "previous", "temporary", 50)]
    first.unionByName.assert_called_once_with(last)
    assert manager.record_captured_batch.call_args.kwargs["next_position"].payload["token_ref"] == "new-reference"
    manager.commit_checkpoint.assert_called_once()


@pytest.mark.parametrize("failure", ["TOKEN_INCOMPLETE_BATCH", "TOKEN_MISSING_SYNC_REFERENCE", "TOKEN_EXPIRED"])
def test_token_incomplete_or_expired(failure):
    fetch = Mock(return_value=(empty_frame(), "more" if failure == "TOKEN_INCOMPLETE_BATCH" else None, None))
    if failure == "TOKEN_EXPIRED":
        fetch.side_effect = SourceReaderError(failure)
    result, manager = run_feed(TokenReader(fetch), TOKEN)
    assert result.error.code == failure
    assert fetch.call_count <= 2
    manager.record_captured_batch.assert_not_called()


@pytest.mark.parametrize("previous,first", [(None, 0), (3, 4), (7, 8)])
def test_version_inclusive_range_and_empty_batch(previous, first):
    read = Mock(return_value=empty_frame())
    position = None if previous is None else CursorPosition(
        schema_ref="cursor.version@1", payload={"source": "orders", "version": previous},
    )
    result, manager = run_feed(VersionReader(lambda _: (0, 7), read), VERSION, position)
    assert result.status == "SUCCEEDED"
    read.assert_called_once_with("orders", first, 7)
    assert manager.record_captured_batch.call_args.kwargs["next_position"].payload["version"] == 7


@pytest.mark.parametrize("bounds,code", [((5, 9), "VERSION_RETENTION_GAP"), ((0, 1), "VERSION_OUT_OF_RANGE")])
def test_version_gap_or_regression(bounds, code):
    read = Mock()
    position = CursorPosition(schema_ref="cursor.version@1", payload={"source": "orders", "version": 3})
    result, manager = run_feed(VersionReader(lambda _: bounds, read), VERSION, position)
    assert result.error.code == code
    read.assert_not_called()
    manager.pin_read_plan.assert_not_called()
