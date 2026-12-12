import json
from unittest.mock import Mock, patch

import pytest

from enterprise_fabric_framework.control_plane import (
    BronzeRunAlreadyClaimedError,
    CheckpointVersionConflictError,
    LocalDevSqlBronzeControlPlaneManager,
    build_source_to_bronze_control_manager,
)
from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.sql_statements import (
    COMMON_SQL_STATEMENTS_DIRECTORY,
)
from enterprise_fabric_framework.producer.contracts import Checkpoint, CursorPosition, ReadPlan


def test_bronze_manager_requires_an_explicit_complete_sql_statements_directory(tmp_path):
    with pytest.raises(TypeError, match="sql_statements_directory"):
        LocalDevSqlBronzeControlPlaneManager("Server=localhost")
    with pytest.raises(ValueError, match="directory does not exist"):
        build_source_to_bronze_control_manager(
            "DEV_LOCAL_SQL", "Server=localhost", sql_statements_directory=tmp_path / "missing",
        )
    (tmp_path / "allocate_execution_group.sql").write_text("SELECT 1", encoding="utf-8")
    with pytest.raises(ValueError, match="missing operations"):
        build_source_to_bronze_control_manager(
            "DEV_LOCAL_SQL", "Server=localhost", sql_statements_directory=tmp_path,
        )


@pytest.fixture
def sql_manager():
    cursor = Mock(spec=["description", "execute", "fetchall", "fetchone", "close", "rowcount"])
    cursor.rowcount = 1
    connection = Mock()
    connection.cursor.return_value = cursor
    with patch.object(
        LocalDevSqlBronzeControlPlaneManager, "_connection_factory", return_value=lambda: connection,
    ):
        manager = build_source_to_bronze_control_manager(
            "DEV_LOCAL_SQL", "Server=localhost", sql_statements_directory=COMMON_SQL_STATEMENTS_DIRECTORY,
        )
    return manager, connection, cursor


@pytest.mark.parametrize("claim_status", ["CLAIMED", "ALREADY_CLAIMED"])
def test_mark_running_records_capabilities_and_rejects_duplicate(sql_manager, claim_status):
    manager, connection, cursor = sql_manager
    cursor.description = (("claim_status",),)
    cursor.fetchall.return_value = [(claim_status,)]
    identity = {"pipeline_run_id": "run-1", "source_to_bronze_config_id": "orders"}

    if claim_status == "ALREADY_CLAIMED":
        with pytest.raises(BronzeRunAlreadyClaimedError):
            manager.mark_bronze_run_running(**identity, requires_checkpoint=True)
        connection.commit.assert_not_called()
        connection.rollback.assert_called_once()
    else:
        manager.mark_bronze_run_running(**identity, requires_checkpoint=True)
        connection.commit.assert_called_once()

    statement, parameters = cursor.execute.call_args.args
    assert parameters == ("run-1", "orders", 1)
    assert "requires_checkpoint = @requires_checkpoint" in statement


@pytest.mark.parametrize("exists", [False, True])
def test_fetch_checkpoint_is_read_only(sql_manager, exists):
    manager, connection, cursor = sql_manager
    position = CursorPosition(schema_ref="cursor.keyset@1", payload={"key": {"id": 8, "time": "now"}})
    cursor.description = (("cursor_schema_ref",), ("cursor_payload_json",), ("row_version",))
    cursor.fetchone.side_effect = (
        [(position.schema_ref, json.dumps(position.payload), 17), None] if exists else [None]
    )

    checkpoint = manager.fetch_source_checkpoint(source_to_bronze_config_id="orders")
    assert checkpoint == (Checkpoint(position=position, row_version=17) if exists else None)
    statement, parameters = cursor.execute.call_args.args
    assert parameters == ("orders",)
    assert "FROM control.source_to_bronze_checkpoint" in statement
    assert "INSERT" not in statement
    connection.commit.assert_not_called()


@pytest.mark.parametrize("status", ["COMMITTED", "VERSION_CONFLICT"])
def test_commit_uses_batch_identity_only(sql_manager, status):
    manager, connection, cursor = sql_manager
    cursor.description = (("commit_status",),)
    cursor.fetchall.return_value = [(status,)]
    identity = {"pipeline_run_id": "run-1", "source_to_bronze_config_id": "orders"}
    plan = ReadPlan(payload={"upper": {"time": "10:00", "id": 5}})
    batch_ref = manager.pin_read_plan(**identity, plan=plan, expected_row_version=0).batch_ref
    connection.reset_mock()

    if status == "VERSION_CONFLICT":
        with pytest.raises(CheckpointVersionConflictError):
            manager.commit_checkpoint(**identity, batch_ref=batch_ref)
        connection.rollback.assert_called_once()
        connection.commit.assert_not_called()
    else:
        manager.commit_checkpoint(**identity, batch_ref=batch_ref)
        connection.commit.assert_called_once()

    statement, parameters = cursor.execute.call_args.args
    assert parameters == ("run-1", "orders", batch_ref)
    assert "next_cursor_payload" in statement
    assert "cursor_payload.watermark" not in statement
    assert "cursor_payload.lsn" not in statement
