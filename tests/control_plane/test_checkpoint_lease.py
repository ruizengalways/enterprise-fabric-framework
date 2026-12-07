import json
from unittest.mock import Mock, patch

import pytest

from enterprise_fabric_framework.control_plane import (
    BronzeRunAlreadyClaimedError,
    LeaseConflictError,
    LocalDevSqlBronzeControlPlaneManager,
    build_source_to_bronze_control_manager,
)
from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.sql_statements import (
    COMMON_SQL_STATEMENTS_DIRECTORY,
)
from enterprise_fabric_framework.producer.contracts import (
    BronzeManifestResult,
    BronzeRunError,
    ExecutionGroupResult,
    PreparedBronzeExecution,
    ProducerRunResult,
    SourceBoundary,
    SourceCursor,
)
from enterprise_fabric_framework.reconciliation import ReconciliationResult


def test_bronze_manager_requires_an_explicit_complete_sql_statements_directory(tmp_path):
    with pytest.raises(TypeError, match="sql_statements_directory"):
        LocalDevSqlBronzeControlPlaneManager("Server=localhost")
    with pytest.raises(TypeError, match="sql_statements_directory"):
        build_source_to_bronze_control_manager("DEV_LOCAL_SQL", "Server=localhost")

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
def execution():
    return PreparedBronzeExecution(
        pipeline_run_id="pipeline-002",
        source_to_bronze_config_id="orders",
        execution_spec={
            "source_reader": "local_postgres_jdbc",
            "bronze_writer": "delta_event_log@1",
            "source_ref": "public.orders",
            "bronze_target": "bronze.orders",
            "read_mode": "WATERMARK",
            "watermark_column": "updated_at",
            "watermark_initial_value": "2026-01-01T00:00:00Z",
            "schema_policy": {
                "schema_ref": "orders@1",
                "mode": "STRICT",
                "columns": [{"name": "updated_at", "data_type": "timestamp", "nullable": False}],
            },
        },
    )


@pytest.fixture
def sql_manager():
    cursor = Mock(spec=["description", "execute", "fetchall", "close", "rowcount"])
    cursor.rowcount = 1
    connection = Mock()
    connection.cursor.return_value = cursor
    with patch.object(
        LocalDevSqlBronzeControlPlaneManager, "_connection_factory", return_value=lambda: connection,
    ):
        manager = build_source_to_bronze_control_manager(
            "DEV_LOCAL_SQL",
            "Server=localhost",
            sql_statements_directory=COMMON_SQL_STATEMENTS_DIRECTORY,
        )
    return manager, connection, cursor


@pytest.mark.parametrize("row_version", [0, 17])
def test_claim_returns_checkpoint_and_records_claim_time(sql_manager, execution, row_version):
    manager, connection, cursor = sql_manager
    progress = {"watermark": "2026-01-02T09:00:00+00:00"} if row_version else {}
    schema_ref = "cursor.source_version@1" if row_version else None
    cursor.description = (
        ("claim_status",), ("lease_owner_pipeline_run_id",), ("cursor_schema_ref",),
        ("cursor_payload_json",), ("row_version",),
    )
    cursor.fetchall.return_value = [
        (
            "CLAIMED", execution.pipeline_run_id, schema_ref,
            json.dumps(progress) if row_version else None, row_version,
        ),
    ]

    claimed = manager.claim_bronze_run(execution)

    assert claimed == SourceCursor(
        cursor_schema_ref=schema_ref, cursor_payload=progress, row_version=row_version,
    )
    statement, (payload,) = cursor.execute.call_args.args
    assert "metadata.source_to_bronze_checkpoint WITH (UPDLOCK, HOLDLOCK)" in statement
    assert "IF @status <> N'PREPARED'" in statement
    assert "claimed_at = SYSUTCDATETIME()" in statement
    assert "source_to_bronze_run_attempt" not in statement
    assert json.loads(payload) == {
        "pipeline_run_id": execution.pipeline_run_id,
        "source_to_bronze_config_id": "orders",
    }
    connection.commit.assert_called_once()


@pytest.mark.parametrize(("status", "error", "commits"), [
    ("CONFLICT", LeaseConflictError, True),
    ("ALREADY_CLAIMED", BronzeRunAlreadyClaimedError, False),
])
def test_claim_conflict_and_repeat_have_distinct_transaction_outcomes(
    sql_manager, execution, status, error, commits,
):
    manager, connection, cursor = sql_manager
    cursor.description = (("claim_status",),)
    cursor.fetchall.return_value = [(status,)]

    with pytest.raises(error):
        manager.claim_bronze_run(execution)

    assert connection.commit.call_count == int(commits)
    assert connection.rollback.call_count == int(not commits)


def test_full_claim_returns_empty_cursor(sql_manager, execution):
    manager, connection, cursor = sql_manager
    full_spec = execution.execution_spec.model_dump(
        exclude={"watermark_column", "watermark_initial_value"},
    ) | {"read_mode": "FULL"}
    full_execution = PreparedBronzeExecution(
        pipeline_run_id=execution.pipeline_run_id,
        source_to_bronze_config_id="full-orders",
        execution_spec=full_spec,
    )
    cursor.description = (
        ("claim_status",), ("lease_owner_pipeline_run_id",), ("cursor_schema_ref",),
        ("cursor_payload_json",), ("row_version",),
    )
    cursor.fetchall.return_value = [("CLAIMED", None, None, None, 0)]

    assert manager.claim_bronze_run(full_execution) == SourceCursor()
    connection.commit.assert_called_once()


def test_terminal_results_use_run_rows(sql_manager, execution):
    manager, connection, cursor = sql_manager
    cursor.description = None
    result = ProducerRunResult(
        pipeline_run_id=execution.pipeline_run_id,
        source_to_bronze_config_id=execution.source_to_bronze_config_id,
        status="FAILED",
        error=BronzeRunError(code="EXAMPLE_FAILURE", stage="READ_SOURCE"),
    )
    group = ExecutionGroupResult(
        pipeline_run_id=execution.pipeline_run_id, status="PARTIAL_FAILURE", run_results=(result,),
    )
    manager.record_bronze_run_result(result)
    manager.record_execution_group_result(group)

    table_write, group_write = [call.args for call in cursor.execute.call_args_list]
    for (statement, (payload,)), row_name, expected in (
        (table_write, "source_to_bronze_run", result),
        (group_write, "pipeline_run", group),
    ):
        assert f"FROM control.{row_name} WITH (UPDLOCK, HOLDLOCK)" in statement
        assert f"UPDATE control.{row_name}" in statement
        assert "_run_attempt" not in statement
        assert "worker_id" not in statement
        assert "worker_id" not in payload
        assert expected.to_json() == payload
    assert "BRONZE_RUN_TERMINAL" in table_write[0]
    assert connection.commit.call_count == 2


def test_renew_rejects_stale_owner_and_cleanup_is_owner_scoped(sql_manager, execution):
    manager, connection, cursor = sql_manager
    cursor.description = (("source_to_bronze_config_id",),)
    cursor.fetchall.return_value = []

    with pytest.raises(LeaseConflictError):
        manager.renew_checkpoint_lease(execution)
    manager.release_checkpoint_lease(execution)

    renewal, release = [call.args for call in cursor.execute.call_args_list]
    assert "AND @expires_at > @now" in renewal[0]
    for statement, (payload,) in (renewal, release):
        assert "AND lease_owner_pipeline_run_id = @pipeline_run_id" in statement
        assert json.loads(payload) == {
            "pipeline_run_id": execution.pipeline_run_id,
            "source_to_bronze_config_id": "orders",
        }
    connection.rollback.assert_called_once()
    connection.commit.assert_called_once()


@pytest.fixture
def publication(execution):
    boundary = SourceBoundary(
        source_boundary_ref="orders-window",
        lower_bound="2026-01-02T09:00:00+00:00",
        upper_bound="2026-01-02T10:00:00+00:00",
    )
    manifest = BronzeManifestResult(
        pipeline_run_id=execution.pipeline_run_id,
        source_to_bronze_config_id="orders",
        bronze_target="bronze.orders",
        completion_state="COMPLETE",
        source_boundary_ref=boundary.source_boundary_ref,
    )
    reconciliation = ReconciliationResult(
        pipeline_run_id=execution.pipeline_run_id, source_to_bronze_config_id="orders",
        passed=True, status="PASSED", rule_results=(),
    )
    return boundary, manifest, reconciliation


def test_advance_uses_claimed_version_and_releases_in_the_progress_update(
    sql_manager, execution, publication,
):
    manager, connection, sql_cursor = sql_manager
    cursor = SourceCursor(
        cursor_schema_ref="cursor.source_version@1",
        cursor_payload={"watermark": "2026-01-02T09:00:00+00:00"},
        row_version=17,
    )
    boundary, manifest, reconciliation = publication

    manager.advance_source_cursor(execution, cursor, boundary, manifest, reconciliation)

    evidence, advance = [call.args for call in sql_cursor.execute.call_args_list]
    assert "INSERT [control].source_to_bronze_reconciliation_result" in evidence[0]
    statement, (payload,) = advance
    assert "lease_owner_pipeline_run_id = NULL" in statement
    assert "AND lease_owner_pipeline_run_id = @pipeline_run_id" in statement
    assert "AND @expires_at > @now" in statement
    assert "AND row_version = @expected" in statement
    assert "row_version = row_version + 1" in statement
    values = json.loads(payload)
    assert values["expected_row_version"] == 17
    assert values["cursor_payload"]["watermark"] == boundary.upper_bound
    assert values["pipeline_run_id"] == execution.pipeline_run_id
    assert connection.commit.call_count == 2
