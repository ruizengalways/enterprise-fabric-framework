"""Exercise SQL projections and transactional customization through the public manager."""

import json
import shutil
from unittest.mock import Mock, patch

import pytest

from enterprise_fabric_framework.control_plane import LocalDevSqlBronzeControlPlaneManager, SqlCommand
from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.sql_statements import (
    COMMON_SQL_STATEMENTS_DIRECTORY,
)
from enterprise_fabric_framework.orchestration.bronze import run_bronze_group
from enterprise_fabric_framework.producer.contracts import BronzeManifestResult
from enterprise_fabric_framework.producer.readers import JdbcReader
from enterprise_fabric_framework.producer.writers import DefaultBronzeWriterResolver
from tests.helpers import execution, group, spark_frame, sql_manager


@pytest.fixture
def db():
    cursor = Mock(spec=["execute", "fetchall", "description", "rowcount", "close"])
    cursor.rowcount = 1
    connection = Mock()
    connection.cursor.return_value = cursor
    with patch.object(LocalDevSqlBronzeControlPlaneManager, "_connection_factory", return_value=lambda: connection):
        yield connection, cursor


@pytest.mark.parametrize("projection", [[], [("other",)], [("orders",), ("orders",)]])
def test_wrong_allocation_projection_rolls_back(db, projection):
    connection, cursor = db
    cursor.description = (("source_to_bronze_config_id",),)
    cursor.fetchall.return_value = projection
    with pytest.raises(RuntimeError, match="did not allocate"):
        sql_manager().prepare_execution({"orders": execution().execution_spec})
    connection.rollback.assert_called_once()
    connection.commit.assert_not_called()
    cursor.close.assert_called_once()


def test_preparation_allocates_one_fresh_run_per_call_and_logs_only_summary(db, caplog):
    connection, cursor = db
    cursor.description = (("source_to_bronze_config_id",),)
    cursor.fetchall.return_value = [("customers",), ("orders",)]
    manager = sql_manager()
    configs = {name: execution(name, source_ref="internal.private_source").execution_spec
               for name in ("orders", "customers")}
    caplog.set_level("INFO")
    runs = [manager.prepare_execution(configs, execution_group_id="daily") for _ in range(2)]
    assert runs[0].pipeline_run_id != runs[1].pipeline_run_id
    assert cursor.execute.call_count == connection.commit.call_count == 2
    for run, call in zip(runs, cursor.execute.call_args_list, strict=True):
        sql, (payload,) = call.args
        assert "INSERT control.pipeline_run" in sql and "NEXT VALUE" not in sql
        document = json.loads(payload)
        assert document["pipeline_run_id"] == run.pipeline_run_id
        assert document["executions"] == [item.model_dump(mode="json") for item in run.executions]
        assert run.pipeline_run_id in caplog.text
    assert "private_source" not in caplog.text


@pytest.mark.parametrize("change", [
    {"source_ref": "  "}, {"source_ref": None}, {"bronze_target": ""}, {"source_reader": "invalid name"},
    {"reader_options_json": "[]"}, {"reader_options_json": "{"}, {"quality_rules_json": "{}"},
    {"schema_ref": "orders", "schema_mode": "STRICT"}, {"read_mode": "CDC"},
])
def test_invalid_control_projection_names_the_bad_configuration(change):
    manager = sql_manager()
    row = dict(source_to_bronze_config_id="orders", source_reader="crm_jdbc", source_ref="dbo.orders",
               read_mode="FULL", bronze_target="bronze.orders", bronze_writer="delta_event_log@1",
               reader_options_json="{}")
    fetch = Mock(side_effect=[[row | change], [], [], []])
    with patch.object(manager._sql, "read_consistently", side_effect=lambda load: load(fetch)):
        with pytest.raises(ValueError, match="orders"):
            manager.load_configurations("daily")


def test_physical_append_metadata_is_unique_for_same_batch():
    manager = sql_manager()
    table = execution()
    ref = "batch://" + "a"*64
    first, second = [json.loads(manager.build_commit_metadata(table, batch_ref=ref)) for _ in range(2)]
    assert first.pop("operation_marker") != second.pop("operation_marker")
    assert first == second == dict(schema_version=1, batch_ref=ref, pipeline_run_id=table.pipeline_run_id,
                                   source_to_bronze_config_id="orders")


@pytest.mark.parametrize("field", ["pipeline_run_id", "source_to_bronze_config_id", "bronze_target"])
def test_manifest_must_match_execution_before_write(db, field):
    _, cursor = db
    manifest = BronzeManifestResult(
        pipeline_run_id="pipeline-42", source_to_bronze_config_id="orders", bronze_target="bronze.orders",
        batch_ref="batch://" + "a"*64, completion_state="COMPLETE",
    )
    with pytest.raises(ValueError, match="manifest identity"):
        sql_manager().record_bronze_manifest_result(execution(), manifest.model_copy(update={field: "other"}))
    cursor.execute.assert_not_called()


@pytest.mark.parametrize("claim", [[], [("UNKNOWN",)], [("CLAIMED",), ("CLAIMED",)]])
def test_invalid_claim_response_rolls_back_before_read(db, claim):
    connection, cursor = db
    cursor.description = (("claim_status",),)
    cursor.fetchall.return_value = claim
    reader = JdbcReader(Mock(), url="jdbc:test", username="user", password="fixture")
    with patch.object(reader, "read_batch") as read:
        result, = run_bronze_group(sql_manager(), group(execution()), resolve_reader=lambda _: reader).run_results
    assert result.error.stage == "CLAIM"
    connection.rollback.assert_called_once()
    read.assert_not_called()


@pytest.mark.parametrize("fail_audit", [False, True])
def test_custom_profile_and_atomic_audit_through_public_runner(db, tmp_path, fail_audit):
    connection, cursor = db
    profile = tmp_path / "company"
    shutil.copytree(COMMON_SQL_STATEMENTS_DIRECTORY, profile)
    (profile / "record_bronze_run_result.sql").write_text("EXEC company.save_table :payload_json")

    class CompanyManager(LocalDevSqlBronzeControlPlaneManager):
        def write_list(self, statement, data):
            commands = super().write_list(statement, data)
            if statement.startswith("EXEC company.save_table"):
                return (*commands, SqlCommand("EXEC company.audit :payload_json", data))
            return commands

    manager = CompanyManager("Server=fixture", sql_statements_directory=profile)
    cursor.description = (("claim_status",),)
    cursor.fetchall.return_value = [("CLAIMED",)]
    reader = JdbcReader(Mock(), url="jdbc:test", username="user", password="private")

    def execute(statement, params):
        if fail_audit and statement.startswith("EXEC company.audit"):
            raise RuntimeError("audit unavailable")

    cursor.execute.side_effect = execute
    with (
        patch.object(reader, "read_full", return_value=spark_frame()),
        patch.object(DefaultBronzeWriterResolver, "resolve") as writer,
    ):
        if fail_audit:
            with pytest.raises(RuntimeError, match="audit unavailable"):
                run_bronze_group(manager, group(execution()), resolve_reader=lambda _: reader)
            connection.rollback.assert_called_once()
        else:
            outcome = run_bronze_group(manager, group(execution()), resolve_reader=lambda _: reader)
            assert outcome.status == "SUCCEEDED", outcome.to_json()
            assert cursor.execute.call_args.args[1] == (outcome.to_json(),)
            connection.rollback.assert_not_called()
    writer.return_value.write.assert_called_once()
    table, audit = [call.args for call in cursor.execute.call_args_list if call.args[0].startswith("EXEC company.")]
    assert table[0] == "EXEC company.save_table ?" and audit[0] == "EXEC company.audit ?"
    assert table[1] == audit[1]
    payload, = table[1]
    saved = json.loads(payload)
    assert saved["schema_version"] == 1 and saved["status"] == "SUCCEEDED"
    assert saved["manifest"]["published_rows"] == 3 and saved["reconciliation"]["status"] == "SKIPPED"
    assert "private" not in payload
    assert connection.commit.call_count == cursor.execute.call_count - (2 if fail_audit else 1)


@pytest.mark.parametrize("name,content", [("bad-name.sql", "SELECT 1"), ("empty.sql", "  ")])
def test_profile_rejects_invalid_operations(tmp_path, name, content):
    (tmp_path / name).write_text(content)
    with pytest.raises(ValueError, match="invalid|blank"):
        LocalDevSqlBronzeControlPlaneManager("Server=fixture", sql_statements_directory=tmp_path)


@pytest.mark.parametrize("current,retired", [
    ("source_reader", "source_reader_name"), ("source_ref", "source_object_ref"),
])
def test_company_sql_must_project_current_column_names(current, retired):
    row = dict(source_to_bronze_config_id="orders", source_reader="crm_jdbc", source_ref="dbo.orders",
               read_mode="FULL", bronze_target="bronze.orders", bronze_writer="delta_event_log@1",
               reader_options_json="{}")
    row[retired] = row.pop(current)
    manager = sql_manager()
    fetch = Mock(side_effect=[[row], [], [], []])
    with patch.object(manager._sql, "read_consistently", side_effect=lambda load: load(fetch)):
        with pytest.raises(ValueError, match=current):
            manager.load_configurations("daily")
