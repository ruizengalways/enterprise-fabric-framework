"""Exercise SQL projections and transactional customization through the public manager."""

import json
import shutil
from unittest.mock import Mock, patch

import pytest

from enterprise_fabric_framework.control_plane import LocalDevSqlBronzeControlPlaneManager, SqlCommand
from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.sql_statements import (
    COMMON_SQL_STATEMENTS_DIRECTORY,
)
from enterprise_fabric_framework.orchestration.bronze import finalize_bronze_group, run_bronze_group
from enterprise_fabric_framework.producer.contracts import (
    BronzeManifestResult, CursorPosition, ProducerRunResult, ReadPlan,
)
from enterprise_fabric_framework.producer.readers import JdbcReader
from enterprise_fabric_framework.producer.writers import DefaultBronzeWriterResolver
from tests.helpers import execution, group, spark_frame, sql_manager


@pytest.fixture
def db():
    cursor = Mock(spec=["execute", "fetchone", "fetchall", "description", "rowcount", "close"])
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
        assert "schema_version" not in document
        for row, item in zip(document["executions"], run.executions, strict=True):
            assert "schema_version" not in row
            assert row["execution_spec"]["schema_version"] == 1
            assert row["execution_spec"] == json.loads(item.execution_spec.to_json())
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
    assert first == second == dict(batch_ref=ref, pipeline_run_id=table.pipeline_run_id,
                                  source_to_bronze_config_id="orders")


def test_plan_and_capture_preserve_v1_replay_payloads(db):
    _, cursor = db
    manager = sql_manager()
    key = dict(pipeline_run_id="pipeline-42", source_to_bronze_config_id="orders")
    pinned = manager.pin_read_plan(**key, plan=ReadPlan(payload={"after": 7}), expected_row_version=3)
    assert "schema_version" not in pinned.model_dump()
    assert pinned.batch_ref == "batch://a410739125074f051dba0b45bd533c9763ea5a57785f6d694de8905ce63746f4"
    plan = json.loads(cursor.execute.call_args.args[1][0])
    assert plan["plan"] == {"schema_version": 1, "payload": {"after": 7}}
    manager.record_captured_batch(
        **key, batch_ref=pinned.batch_ref,
        next_position=CursorPosition(schema_ref="orders@1", payload={"id": 8}),
    )
    capture = json.loads(cursor.execute.call_args.args[1][0])
    assert capture["next_position"] == {
        "schema_version": 1, "schema_ref": "orders@1", "payload": {"id": 8},
    }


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


@pytest.mark.parametrize("response", [[], [("UNKNOWN",)], [("STARTED",), ("STARTED",)]])
def test_invalid_start_response_rolls_back_before_read(db, response):
    connection, cursor = db
    cursor.description = (("start_status",),)
    cursor.fetchall.return_value = response
    reader = JdbcReader(Mock(), url="jdbc:test", username="user", password="fixture")
    with patch.object(reader, "read_batch") as read:
        result, = run_bronze_group(sql_manager(), group(execution()), resolve_reader=lambda _: reader).run_results
    assert result.error.stage == "START_TABLE"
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
    cursor.description = (("start_status",),)
    cursor.fetchall.return_value = [("STARTED",)]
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


def test_load_prepared_execution_uses_company_profile_once(db, tmp_path):
    connection, cursor = db
    profile = tmp_path / "company"
    shutil.copytree(COMMON_SQL_STATEMENTS_DIRECTORY, profile)
    (profile / "load_prepared_execution.sql").write_text(
        "EXEC company.load_table :source_to_bronze_config_id, :pipeline_run_id"
    )
    manager = LocalDevSqlBronzeControlPlaneManager("Server=fixture", sql_statements_directory=profile)
    table = execution(
        features={"staging_root": "Files/batches"},
        schema_policy=dict(schema_ref="orders", mode="STRICT", columns=[
            dict(name="id", data_type="long", nullable=False),
        ]),
        quality_rules=[dict(rule_id="key", capability_ref="not_null@1", rule_order=0, column_names=["id"])],
        reconciliation_rules=[dict(rule_id="count", capability_ref="row_count_balance@1", rule_order=0)],
    )
    cursor.description = (("pipeline_run_id",), ("source_to_bronze_config_id",),
                          ("execution_spec_json",), ("company_column",))
    cursor.fetchone.side_effect = [("pipeline-42", "orders", table.execution_spec.to_json(), "ignored"), None]
    assert manager.load_prepared_execution("pipeline-42", "orders") == table
    cursor.execute.assert_called_once_with("EXEC company.load_table ?, ?", ("orders", "pipeline-42"))
    connection.commit.assert_not_called()


@pytest.mark.parametrize("run,config", [(" ", "orders"), ("pipeline-42", "a" * 129)])
def test_load_prepared_execution_rejects_invalid_key_before_sql(db, run, config):
    _, cursor = db
    with pytest.raises(ValueError):
        sql_manager().load_prepared_execution(run, config)
    cursor.execute.assert_not_called()


@pytest.mark.parametrize("run,config", [("other", "orders"), ("pipeline-42", "other")])
def test_load_prepared_execution_rejects_wrong_projection(db, run, config):
    _, cursor = db
    cursor.description = (("pipeline_run_id",), ("source_to_bronze_config_id",), ("execution_spec_json",))
    cursor.fetchone.side_effect = [(run, config, execution().execution_spec.to_json()), None]
    with pytest.raises(RuntimeError, match="identity mismatch"):
        sql_manager().load_prepared_execution("pipeline-42", "orders")


def test_restore_rejects_an_unsupported_nested_column_version(db):
    _, cursor = db
    spec = execution(
        schema_policy=dict(schema_ref="orders", mode="STRICT", columns=[
            dict(name="id", data_type="long", nullable=False),
        ]),
    ).execution_spec.model_dump(mode="json")
    spec["schema_policy"]["columns"][0]["schema_version"] = 2
    cursor.description = (("pipeline_run_id",), ("source_to_bronze_config_id",), ("execution_spec_json",))
    cursor.fetchone.side_effect = [("pipeline-42", "orders", json.dumps(spec)), None]
    with pytest.raises(ValueError, match="execution_spec_json for pipeline-42/orders"):
        sql_manager().load_prepared_execution("pipeline-42", "orders")


@pytest.mark.parametrize("payload", [None, "{", '{"source_ref":"private_source"}'])
def test_load_prepared_execution_rejects_invalid_spec_without_disclosing_it(db, payload):
    _, cursor = db
    cursor.description = (("pipeline_run_id",), ("source_to_bronze_config_id",), ("execution_spec_json",))
    cursor.fetchone.side_effect = [("pipeline-42", "orders", payload), None]
    with pytest.raises(ValueError, match="execution_spec_json for pipeline-42/orders") as error:
        sql_manager().load_prepared_execution("pipeline-42", "orders")
    assert "private_source" not in str(error.value)


@pytest.mark.parametrize("case", ["unknown", "duplicate", "wrong_run", "wrong_config", "wrong_status", "invalid_json"])
def test_finalize_rejects_incomplete_or_inconsistent_projection_before_writing(db, case):
    connection, cursor = db
    table = ProducerRunResult(pipeline_run_id="run", source_to_bronze_config_id="orders", status="SUCCEEDED")
    cursor.description = (("pipeline_run_id",), ("source_to_bronze_config_id",), ("status",), ("result_json",))
    row = ("run", "orders", "SUCCEEDED", table.to_json())
    cursor.fetchall.return_value = {
        "unknown": [],
        "duplicate": [row, row],
        "wrong_run": [("other", *row[1:])],
        "wrong_config": [("run", "customers", *row[2:])],
        "wrong_status": [("run", "orders", "RUNNING", table.to_json())],
        "invalid_json": [("run", "orders", "SUCCEEDED", "{")],
    }[case]
    error = {"unknown": LookupError, "invalid_json": ValueError}.get(case, RuntimeError)
    with pytest.raises(error, match="run"):
        finalize_bronze_group(sql_manager(), "run")
    cursor.execute.assert_called_once()
    assert cursor.execute.call_args.args[1] == ("run",)
    connection.commit.assert_not_called()


@pytest.mark.parametrize("operation", [
    "start_table", "load_prepared_execution", "load_table_results", "record_execution_group_result",
    "record_captured_batch", "load_staging_evidence", "load_checkpoint_commit",
    "load_schema_result", "load_quality_result", "load_bronze_manifest", "load_reconciliation_result",
])
def test_company_profile_requires_all_handoff_operations(tmp_path, operation):
    profile = tmp_path / "company"
    shutil.copytree(COMMON_SQL_STATEMENTS_DIRECTORY, profile)
    (profile / f"{operation}.sql").unlink()
    with pytest.raises(ValueError, match=operation):
        LocalDevSqlBronzeControlPlaneManager("Server=fixture", sql_statements_directory=profile)


def test_company_finalizer_loads_all_tables_and_writes_one_ordered_group(db, tmp_path):
    connection, cursor = db
    profile = tmp_path / "company"
    shutil.copytree(COMMON_SQL_STATEMENTS_DIRECTORY, profile)
    (profile / "load_table_results.sql").write_text("EXEC company.list_tables :pipeline_run_id")
    (profile / "record_execution_group_result.sql").write_text("EXEC company.finish :payload_json")
    manager = LocalDevSqlBronzeControlPlaneManager("Server=fixture", sql_statements_directory=profile)
    cursor.description = (("company_time",), ("status",), ("result_json",),
                          ("source_to_bronze_config_id",), ("pipeline_run_id",))
    orders = ProducerRunResult(pipeline_run_id="run", source_to_bronze_config_id="orders", status="SUCCEEDED")
    customers = ProducerRunResult(
        pipeline_run_id="run", source_to_bronze_config_id="customers", status="SUCCEEDED_WITH_WARNINGS",
    )
    cursor.fetchall.return_value = [
        (None, item.status.value, item.to_json(), item.source_to_bronze_config_id, item.pipeline_run_id)
        for item in (orders, customers)
    ]

    outcome = finalize_bronze_group(manager, "run")
    assert outcome.run_results == (customers, orders)
    assert outcome.status == "SUCCEEDED_WITH_WARNINGS"
    assert [call.args for call in cursor.execute.call_args_list] == [
        ("EXEC company.list_tables ?", ("run",)),
        ("EXEC company.finish ?", (outcome.to_json(),)),
    ]
    connection.commit.assert_called_once()


@pytest.mark.parametrize("field", [
    "pipeline_run_id", "source_to_bronze_config_id", "batch_ref", "staging_root",
])
def test_staging_read_rejects_wrong_projection(db, field):
    _, cursor = db
    table = execution(features={"staging_root": "Files/stage"})
    ref = "batch://" + "a" * 64
    row = dict(
        pipeline_run_id=table.pipeline_run_id, source_to_bronze_config_id="orders", batch_ref=ref,
        staging_root="Files/stage", staging_path="Files/stage/orders/pipeline-42/", staging_delta_version=0,
    )
    row[field] = "other"
    cursor.description = tuple((key,) for key in row)
    cursor.fetchone.side_effect = [tuple(row.values()), None]
    with pytest.raises(RuntimeError, match="Staging"):
        sql_manager().load_staging_evidence(table, batch_ref=ref)


@pytest.mark.parametrize("field", ["pipeline_run_id", "source_to_bronze_config_id", "batch_ref"])
def test_reconciliation_read_checks_embedded_identity(db, field):
    _, cursor = db
    table = execution()
    key = dict(pipeline_run_id=table.pipeline_run_id, source_to_bronze_config_id="orders",
               batch_ref="batch://" + "a" * 64)
    payload = dict(**key, status="PASSED", passed=True, rule_results=[])
    payload[field] = payload[field].upper()
    row = dict(**key, status="RUNNING", result_json=json.dumps(payload))
    cursor.description = tuple((name,) for name in row)
    cursor.fetchone.side_effect = [tuple(row.values()), None]
    with pytest.raises(ValueError, match="another"):
        sql_manager().load_reconciliation_result(table, batch_ref=key["batch_ref"])


@pytest.mark.parametrize("detail", ["missing", "wrong_severity", "failed_required", "wrong_count", "report"])
def test_restored_quality_must_match_frozen_rules(db, detail):
    _, cursor = db
    report = detail == "report"
    rule = dict(rule_id="key", capability_ref="not_null@1", rule_order=0, column_names=["id"],
                severity="WARNING" if report else "CRITICAL", failure_action="REPORT" if report else "FAIL")
    table = execution(features={"data_quality": True}, quality_rules=[rule])
    key = dict(pipeline_run_id=table.pipeline_run_id, source_to_bronze_config_id="orders")
    failed = report or detail == "failed_required"
    item = dict(rule_id="key", status="FAILED" if failed else "PASSED",
                severity="WARNING" if detail == "wrong_severity" else rule["severity"],
                passed_rows=0 if failed else 1, failed_rows=int(failed))
    payload = dict(**key, overall_status="WARNING" if report else "PASSED",
                   evaluated_rows=2 if detail == "wrong_count" else 1,
                   rule_results=[] if detail == "missing" else [item])
    ref = "batch://" + "a" * 64
    row = dict(**key, batch_ref=ref, status="RUNNING", result_json=json.dumps(payload))
    cursor.description = tuple((name,) for name in row)
    cursor.fetchone.side_effect = [tuple(row.values()), None]
    if report:
        assert sql_manager().load_quality_result(table, batch_ref=ref, running=True).has_warnings
    else:
        with pytest.raises(ValueError, match="rule"):
            sql_manager().load_quality_result(table, batch_ref=ref, running=True)
