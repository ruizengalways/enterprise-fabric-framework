from __future__ import annotations

from dataclasses import fields, replace
import json
import logging
import re
from pathlib import Path

import pytest
from pydantic import ValidationError

from enterprise_fabric_framework.control_plane import (
    BronzeControlPlaneManager,
    BronzePersistencePolicy,
    ControlPlaneManager,
    SqlCommand,
    SqlBronzeControlPlaneManager,
    SqlExecutor,
    default_bronze_sql,
)
from enterprise_fabric_framework.producer.capture import CaptureMethod, WatermarkCapture
from enterprise_fabric_framework.orchestration import ProducerExecutionGroupRunner
from enterprise_fabric_framework.producer_api import (
    BronzeRunError,
    BronzeRunStatus,
    ExecutionGroupStatus,
    ProducerRunResult,
    SourceBoundary,
    SourceBoundaryConflictError,
    SourceCaptureMode,
    SourceCursor,
)
from enterprise_fabric_framework.schema import SchemaValidationStatus
from tests.helpers import execution_template
from tests.helpers import prepared_execution
from tests.producer.test_runtime import _CaptureResolver, _DataFrame, _Resolvers, _runtime


class _Cursor:
    rowcount = 1

    def __init__(self, database: _Database) -> None:
        self.database = database
        self.rows: list[tuple[object, ...]] = []
        self.description: tuple[tuple[str], ...] = ()
        self.closed = False

    def execute(self, statement: str, values: tuple[object, ...]) -> None:
        self.database.calls.append((statement, values))
        configuration_queries = {
            re.sub(r":(?:execution_group_id|config_ids_json)\b", "?", query)
            for query in (
                self.database.statements.load_execution_group_configuration,
                self.database.statements.load_configuration_by_ids,
            )
        }
        if statement in configuration_queries:
            configurations = self.database.configuration_rows
            grouped = statement == re.sub(
                r":(?:execution_group_id|config_ids_json)\b", "?",
                self.database.statements.load_execution_group_configuration,
            )
            if grouped:
                configurations = [row for row in configurations
                    if row.get("execution_group_id", "crm_daily") == values[0]
                    and row.get("group_enabled", True)]
            configurations = [row for row in configurations if row.get("enabled", True)]
            ids_json = values[-1] if ":config_ids_json" in (
                self.database.statements.load_execution_group_configuration if grouped
                else self.database.statements.load_configuration_by_ids
            ) else None
            if ids_json is not None:
                selected = set(json.loads(ids_json))
                configurations = [row for row in configurations
                    if row["source_to_bronze_config_id"] in selected]
            self.description = tuple((name,) for name in configurations[0]) if configurations else ()
            self.rows = [tuple(fields.values()) for fields in configurations]
        elif statement == self.database.statements.allocate_execution_group.replace(
            ":payload_json", "?"
        ):
            payload = json.loads(values[0])
            allocated = []
            for item in payload["executions"]:
                config_id = item["source_to_bronze_config_id"]
                allocated.append((config_id,))
            snapshot = payload.get("configuration_snapshot")
            if snapshot is not None:
                self.database.saved_snapshots.append(snapshot)
            self.description = tuple((name,) for name in ("source_to_bronze_config_id",))
            self.rows = allocated
        elif statement == self.database.statements.save_configuration_snapshot.replace(
            ":payload_json", "?"
        ):
            self.database.saved_snapshots.append(json.loads(values[0]))
        elif statement == self.database.statements.load_source_cursor.replace(":payload_json", "?"):
            payload = json.loads(values[0])
            config_id = payload["source_to_bronze_config_id"]
            cursor = self.database.cursor_states.get(config_id, self.database.cursor_state)
            self.database.cursor_reads.append(
                (
                    payload["pipeline_run_id"],
                    payload["source_to_bronze_config_id"],
                    cursor["row_version"] if cursor else 0,
                )
            )
            if cursor is None:
                self.description = ()
                self.rows = []
            else:
                self.description = tuple((name,) for name in cursor)
                self.rows = [tuple(cursor.values())]
        elif statement == self.database.statements.record_source_boundary.replace(
            ":payload_json", "?"
        ):
            payload = json.loads(values[0])
            run_id = (payload["pipeline_run_id"], payload["source_to_bronze_config_id"])
            self.database.boundaries.setdefault(
                run_id,
                (payload["boundary"], payload["cursor_row_version"]),
            )
            boundary, cursor_version = self.database.boundaries[run_id]
            self.description = (
                ("source_boundary_json",),
                ("source_boundary_cursor_row_version",),
            )
            self.rows = [(json.dumps(boundary), cursor_version)]
        elif statement == self.database.statements.advance_source_cursor.replace(
            ":payload_json", "?"
        ):
            payload = json.loads(values[0])
            config_id = payload["source_to_bronze_config_id"]
            cursor = self.database.cursor_states.get(config_id, self.database.cursor_state)
            current_version = cursor["row_version"] if cursor else 0
            if payload["expected_row_version"] != current_version:
                raise RuntimeError("cursor compare-and-swap failed")
            self.database.cursor_states[config_id] = {
                "cursor_schema_ref": payload["cursor_schema_ref"],
                "cursor_payload_json": json.dumps(payload["cursor_payload"]),
                "row_version": current_version + 1,
            }
            self.database.cursor_advances.append(payload)
        elif statement == self.database.statements.claim_bronze_run.replace(":payload_json", "?"):
            payload = json.loads(values[0])
            if not payload["lease_resource_keys"]:
                self.description = ()
                self.rows = []
                return
            resource_key = payload["lease_resource_keys"][0]
            fields: dict[str, object] = {
                "claim_status": "CLAIMED",
                "resource_key": resource_key,
                "lease_id": "lease-42",
                "owner_run_id": payload["pipeline_run_id"],
                "owner_id": payload["worker_id"],
                "fencing_token": 4,
                "expires_at": "2026-09-29T01:00:00Z",
            }
            fields.update(self.database.claim_overrides)
            self.description = tuple((name,) for name in fields)
            self.rows = [tuple(fields.values())]

    def fetchone(self):
        return self.rows.pop(0) if self.rows else None

    def fetchall(self):
        rows, self.rows = self.rows, []
        return rows

    def close(self) -> None:
        self.closed = True


class _Connection:
    def __init__(self, database: _Database) -> None:
        self.database = database
        self.cursor_value = _Cursor(database)
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self) -> _Cursor:
        return self.cursor_value

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


class _Database:
    def __init__(self) -> None:
        self.plan = execution_template()
        self.configuration_row = {
            "source_to_bronze_config_id": self.plan.source_to_bronze_config_id,
            "dataset_id": self.plan.dataset_id,
            "contract_version": self.plan.contract_version,
            "source_reader_name": self.plan.source_reader_name,
            "bronze_writer_ref": self.plan.bronze_writer_ref,
            "source_object_ref": self.plan.source_object_ref,
            "bronze_relation_ref": self.plan.bronze_relation_ref,
            "capture_mode": self.plan.capture_mode.value,
            "capture_method_ref": self.plan.capture_method_ref,
            "bronze_representation": self.plan.bronze_representation.value,
            "schema_ref": self.plan.schema_policy.schema_ref,
            "schema_mode": self.plan.schema_policy.mode.value,
            "schema_columns_json": json.dumps(
                [column.model_dump(mode="json") for column in self.plan.schema_policy.columns]
            ),
            "watermark_column": self.plan.watermark_column,
            "quality_rules_json": json.dumps(
                [rule.model_dump(mode="json") for rule in self.plan.quality_rules]
            ),
            "reconciliation_rules_json": json.dumps(
                [rule.model_dump(mode="json") for rule in self.plan.reconciliation_rules]
            ),
        }
        self.configuration_rows = [self.configuration_row]
        self.claim_overrides: dict[str, object] = {}
        self.statements = default_bronze_sql()
        self.calls: list[tuple[str, tuple[object, ...]]] = []
        self.connections: list[_Connection] = []
        self.saved_snapshots: list[dict[str, object]] = []
        self.cursor_state: dict[str, object] | None = {
            "cursor_schema_ref": self.plan.cursor.cursor_schema_ref,
            "cursor_payload_json": json.dumps(self.plan.cursor.cursor_payload),
            "row_version": self.plan.cursor.row_version,
        }
        self.cursor_states: dict[str, dict[str, object]] = {}
        self.cursor_reads: list[tuple[str, int]] = []
        self.cursor_advances: list[dict[str, object]] = []
        self.boundaries: dict[str, tuple[dict[str, object], int | None]] = {}

    def connect(self) -> _Connection:
        connection = _Connection(self)
        self.connections.append(connection)
        return connection


def _configure_watermark(database: _Database) -> None:
    database.plan = execution_template(capture_mode=SourceCaptureMode.WATERMARK)
    database.configuration_row.update(
        capture_mode=SourceCaptureMode.WATERMARK.value,
        capture_method_ref="watermark@1",
        watermark_column=database.plan.watermark_column,
        watermark_initial_value="2026-01-01T00:00:00Z",
    )
    database.configuration_rows = [database.configuration_row]
    database.cursor_state = {
        "cursor_schema_ref": database.plan.cursor.cursor_schema_ref,
        "cursor_payload_json": json.dumps(database.plan.cursor.cursor_payload),
        "row_version": database.plan.cursor.row_version,
    }


def test_sql_bronze_manager_uses_one_phase_base_and_executor_composition() -> None:
    assert SqlBronzeControlPlaneManager.__bases__ == (BronzeControlPlaneManager,)
    assert not issubclass(SqlExecutor, ControlPlaneManager)
    assert not issubclass(SqlExecutor, BronzeControlPlaneManager)


def test_company_parameter_binding_customizes_the_executor_boundary() -> None:
    class CompanyExecutor(SqlExecutor):
        bind_count = 0

        def _bind_parameters(self, statement, parameters):
            self.bind_count += 1
            return super()._bind_parameters(statement, parameters)

    database = _Database()
    executors = []

    def make_executor(connection_factory):
        executor = CompanyExecutor(connection_factory)
        executors.append(executor)
        return executor

    manager = SqlBronzeControlPlaneManager(
        database.connect,
        sql_executor_factory=make_executor,
    )
    _prepare_group(manager, "crm_daily", verbose=False, save_snapshot=False)

    assert len(executors) == 1
    assert executors[0].bind_count == 2


def _prepare_group(
    manager,
    execution_group_id=None,
    *,
    source_to_bronze_config_ids=None,
    verbose=True,
    save_snapshot=True,
    source_reader_names=None,
):
    configurations = manager.load_configurations(
        execution_group_id=execution_group_id,
        source_to_bronze_config_ids=source_to_bronze_config_ids,
    )
    return manager.prepare_execution(
        configurations=configurations,
        execution_group_id=execution_group_id,
        config_source="control_table",
        verbose=verbose,
        save_snapshot=save_snapshot,
        source_reader_names=source_reader_names,
    )


def _run_with_context(manager, database: _Database, events: list[str] | None = None):
    execution = prepared_execution(database.plan)
    worker_id = "worker-1"
    return _runtime(
        manager,
        _Resolvers(database.plan, _DataFrame(), events if events is not None else []),
    ).run_execution(execution, worker_id=worker_id)


def test_manager_prepares_fresh_execution_and_claims_its_runtime_state() -> None:
    database = _Database()
    _configure_watermark(database)
    manager = SqlBronzeControlPlaneManager(database.connect)
    prepared = _prepare_group(manager, "crm_daily", verbose=False, save_snapshot=False)
    execution = prepared.executions[0]
    leases = manager.claim_bronze_run(execution, "worker-1")

    assert prepared.pipeline_run_id.startswith("pipeline-")
    assert execution.execution_spec.boundary is None
    assert prepared.configuration_snapshot_json is None
    assert leases[0].fencing_token == 4
    claim_call = next(
        values
        for statement, values in database.calls
        if statement == database.statements.claim_bronze_run.replace(":payload_json", "?")
    )
    assert json.loads(claim_call[0])["lease_resource_keys"] == ["cursor:producer-101"]
    assert sum(connection.commits for connection in database.connections) == 2


def test_source_boundary_replay_returns_the_first_boundary_for_the_run() -> None:
    database = _Database()
    manager = SqlBronzeControlPlaneManager(database.connect)
    execution = _prepare_group(manager, "crm_daily").executions[0]
    first = SourceBoundary(
        source_version=17,
        source_boundary_ref="delta-sharing://share.crm.customer#17",
    )
    later = SourceBoundary(
        source_version=18,
        source_boundary_ref="delta-sharing://share.crm.customer#18",
    )
    cursor = SourceCursor(
        cursor_schema_ref=database.plan.cursor.cursor_schema_ref,
        cursor_payload=database.plan.cursor.cursor_payload,
        row_version=database.plan.cursor.row_version,
    )

    assert manager.resolve_source_boundary(execution, cursor, first) == first
    assert manager.resolve_source_boundary(execution, cursor, later) == first
    newer_cursor = cursor.model_copy(update={"row_version": cursor.row_version + 1})
    with pytest.raises(SourceBoundaryConflictError):
        manager.resolve_source_boundary(execution, newer_cursor, later)
    execution_key = (execution.pipeline_run_id, execution.source_to_bronze_config_id)
    database.boundaries[execution_key] = (first.model_dump(mode="json"), None)
    with pytest.raises(SourceBoundaryConflictError, match="no captured cursor version"):
        manager.resolve_source_boundary(execution, cursor, later)


def test_two_preparations_allocate_fresh_pipeline_runs_without_table_run_ids() -> None:
    database = _Database()
    manager = SqlBronzeControlPlaneManager(database.connect)
    first = _prepare_group(manager, "crm_daily", verbose=False, save_snapshot=False)
    second = _prepare_group(manager, "crm_daily", verbose=False, save_snapshot=False)

    assert first.pipeline_run_id != second.pipeline_run_id
    assert first.executions[0].source_to_bronze_config_id == "producer-101"
    assert second.executions[0].source_to_bronze_config_id == "producer-101"
    assert "bronze_run_id" not in type(first.executions[0]).model_fields
    assert "delivery_id" not in type(first.executions[0].execution_spec).model_fields


def test_two_configurations_share_one_pipeline_run_and_have_distinct_execution_keys() -> None:
    database = _Database()
    orders = dict(database.configuration_row)
    orders.update(
        source_to_bronze_config_id="producer-102",
        dataset_id="crm_order",
        source_object_ref="share.crm.orders",
        bronze_relation_ref="bronze.crm_orders_v1",
    )
    database.configuration_rows = [database.configuration_row, orders]

    prepared = _prepare_group(SqlBronzeControlPlaneManager(database.connect),
        "crm_daily", verbose=False, save_snapshot=False
    )

    assert len(prepared.executions) == 2
    assert {item.pipeline_run_id for item in prepared.executions} == {prepared.pipeline_run_id}
    assert {
        (item.pipeline_run_id, item.source_to_bronze_config_id) for item in prepared.executions
    } == {
        (prepared.pipeline_run_id, "producer-101"),
        (prepared.pipeline_run_id, "producer-102"),
    }
    assert [item.execution_spec.source_object_ref for item in prepared.executions] == [
        "share.crm.customer",
        "share.crm.orders",
    ]
    assert all(not item.execution_spec.lease_resource_keys for item in prepared.executions)
    allocation_payload = next(
        json.loads(values[0])
        for statement, values in database.calls
        if statement == database.statements.allocate_execution_group.replace(":payload_json", "?")
    )
    assert {item["capture_mode"] for item in allocation_payload["executions"]} == {"FULL"}


def test_two_table_public_runtime_isolates_failure_and_all_execution_evidence() -> None:
    database = _Database()
    orders = dict(database.configuration_row)
    orders.update(
        source_to_bronze_config_id="producer-102",
        dataset_id="crm_order",
        source_object_ref="share.crm.orders",
        bronze_relation_ref="bronze.crm_orders_v1",
        schema_ref="schema.crm_order@1",
    )
    database.configuration_rows = [database.configuration_row, orders]
    manager = SqlBronzeControlPlaneManager(database.connect)
    prepared = _prepare_group(manager, "crm_daily", verbose=False, save_snapshot=False)
    resolvers = _Resolvers(database.plan, _DataFrame(), [])

    class FailOrdersSchema(type(resolvers.schema)):
        def validate(self, dataframe, policy, *, run_id):
            result = super().validate(dataframe, policy, run_id=run_id)
            if policy.schema_ref == "schema.crm_order@1":
                return result.model_copy(update={"status": SchemaValidationStatus.FAILED})
            return result

    resolvers.schema = FailOrdersSchema(database.plan)

    class GroupCapture(CaptureMethod):
        capture_mode = SourceCaptureMode.FULL

        def build_boundary(self, spec, cursor, run_started_at):
            return SourceBoundary(
                source_version=17,
                source_boundary_ref=f"source://{spec.source_object_ref}#17",
            )

    runtime = _runtime(
        manager,
        resolvers,
        capture_method_resolver=_CaptureResolver({"full@1": GroupCapture()}),
    )
    group_result = runtime.run(
        prepared,
        worker_id="worker-1",
    )

    assert group_result.pipeline_run_id == prepared.pipeline_run_id
    assert group_result.status is ExecutionGroupStatus.PARTIAL_FAILURE
    assert {item.source_to_bronze_config_id: item.status for item in group_result.run_results} == {
        "producer-101": BronzeRunStatus.SUCCEEDED,
        "producer-102": BronzeRunStatus.FAILED,
    }
    assert len(resolvers.writer.writer.requests) == 1

    statements = database.statements
    schema_payloads = [
        json.loads(values[0])
        for statement, values in database.calls
        if statement == statements.record_schema_result.replace(":payload_json", "?")
    ]
    quality_payloads = [
        json.loads(values[0])
        for statement, values in database.calls
        if statement == statements.record_quality_result.replace(":payload_json", "?")
    ]
    manifest_payloads = [
        json.loads(values[0])
        for statement, values in database.calls
        if statement == statements.record_bronze_manifest_result.replace(":payload_json", "?")
    ]
    terminal_payloads = [
        json.loads(values[0])
        for statement, values in database.calls
        if statement == statements.record_bronze_run_result.replace(":payload_json", "?")
    ]
    assert {item["source_to_bronze_config_id"] for item in schema_payloads} == {
        "producer-101",
        "producer-102",
    }
    assert {item["source_to_bronze_config_id"] for item in quality_payloads} == {"producer-101"}
    assert {item["source_to_bronze_config_id"] for item in manifest_payloads} == {"producer-101"}
    assert {item["source_to_bronze_config_id"] for item in terminal_payloads} == {
        "producer-101",
        "producer-102",
    }
    assert all(item["pipeline_run_id"] == prepared.pipeline_run_id for item in schema_payloads)
    assert all(item["pipeline_run_id"] == prepared.pipeline_run_id for item in terminal_payloads)
    assert database.cursor_advances == []
    assert database.cursor_reads == []

    claim_payloads = [
        json.loads(values[0])
        for statement, values in database.calls
        if statement == statements.claim_bronze_run.replace(":payload_json", "?")
    ]
    assert {tuple(item["lease_resource_keys"]) for item in claim_payloads} == {()}
    release_payloads = [
        json.loads(values[0])
        for statement, values in database.calls
        if statement == statements.release_leases.replace(":payload_json", "?")
    ]
    assert release_payloads == []
    assert "e.resource_key=a.resource_key" in statements.release_leases
    assert "a.lease_id=e.lease_id" in statements.release_leases


def test_duplicate_configuration_entries_fail_before_allocation() -> None:
    database = _Database()
    database.configuration_rows = [database.configuration_row, database.configuration_row]

    with pytest.raises(ValueError, match="duplicate source configurations"):
        _prepare_group(SqlBronzeControlPlaneManager(database.connect),
            "crm_daily", verbose=False, save_snapshot=False
        )

    assert not any(
        statement == database.statements.allocate_execution_group.replace(":payload_json", "?")
        for statement, _ in database.calls
    )
    assert not any("source_cursor" in statement for statement, _ in database.calls[:2])


def test_snapshot_is_optional_and_when_enabled_contains_the_prepared_configuration() -> None:
    database = _Database()
    manager = SqlBronzeControlPlaneManager(database.connect)

    omitted = _prepare_group(manager, "crm_daily", verbose=False, save_snapshot=False)
    assert omitted.configuration_snapshot_json is None
    assert database.saved_snapshots == []

    saved = _prepare_group(manager, "crm_daily", verbose=False, save_snapshot=True)
    assert saved.configuration_snapshot_json is not None
    assert len(database.saved_snapshots) == 1
    persisted = database.saved_snapshots[0]
    assert persisted == json.loads(saved.configuration_snapshot_json)
    assert persisted["executions"][0]["execution_spec"]["source_object_ref"] == "share.crm.customer"


def test_second_preparation_reads_current_configuration_changes() -> None:
    database = _Database()
    manager = SqlBronzeControlPlaneManager(database.connect)
    first = _prepare_group(manager, "crm_daily", verbose=False, save_snapshot=False)
    database.configuration_row["source_object_ref"] = "share.crm.customer_v2"
    second = _prepare_group(manager, "crm_daily", verbose=False, save_snapshot=False)

    assert first.executions[0].execution_spec.source_object_ref == "share.crm.customer"
    assert second.executions[0].execution_spec.source_object_ref == "share.crm.customer_v2"


def test_snapshot_disabled_preparation_executes_full_group_lifecycle() -> None:
    database = _Database()
    manager = SqlBronzeControlPlaneManager(database.connect)
    prepared = _prepare_group(manager, "crm_daily", verbose=False, save_snapshot=False)
    execution = prepared.executions[0].model_copy(
        update={
            "execution_spec": prepared.executions[0].execution_spec.model_copy(
                update={"boundary": database.plan.boundary}
            )
        }
    )
    prepared = prepared.model_copy(update={"executions": (execution,)})
    runtime = _runtime(manager, _Resolvers(database.plan, _DataFrame(), []))

    result = runtime.run(
        prepared,
        worker_id="worker-1",
    )

    assert result.status is ExecutionGroupStatus.SUCCEEDED
    assert database.saved_snapshots == []
    assert any("FROM [control].lease" in statement for statement, _ in database.calls)
    assert any("bronze_manifest" in statement for statement, _ in database.calls)
    assert not any("source_cursor" in statement for statement, _ in database.calls)
    assert any("bronze_run_attempt" in statement for statement, _ in database.calls)
    assert any("pipeline_run_attempt" in statement for statement, _ in database.calls)
    assert not any("frozen_plan_json" in statement for statement, _ in database.calls)


def test_two_prepared_watermark_runs_load_cursor_under_lease_in_execution_order() -> None:
    class CursorCapture(CaptureMethod):
        capture_mode = SourceCaptureMode.WATERMARK

        def build_boundary(self, spec, cursor, run_started_at):
            lower = int(cursor.cursor_payload.get("watermark", 0))
            upper = lower + 1
            return SourceBoundary(
                source_boundary_ref=f"watermark://{lower}/{upper}",
                lower_bound=lower,
                upper_bound=upper,
            )

    database = _Database()
    database.configuration_row["capture_mode"] = "WATERMARK"
    database.configuration_row["capture_method_ref"] = "watermark@1"
    database.configuration_row["watermark_column"] = "modified_at"
    database.configuration_row["watermark_initial_value"] = "2026-01-01T00:00:00Z"
    database.cursor_state = {
        "cursor_schema_ref": "cursor.watermark@1",
        "cursor_payload_json": json.dumps({"watermark": 5}),
        "row_version": 5,
    }
    manager = SqlBronzeControlPlaneManager(database.connect)
    first_prepared = _prepare_group(manager, "crm_daily", verbose=False, save_snapshot=False)
    second_prepared = _prepare_group(manager, "crm_daily", verbose=False, save_snapshot=False)
    capture = CursorCapture()

    def execute(prepared):
        return ProducerExecutionGroupRunner(
            manager,
            manager,
            _runtime(
                manager,
                _Resolvers(database.plan, _DataFrame(), []),
                capture_method_resolver=_CaptureResolver({"watermark@1": capture}),
            )._runtime_builder,
        ).run(prepared, worker_id="worker-1")

    second_result = execute(second_prepared)
    first_result = execute(first_prepared)

    assert second_result.run_results[0].status is BronzeRunStatus.SUCCEEDED
    assert first_result.run_results[0].status is BronzeRunStatus.SUCCEEDED
    assert database.cursor_reads == [
        (
            second_prepared.pipeline_run_id,
            second_prepared.executions[0].source_to_bronze_config_id,
            5,
        ),
        (
            first_prepared.pipeline_run_id,
            first_prepared.executions[0].source_to_bronze_config_id,
            6,
        ),
    ]
    second_key = (
        second_prepared.pipeline_run_id,
        second_prepared.executions[0].source_to_bronze_config_id,
    )
    first_key = (
        first_prepared.pipeline_run_id,
        first_prepared.executions[0].source_to_bronze_config_id,
    )
    assert database.boundaries[second_key] == (
        {
            "schema_version": 1,
            "source_version": None,
            "source_boundary_ref": "watermark://5/6",
            "lower_bound": 5,
            "upper_bound": 6,
        },
        5,
    )
    assert database.boundaries[first_key][1] == 6
    assert [item["expected_row_version"] for item in database.cursor_advances] == [5, 6]
    assert database.cursor_advances[1]["cursor_payload"]["watermark"] == 7
    assert database.cursor_advances[0]["pipeline_run_id"] == second_prepared.pipeline_run_id
    assert database.cursor_advances[0]["source_to_bronze_config_id"] == "producer-101"


def test_builtin_watermark_capture_uses_leased_cursor_and_advances_to_its_upper_bound() -> None:
    from datetime import datetime, timedelta

    database = _Database()
    _configure_watermark(database)
    database.configuration_row.update(
        watermark_initial_value="2000-01-01T00:00:00Z",
        watermark_lookback_seconds=3600,
    )
    database.cursor_state = {
        "cursor_schema_ref": "cursor.watermark@1",
        "cursor_payload_json": json.dumps({"watermark": "2000-01-03T00:00:00Z"}),
        "row_version": 5,
    }
    manager = SqlBronzeControlPlaneManager(database.connect)
    first = _prepare_group(manager, "crm_daily", verbose=False, save_snapshot=False)
    second = _prepare_group(manager, "crm_daily", verbose=False, save_snapshot=False)

    def execute(group):
        return ProducerExecutionGroupRunner(
            manager,
            manager,
            _runtime(manager, _Resolvers(database.plan, _DataFrame(), []))._runtime_builder,
        ).run(group, worker_id="worker-1")

    assert execute(second).status is ExecutionGroupStatus.SUCCEEDED
    assert execute(first).status is ExecutionGroupStatus.SUCCEEDED
    second_boundary, second_version = database.boundaries[(second.pipeline_run_id, "producer-101")]
    first_boundary, first_version = database.boundaries[(first.pipeline_run_id, "producer-101")]
    assert (second_version, first_version) == (5, 6)
    assert second_boundary["lower_bound"] == "2000-01-02T23:00:00+00:00"
    assert datetime.fromisoformat(first_boundary["lower_bound"]) == (
        datetime.fromisoformat(second_boundary["upper_bound"]) - timedelta(seconds=3600)
    )
    assert (
        database.cursor_advances[1]["cursor_payload"]["watermark"] == first_boundary["upper_bound"]
    )


def test_control_table_selects_different_capture_algorithms_for_two_watermark_tables():
    class DoubleLookbackCapture(WatermarkCapture):
        def build_boundary(self, config, cursor, run_started_at):
            return super().build_boundary(
                config.model_copy(
                    update={
                        "watermark_lookback_seconds": config.watermark_lookback_seconds * 2,
                    }
                ),
                cursor,
                run_started_at,
            )

    database = _Database()
    _configure_watermark(database)
    database.configuration_row.update(
        watermark_initial_value="2000-01-01T00:00:00Z",
        watermark_lookback_seconds=3600,
    )
    orders = {
        **database.configuration_row,
        "source_to_bronze_config_id": "producer-102",
        "dataset_id": "crm_orders",
        "source_object_ref": "share.crm.orders",
        "bronze_relation_ref": "bronze.crm_orders",
        "capture_method_ref": "watermark_double@1",
    }
    database.configuration_rows = [database.configuration_row, orders]
    for config_id in ("producer-101", "producer-102"):
        database.cursor_states[config_id] = {
            "cursor_schema_ref": "cursor.watermark@1",
            "cursor_payload_json": json.dumps({"watermark": "2000-01-03T00:00:00Z"}),
            "row_version": 5,
        }
    manager = SqlBronzeControlPlaneManager(database.connect)
    prepared = _prepare_group(manager, "crm_daily", verbose=False, save_snapshot=False)
    capture_resolver = _CaptureResolver({"watermark_double@1": DoubleLookbackCapture()})
    resolvers = _Resolvers(database.plan, _DataFrame(), [])
    runtime = _runtime(manager, resolvers, capture_method_resolver=capture_resolver)
    result = runtime.run(
        prepared, worker_id="worker-1"
    )

    assert result.status is ExecutionGroupStatus.SUCCEEDED
    assert capture_resolver.calls == ["watermark@1", "watermark_double@1"]
    assert database.boundaries[(prepared.pipeline_run_id, "producer-101")][0]["lower_bound"] == (
        "2000-01-02T23:00:00+00:00"
    )
    assert database.boundaries[(prepared.pipeline_run_id, "producer-102")][0]["lower_bound"] == (
        "2000-01-02T22:00:00+00:00"
    )
    allocation_statement = database.statements.allocate_execution_group.replace(
        ":payload_json", "?"
    )
    allocation = next(
        json.loads(values[0])
        for statement, values in database.calls
        if statement == allocation_statement
    )
    assert [item["capture_method_ref"] for item in allocation["executions"]] == (
        ["watermark@1", "watermark_double@1"]
    )
    assert len(resolvers.writer.writer.requests) == 2


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("watermark_initial_value", None),
        ("watermark_initial_value", "2026-01-01T00:00:00"),
        ("watermark_lookback_seconds", -1),
    ],
)
def test_bad_capture_settings_fail_before_run_allocation(field, value) -> None:
    database = _Database()
    _configure_watermark(database)
    database.configuration_row[field] = value
    with pytest.raises(ValidationError):
        _prepare_group(SqlBronzeControlPlaneManager(database.connect), "crm_daily", verbose=False)
    assert len(database.calls) == 1


def test_verbose_preparation_logs_only_bounded_nonsecret_summary(caplog) -> None:
    database = _Database()
    manager = SqlBronzeControlPlaneManager(database.connect)

    with caplog.at_level(logging.INFO):
        _prepare_group(manager, "crm_daily", verbose=True, save_snapshot=False)

    assert "Prepared execution group crm_daily" in caplog.text
    assert "connections.crm_share" not in caplog.text


def test_execution_allocation_does_not_query_or_allocate_transaction_sequences() -> None:
    statements = default_bronze_sql()
    statement = statements.allocate_execution_group

    assert "WITH (UPDLOCK, HOLDLOCK)" in statement
    assert "capture_mode" in statement
    assert "delivery_sequence" not in statement
    assert "cursor_schema_ref" not in statements.load_execution_group_configuration
    assert "fencing validation" in statements.load_source_cursor.lower()
    assert "source_boundary_cursor_row_version" in statements.record_source_boundary
    assert "capture_mode=N'WATERMARK'" in statements.advance_source_cursor
    assert "capture_mode=N'FULL'" in statements.record_bronze_run_result
    assert "bronze_manifest" in statements.record_bronze_run_result
    assert "bronze_reconciliation_result" in statements.record_bronze_run_result


def test_configuration_without_declared_schema_columns_fails_preparation() -> None:
    database = _Database()
    del database.configuration_row["schema_columns_json"]

    with pytest.raises(ValidationError, match="schema_columns_json"):
        _prepare_group(SqlBronzeControlPlaneManager(database.connect),
            "crm_daily", verbose=False, save_snapshot=False
        )


@pytest.mark.parametrize(
    ("field_name", "invalid_value"),
    [
        ("capture_mode", "CDC"),
        ("quality_rules_json", "{"),
        ("capture_method_ref", "watermark@1"),
        ("capture_method_ref", "unversioned"),
        ("capture_method_ref", None),
    ],
)
def test_invalid_execution_configuration_fails_before_persistent_allocation(
    field_name, invalid_value
) -> None:
    database = _Database()
    database.configuration_row[field_name] = invalid_value

    with pytest.raises((ValidationError, ValueError)):
        _prepare_group(SqlBronzeControlPlaneManager(database.connect),
            "crm_daily", verbose=False, save_snapshot=False
        )

    allocation_statement = database.statements.allocate_execution_group.replace(
        ":payload_json", "?"
    )
    assert not any(statement == allocation_statement for statement, _ in database.calls)
    assert len(database.calls) == 1


def test_clean_install_ddl_matches_current_execution_contract() -> None:
    repository = Path(__file__).resolve().parents[2]
    bootstrap = repository / "sql/control_plane/001_source_to_bronze.sql"
    schema_evidence = repository / "sql/control_plane/002_bronze_schema_evidence.sql"
    sql_files = sorted(path.name for path in (repository / "sql/control_plane").glob("*.sql"))
    clean_schema = bootstrap.read_text()
    schema_result = schema_evidence.read_text()
    bronze_run = clean_schema.split("CREATE TABLE control.bronze_run (", 1)[1].split("\n);", 1)[0]
    source_config = clean_schema.split("CREATE TABLE metadata.source_to_bronze_config (", 1)[
        1
    ].split("\n);", 1)[0]

    assert sql_files == [
        "001_source_to_bronze.sql",
        "002_bronze_schema_evidence.sql",
        "003_silver_preparation.sql",
    ]
    assert source_config.count("capture_mode nvarchar(32) NOT NULL") == 1
    assert "CK_stb_capture CHECK (capture_mode IN (N'FULL', N'WATERMARK'))" in clean_schema
    assert "source_object_ref nvarchar(512) NOT NULL" in source_config
    assert "bronze_relation_ref nvarchar(512) NOT NULL" in source_config
    assert "pipeline_run_id nvarchar(128) NOT NULL" in bronze_run
    assert "source_to_bronze_config_id nvarchar(128) NOT NULL" in bronze_run
    assert "source_object_ref nvarchar(512) NOT NULL" in bronze_run
    assert "bronze_relation_ref nvarchar(512) NOT NULL" in bronze_run
    assert "capture_mode nvarchar(32) NOT NULL" in bronze_run
    assert "CK_bronze_capture_mode CHECK (capture_mode IN (N'FULL', N'WATERMARK'))" in bronze_run
    assert "PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id)" in bronze_run
    assert "FK_bronze_pipeline FOREIGN KEY (pipeline_run_id)" in bronze_run
    assert "FK_bronze_config" not in bronze_run
    assert "execution_spec_json nvarchar(max) NOT NULL" in bronze_run
    assert "FK_cursor_config" not in clean_schema
    assert "configuration_snapshot_json nvarchar(max) NULL" in clean_schema
    assert "source_boundary_cursor_row_version bigint NULL" in bronze_run
    assert "FK_cursor_last_execution" in clean_schema
    assert "CK_audit_execution_identity CHECK" in clean_schema
    assert "PRIMARY KEY (pipeline_run_id, source_to_bronze_config_id)" in schema_result
    assert "FK_schema_run" in schema_result
    assert "CK_schema_result_status" in schema_result
    assert "ALTER TABLE" not in clean_schema + schema_result
    for obsolete in (
        "delivery_sequence",
        "plan_schema_version",
        "frozen_plan_json",
        "plan_hash",
        "bronze_run_id",
        "delivery_id",
        "last_delivery_id",
    ):
        assert obsolete not in clean_schema + schema_result


def test_manager_sends_only_versioned_json_for_terminal_evidence() -> None:
    database = _Database()
    manager = SqlBronzeControlPlaneManager(database.connect)
    result = ProducerRunResult(
        pipeline_run_id="pipeline-42",
        source_to_bronze_config_id="producer-101",
        worker_id="worker-1",
        status=BronzeRunStatus.FAILED,
        error=BronzeRunError(code="TEST_FAILURE", stage="TEST"),
    )

    manager.record_bronze_run_result(result)

    statement, values = database.calls[0]
    assert "EXEC " not in statement
    assert "bronze_run_attempt" in statement
    assert values == (result.to_json(),)
    assert database.connections[0].commits == 1


def test_manager_write_list_override_appends_atomic_company_write() -> None:
    class CompanyManager(SqlBronzeControlPlaneManager):
        def write_list(self, operation, data):
            return super().write_list(operation, data) + (
                SqlCommand(
                    "INSERT INTO ops.write_audit (pipeline_run_id, source_to_bronze_config_id) "
                    "VALUES (:pipeline_run_id, :source_to_bronze_config_id)",
                    {
                        "pipeline_run_id": "pipeline-42",
                        "source_to_bronze_config_id": "producer-101",
                    },
                ),
            )

    database = _Database()
    manager = CompanyManager(database.connect)
    result = ProducerRunResult(
        pipeline_run_id="pipeline-42",
        source_to_bronze_config_id="producer-101",
        worker_id="worker-1",
        status=BronzeRunStatus.FAILED,
        error=BronzeRunError(code="TEST_FAILURE", stage="TEST"),
    )

    manager.record_bronze_run_result(result)

    assert len(database.calls) == 2
    assert database.calls[1] == (
        "INSERT INTO ops.write_audit (pipeline_run_id, source_to_bronze_config_id) VALUES (?, ?)",
        ("pipeline-42", "producer-101"),
    )
    assert database.connections[0].commits == 1


def test_custom_company_sql_runs_through_the_public_runtime() -> None:
    database = _Database()
    database.statements = replace(
        default_bronze_sql(schema="company_ops"),
        claim_bronze_run=(
            "UPDATE company_ops.delivery SET worker = JSON_VALUE(:payload_json, '$.worker_id') "
            "WHERE pipeline_run_id = JSON_VALUE(:payload_json, '$.pipeline_run_id') "
            "AND source_to_bronze_config_id = "
            "JSON_VALUE(:payload_json, '$.source_to_bronze_config_id')"
        ),
        record_schema_result=(
            "INSERT INTO company_audit.schema_evidence (payload) VALUES (:payload_json)"
        ),
        record_quality_result=(
            "INSERT INTO company_audit.quality_evidence (payload) VALUES (:payload_json)"
        ),
        record_reconciliation_result=(
            "INSERT INTO company_audit.recon_evidence (payload) VALUES (:payload_json)"
        ),
    )
    manager = SqlBronzeControlPlaneManager(database.connect, statements=database.statements)
    runtime = _runtime(manager, _Resolvers(database.plan, _DataFrame(), []))

    execution = prepared_execution(database.plan)
    result = runtime.run_execution(execution, worker_id="worker-1")

    assert result.status is BronzeRunStatus.SUCCEEDED
    statements = database.statements
    calls = database.calls
    for statement, evidence in (
        (statements.record_schema_result, result.schema_validation),
        (statements.record_quality_result, result.quality),
        (statements.record_reconciliation_result, result.reconciliation),
    ):
        assert (statement.replace(":payload_json", "?"), (evidence.to_json(),)) in calls
    assert all(
        "control." not in statement and "[control]" not in statement for statement, _ in calls
    )
    write_count = sum(not statement.lstrip().upper().startswith("SELECT") for statement, _ in calls)
    assert sum(connection.commits for connection in database.connections) == write_count
    assert all(
        connection.closed and connection.cursor_value.closed for connection in database.connections
    )


def test_minimal_persistence_keeps_lifecycle_writes_and_returns_full_evidence() -> None:
    database = _Database()
    manager = SqlBronzeControlPlaneManager(
        database.connect,
        persistence_policy=BronzePersistencePolicy.minimal(),
    )

    result = _run_with_context(manager, database)

    statements = database.statements
    calls = database.calls
    assert result.status is BronzeRunStatus.SUCCEEDED
    assert result.schema_validation is not None
    assert result.quality is not None
    assert result.reconciliation is not None
    assert not any(
        statement == statements.record_schema_result.replace(":payload_json", "?")
        or statement == statements.record_quality_result.replace(":payload_json", "?")
        for statement, _ in calls
    )
    assert (
        sum(
            statement == statements.record_reconciliation_result.replace(":payload_json", "?")
            for statement, _ in calls
        )
        == 1
    )
    terminal_statement = statements.record_bronze_run_result.replace(":payload_json", "?")
    terminal_payload = next(
        values[0] for statement, values in calls if statement == terminal_statement
    )
    terminal_result = json.loads(terminal_payload)
    assert terminal_result["status"] == "SUCCEEDED"
    assert terminal_result["schema_validation"] is None
    assert terminal_result["quality"] is None
    assert terminal_result["reconciliation"] is None


def test_sql_subclass_can_adapt_evidence_mapping_without_changing_runtime() -> None:
    class CompanyManager(SqlBronzeControlPlaneManager):
        def record_schema_result(self, result):
            self._sql._execute_write_list(
                (
                    SqlCommand(
                        "INSERT INTO company_audit.schema_evidence (payload) VALUES (:payload)",
                        {"payload": result.to_json()},
                    ),
                )
            )

    database = _Database()
    manager = CompanyManager(database.connect)

    result = _run_with_context(manager, database)

    assert result.status is BronzeRunStatus.SUCCEEDED
    assert (
        "INSERT INTO company_audit.schema_evidence (payload) VALUES (?)",
        (result.schema_validation.to_json(),),
    ) in database.calls
    assert not any("EXEC " in statement for statement, _ in database.calls)


def test_default_profile_uses_direct_sql_for_another_control_schema() -> None:
    statements = default_bronze_sql(schema="company_ops")

    for field in fields(statements):
        statement = getattr(statements, field.name)
        assert "EXEC " not in statement
        assert "usp_" not in statement
        if field.name not in {"load_execution_group_configuration", "load_configuration_by_ids"}:
            assert "[company_ops]." in statement


@pytest.mark.parametrize("schema", ["", "ops.audit", "ops]; DROP TABLE audit;--"])
def test_default_profile_rejects_invalid_schema_names(schema) -> None:
    with pytest.raises(ValueError, match="simple SQL identifier"):
        default_bronze_sql(schema=schema)


def test_sql_configuration_requires_every_statement() -> None:
    with pytest.raises(ValueError, match="record_schema_result"):
        replace(default_bronze_sql(), record_schema_result=" ")


@pytest.mark.parametrize("value", [0, -1, True, 1.5, "1.5", "", None])
def test_invalid_sql_fence_stops_the_public_runtime_at_claim(value) -> None:
    database = _Database()
    _configure_watermark(database)
    database.claim_overrides["fencing_token"] = value
    manager = SqlBronzeControlPlaneManager(database.connect)
    events: list[str] = []

    result = _run_with_context(manager, database, events)

    assert result.status is BronzeRunStatus.FAILED
    assert result.error.stage == "CLAIM"
    assert events == ["resolve-writer", "resolve-quality", "resolve-reconciliation"]


@pytest.mark.parametrize("value", [4, "4", b"4", bytearray(b"4")])
def test_sql_lease_normalization_preserves_public_runtime_behavior(value) -> None:
    database = _Database()
    _configure_watermark(database)
    database.claim_overrides.update(
        fencing_token=value,
        lease_id=42,
        owner_id=" worker-1 ",
        company_extra="ignored",
    )
    manager = SqlBronzeControlPlaneManager(database.connect)

    result = _run_with_context(manager, database)

    assert result.status is BronzeRunStatus.SUCCEEDED
    assert any('"lease_id":"42"' in values[0] for _, values in database.calls if values)


def test_sql_lease_reports_all_missing_fields_together() -> None:
    database = _Database()
    _configure_watermark(database)
    database.claim_overrides.update(lease_id=None, owner_id="   ", fencing_token=0)
    manager = SqlBronzeControlPlaneManager(database.connect)

    execution = prepared_execution(database.plan)
    with pytest.raises(ValidationError) as caught:
        manager.claim_bronze_run(
            execution,
            "worker-1",
        )

    assert {error["loc"][0] for error in caught.value.errors()} == {
        "lease_id",
        "owner_id",
        "fencing_token",
    }


@pytest.mark.parametrize("value", [None, "", " \t"])
def test_invalid_current_configuration_row_fails_preparation(value) -> None:
    database = _Database()
    database.configuration_row["source_reader_name"] = value
    manager = SqlBronzeControlPlaneManager(database.connect)

    with pytest.raises(ValidationError):
        _prepare_group(manager, "crm_daily", verbose=False, save_snapshot=False)


def test_unknown_reader_name_fails_preparation_before_persistent_allocation():
    database = _Database()
    database.configuration_row["source_reader_name"] = "unregistered"
    manager = SqlBronzeControlPlaneManager(database.connect)
    with pytest.raises(ValueError, match="source reader 'unregistered' is not registered"):
        _prepare_group(manager,
            "crm_daily", verbose=False, source_reader_names=frozenset({"partner_share"})
        )
    assert len(database.calls) == 1


def test_empty_execution_group_fails_before_allocating_a_pipeline_run() -> None:
    database = _Database()
    database.configuration_row.clear()
    manager = SqlBronzeControlPlaneManager(database.connect)
    with pytest.raises(ValidationError):
        _prepare_group(manager, "crm_daily", verbose=False, save_snapshot=False)

    assert len(database.calls) == 1


def test_watermark_can_disable_cursor_lease_while_preserving_progress_cas():
    database = _Database()
    _configure_watermark(database)
    database.cursor_state = None
    manager = SqlBronzeControlPlaneManager(database.connect, cursor_lease_enabled=False)
    prepared = _prepare_group(manager, "crm_daily", save_snapshot=False)
    resolvers = _Resolvers(database.plan, _DataFrame(), [])
    result = _runtime(manager, resolvers).run(prepared, worker_id="worker-1")
    assert result.status is ExecutionGroupStatus.SUCCEEDED
    claim = next(json.loads(values[0]) for statement, values in database.calls
                 if statement == database.statements.claim_bronze_run.replace(":payload_json", "?"))
    assert claim["lease_resource_keys"] == []
    assert claim["cursor_lease_enabled"] is False
    assert database.cursor_reads
    assert database.cursor_advances[0]["leases"] == []
    assert database.cursor_advances[0]["cursor_lease_enabled"] is False
    assert database.cursor_advances[0]["expected_row_version"] == 0
    lease_statements = {
        getattr(database.statements, name).replace(":payload_json", "?")
        for name in ("renew_leases", "validate_leases", "release_leases")
    }
    assert not any(statement in lease_statements for statement, _ in database.calls)
    assert len(resolvers.writer.writer.requests) == 1


def test_lease_free_watermark_cursor_conflict_preserves_append_and_does_not_retry():
    database = _Database()
    _configure_watermark(database)
    database.cursor_state = None
    manager = SqlBronzeControlPlaneManager(database.connect, cursor_lease_enabled=False)
    prepared = _prepare_group(manager, "crm_daily", save_snapshot=False)
    resolvers = _Resolvers(database.plan, _DataFrame(), [])
    writer = resolvers.writer.writer
    original_write = writer.write

    def concurrent_write(request):
        original_write(request)
        database.cursor_states["producer-101"] = {
            "cursor_schema_ref": "cursor.watermark@1",
            "cursor_payload_json": json.dumps({"watermark": "2026-01-02T00:00:00Z"}),
            "row_version": 1,
        }

    writer.write = concurrent_write
    result = _runtime(manager, resolvers).run(prepared, worker_id="worker-1").run_results[0]
    assert result.status is BronzeRunStatus.FAILED
    assert result.error.stage == "ADVANCE_CURSOR"
    assert result.error.retryable is False
    assert result.manifest is not None
    assert len(writer.requests) == 1
    assert not database.cursor_advances
