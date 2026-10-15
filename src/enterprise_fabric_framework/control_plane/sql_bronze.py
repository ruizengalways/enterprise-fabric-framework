"""Configurable SQL adapter for the Source-to-Bronze control-plane API."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import json
import logging
from typing import Annotated, Any, Literal
from uuid import uuid4

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, field_validator

from enterprise_fabric_framework.contracts import canonical_json
from enterprise_fabric_framework.control_plane.leases import (
    Lease as ControlPlaneLease,
    LeaseConflictError,
)
from enterprise_fabric_framework.producer_api import (
    BronzeManifestResult,
    ExecutionGroupResult,
    ProducerExecutionSpec,
    PreparedBronzeExecution,
    PreparedExecutionGroup,
    ProducerRunResult,
    SourceBoundary,
    SourceBoundaryConflictError,
    SourceCursor,
    SourceCaptureMode,
    BronzeRepresentation,
    Lease,
)
from enterprise_fabric_framework.quality import FrozenQualityRule, QualityRunResult
from enterprise_fabric_framework.reconciliation import (
    FrozenReconciliationRule,
    ReconciliationResult,
)
from enterprise_fabric_framework.schema import (
    FrozenSchemaColumn,
    FrozenSchemaPolicy,
    SchemaMode,
    SchemaValidationResult,
)

from .bronze import BronzeControlPlaneManager, BronzePersistencePolicy
from .sql import SqlCommand, SqlExecutor, SqlParameters
from .sql_statements import BronzeSqlStatements, default_bronze_sql

LOGGER = logging.getLogger(__name__)

SqlText = Annotated[
    str,
    BeforeValidator(lambda value: str(value).strip() if value is not None else None),
    Field(min_length=1),
]


class _SqlRow(BaseModel):
    """Validate SQL projections at the adapter boundary, allowing extra company columns."""

    model_config = ConfigDict(frozen=True, extra="ignore", hide_input_in_errors=True)


class _ExecutionConfigurationRow(_SqlRow):
    source_to_bronze_config_id: SqlText
    dataset_id: SqlText
    contract_version: int = Field(ge=1)
    source_reader_name: SqlText
    bronze_writer_ref: SqlText
    source_object_ref: SqlText
    bronze_relation_ref: SqlText
    capture_mode: SqlText
    capture_method_ref: SqlText
    bronze_representation: SqlText
    schema_ref: SqlText
    schema_mode: SchemaMode
    schema_columns_json: SqlText
    watermark_column: str | None = None
    watermark_initial_value: str | None = None
    watermark_lookback_seconds: int = Field(default=0, ge=0, strict=True)
    quality_rules_json: SqlText
    reconciliation_rules_json: SqlText


class _AllocatedExecutionRow(_SqlRow):
    source_to_bronze_config_id: SqlText


class _SourceCursorRow(_SqlRow):
    cursor_schema_ref: str | None = None
    cursor_payload_json: str
    row_version: int = Field(ge=1)


class _LeaseRow(_SqlRow):
    resource_key: SqlText
    lease_id: SqlText
    owner_run_id: SqlText
    owner_id: SqlText
    fencing_token: int = Field(ge=1)
    expires_at: SqlText

    @field_validator("fencing_token", mode="before")
    @classmethod
    def normalize_fencing_token(cls, value: object) -> int:
        # Preserve DB-API integer/text handling without accepting bools or truncating floats.
        if isinstance(value, bool) or not isinstance(value, (int, str, bytes, bytearray)):
            raise ValueError("fencing_token must be an integer")
        return int(value)


class SqlBronzeControlPlaneManager(BronzeControlPlaneManager):
    """Persist Bronze control state using deployment-supplied SQL statements.

    Subclass individual methods when a company needs different payload or result mapping.
    For layout-only changes, supply statements and keep the same bounded runtime API.
    """

    def __init__(
        self,
        connection_factory: Callable[[], Any],
        *,
        statements: BronzeSqlStatements | None = None,
        persistence_policy: BronzePersistencePolicy | None = None,
        commit_metadata_enabled: bool = False,
        cursor_lease_enabled: bool = True,
        sql_executor_factory: Callable[[Callable[[], Any]], SqlExecutor] = SqlExecutor,
    ) -> None:
        super().__init__(
            persistence_policy=persistence_policy,
            commit_metadata_enabled=commit_metadata_enabled,
        )
        if type(cursor_lease_enabled) is not bool:
            raise ValueError("cursor_lease_enabled must be a boolean")
        self._cursor_lease_enabled = cursor_lease_enabled
        self._sql = sql_executor_factory(connection_factory)
        self._statements = statements if statements is not None else default_bronze_sql()

    def load_configurations(
        self,
        execution_group_id: str | None = None,
        *,
        source_to_bronze_config_ids: Sequence[str] | None = None,
    ) -> dict[str, ProducerExecutionSpec]:
        if execution_group_id is not None and (
            not isinstance(execution_group_id, str) or not execution_group_id.strip()
            or len(execution_group_id) > 128
        ):
            raise ValueError("execution_group_id must be nonblank and at most 128 characters")
        config_ids_requested: tuple[str, ...] | None = None
        if source_to_bronze_config_ids is not None:
            if isinstance(source_to_bronze_config_ids, (str, bytes)) or not isinstance(
                source_to_bronze_config_ids, Sequence
            ):
                raise ValueError("source_to_bronze_config_ids must be a sequence of IDs")
            config_ids_requested = tuple(source_to_bronze_config_ids)
            if not config_ids_requested or any(
                not isinstance(value, str) or not value.strip() or len(value) > 128
                for value in config_ids_requested
            ):
                raise ValueError("configuration IDs must be nonblank, at most 128 characters")
            if len(set(config_ids_requested)) != len(config_ids_requested):
                raise ValueError("configuration IDs must be unique")
        if execution_group_id is None and config_ids_requested is None:
            raise ValueError("provide execution_group_id or source_to_bronze_config_ids")
        parameters = {
            "execution_group_id": execution_group_id,
            "config_ids_json": canonical_json(config_ids_requested)
            if config_ids_requested is not None else None,
        }
        statement = (
            self._statements.load_execution_group_configuration
            if execution_group_id is not None else self._statements.load_configuration_by_ids
        )
        rows = self._sql._fetch_all(statement, parameters)
        if config_ids_requested is not None:
            # Enforce exact selection even when a company's projection returns extra rows.
            selected = set(config_ids_requested)
            rows = tuple(row for row in rows if str(row["source_to_bronze_config_id"]) in selected)
            missing = selected - {str(row["source_to_bronze_config_id"]) for row in rows}
            if missing:
                raise LookupError(
                    "requested configurations are missing, disabled, or outside the selected group: "
                    + ", ".join(sorted(missing))
                )
        if not rows:
            raise LookupError("execution selection has no enabled Bronze configurations")
        configurations = tuple(_ExecutionConfigurationRow.model_validate(row) for row in rows)
        config_ids = [row.source_to_bronze_config_id for row in configurations]
        if len(config_ids) != len(set(config_ids)):
            raise ValueError("execution group contains duplicate source configurations")
        return {
            row.source_to_bronze_config_id: _execution_spec(row)
            for row in configurations
        }

    def prepare_execution(
        self,
        configurations: Mapping[str, ProducerExecutionSpec | Mapping[str, object]],
        *,
        execution_group_id: str | None = None,
        config_source: Literal["control_table", "inline"] = "inline",
        verbose: bool = True,
        save_snapshot: bool = True,
        source_reader_names: frozenset[str] | None = None,
    ) -> PreparedExecutionGroup:
        """Validate explicitly supplied parameters and allocate state without loading configuration."""

        if config_source not in ("control_table", "inline"):
            raise ValueError("config_source must be control_table or inline")
        if execution_group_id is not None and (
            not isinstance(execution_group_id, str) or not execution_group_id.strip()
            or len(execution_group_id) > 128
        ):
            raise ValueError("execution_group_id must be nonblank and at most 128 characters")
        if config_source == "inline" and execution_group_id is not None:
            raise ValueError("inline configurations cannot select an execution group")
        if not isinstance(configurations, Mapping) or not configurations:
            raise ValueError("configurations must be a nonempty mapping")
        validated: dict[str, ProducerExecutionSpec] = {}
        for config_id, value in configurations.items():
            if not isinstance(config_id, str) or not config_id.strip() or len(config_id) > 128:
                raise ValueError("configuration IDs must be nonblank and at most 128 characters")
            config = ProducerExecutionSpec.model_validate(
                value.model_dump(mode="python") if isinstance(value, ProducerExecutionSpec) else value
            )
            if len(config.source_object_ref) > 512 or len(config.bronze_relation_ref) > 512:
                raise ValueError("source and Bronze references must be at most 512 characters for SQL storage")
            if config.capture_mode is SourceCaptureMode.WATERMARK and not config.lease_resource_keys:
                config = config.model_copy(update={"lease_resource_keys": (f"cursor:{config_id}",)})
            validated[config_id] = config
        config_ids = list(validated)
        pipeline_run_id = f"pipeline-{uuid4().hex}"
        executions = tuple(
            PreparedBronzeExecution(
                pipeline_run_id=pipeline_run_id,
                source_to_bronze_config_id=config_id,
                execution_spec=config,
            )
            for config_id, config in validated.items()
        )
        if source_reader_names is not None:
            for execution in executions:
                reader_name = execution.execution_spec.source_reader_name
                if reader_name not in source_reader_names:
                    raise ValueError(f"source reader {reader_name!r} is not registered")
        snapshot_json = canonical_json(
            {
                "schema_version": 1,
                "execution_group_id": execution_group_id,
                "config_source": config_source,
                "pipeline_run_id": pipeline_run_id,
                "executions": [execution.model_dump(mode="json") for execution in executions],
            }
        )
        allocation_payload = canonical_json(
            {
                "schema_version": 1,
                "pipeline_run_id": pipeline_run_id,
                "execution_group_id": execution_group_id,
                "config_source": config_source,
                "executions": [
                    {
                        "source_to_bronze_config_id": execution.source_to_bronze_config_id,
                        "source_object_ref": execution.execution_spec.source_object_ref,
                        "source_reader_name": execution.execution_spec.source_reader_name,
                        "bronze_relation_ref": execution.execution_spec.bronze_relation_ref,
                        "capture_mode": execution.execution_spec.capture_mode.value,
                        "capture_method_ref": execution.execution_spec.capture_method_ref,
                        "execution_spec": execution.execution_spec.model_dump(mode="json"),
                    }
                    for execution in executions
                ],
                "configuration_snapshot": json.loads(snapshot_json) if save_snapshot else None,
            }
        )
        allocations = tuple(
            _AllocatedExecutionRow.model_validate(row)
            for row in self._sql._execute_fetch_all(
                self._statements.allocate_execution_group,
                {"payload_json": allocation_payload},
            )
        )
        allocated_ids = [row.source_to_bronze_config_id for row in allocations]
        if len(allocated_ids) != len(config_ids) or set(allocated_ids) != set(config_ids):
            raise RuntimeError("control plane did not allocate every prepared configuration")
        if verbose:
            LOGGER.info(
                "Prepared execution group %s as %s with %d table executions",
                execution_group_id,
                pipeline_run_id,
                len(executions),
            )
        return PreparedExecutionGroup(
            execution_group_id=execution_group_id,
            pipeline_run_id=pipeline_run_id,
            config_source=config_source,
            executions=executions,
            configuration_snapshot_json=snapshot_json if save_snapshot else None,
        )

    def write_list(
        self,
        operation: str,
        data: SqlParameters,
    ) -> Sequence[SqlCommand]:
        """Return parameterized writes for one lifecycle operation.

        Override this method to map writes to another control-table layout or append related
        writes. The returned commands execute together in one database transaction.
        """

        statement = getattr(self._statements, operation)
        return (SqlCommand(statement, data),)

    def _write(self, operation: str, data: SqlParameters) -> int:
        return self._sql._execute_write_list(self.write_list(operation, data))

    def claim_bronze_run(
        self,
        execution: PreparedBronzeExecution,
        worker_id: str,
    ) -> tuple[ControlPlaneLease, ...]:
        payload_json = canonical_json(
            {
                "pipeline_run_id": execution.pipeline_run_id,
                "source_to_bronze_config_id": execution.source_to_bronze_config_id,
                "worker_id": worker_id,
                "lease_resource_keys": execution.execution_spec.lease_resource_keys
                if self._cursor_lease_enabled else (),
                "cursor_lease_enabled": self._cursor_lease_enabled,
            }
        )
        rows = self._sql._execute_fetch_all(
            self._statements.claim_bronze_run, {"payload_json": payload_json}
        )
        if any(str(row.get("claim_status", "")).upper() == "CONFLICT" for row in rows):
            raise LeaseConflictError(
                f"Table execution {execution.source_to_bronze_config_id!r} is deferred"
            )
        return tuple(
            ControlPlaneLease.model_validate(_LeaseRow.model_validate(row).model_dump())
            for row in rows
            if row.get("resource_key") is not None
        )

    def load_source_cursor(
        self,
        execution: PreparedBronzeExecution,
        leases: Sequence[Lease],
    ) -> SourceCursor:
        payload = canonical_json(
            {
                "schema_version": 1,
                "pipeline_run_id": execution.pipeline_run_id,
                "source_to_bronze_config_id": execution.source_to_bronze_config_id,
                "leases": [_lease_data(lease) for lease in leases],
                "cursor_lease_enabled": self._cursor_lease_enabled,
            }
        )
        rows = self._sql._execute_fetch_all(
            self._statements.load_source_cursor,
            {"payload_json": payload},
        )
        if not rows:
            return SourceCursor()
        if len(rows) != 1:
            raise RuntimeError("control plane returned multiple source cursor rows")
        row = _SourceCursorRow.model_validate(rows[0])
        cursor_payload = json.loads(row.cursor_payload_json)
        if not isinstance(cursor_payload, dict):
            raise ValueError("source cursor payload must be a JSON object")
        return SourceCursor(
            cursor_schema_ref=row.cursor_schema_ref,
            cursor_payload=cursor_payload,
            row_version=row.row_version,
        )

    def resolve_source_boundary(
        self,
        execution: PreparedBronzeExecution,
        cursor: SourceCursor,
        boundary: SourceBoundary,
    ) -> SourceBoundary:
        payload = canonical_json(
            {
                "schema_version": 1,
                "pipeline_run_id": execution.pipeline_run_id,
                "source_to_bronze_config_id": execution.source_to_bronze_config_id,
                "cursor_row_version": cursor.row_version,
                "boundary": boundary.model_dump(mode="json"),
            }
        )
        rows = self._sql._execute_fetch_all(
            self._statements.record_source_boundary, {"payload_json": payload}
        )
        if len(rows) != 1:
            raise RuntimeError("control plane did not return the persisted source boundary")
        boundary_json = rows[0].get("source_boundary_json")
        cursor_version = rows[0].get("source_boundary_cursor_row_version")
        if not isinstance(boundary_json, str):
            raise RuntimeError("control plane did not return the persisted source boundary")
        if isinstance(cursor_version, bool) or not isinstance(
            cursor_version, (int, str, bytes, bytearray)
        ):
            raise SourceBoundaryConflictError(
                "persisted source boundary has no captured cursor version"
            )
        try:
            persisted_cursor_version = int(cursor_version)
        except ValueError:
            raise SourceBoundaryConflictError(
                "persisted source boundary has no captured cursor version"
            ) from None
        if persisted_cursor_version != cursor.row_version:
            raise SourceBoundaryConflictError(
                "persisted source boundary was captured against a different cursor version"
            )
        persisted = json.loads(boundary_json)
        if not isinstance(persisted, dict):
            raise ValueError("persisted source boundary must be a JSON object")
        return SourceBoundary.model_validate(persisted)

    def record_schema_result(self, result: SchemaValidationResult) -> None:
        self._write("record_schema_result", {"payload_json": result.to_json()})

    def record_quality_result(self, result: QualityRunResult) -> None:
        self._write("record_quality_result", {"payload_json": result.to_json()})

    def validate_leases(self, leases: Sequence[Lease]) -> None:
        self._write("validate_leases", {"payload_json": _lease_payload(leases)})

    def renew_leases(self, leases: Sequence[Lease]) -> None:
        if leases:
            self._write("renew_leases", {"payload_json": _lease_payload(leases)})

    def record_bronze_manifest_result(
        self,
        execution: PreparedBronzeExecution,
        result: BronzeManifestResult,
    ) -> None:
        spec = execution.execution_spec
        if (
            result.pipeline_run_id != execution.pipeline_run_id
            or result.source_to_bronze_config_id != execution.source_to_bronze_config_id
            or result.bronze_relation_ref != spec.bronze_relation_ref
        ):
            raise ValueError("manifest identity does not match the prepared execution")
        self._write("record_bronze_manifest_result", {"payload_json": result.to_json()})

    def record_reconciliation_result(self, result: ReconciliationResult) -> None:
        self._write("record_reconciliation_result", {"payload_json": result.to_json()})

    def advance_source_cursor(
        self,
        execution: PreparedBronzeExecution,
        cursor: SourceCursor,
        boundary: SourceBoundary,
        manifest: BronzeManifestResult,
        reconciliation_result: ReconciliationResult,
        leases: Sequence[Lease],
    ) -> None:
        self.record_reconciliation_result(reconciliation_result)
        cursor_payload = {
            "source_version": boundary.source_version,
            "watermark": boundary.upper_bound,
        }
        payload = canonical_json(
            {
                "schema_version": 1,
                "pipeline_run_id": execution.pipeline_run_id,
                "source_to_bronze_config_id": execution.source_to_bronze_config_id,
                "delta_version": manifest.delta_version,
                "source_boundary_ref": boundary.source_boundary_ref,
                "cursor_schema_ref": cursor.cursor_schema_ref or "cursor.source_version@1",
                "cursor_payload": cursor_payload,
                "expected_row_version": cursor.row_version,
                "leases": [_lease_data(lease) for lease in leases],
                "cursor_lease_enabled": self._cursor_lease_enabled,
            }
        )
        self._write("advance_source_cursor", {"payload_json": payload})

    def record_bronze_run_result(self, result: ProducerRunResult) -> None:
        self._write("record_bronze_run_result", {"payload_json": result.to_json()})

    def release_leases(self, leases: Sequence[Lease]) -> None:
        if leases:
            self._write("release_leases", {"payload_json": _lease_payload(leases)})

    def record_execution_group_result(self, result: ExecutionGroupResult) -> None:
        self._write("record_execution_group_result", {"payload_json": result.to_json()})


def _lease_payload(leases: Sequence[Lease]) -> str:
    return canonical_json(
        {
            "schema_version": 1,
            "leases": [_lease_data(lease) for lease in leases],
        }
    )


def _lease_data(lease: Lease) -> dict[str, str | int]:
    return {
        "schema_version": 1,
        "resource_key": lease.resource_key,
        "lease_id": lease.lease_id,
        "owner_run_id": lease.owner_run_id,
        "owner_id": lease.owner_id,
        "fencing_token": lease.fencing_token,
        "expires_at": lease.expires_at,
    }


def _execution_spec(
    row: _ExecutionConfigurationRow,
) -> ProducerExecutionSpec:
    columns = tuple(
        FrozenSchemaColumn.model_validate(item)
        for item in _json_array(row.schema_columns_json, "schema_columns_json")
    )
    schema_policy = FrozenSchemaPolicy(
        schema_ref=row.schema_ref,
        mode=row.schema_mode,
        columns=columns,
    )
    quality_rules = tuple(
        FrozenQualityRule.model_validate(item)
        for item in _json_array(row.quality_rules_json, "quality_rules_json")
    )
    reconciliation_rules = tuple(
        FrozenReconciliationRule.model_validate(item)
        for item in _json_array(row.reconciliation_rules_json, "reconciliation_rules_json")
    )
    return ProducerExecutionSpec(
        source_reader_name=row.source_reader_name,
        bronze_writer_ref=row.bronze_writer_ref,
        source_object_ref=row.source_object_ref,
        bronze_relation_ref=row.bronze_relation_ref,
        capture_mode=SourceCaptureMode(row.capture_mode),
        capture_method_ref=row.capture_method_ref,
        bronze_representation=BronzeRepresentation(row.bronze_representation),
        watermark_column=row.watermark_column,
        watermark_initial_value=row.watermark_initial_value,
        watermark_lookback_seconds=row.watermark_lookback_seconds,
        boundary=None,
        schema_policy=schema_policy,
        quality_rules=quality_rules,
        reconciliation_rules=reconciliation_rules,
        lease_resource_keys=(
            (f"cursor:{row.source_to_bronze_config_id}",)
            if SourceCaptureMode(row.capture_mode) is SourceCaptureMode.WATERMARK
            else ()
        ),
    )


def _json_array(value: str, field_name: str) -> list[object]:
    parsed = json.loads(value)
    if not isinstance(parsed, list):
        raise ValueError(f"{field_name} must contain a JSON array")
    return parsed


__all__ = ["SqlBronzeControlPlaneManager"]
