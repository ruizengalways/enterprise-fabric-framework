"""Configurable SQL adapter for the Source-to-Bronze control-plane API."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping, Sequence, Set
from datetime import datetime
import json
import logging
from pathlib import Path
from typing import Annotated, Any, cast
from uuid import uuid4

from pydantic import AliasChoices, BaseModel, BeforeValidator, ConfigDict, Field

from enterprise_fabric_framework.contracts import canonical_json
from enterprise_fabric_framework.producer.capture.sql_server_cdc import (
    SQL_SERVER_CDC_CURSOR_REF,
    sql_server_lsn,
)
from enterprise_fabric_framework.producer.contracts import (
    DEFAULT_CAPTURE_METHOD_REFS,
    BronzeManifestResult,
    CaptureMode,
    ExecutionGroupResult,
    ManifestCompletionState,
    ProducerExecutionSpec,
    PreparedBronzeExecution,
    PreparedExecutionGroup,
    ProducerRunResult,
    SourceBoundary,
    SourceCursor,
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

from ..sql_executor import SqlCommand, SqlExecutor, SqlParameters
from . import core
from .sql_statements import load_sql_statements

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
    source_reader: SqlText = Field(validation_alias=AliasChoices("source_reader", "source_reader_name"))
    bronze_writer: SqlText
    source_ref: SqlText = Field(validation_alias=AliasChoices("source_ref", "source_object_ref"))
    bronze_target: SqlText
    read_mode: SqlText = Field(validation_alias=AliasChoices("read_mode", "capture_mode"))
    schema_ref: SqlText
    schema_mode: SchemaMode
    schema_columns_json: SqlText
    watermark_column: str | None = None
    watermark_initial_value: str | None = None
    watermark_lookback_seconds: int = Field(default=0, ge=0, strict=True)
    quality_rules_json: SqlText
    reconciliation_rules_json: SqlText


class _SourceCursorRow(_SqlRow):
    cursor_schema_ref: str | None = None
    cursor_payload_json: str | None = None
    row_version: int = Field(ge=0)


class BronzeControlPlaneManager(ABC):
    """Own Bronze SQL lifecycle, metadata selection, and evidence persistence."""

    def __init__(
        self,
        connection_string: str,
        *,
        sql_statements_directory: str | Path,
    ) -> None:
        self._statements = load_sql_statements(sql_statements_directory)
        self._sql = SqlExecutor(self._connection_factory(connection_string))

    @abstractmethod
    def _connection_factory(self, connection_string: str) -> Callable[[], Any]:
        """Supply a lazy connection factory for this backend."""

    def health_check(self, verbose: bool = False) -> bool:
        """Run a read-only health probe.

        Args:
            verbose: Log the outcome without connection details.

        Returns:
            Whether the query returned a row.

        Raises:
            Exception: The original connection, authentication, or SQL error.
        """
        healthy = self._sql.fetch_one("SELECT 1 AS healthy", {}) is not None
        if verbose:
            LOGGER.info("%s health check returned %s", type(self).__name__, healthy)
        return healthy

    @property
    def result_handler(self):
        """Route evidence through this manager by default."""
        return self

    def load_configurations(
        self,
        execution_group_id: str | None = None,
        *,
        source_to_bronze_config_ids: Sequence[str] | None = None,
    ) -> dict[str, ProducerExecutionSpec]:
        """Load active configurations for a group, exact IDs, or their intersection.

        Args:
            execution_group_id: Optional enabled group identifier.
            source_to_bronze_config_ids: Optional nonempty sequence of unique IDs.

        Returns:
            A dictionary keyed by configuration ID. This operation only reads metadata.

        Raises:
            ValueError: Selection or stored parameters are invalid.
            LookupError: No configuration matches or at least one requested ID is ineligible.

        Example:
            >>> specs = manager.load_configurations("crm_daily", source_to_bronze_config_ids=["customer"])
            >>> list(specs)
            ['customer']
        """
        ids = core.validate_selection(execution_group_id, source_to_bronze_config_ids)
        operation = (
            "load_execution_group_configuration"
            if execution_group_id is not None
            else "load_configuration_by_ids"
        )
        rows = self._sql.fetch_all(
            self._statements[operation],
            {
                "execution_group_id": execution_group_id,
                "config_ids_json": canonical_json(ids) if ids is not None else None,
            },
        )
        configurations: dict[str, ProducerExecutionSpec] = {}
        errors: list[str] = []
        for config_id, row in core.select_rows(rows, ids).items():
            try:
                configurations[config_id] = _execution_spec(
                    _ExecutionConfigurationRow.model_validate(row),
                )
            except ValueError as error:
                errors.append(f"{config_id}: {error}")
        if errors:
            raise ValueError("Invalid Source-to-Bronze configurations:\n" + "\n".join(errors))
        return configurations

    def prepare_execution(
        self,
        configurations: Mapping[str, ProducerExecutionSpec | Mapping[str, object]],
        *,
        execution_group_id: str | None = None,
        fabric_pipeline_run_id: str | None = None,
        fabric_operation_id: str | None = None,
        verbose: bool = True,
        source_reader_names: Set[str] | None = None,
    ) -> PreparedExecutionGroup:
        """Validate supplied specs and persist them with a fresh Run.

        Args:
            configurations: Nonempty mapping returned by configuration loading.
            execution_group_id: Optional group used to select the configurations.
            fabric_pipeline_run_id: Optional external Fabric Pipeline lineage.
            fabric_operation_id: Optional external Fabric operation lineage.
            verbose: Log the prepared Run and number of table executions.
            source_reader_names: Configured reader names to validate before allocation.

        Returns:
            Prepared table executions sharing one new pipeline_run_id.

        Raises:
            ValueError: A specification, lineage ID, or configured reader is invalid.
            RuntimeError: The allocation projection does not match the requested tables.
            Exception: The database rejects the Run or table records.

        Example:
            >>> run = manager.prepare_execution(configurations=specs, execution_group_id="crm_daily")
            >>> run.executions[0].pipeline_run_id == run.pipeline_run_id
            True
        """
        group = core.prepare_group(
            configurations,
            execution_group_id,
            fabric_pipeline_run_id,
            fabric_operation_id,
            source_reader_names,
        )
        self._sql.execute_fetch_all(
            self._statements["allocate_execution_group"],
            {"payload_json": canonical_json(core.allocation_document(group))},
            validate=lambda rows: core.validate_allocation(group, rows),
        )
        if verbose:
            LOGGER.info(
                "Prepared group %s as %s with %d table executions",
                execution_group_id,
                group.pipeline_run_id,
                len(group.executions),
            )
        return group

    def write_list(self, statement: str, data: SqlParameters) -> Sequence[SqlCommand]:
        """Return ordered commands for a write and any related company writes.

        Args:
            statement: SQL text selected from the active profile.
            data: Bound parameter values for the operation.

        Returns:
            Commands to execute on one connection in one transaction.
        """
        return (SqlCommand(statement, data),)

    def _write(self, operation: str, data: SqlParameters) -> int:
        return self._sql.execute_batch(self.write_list(self._statements[operation], data))

    def build_commit_metadata(self, execution: PreparedBronzeExecution) -> str:
        """Generate opaque metadata for one physical append invocation."""
        return canonical_json(
            {
                "schema_version": 1,
                "operation_marker": f"append-{uuid4().hex}",
                "pipeline_run_id": execution.pipeline_run_id,
                "source_to_bronze_config_id": execution.source_to_bronze_config_id,
            }
        )

    def handle_run_result(
        self,
        result: ProducerRunResult,
        execution: PreparedBronzeExecution,
    ) -> None:
        """Persist validated diagnostic and terminal evidence for the table execution."""
        identity = (execution.pipeline_run_id, execution.source_to_bronze_config_id)
        if (result.pipeline_run_id, result.source_to_bronze_config_id) != identity:
            raise ValueError("producer result identity does not match the prepared execution")
        schema = result.schema_validation
        if (
            schema is not None
            and schema.schema_ref != execution.execution_spec.schema_policy.schema_ref
        ):
            raise ValueError("schema evidence does not match the prepared execution")
        evidence = (schema, result.quality, result.reconciliation)
        if any(
            (item.pipeline_run_id, item.source_to_bronze_config_id) != identity
            for item in evidence
            if item is not None
        ):
            raise ValueError("producer evidence identity does not match the prepared execution")
        if schema is not None:
            self.record_schema_result(schema)
        if result.quality is not None:
            self.record_quality_result(result.quality)
        if result.reconciliation is not None:
            self.record_reconciliation_result(result.reconciliation)
        self.record_bronze_run_result(result)

    def claim_bronze_run(self, execution: PreparedBronzeExecution) -> SourceCursor:
        """Claim the table once and return its committed checkpoint, or an empty FULL cursor."""
        cursor = SourceCursor()
        conflict = False

        def validate(rows: tuple[dict[str, object], ...]) -> None:
            nonlocal cursor, conflict
            if len(rows) != 1:
                raise RuntimeError("control plane must return one claim result")
            result = rows[0]
            match result.get("claim_status"):
                case "CONFLICT":
                    conflict = True
                    return
                case "ALREADY_CLAIMED":
                    raise core.BronzeRunAlreadyClaimedError(
                        f"Table execution {execution.source_to_bronze_config_id!r} is not PREPARED"
                    )
                case "CLAIMED":
                    pass
                case _:
                    raise RuntimeError("control plane returned an invalid claim status")
            expected_owner = (
                execution.pipeline_run_id if execution.execution_spec.uses_cursor else None
            )
            if result["lease_owner_pipeline_run_id"] != expected_owner:
                raise RuntimeError("checkpoint lease owner does not match the claimed execution")
            row = _SourceCursorRow.model_validate(result)
            cursor_payload = (
                json.loads(row.cursor_payload_json) if row.cursor_payload_json is not None else {}
            )
            if not isinstance(cursor_payload, dict):
                raise ValueError("source cursor payload must be a JSON object")
            cursor = SourceCursor(
                cursor_schema_ref=row.cursor_schema_ref,
                cursor_payload=cursor_payload,
                row_version=row.row_version,
            )
            if not execution.execution_spec.uses_cursor and cursor.row_version != 0:
                raise RuntimeError("FULL execution must receive an empty checkpoint")

        self._sql.execute_fetch_all(
            self._statements["claim_bronze_run"],
            {"payload_json": canonical_json(_execution_identity(execution))},
            validate=validate,
        )
        if conflict:
            raise core.LeaseConflictError(
                f"Table execution {execution.source_to_bronze_config_id!r} is deferred"
            )
        return cursor

    def resolve_source_boundary(
        self,
        execution: PreparedBronzeExecution,
        cursor: SourceCursor,
        boundary: SourceBoundary,
    ) -> SourceBoundary:
        """Persist a selection and return the first boundary pinned for this Run.

        Args:
            execution: The claimed table.
            cursor: Current cursor state, or an empty cursor for FULL.
            boundary: The proposed selection after source metadata enrichment.

        Returns:
            The durable boundary for this pipeline and configuration.

        Raises:
            SourceBoundaryConflictError: The saved boundary used a different cursor version.
            RuntimeError: The SQL profile did not return a persisted boundary.
        """
        payload = canonical_json(
            {
                "schema_version": 1,
                "pipeline_run_id": execution.pipeline_run_id,
                "source_to_bronze_config_id": execution.source_to_bronze_config_id,
                "cursor_row_version": cursor.row_version,
                "boundary": boundary.model_dump(mode="json"),
            }
        )
        row = self._sql.execute_fetch_one(
            self._statements["record_source_boundary"], {"payload_json": payload}
        )
        return core.resolve_boundary(row, cursor)

    def record_schema_result(self, result: SchemaValidationResult) -> None:
        self._write("record_schema_result", {"payload_json": result.to_json()})

    def record_quality_result(self, result: QualityRunResult) -> None:
        self._write("record_quality_result", {"payload_json": result.to_json()})

    def renew_checkpoint_lease(self, execution: PreparedBronzeExecution) -> None:
        """Extend an active checkpoint lease owned by this Run."""

        def validate(rows: tuple[dict[str, object], ...]) -> None:
            if not rows:
                raise core.LeaseConflictError("Checkpoint lease is expired or owned by another Run")
            if len(rows) != 1 or (
                rows[0]["source_to_bronze_config_id"] != execution.source_to_bronze_config_id
            ):
                raise RuntimeError("control plane renewed the wrong checkpoint lease")

        self._sql.execute_fetch_all(
            self._statements["renew_checkpoint_lease"],
            {"payload_json": canonical_json(_execution_identity(execution))},
            validate=validate,
        )

    def record_bronze_manifest_result(
        self,
        execution: PreparedBronzeExecution,
        result: BronzeManifestResult,
    ) -> None:
        spec = execution.execution_spec
        if (
            result.pipeline_run_id != execution.pipeline_run_id
            or result.source_to_bronze_config_id != execution.source_to_bronze_config_id
            or result.bronze_target != spec.bronze_target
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
    ) -> None:
        """Commit the cursor and release its lease after successful reconciliation.

        Args:
            execution: The claimed incremental table.
            cursor: The state used to calculate the pinned selection.
            boundary: The pinned selection read by Spark.
            manifest: The completed publication for this selection.
            reconciliation_result: Successful reconciliation for this table.

        Raises:
            ValueError: Publication or reconciliation evidence does not match.
            Exception: SQL rejects the ownership, cursor version, or durable evidence.
        """
        identity = (execution.pipeline_run_id, execution.source_to_bronze_config_id)
        mode = execution.execution_spec.read_mode
        if (
            not execution.execution_spec.uses_cursor
            or boundary.upper_bound is None
            or (manifest.pipeline_run_id, manifest.source_to_bronze_config_id) != identity
            or manifest.completion_state is not ManifestCompletionState.COMPLETE
            or manifest.source_boundary_ref != boundary.source_boundary_ref
            or (
                reconciliation_result.pipeline_run_id,
                reconciliation_result.source_to_bronze_config_id,
            )
            != identity
            or not reconciliation_result.passed
        ):
            raise ValueError("cursor advancement requires matching publication and reconciliation")
        if mode == "CDC":
            if boundary.source_version is None:
                raise ValueError("CDC cursor requires a capture instance identity")
            cursor_schema_ref = SQL_SERVER_CDC_CURSOR_REF
            cursor_payload = {
                "source_version": boundary.source_version,
                "lsn": sql_server_lsn(boundary.upper_bound),
            }
        else:
            cursor_schema_ref = cursor.cursor_schema_ref or "cursor.source_version@1"
            cursor_payload = {
                "source_version": boundary.source_version,
                "watermark": boundary.upper_bound,
            }
        self.record_reconciliation_result(reconciliation_result)
        payload = canonical_json(
            {
                "schema_version": 1,
                "pipeline_run_id": execution.pipeline_run_id,
                "source_to_bronze_config_id": execution.source_to_bronze_config_id,
                "delta_version": manifest.delta_version,
                "source_boundary_ref": boundary.source_boundary_ref,
                "cursor_schema_ref": cursor_schema_ref,
                "cursor_payload": cursor_payload,
                "expected_row_version": cursor.row_version,
            }
        )
        self._write("advance_source_cursor", {"payload_json": payload})

    def record_bronze_run_result(self, result: ProducerRunResult) -> None:
        self._write("record_bronze_run_result", {"payload_json": result.to_json()})

    def release_checkpoint_lease(self, execution: PreparedBronzeExecution) -> None:
        """Clear the checkpoint lease if it still belongs to this Run."""
        self._write(
            "release_checkpoint_lease",
            {"payload_json": canonical_json(_execution_identity(execution))},
        )

    def record_execution_group_result(self, result: ExecutionGroupResult) -> None:
        self._write("record_execution_group_result", {"payload_json": result.to_json()})


def _execution_identity(execution: PreparedBronzeExecution) -> dict[str, str]:
    return {
        "pipeline_run_id": execution.pipeline_run_id,
        "source_to_bronze_config_id": execution.source_to_bronze_config_id,
    }


def _execution_spec(
    row: _ExecutionConfigurationRow,
) -> ProducerExecutionSpec:
    if row.read_mode not in DEFAULT_CAPTURE_METHOD_REFS:
        expected = ", ".join(DEFAULT_CAPTURE_METHOD_REFS)
        raise ValueError(f"invalid read_mode {row.read_mode!r}; expected {expected}")
    read_mode = cast(CaptureMode, row.read_mode)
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
        source_reader=row.source_reader,
        bronze_writer=row.bronze_writer,
        source_ref=row.source_ref,
        bronze_target=row.bronze_target,
        read_mode=read_mode,
        watermark_column=row.watermark_column,
        watermark_initial_value=(
            datetime.fromisoformat(row.watermark_initial_value)
            if row.watermark_initial_value is not None
            else None
        ),
        watermark_lookback_seconds=row.watermark_lookback_seconds,
        boundary=None,
        schema_policy=schema_policy,
        quality_rules=quality_rules,
        reconciliation_rules=reconciliation_rules,
    )


def _json_array(value: str, field_name: str) -> list[object]:
    parsed = json.loads(value)
    if not isinstance(parsed, list):
        raise ValueError(f"{field_name} must contain a JSON array")
    return parsed


__all__ = ["BronzeControlPlaneManager"]
