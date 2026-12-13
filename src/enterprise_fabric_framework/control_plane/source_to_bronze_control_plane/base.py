"""Configurable SQL adapter for the Source-to-Bronze control-plane API."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping, Sequence, Set
from hashlib import sha256
import json
import logging
from pathlib import Path
from typing import Annotated, Any
from uuid import uuid4

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field

from enterprise_fabric_framework.contracts import canonical_json
from enterprise_fabric_framework.producer.contracts import (
    BronzeFeatures,
    BronzeManifestResult,
    Checkpoint,
    CursorPosition,
    ExecutionGroupResult,
    OrchestrationContext,
    ProducerExecutionSpec,
    PreparedBronzeExecution,
    PreparedExecutionGroup,
    ProducerRunResult,
    PinnedReadPlan,
    ReadMode,
    ReadPlan,
)
from enterprise_fabric_framework.producer.staging import staging_suffix, validate_staging_evidence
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

from ..sql_executor import FetchRows, SqlCommand, SqlExecutor, SqlParameters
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
    source_reader: SqlText
    bronze_writer: SqlText
    source_ref: SqlText
    bronze_target: SqlText
    read_mode: ReadMode
    schema_ref: SqlText | None = None
    schema_mode: SchemaMode | None = None
    schema_columns_json: SqlText | None = None
    reader_options_json: SqlText
    quality_rules_json: SqlText = "[]"
    reconciliation_rules_json: SqlText = "[]"


class _CheckpointRow(_SqlRow):
    cursor_schema_ref: SqlText
    cursor_payload_json: SqlText
    row_version: int = Field(gt=0, strict=True)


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

    def load_configurations(
        self,
        execution_group_id: str | None = None,
        *,
        source_to_bronze_config_ids: Sequence[str] | None = None,
        features: BronzeFeatures = BronzeFeatures(),
    ) -> dict[str, ProducerExecutionSpec]:
        """Load active configurations for a group, exact IDs, or their intersection.

        Args:
            execution_group_id: Optional enabled group identifier.
            source_to_bronze_config_ids: Optional nonempty sequence of unique IDs.
            features: Project and freeze metadata only for the enabled modules.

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

        def read_selected(fetch: FetchRows) -> dict[str, dict[str, object]]:
            rows = fetch(self._statements[operation], {
                "execution_group_id": execution_group_id,
                "config_ids_json": canonical_json(ids) if ids is not None else None,
            })
            selected = {key: dict(row) for key, row in core.select_rows(rows, ids).items()}
            selection = {"config_ids_json": canonical_json(list(selected))}
            for enabled, module_query in (
                (features.schema_enabled, "load_schema_policies"),
                (features.data_quality, "load_quality_rules"),
                (features.reconciliation, "load_reconciliation_rules"),
            ):
                if enabled:
                    for policy in fetch(self._statements[module_query], selection):
                        config_id = str(policy["source_to_bronze_config_id"])
                        selected[config_id].update(policy)
            return selected

        selected = self._sql.read_consistently(read_selected)
        configurations: dict[str, ProducerExecutionSpec] = {}
        errors: list[str] = []
        for config_id, row in selected.items():
            try:
                configurations[config_id] = _execution_spec(
                    _ExecutionConfigurationRow.model_validate(row), features,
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
        orchestration_context: OrchestrationContext | None = None,
        fabric_pipeline_run_id: str | None = None,
        fabric_operation_id: str | None = None,
        verbose: bool = True,
        source_reader_names: Set[str] | None = None,
    ) -> PreparedExecutionGroup:
        """Validate supplied specs and persist them with a fresh Run.

        Args:
            configurations: Nonempty mapping returned by configuration loading.
            execution_group_id: Optional group used to select the configurations.
            orchestration_context: Optional external orchestrator and run identifiers.
            fabric_pipeline_run_id: Legacy Fabric Pipeline run ID.
            fabric_operation_id: Legacy Fabric activity or notebook run ID.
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
            orchestration_context=orchestration_context,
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

    def load_prepared_execution(
        self, pipeline_run_id: str, source_to_bronze_config_id: str,
    ) -> PreparedBronzeExecution:
        """Restore one frozen table execution without selecting metadata or starting work."""
        core.validate_identifier(pipeline_run_id, "pipeline_run_id")
        core.validate_identifier(source_to_bronze_config_id, "source_to_bronze_config_id")
        row = self._sql.fetch_one(
            self._statements["load_prepared_execution"],
            {"pipeline_run_id": pipeline_run_id, "source_to_bronze_config_id": source_to_bronze_config_id},
        )
        key = f"{pipeline_run_id}/{source_to_bronze_config_id}"
        if row is None:
            raise LookupError(f"No prepared execution for {key}")
        if (
            row.get("pipeline_run_id") != pipeline_run_id
            or row.get("source_to_bronze_config_id") != source_to_bronze_config_id
        ):
            raise RuntimeError(f"Prepared execution identity mismatch for {key}")
        payload = row.get("execution_spec_json")
        if not isinstance(payload, str):
            raise ValueError(f"Missing or invalid execution_spec_json for {key}")
        try:
            spec = ProducerExecutionSpec.from_json(payload)
        except ValueError:
            raise ValueError(f"Invalid execution_spec_json for {key}") from None
        return PreparedBronzeExecution(
            pipeline_run_id=pipeline_run_id,
            source_to_bronze_config_id=source_to_bronze_config_id,
            execution_spec=spec,
        )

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

    def build_commit_metadata(self, execution: PreparedBronzeExecution, *, batch_ref: str) -> str:
        """Generate opaque metadata for one physical append invocation."""
        return canonical_json(
            {
                "schema_version": 1,
                "operation_marker": f"append-{uuid4().hex}",
                "batch_ref": batch_ref,
                "pipeline_run_id": execution.pipeline_run_id,
                "source_to_bronze_config_id": execution.source_to_bronze_config_id,
            }
        )

    def start_table(
        self, *, pipeline_run_id: str, source_to_bronze_config_id: str, requires_checkpoint: bool,
    ) -> None:
        """Transition a prepared table run to RUNNING exactly once."""
        self._sql.execute_fetch_all(
            self._statements["start_table"],
            {
                "pipeline_run_id": pipeline_run_id,
                "source_to_bronze_config_id": source_to_bronze_config_id,
                "requires_checkpoint": int(requires_checkpoint),
            },
            validate=lambda rows: _validate_start(rows, pipeline_run_id, source_to_bronze_config_id),
        )

    def fetch_source_checkpoint(self, *, source_to_bronze_config_id: str) -> Checkpoint | None:
        """Read the last committed position, if any."""
        row = self._sql.fetch_one(
            self._statements["fetch_source_checkpoint"],
            {"source_to_bronze_config_id": source_to_bronze_config_id},
        )
        if row is None:
            return None
        stored = _CheckpointRow.model_validate(row)
        return Checkpoint(
            position=CursorPosition(
                schema_ref=stored.cursor_schema_ref, payload=json.loads(stored.cursor_payload_json),
            ),
            row_version=stored.row_version,
        )

    def pin_read_plan(
        self, *, pipeline_run_id: str, source_to_bronze_config_id: str,
        plan: ReadPlan, expected_row_version: int,
    ) -> PinnedReadPlan:
        # Revalidate at the persistence boundary, including the size of nested JSON.
        plan = ReadPlan.model_validate(plan.model_dump(mode="json"))
        identity = {
            "pipeline_run_id": pipeline_run_id,
            "source_to_bronze_config_id": source_to_bronze_config_id,
            "expected_row_version": expected_row_version,
            "plan": plan.model_dump(mode="json"),
        }
        digest = sha256(canonical_json(identity).encode("utf-8")).hexdigest()
        pinned = PinnedReadPlan(batch_ref=f"batch://{digest}", plan=plan)
        self._write("pin_read_plan", {
            "payload_json": canonical_json({**identity, "batch_ref": pinned.batch_ref}),
        })
        return pinned

    def record_captured_batch(
        self, *, pipeline_run_id: str, source_to_bronze_config_id: str,
        batch_ref: str, next_position: CursorPosition | None,
        staging_path: str | None = None, staging_delta_version: int | None = None,
    ) -> None:
        if (staging_path is None) != (staging_delta_version is None):
            raise ValueError("staging path and version must be recorded together")
        if staging_path is not None and (
            not staging_path.strip() or len(staging_path) > 2048
            or type(staging_delta_version) is not int or staging_delta_version < 0
        ):
            raise ValueError("invalid staging evidence")
        candidate = next_position.model_dump(mode="json") if next_position is not None else None
        if candidate is not None:
            CursorPosition.model_validate(candidate)
        self._write("record_captured_batch", {
            "staging_suffix": staging_suffix(pipeline_run_id, source_to_bronze_config_id),
            "payload_json": canonical_json({
                "pipeline_run_id": pipeline_run_id,
                "source_to_bronze_config_id": source_to_bronze_config_id,
                "batch_ref": batch_ref,
                "next_position": candidate,
                "staging_path": staging_path,
                "staging_delta_version": staging_delta_version,
            }),
        })

    def load_staging_evidence(
        self, execution: PreparedBronzeExecution, *, batch_ref: str,
    ) -> tuple[str, int]:
        """Load the recorded staging path and version for one captured batch."""
        identity = {
            "pipeline_run_id": execution.pipeline_run_id,
            "source_to_bronze_config_id": execution.source_to_bronze_config_id,
            "batch_ref": batch_ref,
        }
        row = self._sql.fetch_one(self._statements["load_staging_evidence"], identity)
        if row is None:
            raise LookupError("No staged capture for the requested execution and batch")
        if any(row.get(key) != value for key, value in identity.items()):
            raise RuntimeError("Staging evidence belongs to another execution or batch")
        if row.get("staging_root") != execution.execution_spec.features.staging_root:
            raise RuntimeError("Staging root differs from the frozen configuration")
        return validate_staging_evidence(execution, row.get("staging_path"), row.get("staging_delta_version"))

    def commit_checkpoint(
        self, *, pipeline_run_id: str, source_to_bronze_config_id: str, batch_ref: str,
    ) -> None:
        """Commit the already recorded position for a published and reconciled batch."""
        def validate(rows: tuple[dict[str, object], ...]) -> None:
            if len(rows) != 1:
                raise RuntimeError("control plane must return one checkpoint commit result")
            status = rows[0].get("commit_status")
            if status == "VERSION_CONFLICT":
                raise core.CheckpointVersionConflictError(source_to_bronze_config_id)
            if status != "COMMITTED":
                raise RuntimeError("control plane returned an invalid checkpoint commit status")

        self._sql.execute_fetch_all(
            self._statements["commit_checkpoint"],
            {
                "pipeline_run_id": pipeline_run_id,
                "source_to_bronze_config_id": source_to_bronze_config_id,
                "batch_ref": batch_ref,
            },
            validate=validate,
        )

    def checkpoint_committed(
        self, *, pipeline_run_id: str, source_to_bronze_config_id: str, batch_ref: str,
    ) -> bool:
        """Confirm this batch's outcome even if a later run now owns the checkpoint."""
        key = dict(pipeline_run_id=pipeline_run_id, source_to_bronze_config_id=source_to_bronze_config_id,
                   batch_ref=batch_ref)
        row = self._sql.fetch_one(self._statements["load_checkpoint_commit"], key)
        if row is None or any(row.get(k) != v for k, v in key.items()):
            raise LookupError("No matching incremental capture for checkpoint confirmation")
        flag = row.get("checkpoint_committed")
        if type(flag) is not int or flag not in (0, 1):
            raise RuntimeError("Invalid checkpoint commit flag")
        return flag == 1

    def _stage_payload(
        self, operation: str, execution: PreparedBronzeExecution, batch_ref: str, running: bool,
    ) -> dict[str, Any] | None:
        """A missing result is distinct from a missing or mismatched capture."""
        identity = dict(pipeline_run_id=execution.pipeline_run_id,
                        source_to_bronze_config_id=execution.source_to_bronze_config_id)
        key = {**identity, "batch_ref": batch_ref}
        row = self._sql.fetch_one(self._statements[operation], key)
        if row is None or any(row.get(k) != value for k, value in key.items()):
            raise LookupError("No matching captured batch for " + operation)
        if running and row["status"] != "RUNNING":
            raise RuntimeError("Table execution is no longer running")
        if row["result_json"] is None:
            return None
        raw = row["result_json"]
        if not isinstance(raw, str):
            raise ValueError("Expected a JSON string for " + operation)
        payload = json.loads(raw)
        if not isinstance(payload, dict) or any(payload.get(k) != value for k, value in identity.items()):
            raise ValueError("Stage evidence belongs to another execution")
        return payload

    def load_schema_result(
        self, execution: PreparedBronzeExecution, *, batch_ref: str, running: bool = False,
    ) -> SchemaValidationResult | None:
        data = self._stage_payload("load_schema_result", execution, batch_ref, running)
        if data is None:
            return None
        result = SchemaValidationResult.model_validate(data)
        policy = execution.execution_spec.schema_policy
        if policy is None or result.schema_ref != policy.schema_ref:
            raise ValueError("Schema result differs from the frozen policy")
        return result

    def load_quality_result(
        self, execution: PreparedBronzeExecution, *, batch_ref: str, running: bool = False,
    ) -> QualityRunResult | None:
        data = self._stage_payload("load_quality_result", execution, batch_ref, running)
        if data is None:
            return None
        result = QualityRunResult.model_validate(data)
        result.validate_rules(execution.execution_spec.quality_rules)
        return result

    def load_bronze_manifest(
        self, execution: PreparedBronzeExecution, *, batch_ref: str, running: bool = False,
    ) -> BronzeManifestResult | None:
        data = self._stage_payload("load_bronze_manifest", execution, batch_ref, running)
        if data is None:
            return None
        result = BronzeManifestResult.model_validate(data)
        if result.batch_ref != batch_ref or result.bronze_target != execution.execution_spec.bronze_target:
            raise ValueError("Manifest belongs to another batch or target")
        return result

    def load_reconciliation_result(
        self, execution: PreparedBronzeExecution, *, batch_ref: str, running: bool = False,
    ) -> ReconciliationResult | None:
        data = self._stage_payload("load_reconciliation_result", execution, batch_ref, running)
        if data is None:
            return None
        if data.pop("batch_ref", None) != batch_ref:
            raise ValueError("Reconciliation belongs to another batch")
        result = ReconciliationResult.model_validate(data)
        result.validate_rules(execution.execution_spec.reconciliation_rules)
        return result

    def record_schema_result(self, result: SchemaValidationResult) -> None:
        self._write("record_schema_result", {"payload_json": result.to_json()})

    def record_quality_result(self, result: QualityRunResult) -> None:
        self._write("record_quality_result", {"payload_json": result.to_json()})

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

    def record_reconciliation_result(self, result: ReconciliationResult, *, batch_ref: str) -> None:
        payload = result.model_dump(mode="json") | {"batch_ref": batch_ref}
        self._write("record_reconciliation_result", {"payload_json": canonical_json(payload)})

    def record_bronze_run_result(self, result: ProducerRunResult) -> None:
        self._write("record_bronze_run_result", {"payload_json": result.to_json()})

    def load_table_results(self, pipeline_run_id: str) -> tuple[ProducerRunResult, ...]:
        """Read every prepared table's terminal result in configuration ID order."""
        core.validate_identifier(pipeline_run_id, "pipeline_run_id")
        rows = self._sql.fetch_all(
            self._statements["load_table_results"], {"pipeline_run_id": pipeline_run_id},
        )
        if not rows:
            raise LookupError(f"No prepared tables for {pipeline_run_id}")
        results: dict[str, ProducerRunResult] = {}
        for row in rows:
            config_id = core.validate_identifier(row.get("source_to_bronze_config_id"), "configuration ID")
            key = f"{pipeline_run_id}/{config_id}"
            if row.get("pipeline_run_id") != pipeline_run_id or config_id in results:
                raise RuntimeError(f"Unexpected or duplicate table execution {key}")
            payload = row.get("result_json")
            if not isinstance(payload, str):
                raise RuntimeError(f"Missing terminal result for {key} ({row.get('status')})")
            try:
                result = ProducerRunResult.from_json(payload)
            except ValueError:
                raise ValueError(f"Invalid terminal result for {key}") from None
            if (
                result.pipeline_run_id != pipeline_run_id
                or result.source_to_bronze_config_id != config_id
                or result.status != row.get("status")
            ):
                raise RuntimeError(f"Terminal result does not match execution {key}")
            results[config_id] = result
        return tuple(results[key] for key in sorted(results))

    def record_execution_group_result(self, result: ExecutionGroupResult) -> None:
        """Persist a stable aggregate after SQL checks the complete set of terminal rows."""
        ordered = sorted(result.run_results, key=lambda table: table.source_to_bronze_config_id)
        aggregate = result.model_copy(update={"run_results": tuple(ordered)})
        self._write("record_execution_group_result", {"payload_json": aggregate.to_json()})


def _validate_start(rows: tuple[dict[str, object], ...], run_id: str, config_id: str) -> None:
    if len(rows) != 1:
        raise RuntimeError("control plane must return one table start result")
    if rows[0].get("start_status") == "ALREADY_STARTED":
        raise core.BronzeTableAlreadyStartedError(f"Table execution {run_id}/{config_id} is not PREPARED")
    if rows[0].get("start_status") != "STARTED":
        raise RuntimeError("control plane returned an invalid table start status")


def _execution_spec(
    row: _ExecutionConfigurationRow, features: BronzeFeatures,
) -> ProducerExecutionSpec:
    schema_policy = None
    if row.schema_ref is not None:
        if row.schema_mode is None or row.schema_columns_json is None:
            raise ValueError("schema policy requires a mode and columns")
        schema_policy = FrozenSchemaPolicy(
            schema_ref=row.schema_ref,
            mode=row.schema_mode,
            columns=tuple(
                FrozenSchemaColumn.model_validate(item)
                for item in _json_array(row.schema_columns_json, "schema_columns_json")
            ),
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
        read_mode=row.read_mode,
        reader_options=json.loads(row.reader_options_json),
        features=features,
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
